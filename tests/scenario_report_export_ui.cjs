const {chromium} = require('playwright');
const assert = require('node:assert/strict');
const fs = require('node:fs/promises');
const path = require('node:path');

(async () => {
  const browser = await chromium.launch({headless: true, channel: 'msedge'});
  const page = await browser.newPage({viewport: {width: 1440, height: 1000}});
  const errors = [], exports = [], queries = [];
  let exportStatus = 200, queryStatus = 200, releaseExport, releaseQuery;
  let exportGate = null, queryGate = null;
  const holdExport = () => {exportGate = new Promise(resolve => {releaseExport = resolve;});};
  const holdQuery = () => {queryGate = new Promise(resolve => {releaseQuery = resolve;});};
  const csv = '\ufeff平台订单号,店铺名称\r\n' + Array.from({length: 25}, (_, i) => `ORDER-${i},测试店铺\r\n`).join('');
  page.on('pageerror', error => errors.push(error.message));
  await page.route('**/api/**', async route => {
    const url = new URL(route.request().url());
    if (url.pathname === '/api/reports/scenarios') return route.continue();
    if (url.pathname === '/api/reports/query') {
      const index = queries.push(url.searchParams);
      const gate = queryGate;
      queryGate = null;
      if (gate) await gate;
      if (queryStatus !== 200) return route.fulfill({status: queryStatus, json: {detail: '查询暂不可用'}});
      const pageNumber = Number(url.searchParams.get('page')) || 1;
      return route.fulfill({json: {
        status: 'success', scenario_id: 'mabang_order_multi_warehouse', total: 25,
        page: pageNumber, page_size: 20, export_token: String(index).padStart(32, '0'),
        items: Array.from({length: pageNumber === 1 ? 20 : 5}, (_, i) => ({
          platform_order_id: `ORDER-${(pageNumber - 1) * 20 + i}`, shop_name: '测试店铺',
          warehouse_count: 2, wh_count: 2, item_count: 2, order_status_desc: '已发货',
          resolve_status: 'UNRESOLVED', warehouses: 'W1; W2', items_summary: 'SKU x1',
        })), all_business_keys: [], kpi_summary: {},
      }});
    }
    if (url.pathname === '/api/reports/export') {
      exports.push(url.searchParams);
      const gate = exportGate;
      exportGate = null;
      if (gate) await gate;
      if (exportStatus !== 200) return route.fulfill({status: exportStatus, json: {
        detail: exportStatus === 410 ? '查询结果已过期或已清理，请刷新查询后再导出' : '导出明细读取失败，请稍后重试',
      }});
      return route.fulfill({contentType: 'text/csv; charset=utf-8',
        headers: {'Content-Disposition': 'attachment; filename="monitor_report_test.csv"'}, body: csv});
    }
    return route.fulfill({json: {}});
  });
  const button = page.locator('#sr-export-button');
  const ready = () => page.waitForFunction(() => !document.querySelector('#sr-export-button').disabled);
  const runQuery = () => page.evaluate(() => loadScenarioReportData(1));
  try {
    holdQuery();
    await page.goto(`${process.env.UI_BASE_URL || 'http://127.0.0.1:8306'}/?menus=scenario-report`);
    await page.waitForFunction(() => document.querySelector('#sr-report-tbody').textContent.includes('正在查询'));
    assert.equal(await button.isDisabled(), true);
    releaseQuery();
    await ready();
    assert.equal(await page.locator('#sr-report-tbody tr').count(), 20);
    const initialToken = await page.evaluate(() => srReportExportToken);
    const queryCount = queries.length;
    const webPages = () => page.context().pages().filter(tab => !tab.url().startsWith('edge://'));
    const pageCount = webPages().length;
    // Unsubmitted filters must not change which result is downloaded.
    await page.locator('#sr-filter-order-id').fill('NOT-SUBMITTED');
    holdExport();
    const downloaded = page.waitForEvent('download');
    await button.click();
    await page.waitForFunction(() => document.querySelector('#sr-export-button').textContent.includes('正在导出'));
    assert.equal(await button.isDisabled(), true);
    await page.evaluate(() => exportScenarioReport());
    assert.equal(exports.length, 1);
    assert.deepEqual([...exports[0].keys()], ['export_token']);
    assert.equal(exports[0].get('export_token'), initialToken);
    assert.equal(queries.length, queryCount, 'Export must not request the report query endpoint');
    releaseExport();
    const download = await downloaded;
    assert.equal(download.suggestedFilename(), 'monitor_report_test.csv');
    assert.equal(await fs.readFile(await download.path(), 'utf8'), csv);
    await ready();
    assert.equal(webPages().length, pageCount, 'Download must not open a blank window');

    exportStatus = 503;
    await button.click();
    await page.getByText('导出明细读取失败，请稍后重试', {exact: true}).last().waitFor();
    await ready();
    exportStatus = 410;
    await button.click();
    await page.getByText('查询结果已过期或已清理，请刷新查询后再导出', {exact: true}).last().waitFor();
    assert.equal(await button.isDisabled(), true);
    exportStatus = 200;
    await runQuery();
    await ready();
    queryStatus = 503;
    await runQuery();
    assert.equal(await button.isDisabled(), true);
    queryStatus = 200;
    await runQuery();
    await ready();

    // An older response arriving last must not replace the current token.
    holdQuery();
    const started = page.waitForRequest(request => new URL(request.url()).pathname === '/api/reports/query');
    const earlier = runQuery();
    await started;
    await page.locator('#sr-filter-order-id').fill('NEWER-REQUEST');
    await runQuery();
    const newestToken = await page.evaluate(() => srReportExportToken);
    releaseQuery();
    await earlier;
    assert.equal(await page.evaluate(() => srReportExportToken), newestToken);
    await ready();
    await page.locator('#sr-filter-order-id').fill('');
    await page.locator('.toast').evaluateAll(elements => elements.forEach(element => element.remove()));
    await page.screenshot({path: path.resolve('data/scenario-report-export-desktop.png'), fullPage: true});
    await page.setViewportSize({width: 390, height: 844});
    await page.screenshot({path: path.resolve('data/scenario-report-export-mobile.png'), fullPage: true});
    const bounds = await button.boundingBox();
    assert.ok(bounds.width > 100 && bounds.height > 20);
    assert.ok(await button.evaluate(element => element.scrollWidth <= element.clientWidth + 2));
    assert.deepEqual(errors, []);
    console.log('PASS: export uses query token only; all-page CSV, busy state, duplicate prevention, errors, expiry, stale requests and desktop/mobile rendering');
  } finally {
    await browser.close();
  }
})().catch(error => {console.error(error); process.exitCode = 1;});
