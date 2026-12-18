const {chromium} = require('playwright');
const assert = require('node:assert/strict');
const fs = require('node:fs/promises');
const path = require('node:path');

(async () => {
  const browser = await chromium.launch({headless: true, channel: 'msedge'});
  const page = await browser.newPage({viewport: {width: 1440, height: 1000}});
  const errors = [], requests = [];
  let failList = false, failExport = false;
  page.on('pageerror', error => errors.push(error.message));
  await page.route('**/api/**', route => {
    const url = new URL(route.request().url());
    if (url.pathname === '/api/reconcile/mabang-virtual-skus/query') {
      requests.push(route.request().postDataJSON());
      if (failList) return route.fulfill({status: 503, contentType: 'application/json', body: '{"detail":"列表暂不可用"}'});
      return route.continue();
    }
    if (url.pathname === '/api/reconcile/mabang-virtual-skus/export') {
      requests.push({export: true, ...route.request().postDataJSON()});
      if (failExport) return route.fulfill({status: 503, contentType: 'application/json', body: '{"detail":"导出暂不可用"}'});
      return route.continue();
    }
    return route.fulfill({contentType: 'application/json', body: '{}'});
  });
  const waitPage = async number => {
    await page.waitForFunction(number => document.querySelector('#mvs-page-info').textContent.startsWith(`第 ${number} /`), number);
    await page.waitForFunction(() => document.querySelector('#mvs-pagination').getAttribute('aria-busy') === 'false');
  };
  const search = async (virtual = '', stock = '', name = '') => {
    await page.locator('#mvs-virtual-sku').fill(virtual);
    await page.locator('#mvs-stock-sku').fill(stock);
    await page.locator('#mvs-name').fill(name);
    const response = page.waitForResponse(response => new URL(response.url()).pathname === '/api/reconcile/mabang-virtual-skus/query');
    await page.getByRole('button', {name: '查询虚拟SKU', exact: true}).click();
    const data = await (await response).json();
    await waitPage(1);
    return data;
  };
  const download = async () => {
    const downloaded = page.waitForEvent('download');
    await page.locator('#mvs-export').click();
    const item = await downloaded;
    assert.match(item.suggestedFilename(), /^mabang_virtual_skus_.*\.csv$/);
    return fs.readFile(await item.path(), 'utf8');
  };
  try {
    await page.goto(`${process.env.UI_BASE_URL || 'http://127.0.0.1:8304'}/?menus=mabang-virtual-sku`);
    await waitPage(1);
    const total = Number((await page.locator('#mvs-total').innerText()).replace(/\D/g, ''));
    assert.ok(total > 50);
    assert.equal(await page.locator('#mvs-body tr').count(), 50);
    assert.equal(await page.locator('#mvs-pagination button[aria-label=上一页]').isDisabled(), true);
    const first = await page.locator('#mvs-body tr:first-child td:first-child').innerText();
    await page.locator('#mvs-pagination button[aria-label=下一页]').click();
    await waitPage(2);
    assert.notEqual(await page.locator('#mvs-body tr:first-child td:first-child').innerText(), first);
    await page.locator('#mvs-page-size').selectOption('20');
    await waitPage(1);
    assert.equal(await page.locator('#mvs-body tr').count(), 20);
    const pages = Math.ceil(total / 20);
    await page.locator(`#mvs-pagination button[aria-label="第 ${pages} 页"]`).click();
    await waitPage(pages);
    assert.equal(await page.locator('#mvs-pagination button[aria-label=下一页]').isDisabled(), true);

    const filtered = await search('', '84030020');
    assert.equal(filtered.total, 3);
    assert.equal(await page.locator('#mvs-body tr').count(), 3);
    assert.match(await page.locator('#mvs-body').innerText(), /84030020-UD/);
    await page.screenshot({path: path.resolve('data/locad_validation/virtual-sku-list-desktop.png'), fullPage: true});
    // Export reflects the displayed query, even if a field was edited without submitting.
    await page.locator('#mvs-stock-sku').fill('NOT-SUBMITTED');
    const csv = await download();
    assert.equal(csv.charCodeAt(0), 0xfeff);
    assert.match(csv, /虚拟SKU,库存SKU,商品名称/);
    assert.equal(csv.trim().split(/\r?\n/).length, 4);
    assert.equal(requests.at(-1).stock_sku, '84030020');
    assert.equal(requests.at(-1).page, undefined);
    assert.equal(requests.at(-1).page_size, undefined);
    const row = filtered.items[0];
    const combined = await search(row.virtual_sku, row.stock_sku, row.name_cn || row.name_en);
    assert.ok(combined.items.every(item => item.stock_sku === row.stock_sku));
    assert.equal(1, (await search('3001021- Violet')).total);
    const batchAliases = '3001021- Violet\n84030020-UD，3001021- Violet;';
    const batchStocks = '3001021\r\n84030020；84030020';
    const batchResult = await search(batchAliases, batchStocks);
    assert.equal(batchResult.total, 2);
    assert.deepEqual(batchResult.items.map(item => item.virtual_sku).sort(), ['3001021- Violet', '84030020-UD']);
    const batchCsv = await download();
    assert.equal(batchCsv.trim().split(/\r?\n/).length, 3);
    assert.equal(requests.at(-1).virtual_sku, batchAliases);
    assert.equal(requests.at(-1).stock_sku, batchStocks.replace(/\r\n/g, '\n'));
    assert.equal((await search('3001021,84030020', batchStocks)).total, 0, 'Multiple codes require exact matches');
    assert.equal((await search('', batchStocks)).total, 5);
    assert.equal((await search('3001021- Violet\t84030020-UD')).total, 2);
    const firstAliases = await page.evaluate(async () => {
      const data = await (await fetch('/api/reconcile/mabang-virtual-skus/query', {
        method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({page_size: 50}),
      })).json();
      return [...new Set(data.items.map(item => item.virtual_sku))].slice(0, 25);
    });
    const pagedBatch = await search(firstAliases.join('\n'));
    assert.ok(pagedBatch.total >= 25);
    await page.locator('#mvs-pagination button[aria-label=下一页]').click();
    await waitPage(2);
    assert.equal(requests.at(-1).virtual_sku, firstAliases.join('\n'));
    assert.equal((await download()).trim().split(/\r?\n/).length, pagedBatch.total + 1);
    await page.screenshot({path: path.resolve('data/locad_validation/virtual-sku-batch-desktop.png'), fullPage: true});
    const empty = await search('VIRTUAL-SKU-MISSING-TEST');
    assert.equal(empty.total, 0);
    assert.match(await page.locator('#mvs-body').innerText(), /暂无符合条件/);
    assert.equal(await page.locator('#mvs-export').isDisabled(), true);
    await page.getByRole('button', {name: '重置虚拟SKU筛选', exact: true}).click();
    await page.waitForFunction(total => document.querySelector('#mvs-total').textContent === `共 ${total} 条关联`, total);
    const fullCsv = await download();
    assert.equal(fullCsv.trim().split(/\r?\n/).length, total + 1, 'Export must include all matching pages');
    failExport = true;
    await page.locator('#mvs-export').click();
    await page.waitForFunction(() => document.querySelector('#mvs-export-error').textContent === '导出暂不可用');
    assert.equal(await page.locator('#mvs-export').isEnabled(), true);
    failExport = false;
    failList = true;
    await page.getByRole('button', {name: '刷新虚拟SKU列表', exact: true}).click();
    await page.getByRole('button', {name: '重试', exact: true}).waitFor();
    assert.equal(await page.locator('#mvs-export').isDisabled(), true);
    failList = false;
    await page.getByRole('button', {name: '重试', exact: true}).click();
    await waitPage(1);
    assert.equal(await page.locator('#mvs-export-error').isHidden(), true);
    await page.locator('#mvs-pagination button[aria-label="第 3 页"]').click();
    await waitPage(3);
    await page.locator('#mvs-pagination button[aria-label="第 5 页"]').click();
    await waitPage(5);
    await page.setViewportSize({width: 390, height: 844});
    await page.screenshot({path: path.resolve('data/locad_validation/virtual-sku-list-mobile.png'), fullPage: true});
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 2));
    assert.ok(await page.locator('.mvs-footer').evaluate(element => element.scrollWidth <= element.clientWidth + 2));
    const widths = await page.locator('#tab-mabang-virtual-sku button').evaluateAll(buttons => buttons.map(button => ({client: button.clientWidth, scroll: button.scrollWidth})));
    assert.ok(widths.every(width => width.scroll <= width.client + 2));
    assert.deepEqual(errors, []);
    console.log(`PASS: ${total} real mappings; bulk virtual/stock filters, exact matching, spaces, deduplication, pagination, CSV download, errors, retry and mobile layout`);
  } finally {
    await browser.close();
  }
})().catch(error => {console.error(error); process.exitCode = 1;});
