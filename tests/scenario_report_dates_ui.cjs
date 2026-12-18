const {chromium} = require('playwright');
const assert = require('node:assert/strict');
const path = require('node:path');

(async () => {
  const browser = await chromium.launch({headless: true, channel: 'msedge'});
  const page = await browser.newPage({viewport: {width: 1440, height: 1000}, timezoneId: 'America/Los_Angeles'});
  const errors = [], queries = [];
  let release, gate = null;
  page.on('pageerror', error => errors.push(error.message));
  await page.clock.setFixedTime(new Date('2026-11-29T17:30:00Z'));
  await page.route('**/api/**', async route => {
    const url = new URL(route.request().url());
    if (url.pathname === '/api/reports/scenarios') return route.continue();
    if (url.pathname === '/api/reports/query') {
      const index = queries.push(url.searchParams);
      const pending = gate;
      gate = null;
      if (pending) await pending;
      return route.fulfill({json: {status: 'success', total: 0, page: 1, page_size: 20,
        items: [], all_business_keys: [], kpi_summary: {}, export_token: String(index).padStart(32, '0')}});
    }
    return route.fulfill({json: {}});
  });
  const ready = () => page.waitForFunction(() => !document.querySelector('#sr-query-button').disabled);
  try {
    await page.goto(`${process.env.UI_BASE_URL || 'http://127.0.0.1:8307'}/?menus=scenario-report`);
    await page.waitForFunction(() => document.querySelector('#sr-query-status').textContent.includes('共 0 条'));
    assert.equal(queries.length, 1);
    assert.equal(queries[0].get('start_time'), '2026-11-28');
    assert.equal(queries[0].get('end_time'), '2026-11-30');
    assert.equal(queries[0].get('order_status'), '3');
    assert.equal(await page.locator('#sr-filter-order-status').inputValue(), '3');
    assert.match(await page.locator('#sr-query-status').innerText(), /2026-11-28.*2026-11-30.*3 天，北京时间/);

    for (const [preset, expected] of [[30, '2026-11-01'], [15, '2026-11-16'], [7, '2026-11-24'], [3, '2026-11-28'], ['today', '2026-11-30']]) {
      await page.locator('#sr-filter-order-status').evaluate(element => {element.value = '2';});
      await page.locator(`#btn-sr-date-${preset}`).click();
      assert.equal(await page.locator('#sr-filter-order-status').inputValue(), '3');
      assert.equal(await page.evaluate(() => buildScenarioReportQueryParams().get('order_status')), '3');
      assert.equal(await page.locator('#sr-filter-start-date').inputValue(), expected);
      assert.equal(await page.locator('#sr-filter-end-date').inputValue(), '2026-11-30');
      assert.equal(queries.length, 1, 'Date shortcuts only select the range');
      assert.match(await page.locator('#sr-query-status').innerText(), /待查询/);
      assert.equal(await page.locator(`#btn-sr-date-${preset}`).evaluate(element => element.classList.contains('active')), true);
    }

    await page.locator('#btn-sr-date-30').click();
    gate = new Promise(resolve => {release = resolve;});
    const started = page.waitForRequest(request => new URL(request.url()).pathname === '/api/reports/query');
    await page.locator('#sr-query-button').click();
    await started;
    assert.equal(queries.length, 2);
    assert.equal(queries[1].get('start_time'), '2026-11-01');
    assert.equal(queries[1].get('end_time'), '2026-11-30');
    assert.equal(queries[1].get('order_status'), '3');
    assert.equal(await page.locator('#sr-query-button').isDisabled(), true);
    assert.equal(await page.locator('#sr-refresh-button').isDisabled(), true);
    assert.match(await page.locator('#sr-query-status').innerText(), /2026-11-01.*2026-11-30.*30 天，北京时间.*查询中.*已用时/);
    await page.evaluate(() => loadScenarioReportData(1));
    await page.locator('#sr-filter-order-id').press('Enter');
    assert.equal(queries.length, 2, 'Repeated clicks and Enter must reuse the active request');
    release();
    await ready();
    assert.match(await page.locator('#sr-query-status').innerText(), /30 天，北京时间.*共 0 条.*耗时/);

    await page.locator('#sr-filter-start-date').fill('2026-11-10');
    await page.locator('#sr-filter-start-date').dispatchEvent('change');
    assert.equal(await page.locator('#btn-sr-date-30').evaluate(element => element.classList.contains('active')), false);
    assert.match(await page.locator('#sr-query-status').innerText(), /待查询.*当前结果：.*2026-11-01/);
    assert.equal(queries.length, 2);
    await page.locator('#sr-query-button').click();
    await ready();
    assert.equal(queries[2].get('start_time'), '2026-11-10');
    await page.locator('#sr-filter-order-id').fill('ORDER-EXACT');
    await page.locator('#sr-query-button').click();
    await ready();
    assert.match(await page.locator('#sr-query-status').innerText(), /订单号精确查询（不限制下单日期）/);
    await page.locator('#sr-filter-order-id').fill('');
    await page.locator('#btn-sr-date-30').click();
    await page.locator('#sr-query-button').click();
    await ready();
    await page.screenshot({path: path.resolve('data/scenario-report-dates-desktop.png'), fullPage: true});
    await page.setViewportSize({width: 390, height: 844});
    await page.screenshot({path: path.resolve('data/scenario-report-dates-mobile.png'), fullPage: true});
    assert.ok(await page.locator('#sr-query-status').evaluate(element => element.scrollWidth <= element.clientWidth + 2));
    const dates = await page.locator('#sr-filter-start-date, #sr-filter-end-date').evaluateAll(elements => elements.map(element => ({width: element.clientWidth, scroll: element.scrollWidth})));
    assert.ok(dates.every(date => date.width >= 150 && date.scroll <= date.width + 2));
    assert.deepEqual(errors, []);
    console.log('PASS: default 3 calendar days; Beijing timezone in US browser, all presets, one 30-day query, duplicate prevention, active range and elapsed time, manual dates, exact-order scope and mobile wrapping');
  } finally {
    await browser.close();
  }
})().catch(error => {console.error(error); process.exitCode = 1;});
