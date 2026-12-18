const {chromium} = require('playwright');
const assert = require('node:assert/strict');
const path = require('node:path');

(async () => {
  const browser = await chromium.launch({headless: true, channel: 'msedge'});
  const page = await browser.newPage({viewport: {width: 1440, height: 1000}});
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  await page.route('**/api/**', route => {
    const url = new URL(route.request().url());
    if (url.pathname === '/api/reconcile/mabang-skus') return route.continue();
    return route.fulfill({contentType: 'application/json', body: '{}'});
  });
  try {
    await page.goto('http://127.0.0.1:8303/?menus=mabang-sku');
    await page.locator('#mbsku-tbody tr[onclick]').first().waitFor();
    await page.locator('#mbsku-filter-kw').fill('84030020-UD');
    const search = page.waitForResponse(response => response.url().includes('/mabang-skus?') && response.url().includes('84030020-UD'));
    await page.locator('#btn-search-mbsku').click();
    const data = await (await search).json();
    assert.equal(data.total, 1);
    assert.equal(data.items[0].stock_sku, '84030020');
    assert.ok(data.items[0].virtual_skus.includes('84030020-UD'));
    await page.waitForFunction(() => document.querySelector('#mbsku-tbody').textContent.includes('虚拟SKU (3)'));
    assert.match(await page.locator('#mbsku-tbody').innerText(), /PCB01-White/);
    await page.screenshot({path: path.resolve('data/locad_validation/virtual-sku-desktop.png'), fullPage: true});
    await page.locator('#mbsku-tbody tr').first().click();
    const field = page.locator('#raw-detail-fields-tbody tr').filter({hasText: '虚拟 SKU 编码'});
    await field.waitFor();
    assert.match(await field.innerText(), /84030020-UD/);
    assert.match(await field.innerText(), /PCB01-White/);
    const hostile = await page.evaluate(() => renderMabangVirtualSkus(['<img src=x onerror=alert(1)>', 'A&B', 'A B']));
    assert.ok(hostile.includes('&lt;img'));
    assert.ok(!hostile.includes('<img'));
    const exact = await page.evaluate(async () => (await (await fetch('/api/reconcile/mabang-skus?virtual_sku=3001021-%20Violet')).json()));
    assert.equal(exact.total, 1);
    assert.equal(exact.items[0].stock_sku, '3001021');
    assert.deepEqual(errors, []);
    console.log('PASS: real virtual SKU search, master association, inline display, detail, exact lookup with internal spaces and HTML escaping');
  } finally {
    await browser.close();
  }
})().catch(error => {console.error(error); process.exitCode = 1;});
