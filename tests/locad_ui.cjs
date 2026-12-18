const { chromium } = require('playwright');
const assert = require('node:assert/strict');
const path = require('node:path');

(async () => {
  const browser = await chromium.launch({ headless: true, channel: 'msedge' });
  const page = await browser.newPage({ viewport: { width: 1440, height: 1000 } });
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  try {
    const initialLoad = page.waitForResponse(r => r.url().includes('/target-inventory?') && r.status() === 200);
    await page.goto('http://127.0.0.1:8300/?menus=target,target-product');
    await page.locator('#target-filter-system option[value="LOCAD"]').waitFor({ state: 'attached' });
    await initialLoad;
    await page.selectOption('#target-filter-system', 'LOCAD');
    await page.waitForFunction(() => document.querySelector('#target-total-count').textContent.includes('54') && document.querySelectorAll('#target-tbody tr').length === 50);
    assert.equal(await page.inputValue('#target-filter-supplier'), 'SUP_LOCAD_01');
    assert.match(await page.locator('#target-tbody').innerText(), /LOCAD Bekasi FC/);
    for (const row of await page.locator('#target-tbody tr').all()) {
      assert.equal(await row.locator('td').nth(0).innerText(), 'SUP_LOCAD_01');
      assert.equal(await row.locator('td').nth(1).innerText(), 'LOCAD');
    }
    await page.screenshot({ path: path.resolve('data/locad_validation/inventory-desktop.png') });
    await page.locator('#target-pagination button').filter({ hasText: /^2$/ }).click();
    await page.waitForFunction(() => document.querySelectorAll('#target-tbody tr').length === 4);
    await page.selectOption('#target-filter-system', 'YUANCANG');
    assert.equal(await page.inputValue('#target-filter-supplier'), 'SUP_USMILE_01');
    await page.selectOption('#target-filter-supplier', 'SUP_LOCAD_01');
    assert.equal(await page.inputValue('#target-filter-system'), 'LOCAD');
    await page.waitForFunction(() => document.querySelectorAll('#target-tbody tr').length === 50);
    let syncAlert = '';
    const dialogs = dialog => {
      if (dialog.type() === 'alert') syncAlert = dialog.message();
      return dialog.accept();
    };
    page.on('dialog', dialogs);
    const inventorySync = page.waitForResponse(r => r.url().includes('/trigger-sync-target-inventory') && r.request().method() === 'POST');
    await page.locator('#btn-sync-target').click();
    const inventorySyncResponse = await inventorySync;
    assert.equal(inventorySyncResponse.status(), 200);
    assert.equal((await inventorySyncResponse.json()).total_synced, 54);
    await page.locator('#btn-sync-target').waitFor({ state: 'visible' });
    await page.waitForFunction(() => !document.querySelector('#btn-sync-target').disabled);
    assert.match(syncAlert, /54/);
    await page.evaluate(() => openOrSwitchTab('target-product'));
    await page.waitForResponse(r => r.url().includes('/target-products?') && r.status() === 200);
    await page.selectOption('#tp-filter-supplier', 'SUP_LOCAD_01');
    await page.waitForFunction(() => document.querySelector('#tp-total-count').textContent.includes('54') && document.querySelectorAll('#tp-tbody tr').length === 50);
    assert.equal(await page.inputValue('#tp-filter-system'), 'LOCAD');
    assert.match(await page.locator('#btn-sync-target-product').innerText(), /Locad/);
    const productSync = page.waitForResponse(r => r.url().includes('/trigger-sync-target-products') && r.request().method() === 'POST');
    await page.locator('#btn-sync-target-product').click();
    const productSyncResponse = await productSync;
    assert.equal(productSyncResponse.status(), 200);
    assert.equal((await productSyncResponse.json()).total_saved, 54);
    await page.waitForFunction(() => !document.querySelector('#btn-sync-target-product').disabled);
    assert.match(syncAlert, /54/);
    const sourceCurrency = await page.evaluate(() => JSON.parse(Object.values(currentTargetProductMap)[0].raw_data).cost_price_currency);
    if (sourceCurrency) assert.match(await page.locator('#tp-tbody tr').first().locator('td').nth(8).innerText(), new RegExp(sourceCurrency));
    await page.screenshot({ path: path.resolve('data/locad_validation/products-desktop.png') });
    await page.locator('#tp-tbody tr').first().click();
    await page.waitForFunction(() => document.querySelectorAll('.modal.show').length > 0);
    await page.locator('.modal.show .btn-close').first().click();
    await page.locator('#modalSkuRawDetail').waitFor({ state: 'hidden' });
    await page.locator('.modal-backdrop').waitFor({ state: 'detached' });
    await page.setViewportSize({ width: 390, height: 844 });
    await page.screenshot({ path: path.resolve('data/locad_validation/products-mobile.png') });
    const dimensions = await page.locator('#btn-sync-target-product').evaluate(el => ({ client: el.clientWidth, scroll: el.scrollWidth }));
    assert.ok(dimensions.scroll <= dimensions.client + 2, 'Sync button text must fit');
    const header = await page.locator('.top-navbar').boundingBox();
    const brand = await page.locator('.brand-logo-area').boundingBox();
    assert.ok(brand.y + brand.height <= header.y + header.height + 2, 'Brand must fit in mobile header');
    assert.deepEqual(errors, []);
    console.log('PASS: Locad source/supplier linking, real inventory/product rows, pagination, currency, detail modal, desktop/mobile rendering');
  } finally {
    await browser.close();
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
