const { chromium } = require('playwright');
const assert = require('node:assert/strict');
const path = require('node:path');

(async () => {
  const browser = await chromium.launch({headless: true, channel: 'msedge'});
  const page = await browser.newPage({viewport: {width: 1440, height: 1000}});
  const errors = [];
  const requests = [];
  let holdNext = false, held = null, failNext = false, total = 1575;
  const json = value => ({status: 200, contentType: 'application/json', body: JSON.stringify(value)});
  page.on('pageerror', error => errors.push(error.message));
  await page.route('**/api/**', async route => {
    const url = new URL(route.request().url());
    if (url.pathname === '/api/reconcile/locad/return-orders') {
      const params = url.searchParams;
      requests.push(Object.fromEntries(params));
      const number = Number(params.get('page')), size = Number(params.get('page_size'));
      const count = params.get('keyword') === 'ONE' ? 1 : params.get('keyword') === 'NONE' ? 0 : total;
      const response = json({total: count, page: number, page_size: size,
        expected_quantity: count * 2, received_quantity: count,
        source: {supplier_name: 'Locad', supplier_code: 'SUP_LOCAD_01', brand_id: 3106, warehouses: ['2740']},
        items: Array.from({length: Math.max(0, Math.min(size, count - (number - 1) * size))}, (_, index) => ({
          locad_id: (number - 1) * size + index + 1, original_order_number: 'ORD-TEST',
          warehouse_id: '2740', warehouse_status: 'COMPLETED', expected_quantity: 2, received_quantity: 1,
        }))});
      if (holdNext) {
        holdNext = false;
        await new Promise(resolve => { held = resolve; });
        held = null;
      }
      if (failNext) {
        failNext = false;
        return route.fulfill({...json({detail: '分页查询失败'}), status: 503});
      }
      return route.fulfill(response);
    }
    if (url.pathname.endsWith('/downloads/latest')) return route.fulfill(json(null));
    return route.fulfill(json({}));
  });
  const waitPage = async (number, pages, count = total) => {
    await page.waitForFunction(expected => document.querySelector('#lr-page-info').textContent === expected,
      `第 ${number} / ${pages} 页 (共 ${count} 单)`);
    await page.waitForFunction(() => document.querySelector('#lr-pagination').getAttribute('aria-busy') === 'false');
    assert.equal(await page.locator('#lr-pagination [aria-current=page]').innerText(), String(number));
  };
  const pageButton = number => page.locator(`#lr-pagination button[aria-label="第 ${number} 页"]`);
  const query = async keyword => {
    await page.locator('#lr-keyword').fill(keyword);
    await page.locator('#lr-filters button[type=submit]').click();
  };
  try {
    await page.goto('http://127.0.0.1:8301/?menus=locad-return-order');
    await waitPage(1, 32);
    assert.equal(await page.locator('#lr-body tr').count(), 50);
    assert.equal(await page.locator('#lr-prev').isDisabled(), true);
    await pageButton(3).click();
    await waitPage(3, 32);
    await page.locator('#lr-next').click();
    await waitPage(4, 32);
    await pageButton(32).click();
    await waitPage(32, 32);
    assert.equal(await page.locator('#lr-body tr').count(), 25);
    assert.equal(await page.locator('#lr-next').isDisabled(), true);
    await page.locator('#lr-prev').click();
    await waitPage(31, 32);
    await pageButton(1).click();
    await waitPage(1, 32);

    await page.evaluate(() => loadLocadReturnOrders(16));
    await waitPage(16, 32);
    assert.deepEqual(await page.locator('#lr-pagination button[aria-label^="第 "]').allTextContents(),
      ['1', '14', '15', '16', '17', '18', '32']);
    assert.equal(await page.locator('#lr-pagination span.page-link').count(), 2);
    await page.screenshot({path: path.resolve('data/locad_validation/pagination-desktop.png'), fullPage: true});

    holdNext = true;
    await page.locator('#lr-next').click();
    await page.waitForFunction(() => document.querySelector('#lr-pagination').getAttribute('aria-busy') === 'true');
    assert.equal(await page.locator('#lr-pagination button:not([disabled])').count(), 0);
    await page.waitForTimeout(50);
    assert.ok(held, 'The request must remain pending while controls are disabled');
    held();
    await waitPage(17, 32);

    await page.locator('#lr-page-size').selectOption('20');
    await waitPage(1, 79);
    assert.equal(await page.locator('#lr-body tr').count(), 20);
    await page.locator('#lr-status').selectOption('COMPLETED');
    await page.locator('#lr-warehouse').selectOption('2740');
    await query('TEST');
    await waitPage(1, 79);
    await pageButton(79).click();
    await waitPage(79, 79);
    assert.equal(requests.at(-1).keyword, 'TEST');
    assert.equal(requests.at(-1).status, 'COMPLETED');
    assert.equal(requests.at(-1).warehouse, '2740');
    assert.equal(requests.at(-1).page_size, '20');
    await query('ONE');
    await waitPage(1, 1, 1);
    assert.equal(await page.locator('#lr-prev').isDisabled(), true);
    assert.equal(await page.locator('#lr-next').isDisabled(), true);
    await query('NONE');
    await waitPage(1, 1, 0);
    assert.match(await page.locator('#lr-body').innerText(), /暂无符合条件/);
    assert.equal(await page.locator('#lr-next').isDisabled(), true);
    await page.getByRole('button', {name: '重置筛选', exact: true}).click();
    await waitPage(1, 79);
    assert.equal(requests.at(-1).keyword, undefined);
    assert.equal(requests.at(-1).status, undefined);
    assert.equal(requests.at(-1).warehouse, undefined);
    for (const [size, pages] of [['100', 16], ['200', 8], ['50', 32]]) {
      await page.locator('#lr-page-size').selectOption(size);
      await waitPage(1, pages);
      assert.equal(await page.locator('#lr-body tr').count(), Number(size));
    }

    await pageButton(32).click();
    await waitPage(32, 32);
    total = 60;
    await page.evaluate(() => loadLocadReturnOrders());
    await waitPage(2, 2);
    assert.equal(await page.locator('#lr-body tr').count(), 10);
    total = 1575;
    await page.evaluate(() => loadLocadReturnOrders(16));
    await waitPage(16, 32);

    failNext = true;
    await page.locator('#lr-next').click();
    await page.getByRole('button', {name: '重试', exact: true}).waitFor();
    assert.equal(await page.locator('#lr-next').isEnabled(), true);
    await page.getByRole('button', {name: '重试', exact: true}).click();
    await waitPage(17, 32);

    // A late response must not overwrite a newer query or its pagination state.
    holdNext = true;
    await page.evaluate(() => { void loadLocadReturnOrders(2); });
    await page.waitForTimeout(50);
    assert.ok(held);
    await page.evaluate(() => loadLocadReturnOrders(16));
    await waitPage(16, 32);
    const staleResponse = page.waitForResponse(response => {
      const url = new URL(response.url());
      return url.pathname.endsWith('/locad/return-orders') && url.searchParams.get('page') === '2';
    });
    held();
    await staleResponse;
    await waitPage(16, 32);
    assert.equal(await page.locator('#lr-body tr:first-child td:first-child').innerText(), '751');

    for (const width of [390, 320]) {
      await page.setViewportSize({width, height: 844});
      if (width >= 390) {
        assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 2), 'No page-wide overflow');
      }
      assert.ok(await page.locator('.lr-footer').evaluate(element => element.scrollWidth <= element.clientWidth + 2), 'Pagination stays within its container');
      const buttons = await page.locator('#lr-pagination button').evaluateAll(elements => elements.map(element => ({
        width: element.clientWidth, scroll: element.scrollWidth, rect: element.getBoundingClientRect().toJSON(),
      })));
      assert.ok(buttons.every(button => button.scroll <= button.width + 2), 'Page labels fit');
      for (let i = 1; i < buttons.length; i++) {
        const a = buttons[i - 1].rect, b = buttons[i].rect;
        assert.ok(b.top >= a.bottom - 1 || b.left >= a.right - 2, 'Page buttons must not overlap');
      }
      await page.screenshot({path: path.resolve(`data/locad_validation/pagination-mobile-${width}.png`), fullPage: true});
    }
    assert.deepEqual(errors, []);
    console.log('PASS: Locad pagination, first/last pages, ellipses, filters, page sizes, empty results, shrinking totals, loading, retry, stale responses and mobile layout');
  } finally {
    if (held) held();
    await browser.close();
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
