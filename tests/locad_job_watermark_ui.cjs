const { chromium } = require('playwright');
const assert = require('node:assert/strict');
const path = require('node:path');

(async () => {
  const browser = await chromium.launch({headless: true, channel: 'msedge'});
  const page = await browser.newPage({viewport: {width: 1440, height: 1000}});
  const errors = [];
  let reads = 0, triggers = 0, failRead = false, failScheduler = false, rejectSave = false;
  let holdNext = false, held = null, saved = null;
  let config = {supplier_code: 'SUP_LOCAD_01', system_code: 'LOCAD', brand_id: 3106,
    initial_base_time: '2026-10-26 06:00:00', current_watermark: '2026-11-19 10:08:00',
    effective_start_time: '2026-11-19 10:08:00', safety_buffer_seconds: 600, max_chunk_hours: 24, last_result: null};
  const json = value => ({status: 200, contentType: 'application/json', body: JSON.stringify(value)});
  page.on('pageerror', error => errors.push(error.message));
  page.on('dialog', dialog => dialog.accept());
  await page.addInitScript(() => {
    const original = window.setInterval;
    window.setInterval = (callback, delay, ...args) => original(callback, delay === 15000 ? 200 : delay, ...args);
  });
  await page.route('**/api/**', async route => {
    const request = route.request(), url = new URL(request.url());
    if (url.pathname === '/api/config/locad-return-orders/watermark') {
      if (request.method() === 'POST') {
        if (rejectSave) return route.fulfill({...json({detail: 'Locad退货同步正在执行，请稍后重试'}), status: 409});
        saved = request.postDataJSON();
        const base = saved.initial_base_time.replace('T', ' ');
        config = {...config, ...saved, initial_base_time: base.length === 16 ? `${base}:00` : base};
        return route.fulfill(json(config));
      }
      reads++;
      const snapshot = {...config};
      if (holdNext) {
        holdNext = false;
        await new Promise(resolve => { held = resolve; });
        held = null;
      }
      if (failRead) return route.fulfill({...json({detail: '水位线服务暂不可用'}), status: 503});
      return route.fulfill(json(snapshot));
    }
    if (url.pathname === '/api/config/locad-return-orders/watermark/reset') {
      config.current_watermark = config.initial_base_time;
      return route.fulfill(json(config));
    }
    if (url.pathname === '/api/config/scheduler-jobs/sync_locad_return_orders/trigger') {
      triggers++;
      config.current_watermark = '2026-11-19 10:30:00';
      return route.fulfill(json({message: '任务已触发'}));
    }
    if (url.pathname === '/api/config/scheduler-status') {
      if (failScheduler) return route.fulfill({...json({detail: '调度状态暂不可用'}), status: 503});
      return route.fulfill(json({enable_scheduler: false, jobs: [{key: 'sync_locad_return_orders',
        id: 'locad_return_orders_sync_job', name: 'Locad退货单增量同步', enabled: true,
        cron: '*/15 * * * *', status: 'DISABLED', next_run_time: '-'}]}));
    }
    if (url.pathname === '/api/reconcile/locad/return-orders') {
      return route.fulfill(json({total: 0, items: [], page: 1, page_size: 50, expected_quantity: 0, received_quantity: 0,
        source: {...config, supplier_name: 'Locad', warehouses: ['2740']}}));
    }
    if (url.pathname.endsWith('/downloads/latest')) return route.fulfill(json(null));
    return route.fulfill(json({}));
  });
  const waitValue = async (id, value) => page.waitForFunction(([id, value]) => document.getElementById(id).textContent === value, [id, value]);
  const closeModal = async () => {
    await page.locator('#lr-watermark-modal .btn-close').click();
    await page.locator('#lr-watermark-modal').waitFor({state: 'hidden'});
    await page.locator('.modal-backdrop').waitFor({state: 'detached'});
  };
  try {
    await page.goto('http://127.0.0.1:8301/?menus=scheduler,locad-return-order');
    await waitValue('lr-job-watermark', config.current_watermark);
    await waitValue('lr-job-base', config.initial_base_time);
    const card = page.locator('.card').filter({has: page.locator('#job-switch-sync_locad_return_orders')});
    assert.match(await card.innerText(), /增量同步水位线/);
    assert.match(await card.innerText(), /当前水位线:/);
    assert.match(await card.innerText(), /起始基准:/);
    assert.match(await card.innerText(), /创建时间 · 北京时间/);
    assert.match(await page.locator('#lr-job-source').innerText(), /SUP_LOCAD_01.*LOCAD.*3106/);

    config.current_watermark = '2026-11-19 10:15:00';
    await waitValue('lr-job-watermark', config.current_watermark);
    for (const width of [1440, 1024, 390]) {
      await page.setViewportSize({width, height: 1000});
      await card.scrollIntoViewIfNeeded();
      assert.ok(await card.evaluate(element => element.scrollWidth <= element.clientWidth + 2), `Job content fits at ${width}px`);
      const buttons = await card.locator('button').evaluateAll(elements => elements.map(element => ({width: element.clientWidth, scroll: element.scrollWidth})));
      assert.ok(buttons.every(button => button.scroll <= button.width + 2), `Job controls fit at ${width}px`);
      await card.screenshot({path: path.resolve(`data/locad_validation/job-watermark-${width}.png`)});
    }
    await page.setViewportSize({width: 1440, height: 1000});
    await page.getByRole('button', {name: '配置Locad基准/重置', exact: true}).click();
    await page.locator('#lr-watermark-modal').waitFor({state: 'visible'});
    assert.equal(await page.locator('#lr-wm-current').innerText(), config.current_watermark);
    assert.equal(await page.inputValue('#lr-wm-base'), '2026-10-26T06:00');
    await page.locator('#lr-wm-base').fill('2026-10-25T06:00');
    await page.locator('#lr-wm-buffer').fill('0');
    await page.locator('#lr-watermark-modal button[type=submit]').click();
    await page.locator('#lr-watermark-modal').waitFor({state: 'hidden'});
    await page.locator('.modal-backdrop').waitFor({state: 'detached'});
    await waitValue('lr-job-base', '2026-10-25 06:00:00');
    await waitValue('lr-job-watermark', '2026-11-19 10:15:00');
    assert.equal(saved.safety_buffer_seconds, 0);
    assert.equal(saved.current_watermark, undefined, 'Saving a base must not overwrite the current watermark');
    await page.getByRole('button', {name: '配置Locad基准/重置', exact: true}).click();
    await page.locator('#lr-watermark-modal button').filter({hasText: '重置到基准'}).click();
    await waitValue('lr-wm-current', config.initial_base_time);
    await waitValue('lr-job-watermark', config.initial_base_time);
    rejectSave = true;
    await page.locator('#lr-watermark-modal button[type=submit]').click();
    await waitValue('lr-wm-error', 'Locad退货同步正在执行，请稍后重试');
    assert.equal(await page.locator('#lr-watermark-modal').isVisible(), true);
    await closeModal();

    await card.getByRole('button', {name: '立即单独执行一次'}).click();
    await waitValue('lr-job-watermark', '2026-11-19 10:30:00');
    assert.equal(triggers, 1);
    failRead = true;
    await page.getByRole('button', {name: '刷新Locad水位线', exact: true}).click();
    await waitValue('lr-job-watermark', '读取失败');
    await waitValue('lr-job-base', '读取失败');
    assert.equal(await page.locator('#lr-job-watermark-error').isVisible(), true);
    failRead = false;
    await page.getByRole('button', {name: '刷新Locad水位线', exact: true}).click();
    await waitValue('lr-job-watermark', config.current_watermark);
    assert.equal(await page.locator('#lr-job-watermark-error').isHidden(), true);

    config = {...config, current_watermark: '', initial_base_time: '', effective_start_time: '2026-11-12 12:00:00'};
    await page.getByRole('button', {name: '刷新Locad水位线', exact: true}).click();
    await waitValue('lr-job-watermark', '未生成（待初次运行）');
    await waitValue('lr-job-base', '未设定（首次默认近7天）');
    await page.evaluate(() => openOrSwitchTab('locad-return-order'));
    await page.waitForFunction(() => locadWatermarkPoll === null);
    await page.waitForTimeout(250);
    const readsWhenInactive = reads;
    await page.waitForTimeout(450);
    assert.equal(reads, readsWhenInactive, 'No job polling after leaving the scheduler');
    config = {...config, current_watermark: '2026-11-19 11:00:00', initial_base_time: '2026-10-26 06:00:00'};
    failScheduler = true;
    await page.evaluate(() => openOrSwitchTab('scheduler'));
    await waitValue('lr-job-watermark', config.current_watermark);
    await waitValue('lr-job-base', config.initial_base_time);

    // An older read must not replace a newer watermark or error state.
    holdNext = true;
    await page.evaluate(() => { void loadLocadReturnWatermarkBrief(); });
    await page.waitForTimeout(50);
    assert.ok(held);
    config.current_watermark = '2026-11-19 11:15:00';
    await page.evaluate(() => loadLocadReturnWatermarkBrief());
    await waitValue('lr-job-watermark', config.current_watermark);
    held();
    await page.waitForTimeout(100);
    await waitValue('lr-job-watermark', config.current_watermark);
    assert.deepEqual(errors, []);
    console.log('PASS: Locad job watermark, real configuration fields, polling, base save/reset, busy response, manual execution refresh, failures, unset state and responsive layout');
  } finally {
    if (held) held();
    await browser.close();
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
