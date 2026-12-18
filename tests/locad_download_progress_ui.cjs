const { chromium } = require('playwright');
const assert = require('node:assert/strict');
const path = require('node:path');

(async () => {
  const browser = await chromium.launch({headless: true, channel: 'msedge'});
  const page = await browser.newPage({viewport: {width: 1440, height: 1000}});
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  let task = null;
  let phase = 'running';
  let posts = 0;
  let temporaryError = false;
  let rejectStart = true;
  const json = value => ({status: 200, contentType: 'application/json', body: JSON.stringify(value)});
  await page.route('**/api/reconcile/locad/return-orders/downloads**', async route => {
    const request = route.request();
    if (request.method() === 'POST') {
      if (rejectStart) return route.fulfill({status: 409, contentType: 'application/json', body: JSON.stringify({detail: '其他进程正在同步 Locad 退货或修改水位线'})});
      posts++;
      task = {id: `progress-test-${posts}`, status: 'QUEUED', request: request.postDataJSON(), progress: {stage: 'queued'}, result: null,
        created_at: new Date().toISOString(), updated_at: new Date().toISOString(), finished_at: null, elapsed_seconds: 0};
      return route.fulfill({...json(task), status: 202});
    }
    if (request.url().endsWith('/latest')) return route.fulfill(json(task));
    if (temporaryError) return route.fulfill({status: 503, contentType: 'application/json', body: JSON.stringify({detail: '暂时无法查询'})});
    task.status = phase === 'running' ? 'RUNNING' : phase === 'partial' ? 'PARTIAL' : phase === 'failed' ? 'FAILED' : 'SUCCEEDED';
    task.progress = {stage: 'download', mode: 'history', slices_total: 4, slices_completed: phase === 'complete' ? 4 : 1,
      slice_number: 2, window_start: '2026-11-10 00:00:00', window_end: '2026-11-11 00:00:00', window_processed: 5, window_total: 10,
      page_number: 1, orders_fetched: 15, orders_saved: 10, skipped: 0};
    task.updated_at = new Date().toISOString();
    task.result = phase === 'running' ? null : {success: phase !== 'failed', total_orders_fetched: 15, total_orders_saved: 10, skipped: 0,
      has_more: phase === 'partial', completed_through: '2026-11-10 00:00:00', message: phase === 'failed' ? 'Locad接口失败，请重试' : undefined};
    if (phase !== 'running') task.finished_at = new Date().toISOString();
    await route.fulfill(json(task));
  });
  try {
    await page.goto('http://127.0.0.1:8301/?menus=locad-return-order');
    await page.waitForFunction(() => document.querySelector('#lr-body button'));
    await page.evaluate(() => openLocadDownloadModal());
    await page.locator('#lr-download-modal').waitFor({state: 'visible'});
    await page.locator('#lr-download-start').fill('2026-11-09T00:00');
    await page.locator('#lr-download-end').fill('2026-11-13T00:00');
    await page.locator('#lr-download-submit').click();
    await page.waitForFunction(() => document.querySelector('#lr-download-error').textContent.includes('其他进程正在同步'));
    assert.equal(await page.locator('#lr-download-submit').isEnabled(), true);
    assert.equal(posts, 0);
    rejectStart = false;
    await page.locator('#lr-download-submit').click();
    await page.waitForFunction(() => document.querySelector('#lr-download-stage').textContent.includes('1 / 4'));
    assert.equal(await page.locator('#lr-download-submit').isDisabled(), true);
    assert.equal(await page.locator('#lr-download-start').isDisabled(), true);
    assert.equal(await page.locator('#lr-download-bar-wrap').getAttribute('aria-valuenow'), '38');
    assert.equal(await page.locator('#lr-download-fetched').innerText(), '15');
    assert.equal(await page.locator('#lr-download-saved').innerText(), '10');
    await page.screenshot({path: path.resolve('data/locad_validation/download-running-desktop.png')});
    temporaryError = true;
    await page.waitForFunction(() => document.querySelector('#lr-download-connection').textContent.includes('正在重试'));
    assert.equal(await page.locator('#lr-download-submit').isDisabled(), true);
    temporaryError = false;
    await page.waitForFunction(() => document.querySelector('#lr-download-connection').textContent === '');
    await page.locator('#lr-download-close').click();
    await page.locator('#lr-download-modal').waitFor({state: 'hidden'});
    await page.reload();
    await page.waitForFunction(() => locadDownloadTask?.status === 'RUNNING');
    await page.locator('#lr-result button').click();
    await page.locator('#lr-download-modal').waitFor({state: 'visible'});
    await page.waitForFunction(() => getComputedStyle(document.querySelector('#lr-download-modal')).opacity === '1' && getComputedStyle(document.querySelector('#lr-download-modal .modal-dialog')).transform === 'none');
    assert.equal(posts, 1, 'Reload must resume progress without starting another download');
    await page.setViewportSize({width: 390, height: 844});
    await page.screenshot({path: path.resolve('data/locad_validation/download-running-mobile.png')});
    assert.ok(await page.locator('#lr-download-modal .modal-content').evaluate(el => el.scrollWidth <= el.clientWidth + 2));
    phase = 'partial';
    await page.waitForFunction(() => locadDownloadTask?.status === 'PARTIAL' && !locadReturnBusy);
    assert.match(await page.locator('#lr-download-state').innerText(), /仍有范围待下载/);
    assert.equal(await page.locator('#lr-download-continue').isVisible(), true);
    phase = 'running';
    await page.locator('#lr-download-continue').click();
    await page.waitForFunction(() => locadDownloadTask?.status === 'RUNNING');
    assert.equal(task.request.start_time, '2026-11-10 00:00:00');
    phase = 'failed';
    await page.waitForFunction(() => locadDownloadTask?.status === 'FAILED' && !locadReturnBusy);
    assert.match(await page.locator('#lr-download-outcome').innerText(), /Locad接口失败/);
    assert.equal(await page.locator('#lr-download-submit').isEnabled(), true);
    await page.locator('#lr-download-submit').click();
    phase = 'complete';
    await page.waitForFunction(() => locadDownloadTask?.status === 'SUCCEEDED' && !locadReturnBusy);
    assert.equal(await page.locator('#lr-download-modal').isVisible(), true);
    assert.match(await page.locator('#lr-download-state').innerText(), /下载完成/);
    assert.equal(await page.locator('#lr-download-bar-wrap').getAttribute('aria-valuenow'), '100');
    await page.waitForFunction(() => document.querySelector('#lr-download-bar').getBoundingClientRect().width >= document.querySelector('#lr-download-bar-wrap').getBoundingClientRect().width - 1);
    await page.screenshot({path: path.resolve('data/locad_validation/download-complete-mobile.png')});
    assert.deepEqual(errors, []);
    console.log('PASS: live progress, committed counts, duplicate-submit prevention, polling retry, reload recovery, partial continuation, failure, completion and mobile layout');
  } finally {await browser.close();}
})().catch(error => {console.error(error); process.exitCode = 1;});
