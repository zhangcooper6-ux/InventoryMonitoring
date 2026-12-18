const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

(async () => {
  const html = fs.readFileSync('static/index.html', 'utf8');
  const start = html.indexOf('async function loadMabangOrderWatermarkBrief()');
  const end = html.indexOf('async function openMabangOrderWatermarkModal()', start);
  assert.ok(start > 0 && end > start);
  const ids = ['mborder-job-watermark-disp', 'mborder-job-base-disp', 'mborder-job-progress', 'mborder-job-error'];
  const elements = Object.fromEntries(ids.map(id => [id, {textContent: '', innerText: ''}]));
  let data = {
    current_watermark: '2026-11-30 20:55:00', initial_base_time: '2026-09-01 00:00:00',
    max_chunk_hours: 0.25, safety_buffer_seconds: 600, lag_seconds: 46800, sync_running: true,
    progress: {status: 'RUNNING', phase: 'SAVING', order_status: '3', page: 8,
      window_start: '2026-11-30 20:45:00', window_end: '2026-11-30 21:10:00',
      orders_fetched: 800, orders_saved: 700, api_seconds: 12.5, save_seconds: 94.2,
      heartbeat_at: '2026-12-01 09:45:00'},
  };
  const context = vm.createContext({console, document: {getElementById: id => elements[id]},
    fetch: async url => {
      assert.equal(url, '/api/config/mabang-orders/watermark');
      return {ok: true, json: async () => data};
    }});
  vm.runInContext(html.slice(start, end), context);
  const render = () => vm.runInContext('loadMabangOrderWatermarkBrief()', context);
  await render();
  assert.equal(elements[ids[0]].innerText, data.current_watermark);
  assert.match(elements[ids[2]].textContent, /落后 13 小时 0 分钟/);
  assert.match(elements[ids[2]].textContent, /切片 15 分钟 · 重叠 600 秒/);
  assert.match(elements[ids[2]].textContent, /入库中；订单状态 3 · 第 8 页/);
  assert.match(elements[ids[2]].textContent, /已拉 800 单 · 已存 700 单/);
  assert.match(elements[ids[2]].textContent, /接口 12.5s · 入库 94.2s/);
  data.sync_running = false;
  await render();
  assert.match(elements[ids[2]].textContent, /上次任务已中断/);
  data.progress = {...data.progress, status: 'FAILED', phase: 'FAILED', error: '第 8 页入库失败'};
  await render();
  assert.equal(elements[ids[3]].textContent, '第 8 页入库失败');
  data.progress = {...data.progress, status: 'SUCCESS', phase: 'FINISHED'};
  await render();
  assert.equal(elements[ids[3]].textContent, '');
  assert.match(elements[ids[2]].textContent, /已完成/);
  data = {...data, initial_base_time: '', progress: {}, safety_buffer_seconds: 0};
  await render();
  assert.match(elements[ids[1]].innerText, /0.25小时/);
  assert.match(elements[ids[2]].textContent, /重叠 0 秒/);
  console.log('PASS: sales-order progress renders actual slice, lag, page, save counts, timings, interruption, failure and completion');
})().catch(error => {console.error(error); process.exitCode = 1;});
