const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

(async () => {
  const elements = new Map();
  const element = id => {
    if (!elements.has(id)) elements.set(id, {
      value: '', textContent: '', innerHTML: '', className: '', validation: '',
      setCustomValidity(value) { this.validation = value; },
      reportValidity() { this.reported = true; },
      setAttribute() {}, querySelectorAll() { return []; },
    });
    return elements.get(id);
  };
  const fields = ['lr-keyword', 'lr-sku', 'lr-status', 'lr-warehouse', 'lr-marketplace', 'lr-time-field', 'lr-start', 'lr-end'];
  const requests = [], exports = [], modal = {shown: false, show() {this.shown = true;}, hide() {this.shown = false;}};
  element('lr-page-size').value = '20';
  element('lr-filters').reset = () => fields.forEach(id => {element(id).value = '';});
  const context = vm.createContext({console, URLSearchParams, Set, document: {
    getElementById: element, querySelector: () => ({scrollLeft: 0}),
  }, bootstrap: {Modal: {getOrCreateInstance: () => modal, getInstance: () => modal}},
  window: {open: url => exports.push(new URL(url, 'http://test'))},
  fetch: async url => {
    const parsed = new URL(url, 'http://test');
    requests.push(parsed);
    return {ok: true, json: async () => ({total: 0, page: Number(parsed.searchParams.get('page')), page_size: 20,
      expected_quantity: 0, received_quantity: 0, items: [],
      source: {supplier_name: 'Locad', supplier_code: 'SUP_LOCAD_01', brand_id: 3106, warehouses: ['2740']}})};
  }});
  vm.runInContext(fs.readFileSync('static/locad_returns.js', 'utf8'), context);
  vm.runInContext('loadLocadReturnWatermarkBrief = async () => {}; recoverLocadDownload = async () => {};', context);
  element('lr-keyword').value = 'ORD-1\r\nRET-2，TRACK-3;123；ORD-1\t';
  vm.runInContext('updateLocadReturnKeywordCount()', context);
  assert.equal(element('lr-keyword-count').textContent, '4 / 200');
  await vm.runInContext('loadLocadReturnOrders(1)', context);
  assert.equal(requests.at(-1).searchParams.get('keyword'), 'ORD-1\nRET-2\nTRACK-3\n123');
  element('lr-status').value = 'COMPLETED';
  await vm.runInContext('loadLocadReturnOrders(2)', context);
  assert.equal(requests.at(-1).searchParams.get('keyword'), 'ORD-1\nRET-2\nTRACK-3\n123');
  assert.equal(requests.at(-1).searchParams.get('status'), 'COMPLETED');
  vm.runInContext('exportLocadReturns(false); exportLocadReturns(true)', context);
  assert.deepEqual(exports.map(url => url.searchParams.get('detail')), ['false', 'true']);
  assert.ok(exports.every(url => url.searchParams.get('keyword') === 'ORD-1\nRET-2\nTRACK-3\n123'));

  vm.runInContext('openLocadReturnKeywordModal()', context);
  assert.equal(modal.shown, true);
  assert.equal(element('lr-keyword-batch').value, 'ORD-1\nRET-2\nTRACK-3\n123');
  element('lr-keyword-batch').value = Array.from({length: 201}, (_, i) => `ORDER-${i}`).join('\n');
  vm.runInContext('submitLocadReturnKeywordModal()', context);
  assert.match(element('lr-keyword-batch-error').textContent, /最多查询200/);
  assert.equal(modal.shown, true);
  element('lr-keyword-batch').value = 'RET-NEW,RET-NEW\n987';
  vm.runInContext('submitLocadReturnKeywordModal()', context);
  assert.equal(element('lr-keyword').value, 'RET-NEW\n987');
  assert.equal(element('lr-keyword-count').textContent, '2 / 200');
  assert.equal(modal.shown, false);
  assert.equal(requests.at(-1).searchParams.get('page'), '1');

  const queryCount = requests.length, exportCount = exports.length;
  element('lr-keyword').value = Array.from({length: 201}, (_, i) => `ORDER-${i}`).join(',');
  await vm.runInContext('loadLocadReturnOrders(1)', context);
  vm.runInContext('exportLocadReturns(false)', context);
  assert.equal(requests.length, queryCount);
  assert.equal(exports.length, exportCount);
  assert.match(element('lr-keyword').validation, /最多查询200/);
  vm.runInContext('resetLocadReturnFilters()', context);
  assert.equal(element('lr-keyword-count').textContent, '0 / 200');
  assert.equal(element('lr-keyword').validation, '');
  assert.equal(requests.at(-1).searchParams.has('keyword'), false);
  console.log('PASS: bulk separators and deduplication, count, modal apply, pagination, status, both exports, 200-term guard and reset');
})().catch(error => {console.error(error); process.exitCode = 1;});
