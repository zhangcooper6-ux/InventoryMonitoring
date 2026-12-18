let locadReturnPage = 1;
let locadReturnRequest = 0;
let locadReturnBusy = false;
let locadWatermarkRequest = 0;
let locadWatermarkPoll = null;
let locadDownloadTask = null;
let locadDownloadPoll = null;
let locadDownloadTimer = null;
let locadDownloadRecovery = null;
let locadDownloadPolling = false;
let locadDownloadStarting = false;
let locadDownloadGeneration = 0;
const lrActiveDownload = task => task && ['QUEUED', 'RUNNING'].includes(task.status);
const lrApi = '/api/reconcile/locad/return-orders';
const lrConfigApi = '/api/config/locad-return-orders/watermark';
const lrEl = id => document.getElementById(id);
const lrEscape = value => String(value ?? '-').replace(/[&<>"']/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]));

async function lrFetch(url, options) {
    const response = await fetch(url, options);
    const data = await response.json();
    if (!response.ok) throw new Error(typeof data.detail === 'string' ? data.detail : `请求失败 (${response.status})`);
    return data;
}

function lrKeywordTerms(value) {
    return [...new Set(value.split(/[\s,，;；]+/).filter(Boolean))];
}

function updateLocadReturnKeywordCount() {
    const input = lrEl('lr-keyword');
    const count = lrKeywordTerms(input.value).length;
    input.setCustomValidity(count > 200 ? '每次最多查询200个单号，请分批查询' : '');
    lrEl('lr-keyword-count').textContent = `${count} / 200`;
    lrEl('lr-keyword-count').className = `small text-${count > 200 ? 'danger' : 'muted'}`;
    return count <= 200;
}

function openLocadReturnKeywordModal() {
    lrEnsureModals();
    lrEl('lr-keyword-batch').value = lrKeywordTerms(lrEl('lr-keyword').value).join('\n');
    updateLocadReturnKeywordModal();
    bootstrap.Modal.getOrCreateInstance(lrEl('lr-keyword-modal')).show();
}

function updateLocadReturnKeywordModal() {
    const terms = lrKeywordTerms(lrEl('lr-keyword-batch').value);
    lrEl('lr-keyword-batch-count').textContent = `${terms.length} / 200`;
    lrEl('lr-keyword-batch-error').textContent = terms.length > 200 ? '每次最多查询200个单号，请分批查询' : '';
    return terms;
}

function submitLocadReturnKeywordModal() {
    const terms = updateLocadReturnKeywordModal();
    if (terms.length > 200) return;
    lrEl('lr-keyword').value = terms.join('\n');
    updateLocadReturnKeywordCount();
    bootstrap.Modal.getInstance(lrEl('lr-keyword-modal')).hide();
    loadLocadReturnOrders(1);
}

function lrParams() {
    const fields = {keyword: 'lr-keyword', sku: 'lr-sku', status: 'lr-status', warehouse: 'lr-warehouse',
        marketplace: 'lr-marketplace', time_field: 'lr-time-field', start_time: 'lr-start', end_time: 'lr-end'};
    const params = new URLSearchParams();
    for (const [key, id] of Object.entries(fields)) {
        const value = key === 'keyword' ? lrKeywordTerms(lrEl(id).value).join('\n') : lrEl(id).value.trim();
        if (value) params.set(key, value);
    }
    return params;
}

async function loadLocadReturnOrders(page = locadReturnPage) {
    if (!updateLocadReturnKeywordCount()) {
        lrEl('lr-keyword').reportValidity();
        return;
    }
    locadReturnPage = Math.max(1, page);
    const request = ++locadReturnRequest;
    const params = lrParams();
    params.set('page', locadReturnPage);
    params.set('page_size', lrEl('lr-page-size').value);
    setLocadReturnPaginationBusy(true);
    lrEl('lr-body').innerHTML = '<tr><td colspan="13" class="text-center text-muted py-5"><i class="fa-solid fa-spinner fa-spin me-2"></i>加载中...</td></tr>';
    try {
        const data = await lrFetch(`${lrApi}?${params}`);
        if (request !== locadReturnRequest) return;
        const pages = Math.max(1, Math.ceil(data.total / data.page_size));
        if (locadReturnPage > pages) return loadLocadReturnOrders(pages);
        lrEl('lr-source').textContent = `${data.source.supplier_name} · ${data.source.supplier_code} · LOCAD · Brand ${data.source.brand_id}`;
        const warehouseSelect = lrEl('lr-warehouse');
        const oldValue = warehouseSelect.value;
        warehouseSelect.innerHTML = '<option value="">全部仓库</option><option value="UNASSIGNED">尚未分配</option>' +
            data.source.warehouses.map(id => `<option value="${lrEscape(id)}">LOCAD-${lrEscape(id)}</option>`).join('');
        warehouseSelect.value = oldValue;
        lrEl('lr-count').textContent = `${data.total} 单`;
        lrEl('lr-quantities').textContent = `应收 ${data.expected_quantity} · 实收 ${data.received_quantity}`;
        renderLocadReturnPagination(data.total, locadReturnPage, data.page_size);
        lrEl('lr-body').innerHTML = data.items.length ? data.items.map(row => {
            const color = row.warehouse_status === 'COMPLETED' ? 'success' : ['CANCELLED', 'EXPIRED'].includes(row.warehouse_status) ? 'secondary' : 'primary';
            return `<tr><td class="font-monospace">${row.locad_id}</td><td>${lrEscape(row.original_order_number)}</td>
                <td>${lrEscape(row.marketplace_return_number)}</td><td>${lrEscape(row.wms_order_number)}</td>
                <td>${lrEscape(row.warehouse_name || (row.warehouse_id ? `LOCAD-${row.warehouse_id}` : '尚未分配'))}</td><td>${lrEscape(row.marketplace)}</td>
                <td><span class="badge bg-${color}-subtle text-${color}">${lrEscape(row.warehouse_status || '待分配')}</span>${row.refresh_error ? '<i class="fa-solid fa-triangle-exclamation text-warning ms-1" title="最近刷新失败"></i>' : ''}</td>
                <td class="text-end">${lrEscape(row.expected_quantity)}</td><td class="text-end">${lrEscape(row.received_quantity)}</td>
                <td class="lr-date">${lrEscape(row.created_datetime)}</td><td class="lr-date">${lrEscape(row.updated_datetime)}</td><td class="lr-date">${lrEscape(row.sync_time)}</td>
                <td><button class="btn btn-sm btn-outline-primary lr-icon" title="查看详情" aria-label="查看详情 ${row.locad_id}" onclick="openLocadReturnDetail(${row.locad_id})"><i class="fa-solid fa-eye"></i></button></td></tr>`;
        }).join('') : '<tr><td colspan="13" class="text-center text-muted py-5">暂无符合条件的退货订单</td></tr>';
        loadLocadReturnWatermarkBrief();
        if (!locadDownloadTask && !locadDownloadRecovery) {
            locadDownloadRecovery = recoverLocadDownload().finally(() => { locadDownloadRecovery = null; });
        }
    } catch (error) {
        if (request !== locadReturnRequest) return;
        lrEl('lr-body').innerHTML = `<tr><td colspan="13" class="text-center text-danger py-5">${lrEscape(error.message)} <button class="btn btn-sm btn-outline-secondary ms-2" onclick="loadLocadReturnOrders()">重试</button></td></tr>`;
    } finally {
        if (request === locadReturnRequest) setLocadReturnPaginationBusy(false);
    }
}

function setLocadReturnPaginationBusy(busy) {
    const pagination = lrEl('lr-pagination');
    pagination.setAttribute('aria-busy', String(busy));
    pagination.querySelectorAll('button').forEach(button => {
        button.disabled = busy || button.closest('.page-item').classList.contains('disabled');
    });
}

function renderLocadReturnPagination(total, currentPage, pageSize) {
    const totalPages = Math.max(1, Math.ceil(total / pageSize));
    lrEl('lr-page-info').textContent = `第 ${currentPage} / ${totalPages} 页 (共 ${total} 单)`;
    const pageButton = (page, label, {disabled = false, active = false, id = '', title = ''} = {}) =>
        `<li class="page-item${disabled ? ' disabled' : ''}${active ? ' active' : ''}"><button class="page-link"${id ? ` id="${id}"` : ''}${title ? ` title="${title}" aria-label="${title}"` : ` aria-label="第 ${page} 页"`}${active ? ' aria-current="page"' : ''}${disabled ? ' disabled' : ''} onclick="loadLocadReturnOrders(${page})">${label}</button></li>`;
    const ellipsis = '<li class="page-item disabled" aria-hidden="true"><span class="page-link">...</span></li>';
    const startPage = Math.max(1, currentPage - 2);
    const endPage = Math.min(totalPages, currentPage + 2);
    let html = pageButton(currentPage - 1, '<i class="fa-solid fa-chevron-left" aria-hidden="true"></i>', {id: 'lr-prev', title: '上一页', disabled: currentPage <= 1});
    if (startPage > 1) {
        html += pageButton(1, '1');
        if (startPage > 2) html += ellipsis;
    }
    for (let page = startPage; page <= endPage; page++) {
        html += pageButton(page, page, {active: page === currentPage});
    }
    if (endPage < totalPages) {
        if (endPage < totalPages - 1) html += ellipsis;
        html += pageButton(totalPages, totalPages);
    }
    html += pageButton(currentPage + 1, '<i class="fa-solid fa-chevron-right" aria-hidden="true"></i>', {id: 'lr-next', title: '下一页', disabled: currentPage >= totalPages});
    lrEl('lr-pagination').innerHTML = html;
}

function resetLocadReturnFilters() {
    lrEl('lr-filters').reset();
    updateLocadReturnKeywordCount();
    document.querySelector('.lr-orders').scrollLeft = 0;
    loadLocadReturnOrders(1);
}

function exportLocadReturns(detail) {
    if (!updateLocadReturnKeywordCount()) {
        lrEl('lr-keyword').reportValidity();
        return;
    }
    const params = lrParams();
    params.set('detail', detail);
    window.open(`${lrApi}/export?${params}`, '_blank');
}

async function loadLocadReturnWatermarkBrief() {
    const request = ++locadWatermarkRequest;
    try {
        const data = await lrFetch(lrConfigApi, {cache: 'no-store'});
        if (request !== locadWatermarkRequest) return null;
        for (const [id, value] of Object.entries({
            'lr-watermark': `创建时间水位线：${data.current_watermark || '尚未同步'}`,
            'lr-job-watermark': data.current_watermark || '未生成（待初次运行）',
            'lr-job-base': data.initial_base_time || '未设定（首次默认近7天）',
            'lr-job-source': `${data.supplier_code} · ${data.system_code} · Brand ${data.brand_id}`,
        })) if (lrEl(id)) lrEl(id).textContent = value;
        if (lrEl('lr-job-watermark-error')) lrEl('lr-job-watermark-error').hidden = true;
        return data;
    } catch (error) {
        if (request !== locadWatermarkRequest) return null;
        if (lrEl('lr-watermark')) lrEl('lr-watermark').textContent = `水位线读取失败：${error.message}`;
        if (lrEl('lr-job-watermark')) lrEl('lr-job-watermark').textContent = '读取失败';
        if (lrEl('lr-job-base')) lrEl('lr-job-base').textContent = '读取失败';
        if (lrEl('lr-job-watermark-error')) {
            lrEl('lr-job-watermark-error').textContent = error.message;
            lrEl('lr-job-watermark-error').hidden = false;
        }
        return null;
    }
}

function startLocadJobWatermarkRefresh() {
    loadLocadReturnWatermarkBrief();
    if (locadWatermarkPoll) return;
    locadWatermarkPoll = setInterval(() => {
        if (!lrEl('tab-scheduler')?.classList.contains('active')) {
            clearInterval(locadWatermarkPoll);
            locadWatermarkPoll = null;
            return;
        }
        if (!document.hidden) loadLocadReturnWatermarkBrief();
    }, 15000);
}

function lrEnsureModals() {
    if (lrEl('lr-download-modal')) return;
    document.body.insertAdjacentHTML('beforeend', `
        <div class="modal fade lr-modal" id="lr-keyword-modal" tabindex="-1" aria-labelledby="lr-keyword-title"><div class="modal-dialog modal-dialog-centered"><div class="modal-content">
        <div class="modal-header"><h5 class="modal-title" id="lr-keyword-title">批量查询Locad退货订单</h5><button type="button" class="btn-close" data-bs-dismiss="modal" aria-label="关闭"></button></div>
        <form onsubmit="event.preventDefault(); submitLocadReturnKeywordModal()"><div class="modal-body">
        <div class="lr-keyword-heading mb-1"><label for="lr-keyword-batch">单号 / 运单号 / Locad ID</label><span class="small text-muted" id="lr-keyword-batch-count" aria-live="polite">0 / 200</span></div>
        <textarea class="form-control form-control-sm font-monospace" id="lr-keyword-batch" rows="10" placeholder="每行一个，或用逗号、分号、空格分隔" oninput="updateLocadReturnKeywordModal()"></textarea>
        <div class="small text-danger mt-2" id="lr-keyword-batch-error" role="alert"></div>
        </div><div class="modal-footer"><button type="button" class="btn btn-outline-secondary" data-bs-dismiss="modal">取消</button><button type="submit" class="btn btn-primary"><i class="fa-solid fa-magnifying-glass me-1"></i>查询</button></div></form></div></div></div>
        <div class="modal fade lr-modal" id="lr-download-modal" tabindex="-1" aria-labelledby="lr-download-title"><div class="modal-dialog modal-dialog-centered"><div class="modal-content">
        <div class="modal-header"><h5 class="modal-title" id="lr-download-title">补拉Locad退货订单</h5><button class="btn-close" data-bs-dismiss="modal" aria-label="关闭"></button></div>
        <form onsubmit="event.preventDefault(); submitLocadDownload()"><div class="modal-body"><fieldset id="lr-download-fields">
        <div class="btn-group w-100 mb-3" role="group" aria-label="补拉范围"><input class="btn-check" type="radio" name="lr-download-mode" id="lr-mode-history" value="history" checked onchange="lrDownloadModeChanged()"><label class="btn btn-outline-primary" for="lr-mode-history">创建时间范围</label><input class="btn-check" type="radio" name="lr-download-mode" id="lr-mode-orders" value="orders" onchange="lrDownloadModeChanged()"><label class="btn btn-outline-primary" for="lr-mode-orders">指定单号</label></div>
        <div id="lr-download-dates"><div class="mb-3"><label for="lr-download-start">创建开始时间（北京时间）</label><input type="datetime-local" step="1" class="form-control" id="lr-download-start" required></div><div class="mb-3"><label for="lr-download-end">创建结束时间（北京时间）</label><input type="datetime-local" step="1" class="form-control" id="lr-download-end" required></div></div>
        <div id="lr-download-orders-group" hidden><label for="lr-download-orders">Locad ID / 原订单号 / 退货单号 / 运单号</label><textarea class="form-control" rows="5" id="lr-download-orders" placeholder="每行一个，最多50个"></textarea></div></fieldset>
        <section id="lr-download-progress" class="lr-download-progress mt-3" aria-live="polite" hidden>
        <div class="d-flex justify-content-between gap-2 mb-2"><strong id="lr-download-state"></strong><span class="text-muted small" id="lr-download-elapsed"></span></div>
        <div class="progress mb-2" role="progressbar" aria-label="订单下载进度" aria-valuemin="0" aria-valuemax="100" id="lr-download-bar-wrap"><div class="progress-bar progress-bar-striped progress-bar-animated" id="lr-download-bar"></div></div>
        <div id="lr-download-stage" class="small mb-2"></div><div id="lr-download-range" class="small text-muted mb-2"></div>
        <dl class="lr-download-counts mb-2"><div><dt>已获取</dt><dd id="lr-download-fetched">0</dd></div><div><dt>已入库</dt><dd id="lr-download-saved">0</dd></div><div><dt>其他仓跳过</dt><dd id="lr-download-skipped">0</dd></div></dl>
        <div id="lr-download-outcome" class="small" role="status"></div><div id="lr-download-connection" class="small text-warning mt-2"></div>
        </section><div id="lr-download-error" class="small text-danger mt-2" role="alert"></div>
        </div><div class="modal-footer"><button type="button" class="btn btn-outline-secondary" data-bs-dismiss="modal" id="lr-download-close">关闭</button><button type="button" class="btn btn-outline-primary" id="lr-download-continue" onclick="continueLocadDownload()" hidden><i class="fa-solid fa-forward-step me-1"></i>继续剩余范围</button><button type="submit" class="btn btn-primary lr-sync" id="lr-download-submit"><i class="fa-solid fa-cloud-arrow-down me-1"></i>下载</button></div></form></div></div></div>
        <div class="modal fade lr-modal" id="lr-watermark-modal" tabindex="-1" aria-labelledby="lr-wm-title"><div class="modal-dialog modal-dialog-centered"><div class="modal-content">
        <div class="modal-header"><h5 class="modal-title" id="lr-wm-title">Locad退货增量同步水位线</h5><button class="btn-close" data-bs-dismiss="modal" aria-label="关闭"></button></div>
        <form onsubmit="event.preventDefault(); saveLocadWatermark()"><div class="modal-body">
        <dl class="mb-3 small"><dt class="text-muted fw-normal">当前创建时间水位线（北京时间）</dt><dd class="font-monospace mt-1" id="lr-wm-current">-</dd></dl>
        <div class="mb-3"><label for="lr-wm-base">起始基准时间（北京时间）</label><input type="datetime-local" step="1" class="form-control" id="lr-wm-base"></div>
        <div class="row g-3 mb-3"><div class="col-6"><label for="lr-wm-buffer">重叠缓冲（秒）</label><input type="number" min="0" max="7200" class="form-control" id="lr-wm-buffer" required></div><div class="col-6"><label for="lr-wm-chunk">分片跨度（小时）</label><input type="number" min="0.01" max="168" step="0.01" class="form-control" id="lr-wm-chunk" required></div></div>
        <details><summary class="small text-muted">最近执行结果</summary><pre class="small mt-2 text-wrap" id="lr-wm-last"></pre></details><div id="lr-wm-error" class="small text-danger mt-2" role="alert"></div>
        </div><div class="modal-footer justify-content-between"><button type="button" class="btn btn-outline-danger" onclick="resetLocadWatermark()"><i class="fa-solid fa-rotate-left me-1"></i>重置到基准</button><button class="btn btn-primary" type="submit"><i class="fa-solid fa-floppy-disk me-1"></i>保存</button></div></form></div></div></div>
        <div class="modal fade lr-modal" id="lr-detail-modal" tabindex="-1" aria-labelledby="lr-detail-title"><div class="modal-dialog modal-xl modal-dialog-scrollable"><div class="modal-content"><div class="modal-header"><h5 class="modal-title" id="lr-detail-title">Locad退货详情</h5><button class="btn-close" data-bs-dismiss="modal" aria-label="关闭"></button></div><div class="modal-body" id="lr-detail-body"></div><div class="modal-footer"><button class="btn btn-outline-primary lr-sync" id="lr-detail-refresh"><i class="fa-solid fa-rotate me-1"></i>重新下载</button><button class="btn btn-secondary" data-bs-dismiss="modal">关闭</button></div></div></div></div>`);
}

const lrInputTime = value => (value || '').replace(' ', 'T');
function lrNowInput(daysAgo = 0) {
    return new Date(Date.now() + 8 * 3600000 - daysAgo * 86400000).toISOString().slice(0, 19);
}

async function openLocadDownloadModal() {
    lrEnsureModals();
    if (!locadDownloadTask) {
        if (!lrEl('lr-download-start').value) lrEl('lr-download-start').value = lrEl('lr-start').value || lrNowInput(7);
        lrEl('lr-download-end').value = lrEl('lr-end').value || lrNowInput();
    }
    lrEl('lr-download-error').textContent = '';
    bootstrap.Modal.getOrCreateInstance(lrEl('lr-download-modal')).show();
    await recoverLocadDownload();
    if (locadDownloadTask) renderLocadDownload();
}

function lrDownloadModeChanged() {
    const history = lrEl('lr-mode-history').checked;
    lrEl('lr-download-dates').hidden = !history;
    lrEl('lr-download-orders-group').hidden = history;
    lrEl('lr-download-start').required = history;
    lrEl('lr-download-end').required = history;
    lrEl('lr-download-orders').required = !history;
}

async function submitLocadDownload() {
    const history = lrEl('lr-mode-history').checked;
    const payload = history ? {mode: 'history', start_time: lrEl('lr-download-start').value, end_time: lrEl('lr-download-end').value, max_slices: 100}
        : {mode: 'orders', orders: lrEl('lr-download-orders').value};
    if (history && payload.start_time >= payload.end_time) {
        lrEl('lr-download-error').textContent = '开始时间必须早于结束时间';
        return;
    }
    await syncLocadReturns(payload, 'lr-download-error');
}

async function syncLocadReturns(payload = {mode: 'incremental'}, errorId = null) {
    if (locadReturnBusy) return null;
    lrEnsureModals();
    locadDownloadGeneration++;
    locadDownloadStarting = locadReturnBusy = true;
    clearInterval(locadDownloadPoll);
    clearInterval(locadDownloadTimer);
    setLocadDownloadControls(true);
    if (errorId) lrEl(errorId).textContent = '';
    lrEl('lr-download-progress').hidden = false;
    lrEl('lr-download-state').innerHTML = '<i class="fa-solid fa-spinner fa-spin me-1"></i>正在创建下载任务';
    lrEl('lr-download-state').className = 'text-primary';
    lrEl('lr-download-elapsed').textContent = '耗时 0分0秒';
    lrEl('lr-download-stage').textContent = '正在连接服务器';
    lrEl('lr-download-range').textContent = '';
    lrEl('lr-download-bar').style.width = '100%';
    lrEl('lr-download-bar').className = 'progress-bar bg-primary progress-bar-striped progress-bar-animated';
    lrEl('lr-download-bar-wrap').removeAttribute('aria-valuenow');
    for (const name of ['fetched', 'saved', 'skipped']) lrEl(`lr-download-${name}`).textContent = '0';
    lrEl('lr-download-continue').hidden = true;
    lrEl('lr-download-outcome').textContent = '';
    lrEl('lr-result').hidden = false;
    lrEl('lr-result').textContent = '正在创建Locad退货下载任务...';
    try {
        const task = await lrFetch(`${lrApi}/downloads`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)});
        locadDownloadStarting = false;
        adoptLocadDownload(task, true);
        return task;
    } catch (error) {
        locadDownloadStarting = false;
        await recoverLocadDownload();
        if (lrActiveDownload(locadDownloadTask)) return locadDownloadTask;
        locadReturnBusy = false;
        setLocadDownloadControls(false);
        lrEl('lr-download-state').textContent = '任务启动未确认';
        lrEl('lr-download-state').className = 'text-danger';
        lrEl('lr-download-bar').className = 'progress-bar bg-danger';
        lrEl('lr-download-outcome').textContent = error.message;
        lrEl('lr-result').className = 'small text-danger mb-2';
        lrEl('lr-result').textContent = error.message;
        if (errorId) lrEl(errorId).textContent = error.message;
        return null;
    }
}

function setLocadDownloadControls(busy) {
    document.querySelectorAll('.lr-sync').forEach(button => button.disabled = busy);
    if (!lrEl('lr-download-fields')) return;
    lrEl('lr-download-fields').disabled = busy;
    lrEl('lr-download-close').textContent = busy ? '后台运行' : '关闭';
    lrEl('lr-download-submit').innerHTML = busy ? '<i class="fa-solid fa-spinner fa-spin me-1"></i>下载中' : '<i class="fa-solid fa-cloud-arrow-down me-1"></i>下载';
}

function locadDownloadFraction(task) {
    if (task.status === 'SUCCEEDED') return 1;
    const p = task.progress;
    if (p.stage === 'refresh') return null;
    const fraction = Number(p.window_total) > 0 ? Math.min(1, (p.window_processed || 0) / p.window_total) : 0;
    if (p.mode === 'orders' && p.terms_total) return Math.min(.99, ((p.terms_completed || 0) + fraction) / p.terms_total);
    if (p.slices_total) return Math.min(.99, ((p.slices_completed || 0) + fraction) / p.slices_total);
    return null;
}

function renderLocadDownload() {
    if (!locadDownloadTask) return;
    const task = locadDownloadTask, p = task.progress || {}, result = task.result || {};
    const active = lrActiveDownload(task);
    const color = task.status === 'SUCCEEDED' ? 'success' : task.status === 'PARTIAL' ? 'warning' : active ? 'primary' : 'danger';
    const names = {QUEUED: '等待执行', RUNNING: '正在下载', SUCCEEDED: '下载完成', PARTIAL: '本轮已完成，仍有范围待下载', FAILED: '下载失败', INTERRUPTED: '下载已中断'};
    lrEl('lr-download-progress').hidden = false;
    lrEl('lr-download-state').className = `text-${color}`;
    lrEl('lr-download-state').innerHTML = `<i class="fa-solid ${active ? 'fa-spinner fa-spin' : task.status === 'SUCCEEDED' ? 'fa-circle-check' : 'fa-triangle-exclamation'} me-1"></i>${names[task.status] || task.status}`;
    const elapsed = Math.max(task.elapsed_seconds || 0, Math.floor(((task.finished_at ? Date.parse(task.finished_at) : Date.now()) - Date.parse(task.created_at)) / 1000));
    const fraction = locadDownloadFraction(task);
    lrEl('lr-download-elapsed').textContent = `${fraction == null ? '' : `${Math.round(fraction * 100)}% · `}耗时 ${Math.floor(elapsed / 60)}分${elapsed % 60}秒`;
    let stage = p.stage === 'queued' ? '任务已创建，等待下载' : '正在连接Locad';
    if (p.mode === 'orders') stage = `单号进度 ${p.terms_completed || 0} / ${p.terms_total || 0}${active && p.current_term ? `，当前 ${p.current_term}` : ''}`;
    else if (p.slices_total !== undefined) stage = `时间片进度 ${p.slices_completed || 0} / ${p.slices_total}${active && p.slice_number ? `，当前第 ${p.slice_number} 片` : ''}`;
    if (active && p.stage === 'download' && p.page_number) stage += ` · 第 ${p.page_number} 页，已处理 ${p.window_processed || 0}${p.window_total != null ? ` / ${p.window_total}` : ''} 单`;
    if (p.stage === 'refresh') stage = `刷新${p.refresh_group === 'terminal' ? '已完成' : '未完成'}旧单 ${p.refresh_processed || 0} / ${p.refresh_total || 0}，累计刷新 ${p.refreshed || 0} 单`;
    lrEl('lr-download-stage').textContent = stage;
    lrEl('lr-download-range').textContent = p.window_start ? `当前范围 ${p.window_start} 至 ${p.window_end}（北京时间）` : '';
    const bar = lrEl('lr-download-bar');
    bar.style.width = fraction == null ? '100%' : `${Math.round(fraction * 100)}%`;
    bar.className = `progress-bar bg-${color}${active ? ' progress-bar-striped progress-bar-animated' : ''}`;
    if (fraction == null) lrEl('lr-download-bar-wrap').removeAttribute('aria-valuenow');
    else lrEl('lr-download-bar-wrap').setAttribute('aria-valuenow', Math.round(fraction * 100));
    lrEl('lr-download-bar-wrap').setAttribute('aria-valuetext', stage);
    lrEl('lr-download-fetched').textContent = result.total_orders_fetched ?? p.orders_fetched ?? 0;
    lrEl('lr-download-saved').textContent = result.total_orders_saved ?? p.orders_saved ?? 0;
    lrEl('lr-download-skipped').textContent = result.skipped ?? p.skipped ?? 0;
    const summary = `已获取 ${result.total_orders_fetched ?? p.orders_fetched ?? 0} 次，已入库 ${result.total_orders_saved ?? p.orders_saved ?? 0} 次${p.refreshed ? `，旧单刷新 ${p.refreshed} 单` : ''}`;
    const outcome = active ? `最近更新 ${task.updated_at.slice(11, 19)}${p.current_order_id ? ` · 当前 Locad ID ${p.current_order_id}` : ''}` : result.message || (task.status === 'SUCCEEDED' ? `下载完成。${summary}` : task.status === 'PARTIAL' ? `已完成至 ${result.completed_through}，剩余范围可继续下载。` : '下载未完成，请重试。');
    lrEl('lr-download-outcome').className = `small text-${active ? 'muted' : color}`;
    lrEl('lr-download-outcome').textContent = outcome;
    const continueVisible = !active && task.request.mode === 'history' && Boolean(result.completed_through) && result.has_more;
    lrEl('lr-download-continue').hidden = !continueVisible;
    lrEl('lr-result').hidden = false;
    lrEl('lr-result').className = `small mb-2 text-${color}`;
    lrEl('lr-result').replaceChildren(document.createTextNode(`${names[task.status]} · ${summary} · ${stage} `));
    const link = document.createElement('button');
    link.className = 'btn btn-link btn-sm p-0';
    link.textContent = '查看下载进度';
    link.onclick = openLocadDownloadModal;
    lrEl('lr-result').append(link);
}

function adoptLocadDownload(task, fillForm = false) {
    lrEnsureModals();
    locadDownloadTask = task;
    locadReturnBusy = lrActiveDownload(task);
    if (fillForm) {
        const history = task.request.mode !== 'orders';
        lrEl('lr-mode-history').checked = history;
        lrEl('lr-mode-orders').checked = !history;
        lrEl('lr-download-start').value = lrInputTime(task.request.start_time) || lrNowInput(7);
        lrEl('lr-download-end').value = lrInputTime(task.request.end_time) || lrNowInput();
        lrEl('lr-download-orders').value = task.request.orders || '';
        lrDownloadModeChanged();
    }
    setLocadDownloadControls(locadReturnBusy);
    lrEl('lr-download-connection').textContent = '';
    renderLocadDownload();
    clearInterval(locadDownloadPoll);
    clearInterval(locadDownloadTimer);
    if (locadReturnBusy) {
        locadDownloadPoll = setInterval(pollLocadDownload, 1200);
        locadDownloadTimer = setInterval(renderLocadDownload, 1000);
        pollLocadDownload();
    }
}

async function pollLocadDownload() {
    if (locadDownloadPolling || !lrActiveDownload(locadDownloadTask)) return;
    locadDownloadPolling = true;
    const taskId = locadDownloadTask.id;
    try {
        const task = await lrFetch(`${lrApi}/downloads/${taskId}`);
        if (locadDownloadTask.id !== taskId) return;
        locadDownloadTask = task;
        lrEl('lr-download-connection').textContent = '';
        renderLocadDownload();
        if (!lrActiveDownload(task)) {
            clearInterval(locadDownloadPoll);
            clearInterval(locadDownloadTimer);
            locadReturnBusy = false;
            setLocadDownloadControls(false);
            await loadLocadReturnOrders();
            if (task.request.mode === 'orders' && /^\d+$/.test(task.request.orders || '') && lrEl('lr-detail-modal')?.classList.contains('show')) openLocadReturnDetail(task.request.orders);
        }
    } catch (error) {
        lrEl('lr-download-connection').textContent = `进度暂时获取失败，正在重试：${error.message}`;
    } finally { locadDownloadPolling = false; }
}

async function recoverLocadDownload() {
    if (locadDownloadStarting) return;
    const generation = locadDownloadGeneration;
    try {
        const task = await lrFetch(`${lrApi}/downloads/latest`);
        if (locadDownloadStarting || generation !== locadDownloadGeneration || !task) return;
        if (!locadDownloadTask || task.id !== locadDownloadTask.id || lrActiveDownload(task)) adoptLocadDownload(task, !locadDownloadTask || task.id !== locadDownloadTask.id);
    } catch (error) {
        if (lrEl('lr-download-connection')) lrEl('lr-download-connection').textContent = `最近任务读取失败：${error.message}`;
    }
}

function continueLocadDownload() {
    if (!locadDownloadTask?.result?.completed_through) return;
    const request = {...locadDownloadTask.request, start_time: locadDownloadTask.result.completed_through};
    syncLocadReturns(request, 'lr-download-error');
}

async function openLocadWatermarkModal() {
    lrEnsureModals();
    const modal = bootstrap.Modal.getOrCreateInstance(lrEl('lr-watermark-modal'));
    lrEl('lr-wm-error').textContent = '';
    try {
        const data = await lrFetch(lrConfigApi);
        lrEl('lr-wm-current').textContent = data.current_watermark || '尚未同步';
        lrEl('lr-wm-base').value = lrInputTime(data.initial_base_time || data.effective_start_time);
        lrEl('lr-wm-buffer').value = data.safety_buffer_seconds;
        lrEl('lr-wm-chunk').value = data.max_chunk_hours;
        try { lrEl('lr-wm-last').textContent = JSON.stringify(JSON.parse(data.last_result || '{}'), null, 2); }
        catch { lrEl('lr-wm-last').textContent = data.last_result || '暂无执行记录'; }
        modal.show();
    } catch (error) { alert(error.message); }
}

async function saveLocadWatermark() {
    try {
        await lrFetch(lrConfigApi, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({
            initial_base_time: lrEl('lr-wm-base').value || null, safety_buffer_seconds: Number(lrEl('lr-wm-buffer').value), max_chunk_hours: Number(lrEl('lr-wm-chunk').value),
        })});
        bootstrap.Modal.getInstance(lrEl('lr-watermark-modal')).hide();
        loadLocadReturnWatermarkBrief();
    } catch (error) { lrEl('lr-wm-error').textContent = error.message; }
}

async function resetLocadWatermark() {
    if (!confirm('将水位线重置到已保存的起始基准？下次增量任务会重新下载该基准之后的订单。')) return;
    try {
        const data = await lrFetch(`${lrConfigApi}/reset?to_base_time=true`, {method: 'POST'});
        lrEl('lr-wm-current').textContent = data.current_watermark || '尚未同步';
        loadLocadReturnWatermarkBrief();
    } catch (error) { lrEl('lr-wm-error').textContent = error.message; }
}

async function openLocadReturnDetail(id) {
    lrEnsureModals();
    lrEl('lr-detail-title').textContent = `Locad退货详情 #${id}`;
    lrEl('lr-detail-body').innerHTML = '<div class="text-muted text-center py-5">加载中...</div>';
    bootstrap.Modal.getOrCreateInstance(lrEl('lr-detail-modal')).show();
    lrEl('lr-detail-refresh').onclick = async () => {
        bootstrap.Modal.getInstance(lrEl('lr-detail-modal')).hide();
        lrEl('lr-detail-modal').addEventListener('hidden.bs.modal', async () => {
            await openLocadDownloadModal();
            await syncLocadReturns({mode: 'orders', orders: String(id)}, 'lr-download-error');
        }, {once: true});
    };
    try {
        const data = await lrFetch(`${lrApi}/${id}/details`);
        const row = data.order;
        const labels = {supplier_code: '供应商', system_code: '海外仓系统', brand_id: '品牌ID', original_order_number: '原订单号', marketplace_return_number: '平台退货单号', wms_order_number: '仓库退货单号',
            warehouse_name: '仓库', warehouse_id: '仓库ID', marketplace: '店铺', marketplace_status: '平台状态', mapped_status: '映射状态', warehouse_status: '仓库状态', tracking_numbers: '运单号', expected_quantity: '应收数量', received_quantity: '实收数量',
            created_datetime: '创建时间（北京时间）', updated_datetime: '更新时间（北京时间）', return_completed_on: '完成时间（北京时间）', sync_time: '同步时间（北京时间）', refresh_error: '最近刷新错误'};
        let html = '<dl class="lr-detail-meta">' + Object.entries(labels).map(([key, label]) => `<div><dt>${label}</dt><dd>${lrEscape(row[key])}</dd></div>`).join('') + '</dl>';
        const table = (items, title, fields) => `<h6 class="pt-3 border-top">${title} <span class="text-muted small">${items.length} 项</span></h6><div class="table-responsive mb-3"><table class="table table-sm lr-detail-table"><thead class="table-light"><tr>${fields.map(f => `<th>${f[1]}</th>`).join('')}</tr></thead><tbody>${items.length ? items.map(item => `<tr>${fields.map(f => `<td>${lrEscape(item[f[0]])}</td>`).join('')}</tr>`).join('') : `<tr><td colspan="${fields.length}" class="text-muted text-center py-3">暂无明细</td></tr>`}</tbody></table></div>`;
        html += table(data.marketplace_items, '平台退货明细', [['line_id','明细ID'],['sku','SKU'],['sku_type','SKU类型'],['return_quantity','申请退货数量'],['status','平台状态'],['tracking_status','物流状态'],['return_reason','退货原因']]);
        html += table(data.warehouse_items, '仓库收货明细', [['line_id','明细ID'],['sku','SKU'],['sku_type','SKU类型'],['purchased_quantity','原购数量'],['received_quantity','实收数量'],['cost_price','成本单价'],['currency','币种'],['return_reason','退货原因']]);
        html += '<details class="border-top pt-3"><summary class="small">原始接口报文</summary><pre class="mt-2" id="lr-raw"></pre></details>';
        lrEl('lr-detail-body').innerHTML = html;
        lrEl('lr-raw').textContent = JSON.stringify(data.raw_data, null, 2);
    } catch (error) { lrEl('lr-detail-body').textContent = error.message; }
}
