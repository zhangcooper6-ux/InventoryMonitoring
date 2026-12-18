let mvsPage = 1;
let mvsRequest = 0;
let mvsController = null;
let mvsFilters = new URLSearchParams();
let mvsExportFilters = new URLSearchParams();
let mvsLoading = false;
let mvsExporting = false;
let mvsHasRows = false;
const mvsApi = '/api/reconcile/mabang-virtual-skus';
const mvsEl = id => document.getElementById(id);
const mvsEscape = value => String(value ?? '-').replace(/[&<>"']/g, char => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[char]));

function mvsReadFilters() {
    const params = new URLSearchParams();
    for (const [key, id] of [['virtual_sku', 'mvs-virtual-sku'], ['stock_sku', 'mvs-stock-sku'], ['name', 'mvs-name']]) {
        const value = mvsEl(id).value.trim();
        if (value) params.set(key, value);
    }
    return params;
}

function mvsUpdateControls() {
    mvsEl('mvs-export').disabled = mvsLoading || mvsExporting || !mvsHasRows;
    mvsEl('mvs-pagination').setAttribute('aria-busy', String(mvsLoading));
    mvsEl('mvs-pagination').querySelectorAll('button').forEach(button => {
        button.disabled = mvsLoading || button.closest('.page-item').classList.contains('disabled');
    });
}

async function loadMabangVirtualSkus(page = mvsPage, applyFilters = false) {
    if (applyFilters) mvsFilters = mvsReadFilters();
    mvsPage = Math.max(1, page);
    const request = ++mvsRequest;
    mvsController?.abort();
    mvsController = new AbortController();
    mvsLoading = true;
    mvsUpdateControls();
    mvsEl('mvs-body').innerHTML = '<tr><td colspan="5" class="text-center text-muted py-5"><i class="fa-solid fa-spinner fa-spin me-2"></i>加载中...</td></tr>';
    try {
        const response = await fetch(`${mvsApi}/query`, {
            method: 'POST', headers: {'Content-Type': 'application/json'}, signal: mvsController.signal,
            body: JSON.stringify({...Object.fromEntries(mvsFilters), page: mvsPage, page_size: Number(mvsEl('mvs-page-size').value)}),
        });
        const data = await response.json();
        if (request !== mvsRequest) return;
        if (!response.ok) throw new Error(typeof data.detail === 'string' ? data.detail : `查询失败 (${response.status})`);
        const pages = Math.max(1, Math.ceil(data.total / data.page_size));
        if (mvsPage > pages) return loadMabangVirtualSkus(pages);
        mvsHasRows = data.total > 0;
        mvsExportFilters = new URLSearchParams(mvsFilters);
        mvsEl('mvs-export-error').hidden = true;
        mvsEl('mvs-total').textContent = `共 ${data.total} 条关联`;
        mvsRenderPagination(data.total, data.page_size);
        mvsEl('mvs-body').innerHTML = data.items.length ? data.items.map(row => `<tr>
            <td class="font-monospace text-primary">${mvsEscape(row.virtual_sku)}</td>
            <td class="font-monospace">${mvsEscape(row.stock_sku)}</td>
            <td>${mvsEscape(row.name_cn || row.name_en || '-')}</td><td>${mvsEscape(row.name_en || '-')}</td>
            <td class="mvs-date text-muted">${mvsEscape(row.sync_time?.replace('T', ' ').slice(0, 19) || '-')}</td>
        </tr>`).join('') : '<tr><td colspan="5" class="text-center text-muted py-5">暂无符合条件的虚拟 SKU 关联</td></tr>';
    } catch (error) {
        if (request !== mvsRequest || error.name === 'AbortError') return;
        mvsHasRows = false;
        mvsEl('mvs-total').textContent = '加载失败';
        mvsEl('mvs-page-info').textContent = '-';
        mvsEl('mvs-pagination').innerHTML = '';
        mvsEl('mvs-body').innerHTML = `<tr><td colspan="5" class="text-center text-danger py-5">${mvsEscape(error.message)} <button class="btn btn-sm btn-outline-secondary ms-2" onclick="loadMabangVirtualSkus()">重试</button></td></tr>`;
    } finally {
        if (request === mvsRequest) {
            mvsLoading = false;
            mvsUpdateControls();
        }
    }
}

function mvsRenderPagination(total, pageSize) {
    const pages = Math.max(1, Math.ceil(total / pageSize));
    mvsEl('mvs-page-info').textContent = `第 ${mvsPage} / ${pages} 页 (共 ${total} 条)`;
    const button = (page, label, disabled = false, title = `第 ${page} 页`) => `<li class="page-item${disabled ? ' disabled' : ''}${page === mvsPage && label === String(page) ? ' active' : ''}"><button class="page-link" aria-label="${title}" title="${title}"${disabled ? ' disabled' : ''}${page === mvsPage && label === String(page) ? ' aria-current="page"' : ''} onclick="loadMabangVirtualSkus(${page})">${label}</button></li>`;
    const ellipsis = '<li class="page-item disabled" aria-hidden="true"><span class="page-link">...</span></li>';
    const start = Math.max(1, mvsPage - 2), end = Math.min(pages, mvsPage + 2);
    let html = button(mvsPage - 1, '<i class="fa-solid fa-chevron-left" aria-hidden="true"></i>', mvsPage <= 1, '上一页');
    if (start > 1) { html += button(1, '1'); if (start > 2) html += ellipsis; }
    for (let page = start; page <= end; page++) html += button(page, String(page));
    if (end < pages) { if (end < pages - 1) html += ellipsis; html += button(pages, String(pages)); }
    html += button(mvsPage + 1, '<i class="fa-solid fa-chevron-right" aria-hidden="true"></i>', mvsPage >= pages, '下一页');
    mvsEl('mvs-pagination').innerHTML = html;
}

function resetMabangVirtualSkuFilters() {
    mvsEl('mvs-filters').reset();
    loadMabangVirtualSkus(1, true);
}

async function exportMabangVirtualSkus() {
    if (mvsExporting || mvsLoading || !mvsHasRows) return;
    mvsExporting = true;
    mvsEl('mvs-export-error').hidden = true;
    mvsEl('mvs-export').innerHTML = '<i class="fa-solid fa-spinner fa-spin me-1"></i>导出中...';
    mvsUpdateControls();
    try {
        const response = await fetch(`${mvsApi}/export`, {
            method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(Object.fromEntries(mvsExportFilters)),
        });
        if (!response.ok) {
            const data = await response.json().catch(() => ({}));
            throw new Error(typeof data.detail === 'string' ? data.detail : `导出失败 (${response.status})`);
        }
        const blob = await response.blob();
        const url = URL.createObjectURL(blob);
        const link = document.createElement('a');
        link.href = url;
        link.download = /filename="([^"]+)"/.exec(response.headers.get('Content-Disposition') || '')?.[1] || 'mabang_virtual_skus.csv';
        document.body.appendChild(link);
        link.click();
        link.remove();
        setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (error) {
        mvsEl('mvs-export-error').textContent = error.message;
        mvsEl('mvs-export-error').hidden = false;
    } finally {
        mvsExporting = false;
        mvsEl('mvs-export').innerHTML = '<i class="fa-solid fa-file-export me-1"></i>导出 CSV';
        mvsUpdateControls();
    }
}
