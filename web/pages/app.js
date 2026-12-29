import { api } from '../api/client.js';
import { renderCoverageDetails, renderIssueView } from '../features/issue_view.js';
import { isLocalOnlyCard } from '../features/probe_view.js';
import { clearNode, el, formatSyncProgressText } from '../ui/components.js';

const BOOT_CACHE_KEY = 'ir2_boot_cache_v1';

const state = {
  mode: 'mode_a', tab: 'issues', issues: [], activeIssueId: null,
  activeDetail: null, activeCoverage: null, syncState: { running: false, text: '' },
  syncTimer: null, detailCache: new Map(),
};

let drawerPromise = null;
let askReadyPromise = null;
let topicsModPromise = null;
let watchModPromise = null;
let hindsightModPromise = null;
let settingsModPromise = null;

function getDrawer() {
  if (!drawerPromise) drawerPromise = import('../features/citation_drawer.js').then((m) => m.initCitationDrawer());
  return drawerPromise;
}

function ensureAskPanel() {
  if (!askReadyPromise) {
    askReadyPromise = import('../features/ask_panel.js').then(({ initAskPanel }) => {
      initAskPanel({
        container: document.getElementById('ask-container'),
        onOpenCitation: (issueId, cardId, sid) => getDrawer().then((d) => d.open(issueId, cardId, sid)),
        onOpenArtifact: (artifactA, text) => getDrawer().then((d) => d.openArtifact(artifactA, text)),
        onWatchCreated: async () => {
          await refreshHealth();
          if (state.tab === 'watches') await openWatchesTab();
        },
      });
    });
  }
  return askReadyPromise;
}

async function openTopicsTab() {
  if (!topicsModPromise) topicsModPromise = import('../features/topics_panel.js');
  const { renderTopicsPanel } = await topicsModPromise;
  await renderTopicsPanel(document.getElementById('topics-container'), {
    onOpenIssue: async (issueId) => {
      if (!issueId) return;
      const m = String(issueId).match(/-(mode_[ab])-/);
      const modeChanged = Boolean(m && m[1] !== state.mode);
      if (modeChanged) { state.mode = m[1]; syncModeButtons(); }
      state.activeIssueId = issueId;
      await switchTab('issues');
      if (modeChanged || !state.issues.some((x) => x.id === issueId)) await loadBootstrap(true);
      else await selectIssueDetail(issueId);
    },
    onAskTopic: handleAskTopic,
    onWatchTopic: handleWatchTopic,
  });
}

async function openWatchesTab() {
  if (!watchModPromise) watchModPromise = import('../features/watch_panel.js');
  const { renderWatchPanel } = await watchModPromise;
  await renderWatchPanel(document.getElementById('watch-container'));
}

async function openSettingsTab() {
  if (!settingsModPromise) settingsModPromise = import('../features/settings_panel.js');
  const { renderSettingsPanel } = await settingsModPromise;
  await renderSettingsPanel(document.getElementById('settings-container'), {
    onSettingsSaved: async () => { state.detailCache.clear(); await loadBootstrap(true); },
    onSyncTriggered: async () => { state.detailCache.clear(); await loadBootstrap(true); },
  });
}

function readBootCache() {
  try {
    const parsed = JSON.parse(localStorage.getItem(BOOT_CACHE_KEY) || 'null');
    return parsed && typeof parsed === 'object' ? parsed : null;
  } catch { return null; }
}
function saveBootCache(payload) {
  try { if (payload && typeof payload === 'object') localStorage.setItem(BOOT_CACHE_KEY, JSON.stringify(payload)); } catch { /* quota */ }
}
function formatBudgetHint(budgetMicro) {
  if (budgetMicro === null || budgetMicro === undefined) return '不限预算';
  const n = Number(budgetMicro);
  return Number.isFinite(n) ? `日限 $${(n / 1_000_000).toFixed(2)}` : '不限预算';
}

function applyStatusPill(s) {
  const pill = document.getElementById('health-pill');
  if (!pill || !s) return;
  const counts = s.counts || {};
  const healthy = s.status === 'ok';
  const parts = [healthy ? '运行正常' : '状态异常'];
  if (typeof counts.issues === 'number') parts.push(`${counts.issues} 期`);
  if (typeof counts.active_watches === 'number') parts.push(`${counts.active_watches} 盯梢`);
  pill.textContent = parts.join(' · ');
  pill.className = `health-pill ${healthy ? 'is-ok' : 'is-warn'}`;
  const budgetText = formatBudgetHint(s.daily_budget_usd_micro ?? s.budget?.daily_limit_usd_micro);
  pill.title = `${s.env || 'main'} · ${budgetText} · 向量分片 ${s.vector_shards ?? 0}`;
}

async function refreshHealth() {
  try { applyStatusPill(await api.getStatus()); return; } catch { /* fallback */ }
  const pill = document.getElementById('health-pill');
  if (!pill) return;
  try {
    const h = await api.getHealth();
    pill.textContent = h.db_ok ? '运行正常' : '状态异常';
    pill.className = `health-pill ${h.db_ok ? 'is-ok' : 'is-warn'}`;
  } catch (err) {
    pill.textContent = `离线（${err.message}）`;
    pill.className = 'health-pill is-warn';
  }
}

function openReceiptModal(coverage) {
  const [modal, body] = [document.getElementById('receipt-modal'), document.getElementById('receipt-modal-body')];
  if (!modal || !body) return;
  renderCoverageDetails(body, coverage || state.activeCoverage);
  modal.classList.add('is-open'); modal.setAttribute('aria-hidden', 'false');
}
function closeReceiptModal() {
  const modal = document.getElementById('receipt-modal');
  if (modal) { modal.classList.remove('is-open'); modal.setAttribute('aria-hidden', 'true'); }
}
function bindReceiptModal() {
  document.getElementById('coverage-toggle-btn')?.addEventListener('click', () => openReceiptModal(state.activeCoverage));
  document.querySelectorAll('[data-close-receipt]').forEach((node) => node.addEventListener('click', closeReceiptModal));
  document.addEventListener('keydown', (ev) => { if (ev.key === 'Escape') closeReceiptModal(); });
}

function syncModeButtons() {
  document.querySelectorAll('.mode-btn').forEach((b) => b.classList.toggle('is-active', b.dataset.mode === state.mode));
}

function applyBootstrapPayload(data) {
  if (!data || typeof data !== 'object') return;
  if (data.status) applyStatusPill(data.status);
  if (data.mode) { state.mode = data.mode; syncModeButtons(); }
  state.issues = Array.isArray(data.issues) ? data.issues : [];
  const active = data.active_issue || null;
  state.activeDetail = active;
  state.activeIssueId = active ? active.id : (state.issues[0]?.id || null);
  state.activeCoverage = active ? active.coverage : null;
  if (active && active.id) state.detailCache.set(active.id, active);
  if (data.sync && data.sync.running) {
    state.syncState = { running: true, text: formatSyncProgressText(data.sync, '同步中…') };
    if (!state.syncTimer) state.syncTimer = setTimeout(pollSyncStatus, 2000);
  } else state.syncState = { running: false, text: '' };
  renderCurrentIssueView();
}

async function switchTab(tabName) {
  state.tab = tabName;
  document.querySelectorAll('.tab-btn').forEach((b) => b.classList.toggle('is-active', b.dataset.tab === tabName));
  document.querySelectorAll('.tab-panel').forEach((p) => p.classList.toggle('is-active', p.id === `tab-${tabName}`));
  if (tabName === 'topics') await openTopicsTab();
  else if (tabName === 'ask') await ensureAskPanel();
  else if (tabName === 'watches') await openWatchesTab();
  else if (tabName === 'hindsight') {
    if (!hindsightModPromise) hindsightModPromise = import('../features/hindsight_view.js');
    const { renderHindsightView } = await hindsightModPromise;
    await renderHindsightView(document.getElementById('hindsight-container'));
  } else if (tabName === 'settings') await openSettingsTab();
}

function renderLoadError(msg) {
  const containerEl = document.getElementById('issue-container');
  if (!containerEl) return;
  clearNode(containerEl);
  const retryBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '重新加载' });
  retryBtn.addEventListener('click', () => loadBootstrap(false));
  containerEl.appendChild(el('div', { className: 'empty-state' }, [
    el('p', { textContent: `加载期次失败：${msg}` }),
    retryBtn,
  ]));
}

async function handleAskTopic(title, card) {
  const q = String(title || '').trim(); if (!q) return;
  await switchTab('ask');
  const form = document.querySelector('#ask-container .ask-form');
  const input = document.querySelector('#ask-container .ask-form input');
  if (input) { input.value = q; input.focus(); }
  if (card && isLocalOnlyCard(card)) {
    const resultEl = document.getElementById('ask-result');
    if (resultEl) { clearNode(resultEl); resultEl.appendChild(el('div', { className: 'empty-state', textContent: '该卡片含本地私密内容，已填入检索框但未自动发送至云端综合；确认脱敏需求后可手动点击「检索问答」。' })); }
    return;
  }
  if (form) {
    if (typeof form.requestSubmit === 'function') form.requestSubmit();
    else form.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }));
  }
}

async function handleWatchTopic(title, btn) {
  const text = String(title || '').trim(); if (!text) return false;
  if (btn) btn.disabled = true;
  try {
    await api.createWatch({ target: text.slice(0, 40), query: text, expires_days: 7 });
    if (btn) { btn.disabled = false; btn.textContent = '已盯梢 ✓'; btn.classList.add('is-active'); }
    await refreshHealth();
    if (state.tab === 'watches') await openWatchesTab();
    return true;
  } catch (err) {
    if (btn) { btn.disabled = false; btn.title = `盯梢失败：${err.message}`; }
    throw err;
  }
}

function renderCurrentIssueView() {
  renderIssueView({
    issues: state.issues, activeIssue: state.activeDetail, syncState: state.syncState,
    onSelectSlot: async (issueId) => { state.activeIssueId = issueId; await selectIssueDetail(issueId); },
    onOpenCitation: (issueId, cardId, sid) => getDrawer().then((d) => d.open(issueId, cardId, sid)),
    onOpenArtifact: (artifactA, text) => getDrawer().then((d) => d.openArtifact(artifactA, text)),
    onProbeCard: async (issueId, card) => {
      const data = await api.probeCard(issueId, card.card_id);
      if (!data || !data.probe || typeof data.probe !== 'object' || typeof data.probe.summary !== 'string') throw new Error('深挖响应格式异常');
      if (state.activeDetail && state.activeDetail.id === issueId) {
        const hit = (state.activeDetail.cards || []).find((c) => c.card_id === card.card_id);
        if (hit) hit.probe = data.probe;
        state.detailCache.set(issueId, state.activeDetail);
        saveBootCache({ status: null, mode: state.mode, issues: state.issues, active_issue: state.activeDetail, sync: state.syncState });
      }
      return data.probe;
    },
    onAskTopic: handleAskTopic,
    onWatchTopic: handleWatchTopic,
    onFeedback: async (card, signal, btn) => {
      if (!card || !signal) return false;
      if (btn) btn.disabled = true;
      try {
        await api.sendFeedback({ tid: card.tid, title: card.title, signal });
        if (btn?.parentElement) {
          btn.parentElement.querySelectorAll('[data-feedback-btn]').forEach((b) => b.classList.remove('is-active'));
          btn.classList.add('is-active');
        }
        return true;
      } catch (err) {
        if (btn) btn.title = `反馈失败：${err.message}`;
        throw err;
      } finally {
        if (btn) btn.disabled = false;
      }
    },
    onTriggerSync: async (opts) => startSyncFlow(opts),
    onToggleReceipt: (coverage) => openReceiptModal(coverage || state.activeCoverage),
  });
}

async function selectIssueDetail(issueId) {
  if (!issueId) { state.activeDetail = null; state.activeCoverage = null; renderCurrentIssueView(); return; }
  const cached = state.detailCache.get(issueId);
  if (cached) {
    state.activeDetail = cached;
    state.activeCoverage = cached.coverage;
    renderCurrentIssueView();
    return;
  }
  try {
    const detail = await api.getIssue(issueId);
    state.detailCache.set(issueId, detail);
    if (state.activeIssueId === issueId) {
      state.activeDetail = detail;
      state.activeCoverage = detail.coverage;
      renderCurrentIssueView();
    }
  } catch (err) { renderLoadError(err.message); }
}

function stopSyncPoll() {
  if (state.syncTimer) { clearTimeout(state.syncTimer); state.syncTimer = null; }
}

async function pollSyncStatus() {
  stopSyncPoll();
  try {
    const st = await api.getSyncStatus();
    if (st.running) {
      state.syncState = { running: true, text: formatSyncProgressText(st, '同步中…') };
      renderCurrentIssueView();
      state.syncTimer = setTimeout(pollSyncStatus, 2000);
      return;
    }
    state.syncState = { running: false, text: st.last_error ? `失败：${st.last_error}` : '同步完成' };
    state.detailCache.clear();
    await loadBootstrap(true);
    if (state.tab === 'settings') await openSettingsTab();
  } catch {
    state.syncState = { running: false, text: '' };
    renderCurrentIssueView();
  }
}

async function startSyncFlow(opts = { respect_schedule: true }) {
  if (state.syncState.running) return;
  state.syncState = { running: true, text: '正在启动同步…' };
  renderCurrentIssueView();
  try {
    await api.triggerSync(opts);
    state.syncTimer = setTimeout(pollSyncStatus, 1500);
  } catch (err) {
    state.syncState = { running: false, text: `启动失败：${err.message}` };
    renderCurrentIssueView();
  }
}

async function loadBootstrap(keepSelection) {
  const reqMode = keepSelection ? state.mode : undefined;
  const reqIssue = keepSelection ? state.activeIssueId : undefined;
  try {
    const data = await api.getBootstrap(reqMode, reqIssue);
    applyBootstrapPayload(data);
    saveBootCache(data);
  } catch (err) {
    if (!state.activeDetail) renderLoadError(err.message);
  }
}

function bindNavigation() {
  document.querySelectorAll('.tab-btn').forEach((btn) => btn.addEventListener('click', () => switchTab(btn.dataset.tab)));
  document.querySelectorAll('.mode-btn').forEach((btn) => {
    btn.addEventListener('click', async () => {
      state.mode = btn.dataset.mode;
      state.activeIssueId = null;
      syncModeButtons();
      await loadBootstrap(true);
    });
  });
}

function boot() {
  bindReceiptModal();
  bindNavigation();
  if ('serviceWorker' in navigator) navigator.serviceWorker.register('/sw.js').catch(() => {});
  const cached = readBootCache();
  if (cached) applyBootstrapPayload(cached);
  loadBootstrap(false);
}

boot();