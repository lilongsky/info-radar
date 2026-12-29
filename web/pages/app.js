import { api } from '../api/client.js';
import { initAskPanel } from '../features/ask_panel.js';
import { initCitationDrawer } from '../features/citation_drawer.js';
import { renderHindsightView } from '../features/hindsight_view.js';
import { renderCoverageDetails, renderIssueView } from '../features/issue_view.js';
import { isLocalOnlyCard } from '../features/probe_view.js';
import { renderSettingsPanel } from '../features/settings_panel.js';
import { renderWatchPanel } from '../features/watch_panel.js';
import { clearNode, el } from '../ui/components.js';

const state = {
  mode: 'mode_a',
  tab: 'issues',
  issues: [],
  activeIssueId: null,
  activeDetail: null,
  activeCoverage: null,
  syncState: { running: false, text: '' },
  syncTimer: null,
};

const drawer = initCitationDrawer();

function formatBudgetHint(budgetMicro) {
  if (budgetMicro === null || budgetMicro === undefined) return '不限预算';
  const n = Number(budgetMicro);
  if (!Number.isFinite(n)) return '不限预算';
  return `日限 $${(n / 1_000_000).toFixed(2)}`;
}

async function refreshHealth() {
  const pill = document.getElementById('health-pill');
  if (!pill) return;
  try {
    const s = await api.getStatus();
    const counts = s.counts || {};
    const healthy = s.status === 'ok';
    const parts = [healthy ? '运行正常' : '状态异常'];
    if (typeof counts.issues === 'number') parts.push(`${counts.issues} 期`);
    if (typeof counts.active_watches === 'number') parts.push(`${counts.active_watches} 盯梢`);
    pill.textContent = parts.join(' · ');
    pill.className = `health-pill ${healthy ? 'is-ok' : 'is-warn'}`;
    const budgetText = formatBudgetHint(s.daily_budget_usd_micro ?? s.budget?.daily_limit_usd_micro);
    pill.title = `${s.env || 'main'} · ${budgetText} · 向量分片 ${s.vector_shards ?? 0}`;
    return;
  } catch {
    // Fall back to /api/health endpoint.
  }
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
  const modal = document.getElementById('receipt-modal');
  const body = document.getElementById('receipt-modal-body');
  if (!modal || !body) return;
  renderCoverageDetails(body, coverage || state.activeCoverage);
  modal.classList.add('is-open');
  modal.setAttribute('aria-hidden', 'false');
}

function closeReceiptModal() {
  const modal = document.getElementById('receipt-modal');
  if (!modal) return;
  modal.classList.remove('is-open');
  modal.setAttribute('aria-hidden', 'true');
}

function bindReceiptModal() {
  const toggleBtn = document.getElementById('coverage-toggle-btn');
  if (toggleBtn) toggleBtn.addEventListener('click', () => openReceiptModal(state.activeCoverage));
  document.querySelectorAll('[data-close-receipt]').forEach((node) => {
    node.addEventListener('click', closeReceiptModal);
  });
  document.addEventListener('keydown', (ev) => {
    if (ev.key === 'Escape') closeReceiptModal();
  });
}

function syncModeButtons() {
  document.querySelectorAll('.mode-btn').forEach((b) => b.classList.toggle('is-active', b.dataset.mode === state.mode));
}

async function resolveActiveModeFromSettings() {
  try {
    const data = await api.getSettings();
    const s = data.settings || data;
    const modes = Array.isArray(s.cadence_modes) ? s.cadence_modes.filter(Boolean) : [];
    const primary = String(s.primary_cadence_mode || '').trim();
    if (modes.length && !modes.includes(state.mode)) {
      state.mode = primary && modes.includes(primary) ? primary : modes[0];
      state.activeIssueId = null;
      syncModeButtons();
    } else if (primary && modes.includes(primary) && !state.activeIssueId) {
      state.mode = primary;
      syncModeButtons();
    }
  } catch {
    // Keep current mode if settings endpoint is unavailable.
  }
}

async function switchTab(tabName) {
  state.tab = tabName;
  document.querySelectorAll('.tab-btn').forEach((b) => b.classList.toggle('is-active', b.dataset.tab === tabName));
  document.querySelectorAll('.tab-panel').forEach((p) => {
    p.classList.toggle('is-active', p.id === `tab-${tabName}`);
  });
  if (tabName === 'watches') {
    await renderWatchPanel(document.getElementById('watch-container'));
  } else if (tabName === 'hindsight') {
    await renderHindsightView(document.getElementById('hindsight-container'));
  } else if (tabName === 'settings') {
    await renderSettingsPanel(document.getElementById('settings-container'), {
      onSettingsSaved: async () => {
        await resolveActiveModeFromSettings();
        await Promise.all([refreshHealth(), refreshIssues()]);
      },
      onSyncTriggered: async () => {
        await Promise.all([refreshHealth(), refreshIssues()]);
      },
    });
  }
}

function renderCurrentIssueView() {
  renderIssueView({
    issues: state.issues,
    activeIssue: state.activeDetail,
    syncState: state.syncState,
    onSelectSlot: async (issueId) => {
      state.activeIssueId = issueId;
      await refreshIssues();
    },
    onOpenCitation: (issueId, cardId, sid) => drawer.open(issueId, cardId, sid),
    onOpenArtifact: (artifactA, highlightText) => drawer.openArtifact(artifactA, highlightText),
    onProbeCard: async (issueId, card) => {
      const data = await api.probeCard(issueId, card.card_id);
      if (!data || !data.probe || typeof data.probe !== 'object' || typeof data.probe.summary !== 'string') {
        throw new Error('深挖响应格式异常');
      }
      return data.probe;
    },
    onAskTopic: async (title, card) => {
      const q = String(title || '').trim();
      if (!q) return;
      await switchTab('ask');
      const form = document.querySelector('#ask-container .ask-form');
      const input = document.querySelector('#ask-container .ask-form input');
      if (input) {
        input.value = q;
        input.focus();
      }
      const isLocal = Boolean(card && isLocalOnlyCard(card));
      if (isLocal) {
        const resultEl = document.getElementById('ask-result');
        if (resultEl) {
          clearNode(resultEl);
          resultEl.appendChild(el('div', {
            className: 'empty-state',
            textContent: '该卡片含本地私密内容，已填入检索框但未自动发送至云端综合；确认脱敏需求后可手动点击「检索问答」。',
          }));
        }
        return;
      }
      if (form) {
        if (typeof form.requestSubmit === 'function') form.requestSubmit();
        else form.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }));
      }
    },
    onWatchTopic: async (title, btn) => {
      const text = String(title || '').trim();
      if (!text) return false;
      if (btn) btn.disabled = true;
      try {
        await api.createWatch({
          target: text.slice(0, 40),
          query: text,
          expires_days: 7,
        });
        if (btn) {
          btn.disabled = false;
          btn.textContent = '已盯梢 ✓';
          btn.classList.add('is-active');
        }
        await refreshHealth();
        if (state.tab === 'watches') await renderWatchPanel(document.getElementById('watch-container'));
        return true;
      } catch (err) {
        if (btn) {
          btn.disabled = false;
          btn.title = `盯梢失败：${err.message}`;
        }
        throw err;
      }
    },
    onFeedback: async (card, signal, btn) => {
      if (!card || !signal) return false;
      if (btn) btn.disabled = true;
      try {
        await api.sendFeedback({ tid: card.tid, title: card.title, signal });
        if (btn) {
          const siblingGroup = btn.parentElement;
          if (siblingGroup) {
            siblingGroup.querySelectorAll('[data-feedback-btn]').forEach((elBtn) => elBtn.classList.remove('is-active'));
          }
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

function stopSyncPoll() {
  if (state.syncTimer) {
    clearTimeout(state.syncTimer);
    state.syncTimer = null;
  }
}

async function pollSyncStatus() {
  stopSyncPoll();
  try {
    const st = await api.getSyncStatus();
    if (st.running) {
      state.syncState = { running: true, text: '同步中…' };
      renderCurrentIssueView();
      state.syncTimer = setTimeout(pollSyncStatus, 2000);
      return;
    }
    state.syncState = { running: false, text: st.last_error ? `失败：${st.last_error}` : '同步完成' };
    await Promise.all([refreshHealth(), refreshIssues()]);
    if (state.tab === 'settings') {
      await renderSettingsPanel(document.getElementById('settings-container'), {
        onSettingsSaved: async () => Promise.all([refreshHealth(), refreshIssues()]),
        onSyncTriggered: async () => Promise.all([refreshHealth(), refreshIssues()]),
      });
    }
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

async function refreshIssues() {
  try {
    const data = await api.getIssues(state.mode);
    state.issues = Array.isArray(data.issues) ? data.issues : [];
    const found = state.issues.find((x) => x.id === state.activeIssueId);
    const active = found || state.issues[0] || null;
    state.activeIssueId = active ? active.id : null;
    state.activeDetail = active ? await api.getIssue(active.id) : null;
    state.activeCoverage = state.activeDetail ? state.activeDetail.coverage : null;
    renderCurrentIssueView();
  } catch (err) {
    const containerEl = document.getElementById('issue-container');
    clearNode(containerEl);
    containerEl.appendChild(el('div', { className: 'empty-state', textContent: `加载期次失败：${err.message}` }));
  }
}

function bindNavigation() {
  document.querySelectorAll('.tab-btn').forEach((btn) => {
    btn.addEventListener('click', () => switchTab(btn.dataset.tab));
  });
  document.querySelectorAll('.mode-btn').forEach((btn) => {
    btn.addEventListener('click', async () => {
      state.mode = btn.dataset.mode;
      state.activeIssueId = null;
      document.querySelectorAll('.mode-btn').forEach((b) => b.classList.toggle('is-active', b === btn));
      await refreshIssues();
    });
  });
}

initAskPanel({
  container: document.getElementById('ask-container'),
  onOpenCitation: (issueId, cardId, sid) => drawer.open(issueId, cardId, sid),
  onOpenArtifact: (artifactA, highlightText) => drawer.openArtifact(artifactA, highlightText),
  onWatchCreated: async () => {
    await refreshHealth();
    if (state.tab === 'watches') await renderWatchPanel(document.getElementById('watch-container'));
  },
});

async function boot() {
  bindReceiptModal();
  bindNavigation();
  await Promise.all([refreshHealth(), resolveActiveModeFromSettings()]);
  await refreshIssues();
  api.getSyncStatus()
    .then((st) => {
      if (st && st.running) {
        state.syncState = { running: true, text: '同步中…' };
        renderCurrentIssueView();
        state.syncTimer = setTimeout(pollSyncStatus, 2000);
      }
    })
    .catch(() => { /* ignore */ });
}

boot();
