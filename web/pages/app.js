import { api } from '../api/client.js';
import { initAskPanel } from '../features/ask_panel.js';
import { initCitationDrawer } from '../features/citation_drawer.js';
import { renderHindsightView } from '../features/hindsight_view.js';
import { renderIssueView } from '../features/issue_view.js';
import { renderWatchPanel } from '../features/watch_panel.js';
import { clearNode, el } from '../ui/components.js';

const state = {
  mode: 'mode_a',
  tab: 'issues',
  issues: [],
  activeIssueId: null,
};

const drawer = initCitationDrawer();

async function refreshHealth() {
  const pill = document.getElementById('health-pill');
  try {
    const s = await api.getStatus();
    const counts = s.counts || {};
    const parts = [s.env || 'main'];
    if (typeof counts.issues === 'number') parts.push(`${counts.issues} 期`);
    if (typeof counts.active_watches === 'number') parts.push(`${counts.active_watches} 盯梢`);
    pill.textContent = parts.join(' · ');
    pill.className = `health-pill ${s.status === 'ok' ? 'is-ok' : 'is-warn'}`;
    pill.title = `a:${counts.a_max ?? '-'} · i:${counts.i_max ?? '-'} · 意图:${counts.active_intents ?? '-'} · 向量分片:${s.vector_shards ?? 0}`;
    return;
  } catch {
    // Fall back to legacy /api/health endpoint.
  }
  try {
    const h = await api.getHealth();
    pill.textContent = `${h.env || 'shadow'} · ${h.status || 'ok'}`;
    pill.className = `health-pill ${h.db_ok ? 'is-ok' : 'is-warn'}`;
  } catch (err) {
    pill.textContent = `离线 (${err.message})`;
    pill.className = 'health-pill is-warn';
  }
}

async function refreshIssues() {
  try {
    const data = await api.getIssues(state.mode);
    state.issues = Array.isArray(data.issues) ? data.issues : [];
    const found = state.issues.find((x) => x.id === state.activeIssueId);
    const active = found || state.issues[0] || null;
    state.activeIssueId = active ? active.id : null;
    const detail = active ? await api.getIssue(active.id) : null;
    renderIssueView({
      issues: state.issues,
      activeIssue: detail,
      onSelectSlot: async (issueId) => {
        state.activeIssueId = issueId;
        await refreshIssues();
      },
      onOpenCitation: (issueId, cardId, sid) => drawer.open(issueId, cardId, sid),
    });
  } catch (err) {
    const containerEl = document.getElementById('issue-container');
    clearNode(containerEl);
    containerEl.appendChild(el('div', { className: 'empty-state', textContent: `加载期次失败：${err.message}` }));
  }
}

function bindTabs() {
  document.querySelectorAll('.tab-btn').forEach((btn) => {
    btn.addEventListener('click', async () => {
      state.tab = btn.dataset.tab;
      document.querySelectorAll('.tab-btn').forEach((b) => b.classList.toggle('is-active', b === btn));
      document.querySelectorAll('.tab-panel').forEach((p) => {
        p.classList.toggle('is-active', p.id === `tab-${state.tab}`);
      });
      if (state.tab === 'watches') {
        await renderWatchPanel(document.getElementById('watch-container'));
      } else if (state.tab === 'hindsight') {
        await renderHindsightView(document.getElementById('hindsight-container'));
      }
    });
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
    if (state.tab === 'watches') {
      await renderWatchPanel(document.getElementById('watch-container'));
    }
  },
});

bindTabs();
refreshHealth();
refreshIssues();
