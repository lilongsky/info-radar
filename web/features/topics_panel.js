import { api } from '../api/client.js';
import { badge, clearNode, el, formatRelativeMs, formatSlotLabel, tierLabel } from '../ui/components.js';

const FILTER_DEFS = [
  ['featured', '精选主线'],
  ['linked', 'V2 已续接'],
  ['dense', '多事件脉络'],
  ['all', '全部档案'],
];

const state = {
  filter: 'featured',
  query: '',
  watched: new Set(),
  reqToken: 0,
  searchTimer: null,
};

function setStatus(node, text, tone = '') {
  if (!node) return;
  node.textContent = text || '';
  node.className = `topics-status-line ${tone ? `is-${tone}` : ''}`.trim();
}

function formatDossierTime(d) {
  const raw = d.last_event_at || d.updated_at;
  if (!raw) return '';
  if (typeof raw === 'number') return formatRelativeMs(raw);
  const parsed = Date.parse(String(raw));
  return Number.isNaN(parsed) ? String(raw).slice(0, 16) : formatRelativeMs(parsed);
}

function renderV2CardsSection(v2Cards, onOpenIssue) {
  if (!Array.isArray(v2Cards) || !v2Cards.length) return null;
  const list = el('div', { className: 'topic-v2-list' });
  v2Cards.forEach((c) => {
    const slotText = formatSlotLabel({ id: c.issue_id, slot: c.slot });
    const item = el('button', {
      type: 'button',
      className: 'topic-v2-item',
      title: '点击跳转到对应 V2 刊物',
    }, [
      el('div', { className: 'topic-v2-head' }, [
        badge(tierLabel(c.tier), `badge-tier-${String(c.tier || 'brief').toLowerCase()}`),
        el('span', { textContent: slotText }),
        c.at_ms ? el('span', { textContent: `· ${formatRelativeMs(c.at_ms)}` }) : null,
      ]),
      el('div', { className: 'topic-v2-title', textContent: c.title || '未命名卡片' }),
      c.summary ? el('div', { className: 'topic-v2-summary', textContent: String(c.summary) }) : null,
    ]);
    item.addEventListener('click', () => onOpenIssue?.(c.issue_id));
    list.appendChild(item);
  });
  return el('details', { className: 'topic-details', open: true }, [
    el('summary', { textContent: `V2 最新关联卡片（${v2Cards.length} 条 · 点击打开刊物）` }),
    list,
  ]);
}

function renderTimelineSection(timeline) {
  const lines = Array.isArray(timeline) ? timeline.map((x) => String(x || '').trim()).filter(Boolean) : [];
  if (!lines.length) return null;
  return el('details', { className: 'topic-details' }, [
    el('summary', { textContent: `关键时间线（${lines.length} 条）` }),
    el('ul', { className: 'topic-timeline' }, lines.map((line) => el('li', { textContent: line }))),
  ]);
}

function renderDossierCard(d, { onOpenIssue, onAskTopic, onWatchTopic }) {
  const v2Count = Number(d.v2_card_count) || 0;
  const entities = Array.isArray(d.entity_names) ? d.entity_names.filter(Boolean).slice(0, 6) : [];
  const badges = [
    el('span', { className: 'badge', textContent: `${d.event_count ?? 0} 条进展` }),
    v2Count > 0 ? badge(`V2 新卡 ${v2Count}`, 'badge-ok') : null,
    d.pinned ? badge('置顶', 'badge-tier-panorama') : null,
  ];
  const header = el('div', { className: 'topic-card-head' }, [
    el('h3', { className: 'topic-card-title', textContent: d.title || '未命名专题' }),
    el('div', { className: 'badge-row' }, badges),
  ]);

  const desc = d.description ? el('p', { className: 'topic-desc', textContent: d.description }) : null;
  const entRow = entities.length
    ? el('div', { className: 'topic-entities' }, entities.map((name) => el('span', { className: 'topic-entity-chip', textContent: String(name) })))
    : null;
  const statusBox = d.status_summary
    ? el('div', { className: 'topic-status-box' }, [
      el('span', { className: 'topic-status-label', textContent: '现状与定性' }),
      document.createTextNode(String(d.status_summary)),
    ])
    : null;

  const v2Block = renderV2CardsSection(d.v2_cards, onOpenIssue);
  const timelineBlock = renderTimelineSection(d.timeline);

  const askBtn = el('button', { type: 'button', className: 'btn-ghost card-action-btn', textContent: '问雷达追问' });
  askBtn.addEventListener('click', () => onAskTopic?.(d.title, d));

  const watchKey = String(d.id || d.title || '');
  const isWatched = state.watched.has(watchKey);
  const watchBtn = el('button', {
    type: 'button',
    className: `btn-ghost card-action-btn ${isWatched ? 'is-active' : ''}`.trim(),
    'aria-pressed': String(isWatched),
    textContent: isWatched ? '已盯梢 ✓' : '转 7 天盯梢',
  });
  watchBtn.addEventListener('click', async () => {
    if (watchBtn.disabled) return;
    watchBtn.disabled = true;
    const prev = watchBtn.textContent;
    watchBtn.textContent = '提交中…';
    try {
      const ok = await onWatchTopic?.(d.title, watchBtn);
      if (ok === false) throw new Error('操作未完成');
      state.watched.add(watchKey);
      watchBtn.textContent = '已盯梢 ✓';
      watchBtn.classList.add('is-active');
      watchBtn.setAttribute('aria-pressed', 'true');
      watchBtn.removeAttribute('title');
    } catch (err) {
      watchBtn.textContent = prev;
      watchBtn.title = err?.message ? `盯梢失败：${err.message}` : '盯梢失败，请重试';
    } finally {
      watchBtn.disabled = false;
    }
  });

  const tsText = formatDossierTime(d);
  const footer = el('div', { className: 'topic-footer' }, [
    el('span', { textContent: tsText ? `最近进展：${tsText}` : '只读历史档案' }),
    el('div', { className: 'card-actions' }, [askBtn, watchBtn]),
  ]);

  return el('article', { className: `topic-card ${v2Count > 0 ? 'is-linked' : ''}`.trim() }, [
    header, desc, entRow, statusBox, v2Block, timelineBlock, footer,
  ]);
}

export async function renderTopicsPanel(container, { onOpenIssue, onAskTopic, onWatchTopic } = {}) {
  if (!container) return;
  clearNode(container);

  const statsEl = el('span', { className: 'topics-stats', textContent: '统计加载中…' });
  const syncBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '同步 V1 档案' });
  const statusEl = el('div', { className: 'topics-status-line' });
  const listWrap = el('div', { className: 'topics-grid' }, [
    el('div', { className: 'empty-state', textContent: '正在加载专题档案…' }),
  ]);

  const pillsRow = el('div', { className: 'filter-pills', role: 'group', 'aria-label': '专题筛选' });
  const pillMap = new Map();
  const syncPills = (hasQuery) => {
    pillMap.forEach((btn, key) => {
      const on = !hasQuery && state.filter === key;
      btn.classList.toggle('is-active', on);
      btn.setAttribute('aria-pressed', String(on));
    });
  };

  FILTER_DEFS.forEach(([key, label]) => {
    const on = !state.query.trim() && state.filter === key;
    const btn = el('button', {
      type: 'button',
      className: `ask-chip filter-pill ${on ? 'is-active' : ''}`.trim(),
      'aria-pressed': String(on),
      textContent: label,
    });
    btn.addEventListener('click', () => {
      state.filter = key;
      if (searchIn.value.trim()) {
        state.query = '';
        searchIn.value = '';
      }
      syncPills(false);
      loadList();
    });
    pillMap.set(key, btn);
    pillsRow.appendChild(btn);
  });

  const searchIn = el('input', {
    type: 'search',
    className: 'topics-search',
    placeholder: '搜索全部专题标题、实体、现状或时间线…',
    'aria-label': '搜索全部专题档案',
    value: state.query,
  });

  async function loadList() {
    const token = (state.reqToken += 1);
    const q = state.query.trim();
    const effFilter = q ? 'all' : state.filter;
    syncPills(Boolean(q));
    try {
      const data = await api.getDossiers({ q, filter: effFilter, limit: 120 });
      if (token !== state.reqToken || !container.isConnected) return;
      const featured = data.featured_count ?? 0;
      const total = data.total ?? 0;
      const linked = data.linked_count ?? 0;
      statsEl.textContent = `精选 ${featured} / 全部 ${total} · V2 已续接 ${linked}`;
      const rows = Array.isArray(data.dossiers) ? data.dossiers : [];
      clearNode(listWrap);
      if (q) setStatus(statusEl, `已在全部 ${total} 个专题中检索“${q}”，命中 ${data.matched ?? rows.length} 条`);
      else setStatus(statusEl, rows.length < (data.matched ?? 0) ? `当前显示前 ${rows.length} 条（共匹配 ${data.matched} 条）` : '');
      if (!rows.length) {
        listWrap.appendChild(el('div', {
          className: 'empty-state',
          textContent: q ? '未找到匹配的专题档案，请尝试其他关键词。' : '当前筛选下暂无专题档案，可切换「全部档案」或点击「同步 V1 档案」。',
        }));
        return;
      }
      rows.forEach((d) => listWrap.appendChild(renderDossierCard(d, { onOpenIssue, onAskTopic, onWatchTopic })));
    } catch (err) {
      if (token !== state.reqToken || !container.isConnected) return;
      clearNode(listWrap);
      listWrap.appendChild(el('div', { className: 'empty-state', textContent: `加载专题档案失败：${err.message}` }));
      setStatus(statusEl, `加载失败：${err.message}`, 'err');
    }
  }

  searchIn.addEventListener('input', () => {
    if (state.searchTimer) clearTimeout(state.searchTimer);
    state.searchTimer = setTimeout(() => {
      state.query = searchIn.value;
      loadList();
    }, 220);
  });

  syncBtn.addEventListener('click', async () => {
    syncBtn.disabled = true;
    const prev = syncBtn.textContent;
    syncBtn.textContent = '同步中…';
    setStatus(statusEl, '正在只读同步 V1 专题档案…');
    try {
      const res = await api.importV1Dossiers();
      setStatus(statusEl, `已只读同步 ${res.imported ?? 0} 个 V1 专题档案`, 'ok');
      await loadList();
    } catch (err) {
      setStatus(statusEl, `同步失败：${err.message}`, 'err');
    } finally {
      syncBtn.disabled = false;
      syncBtn.textContent = prev;
    }
  });

  const header = el('header', { className: 'topics-header' }, [
    el('div', {}, [
      el('h2', { className: 'topics-title', textContent: '专题档案' }),
      el('p', { className: 'topics-sub', textContent: '只读历史专题档案（零召回污染）· 自动挂载 V2 新卡' }),
    ]),
    el('div', { className: 'topics-header-right' }, [statsEl, syncBtn]),
  ]);

  const toolbar = el('div', { className: 'topics-toolbar' }, [pillsRow, searchIn]);
  container.appendChild(el('div', { className: 'topics-stack' }, [header, toolbar, statusEl, listWrap]));
  await loadList();
}
