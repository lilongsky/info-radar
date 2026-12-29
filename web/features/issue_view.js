import {
  badge, clearNode, el, formatCommunityChip, formatMs, formatRelativeMs,
  formatSlotLabel, isNaiveConcatSummary, sourceLabel, summarizeCoverage, tierLabel,
} from '../ui/components.js';
import { renderIssueOverview } from './issue_overview.js';
import {
  isValidProbe, probeButtonLabel, renderProbePanel, syncHeaderProbeBadge,
} from './probe_view.js';

const FILTER_DEFS = [['all', '全部'], ['panorama', '跨社区全景'], ['dispute', '有反方争点'], ['alert', '高优提醒']];
const STATUS_META = {
  complete: ['正常', 'is-ok', 'badge-ok'], ok: ['正常', 'is-ok', 'badge-ok'],
  partial: ['部分受限', 'is-warn', 'badge-minority'], degraded: ['降级', 'is-warn', 'badge-minority'],
  unavailable: ['不可用', 'is-danger', 'badge-tier-correction'],
};
const uiState = {
  issueId: null, filterKey: 'all', sourceFilter: '', searchQuery: '',
  watched: new Set(), feedback: new Map(), probing: new Set(),
};
const activePaintRefs = new Map();
const cardKey = (c) => String(c.card_id || c.tid || c.title || '');
const cleanCh = (s) => String(s || '').trim().replace(/^['"]+|['"]+$/g, '');
const HIDDEN_UNKNOWNS = new Set(['local_scope_cloud_blocked', 'deterministic_mode']);
const probeKey = (issueId, c) => `${issueId}\0${cardKey(c)}`;
const setPressed = (btn, on) => { btn.classList.toggle('is-active', on); btn.setAttribute('aria-pressed', String(on)); };
const actionBtn = (label, cls = '', pressed = null) => el('button', {
  type: 'button', className: `btn-ghost card-action-btn ${cls}`.trim(), textContent: label,
  ...(pressed === null ? {} : { 'aria-pressed': String(pressed) }),
});

function hasCounterDispute(card, hasCounterclaimStmt) {
  if (Number(card.minority_count) > 0 || card.counterclaims?.length || card.required_counterclaims?.length) return true;
  if (String(card.minority_note || '').trim() || hasCounterclaimStmt) return true;
  return Array.isArray(card.disputes) && card.disputes.some((d) => (
    Number(d?.minority_count) > 0 || Boolean(String(d?.minority_position || '').trim()) || d?.counterclaims?.length
  ));
}

function extractCardMeta(card, issue) {
  const stmts = Array.isArray(card.statements) ? card.statements : [];
  const sourceSet = new Set();
  let citationCount = 0;
  let hasCounterclaimStmt = false;
  stmts.forEach((stmt) => {
    if (stmt.represents_counterclaim_id) hasCounterclaimStmt = true;
    (Array.isArray(stmt.citations) ? stmt.citations : []).forEach((cit) => {
      citationCount += 1;
      const src = String(cit.source || '').trim().toLowerCase();
      if (src) sourceSet.add(src);
    });
  });
  const perspectives = (Array.isArray(card.community_perspectives) ? card.community_perspectives : [])
    .map((x) => String(x || '').trim()).filter(Boolean);
  const sources = Array.from(sourceSet);
  const communityCount = Math.max(sources.length, perspectives.length);
  const minorityText = String(card.minority_headcount || card.headcount_contrast || '').trim();
  const tier = String(card.tier || 'brief').trim().toLowerCase();
  const isAlertIssue = issue?.kind === 'alert' || String(issue?.slot || '').toLowerCase().includes('alert');
  return {
    stmts, sources, perspectives, communityCount, citationCount, minorityText, tier,
    hasDispute: hasCounterDispute(card, hasCounterclaimStmt),
    isPanorama: tier === 'panorama' || communityCount >= 2,
    isAlert: isAlertIssue || Boolean(card.is_alert) || tier === 'correction',
  };
}

function matchesFilters(card, meta) {
  if ((uiState.filterKey === 'panorama' && !meta.isPanorama)
    || (uiState.filterKey === 'dispute' && !meta.hasDispute)
    || (uiState.filterKey === 'alert' && !meta.isAlert)
    || (uiState.sourceFilter && !meta.sources.includes(uiState.sourceFilter))) return false;
  const q = uiState.searchQuery.trim().toLowerCase();
  if (!q) return true;
  return [
    card.title, card.subject, card.summary, card.body,
    ...meta.sources.map((s) => `${s} ${sourceLabel(s)}`), ...meta.perspectives, ...meta.stmts.map((s) => s.text),
  ].join(' ').toLowerCase().includes(q);
}

export function renderCoverageBar(coverage, { onToggleReceipt } = {}) {
  const summaryEl = document.getElementById('coverage-summary');
  const barEl = document.getElementById('coverage-bar');
  const cov = summarizeCoverage(coverage);
  if (summaryEl) summaryEl.textContent = cov.label;
  if (!barEl) return;
  let btn = barEl.querySelector('#coverage-toggle-btn, [data-toggle-receipt]');
  if (!btn) {
    btn = el('button', { type: 'button', id: 'coverage-toggle-btn', className: 'btn-ghost coverage-toggle-btn', 'data-toggle-receipt': '1', textContent: '展开明细' });
    barEl.appendChild(btn);
  } else btn.textContent = '展开明细';
  btn.disabled = !cov.sources.length;
  btn.onclick = cov.sources.length ? () => onToggleReceipt?.(coverage) : null;
}

export function renderCoverageDetails(targetEl, coverage) {
  if (!targetEl) return;
  clearNode(targetEl);
  const cov = summarizeCoverage(coverage);
  if (!cov.sources.length) { targetEl.appendChild(el('div', { className: 'empty-state', textContent: '暂无来源覆盖度明细。' })); return; }
  targetEl.appendChild(el('div', { className: 'receipt-summary-head' }, [
    badge(cov.badgeText, cov.allOk ? 'badge-ok' : 'badge-minority'),
    coverage.captured_ms ? el('span', { className: 'muted', textContent: `快照时间 ${formatMs(coverage.captured_ms)}` }) : null,
  ]));
  if (coverage.receipt_line) targetEl.appendChild(el('p', { className: 'receipt-line', textContent: coverage.receipt_line }));
  const list = el('div', { className: 'receipt-source-list' });
  cov.sources.forEach((s) => {
    const [stLabel, dotCls, badgeCls] = STATUS_META[s.status] || STATUS_META.partial;
    const ch = s.channel && s.channel !== '*' ? ` · ${s.channel}` : '';
    list.appendChild(el('div', { className: 'receipt-source-row' }, [
      el('div', { className: 'receipt-source-main' }, [
        el('span', { className: `status-dot ${dotCls}`, 'aria-hidden': 'true' }),
        el('strong', { className: 'receipt-source-name', textContent: `${sourceLabel(s.source) || s.source}${ch}` }),
        badge(stLabel, badgeCls),
        el('span', { className: 'receipt-source-count muted', textContent: `${s.collected_count ?? 0} 条` }),
      ]),
      el('div', { className: 'receipt-source-note', style: 'white-space:normal;word-break:break-word;overflow-wrap:anywhere;', textContent: s.note || (dotCls === 'is-ok' ? '采样完整' : '本周期受限') }),
    ]));
  });
  targetEl.appendChild(list);
}

function renderStatement(issueId, cardId, stmt, onOpenCitation) {
  const li = el('li', { className: `statement-item ${stmt.represents_counterclaim_id ? 'is-minority' : ''}`.trim() });
  li.appendChild(document.createTextNode(stmt.text || ''));
  (Array.isArray(stmt.citations) ? stmt.citations : []).forEach((cit, idx) => {
    const srcName = sourceLabel(cit.source);
    const ch = cleanCh(cit.channel_name || cit.channel);
    const tip = [[srcName, ch && ch !== '*' ? ch : ''].filter(Boolean).join(' · '), String(cit.quote || '').trim().slice(0, 80)]
      .filter(Boolean).join(' — ') || '查看原文引用';
    const btn = el('button', { type: 'button', className: 'cite-link', textContent: srcName || `原文 #${idx + 1}`, title: tip });
    btn.addEventListener('click', () => onOpenCitation?.(issueId, cardId, {
      sid: cit.sid, a: cit.a, span: cit.span, span_start: cit.span_start, span_end: cit.span_end, quote: cit.quote,
    }));
    li.appendChild(btn);
  });
  return li;
}

function wireProbeButton(issueId, card, refs, onProbeCard, onOpenArtifact) {
  const pKey = probeKey(issueId, card);
  const probing = uiState.probing.has(pKey);
  const btn = actionBtn(probing ? '深挖中…' : probeButtonLabel(card), `is-probe ${isValidProbe(card.probe) ? 'is-active' : ''}`.trim());
  btn.disabled = probing;
  btn.addEventListener('click', async () => {
    if (uiState.probing.has(pKey) || !onProbeCard) return;
    uiState.probing.add(pKey); btn.disabled = true; btn.textContent = '深挖中…';
    try {
      const res = await onProbeCard(issueId, card);
      const probe = res?.probe ?? res;
      if (!isValidProbe(probe)) throw new Error('深挖响应格式异常');
      card.probe = probe;
      const live = activePaintRefs.get(pKey);
      if (live) {
        clearNode(live.probeSlot); live.probeSlot.appendChild(renderProbePanel(probe, { onOpenArtifact }));
        syncHeaderProbeBadge(live.badgeRow, probe);
        live.probeBtn.textContent = '重新深挖'; live.probeBtn.classList.add('is-active'); live.probeBtn.removeAttribute('title');
      }
    } catch (err) {
      const live = activePaintRefs.get(pKey);
      if (live) {
        live.probeBtn.textContent = probeButtonLabel(live.card);
        live.probeBtn.title = err?.message ? `深挖失败：${err.message}` : '深挖失败，请重试';
      }
    } finally {
      uiState.probing.delete(pKey);
      const live = activePaintRefs.get(pKey);
      if (live) live.probeBtn.disabled = false;
    }
  });
  activePaintRefs.set(pKey, { badgeRow: refs.badgeRow, probeSlot: refs.probeSlot, probeBtn: btn, card });
  return btn;
}

function buildActionFooter(issueId, card, meta, { onOpenCitation, onAskTopic, onWatchTopic, onFeedback, onProbeCard, onOpenArtifact }, refs) {
  const key = cardKey(card);
  const title = card.title || card.subject || '未命名议题';
  const stats = [meta.citationCount ? `${meta.citationCount} 条引文` : '', meta.communityCount ? `${meta.communityCount} 个社区` : ''].filter(Boolean).join(' · ') || '暂无引文';
  const askBtn = actionBtn('追问');
  askBtn.addEventListener('click', () => onAskTopic?.(title, card));
  const isWatched = uiState.watched.has(key);
  const watchBtn = actionBtn(isWatched ? '已盯梢 ✓' : '盯梢', isWatched ? 'is-active' : '', isWatched);
  watchBtn.addEventListener('click', async () => {
    if (watchBtn.disabled) return;
    watchBtn.disabled = true; const prev = watchBtn.textContent; watchBtn.textContent = '提交中…';
    try {
      if ((await onWatchTopic?.(title, watchBtn)) === false) throw new Error('操作未完成');
      uiState.watched.add(key); watchBtn.textContent = '已盯梢 ✓'; setPressed(watchBtn, true); watchBtn.removeAttribute('title');
    } catch (err) {
      watchBtn.textContent = prev; setPressed(watchBtn, uiState.watched.has(key));
      watchBtn.title = err?.message ? `盯梢失败：${err.message}` : '盯梢失败，请重试';
    } finally { watchBtn.disabled = false; }
  });
  const probeBtn = wireProbeButton(issueId, card, refs, onProbeCard, onOpenArtifact);
  const citeBtn = actionBtn('查看原话');
  citeBtn.addEventListener('click', () => onOpenCitation?.(issueId, card.card_id, null));
  const curFb = uiState.feedback.get(key) || '';
  const upBtn = actionBtn('有用', curFb === 'useful' ? 'is-active is-useful' : '', curFb === 'useful');
  const downBtn = actionBtn('不感兴趣', curFb === 'not_interested' ? 'is-active is-muted' : '', curFb === 'not_interested');
  const applyFb = async (signal, act, other) => {
    if (act.disabled || other.disabled) return;
    act.disabled = true; other.disabled = true;
    try {
      if ((await onFeedback?.(card, signal, act)) === false) throw new Error('操作未完成');
      uiState.feedback.set(key, signal);
      act.classList.add(signal === 'useful' ? 'is-useful' : 'is-muted'); other.classList.remove('is-useful', 'is-muted');
      setPressed(act, true); setPressed(other, false); act.removeAttribute('title');
    } catch (err) { act.title = err?.message ? `反馈失败：${err.message}` : '反馈失败，请重试'; }
    finally { act.disabled = false; other.disabled = false; }
  };
  upBtn.addEventListener('click', () => applyFb('useful', upBtn, downBtn));
  downBtn.addEventListener('click', () => applyFb('not_interested', downBtn, upBtn));
  return el('div', { className: 'card-footer' }, [
    el('span', { className: 'card-footer-stats', textContent: stats }),
    el('div', { className: 'card-actions' }, [askBtn, watchBtn, probeBtn, citeBtn, upBtn, downBtn]),
  ]);
}

function renderCard(issueId, card, meta, callbacks) {
  const rawUnknowns = Array.isArray(card.unknowns) ? card.unknowns.map((u) => String(u || '').trim()).filter(Boolean) : [];
  const isLocal = rawUnknowns.includes('local_scope_cloud_blocked') || String(card.card_id || '').startsWith('card-local-');
  const badgeRow = el('div', { className: 'badge-row' }, [
    badge(tierLabel(meta.tier), `badge-tier-${meta.tier}`),
    meta.communityCount > 0 ? badge(`${meta.communityCount} 个社区`, meta.communityCount >= 2 ? 'badge-ok' : '') : null,
    meta.minorityText ? badge(`少数反方 ${meta.minorityText}`, 'badge-minority') : null,
    isLocal ? badge('本地私密', 'badge-protected') : null,
    card.is_cross_day ? badge('跨日补齐') : null,
    card.rumor_status === 'verified_multi_source' ? badge('传闻已多源验证', 'badge-ok') : (card.rumor_status === 'single_source_unverified' ? badge('单源初报待核实', 'badge-minority') : null),
  ]);
  syncHeaderProbeBadge(badgeRow, card.probe);
  const header = el('div', { className: 'card-header' }, [el('h3', { className: 'card-title', textContent: card.title || card.subject || '未命名议题' }), badgeRow]);
  const body = (card.summary || card.body) ? el('div', { className: 'card-body', textContent: card.summary || card.body }) : null;
  let stmtBlock = null;
  if (meta.stmts.length) {
    const ul = el('ul', { className: 'statement-list' });
    meta.stmts.forEach((s) => ul.appendChild(renderStatement(issueId, card.card_id, s, callbacks.onOpenCitation)));
    stmtBlock = (meta.stmts.length > 4 || isNaiveConcatSummary(card, meta.stmts))
      ? el('details', { className: 'stmt-details' }, [el('summary', { textContent: `核验要点与逐句溯源（${meta.stmts.length} 条）` }), ul]) : ul;
  }
  const chips = meta.sources.length ? meta.sources.map(sourceLabel) : meta.perspectives.map(formatCommunityChip).filter(Boolean);
  const chipRow = chips.length ? el('div', { className: 'community-chips' }, [el('span', { className: 'community-chips-label', textContent: '涉及来源' }), ...chips.slice(0, 8).map((lbl) => el('span', { className: 'community-chip', textContent: lbl }))]) : null;
  const unknowns = rawUnknowns.filter((u) => !HIDDEN_UNKNOWNS.has(u));
  const unknownsBlock = unknowns.length ? el('details', { className: 'unknowns-details' }, [el('summary', { textContent: `待核实信息（${unknowns.length}）` }), el('ul', { className: 'unknowns-list' }, unknowns.map((u) => el('li', { textContent: u })))]) : null;
  const probeSlot = el('div', { className: 'card-probe-slot' });
  if (isValidProbe(card.probe)) probeSlot.appendChild(renderProbePanel(card.probe, { onOpenArtifact: callbacks.onOpenArtifact }));
  return el('article', { className: `card card-tier-${meta.tier}` }, [header, body, stmtBlock, chipRow, unknownsBlock, probeSlot, buildActionFooter(issueId, card, meta, callbacks, { badgeRow, probeSlot })]);
}

function makeSyncButton(syncState, onTriggerSync, primary = false) {
  const running = Boolean(syncState?.running);
  const rawTxt = String(syncState?.text || '').trim();
  const shortTxt = rawTxt.length > 26 ? `${rawTxt.slice(0, 25)}…` : rawTxt;
  const btn = el('button', {
    type: 'button', className: primary ? 'btn-primary sync-btn' : 'btn-ghost sync-btn',
    disabled: running, textContent: running ? (shortTxt || '同步中…') : '立即同步',
    ...(running && rawTxt ? { title: rawTxt } : {}),
  });
  btn.addEventListener('click', () => onTriggerSync?.({ respect_schedule: true }));
  return btn;
}

export function renderIssueView({
  issues, activeIssue, syncState, onSelectSlot, onOpenCitation, onOpenArtifact,
  onAskTopic, onWatchTopic, onFeedback, onProbeCard, onTriggerSync, onToggleReceipt,
}) {
  const slotEl = document.getElementById('slot-selector');
  const metaEl = document.getElementById('issue-meta');
  const containerEl = document.getElementById('issue-container');
  clearNode(slotEl); clearNode(metaEl); clearNode(containerEl);
  if (!issues?.length || !activeIssue) {
    if (metaEl && onTriggerSync) metaEl.appendChild(makeSyncButton(syncState, onTriggerSync, true));
    containerEl.appendChild(el('div', { className: 'empty-state', textContent: '当前模式暂无已出刊内容，点击「立即同步」抓取最新信息。' }));
    renderCoverageBar(null, { onToggleReceipt }); return;
  }
  const cards = Array.isArray(activeIssue.cards) ? activeIssue.cards : [];
  if (uiState.issueId !== activeIssue.id) { uiState.issueId = activeIssue.id; uiState.sourceFilter = ''; }
  issues.forEach((iss) => {
    const count = typeof iss.card_count === 'number' ? iss.card_count : (Array.isArray(iss.cards) ? iss.cards.length : null);
    const btn = el('button', { type: 'button', className: `slot-btn ${iss.id === activeIssue.id ? 'is-active' : ''}`.trim() }, [
      document.createTextNode(formatSlotLabel(iss)),
      count !== null ? el('span', { className: 'slot-count', textContent: String(count) }) : null,
    ]);
    btn.addEventListener('click', () => onSelectSlot?.(iss.id)); slotEl.appendChild(btn);
  });
  metaEl.append(
    el('span', { textContent: `${formatRelativeMs(activeIssue.at_ms)} · ${cards.length} 张卡片`, title: formatMs(activeIssue.at_ms) }),
    makeSyncButton(syncState, onTriggerSync, false),
  );
  renderCoverageBar(activeIssue.coverage, { onToggleReceipt });

  const entries = cards.map((card) => ({ card, meta: extractCardMeta(card, activeIssue) }));
  const allSources = Array.from(new Set(entries.flatMap((e) => e.meta.sources))).sort();
  if (uiState.sourceFilter && !allSources.includes(uiState.sourceFilter)) uiState.sourceFilter = '';
  const counts = {
    all: entries.length, panorama: entries.filter((e) => e.meta.isPanorama).length,
    dispute: entries.filter((e) => e.meta.hasDispute).length, alert: entries.filter((e) => e.meta.isAlert).length,
  };
  const pillButtons = [];
  const pillsRow = el('div', { className: 'filter-pills', role: 'group', 'aria-label': '卡片筛选' });
  FILTER_DEFS.forEach(([key, label]) => {
    const active = uiState.filterKey === key;
    const btn = el('button', {
      type: 'button', className: `ask-chip filter-pill ${active ? 'is-active' : ''}`.trim(),
      'aria-pressed': String(active), textContent: `${label} ${counts[key]}`,
    });
    btn.addEventListener('click', () => {
      uiState.filterKey = key; pillButtons.forEach(([k, b]) => setPressed(b, k === key)); paintGrid();
    });
    pillButtons.push([key, btn]); pillsRow.appendChild(btn);
  });
  const srcSelect = el('select', { className: 'ask-select filter-source', 'aria-label': '来源筛选' }, [
    el('option', { value: '', textContent: '全部来源' }),
    ...allSources.map((s) => el('option', { value: s, textContent: sourceLabel(s) })),
  ]);
  srcSelect.value = uiState.sourceFilter;
  const searchInput = el('input', {
    type: 'search', className: 'filter-search', placeholder: '筛选标题、摘要或来源…',
    'aria-label': '筛选卡片关键词', value: uiState.searchQuery,
  });
  searchInput.addEventListener('input', () => { uiState.searchQuery = searchInput.value; paintGrid(); });
  let overviewEl = null;
  const gridWrap = el('div', { className: 'cards-grid-wrap' });
  const callbacks = { onOpenCitation, onOpenArtifact, onAskTopic, onWatchTopic, onFeedback, onProbeCard };
  const paintGrid = () => {
    clearNode(gridWrap); activePaintRefs.clear();
    const filtered = entries.filter(({ card, meta }) => matchesFilters(card, meta));
    if (!filtered.length) { gridWrap.appendChild(el('div', { className: 'empty-state', textContent: '没有符合当前筛选条件的卡片。' })); return; }
    const grid = el('div', { className: 'cards-grid' });
    filtered.forEach(({ card, meta }) => grid.appendChild(renderCard(activeIssue.id, card, meta, callbacks)));
    gridWrap.appendChild(grid);
  };
  overviewEl = renderIssueOverview(activeIssue, {
    activeSource: uiState.sourceFilter,
    onSelectSource: (src) => { uiState.sourceFilter = src; srcSelect.value = src; paintGrid(); },
  });
  srcSelect.addEventListener('change', () => { uiState.sourceFilter = srcSelect.value; overviewEl?._syncActiveSource?.(uiState.sourceFilter); paintGrid(); });
  containerEl.append(
    el('div', { className: 'issue-filter-bar' }, [pillsRow, el('div', { className: 'filter-controls' }, [srcSelect, searchInput])]),
    overviewEl || document.createTextNode(''), gridWrap,
  );
  paintGrid();
}
