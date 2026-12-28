import { badge, clearNode, el, formatMs, tierLabel } from '../ui/components.js';

export function renderCoverageBar(coverage) {
  const summaryEl = document.getElementById('coverage-summary');
  if (!summaryEl) return;
  if (!coverage || !Array.isArray(coverage.sources)) {
    summaryEl.textContent = '暂无本期覆盖度回执';
    return;
  }
  const degraded = coverage.sources.filter((s) => s.status && s.status !== 'complete' && s.status !== 'ok');
  const note = coverage.receipt_line || coverage.summary || '';
  if (degraded.length === 0) {
    summaryEl.textContent = note || `全源正常（${coverage.sources.length} 个来源）`;
    return;
  }
  const parts = degraded.map((s) => `${s.source}:${s.status}(${s.note || '采集受限'})`);
  summaryEl.textContent = note ? `${note} ｜ ${parts.join('；')}` : `部分来源缺口：${parts.join('；')}`;
}

function renderStatement(issueId, cardId, stmt, onOpenCitation) {
  const isMinority = Boolean(stmt.represents_counterclaim_id);
  const li = el('li', {
    className: `statement-item ${isMinority ? 'is-minority' : ''}`.trim(),
  });
  li.appendChild(document.createTextNode(stmt.text || ''));
  const citations = Array.isArray(stmt.citations) ? stmt.citations : [];
  citations.forEach((cit, idx) => {
    const btn = el('button', {
      type: 'button',
      className: 'cite-link',
      textContent: `[#${idx + 1} a:${cit.a}]`,
      title: `查看原文引用 (${cit.span || ''})`,
    });
    btn.addEventListener('click', () => onOpenCitation(issueId, cardId, cit.sid));
    li.appendChild(btn);
  });
  return li;
}

function renderCard(issueId, card, onOpenCitation) {
  const tier = card.tier || 'brief';
  const minorityText = card.minority_headcount || card.headcount_label || '';
  const badges = el('div', { className: 'badge-row' }, [
    badge(tierLabel(tier), `badge-tier-${tier}`),
    minorityText ? badge(`少数派对照 ${minorityText}`, 'badge-minority') : null,
    card.is_cross_day ? badge('跨日补齐') : null,
  ]);

  const header = el('div', { className: 'card-header' }, [
    el('h3', { className: 'card-title', textContent: card.title || card.subject || card.card_id }),
    badges,
  ]);

  const body = el('div', { className: 'card-body', textContent: card.summary || card.body || '' });

  const stmts = Array.isArray(card.statements) ? card.statements : [];
  const stmtList = el('ul', { className: 'statement-list' });
  stmts.forEach((stmt) => stmtList.appendChild(renderStatement(issueId, card.card_id, stmt, onOpenCitation)));

  const inspectBtn = el('button', {
    type: 'button',
    className: 'btn-ghost',
    textContent: '查看全部引文',
  });
  inspectBtn.addEventListener('click', () => onOpenCitation(issueId, card.card_id, null));

  const footer = el('div', { className: 'card-footer' }, [
    el('span', { textContent: `Topic: ${card.tid || '-'} · 卡片ID: ${card.card_id || '-'}` }),
    inspectBtn,
  ]);

  return el('article', { className: 'card' }, [header, body, stmts.length ? stmtList : null, footer]);
}

export function renderIssueView({ issues, activeIssue, onSelectSlot, onOpenCitation }) {
  const slotEl = document.getElementById('slot-selector');
  const metaEl = document.getElementById('issue-meta');
  const containerEl = document.getElementById('issue-container');
  clearNode(slotEl);
  clearNode(containerEl);

  if (!issues || issues.length === 0 || !activeIssue) {
    metaEl.textContent = '';
    containerEl.appendChild(
      el('div', { className: 'empty-state', textContent: '当前模式暂无已出刊 Issue，请先运行 run-cycle 或 replay。' }),
    );
    renderCoverageBar(null);
    return;
  }

  issues.forEach((iss) => {
    const btn = el('button', {
      type: 'button',
      className: `slot-btn ${iss.id === activeIssue.id ? 'is-active' : ''}`.trim(),
      textContent: `${iss.slot} (${iss.kind})`,
    });
    btn.addEventListener('click', () => onSelectSlot(iss.id));
    slotEl.appendChild(btn);
  });

  metaEl.textContent = `期次 ${activeIssue.id} · 出刊时间 ${formatMs(activeIssue.at_ms)} · 卡片 ${activeIssue.cards.length} 张`;
  renderCoverageBar(activeIssue.coverage);

  containerEl.appendChild(
    el('div', { className: 'issue-digest-banner' }, [
      el('strong', { textContent: '本期总览：' }),
      document.createTextNode(activeIssue.digest || '（无总览摘要）'),
    ]),
  );

  const grid = el('div', { className: 'cards-grid' });
  (activeIssue.cards || []).forEach((card) => {
    grid.appendChild(renderCard(activeIssue.id, card, onOpenCitation));
  });
  containerEl.appendChild(grid);
}
