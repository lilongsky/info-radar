import { api } from '../api/client.js';
import { badge, clearNode, el, formatMs } from '../ui/components.js';

const HISTORY_KEY = 'inforadar2_ask_history_v1';
const MAX_HISTORY = 8;
const SUGGESTIONS = ['M4 Mac mini', 'GPT 降智', 'AI 工具额度', '散热器实测'];
const KIND_LABELS = { issue_card: '刊物卡片', artifact: '归档原文', artifact_fts: '全文检索', observation: '观测摘要' };

function readHistory() {
  try {
    const parsed = JSON.parse(window.localStorage.getItem(HISTORY_KEY) || '[]');
    return Array.isArray(parsed) ? parsed.filter((x) => typeof x === 'string' && x.trim()).slice(0, MAX_HISTORY) : [];
  } catch { return []; }
}

function writeHistory(items) {
  try { window.localStorage.setItem(HISTORY_KEY, JSON.stringify(items.slice(0, MAX_HISTORY))); } catch { /* noop */ }
}

function makeWatchTarget(query) {
  const text = String(query || '').trim();
  const slug = text.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 18);
  let h = 5381;
  for (let i = 0; i < text.length; i += 1) h = ((h << 5) + h + text.charCodeAt(i)) >>> 0;
  return `ask-watch-${slug ? `${slug}-` : ''}${h.toString(16).padStart(6, '0').slice(0, 6)}`;
}

function appendInlineContent(parent, text, { onOpenArtifact, onOpenCitation, onOpenIssue }) {
  const re = /\[a:(\d+)(?:@[^\]]*)?\]|\[issue:([^\]/\s]+)(?:\/([^\]\s]+))?\]/g;
  let last = 0;
  let m = re.exec(text);
  while (m !== null) {
    if (m.index > last) parent.appendChild(document.createTextNode(text.slice(last, m.index)));
    if (m[1]) {
      const id = Number(m[1]);
      const btn = el('button', { type: 'button', className: 'cite-link ask-cite-pill', textContent: `[a:${id}]`, title: `查看归档原文 a:${id}` });
      btn.addEventListener('click', () => onOpenArtifact?.(id, ''));
      parent.appendChild(btn);
    } else if (m[2] && m[3]) {
      const [issueId, cardId] = [m[2], m[3]];
      const btn = el('button', { type: 'button', className: 'cite-link ask-cite-pill', textContent: `[${issueId}/${cardId}]`, title: `查看卡片引文 ${issueId} · ${cardId}` });
      btn.addEventListener('click', () => onOpenCitation?.(issueId, cardId, null));
      parent.appendChild(btn);
    } else if (m[2]) {
      const issueId = m[2];
      const tag = el(onOpenIssue ? 'button' : 'span', {
        ...(onOpenIssue ? { type: 'button' } : {}),
        className: 'cite-link ask-cite-pill',
        textContent: `[issue:${issueId}]`,
        title: `期次引用 ${issueId}`,
      });
      if (onOpenIssue) tag.addEventListener('click', () => onOpenIssue(issueId));
      parent.appendChild(tag);
    }
    last = re.lastIndex;
    m = re.exec(text);
  }
  if (last < text.length) parent.appendChild(document.createTextNode(text.slice(last)));
}

function renderStructuredAnswer(rawText, handlers) {
  const wrapper = el('div', { className: 'ask-answer-body' });
  let list = null;
  const flush = () => { if (list) { wrapper.appendChild(list); list = null; } };
  String(rawText || '').replace(/\r\n/g, '\n').split('\n').forEach((rawLine) => {
    const line = rawLine.trim();
    if (!line) { flush(); return; }
    const hm = line.match(/^#{1,4}\s+(.+)$/);
    if (hm) {
      flush();
      const h = el('h4', { className: 'ask-heading' });
      appendInlineContent(h, hm[1], handlers);
      wrapper.appendChild(h);
      return;
    }
    const bm = line.match(/^(?:[-*•]|\d+\.)\s+(.+)$/);
    if (bm) {
      if (!list) list = el('ul', { className: 'ask-list' });
      const li = el('li', { className: 'ask-list-item' });
      appendInlineContent(li, bm[1], handlers);
      list.appendChild(li);
      return;
    }
    flush();
    const p = el('p', { className: 'ask-para' });
    appendInlineContent(p, line, handlers);
    wrapper.appendChild(p);
  });
  flush();
  return wrapper;
}

function buildHitCard(hit, { onOpenCitation, onOpenArtifact }) {
  const im = String(hit.ref_id || '').match(/^issue:([^/]+)\/(.+)$/);
  const am = String(hit.ref_id || '').match(/^artifact:(\d+)$/);
  const issueRef = hit.issue_id && hit.card_id ? { issueId: hit.issue_id, cardId: hit.card_id } : (im ? { issueId: im[1], cardId: im[2] } : null);
  const artifactA = hit.artifact_a !== null && hit.artifact_a !== undefined ? hit.artifact_a : (am ? Number(am[1]) : null);
  const canOpen = Boolean(issueRef || artifactA !== null);
  const scope = String(hit.scope || '');
  const scoreText = typeof hit.score === 'number' && Number.isFinite(hit.score) ? hit.score.toFixed(2) : null;
  const sourceLabel = [hit.source, hit.channel].filter(Boolean).join(' / ') || 'local';
  const card = el(canOpen ? 'button' : 'div', {
    ...(canOpen ? { type: 'button' } : {}),
    className: `hit-card ${canOpen ? 'is-clickable' : ''}`.trim(),
  }, [
    el('div', { className: 'citation-meta' }, [
      badge(KIND_LABELS[hit.kind] || hit.kind || 'observation'),
      badge(sourceLabel),
      scope === 'local' ? badge('本地私密', 'badge-minority') : (scope ? badge(scope) : null),
      scoreText !== null ? badge(`相关度 ${scoreText}`) : null,
      artifactA !== null ? badge(`a:${artifactA}`) : (hit.ref_id ? badge(hit.ref_id) : null),
      hit.posted_ms ? badge(formatMs(hit.posted_ms)) : null,
    ]),
    el('div', { className: 'hit-snippet', textContent: hit.snippet || '（无摘要）' }),
  ]);
  if (canOpen) {
    card.addEventListener('click', () => {
      if (issueRef) onOpenCitation?.(issueRef.issueId, issueRef.cardId, null);
      else onOpenArtifact?.(artifactA, hit.snippet || '');
    });
  }
  return card;
}

export function initAskPanel({ container, onOpenCitation, onOpenArtifact, onOpenIssue, onWatchCreated }) {
  if (!container) return;
  clearNode(container);
  const handlers = { onOpenArtifact, onOpenCitation, onOpenIssue };
  let history = readHistory();

  const input = el('input', { id: 'ask-input', type: 'search', placeholder: '输入型号、关键词、争点，如 M4 Mac mini / AI 工具额度 / 散热器实测…', required: true });
  const effortSelect = el('select', { className: 'ask-select', 'aria-label': '推理档位' }, [
    el('option', { value: 'auto', textContent: '自动（动态）' }),
  ]);
  const limitSelect = el('select', { className: 'ask-select ask-select-sm', 'aria-label': '命中数量' }, [
    el('option', { value: '6', textContent: '6 条' }),
    el('option', { value: '10', textContent: '10 条' }),
    el('option', { value: '16', textContent: '16 条' }),
  ]);
  limitSelect.value = '10';
  const submitBtn = el('button', { type: 'submit', className: 'btn-primary', textContent: '检索问答' });
  const form = el('form', { className: 'ask-form' }, [input, effortSelect, limitSelect, submitBtn]);
  const modelHint = el('span', { className: 'muted', textContent: '正在获取模型推理档位…' });
  const chipsRow = el('div', { className: 'ask-chips-row' }, [
    el('span', { className: 'ask-chips-label', textContent: '快捷提问' }),
    ...SUGGESTIONS.map((q) => {
      const chip = el('button', { type: 'button', className: 'ask-chip', textContent: q });
      chip.addEventListener('click', () => runQuery(q));
      return chip;
    }),
  ]);
  const historyRow = el('div', { className: 'ask-history-row' });
  const resultEl = el('div', { id: 'ask-result', className: 'ask-result' });
  const box = el('div', { className: 'ask-box panel-card' }, [
    el('h2', { textContent: '问雷达（只读混合检索）' }),
    el('p', { className: 'muted', textContent: '基于已归档 Issue、Observation 与原文索引回答，不触发历史重读与长读锁。' }),
    form,
    el('div', { className: 'ask-chips-row' }, [modelHint]),
    chipsRow,
    historyRow,
  ]);
  container.append(box, resultEl);

  async function loadModelOptions() {
    try {
      const opts = await api.getAskOptions();
      const levels = Array.isArray(opts.reasoning_levels) ? opts.reasoning_levels : [];
      const modelLabel = opts.display_name || opts.model || '';
      clearNode(effortSelect);
      effortSelect.appendChild(el('option', { value: 'auto', textContent: '自动（动态）' }));
      levels.forEach((lvl) => {
        const val = String(lvl || '').trim();
        if (val) effortSelect.appendChild(el('option', { value: val, textContent: val }));
      });
      effortSelect.value = 'auto';
      modelHint.textContent = levels.length
        ? `当前模型：${modelLabel}（实时档位：${levels.join(' / ')}）`
        : `${modelLabel ? `${modelLabel} · ` : ''}推理档位列表暂不可用（仅自动）`;
    } catch {
      modelHint.textContent = '推理档位列表暂不可用（仅自动）';
    }
  }

  function renderHistory() {
    clearNode(historyRow);
    if (!history.length) return;
    historyRow.appendChild(el('span', { className: 'ask-chips-label', textContent: '最近提问' }));
    history.forEach((item) => {
      const chip = el('button', { type: 'button', className: 'ask-chip is-history', textContent: item });
      chip.addEventListener('click', () => runQuery(item));
      historyRow.appendChild(chip);
    });
    const clearBtn = el('button', { type: 'button', className: 'ask-clear-btn', textContent: '清空' });
    clearBtn.addEventListener('click', () => {
      history = [];
      try { window.localStorage.removeItem(HISTORY_KEY); } catch { /* noop */ }
      renderHistory();
    });
    historyRow.appendChild(clearBtn);
  }

  function renderAnswer(data) {
    clearNode(resultEl);
    const hits = Array.isArray(data.hits) ? data.hits : [];
    const statusRow = el('div', { className: 'badge-row' }, [
      badge(data.used_llm ? '云端综合问答' : '离线词法模式', data.used_llm ? 'badge-ok' : 'badge-minority'),
      data.effort_used ? badge(`推理档位: ${data.effort_used}`) : null,
      badge(data.vector_enabled ? 'bge-m3 向量' : '词法+图谱'),
      data.local_evidence_protected ? badge('本地私密已保护', 'badge-protected') : null,
      badge(`命中 ${hits.length} 条`),
    ]);
    const feedback = el('span', { className: 'ask-watch-feedback muted' });
    const watchBtn = el('button', { type: 'button', className: 'btn-ghost ask-watch-btn', textContent: '转为 7 天短期盯梢' });
    watchBtn.addEventListener('click', async () => {
      watchBtn.disabled = true;
      feedback.textContent = '正在创建…';
      try {
        const target = makeWatchTarget(data.query || input.value);
        await api.createWatch({ target, query: data.suggested_watch_query || data.query, expires_days: 7 });
        feedback.textContent = `已创建盯梢 ${target}（7 天有效）`;
        onWatchCreated?.();
      } catch (err) {
        watchBtn.disabled = false;
        feedback.textContent = `创建失败：${err.message}`;
      }
    });
    resultEl.appendChild(el('div', { className: 'panel-card' }, [
      el('div', { className: 'ask-result-head' }, [statusRow, el('div', { className: 'ask-watch-wrap' }, [watchBtn, feedback])]),
      renderStructuredAnswer(data.answer || '', handlers),
    ]));
    if (hits.length) {
      const list = el('div', { className: 'hit-list' });
      hits.forEach((hit) => list.appendChild(buildHitCard(hit, handlers)));
      resultEl.appendChild(list);
    }
  }

  async function runQuery(rawQuery) {
    const query = String(rawQuery || '').trim();
    if (!query) return;
    input.value = query;
    submitBtn.disabled = true;
    history = [query, ...history.filter((x) => x !== query)].slice(0, MAX_HISTORY);
    writeHistory(history);
    renderHistory();
    clearNode(resultEl);
    resultEl.appendChild(el('div', { className: 'empty-state', textContent: '检索与综合分析中…' }));
    try {
      const data = await api.askRadar(query, Number(limitSelect.value) || 10, effortSelect.value || 'auto');
      renderAnswer(data);
    } catch (err) {
      clearNode(resultEl);
      resultEl.appendChild(el('div', { className: 'empty-state', textContent: `问雷达失败：${err.message}` }));
    } finally {
      submitBtn.disabled = false;
    }
  }

  form.addEventListener('submit', (ev) => { ev.preventDefault(); runQuery(input.value); });
  renderHistory();
  loadModelOptions();
}
