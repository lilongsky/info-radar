import { api } from '../api/client.js';
import {
  badge, clearNode, el, formatMs, sourceLabel, splitByCodepointSpan,
} from '../ui/components.js';

function parseSpanRange(spanStr) {
  const m = String(spanStr || '').match(/^(\d+)(?::|\.\.)(\d+)$/);
  return m ? [Number(m[1]), Number(m[2])] : null;
}

function validCodepointRange(text, start, end) {
  if (!Number.isFinite(start) || !Number.isFinite(end)) return null;
  const len = Array.from(String(text || '')).length;
  const s = Math.floor(start);
  const e = Math.floor(end);
  return s >= 0 && e > s && e <= len ? [s, e] : null;
}

function formatSourceHeader(source, channel, channelName) {
  const srcName = sourceLabel(source) || '未知来源';
  const ch = String(channelName || channel || '').trim().replace(/^['"]+|['"]+$/g, '');
  return ch && ch !== '*' ? `${srcName} · ${ch}` : srcName;
}

function renderHighlightedText(item, targetSpec = null) {
  const text = String(item.text || item.quote || '');
  const box = el('div', { className: 'citation-text' });
  if (!text) {
    box.textContent = '（原文为空或已转冷归档）';
    return box;
  }
  const candidates = [
    targetSpec ? validCodepointRange(text, Number(targetSpec.span_start), Number(targetSpec.span_end)) : null,
    targetSpec?.span ? (() => { const r = parseSpanRange(targetSpec.span); return r ? validCodepointRange(text, r[0], r[1]) : null; })() : null,
    (() => { const r = parseSpanRange(item.span); return r ? validCodepointRange(text, r[0], r[1]) : null; })(),
    validCodepointRange(text, Number(item.span_start), Number(item.span_end)),
  ];
  const range = candidates.find(Boolean) || null;
  if (range) {
    const { before, highlight, after } = splitByCodepointSpan(text, range[0], range[1]);
    if (before) box.appendChild(document.createTextNode(before));
    if (highlight) box.appendChild(el('mark', { className: 'citation-mark', textContent: highlight }));
    if (after) box.appendChild(document.createTextNode(after));
    return box;
  }
  const quote = String(targetSpec?.quote || item.quote || '').trim();
  if (quote && text.indexOf(quote) >= 0) {
    const idx = text.indexOf(quote);
    if (idx > 0) box.appendChild(document.createTextNode(text.slice(0, idx)));
    box.appendChild(el('mark', { className: 'citation-mark', textContent: quote }));
    if (idx + quote.length < text.length) box.appendChild(document.createTextNode(text.slice(idx + quote.length)));
    return box;
  }
  box.textContent = text;
  return box;
}

function renderArtifactHighlight(text, highlightText) {
  const content = String(text || '');
  const box = el('div', { className: 'citation-text' });
  if (!content) {
    box.textContent = '（原文为空或已转冷归档）';
    return box;
  }
  const rawNeedle = String(highlightText || '').trim();
  const needle = rawNeedle && content.indexOf(rawNeedle) >= 0
    ? rawNeedle
    : (rawNeedle.length > 16 ? rawNeedle.slice(0, 24) : '');
  const idx = needle ? content.indexOf(needle) : -1;
  if (idx < 0) {
    box.textContent = content;
    return box;
  }
  if (idx > 0) box.appendChild(document.createTextNode(content.slice(0, idx)));
  box.appendChild(el('mark', { className: 'citation-mark', textContent: content.slice(idx, idx + needle.length) }));
  if (idx + needle.length < content.length) box.appendChild(document.createTextNode(content.slice(idx + needle.length)));
  return box;
}

function filterTargetCitations(list, target) {
  if (!target) return { items: list, spec: null };
  if (typeof target === 'string') {
    const exact = list.filter((c) => c.sid === target);
    return { items: exact.length ? exact : list, spec: null };
  }
  const spec = target;
  const byFull = list.filter((c) => (
    (!spec.sid || c.sid === spec.sid)
    && (spec.a === undefined || spec.a === null || Number(c.a) === Number(spec.a))
    && (!spec.span || c.span === spec.span)
  ));
  if (byFull.length) return { items: byFull, spec };
  const bySidArt = list.filter((c) => (
    (!spec.sid || c.sid === spec.sid)
    && (spec.a === undefined || spec.a === null || Number(c.a) === Number(spec.a))
  ));
  if (bySidArt.length) return { items: bySidArt, spec };
  const bySid = spec.sid ? list.filter((c) => c.sid === spec.sid) : [];
  return { items: bySid.length ? bySid : list, spec };
}

function renderTechDetails(items) {
  const rows = items.filter(([, v]) => v !== null && v !== undefined && String(v).trim() !== '');
  if (!rows.length) return null;
  return el('details', { className: 'citation-tech-details' }, [
    el('summary', { textContent: '技术信息' }),
    el('div', { className: 'citation-tech-grid' }, rows.map(([k, v]) => el('span', { className: 'muted', textContent: `${k}：${v}` }))),
  ]);
}

function obsEntryText(entry) {
  if (typeof entry === 'string') return entry;
  if (!entry || typeof entry !== 'object') return '';
  return entry.claim || entry.position || entry.summary || entry.text || entry.quote || '';
}

function renderObservationSummary(observations) {
  const section = el('div', { className: 'drawer-obs-section' }, [
    el('h3', { className: 'drawer-section-title', textContent: `已抽取要点摘要（${observations.length}）` }),
  ]);
  observations.forEach((obs) => {
    const facts = Array.isArray(obs.facts) ? obs.facts.map(obsEntryText).filter(Boolean) : [];
    const voices = Array.isArray(obs.voices) ? obs.voices.map(obsEntryText).filter(Boolean) : [];
    const meta = el('div', { className: 'citation-meta' }, [
      obs.alert ? badge('高优提醒', 'badge-tier-correction') : null,
      obs.rumor ? badge('待核实传闻', 'badge-minority') : null,
    ]);
    const lines = [];
    if (facts.length) lines.push(el('div', { className: 'obs-group', textContent: `事实：${facts.join('；')}` }));
    if (voices.length) lines.push(el('div', { className: 'obs-group', textContent: `观点：${voices.join('；')}` }));
    if (!lines.length && obs.summary) lines.push(el('div', { className: 'obs-group', textContent: String(obs.summary) }));
    if (!lines.length) lines.push(el('div', { className: 'muted', textContent: '暂无结构化事实或观点摘要。' }));
    const tech = renderTechDetails([
      ['Observation ID', obs.obs_id],
      ['抽取模型', obs.reader_model],
    ]);
    section.appendChild(el('div', { className: 'citation-block' }, [meta, ...lines, tech]));
  });
  return section;
}

export function initCitationDrawer() {
  const drawer = document.getElementById('citation-drawer');
  const subtitle = document.getElementById('drawer-subtitle');
  const body = document.getElementById('drawer-body');

  function show(text) {
    drawer.classList.add('is-open');
    drawer.setAttribute('aria-hidden', 'false');
    subtitle.textContent = text;
    clearNode(body);
  }
  function close() {
    drawer.classList.remove('is-open');
    drawer.setAttribute('aria-hidden', 'true');
  }

  drawer.querySelectorAll('[data-close-drawer]').forEach((node) => node.addEventListener('click', close));
  document.addEventListener('keydown', (ev) => {
    if (ev.key === 'Escape' && drawer.classList.contains('is-open')) close();
  });

  async function open(issueId, cardId, targetSidOrCit) {
    show('正在加载原文引用…');
    body.appendChild(el('div', { className: 'muted', textContent: '正在读取来源原文与高亮片段…' }));
    try {
      const data = await api.getCitations(issueId, cardId);
      clearNode(body);
      const list = Array.isArray(data.citations) ? data.citations : [];
      const { items, spec } = filterTargetCitations(list, targetSidOrCit);
      subtitle.textContent = items.length ? `共 ${items.length} 条原话引文` : '暂无原话引文';
      if (!items.length) {
        body.appendChild(el('div', { className: 'empty-state', textContent: '该卡片暂无已登记的引用原文。' }));
        return;
      }
      items.forEach((cit) => {
        const header = el('div', { className: 'citation-meta' }, [
          el('strong', { className: 'citation-source-head', textContent: formatSourceHeader(cit.source, cit.channel, cit.channel_name) }),
          cit.posted_ms ? el('span', { className: 'muted', textContent: formatMs(cit.posted_ms) }) : null,
          cit.scope === 'local' ? badge('本地私密', 'badge-minority') : null,
          cit.speaker_role ? badge(`发言角色：${cit.speaker_role}`) : null,
          cit.provenance ? badge(`来源性质：${cit.provenance}`) : null,
        ]);
        const tech = renderTechDetails([
          ['期次 ID', issueId], ['卡片 ID', cardId], ['Topic ID', cit.tid],
          ['Artifact #', cit.a !== undefined ? `a:${cit.a}` : ''], ['句段 ID', cit.sid], ['高亮区间', cit.span],
        ]);
        body.appendChild(el('div', { className: 'citation-block' }, [header, renderHighlightedText(cit, items.length === 1 ? spec : null), tech]));
      });
    } catch (err) {
      clearNode(body);
      subtitle.textContent = '加载失败';
      body.appendChild(el('div', { className: 'empty-state', textContent: `加载引文失败：${err.message}` }));
    }
  }

  async function openArtifact(artifactA, highlightText = '') {
    show('正在加载归档原文…');
    body.appendChild(el('div', { className: 'muted', textContent: '正在读取原文与要点摘要…' }));
    try {
      const art = await api.getArtifact(artifactA);
      clearNode(body);
      const scope = String(art.scope || 'public');
      subtitle.textContent = formatSourceHeader(art.source, art.channel, art.channel_name);
      const header = el('div', { className: 'citation-meta' }, [
        el('strong', { className: 'citation-source-head', textContent: formatSourceHeader(art.source, art.channel, art.channel_name) }),
        art.posted_ms ? el('span', { className: 'muted', textContent: formatMs(art.posted_ms) }) : null,
        scope === 'local' ? badge('本地私密', 'badge-minority') : null,
        art.storage === 'cold' ? badge('冷归档') : null,
      ]);
      const tech = renderTechDetails([
        ['Artifact #', `a:${art.a ?? artifactA}`], ['UID', art.uid], ['可见范围', scope], ['存储层', art.storage],
      ]);
      body.appendChild(el('div', { className: 'citation-block' }, [header, renderArtifactHighlight(art.text, highlightText), tech]));
      const obs = Array.isArray(art.observations) ? art.observations : [];
      if (obs.length) body.appendChild(renderObservationSummary(obs));
    } catch (err) {
      clearNode(body);
      subtitle.textContent = '加载失败';
      body.appendChild(el('div', { className: 'empty-state', textContent: `加载原文失败：${err.message}` }));
    }
  }

  return { open, openArtifact, close };
}
