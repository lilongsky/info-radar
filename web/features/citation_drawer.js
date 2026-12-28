import { api } from '../api/client.js';
import { badge, clearNode, el, formatMs, splitByCodepointSpan } from '../ui/components.js';

function parseSpanRange(spanStr) {
  const m = String(spanStr || '').match(/^(\d+):(\d+)/);
  return m ? [Number(m[1]), Number(m[2])] : null;
}

function renderHighlightedText(item) {
  const text = item.text || item.quote || '';
  const range = item.span_start !== undefined && item.span_end !== undefined
    ? [item.span_start, item.span_end]
    : parseSpanRange(item.span);
  const box = el('div', { className: 'citation-text' });
  if (!range || !text) {
    box.textContent = text || item.quote || '（原文为空或已转冷归档）';
    return box;
  }
  const { before, highlight, after } = splitByCodepointSpan(text, range[0], range[1]);
  if (before) box.appendChild(document.createTextNode(before));
  if (highlight) box.appendChild(el('mark', { className: 'citation-mark', textContent: highlight }));
  if (after) box.appendChild(document.createTextNode(after));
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

function obsEntryText(entry) {
  if (typeof entry === 'string') return entry;
  if (!entry || typeof entry !== 'object') return '';
  return entry.claim || entry.position || entry.summary || entry.text || entry.quote || '';
}

function renderObservationSummary(observations) {
  const section = el('div', { className: 'drawer-obs-section' }, [
    el('h3', { className: 'drawer-section-title', textContent: `已抽取观测摘要（${observations.length}）` }),
  ]);
  observations.forEach((obs) => {
    const facts = Array.isArray(obs.facts) ? obs.facts.map(obsEntryText).filter(Boolean) : [];
    const voices = Array.isArray(obs.voices) ? obs.voices.map(obsEntryText).filter(Boolean) : [];
    const meta = el('div', { className: 'citation-meta' }, [
      obs.obs_id ? badge(String(obs.obs_id)) : null,
      obs.reader_model ? badge(String(obs.reader_model)) : null,
      obs.alert ? badge('alert', 'badge-tier-correction') : null,
      obs.rumor ? badge('rumor', 'badge-minority') : null,
    ]);
    const lines = [];
    if (facts.length) lines.push(el('div', { className: 'obs-group', textContent: `事实：${facts.join('；')}` }));
    if (voices.length) lines.push(el('div', { className: 'obs-group', textContent: `观点：${voices.join('；')}` }));
    if (!lines.length && obs.summary) lines.push(el('div', { className: 'obs-group', textContent: String(obs.summary) }));
    if (!lines.length) lines.push(el('div', { className: 'muted', textContent: '暂无结构化事实或观点字段。' }));
    section.appendChild(el('div', { className: 'citation-block' }, [meta, ...lines]));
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

  async function open(issueId, cardId, targetSid) {
    show(`期次 ${issueId} · 卡片 ${cardId}`);
    body.appendChild(el('div', { className: 'muted', textContent: '正在加载原文与 Unicode 区间…' }));
    try {
      const data = await api.getCitations(issueId, cardId);
      clearNode(body);
      const list = Array.isArray(data.citations) ? data.citations : [];
      const filtered = targetSid ? list.filter((c) => c.sid === targetSid) : list;
      const items = filtered.length ? filtered : list;
      if (!items.length) {
        body.appendChild(el('div', { className: 'empty-state', textContent: '该卡片暂无已登记的 Citation 记录。' }));
        return;
      }
      items.forEach((cit) => {
        const meta = el('div', { className: 'citation-meta' }, [
          badge(`${cit.source || 'unknown'} / ${cit.channel || '-'}`),
          cit.speaker_role ? badge(`角色: ${cit.speaker_role}`) : null,
          cit.provenance ? badge(`来源性质: ${cit.provenance}`) : null,
          badge(`a:${cit.a} · span:${cit.span}`),
          cit.posted_ms ? badge(formatMs(cit.posted_ms)) : null,
        ]);
        body.appendChild(el('div', { className: 'citation-block' }, [meta, renderHighlightedText(cit)]));
      });
    } catch (err) {
      clearNode(body);
      body.appendChild(el('div', { className: 'empty-state', textContent: `加载引文失败：${err.message}` }));
    }
  }

  async function openArtifact(artifactA, highlightText = '') {
    show(`原文归档 · a:${artifactA}`);
    body.appendChild(el('div', { className: 'muted', textContent: '正在加载归档原文与观测摘要…' }));
    try {
      const art = await api.getArtifact(artifactA);
      clearNode(body);
      const scope = String(art.scope || 'public');
      const meta = el('div', { className: 'citation-meta' }, [
        badge(`${art.source || 'unknown'} / ${art.channel || '-'}`),
        badge(scope === 'local' ? '本地私密' : `范围: ${scope}`, scope === 'local' ? 'badge-minority' : ''),
        art.storage ? badge(`存储: ${art.storage}`) : null,
        badge(`a:${art.a ?? artifactA}`),
        art.posted_ms ? badge(formatMs(art.posted_ms)) : null,
      ]);
      body.appendChild(el('div', { className: 'citation-block' }, [meta, renderArtifactHighlight(art.text, highlightText)]));
      const obs = Array.isArray(art.observations) ? art.observations : [];
      if (obs.length) body.appendChild(renderObservationSummary(obs));
    } catch (err) {
      clearNode(body);
      body.appendChild(el('div', { className: 'empty-state', textContent: `加载原文失败：${err.message}` }));
    }
  }

  return { open, openArtifact, close };
}
