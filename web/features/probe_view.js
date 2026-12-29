import { badge, el, formatMs, formatRelativeMs, sourceLabel } from '../ui/components.js';

const PROVIDER_LABELS = { brave: 'Brave', tavily: 'Tavily' };
const UNSAFE_URL_CHARS = /[\s\u0000-\u001f\u007f<>"\\]/;

export function isLocalOnlyCard(card) {
  if (!card || typeof card !== 'object') return false;
  if (card.scope === 'local' || Boolean(card.probe?.local_only)) return true;
  if (String(card.card_id || '').startsWith('card-local-')) return true;
  if (String(card.tid || '').startsWith('top-local-')) return true;
  return Array.isArray(card.unknowns) && card.unknowns.includes('local_scope_cloud_blocked');
}

export function isValidProbe(probe) {
  return Boolean(probe && typeof probe === 'object' && typeof probe.summary === 'string');
}

export function isSafeHttpUrl(raw) {
  if (typeof raw !== 'string') return '';
  const trimmed = raw.trim();
  if (!trimmed || UNSAFE_URL_CHARS.test(trimmed)) return '';
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') return '';
    return parsed.hostname ? parsed.href : '';
  } catch {
    return '';
  }
}

export function probeBadgeSpec(probe) {
  if (!isValidProbe(probe)) return null;
  if (probe.web_verified) return { text: '已联网核实', cls: 'badge-verified' };
  if (Array.isArray(probe.web_sources) && probe.web_sources.length > 0) return { text: '已检索网页', cls: 'badge-ok' };
  if (probe.local_only) return { text: '本地深挖', cls: 'badge-protected' };
  return { text: '归档深挖', cls: 'badge-ok' };
}

export function probeHeaderBadgeSpec(probe) {
  if (!isValidProbe(probe)) return null;
  if (probe.web_verified) return { text: '已联网核实', cls: 'badge-verified' };
  if (Array.isArray(probe.web_sources) && probe.web_sources.length > 0) return { text: '已检索网页', cls: 'badge-ok' };
  return { text: '已深挖', cls: probe.local_only ? 'badge-protected' : 'badge-ok' };
}

export function syncHeaderProbeBadge(badgeRow, probe) {
  if (!badgeRow) return;
  badgeRow.querySelector('.badge-probe-marker')?.remove();
  const spec = probeHeaderBadgeSpec(probe);
  if (spec) badgeRow.appendChild(badge(spec.text, `${spec.cls} badge-probe-marker`));
}

export function probeButtonLabel(card) {
  if (isValidProbe(card?.probe)) return '重新深挖';
  return isLocalOnlyCard(card) ? '本地深挖' : '深挖';
}

function renderWebSources(sources) {
  const valid = (Array.isArray(sources) ? sources : [])
    .map((s) => ({ ...s, safeUrl: isSafeHttpUrl(s?.url) }))
    .filter((s) => s.safeUrl);
  if (!valid.length) return null;
  return el('div', { className: 'probe-sources' }, [
    el('div', { className: 'probe-section-label', textContent: `联网核实来源（${valid.length}）` }),
    ...valid.map((src) => {
      const provKey = String(src.provider || '').trim().toLowerCase();
      const provLabel = PROVIDER_LABELS[provKey] || (provKey ? provKey.toUpperCase() : '网页');
      const link = el('a', {
        className: 'probe-link', href: src.safeUrl, target: '_blank', rel: 'noopener noreferrer',
        textContent: String(src.title || src.safeUrl).trim(),
      });
      return el('div', { className: 'probe-source-item' }, [
        el('div', { className: 'probe-source-head' }, [badge(provLabel, 'probe-provider-badge'), link]),
        src.snippet ? el('div', { className: 'probe-source-snippet muted', textContent: String(src.snippet).trim() }) : null,
      ]);
    }),
  ]);
}

function renderLocalHits(hits, onOpenArtifact) {
  const items = (Array.isArray(hits) ? hits : []).filter((h) => h && typeof h === 'object');
  if (!items.length) return null;
  const nodes = items.slice(0, 12).map((hit) => {
    const srcName = sourceLabel(hit.source);
    const ch = String(hit.channel_name || hit.channel || '').trim().replace(/^['"]+|['"]+$/g, '');
    const label = [srcName, ch && ch !== '*' ? ch : ''].filter(Boolean).join(' · ') || '归档原话';
    const tip = String(hit.snippet || '').trim().slice(0, 100);
    const hasArt = hit.artifact_a !== null && hit.artifact_a !== undefined && String(hit.artifact_a) !== '';
    if (!hasArt) return el('span', { className: 'community-chip probe-hit-chip', textContent: label, title: tip || label });
    const btn = el('button', {
      type: 'button', className: 'cite-link probe-hit-chip', textContent: label,
      title: tip ? `查看归档原话 — ${tip}` : '查看归档原话',
    });
    btn.addEventListener('click', () => onOpenArtifact?.(hit.artifact_a, hit.snippet || ''));
    return btn;
  });
  return el('div', { className: 'probe-local-hits' }, [
    el('span', { className: 'probe-section-label', textContent: '关联归档' }), ...nodes,
  ]);
}

export function renderProbePanel(probe, { onOpenArtifact } = {}) {
  const spec = probeBadgeSpec(probe);
  if (!spec) return null;
  const webCount = Array.isArray(probe.web_sources) ? probe.web_sources.filter((s) => isSafeHttpUrl(s?.url)).length : 0;
  const localCount = Array.isArray(probe.local_hits) ? probe.local_hits.length : 0;
  const header = el('summary', { className: 'probe-header' }, [
    badge(spec.text, spec.cls),
    webCount > 0 ? el('span', { className: 'muted probe-meta-item', textContent: `${webCount} 篇网页` }) : null,
    localCount > 0 ? el('span', { className: 'muted probe-meta-item', textContent: `${localCount} 条归档` }) : null,
    probe.probed_ms
      ? el('span', { className: 'muted probe-meta-time', textContent: formatRelativeMs(probe.probed_ms), title: formatMs(probe.probed_ms) })
      : null,
  ]);
  const summaryText = probe.summary.trim();
  const body = el('div', { className: 'probe-body' }, [
    summaryText ? el('div', { className: 'probe-summary', textContent: summaryText }) : null,
    renderWebSources(probe.web_sources),
    renderLocalHits(probe.local_hits, onOpenArtifact),
  ]);
  return el('details', { className: 'probe-panel', open: true }, [header, body]);
}
