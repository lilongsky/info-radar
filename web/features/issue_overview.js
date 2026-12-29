import { badge, el, sourceLabel } from '../ui/components.js';

function parseDigestBullets(digestText) {
  const raw = String(digestText || '').trim();
  if (!raw) return [];
  const lines = raw.split(/\r?\n/).map((line) => line.trim()).filter(Boolean);
  const bullets = lines
    .filter((line) => /^[•\-*]/.test(line))
    .map((line) => line.replace(/^[•\-*]\s*/, '').trim())
    .filter(Boolean);
  if (bullets.length) return bullets;
  return [raw];
}

function normalizeOverview(activeIssue) {
  const ov = activeIssue?.overview;
  if (ov && typeof ov === 'object') {
    const highlights = Array.isArray(ov.highlights)
      ? ov.highlights.map((h) => String(h || '').trim()).filter(Boolean)
      : parseDigestBullets(activeIssue?.digest);
    const bySource = Array.isArray(ov.by_source)
      ? ov.by_source.filter((g) => g && g.source)
      : [];
    const headline = String(ov.headline || '').trim();
    const lengthDriftNotice = String(ov.length_drift_notice || '').trim();
    return { headline, highlights, bySource, lengthDriftNotice };
  }
  return {
    headline: '',
    highlights: parseDigestBullets(activeIssue?.digest),
    bySource: [],
    lengthDriftNotice: '',
  };
}

export function renderIssueOverview(activeIssue, { activeSource = '', onSelectSource } = {}) {
  const { headline, highlights, bySource, lengthDriftNotice } = normalizeOverview(activeIssue);
  if (!headline && !highlights.length && !bySource.length && !lengthDriftNotice) return null;

  const chipRefs = [];
  const syncActiveChips = (src) => {
    chipRefs.forEach(([key, btn]) => {
      const on = Boolean(src) && key === src;
      btn.classList.toggle('is-active', on);
      btn.setAttribute('aria-pressed', String(on));
    });
  };

  const head = el('div', { className: 'overview-header' }, [
    el('h2', { className: 'overview-title', textContent: '本期单日总结 · 核心要点' }),
    highlights.length ? badge(`${highlights.length} 条要点`, 'badge-tier-panorama') : null,
  ]);

  const headlineEl = headline && !highlights.includes(headline)
    ? el('p', { className: 'overview-headline', textContent: headline })
    : null;

  const listEl = highlights.length
    ? el('ul', { className: 'overview-highlights' }, highlights.map((text) => el('li', { textContent: text })))
    : null;

  let drawer = null;
  if (bySource.length) {
    const grid = el('div', { className: 'overview-sources-grid', role: 'group', 'aria-label': '分来源单日概览' });
    bySource.forEach((g) => {
      const src = String(g.source || '').trim();
      const on = Boolean(activeSource) && src === activeSource;
      const chip = el('button', {
        type: 'button',
        className: `source-overview-chip ${on ? 'is-active' : ''}`.trim(),
        'aria-pressed': String(on),
        title: g.summary ? `${sourceLabel(src)}：${g.summary}` : `按 ${sourceLabel(src)} 筛选`,
      }, [
        el('div', { className: 'source-chip-head' }, [
          el('span', { className: 'source-chip-name', textContent: sourceLabel(src) || src }),
          el('span', { className: 'source-chip-count', textContent: `${g.count ?? 0} 条` }),
        ]),
        g.summary ? el('div', { className: 'source-chip-summary', textContent: String(g.summary) }) : null,
      ]);
      chip.addEventListener('click', () => {
        const cur = chip.classList.contains('is-active') ? src : '';
        const next = cur === src ? '' : src;
        syncActiveChips(next);
        onSelectSource?.(next);
      });
      chipRefs.push([src, chip]);
      grid.appendChild(chip);
    });

    drawer = el('details', { className: 'overview-sources-drawer', open: true }, [
      el('summary', { textContent: `分来源单日概览（${bySource.length} 个来源 · 点击筛选）` }),
      grid,
    ]);
  }

  const driftEl = lengthDriftNotice
    ? el('p', {
      className: 'overview-drift-notice',
      textContent: lengthDriftNotice,
      style: 'margin:0;padding:8px 12px;border-radius:10px;background:var(--warn-soft);color:var(--warn);font-size:12px;line-height:1.5;',
    })
    : null;

  const card = el('section', { className: 'issue-overview-card', 'aria-label': '本期单日总结' }, [
    head, headlineEl, listEl, drawer, driftEl,
  ]);
  card._syncActiveSource = syncActiveChips;
  return card;
}
