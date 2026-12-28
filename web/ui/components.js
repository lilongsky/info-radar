export function el(tag, attrs = {}, children = []) {
  const node = document.createElement(tag);
  for (const [key, val] of Object.entries(attrs)) {
    if (val === null || val === undefined) continue;
    if (key === 'className') {
      node.className = val;
    } else if (key.startsWith('data-')) {
      node.setAttribute(key, String(val));
    } else if (key === 'textContent') {
      node.textContent = String(val);
    } else {
      node.setAttribute(key, String(val));
    }
  }
  const items = Array.isArray(children) ? children : [children];
  for (const child of items) {
    if (child === null || child === undefined) continue;
    node.appendChild(typeof child === 'string' ? document.createTextNode(child) : child);
  }
  return node;
}

export function clearNode(node) {
  while (node.firstChild) {
    node.removeChild(node.firstChild);
  }
}

export function formatMs(ms) {
  if (!ms) return '未知时间';
  const d = new Date(Number(ms));
  if (Number.isNaN(d.getTime())) return String(ms);
  return d.toLocaleString('zh-CN', { hour12: false });
}

export function tierLabel(tier) {
  const map = {
    flash: '快讯 · flash',
    brief: '简报 · brief',
    integrated: '整合 · integrated',
    panorama: '全景 · panorama',
    correction: '更正 · correction',
  };
  return map[tier] || String(tier || 'brief');
}

export function badge(text, extraClass = '') {
  return el('span', { className: `badge ${extraClass}`.trim(), textContent: text });
}

export function splitByCodepointSpan(text, start, end) {
  const chars = Array.from(String(text || ''));
  const s = Math.max(0, Math.min(chars.length, Number(start) || 0));
  const e = Math.max(s, Math.min(chars.length, Number(end) || s));
  return {
    before: chars.slice(0, s).join(''),
    highlight: chars.slice(s, e).join(''),
    after: chars.slice(e).join(''),
  };
}
