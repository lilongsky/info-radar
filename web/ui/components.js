const SOURCE_LABELS = {
  tg_group: 'Telegram',
  qq_group: 'QQ 群',
  wechat_group: '微信群',
  wechat_mp: '公众号',
  bilibili: 'B 站',
  coolapk: '酷安',
  xiaohongshu: '小红书',
  xiaoheihe: '小黑盒',
  email: '邮件',
  rss: 'RSS',
  v1_bridge: 'V1 桥接',
};

const TIER_LABELS = {
  flash: '快讯', brief: '简报', integrated: '整合', panorama: '全景', correction: '更正',
};

const SLOT_LABELS = {
  am: '早间快讯', pm: '晚间全景', alert: '日间提醒', digest: '精选刊物', answer: '专题解答', proposal: '规则建议',
};

const BOOL_PROPS = new Set(['disabled', 'checked', 'selected', 'open', 'hidden', 'required', 'readOnly']);
const RECEIPT_WARN_RE = /预算|熔断|降级|受限|失败|中断|缺口|partial|degrad|unavailable|error/i;

export function el(tag, attrs = {}, children = []) {
  const node = document.createElement(tag);
  for (const [key, val] of Object.entries(attrs)) {
    if (val === null || val === undefined) continue;
    if (key === 'className') node.className = val;
    else if (key === 'textContent') node.textContent = String(val);
    else if (BOOL_PROPS.has(key)) node[key] = Boolean(val);
    else node.setAttribute(key, String(val));
  }
  const items = Array.isArray(children) ? children : [children];
  for (const child of items) {
    if (child === null || child === undefined || child === false) continue;
    node.appendChild(typeof child === 'string' ? document.createTextNode(child) : child);
  }
  return node;
}

export function clearNode(node) {
  if (!node) return;
  while (node.firstChild) node.removeChild(node.firstChild);
}

export function formatMs(ms) {
  if (ms === null || ms === undefined || ms === '') return '未知时间';
  const d = new Date(Number(ms));
  if (Number.isNaN(d.getTime())) return String(ms);
  return d.toLocaleString('zh-CN', { hour12: false });
}

export function formatRelativeMs(ms) {
  if (ms === null || ms === undefined || ms === '') return '未知时间';
  const num = Number(ms);
  const d = new Date(num);
  if (Number.isNaN(d.getTime())) return String(ms);
  const diffSec = Math.floor((Date.now() - num) / 1000);
  if (diffSec < 60 && diffSec >= -60) return '刚刚';
  if (diffSec >= 60 && diffSec < 3600) return `${Math.floor(diffSec / 60)} 分钟前`;
  if (diffSec >= 3600 && diffSec < 86400) return `${Math.floor(diffSec / 3600)} 小时前`;
  const mm = String(d.getMonth() + 1).padStart(2, '0');
  const dd = String(d.getDate()).padStart(2, '0');
  const hh = String(d.getHours()).padStart(2, '0');
  const mi = String(d.getMinutes()).padStart(2, '0');
  return `${mm}-${dd} ${hh}:${mi}`;
}

export function tierLabel(tier) {
  return TIER_LABELS[String(tier || 'brief').trim().toLowerCase()] || '简报';
}

export function sourceLabel(source) {
  const key = String(source || '').trim().toLowerCase();
  return key ? (SOURCE_LABELS[key] || String(source).trim()) : '';
}

export function formatSlotLabel(iss) {
  const raw = typeof iss === 'string' ? iss : (iss?.slot || iss?.id || '');
  const kind = typeof iss === 'object' && iss ? String(iss.kind || '').trim().toLowerCase() : '';
  const text = String(raw || '').trim();
  if (!text) return SLOT_LABELS[kind] || '精选刊物';

  let datePart = '';
  let rest = text;
  const dm = text.match(/^(\d{4})-(\d{2})-(\d{2})-(.+)$/);
  if (dm) { datePart = `${Number(dm[2])}月${Number(dm[3])}日`; rest = dm[4]; }
  const normalized = rest.toLowerCase();
  let slotText = '';
  const pmPlusMatch = normalized.match(/(?:^|-)pm-plus(?:-(\d+))?$/);
  const manualMatch = normalized.match(/(?:^|-)manual-(\d{2})(\d{2})(?:-\d+)?$/);
  if (pmPlusMatch) slotText = pmPlusMatch[1] ? `晚间全景（增刊 ${pmPlusMatch[1]}）` : '晚间全景（增刊）';
  else if (manualMatch) slotText = `手动快照 ${manualMatch[1]}:${manualMatch[2]}`;
  else if (normalized.endsWith('-alert') || normalized === 'alert') slotText = SLOT_LABELS.alert;
  else if (normalized.endsWith('-am') || normalized === 'am') slotText = SLOT_LABELS.am;
  else if (normalized.endsWith('-pm') || normalized === 'pm') slotText = SLOT_LABELS.pm;
  else if (normalized.endsWith('-digest') || normalized === 'digest') slotText = SLOT_LABELS.digest;
  else if (SLOT_LABELS[kind]) slotText = SLOT_LABELS[kind];
  else slotText = rest.replace(/^mode_[a-z]-?/i, '') || SLOT_LABELS.digest;

  return datePart ? `${datePart} · ${slotText}` : slotText;
}

export function formatSyncProgressText(st, fallback = '正在同步与检测出刊，请稍候…') {
  const p = st?.progress;
  if (!p || !p.active || !p.label) return fallback;
  const started = Number(p.started_ms) || 0;
  const refMs = Number(p.updated_ms) || Date.now();
  const elapsed = started > 0 && refMs >= started ? Math.floor((refMs - started) / 1000) : -1;
  const detail = p.detail ? `：${p.detail}` : '';
  const suffix = elapsed >= 0 ? `（已耗时 ${elapsed}s）` : '';
  return `${p.label}${detail}${suffix}…`;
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

export function isSourceOk(status) {
  return !status || status === 'complete' || status === 'ok';
}

export function summarizeCoverage(coverage) {
  const sources = coverage && Array.isArray(coverage.sources) ? coverage.sources : [];
  if (!sources.length) return { sources, okCount: 0, allOk: false, label: '暂无本期覆盖度回执', badgeText: '无回执' };
  const okCount = sources.filter((s) => isSourceOk(s.status)).length;
  const overallOk = isSourceOk(coverage.overall_status);
  const receiptDegraded = RECEIPT_WARN_RE.test(String(coverage.receipt_line || ''));
  const allOk = okCount === sources.length && overallOk && !receiptDegraded;
  if (allOk) {
    return {
      sources, okCount, allOk: true,
      label: `全源正常 · ${sources.length} 个来源在线`,
      badgeText: `全源正常 · ${okCount}/${sources.length}`,
    };
  }
  const hasLimitedSources = okCount < sources.length;
  const statusHead = hasLimitedSources ? '部分来源受限' : (coverage.overall_status === 'unavailable' ? '本期暂不可用' : '本期已降级');
  return {
    sources, okCount, allOk: false,
    label: `${statusHead} · ${okCount}/${sources.length} 正常`,
    badgeText: `${statusHead} · ${okCount}/${sources.length}`,
  };
}

export function formatCommunityChip(raw) {
  const text = String(raw || '').trim();
  const idx = text.indexOf(':');
  if (idx > 0 && idx < 18) {
    const [left, right] = [text.slice(0, idx).trim(), text.slice(idx + 1).trim()];
    const mapped = sourceLabel(left);
    if (mapped !== left) return right ? `${mapped} · ${right}` : mapped;
  }
  return sourceLabel(text);
}

const normCompact = (t) => String(t || '').replace(/[\s，。、；：！？""''（）()【】\[\],.;:!?"'-]/g, '').toLowerCase();

export function isNaiveConcatSummary(card, stmts) {
  const summary = String(card.summary || card.body || '').trim();
  if (!summary || !stmts.length) return false;
  const title = String(card.title || card.subject || '').trim();
  if (title && ['。', '：', ':'].some((sep) => summary.startsWith(`${title}${sep}`))) return true;
  const normSum = normCompact(summary);
  if (!normSum) return false;
  let matched = 0;
  let matchedChars = 0;
  stmts.forEach((stmt) => {
    const ns = normCompact(stmt.text);
    if (ns.length >= 8 && normSum.includes(ns)) { matched += 1; matchedChars += ns.length; }
  });
  return matched >= 2 || (stmts.length === 1 && matched === 1 && matchedChars / normSum.length >= 0.72);
}
