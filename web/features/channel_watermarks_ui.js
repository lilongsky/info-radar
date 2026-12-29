import { sourcesApi } from '../api/sources_client.js';
import { badge, clearNode, el, formatMs, sourceLabel } from '../ui/components.js';

const WM_SOURCE_OPTS = [
  ['', '全部来源'], ['tg_group', 'Telegram'], ['qq_group', 'QQ 群'], ['wechat_group', '微信群'],
  ['wechat_mp', '公众号'], ['bilibili', 'B 站'], ['coolapk', '酷安'],
  ['xiaohongshu', '小红书'], ['xiaoheihe', '小黑盒'], ['rss', 'RSS'], ['email', '邮件'],
];

const cleanId = (raw) => String(raw || '').trim().replace(/^['"]+|['"]+$/g, '');

const setStatus = (node, text, tone = '') => {
  if (!node) return;
  node.textContent = text || '';
  node.className = `settings-status ${tone ? `is-${tone}` : ''}`.trim();
};

const ruleBadge = (row) => {
  if (row.rule_kind === 'blacklist') return badge('黑名单', 'badge-tier-correction');
  if (row.rule_kind === 'tier' || row.tier) {
    if (row.tier === 'high') return badge('高优', 'badge-ok');
    if (row.tier === 'muted') return badge('静音', 'badge-minority');
    if (row.tier === 'normal') return badge('常规');
  }
  return badge('未设规则');
};

export function buildChannelWatermarksGroup({ onRuleChanged } = {}) {
  const statusEl = el('span', { className: 'settings-status' });
  const srcSel = el('select', { className: 'settings-select', 'aria-label': '按来源筛选水位' },
    WM_SOURCE_OPTS.map(([v, t]) => el('option', { value: v, textContent: t })));
  const searchIn = el('input', { type: 'search', className: 'settings-input', placeholder: '搜索通道名称或 ID' });
  const refreshBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '刷新' });
  const listEl = el('div', { className: 'src-list src-scroll-list' }, [el('div', { className: 'src-empty', textContent: '加载中…' })]);
  let cache = [];

  function draw() {
    clearNode(listEl);
    const q = searchIn.value.trim().toLowerCase();
    const rows = q ? cache.filter((r) => `${r.channel_name || ''} ${r.channel_id || ''} ${r.source || ''}`.toLowerCase().includes(q)) : cache;
    if (!rows.length) {
      listEl.appendChild(el('div', { className: 'src-empty', textContent: cache.length ? '无匹配通道。' : '近 24 小时暂无活跃通道数据。' }));
      return;
    }
    rows.forEach((r) => {
      const cid = cleanId(r.channel_id);
      const cname = cleanId(r.channel_name) || cid;
      const applyRule = async (ruleKind, tier, label) => {
        setStatus(statusEl, `正在设置 ${cname} 为${label}…`, 'warn');
        try {
          await sourcesApi.upsertChannelRule({
            source: r.source, channel_id: cid, channel_name: cname, rule_kind: ruleKind, tier,
            reason: `水位面板一键${label}`,
          });
          setStatus(statusEl, `已将 ${cname} 设为${label}`, 'ok');
          await Promise.all([load(), onRuleChanged?.()]);
        } catch (err) {
          setStatus(statusEl, `设置失败：${err.message}`, 'err');
        }
      };
      const mkBtn = (label, cls, kind, tier) => {
        const b = el('button', { type: 'button', className: cls, textContent: label });
        b.addEventListener('click', () => applyRule(kind, tier, label));
        return b;
      };
      const meta = [
        cname !== cid ? `ID: ${cid}` : '',
        `24h 新增 ${r.recent_count ?? 0} · 累计 ${r.total_count ?? 0}`,
        r.last_ms ? `最近 ${formatMs(r.last_ms)}` : '',
      ].filter(Boolean).join(' · ');

      listEl.appendChild(el('div', { className: 'src-item' }, [
        el('div', { className: 'src-item-main' }, [
          el('div', { className: 'src-item-head' }, [
            badge(sourceLabel(r.source)),
            ruleBadge(r),
            el('span', { className: 'src-item-title', textContent: cname }),
          ]),
          el('div', { className: 'src-item-meta', textContent: meta }),
        ]),
        el('div', { className: 'src-item-actions' }, [
          mkBtn('高优', 'src-mini-btn', 'tier', 'high'),
          mkBtn('常规', 'src-mini-btn', 'tier', 'normal'),
          mkBtn('静音', 'src-mini-btn', 'tier', 'muted'),
          mkBtn('拉黑', 'btn-danger-ghost', 'blacklist', 'muted'),
        ]),
      ]));
    });
  }

  async function load() {
    setStatus(statusEl, '正在加载 24h 活跃水位…');
    try {
      const data = await sourcesApi.getChannelWatermarks({ source: srcSel.value, hours: 24, limit: 300 });
      cache = Array.isArray(data) ? data : (Array.isArray(data.channels) ? data.channels : []);
      draw();
      setStatus(statusEl, `共 ${cache.length} 个通道`);
    } catch (err) {
      clearNode(listEl);
      listEl.appendChild(el('div', { className: 'src-empty', textContent: `加载水位失败：${err.message}` }));
      setStatus(statusEl, `加载失败：${err.message}`, 'err');
    }
  }

  srcSel.addEventListener('change', load);
  searchIn.addEventListener('input', draw);
  refreshBtn.addEventListener('click', load);

  const node = el('section', { className: 'settings-group' }, [
    el('h3', { className: 'settings-group-title', textContent: '活跃通道 24h 水位与一键分级' }),
    el('div', { className: 'settings-card' }, [
      el('div', { className: 'src-toolbar' }, [el('div', { className: 'src-toolbar-group' }, [srcSel, searchIn, refreshBtn]), statusEl]),
      listEl,
    ]),
  ]);
  return { node, load };
}
