import { sourcesApi } from '../api/sources_client.js';
import { badge, clearNode, el, formatMs, sourceLabel } from '../ui/components.js';
import { buildChannelWatermarksGroup } from './channel_watermarks_ui.js';

const RULE_SOURCE_OPTS = [
  ['', '全部来源'],
  ['tg_group', 'Telegram'],
  ['bilibili', 'B 站'],
  ['coolapk', '酷安'],
  ['xiaohongshu', '小红书'],
  ['wechat_mp', '公众号'],
  ['rss', 'RSS'],
  ['xiaoheihe', '小黑盒'],
  ['email', '邮件'],
  ['qq_group', 'QQ 群'],
  ['wechat_group', '微信群'],
];

const TIER_META = {
  high: { label: '高优', cls: 'badge-ok' },
  normal: { label: '常规', cls: '' },
  muted: { label: '静音', cls: 'badge-minority' },
};

const ACTION_STATUS_OPTS = [
  ['pending', '待处理'],
  ['done', '已完成'],
  ['ignored', '已忽略'],
];

function setStatus(node, text, tone = '') {
  if (!node) return;
  node.textContent = text || '';
  node.className = `settings-status ${tone ? `is-${tone}` : ''}`.trim();
}

function byteLength(str) {
  if (typeof TextEncoder !== 'undefined') return new TextEncoder().encode(str).length;
  return String(str || '').length;
}

function buildRulesGroup() {
  const statusEl = el('span', { className: 'settings-status' });
  const listEl = el('div', { className: 'src-list src-scroll-list' }, [el('div', { className: 'src-empty', textContent: '加载中…' })]);
  const filterSrc = el('select', { className: 'settings-select', 'aria-label': '按来源筛选' },
    RULE_SOURCE_OPTS.map(([v, t]) => el('option', { value: v, textContent: t })));
  const filterKind = el('select', { className: 'settings-select', 'aria-label': '按类型筛选' }, [
    el('option', { value: '', textContent: '全部规则' }),
    el('option', { value: 'tier', textContent: '仅分级' }),
    el('option', { value: 'blacklist', textContent: '仅黑名单' }),
  ]);
  const searchIn = el('input', { type: 'search', className: 'settings-input', placeholder: '搜索频道 ID、名称或原因' });

  const addSrc = el('select', { className: 'settings-select', 'aria-label': '规则来源' },
    RULE_SOURCE_OPTS.slice(1).map(([v, t]) => el('option', { value: v, textContent: t })));
  const addKind = el('select', { className: 'settings-select', 'aria-label': '规则类型' }, [
    el('option', { value: 'tier', textContent: '分级规则' }),
    el('option', { value: 'blacklist', textContent: '黑名单' }),
  ]);
  const addTier = el('select', { className: 'settings-select', 'aria-label': '频道等级' }, [
    el('option', { value: 'high', textContent: '高优 (high)' }),
    el('option', { value: 'normal', textContent: '常规 (normal)' }),
    el('option', { value: 'muted', textContent: '静音 (muted)' }),
  ]);
  const addId = el('input', { type: 'text', className: 'settings-input', placeholder: '频道 ID（必填）', required: true });
  const addName = el('input', { type: 'text', className: 'settings-input', placeholder: '频道名称（可选）' });
  const addReason = el('input', { type: 'text', className: 'settings-input', placeholder: '备注原因（可选）' });
  const addBtn = el('button', { type: 'submit', className: 'btn-primary', textContent: '保存规则' });
  addKind.addEventListener('change', () => { addTier.disabled = addKind.value === 'blacklist'; });

  const form = el('form', { className: 'src-form-grid' }, [addSrc, addKind, addTier, addId, addName, addReason, addBtn]);
  let cache = [];

  function draw() {
    clearNode(listEl);
    const fs = filterSrc.value;
    const fk = filterKind.value;
    const q = searchIn.value.trim().toLowerCase();
    const rows = cache.filter((r) => {
      if (fs && r.source !== fs) return false;
      if (fk && r.rule_kind !== fk) return false;
      if (q && !`${r.channel_id || ''} ${r.channel_name || ''} ${r.reason || ''}`.toLowerCase().includes(q)) return false;
      return true;
    });
    if (!rows.length) {
      listEl.appendChild(el('div', { className: 'src-empty', textContent: cache.length ? '无匹配规则，请调整筛选条件。' : '暂无频道分级或黑名单规则。' }));
      return;
    }
    rows.forEach((r) => {
      const isBlack = r.rule_kind === 'blacklist';
      const tm = TIER_META[r.tier] || TIER_META.normal;
      const delBtn = el('button', { type: 'button', className: 'btn-danger-ghost', textContent: '删除' });
      delBtn.addEventListener('click', async () => {
        delBtn.disabled = true;
        try {
          await sourcesApi.deleteChannelRule({ source: r.source, channel_id: r.channel_id, rule_kind: r.rule_kind });
          setStatus(statusEl, '规则已删除', 'ok');
          await load();
        } catch (err) {
          delBtn.disabled = false;
          setStatus(statusEl, `删除失败：${err.message}`, 'err');
        }
      });
      listEl.appendChild(el('div', { className: 'src-item' }, [
        el('div', { className: 'src-item-main' }, [
          el('div', { className: 'src-item-head' }, [
            badge(sourceLabel(r.source)),
            badge(isBlack ? '黑名单' : tm.label, isBlack ? 'badge-tier-correction' : tm.cls),
            el('span', { className: 'src-item-title', textContent: r.channel_name || r.channel_id }),
          ]),
          el('div', { className: 'src-item-meta', textContent: [`ID: ${r.channel_id}`, r.reason ? `原因: ${r.reason}` : ''].filter(Boolean).join(' · ') }),
        ]),
        el('div', { className: 'src-item-actions' }, [delBtn]),
      ]));
    });
  }

  async function load() {
    try {
      const data = await sourcesApi.getChannelRules();
      cache = Array.isArray(data) ? data : (Array.isArray(data.rules) ? data.rules : []);
      draw();
    } catch (err) {
      clearNode(listEl);
      listEl.appendChild(el('div', { className: 'src-empty', textContent: `加载规则失败：${err.message}` }));
    }
  }

  form.addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const channelId = addId.value.trim();
    if (!channelId) return;
    addBtn.disabled = true;
    try {
      await sourcesApi.upsertChannelRule({
        source: addSrc.value,
        channel_id: channelId,
        channel_name: addName.value.trim(),
        rule_kind: addKind.value,
        tier: addKind.value === 'blacklist' ? 'muted' : addTier.value,
        reason: addReason.value.trim(),
      });
      addId.value = '';
      addName.value = '';
      addReason.value = '';
      setStatus(statusEl, '规则已保存', 'ok');
      await load();
    } catch (err) {
      setStatus(statusEl, `保存失败：${err.message}`, 'err');
    } finally {
      addBtn.disabled = false;
    }
  });

  filterSrc.addEventListener('change', draw);
  filterKind.addEventListener('change', draw);
  searchIn.addEventListener('input', draw);

  const node = el('section', { className: 'settings-group' }, [
    el('h3', { className: 'settings-group-title', textContent: '频道分级与黑名单规则' }),
    el('div', { className: 'settings-card' }, [
      el('div', { className: 'settings-row is-stack' }, [form]),
      el('div', { className: 'src-toolbar' }, [el('div', { className: 'src-toolbar-group' }, [filterSrc, filterKind, searchIn])]),
      listEl,
      el('div', { className: 'settings-actions' }, [statusEl]),
    ]),
  ]);
  return { node, load };
}

function buildConstitutionGroup() {
  const statusEl = el('span', { className: 'settings-status' });
  const counterEl = el('span', { className: 'src-counter', textContent: '0 字节' });
  const textarea = el('textarea', { className: 'src-textarea', placeholder: '在此编辑你的信息雷达宪法（constitution.md）…', 'aria-label': '宪法内容' });
  const saveBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '保存宪法' });
  const reloadBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '重新读取' });
  let maxBytes = 65536;

  function updateCounter() {
    const n = byteLength(textarea.value);
    counterEl.textContent = `${n.toLocaleString('zh-CN')} / ${maxBytes.toLocaleString('zh-CN')} 字节`;
    counterEl.className = `src-counter ${n > maxBytes ? 'is-err' : (n > maxBytes * 0.85 ? 'is-warn' : '')}`.trim();
    saveBtn.disabled = n > maxBytes;
  }

  async function load() {
    setStatus(statusEl, '正在读取宪法文件…');
    try {
      const data = await sourcesApi.getConstitution();
      textarea.value = String(data.content ?? '');
      if (Number(data.max_bytes) > 0) maxBytes = Number(data.max_bytes);
      updateCounter();
      const ts = data.updated_ms || data.updated_at;
      setStatus(statusEl, ts ? `上次更新：${formatMs(ts)}` : '已加载最新内容');
    } catch (err) {
      setStatus(statusEl, `读取宪法失败：${err.message}`, 'err');
    }
  }

  textarea.addEventListener('input', updateCounter);
  reloadBtn.addEventListener('click', load);
  saveBtn.addEventListener('click', async () => {
    saveBtn.disabled = true;
    setStatus(statusEl, '正在保存宪法…', 'warn');
    try {
      const res = await sourcesApi.saveConstitution(textarea.value);
      const s = res?.intents_synced;
      const msg = s && typeof s === 'object'
        ? `已原子保存并同步规则（新增 ${s.imported ?? 0} / 更新退役 ${s.retired ?? 0} / 匹配 ${s.matches_recorded ?? 0} 条）`
        : `已原子保存（${res.bytes ?? byteLength(textarea.value)} 字节）`;
      setStatus(statusEl, msg, 'ok');
    } catch (err) {
      setStatus(statusEl, `保存失败：${err.message}`, 'err');
    } finally {
      updateCounter();
    }
  });

  const node = el('section', { className: 'settings-group' }, [
    el('h3', { className: 'settings-group-title', textContent: '信息雷达宪法（constitution.md）' }),
    el('div', { className: 'settings-card' }, [
      el('div', { className: 'settings-row is-stack' }, [textarea]),
      el('div', { className: 'settings-actions' }, [saveBtn, reloadBtn, counterEl, statusEl]),
    ]),
    el('p', { className: 'settings-group-note', textContent: '宪法文件以 0600 权限原子写入并自动保留变更前备份，仅在本地用于个人意图筛选。' }),
  ]);
  return { node, load };
}

export async function renderChannelsEditor(container) {
  if (!container) return;
  clearNode(container);
  const rules = buildRulesGroup();
  const watermarks = buildChannelWatermarksGroup({ onRuleChanged: () => rules.load() });
  const constitution = buildConstitutionGroup();
  container.appendChild(el('div', { className: 'src-subpanel' }, [watermarks.node, rules.node, constitution.node]));
  await Promise.all([watermarks.load(), rules.load(), constitution.load()]);
}

export async function renderEmailActionsPanel(container) {
  if (!container) return;
  clearNode(container);
  const statusEl = el('span', { className: 'settings-status' });
  const listEl = el('div', { className: 'src-list' }, [el('div', { className: 'src-empty', textContent: '正在加载事务邮件…' })]);
  const filterSel = el('select', { className: 'settings-select', 'aria-label': '筛选处理状态' }, [
    el('option', { value: '', textContent: '全部状态' }),
    ...ACTION_STATUS_OPTS.map(([v, t]) => el('option', { value: v, textContent: t })),
  ]);
  const refreshBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '刷新' });
  let cache = [];

  function draw() {
    clearNode(listEl);
    const f = filterSel.value;
    const rows = f ? cache.filter((x) => x.status === f) : cache;
    if (!rows.length) {
      listEl.appendChild(el('div', { className: 'src-empty', textContent: f ? '该状态下暂无事务邮件。' : '暂无提取出的账单、截止日或待办邮件。' }));
      return;
    }
    rows.forEach((item) => {
      const id = item.action_id || item.id;
      const btns = ACTION_STATUS_OPTS.map(([val, label]) => {
        const b = el('button', {
          type: 'button',
          className: `src-mini-btn ${item.status === val ? 'is-active' : ''}`.trim(),
          textContent: label,
        });
        b.addEventListener('click', async () => {
          if (item.status === val) return;
          b.disabled = true;
          try {
            await sourcesApi.updateEmailActionStatus(id, val);
            item.status = val;
            setStatus(statusEl, `已标记为“${label}”`, 'ok');
            draw();
          } catch (err) {
            b.disabled = false;
            setStatus(statusEl, `更新失败：${err.message}`, 'err');
          }
        });
        return b;
      });
      const kindCls = item.status === 'done' ? 'badge-ok' : (item.status === 'ignored' ? 'badge-minority' : 'badge-tier-panorama');
      listEl.appendChild(el('div', { className: 'src-item' }, [
        el('div', { className: 'src-item-main' }, [
          el('div', { className: 'src-item-head' }, [
            badge(item.kind || '待办', kindCls),
            el('span', { className: 'src-item-title', textContent: item.subject || '无主题邮件' }),
          ]),
          el('div', {
            className: 'src-item-meta',
            textContent: [
              item.sender ? `发件人：${item.sender}` : '',
              item.deadline ? `截止：${item.deadline}` : '',
              item.amount ? `金额：${item.amount}` : '',
              item.received_at ? formatMs(item.received_at) : '',
            ].filter(Boolean).join(' · '),
          }),
          item.source_snippet ? el('div', { className: 'src-email-snippet', textContent: item.source_snippet }) : null,
        ]),
        el('div', { className: 'src-item-actions' }, btns),
      ]));
    });
  }

  async function load() {
    setStatus(statusEl, '正在同步事务邮件列表…');
    try {
      const data = await sourcesApi.getEmailActions({ limit: 120 });
      cache = Array.isArray(data) ? data : (Array.isArray(data.actions) ? data.actions : []);
      draw();
      setStatus(statusEl, `共 ${cache.length} 条记录`);
    } catch (err) {
      clearNode(listEl);
      listEl.appendChild(el('div', { className: 'src-empty', textContent: `加载失败：${err.message}` }));
      setStatus(statusEl, `加载事务邮件失败：${err.message}`, 'err');
    }
  }

  filterSel.addEventListener('change', draw);
  refreshBtn.addEventListener('click', load);

  container.appendChild(el('div', { className: 'src-subpanel' }, [
    el('section', { className: 'settings-group' }, [
      el('h3', { className: 'settings-group-title', textContent: '事务邮件（账单 / 截止日 / 待办）' }),
      el('div', { className: 'settings-card' }, [
        el('div', { className: 'src-toolbar' }, [el('div', { className: 'src-toolbar-group' }, [filterSel, refreshBtn]), statusEl]),
        listEl,
      ]),
      el('p', { className: 'settings-group-note', textContent: '所有个人邮件仅以本地作用域（LOCAL）保存与展示，不进入外部搜索或远程检索。' }),
    ]),
  ]));
  await load();
}
