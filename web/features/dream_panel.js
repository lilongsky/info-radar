import { api } from '../api/client.js';
import { badge, clearNode, el, formatMs } from '../ui/components.js';

const STATUS_FILTERS = [['pending', '待确认'], ['confirmed', '已采纳'], ['closed', '已驳回或过期'], ['all', '全部']];
const KIND_META = {
  preference: ['优先关注', 'badge-ok'], rule: ['排序规则', 'badge-tier-panorama'],
  boundary: ['排除边界', 'badge-tier-correction'], watch: ['短期盯梢', 'badge-minority'],
};
const PROP_STATUS_META = {
  pending: ['待确认', 'badge-tier-panorama'], confirmed: ['已采纳', 'badge-ok'],
  rejected: ['已驳回', 'badge-tier-correction'], expired: ['已过期', 'badge-minority'],
};

const setStatus = (node, text, tone = '') => {
  if (!node) return;
  node.textContent = text || '';
  node.className = `settings-status ${tone ? `is-${tone}` : ''}`.trim();
};

const fmtVal = (val) => {
  if (val === null || val === undefined || val === '') return '';
  if (typeof val === 'string') return val;
  if (typeof val !== 'object') return String(val);
  const parts = [
    val.note || val.reason || val.summary || val.query || '',
    Array.isArray(val.keywords) && val.keywords.length ? `关键词：${val.keywords.join('、')}` : '',
  ].filter(Boolean);
  return parts.length ? parts.join(' · ') : JSON.stringify(val);
};

const pct = (v) => (typeof v === 'number' && Number.isFinite(v) ? `${(v * 100).toFixed(1)}%` : String(v ?? '-'));
const numStr = (v) => (typeof v === 'number' && Number.isFinite(v) ? (Number.isInteger(v) ? String(v) : v.toFixed(2)) : '-');

const kvRow = (title, desc, valueNode) => el('div', { className: 'settings-row' }, [
  el('div', { className: 'settings-row-main' }, [
    el('div', { className: 'settings-row-title', textContent: title }),
    desc ? el('div', { className: 'settings-row-desc', textContent: desc }) : null,
  ]),
  el('div', { className: 'settings-row-ctrl' }, Array.isArray(valueNode) ? valueNode : [valueNode]),
]);

function buildDreamGroup() {
  let activeFilter = 'pending';
  let cache = { proposals: [], counts: {}, last_run_ms: null };
  const statusEl = el('span', { className: 'settings-status' });
  const runBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '生成最新提议' });
  const reloadBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '刷新' });
  const pillsRow = el('div', { className: 'filter-pills', role: 'group', 'aria-label': '提议状态筛选' });
  const listEl = el('div', { className: 'intent-list' }, [el('div', { className: 'settings-row muted', textContent: '加载中…' })]);
  const lastRunEl = el('span', { className: 'muted', style: 'font-size:12px;' });

  const filterMatch = (p) => {
    const st = String(p.status || 'pending').toLowerCase();
    if (activeFilter === 'all') return true;
    if (activeFilter === 'closed') return st === 'rejected' || st === 'expired';
    return st === activeFilter;
  };

  function drawPills() {
    clearNode(pillsRow);
    const c = cache.counts || {};
    const countOf = { pending: c.pending ?? 0, confirmed: c.confirmed ?? 0, closed: (c.rejected ?? 0) + (c.expired ?? 0), all: (cache.proposals || []).length };
    STATUS_FILTERS.forEach(([key, label]) => {
      const on = activeFilter === key;
      const b = el('button', { type: 'button', className: `ask-chip filter-pill ${on ? 'is-active' : ''}`.trim(), 'aria-pressed': String(on), textContent: `${label} ${countOf[key]}` });
      b.addEventListener('click', () => { activeFilter = key; drawPills(); drawList(); });
      pillsRow.appendChild(b);
    });
  }

  function renderProposalRow(p) {
    const id = String(p.proposal_id || p.id || '');
    const st = String(p.status || 'pending').toLowerCase();
    const [stLabel, stCls] = PROP_STATUS_META[st] || [st, ''];
    const [kLabel, kCls] = KIND_META[String(p.kind || '').toLowerCase()] || [String(p.kind || 'rule'), ''];
    const valText = fmtVal(p.proposed_value ?? p.value);
    const cfText = String(p.counterfactual_summary || '').trim();
    const titles = Array.isArray(p.sample_titles) ? p.sample_titles.filter(Boolean).slice(0, 3) : [];
    const cfBox = cfText ? el('div', {
      style: 'padding:8px 11px;border-radius:9px;border:1px solid var(--border);border-left:3px solid var(--warn);background:var(--warn-soft);font-size:13px;line-height:1.5;color:var(--ink);',
    }, [
      el('strong', { textContent: '反事实预览：', style: 'color:var(--warn);' }),
      document.createTextNode(cfText),
      titles.length ? el('div', { className: 'muted', style: 'margin-top:4px;font-size:12px;', textContent: `参考历史：${titles.join('；')}` }) : null,
    ]) : null;
    const metaParts = [p.expires_ms ? `过期：${formatMs(p.expires_ms)}` : '', p.confirmed_ms ? `采纳：${formatMs(p.confirmed_ms)}` : '', p.rejected_reason ? `原因：${p.rejected_reason}` : ''].filter(Boolean).join(' · ');

    let actionRow = null;
    if (st === 'pending' && id) {
      const okBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '确认写入偏好' });
      const rejBtn = el('button', { type: 'button', className: 'btn-danger-ghost', textContent: '驳回' });
      okBtn.addEventListener('click', async () => {
        okBtn.disabled = true; rejBtn.disabled = true;
        setStatus(statusEl, '正在采纳并写入偏好…', 'warn');
        try {
          const r = await api.confirmDreamProposal(id);
          setStatus(statusEl, `已写入 intent#${r.intent_i ?? '-'}（匹配 ${r.matches_recorded ?? 0} 条，未触发重读）`, 'ok');
          await load();
        } catch (err) {
          okBtn.disabled = false; rejBtn.disabled = false;
          setStatus(statusEl, `确认失败：${err.message}`, 'err');
        }
      });
      rejBtn.addEventListener('click', async () => {
        okBtn.disabled = true; rejBtn.disabled = true;
        setStatus(statusEl, '正在驳回提议…', 'warn');
        try {
          await api.rejectDreamProposal(id, '用户手动驳回');
          setStatus(statusEl, '已驳回，未修改偏好', 'ok');
          await load();
        } catch (err) {
          okBtn.disabled = false; rejBtn.disabled = false;
          setStatus(statusEl, `驳回失败：${err.message}`, 'err');
        }
      });
      actionRow = el('div', { style: 'display:flex;gap:8px;flex-wrap:wrap;' }, [okBtn, rejBtn]);
    }

    return el('div', { className: 'settings-row is-stack' }, [
      el('div', { className: 'intent-head' }, [badge(stLabel, stCls), badge(kLabel, kCls), el('span', { className: 'intent-target', textContent: String(p.target || '未命名目标') })]),
      valText ? el('div', { className: 'intent-value', textContent: valText }) : null,
      cfBox, metaParts ? el('div', { className: 'muted', style: 'font-size:12px;', textContent: metaParts }) : null, actionRow,
    ]);
  }

  function drawList() {
    clearNode(listEl);
    const rows = (Array.isArray(cache.proposals) ? cache.proposals : []).filter(filterMatch);
    if (!rows.length) {
      listEl.appendChild(el('div', { className: 'settings-row muted', textContent: activeFilter === 'pending' ? '当前无待确认提议。' : '该筛选下暂无提议记录。' }));
      return;
    }
    rows.forEach((p) => listEl.appendChild(renderProposalRow(p)));
  }

  async function load() {
    try {
      const data = await api.getDreamProposals();
      cache = { proposals: Array.isArray(data.proposals) ? data.proposals : [], counts: data.counts || {}, last_run_ms: data.last_run_ms || null };
      lastRunEl.textContent = cache.last_run_ms ? `上次分析：${formatMs(cache.last_run_ms)}` : '尚未生成提议';
      drawPills(); drawList();
    } catch (err) {
      clearNode(listEl); listEl.appendChild(el('div', { className: 'settings-row muted', textContent: `加载提议失败：${err.message}` })); setStatus(statusEl, `加载失败：${err.message}`, 'err');
    }
  }

  runBtn.addEventListener('click', async () => {
    runBtn.disabled = true; setStatus(statusEl, '正在基于近期反馈生成反事实提议…', 'warn');
    try {
      const res = await api.runDreaming({});
      const gen = Array.isArray(res.generated) ? res.generated.length : (res.generated_count ?? 0);
      setStatus(statusEl, gen > 0 ? `新生成 ${gen} 条待确认提议` : '暂无足够反馈信号生成新提议', 'ok');
      activeFilter = 'pending';
      await load();
    } catch (err) {
      setStatus(statusEl, `生成失败：${err.message}`, 'err');
    } finally { runBtn.disabled = false; }
  });
  reloadBtn.addEventListener('click', load);

  const node = el('section', { className: 'settings-group' }, [
    el('h3', { className: 'settings-group-title', textContent: '受限偏好提议（Dreaming Proposals）' }),
    el('div', { className: 'settings-card' }, [
      el('div', { className: 'settings-row is-stack' }, [
        el('div', { className: 'settings-row-desc', textContent: '仅生成带历史反事实预览的有限期提议，未确认绝不写入偏好。' }),
        el('div', { style: 'display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px;' }, [pillsRow, lastRunEl]),
      ]),
      listEl,
      el('div', { className: 'settings-actions' }, [runBtn, reloadBtn, statusEl]),
    ]),
  ]);
  return { node, load };
}

function buildMaintenanceGroup() {
  const statusEl = el('span', { className: 'settings-status' });
  const bodyEl = el('div', { className: 'intent-list' }, [el('div', { className: 'settings-row muted', textContent: '加载中…' })]);
  const refreshBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '刷新状态' });

  async function load() {
    try {
      const data = await api.getMaintenanceStatus();
      clearNode(bodyEl);
      const m = data.maintenance || data.last_run || data || {};
      const lastMs = m.finished_ms ?? m.ran_ms ?? m.last_run_ms ?? m.at_ms ?? data.last_run_ms;
      const obsArch = m.observations_archived ?? m.archive_observations?.observations_archived ?? m.obs_archived ?? '-';
      const coldArch = m.artifacts_archived ?? m.cold_archived ?? m.archived_artifacts ?? '-';
      const mediaGc = m.media_gc_deleted ?? m.gc_deleted ?? m.unreferenced_deleted;
      const sentList = Array.isArray(data.sentinel_metrics) ? data.sentinel_metrics : [];
      const latestSent = sentList[0] || m.sentinel || null;
      const driftFired = Boolean(m.sentinel_drift || (m.alerts || []).some((a) => /sentinel|drift/i.test(String(a.name || a))));
      const silentDrops = Array.isArray(m.silent_drop_alerts) ? m.silent_drop_alerts
        : (Array.isArray(m.silent_drops) ? m.silent_drops : []);
      const alertStates = Array.isArray(data.alert_states) ? data.alert_states : [];
      const firingCount = alertStates.filter((a) => (Array.isArray(a) ? a[1] : a?.state) === 'firing').length;
      const quarCount = data.quarantined_count ?? data.quarantine_count ?? m.quarantined_count ?? 0;

      bodyEl.append(
        kvRow('上次维护时间', '夜间自动归档与哨兵自检执行记录', el('span', { className: 'settings-value', textContent: lastMs ? formatMs(lastMs) : '尚未执行' })),
        kvRow('观察 / 冷归档数量', mediaGc !== undefined ? `媒体垃圾回收删除 ${mediaGc} 个文件` : '按月度与冷数据策略归档', badge(`观察 ${obsArch} · 冷归档 ${coldArch}`)),
        kvRow('哨兵漂移状态', latestSent
          ? `声量/千段 ${numStr(latestSent.voices_per_1k_segments)} · 反驳率 ${pct(latestSent.rebuttal_ratio)} · 多方保留 ${pct(latestSent.multi_speaker_retention)} · 未知率 ${pct(latestSent.unknown_ratio)}`
          : '暂无哨兵快照', badge(driftFired ? '存在漂移' : '正常', driftFired ? 'badge-minority' : 'badge-ok')),
        kvRow('静默少抓告警', silentDrops.length ? silentDrops.map((x) => (typeof x === 'string' ? x : (x.source || x.message || JSON.stringify(x)))).join('；') : '各信源未触发静默少抓告警', badge(silentDrops.length ? `${silentDrops.length} 项告警` : '正常', silentDrops.length ? 'badge-minority' : 'badge-ok')),
        kvRow('隔离条目数', '模型读取/分片失败进入隔离区的记录数', badge(`${quarCount} 条`, Number(quarCount) > 0 ? 'badge-minority' : 'badge-ok')),
        kvRow('告警状态（alert_state）', alertStates.length
          ? alertStates.slice(0, 6).map((a) => (Array.isArray(a) ? `${a[0]}: ${a[1]}` : `${a.name || a.key}: ${a.state}`)).join(' · ')
          : '无历史告警状态边沿', badge(firingCount > 0 ? `触发中 ${firingCount}` : '全部已恢复', firingCount > 0 ? 'badge-tier-correction' : 'badge-ok')),
      );
      setStatus(statusEl, '');
    } catch (err) {
      clearNode(bodyEl);
      bodyEl.appendChild(el('div', { className: 'settings-row muted', textContent: `读取维护状态失败：${err.message}` }));
      setStatus(statusEl, `加载失败：${err.message}`, 'err');
    }
  }

  refreshBtn.addEventListener('click', load);
  const node = el('section', { className: 'settings-group' }, [
    el('h3', { className: 'settings-group-title', textContent: '夜间维护与哨兵自检' }),
    el('div', { className: 'settings-card' }, [bodyEl, el('div', { className: 'settings-actions' }, [refreshBtn, statusEl])]),
  ]);
  return { node, load };
}

export async function renderDreamPanel(container) {
  if (!container) return;
  clearNode(container);
  const dream = buildDreamGroup();
  const maint = buildMaintenanceGroup();
  container.appendChild(el('div', { className: 'settings-stack' }, [dream.node, maint.node]));
  await Promise.all([dream.load(), maint.load()]);
}
