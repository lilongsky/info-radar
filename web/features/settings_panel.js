import { api } from '../api/client.js';
import { badge, clearNode, el, formatMs, formatSyncProgressText, sourceLabel } from '../ui/components.js';

let syncPollTimer = null;
let sourcesCssInjected = false;
let activeCleanup = null;

function ensureSourcesCss() {
  if (sourcesCssInjected || typeof document === 'undefined') return;
  if (document.querySelector('link[data-sources-css="1"]')) { sourcesCssInjected = true; return; }
  const link = Object.assign(document.createElement('link'), { rel: 'stylesheet', href: '/sources.css' });
  link.setAttribute('data-sources-css', '1');
  document.head.appendChild(link);
  sourcesCssInjected = true;
}
function formatUsdMicro(val, emptyText = '$0.00') {
  if (val === null || val === undefined || val === '') return emptyText;
  const n = Number(val);
  if (!Number.isFinite(n)) return emptyText;
  const usd = n / 1_000_000;
  return usd > 0 && usd < 0.01 ? `$${usd.toFixed(4)}` : `$${usd.toFixed(2)}`;
}
function formatBudgetInput(micro) {
  const n = Number(micro);
  if (!Number.isFinite(n) || n < 0) return '2.00';
  const [i, d = ''] = (n / 1_000_000).toFixed(6).replace(/0+$/, '').replace(/\.$/, '').split('.');
  return `${i}.${d.padEnd(2, '0')}`;
}
function setStatus(node, text, tone = '') {
  if (!node) return;
  node.textContent = text || '';
  node.className = `settings-status ${tone ? `is-${tone}` : ''}`.trim();
}
const cadenceToChoice = (modes) => {
  const a = Array.isArray(modes) ? modes : ['mode_a'];
  return a.includes('mode_a') && a.includes('mode_b') ? 'both' : a.includes('mode_b') && !a.includes('mode_a') ? 'mode_b_only' : 'mode_a_only';
};
const choiceToCadence = (c, prev) => (c === 'mode_b_only' ? { cadence_modes: ['mode_b'], primary_cadence_mode: 'mode_b' } : c === 'both' ? { cadence_modes: ['mode_a', 'mode_b'], primary_cadence_mode: prev === 'mode_b' ? 'mode_b' : 'mode_a' } : { cadence_modes: ['mode_a'], primary_cadence_mode: 'mode_a' });
const makeSwitch = (id, checked, ariaLabel) => {
  const input = el('input', { type: 'checkbox', id, 'aria-label': ariaLabel }); input.checked = Boolean(checked);
  return { input, node: el('label', { className: 'hig-switch', for: id }, [input, el('span', { className: 'hig-switch-track' })]) };
};
const fieldRow = (title, desc, ctrl) => el('div', { className: 'settings-row' }, [
  el('div', { className: 'settings-row-main' }, [el('div', { className: 'settings-row-title', textContent: title }), desc ? el('div', { className: 'settings-row-desc', textContent: desc }) : null]),
  el('div', { className: 'settings-row-ctrl' }, Array.isArray(ctrl) ? ctrl : [ctrl]),
]);
const numInput = (min, max, ariaLabel, extra = {}) => el('input', { type: 'number', className: 'settings-input settings-input-sm', min: String(min), ...(max !== undefined ? { max: String(max) } : {}), 'aria-label': ariaLabel, ...extra });
const groupWrap = (title, cardChildren, noteEl = null) => el('section', { className: 'settings-group' }, [el('h3', { className: 'settings-group-title', textContent: title }), el('div', { className: 'settings-card' }, cardChildren), noteEl]);
const intentMeta = (item) => {
  const [kind, target] = [String(item.kind || ''), String(item.target || '')];
  if (kind === 'boundary' || target.startsWith('exclude:')) return { label: '屏蔽排除', cls: 'badge-tier-correction' };
  if (kind === 'watch') return { label: '短期盯梢', cls: 'badge-tier-panorama' };
  return target.startsWith('demote:') ? { label: '降低权重', cls: 'badge-minority' } : { label: '优先关注', cls: 'badge-ok' };
};
const dotClass = (status) => {
  const s = String(status || '').toLowerCase();
  return s === 'complete' || s === 'ok' ? 'is-ok' : (s === 'partial' || s === 'degraded' || s === 'stale' ? 'is-warn' : (s === 'failed' || s === 'error' ? 'is-err' : ''));
};
const permissionLabel = () => (typeof window === 'undefined' || !('Notification' in window) ? '当前浏览器不支持' : ({ granted: '已允许', denied: '已拒绝', default: '尚未授权' }[Notification.permission] || String(Notification.permission)));
function formatSyncResult(r, finishedMs) {
  if (typeof r === 'string' && r) return r;
  if (r && typeof r === 'object') {
    const [b, c, n] = [r.bridge || {}, r.cycle || r, r.native_collect || {}];
    const ing = n.total_ingested ?? b.ingested ?? b.bridged ?? b.artifacts_saved ?? r.ingested;
    if (c.skipped_before_read) {
      return `已完成（${typeof ing === 'number' ? `采集 ${ing} 条 · ` : ''}白天纯采集入库，等待晚报统一阅读）`;
    }
    const obs = c.observations_saved ?? r.observations_saved;
    const iss = Array.isArray(c.issues) ? c.issues.length : (c.issues_published ?? (Array.isArray(r.issues) ? r.issues.length : r.issues_published));
    const parts = [typeof ing === 'number' ? `同步 ${ing} 条` : '', typeof obs === 'number' ? `读入 ${obs} 条` : '', typeof iss === 'number' ? `出刊 ${iss} 期` : ''].filter(Boolean);
    if (parts.length) return `已完成（${parts.join(' · ')}）`;
  }
  return `已完成（${finishedMs ? formatMs(finishedMs) : '刚刚'}）`;
}
const urlBase64ToUint8Array = (b64) => Uint8Array.from(window.atob((b64 + '='.repeat((4 - (b64.length % 4)) % 4)).replace(/-/g, '+').replace(/_/g, '/')), (ch) => ch.charCodeAt(0));

function buildCadenceGroup(onSettingsSaved) {
  const statusEl = el('span', { className: 'settings-status' });
  const cadenceSel = el('select', { className: 'settings-select', 'aria-label': '出刊模式' }, [
    el('option', { value: 'mode_a_only', textContent: '仅模式 A：日间提醒 + 晚间全景（推荐）' }), el('option', { value: 'mode_b_only', textContent: '仅模式 B：早晚双报' }), el('option', { value: 'both', textContent: '双模式并跑' }),
  ]);
  const [amInput, pmInput] = [numInput(0, 23, '早报小时'), numInput(0, 23, '晚报小时')];
  const tzSel = el('select', { className: 'settings-select', 'aria-label': '时区偏移' });
  for (let h = -12; h <= 14; h += 1) tzSel.appendChild(el('option', { value: String(h), textContent: `UTC${h >= 0 ? '+' : ''}${h}${h === 8 ? '（北京/上海）' : ''}` }));
  const readOnlyDueSw = makeSwitch('setting-read-only-due', true, '仅到点阅读与出刊（白天纯采集）');
  const daytimeAlertsSw = makeSwitch('setting-daytime-alerts', false, '开启日间高优即时提醒');
  const budgetSw = makeSwitch('setting-budget-cap', false, '启用每日预算上限');
  const budgetUsdInput = numInput(0, undefined, '每日预算上限（美元）', { step: 'any', placeholder: '2.00' });
  const budgetRow = fieldRow('预算上限金额（美元）', '达到当日上限后暂停新的云端读取，不影响已归档内容', [el('span', { className: 'muted', textContent: '$' }), budgetUsdInput]);
  budgetRow.classList.add('is-hidden');
  budgetSw.input.addEventListener('change', () => budgetRow.classList.toggle('is-hidden', !budgetSw.input.checked));
  const spendVal = el('span', { className: 'settings-value', textContent: '读取中…' });
  const [alertCapInput, pmCapInput] = [numInput(1, 100, '日间提醒上限'), numInput(1, 200, '晚间全景上限')];
  const effortSw = makeSwitch('setting-dynamic-effort', true, '启用动态推理档位升级');
  const modelVal = el('div', { className: 'badge-row' }, [el('span', { className: 'settings-value', textContent: '读取中…' })]);
  const saveBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '保存设置' });
  let [prevPrimary, initBudgetMicro, initBudgetText] = ['mode_a', null, '2.00'];

  async function load() {
    setStatus(statusEl, '正在加载设置…');
    try {
      const data = await api.getSettings();
      const [s, info] = [data.settings || data, data.runtime_info || {}];
      prevPrimary = s.primary_cadence_mode || 'mode_a'; cadenceSel.value = cadenceToChoice(s.cadence_modes);
      [amInput.value, pmInput.value, tzSel.value] = [String(s.digest_am_hour ?? 8), String(s.digest_pm_hour ?? 21), String(s.tz_offset_hours ?? 8)];
      const hasBudget = s.daily_budget_usd_micro !== null && s.daily_budget_usd_micro !== undefined;
      initBudgetMicro = hasBudget ? Number(s.daily_budget_usd_micro) : null;
      initBudgetText = hasBudget ? formatBudgetInput(initBudgetMicro) : '2.00';
      budgetSw.input.checked = hasBudget; budgetRow.classList.toggle('is-hidden', !hasBudget); budgetUsdInput.value = initBudgetText;
      spendVal.textContent = `${formatUsdMicro(info.daily_spend_usd_micro)}（${hasBudget ? `上限 ${formatUsdMicro(initBudgetMicro)}` : '不限预算'}）`;
      [alertCapInput.value, pmCapInput.value] = [String(s.max_alert_cards_per_issue ?? 12), String(s.max_cards_per_issue ?? 60)];
      readOnlyDueSw.input.checked = Boolean(s.read_only_when_due ?? true);
      daytimeAlertsSw.input.checked = Boolean(s.enable_daytime_alerts ?? false);
      effortSw.input.checked = Boolean(s.dynamic_effort_enabled ?? true);
      clearNode(modelVal);
      if (info.model) modelVal.appendChild(badge(info.model));
      (Array.isArray(info.reasoning_levels) ? info.reasoning_levels : []).forEach((lv) => modelVal.appendChild(badge(String(lv), 'badge-ok')));
      if (!info.model && !(info.reasoning_levels || []).length) modelVal.appendChild(el('span', { className: 'settings-value', textContent: '暂不可用' }));
      setStatus(statusEl, '');
    } catch (err) { setStatus(statusEl, `加载设置失败：${err.message}`, 'err'); }
  }
  saveBtn.addEventListener('click', async () => {
    let budgetMicro = null;
    if (budgetSw.input.checked) {
      const [rawTxt, parsed] = [budgetUsdInput.value.trim(), Number(budgetUsdInput.value.trim())];
      if (initBudgetMicro !== null && rawTxt === initBudgetText) budgetMicro = initBudgetMicro;
      else if (!Number.isFinite(parsed) || parsed < 0) return setStatus(statusEl, '请输入有效的非负美元金额', 'err');
      else budgetMicro = Math.round(parsed * 1_000_000);
    }
    saveBtn.disabled = true; setStatus(statusEl, '正在保存…');
    try {
      await api.saveSettings({ ...choiceToCadence(cadenceSel.value, prevPrimary), digest_am_hour: Number(amInput.value), digest_pm_hour: Number(pmInput.value), tz_offset_hours: Number(tzSel.value), daily_budget_usd_micro: budgetMicro, max_alert_cards_per_issue: Number(alertCapInput.value), max_cards_per_issue: Number(pmCapInput.value), dynamic_effort_enabled: effortSw.input.checked, read_only_when_due: readOnlyDueSw.input.checked, enable_daytime_alerts: daytimeAlertsSw.input.checked });
      setStatus(statusEl, '已保存并实时生效', 'ok'); await load(); onSettingsSaved?.();
    } catch (err) { setStatus(statusEl, `保存失败：${err.message}`, 'err'); }
    finally { saveBtn.disabled = false; }
  });
  return { group: groupWrap('出刊节奏与推理设置', [
    fieldRow('出刊节奏模式', '默认仅运行模式 A，减少早晚重复播报', cadenceSel),
    fieldRow('早报 / 晚报时间（时）', '0–23 点整点，晚报生成全景汇总', [amInput, el('span', { className: 'muted', textContent: '点 /' }), pmInput, el('span', { className: 'muted', textContent: '点' })]),
    fieldRow('时区偏移', '用于日切边界与出刊窗口判定', tzSel),
    fieldRow('仅到点阅读与出刊（白天纯采集）', '白天只采集入库，到晚报窗口统一阅读与出刊，减少重复耗费', readOnlyDueSw.node),
    fieldRow('开启日间高优即时提醒', '默认关闭；开启后白天出现高危提醒将触发阅读与推送', daytimeAlertsSw.node),
    fieldRow('每日预算上限开关', '默认关闭（不限预算）；开启后可设置每日美元上限', budgetSw.node), budgetRow,
    fieldRow('今日预留/消耗', '统计今日已预留与已结算的模型调用费用', spendVal),
    fieldRow('提醒 / 全景卡片上限', '默认日间 12 张，晚间 60 张', [alertCapInput, el('span', { className: 'muted', textContent: '/' }), pmCapInput]),
    fieldRow('动态推理档位升级', '根据议题争议度与复杂度自动选择推理档位', effortSw.node),
    fieldRow('当前模型与可用档位', '来自 Magpie 运行时实时查询（只读）', modelVal),
    el('div', { className: 'settings-actions' }, [saveBtn, statusEl]),
  ]), load };
}

function buildIntentsGroup(onOpenChannels) {
  const statusEl = el('span', { className: 'settings-status' });
  const listEl = el('div', { className: 'intent-list' }, [el('div', { className: 'settings-row muted', textContent: '加载中…' })]);
  const kindSel = el('select', { className: 'settings-select', 'aria-label': '规则类型' }, [
    el('option', { value: 'preference', textContent: '优先关注' }), el('option', { value: 'boundary', textContent: '屏蔽排除' }), el('option', { value: 'watch', textContent: '短期盯梢' }),
  ]);
  const targetInput = el('input', { type: 'text', className: 'settings-input', placeholder: '关键词或主题（必填）', required: true });
  const noteInput = el('input', { type: 'text', className: 'settings-input', placeholder: '补充说明（可选）' });
  const addBtn = el('button', { type: 'submit', className: 'btn-primary', textContent: '添加规则' });
  const importBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '从 V1 宪法导入' });
  const editConstBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '编辑完整兴趣宪法 →' });
  editConstBtn.addEventListener('click', () => onOpenChannels?.());
  const form = el('form', { className: 'settings-form-inline' }, [kindSel, targetInput, noteInput, addBtn]);

  async function load() {
    try {
      const data = await api.getIntents();
      const items = Array.isArray(data) ? data : (Array.isArray(data.intents) ? data.intents : []);
      clearNode(listEl);
      if (!items.length) return listEl.appendChild(el('div', { className: 'settings-row muted', textContent: '暂无活跃偏好或排除规则。' }));
      items.forEach((item) => {
        const [meta, v] = [intentMeta(item), item.value];
        const valText = typeof v === 'string' ? v : (v?.note || v?.query || v?.reason || (Array.isArray(v?.keywords) ? v.keywords.join('、') : ''));
        const delBtn = el('button', { type: 'button', className: 'btn-danger-ghost', textContent: '删除' });
        delBtn.addEventListener('click', async () => {
          delBtn.disabled = true;
          try { await api.deleteIntent(item.i ?? item.id); setStatus(statusEl, '已停用该规则', 'ok'); await load(); }
          catch (err) { delBtn.disabled = false; setStatus(statusEl, `删除失败：${err.message}`, 'err'); }
        });
        listEl.appendChild(el('div', { className: 'intent-row' }, [
          el('div', { className: 'intent-main' }, [el('div', { className: 'intent-head' }, [badge(meta.label, meta.cls), el('span', { className: 'intent-target', textContent: String(item.target || '').replace(/^(exclude|demote):/, '') || '未命名规则' })]), valText ? el('div', { className: 'intent-value', textContent: String(valText) }) : null]),
          delBtn,
        ]));
      });
    } catch (err) { clearNode(listEl); listEl.appendChild(el('div', { className: 'settings-row muted', textContent: `加载规则失败：${err.message}` })); }
  }
  form.addEventListener('submit', async (ev) => {
    ev.preventDefault(); const target = targetInput.value.trim(); if (!target) return; addBtn.disabled = true;
    try { await api.createIntent({ kind: kindSel.value, target, value: noteInput.value.trim() || undefined, ...(kindSel.value === 'watch' ? { expires_days: 7 } : {}) }); targetInput.value = ''; noteInput.value = ''; setStatus(statusEl, '规则已添加', 'ok'); await load(); }
    catch (err) { setStatus(statusEl, `添加失败：${err.message}`, 'err'); } finally { addBtn.disabled = false; }
  });
  importBtn.addEventListener('click', async () => {
    importBtn.disabled = true; setStatus(statusEl, '正在从 V1 宪法导入…');
    try { const r = await api.importV1Intents(); setStatus(statusEl, `导入完成：新增 ${r.imported ?? 0} 条，跳过 ${r.skipped ?? 0} 条`, 'ok'); await load(); }
    catch (err) { setStatus(statusEl, `导入失败：${err.message}`, 'err'); } finally { importBtn.disabled = false; }
  });
  return { group: groupWrap('兴趣偏好与排除规则', [el('div', { className: 'settings-row is-stack' }, [form]), listEl, el('div', { className: 'settings-actions' }, [importBtn, editConstBtn, statusEl])], el('p', { className: 'settings-group-note', textContent: '删除操作以追加过期记录方式生效，保留完整审计历史；短期盯梢到期后自动退出。' })), load };
}

function buildSourcesGroup(container, onSyncTriggered) {
  const statusEl = el('span', { className: 'settings-status' });
  const listEl = el('div', { className: 'source-list' }, [el('div', { className: 'settings-row muted', textContent: '加载中…' })]);
  const syncBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '立即同步并检测出刊' });
  const forceBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '立即生成一期全景刊物' });
  const setBusy = (busy) => { syncBtn.disabled = busy; forceBtn.disabled = busy; };
  async function loadSources() {
    try {
      const data = await api.getSources();
      const sources = Array.isArray(data) ? data : (Array.isArray(data.sources) ? data.sources : []);
      clearNode(listEl);
      if (!sources.length) return listEl.appendChild(el('div', { className: 'settings-row muted', textContent: '暂无采集源健康记录。' }));
      sources.forEach((s) => {
        const [count, ts] = [s.collected_count ?? s.count ?? s.artifact_count ?? s.items ?? s.collected ?? '-', s.recorded_ms ?? s.updated_ms ?? s.at_ms ?? s.last_ms];
        listEl.appendChild(el('div', { className: 'source-row' }, [
          el('div', { className: 'source-main' }, [el('div', { className: 'source-head' }, [el('span', { className: `source-dot ${dotClass(s.status)}`.trim() }), el('strong', { textContent: sourceLabel(s.source || 'unknown') }), badge(`采集 ${count}`)]), s.note ? el('div', { className: 'source-note', textContent: s.note }) : null]),
          el('div', { className: 'source-meta', textContent: ts ? formatMs(ts) : '暂无时间' }),
        ]));
      });
    } catch (err) { clearNode(listEl); listEl.appendChild(el('div', { className: 'settings-row muted', textContent: `加载采集源失败：${err.message}` })); }
  }
  async function pollSync() {
    if (syncPollTimer) { clearTimeout(syncPollTimer); syncPollTimer = null; }
    if (!container.isConnected) return;
    try {
      const st = await api.getSyncStatus();
      if (st.running) { setBusy(true); setStatus(statusEl, formatSyncProgressText(st), 'warn'); syncPollTimer = setTimeout(pollSync, 2000); return; }
      setBusy(false);
      if (st.last_error) setStatus(statusEl, `同步出错：${st.last_error}`, 'err');
      else if (st.last_result) setStatus(statusEl, formatSyncResult(st.last_result, st.last_finished_ms), 'ok');
      await loadSources(); onSyncTriggered?.(st);
    } catch (err) { setBusy(false); setStatus(statusEl, `获取同步状态失败：${err.message}`, 'err'); }
  }
  async function startSync(opts) {
    setBusy(true); setStatus(statusEl, '正在启动同步任务…', 'warn');
    try { const r = await api.triggerSync(opts); setStatus(statusEl, r.already_running ? '已有同步任务在运行中…' : '同步任务已启动，正在执行…', 'warn'); syncPollTimer = setTimeout(pollSync, 1500); }
    catch (err) { setBusy(false); setStatus(statusEl, `启动同步失败：${err.message}`, 'err'); }
  }
  syncBtn.addEventListener('click', () => startSync({ respect_schedule: true }));
  forceBtn.addEventListener('click', () => startSync({ respect_schedule: false, force_publish: true }));
  return { group: groupWrap('采集源健康度与手动同步', [listEl, el('div', { className: 'settings-actions' }, [syncBtn, forceBtn, statusEl])]), load: async () => {
    await loadSources();
    try {
      const st = await api.getSyncStatus();
      if (st.running) { setBusy(true); setStatus(statusEl, formatSyncProgressText(st, '后台正在同步…'), 'warn'); syncPollTimer = setTimeout(pollSync, 2000); }
      else if (st.last_error) setStatus(statusEl, `上次同步出错：${st.last_error}`, 'err');
      else if (st.last_finished_ms) setStatus(statusEl, `上次同步：${formatMs(st.last_finished_ms)}`);
    } catch { /* ignore */ }
  } };
}

function buildPushGroup() {
  const statusEl = el('span', { className: 'settings-status' });
  const [permVal, vapidVal, countVal] = [el('span', { className: 'settings-value', textContent: permissionLabel() }), el('span', { className: 'settings-value', textContent: '检查中…' }), el('span', { className: 'settings-value', textContent: '-' })];
  const noteEl = el('p', { className: 'settings-group-note' });
  const enableBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '开启推送' });
  const testBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '发送测试推送', disabled: true });
  const disableBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '取消订阅' });
  let vapidKey = '';
  async function load() {
    permVal.textContent = permissionLabel();
    try {
      const st = await api.getPushStatus(); const configured = Boolean(st.vapid_configured); vapidKey = String(st.vapid_public_key || '');
      const subCount = Number(st.subscription_count ?? 0);
      vapidVal.textContent = configured ? '已配置' : '未配置'; countVal.textContent = `${subCount} 台设备`; enableBtn.disabled = !configured; testBtn.disabled = !(configured && subCount > 0);
      noteEl.textContent = configured ? '订阅后仅用于高优提醒与晚间全景出刊通知。' : '服务端尚未配置 VAPID 密钥，暂无法启用浏览器推送通知；配置后刷新本页即可开启。';
    } catch (err) { vapidVal.textContent = '状态不可用'; enableBtn.disabled = true; testBtn.disabled = true; setStatus(statusEl, `读取推送状态失败：${err.message}`, 'err'); }
  }
  testBtn.addEventListener('click', async () => {
    testBtn.disabled = true; setStatus(statusEl, '正在发送测试推送…', 'warn');
    try { const r = await api.testPush(); setStatus(statusEl, r.ok ? `已发送测试推送（成功 ${r.sent ?? 0} / 失败 ${r.failed ?? 0}）` : (r.detail || '测试推送未送达'), r.ok ? 'ok' : 'warn'); await load(); }
    catch (err) { setStatus(statusEl, `测试推送失败：${err.message}`, 'err'); testBtn.disabled = false; }
  });
  enableBtn.addEventListener('click', async () => {
    if (!('Notification' in window) || !('serviceWorker' in navigator) || !('PushManager' in window)) return setStatus(statusEl, '当前浏览器不支持 Web Push 推送', 'err');
    if (!vapidKey) return setStatus(statusEl, '缺少 VAPID 公钥，暂无法订阅', 'err');
    enableBtn.disabled = true;
    try {
      const perm = await Notification.requestPermission(); permVal.textContent = permissionLabel(); if (perm !== 'granted') return setStatus(statusEl, '未获得通知权限', 'warn');
      const reg = (await navigator.serviceWorker.getRegistration()) || (await navigator.serviceWorker.register('/sw.js'));
      if (!reg) return setStatus(statusEl, '未检测到 Service Worker，请先启用 PWA 后重试', 'warn');
      const sub = await reg.pushManager.subscribe({ userVisibleOnly: true, applicationServerKey: urlBase64ToUint8Array(vapidKey) });
      await api.subscribePush(sub.toJSON()); setStatus(statusEl, '已开启推送通知', 'ok'); await load();
    } catch (err) { setStatus(statusEl, `订阅失败：${err.message}`, 'err'); } finally { enableBtn.disabled = !vapidKey; }
  });
  disableBtn.addEventListener('click', async () => {
    disableBtn.disabled = true;
    try {
      const reg = 'serviceWorker' in navigator ? await navigator.serviceWorker.getRegistration() : null;
      const sub = reg ? await reg.pushManager.getSubscription() : null;
      if (!sub || !sub.endpoint) return setStatus(statusEl, '当前浏览器暂无可取消的订阅', 'warn');
      await api.unsubscribePush(sub.endpoint); await sub.unsubscribe(); setStatus(statusEl, '已取消推送订阅', 'ok'); await load();
    } catch (err) { setStatus(statusEl, `取消失败：${err.message}`, 'err'); } finally { disableBtn.disabled = false; }
  });
  return { group: groupWrap('推送通知', [fieldRow('浏览器通知权限', '系统级通知授权状态', permVal), fieldRow('服务端推送密钥（VAPID）', '未配置前不会发起推送订阅', vapidVal), fieldRow('已订阅设备数', '当前保存在服务端的推送终端', countVal), el('div', { className: 'settings-actions' }, [enableBtn, testBtn, disableBtn, statusEl])], noteEl), load };
}

const SUB_TABS = [['general', '常规与推理'], ['sources', '来源与平台'], ['channels', '频道与宪法'], ['email', '事务邮件'], ['dream', '提议与巡检']];

export async function renderSettingsPanel(container, { onSettingsSaved, onSyncTriggered } = {}) {
  if (!container) return;
  if (syncPollTimer) { clearTimeout(syncPollTimer); syncPollTimer = null; }
  if (typeof activeCleanup === 'function') { activeCleanup(); activeCleanup = null; }
  ensureSourcesCss(); clearNode(container);
  const [cadence, intents, sources, push] = [buildCadenceGroup(onSettingsSaved), buildIntentsGroup(() => switchTab('channels')), buildSourcesGroup(container, onSyncTriggered), buildPushGroup()];
  const generalPane = el('div', { className: 'settings-stack' }, [cadence.group, intents.group, sources.group, push.group]);
  const lazyPane = el('div', { className: 'settings-stack is-hidden' });
  const seg = el('div', { className: 'settings-seg', role: 'tablist', 'aria-label': '设置子页面' });
  const segBtns = {}; let switchToken = 0;

  async function switchTab(key) {
    const token = (switchToken += 1);
    if (typeof activeCleanup === 'function') { activeCleanup(); activeCleanup = null; }
    Object.entries(segBtns).forEach(([k, b]) => { b.classList.toggle('is-active', k === key); b.setAttribute('aria-selected', String(k === key)); });
    if (key === 'general') { generalPane.classList.remove('is-hidden'); lazyPane.classList.add('is-hidden'); return; }
    generalPane.classList.add('is-hidden'); lazyPane.classList.remove('is-hidden'); clearNode(lazyPane);
    lazyPane.appendChild(el('div', { className: 'settings-card' }, [el('div', { className: 'src-loading', textContent: '正在加载模块…' })]));
    try {
      let cleanup = null;
      if (key === 'sources') {
        const [{ renderSourcesManager }, { renderPlatformAuthPanel }] = await Promise.all([import('./sources_manager.js'), import('./platform_auth_ui.js')]);
        if (token !== switchToken) return;
        cleanup = await renderSourcesManager(lazyPane, { renderPlatformAuthPanel });
      } else if (key === 'dream') {
        const mod = await import('./dream_panel.js');
        if (token !== switchToken) return;
        await mod.renderDreamPanel(lazyPane);
      } else {
        const mod = await import('./channels_editor.js');
        if (token !== switchToken) return;
        await (key === 'channels' ? mod.renderChannelsEditor(lazyPane) : mod.renderEmailActionsPanel(lazyPane));
      }
      if (token === switchToken && typeof cleanup === 'function') activeCleanup = cleanup;
      else if (typeof cleanup === 'function') cleanup();
    } catch (err) {
      if (token !== switchToken) return;
      clearNode(lazyPane); lazyPane.appendChild(el('div', { className: 'settings-card' }, [el('div', { className: 'src-error-banner', textContent: `加载模块失败：${err.message}` })]));
    }
  }
  SUB_TABS.forEach(([key, label]) => {
    const b = el('button', { type: 'button', className: `settings-seg-btn ${key === 'general' ? 'is-active' : ''}`.trim(), role: 'tab', 'aria-selected': String(key === 'general'), textContent: label });
    b.addEventListener('click', () => switchTab(key)); segBtns[key] = b; seg.appendChild(b);
  });
  container.appendChild(el('div', { className: 'settings-stack' }, [el('div', { className: 'settings-subnav-wrap' }, [seg]), generalPane, lazyPane]));
  await Promise.all([cadence.load(), intents.load(), sources.load(), push.load()]);
}
