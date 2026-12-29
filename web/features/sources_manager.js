import { sourcesApi } from '../api/sources_client.js';
import { badge, clearNode, el, formatMs, sourceLabel } from '../ui/components.js';

const FEED_SOURCE_OPTS = [['rss', 'RSS / RSSHub'], ['wechat_mp', '公众号 (we-mp-rss)'], ['coolapk', '酷安 (Coolapk)'], ['xiaoheihe', '小黑盒'], ['email', '邮件账户 / 订阅'], ['custom', '自定义']];
const COLLECT_SOURCES = [['', '全部来源'], ['rss', 'RSS / 公众号 / 酷安'], ['xiaoheihe', '小黑盒'], ['mail', '邮件'], ['dropzone', 'QQ / 微信同步'], ['bilibili', 'B 站'], ['telegram', 'Telegram'], ['xiaohongshu', '小红书']];
const TIER_OPTS = [['high', '高优'], ['normal', '常规'], ['muted', '静音']];
const fmtSrc = (s) => (s === 'mail' || s === 'email' ? '邮件' : sourceLabel(s || '未知来源'));

function setStatus(node, text, tone = '') {
  if (!node) return;
  node.textContent = text || '';
  node.className = `settings-status ${tone ? `is-${tone}` : ''}`.trim();
}
function shortHash(text) {
  let h = 2166136261;
  for (let i = 0; i < text.length; i += 1) { h ^= text.charCodeAt(i); h = Math.imul(h, 16777619); }
  return (h >>> 0).toString(36).slice(0, 8);
}
function safeFeedKey(source, name, rawUrl) {
  let host = '';
  try { host = new URL(rawUrl).hostname.toLowerCase().replace(/[^a-z0-9.-]/g, '').slice(0, 40); } catch { /* ignore */ }
  const slug = String(name || '').toLowerCase().replace(/[^a-z0-9_-]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 24);
  return `${source}:${host || slug || 'feed'}:${shortHash(`${source}|${name}|${rawUrl}`)}`;
}
function sanitizeDisplayUrl(raw) {
  const s = String(raw || '').trim();
  if (!s) return '';
  try { const u = new URL(s); return `${u.host}${u.pathname === '/' ? '' : u.pathname}`; } catch { return s.split('?')[0].split('#')[0]; }
}
function formatImportSummary(res, isApply) {
  const counts = res.counts || res.imported || res.summary || res;
  if (typeof counts !== 'object' || !counts) return isApply ? '已完成 V1 配置导入。' : '已完成预检。';
  const lines = [isApply ? 'V1 配置导入完成：' : 'V1 导入预检（未写入数据）：'];
  const labels = [['source_feeds', '订阅源'], ['feeds', '订阅源'], ['telegram_accounts', 'TG 账号'], ['telegram_channels', 'TG 频道'], ['bilibili_follows', 'B 站关注'], ['channel_rules', '频道规则'], ['xhs_screen_logs', '小红书日志'], ['constitution', '宪法文件']];
  const seen = new Set();
  labels.forEach(([k, label]) => {
    if (seen.has(label) || counts[k] === undefined || counts[k] === null) return;
    seen.add(label); lines.push(`- ${label}：${typeof counts[k] === 'boolean' ? (counts[k] ? '检测到' : '无') : counts[k]}`);
  });
  if (res.constitution_copied || res.constitution_bytes) lines.push(`- 宪法文件：${res.constitution_copied ? '已同步' : '检测到'}（${res.constitution_bytes ?? 0} 字节）`);
  if (Array.isArray(res.warnings) && res.warnings.length) lines.push(`提示：${res.warnings.slice(0, 3).join('；')}`);
  if (lines.length === 1) lines.push(JSON.stringify(counts));
  return lines.join('\n');
}

function buildOpsGroup(root, cleanupFns) {
  let pollTimer = null;
  const stopPoll = () => { if (pollTimer) { clearTimeout(pollTimer); pollTimer = null; } };
  cleanupFns.push(stopPoll);

  const stEl = el('span', { className: 'settings-status' });
  const mpBadge = el('span', { className: 'src-pill', textContent: 'we-mp-rss 检查中…' });
  const mpAdminWrap = el('span', { style: 'display:inline-flex;align-items:center;gap:6px;' });
  const mpRefreshBtn = el('button', { type: 'button', className: 'src-mini-btn', textContent: '刷新状态' });
  const collectSel = el('select', { className: 'settings-select', 'aria-label': '选择采集源' }, COLLECT_SOURCES.map(([v, t]) => el('option', { value: v, textContent: t })));
  const runBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '立即采集' });
  const dryRunBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: 'V1 导入预检' });
  const applyImportBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '执行 V1 导入' });
  const importBox = el('div', { className: 'src-summary-box is-hidden' });
  const statusList = el('div', { className: 'src-list' }, [el('div', { className: 'src-empty', textContent: '正在读取采集状态…' })]);

  async function loadMpHealth() {
    clearNode(mpAdminWrap);
    try {
      const h = await sourcesApi.getWechatMpHealth();
      const ok = Boolean(h.ok || h.healthy || h.reachable);
      const ver = h.version ? ` v${String(h.version).replace(/^v/i, '')}` : '';
      mpBadge.textContent = (ok ? 'we-mp-rss 在线' : 'we-mp-rss 离线') + ver; mpBadge.className = `src-pill ${ok ? 'is-ok' : 'is-warn'}`;
      const rawUrl = String(h.admin_url || '').trim();
      try {
        const u = rawUrl ? new URL(rawUrl) : null;
        if (u && (u.protocol === 'http:' || u.protocol === 'https:')) {
          mpAdminWrap.appendChild(el('a', { href: u.href, target: '_blank', rel: 'noopener noreferrer', className: 'btn-ghost', style: 'min-height:28px;padding:3px 10px;font-size:12px;text-decoration:none;', textContent: '打开公众号后台 ↗' }));
        }
      } catch { /* ignore invalid admin_url */ }
    } catch { mpBadge.textContent = 'we-mp-rss 状态不可用'; mpBadge.className = 'src-pill is-err'; }
  }
  mpRefreshBtn.addEventListener('click', loadMpHealth);
  function extractItems(st) {
    const lr = st.last_result;
    if (lr && typeof lr === 'object' && lr.sources && typeof lr.sources === 'object') {
      return Array.isArray(lr.sources) ? lr.sources : Object.entries(lr.sources).map(([source, v]) => (typeof v === 'object' && v ? { source, ...v } : { source, ingested_count: v }));
    }
    return Array.isArray(st.sources) ? st.sources : (Array.isArray(lr) ? lr : []);
  }
  function renderCollectStatus(st) {
    clearNode(statusList);
    const items = extractItems(st);
    if (!items.length) {
      statusList.appendChild(el('div', { className: 'src-empty', textContent: st.running ? '后台正在执行原生采集…' : (st.last_finished_ms ? `上次完成：${formatMs(st.last_finished_ms)}` : '暂无原生采集执行记录。') }));
      return [];
    }
    items.forEach((s) => {
      const stName = String(s.status || '').toLowerCase();
      const isErr = s.ok === false || ['error', 'unavailable', 'failed'].includes(stName);
      const isWarn = !isErr && ['partial', 'degraded', 'stale'].includes(stName);
      const cnt = s.ingested_count ?? s.collected_count ?? s.collected;
      statusList.appendChild(el('div', { className: 'src-item' }, [
        el('div', { className: 'src-item-main' }, [
          el('div', { className: 'src-item-head' }, [
            el('span', { className: `source-dot ${isErr ? 'is-err' : (isWarn ? 'is-warn' : 'is-ok')}` }),
            el('span', { className: 'src-item-title', textContent: fmtSrc(s.source || s.name) }),
            cnt !== undefined ? badge(`新增 ${cnt}`) : null,
            isErr ? badge('失败', 'badge-tier-correction') : (isWarn ? badge('部分异常', 'badge-minority') : null),
          ]),
          s.error || s.note || s.message ? el('div', { className: 'src-item-meta', textContent: String(s.error || s.note || s.message) }) : null,
        ]),
        el('div', { className: 'source-meta', textContent: s.finished_at || s.updated_at ? formatMs(s.finished_at || s.updated_at) : '' }),
      ]));
    });
    return items;
  }
  async function pollCollect() {
    stopPoll();
    if (!root.isConnected) return;
    try {
      const st = await sourcesApi.getCollectStatus();
      const items = renderCollectStatus(st);
      if (st.running) { runBtn.disabled = true; setStatus(stEl, '采集任务运行中…', 'warn'); pollTimer = setTimeout(pollCollect, 2000); return; }
      runBtn.disabled = false;
      const errCount = Number(st.last_result?.error_count || 0);
      const badCount = items.filter((s) => ['error', 'unavailable', 'failed', 'partial', 'degraded'].includes(String(s.status || '').toLowerCase()) || s.ok === false).length;
      if (st.last_error) setStatus(stEl, `采集出错：${st.last_error}`, 'err');
      else if (errCount > 0 || badCount > 0) setStatus(stEl, `采集结束，存在 ${Math.max(errCount, badCount)} 个异常来源`, 'warn');
      else if (st.last_finished_ms) setStatus(stEl, `采集完成（${formatMs(st.last_finished_ms)}）`, 'ok');
    } catch (err) { runBtn.disabled = false; setStatus(stEl, `读取采集状态失败：${err.message}`, 'err'); }
  }
  runBtn.addEventListener('click', async () => {
    runBtn.disabled = true; const source = collectSel.value || undefined;
    setStatus(stEl, source ? `正在启动 ${fmtSrc(source)} 采集…` : '正在启动全源采集…', 'warn');
    try { const res = await sourcesApi.runCollect(source ? { source } : {}); setStatus(stEl, res.already_running ? '已有采集任务运行中…' : '已启动采集任务', 'warn'); pollTimer = setTimeout(pollCollect, 1500); }
    catch (err) { runBtn.disabled = false; setStatus(stEl, `启动采集失败：${err.message}`, 'err'); }
  });
  async function runImport(apply) {
    dryRunBtn.disabled = true; applyImportBtn.disabled = true;
    setStatus(stEl, apply ? '正在导入 V1 配置…' : '正在执行 V1 导入预检…', 'warn');
    try {
      const res = await sourcesApi.importV1Sources(apply);
      importBox.textContent = formatImportSummary(res, apply); importBox.classList.remove('is-hidden');
      setStatus(stEl, apply ? 'V1 配置已导入' : '预检完成，确认后可点击“执行 V1 导入”', 'ok');
    } catch (err) { setStatus(stEl, `${apply ? '导入' : '预检'}失败：${err.message}`, 'err'); }
    finally { dryRunBtn.disabled = false; applyImportBtn.disabled = false; }
  }
  dryRunBtn.addEventListener('click', () => runImport(false));
  applyImportBtn.addEventListener('click', () => runImport(true));
  return {
    node: el('section', { className: 'settings-group' }, [
      el('h3', { className: 'settings-group-title', textContent: '原生采集控制台与 V1 配置导入' }),
      el('div', { className: 'settings-card' }, [el('div', { className: 'src-health-bar' }, [mpBadge, mpRefreshBtn, mpAdminWrap, collectSel, runBtn, dryRunBtn, applyImportBtn]), importBox, statusList, el('div', { className: 'settings-actions' }, [stEl])]),
    ]),
    load: () => Promise.all([loadMpHealth(), pollCollect()]),
  };
}

function buildFeedsGroup() {
  const stEl = el('span', { className: 'settings-status' });
  const listEl = el('div', { className: 'src-list src-scroll-list' }, [el('div', { className: 'src-empty', textContent: '加载订阅源中…' })]);
  const filterSrc = el('select', { className: 'settings-select', 'aria-label': '筛选订阅来源' }, [el('option', { value: '', textContent: '全部类型' }), ...FEED_SOURCE_OPTS.map(([v, t]) => el('option', { value: v, textContent: t }))]);
  const addSrc = el('select', { className: 'settings-select', 'aria-label': '订阅类型' }, FEED_SOURCE_OPTS.map(([v, t]) => el('option', { value: v, textContent: t })));
  const addTier = el('select', { className: 'settings-select', 'aria-label': '优先级' }, TIER_OPTS.map(([v, t]) => el('option', { value: v, textContent: t })));
  addTier.value = 'normal';
  const addName = el('input', { type: 'text', className: 'settings-input', placeholder: '显示名称（必填）', required: true });
  const addUrl = el('input', { type: 'text', className: 'settings-input', placeholder: '订阅地址（URL）' });
  const mailKind = el('select', { className: 'settings-select', 'aria-label': '邮件采集方式' }, [el('option', { value: 'imap', textContent: 'IMAP 只读' }), el('option', { value: 'apple_mail', textContent: 'Apple Mail 只读' })]);
  const mailHost = el('input', { type: 'text', className: 'settings-input', placeholder: 'IMAP 主机（如 imap.example.com）' });
  const mailPort = el('input', { type: 'number', className: 'settings-input', value: '993', min: '1', max: '65535', placeholder: '端口 993' });
  const mailBox = el('input', { type: 'text', className: 'settings-input', value: 'INBOX', placeholder: '文件夹 INBOX' });
  const mailUser = el('input', { type: 'text', className: 'settings-input', placeholder: '邮箱用户名' });
  const mailPwdEnv = el('input', { type: 'text', className: 'settings-input', placeholder: '密码环境变量名（须以 EMAIL_/MAIL_/IMAP_ 开头）' });
  const mailFields = el('div', { className: 'src-form-grid is-hidden' }, [mailKind, mailHost, mailPort, mailBox, mailUser, mailPwdEnv]);
  const addBtn = el('button', { type: 'submit', className: 'btn-primary', textContent: '添加订阅' });
  const syncFormMode = () => {
    const isMail = addSrc.value === 'email';
    const isImap = isMail && mailKind.value === 'imap';
    addUrl.classList.toggle('is-hidden', isMail); mailFields.classList.toggle('is-hidden', !isMail);
    [mailHost, mailPort, mailUser, mailPwdEnv].forEach((n) => n.classList.toggle('is-hidden', !isImap));
  };
  addSrc.addEventListener('change', syncFormMode); mailKind.addEventListener('change', syncFormMode);
  const form = el('form', { className: 'src-form-grid' }, [addSrc, addTier, addName, addUrl, addBtn]);
  let cache = [];

  function draw() {
    clearNode(listEl);
    const fs = filterSrc.value;
    const rows = fs ? cache.filter((f) => f.source === fs) : cache;
    if (!rows.length) return listEl.appendChild(el('div', { className: 'src-empty', textContent: cache.length ? '该类型下暂无订阅源。' : '暂无订阅源，可在上方添加或执行 V1 导入。' }));
    rows.forEach((f) => {
      const id = f.id ?? f.feed_id ?? f.feed_key;
      const tierSel = el('select', { className: 'src-inline-select', 'aria-label': '订阅优先级' }, TIER_OPTS.map(([v, t]) => el('option', { value: v, textContent: t })));
      tierSel.value = TIER_OPTS.some(([v]) => v === f.tier) ? f.tier : 'normal';
      const toggleBtn = el('button', { type: 'button', className: `src-mini-btn ${f.enabled ? 'is-active' : ''}`.trim(), textContent: f.enabled ? '已启用' : '已停用' });
      const delBtn = el('button', { type: 'button', className: 'btn-danger-ghost', textContent: '删除' });
      const update = async (patch, msg) => {
        try { await sourcesApi.updateFeed(id, patch); Object.assign(f, patch); setStatus(stEl, msg, 'ok'); draw(); }
        catch (err) { setStatus(stEl, `更新失败：${err.message}`, 'err'); }
      };
      tierSel.addEventListener('change', () => update({ tier: tierSel.value }, '已更新优先级'));
      toggleBtn.addEventListener('click', () => update({ enabled: !f.enabled }, f.enabled ? '已停用订阅' : '已启用订阅'));
      delBtn.addEventListener('click', async () => {
        delBtn.disabled = true;
        try { await sourcesApi.deleteFeed(id); setStatus(stEl, '已删除订阅源', 'ok'); await load(); }
        catch (err) { delBtn.disabled = false; setStatus(stEl, `删除失败：${err.message}`, 'err'); }
      });
      const meta = f.config_json?.kind ? `${f.config_json.kind} · ${f.config_json.host || f.config_json.mailbox || f.feed_key || ''}` : sanitizeDisplayUrl(f.url || f.feed_key || '');
      listEl.appendChild(el('div', { className: 'src-item' }, [
        el('div', { className: 'src-item-main' }, [el('div', { className: 'src-item-head' }, [badge(fmtSrc(f.source)), el('span', { className: 'src-item-title', textContent: f.name || f.feed_key || String(id) })]), el('div', { className: 'src-item-meta', textContent: meta })]),
        el('div', { className: 'src-item-actions' }, [tierSel, toggleBtn, delBtn]),
      ]));
    });
  }
  async function load() {
    try { const d = await sourcesApi.getFeeds(); cache = Array.isArray(d) ? d : (Array.isArray(d.feeds) ? d.feeds : []); draw(); }
    catch (err) { clearNode(listEl); listEl.appendChild(el('div', { className: 'src-empty', textContent: `加载订阅源失败：${err.message}` })); }
  }
  form.addEventListener('submit', async (ev) => {
    ev.preventDefault(); const [src, name, url] = [addSrc.value, addName.value.trim(), addUrl.value.trim()]; if (!name) return;
    let payload;
    if (src === 'email') {
      const kind = mailKind.value; const cfg = { kind, mailbox: mailBox.value.trim() || 'INBOX', readonly: true };
      if (kind === 'imap') {
        const [host, user, pwdEnv] = [mailHost.value.trim(), mailUser.value.trim(), mailPwdEnv.value.trim()];
        if (!host || !user || !pwdEnv) return setStatus(stEl, 'IMAP 需填写主机、用户名与 password_env 名称', 'warn');
        Object.assign(cfg, { host, port: Number(mailPort.value) || 993, username: user, password_env: pwdEnv });
      }
      payload = { source: 'email', name, url: '', feed_key: safeFeedKey('email', name, `${kind}:${cfg.host || cfg.mailbox}:${cfg.username || ''}`), tier: addTier.value, enabled: true, config_json: cfg };
    } else {
      if (!url) return setStatus(stEl, '请填写订阅地址', 'warn');
      payload = { source: src, name, url, feed_key: safeFeedKey(src, name, url), tier: addTier.value, enabled: true };
    }
    addBtn.disabled = true;
    try {
      await sourcesApi.createFeed(payload);
      addName.value = ''; addUrl.value = ''; mailHost.value = ''; mailUser.value = ''; mailPwdEnv.value = '';
      setStatus(stEl, '订阅源已添加', 'ok'); await load();
    } catch (err) { setStatus(stEl, `添加失败：${err.message}`, 'err'); }
    finally { addBtn.disabled = false; }
  });
  filterSrc.addEventListener('change', draw);
  return {
    node: el('section', { className: 'settings-group' }, [
      el('h3', { className: 'settings-group-title', textContent: 'RSS / 公众号 / 小黑盒 / 邮件订阅源' }),
      el('div', { className: 'settings-card' }, [el('div', { className: 'settings-row is-stack' }, [form, mailFields]), el('div', { className: 'src-toolbar' }, [el('div', { className: 'src-toolbar-group' }, [filterSrc])]), listEl, el('div', { className: 'settings-actions' }, [stEl])]),
    ]),
    load,
  };
}

export async function renderSourcesManager(container, { renderPlatformAuthPanel } = {}) {
  if (!container) return () => {};
  clearNode(container);
  const cleanupFns = [];
  const [ops, feeds, platformHost] = [buildOpsGroup(container, cleanupFns), buildFeedsGroup(), el('div')];
  container.appendChild(el('div', { className: 'src-subpanel' }, [ops.node, feeds.node, platformHost]));
  const tasks = [ops.load(), feeds.load()];
  if (typeof renderPlatformAuthPanel === 'function') tasks.push(renderPlatformAuthPanel(platformHost).then((stop) => { if (typeof stop === 'function') cleanupFns.push(stop); }));
  await Promise.all(tasks);
  return () => cleanupFns.forEach((fn) => fn());
}
