import { safeQrDataUri, sourcesApi } from '../api/sources_client.js';
import { badge, clearNode, el, formatMs } from '../ui/components.js';

const BILI_TIERS = [['core', '核心'], ['normal', '常规'], ['muted', '静音']];
const TG_MEDIA = [['off', '关闭'], ['on_demand', '按需'], ['always', '始终']];

const statusNode = (text = '', tone = '') => el('span', { className: `settings-status ${tone ? `is-${tone}` : ''}`.trim(), textContent: text });
function setStatus(node, text, tone = '') {
  if (!node) return;
  node.textContent = text || '';
  node.className = `settings-status ${tone ? `is-${tone}` : ''}`.trim();
}
function makeSelect(opts, ariaLabel, val) {
  const s = el('select', { className: 'src-inline-select', 'aria-label': ariaLabel }, opts.map(([v, t]) => el('option', { value: v, textContent: t })));
  s.value = opts.some(([v]) => v === val) ? val : opts[0][0];
  return s;
}
function renderQrBox(box, rawUri, caption) {
  clearNode(box);
  const src = safeQrDataUri(rawUri);
  if (!src) { box.classList.add('is-hidden'); return false; }
  const img = el('img', { className: 'src-qr-img', alt: '登录二维码' });
  img.src = src;
  box.appendChild(img);
  box.appendChild(el('div', { className: 'src-qr-caption', textContent: caption || '请使用对应 App 扫码登录' }));
  box.classList.remove('is-hidden');
  return true;
}
const fmtGroups = (g) => (Array.isArray(g) ? g.filter(Boolean).join(' / ') : String(g || '').trim());

function buildBilibiliSection(root, cleanups) {
  let qrTimer = null;
  const stopQr = () => { if (qrTimer) { clearTimeout(qrTimer); qrTimer = null; } };
  cleanups.push(stopQr);

  const [stEl, pillEl] = [statusNode(), el('span', { className: 'src-pill', textContent: '状态检查中…' })];
  const qrBox = el('div', { className: 'src-qr-box is-hidden' });
  const listEl = el('div', { className: 'src-list src-scroll-list' }, [el('div', { className: 'src-empty', textContent: '暂无关注数据' })]);
  const searchIn = el('input', { type: 'search', className: 'settings-input', placeholder: '筛选 UP 主昵称或简介' });
  const qrBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '扫码登录' });
  const syncBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '同步关注列表' });
  const logoutBtn = el('button', { type: 'button', className: 'btn-danger-ghost', textContent: '退出登录' });
  let cache = [];

  function drawFollows() {
    clearNode(listEl);
    const q = searchIn.value.trim().toLowerCase();
    const rows = q ? cache.filter((f) => `${f.uname || ''} ${f.sign || ''} ${fmtGroups(f.group_names)}`.toLowerCase().includes(q)) : cache;
    if (!rows.length) {
      return listEl.appendChild(el('div', { className: 'src-empty', textContent: q ? '没有匹配的关注 UP 主。' : '暂无关注记录，登录后点击“同步关注列表”。' }));
    }
    rows.forEach((f) => {
      const sel = makeSelect(BILI_TIERS, '关注分级', f.tier || 'normal');
      sel.addEventListener('change', async () => {
        sel.disabled = true;
        try { await sourcesApi.updateBilibiliFollowTier(f.mid, sel.value); f.tier = sel.value; setStatus(stEl, `已更新 ${f.uname || f.mid} 分级`, 'ok'); }
        catch (err) { setStatus(stEl, `更新分级失败：${err.message}`, 'err'); }
        finally { sel.disabled = false; }
      });
      const grp = fmtGroups(f.group_names);
      listEl.appendChild(el('div', { className: 'src-item' }, [
        el('div', { className: 'src-item-main' }, [
          el('div', { className: 'src-item-head' }, [el('span', { className: 'src-item-title', textContent: f.uname || `MID ${f.mid}` }), f.special ? badge('特别关注', 'badge-ok') : null, grp ? badge(grp) : null]),
          f.sign ? el('div', { className: 'src-item-meta', textContent: String(f.sign).slice(0, 100) }) : null,
        ]),
        el('div', { className: 'src-item-actions' }, [sel]),
      ]));
    });
  }
  async function loadStatus() {
    try {
      const d = await sourcesApi.getBilibiliStatus();
      const ok = Boolean(d.logged_in || d.authenticated);
      const name = d.account?.uname || d.account?.display_name || d.uname || d.display_name || '';
      pillEl.textContent = ok ? `已登录${name ? ` · ${name}` : ''}` : '未登录';
      pillEl.className = `src-pill ${ok ? 'is-ok' : 'is-warn'}`; logoutBtn.disabled = !ok;
    } catch (err) { pillEl.textContent = '状态不可用'; pillEl.className = 'src-pill is-err'; setStatus(stEl, `读取 B 站状态失败：${err.message}`, 'err'); }
  }
  async function loadFollows() {
    try {
      const d = await sourcesApi.getBilibiliFollows({ limit: 300 });
      cache = Array.isArray(d) ? d : (Array.isArray(d.follows) ? d.follows : []);
      drawFollows();
    } catch (err) { clearNode(listEl); listEl.appendChild(el('div', { className: 'src-empty', textContent: `加载关注列表失败：${err.message}` })); }
  }
  qrBtn.addEventListener('click', async () => {
    stopQr(); qrBtn.disabled = true; setStatus(stEl, '正在生成 B 站登录二维码…');
    try {
      const res = await sourcesApi.generateBilibiliQr();
      const key = res.qrcode_key || res.key || '';
      if (!renderQrBox(qrBox, res.qr_svg_data_uri || res.qr_data_uri || res.qr_svg || res.qr_image, '请打开哔哩哔哩 App 扫码并确认登录')) return setStatus(stEl, '二维码格式校验未通过', 'err');
      setStatus(stEl, '等待扫码确认…', 'warn');
      const poll = async () => {
        if (!root.isConnected) return;
        try {
          const p = await sourcesApi.pollBilibiliQr(key);
          const s = String(p.status || p.state || '').toLowerCase();
          if (['confirmed', 'ok', 'logged_in'].includes(s) || p.logged_in) { qrBox.classList.add('is-hidden'); setStatus(stEl, 'B 站登录成功', 'ok'); return loadStatus(); }
          if (s === 'expired' || s === 'error') { qrBox.classList.add('is-hidden'); return setStatus(stEl, p.message || '二维码已过期，请重新获取', 'err'); }
          setStatus(stEl, s === 'scanned' ? '已扫码，请在手机端确认…' : '等待扫码确认…', 'warn'); qrTimer = setTimeout(poll, 2200);
        } catch (err) { setStatus(stEl, `轮询失败：${err.message}`, 'err'); }
      };
      qrTimer = setTimeout(poll, 2200);
    } catch (err) { setStatus(stEl, `生成二维码失败：${err.message}`, 'err'); }
    finally { qrBtn.disabled = false; }
  });
  syncBtn.addEventListener('click', async () => {
    syncBtn.disabled = true; setStatus(stEl, '正在同步关注列表…', 'warn');
    try { const r = await sourcesApi.syncBilibiliFollows(); setStatus(stEl, `同步完成（共 ${r.synced ?? r.count ?? 0} 位）`, 'ok'); await loadFollows(); }
    catch (err) { setStatus(stEl, `同步失败：${err.message}`, 'err'); }
    finally { syncBtn.disabled = false; }
  });
  logoutBtn.addEventListener('click', async () => {
    logoutBtn.disabled = true; stopQr(); qrBox.classList.add('is-hidden');
    try { await sourcesApi.logoutBilibili(); setStatus(stEl, '已退出 B 站登录', 'ok'); await loadStatus(); }
    catch (err) { setStatus(stEl, `退出失败：${err.message}`, 'err'); }
  });
  searchIn.addEventListener('input', drawFollows);
  return {
    node: el('div', { className: 'settings-card' }, [el('div', { className: 'src-health-bar' }, [pillEl, qrBtn, syncBtn, logoutBtn, stEl]), qrBox, el('div', { className: 'src-toolbar' }, [el('div', { className: 'src-toolbar-group' }, [searchIn])]), listEl]),
    load: () => Promise.all([loadStatus(), loadFollows()]),
  };
}

function buildTelegramSection(root, cleanups) {
  let qrTimer = null;
  const stopQr = () => { if (qrTimer) { clearTimeout(qrTimer); qrTimer = null; } };
  cleanups.push(stopQr);

  const stEl = statusNode();
  const qrBox = el('div', { className: 'src-qr-box is-hidden' });
  const accList = el('div', { className: 'src-list' }, [el('div', { className: 'src-empty', textContent: '加载账号中…' })]);
  const chList = el('div', { className: 'src-list src-scroll-list' }, [el('div', { className: 'src-empty', textContent: '选择账号后查看频道列表' })]);
  const labelIn = el('input', { type: 'text', className: 'settings-input', placeholder: '新账号备注（如 主号）' });
  const addBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '添加账号' });
  const phoneIn = el('input', { type: 'tel', className: 'settings-input', placeholder: '手机号（含区号）' });
  const codeIn = el('input', { type: 'text', className: 'settings-input settings-input-sm', placeholder: '验证码' });
  const pwdIn = el('input', { type: 'password', className: 'settings-input', placeholder: '两步验证密码（可选）' });
  const sendBtn = el('button', { type: 'button', className: 'src-mini-btn', textContent: '发送验证码' });
  const verifyBtn = el('button', { type: 'button', className: 'src-mini-btn', textContent: '确认登录' });
  const authBar = el('div', { className: 'src-toolbar is-hidden' }, [el('div', { className: 'src-toolbar-group' }, [phoneIn, sendBtn, codeIn, pwdIn, verifyBtn])]);
  let [activeId, authKey, needs2fa] = ['', '', false];
  const isOkAuth = (r) => {
    const s = String(r?.status || '').toLowerCase();
    return s !== 'expired' && s !== 'error' && (r?.logged_in === true || r?.authorized === true || ['authorized', 'ok', 'confirmed'].includes(s));
  };
  const is2faResp = (r) => {
    const s = String(r?.status || '').toLowerCase();
    return Boolean(r?.needs_password || r?.requires_2fa || s === '2fa_required' || s === 'password_required');
  };

  async function loadChannels(accountId) {
    activeId = accountId;
    if (!accountId) { clearNode(chList); return chList.appendChild(el('div', { className: 'src-empty', textContent: '请先添加并选择 Telegram 账号。' })); }
    try {
      const d = await sourcesApi.getTelegramChannels(accountId);
      const rows = Array.isArray(d) ? d : (Array.isArray(d.channels) ? d.channels : []);
      clearNode(chList);
      if (!rows.length) return chList.appendChild(el('div', { className: 'src-empty', textContent: '暂无频道，请点击账号旁的“同步频道”。' }));
      rows.forEach((ch) => {
        const enBtn = el('button', { type: 'button', className: `src-mini-btn ${ch.enabled ? 'is-active' : ''}`.trim(), textContent: ch.enabled ? '已启用' : '已停用' });
        const modeSel = makeSelect(TG_MEDIA, '媒体模式', ch.media_mode || 'off');
        const patch = async (p, msg) => {
          try {
            await sourcesApi.updateTelegramChannel(accountId, ch.channel_id, p);
            Object.assign(ch, p);
            enBtn.textContent = ch.enabled ? '已启用' : '已停用';
            enBtn.className = `src-mini-btn ${ch.enabled ? 'is-active' : ''}`.trim();
            setStatus(stEl, msg, 'ok');
          } catch (err) { setStatus(stEl, `更新频道失败：${err.message}`, 'err'); }
        };
        enBtn.addEventListener('click', () => patch({ enabled: !ch.enabled }, ch.enabled ? '已停用频道' : '已启用频道'));
        modeSel.addEventListener('change', () => patch({ media_mode: modeSel.value }, '已更新媒体模式'));
        chList.appendChild(el('div', { className: 'src-item' }, [
          el('div', { className: 'src-item-main' }, [
            el('div', { className: 'src-item-head' }, [el('span', { className: 'src-item-title', textContent: ch.title || ch.channel_id }), ch.kind ? badge(String(ch.kind)) : null]),
            el('div', { className: 'src-item-meta', textContent: ch.username ? `@${ch.username}` : String(ch.channel_id) }),
          ]),
          el('div', { className: 'src-item-actions' }, [modeSel, enBtn]),
        ]));
      });
    } catch (err) { clearNode(chList); chList.appendChild(el('div', { className: 'src-empty', textContent: `加载频道失败：${err.message}` })); }
  }
  async function startQr(accId) {
    stopQr(); activeId = accId; authKey = ''; needs2fa = false; codeIn.disabled = false; authBar.classList.remove('is-hidden'); setStatus(stEl, '正在生成 Telegram 二维码…');
    try {
      const res = await sourcesApi.startTelegramQr(accId);
      authKey = String(res.auth_key || res.token || '');
      if (!renderQrBox(qrBox, res.qr_svg_data_uri || res.qr_data_uri || res.qr_svg, '请打开 Telegram -> 设置 -> 设备 -> 关联桌面设备扫码')) return setStatus(stEl, '二维码格式校验未通过', 'err');
      setStatus(stEl, '等待扫码确认…', 'warn');
      const poll = async () => {
        if (!root.isConnected) return;
        try {
          const p = await sourcesApi.pollTelegramQr(accId, authKey || undefined);
          if (isOkAuth(p)) { qrBox.classList.add('is-hidden'); needs2fa = false; codeIn.disabled = false; setStatus(stEl, 'Telegram 登录成功', 'ok'); return loadAccounts(); }
          if (is2faResp(p)) { needs2fa = true; codeIn.value = ''; codeIn.disabled = true; pwdIn.focus(); return setStatus(stEl, '已扫码，请输入两步验证密码并点击“确认登录”', 'warn'); }
          if (p.status === 'expired' || p.status === 'error') { qrBox.classList.add('is-hidden'); return setStatus(stEl, p.message || '二维码已过期', 'err'); }
          qrTimer = setTimeout(poll, 2500);
        } catch (err) { setStatus(stEl, `轮询失败：${err.message}`, 'err'); }
      };
      qrTimer = setTimeout(poll, 2500);
    } catch (err) { setStatus(stEl, `启动扫码失败：${err.message}`, 'err'); }
  }
  async function loadAccounts() {
    try {
      const d = await sourcesApi.getTelegramAccounts();
      const rows = Array.isArray(d) ? d : (Array.isArray(d.accounts) ? d.accounts : []);
      clearNode(accList);
      if (!rows.length) { accList.appendChild(el('div', { className: 'src-empty', textContent: '暂无 Telegram 账号，可在上方添加。' })); return loadChannels(''); }
      rows.forEach((acc) => {
        const id = acc.account_id || acc.id;
        const qrBtn = el('button', { type: 'button', className: 'src-mini-btn', textContent: '扫码/验证' });
        const syncChBtn = el('button', { type: 'button', className: 'src-mini-btn', textContent: '同步频道' });
        const viewBtn = el('button', { type: 'button', className: `src-mini-btn ${id === activeId ? 'is-active' : ''}`.trim(), textContent: '查看频道' });
        const enBtn = el('button', { type: 'button', className: 'src-mini-btn', textContent: acc.enabled ? '停用' : '启用' });
        qrBtn.addEventListener('click', () => startQr(id));
        viewBtn.addEventListener('click', () => loadChannels(id));
        syncChBtn.addEventListener('click', async () => {
          syncChBtn.disabled = true; setStatus(stEl, '正在同步频道列表…', 'warn');
          try { const r = await sourcesApi.syncTelegramChannels(id); setStatus(stEl, `已同步 ${r.synced ?? r.count ?? 0} 个频道`, 'ok'); await loadChannels(id); }
          catch (err) { setStatus(stEl, `同步频道失败：${err.message}`, 'err'); }
          finally { syncChBtn.disabled = false; }
        });
        enBtn.addEventListener('click', async () => {
          try { await sourcesApi.toggleTelegramAccount(id, !acc.enabled); await loadAccounts(); }
          catch (err) { setStatus(stEl, `切换状态失败：${err.message}`, 'err'); }
        });
        accList.appendChild(el('div', { className: 'src-item' }, [
          el('div', { className: 'src-item-main' }, [
            el('div', { className: 'src-item-head' }, [el('span', { className: 'src-item-title', textContent: acc.label || acc.display_name || id }), el('span', { className: `src-pill ${acc.enabled ? 'is-ok' : ''}`.trim(), textContent: acc.enabled ? '已启用' : '已停用' }), acc.authorized || acc.logged_in ? badge('已认证', 'badge-ok') : null]),
            el('div', { className: 'src-item-meta', textContent: acc.username ? `@${acc.username}` : `账号 ID：${id}` }),
          ]),
          el('div', { className: 'src-item-actions' }, [qrBtn, syncChBtn, viewBtn, enBtn]),
        ]));
      });
      await loadChannels(activeId || rows[0].account_id || rows[0].id);
    } catch (err) { clearNode(accList); accList.appendChild(el('div', { className: 'src-empty', textContent: `加载账号失败：${err.message}` })); }
  }
  addBtn.addEventListener('click', async () => {
    const label = labelIn.value.trim();
    if (!label) return setStatus(stEl, '请先输入账号备注名称', 'warn');
    addBtn.disabled = true;
    try { await sourcesApi.createTelegramAccount({ label }); labelIn.value = ''; setStatus(stEl, '已添加账号', 'ok'); await loadAccounts(); }
    catch (err) { setStatus(stEl, `添加账号失败：${err.message}`, 'err'); }
    finally { addBtn.disabled = false; }
  });
  sendBtn.addEventListener('click', async () => {
    const phone = phoneIn.value.trim();
    if (!activeId || !phone) return setStatus(stEl, '请先选择账号并输入手机号', 'warn');
    try {
      const res = await sourcesApi.sendTelegramCode(activeId, phone);
      authKey = String(res.auth_key || res.phone_code_hash || res.token || '');
      needs2fa = false; codeIn.disabled = false;
      setStatus(stEl, '验证码已发送，请查收 Telegram 消息', 'ok');
    } catch (err) { setStatus(stEl, `发送失败：${err.message}`, 'err'); }
  });
  verifyBtn.addEventListener('click', async () => {
    if (!activeId) return;
    const [phone, code, password] = [phoneIn.value.trim(), codeIn.value.trim(), pwdIn.value];
    try {
      let res;
      if (needs2fa || (!code && password)) {
        if (!password) return setStatus(stEl, '请输入两步验证密码', 'warn');
        res = await sourcesApi.submitTelegram2fa(activeId, password, authKey);
      } else if (code) {
        res = await sourcesApi.verifyTelegramPhone(activeId, { phone, code, auth_key: authKey, phone_code_hash: authKey });
        if (is2faResp(res)) { needs2fa = true; codeIn.value = ''; codeIn.disabled = true; pwdIn.focus(); return setStatus(stEl, '需要两步验证，请输入密码后点击“确认登录”', 'warn'); }
      } else { return setStatus(stEl, '请输入验证码或两步验证密码', 'warn'); }
      if (!isOkAuth(res)) return setStatus(stEl, res?.message || (res?.status === 'expired' ? '登录会话已过期，请重新获取验证码或扫码' : '尚未完成登录认证'), 'err');
      codeIn.value = ''; pwdIn.value = ''; needs2fa = false; codeIn.disabled = false; qrBox.classList.add('is-hidden');
      setStatus(stEl, '验证成功', 'ok'); await loadAccounts();
    } catch (err) { setStatus(stEl, `验证失败：${err.message}`, 'err'); }
  });
  return {
    node: el('div', { className: 'settings-card' }, [el('div', { className: 'src-toolbar' }, [el('div', { className: 'src-toolbar-group' }, [labelIn, addBtn]), stEl]), accList, authBar, qrBox, el('div', { className: 'src-toolbar' }, [el('span', { className: 'settings-row-title', textContent: '频道列表与媒体采集模式' })]), chList]),
    load: loadAccounts,
  };
}

function buildXhsSection() {
  const [stEl, pillEl] = [statusNode(), el('span', { className: 'src-pill', textContent: '检查中…' })];
  const qrBox = el('div', { className: 'src-qr-box is-hidden' });
  const logsList = el('div', { className: 'src-list src-scroll-list' }, [el('div', { className: 'src-empty', textContent: '暂无筛选日志' })]);
  const refreshBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '刷新状态' });
  const qrBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '获取登录二维码' });

  async function load() {
    try {
      const [st, logsData] = await Promise.all([sourcesApi.getXhsStatus(), sourcesApi.getXhsLogs(40).catch(() => ({ logs: [] }))]);
      const offline = st.reachable === false || st.available === false || st.ok === false;
      const ready = !offline && Boolean(st.ok) && Boolean(st.logged_in);
      pillEl.textContent = offline ? 'MCP 离线' : (ready ? 'MCP 在线 · 已登录' : 'MCP 在线 · 待登录');
      pillEl.className = `src-pill ${offline ? 'is-err' : (ready ? 'is-ok' : 'is-warn')}`;
      const rows = Array.isArray(logsData) ? logsData : (Array.isArray(logsData.logs) ? logsData.logs : []);
      clearNode(logsList);
      if (!rows.length) return logsList.appendChild(el('div', { className: 'src-empty', textContent: '暂无小红书筛选记录。' }));
      rows.forEach((r) => logsList.appendChild(el('div', { className: 'src-item' }, [
        el('div', { className: 'src-item-main' }, [
          el('div', { className: 'src-item-head' }, [el('span', { className: 'src-item-title', textContent: r.title || r.feed_id || '未命名笔记' }), r.bucket ? badge(String(r.bucket), r.bucket === 'keep' ? 'badge-ok' : '') : null, r.score !== undefined && r.score !== null ? badge(`评分 ${r.score}`) : null]),
          el('div', { className: 'src-item-meta', textContent: [r.channel_name, r.author, r.run_at ? formatMs(r.run_at) : ''].filter(Boolean).join(' · ') }),
          r.reason ? el('div', { className: 'src-item-meta', textContent: String(r.reason) }) : null,
        ]),
      ])));
    } catch (err) { pillEl.textContent = '状态不可用'; pillEl.className = 'src-pill is-err'; setStatus(stEl, `读取小红书状态失败：${err.message}`, 'err'); }
  }
  refreshBtn.addEventListener('click', load);
  qrBtn.addEventListener('click', async () => {
    qrBtn.disabled = true; setStatus(stEl, '正在获取小红书二维码…');
    try {
      const res = await sourcesApi.getXhsQr();
      const ok = renderQrBox(qrBox, res.qr_svg_data_uri || res.qr_data_uri || res.qr_image || res.qr_svg, '请使用小红书 App 扫码登录 MCP 服务');
      setStatus(stEl, ok ? '已显示二维码，扫码后点击刷新状态' : (res.message || '当前未返回可用二维码'), ok ? 'ok' : 'warn');
    } catch (err) { setStatus(stEl, `获取二维码失败：${err.message}`, 'err'); }
    finally { qrBtn.disabled = false; }
  });
  return {
    node: el('div', { className: 'settings-card' }, [el('div', { className: 'src-health-bar' }, [pillEl, qrBtn, refreshBtn, stEl]), qrBox, el('div', { className: 'src-toolbar' }, [el('span', { className: 'settings-row-title', textContent: '最近筛选日志' })]), logsList]),
    load,
  };
}

export async function renderPlatformAuthPanel(container) {
  if (!container) return () => {};
  clearNode(container);
  const cleanups = [];
  const panes = { bilibili: buildBilibiliSection(container, cleanups), telegram: buildTelegramSection(container, cleanups), xiaohongshu: buildXhsSection() };
  const [loaded, tabBar, body, btns] = [new Set(), el('div', { className: 'src-platform-tabs' }), el('div'), {}];
  const switchTo = async (key) => {
    Object.entries(btns).forEach(([k, b]) => b.classList.toggle('is-active', k === key));
    clearNode(body); body.appendChild(panes[key].node);
    if (!loaded.has(key)) { loaded.add(key); await panes[key].load(); }
  };
  [['bilibili', 'B 站'], ['telegram', 'Telegram'], ['xiaohongshu', '小红书 MCP']].forEach(([key, label]) => {
    const b = el('button', { type: 'button', className: 'src-mini-btn', textContent: label });
    b.addEventListener('click', () => switchTo(key)); btns[key] = b; tabBar.appendChild(b);
  });
  container.appendChild(el('section', { className: 'settings-group' }, [el('h3', { className: 'settings-group-title', textContent: '平台登录与频道管理' }), el('div', { className: 'settings-card' }, [tabBar, body])]));
  await switchTo('bilibili');
  return () => cleanups.forEach((fn) => fn());
}
