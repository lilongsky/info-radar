const QR_DATA_URI_RE = /^data:image\/(?:svg\+xml|png);base64,[A-Za-z0-9+/=]+$/;

export function safeQrDataUri(raw) {
  const val = typeof raw === 'string' ? raw.trim() : '';
  return QR_DATA_URI_RE.test(val) ? val : '';
}

function buildQuery(params = {}) {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v === null || v === undefined || v === '') continue;
    qs.set(k, String(v));
  }
  const str = qs.toString();
  return str ? `?${str}` : '';
}

function localizeError(status, rawMsg) {
  const msg = String(rawMsg || '').trim();
  if (status === 401 || status === 403) return msg ? `权限或来源校验失败：${msg}` : '权限或同源校验未通过，请刷新页面重试';
  if (status === 404) return msg || '接口或记录不存在';
  if (status === 409) return msg || '操作冲突，请稍后重试';
  if (status === 413) return msg || '内容超出大小上限';
  if (status >= 500) return msg ? `服务端错误：${msg}` : `服务端错误（HTTP ${status}）`;
  return msg || `请求失败（HTTP ${status}）`;
}

async function requestJson(url, options = {}) {
  const { timeoutMs = 20000, headers: optHeaders, body, ...rest } = options;
  const isObjBody = body !== undefined && body !== null && typeof body !== 'string';
  const payload = isObjBody ? JSON.stringify(body) : body;
  const headers = {
    Accept: 'application/json',
    'X-Requested-With': 'fetch',
    ...(payload !== undefined && payload !== null ? { 'Content-Type': 'application/json' } : {}),
    ...(optHeaders || {}),
  };
  const ctrl = timeoutMs > 0 && typeof AbortController !== 'undefined' ? new AbortController() : null;
  const timer = ctrl ? setTimeout(() => ctrl.abort(), timeoutMs) : null;
  let resp;
  try {
    resp = await fetch(url, {
      ...rest,
      body: payload,
      headers,
      credentials: 'same-origin',
      ...(ctrl ? { signal: ctrl.signal } : {}),
    });
  } catch (err) {
    if (err && err.name === 'AbortError') throw new Error('弱网请求超时，请检查连接后重试');
    throw new Error('网络异常，无法连接本地服务');
  } finally {
    if (timer) clearTimeout(timer);
  }
  const text = await resp.text();
  let data = {};
  if (text.trim()) {
    try {
      data = JSON.parse(text);
    } catch {
      if (resp.ok) throw new Error('服务端响应格式异常（JSON 解析失败）');
    }
  }
  if (!resp.ok) {
    const rawMsg = data && (data.error || data.detail || data.message);
    throw new Error(localizeError(resp.status, rawMsg));
  }
  return data;
}

export const sourcesApi = {
  // Feeds (RSS / wechat_mp / xiaoheihe / email / custom)
  getFeeds(params = {}) {
    return requestJson(`/api/sources/feeds${buildQuery(params)}`);
  },
  createFeed(payload) {
    return requestJson('/api/sources/feeds', { method: 'POST', body: payload });
  },
  updateFeed(feedId, payload) {
    return requestJson(`/api/sources/feeds/${encodeURIComponent(feedId)}`, { method: 'PUT', body: payload });
  },
  deleteFeed(feedId) {
    return requestJson(`/api/sources/feeds/${encodeURIComponent(feedId)}`, { method: 'DELETE' });
  },

  // Unified channel rules (tier + blacklist)
  getChannelRules(params = {}) {
    return requestJson(`/api/channels/rules${buildQuery(params)}`);
  },
  getChannelWatermarks(params = {}) {
    return requestJson(`/api/channels/watermarks${buildQuery(params)}`);
  },
  upsertChannelRule(payload) {
    return requestJson('/api/channels/rules', { method: 'POST', body: payload });
  },
  deleteChannelRule(params = {}) {
    return requestJson(`/api/channels/rules${buildQuery(params)}`, { method: 'DELETE' });
  },

  // Constitution
  getConstitution() {
    return requestJson('/api/constitution');
  },
  saveConstitution(content) {
    return requestJson('/api/constitution', { method: 'PUT', body: { content } });
  },

  // Email actions
  getEmailActions(params = {}) {
    return requestJson(`/api/email/actions${buildQuery(params)}`);
  },
  updateEmailActionStatus(actionId, status) {
    return requestJson(`/api/email/actions/${encodeURIComponent(actionId)}/status`, {
      method: 'POST',
      body: { status },
    });
  },

  // Native collection & V1 import & we-mp-rss health
  runCollect(payload = {}) {
    return requestJson('/api/collect/run', { method: 'POST', timeoutMs: 30000, body: payload });
  },
  getCollectStatus() {
    return requestJson('/api/collect/status');
  },
  importV1Sources(apply = false) {
    return requestJson('/api/sources/import-v1', {
      method: 'POST',
      timeoutMs: 60000,
      body: { apply: Boolean(apply), dry_run: !apply },
    });
  },
  getWechatMpHealth() {
    return requestJson('/api/wechat-mp/health');
  },

  // Bilibili
  getBilibiliStatus() {
    return requestJson('/api/bilibili/status');
  },
  generateBilibiliQr() {
    return requestJson('/api/bilibili/qr/generate', { method: 'POST', body: {} });
  },
  pollBilibiliQr(qrcodeKey) {
    return requestJson('/api/bilibili/qr/poll', {
      method: 'POST',
      body: { qrcode_key: qrcodeKey },
    });
  },
  logoutBilibili() {
    return requestJson('/api/bilibili/logout', { method: 'POST', body: {} });
  },
  getBilibiliFollows(params = {}) {
    return requestJson(`/api/bilibili/follows${buildQuery(params)}`);
  },
  syncBilibiliFollows() {
    return requestJson('/api/bilibili/follows/sync', { method: 'POST', timeoutMs: 60000, body: {} });
  },
  updateBilibiliFollowTier(mid, tier) {
    return requestJson(`/api/bilibili/follows/${encodeURIComponent(mid)}/tier`, {
      method: 'PUT',
      body: { tier },
    });
  },
  setBilibiliGroupTier(groupName, tier) {
    return requestJson('/api/bilibili/follows/group-tier', {
      method: 'POST',
      body: { group_name: groupName, tier },
    });
  },
  getBilibiliDiscoveryConfig() {
    return requestJson('/api/bilibili/discovery/config');
  },
  saveBilibiliDiscoveryConfig(payload) {
    return requestJson('/api/bilibili/discovery/config', { method: 'PUT', body: payload });
  },
  searchBilibiliDiscovery(params = {}) {
    return requestJson(`/api/bilibili/discovery${buildQuery(params)}`);
  },

  // Telegram
  getTelegramAccounts() {
    return requestJson('/api/telegram/accounts');
  },
  createTelegramAccount(payload) {
    return requestJson('/api/telegram/accounts', { method: 'POST', body: payload });
  },
  toggleTelegramAccount(accountId, enabled) {
    return requestJson(`/api/telegram/accounts/${encodeURIComponent(accountId)}/toggle`, {
      method: 'PUT',
      body: { enabled: Boolean(enabled) },
    });
  },
  deleteTelegramAccount(accountId) {
    return requestJson(`/api/telegram/accounts/${encodeURIComponent(accountId)}`, { method: 'DELETE' });
  },
  startTelegramQr(accountId) {
    return requestJson('/api/telegram/auth/qr/start', {
      method: 'POST',
      timeoutMs: 30000,
      body: { account_id: accountId },
    });
  },
  pollTelegramQr(accountId, token) {
    return requestJson('/api/telegram/auth/qr/poll', {
      method: 'POST',
      body: { account_id: accountId, ...(token ? { token } : {}) },
    });
  },
  sendTelegramCode(accountId, phone) {
    return requestJson('/api/telegram/auth/phone/send-code', {
      method: 'POST',
      timeoutMs: 30000,
      body: { account_id: accountId, phone },
    });
  },
  verifyTelegramPhone(accountId, payload) {
    return requestJson('/api/telegram/auth/phone/verify', {
      method: 'POST',
      timeoutMs: 30000,
      body: { account_id: accountId, ...payload },
    });
  },
  submitTelegram2fa(accountId, password, authKey = '') {
    return requestJson('/api/telegram/auth/2fa', {
      method: 'POST',
      timeoutMs: 30000,
      body: {
        account_id: accountId,
        password,
        ...(authKey ? { auth_key: authKey, phone_code_hash: authKey } : {}),
      },
    });
  },
  getTelegramChannels(accountId) {
    return requestJson(`/api/telegram/channels${buildQuery({ account_id: accountId })}`);
  },
  syncTelegramChannels(accountId) {
    return requestJson('/api/telegram/channels/sync', {
      method: 'POST',
      timeoutMs: 60000,
      body: { account_id: accountId },
    });
  },
  updateTelegramChannel(accountId, channelId, payload) {
    return requestJson(
      `/api/telegram/channels/${encodeURIComponent(accountId)}/${encodeURIComponent(channelId)}`,
      { method: 'PUT', body: payload },
    );
  },
  getTelegramConfig() {
    return requestJson('/api/telegram/config');
  },
  saveTelegramConfig(payload) {
    return requestJson('/api/telegram/config', { method: 'PUT', body: payload });
  },
  batchUpdateTelegramChannels(payload) {
    return requestJson('/api/telegram/channels/batch', { method: 'POST', timeoutMs: 30000, body: payload });
  },

  // Xiaohongshu
  getXhsStatus() {
    return requestJson('/api/xiaohongshu/status');
  },
  getXhsQr() {
    return requestJson('/api/xiaohongshu/qr');
  },
  getXhsConfig() {
    return requestJson('/api/xiaohongshu/config');
  },
  saveXhsConfig(payload) {
    return requestJson('/api/xiaohongshu/config', { method: 'PUT', body: payload });
  },
  getXhsLogs(arg = 40) {
    const params = typeof arg === 'object' && arg ? arg : { limit: arg };
    return requestJson(`/api/xiaohongshu/screen-logs${buildQuery(params)}`);
  },
};
