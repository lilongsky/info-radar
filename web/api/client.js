async function requestJson(url, options = {}) {
  const { timeoutMs = 15000, headers: optHeaders, ...fetchOpts } = options;
  const hasBody = fetchOpts.body !== undefined && fetchOpts.body !== null;
  const headers = {
    ...(hasBody ? { 'Content-Type': 'application/json' } : {}),
    ...(optHeaders || {}),
  };
  const ctrl = timeoutMs > 0 && typeof AbortController !== 'undefined' ? new AbortController() : null;
  const timer = ctrl ? setTimeout(() => ctrl.abort(), timeoutMs) : null;
  let resp;
  try {
    resp = await fetch(url, { ...fetchOpts, headers, ...(ctrl ? { signal: ctrl.signal } : {}) });
  } catch (err) {
    if (err && err.name === 'AbortError') throw new Error('弱网请求超时，请点击重试');
    throw err;
  } finally {
    if (timer) clearTimeout(timer);
  }
  const rawText = await resp.text();
  let data = {};
  if (rawText.trim()) {
    try {
      data = JSON.parse(rawText);
    } catch {
      if (resp.ok) throw new Error('响应 JSON 解析失败');
    }
  }
  if (!resp.ok) {
    const msg = (data && (data.error || data.detail)) || `HTTP ${resp.status}`;
    throw new Error(msg);
  }
  return data;
}

export const api = {
  getBootstrap(mode, issueId) {
    const qs = new URLSearchParams();
    if (mode) qs.set('mode', mode);
    if (issueId) qs.set('issue_id', issueId);
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return requestJson(`/api/bootstrap${suffix}`, { timeoutMs: 20000 });
  },
  getHealth() {
    return requestJson('/api/health');
  },
  getStatus() {
    return requestJson('/api/status');
  },
  getAskOptions() {
    return requestJson('/api/ask/options');
  },
  getIssues(mode) {
    const qs = mode ? `?mode=${encodeURIComponent(mode)}` : '';
    return requestJson(`/api/issues${qs}`);
  },
  getIssue(issueId) {
    return requestJson(`/api/issues/${encodeURIComponent(issueId)}`);
  },
  getArtifact(artifactA) {
    return requestJson(`/api/artifacts/${encodeURIComponent(artifactA)}`);
  },
  getCitations(issueId, cardId) {
    return requestJson(
      `/api/citations/${encodeURIComponent(issueId)}/${encodeURIComponent(cardId)}`,
    );
  },
  getWatches() {
    return requestJson('/api/watches');
  },
  createWatch(payload) {
    return requestJson('/api/watches', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  },
  askRadar(query, limit = 10, reasoningEffort = 'auto') {
    return requestJson('/api/ask', {
      method: 'POST',
      timeoutMs: 90000,
      body: JSON.stringify({ query, limit, reasoning_effort: reasoningEffort }),
    });
  },
  getHindsight(refresh = false) {
    return requestJson(`/api/hindsight${refresh ? '?refresh=1' : ''}`, { timeoutMs: refresh ? 90000 : 20000 });
  },
  getSettings() {
    return requestJson('/api/settings');
  },
  saveSettings(payload) {
    return requestJson('/api/settings', {
      method: 'PUT',
      body: JSON.stringify(payload),
    });
  },
  getIntents() {
    return requestJson('/api/intents');
  },
  createIntent(payload) {
    return requestJson('/api/intents', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  },
  deleteIntent(id) {
    return requestJson(`/api/intents/${encodeURIComponent(id)}`, {
      method: 'DELETE',
    });
  },
  importV1Intents() {
    return requestJson('/api/intents/import-v1', { method: 'POST' });
  },
  sendFeedback(payload) {
    return requestJson('/api/feedback', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  },
  getSources() {
    return requestJson('/api/sources');
  },
  triggerSync(opts = {}) {
    return requestJson('/api/actions/sync', {
      method: 'POST',
      timeoutMs: 30000,
      body: JSON.stringify(opts),
    });
  },
  getSyncStatus() {
    return requestJson('/api/actions/sync');
  },
  getPushStatus() {
    return requestJson('/api/push/status');
  },
  subscribePush(subscription) {
    return requestJson('/api/push/subscribe', {
      method: 'POST',
      body: JSON.stringify(subscription),
    });
  },
  unsubscribePush(endpoint) {
    const ep = String(endpoint || '').trim();
    if (!ep) return Promise.reject(new Error('缺少可取消的订阅 endpoint'));
    return requestJson('/api/push/subscribe', {
      method: 'DELETE',
      body: JSON.stringify({ endpoint: ep }),
    });
  },
  testPush() {
    return requestJson('/api/push/test', {
      method: 'POST',
      body: JSON.stringify({}),
    });
  },
  probeCard(issueId, cardId) {
    return requestJson(
      `/api/issues/${encodeURIComponent(issueId)}/cards/${encodeURIComponent(cardId)}/probe`,
      { method: 'POST', timeoutMs: 90000, body: JSON.stringify({}) },
    );
  },
  getDossiers({ q = '', filter = 'featured', limit = 120 } = {}) {
    const qs = new URLSearchParams();
    if (q) qs.set('q', q);
    if (filter) qs.set('filter', filter);
    if (limit) qs.set('limit', String(limit));
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return requestJson(`/api/dossiers${suffix}`);
  },
  getDossier(id) {
    return requestJson(`/api/dossiers/${encodeURIComponent(id)}`);
  },
  importV1Dossiers() {
    return requestJson('/api/dossiers/import-v1', { method: 'POST' });
  },
  getDreamProposals() {
    return requestJson('/api/dream/proposals');
  },
  runDreaming(payload = {}) {
    return requestJson('/api/dream/run', {
      method: 'POST',
      timeoutMs: 90000,
      body: JSON.stringify(payload),
    });
  },
  confirmDreamProposal(id) {
    return requestJson(`/api/dream/proposals/${encodeURIComponent(id)}/confirm`, {
      method: 'POST',
      body: JSON.stringify({}),
    });
  },
  rejectDreamProposal(id, reason = '') {
    return requestJson(`/api/dream/proposals/${encodeURIComponent(id)}/reject`, {
      method: 'POST',
      body: JSON.stringify(reason ? { reason } : {}),
    });
  },
  getMaintenanceStatus() {
    return requestJson('/api/maintenance/status');
  },
};
