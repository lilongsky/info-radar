async function requestJson(url, options = {}) {
  const hasBody = options.body !== undefined && options.body !== null;
  const headers = {
    ...(hasBody ? { 'Content-Type': 'application/json' } : {}),
    ...(options.headers || {}),
  };
  const resp = await fetch(url, { ...options, headers });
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
      body: JSON.stringify({ query, limit, reasoning_effort: reasoningEffort }),
    });
  },
  getHindsight() {
    return requestJson('/api/hindsight');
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
  probeCard(issueId, cardId) {
    return requestJson(
      `/api/issues/${encodeURIComponent(issueId)}/cards/${encodeURIComponent(cardId)}/probe`,
      { method: 'POST', body: JSON.stringify({}) },
    );
  },
};
