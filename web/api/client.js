async function requestJson(url, options = {}) {
  const resp = await fetch(url, {
    headers: { 'Content-Type': 'application/json', ...(options.headers || {}) },
    ...options,
  });
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    const msg = data.error || `HTTP ${resp.status}`;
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
};
