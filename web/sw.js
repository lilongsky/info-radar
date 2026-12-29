self.addEventListener('install', () => {
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  event.waitUntil(self.clients.claim());
});

self.addEventListener('push', (event) => {
  let payload = {};
  if (event.data) {
    try {
      payload = event.data.json() || {};
    } catch {
      payload = { body: event.data.text() || '' };
    }
  }
  const title = payload.title || 'InfoRadar2';
  const body = payload.body || '';
  const data = { issue_id: payload.issue_id || '' };
  event.waitUntil(
    self.registration.showNotification(title, { body, data }),
  );
});

self.addEventListener('notificationclick', (event) => {
  event.notification.close();
  event.waitUntil((async () => {
    const windows = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
    for (const client of windows) {
      try {
        const url = new URL(client.url);
        if (url.origin === self.location.origin && url.pathname === '/') {
          return client.focus();
        }
      } catch {
        // ignore invalid client URL
      }
    }
    return self.clients.openWindow('/');
  })());
});
