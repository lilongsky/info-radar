self.addEventListener("push", event => {
  let payload = {};
  if (event.data) {
    try {
      payload = event.data.json() || {};
    } catch {
      payload = {body: event.data.text() || ""};
    }
  }
  event.waitUntil(self.registration.showNotification(payload.title || "信息雷达", {
    body: payload.body || "",
    icon: "/icon-192.png",
  }));
});
self.addEventListener("notificationclick", event => {
  event.notification.close();
  event.waitUntil((async () => {
    const windows = await self.clients.matchAll({type: "window", includeUncontrolled: true});
    for (const client of windows) {
      const url = new URL(client.url);
      if (url.origin === self.location.origin && url.pathname === "/") {
        return client.focus();
      }
    }
    return self.clients.openWindow("/");
  })());
});
