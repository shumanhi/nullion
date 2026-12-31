// Shows alerts while the app is closed. It keeps nothing and answers no page requests.
self.addEventListener("push", event => {
  let text = "", request = null;
  try { ({ text = text, request = null } = event.data.json()); } catch { /* Phones expect every alert to be shown. */ }
  event.waitUntil(self.registration.showNotification("Nullion", { body: text || "There is something new.", icon: "/icon.png", badge: "/icon.png", data: { request } }));
});
self.addEventListener("notificationclick", event => {
  const request = event.notification.data?.request;
  event.notification.close();
  event.waitUntil((async () => {
    const open = (await self.clients.matchAll({ type: "window", includeUncontrolled: true }))[0];
    if (!open) return self.clients.openWindow(request ? `/#request=${encodeURIComponent(request)}` : "/");
    if (request) open.postMessage({ request });
    return open.focus();
  })());
});
