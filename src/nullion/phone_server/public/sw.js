// Shows alerts while the app is closed. It keeps nothing and answers no page requests.
self.addEventListener("push", event => {
  let text = "There is something new.";
  try { text = event.data.json().text || text; } catch { /* Phones expect every alert to be shown. */ }
  event.waitUntil(self.registration.showNotification("Nullion", { body: text, icon: "/icon.png", badge: "/icon.png" }));
});
self.addEventListener("notificationclick", event => {
  event.notification.close();
  event.waitUntil((async () => {
    const open = (await self.clients.matchAll({ type: "window", includeUncontrolled: true }))[0];
    return open ? open.focus() : self.clients.openWindow("/");
  })());
});
