// Alerts while the app is closed. The computer encrypts them for this phone, and sw.js shows them.
const possible = "serviceWorker" in navigator && "PushManager" in window && "Notification" in window;
const bytes = value => Uint8Array.from(atob(value.replace(/-/g, "+").replace(/_/g, "/")), c => c.charCodeAt(0));
const same = (a, b) => a?.byteLength === b.length && new Uint8Array(a).every((value, i) => value === b[i]);

async function subscribe(key) {
  await navigator.serviceWorker.register("/sw.js");
  const { pushManager } = await navigator.serviceWorker.ready;
  let current = await pushManager.getSubscription();
  if (current && !same(current.options.applicationServerKey, bytes(key))) {
    await current.unsubscribe();
    current = null;
  }
  return current || pushManager.subscribe({ userVisibleOnly: true, applicationServerKey: bytes(key) });
}

// Tells the computer where alerts go. Phones only ask for permission after a tap, so until then there is a button.
export async function alertsChanged(notice, button, key, tell, say) {
  const show = () => {
    notice.hidden = !possible || Notification.permission !== "default";
    say(!possible ? "Not available here" : Notification.permission === "granted" ? "On" : Notification.permission === "denied" ? "Off in the phone’s settings" : "Off");
  };
  show();
  if (!possible) return;
  const turnOn = async () => {
    try { tell((await subscribe(key)).toJSON()); } catch { notice.hidden = false; }
  };
  button.onclick = async () => {
    const answer = await Notification.requestPermission();
    show();
    if (answer === "granted") await turnOn();
  };
  if (Notification.permission === "granted") await turnOn();
  else tell(null);
}

export async function noAlerts() {
  if (!possible) return;
  const worker = await navigator.serviceWorker.getRegistration();
  await (await worker?.pushManager.getSubscription())?.unsubscribe();
  await worker?.unregister();
}
