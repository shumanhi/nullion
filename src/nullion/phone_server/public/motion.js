// How things move, so that the app answers a finger and nothing jumps. Every movement is short, starts where the thing
// is at that moment, and only shows what has already happened: neither an answer nor typing ever waits for it.
export const calm = matchMedia("(prefers-reduced-motion: reduce)");
const EASE = "cubic-bezier(.2, .8, .2, 1)", moving = new WeakMap();
let inside = false;

function* near(list) {                   // From the newest message up, only what is on the screen or just above it.
  const top = list.getBoundingClientRect().top - 200;
  for (let node = list.lastElementChild; node; node = node.previousElementSibling) {
    yield node;
    if (node.getBoundingClientRect().bottom < top) return;
  }
}
// Runs a change of the chat at once. What was there glides to its new place, and what is new comes in softly.
export function glide(list, from, change) {
  if (inside || calm.matches || document.hidden || !list.clientHeight) return change();
  const before = new Map();
  for (const node of near(list)) before.set(node, { top: node.getBoundingClientRect().top, working: node.classList.contains("working") });
  before.forEach((_, node) => moving.get(node)?.cancel());
  inside = true;
  let result;
  try { result = change(); } finally { inside = false; }
  const height = list.clientHeight;
  for (const node of near(list)) {
    const top = node.getBoundingClientRect().top, was = before.get(node);
    let frames = null;
    if (was) {
      const by = was.top - top, answered = was.working && !node.classList.contains("working");
      if (Math.abs(by) < 1 && !answered) continue;
      if (Math.abs(by) > height) continue;           // Too far to follow with the eyes.
      frames = [{ transform: `translateY(${by}px)`, ...(answered ? { opacity: .35 } : {}) }, { transform: "none", ...(answered ? { opacity: 1 } : {}) }];
    } else if (node.matches(".msg.user")) {          // It comes out of the field in which it was written.
      const by = Math.min(Math.max(from.getBoundingClientRect().top - top, 12), 160);
      frames = [{ transform: `translateY(${by}px) scale(.96)`, opacity: .3 }, { transform: "none" }];
    } else frames = [{ transform: "translateY(12px)", opacity: 0 }, { transform: "none" }];
    moving.set(node, node.animate(frames, { duration: was ? 220 : 260, easing: EASE }));
  }
  return result;
}
export function appear(node) { if (!calm.matches) node.animate([{ opacity: 0 }, { opacity: 1 }], { duration: 180, easing: "ease-out" }); }

const scrollsSideways = (node, end) => {
  for (; node && node !== end; node = node.parentElement)
    if (node.scrollWidth > node.clientWidth + 1 && /auto|scroll/.test(getComputedStyle(node).overflowX)) return true;
  return false;
};
// A message follows the finger a little to the left. Let go far enough, it is the one to reply to. A finger that stays
// on it opens what else can be done with it.
export function pullMessages(list, can, reply, hold) {
  const FAR = 52;
  let start = null, node = null, by = 0, held = 0;
  const stop = () => {
    clearTimeout(held);
    if (!node) return;
    const from = node.style.transform, pulled = node;
    pulled.style.transform = "";
    pulled.classList.remove("pulled", "far");
    if (from && !calm.matches) pulled.animate([{ transform: from }, { transform: "none" }], { duration: 220, easing: EASE });
    node = null;
  };
  list.addEventListener("touchstart", event => {
    stop();
    const touch = event.touches[0], message = event.target.closest(".msg");
    start = event.touches.length === 1 && message && can(message) && !scrollsSideways(event.target, list) ? { x: touch.clientX, y: touch.clientY, message } : null;
    if (!start || event.target.closest("a")) return;       // A link has its own menu.
    held = setTimeout(() => { const { message } = start; start = null; list.dataset.held = "1"; hold(message); }, 480);
  }, { passive: true });
  list.addEventListener("touchmove", event => {
    if (!start) return;
    const x = event.touches[0].clientX - start.x, y = event.touches[0].clientY - start.y;
    if (!node) {
      if (Math.max(Math.abs(x), Math.abs(y)) < 9) return;
      clearTimeout(held);
      if (-x < Math.abs(y) * 1.5 || !event.cancelable) { start = null; return; }
      node = start.message;
      node.classList.add("pulled");
    }
    event.preventDefault();
    by = Math.min(Math.max(-x, 0), FAR + Math.max(-x - FAR, 0) * .2);
    node.style.transform = `translateX(${-by}px)`;
    node.classList.toggle("far", by >= FAR);
  }, { passive: false });
  list.addEventListener("touchend", event => {
    const chosen = node && by >= FAR ? node : null;
    if (!start) event.cancelable && list.dataset.held && event.preventDefault();       // Lifting the finger presses nothing.
    delete list.dataset.held;
    start = null;
    stop();
    if (chosen) reply(chosen);
  }, { passive: false });
  list.addEventListener("touchcancel", () => { start = null; delete list.dataset.held; stop(); });
}
// A page follows the finger to the right and a sheet follows it down. Let go far enough or fast enough, it leaves.
export function swipeAway(node, sideways, close) {
  let start = null, by = 0, active = false, trail = [];
  const put = to => { node.style.transform = to ? `translate${sideways ? "X" : "Y"}(${to}px)` : ""; };
  const back = () => {
    const from = node.style.transform;
    put(0);
    if (from && !calm.matches) node.animate([{ transform: from }, { transform: "none" }], { duration: 220, easing: EASE });
  };
  node.addEventListener("touchstart", event => {
    if (active) back();
    active = false;
    const touch = event.touches[0];
    start = event.touches.length === 1 && !event.target.closest("input, textarea") && !(sideways && scrollsSideways(event.target, node))
      ? { x: touch.clientX, y: touch.clientY } : null;
  }, { passive: true });
  node.addEventListener("touchmove", event => {
    if (!start) return;
    const x = event.touches[0].clientX - start.x, y = event.touches[0].clientY - start.y;
    const along = sideways ? x : y, across = Math.abs(sideways ? y : x);
    if (!active) {
      if (Math.max(Math.abs(along), across) < 7) return;
      if (along < across * 1.3 || !event.cancelable) { start = null; return; }     // The page is being scrolled.
      active = true;
      trail = [];
    }
    event.preventDefault();
    by = Math.max(along, 0);
    trail = [...trail, { by, at: event.timeStamp }].filter(point => event.timeStamp - point.at < 100);
    put(by);
  }, { passive: false });
  const end = event => {
    if (!active) return;
    active = false;
    start = null;
    const time = event.timeStamp - (trail[0]?.at ?? event.timeStamp), speed = time > 0 ? (by - trail[0].by) / time : 0;
    const size = sideways ? node.clientWidth : node.clientHeight;
    if (event.type === "touchcancel" || speed < -.1 || (by < size * .35 && speed < .5)) return back();
    close();
    setTimeout(() => put(0), 230);       // By then it is hidden.
  };
  node.addEventListener("touchend", end);
  node.addEventListener("touchcancel", end);
}
