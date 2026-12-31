// What fingers do in an opened picture or file: two make it larger, one moves it, a double tap does both ways, and a pull
// down closes it. Only what is shown changes its size. The page around it never does (see the end of this file).
const within = (value, low, high) => Math.min(Math.max(value, low), high);
const calm = matchMedia("(prefers-reduced-motion: reduce)");
const GLIDE = "transform .25s cubic-bezier(.32, .72, 0, 1)";

// A picture lies in the middle of a box over the whole screen. Its place is a scale and a shift from the upper left corner.
export function pictureView(box, image, { from, shade, tap, close }) {
  let now = { s: 1, x: 0, y: 0 };
  const sizes = () => {
    const W = box.clientWidth, H = box.clientHeight, wide = image.naturalWidth || W, high = image.naturalHeight || H;
    const fits = Math.min(W / wide, H / high), w = wide * fits, h = high * fits;
    return { W, H, w, h, most: Math.max(4, 1 / fits, W / w, H / h) };
  };
  const put = (next, smooth) => {
    now = next;
    image.style.transition = smooth && !calm.matches ? GLIDE : "";
    image.style.transform = now.s === 1 && !now.x && !now.y ? "" : `translate(${now.x}px, ${now.y}px) scale(${now.s})`;
  };
  // So that no edge comes in further than it has to. What is smaller than the screen stays in the middle.
  const held = ({ s, x, y }) => {
    const { W, H, w, h } = sizes();
    const along = (value, whole, part) => s * part <= whole ? (whole - s * whole) / 2 : within(value, whole - s * (whole + part) / 2, -s * (whole - part) / 2);
    return { s, x: along(x, W, w), y: along(y, H, h) };
  };
  const about = (base, s, was, is = was) => ({ s, x: is.x - (was.x - base.x) * s / base.s, y: is.y - (was.y - base.y) * s / base.s });
  // To the small picture in the chat, or from there. Without one that can be seen, the view only fades.
  const small = () => {
    const place = from?.isConnected && from.getBoundingClientRect(), around = from?.parentElement?.closest(".messages")?.getBoundingClientRect();
    if (!place?.width || (around && (place.bottom < around.top || place.top > around.bottom)) || calm.matches) return null;
    const { W, H, w, h } = sizes(), whole = box.getBoundingClientRect(), s = place.width / w;
    return `translate(${place.left - whole.left - s * (W - w) / 2}px, ${place.top - whole.top - s * (H - h) / 2}px) scale(${s})`;
  };
  const start = small();
  if (start) {
    image.animate([{ transform: start }, { transform: "none" }], { duration: 250, easing: "cubic-bezier(.32, .72, 0, 1)" });
    from.style.visibility = "hidden";
  }
  return {
    free: true, tap, close,
    now: () => now,
    atTop: () => now.s <= 1,
    pinch: (base, was, is) => put(about(base, within(base.s * is.wide / was.wide, 0.6, sizes().most * 1.2), was, is)),
    move: (base, x, y) => put(held({ s: base.s, x: base.x + x, y: base.y + y })),
    settle() {
      const s = within(now.s, 1, sizes().most), middle = { x: box.clientWidth / 2, y: box.clientHeight / 2 };
      put(held(about(now, s, middle)), true);
    },
    twice(at) {
      const { W, H, w, h, most } = sizes();
      put(now.s > 1 ? { s: 1, x: 0, y: 0 } : held(about(now, Math.min(most, Math.max(2.5, W / w, H / h)), at)), true);
    },
    pull(x, y) { put({ s: 1, x, y }); shade(1 - y / (box.clientHeight * 0.7)); },
    back() { put({ s: 1, x: 0, y: 0 }, true); shade(1); },
    turned: () => put({ s: 1, x: 0, y: 0 }),
    leave() {
      const end = small();
      box.parentElement.classList.toggle("shrinks", Boolean(end));
      if (end) image.animate([{ transform: image.style.transform || "none" }, { transform: end }], { duration: 200, easing: "ease-in", fill: "forwards" });
      setTimeout(() => { if (from) from.style.visibility = ""; }, 190);
    },
  };
}

// Pages, text and tables scroll by themselves. Pages get wider, text gets larger and finds new lines.
export function contentView(box, content, whole, close) {
  const pages = content?.classList.contains("papers");
  let scale = 1;
  const set = (next, was, is = was) => {
    const across = (box.scrollLeft + was.x) / box.scrollWidth, down = (box.scrollTop + was.y) / box.scrollHeight;
    scale = next;
    content.classList.toggle("large", scale > 1);
    if (pages) content.style.width = `${scale * 100}%`; else content.style.zoom = scale;
    box.scrollTo(across * box.scrollWidth - is.x, down * box.scrollHeight - is.y);
  };
  // A long text needs time to find its new lines, so at most once for each picture on the screen.
  let last = null, next = null, frame = 0;
  const draw = () => {
    cancelAnimationFrame(frame);
    frame = 0;
    if (next) { set(next.s, last || next.was, next.is); last = next.is; }
    next = null;
  };
  return {
    close,
    now: () => { draw(); last = null; return { s: scale }; },
    settle: draw,
    atTop: () => scale <= 1 && box.scrollTop <= 0,
    pinch(base, was, is) {
      if (!content) return;
      next = { s: within(base.s * is.wide / was.wide, 1, pages ? 5 : 3), was, is };
      frame ||= requestAnimationFrame(draw);
    },
    twice: at => { if (content) set(scale > 1 ? 1 : pages ? 2.2 : 1.6, at); },
    pull(x, y) { whole.style.transition = ""; whole.style.transform = `translateY(${Math.max(y, 0)}px)`; },
    back() { whole.style.transition = calm.matches ? "" : GLIDE; whole.style.transform = ""; },
  };
}

// The fingers on `whole`. `current` says what is open there, and places count from the upper left corner of `box`.
export function watchFingers(whole, box, current) {
  let hold = null, first = null, tapped = null, soon = 0;
  const places = touches => {
    const edge = box.getBoundingClientRect(), a = touches[0], b = touches[1] || a;
    return { x: (a.clientX + b.clientX) / 2 - edge.left, y: (a.clientY + b.clientY) / 2 - edge.top, wide: Math.hypot(a.clientX - b.clientX, a.clientY - b.clientY), many: touches.length > 1 };
  };
  whole.addEventListener("touchstart", event => {
    const view = current();
    if (!view) return;
    if (hold?.does === "pull") view.back();
    // Both fingers can come at once, so the first touch isn't always one finger.
    if (event.touches.length === 1 || !hold) first = { at: Date.now(), still: event.touches.length === 1,
      onBar: Boolean(event.target.closest?.(".bar")), onButton: Boolean(event.target.closest?.("button")) };
    else first.still = false;
    hold = { view, was: places(event.touches), base: view.now(), does: "" };
  }, { passive: true });
  whole.addEventListener("touchmove", event => {
    const view = current();
    if (!view || !hold) return;
    if (hold.view !== view) hold = { view, was: places(event.touches), base: view.now(), does: "" };   // The file came during the touch.
    const is = places(event.touches), x = is.x - hold.was.x, y = is.y - hold.was.y;
    if (hold.was.many !== is.many) return;
    if (is.many) {
      if (!event.cancelable) return;       // It scrolls already.
      event.preventDefault();
      hold.does = "pinch";
      return view.pinch(hold.base, hold.was, is);
    }
    const down = (view.atTop() || first.onBar) && first.still !== false && y > 0 && y >= Math.abs(x);
    if (event.cancelable && ((!first.onButton && (view.free || first.onBar || down)) || hold.does === "pull")) event.preventDefault();
    if (!hold.does && Math.hypot(x, y) > 8) {
      hold.does = view.free && hold.base.s > 1 ? "move" : down && event.cancelable ? "pull" : "nothing";
      first.still = false;
    }
    if (hold.does === "move") view.move(hold.base, x, y);
    if (hold.does === "pull") view.pull(x, y);
  }, { passive: false });
  const end = event => {
    const view = current(), did = hold?.does, was = hold?.was;
    if (!view || !hold) return;
    if (event.touches.length) {            // One finger is still there and goes on from here.
      hold = { view, was: places(event.touches), base: view.now(), does: "" };
      if (did === "pinch") view.settling = true;
      return;
    }
    hold = null;
    if (did === "pull") return event.type === "touchend" && places(event.changedTouches).y - was.y > 100 ? view.close() : view.back();
    if (did === "pinch" || view.settling) { view.settling = false; view.settle?.(); return; }
    if (event.type !== "touchend" || !first.still || Date.now() - first.at > 350 || event.target.closest?.("button, a") || (first.onBar && !view.free)) return;
    const at = places(event.changedTouches);
    clearTimeout(soon);
    if (tapped && Date.now() - tapped.at < 300 && Math.hypot(at.x - tapped.x, at.y - tapped.y) < 40) {
      event.preventDefault();
      tapped = null;
      return view.twice(at);
    }
    tapped = { ...at, at: Date.now() };
    if (!view.tap) return;
    event.preventDefault();                // Its click would count as a second tap.
    soon = setTimeout(() => { if (current() === view) view.tap(); }, 300);
  };
  whole.addEventListener("touchend", end, { passive: false });
  whole.addEventListener("touchcancel", end);
  // For a mouse.
  box.addEventListener("click", event => { if (event.detail === 1) current()?.tap?.(); });
}

// iPhones enlarge a page although it says that it doesn't want that. These events stop it before it starts.
for (const name of ["gesturestart", "gesturechange"]) document.addEventListener(name, event => event.preventDefault(), { passive: false });
document.addEventListener("touchmove", event => { if (event.touches.length > 1 && event.cancelable) event.preventDefault(); }, { passive: false });
// If it is large nevertheless, a new word about its size brings it back.
export function normalSize() {
  if ((window.visualViewport?.scale || 1) < 1.01) return;
  const size = document.querySelector('meta[name="viewport"]'), words = size.content;
  size.content = `${words}, minimum-scale=1`;
  setTimeout(() => { size.content = words; }, 100);
}
