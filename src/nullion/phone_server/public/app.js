import { Link, forget, isIPad, load, pair, readCode, save } from "/link.js";
import { contentView, normalSize, pictureView, watchFingers } from "/zoom.js";
import { alertsChanged, noAlerts } from "/alerts.js";
import { Uploads, asJpeg } from "/uploads.js";
import { Recorder, canRecord, minutes } from "/voice.js";
import { appear, calm, glide, pullMessages, swipeAway } from "/motion.js";

const $ = id => document.getElementById(id);
const standalone = matchMedia("(display-mode: standalone)").matches || navigator.standalone === true;
let pairing, link = null, connecting = false, failures = 0, retry = 0, newestDraft = new Map();
let outbox = [];                        // Written here until the computer says it has them.
const kind = file => /^image\/(png|jpeg|gif|webp)$/.test(file.media_type || file.type || "") ? "picture" : "file";

// ── Text, never as HTML ──────────────────────────────────────────────────────
function el(tag, props = {}, ...children) {
  const node = Object.assign(document.createElement(tag), props);
  node.append(...children);
  return node;
}
function icon(name) {
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg"), use = document.createElementNS("http://www.w3.org/2000/svg", "use");
  svg.setAttribute("class", "ni");
  svg.setAttribute("aria-hidden", "true");
  use.setAttribute("href", `#i-${name}`);
  svg.append(use);
  return svg;
}
// _ and __ only around whole words, so file names, commands and paths keep theirs.
const EMPHASIS = new RegExp([
  String.raw`\*\*\*(?=\S)([^\n]+?)(?<=\S)\*\*\*`,
  String.raw`\*\*([^\n]+?)\*\*(?!\*)`,
  String.raw`(?<![\p{L}\p{N}_/\\])__(?=[^\s_])([^\n]+?)(?<=[^\s_])__(?!\.?[\p{L}\p{N}_]|[/\\])`,
  String.raw`(?<![\p{L}\p{N}*])\*(?=[^\s*])((?:[^*\n]|\*\*[^*\n]+\*\*)+?)(?<=\S)\*(?![\p{L}\p{N}*])`,
  String.raw`(?<![\p{L}\p{N}_/\\])_(?=[^\s_])([^\n]+?)(?<=[^\s_])_(?!\.?[\p{L}\p{N}_]|[/\\])`,
  String.raw`~~(?=\S)([^\n]+?)(?<=\S)~~`,
].join("|"), "gu");
// Where an address in the text ends. A sign like _ belongs to it, unless it closes what the same sign opened earlier in the line.
function addressEnd(address, before, marks) {
  const opened = sign => {
    let open = false;
    for (const { 0: { length }, index } of before.matchAll(new RegExp(`\\${sign}+`, "g"))) {
      const left = before[index - 1] || " ", right = before[index + length] || "x";
      if (open ? /\S/.test(left) && !/[\p{L}\p{N}]/u.test(right) : !/[\p{L}\p{N}/\\]/u.test(left) && /\S/.test(right)) open = !open;
    }
    return open;
  };
  for (let end; (end = address.match(marks)); address = address.slice(0, end.index)) if (end[1] && !opened(end[1])) break;
  return address;
}
function inline(source) {
  // Links, code and escaped characters are taken out first: what is in them formats nothing.
  // A phone number or a mail address can be a link too. Nothing else can, and a mail has no text that somebody else wrote.
  const kept = [], pattern = /\[((?:\\.|[^\]\\\n])+)\]\((https?:\/\/[^\s)]+|tel:\+?\d[\d.-]{1,24}(?:;ext=\d{1,8})?|mailto:[\w.+-]+@[\w.-]+)\)|(https?:\/\/[^\s<>)\]]+)|`([^`\n]+)`|\\([\\*_~`[\]|<>])/g;
  const text = source.replaceAll("\0", "").replace(pattern, (_, label, target, bare, code, character, at, whole) => {
    const href = target || (bare && addressEnd(bare, whole.slice(whole.lastIndexOf("\n", at) + 1, at), /(?:[.,;:!?]+|([*_~])\1*)$/));
    const trailing = bare?.slice(href.length) || "";
    kept.push(href ? el("a", { href, ...(/^http/.test(href) ? { target: "_blank", rel: "noopener noreferrer" } : {}) }, ...(label && !label.includes("://") ? inline(label) : [label || href]))
      : code ? el("code", { textContent: code }) : character);
    return `\0${kept.length - 1}\0${trailing}`;
  });
  const plain = words => words.split(/\0(\d+)\0/).map((part, i) => i % 2 ? kept[part] : part).filter(part => part !== "");
  function marks(words) {
    const out = [];
    let at = 0;
    for (const m of words.matchAll(EMPHASIS)) {
      out.push(...plain(words.slice(at, m.index)));
      at = m.index + m[0].length;
      const inside = marks(m.slice(1).find(Boolean));
      out.push(m[1] ? el("strong", {}, el("em", {}, ...inside)) : el(m[2] || m[3] ? "strong" : m[4] || m[5] ? "em" : "del", {}, ...inside));
    }
    return [...out, ...plain(words.slice(at))];
  }
  return marks(text);
}
const cells = line => line.trim().replace(/^\||\|$/g, "").split(/(?<!\\)\|/).map(c => c.trim());
function render(source) {
  const out = [], lines = String(source || "").split("\n");
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    if (!line.trim()) continue;
    if (line.startsWith("```")) {
      const code = [];
      while (++i < lines.length && !lines[i].startsWith("```")) code.push(lines[i]);
      out.push(el("pre", {}, el("code", { textContent: code.join("\n") })));
    } else if (/^\s*\|.*\|\s*$/.test(line) && /^\s*\|?[\s:|-]+\|[\s:|-]*$/.test(lines[i + 1] || "")) {
      const table = el("table", {}, el("tr", {}, ...cells(line).map(c => el("th", {}, ...inline(c)))));
      for (i += 1; /^\s*\|/.test(lines[i + 1] || ""); i++) table.append(el("tr", {}, ...cells(lines[i + 1]).map(c => el("td", {}, ...inline(c)))));
      out.push(el("div", { className: "table" }, table));
    } else if (/^\s*>/.test(line)) {       // A quote in a quote is shown as one.
      const quoted = [line];
      while (/^\s*>/.test(lines[i + 1] || "")) quoted.push(lines[++i]);
      const words = render(quoted.map(row => row.replace(/^(?:\s*>)+ ?/, "")).join("\n"));
      if (words.length) out.push(el("blockquote", {}, ...words));
    } else if (/^#{1,6} /.test(line)) out.push(el("h3", {}, ...inline(line.replace(/^#+ /, ""))));
    else {
      const item = line.match(/^\s*(?:([-*•])|(\d+)[.)])\s+(.*)$/);
      const last = out.at(-1), tag = item?.[1] ? "UL" : "OL";
      if (item) {
        const row = el("li", {}, ...inline(item[3]));
        if (item[2]) row.value = Number(item[2]);
        if (last?.tagName === tag) last.append(row);
        else out.push(el(tag.toLowerCase(), {}, row));
      } else if (/^\s{2,}/.test(line) && last?.lastElementChild?.tagName === "LI") last.lastElementChild.append(el("br"), ...inline(line.trim()));
      else if (last?.tagName === "P" && lines[i - 1]?.trim()) last.append(el("br"), ...inline(line));
      else out.push(el("p", {}, ...inline(line)));
    }
  }
  // A name that begins the next entry stands clearly apart from the entry above it. Its form tells it, not its words.
  out.forEach((block, i) => {
    const rows = /^[OU]L$/.test(block.tagName) ? [...block.children] : [block];
    rows.forEach((row, n) => { if ((i || n) && beginsEntry(row, rows.length === 1 && out[i + 1])) (n ? row : block).classList.add("entry"); });
  });
  // A last line that is slanted as a whole tells something about the answer, such as what it used.
  const end = out.at(-1);
  if (out.length > 1 && end.tagName === "P" && end.childNodes.length === 1 && end.firstChild.tagName === "EM") end.classList.add("about");
  return out;
}
// A heading, or bold words at the start: alone in their line, or with more lines or a list that belong to them.
function beginsEntry(row, next) {
  if (row.tagName === "H3") return true;
  const parts = [...row.childNodes], at = parts.findIndex(part => part.nodeType !== 3 || /[\p{L}\p{N}]/u.test(part.data));
  const name = parts[at];
  if (name?.tagName !== "STRONG" && !(name?.tagName === "A" && name.firstElementChild?.tagName === "STRONG")) return false;
  if (row.tagName === "LI" && row.parentNode.tagName === "UL") return parts[at + 1]?.tagName === "BR";
  return (row.tagName === "P" && parts.length === at + 1) || parts.some(part => part.tagName === "BR") || /^[OU]L$/.test(next?.tagName) && next.tagName !== row.parentNode?.tagName;
}

// ── The chat ─────────────────────────────────────────────────────────────────
const list = $("messages"), oldList = $("old-messages");
let chat = null, older = null;           // The chat on the screen, and from which message earlier ones follow.
// Whether the person is at the end. Only a person leaves it. When the keyboard or a larger field takes room away, or
// pictures still load, the end only has to be brought back. An iPhone can also move the list a moment after that.
let following = true, sized = 0, moved = 0;       // When the room changed last, and when a finger moved the list since then.
// The list's own height counts a message where it is while it glides. This is the end once everything has arrived.
function lowest() {
  let last = list.lastElementChild;
  while (last && !last.offsetHeight) last = last.previousElementSibling;
  const height = last ? last.offsetTop + last.offsetHeight + parseFloat(getComputedStyle(list).paddingBottom) : 0;
  return Math.max(0, Math.ceil(height) - list.clientHeight);
}
const nearEnd = () => lowest() - list.scrollTop < 80;
const roomChanges = () => !moved && Date.now() - sized < 900;
function atBottom() { return nearEnd() || (following && roomChanges()); }
function toBottom() { following = true; list.scrollTop = lowest() + 1; showJump(); }
// Who has scrolled up gets a button back to the newest message. It counts what came meanwhile.
let fresh = 0;
function showJump() {
  if (following) fresh = 0;
  $("jump").hidden = following || (!fresh && lowest() - list.scrollTop < 240);
  $("jump").ariaLabel = `To the newest message${fresh ? `, ${fresh} new` : ""}`;
  $("fresh").hidden = !fresh;
  $("fresh").textContent = fresh > 99 ? "99+" : fresh;
}
$("jump").onclick = () => {
  const far = lowest();
  if (matchMedia("(prefers-reduced-motion: reduce)").matches) return toBottom();
  list.scrollTop = Math.max(list.scrollTop, far - 2 * list.clientHeight);       // From far away only the last part glides.
  list.scrollTo({ top: far, behavior: "smooth" });
};
function roomChanged() { sized = Date.now(); moved = 0; }
list.addEventListener("scroll", () => {
  if (nearEnd()) following = true;
  else if (!roomChanges()) following = false;
  else if (following) toBottom();
  showJump();
  $("chat").classList.toggle("scrolled", list.scrollTop > 4);
}, { passive: true });
["touchmove", "wheel"].forEach(name => list.addEventListener(name, () => { moved = Date.now(); }, { passive: true }));
// Who scrolls wants to read, so the keyboard goes. What was written stays in the field. A finger that moves sideways replies.
let from = null;
list.addEventListener("touchstart", event => { from = event.touches.length === 1 && document.activeElement === $("input") ? event.touches[0] : null; }, { passive: true });
list.addEventListener("touchmove", event => {
  if (!from) return;
  const x = Math.abs(event.touches[0].clientX - from.clientX), y = Math.abs(event.touches[0].clientY - from.clientY);
  if (Math.max(x, y) < 16) return;
  if (y > x) $("input").blur();
  from = null;
}, { passive: true });
new ResizeObserver(() => { if (following) toBottom(); }).observe(list);
// The row for writing lies over the chat, so the chat gets as much room below as the row is high. Its edge
// changes too: without the keyboard it also has the room for the line at the bottom of an iPhone.
new ResizeObserver(() => { list.style.setProperty("--composer", `${$("composer").offsetHeight}px`); if (following) toBottom(); }).observe($("composer"), { box: "border-box" });
// Changes something in a chat without moving what the person reads.
function inPlace(view, change) {
  const box = view.closest(".messages"), above = box && view.getBoundingClientRect().bottom < box.getBoundingClientRect().top, before = box?.scrollHeight;
  change();
  if (box === list && following) toBottom();
  else if (above) box.scrollTop += box.scrollHeight - before;
}
function place(node, stay = atBottom()) {
  list.querySelector(".empty, .ghosts")?.remove();
  if (!node.isConnected) list.append(node);
  inOrder(node);
  list.append(...list.querySelectorAll(":scope > .older-cards"));        // Always below everything else.
  showQuestions(list);
  markDays(list);
  if (stay) toBottom();
  return node;
}
const bubbleOf = (turn, role) => list.querySelector(`.${role}[data-turn="${CSS.escape(turn)}"]`);

const dayOf = at => new Date(at).toLocaleDateString("en-CA");
const today = () => dayOf(Date.now());
function dayName(day) {
  const date = new Date(`${day}T12:00`), ago = Math.round((new Date(`${today()}T12:00`) - date) / 86400000);
  return ago === 0 ? "Today" : ago === 1 ? "Yesterday"
    : date.toLocaleDateString("en-US", { weekday: "long", month: "long", day: "numeric", ...(ago > 300 ? { year: "numeric" } : {}) });
}
const clock = at => new Date(at).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
// Several messages can be answered at the same time. The answers stand in the order in which they were ready, as the
// computer keeps them, and what is still being worked on stands at the end.
function inOrder(node) {
  const id = Number(node.dataset.id);
  if (id) {
    const saved = [...list.querySelectorAll("[data-id]")].filter(other => other !== node);
    const earlier = saved.filter(other => other.dataset.id < id).at(-1), later = saved.find(other => other.dataset.id > id);
    if (earlier && node.compareDocumentPosition(earlier) & Node.DOCUMENT_POSITION_FOLLOWING) earlier.after(node);
    else if (later && node.compareDocumentPosition(later) & Node.DOCUMENT_POSITION_PRECEDING) later.before(node);
  }
  const working = [...list.querySelectorAll(".msg.bot:not([data-id], .approval)")];
  const end = [...list.children].slice(-working.length);
  if (working.some((bubble, i) => bubble !== end[i])) list.append(...working);
}
// An answer that doesn't stand right below its question shows it on top.
function showQuestions(view) {
  let last = null;
  const questions = new Map();
  for (const node of view.querySelectorAll(".msg:not(.approval)")) {
    const turn = node.dataset.turn;
    const question = turn !== last && questions.get(turn), shown = node.querySelector(":scope > .question");
    last = turn;
    if (node.classList.contains("user")) { if (turn) questions.set(turn, node); continue; }
    if (!question) { shown?.remove(); continue; }
    const words = wordsOf(question) || "Your file";
    if (shown?.textContent === words) continue;
    shown?.remove();
    node.prepend(el("button", { type: "button", className: "question", textContent: words, ariaLabel: `Go to your question: ${words}`, onclick: () => {
      const asked = view.querySelector(`.user[data-turn="${CSS.escape(turn)}"]`);
      if (asked) goTo(asked);
    } }));
  }
}
// What a message says, without what stands around its words.
const wordsOf = node => [...node.children].filter(part => !part.matches(".question, .reply-here")).map(part => part.innerText).join(" ").trim().replace(/\s+/g, " ").slice(0, 200);
function goTo(node) {
  moved = Date.now();                    // The person leaves the end, also right after the keyboard went away.
  node.scrollIntoView({ block: "center", behavior: matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth" });
  node.classList.remove("found");
  void node.offsetWidth;                 // So the same message can light up again.
  node.classList.add("found");
}
function markDays(into) {
  let last = null;
  for (const node of [...into.children]) {
    const isLabel = node.classList.contains("day"), day = node.dataset.day;
    if (isLabel) { if (day === last || node.nextElementSibling?.dataset.day !== day) node.remove(); else last = day; }
    else if (day && day !== last) {
      node.before(el("div", { className: "day", textContent: dayName(day) }));
      node.previousElementSibling.dataset.day = last = day;
    }
  }
}

// When a message was written or arrived, small behind its last words. It is drawn by app.css, so it is never copied with them.
function markTime(bubble, at) {
  let last = bubble.lastElementChild;
  if (last?.matches("ul, ol")) last = last.lastElementChild;
  if (!last?.matches("p, li, .words")) bubble.append(last = el("div", { className: "alone" }));
  last.dataset.time = clock(at);
}
function fillUser(bubble, { text = "", artifacts = [], location = false, voice = false, reply = null, unsent = null }) {
  bubble.replaceChildren(...(reply ? [quoteView(reply)] : []), ...artifacts.map(fileView),
    ...(location ? [el("div", { className: "place" }, icon("place"), "Your location")] : []),
    ...(voice ? [el("div", { className: "place" }, icon("mic"), typeof voice === "string" ? voice : "Voice message")] : []), ...(text ? [el("div", { className: "words", textContent: text })] : []),
    ...(unsent ? [unsentView(unsent)] : []));
}
function showUser(turn, message, waiting) {
  const bubble = bubbleOf(turn, "user") || el("div");
  bubble.className = `msg user${waiting ? " waiting" : ""}`;
  bubble.dataset.turn = turn;
  bubble.dataset.day ||= today();
  return glide(list, $("input"), () => { fillUser(bubble, message); markTime(bubble, message.at || Date.now()); return place(bubble, true); });
}
function showBot(turn, words, { working = false, draft = false } = {}) {
  const stay = atBottom(), bubble = (turn && bubbleOf(turn, "bot:not([data-id])")) || el("div");
  const change = () => {
    if (working && bubble.matches(".draft")) {         // More work after a beginning: that stays, and the status stands below it.
      bubble.querySelector(".now")?.remove();
      bubble.append(el("p", { className: "now", textContent: words }));
      return place(bubble, stay);
    }
    bubble.className = `msg bot${working ? " working" : ""}${draft ? " draft" : ""}`;
    if (turn) bubble.dataset.turn = turn;
    bubble.dataset.day = today();
    bubble.replaceChildren(...(working ? [el("p", { className: "now", textContent: words })] : render(words)));
    return place(bubble, stay);
  };
  return stay ? glide(list, $("input"), change) : change();          // What somebody reads further up stays still.
}
// The saved answer comes a moment after the work on it ends, and takes the place of this message. Until then it stays, so
// that nothing disappears in between. Whatever writes into it takes the mark away. The beginning of an answer stays as
// long as the computer works on the request, also if it writes a new one. Only the computer knows how long that is.
function goesSoon(bubble) {
  if (!bubble || bubble.classList.contains("ending")) return;
  bubble.classList.add("ending");
  clearTimeout(bubble.goes);             // From an earlier end, before it was written into again.
  const look = wait => { bubble.goes = setTimeout(() => {
    if (!bubble.isConnected || !bubble.classList.contains("ending")) return;
    if (!bubble.matches(".draft")) return bubble.remove();
    link?.send({ t: "hello" });          // Its list of messages takes the beginning away once the work is over.
    look(Math.min(4 * wait, 60000));
  }, wait); };
  look(3000);
}
// A message as the computer keeps it. In the chat it takes the place of what was shown for it before.
function savedBubble(m, live) {
  const role = m.role === "user" ? "user" : "bot";
  const bubble = (live && (list.querySelector(`[data-id="${m.id}"]`) || (m.turn && bubbleOf(m.turn, role === "user" ? "user" : "bot:not([data-id])")))) || el("div");
  bubble.className = `msg ${role}${m.error ? " error" : ""}`;
  bubble.dataset.id = m.id;
  bubble.saved = JSON.stringify(m);
  bubble.dataset.day = dayOf(m.at);
  if (m.turn) bubble.dataset.turn = m.turn;
  // The picture that was just sent from here doesn't have to come back.
  if (live) bubble.querySelectorAll("[data-sent]").forEach((view, i) => { if (m.artifacts[i] && fetched.has(view.dataset.sent)) fetched.set(m.artifacts[i].id, fetched.get(view.dataset.sent)); });
  if (role === "user") fillUser(bubble, m);
  else bubble.replaceChildren(...render(m.text), ...m.artifacts.map(fileView));
  markTime(bubble, m.at);
  // For a keyboard and for someone who hears the page. A finger swipes the message or stays on it.
  bubble.append(el("button", { type: "button", className: "reply-here", ariaLabel: "Reply to this message", onclick: () => replyTo(bubble) }, icon("reply")));
  return bubble;
}
const cardOf = card => list.querySelector(`[data-approval="${CSS.escape(card.approval)}"]`);
function approvalBubble(card) {
  const buttons = card.choices.map((choice, i) => el("button", {
    textContent: `${i + 1}. ${choice}`, className: i ? "" : "primary", disabled: early,
    onclick: () => {
      if (link?.send({ t: "decide", id: `phone:${crypto.randomUUID()}`, approval: card.approval, choice: i })) buttons.forEach(b => { b.disabled = true; });
      else note("Your computer isn’t connected right now.");
    },
  }));
  const bubble = el("div", { className: "msg bot approval" }, el("div", { className: "card" },
    el("div", { className: "head" }, icon("ask"), el("h3", { textContent: card.title })), ...render(card.text),
    ...(card.detail ? detailView(card) : []), el("div", { className: "actions" }, ...buttons)));
  bubble.dataset.approval = card.approval;
  bubble.dataset.day = today();
  return bubble;
}
// A command or a file is shown exactly as it is. What Nullion wrote itself is shown like an answer.
function detailView(card) {
  const detail = el("div", { className: `detail${card.written ? " written" : ""}` }, ...(card.written ? render(card.detail) : [card.detail]));
  if (!card.written || card.detail.length < 500) return [detail];
  detail.classList.add("long");
  return [detail, el("button", { type: "button", className: "more", textContent: "Show all",
    onclick: event => { detail.classList.remove("long"); event.target.remove(); } })];
}

// ── Files and pictures from the computer ─────────────────────────────────────
const KEEP_FILES = 40, KEEP_BYTES = 80e6, BY_ITSELF = 4e6;
const comesByItself = file => (file.size || 0) <= BY_ITSELF;
const fetched = new Map(), coming = new Map();       // By ID. They come when they get on the screen, large ones after a tap.
const seen = new IntersectionObserver(entries => {
  for (const entry of entries) if (entry.isIntersecting && entry.target.isConnected) { seen.unobserve(entry.target); fetchFile(entry.target.file); }
}, { rootMargin: "200px" });
const size = bytes => bytes >= 1e6 ? `${(bytes / 1e6).toFixed(1)} MB` : bytes ? `${Math.max(1, Math.round(bytes / 1000))} KB` : "";
function describe(file) {
  const ending = file.name?.match(/\.([a-z0-9]{1,5})$/i)?.[1].toUpperCase();
  return [ending || "File", size(file.size)].filter(Boolean).join(" · ");
}
function fileView(file) {
  const done = fetched.get(file.id);
  if (done && kind(file) === "picture") {
    const image = picture(done, file);
    if (file.waiting) image.dataset.sent = file.id;
    return image;
  }
  const view = el("button", { type: "button", className: "file" }, icon(kind(file) === "picture" ? "photos" : "file"),
    el("span", {}, el("b", { textContent: file.name || "File" }), el("small", { textContent: describe(file) })));
  view.file = file;
  view.dataset.file = file.id;
  if (file.waiting) { view.dataset.sent = file.id; return view; }     // It isn't on the computer yet.
  view.onclick = () => openViewer(file);
  if (!done && comesByItself(file)) seen.observe(view);
  return view;
}
function picture(blob, file) {
  const image = el("img", { src: URL.createObjectURL(blob), alt: file.name || "Picture" });
  const keepRoom = () => { image.style.aspectRatio = blob.shape; image.style.width = `min(100%, ${blob.wide}px, ${45 * blob.shape}vh)`; };
  if (blob.shape) keepRoom();            // So the text around it doesn't move while it loads again.
  image.onload = () => { URL.revokeObjectURL(image.src); blob.wide = image.naturalWidth; blob.shape = image.naturalWidth / image.naturalHeight; if (following && list.contains(image)) toBottom(); };
  image.onclick = () => openViewer(file, blob, image);
  return image;
}
function openFile(blob) {
  if (navigator.canShare?.({ files: [blob] })) navigator.share({ files: [blob] }).catch(() => {});
  else {
    const address = URL.createObjectURL(blob);
    el("a", { href: address, download: blob.name }).click();
    setTimeout(() => URL.revokeObjectURL(address), 60000);
  }
}
// A file opens in the app. PDF pages come as pictures from the computer, because an iPhone shows only the first page of a
// PDF inside an app. An HTML file goes into a locked frame (see frame.html). Everything else is shown as plain text.
let viewing = null;                      // { file, blob, share, pages, wanted, from, view }
const TEXTS = /\.(txt|log|md|csv|tsv|json|ya?ml|xml|ics)$/i, MOST_TEXT = 400000, MOST_ROWS = 500;
const looksLike = file => kind(file) === "picture" ? "picture" : /\.pdf$/i.test(file.name) || file.media_type === "application/pdf" ? "pdf"
  : /\.html?$/i.test(file.name) || file.media_type === "text/html" ? "html" : TEXTS.test(file.name) || /^text\//.test(file.media_type || "") ? "text" : "other";
function openViewer(file, blob = fetched.get(file.id), from) {
  $("input").blur();
  viewing = { file, blob, share: false, pages: 0, wanted: [], from };
  cleanViewer();
  $("viewer").classList.toggle("photo", looksLike(file) === "picture");
  useLook();
  $("viewer-title").textContent = file.name || "File";
  $("viewer-about").textContent = describe(file);
  $("viewed").replaceChildren(nothing("Loading…"));
  $("viewed").scrollTop = 0;
  show($("viewer"));
  if (looksLike(file) === "pdf" && !file.waiting) askForPaper(0);
  else if (blob) showFile(blob);
  else if (!fetchFile(file)) $("viewed").replaceChildren(nothing("Your computer isn’t connected right now."));
}
function cleanViewer() {
  $("viewer").classList.remove("photo", "bare", "shrinks");
  $("viewer").removeAttribute("style");
  $("larger-file").hidden = true;
}
const closeViewer = () => closePage("viewer");
const readable = content => { viewing.view = contentView($("viewed"), content, $("viewer"), closeViewer); };
watchFingers($("viewer"), $("viewed"), () => viewing && (viewing.view ||= contentView($("viewed"), null, $("viewer"), closeViewer)));
addEventListener("resize", () => viewing?.view?.turned?.());
function hasCome(blob) {
  const { file, share } = viewing;
  viewing.blob = blob;
  viewing.share = false;
  if (looksLike(file) !== "pdf") showFile(blob);
  if (!share && looksLike(file) !== "other") return;
  if (navigator.userActivation?.isActive !== false) openFile(blob);            // iPhones allow this only shortly after a tap.
  else if (share) note("The file is here. Tap the share button once more.");
}
const otherApp = (words, blob) => el("div", { className: "other" }, icon("file"), el("p", { textContent: words }),
  el("button", { type: "button", className: "primary", textContent: "Open or save", onclick: () => openFile(blob) }));
async function showFile(blob) {
  const { file } = viewing, box = $("viewed"), type = looksLike(file);
  if (type === "picture") {
    const image = el("img", { src: URL.createObjectURL(blob), alt: file.name || "Picture" });
    image.onload = () => {
      URL.revokeObjectURL(image.src);
      if (viewing?.file !== file) return;
      $("viewer").style.transform = "";
      viewing.view = pictureView(box, image, { from: viewing.from, close: closeViewer,
        shade: part => $("viewer").style.setProperty("--shade", part), tap: () => $("viewer").classList.toggle("bare") });
    };
    image.onerror = () => { if (viewing?.file === file) { cleanViewer(); box.replaceChildren(otherApp("This picture can’t be shown here.", blob)); } };
    return box.replaceChildren(image);
  }
  if (type === "other") return box.replaceChildren(otherApp("This kind of file opens in another app.", blob));
  const words = await blob.text();
  if (viewing?.file !== file) return;
  if (type === "html") {
    const frame = el("iframe", { title: file.name || "File" });
    frame.setAttribute("sandbox", "allow-scripts allow-popups allow-popups-to-escape-sandbox");
    frame.give = words;
    frame.src = "/frame";
    setTimeout(() => {
      if (!frame.isConnected || frame.give === undefined) return;
      $("larger-file").hidden = true;
      frame.replaceWith(otherApp("This file can’t be shown right now.", blob));
    }, 8000);
    // The fingers in the frame belong to the file. So a button makes it larger, from outside.
    $("larger-file").hidden = false;
    $("larger-file").onclick = () => { const sizes = [1, 1.5, 2]; frame.size = sizes[(sizes.indexOf(frame.size || 1) + 1) % 3]; frame.style.setProperty("--size", frame.size); };
    return box.replaceChildren(frame);
  }
  const divider = /\.csv$/i.test(file.name) ? "," : /\.tsv$/i.test(file.name) ? "\t" : "", part = words.slice(0, MOST_TEXT), rest = [];
  const rows = divider ? tableRows(part, divider) : [];
  if (words.length > part.length || rows.length > MOST_ROWS) rest.push(nothing("This is only the beginning. Share the file to see all of it."));
  const all = (...content) => { const inside = el("div", {}, ...content); box.replaceChildren(inside); readable(inside); };
  if (divider) return all(el("table", { className: "sheet-table" }, ...rows.slice(0, MOST_ROWS).map((row, i) =>
    el("tr", {}, ...row.map(cell => el(i ? "td" : "th", { textContent: cell }))))), ...rest);
  all(el("div", { className: `words${/\.md$/i.test(file.name) ? " msg" : ""}` }, ...(/\.md$/i.test(file.name) ? render(part) : [el("pre", { textContent: part })])), ...rest);
}
addEventListener("message", event => {
  const frame = $("viewed").querySelector("iframe");
  if (!frame || event.source !== frame.contentWindow || event.data !== "ready" || frame.give === undefined) return;
  frame.contentWindow.postMessage({ html: frame.give }, "*");              // The frame has no origin that could be named.
  frame.give = undefined;
});
function tableRows(words, divider) {
  const rows = [[]];
  let cell = "", quoted = false;
  for (let i = 0; i < words.length && rows.length <= MOST_ROWS + 1; i++) {
    const c = words[i];
    if (quoted) { if (c !== '"') cell += c; else if (words[i + 1] === '"') { cell += c; i++; } else quoted = false; }
    else if (c === '"' && !cell) quoted = true;
    else if (c === divider) { rows.at(-1).push(cell); cell = ""; }
    else if (c === "\n") { rows.at(-1).push(cell.replace(/\r$/, "")); cell = ""; rows.push([]); }
    else cell += c;
  }
  if (cell || rows.at(-1).length) rows.at(-1).push(cell); else rows.pop();
  return rows;
}
const paperSeen = new IntersectionObserver(entries => entries.forEach(entry => {
  if (entry.isIntersecting) { paperSeen.unobserve(entry.target); askForPaper(Number(entry.target.dataset.page)); }
}), { rootMargin: "600px" });
function askForPaper(page) {
  if (!viewing) return;
  if (page !== undefined) viewing.wanted.push(page);
  if (viewing.asked !== undefined || !viewing.wanted.length) return;       // One after the other.
  if (link?.send({ t: "view", file: viewing.file.id, page: viewing.wanted[0] })) viewing.asked = viewing.wanted[0];
  else if (!viewing.pages) $("viewed").replaceChildren(nothing("Your computer isn’t connected right now."));
}
function showPaper(data) {
  if (viewing?.file.id !== data.file || viewing.asked !== data.page) return;
  viewing.wanted.shift();
  viewing.asked = undefined;
  if (!viewing.pages && data.error) return $("viewed").replaceChildren(nothing(data.error));
  if (!viewing.pages) {
    viewing.pages = data.pages;
    $("viewer-about").textContent = data.of > data.pages ? `The first ${data.pages} pages. Share the file to see all.` : `${data.pages} page${data.pages === 1 ? "" : "s"}`;
    const papers = el("div", { className: "papers" }, ...Array.from({ length: data.pages }, (_, i) => {
      const blank = el("div", { className: "blank", textContent: i + 1 });
      blank.dataset.page = i;
      return blank;
    }));
    $("viewed").replaceChildren(papers);
    readable(papers);
  }
  const blank = $("viewed").querySelector(`.blank[data-page="${data.page}"]`);
  if (data.error) blank.textContent = data.error;
  else {
    const image = el("img", { src: `data:image/jpeg;base64,${data.image}`, alt: `Page ${data.page + 1}` });
    image.decode().catch(() => {}).then(() => {
      if (!blank.isConnected) return;
      const others = $("viewed").querySelectorAll(".blank");
      if (data.page === 0) others.forEach(other => { other.style.aspectRatio = image.naturalWidth / image.naturalHeight; });
      blank.replaceWith(image);
      if (data.page === 0) others.forEach(other => { if (other !== blank) paperSeen.observe(other); });
    });
  }
  askForPaper();
}
$("share-file").onclick = () => {
  if (!viewing) return;
  if (viewing.blob) return openFile(viewing.blob);
  viewing.share = true;
  note(fetchFile(viewing.file) ? "Loading the file…" : "Your computer isn’t connected right now.");
};
function tellFile(id, words) {
  document.querySelectorAll(`[data-file="${CSS.escape(id)}"] small`).forEach(line => { line.textContent = words || describe(line.closest(".file").file); });
}
function fetchFile(file) {
  if (coming.has(file.id)) return true;
  if (!link?.send({ t: "file", file: file.id })) return false;
  coming.set(file.id, { file, parts: [], got: 0 });
  tellFile(file.id, "Loading…");
  return true;
}
function filePart(data) {
  const entry = coming.get(data.file);
  if (!entry) return;
  if (data.error) {
    coming.delete(data.file);
    if (viewing?.file.id === data.file) $("viewed").replaceChildren(nothing(data.error));
    return tellFile(data.file, data.error);
  }
  const part = Uint8Array.from(atob(data.part), c => c.charCodeAt(0));
  entry.parts.push(part);
  entry.got += part.length;
  if (!data.last) return entry.file.size > 1e6 && tellFile(data.file, `Loading… ${Math.round(100 * entry.got / entry.file.size)}%`);
  coming.delete(data.file);
  const { name = "file", media_type = "application/octet-stream" } = entry.file, blob = new File(entry.parts, name, { type: media_type });
  fetched.set(data.file, blob);
  let bytes = [...fetched.values()].reduce((sum, { size }) => sum + size, 0);
  for (const [id, { size }] of fetched) {
    if (id === data.file || fetched.size <= KEEP_FILES && bytes <= KEEP_BYTES) break;
    fetched.delete(id);
    bytes -= size;
  }
  const views = document.querySelectorAll(`[data-file="${CSS.escape(data.file)}"]`);
  tellFile(data.file);
  if (viewing?.file.id === data.file) hasCome(blob);
  if (kind(entry.file) !== "picture") return;
  views.forEach(async view => {
    const image = picture(blob, entry.file);
    await image.decode().catch(() => {});
    if (view.isConnected) inPlace(view, () => view.replaceWith(image));
  });
}
function lostFiles() {
  const ids = [...coming.keys()];
  if (viewing) { viewing.asked = undefined; viewing.again = viewing.again || ids.includes(viewing.file.id); }
  coming.clear();
  for (const id of ids) {
    tellFile(id);
    document.querySelectorAll(`[data-file="${CSS.escape(id)}"]`).forEach(view => { if (comesByItself(view.file)) seen.observe(view); });
  }
}

// The end of the chat stays on the phone, only its text and what waited for an OK, so that it is there at once. The
// computer's own list takes its place as soon as it comes, and looks the same when nothing has happened meanwhile.
const KEEP_RECENT = 30;
let recent = [], copied = false, early = false;       // early: nothing has come from the computer yet.
function keepRecent({ messages, approvals, choices, voice }) {
  const ids = new Set(messages.map(m => m.id));
  recent = [...recent.filter(m => !ids.has(m.id)), ...messages].slice(-KEEP_RECENT);
  if (pairing) save("recent", { of: pairing.publicKey, chat, messages: recent, approvals, choices, voice, cards: cardsHad && Object.fromEntries(cardsHad) }).catch(() => {});
}
async function showRecent() {
  const copy = await load("recent").catch(() => null);
  if (!copy?.messages.length || copy.of !== pairing?.publicKey || chat !== null) return;
  early = true;
  cardsHad = copy.cards ? new Map(Object.entries(copy.cards)) : null;
  hears(copy.voice);
  showHistory({ chat: copy.chat, messages: copy.messages, more: null, running: [], approvals: copy.approvals || [], choices: copy.choices || [] });
  copied = true;
  if (!copy.cards) cardsHad = null;      // Kept by an earlier version of this page.
}
function showHistory(data) {
  const first = data.messages[0]?.id, known = [...list.querySelectorAll("[data-id]")].map(node => Number(node.dataset.id));
  // After a short break the earlier messages that were loaded stay, and so does the place where the person reads.
  const goesOn = !copied && data.chat === chat && first !== undefined && known.some(id => id >= first);
  const stay = atBottom() || !known.length || data.chat !== chat;
  const reads = [...list.querySelectorAll("[data-id]")].find(node => node.getBoundingClientRect().bottom > list.getBoundingClientRect().top);
  const begun = data.chat === chat ? [...list.querySelectorAll(".draft")].filter(node => data.running.includes(node.dataset.turn)) : [];
  const at = reads?.getBoundingClientRect().top, cards = new Set(openCards), last = Math.max(...known);
  if (!stay) fresh += data.messages.filter(m => m.role !== "user" && m.id > last).length;      // Came during a break.
  const same = new Map([...list.querySelectorAll("[data-id]")].filter(node => node.saved).map(node => [node.saved, node]));      // These stay as they are.
  if (goesOn) [...list.children].forEach(node => { if (!(Number(node.dataset.id) < first) && !node.classList.contains("day")) node.remove(); });
  else { list.replaceChildren(); older = data.more; }
  if (chat !== null && data.chat !== chat) appear(list);
  if (data.chat !== chat) stopReply();
  chat = data.chat;
  if ("can_reply" in data) list.classList.toggle("replies", canReply = data.can_reply);
  newestDraft.clear();
  list.append(...data.messages.map(m => same.get(JSON.stringify(m)) || savedBubble(m, false)));
  for (const turn of data.running) {
    const beginning = begun.find(node => node.dataset.turn === turn);
    if (!beginning) showBot(turn, "Working on it…", { working: true });
    else { place(beginning); goesSoon(beginning); }        // Whether it was taken back during a break isn't known.
  }
  showOpen(data);
  const have = new Set(data.messages.filter(m => m.role === "user").map(m => m.turn));
  outbox.filter(m => !have.has(m.id)).forEach(m => showUser(m.id, waitingView(m), !m.failed));
  if (!list.querySelector(".msg")) list.replaceChildren(el("div", { className: "empty" }, el("img", { src: "/logo.png", alt: "" }),
    el("h2", { textContent: "What can I do for you?" }), el("p", { textContent: "Ask a question, or send a photo or a file." })));
  showQuestions(list);
  markDays(list);
  const again = reads && list.querySelector(`[data-id="${reads.dataset.id}"]`);
  // An answer further down whose question is on the page before gets it, to show it on top. Only when the chat opens,
  // because a question that was never saved isn't on any page.
  const asked = new Set([...list.querySelectorAll(".user")].map(node => node.dataset.turn));
  if (!goesOn && older && !askedOlder && data.messages.slice(1).some(m => m.role !== "user" && m.turn && !asked.has(m.turn)))
    askedOlder = Boolean(link?.send({ t: "page", chat, before: older }));
  // What came meanwhile moves in from below, at most until its beginning is at the top. Without news nothing moves.
  const news = stay && again && [...list.children].find(node => Number(node.dataset.id) > last || (node.dataset.approval && !cards.has(node.dataset.approval)));
  if (stay && !news) toBottom(); else if (again) list.scrollTop += again.getBoundingClientRect().top - at;
  if (news) {
    const end = lowest(), top = Math.min(end, news.offsetTop - 12);
    following = top === end && end - list.scrollTop < 1;        // Already there. Otherwise arriving sets it.
    list.scrollTo({ top, behavior: calm.matches ? "auto" : "smooth" });
  } else showJump();
  copied = false;
  showWanted();
  // What was on the screen without a connection comes now.
  list.querySelectorAll("button.file:not([data-sent])").forEach(view => { if (!fetched.has(view.file.id) && comesByItself(view.file)) seen.observe(view); });
}

// What still waits: requests for an OK, and the numbered options of the newest answer.
const OPEN_CARDS = 2;
// The requests this phone has had, each with the newest message of that moment, and those that are open on the screen.
let cardsHad = null;
const openCards = new Set();
function showOpen(data) {
  const stay = atBottom();
  const open = new Set(data.approvals.map(card => card.approval));
  list.querySelectorAll("[data-approval]").forEach(card => { if (!open.has(card.dataset.approval)) card.remove(); });
  // Old ones would push the chat away. Only a new request opens by itself, one that this chat asked for, or one after which
  // nothing was said. The others are one tap away.
  const had = cardsHad, newest = Math.max(0, ...(had?.values() || []), ...[...list.querySelectorAll("[data-id]")].map(node => Number(node.dataset.id)));
  const calls = card => card.here || (had && (had.get(card.approval) ?? newest) >= newest);
  data.approvals.filter(card => !openCards.has(card.approval) && calls(card)).slice(-OPEN_CARDS).forEach(card => openCards.add(card.approval));
  cardsHad = new Map(data.approvals.map(card => [card.approval, had ? had.get(card.approval) ?? newest : -1]));
  openCards.forEach(id => { if (!open.has(id)) openCards.delete(id); });
  const folded = data.approvals.filter(card => !openCards.has(card.approval));
  const which = folded.map(card => card.approval).join(), shown = list.querySelector(".older-cards");
  if (shown && shown.dataset.which !== which) shown.remove();        // Otherwise it stays, also under a finger.
  data.approvals.filter(card => !cardOf(card) && !folded.includes(card)).forEach(card => place(approvalBubble(card), stay));
  if (folded.length && !shown?.isConnected) {
    const row = el("button", { type: "button", className: "older-cards",
      textContent: folded.length === 1 ? "1 older request is waiting. Show it" : `${folded.length} older requests are waiting. Show them`,
      onclick: () => { folded.forEach(card => openCards.add(card.approval)); row.replaceWith(...folded.map(approvalBubble)); markDays(list); } });
    row.dataset.which = which;
    list.append(row);
  }
  endChoices();
  const answer = [...list.querySelectorAll(".msg.bot[data-id]")].at(-1);
  if (!data.choices.length || !answer) return;
  const pick = i => el("button", { type: "button", textContent: i + 1, title: data.choices[i], onclick: () => say(String(i + 1)) });
  const options = [...answer.querySelectorAll("ol")].filter(list => list.children.length === data.choices.length).at(-1);
  if (options) {
    options.classList.add("choices");
    moveTime(options.lastElementChild, options);         // Beside the options, not in the last one.
    [...options.children].forEach((row, i) => row.prepend(pick(i)));
  } else answer.append(el("div", { className: "numbers" }, ...data.choices.map((_, i) => pick(i))));
}
// An alert about a request leads to that request, also when it is an older one.
let wanted = location.hash.match(/^#request=(.+)/)?.[1] || null;        // Behind a #, so no server learns it.
if (wanted) history.replaceState(null, "", location.pathname);
function showWanted() {
  if (!wanted || !cardsHad || copied) return;
  if (cardsHad.has(wanted) && !cardOf({ approval: wanted })) list.querySelector(".older-cards")?.click();
  const card = cardOf({ approval: wanted });
  if (!card) return;                     // The alert can be faster than the connection.
  wanted = null;
  goTo(card);
}
navigator.serviceWorker?.addEventListener("message", event => { wanted = event.data?.request || null; showWanted(); });
function moveTime(from, to) {
  if (!from?.dataset.time) return;
  to.dataset.time = from.dataset.time;
  delete from.dataset.time;
}
function endChoices() {
  list.querySelectorAll(".choices[data-time]").forEach(node => moveTime(node, node.lastElementChild));
  list.querySelectorAll(".numbers, .choices > li > button").forEach(node => node.remove());
  list.querySelectorAll(".choices").forEach(node => node.classList.remove("choices"));
}
// Remembers the message at the top of the screen, and brings it back there after something changed above it.
function readsAt(view = list) {
  const node = [...view.querySelectorAll("[data-id]")].find(node => node.getBoundingClientRect().bottom > view.getBoundingClientRect().top);
  const at = node?.getBoundingClientRect().top;
  return () => {
    const by = node?.isConnected ? node.getBoundingClientRect().top - at : 0;
    if (by) view.scrollTop += by;        // Only then, because it can stop a list that still glides.
  };
}
// New messages, also from this person's other phones and from scheduled jobs.
function showNews(data) {
  if (data.chat !== chat) return link?.send({ t: "hello" });     // A new chat was started on another phone.
  if (atBottom()) glide(list, $("input"), () => addNews(data)); else addNews(data);
}
function addNews(data) {
  const stay = atBottom(), reads = readsAt();
  for (const m of data.messages) {
    if (m.role !== "user") newestDraft.delete(m.turn);
    if (!stay && m.role !== "user" && !list.querySelector(`[data-id="${m.id}"]`)) fresh++;
    place(savedBubble(m, true), stay);
  }
  const running = new Set(data.running);
  list.querySelectorAll(".working:not([data-turn^='task:']), .draft").forEach(node => { if (!running.has(node.dataset.turn)) goesSoon(node); });
  showOpen(data);
  markDays(list);
  if (stay) toBottom(); else { reads(); showJump(); }
  keepRecent(data);
  showWanted();
}

// Earlier messages come while the person scrolls up. What they are reading stays where it is.
let askedOlder = false;
list.addEventListener("scroll", () => {
  if (askedOlder || !older || list.scrollTop > 700) return;
  askedOlder = Boolean(link?.send({ t: "page", chat, before: older }));
}, { passive: true });
function addAbove(into, messages) {
  const stay = into === list && atBottom(), reads = readsAt(into);
  into.prepend(...messages.map(m => savedBubble(m, false)));
  showQuestions(into);
  markDays(into);
  if (stay) toBottom(); else reads();
}

// A voice message isn't kept on the phone. It waits only as long as the app stays open.
const spoken = new Map();
// It couldn't be sent or understood. Nothing happens to it until the person says what.
function unsentView(message) {
  return el("div", { className: "unsent", role: "status" }, message.failed, el("div", {},
    el("button", { type: "button", textContent: "Try again", onclick() {
      delete message.failed;
      showUser(message.id, waitingView(message), true);
      link ? uploads.again(message.id) : connect();
    } }),
    el("button", { type: "button", textContent: "Throw away", onclick() {
      outbox = outbox.filter(m => m !== message);
      message.files.forEach(f => spoken.delete(f.file));
      link?.send({ t: "drop", files: message.files.map(f => f.file) });       // What had already arrived goes too.
      bubbleOf(message.id, "user")?.remove();
      markDays(list);
    } })));
}
async function keepOutbox() { await save("outbox", { of: pairing?.publicKey, messages: outbox.filter(m => !m.voice) }); }
const waitingView = m => ({ text: m.text, at: m.at, reply: m.quote, location: Boolean(m.location), voice: m.voice && `Voice message · ${minutes(m.seconds)}`, unsent: m.failed && m,
  artifacts: m.voice ? [] : (m.files || []).map(f => ({ id: f.file, name: f.name, media_type: f.type, size: f.size, waiting: true })) });
const uploads = new Uploads({
  send: message => Boolean(link?.send(message)),
  waiting: () => outbox.filter(m => !m.failed),
  read: file => spoken.get(file) || load(`file:${file}`),
  progress: (id, share) => { const bubble = bubbleOf(id, "user"); if (bubble && share < 1) bubble.dataset.sending = `Sending ${Math.round(share * 100)}%`; else if (bubble) delete bubble.dataset.sending; },
  failed(message, words) {
    if (message.voice) {                // Nobody can choose it again like a file, so it stays until the person decides.
      message.failed = words;
      const bubble = showUser(message.id, waitingView(message), false);
      delete bubble.dataset.sending;
      return;
    }
    outbox = outbox.filter(m => m !== message);
    keepOutbox();
    const bubble = bubbleOf(message.id, "user");
    bubble?.classList.remove("waiting");
    if (bubble) bubble.dataset.sending = words;
  },
});
async function say(words, files = [], location = null, reply = null) {
  words = words.trim();
  if (!words && !files.length) return;
  endChoices();
  const message = { id: `phone:${crypto.randomUUID()}`, text: words, at: Date.now() };
  if (location) message.location = location;
  if (reply) Object.assign(message, { reply: reply.id, quote: reply });       // The computer only needs to know which one.
  if (files.length) message.files = files.map(({ file, name, type, size }) => ({ file, name, type, size }));
  for (const { file, name, blob } of files) {
    fetched.set(file, new File([blob], name, { type: blob.type }));
    await save(`file:${file}`, await blob.arrayBuffer());
  }
  outbox.push(message);
  await keepOutbox();                   // Before it shows up: a message in the chat is never lost when the app closes.
  showUser(message.id, waitingView(message), true);
  link ? uploads.flush() : connect();
}

const handlers = {
  history(data) {
    askedOlder = early = false;
    hears(data.voice);
    showHistory(data);
    recent = [];
    keepRecent(data);
    uploads.again();                    // The computer knows the messages it already has.
    if (viewing?.again) { viewing.again = false; fetchFile(viewing.file); }
    askForPaper();
  },
  news: showNews,
  got(data) {
    const message = outbox.find(m => m.id === data.id);
    outbox = outbox.filter(m => m !== message);
    keepOutbox();
    message?.files?.forEach(f => { spoken.delete(f.file); forget(`file:${f.file}`); });
    const bubble = bubbleOf(data.id, "user");
    bubble?.classList.remove("waiting");
    if (bubble) delete bubble.dataset.sending;
  },
  missing: data => uploads.again(data.id),
  unheard(data) {
    const message = outbox.find(m => m.id === data.id);
    if (message) uploads.failed(message, "Nullion couldn’t turn this into text.");
  },
  busy: () => { clearTimeout(busy); busy = setTimeout(() => { link?.send({ t: "hello" }); uploads.again(); }, 3000); },
  put: data => uploads.answer(data),
  // Without text, the progress or the beginning of an answer is over.
  status(data) {
    if (newestDraft.has(data.turn)) return;
    if (data.text) showBot(data.turn, data.text, { working: true });
    else {
      list.querySelector(`.draft[data-turn="${CSS.escape(data.turn)}"] > .now`)?.remove();
      goesSoon(list.querySelector(`.working[data-turn="${CSS.escape(data.turn)}"]`));
    }
  },
  draft(data) {
    if (data.text) { newestDraft.set(data.turn, true); showBot(data.turn, data.text, { draft: true }); }
    else if (newestDraft.delete(data.turn)) goesSoon(list.querySelector(`.draft[data-turn="${CSS.escape(data.turn)}"]`));
  },
  decided(data) {
    const card = list.querySelector(`[data-approval="${CSS.escape(data.approval)}"] .card`);
    if (data.retry) card?.querySelectorAll("button").forEach(b => { b.disabled = false; });
    else card?.querySelector(".actions")?.remove();
    card?.append(el("p", { className: "decided", textContent: data.text }));
  },
  file: filePart,
  view: showPaper,
  note: data => note(data.text),
  chats: data => { chats = data.chats; showChats(); },
  search: data => { if (data.words === searched) showFound(data.found); },
  page(data) {
    if (reading && data.chat === reading.chat && (data.after !== null || data.before === reading.asked)) return showPage(data);
    if (data.chat !== chat || data.before !== older) return;
    older = data.more;
    askedOlder = false;
    addAbove(list, data.messages);
  },
  commands(data) { commands = data.commands; },
  alerts(data) {
    alertsChanged($("alerts-notice"), $("alerts"), data.key, subscription => link?.send({ t: "alerts", subscription }), words => { $("fact-alerts").textContent = words; });
  },
  removed() { noAlerts(); link?.close(); unpaired("This phone was removed. Connect it again to use it.", true); },
  pong() {},
};

// ── Short messages and what opens from below ─────────────────────────────────
let noteEnds = 0;
function note(words) {
  $("note").textContent = words;
  $("note").hidden = false;
  clearTimeout(noteEnds);
  noteEnds = setTimeout(() => { $("note").hidden = true; }, 6000);
}
function sheet(...content) {
  $("input").blur();
  $("sheet").firstElementChild.replaceChildren(...content, el("button", { type: "button", className: "wide", textContent: "Cancel", onclick: endSheet }));
  show($("sheet"));
}
// Pages come from the right and what the plus button offers from below. They leave the same way.
function show(node) { voice.hold(); node.classList.remove("leaving"); node.hidden = false; }
function hide(node, after) {
  if (node.hidden || node.classList.contains("leaving")) return;
  node.classList.add("leaving");
  setTimeout(() => {
    if (!node.classList.contains("leaving")) return;        // It was opened again.
    node.hidden = true;
    node.classList.remove("leaving");
    after?.();
  }, 200);
}
function endSheet() { hide($("sheet")); }
swipeAway($("sheet").firstElementChild, false, endSheet);
$("sheet").onclick = event => { if (event.target === $("sheet")) endSheet(); };

// ── A reply to one message ───────────────────────────────────────────────────
let canReply = false, replying = null;         // canReply: the computer is new enough for it.
const quoteWords = quote => el("p", {}, ...inline(quote.text)).textContent || "File";        // Without the signs that format it.
const quoteView = quote => el("button", { type: "button", className: "question", textContent: quoteWords(quote),
  ariaLabel: `Go to the message this replies to: ${quoteWords(quote)}`, onclick: () => goToSaved(quote) });
// Something further back than what is loaded opens as a page to read, at that message.
function goToSaved({ id }) {
  const node = (reading ? oldList : list).querySelector(`[data-id="${id}"]`);
  if (node) goTo(node); else read({ ...(reading?.of || { chat, title: "Earlier in this chat", app: "" }), message: id });
}
function showReply() {
  const stay = atBottom();
  $("reply").hidden = !replying;
  if (replying) {
    $("reply-to").textContent = quoteWords(replying);
    $("reply-to").ariaLabel = `Replying to: ${quoteWords(replying)}`;
  }
  if (stay) toBottom();
}
function replyTo(node) {
  replying = { id: Number(node.dataset.id), role: node.classList.contains("user") ? "user" : "bot", text: wordsOf(node) };
  showReply();
  write(input.value);
}
function stopReply() { if (replying) { replying = null; showReply(); } }
$("reply-to").onclick = () => goToSaved(replying);
$("no-reply").onclick = stopReply;
async function copyWords(node) {
  endSheet();
  const words = [...node.children].filter(part => !part.matches(".question, .reply-here")).map(part => part.innerText).join("\n\n");
  try { await navigator.clipboard.writeText(words.trim()); note("Copied."); } catch { note("This couldn’t be copied."); }
}
function selectWords(node) {                   // A finger that stays on a message opens this menu, so selecting starts here.
  endSheet();
  node.classList.add("selectable");
  getSelection().selectAllChildren(node);
  const elsewhere = event => {
    if (node.contains(event.target)) return;
    document.removeEventListener("touchstart", elsewhere);
    getSelection().removeAllRanges();
    node.classList.remove("selectable");
  };
  document.addEventListener("touchstart", elsewhere, { passive: true });
}
pullMessages(list, node => canReply && node.matches("[data-id]:not(.selectable)"), replyTo, node => sheet(el("div", { className: "tiles" },
  ...[["reply", "Reply", () => { endSheet(); replyTo(node); }], ["copy", "Copy", () => copyWords(node)], ["select", "Select text", () => selectWords(node)]]
    .map(([name, words, onclick]) => el("button", { type: "button", onclick }, icon(name), words)))));
list.addEventListener("contextmenu", event => { if (canReply && matchMedia("(pointer: coarse)").matches && !event.target.closest("a, .selectable")) event.preventDefault(); });

// ── Photos, files and the location ───────────────────────────────────────────
const MAX_FILES = 10, MAX_FILE = 25 * 1024 * 1024;
let added = [], sharedPlace = null;           // What goes with the next message.
function picker(options, wanted) {
  const field = el("input", { type: "file", hidden: true, ...options });
  if (options.capture) field.setAttribute("capture", options.capture);
  field.onchange = () => { const chosen = [...field.files]; field.value = ""; add(chosen, wanted); };
  document.body.append(field);
  return () => { endSheet(); field.click(); };
}
const takePhoto = picker({ accept: "image/*", capture: "environment" }, true);
const choosePhotos = picker({ accept: "image/*", multiple: true }, true);
const chooseFiles = picker({ multiple: true }, false);
async function add(chosen, asPhotos) {
  for (const original of chosen) {
    if (added.length >= MAX_FILES) { note(`A message can have up to ${MAX_FILES} files.`); break; }
    // Photos become ordinary pictures of a sensible size. That also removes where they were taken.
    const blob = asPhotos ? await asJpeg(original).catch(() => original) : original;
    if (!blob.size) { note(`${original.name} is empty.`); continue; }
    if (blob.size > MAX_FILE) { note(`${original.name} is too large. A file can have up to 25 MB.`); continue; }
    const name = blob === original ? original.name || "file" : `${(original.name || "photo").replace(/\.[^.]+$/, "")}.jpg`;
    added.push({ file: crypto.randomUUID(), name, type: blob.type || "application/octet-stream", size: blob.size, blob });
    showAdded();
  }
}
function chip(content, remove, className = "") {
  return el("div", { className: `chip ${className}` }, ...content,
    el("button", { type: "button", ariaLabel: "Remove", onclick: () => { remove(); showAdded(); } }, icon("close")));
}
function showAdded() {
  const stay = atBottom();
  $("chips").replaceChildren(...added.map(file => chip(
    kind(file) === "picture" ? [picture(file.blob, file)] : [icon("file"), el("span", { textContent: file.name })],
    () => { added = added.filter(other => other !== file); }, kind(file) === "picture" ? "picture" : "")),
    ...(sharedPlace ? [chip([icon("place"), el("span", { textContent: sharedPlace.latitude === undefined ? "Finding you…" : "Your location" })], () => { sharedPlace = null; })] : []));
  $("chips").hidden = !$("chips").childElementCount;
  input.placeholder = sharedPlace && !added.length ? "Ask about this place" : "Message Nullion";
  ready();
  if (stay) toBottom();
}
function sharePlace() {
  endSheet();
  if (!navigator.geolocation) return note("This phone can’t share its location here.");
  const mine = sharedPlace = {};
  showAdded();
  navigator.geolocation.getCurrentPosition(found => {
    if (sharedPlace !== mine) return;
    sharedPlace = { latitude: found.coords.latitude, longitude: found.coords.longitude };
    showAdded();
  }, error => {
    if (sharedPlace !== mine) return;
    sharedPlace = null;
    showAdded();
    note(error.code === 1 ? "Nullion isn’t allowed to see your location. You can allow it in the settings of your phone." : "Your location couldn’t be found. Try again in a moment.");
  }, { enableHighAccuracy: true, timeout: 15000, maximumAge: 60000 });
}
$("attach").onclick = () => sheet(el("div", { className: "tiles" }, ...[["camera", "Camera", takePhoto], ["photos", "Photos", choosePhotos],
  ["file", "File", chooseFiles], ["place", "Location", sharePlace], ...(commands.length ? [["commands", "Commands", startCommand]] : [])].map(([name, words, onclick]) => el("button", { type: "button", onclick }, icon(name), words))));

// ── Commands ─────────────────────────────────────────────────────────────────
// The computer sends the ones that this person may use. A tap only writes one into the field. Sending it is a second
// tap, because some of them change or delete something.
let commands = [];
function showCommands() {
  const typed = input.value.toLowerCase(), fits = /^\/[^\n]*$/.test(typed) ? commands.filter(([usage]) => usage.startsWith(typed)) : [];
  const stay = atBottom();
  $("commands").replaceChildren(...fits.map(([usage, words]) => el("button", { type: "button", onclick: () => pickCommand(usage) },
    el("b", { textContent: usage.replace(/\s*[<[].*$/, "") }), el("small", { textContent: words }))));
  $("commands").hidden = !fits.length;
  $("commands").scrollTop = 0;
  if (stay) toBottom();
}
function write(words) {
  input.value = words;
  input.oninput();
  if (document.activeElement === input) return;
  if (matchMedia("(pointer: coarse)").matches) { openingUntil = Date.now() + 700; fit(); }
  input.focus({ preventScroll: true });
}
function pickCommand(usage) {
  const fixed = usage.replace(/\s*[<[].*$/, "");           // What stands in brackets is for the person to write.
  write(fixed === usage ? fixed : `${fixed} `);
  $("commands").hidden = true;
}
function startCommand() {
  endSheet();
  if (input.value.trim() && !input.value.startsWith("/")) return note("Send or clear your message first, then choose a command.");
  write("/");
}

// ── History ──────────────────────────────────────────────────────────────────
let chats = null, shown = "all", searched = "", searchSoon = 0, reading = null;
const nothing = words => el("p", { className: "nothing", textContent: words });
function chatRow({ chat, title, app, at, count, archived }, day = true) {
  return el("button", { type: "button", className: "row", onclick: () => read({ chat, title, app, archived }) }, el("b", { textContent: title || "Chat" }),
    el("small", {}, ...(archived ? [icon("archive")] : []),
      [app, archived && shown === "all" ? "Archived" : "", day ? clock(at) : "", `${count} message${count === 1 ? "" : "s"}`].filter(Boolean).join(" · ")));
}
function showChats() {
  if (searched) return;
  const rows = (chats || []).filter(item => shown === "all" || item.archived), out = [];
  let last = null;
  for (const item of rows) {
    const day = dayOf(item.at);
    if (day !== last) out.push(el("h3", { textContent: dayName(last = day) }));
    out.push(chatRow(item));
  }
  $("chats").replaceChildren(...(out.length ? out : [nothing(!chats ? (link ? "Loading…" : "Your computer isn’t connected right now.")
    : shown === "all" ? "Your earlier chats show up here." : "No archived chats. “New chat” archives the one before.")]));
}
function showFound(found) {
  $("chats").replaceChildren(...(found.length ? found.map(hit => el("button", { type: "button", className: "row", onclick: () => read({ ...hit, archived: chats?.find(c => c.chat === hit.chat)?.archived }) },
    el("b", { textContent: hit.title || "Chat" }), el("span", { textContent: hit.text }),
    el("small", { textContent: `${hit.app} · ${dayName(dayOf(hit.at))}` }))) : [nothing("Nothing found.")]));
}
function openHistory() {
  show($("history"));
  chats = null;
  $("search").value = searched = "";
  showChats();
  link?.send({ t: "chats" });
}
$("search").oninput = () => {
  clearTimeout(searchSoon);
  searchSoon = setTimeout(() => {
    searched = $("search").value.trim().slice(0, 200);
    if (!searched) return showChats();
    $("chats").replaceChildren(nothing(link?.send({ t: "search", words: searched }) ? "Searching…" : "Your computer isn’t connected right now."));
  }, 350);
};
$("search").onkeydown = event => { if (event.key === "Enter") $("search").blur(); };
$("history-tabs").onclick = event => {
  const wanted = event.target.dataset.show;
  if (!wanted) return;
  shown = wanted;
  [...$("history-tabs").children].forEach(tab => tab.setAttribute("aria-pressed", tab.dataset.show === shown));
  $("search").value = searched = "";
  showChats();
};
// One earlier chat, to read. A found message opens where it is, with what followed below it.
function read({ chat, title, app, archived, message }) {
  reading = { chat, of: { chat, title, app, archived }, older: null, newer: null, asked: null };
  $("reader-title").textContent = title || "Chat";
  $("reader-app").textContent = archived ? `${app} · Archived` : app;
  $("delete-chat").hidden = !archived;
  oldList.replaceChildren(nothing("Loading…"));
  show($("reader"));
  if (!link?.send({ t: "page", chat, ...(message ? { after: message - 1 } : {}) })) oldList.replaceChildren(nothing("Your computer isn’t connected right now."));
  reading.busy = true;
}
function showPage(data) {
  const isFirst = !oldList.querySelector(".msg"), newer = data.after !== null;
  reading.busy = false;
  if (isFirst) {
    oldList.replaceChildren(...data.messages.map(m => savedBubble(m, false)));
    if (!data.messages.length) oldList.replaceChildren(nothing("This chat is empty."));
    showQuestions(oldList);
    markDays(oldList);
    reading.older = newer ? data.messages[0]?.id : data.more;
    reading.newer = newer ? data.more : null;
    oldList.scrollTop = newer ? 0 : oldList.scrollHeight;
    if (newer) askForMore();
  } else if (newer) {
    oldList.append(...data.messages.map(m => savedBubble(m, false)));
    showQuestions(oldList);
    markDays(oldList);
    reading.newer = data.more;
  } else {
    addAbove(oldList, data.messages);
    reading.older = data.more;
  }
}
function askForMore() {
  if (!reading || reading.busy) return;
  const { chat, older: before, newer: after } = reading;
  if (before && oldList.scrollTop < 700) { reading.asked = before; reading.busy = Boolean(link?.send({ t: "page", chat, before })); }
  else if (after && oldList.scrollHeight - oldList.scrollTop - oldList.clientHeight < 700) reading.busy = Boolean(link?.send({ t: "page", chat, after }));
}
oldList.addEventListener("scroll", askForMore, { passive: true });
$("delete-chat").onclick = () => sheet(el("p", { textContent: "Delete this chat for good? It is also gone from your computer." }),
  el("button", { type: "button", className: "wide danger", textContent: "Delete chat", onclick: () => {
    endSheet();
    if (!link?.send({ t: "delete", chat: reading.chat })) return note("Your computer isn’t connected right now.");
    closePage("reader");
  } }));
function closePage(name) {
  if (name === "reader") reading = null;
  if (name === "viewer") { viewing?.view?.leave?.(); viewing = null; normalSize(); useLook(); }
  hide($(name), () => {
    if (name === "reader" && !reading) oldList.replaceChildren();
    if (name === "viewer" && !viewing) { $("viewed").replaceChildren(); cleanViewer(); }
  });
}
["history", "reader", "settings"].forEach(name => swipeAway($(name), true, () => closePage(name)));
document.querySelectorAll("[data-close]").forEach(button => { button.onclick = () => closePage(button.dataset.close); });
$("open-history").onclick = () => { $("input").blur(); openHistory(); };
let busy = 0;                           // The computer had too much of this phone at once, so it is sent again.
$("new-chat").onclick = () => {
  if (outbox.length) return note("Your last message is still on its way. Start a new chat after that.");
  if (!link?.send({ t: "new" })) note("Your computer isn’t connected right now.");
};

// ── The height of the screen ─────────────────────────────────────────────────
// A home screen app on an iPhone fills the whole screen but can be told a height without the status bar, which leaves
// a gap at the bottom. The keyboard covers the page instead of making it smaller. If it would cover the field, iOS
// pushes the whole page up, further than it reports. So the field moves up first, then nothing has to be pushed.
let openingUntil = 0, settled = 0, closing = 0;
const keyboardHeight = whole => Number(localStorage.getItem("keyboard")) || Math.round(whole * 0.43);
function layout() {
  const view = window.visualViewport, sideways = matchMedia("(orientation: landscape)").matches;
  const screenHeight = sideways ? Math.min(screen.width, screen.height) : Math.max(screen.width, screen.height);
  const underStatusBar = parseFloat(getComputedStyle($("chat").firstElementChild).paddingTop) > 10;
  const whole = navigator.standalone === true && underStatusBar ? screenHeight : Math.max(innerHeight, view?.height || 0);
  const seen = view?.height || innerHeight, inField = document.activeElement?.matches("input, textarea");
  const open = Boolean(inField && whole - seen > 150), opening = !open && Date.now() < openingUntil;
  return { whole, seen: opening ? whole - keyboardHeight(whole) : seen, open, typing: open || opening, top: view?.offsetTop || 0 };
}
function fit() {
  const stay = atBottom(), root = document.documentElement;
  if (scrollY || visualViewport?.offsetTop) scrollTo(0, 0);
  const { whole, seen, typing, top } = layout();
  if (typing) root.classList.remove("closing");      // Tapped again while it still glides down.
  root.classList.toggle("typing", typing);
  root.classList.toggle("under-clock", navigator.standalone === true && whole === Math.max(screen.width, screen.height));
  root.style.setProperty("--screen", `${whole}px`);
  const height = `${typing ? seen : whole}px`;
  const before = root.style.getPropertyValue("--height");
  if (before && height !== before) roomChanged();
  root.style.setProperty("--height", height);
  root.style.setProperty("--top", `${typing ? top : 0}px`);
  if (stay) toBottom();
  clearTimeout(settled);
  settled = setTimeout(rememberKeyboard, 900);
}
function rememberKeyboard() {
  const { whole, seen, open, top } = layout();
  if (open && !top && matchMedia("(orientation: portrait)").matches) localStorage.setItem("keyboard", Math.round(whole - seen));
}
const fitSoon = () => { fit(); [100, 350, 700].forEach(wait => setTimeout(fit, wait)); };  // The keyboard slides.
window.visualViewport?.addEventListener("resize", fit);
window.visualViewport?.addEventListener("scroll", fit);
["resize", "orientationchange", "pageshow"].forEach(name => addEventListener(name, fitSoon));
// Only a field brings the keyboard. A pressed button gets the focus too, and the chat must not move under the finger then.
const isField = node => node.matches?.("input, textarea");
addEventListener("focusin", event => { if (isField(event.target)) fitSoon(); });
// Not at once: when a tap takes the focus from the field, the page would move away under the finger and the tap would be lost.
addEventListener("focusout", event => {
  if (!isField(event.target)) return;
  const root = document.documentElement;
  root.classList.add("closing");        // The field glides down with the keyboard. When it opens, the field has to be up first.
  [60, 350, 700].forEach(wait => setTimeout(fit, wait));
  clearTimeout(closing);
  closing = setTimeout(() => root.classList.remove("closing"), 400);
});
$("input").addEventListener("blur", () => { openingUntil = 0; });
let touchedAt = null;
$("input").addEventListener("touchstart", event => { touchedAt = event.touches[0].clientY; }, { passive: true });
$("input").addEventListener("touchend", event => {
  if (document.activeElement === $("input") || touchedAt === null || Math.abs(event.changedTouches[0].clientY - touchedAt) > 10) return;
  event.preventDefault();               // The tap would focus the field where it is now, below the keyboard.
  openingUntil = Date.now() + 700;
  fit();
  $("input").focus({ preventScroll: true });
});

// While somebody writes, a tap on a button presses only that button. An iPhone would close the keyboard first.
let press = null;
addEventListener("touchstart", event => {
  const { clientX: x, clientY: y } = event.touches[0], button = event.target.closest?.("button");
  press = button && event.touches.length === 1 && document.activeElement === $("input") ? { button, x, y } : null;
}, { passive: true });
addEventListener("touchcancel", () => { press = null; });
addEventListener("touchend", event => {
  const pressed = press, { clientX: x, clientY: y } = event.changedTouches[0];
  press = null;
  if (!pressed || !event.cancelable || Math.hypot(x - pressed.x, y - pressed.y) > 10) return;
  event.preventDefault();               // So the phone makes no second press of it.
  pressed.button.click();
}, { passive: false });
// The same for a mouse, and for a link: the field keeps the focus, so nothing moves before the press is complete.
addEventListener("mousedown", event => {
  if (document.activeElement === $("input") && event.target.closest?.("button, a")) event.preventDefault();
});

// ── Settings of this phone ───────────────────────────────────────────────────
const SIZES = [["Very small", 12], ["Small", 13.5], ["Normal", 15], ["Large", 17], ["Very large", 19], ["Largest", 22]];
let textSize = SIZES.findIndex(([name]) => name === localStorage.getItem("text-size"));
if (textSize < 0) textSize = 2;
function useSize() {
  const stay = atBottom(), [name, pixels] = SIZES[textSize];
  document.documentElement.style.setProperty("--text-size", `${pixels}px`);
  $("size-name").textContent = name;
  $("smaller").disabled = textSize === 0;
  $("larger").disabled = textSize === SIZES.length - 1;
  if (stay) toBottom();
}
function changeSize(step) {
  textSize = Math.min(Math.max(textSize + step, 0), SIZES.length - 1);
  localStorage.setItem("text-size", SIZES[textSize][0]);
  useSize();
}
$("smaller").onclick = () => changeSize(-1);
$("larger").onclick = () => changeSize(1);
$("open-settings").onclick = () => { $("input").blur(); show($("settings")); };
useSize();
const darkPhone = matchMedia("(prefers-color-scheme: dark)");
function useLook() {
  const wanted = localStorage.getItem("look") || "auto", dark = wanted === "auto" ? darkPhone.matches : wanted === "dark";
  document.documentElement.dataset.theme = dark ? "dark" : "light";
  document.querySelector('meta[name="theme-color"]').content = viewing && looksLike(viewing.file) === "picture" ? "#000000" : darkPhone.matches ? "#161c28" : "#ffffff";
  [...$("looks").children].forEach(button => button.setAttribute("aria-pressed", button.dataset.look === wanted));
}
$("looks").onclick = event => {
  if (!event.target.dataset.look) return;
  localStorage.setItem("look", event.target.dataset.look);
  useLook();
};
darkPhone.addEventListener("change", useLook);
useLook();

// ── Staying connected ────────────────────────────────────────────────────────
const WAITS = " Messages wait here and are sent when it’s back.";
const tomorrow = () => new Date(Math.ceil(Date.now() / 86400000) * 86400000).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
const PROBLEMS = {
  away: `Your computer is offline.${WAITS}`, blocked: `Your computer can’t be reached from here.${WAITS}`, offline: `This phone has no connection.${WAITS}`,
  sealed: "Today’s limit without a direct connection is used up. In the Wi-Fi of your computer it still works.",
  today: () => `Today’s limit for new connections is reached. It works again after ${tomorrow()}.${WAITS}`,
  everyone: () => `Nullion’s shared phone service has reached its limit for today. New connections work again after ${tomorrow()}.${WAITS}` };
const problemText = code => typeof PROBLEMS[code] === "function" ? PROBLEMS[code]() : PROBLEMS[code] || "";
let pausedUntil = 0;                    // After such a limit, asking every few seconds is of no use.
function setState(words, on = Boolean(link), problem = "") {
  $("state").textContent = words;
  $("dot").className = on ? "on" : "";
  $("fact-state").textContent = on && words === "Connected" ? "Connected directly" : words;
  const stay = atBottom();
  $("offline").hidden = !problem;
  $("offline").lastElementChild.textContent = problemText(problem);
  if (stay) toBottom();
}
async function connect() {
  if (connecting || link || !pairing || document.hidden || Date.now() < pausedUntil) return;
  clearTimeout(retry);
  connecting = true;
  if ($("offline").hidden) setState("Connecting…", false);
  const next = new Link(pairing, {
    onMessage: data => handlers[data.t]?.(data),
    onClose: () => {
      if (link !== next) return;
      link = null;
      lostFiles();
      uploads.stop();
      askedOlder = false;
      if (reading) reading.busy = false;
      setState(next.full ? "Not connected" : "Reconnecting…", false, next.full || "");
      if (next.full) failures = 6;
      again();
    },
  });
  try {
    await next.open(stage => stage === "away" && setState("Trying again", false, "away"));
    link = next;
    failures = 0;
    setState("Connected");
    link.send({ t: "hello" });
    next.route().then(route => link === next && setState(route === "direct" || !route ? "Connected" : "Connected through Cloudflare")).catch(() => {});
  } catch (error) {
    next.close();
    if (error.code === "refused") return unpaired("Your computer doesn't know this phone. It may have been removed there.");
    failures += 1;
    const limited = ["today", "everyone"].includes(error.code);
    if (limited) pausedUntil = Date.now() + 5 * 60000;
    setState(limited ? "Not connected" : "Trying again", false, PROBLEMS[error.code] ? error.code : "offline");
    again();
  } finally { connecting = false; }
}
function again() {
  clearTimeout(retry);
  if (!document.hidden) retry = setTimeout(connect, Math.max(Math.min(1000 * 2 ** failures, 20000), pausedUntil - Date.now()) + Math.random() * 500);
}
// An iPhone freezes the app in the background. The channel can then look open although nothing arrives any more.
async function check() {
  if (document.hidden) return;
  failures = 0;
  const current = link;
  if (!current) return connect();
  const asked = Date.now();
  current.send({ t: "ping" });
  setTimeout(() => { if (link === current && !(current.heard >= asked)) current.close(); }, 2500);
}
document.addEventListener("visibilitychange", () => document.hidden ? link?.send({ t: "away" }) : check());
addEventListener("pageshow", check);
addEventListener("online", check);
setInterval(check, 20000);

// ── Pairing ──────────────────────────────────────────────────────────────────
let camera = null;
function stopCamera() {
  camera?.getTracks().forEach(track => track.stop());
  camera = null;
  $("camera").hidden = true;
  $("scan").textContent = "Scan the code";
}
async function scan() {
  if (camera) return stopCamera();
  try { camera = await navigator.mediaDevices.getUserMedia({ video: { facingMode: "environment" } }); }
  catch { $("pair-status").textContent = "The camera isn't available. Paste the code instead."; return; }
  const video = $("camera"), canvas = el("canvas"), draw = canvas.getContext("2d", { willReadFrequently: true });
  video.hidden = false;
  video.srcObject = camera;
  $("scan").textContent = "Stop the camera";
  await video.play();
  const look = () => {
    if (!camera) return;
    if (video.videoWidth) {
      const scale = Math.min(1, 640 / Math.max(video.videoWidth, video.videoHeight));
      canvas.width = video.videoWidth * scale;
      canvas.height = video.videoHeight * scale;
      draw.drawImage(video, 0, 0, canvas.width, canvas.height);
      const found = window.jsQR(draw.getImageData(0, 0, canvas.width, canvas.height).data, canvas.width, canvas.height);
      const code = found && readCode(found.data);
      if (code) { stopCamera(); return usePairing(code); }
    }
    setTimeout(look, 150);
  };
  look();
}
const waitingFiles = () => outbox.flatMap(m => (m.files || []).map(f => f.file));
const OLD_LINK = "This icon still has an old link that was already used or is too old. Ask for a new one, copy it and paste it below. If there is another Nullion icon on this phone, open that one.";
// The icon keeps the address it was made with, so a used link comes back each time the app opens. Its end is enough to know it.
const isOld = code => localStorage.getItem("old-link") === code?.secret.slice(-8);
async function usePairing(code, before = "", ofIcon = false) {
  if (!code) { $("pair-status").textContent = "That is not a pairing code."; return; }
  $("pair-status").textContent = "Pairing…";
  document.querySelectorAll("#pair button").forEach(b => { b.disabled = true; });
  try {
    pairing = await pair(code);
    // What is still here may be another person's.
    await Promise.all([forget("recent"), forget("outbox"), ...waitingFiles().map(file => forget(`file:${file}`))]);
    const unsent = outbox.length;
    outbox = [];
    spoken.clear();
    history.replaceState(null, "", "/");
    openChat();
    if (unsent) note(unsent === 1 ? "1 unsent message was removed." : `${unsent} unsent messages were removed.`);
  } catch (error) {
    $("pair-status").textContent = ["today", "everyone"].includes(error.code) ? problemText(error.code).replace(WAITS, "") : error.code === "away" ? "Your computer doesn't answer. Is Nullion running there?"
      : error.code === "refused" ? before ? before : ofIcon ? OLD_LINK : standalone ? "This link or code was already used, or is too old. If there is another Nullion icon on this phone, open that one. Otherwise ask for a new link, or make a new code on your computer."
        : "This code was already used or is too old. Make a new one on your computer." : "That didn't work. Check your internet connection and try again.";
    if (error.code === "refused") { localStorage.setItem("old-link", code.secret.slice(-8)); $("code").value = ""; }
  } finally { unfinished = null; document.querySelectorAll("#pair button").forEach(b => { b.disabled = false; }); }
}
// Only the Mac itself, over the direct channel, may make this phone forget its key. A refusal that came
// through the meeting server could be anyone's.
async function unpaired(words, really = false) {
  pairing = null;
  recent = [];
  copied = false;
  await forget("recent").catch(() => {});
  if (really) {
    const waiting = waitingFiles();
    outbox = [];
    spoken.clear();
    await Promise.all([forget("pairing"), forget("outbox"), ...waiting.map(file => forget(`file:${file}`))]);
  }
  if (!readCode(location.hash)) history.replaceState(null, "", "/");
  list.replaceChildren();
  fetched.clear();
  chats = chat = older = null;
  ["history", "reader", "settings", "viewer"].forEach(closePage);
  askToPair(words, !really);
}
function askToPair(words = "", mayTry = true) {
  $("chat").hidden = true;
  $("pair").hidden = false;
  const given = readCode(location.hash) || readCode(unfinished?.code), old = standalone && given && isOld(given), code = old ? null : given;
  // The home screen app keeps its own data, so pairing in Safari would not help it.
  const install = !standalone && (isIPad || /iPhone/.test(navigator.userAgent));
  $("install-steps").hidden = !install;
  if (!code) $("install-open").textContent = "Open Nullion from your home screen and scan the code on your computer.";
  $("scan").hidden = $("paste-row").hidden = $("use-code").hidden = install;
  $("copy").hidden = !(install && code);
  $("pair-text").textContent = install ? "Four short steps and you’re in." : "Open Settings > Connections > Phone on your computer and scan the code.";
  $("pair-status").textContent = words || (old ? OLD_LINK : "");
  $("code").value = code ? `${code.room}.${code.mac}.${code.secret}` : "";          // If it doesn't work at once, "Connect" tries it again.
  if (code && standalone && mayTry) usePairing(code, words, true);    // A link made after an earlier connection ended.
}
function openChat() {
  $("pair").hidden = true;
  $("chat").hidden = false;
  fitSoon();
  showRecent();
  connect();
}
$("scan").onclick = scan;
$("use-code").onclick = () => usePairing(readCode($("code").value));
$("copy").onclick = async () => {
  await navigator.clipboard.writeText(location.hash.slice(1));
  $("pair-status").textContent = "Copied. If the home screen app asks for a code, paste it there.";
};
const input = $("input");
// The button on the right sends what is there. While nothing is, it records a voice message, if Nullion can hear one.
let hearing = false;
function hears(can) { hearing = Boolean(can) && canRecord(); ready(); }
const speaks = () => hearing && !voice.state && !input.value.trim() && !added.length && !sharedPlace;
const ready = () => {
  const mic = speaks();
  $("send").disabled = voice.state ? voice.state === "asking" : !mic && (!input.value.trim() && !added.length || Boolean(sharedPlace && sharedPlace.latitude === undefined));
  $("send").classList.toggle("mic", mic);
  $("send").ariaLabel = mic ? "Record a voice message" : "Send";
  $("send").querySelector("use").setAttribute("href", mic ? "#i-mic" : "#i-send");
};
const voice = new Recorder(() => {
  const on = Boolean(voice.state);
  $("recording").hidden = $("unrecord").hidden = !on;
  $("attach").hidden = input.hidden = on;
  $("recording").classList.toggle("held", voice.state !== "on");
  $("recorded").textContent = voice.state === "asking" ? "" : minutes(voice.seconds);
  const words = voice.state === "asking" ? "Waiting for the microphone…" : voice.state === "held" ? "Not sent yet" : "Recording";
  if ($("recording-state").textContent !== words) $("recording-state").textContent = words;
  ready();
});
async function record() {
  try { await voice.start(); } catch (error) {
    note(error.name === "NotFoundError" ? "No microphone was found." : error.name === "NotAllowedError"
      ? "Nullion may not use the microphone. You can allow it in the settings of this phone." : "The microphone can’t be used right now.");
  }
}
async function sendVoice() {
  const recorded = await voice.finish();
  if (!recorded) return note("Nothing was recorded.");
  const { blob, seconds } = recorded, file = crypto.randomUUID();
  spoken.set(file, await blob.arrayBuffer());
  const message = { id: `phone:${crypto.randomUUID()}`, text: "", at: Date.now(), voice: true, seconds, ...(replying ? { reply: replying.id, quote: replying } : {}),
    files: [{ file, name: `voice.${{ "audio/mp4": "m4a", "audio/ogg": "ogg" }[blob.type] || "webm"}`, type: blob.type || "audio/webm", size: blob.size }] };
  stopReply();
  outbox.push(message);
  showUser(message.id, waitingView(message), true);
  link ? uploads.flush() : connect();
}
$("unrecord").onclick = () => voice.cancel();
document.addEventListener("visibilitychange", () => { if (document.hidden) voice.hold(); });
addEventListener("pagehide", () => voice.hold());
input.oninput = () => {
  input.style.height = "auto";
  input.style.height = `${input.scrollHeight}px`;
  ready();
  showCommands();
};
input.onpaste = event => {
  const files = [...(event.clipboardData?.files || [])];
  if (files.length) { event.preventDefault(); add(files, files.every(file => file.type.startsWith("image/"))); }
};
$("composer").onsubmit = event => {
  event.preventDefault();
  if ($("send").disabled) return;
  if (voice.state) return sendVoice();
  if (speaks()) return record();
  say(input.value, added, sharedPlace, replying);
  stopReply();
  input.value = "";
  added = [];
  sharedPlace = null;
  showAdded();
  input.oninput();
};
input.onkeydown = event => {
  if (event.key === "Escape") { if ($("commands").hidden) stopReply(); $("commands").hidden = true; }
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing && matchMedia("(pointer: fine)").matches) {
    event.preventDefault();
    $("composer").requestSubmit();
  }
};
pairing = await load("pairing");
let unfinished = await load("trying");         // Pairing was interrupted.
const kept = await load("outbox");         // An earlier version kept only the list.
outbox = Array.isArray(kept) ? kept : kept && (!pairing || kept.of === pairing.publicKey) ? kept.messages : [];
navigator.storage?.persist?.();
pairing ? openChat() : askToPair();
// Another link opened in the same Safari tab changes only the end of the address. An icon made then has to get the new one.
addEventListener("hashchange", () => { if (!pairing && readCode(location.hash)) location.reload(); });
