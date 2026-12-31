// The meeting server. A phone and a computer meet in a room, pass each other sealed envelopes, then connect directly.
// If no direct way exists, their sealed messages go through here, up to a daily limit. It cannot open any of them.
// It keeps no address and no message, only how much each room and everybody together used today.
import { DurableObject } from "cloudflare:workers";

const MAX_PHONES = 8;
const MAX_CHARS = 64 * 1024;       // One envelope with a connection offer has about 5 KB.
const MAX_ENVELOPES = 20;          // Per phone connection. A normal one needs one or two.
const DAILY_MB = 50;               // Sealed messages per room, for phones without a direct way.
const DAILY_MESSAGES = 30000;      // Every message of a room, from both sides. An open app without a direct way needs 9000.
const OTHER_CHARS = 20 * 1024 * 1024;       // Everything of a day that isn't a sealed message, so mostly envelopes.
const STRANGER_MESSAGES = 3, STRANGER_CHARS = 32 * 1024;       // For a connection the computer hasn't accepted.
const STRANGERS = 3000;            // Such connections per room and day. They never use what belongs to the room.
// What the shared server may use in a day, in requests as Cloudflare counts them: 20 messages are one. The free plan
// has 100,000, and as many saved rows. A new connection is three requests and saves up to ten rows, so it counts as four.
// Attempts that are turned away are requests to Cloudflare as well. This limit can't prevent or count those.
const DAILY_TOTAL = 40000;
const NETWORK_SHARES = [0.05, 0.2];        // No single network can use it up for everybody. The second is for a whole /48.
const FREE_MESSAGES = 20, PAID_MESSAGES = 100;      // After a few messages a connection pays for many ahead, so nobody pays late.
const SAVE_MESSAGES = 500, SAVE_CHARS = 1024 * 1024;
const ACCEPT_SECONDS = 25;         // The app itself gives up after 20.

const isEnvelope = message => typeof message?.envelope === "object" && message.envelope !== null;
const hex = bytes => Array.from(new Uint8Array(bytes), b => b.toString(16).padStart(2, "0")).join("");
const today = () => new Date().toISOString().slice(0, 10);
const untilTomorrow = () => Math.ceil((Date.parse(today()) + 86400000 - Date.now()) / 1000);
const nothing = day => ({ day, messages: 0, chars: 0, sealed: 0 });
const add = (used, more) => { if (more?.day === used.day) for (const part of ["messages", "chars", "sealed"]) used[part] += more[part]; };
const refuse = (status, text, headers) => new Response(text, { status, headers });
// A page can't read why a WebSocket was refused, so it is opened, told and closed. A computer reads the status.
function usedUp(isMac, why) {
  if (isMac) return refuse(429, "Used up for today", { "Retry-After": String(untilTomorrow()) });
  const [client, server] = Object.values(new WebSocketPair());
  server.accept();
  server.send(JSON.stringify({ full: why }));
  server.close(4008, "Used up for today");
  return new Response(null, { status: 101, webSocket: client });
}
// Who needn't be asked about again today. Only this running copy of the server knows it.
let over = { day: "", everyone: false, networks: new Set() };

// One connection usually has a whole block of IPv6 addresses, so its first half counts. A provider or a company can
// have many of these blocks, so the larger one around it is the second.
function networks(address) {
  if (!address.includes(":") || address.includes(".")) return [address];
  const [start, end] = address.split("::").map(part => part ? part.split(":") : []);
  const all = end ? [...start, ...Array(Math.max(8 - start.length - end.length, 0)).fill("0"), ...end] : start;
  const parts = all.slice(0, 4).map(part => parseInt(part, 16).toString(16));
  return [parts.join(":"), `${parts.slice(0, 3).join(":")}::/48`];
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/meet/version") return new Response(env.VERSION || "", { headers: { "Cache-Control": "no-store" } });
    const room = url.pathname.match(/^\/meet\/([0-9a-f]{64})$/)?.[1];
    if (!room) return url.pathname.startsWith("/meet") ? refuse(404, "Not found") : env.ASSETS.fetch(request);
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") return refuse(426, "Expected a WebSocket");
    const allowed = String(env.ALLOWED_ROOMS || "").split(",").map(r => r.trim()).filter(Boolean);
    if (allowed.length && !allowed.includes(room)) return refuse(403, "Unknown room");
    const origin = request.headers.get("Origin");
    if (origin && origin !== url.origin) return refuse(403, "Wrong origin");
    // One address may knock this often per minute. Only the counter of this moment knows it, nothing is kept.
    if (env.KNOCKS && !(await env.KNOCKS.limit({ key: networks(request.headers.get("CF-Connecting-IP") || "")[0] })).success) {
      return refuse(429, "Too many attempts", { "Retry-After": "60" });
    }

    // A room is named after the hash of its computer's token, so only that computer can answer in it.
    const token = request.headers.get("Authorization")?.match(/^Bearer (.{32,200})$/)?.[1];
    if (token && hex(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(token))) !== room) return refuse(403, "Wrong token");
    let tag = "";
    if (env.TOTAL) {
      const from = networks(request.headers.get("CF-Connecting-IP") || "");
      if (over.day !== today()) over = { day: today(), everyone: false, networks: new Set() };
      if (!over.everyone && !over.networks.has(from[0])) {
        const answer = await env.TOTAL.getByName("all").enter(from, token ? 3 : 4);
        if (answer.full === "everyone") over.everyone = true;
        else if (answer.full && over.networks.size < 10000) over.networks.add(from[0]);
        tag = answer.tag;
      }
      if (!tag) return usedUp(Boolean(token), over.everyone ? "everyone" : "today");
    }
    return env.ROOM.getByName(room).fetch(new Request(`https://room/${token ? "mac" : "phone"}`, { headers: { Upgrade: "websocket", Tag: tag } }));
  },
};

// Counts what everybody together uses, and how much of it each network. Both are saved, or a pause would start them anew.
// A network is saved under a name that only today's key can make. The key and all names are deleted with the first
// connection of the next day.
export class Total extends DurableObject {
  // `from` has the networks an address is in, the smallest first. The answer has the tag under which a room reports.
  async enter(from, requests) {
    const state = await this.today(), names = await Promise.all(from.map(one => this.name(state, one)));
    await this.load(state, names);
    if (state.requests >= this.limit()) return { full: "everyone" };
    if (this.isOver(state, names)) return { full: "network" };
    await this.add(state, names, requests);
    return { tag: [state.day, ...names].join(" ") };
  }

  // What rooms pay ahead for the messages of a connection, as [[tag, requests]]. Says which of these may not go on today.
  async report(parts) {
    const state = await this.today(), stopped = [];
    for (const [tag, requests] of parts) {
      const [day, ...names] = tag.split(" ");
      if (day !== state.day) continue;
      await this.load(state, names);
      await this.add(state, names, requests);
      if (state.requests >= this.limit() || this.isOver(state, names)) stopped.push(tag);
    }
    return stopped;
  }

  async today() {
    const day = today();
    if (this.state?.day === day) return this.state;
    const saved = await this.ctx.storage.get("state");
    if (this.state?.day === day) return this.state;
    this.state = saved?.day === day ? saved : { day, requests: 0, key: hex(crypto.getRandomValues(new Uint8Array(32)).buffer) };
    this.counts = new Map();
    if (this.state !== saved) {
      const gone = this.ctx.storage.deleteAll();
      await Promise.all([gone, this.ctx.storage.put("state", this.state)]);
    }
    return this.state;
  }

  async name(state, network) {
    const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(state.key), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
    return `n${hex(await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(network))).slice(0, 32)}`;
  }

  async load(state, names) {
    for (const name of names) {
      if (state !== this.state || this.counts.has(name)) continue;
      const saved = (await this.ctx.storage.get(name)) || 0;
      if (state === this.state && !this.counts.has(name)) this.counts.set(name, saved);
    }
  }

  async add(state, names, requests) {
    if (state !== this.state) return;           // Midnight came in between.
    state.requests += requests;
    for (const name of names) this.counts.set(name, (this.counts.get(name) || 0) + requests);
    await this.ctx.storage.put({ state, ...Object.fromEntries(names.map(name => [name, this.counts.get(name)])) });
  }

  limit() { return this.env.DAILY_TOTAL ? Number(this.env.DAILY_TOTAL) || 0 : DAILY_TOTAL; }
  isOver(state, names) {
    return state === this.state && names.some((name, i) => (this.counts.get(name) || 0) >= this.limit() * NETWORK_SHARES[i]);
  }
}

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
  }

  async fetch(request) {
    const isMac = new URL(request.url).pathname === "/mac";
    if (isMac && this.env.NO_NEW_ROOMS && !(await this.ctx.storage.get("known"))) return refuse(503, "No new computers at the moment");
    if (this.isOver(await this.usedToday())) return usedUp(isMac, "today");
    if (!isMac && (await this.strangersToday()).count >= (Number(this.env.STRANGERS) || STRANGERS)) return usedUp(false, "today");
    if (!isMac && !this.mac() && this.phones().length >= 2) return refuse(429, "Nobody is here");
    if (!isMac && this.phones().length >= MAX_PHONES) {
      // Somebody whom the computer hasn't accepted can't keep the others out.
      const oldest = this.phones().filter(ws => !this.info(ws).ok).sort((a, b) => this.info(a).at - this.info(b).at)[0];
      if (!oldest) return refuse(429, "Room is full");
      oldest.close(4001, "Not accepted");
    }
    // A computer that is here since yesterday comes anew with today's tag. The phone then hears that it is back.
    if (!isMac && this.mac() && this.isOld(this.info(this.mac()))) this.mac().close(4009, "A new day");
    const [client, server] = Object.values(new WebSocketPair()), tag = request.headers.get("Tag") || "";
    if (isMac) {
      if (!(await this.ctx.storage.get("known"))) await this.ctx.storage.put("known", true);
      for (const old of this.ctx.getWebSockets("mac")) old.close(4000, "Replaced by a newer connection");
      this.ctx.acceptWebSocket(server, ["mac"]);
      server.serializeAttachment({ mac: true, tag });
      for (const phone of this.phones()) this.send(phone, { mac: true });
    } else {
      const id = crypto.randomUUID();
      this.ctx.acceptWebSocket(server, ["phone", id]);
      server.serializeAttachment({ id, tag, count: 0, chars: 0, at: Date.now(), ok: false });
      await this.countStranger(1);
      if (!(await this.ctx.storage.getAlarm())) await this.ctx.storage.setAlarm(Date.now() + ACCEPT_SECONDS * 1000);
      this.send(server, { mac: this.mac() !== undefined });
    }
    return new Response(null, { status: 101, webSocket: client });
  }

  phones() {
    return this.ctx.getWebSockets("phone").filter(ws => ws.readyState === WebSocket.OPEN);
  }

  mac() {
    return this.ctx.getWebSockets("mac").find(ws => ws.readyState === WebSocket.OPEN);
  }

  send(ws, message) {
    try { ws.send(JSON.stringify(message)); } catch { /* It closed in the meantime. */ }
  }

  async webSocketMessage(ws, raw) {
    const from = this.info(ws), chars = raw.length ?? raw.byteLength;
    let message = null;
    if (typeof raw === "string" && chars <= MAX_CHARS) try { message = JSON.parse(raw); } catch { /* It stays null. */ }
    if (!from.mac && !from.ok) return this.fromStranger(ws, from, message, chars);
    if (this.isOld(from)) return ws.close(4009, "A new day");
    if (await this.isStopped(from.tag)) {
      if (!from.mac) this.send(ws, { full: "today" });
      return ws.close(4008, "Used up for today");
    }
    if ((typeof message?.sealed === "string") === isEnvelope(message)) {       // Neither of them, or both.
      await this.count(ws, chars);
      return ws.close(1008, "Not understood");
    }
    const other = from.mac ? (typeof message?.to === "string" ? this.phones().find(phone => this.info(phone).id === message.to) : undefined) : this.mac();
    // The room's own messages are counted, whatever they are. Only the first answer to a stranger isn't.
    const stranger = from.mac && isEnvelope(message) && other && !this.info(other).ok ? this.info(other) : null;
    if (stranger && !stranger.answered) {
      stranger.answered = true;
      other.serializeAttachment(stranger);
    } else if (!(await this.count(ws, chars))) return ws.close(4008, "Used up for today");
    if (typeof message.sealed === "string") {          // One sealed message of a phone without a direct way.
      this.used.sealed += raw.length;
      from.unsaved.sealed += raw.length;
      if (this.used.sealed > this.dailyChars()) {
        if (from.mac) this.send(ws, { full: message.to });
        const phone = from.mac ? other : ws;
        if (!phone) return;
        this.send(phone, { full: "sealed" });
        return phone.close(4008, "Used up for today");
      }
      if (other) this.send(other, from.mac ? { sealed: message.sealed } : { from: from.id, sealed: message.sealed });
      return;
    }
    if (from.mac) {
      if (!other) return;
      this.send(other, { envelope: message.envelope });
      if (message.envelope.refused) return other.close(4001, "Not accepted");
      if (this.info(other).ok) return;
      this.info(other).ok = true;
      other.serializeAttachment(this.info(other));
      return this.countStranger(-1);
    }
    from.count += 1;
    if (from.count > MAX_ENVELOPES) return ws.close(1008, "Too many messages");
    ws.serializeAttachment(from);
    this.toMac(ws, from, message);
  }

  // Before the computer accepts it, a connection may only ask, and little. None of it counts for the room.
  fromStranger(ws, from, message, chars) {
    from.count += 1;
    from.chars += chars;
    if (!isEnvelope(message) || from.count > STRANGER_MESSAGES || from.chars > STRANGER_CHARS) return ws.close(1008, "Not accepted");
    ws.serializeAttachment(from);
    this.toMac(ws, from, message);
  }

  toMac(ws, from, message) {
    const other = this.mac();
    if (other) this.send(other, { from: from.id, envelope: message.envelope });
    else this.send(ws, { mac: false });
  }

  async webSocketClose(ws) {
    const from = this.info(ws), mac = this.mac();
    await this.usedToday(ws);
    if (from?.unsaved?.messages) await this.save(ws);
    this.infos.delete(ws);
    if (from?.id && mac) this.send(mac, { gone: from.id });
  }

  async webSocketError(ws) { await this.webSocketClose(ws); }

  // Phones that the computer did not accept in time give their place to others.
  async alarm() {
    const waiting = this.phones().filter(ws => !this.info(ws).ok);
    for (const ws of waiting) if (Date.now() - this.info(ws).at >= ACCEPT_SECONDS * 1000) ws.close(4001, "Not accepted");
    if (waiting.some(ws => ws.readyState === WebSocket.OPEN)) await this.ctx.storage.setAlarm(Date.now() + 5000);
  }

  // What this connection is and what it used. A sleeping room forgets its memory, but not this.
  info(ws) {
    this.infos ??= new Map();
    if (!this.infos.has(ws)) this.infos.set(ws, ws.deserializeAttachment());
    return this.infos.get(ws);
  }

  // ── What a room may use in a day ───────────────────────────────────────────
  async usedToday(also) {
    const day = today();
    if (!this.used) {
      this.used = (await this.ctx.storage.get("used")) || nothing(day);
      for (const ws of new Set([...this.ctx.getWebSockets(), ...(also ? [also] : [])])) add(this.used, this.info(ws)?.unsaved);
    }
    if (this.used.day !== day) this.used = nothing(day);
    return this.used;
  }

  async strangersToday() {
    const day = today();
    this.strangers ??= (await this.ctx.storage.get("strangers")) || { day, count: 0 };
    if (this.strangers.day !== day) this.strangers = { day, count: 0 };
    return this.strangers;
  }

  async countStranger(more) {
    const strangers = await this.strangersToday();
    strangers.count = Math.max(strangers.count + more, 0);
    await this.ctx.storage.put("strangers", strangers);
  }

  async count(ws, chars) {
    const used = await this.usedToday(ws), info = this.info(ws), one = { day: used.day, messages: 1, chars, sealed: 0 };
    if (info.unsaved?.day !== used.day) info.unsaved = nothing(used.day);
    add(used, one);
    add(info.unsaved, one);
    info.sent = (info.sent || 0) + 1;
    // Not waited for, so that the messages of this room stay in order.
    if (this.env.TOTAL && info.sent >= FREE_MESSAGES && (info.sent - FREE_MESSAGES) % PAID_MESSAGES === 0) {
      this.ctx.waitUntil(this.report([[info.tag, 1 + PAID_MESSAGES / 20]]));
    }
    if (info.unsaved.messages >= SAVE_MESSAGES || info.unsaved.chars >= SAVE_CHARS) await this.save(ws);
    else ws.serializeAttachment(info);
    return !this.isOver(used);
  }

  async save(also) {
    await this.ctx.storage.put("used", { ...this.used });
    for (const ws of new Set([...this.ctx.getWebSockets(), also])) {
      const info = this.info(ws);
      if (!info) continue;
      info.unsaved = nothing(this.used.day);
      try { ws.serializeAttachment(info); } catch { /* It is closed. */ }
    }
  }

  async report(parts) {
    const all = [...(this.unreported || []), ...parts];
    this.unreported = [];
    try {
      const tags = await this.env.TOTAL.getByName("all").report(all);
      if (!tags.length) return;
      const known = await this.stoppedTags();
      this.stopped = [...new Set([...known, ...tags])].filter(tag => !this.isOld({ tag }));
      await this.ctx.storage.put("stopped", this.stopped);
    } catch { this.unreported.push(...all); }        // It goes with the next one.
  }

  // Connections whose network, or everybody, used up the total. Also kept while the room sleeps.
  async stoppedTags() { return this.stopped ??= (await this.ctx.storage.get("stopped")) || []; }
  async isStopped(tag) { return Boolean(tag) && (await this.stoppedTags()).includes(tag); }
  // A tag holds for one day. On a person's own server there are none.
  isOld({ tag }) { return Boolean(tag) && !tag.startsWith(today()); }

  dailyChars() { return (Number(this.env.DAILY_MB) || DAILY_MB) * 1024 * 1024; }
  isOver(used) { return used.messages > DAILY_MESSAGES || used.chars > this.dailyChars() + OTHER_CHARS; }
}
