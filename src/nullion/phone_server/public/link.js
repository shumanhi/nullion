// The connection to the Mac: keys, sealed envelopes for the meeting server, and the direct channel.
const text = new TextEncoder();
const b64 = bytes => btoa(String.fromCharCode(...new Uint8Array(bytes))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
const unb64 = value => Uint8Array.from(atob(value.replace(/-/g, "+").replace(/_/g, "/")), c => c.charCodeAt(0));
const PIECE = 12000;                 // Characters per piece. A piece stays far below what a channel takes at once.
const STUN = [{ urls: ["stun:stun.cloudflare.com:3478"] }];   // Tells each side its own address, nothing else.
const CURVE = { name: "ECDH", namedCurve: "P-256" };

// ── What this phone keeps ────────────────────────────────────────────────────
function database() {
  return new Promise((resolve, reject) => {
    const open = indexedDB.open("nullion-phone", 1);
    open.onupgradeneeded = () => open.result.createObjectStore("kept");
    open.onsuccess = () => resolve(open.result);
    open.onerror = () => reject(open.error);
  });
}
async function kept(mode, action) {
  const db = await database();
  try {
    return await new Promise((resolve, reject) => {
      const change = db.transaction("kept", mode);
      const request = action(change.objectStore("kept"));
      change.oncomplete = () => resolve(request.result);
      change.onerror = change.onabort = () => reject(change.error);
    });
  } finally { db.close(); }
}
export const load = name => kept("readonly", store => store.get(name));
export const save = (name, value) => kept("readwrite", store => store.put(value, name));
export const forget = name => kept("readwrite", store => store.delete(name));

// ── Envelopes ────────────────────────────────────────────────────────────────
// Only the paired phone and Mac can make this key, so an envelope that opens also proves who sealed it.
async function envelopeKey(own, macKey, purpose, secret = new Uint8Array()) {
  const theirs = await crypto.subtle.importKey("raw", unb64(macKey), CURVE, false, []);
  const shared = await crypto.subtle.deriveBits({ name: "ECDH", public: theirs }, own, 256);
  const base = await crypto.subtle.importKey("raw", shared, "HKDF", false, ["deriveKey"]);
  return crypto.subtle.deriveKey({ name: "HKDF", hash: "SHA-256", salt: secret, info: text.encode(`nullion-phone/1 ${purpose}`) },
    base, { name: "AES-GCM", length: 256 }, false, ["encrypt", "decrypt"]);
}
async function seal(key, message, direction = "phone>mac") {
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const sealed = await crypto.subtle.encrypt({ name: "AES-GCM", iv, additionalData: text.encode(direction) }, key, text.encode(JSON.stringify(message)));
  return b64(new Uint8Array([...iv, ...new Uint8Array(sealed)]));
}
async function unseal(key, value, direction = "mac>phone") {
  const bytes = unb64(value);
  const plain = await crypto.subtle.decrypt({ name: "AES-GCM", iv: bytes.slice(0, 12), additionalData: text.encode(direction) }, key, bytes.slice(12));
  return JSON.parse(new TextDecoder().decode(plain));
}

export class LinkError extends Error {
  constructor(code, message) { super(message); this.code = code; }
}

// Asks the Mac one thing through the meeting server. `make` returns {kind, key, body}.
// With `keep` the socket stays open and is returned too, for sealed messages.
function ask(room, publicKey, make, onStage = () => {}, keep = false) {
  return new Promise((resolve, reject) => {
    const socket = new WebSocket(`${location.origin.replace(/^http/, "ws")}/meet/${room}`);
    let sent = null, done = false;
    const end = (error, value) => {
      if (done) return;
      done = true;
      clearTimeout(limit);
      if (error || !keep) socket.close();
      error ? reject(error) : resolve(keep ? { answer: value, socket } : value);
    };
    const limit = setTimeout(() => end(new LinkError("away", "Your computer doesn't answer.")), 20000);
    let making = false;
    socket.onmessage = async event => {
      try {
        const data = JSON.parse(event.data);
        if (data.full) return end(new LinkError(data.full, "Used up for today."));
        if (data.mac === false) onStage("away");
        if (data.mac === true && !making) {
          making = true;
          onStage("found");
          sent = await make();
          socket.send(JSON.stringify({ envelope: { kind: sent.kind, phone: publicKey, sealed: await seal(sent.key, sent.body) } }));
        }
        if (data.envelope && sent) {
          if (data.envelope.refused) return end(new LinkError("refused", "This phone is not paired."));
          let answer;
          try { answer = await unseal(sent.key, data.envelope.sealed); } catch { return; }  // Not from the Mac.
          if (answer.id === sent.body.id) end(null, answer);
        }
      } catch (error) { end(error); }
    };
    socket.onerror = socket.onclose = () => end(new LinkError("offline", "No connection."));
  });
}

// ── Pairing ──────────────────────────────────────────────────────────────────
export function readCode(value) {
  const match = String(value || "").trim().match(/([0-9a-f]{64})\.([\w-]{80,100})\.([\w-]{20,60})$/);
  return match && { room: match[1], mac: match[2], secret: match[3] };
}
// An iPad says that it is a Mac, but no Mac has a touch screen.
export const isIPad = /iPad/.test(navigator.userAgent) || (/Macintosh/.test(navigator.userAgent) && navigator.maxTouchPoints > 1);
// Whether the computer knows this phone. It answers nobody else.
async function isKnown({ room, mac, privateKey, publicKey }) {
  const key = await envelopeKey(privateKey, mac, "signal");
  const own = await crypto.subtle.generateKey(CURVE, false, ["deriveBits"]);
  const ownKey = b64(await crypto.subtle.exportKey("raw", own.publicKey));
  try { await ask(room, publicKey, async () => ({ kind: "session", key, body: { id: crypto.randomUUID(), key: ownKey } })); return true; }
  catch (error) { if (error.code === "refused") return false; throw error; }
}
export async function pair(code) {
  // A code works for one phone. The keys are kept with it until the computer has confirmed them, so if its answer gets
  // lost or the app closes, the next try is still the same phone and doesn't find its own code used up.
  const written = `${code.room}.${code.mac}.${code.secret}`;
  let trying = await load("trying");
  const again = trying?.code === written;
  if (!again) {
    // The private key can be used by this app but not read, not even by the app itself.
    const keys = await crypto.subtle.generateKey(CURVE, false, ["deriveBits"]);
    trying = { code: written, privateKey: keys.privateKey, publicKey: b64(await crypto.subtle.exportKey("raw", keys.publicKey)) };
    await save("trying", trying);
  }
  const { privateKey, publicKey } = trying, pairing = { room: code.room, mac: code.mac, privateKey, publicKey };
  const key = await envelopeKey(privateKey, code.mac, "pair", unb64(code.secret));
  const name = isIPad ? "iPad" : /iPhone/.test(navigator.userAgent) ? "iPhone" : /Android/.test(navigator.userAgent) ? "Android phone" : "Browser";
  try {
    const answer = await ask(code.room, publicKey, async () => ({ kind: "pair", key, body: { id: crypto.randomUUID(), name } }));
    if (!answer.paired) throw new LinkError("refused", "The code was not accepted.");
  } catch (error) {
    if (error.code !== "refused") throw error;
    if (!again || !await isKnown(pairing)) { await forget("trying"); throw error; }
  }
  await save("pairing", pairing);
  await forget("trying");
  return pairing;
}

// ── The direct channel ───────────────────────────────────────────────────────
function gathered(peer) {
  if (peer.iceGatheringState === "complete") return Promise.resolve();
  return new Promise(resolve => {
    setTimeout(resolve, 3000);  // One unreachable address must not hold up the others.
    peer.addEventListener("icegatheringstatechange", () => peer.iceGatheringState === "complete" && resolve());
  });
}

export class Link {
  constructor(pairing, { onMessage, onClose }) {
    Object.assign(this, { pairing, onMessage, onClose, parts: [], closed: false });
  }

  // Directly if there is a way. Otherwise the messages go sealed through the meeting server.
  async open(onStage) {
    if (Date.now() < Link.sealedUntil) return this.openSealed(onStage);
    try { await this.openDirect(onStage); }
    catch (error) {
      if (error.code !== "blocked") throw error;
      this.peer?.close();
      this.peer = this.channel = null;
      await this.openSealed(onStage);
      Link.sealedUntil = Date.now() + 5 * 60000;    // Then a direct way is tried again.
    }
  }

  async openSealed(onStage) {
    const { room, mac, privateKey, publicKey } = this.pairing;
    const key = await envelopeKey(privateKey, mac, "signal");
    const own = await crypto.subtle.generateKey(CURVE, false, ["deriveBits"]);
    const ownKey = b64(await crypto.subtle.exportKey("raw", own.publicKey));
    const { answer, socket } = await ask(room, publicKey, async () => ({ kind: "session", key, body: { id: crypto.randomUUID(), key: ownKey } }), onStage, true);
    this.session = await envelopeKey(own.privateKey, answer.key, `session ${ownKey}.${answer.key}`);
    this.socket = socket;
    this.sent = this.got = 0;
    this.sending = this.reading = Promise.resolve();
    socket.onclose = socket.onerror = () => this.close();
    socket.onmessage = event => { this.reading = this.reading.then(() => this.fromServer(JSON.parse(event.data))).catch(() => this.close()); };
    if (socket.readyState !== WebSocket.OPEN) throw new LinkError("offline", "The connection closed.");
  }

  async fromServer(data) {
    if (data.full) {
      this.full = data.full;
      Link.sealedUntil = 0;             // Maybe there is a direct way by now.
      return this.close();
    }
    if (typeof data.mac === "boolean") return this.close();    // The computer connected anew and forgot this session.
    if (data.sealed) this.receive((await unseal(this.session, data.sealed, `mac>phone ${this.got++}`)).p);
  }

  async openDirect(onStage) {
    const { room, mac, privateKey, publicKey } = this.pairing;
    const key = await envelopeKey(privateKey, mac, "signal");
    let opened;
    const ready = new Promise((resolve, reject) => { opened = { resolve, reject }; });
    ready.catch(() => {});
    const answer = await ask(room, publicKey, async () => {
      const peer = this.peer = new RTCPeerConnection({ iceServers: STUN });
      const channel = this.channel = peer.createDataChannel("nullion");
      channel.onopen = () => { this.wasOpen = true; opened.resolve(); };
      channel.onmessage = event => this.receive(event.data);
      channel.onclose = () => { opened.reject(new LinkError("offline", "The connection closed.")); if (this.peer === peer) this.close(); };
      peer.onconnectionstatechange = () => {
        if (["failed", "closed"].includes(peer.connectionState)) {
          const working = this.wasOpen;
          opened.reject(new LinkError("blocked", "No direct connection."));
          if (working && this.peer === peer) this.close();
        }
      };
      await peer.setLocalDescription(await peer.createOffer());
      await gathered(peer);
      return { kind: "offer", key, body: { id: crypto.randomUUID(), sdp: peer.localDescription.sdp } };
    }, onStage);
    if (this.closed) throw new LinkError("offline", "The connection closed.");
    if (!answer.sdp) throw new LinkError("blocked", "No direct connection.");
    await this.peer.setRemoteDescription({ type: "answer", sdp: answer.sdp });
    const limit = setTimeout(() => opened.reject(new LinkError("blocked", "No direct connection.")), 15000);
    try { await ready; } finally { clearTimeout(limit); }
  }

  receive(piece) {
    this.heard = Date.now();
    this.parts.push(piece.slice(1));
    if (piece[0] === "+") return;     // More of this message follows.
    const whole = this.parts.join("");
    this.parts = [];
    this.onMessage(JSON.parse(whole));
  }

  send(message) {
    if (this.closed || (this.session ? this.socket?.readyState !== WebSocket.OPEN : this.channel?.readyState !== "open")) return false;
    // Only ASCII, so no character is cut in two at the end of a piece.
    const whole = JSON.stringify(message).replace(/[\u007f-\uffff]/g, c => `\\u${c.charCodeAt(0).toString(16).padStart(4, "0")}`);
    for (let at = 0; at < whole.length; at += PIECE) {
      const piece = (at + PIECE < whole.length ? "+" : ".") + whole.slice(at, at + PIECE);
      if (!this.session) this.channel.send(piece);
      else this.sending = this.sending.then(async () => {
        this.socket.send(JSON.stringify({ sealed: await seal(this.session, { p: piece }, `phone>mac ${this.sent++}`) }));
      }).catch(() => this.close());
    }
    return true;
  }

  // Whether the traffic goes straight to the Mac or through the server.
  async route() {
    if (this.session) return "server";
    return "direct";
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    this.peer?.close();
    this.socket?.close();
    this.onClose();
  }
}
Link.sealedUntil = 0;
