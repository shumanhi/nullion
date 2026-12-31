// Messages on their way to the computer, one after the other. Files go first, in parts, and go on where they stopped.
import { load } from "/link.js";

const PART = 192 * 1024, ANSWER_SECONDS = 40;
const text = bytes => {
  let out = "";
  for (let at = 0; at < bytes.length; at += 32768) out += String.fromCharCode(...bytes.subarray(at, at + 32768));
  return btoa(out);
};

export class Uploads {
  constructor({ send, waiting, progress, failed }) {
    Object.assign(this, { send, waiting, progress, failed, sent: new Set(), answers: new Map(), running: false });
  }
  // After a new connection everything that is still waiting goes out again, or only one message.
  again(id = null) {
    if (id) this.sent.delete(id); else this.sent.clear();
    this.flush();
  }
  stop() {
    this.answers.forEach(resolve => resolve(null));
    this.answers.clear();
  }
  answer(data) {
    this.answers.get(data.file)?.(data);
    this.answers.delete(data.file);
  }
  async flush() {
    if (this.running) { this.more = true; return; }
    this.running = true;
    try {
      do {
        this.more = false;
        for (const message of [...this.waiting()]) {
          if (this.sent.has(message.id)) continue;
          if (message.files?.length && !(await this.files(message))) {
            if (this.waiting().includes(message)) return;    // The connection is gone. It goes on with the next one.
            continue;
          }
          if (!this.send({ t: "say", ...message })) return;
          this.sent.add(message.id);
        }
      } while (this.more);
    } finally {
      this.running = false;
      if (this.more) { this.more = false; this.flush(); }
    }
  }
  async files(message) {
    const all = message.files.reduce((sum, file) => sum + file.size, 0);
    let before = 0;
    for (const { file, size } of message.files) {
      const data = await load(`file:${file}`).catch(() => null);
      if (!data) { this.failed(message, "Not sent. The file is no longer on this phone."); return false; }
      const bytes = new Uint8Array(data);
      let have = await this.put(message, file, size, 0, new Uint8Array());      // How much is there already?
      while (have !== null && have < size) {
        this.progress(message.id, (before + have) / all);
        have = await this.put(message, file, size, have, bytes.subarray(have, have + PART));
      }
      if (have === null) return false;
      before += size;
    }
    this.progress(message.id, 1);
    return true;
  }
  async put(message, file, size, at, part) {
    const answered = new Promise(resolve => {
      this.answers.set(file, resolve);
      setTimeout(() => resolve(null), ANSWER_SECONDS * 1000);
    });
    if (!this.send({ t: "put", file, size, at, part: text(part) })) return null;
    const answer = await answered;
    if (answer?.error) this.failed(message, answer.error);
    return answer && !answer.error ? answer.have : null;
  }
}

// An ordinary picture that everything can read, from whatever the camera made.
export async function asJpeg(file, longest = 2600) {
  const image = new Image();
  image.src = URL.createObjectURL(file);
  try {
    await image.decode();
    const scale = Math.min(1, longest / Math.max(image.naturalWidth, image.naturalHeight));
    const canvas = Object.assign(document.createElement("canvas"), { width: Math.round(image.naturalWidth * scale), height: Math.round(image.naturalHeight * scale) });
    const draw = canvas.getContext("2d");
    draw.fillStyle = "#fff";                 // Under what is see-through.
    draw.fillRect(0, 0, canvas.width, canvas.height);
    draw.drawImage(image, 0, 0, canvas.width, canvas.height);
    const blob = await new Promise(resolve => canvas.toBlob(resolve, "image/jpeg", 0.88));
    if (!blob) throw new Error("No picture");
    return blob;
  } finally { URL.revokeObjectURL(image.src); }
}
