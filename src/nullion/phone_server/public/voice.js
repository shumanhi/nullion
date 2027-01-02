// Records one voice message, and only after a tap. The sound stays in memory: it is never saved on the phone.
const LONGEST = 5 * 60, KINDS = ["audio/mp4", "audio/webm;codecs=opus", "audio/ogg;codecs=opus"];
export const canRecord = () => Boolean(navigator.mediaDevices?.getUserMedia && window.MediaRecorder);

export class Recorder {
  // changed() is called when the state or the seconds change. States: "" (nothing), asking, on, held (waits for a decision).
  constructor(changed) { Object.assign(this, { changed, state: "", seconds: 0 }); }
  set(state) { this.state = state; this.changed(); }
  async start() {
    if (this.state) return;
    const turn = this.turn = {};
    this.seconds = 0;
    this.set("asking");
    let stream;
    try {
      stream = await navigator.mediaDevices.getUserMedia({ audio: true });
      if (this.turn !== turn) return this.release(stream);      // Cancelled while the phone asked for permission.
      const type = KINDS.find(kind => MediaRecorder.isTypeSupported(kind));
      const recorder = new MediaRecorder(stream, { ...(type ? { mimeType: type } : {}), audioBitsPerSecond: 32000 }), parts = [];
      recorder.ondataavailable = event => { if (event.data.size) parts.push(event.data); };
      this.sound = new Promise(resolve => {
        // Also when the phone takes the microphone away, such as for a call.
        recorder.onstop = () => {
          this.release(stream);
          clearInterval(this.clock);
          resolve(parts.length ? new Blob(parts, { type: (recorder.mimeType || parts[0].type).split(";")[0] }) : null);
          if (this.turn === turn && this.state === "on") this.set("held");
        };
      });
      this.recorder = recorder;
      this.stream = stream;
      recorder.start();
      const began = performance.now();
      this.clock = setInterval(() => {
        this.seconds = Math.min(Math.floor((performance.now() - began) / 1000), LONGEST);
        if (this.seconds >= LONGEST) this.hold();
        this.changed();
      }, 250);
      this.set("on");
    } catch (error) {
      if (stream) this.release(stream);
      if (this.turn !== turn) return;
      this.set("");
      throw error;
    }
  }
  stop() {
    if (this.recorder?.state !== "recording") return;
    this.recorder.stop();                // It still hands over what it has.
    this.release(this.stream);
  }
  release(stream) { stream.getTracks().forEach(track => track.stop()); }
  // The microphone goes off at once. What was said so far waits to be sent or thrown away.
  hold() {
    if (this.state === "asking") this.cancel();
    else this.stop();
  }
  cancel() {
    this.turn = null;
    this.stop();
    this.recorder = this.stream = this.sound = null;
    this.set("");
  }
  async finish() {
    const sound = this.sound, seconds = this.seconds;
    this.hold();
    const blob = await sound;
    if (this.sound !== sound) return null;
    this.cancel();
    return blob && { blob, seconds };
  }
}
export const minutes = seconds => `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}`;
