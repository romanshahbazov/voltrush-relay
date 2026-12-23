// VoltRush relay: passes battle messages between the phones of one room. Keeps nothing: no accounts, no storage, no logs.
// Phone -> relay: [0] records {to: bit mask of seats, flags, length u16 LE, bytes} | [1, seat] host removes a player | [2] still here
// Relay -> phone: [0, from] records {flags, length, bytes} | [1, own seat, seats...] welcome | [2, seat] came | [3, seat] left | [4, reason]
const MAX = 8, BIG = 32768, RATE = 90, SILENT = 90000;
const WHY = { none: 1, full: 2, taken: 3, closed: 4, removed: 5, abuse: 6 };

export default {
  async fetch(req, env) {
    const m = new URL(req.url).pathname.match(/^\/r1\/([2-9A-HJ-NP-Z]{5})$/);
    if (!m) return new Response("VoltRush relay", { status: 200 });
    if (req.headers.get("Upgrade") !== "websocket") return new Response("websocket only", { status: 426 });
    return env.ROOMS.get(env.ROOMS.idFromName(m[1])).fetch(req);
  }
};

export class Room {
  constructor(state) { this.state = state; this.info = new Map(); }

  async fetch(req) {
    const [client, server] = Object.values(new WebSocketPair());
    this.state.acceptWebSocket(server);
    this.admit(server, new URL(req.url).searchParams.get("host") === "1");
    return new Response(null, { status: 101, webSocket: client });
  }

  seat(ws) { return ws.deserializeAttachment()?.seat || 0; }
  seated() { return this.state.getWebSockets().filter(w => this.seat(w) > 0).sort((a, b) => this.seat(a) - this.seat(b)); }
  say(ws, bytes) { try { ws.send(bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes)); } catch { } }
  drop(ws, why) { ws.serializeAttachment({ seat: 0 }); this.info.delete(ws); this.say(ws, [4, why]); try { ws.close(4000 + why, "bye"); } catch { } }

  admit(ws, host) {
    const all = this.seated(), used = new Set(all.map(w => this.seat(w)));
    if (host && all.length) return this.drop(ws, WHY.taken);
    if (!host && !used.has(1)) return this.drop(ws, WHY.none);
    let seat = 1; while (used.has(seat)) seat++;
    if (seat > MAX) return this.drop(ws, WHY.full);
    ws.serializeAttachment({ seat });
    this.say(ws, [1, seat, ...used]);
    for (const w of all) this.say(w, [2, seat]);
  }

  gone(ws, why = 0) {
    const seat = this.seat(ws); if (!seat) return;
    if (why) this.drop(ws, why); else { ws.serializeAttachment({ seat: 0 }); this.info.delete(ws); }
    if (seat === 1) for (const w of this.seated()) this.drop(w, WHY.closed);   // the owner runs the battle: without them it is over
    else for (const w of this.seated()) this.say(w, [3, seat]);
  }

  webSocketMessage(ws, msg) {
    const from = this.seat(ws); if (!from) return;
    const now = Date.now(); let i = this.info.get(ws); if (!i) this.info.set(ws, i = { t: now, n: 0, seen: now });
    if (now - i.t > 5000) { i.t = now; i.n = 0; }
    i.seen = now;
    if (typeof msg === "string" || msg.byteLength > BIG || ++i.n > RATE * 5) return this.gone(ws, WHY.abuse);
    const b = new Uint8Array(msg); if (!b.length) return;
    if (b[0] === 2) {
      for (const w of this.seated()) { const o = this.info.get(w); if (!o) this.info.set(w, { t: now, n: 0, seen: now }); else if (now - o.seen > SILENT) this.gone(w, WHY.closed); }
    } else if (b[0] === 1) {
      if (from === 1 && b[1] > 1) for (const w of this.seated()) if (this.seat(w) === b[1]) this.gone(w, WHY.removed);
    } else if (b[0] === 0) {
      const recs = []; let p = 1;
      while (p + 4 <= b.length) { const len = b[p + 2] | b[p + 3] << 8, end = p + 4 + len; if (end > b.length) return this.gone(ws, WHY.abuse); recs.push([b[p], p + 1, end]); p = end; }
      for (const w of this.seated()) {
        const bit = 1 << (this.seat(w) - 1); if (w === ws) continue;
        const mine = recs.filter(r => r[0] & bit); if (!mine.length) continue;
        const out = new Uint8Array(2 + mine.reduce((s, r) => s + r[2] - r[1], 0)); out[1] = from; let o = 2;
        for (const r of mine) { out.set(b.subarray(r[1], r[2]), o); o += r[2] - r[1]; }
        this.say(w, out);
      }
    }
  }
  webSocketClose(ws) { this.gone(ws); try { ws.close(); } catch { } }
  webSocketError(ws) { this.gone(ws); }
}
