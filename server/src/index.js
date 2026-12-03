// Triad Summons online server (Cloudflare Worker + Durable Objects).
//   /room/<CODE>   a two-seat relay: whatever one player sends goes to the other. The game rules run on the phones.
//   /queue         ranked quick match: players send {t:"find", rating}; two are paired and told a private room code.
//   /auth/signup, /auth/login, /auth/logout   accounts (a name and a password; the password is stored only as a salted PBKDF2 hash)
//   /hub?token=    one live connection per signed-in player: friends, who is online, and match invites that pop up on the other phone.
// The Hub keeps accounts, friends and pending invites in the Durable Object's SQLite storage. Rooms and the queue keep nothing.
import { CARDS, SKILLS } from "./cards.generated.js";
import { SIM, SIM_VER } from "./sim.generated.js";
const STALE = "A new version of the game is out. Reload the page (or close and reopen the app) to update, then try again.";
//   /match/start, /match/submit   SERVER AUTHORITY: a solo fight gets its seed, level and opponent deck from the server; afterwards the phone sends only the player's
//                 commands and the server re-runs the whole fight (its own AI included) to decide who won. Online fights are recorded by the Room and re-run the same way.
//                 The saved game may only count matches, wins, ranked results and campaign clears that were verified this way.
const MAX_MSG = 32768;
const CORS = { "access-control-allow-origin": "*", "access-control-allow-headers": "content-type", "access-control-allow-methods": "GET,POST,OPTIONS" };
const json = (o, status = 200) => new Response(JSON.stringify(o), { status, headers: { "content-type": "application/json", ...CORS } });

export default {
  async fetch(req, env) {
    const url = new URL(req.url), parts = url.pathname.split("/").filter(Boolean);
    if (req.method === "OPTIONS") return new Response(null, { status: 204, headers: CORS });
    if (parts[0] === "room" && /^[A-Z0-9]{4,8}$/.test(parts[1] || "")) return env.ROOM.get(env.ROOM.idFromName(parts[1])).fetch(req);
    if (parts[0] === "queue") return env.LOBBY.get(env.LOBBY.idFromName("main")).fetch(req);
    if (parts[0] === "auth" || parts[0] === "hub" || parts[0] === "profile" || parts[0] === "lb" || parts[0] === "log" || parts[0] === "match") return env.HUB.get(env.HUB.idFromName("main")).fetch(req);
    return new Response("triad server ok v2", { headers: { "content-type": "text/plain", ...CORS } });
  },
};

const hashStr = (s) => { let h = 2166136261; for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 16777619); return (h >>> 1) & 0x7fffffff; };
const CMDK = ["lock", "use", "swap", "draw", "play"], TURN_K = ["atk", "skill", "unplan", "swap", "draw", "play", "end"];
/* one recorded command [at, n, seat, kind, i, t, b, l] -> a command object, or null if anything about it is off */
const cleanCmd = (c, seats) => {
  if (!Array.isArray(c) || c.length < 4 || c.length > 8) return null; const I = (x) => (x == null ? null : Number.isInteger(x) && x >= 0 && x < 100000 ? x : NaN);
  const at = I(c[0]), n = I(c[1]); if (!(at >= 0) || at > 3000 || !(n >= 0) || !seats.includes(c[2]) || !CMDK.includes(c[3])) return null;
  const cmd = { at, n, s: c[2], k: c[3] }; for (const [j, f] of [[4, "i"], [5, "t"], [6, "b"], [7, "l"]]) { const x = I(c[j]); if (Number.isNaN(x)) return null; if (x != null) cmd[f] = x; }
  return cmd;
};
const cleanQ = (q, seats) => { if (!Array.isArray(q) || q.length > 4000) return null; const out = []; for (const c of q) { const x = cleanCmd(c, seats); if (!x) return null; out.push(x); } return out; };
/* re-run a fight. solo: the server plays seat 1 with the same AI the phone ran; online: both seats' commands were recorded by the Room */
const simRun = (d0, d1, level, seed, kind, boss, q, ai) => {
  const A = SIM.arNew(d0, d1, { level, seed, mode: { kind } }); if (boss && boss.core) A.s[1].core += boss.core; if (boss && boss.eMul) A.s[1].eMul = boss.eMul;
  A.q = q; let n = 0; while (!A.over && n++ < 2600) { if (ai && A.tick % 5 === 0) SIM.arAi(A, 1); SIM.arStep(A); } return A;
};

const upgrade = (req) => {
  if (req.headers.get("Upgrade") !== "websocket") return null;
  return new WebSocketPair();
};

export class Room {
  constructor(state, env) {
    this.state = state; this.env = env; this.sql = state.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS cmds (id INTEGER PRIMARY KEY AUTOINCREMENT, s INTEGER, at INTEGER, j TEXT); CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);");
  }
  mget(k) { const r = [...this.sql.exec("SELECT v FROM meta WHERE k=?", k)][0]; if (!r) return null; try { return JSON.parse(r.v); } catch (_) { return null; } }
  mset(k, val) { this.sql.exec("INSERT OR REPLACE INTO meta VALUES (?,?)", k, JSON.stringify(val)); }
  async fetch(req) {
    const pair = upgrade(req); if (!pair) return new Response("expected websocket", { status: 426 });
    const [client, server] = Object.values(pair), live = this.state.getWebSockets(), code = new URL(req.url).pathname.split("/").filter(Boolean)[1] || "";
    this.state.acceptWebSocket(server);
    if (live.length >= 2) { server.send(JSON.stringify({ t: "full" })); server.close(1008, "full"); return new Response(null, { status: 101, webSocket: client }); }
    const seat = live.length === 0 ? 0 : (live[0].deserializeAttachment()?.seat === 0 ? 1 : 0);
    server.serializeAttachment({ seat, code }); server.send(JSON.stringify({ t: "hello", seat }));
    if (live.length === 1) { const msg = JSON.stringify({ t: "peer" }); live[0].send(msg); server.send(msg); }
    return new Response(null, { status: 101, webSocket: client });
  }
  async hub(path, body) { const r = await this.env.HUB.get(this.env.HUB.idFromName("main")).fetch("https://hub" + path, { method: "POST", body: JSON.stringify(body) }); return r.json(); }
  /* a command is kept only if it is well formed, numbered in order for its seat, and not dated into the past (no rewriting the fight afterwards) */
  record(seat, c) {
    const m = this.mget("m"); if (!m || m.done) return;
    const cmd = cleanCmd([c.at, c.n, seat, c.k, c.i, c.t, c.b, c.l], [seat]); if (!cmd) return;
    const cnt = [...this.sql.exec("SELECT COUNT(*) AS n FROM cmds WHERE s=?", seat)][0].n, mx = [...this.sql.exec("SELECT MAX(at) AS a FROM cmds")][0].a || 0;
    if (cmd.n !== cnt || cmd.at < mx - 30 || cnt > 2500) return;
    this.sql.exec("INSERT INTO cmds (s, at, j) VALUES (?,?,?)", seat, cmd.at, JSON.stringify(cmd));
  }
  /* 2026-12: online matches are turn based. One order of one seat: [k, i, t, b, l], numbered in order for that seat. Kept with the time it arrived. */
  recordTurn(seat, x) {
    const m = this.mget("m"); if (!m || m.done || !x || !Array.isArray(x.c) || x.c.length !== 5) return;
    const k = x.c[0], ok = (v) => v === null || (Number.isInteger(v) && v >= -1 && v < 100); if (!TURN_K.includes(k) || !x.c.slice(1).every(ok)) return;
    const cnt = [...this.sql.exec("SELECT COUNT(*) AS n FROM cmds WHERE s=?", seat)][0].n; if (x.n !== cnt || cnt > 4000) return;
    this.sql.exec("INSERT INTO cmds (s, at, j) VALUES (?,?,?)", seat, Date.now(), JSON.stringify({ s: seat, k, i: x.c[1], t: x.c[2], b: x.c[3], l: x.c[4] }));
  }
  /* decide the fight once: re-run it from the recorded commands; if someone walked out of an unfinished fight, the one who stayed wins */
  async finish(leaver) {
    const m = this.mget("m"); if (!m || m.done) return;
    const rows = [...this.sql.exec("SELECT at, j FROM cmds ORDER BY id")]; let A = null, winner = null;
    try {   // the turn-based re-run: every order must be legal and given by the seat whose turn it is
      A = SIM.tuNew(m.d[0], m.d[1], { level: [2, 2], seed: hashStr(m.code), mode: { kind: "online" } });
      for (const r of rows) { const c = JSON.parse(r.j); if (A.over || c.s !== A.cur) break; if (!SIM.tuCmd(A, c.s, SIM.tuMk(c.k, c.i, c.t, c.b, c.l)).ok) break; }
    } catch (_) { A = null; }
    const now = Date.now(), el = now - m.t0, lastAt = rows.length ? rows[rows.length - 1].at : m.t0;
    if (A && A.over && el >= A.round * 4000) winner = A.winner;
    else if (A && !A.over && el >= 20000 && now - lastAt > (SIM.TU.TIMER + 20) * 1000) winner = 1 - A.cur;   // the seat whose turn it was stopped playing
    else if (leaver != null && el >= 20000) winner = 1 - leaver; else return;
    m.done = true; this.mset("m", m);
    const kind = m.code.length === 7 ? "ranked" : "online";
    for (const s of [0, 1]) { try { await this.hub("/_credit", { lname: m.l[s], kind, win: winner === -1 ? null : winner === s }); } catch (_) {} }
    this.sql.exec("DELETE FROM cmds");
  }
  async webSocketMessage(ws, msg) {
    if (typeof msg !== "string" || msg.length > MAX_MSG) return;
    let m = null; try { m = JSON.parse(msg); } catch (_) {}
    const att = ws.deserializeAttachment() || {};
    if (m && m.t === "auth") {   // who is this seat? the server looks the sign-in token up itself
      if (m.ver !== SIM_VER) { try { ws.send(JSON.stringify({ t: "denied", why: STALE })); ws.close(1008, "version"); } catch (_) {} return; }
      const r = await this.hub("/_who", { token: m.token }); if (!r.ok) { try { ws.send('{"t":"denied","why":"Please sign in again."}'); ws.close(1008, "auth"); } catch (_) {} return; }
      ws.serializeAttachment({ ...att, lname: r.lname, name: r.name }); try { ws.send('{"t":"authed"}'); } catch (_) {} return;
    }
    if (m && m.t === "result") return void (await this.finish(null));
    if (m && m.t === "deck") {   // a deck is only relayed if every card in it is in the sender's verified, server-held collection; the name is the account's, not whatever the phone claims
      const cur = ws.deserializeAttachment() || {}; if (!cur.lname) { try { ws.send('{"t":"denied","why":"Not signed in."}'); ws.close(1008, "auth"); } catch (_) {} return; }
      const r = await this.hub("/_deck", { lname: cur.lname, deck: m.deck });
      if (!r.ok) { try { ws.send(JSON.stringify({ t: "denied", why: r.why || "That deck is not allowed." })); ws.close(1008, "deck"); } catch (_) {} return; }
      ws.serializeAttachment({ ...cur, deck: m.deck });
      const seats = this.state.getWebSockets().map((w) => w.deserializeAttachment() || {}), s0 = seats.find((a) => a.seat === 0 && a.deck), s1 = seats.find((a) => a.seat === 1 && a.deck);
      if (s0 && s1 && s0.lname !== s1.lname) { this.sql.exec("DELETE FROM cmds"); this.mset("m", { code: cur.code || "", t0: Date.now(), l: [s0.lname, s1.lname], d: [s0.deck, s1.deck], done: false }); }   // both decks are in: the fight starts and recording begins
      m.name = cur.name; msg = JSON.stringify(m);
    }
    if (m && m.t === "ck" && m.m && m.m.k === "tc" && (att.seat === 0 || att.seat === 1)) this.recordTurn(att.seat, m.m);
    for (const o of this.state.getWebSockets()) if (o !== ws) { try { o.send(msg); } catch (_) {} }
  }
  async webSocketClose(ws) {
    let seat = null; try { seat = (ws.deserializeAttachment() || {}).seat; } catch (_) {}
    try { await this.finish(seat === 0 || seat === 1 ? seat : null); } catch (_) {}
    for (const o of this.state.getWebSockets()) if (o !== ws) { try { o.send(JSON.stringify({ t: "left" })); } catch (_) {} }
    try { ws.close(); } catch (_) {}
  }
  webSocketError(ws) { return this.webSocketClose(ws); }
}

export class Lobby {
  constructor(state, env) { this.env = env; this.waiting = []; }
  async hub(path, body) { const r = await this.env.HUB.get(this.env.HUB.idFromName("main")).fetch("https://hub" + path, { method: "POST", body: JSON.stringify(body) }); return r.json(); }
  async fetch(req) {
    const pair = upgrade(req); if (!pair) return new Response("expected websocket", { status: 426 });
    const [client, server] = Object.values(pair); server.accept();
    let me = null, gone = false;
    server.addEventListener("message", async (e) => {
      let m; try { m = JSON.parse(e.data); } catch (_) { return; }
      if (m.t !== "find" || me) return;
      const mine = me = { mode: m.mode === "unrated" ? "unrated" : "ranked", ws: server, rating: Math.max(0, Math.min(9999, +m.rating || 800)), at: Date.now(), lname: "" };
      if (typeof m.token === "string" && m.token) { try { const r = await this.hub("/_who", { token: m.token }); if (r.ok) mine.lname = r.lname; } catch (_) {} }   // signed in: so a blocked pair is never matched
      if (gone) return;
      let cand = null, gap = 1e9;
      for (const w of this.waiting.slice()) {
        if (w.ws === server || w.mode !== mine.mode) continue;
        if (mine.lname && w.lname) { let bl = false; try { bl = (await this.hub("/_blk", { a: mine.lname, b: w.lname })).blocked; } catch (_) {} if (bl) continue; }
        const d = Math.abs(w.rating - mine.rating); if (d < gap) { gap = d; cand = w; }
      }
      const idx = cand ? this.waiting.indexOf(cand) : -1;
      if (gone) return;
      if (idx >= 0) {
        const other = this.waiting.splice(idx, 1)[0], code = roomCode(mine.mode === "unrated" ? 6 : 7);   // seven characters marks a ranked room; six is an ordinary online one
        for (const p of [other, mine]) { try { p.ws.send(JSON.stringify({ t: "match", room: code })); p.ws.close(1000, "matched"); } catch (_) {} }
        me = null;
      } else { this.waiting.push(mine); try { server.send(JSON.stringify({ t: "wait" })); } catch (_) {} }
    });
    const drop = () => { gone = true; this.waiting = this.waiting.filter(w => w.ws !== server); };
    server.addEventListener("close", drop); server.addEventListener("error", drop);
    return new Response(null, { status: 101, webSocket: client });
  }
}

const roomCode = (n) => Array.from({ length: n }, () => "ABCDEFGHJKMNPQRSTUVWXYZ23456789"[Math.floor(Math.random() * 31)]).join("");
const hex = (buf) => [...new Uint8Array(buf)].map(b => b.toString(16).padStart(2, "0")).join("");
const NAME_RE = /^[A-Za-z0-9_]{3,14}$/;
const INVITE_TTL = 45000;
const SELLV = { 1: 10, 2: 20, 3: 50, 4: 120, 5: 300, 6: 500 };
const xpTotal = (lv, xp) => { let t = xp || 0; for (let l = 1; l < lv; l++) t += 80 + l * 30; return t; };
const cnt = (o) => Object.keys(o || {}).length;
const posInt = (x, max) => Number.isFinite(x) && x >= 0 && x <= max;
const ownSum = (o) => Object.values(o || {}).reduce((a, n) => a + n, 0);

/* The profile guard. A phone uploads its whole saved game; the server only accepts a change that could have been earned. Two sources of allowance, both checked against the previous verified save:
   (1) the counters that moved (matches played, levels, stages cleared, summons, cards given up) each pay out at most what the game pays for them;
   (2) a per-account CREDIT BUCKET that fills with real elapsed time (daily login, shop offers, mission rewards, anything not tied to a counter) and drains when used, so repeated small saves cannot mint extra.
   Spending is always allowed. Over budget means refused, logged, and the phone is sent the last verified save back.
   This is a plausibility check, not proof: the matches are still played on the phone (the next step is to replay them on the server). */
const INTRO_N = 6;   // the welcome missions (intro.js)
const RATE = { plays: [1 / 20, 40], xp: [400 / 86400, 400], coins: [4000 / 86400, 8000], gems: [150 / 86400, 700], tix: [10 / 86400, 20], cards: [8 / 86400, 12] };   // 2026-12: the season goals pay up to 620 gems and 3,000-coin claims at once (missions, chests and set rewards are not counted anywhere else); the old 60-gem cap refused them
const freshCredit = () => Object.fromEntries(Object.entries(RATE).map(([k, r]) => [k, r[1]]));
/* cards that left the game can still sit in an old save: drop them (own, seen, fav) so they never block a save. Returns the same object. */
function dropGone(o) { if (o && typeof o === "object") for (const k of ["own", "seen", "fav"]) if (o[k] && typeof o[k] === "object" && !Array.isArray(o[k])) for (const id of Object.keys(o[k])) if (!(id in CARDS)) delete o[k][id]; return o; }
function guardProfile(old, nw, dtSec, credit0) {
  const bad = (why) => ({ why });
  if (!nw || typeof nw !== "object" || typeof nw.own !== "object" || nw.own === null || Array.isArray(nw.own)) return bad("bad shape");
  const lim = { coins: 1e8, gems: 1e6, tokens: 1e5, lv: 100, xp: 1e5, plays: 1e6, wins: 1e6, pulls: 1e6 };
  for (const k in lim) if (nw[k] !== undefined && !posInt(nw[k], lim[k])) return bad(k + " out of range");
  for (const [id, n] of Object.entries(nw.own)) if (!(id in CARDS) || !Number.isInteger(n) || n < 0 || n > 3) return bad("unknown card or count " + id);
  const rk = nw.rank; if (rk && (!posInt(rk.pts, 4000) || !posInt(rk.w, 1e6) || !posInt(rk.l, 1e6))) return bad("rank out of range");
  const g = (o, k) => (o && Number.isFinite(o[k]) ? o[k] : 0), cleared = (p) => cnt(p && p.cleared) + cnt(p && p.camp && p.camp.cl);
  if (g(nw, "wins") > g(nw, "plays")) return bad("wins above plays");
  if (!old) {   // the first save of an account: a starter profile, or an older save from before accounts, which has to look like it was played
    const cardsN = ownSum(nw.own), lv = g(nw, "lv") || 1;
    if (g(nw, "coins") > 60000 || g(nw, "gems") > 1500 || g(nw, "tokens") > 400 || lv > 60) return bad("first save too rich");
    if (cardsN > 14 + 2 * g(nw, "plays") + 8 * lv) return bad("first save has more cards than were earned");   // 2026-12: summons happen on the server, so a first save holds no summoned cards
    return { why: "", credit: freshCredit() };
  }
  const cr = {}; for (const [k, r] of Object.entries(RATE)) cr[k] = Math.min(r[1], (credit0 && Number.isFinite(credit0[k]) ? credit0[k] : r[1]) + r[0] * dtSec);
  const use = (k, gain, fromCounter) => { const over = Math.max(0, gain - fromCounter); if (over > cr[k] + 1e-6) return false; cr[k] -= over; return true; };
  const pG = g(nw, "plays") - g(old, "plays"), wG = g(nw, "wins") - g(old, "wins"), lvG = g(nw, "lv") - g(old, "lv"), pullG = g(nw, "pulls") - g(old, "pulls");
  for (const k of ["plays", "wins", "pulls", "lv"]) if (g(nw, k) < g(old, k)) return bad(k + " went backwards");
  if (cleared(nw) < cleared(old)) return bad("cleared stages went backwards");
  if (!use("plays", pG, 0)) return bad("too many matches for the time");
  if (wG > pG) return bad("more wins than matches");
  if (!use("xp", xpTotal(g(nw, "lv") || 1, g(nw, "xp")) - xpTotal(g(old, "lv") || 1, g(old, "xp")), 90 * pG)) return bad("xp above budget");
  let sell = 0, gained = 0;
  for (const id of new Set([...Object.keys(old.own || {}), ...Object.keys(nw.own)])) { const d = (nw.own[id] || 0) - ((old.own || {})[id] || 0), r = CARDS[id] || 1; if (d < 0) sell += -d * SELLV[r]; else gained += d; }
  if (gained > 0) return bad("cards that did not come from a server summon");   // 2026-12: every card comes from /summon, which writes the save itself
  const tierG = Math.max(0, g(nw.rank, "tierBest") - g(old.rank, "tierBest")), clG = Math.max(0, cleared(nw) - cleared(old)), lvP = Math.max(0, lvG);
  /* the welcome missions (100 gems each, each once) and whole story seasons (150 gems each) */
  const introN = (q) => cnt(q && q.intro && q.intro.d), seasons = (q) => { const cl = (q && q.camp && q.camp.cl) || {}; return SIM.CAMP.filter((c, ch) => c.foes.every((_, k) => cl[ch + "-" + k])).length; };
  if (introN(nw) < introN(old) || introN(nw) > INTRO_N) return bad("welcome missions out of range");
  const introG = introN(nw) - introN(old), seasonG = Math.max(0, seasons(nw) - seasons(old));
  /* the one-time move to three currencies: the old pack tokens, shards and medals pay out as coins, and event tickets become Tokens */
  const moved = nw.econv >= 2 && !(old.econv >= 2), legacy = moved ? g(old, "tickets") * 500 + g(old, "dust") * 3 + g(old, "medals") + g(old.ev, "medals") : 0, legacyTok = moved ? g(old.ev, "tickets") : 0;
  /* story rewards (500 coins a banter or a character episode, 20 gems for a character's whole story, each once): the phone reports how many it has claimed; the counters may only go up, only so far, and each claim pays only its own amount */
  const sb = g(nw.story, "b"), sc = g(nw.story, "c"), sf = g(nw.story, "f"), ob = g(old.story, "b"), oc = g(old.story, "c"), of = g(old.story, "f");
  if (sb < ob || sc < oc || sf < of) return bad("story counters went backwards"); if (sb > 150 || sc > 90 || sf > 30) return bad("story counters out of range");
  const storyCoins = 500 * ((sb - ob) + (sc - oc)), storyGems = 20 * (sf - of);
  const coinsA = 500 * pG + 400 * lvP + sell + 1200 * Math.max(0, pullG) + legacy + storyCoins, gemsA = 12 * lvP + 25 * tierG + 45 * clG + 150 * seasonG + 100 * introG + storyGems, tixA = legacyTok;
  const pullMax = Math.floor((g(old, "coins") + coinsA + cr.coins) / 500) + 3 + g(old, "gems") + gemsA + cr.gems;
  if (pullG > pullMax) return bad("summons above what could be paid for");
  if (!use("coins", g(nw, "coins") - g(old, "coins"), coinsA)) return bad("coins above budget");
  if (!use("gems", g(nw, "gems") - g(old, "gems"), gemsA)) return bad("gems above budget");
  if (!use("tix", g(nw, "tokens") - g(old, "tokens"), tixA)) return bad("tokens above budget");
  if (!use("cards", gained, 12 * Math.max(0, pullG))) return bad("more cards than were earned");
  if (nw.rank && old.rank) {
    const rG = g(nw.rank, "w") + g(nw.rank, "l") - g(old.rank, "w") - g(old.rank, "l"); if (g(nw.rank, "w") < g(old.rank, "w") || g(nw.rank, "l") < g(old.rank, "l")) return bad("rank record went backwards");
    if (rG > pG) return bad("more ranked matches than matches"); if (g(nw.rank, "pts") > g(old.rank, "pts") + 32 * Math.max(0, rG)) return bad("rank points above budget");
  } else if (nw.rank && !old.rank && (g(nw.rank, "pts") > 800 + 32 * Math.max(0, pG) || g(nw.rank, "w") + g(nw.rank, "l") > pG)) return bad("rank appeared above budget");
  return { why: "", credit: cr };
}

/* Sign in with Google / Apple: the phone gets an ID token from the provider; the server checks its signature against the provider's published keys, that it was issued for OUR client id, and that it has not expired. */
const PROVIDERS = {
  google: { keys: "https://www.googleapis.com/oauth2/v3/certs", iss: ["https://accounts.google.com", "accounts.google.com"] },
  apple: { keys: "https://appleid.apple.com/auth/keys", iss: ["https://appleid.apple.com"] },
};
const b64u = (s) => Uint8Array.from(atob(s.replace(/-/g, "+").replace(/_/g, "/").padEnd(Math.ceil(s.length / 4) * 4, "=")), (c) => c.charCodeAt(0));
async function verifyIdToken(provider, token, aud) {
  const [h, p, sg] = String(token).split("."); if (!sg) throw new Error("shape");
  const head = JSON.parse(new TextDecoder().decode(b64u(h))), pay = JSON.parse(new TextDecoder().decode(b64u(p))), cfg = PROVIDERS[provider];
  const jwk = (await (await fetch(cfg.keys)).json()).keys.find((k) => k.kid === head.kid); if (!jwk || head.alg !== "RS256") throw new Error("key");
  const key = await crypto.subtle.importKey("jwk", jwk, { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" }, false, ["verify"]);
  if (!(await crypto.subtle.verify("RSASSA-PKCS1-v1_5", key, b64u(sg), new TextEncoder().encode(h + "." + p)))) throw new Error("sig");
  if (!cfg.iss.includes(pay.iss) || pay.aud !== aud || !(pay.exp * 1000 > Date.now()) || !pay.sub) throw new Error("claims");
  return pay;
}

const REC_ABC = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const normRec = c => String(c || "").toUpperCase().replace(/[^A-Z2-9]/g, "");
function makeRecCode() { const r = crypto.getRandomValues(new Uint8Array(12)); let o = ""; for (let i = 0; i < 12; i++) o += REC_ABC[r[i] % 32] + (i % 4 === 3 && i < 11 ? "-" : ""); return o; }
async function hashPw(pw, salt) {
  const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(pw), "PBKDF2", false, ["deriveBits"]);
  return hex(await crypto.subtle.deriveBits({ name: "PBKDF2", hash: "SHA-256", salt: new TextEncoder().encode(salt), iterations: 100000 }, key, 256));
}
async function sha(s) { return hex(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(s))); }

export class Hub {
  constructor(state, env) {
    this.state = state; this.env = env || {}; this.sql = state.storage.sql; this.tries = new Map(); this.lastPut = new Map();
    this.sql.exec(`CREATE TABLE IF NOT EXISTS accounts (lname TEXT PRIMARY KEY, name TEXT, salt TEXT, pw TEXT, created INTEGER);
      CREATE TABLE IF NOT EXISTS sessions (th TEXT PRIMARY KEY, lname TEXT, created INTEGER);
      CREATE TABLE IF NOT EXISTS friends (a TEXT, b TEXT, PRIMARY KEY (a, b));
      CREATE TABLE IF NOT EXISTS reqs (frm TEXT, too TEXT, PRIMARY KEY (frm, too));
      CREATE TABLE IF NOT EXISTS profiles (lname TEXT PRIMARY KEY, rev INTEGER, data TEXT, at INTEGER);
      CREATE TABLE IF NOT EXISTS pbak (lname TEXT, rev INTEGER, data TEXT, at INTEGER, PRIMARY KEY (lname, rev));
      CREATE TABLE IF NOT EXISTS credit (lname TEXT PRIMARY KEY, j TEXT);
      CREATE TABLE IF NOT EXISTS flags (lname TEXT, at INTEGER, why TEXT);
      CREATE TABLE IF NOT EXISTS oauth (provider TEXT, sub TEXT, lname TEXT, PRIMARY KEY (provider, sub));
      CREATE TABLE IF NOT EXISTS invites (frm TEXT, too TEXT, at INTEGER, PRIMARY KEY (frm, too));
      CREATE TABLE IF NOT EXISTS blocks (a TEXT, b TEXT, PRIMARY KEY (a, b));
      CREATE TABLE IF NOT EXISTS errs (at INTEGER, v TEXT, msg TEXT, ua TEXT);
      CREATE TABLE IF NOT EXISTS pend (mid TEXT PRIMARY KEY, lname TEXT, at INTEGER, j TEXT);
      CREATE TABLE IF NOT EXISTS vt (lname TEXT PRIMARY KEY, j TEXT);
      CREATE TABLE IF NOT EXISTS reports (frm TEXT, about TEXT, at INTEGER, why TEXT);
      CREATE TABLE IF NOT EXISTS recov (lname TEXT PRIMARY KEY, h TEXT, at INTEGER);`);
  }
  one(q, ...a) { const r = [...this.sql.exec(q, ...a)]; return r[0] || null; }
  all(q, ...a) { return [...this.sql.exec(q, ...a)]; }
  limited(ip) {   // a few tries per minute per address, for sign-up and log-in
    const now = Date.now(), t = (this.tries.get(ip) || []).filter(x => now - x < 60000); t.push(now); this.tries.set(ip, t);
    if (this.tries.size > 500) this.tries.clear(); return t.length > 8;
  }
  /* is this 12-card deck legal, and does the account's server-held collection contain it? "" means yes */
  deckWhy(lname, deck) {
    const row = this.one("SELECT data FROM profiles WHERE lname=?", lname); if (!row) return "Your account has no saved game yet. Play once online with the app open, then try again.";
    let o; try { o = JSON.parse(row.data); } catch (_) { return "Saved game unreadable."; }
    if (!Array.isArray(deck) || deck.length !== 12) return "Deck size is wrong.";
    const need = {}; let sk = 0; for (const id of deck) { if (typeof id !== "string" || !(id in CARDS || SIM.isSkill(id))) return "Deck has an unknown card."; need[id] = (need[id] || 0) + 1; if (SIM.isSkill(id)) { sk++; if (need[id] > 2) return "A skill card is in the deck more than twice."; } }
    if (sk > 7 || 12 - sk < 5) return "A deck needs 5 to 12 creatures and at most 7 skill cards.";
    for (const [id, n] of Object.entries(need)) if (!SIM.isSkill(id) && (n > ((o.own || {})[id] || 0) || n > (CARDS[id] >= 5 ? 1 : 2))) return "Deck uses a card that is not in your saved collection yet.";
    return "";
  }
  /* verified totals: b = what the saved game already had when verification began, v = what the server has verified since, keys = campaign stages cleared */
  vget(lname) { const r = this.one("SELECT j FROM vt WHERE lname=?", lname); if (!r) return null; try { return JSON.parse(r.j); } catch (_) { return null; } }
  vput(lname, x) { this.sql.exec("INSERT OR REPLACE INTO vt VALUES (?,?)", lname, JSON.stringify(x)); }
  vbase(o) { const g = (x) => (Number.isFinite(x) ? x : 0); o = o || {}; return { b: { plays: g(o.plays), wins: g(o.wins), rw: g(o.rank && o.rank.w), rl: g(o.rank && o.rank.l), cl: cnt(o.cleared) + cnt(o.camp && o.camp.cl) }, v: { plays: 0, wins: 0, rw: 0, rl: 0, cl: 0 }, keys: Object.keys((o.camp && o.camp.cl) || {}) }; }
  vinit(lname) { let x = this.vget(lname); if (x) return x; const cur = this.one("SELECT data FROM profiles WHERE lname=?", lname); let o = null; try { o = cur ? JSON.parse(cur.data) : null; } catch (_) {} x = this.vbase(o); this.vput(lname, x); return x; }
  credit(lname, kind, win, key) {
    if (!lname) return; const x = this.vinit(lname); x.v.plays++; if (win === true) x.v.wins++;
    if (kind === "ranked") { if (win === true) x.v.rw++; else if (win === false) x.v.rl++; }
    if (kind === "camp" && win === true && key && !x.keys.includes(key)) { x.keys.push(key); x.v.cl++; }
    this.vput(lname, x);
  }
  vwhy(x, o) {
    const g = (y) => (Number.isFinite(y) ? y : 0), lim = (k) => x.b[k] + x.v[k], r = o.rank || {};
    if (g(o.plays) > lim("plays")) return "matches the server has not verified"; if (g(o.wins) > lim("wins")) return "wins the server has not verified";
    if (g(r.w) > lim("rw") || g(r.l) > lim("rl")) return "ranked results the server has not verified";
    if (cnt(o.cleared) + cnt(o.camp && o.camp.cl) > lim("cl")) return "campaign clears the server has not verified"; return "";
  }
  rate(key, max) { this.rl = this.rl || new Map(); const now = Date.now(), t = (this.rl.get(key) || []).filter(x => now - x < 60000); t.push(now); this.rl.set(key, t); if (this.rl.size > 800) this.rl.clear(); return t.length > max; }
  async fetch(req) { try { return await this.route(req); } catch (e) { return json({ ok: false, err: "Server error. Try again." }, 500); } }
  async route(req) {
    const url = new URL(req.url), p = url.pathname;
    if (p === "/hub") return this.connect(req, url);
    if (p === "/auth/config") return json({ google: this.env.GOOGLE_CLIENT_ID || "", apple: this.env.APPLE_CLIENT_ID || "" });
    if (req.method !== "POST") return json({ ok: false, err: "post only" }, 405);
    let b = {}; try { b = await req.json(); } catch (_) {}
    if (p === "/auth/logout") { if (typeof b.token === "string") this.sql.exec("DELETE FROM sessions WHERE th=?", await sha(b.token)); return json({ ok: true }); }
    if (p === "/auth/delete") {   // erase an account and everything attached to it; password accounts must repeat the password
      if (this.limited(req.headers.get("cf-connecting-ip") || "x")) return json({ ok: false, err: "Too many tries. Wait a minute." }, 429);
      const s = this.one("SELECT lname FROM sessions WHERE th=?", await sha(String(b.token || ""))); if (!s) return json({ ok: false, auth: true, err: "Please sign in again." }, 401);
      const a = this.one("SELECT * FROM accounts WHERE lname=?", s.lname), l = s.lname;
      if (a && a.pw !== "!") { if (!b.pass) return json({ ok: false, needPass: true }); if (a.pw !== await hashPw(String(b.pass), a.salt)) return json({ ok: false, err: "Wrong password." }); }
      for (const q of ["DELETE FROM sessions WHERE lname=?", "DELETE FROM profiles WHERE lname=?", "DELETE FROM pbak WHERE lname=?", "DELETE FROM credit WHERE lname=?", "DELETE FROM flags WHERE lname=?", "DELETE FROM oauth WHERE lname=?", "DELETE FROM pend WHERE lname=?", "DELETE FROM vt WHERE lname=?", "DELETE FROM recov WHERE lname=?", "DELETE FROM accounts WHERE lname=?"]) this.sql.exec(q, l);
      for (const q of ["DELETE FROM friends WHERE a=? OR b=?", "DELETE FROM reqs WHERE frm=? OR too=?", "DELETE FROM invites WHERE frm=? OR too=?", "DELETE FROM blocks WHERE a=? OR b=?"]) this.sql.exec(q, l, l);
      return json({ ok: true });
    }
    /* RECOVERY CODE: no email is kept. A signed-in player can make a code (shown once, only its hash is stored); with the name and that code a forgotten password is reset. */
    if (p === "/auth/recovery") {
      if (this.limited(req.headers.get("cf-connecting-ip") || "x")) return json({ ok: false, err: "Too many tries. Wait a minute." }, 429);
      const s = this.one("SELECT lname FROM sessions WHERE th=?", await sha(String(b.token || ""))); if (!s) return json({ ok: false, auth: true, err: "Please sign in again." }, 401);
      const code = makeRecCode(); this.sql.exec("INSERT OR REPLACE INTO recov VALUES (?,?,?)", s.lname, await sha("rc:" + normRec(code)), Date.now());
      return json({ ok: true, code });
    }
    if (p === "/auth/recover") {
      if (this.limited(req.headers.get("cf-connecting-ip") || "x")) return json({ ok: false, err: "Too many tries. Wait a minute." }, 429);
      const name = String(b.name || "").trim(), pw = String(b.pass || ""), lname = name.toLowerCase();
      if (!NAME_RE.test(name)) return json({ ok: false, err: "Names are 3 to 14 letters, numbers or underscores." });
      if (pw.length < 6 || pw.length > 64) return json({ ok: false, err: "Passwords are 6 to 64 characters." });
      if (this.rate("rcv:" + lname, 5)) return json({ ok: false, err: "Too many tries for that name. Wait a minute." }, 429);
      const row = this.one("SELECT h FROM recov WHERE lname=?", lname), bad = { ok: false, err: "That name and recovery code do not match." };
      if (!row || row.h !== await sha("rc:" + normRec(b.code))) return json(bad);
      const salt = hex(crypto.getRandomValues(new Uint8Array(16)));
      this.sql.exec("UPDATE accounts SET salt=?, pw=? WHERE lname=?", salt, await hashPw(pw, salt), lname);
      this.sql.exec("DELETE FROM sessions WHERE lname=?", lname);   // every other phone is signed out
      const code = makeRecCode(); this.sql.exec("INSERT OR REPLACE INTO recov VALUES (?,?,?)", lname, await sha("rc:" + normRec(code)), Date.now());   // a used code is replaced
      return json({ ok: true, name: this.nameOf(lname), token: await this.newToken(lname), code });
    }
    if (p === "/auth/rename") {   // change the account's name: 3 to 14 letters, numbers or underscores, and never one that is taken (any capitalisation)
      if (this.limited(req.headers.get("cf-connecting-ip") || "x")) return json({ ok: false, err: "Too many tries. Wait a minute." }, 429);
      const s = this.one("SELECT lname FROM sessions WHERE th=?", await sha(String(b.token || ""))); if (!s) return json({ ok: false, auth: true, err: "Please sign in again." }, 401);
      const nm = String(b.name || "").trim(); if (!NAME_RE.test(nm)) return json({ ok: false, err: "3 to 14 letters, numbers or underscores." });
      const old = s.lname, nl = nm.toLowerCase();
      if (nl !== old) {
        if (this.one("SELECT 1 AS x FROM accounts WHERE lname=?", nl)) return json({ ok: false, taken: true, err: "That name is already taken." });
        for (const t of ["accounts", "sessions", "profiles", "pbak", "credit", "flags", "oauth", "pend", "vt", "recov"]) this.sql.exec(`UPDATE ${t} SET lname=? WHERE lname=?`, nl, old);
        for (const [t, c] of [["friends", "a"], ["friends", "b"], ["reqs", "frm"], ["reqs", "too"], ["invites", "frm"], ["invites", "too"], ["blocks", "a"], ["blocks", "b"], ["reports", "frm"], ["reports", "about"]]) this.sql.exec(`UPDATE ${t} SET ${c}=? WHERE ${c}=?`, nl, old);
      }
      this.sql.exec("UPDATE accounts SET name=? WHERE lname=?", nm, nl); return json({ ok: true, name: nm });
    }
    if (p === "/_blk") return json({ blocked: !!this.one("SELECT 1 AS x FROM blocks WHERE (a=? AND b=?) OR (a=? AND b=?)", String(b.a || ""), String(b.b || ""), String(b.b || ""), String(b.a || "")) });
    if (p === "/log") {   // client error reports: version, message, browser. No account, no save data.
      if (this.rate("l" + (req.headers.get("cf-connecting-ip") || "x"), 10)) return json({ ok: true });
      this.sql.exec("INSERT INTO errs VALUES (?,?,?,?)", Date.now(), String(b.v || "").slice(0, 20), String(b.msg || "").slice(0, 300), String(b.ua || "").slice(0, 120));
      this.sql.exec("DELETE FROM errs WHERE at < (SELECT MIN(at) FROM (SELECT at FROM errs ORDER BY at DESC LIMIT 500))"); return json({ ok: true });
    }
    if (p === "/lb" || p === "/profile/view") {   // the ranked leaderboard and a public look at one player; both need a sign-in and only expose a fixed set of fields
      if (this.rate("v" + (req.headers.get("cf-connecting-ip") || "x"), 40)) return json({ ok: false, err: "Slow down a little." }, 429);
      const s = this.one("SELECT lname FROM sessions WHERE th=?", await sha(String(b.token || ""))); if (!s) return json({ ok: false, auth: true, err: "Please sign in again." }, 401);
      const num = (x) => (Number.isFinite(x) ? x : 0), cid = (x) => (typeof x === "string" && x in CARDS ? x : "");
      const pub = (lname, data, at) => { let o = {}; try { o = JSON.parse(data) || {}; } catch (_) {} return { name: this.nameOf(lname), lv: num(o.lv), pts: num(o.rank && o.rank.pts), tier: num(o.rank && o.rank.tierBest), wins: num(o.wins), plays: num(o.plays), cards: Object.values(o.own || {}).filter((n) => n > 0).length, avatar: cid(o.avatar), title: typeof o.title === "string" ? o.title.slice(0, 20) : "", frame: typeof o.frame === "string" ? o.frame.slice(0, 10) : "", binder: Array.isArray(o.binder) ? o.binder.map(cid).filter(Boolean).slice(0, 6) : [], seen: at || 0 }; };
      const blk = (a, c) => !!this.one("SELECT 1 AS x FROM blocks WHERE (a=? AND b=?) OR (a=? AND b=?)", a, c, c, a);
      if (p === "/profile/view") {
        const other = String(b.name || "").toLowerCase(); const acc = other && this.one("SELECT lname FROM accounts WHERE lname=?", other); if (!acc || blk(s.lname, other)) return json({ ok: false, err: "No player with that name." });
        const row = this.one("SELECT data, at FROM profiles WHERE lname=?", other); const pr = row ? pub(other, row.data, row.at) : { name: this.nameOf(other), lv: 1, pts: 0, tier: 0, wins: 0, plays: 0, cards: 0, avatar: "", title: "", frame: "", binder: [], seen: 0 };
        return json({ ok: true, p: pr, me: other === s.lname, friend: !!this.one("SELECT 1 AS x FROM friends WHERE a=? AND b=?", s.lname, other), online: this.online(other) });
      }
      const now = Date.now(); if (!this.lbc || now - this.lbc.at > 30000) {
        const rows = this.all("SELECT lname, data, at FROM profiles WHERE json_extract(data, '$.rank.pts') IS NOT NULL AND (COALESCE(json_extract(data, '$.rank.w'), 0) + COALESCE(json_extract(data, '$.rank.l'), 0)) >= 1 ORDER BY CAST(json_extract(data, '$.rank.pts') AS INTEGER) DESC LIMIT 25");
        this.lbc = { at: now, rows: rows.map((r) => ({ l: r.lname, p: pub(r.lname, r.data, r.at) })) };
      }
      const mine = this.one("SELECT data FROM profiles WHERE lname=?", s.lname); let mp = 0; try { mp = num((JSON.parse(mine.data).rank || {}).pts); } catch (_) {}
      const ahead = (this.one("SELECT COUNT(*) AS n FROM profiles WHERE CAST(json_extract(data, '$.rank.pts') AS INTEGER) > ? AND (COALESCE(json_extract(data, '$.rank.w'), 0) + COALESCE(json_extract(data, '$.rank.l'), 0)) >= 1", mp) || { n: 0 }).n;
      return json({ ok: true, rows: this.lbc.rows.filter((r) => !blk(s.lname, r.l)).map((r) => r.p), you: mine ? { pts: mp, rank: ahead + 1 } : null });
    }
    if (p === "/_who") { const s = this.one("SELECT lname FROM sessions WHERE th=?", await sha(String(b.token || ""))); return json(s ? { ok: true, lname: s.lname, name: this.nameOf(s.lname) } : { ok: false }); }
    if (p === "/_deck") { const why = this.deckWhy(String(b.lname || ""), b.deck); return json(why ? { ok: false, why } : { ok: true }); }
    if (p === "/_credit") { this.credit(String(b.lname || ""), String(b.kind || "online"), b.win === true ? true : b.win === false ? false : null, ""); return json({ ok: true }); }
    if (p === "/match/start" || p === "/match/submit") {
      const s = this.one("SELECT lname FROM sessions WHERE th=?", await sha(String(b.token || ""))); if (!s) return json({ ok: false, auth: true, err: "Please sign in again." }, 401);
      const now = Date.now();
      if (p === "/match/start") {
        if (this.rate("ms" + s.lname, 12)) return json({ ok: false, err: "Too many fights started. Wait a minute." });
        if (String(b.ver || "") !== SIM_VER) return json({ ok: false, refused: true, err: STALE });
        const m = b.mode || {}, kind = String(m.kind || ""); let level, foe, opp = 0, key = "", boss = { core: 0, eMul: 0 };
        const cur = this.one("SELECT data FROM profiles WHERE lname=?", s.lname); let o = {}; try { o = cur ? JSON.parse(cur.data) || {} : {}; } catch (_) {}
        if (kind === "practice") { level = [0, 1, 2].includes(m.level) ? m.level : 1; foe = SIM.ckAiDeck(level, typeof m.arch === "string" && SIM.ARCH[m.arch] ? m.arch : undefined); }
        else if (kind === "camp") {
          const ch = m.ch, k = m.k; if (!Number.isInteger(ch) || !Number.isInteger(k) || ch < 0 || ch >= SIM.CAMP.length || k < 0 || k >= SIM.CAMP[ch].foes.length) return json({ ok: false, err: "Unknown stage." });
          const vt = this.vinit(s.lname), cl = Object.assign({}, (o.camp && o.camp.cl) || {}); for (const x of vt.keys) cl[x] = true;
          if (!(ch === 0 && k === 0) && !cl[k === 0 ? (ch - 1) + "-" + (SIM.CAMP[ch - 1].foes.length - 1) : ch + "-" + (k - 1)]) return json({ ok: false, err: "That stage is still locked." });
          level = SIM.campLevel(ch, k); foe = SIM.campDeck(ch, k); boss = SIM.campBoss(k, ch); key = ch + "-" + k;
        } else if (kind === "ranked") { const pts = Number.isFinite(o.rank && o.rank.pts) ? o.rank.pts : 800; level = SIM.rankLevel(pts); foe = SIM.ckAiDeck(level); opp = Math.max(400, pts + Math.round((Math.random() * 2 - 1) * 120)); }
        else return json({ ok: false, err: "Unknown mode." });
        const mid = hex(crypto.getRandomValues(new Uint8Array(12))), seed = crypto.getRandomValues(new Uint32Array(1))[0] >>> 1;
        this.sql.exec("DELETE FROM pend WHERE lname=? AND (at<? OR mid NOT IN (SELECT mid FROM pend WHERE lname=? ORDER BY at DESC LIMIT 3))", s.lname, now - 7200000, s.lname);
        this.sql.exec("INSERT INTO pend VALUES (?,?,?,?)", mid, s.lname, now, JSON.stringify({ kind, level, foe, opp, key, boss, seed, ver: SIM_VER }));
        return json({ ok: true, mid, seed, level, foe, opp });
      }
      const row = this.one("SELECT at, j FROM pend WHERE mid=? AND lname=?", String(b.mid || ""), s.lname); if (!row) return json({ ok: false, gone: true, err: "The server does not know that fight." });
      this.sql.exec("DELETE FROM pend WHERE mid=?", String(b.mid));
      let pm; try { pm = JSON.parse(row.j); } catch (_) { return json({ ok: false, bad: true, err: "Bad fight record." }); }
      if (pm.ver !== SIM_VER) return json({ ok: false, gone: true, err: STALE });
      const why = this.deckWhy(s.lname, b.deck); if (why) return json({ ok: false, bad: true, err: why });
      if (b.turn) {   // a turn-based fight: the commands are [k, i, t, b, l] in order, and the server plays the opponent itself
        const TK = ["atk", "skill", "unplan", "swap", "draw", "play", "end"], tq = Array.isArray(b.q) && b.q.length <= 800 ? b.q : null;
        if (!tq || !tq.every((c) => Array.isArray(c) && c.length === 5 && TK.includes(c[0]) && c.slice(1).every((x) => x == null || (Number.isInteger(x) && x >= 0 && x < 100)))) return json({ ok: false, bad: true, err: "Bad command list." });
        let T; try { T = SIM.tuReplay(b.deck, pm.foe, pm.level, pm.seed, pm.kind, pm.boss, tq); } catch (_) { T = null; }
        if (!T) return json({ ok: false, bad: true, err: "The fight could not be re-run." });
        if (now - row.at < T.round * 2500) return json({ ok: false, bad: true, err: "The fight was reported faster than it can be played." });
        this.credit(s.lname, pm.kind, T.winner === 0 ? true : T.winner === -1 ? null : false, pm.key);
        return json({ ok: true, winner: T.winner, ticks: T.round });
      }
      const q = cleanQ(b.q, [0]); if (!q) return json({ ok: false, bad: true, err: "Bad command list." });
      let A; try { A = simRun(b.deck, pm.foe, [2, pm.level], pm.seed, pm.kind, pm.boss, q, true); } catch (_) { return json({ ok: false, bad: true, err: "The fight could not be re-run." }); }
      if (!A.over) return json({ ok: false, bad: true, err: "The fight did not finish." });
      if (q.length > 20 + A.tick * 1.5) return json({ ok: false, bad: true, err: "Too many commands for one fight." });
      if (now - row.at < A.tick * 100 / 3 * 0.85) return json({ ok: false, bad: true, err: "The fight was reported faster than it can be played." });
      const win = A.winner === 0 ? true : A.winner === -1 ? null : false; this.credit(s.lname, pm.kind, win, pm.key);
      return json({ ok: true, winner: A.winner, ticks: A.tick });
    }
    if (p === "/profile/get" || p === "/profile/put") {   // the saved game: the server keeps it, the phone keeps a cache
      const s = this.one("SELECT lname FROM sessions WHERE th=?", await sha(String(b.token || ""))); if (!s) return json({ ok: false, auth: true, err: "Please sign in again." }, 401);
      const cur = this.one("SELECT rev, data FROM profiles WHERE lname=?", s.lname);
      if (p === "/profile/get") { let d = cur ? cur.data : null; if (d) { try { d = JSON.stringify(dropGone(JSON.parse(d))); } catch (_) {} } return json({ ok: true, rev: cur ? cur.rev : 0, data: d }); }
      const now = Date.now(), last = this.lastPut.get(s.lname) || 0; if (now - last < 1500) return json({ ok: false, slow: true });
      const data = typeof b.data === "string" ? b.data : ""; if (!data || data.length > 400000) return json({ ok: false, err: "Save too large." }, 413);
      let o; try { o = JSON.parse(data); } catch (_) { return json({ ok: false, err: "Bad save." }, 400); }
      if (!o || typeof o !== "object" || Array.isArray(o) || typeof o.own !== "object") return json({ ok: false, err: "Bad save." }, 400);
      dropGone(o);
      if (cur) { let oldS = null; try { oldS = JSON.parse(cur.data); } catch (_) {} if (oldS) { for (const k of ["pools", "vars", "fp", "ddn", "pulls"]) { if (oldS[k] !== undefined) o[k] = oldS[k]; else delete o[k]; } if (oldS.intro && oldS.intro.free) o.intro = Object.assign({}, o.intro || {}, { free: 1 }); } }   // server-owned fields
      const have = cur ? cur.rev : 0; if ((+b.base || 0) !== have && !b.force) return json({ ok: false, conflict: true, rev: have });
      let oldO = null; if (cur) { try { oldO = dropGone(JSON.parse(cur.data)); } catch (_) {} }
      const curAt = cur ? (this.one("SELECT at FROM profiles WHERE lname=?", s.lname) || {}).at || now : now, cj = this.one("SELECT j FROM credit WHERE lname=?", s.lname);
      let c0 = null; try { c0 = cj ? JSON.parse(cj.j) : null; } catch (_) {}
      const gr = guardProfile(oldO, o, Math.max(0, (now - curAt) / 1000), c0);
      let vt = this.vget(s.lname); if (!vt && cur) vt = this.vbase(oldO);
      if (!gr.why && vt) gr.why = this.vwhy(vt, o);
      if (gr.why) { this.sql.exec("INSERT INTO flags VALUES (?,?,?)", s.lname, now, gr.why); return json({ ok: false, rejected: true, why: gr.why, rev: have, data: oldO ? JSON.stringify(oldO) : null }); }
      this.sql.exec("INSERT OR REPLACE INTO credit VALUES (?,?)", s.lname, JSON.stringify(gr.credit));
      if (!this.vget(s.lname)) this.vput(s.lname, vt || this.vbase(o));
      const rev = have + 1; this.lastPut.set(s.lname, now); if (this.lastPut.size > 500) this.lastPut.clear();
      if (cur) { this.sql.exec("INSERT OR REPLACE INTO pbak VALUES (?,?,?,?)", s.lname, have, cur.data, now); for (const o2 of this.all("SELECT rev FROM pbak WHERE lname=? ORDER BY rev DESC", s.lname).slice(8)) this.sql.exec("DELETE FROM pbak WHERE lname=? AND rev=?", s.lname, o2.rev); }
      this.sql.exec("INSERT OR REPLACE INTO profiles VALUES (?,?,?,?)", s.lname, rev, JSON.stringify(o), now);
      return json({ ok: true, rev });
    }
    if (p === "/summon") {   // SERVER SUMMONS (2026-12): the phone asks, the server rolls the cards with its own dice, takes the price from its own copy of the save and returns the new save
      const se = this.one("SELECT lname FROM sessions WHERE th=?", await sha(String(b.token || ""))); if (!se) return json({ ok: false, auth: true, err: "Please sign in again." }, 401);
      if (this.rate("sum:" + se.lname, 30)) return json({ ok: false, err: "Too many summons at once. Wait a moment." });
      const cur = this.one("SELECT rev, data FROM profiles WHERE lname=?", se.lname); if (!cur) return json({ ok: false, err: "Your account has no saved game yet." });
      if ((+b.base || 0) !== cur.rev) return json({ ok: false, conflict: true, rev: cur.rev, err: "Your save changed on another phone. Try again." });
      let o; try { o = dropGone(JSON.parse(cur.data)); } catch (_) { return json({ ok: false, err: "Saved game unreadable." }); }
      const n = b.n === 10 ? 10 : 1, plan = b.plan === "deal" || b.plan === "intro" ? b.plan : "pay", E = SIM.ECON, now = Date.now();
      let pool = SIM.poolByKey(String(b.key || "")); if (!pool || pool.key !== String(b.key || "")) return json({ ok: false, err: "That summon is not on offer any more." });
      o.coins = +o.coins || 0; o.gems = +o.gems || 0; o.own = o.own || {}; o.pools = o.pools || {}; o.vars = o.vars || {}; o.intro = o.intro || {};
      let coins = 0, gems = 0, free = false;
      if (plan === "intro") {   // the welcome summon: one free ten-summon of Premium, once per account
        if (o.intro.free) return json({ ok: false, err: "The welcome summon was already used." }); pool = SIM.poolByKey("prem"); o.intro.free = 1;
      } else if (plan === "deal") {   // the daily deal: one discounted ten-summon a day (EST days, like the phone)
        const day = SIM.dayNo(), pools = SIM.activePools().filter((q) => q.key !== "std" && q.cost && q.cost.gems), dp = pools[day % pools.length];
        if (!dp || dp.key !== pool.key || n !== 10) return json({ ok: false, err: "That is not today's deal." }); if (o.ddn === day) return json({ ok: false, err: "Today's deal was already used." });
        gems = Math.max(1, Math.ceil(dp.cost.gems * (E.multi - 1) * (1 - 0.3))); o.ddn = day;
      } else if (pool.key === "std") {
        if (!o.fp) o.fp = { n: 1, t: now }; while (o.fp.n < SIM.PACK.freeMax && now - o.fp.t >= SIM.PACK.freeEvery) { o.fp.n++; o.fp.t += SIM.PACK.freeEvery; } if (o.fp.n >= SIM.PACK.freeMax) o.fp.t = now;
        if (n === 1 && o.fp.n >= 1) { free = true; o.fp.n--; if (o.fp.n === SIM.PACK.freeMax - 1) o.fp.t = now; } else coins = pool.cost.coins * (n >= E.multi ? n - 1 : n);
      } else gems = (pool.cost.gems || 0) * (n >= E.multi ? n - 1 : n);
      if (o.coins < coins) return json({ ok: false, err: "Not enough coins." }); if (o.gems < gems) return json({ ok: false, err: "Not enough gems." });
      o.coins -= coins; o.gems -= gems;
      const rnd = () => crypto.getRandomValues(new Uint32Array(1))[0] / 4294967296, res = [];
      for (let k = 0; k < n; k++) {
        const st = (o.pools[pool.id] = o.pools[pool.id] || { pity: 0, miss: false }); o.pulls = (+o.pulls || 0) + 1;
        for (const c of SIM.rollSummon(pool, st, rnd)) {
          const v = SIM.rollVariant(rnd), have = o.own[c.id] || 0; let r;
          if (have >= 3) { const d = E.sell[c.ex ? 6 : c.lv]; o.coins += d; r = { dup: true, coins: d }; } else { o.own[c.id] = have + 1; r = { isNew: have === 0 }; }
          let nv = false; if (v) { const a = (o.vars[c.id] = o.vars[c.id] || []); if (!a.includes(v)) { a.push(v); nv = true; } }
          res.push({ id: c.id, r, v, nv });
        }
      }
      const rev = cur.rev + 1, data = JSON.stringify(o);
      this.sql.exec("INSERT OR REPLACE INTO pbak VALUES (?,?,?,?)", se.lname, cur.rev, cur.data, now);
      this.sql.exec("INSERT OR REPLACE INTO profiles VALUES (?,?,?,?)", se.lname, rev, data, now);
      return json({ ok: true, rev, data, res, pool: pool.key, free, coins, gems });
    }
    if (p === "/auth/link" || p === "/auth/linked") {   // attach a Google sign-in to the account that is signed in now (so the same progress opens with either)
      const s = this.one("SELECT lname FROM sessions WHERE th=?", await sha(String(b.token || ""))); if (!s) return json({ ok: false, auth: true, err: "Please sign in again." }, 401);
      if (p === "/auth/linked") return json({ ok: true, google: !!this.one("SELECT 1 AS x FROM oauth WHERE provider='google' AND lname=?", s.lname) });
      if (this.limited(req.headers.get("cf-connecting-ip") || "x")) return json({ ok: false, err: "Too many tries. Wait a minute." }, 429);
      const aud = this.env.GOOGLE_CLIENT_ID; if (!aud) return json({ ok: false, err: "That sign-in is not set up yet." });
      let pay; try { pay = await verifyIdToken("google", b.idToken, aud); } catch (_) { return json({ ok: false, err: "Could not verify that sign-in. Try again." }); }
      const sb = String(pay.sub), taken = this.one("SELECT lname FROM oauth WHERE provider='google' AND sub=?", sb);
      if (taken) return json({ ok: false, err: taken.lname === s.lname ? "This Google account is already linked here." : "That Google account already belongs to another player." });
      if (this.one("SELECT 1 AS x FROM oauth WHERE provider='google' AND lname=?", s.lname)) return json({ ok: false, err: "A Google account is already linked. Unlink is not available yet." });
      this.sql.exec("INSERT INTO oauth VALUES (?,?,?)", "google", sb, s.lname); return json({ ok: true });
    }
    if (p === "/auth/oauth") {
      if (this.limited(req.headers.get("cf-connecting-ip") || "x")) return json({ ok: false, err: "Too many tries. Wait a minute." }, 429);
      const prov = String(b.provider || ""), aud = prov === "google" ? this.env.GOOGLE_CLIENT_ID : prov === "apple" ? this.env.APPLE_CLIENT_ID : "";
      if (!aud) return json({ ok: false, err: "That sign-in is not set up yet." });
      let pay; try { pay = await verifyIdToken(prov, b.idToken, aud); } catch (_) { return json({ ok: false, err: "Could not verify that sign-in. Try again." }); }
      const sb = String(pay.sub); let row = this.one("SELECT lname FROM oauth WHERE provider=? AND sub=?", prov, sb);
      if (!row) {   // first time with this Google / Apple account: it needs a game name
        const name = String(b.name || "").trim(); if (!name) return json({ ok: false, needName: true });
        if (!NAME_RE.test(name)) return json({ ok: false, needName: true, err: "Names are 3 to 14 letters, numbers or underscores." });
        const ln = name.toLowerCase(); if (this.one("SELECT 1 AS x FROM accounts WHERE lname=?", ln)) return json({ ok: false, needName: true, err: "That name is taken." });
        this.sql.exec("INSERT INTO accounts VALUES (?,?,?,?,?)", ln, name, hex(crypto.getRandomValues(new Uint8Array(16))), "!", Date.now());   // no password: "!" never matches a hash
        this.sql.exec("INSERT INTO oauth VALUES (?,?,?)", prov, sb, ln); row = { lname: ln };
      }
      return json({ ok: true, name: this.nameOf(row.lname), token: await this.newToken(row.lname) });
    }
    if (p !== "/auth/signup" && p !== "/auth/login") return json({ ok: false, err: "not found" }, 404);
    if (this.limited(req.headers.get("cf-connecting-ip") || "x")) return json({ ok: false, err: "Too many tries. Wait a minute." }, 429);
    const name = String(b.name || "").trim(), pw = String(b.pass || "");
    if (!NAME_RE.test(name)) return json({ ok: false, err: "Names are 3 to 14 letters, numbers or underscores." });
    if (pw.length < 6 || pw.length > 64) return json({ ok: false, err: "Passwords are 6 to 64 characters." });
    const lname = name.toLowerCase();
    if (p === "/auth/signup") {
      if (this.one("SELECT 1 AS x FROM accounts WHERE lname=?", lname)) return json({ ok: false, err: "That name is taken." });
      const salt = hex(crypto.getRandomValues(new Uint8Array(16)));
      this.sql.exec("INSERT INTO accounts VALUES (?,?,?,?,?)", lname, name, salt, await hashPw(pw, salt), Date.now());
      return json({ ok: true, name, token: await this.newToken(lname) });
    }
    const a = this.one("SELECT * FROM accounts WHERE lname=?", lname);
    if (!a || a.pw !== await hashPw(pw, a.salt)) return json({ ok: false, err: "Wrong name or password." });
    return json({ ok: true, name: a.name, token: await this.newToken(lname) });
  }
  async newToken(lname) {
    const t = hex(crypto.getRandomValues(new Uint8Array(24)));
    this.sql.exec("INSERT INTO sessions VALUES (?,?,?)", await sha(t), lname, Date.now());
    const old = this.all("SELECT th FROM sessions WHERE lname=? ORDER BY created DESC", lname);   // keep the six newest devices
    for (const o of old.slice(6)) this.sql.exec("DELETE FROM sessions WHERE th=?", o.th);
    return t;
  }
  async connect(req, url) {
    const pair = upgrade(req); if (!pair) return new Response("expected websocket", { status: 426 });
    const s = this.one("SELECT lname FROM sessions WHERE th=?", await sha(url.searchParams.get("token") || ""));
    const [client, server] = Object.values(pair);
    if (!s) { server.accept(); server.send(JSON.stringify({ t: "auth" })); server.close(4001, "auth"); return new Response(null, { status: 101, webSocket: client }); }
    const a = this.one("SELECT name FROM accounts WHERE lname=?", s.lname);
    this.state.acceptWebSocket(server); server.serializeAttachment({ lname: s.lname, name: a.name });
    for (const o of this.state.getWebSockets()) if (o !== server && o.deserializeAttachment()?.lname === s.lname) { try { o.send(JSON.stringify({ t: "other" })); o.close(1000, "other device"); } catch (_) {} }
    this.sendState(server, s.lname); this.presence(s.lname);
    return new Response(null, { status: 101, webSocket: client });
  }
  socketsOf(lname) { return this.state.getWebSockets().filter(w => { try { return w.readyState === 1 && w.deserializeAttachment()?.lname === lname; } catch (_) { return false; } }); }
  online(lname) { return this.socketsOf(lname).length > 0; }
  nameOf(lname) { const a = this.one("SELECT name FROM accounts WHERE lname=?", lname); return a ? a.name : lname; }
  sendTo(lname, o) { const m = JSON.stringify(o); for (const w of this.socketsOf(lname)) { try { w.send(m); } catch (_) {} } }
  sendState(ws, lname) {
    const friends = this.all("SELECT b FROM friends WHERE a=?", lname).map(f => ({ name: this.nameOf(f.b), online: this.online(f.b) })).sort((x, y) => (y.online - x.online) || x.name.localeCompare(y.name));
    const reqs = this.all("SELECT frm FROM reqs WHERE too=?", lname).map(r => this.nameOf(r.frm));
    const now = Date.now(), inv = this.all("SELECT frm FROM invites WHERE too=? AND at>?", lname, now - INVITE_TTL).map(r => this.nameOf(r.frm));
    const blocked = this.all("SELECT b FROM blocks WHERE a=?", lname).map(r => this.nameOf(r.b)).sort();
    try { ws.send(JSON.stringify({ t: "state", me: this.nameOf(lname), friends, reqs, invites: inv, blocked })); } catch (_) {}
  }
  pushState(lname) { for (const w of this.socketsOf(lname)) this.sendState(w, lname); }
  presence(lname) { for (const f of this.all("SELECT b FROM friends WHERE a=?", lname)) this.pushState(f.b); }
  webSocketMessage(ws, raw) {
    if (typeof raw !== "string" || raw.length > 2048) return;
    let m; try { m = JSON.parse(raw); } catch (_) { return; }
    const me = ws.deserializeAttachment(); if (!me) return;
    const lname = me.lname, other = String(m.name || m.to || m.from || "").toLowerCase(), tell = (msg) => { try { ws.send(JSON.stringify({ t: "msg", m: msg })); } catch (_) {} };
    const exists = other && other !== lname && this.one("SELECT 1 AS x FROM accounts WHERE lname=?", other), friends = (a, b) => !!this.one("SELECT 1 AS x FROM friends WHERE a=? AND b=?", a, b);
    switch (m.t) {
      case "ping": try { ws.send('{"t":"pong"}'); } catch (_) {} return;
      case "block": {   // a blocked player cannot add or challenge you, and any friendship, request or invite between you ends
        if (!exists) return;
        this.sql.exec("INSERT OR IGNORE INTO blocks VALUES (?,?)", lname, other);
        this.sql.exec("DELETE FROM friends WHERE (a=? AND b=?) OR (a=? AND b=?)", lname, other, other, lname);
        this.sql.exec("DELETE FROM reqs WHERE (frm=? AND too=?) OR (frm=? AND too=?)", lname, other, other, lname);
        this.sql.exec("DELETE FROM invites WHERE (frm=? AND too=?) OR (frm=? AND too=?)", lname, other, other, lname);
        this.sendTo(other, { t: "invite_gone", from: me.name }); this.pushState(lname); this.pushState(other); return tell(this.nameOf(other) + " is blocked.");
      }
      case "unblock": this.sql.exec("DELETE FROM blocks WHERE a=? AND b=?", lname, other); this.pushState(lname); return;
      case "report": {   // stored for review; one report per player per hour, ten a day
        if (!exists) return; const now = Date.now();
        if (this.one("SELECT 1 AS x FROM reports WHERE frm=? AND about=? AND at>?", lname, other, now - 3600000)) return tell("You already reported this player. Thank you.");
        if ((this.one("SELECT COUNT(*) AS n FROM reports WHERE frm=? AND at>?", lname, now - 86400000) || {}).n >= 10) return tell("Too many reports today.");
        this.sql.exec("INSERT INTO reports VALUES (?,?,?,?)", lname, other, now, String(m.why || "").slice(0, 120)); return tell("Report sent. Thank you.");
      }
      case "friend_add":
        if (!exists) return tell("No player with that name.");
        if (this.one("SELECT 1 AS x FROM blocks WHERE a=? AND b=?", lname, other)) return tell("You blocked this player. Unblock them first.");
        if (this.one("SELECT 1 AS x FROM blocks WHERE a=? AND b=?", other, lname)) return tell("No player with that name.");
        if (friends(lname, other)) return tell("Already friends.");
        if (this.one("SELECT 1 AS x FROM reqs WHERE frm=? AND too=?", other, lname)) { this.makeFriends(lname, other); return tell("You are now friends with " + this.nameOf(other) + "."); }
        this.sql.exec("INSERT OR IGNORE INTO reqs VALUES (?,?)", lname, other); this.pushState(other); return tell("Friend request sent to " + this.nameOf(other) + ".");
      case "friend_accept":
        if (this.one("SELECT 1 AS x FROM reqs WHERE frm=? AND too=?", other, lname)) this.makeFriends(lname, other); return;
      case "friend_decline": this.sql.exec("DELETE FROM reqs WHERE frm=? AND too=?", other, lname); this.pushState(lname); return;
      case "friend_remove": this.sql.exec("DELETE FROM friends WHERE (a=? AND b=?) OR (a=? AND b=?)", lname, other, other, lname); this.pushState(lname); this.pushState(other); return;
      case "invite": {
        if (!exists || !friends(lname, other)) return tell("You can only challenge friends.");
        if (!this.online(other)) return this.sendTo(lname, { t: "invite_fail", name: this.nameOf(other), why: "offline" });
        this.sql.exec("INSERT OR REPLACE INTO invites VALUES (?,?,?)", lname, other, Date.now());
        this.sendTo(other, { t: "invite", from: me.name }); return;
      }
      case "invite_cancel": this.sql.exec("DELETE FROM invites WHERE frm=? AND too=?", lname, other); this.sendTo(other, { t: "invite_gone", from: me.name }); return;
      case "invite_decline": case "invite_busy": {
        const had = this.one("SELECT 1 AS x FROM invites WHERE frm=? AND too=?", other, lname); this.sql.exec("DELETE FROM invites WHERE frm=? AND too=?", other, lname);
        if (had) this.sendTo(other, { t: "invite_fail", name: me.name, why: m.t === "invite_busy" ? "busy" : "declined" }); return;
      }
      case "invite_accept": {
        const inv = this.one("SELECT at FROM invites WHERE frm=? AND too=?", other, lname); this.sql.exec("DELETE FROM invites WHERE frm=? AND too=?", other, lname);
        if (!inv || Date.now() - inv.at > INVITE_TTL || !this.online(other)) return this.sendTo(lname, { t: "invite_fail", name: this.nameOf(other), why: "expired" });
        const room = roomCode(6); this.sendTo(other, { t: "go", room, with: me.name }); this.sendTo(lname, { t: "go", room, with: this.nameOf(other) }); return;
      }
    }
  }
  makeFriends(a, b) {
    this.sql.exec("INSERT OR IGNORE INTO friends VALUES (?,?)", a, b); this.sql.exec("INSERT OR IGNORE INTO friends VALUES (?,?)", b, a);
    this.sql.exec("DELETE FROM reqs WHERE (frm=? AND too=?) OR (frm=? AND too=?)", a, b, b, a); this.pushState(a); this.pushState(b);
  }
  webSocketClose(ws) { this.gone(ws); }
  webSocketError(ws) { this.gone(ws); }
  gone(ws) {
    try { ws.close(); } catch (_) {}
    let me = null; try { me = ws.deserializeAttachment(); } catch (_) {}
    if (me && !this.online(me.lname)) { this.sql.exec("DELETE FROM invites WHERE frm=?", me.lname); this.presence(me.lname); }
  }
}
