// GFerryGoon TikFinity Windows companion (Node.js 22+, no dependencies).
// Observation only unless --send is explicitly set and LIVE evidence is configured.
import fs from "node:fs";
import path from "node:path";
import os from "node:os";
import { pathToFileURL } from "node:url";

export const WS_URL = "ws://127.0.0.1:21213/";
export const buildRelay = (room, clock = Date.now) => ({ version: 1, event: "tiktok_live_start", creator: "gferrygoon", room_id: room, observed_at: Math.floor(clock() / 1000) });
const HANDLE = "gferrygoon";
const BLOCKED = new Set(("config configuration settings connected disconnected websocketconnected websocketdisconnected ready welcome handshake hello ping pong error chat comment comments gift like likes follow share subscribe subscription roomuser member join social emote envelope questionnew liveintro streamend streamended livestreamend livestreamended liveend roomend roomended").split(" "));
const VALID_PATH = /^[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*$/;
const VALID_ROOM = /^[0-9]{5,25}$/;
const norm = value => typeof value === "string" && /^[A-Za-z0-9_-]{1,80}$/.test(value) ? value.toLowerCase().replace(/[^a-z0-9]/g, "") : "";
const object = value => value !== null && typeof value === "object" && !Array.isArray(value);
const own = (value, key) => object(value) && Object.hasOwn(value, key);
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));

export function field(value, dotted) {
  if (!VALID_PATH.test(dotted || "")) return undefined;
  for (const key of dotted.split(".")) {
    if (!own(value, key)) return undefined;
    value = value[key];
  }
  return value;
}
// JSON number room IDs beyond IEEE-754 precision are never trustworthy.
export function roomKey(value) {
  if (typeof value === "number" && Number.isSafeInteger(value)) value = String(value);
  return typeof value === "string" && VALID_ROOM.test(value) ? value : null;
}
export function eventName(record) {
  return object(record) && own(record, "event") ? norm(record.event) : "";
}
export function frames(raw) {
  try {
    if (typeof raw !== "string") raw = Buffer.from(raw).toString("utf8");
    if (Buffer.byteLength(raw) > 1024 * 1024) return [];
    const value = JSON.parse(raw);
    return (Array.isArray(value) ? value : [value]).filter(object);
  } catch { return []; }
}
export function diagnostic(record) {
  const event = eventName(record);
  const paths = [];
  // Config frames can contain action definitions, not LIVE evidence.
  if (event === "config" || event === "configuration" || event === "settings") {
    return "event=" + event + "; configuration only";
  }
  function visit(node, prefix = "", depth = 0) {
    if (depth > 6 || !object(node)) return;
    for (const [key, value] of Object.entries(node).slice(0, 100)) {
      if (!/^[A-Za-z_][A-Za-z0-9_]{0,48}$/.test(key)) continue;
      const location = prefix ? prefix + "." + key : key;
      const k = norm(key);
      if (["roomid", "liveroomid"].includes(k) && roomKey(value)) {
        paths.push(location + "=<room id>");
      } else if (["uniqueid", "username", "owner", "creator", "host", "displayid", "ownerusername", "handle"].includes(k)
          && typeof value === "string" && value.replace(/^@/, "").toLowerCase() === HANDLE) {
        paths.push(location + "=<expected creator handle>");
      }
      if (object(value)) visit(value, location, depth + 1);
    }
  }
  visit(record);
  // Only schema key paths and exact expected creator presence; no raw room ID,
  // usernames, config actions, comments, gift descriptions or other values.
  return "event=" + (event || "<unknown>") + "; " + (paths.join(", ") || "no matching room/creator fields");
}

export function validWebhook(url) {
  try {
    const parsed = new URL(url);
    return parsed.protocol === "https:" && parsed.host === "discord.com" &&
      parsed.username === "" && parsed.password === "" &&
      /^\/api\/(?:v10\/)?webhooks\/[0-9]+\/[A-Za-z0-9_-]+$/.test(parsed.pathname) &&
      !parsed.search && !parsed.hash;
  } catch { return false; }
}
export class Config {
  constructor(env = process.env, sending = false) {
    this.sending = sending;
    this.start = new Set((env.TIKFINITY_VERIFIED_LIVE_START_EVENTS || "").split(",").map(norm).filter(Boolean));
    if ([...this.start].some(x => BLOCKED.has(x))) throw new Error("Invalid configured LIVE start");
    this.roomPath = env.TIKFINITY_ROOM_ID_PATH || "";
    this.creatorPath = env.TIKFINITY_CREATOR_PATH || "";
    if ([this.roomPath, this.creatorPath].some(p => p && !VALID_PATH.test(p))) throw new Error("Invalid configured paths");
    this.webhook = (env.DISCORD_LIVE_WEBHOOK_URL || "").trim();
    this.channel = (env.TIKFINITY_RELAY_CHANNEL_ID || "").trim();
    this.guild = (env.TIKFINITY_RELAY_GUILD_ID || "").trim();
    this.webhookId = (env.TIKFINITY_RELAY_WEBHOOK_ID || "").trim();
    this.general = (env.GENERAL_CHANNEL_ID || "").trim();
    this.statePath = env.TIKFINITY_LOCAL_STATE_PATH || path.join(env.LOCALAPPDATA || os.homedir(), "GoonBotLive", "announced_rooms.json");
    if (sending && (!this.start.size || !this.roomPath || !this.creatorPath ||
       ![this.channel,this.guild,this.webhookId,this.general].every(id => /^[0-9]+$/.test(id)) || this.channel === this.general || !validWebhook(this.webhook) || new URL(this.webhook).pathname.split("/").at(-2) !== this.webhookId)) {
      throw new Error("Verified LIVE configuration, scoped webhook and channel are required");
    }
  }
  roomForStart(record) {
    if (!this.start.has(eventName(record))) return null;
    const creator = field(record, this.creatorPath);
    if (typeof creator !== "string" || creator.replace(/^@/, "").toLowerCase() !== HANDLE) return null;
    return roomKey(field(record, this.roomPath));
  }
}
export class Ledger {
  constructor(file) {
    this.file = file;
    let saved;
    try { saved = JSON.parse(fs.readFileSync(file, "utf8")); }
    catch (e) { if (e.code !== "ENOENT") throw e; saved = {}; }
    if (!object(saved) || Object.entries(saved).some(([id, v]) => !roomKey(id) || !object(v))) {
      throw new Error("Invalid room state");
    }
    this.data = saved;
  }
  save() {
    fs.mkdirSync(path.dirname(this.file), { recursive: true });
    const tmp = this.file + ".tmp";
    const fd = fs.openSync(tmp, "w");
    try {
      fs.writeFileSync(fd, JSON.stringify(this.data));
      fs.fsyncSync(fd);
    } finally { fs.closeSync(fd); }
    fs.renameSync(tmp, this.file);
  }
  reserve(room) {
    if (!roomKey(room) || Object.hasOwn(this.data, room)) return false;
    this.data[room] = { status: "reserved", time: Date.now() };
    this.save();  // no outgoing post until durable reservation succeeds
    return true;
  }
  record(room, status) {
    this.data[room].status = status;
    this.save();
  }
}
// Exclusive lock file prevents concurrent posters. If killed/crashed, lock
// remains; operator must verify the old process has stopped before removing it.
export function lock(file) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const lockPath = file + ".lock";
  const fd = fs.openSync(lockPath, "wx");
  try { fs.writeFileSync(fd, String(process.pid)); fs.fsyncSync(fd); }
  catch (e) { fs.closeSync(fd); fs.unlinkSync(lockPath); throw e; }
  fs.closeSync(fd);
  let released = false;
  return () => {
    if (released) return;
    released = true;
    try { fs.unlinkSync(lockPath); } catch {}
  };
}

export async function verifyChannel(cfg, fetcher = fetch) {
  try {
    const response = await fetcher(cfg.webhook, { method: "GET", redirect: "error", signal: AbortSignal.timeout(15000) });
    if(response.status !== 200) return false;
    const meta = await response.json();
    return String(meta.channel_id) === cfg.channel && String(meta.guild_id) === cfg.guild && String(meta.id) === cfg.webhookId;
  } catch { return false; }
}
export async function sendRelay(cfg, room, fetcher = fetch, sleeper = wait) {
  if (!roomKey(room)) return "invalid_room";
  const payload = { content: JSON.stringify(buildRelay(room)), allowed_mentions: { parse: [] }, flags: 4 };
  for (let attempt = 0; attempt < 3; attempt++) {
    let response;
    try {
      response = await fetcher(cfg.webhook + "?wait=true", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload), redirect: "error", signal: AbortSignal.timeout(15000)
      });
    } catch { return "delivery_uncertain"; }
    if (response.status === 200) {
      try {
        const value = await response.json();
        if (!object(value) || !value.id) return "delivered_unverified";
        return value.mention_everyone === false ? "relayed" : "relayed_mention_unverified";
      } catch { return "delivered_unverified"; }
    }
    if (response.status === 429 && attempt < 2) {
      try {
        const value = await response.json();
        const delay = value.retry_after;
        if (typeof delay !== "number" || !Number.isFinite(delay) || delay < 0 || delay > 30) return "rate_limited";
        await sleeper(delay * 1000);
        continue;
      } catch { return "rate_limited"; }
    }
    if (response.status >= 500) return "delivery_uncertain";
    return "rejected_http_" + response.status;
  }
  return "rate_limited";
}

export class Companion {
  constructor(cfg, ledger, sender, log = console.log) {
    Object.assign(this, {cfg, ledger, sender, log});
    this.logged = new Set();
    this.observed = new Set();
  }
  async handle(record) {
    const line = diagnostic(record);
    if (this.logged.size < 10000 && !this.logged.has(line)) {
      this.logged.add(line);
      this.log(line);
    }
    const room = this.cfg.roomForStart(record);
    if (!room) return;
    if (!this.cfg.sending) {
      if (!this.observed.has(room)) {
        this.observed.add(room);
        this.log("DRY RUN: verified-shape GFerryGoon start; would relay one structured event (no ping).");
      }
      return;
    }
    if (!this.ledger.reserve(room)) return;
    const result = await this.sender(room);
    this.ledger.record(room, result);
    this.log("Private relay submission: " + result);
    if (result !== "relayed") this.log("Verify in Discord manually; this room will not be retried automatically.");
  }
}

async function socket(companion) {
  return new Promise((resolve, reject) => {
    let queue = Promise.resolve();
    let terminal = false;
    let opened = false;
    let ws;
    function finish(error) {
      if (terminal) return;
      terminal = true;
      clearTimeout(connectDeadline);
      try { ws?.close(); } catch {}
      queue.then(() => error ? reject(error) : resolve(opened), reject);
    }
    const connectDeadline = setTimeout(() => finish(), 10000);
    try {
      ws = new WebSocket(WS_URL);
      ws.binaryType = "arraybuffer";
      ws.addEventListener("open", () => {
        if (terminal) return;
        opened = true;
        clearTimeout(connectDeadline);
        console.log("Local TikFinity socket connected; NOT evidence of a LIVE.");
      });
      ws.addEventListener("message", ({ data }) => {
        if (terminal) return;
        for (const event of frames(data)) {
          // Ordinary diagnostics do not wait for a POST. Only eligible verified
          // starts enter the serialized outbound queue.
          if (companion.cfg.roomForStart(event)) {
            queue = queue.then(() => companion.handle(event));
            queue.catch(error => finish(error));
          } else {
            companion.handle(event).catch(error => finish(error));
          }
        }
      });
      ws.addEventListener("close", () => finish());
      ws.addEventListener("error", () => finish());
    } catch { finish(); }
  });
}
async function run(cfg) {
  let release;
  try {
    if (cfg.sending) release = lock(cfg.statePath);
    if (cfg.sending && !(await verifyChannel(cfg))) throw new Error("Channel could not be verified");
    const ledger = cfg.sending ? new Ledger(cfg.statePath) : null;
    const c = new Companion(cfg, ledger, room => sendRelay(cfg, room));
    const stop = () => { release?.(); process.exit(0); };
    process.once("SIGINT", stop);
    process.once("SIGTERM", stop);
    console.log(cfg.sending ? "Verified-start private relay enabled (GoonBot sends the public announcement)." : "DRY RUN: Discord will not be contacted.");
    let delay = 2000;
    while (true) {
      const opened = await socket(c);
      if (opened) delay = 2000;
      console.log("TikFinity disconnected/unavailable; retrying locally.");
      await wait(delay);
      delay = Math.min(delay * 2, 60000);
    }
  } finally { release?.(); }
}
if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) {
  // Require explicit --send; reject unexpected options so a typo is not treated
  // as successful activation. Avoid emitting secret URLs in exception text.
  const args = process.argv.slice(2);
  if (args.some(x => x !== "--send")) {
    console.error("Usage: node tikfinity_local_companion.mjs [--send]");
    process.exitCode = 1;
  } else {
    try { await run(new Config(process.env, args.includes("--send"))); }
    catch { console.error("Stopped safely: configuration, channel, lock, or state validation failed. No automatic retry."); process.exitCode = 1; }
  }
}
