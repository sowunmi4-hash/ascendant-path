// The Ascendant Path: two-player roleplay test. Run with: node server.mjs
import http from "node:http";
import os from "node:os";
import { mkdirSync, readFileSync, existsSync, writeFileSync } from "node:fs";
import { spawn } from "node:child_process";
import { randomBytes, timingSafeEqual, createHash } from "node:crypto";
import { fileURLToPath, pathToFileURL } from "node:url";
import path from "node:path";
import { openStore } from "./store.mjs";
import { startNarrator } from "./narrator.mjs";
import { PATHS, REALMS, STATS, INSIGHTS_NEEDED, newCultivator, testStat, breakThrough, canBreakThrough, describe } from "./rules.mjs";

const here = path.dirname(fileURLToPath(import.meta.url));
const OPENING = `Mist pours from the mouth of the Forbidden Valley, cold enough to silver the grass. Two stone lions guard the path, their faces worn smooth by ten thousand years of rain.

Between them sits an old woman in a patched grey robe, pouring tea into three cups although no one has been announced. "The valley opens once in a generation," she says without looking up. "It will try you before it teaches you. Sit, or walk past me. Both are answers."`;

const FILES = {
  "/": ["public/index.html", "text/html; charset=utf-8"],
  "/app.js": ["public/app.js", "text/javascript; charset=utf-8"],
  "/app.css": ["public/app.css", "text/css; charset=utf-8"],
  "/css/style.css": ["../pages/css/style.css", "text/css; charset=utf-8"],
  ...Object.fromEntries(["cinzel-latin-400-normal", "cinzel-latin-500-normal", "cormorant-garamond-latin-400-normal",
    "cormorant-garamond-latin-400-italic", "cormorant-garamond-latin-600-normal"]
    .map((f) => [`/fonts/${f}.woff2`, [`public/fonts/${f}.woff2`, "font/woff2"]]))
};
const HEADERS = {
  "Cache-Control": "no-store",
  "X-Content-Type-Options": "nosniff",
  "Referrer-Policy": "no-referrer",
  "Content-Security-Policy": "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
};

class Refuse extends Error { constructor(status, message) { super(message); this.status = status; } }
const same = (a, b) => timingSafeEqual(createHash("sha256").update(a).digest(), createHash("sha256").update(b).digest());

async function readBody(req) {
  const parts = [];
  let size = 0;
  for await (const c of req) {
    if ((size += c.length) > 8192) throw new Refuse(413, "That is too long.");
    parts.push(c);
  }
  try {
    const body = JSON.parse(Buffer.concat(parts).toString("utf8") || "{}");
    if (body && typeof body === "object") return body;
  } catch { /* fall through */ }
  throw new Refuse(400, "The request could not be read.");
}

function cultivator(body) {
  const name = String(body.name ?? "").normalize("NFC").replace(/\s+/g, " ").trim();
  if (!/^[\p{L}\p{M}\p{N} '.-]{2,30}$/u.test(name)) throw new Refuse(400, "Choose a name of 2 to 30 letters.");
  if (!Object.hasOwn(PATHS, body.path ?? "")) throw new Refuse(400, "Choose a path.");
  return { name, path: body.path, sheet: newCultivator(body.path) };
}

export function createApp({ store, hostKey, narrator, publicUrl }) {
  // Who is calling? The host has the host key, the friend has a seat token.
  function whoIs(req, sceneId) {
    const token = /^Bearer (\S{10,200})$/.exec(req.headers.authorization ?? "")?.[1];
    if (!token) throw new Refuse(401, "Open your own link to enter.");
    if (same(token, hostKey)) return { isHost: true, player: sceneId ? store.host(sceneId) : null };
    const player = store.guest(token);
    if (!player) throw new Refuse(401, "This link no longer works. Ask the host for a new one.");
    return { isHost: false, player };
  }
  const needHost = (req) => { if (!whoIs(req).isHost) throw new Refuse(403, "Only the host can do that."); };
  const seat = (req, sceneId) => {
    const who = whoIs(req, sceneId);
    if (!who.player) throw new Refuse(404, "That scene was not found.");
    return who;
  };

  const routes = {
    "GET /api/home": (req) => {
      if (!whoIs(req).isHost) return { host: false };
      return { host: true, scenes: store.scenes() };
    },
    "GET /api/invite": (req, url) => {
      const scene = store.invited(url.searchParams.get("code") ?? "");
      if (!scene) throw new Refuse(404, "This invite has been used or has ended.");
      return { title: scene.title, host: store.host(scene.id).name };
    },
    "POST /api/scenes": (req, url, body) => {
      needHost(req);
      return { scene: store.createScene("The Forbidden Valley", OPENING, cultivator(body)) };
    },
    "POST /api/join": (req, url, body) => {
      const invite = String(body.invite ?? "");
      const scene = store.invited(invite);
      if (!scene) throw new Refuse(404, "This invite has been used or has ended.");
      const p = cultivator(body);
      if (store.host(scene.id).name.toLowerCase() === p.name.toLowerCase()) throw new Refuse(400, "That name is taken. Choose another.");
      const token = store.join(invite, p);
      if (!token) throw new Refuse(404, "This invite has been used or has ended.");
      return { token };
    },
    "GET /api/scene": (req, url) => {
      const { isHost, player } = seat(req, Number(url.searchParams.get("id")));
      store.seen(player.id);
      const scene = store.scene(player.scene_id);
      const link = publicUrl();
      return {
        id: scene.id, title: scene.title, status: scene.status, you: player.id, isHost,
        invite: isHost && scene.invite ? { code: scene.invite, base: link } : null,
        publicUrl: isHost ? link : null,
        narrator: narrator.status.state,
        waiting: store.hasPending(player.id),
        canBreakThrough: canBreakThrough(player.sheet),
        insightsNeeded: INSIGHTS_NEEDED,
        players: store.players(scene.id).map((p) => ({
          id: p.id, name: p.name, path: p.path, realm: REALMS[p.sheet.realm], realmLevel: p.sheet.realm,
          insights: p.sheet.insights, stats: Object.fromEntries(STATS.map((s) => [s, p.sheet[s]])),
          here: Date.now() - p.last_seen < 15_000
        })),
        messages: store.messages(scene.id, Number(url.searchParams.get("after")) || 0)
          .map((m) => ({ id: m.id, kind: m.kind, player: m.player_id, text: m.text, dice: describe(m.dice), outcome: m.dice?.outcome ?? null, roll: m.dice?.roll ?? null, test: m.dice?.type ?? null }))
      };
    },
    "POST /api/action": (req, url, body) => {
      const { player } = seat(req, Number(body.scene));
      if (store.scene(player.scene_id).status !== "open") throw new Refuse(409, "This scene has ended.");
      const text = String(body.text ?? "").trim();
      if (!text) throw new Refuse(400, "Write what your cultivator does.");
      if (text.length > 500) throw new Refuse(400, "Keep it under 500 characters.");
      if (store.hasPending(player.id)) throw new Refuse(409, "Wait for the story to answer your last action.");
      let outcome = {};
      if (body.stat === "breakthrough") {
        if (!canBreakThrough(player.sheet)) throw new Refuse(409, "You are not ready to break through yet.");
        outcome = breakThrough(player.sheet);
      } else if (body.stat) {
        if (!STATS.includes(body.stat)) throw new Refuse(400, "Choose one of your four stats.");
        outcome = testStat(player.sheet, body.stat);
      }
      store.act(player, text, outcome.result ?? null, outcome.sheet ?? null);
      return { ok: true };
    },
    "POST /api/return-link": (req, url, body) => {
      needHost(req);
      const token = store.renewGuest(Number(body.scene));
      if (!token) throw new Refuse(404, "No friend has joined this scene yet.");
      return { token };
    },
    "POST /api/end": (req, url, body) => { needHost(req); store.end(Number(body.scene)); return { ok: true }; }
  };

  return http.createServer(async (req, res) => {
    const send = (status, body, type = "application/json; charset=utf-8") => {
      res.writeHead(status, { ...HEADERS, "Content-Type": type });
      res.end(type.startsWith("application/json") ? JSON.stringify(body) : body);
    };
    try {
      const url = new URL(req.url, "http://localhost");
      const file = req.method === "GET" && Object.hasOwn(FILES, url.pathname) && FILES[url.pathname];
      if (file) return send(200, readFileSync(path.join(here, file[0])), file[1]);
      const key = `${req.method} ${url.pathname}`;
      if (!Object.hasOwn(routes, key)) throw new Refuse(404, "Nothing is here.");
      const body = req.method === "POST" ? await readBody(req) : null;
      send(200, routes[key](req, url, body));
    } catch (e) {
      if (!(e instanceof Refuse)) console.error("[server]", e);
      if (!res.headersSent) send(e.status ?? 500, { error: e instanceof Refuse ? e.message : "Something went wrong on the host's PC." });
    }
  });
}

// ---- Starting it on the PC ------------------------------------------------

function startTunnel(port, onUrl) {
  const local = path.join(here, "cloudflared.exe");
  let delay = 5000, child, stopped = false;
  const run = () => {
    child = spawn(existsSync(local) ? local : "cloudflared", ["tunnel", "--url", `http://127.0.0.1:${port}`], { windowsHide: true });
    let missing = false;
    const read = (chunk) => {
      const url = /https:\/\/[a-z0-9-]+\.trycloudflare\.com/.exec(chunk)?.[0];
      if (url && !url.includes("//api.")) { delay = 5000; onUrl(url); }
    };
    child.stdout.setEncoding("utf8").on("data", read);
    child.stderr.setEncoding("utf8").on("data", read);
    child.on("error", (e) => {
      if (e.code === "ENOENT") { missing = true; console.log("\nFriends can't join yet: cloudflared is not installed. See README.md."); }
    });
    child.on("close", () => {
      onUrl("");
      if (stopped || missing) return;
      console.log(`The invite link closed. Trying again in ${delay / 1000} seconds.`);
      setTimeout(run, delay).unref();
      delay = Math.min(delay * 2, 300_000);
    });
  };
  run();
  return () => { stopped = true; child.kill(); };
}

function main() {
  const defaults = JSON.parse(readFileSync(path.join(here, "config.example.json"), "utf8"));
  const own = path.join(here, "config.json");
  const config = { ...defaults, ...(existsSync(own) ? JSON.parse(readFileSync(own, "utf8").replace(/^\uFEFF/, "")) : {}) };
  // Let every other program on the PC go first.
  try { os.setPriority(os.constants.priority.PRIORITY_BELOW_NORMAL); } catch { /* not allowed here */ }

  const data = path.join(here, "data");
  mkdirSync(data, { recursive: true });
  const keyFile = path.join(data, "host-key.txt");
  if (!existsSync(keyFile)) writeFileSync(keyFile, randomBytes(24).toString("base64url"), { mode: 0o600 });
  const hostKey = readFileSync(keyFile, "utf8").trim();

  const store = openStore(path.join(data, "roleplay.db"));
  const narrator = startNarrator(store, config);
  let publicUrl = config.publicUrl.replace(/\/+$/, "");
  const server = createApp({ store, hostKey, narrator, publicUrl: () => publicUrl });
  let stopTunnel = () => {};
  server.on("error", (e) => {
    console.error(e.code === "EADDRINUSE" ? `Port ${config.port} is in use. Is the game already running?` : e);
    process.exit(1);
  });
  // Only this PC can reach the port directly. Friends come through the tunnel.
  server.listen(config.port, "127.0.0.1", () => {
    console.log(`\nYour own link (keep it private):\n  http://localhost:${config.port}/#host=${hostKey}\n`);
    if (!publicUrl && config.tunnel) stopTunnel = startTunnel(config.port, (url) => {
      publicUrl = url;
      if (url) console.log("Friends can join now. Use the Invite button in the scene.");
    });
  });
  const quit = () => { stopTunnel(); narrator.stop(); server.close(); store.close(); process.exit(0); };
  process.on("SIGINT", quit);
  process.on("SIGTERM", quit);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) main();
