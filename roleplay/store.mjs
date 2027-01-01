// Everything that touches the database. To move to a hosted database later,
// replace this file and keep the same function names.
import { DatabaseSync } from "node:sqlite";
import { createHash, randomBytes } from "node:crypto";

const hash = (t) => createHash("sha256").update(t).digest("hex");
const secret = () => randomBytes(24).toString("base64url");
const now = () => Date.now();

export function openStore(file) {
  const db = new DatabaseSync(file);
  db.exec(`
    PRAGMA journal_mode = WAL;
    PRAGMA foreign_keys = ON;
    CREATE TABLE IF NOT EXISTS scenes (
      id INTEGER PRIMARY KEY, title TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'open',
      invite TEXT UNIQUE, answered_through INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS players (
      id INTEGER PRIMARY KEY, scene_id INTEGER NOT NULL REFERENCES scenes(id),
      seat INTEGER NOT NULL CHECK (seat IN (1, 2)), name TEXT NOT NULL, path TEXT NOT NULL,
      sheet TEXT NOT NULL, token_hash TEXT UNIQUE, last_seen INTEGER NOT NULL,
      UNIQUE (scene_id, seat)
    );
    CREATE TABLE IF NOT EXISTS messages (
      id INTEGER PRIMARY KEY AUTOINCREMENT, scene_id INTEGER NOT NULL REFERENCES scenes(id),
      kind TEXT NOT NULL, player_id INTEGER REFERENCES players(id), text TEXT NOT NULL,
      dice TEXT, created_at INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS messages_scene ON messages (scene_id, id);
  `);
  const q = (sql) => db.prepare(sql);
  const tx = (fn) => {
    db.exec("BEGIN IMMEDIATE");
    try { const r = fn(); db.exec("COMMIT"); return r; }
    catch (e) { db.exec("ROLLBACK"); throw e; }
  };
  const player = (r) => r && { ...r, sheet: JSON.parse(r.sheet) };
  const message = (r) => ({ ...r, dice: r.dice ? JSON.parse(r.dice) : null });
  const say = (scene, kind, text, playerId = null, dice = null) => Number(
    q("INSERT INTO messages (scene_id, kind, player_id, text, dice, created_at) VALUES (?,?,?,?,?,?)")
      .run(scene, kind, playerId, text, dice && JSON.stringify(dice), now()).lastInsertRowid);
  const addPlayer = (scene, seat, p, token) => Number(
    q("INSERT INTO players (scene_id, seat, name, path, sheet, token_hash, last_seen) VALUES (?,?,?,?,?,?,?)")
      .run(scene, seat, p.name, p.path, JSON.stringify(p.sheet), token && hash(token), now()).lastInsertRowid);

  const store = {
    close: () => db.close(),
    scene: (id) => q("SELECT * FROM scenes WHERE id = ?").get(id),
    scenes: () => q("SELECT id, title, status, created_at FROM scenes ORDER BY id DESC LIMIT 20").all(),
    players: (scene) => q("SELECT * FROM players WHERE scene_id = ? ORDER BY seat").all(scene).map(player),
    host: (scene) => player(q("SELECT * FROM players WHERE scene_id = ? AND seat = 1").get(scene)),
    guest: (token) => player(q("SELECT * FROM players WHERE token_hash = ?").get(hash(token))),
    seen: (id) => q("UPDATE players SET last_seen = ? WHERE id = ?").run(now(), id),
    messages: (scene, after = 0) =>
      q("SELECT * FROM messages WHERE scene_id = ? AND id > ? ORDER BY id LIMIT 200").all(scene, after).map(message),
    recent: (scene, upTo, n) =>
      q("SELECT * FROM messages WHERE scene_id = ? AND id <= ? ORDER BY id DESC LIMIT ?").all(scene, upTo, n).map(message).reverse(),
    invited: (invite) => q("SELECT * FROM scenes WHERE invite = ? AND status = 'open'").get(invite),

    createScene: (title, opening, hostPlayer) => tx(() => {
      const id = Number(q("INSERT INTO scenes (title, invite, created_at) VALUES (?,?,?)").run(title, secret(), now()).lastInsertRowid);
      addPlayer(id, 1, hostPlayer, null);
      say(id, "narration", opening);
      return id;
    }),
    // Joining uses up the invite, so a second person cannot take the seat.
    join: (invite, p) => tx(() => {
      const scene = store.invited(invite);
      if (!scene) return null;
      const token = secret();
      addPlayer(scene.id, 2, p, token);
      q("UPDATE scenes SET invite = NULL WHERE id = ?").run(scene.id);
      say(scene.id, "system", `${p.name} steps into the scene.`);
      return token;
    }),
    // A fresh private link for the friend. It replaces their earlier one.
    renewGuest: (scene) => {
      const token = secret();
      return q("UPDATE players SET token_hash = ? WHERE scene_id = ? AND seat = 2").run(hash(token), scene).changes ? token : null;
    },
    hasPending: (playerId) => !!q(`SELECT 1 FROM messages m JOIN scenes s ON s.id = m.scene_id
      WHERE m.player_id = ? AND m.kind = 'action' AND m.id > s.answered_through`).get(playerId),
    act: (p, text, dice, sheet) => tx(() => {
      if (sheet) q("UPDATE players SET sheet = ? WHERE id = ?").run(JSON.stringify(sheet), p.id);
      return say(p.scene_id, "action", text, p.id, dice);
    }),
    // The scene that has waited longest for the storyteller.
    nextTurn: () => q(`SELECT s.id, MIN(m.created_at) AS since, MAX(m.id) AS up_to, COUNT(DISTINCT m.player_id) AS actors
      FROM scenes s JOIN messages m ON m.scene_id = s.id
      WHERE s.status = 'open' AND m.kind = 'action' AND m.id > s.answered_through
      GROUP BY s.id ORDER BY since LIMIT 1`).get(),
    narrate: (scene, upTo, text) => tx(() => {
      const done = q("UPDATE scenes SET answered_through = ? WHERE id = ? AND status = 'open' AND answered_through < ?").run(upTo, scene, upTo);
      if (done.changes) say(scene, "narration", text);
    }),
    end: (scene) => tx(() => {
      if (q("UPDATE scenes SET status = 'ended', invite = NULL WHERE id = ? AND status = 'open'").run(scene).changes)
        say(scene, "system", "The scene has ended.");
    })
  };
  return store;
}
