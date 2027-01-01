import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { openStore } from "../store.mjs";
import { startNarrator, findAi } from "../narrator.mjs";
import { createApp } from "../server.mjs";
import { fakeAi } from "./fake-ai.mjs";

const HOST = "host-key-for-tests";
async function until(fn, ms = 4000) {
  const end = Date.now() + ms;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > end) throw new Error("timed out");
    await new Promise((r) => setTimeout(r, 15));
  }
}
async function setup(t, { wait = 0 } = {}) {
  const dir = mkdtempSync(path.join(tmpdir(), "rp-"));
  const ai = await fakeAi();
  const config = { aiUrl: ai.url, aiModel: "", aiKey: "", maxReplyTokens: 100, waitForPartnerSeconds: wait, pauseFile: "" };
  const g = { ai, config, busy: null };
  const boot = async () => {
    g.store = openStore(path.join(dir, "t.db"));
    g.narrator = startNarrator(g.store, config, { log() {}, tick: 5, busy: async () => g.busy });
    g.server = createApp({ store: g.store, hostKey: HOST, narrator: g.narrator, publicUrl: () => "https://x.example" });
    await new Promise((r) => g.server.listen(0, "127.0.0.1", r));
    g.base = `http://127.0.0.1:${g.server.address().port}`;
  };
  const halt = async () => { await g.narrator.stop(); g.server.closeAllConnections(); g.server.close(); g.store.close(); };
  g.restart = async () => { await halt(); await boot(); };
  await boot();
  t.after(async () => { await halt(); ai.close(); rmSync(dir, { recursive: true }); });
  g.call = async (token, url, body) => {
    const r = await fetch(g.base + url, { method: body ? "POST" : "GET", headers: token ? { Authorization: `Bearer ${token}` } : {}, body: body && JSON.stringify(body) });
    return { status: r.status, ...(await r.json()) };
  };
  g.pair = async () => {
    const { scene } = await g.call(HOST, "/api/scenes", { name: "Lin Yue", path: "sword" });
    const { invite } = await g.call(HOST, `/api/scene?id=${scene}`);
    const { token } = await g.call(null, "/api/join", { invite: invite.code, name: "Mei", path: "scholar" });
    return { scene, token, code: invite.code };
  };
  return g;
}

test("two players share one story", async (t) => {
  const g = await setup(t, { wait: 30 });
  const { scene, token } = await g.pair();
  await g.call(token, "/api/scene");
  await g.call(HOST, `/api/scene?id=${scene}`);
  assert.equal((await g.call(HOST, "/api/action", { scene, text: "I sit and take the tea." })).status, 200);
  assert.equal((await g.call(HOST, "/api/action", { scene, text: "Again!" })).status, 409, "one action per reply");
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(g.ai.prompts.length, 0, "waits for the friend who is here");
  await g.call(token, "/api/action", { text: "I study the lions.", stat: "insight" });
  const view = await until(async () => { const s = await g.call(token, "/api/scene"); return !s.waiting && s; });
  assert.equal(g.ai.prompts.length, 1, "one reply answers both");
  assert.match(g.ai.prompts[0].messages[1].content, /Lin Yue acts: "I sit[^]*Mei acts: "I study[^]*Dice: Insight test/);
  assert.equal(view.messages.at(-1).kind, "narration");
  assert.doesNotMatch(view.messages.at(-1).text, /think/);
  assert.deepEqual((await g.call(HOST, `/api/scene?id=${scene}`)).messages, view.messages);
});

test("an invite works once, and links only open their own seat", async (t) => {
  const g = await setup(t);
  const { scene, token, code } = await g.pair();
  const other = await g.pair();
  assert.equal((await g.call(null, "/api/join", { invite: code, name: "Third", path: "body" })).status, 404);
  assert.equal((await g.call(null, `/api/scene?id=${scene}`)).status, 401);
  assert.equal((await g.call("wrong-token-entirely", `/api/scene?id=${scene}`)).status, 401);
  assert.equal((await g.call(token, `/api/scene?id=${other.scene}`)).id, scene, "a friend can't open another scene");
  assert.equal((await g.call(token, "/api/end", { scene })).status, 403);
  assert.equal((await g.call(token, "/api/scenes", { name: "Mei", path: "body" })).status, 403);
  assert.equal((await g.call(token, "/api/scene")).invite, null);
  const fresh = await g.call(HOST, "/api/return-link", { scene });
  assert.equal((await g.call(token, "/api/scene")).status, 401, "the old link stops working");
  assert.equal((await g.call(fresh.token, "/api/scene")).players.length, 2);
});

test("players can't give themselves a realm", async (t) => {
  const g = await setup(t);
  const { scene, token } = await g.pair();
  assert.equal((await g.call(token, "/api/action", { text: "I ascend", stat: "breakthrough" })).status, 409);
  assert.equal((await g.call(token, "/api/action", { text: "I ascend", stat: "realm" })).status, 400);
  await g.call(token, "/api/action", { text: "I am now an immortal", sheet: { realm: 10 } });
  assert.equal((await g.call(HOST, `/api/scene?id=${scene}`)).players[1].realm, "Mortal Realm");
});

test("actions survive a busy PC, a broken AI and a restart", async (t) => {
  const g = await setup(t);
  const { scene, token } = await g.pair();
  g.busy = "graphics card at 90%";
  await g.call(token, "/api/action", { text: "I wait." });
  await until(async () => (await g.call(token, "/api/scene")).narrator === "resting");
  assert.equal(g.ai.prompts.length, 0);
  g.ai.broken = true;
  g.busy = null;
  await until(async () => (await g.call(token, "/api/scene")).narrator === "unreachable");
  await g.restart();
  g.ai.broken = false;
  const s = await until(async () => { const v = await g.call(token, "/api/scene"); return !v.waiting && v; });
  assert.equal(s.messages.filter((m) => m.kind === "narration").length, 2, "answered exactly once");
  assert.equal((await g.call(HOST, "/api/end", { scene })).status, 200);
  assert.equal((await g.call(token, "/api/action", { text: "More" })).status, 409);
});

test("an action sent while the AI writes gets its own reply", async (t) => {
  const g = await setup(t);
  const { scene, token } = await g.pair();
  g.ai.delay = 150;
  await g.call(token, "/api/action", { text: "First." });
  await until(() => g.ai.prompts.length === 1);
  await g.call(HOST, "/api/action", { scene, text: "Second." });
  await until(() => g.ai.prompts.length === 2);
  assert.match(g.ai.prompts[1].messages[1].content.split("New actions:")[1], /Second/);
  await until(async () => !(await g.call(HOST, `/api/scene?id=${scene}`)).waiting);
});

test("it never picks a model that isn't already loaded", async (t) => {
  const ai = await fakeAi({ loaded: [] });
  t.after(ai.close);
  await assert.rejects(findAi({ aiUrl: ai.url, aiModel: "" }), /set "aiModel".*big-model/);
  assert.equal((await findAi({ aiUrl: ai.url, aiModel: "big-model" })).model, "big-model");
});
