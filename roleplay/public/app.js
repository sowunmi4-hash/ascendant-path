const $ = (id) => document.getElementById(id);
const el = (tag, text, cls) => Object.assign(document.createElement(tag), { textContent: text ?? "", className: cls ?? "" });
const svg = (tag, attrs) => { const e = document.createElementNS("http://www.w3.org/2000/svg", tag); for (const k in attrs) e.setAttribute(k, attrs[k]); return e; };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const still = matchMedia("(prefers-reduced-motion: reduce)");
const quiet = () => still.matches || document.hidden;

const GOLD = "234 205 140";
const PATHS = {
  body: ["Body Tempering", "Strong in vitality", "232 132 160"],
  sword: ["Sword Heart", "Strong in will", "150 190 255"],
  spirit: ["Spirit Melody", "Strong in resonance", "188 160 255"],
  scholar: ["Dao Scholar", "Strong in insight", "134 211 171"]
};

/* ---- Spheres: small clouds of dots. Each is its own small canvas, drawn about 15 times a second only while the
   page is visible, so the page stays light for the PC that hosts the game. ---- */
const TAU = Math.PI * 2, GOLDEN = Math.PI * (3 - Math.sqrt(5));
const spheres = new Set();
function sphere(r, dots, colour) {
  const cv = el("canvas"), dpr = Math.min(devicePixelRatio || 1, 2), size = r * 2.5;
  cv.width = cv.height = Math.round(size * dpr);
  cv.style.width = cv.style.height = `${size}px`;
  const pts = Array.from({ length: dots }, (_, i) => { const y = 1 - 2 * (i + .5) / dots, q = Math.sqrt(1 - y * y); return [Math.cos(GOLDEN * i) * q, y, Math.sin(GOLDEN * i) * q]; });
  const s = { cv, turn: Math.random() * TAU, speed: .22, aim: .22, swell: 0, colour };
  const ctx = cv.getContext("2d"), ct = Math.cos(.42), st = Math.sin(.42);
  s.draw = (t) => {
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, size, size);
    ctx.fillStyle = `rgb(${s.colour})`;
    const ca = Math.cos(s.turn), sa = Math.sin(s.turn), shade = Array.from({ length: 9 }, () => []);
    pts.forEach((p, i) => {
      const x = p[0] * ca + p[2] * sa, z = p[2] * ca - p[0] * sa, depth = (p[1] * st + z * ct + 1) / 2;
      const k = r * (1 + s.swell * .16 * Math.sin(t * 2.4 + i * 1.7)); // dots lift off while it is at work
      shade[Math.round(depth * 8)].push(size / 2 + x * k, size / 2 + (p[1] * ct - z * st) * k, Math.max(.95, r * .022) * (.5 + .85 * depth));
    });
    shade.forEach((row, k) => {
      ctx.globalAlpha = .1 + .9 * (k / 8) ** 1.5;
      ctx.beginPath();
      for (let i = 0; i < row.length; i += 3) { ctx.moveTo(row[i] + row[i + 2], row[i + 1]); ctx.arc(row[i], row[i + 1], row[i + 2], 0, TAU); }
      ctx.fill();
    });
  };
  s.draw(0);
  spheres.add(s);
  return s;
}
let before = 0;
requestAnimationFrame(function frame(now) {
  requestAnimationFrame(frame);
  if (still.matches || now - before < 64) return;
  const dt = Math.min(.2, (now - before) / 1000);
  before = now;
  for (const s of spheres) {
    if (!s.cv.isConnected) { spheres.delete(s); continue; }
    if (!s.cv.offsetParent) continue;
    s.speed += (s.aim - s.speed) * .08;
    s.swell += ((s.aim > 1 ? 1 : 0) - s.swell) * .06;
    s.turn = (s.turn + dt * s.speed) % TAU;
    s.draw(now / 1000);
  }
});

/* ---- The stage: the Dao in the middle, a cultivator on each side. ---- */
const orbs = new Map();
function orb(id, r, dots, colour, cls = "") {
  orbs.get(id)?.box.remove();
  const box = el(cls === "empty" ? "button" : "div", "", `orb ${cls}`), float = el("div", "", "float"), s = cls === "empty" ? null : sphere(r, dots, colour);
  box.style.setProperty("--r", `${r}px`);
  box.style.setProperty("--c", colour);
  float.append(el("div", "", "glow"));
  if (s) float.append(s.cv);
  const who = el("div", "", "who"), name = el("b"), line = el("span");
  who.append(name, line);
  box.append(float, who);
  $("orbs").append(box);
  const o = { id, box, float, s, r, name, line, moons: [] };
  orbs.set(id, o);
  return o;
}
function ring(o, gap) {
  const e = el("div", "", "ring");
  e.style.setProperty("--gap", `${gap}px`);
  o.float.append(e);
}
function place() {
  const W = $("stage").clientWidth, H = $("stage").clientHeight, x = W / 2, y = H * .43, rx = Math.min(W * .34, 430), ry = H * .24;
  for (const [k, v] of Object.entries({ cx: x, cy: y, rx, ry })) $("orbit").setAttribute(k, v);
  for (const o of orbs.values()) {
    const side = { dao: 0, left: -1, right: 1 }[o.id];
    o.x = x + side * rx;
    o.y = y;
    o.box.style.left = `${o.x}px`;
    o.box.style.top = `${o.y}px`;
  }
}
function size(k) { return Math.max(18, Math.min($("stage").clientHeight * k, $("stage").clientWidth * k * .62)); }
let drawnFor = "";
function setStage(players, you) {
  const key = JSON.stringify([players?.map((p) => [p.id, p.realmLevel, p.path]), $("stage").clientWidth, $("stage").clientHeight, $("app").dataset.view]);
  if (key !== drawnFor) {
    drawnFor = key;
    for (const o of orbs.values()) o.box.remove();
    orbs.clear();
    orb("dao", size(players ? .24 : .33), 620, GOLD, "dao").name.textContent = "The Heavenly Dao";
    if (players) for (const [id, p] of [["left", players[0]], ["right", players[1]]]) {
      if (!p) {
        const o = orb(id, size(.11), 0, "162 154 137", "empty");
        ring(o, 0);
        o.name.textContent = "An empty seat";
        o.box.type = "button";
        o.box.onclick = () => $("invite").click();
        continue;
      }
      // A higher realm means a larger, denser sphere with more rings.
      const o = orb(id, size(.115 + .012 * p.realmLevel), 150 + 45 * p.realmLevel, PATHS[p.path][2]);
      for (let i = 0; i < p.realmLevel; i++) ring(o, 26 + i * 10);
      for (let i = 0; i < state.insightsNeeded; i++) {
        const m = el("i", "", "moon"), a = -Math.PI / 2 + (i - (state.insightsNeeded - 1) / 2) * .55, d = o.r + 13;
        m.style.left = `${Math.cos(a) * d}px`;
        m.style.top = `${Math.sin(a) * d}px`;
        o.float.append(m);
        o.moons.push(m);
      }
    }
    place();
  }
  if (!players) return;
  players.forEach((p, i) => {
    const o = orbs.get(i ? "right" : "left");
    o.name.textContent = p.id === you ? `${p.name} (you)` : p.name;
    o.line.textContent = p.id !== you && !p.here ? `${p.realm}, away` : p.realm;
    o.box.classList.toggle("away", p.id !== you && !p.here);
    o.moons.forEach((m, n) => m.classList.toggle("lit", n < p.insights));
  });
  const empty = orbs.get("right");
  if (!players[1]) { empty.line.textContent = state.isHost ? "Invite a friend" : ""; }
}
new ResizeObserver(() => setStage(state?.players, state?.you)).observe($("stage"));
function work(o, on) { if (o?.s) o.s.aim = on ? 2.6 : .22; o?.box.classList.toggle("busy", on); }

/* ---- What happens on the stage ---- */
function wave(o) { const w = el("div", "", "wave"); o.float.append(w); setTimeout(() => w.remove(), 2000); }
async function light(a, b) { // a light crosses from one sphere to another
  if (quiet()) return;
  const lift = Math.abs(b.x - a.x) * .3, d = `M${a.x} ${a.y}Q${(a.x + b.x) / 2} ${a.y - lift} ${b.x} ${b.y}`, path = svg("path", { d }), long = path.getTotalLength();
  const dots = [5, 3.6, 2.4].map((r) => svg("circle", { r, opacity: 0 }));
  $("lights").append(...dots);
  const t0 = performance.now(), ms = 1100;
  await new Promise((done) => requestAnimationFrame(function step(now) {
    const t = Math.min(1, (now - t0) / ms);
    dots.forEach((c, i) => { const q = Math.max(0, t - i * .035), e = q * q * (3 - 2 * q), p = path.getPointAtLength(e * long); c.setAttribute("cx", p.x); c.setAttribute("cy", p.y); c.setAttribute("opacity", Math.min(1, Math.sin(Math.PI * t) * 1.6)); });
    if (t < 1 && !document.hidden) requestAnimationFrame(step); else done();
  }));
  dots.forEach((c) => c.remove());
}
const PIPS = { 1: [5], 2: [1, 9], 3: [1, 5, 9], 4: [1, 3, 7, 9], 5: [1, 3, 5, 7, 9], 6: [1, 3, 4, 6, 7, 9] };
const TURN = { 1: [0, 0], 2: [0, -90], 3: [-90, 0], 4: [90, 0], 5: [0, 90], 6: [0, 180] }; // turns that bring each face forward
for (let n = 1; n <= 6; n++) {
  const face = el("div", "", "face"), [x, y] = TURN[n];
  face.style.transform = `${y ? `rotateY(${-y}deg)` : `rotateX(${-x}deg)`} translateZ(37px)`;
  for (const at of PIPS[n]) { const i = el("i"); i.style.gridArea = `${Math.ceil(at / 3)} / ${(at - 1) % 3 + 1}`; face.append(i); }
  $("die").firstElementChild.append(face);
}
async function omen(text, kind, ms) {
  $("omen").textContent = text;
  $("omen").className = `on ${kind ?? ""}`;
  await wait(ms);
  $("omen").classList.remove("on");
}
async function rollDie(m) {
  const [x, y] = TURN[m.roll], die = $("die");
  die.hidden = false;
  die.classList.remove("out");
  $("stage").classList.add("hush");
  // The server has already rolled. The cube only turns to show that number.
  await die.firstElementChild.animate([
    { transform: "translateY(-170px) rotateX(0deg) rotateY(0deg)", opacity: 0 },
    { transform: `translateY(0) rotateX(${x + 560}deg) rotateY(${y + 410}deg)`, opacity: 1, offset: .55, easing: "ease-out" },
    { transform: `translateY(-34px) rotateX(${x + 680}deg) rotateY(${y + 650}deg)`, opacity: 1, offset: .72, easing: "ease-in" },
    { transform: `translateY(0) rotateX(${x + 720}deg) rotateY(${y + 720}deg)`, opacity: 1 }
  ], { duration: 1500, fill: "forwards" }).finished;
}
async function endDie() {
  $("die").classList.add("out");
  $("stage").classList.remove("hush");
  await wait(450);
  $("die").hidden = true;
}
function strike(o) {
  const H = o.y + 80;
  let x = o.x + 60 - Math.random() * 120, y = -80, d = `M${x} ${y}`;
  for (let i = 1; i < 9; i++) { const t = i / 9; d += `L${x + (o.x - x) * t + (Math.random() - .5) * 60} ${y + H * t}`; }
  d += `L${o.x} ${o.y}`;
  const bolts = [svg("path", { d, class: "bolt wide" }), svg("path", { d, class: "bolt" })];
  $("lights").append(...bolts);
  setTimeout(() => bolts.forEach((b) => b.remove()), 750);
}

/* ---- The story ---- */
const seatOf = (id) => orbs.get(state.players.findIndex((p) => p.id === id) ? "right" : "left");
function write(m, live) {
  const box = el("div", "", m.kind), p = el("p");
  if (m.kind === "action") {
    const who = state.players.find((q) => q.id === m.player);
    box.style.setProperty("--c", PATHS[who.path][2]);
    p.append(el("b", who.name), m.text);
  } else if (m.kind === "narration" && live && !quiet()) {
    const words = m.text.split(/(?<=\s)/), gap = Math.min(55, 7000 / words.length);
    words.forEach((w, i) => { const s = el("span", w, "w"); s.style.animationDelay = `${i * gap}ms`; p.append(s); });
  } else p.append(m.text);
  box.append(p);
  if (m.kind === "narration") for (const old of $("story").querySelectorAll(".narration")) old.classList.add("old");
  $("story").append(box);
  const story = $("story"), top = box.offsetTop - story.offsetTop - 40;
  story.scrollTo({ top: m.kind === "narration" ? top : story.scrollHeight, behavior: live && !quiet() ? "smooth" : "instant" });
  return box;
}
const diceLine = (box, m) => { if (m.dice) { box.append(el("p", m.dice, `dice ${m.outcome}`)); $("story").scrollTop = $("story").scrollHeight; } };

async function play(m) { // one new message, shown as it happens
  const dao = orbs.get("dao");
  if (quiet()) { diceLine(write(m, false), m); return; }
  if (m.kind === "action") {
    const box = write(m, true), o = seatOf(m.player);
    wave(o);
    if (m.roll) {
      const rise = m.test === "breakthrough", good = m.outcome === "success";
      if (rise) { work(o, true); strike(o); await wait(900); strike(o); await wait(500); }
      await rollDie(m);
      diceLine(box, m);
      const word = rise ? (good ? state.players.find((p) => p.id === m.player).realm : "The heavens refuse") : { success: "Success", cost: "Success, at a cost", failure: "Failure" }[m.outcome];
      if (good) { wave(o); if (rise) { setTimeout(() => wave(o), 350); setTimeout(() => wave(o), 700); } }
      if (m.outcome === "failure") { o.box.classList.add("shake"); setTimeout(() => o.box.classList.remove("shake"), 750); }
      await omen(word, m.outcome, rise ? 2600 : 1300);
      work(o, false);
      await endDie();
    }
    await light(o, dao);
  } else if (m.kind === "narration") {
    $("runes").classList.remove("wake");
    void $("runes").getBoundingClientRect();
    $("runes").classList.add("wake");
    wave(dao);
    write(m, true);
  } else write(m, true);
}
const queue = [];
let playing = false;
async function drain() {
  if (playing) return;
  playing = true;
  try { while (queue.length) await play(queue.shift()); }
  finally { playing = false; $("stage").classList.remove("hush"); paint(); }
}

/* ---- Talking to the host's PC ---- */
// Links carry their secret after the #, which browsers never send to servers.
const hash = new URLSearchParams(location.hash.slice(1));
if (hash.has("host")) localStorage.setItem("rp_token", hash.get("host"));
if (hash.has("seat")) localStorage.setItem("rp_token", hash.get("seat"));
const invite = hash.get("invite");
const clearHash = () => history.replaceState(null, "", location.pathname);
if (hash.has("host") || hash.has("seat")) clearHash();
window.addEventListener("hashchange", () => location.reload());

let sceneId = 0, last = 0, timer = 0, state = null, polling = false;
async function api(path, body) {
  const token = localStorage.getItem("rp_token");
  const res = await fetch(path, {
    method: body ? "POST" : "GET",
    headers: { ...(body ? { "Content-Type": "application/json" } : {}), ...(token ? { Authorization: `Bearer ${token}` } : {}) },
    body: body && JSON.stringify(body)
  }).catch(() => { throw new Error("The host's PC can't be reached right now."); });
  const data = await res.json().catch(() => null);
  if (!res.ok || !data) throw Object.assign(new Error(data?.error ?? "The host's PC can't be reached right now."), { status: data ? res.status : 0 });
  return data;
}
const fail = (e) => { $("error").textContent = e.message; };

function showHome(title, lead) {
  $("title").textContent = title;
  $("lead").textContent = lead;
  $("home").hidden = false;
}
for (const [key, [name, line, colour]] of Object.entries(PATHS)) {
  const label = el("label"), input = Object.assign(el("input"), { type: "radio", name: "path", value: key, checked: key === "body" });
  label.style.setProperty("--c", colour);
  label.append(input, sphere(27, 170, colour).cv, el("b", name), el("span", line));
  $("paths").append(label);
}
function chosen() { for (const s of spheres) { const r = s.cv.parentElement?.querySelector("input"); if (r) s.aim = r.checked ? 1.5 : .22; } }
$("paths").onchange = chosen;
chosen();

async function start() {
  setStage(null);
  try {
    if (invite) {
      const i = await api(`/api/invite?code=${encodeURIComponent(invite)}`);
      return showHome(i.title, `${i.host} waits at the valley's mouth and asks you to walk beside them.`);
    }
    if (!localStorage.getItem("rp_token")) return showClosed("Open the link you were given to enter.");
    const home = await api("/api/home");
    if (!home.host) return openScene(0);
    showHome("The Forbidden Valley", "The valley opens once in a generation. Who walks in?");
    $("past").hidden = !home.scenes.length;
    for (const s of home.scenes) {
      const b = el("button", `${new Date(s.created_at).toLocaleString([], { dateStyle: "medium", timeStyle: "short" })}${s.status === "ended" ? " (ended)" : ""}`);
      b.onclick = () => openScene(s.id);
      $("scenes").append(b);
    }
  } catch (e) { fail(e); }
}
function showClosed(text) { $("home").hidden = false; $("enter").hidden = true; $("lead").textContent = text; }

$("enter").onsubmit = async (ev) => {
  ev.preventDefault();
  $("error").textContent = "";
  $("enter-button").disabled = true;
  const who = { name: $("name").value, path: document.querySelector("[name=path]:checked").value };
  try {
    if (invite) {
      localStorage.setItem("rp_token", (await api("/api/join", { ...who, invite })).token);
      clearHash();
      openScene(0);
    } else openScene((await api("/api/scenes", who)).scene);
  } catch (e) { fail(e); } finally { $("enter-button").disabled = false; }
};

function openScene(id) {
  sceneId = id;
  last = 0;
  $("story").replaceChildren();
  $("home").hidden = true;
  poll();
}

async function poll() {
  clearTimeout(timer);
  if (polling) return;
  polling = true;
  let again = 2000;
  try {
    const first = !last;
    state = await api(`/api/scene?id=${sceneId}&after=${last}`);
    sceneId = state.id;
    $("error").textContent = "";
    const fresh = state.messages.filter((m) => m.id > last);
    if (fresh.length) last = fresh.at(-1).id;
    if (first) {
      $("app").dataset.view = "scene";
      $("scene").hidden = false;
      paint();
      const opening = fresh.length === 1; // a brand new scene begins with the Dao speaking
      if (opening) queue.push(...fresh); else for (const m of fresh) diceLine(write(m, false), m);
    } else queue.push(...fresh);
    if (queue.length) drain(); else if (!playing) paint();
    if (state.status !== "open") again = 15000;
  } catch (e) {
    fail(e);
    again = [401, 403, 404].includes(e.status) ? 0 : 5000;
  } finally { polling = false; }
  if (again) timer = setTimeout(poll, document.hidden ? Math.max(again, 5000) : again);
}
document.addEventListener("visibilitychange", () => { if (!document.hidden && state) poll(); });

function paint() {
  const open = state.status === "open", friend = state.players.find((p) => p.id !== state.you), me = state.players.find((p) => p.id === state.you);
  $("title").textContent = state.title;
  setStage(state.players, state.you);
  const dao = orbs.get("dao"), writing = open && state.narrator === "writing";
  work(dao, writing);
  dao.line.textContent = !open ? "This scene has ended" : {
    writing: "is writing…",
    resting: "rests while the host's PC is busy. Your actions are saved",
    unreachable: "is silent. Your actions are saved"
  }[state.narrator] ?? (!state.waiting ? "" : friend?.here ? "listens for your companion…" : "considers your action…");

  $("act").hidden = !open;
  $("act").classList.toggle("waiting", state.waiting);
  $("send").disabled = state.waiting;
  const was = $("stats").querySelector(":checked")?.value ?? "";
  const options = [["", "No roll", ""], ...Object.entries(me.stats).map(([k, v]) => [k, k[0].toUpperCase() + k.slice(1), v]), ...(state.canBreakThrough ? [["breakthrough", "Break through", ""]] : [])];
  if ($("stats").dataset.for !== JSON.stringify(options)) {
    $("stats").dataset.for = JSON.stringify(options);
    $("stats").querySelectorAll("label").forEach((l) => l.remove());
    for (const [value, name, n] of options) {
      const l = el("label", "", value === "breakthrough" ? "rise" : "");
      l.append(Object.assign(el("input"), { type: "radio", name: "stat", value, checked: value === was }), name);
      if (n) l.append(el("b", n));
      $("stats").append(l);
    }
    if (!$("stats").querySelector(":checked")) $("stats").querySelector("input").checked = true;
  }
  $("host-tools").hidden = !state.isHost || !open;
  $("invite").textContent = state.invite ? "Invite a friend" : `New link for ${friend?.name ?? "your friend"}`;
}

$("act").onsubmit = async (ev) => {
  ev.preventDefault();
  if ($("send").disabled || !$("text").value.trim()) return;
  $("send").disabled = true;
  try {
    await api("/api/action", { scene: sceneId, text: $("text").value, stat: $("stats").querySelector(":checked")?.value ?? "" });
    $("text").value = "";
    $("stats").querySelector("input").checked = true;
    poll();
  } catch (e) { fail(e); $("send").disabled = false; }
};
$("text").onkeydown = (ev) => { if (ev.key === "Enter" && !ev.shiftKey && !ev.isComposing && matchMedia("(pointer: fine)").matches) { ev.preventDefault(); $("act").requestSubmit(); } };

function ask(title, text, yes, link) {
  $("ask-title").textContent = title;
  $("ask-text").textContent = text;
  $("ask-yes").textContent = yes ?? "";
  $("ask-yes").hidden = !yes;
  $("link").hidden = !link;
  $("link").value = link ?? "";
  $("ask").returnValue = "";
  $("ask").showModal();
  if (link) $("link").select();
  return new Promise((r) => $("ask").addEventListener("close", () => r($("ask").returnValue === "yes"), { once: true }));
}
$("invite").onclick = async () => {
  if (!state?.isHost) return;
  try {
    if (!state.publicUrl) return void await ask("The link isn't ready", "Look at the game's window on your PC. It says when friends can join.");
    const name = state.players.find((p) => p.id !== state.you)?.name;
    if (!state.invite && !await ask(`New link for ${name}?`, "Their old link will stop working. They keep their cultivator.", "Make a new link")) return;
    const part = state.invite ? `invite=${state.invite.code}` : `seat=${(await api("/api/return-link", { scene: sceneId })).token}`;
    const link = `${state.publicUrl}/#${part}`;
    if (await ask(name ? `Link for ${name}` : "Invite a friend", "Send this to your friend only. It opens their seat.", "Copy link", link)) {
      await navigator.clipboard.writeText(link).catch(() => { throw new Error("The link couldn't be copied. Open Invite again and copy it by hand."); });
    }
  } catch (e) { fail(e); }
};
$("end").onclick = async () => {
  if (!await ask("End this scene?", "It ends for both of you. You can still read the story.", "End scene")) return;
  try { await api("/api/end", { scene: sceneId }); poll(); } catch (e) { fail(e); }
};

start();
