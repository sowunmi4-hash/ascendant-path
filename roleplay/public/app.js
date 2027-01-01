const $ = (id) => document.getElementById(id);
const el = (tag, text, cls) => Object.assign(document.createElement(tag), { textContent: text ?? "", className: cls ?? "" });

// Links carry their secret after the #, which browsers never send to servers.
const hash = new URLSearchParams(location.hash.slice(1));
if (hash.has("host")) localStorage.setItem("rp_token", hash.get("host"));
if (hash.has("seat")) localStorage.setItem("rp_token", hash.get("seat"));
const invite = hash.get("invite");
if (hash.has("host") || hash.has("seat")) history.replaceState(null, "", location.pathname);
window.addEventListener("hashchange", () => location.reload());

let sceneId = 0, last = 0, timer = 0, state = null, isHost = false, polling = false;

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
  $("scene").hidden = true;
}

async function start() {
  try {
    if (invite) {
      const i = await api(`/api/invite?code=${encodeURIComponent(invite)}`);
      return showHome(i.title, `${i.host} invites you to walk beside them. Create your cultivator.`);
    }
    if (!localStorage.getItem("rp_token")) {
      $("lead").textContent = "Open the link you were given to enter.";
      return;
    }
    const home = await api("/api/home");
    if (!home.host) return openScene(0);
    isHost = true;
    showHome("The Forbidden Valley", "Create a cultivator to open a new scene, then invite a friend.");
    $("past").hidden = !home.scenes.length;
    for (const s of home.scenes) {
      const b = el("button", `${s.title}, ${new Date(s.created_at).toLocaleString()}${s.status === "ended" ? " (ended)" : ""}`, "secondary");
      b.onclick = () => openScene(s.id);
      const li = el("li");
      li.append(b);
      $("scenes").append(li);
    }
  } catch (e) { $("lead").textContent = ""; fail(e); }
}

$("enter").onsubmit = async (ev) => {
  ev.preventDefault();
  $("error").textContent = "";
  $("enter-button").disabled = true;
  const who = { name: $("name").value, path: document.querySelector("[name=path]:checked").value };
  try {
    if (invite) {
      const { token } = await api("/api/join", { ...who, invite });
      localStorage.setItem("rp_token", token);
      history.replaceState(null, "", location.pathname);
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
    state = await api(`/api/scene?id=${sceneId}&after=${last}`);
    sceneId = state.id;
    $("error").textContent = "";
    draw();
    if (state.status !== "open") again = 15000;
  } catch (e) {
    fail(e);
    again = [401, 403, 404].includes(e.status) ? 0 : 5000;
  } finally { polling = false; }
  if (again) timer = setTimeout(poll, document.hidden ? Math.max(again, 5000) : again);
}
document.addEventListener("visibilitychange", () => { if (!document.hidden && state) poll(); });

function draw() {
  $("scene").hidden = false;
  $("title").textContent = state.title;
  const open = state.status === "open";
  const friend = state.players.find((p) => p.id !== state.you);
  $("lead").textContent = !open ? "This scene has ended." : friend ? "" : "You are alone here, for now.";

  $("players").replaceChildren(...state.players.map((p) => {
    const card = el("article", "", p.id === state.you ? "card you" : "card");
    const stats = el("dl");
    for (const [k, v] of Object.entries(p.stats)) { const d = el("div"); d.append(el("dt", k), el("dd", v)); stats.append(d); }
    card.append(el("h2", p.name + (p.id === state.you ? " (you)" : "")), el("p", `${p.path}, ${p.realm}`),
      el("p", `Successes towards a breakthrough: ${p.insights} of ${state.insightsNeeded}`), stats);
    if (p.id !== state.you) card.append(el("p", p.here ? "Here now" : "Away"));
    return card;
  }));

  const names = new Map(state.players.map((p) => [p.id, p.name]));
  const nearEnd = innerHeight + scrollY > document.body.scrollHeight - 320;
  for (const m of state.messages) {
    if (m.id <= last) continue;
    last = m.id;
    const box = el("div", "", m.kind), p = el("p");
    if (m.kind === "action") p.append(el("b", `${names.get(m.player)}: `));
    p.append(m.text);
    box.append(p);
    if (m.dice) box.append(el("p", m.dice, `dice ${m.outcome}`));
    $("story").append(box);
    if (nearEnd) $("act").scrollIntoView({ block: "end" });
  }

  $("narrator").textContent = !open ? "" : {
    writing: "The Heavenly Dao is writing…",
    resting: "The Heavenly Dao is resting while the host's PC is busy. Your actions are saved.",
    unreachable: "The Heavenly Dao is silent. Your actions are saved, and the host's PC will keep trying."
  }[state.narrator] ?? (state.waiting ? (friend?.here ? "The Heavenly Dao listens for your companion…" : "The Heavenly Dao considers your action…") : "");

  $("act").hidden = !open;
  $("send").disabled = state.waiting;
  const bt = $("stat").querySelector("[value=breakthrough]");
  bt.disabled = !state.canBreakThrough;
  if (bt.disabled && bt.selected) $("stat").value = "";

  $("host-tools").hidden = !state.isHost || !open;
  if (!state.invite && $("link").value.includes("#invite=")) $("link").hidden = true; // used up
  $("invite").textContent = state.invite ? "Invite a friend" : `New link for ${friend?.name ?? "your friend"}`;
  $("invite").disabled = !state.publicUrl;
  $("invite").title = state.publicUrl ? "" : "The public link isn't ready. Look at the game's window on your PC.";
}

$("act").onsubmit = async (ev) => {
  ev.preventDefault();
  $("send").disabled = true;
  try {
    await api("/api/action", { scene: sceneId, text: $("text").value, stat: $("stat").value });
    $("text").value = "";
    $("stat").value = "";
    poll();
  } catch (e) { fail(e); $("send").disabled = false; }
};

$("invite").onclick = async () => {
  try {
    if (!state.invite && !confirm("This makes a new link and turns off your friend's old one. Continue?")) return;
    const part = state.invite ? `invite=${state.invite.code}` : `seat=${(await api("/api/return-link", { scene: sceneId })).token}`;
    const link = `${state.publicUrl}/#${part}`;
    $("link").value = link;
    $("link").hidden = false;
    $("link").select();
    const copied = await navigator.clipboard?.writeText(link).then(() => true, () => false);
    $("invite").blur();
    $("lead").textContent = copied ? "Link copied. Send it to your friend only." : "Copy the link below and send it to your friend only.";
  } catch (e) { fail(e); }
};
$("end").onclick = async () => {
  if (!confirm("End this scene for both of you?")) return;
  try { await api("/api/end", { scene: sceneId }); poll(); } catch (e) { fail(e); }
};

start();
