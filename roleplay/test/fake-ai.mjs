// A stand-in for the local AI, used by the tests.
import http from "node:http";
export async function fakeAi({ loaded = ["test-model"] } = {}) {
  const ai = { prompts: [], broken: false, delay: 0 };
  const server = http.createServer(async (req, res) => {
    const json = (s, b) => { res.writeHead(s, { "Content-Type": "application/json" }); res.end(JSON.stringify(b)); };
    if (req.url === "/v1/models") return json(200, { data: [{ id: "big-model" }, { id: "test-model" }] });
    if (req.url === "/api/ps") return json(200, { models: loaded.map((name) => ({ name })) });
    let raw = "";
    for await (const c of req) raw += c;
    if (ai.broken) return json(500, { error: "broken" });
    const body = JSON.parse(raw);
    ai.prompts.push(body);
    await new Promise((r) => setTimeout(r, ai.delay));
    json(200, { choices: [{ message: { content: `<think>hm</think>The old woman lifts her gaze, and the mist behind her draws one slow breath. "So," she says, "the valley has heard you." (reply ${ai.prompts.length})` } }] });
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  ai.url = `http://127.0.0.1:${server.address().port}/v1`;
  ai.close = () => { server.closeAllConnections(); server.close(); };
  return ai;
}
