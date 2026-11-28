import assert from "node:assert/strict";
import { resolve } from "node:path";
import { HcClient } from "../dist/hc.js";
import { TerminalEvents, registerEvents } from "../dist/events.js";

if (process.argv[2] === "hello") {
  const client = new HcClient({ bin: resolve("test/deadline-hc.mjs") });
  const health = new HcClient({ bin: resolve("test/deadline-hc.mjs"), helloTimeoutMs: 100 });
  try {
    const tool = client.call("tool");
    await assert.rejects(health.call("machine.list", {}, { timeoutMs: 200 }), /timed out/);
    assert.deepEqual(await tool, {});
  } finally { client.close(); health.close(); }
} else {
  let state = "connected", calls = 0;
  const health = { close() {}, call: async () => { calls++; return { machines: [{ name: "m2", state }] }; } };
  const feed = new TerminalEvents("t3", health);
  const handlers = {};
  registerEvents({ server: { registerCapabilities() {}, setRequestHandler(m, _s, h) { handlers[m] = h; } } }, feed);
  feed.started = true;
  feed.online = true;
  feed.seed([{ address: "m2/t1", parent: "t3" }]);
  const scope = feed.scope({ children: true });
  const ctx = { mcpReq: { envelope: { "io.modelcontextprotocol/protocolVersion": "2026-07-28" }, signal: new AbortController().signal } };
  const args = { name: "terminal.status", arguments: { children: true } };
  try {
    feed.probe();
    await new Promise((r) => setImmediate(r));
    const cursor = feed.cursor(scope);
    state = "unreachable";
    const result = await handlers["events/poll"]({ ...args, cursor }, ctx);
    assert.equal(result.truncated, true, "cursor poll must observe a new remote outage");
    assert.equal(calls, 2);
    const remote = feed.scope({ terminal: "m2/t1" });
    const remoteCursor = feed.cursor(remote);
    let release;
    health.call = () => { calls++; return new Promise((r) => { release = r; }); };
    const first = handlers["events/poll"]({ ...args, cursor: result.cursor }, ctx);
    const second = handlers["events/poll"]({ ...args, arguments: { terminal: "m2/t1" }, cursor: remoteCursor }, ctx);
    await new Promise((r) => setImmediate(r));
    assert.equal(calls, 3, "concurrent polls share the probe");
    release({ machines: [{ name: "m2", state: "connected" }] });
    assert.equal((await first).truncated, true);
    assert.equal((await second).truncated, true);
    feed.online = false;
    const offline = await handlers["events/poll"]({ ...args, cursor: result.cursor }, ctx);
    assert.equal(offline.truncated, true);
    assert.equal(calls, 3, "offline replay does not wait for a probe");
  } finally { feed.close(); }
}
