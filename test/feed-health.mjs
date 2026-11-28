import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { mock } from "node:test";
import { TerminalEvents, registerEvents } from "../dist/events.js";

const scenario = process.argv[2];
const tick = async () => { for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r)); };

function harness(call) {
  const health = { close() {}, call };
  const feed = new TerminalEvents("t3", health);
  const handlers = {};
  registerEvents({ server: { registerCapabilities() {}, setRequestHandler(m, _s, h) { handlers[m] = h; } } }, feed);
  feed.started = true;
  feed.online = true;
  feed.seed([{ address: "m2/t1", parent: "t3" }, { address: "t1", parent: "t3" }]);
  const ctx = { mcpReq: { envelope: { "io.modelcontextprotocol/protocolVersion": "2026-07-28" }, signal: new AbortController().signal } };
  return { feed, health, handlers, ctx };
}

// Runs a stream until its first notifications are out, then aborts it.
async function stream(handlers, ctx, args, cursor) {
  const abort = new AbortController(), sent = [];
  const mcpReq = { ...ctx.mcpReq, id: 7, signal: abort.signal, notify: async (n) => { sent.push(n); } };
  const done = handlers["events/stream"]({ name: "terminal.status", arguments: args, cursor }, { mcpReq });
  await tick();
  abort.abort();
  await done;
  return sent;
}

if (scenario === "heartbeat") {
  // A synthetic Core on the default 15-second heartbeat; the bridge's own environment is short.
  mock.timers.enable({ apis: ["setTimeout"] });
  const silence = async (heartbeatMs, expected) => {
    process.env.HC_HEARTBEAT_MS = heartbeatMs;
    const feed = new TerminalEvents("t3");
    try {
      await feed.ready();
      assert.equal(feed.online, true);
      mock.timers.tick(expected - 1);
      assert.equal(feed.online, true, `feed closed before ${expected} ms of silence with HC_HEARTBEAT_MS=${heartbeatMs}`);
      mock.timers.tick(1);
      assert.equal(feed.online, false, "a silent Core feed must time out");
    } finally { feed.close(); }
  };
  try {
    await silence("40", 45000);
    await silence("60000", 180000);
  } finally { mock.timers.reset(); }
} else {
  let state = "connected", calls = 0;
  const { feed, health, handlers, ctx } = harness(async () => { calls++; return { machines: [{ name: "m2", state }] }; });
  const args = { name: "terminal.status", arguments: { children: true } };
  try {
    feed.probe();
    await tick();
    if (scenario === "local") {
      const local = { name: args.name, arguments: { terminal: "t1" } };
      const remote = { name: args.name, arguments: { terminal: "m2/t1" } };
      const localCursor = feed.cursor(feed.scope(local.arguments));
      const remoteCursor = feed.cursor(feed.scope(remote.arguments));
      state = "unreachable";
      await feed.probe(true);
      const result = await handlers["events/poll"]({ ...local, cursor: localCursor }, ctx);
      assert.equal(result.truncated, false, "an unrelated machine must not truncate a local terminal");
      assert.equal(calls, 2, "local polls do not check machines");
      assert.equal((await handlers["events/poll"]({ ...remote, cursor: remoteCursor }, ctx)).truncated, true);
      const sent = await stream(handlers, ctx, local.arguments, result.cursor);
      assert.deepEqual(sent.map((n) => n.method), ["notifications/events/active"], "no coverage warning for a local terminal");
      assert.equal(sent[0].params.truncated, false);
      feed.receive("missed", { seq: 20, terminals: [{ address: "t1", parent: "t3" }] });
      assert.equal((await handlers["events/poll"]({ ...local, cursor: result.cursor }, ctx)).truncated, true, "a feed gap reaches every scope");
    } else {
      const scope = feed.scope({ children: true });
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
      await Promise.all([first, second]);
      feed.disconnected(new Error("offline"));
      await handlers["events/poll"]({ ...args, cursor: result.cursor }, ctx);
      assert.equal(calls, 3, "offline replay does not wait for a probe");
    }
  } finally { feed.close(); }
}
