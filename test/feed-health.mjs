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

if (scenario === "fresh") {
  // A terminal returned by herdr_run is valid before the feed has read its `created` event.
  const { feed, handlers, ctx } = harness(async () => ({ machines: [] }));
  try {
    const fresh = { name: "terminal.status", arguments: { terminal: "t7" } };
    const first = await handlers["events/poll"](fresh, ctx);
    assert.equal(first.events.length, 0);
    const sent = await stream(handlers, ctx, fresh.arguments, null);
    assert.equal(sent[0].method, "notifications/events/active", "stream accepts an address the feed has not seen");
    feed.receive("event", { seq: 1, terminal: "t7", type: "finished", data: { reason: "exited" } });
    feed.receive("event", { seq: 2, terminal: "t7", type: "removed", data: {} });
    const replay = await handlers["events/poll"]({ ...fresh, cursor: first.cursor }, ctx);
    assert.deepEqual(replay.events.map((e) => e.data.change), ["finished"], "a null-cursor start replays after removal");
    assert.equal((await handlers["events/poll"]({ ...fresh, arguments: { terminal: "never/existed" } }, ctx)).events.length, 0);
  } finally { feed.close(); }
} else if (scenario === "machine") {
  // m3's health must not truncate m2/t1; children and feed-wide gaps still do.
  let m3 = "connected", inventory = ["m2", "m3"], fail = false;
  const { feed, handlers, ctx } = harness(async () => {
    if (fail) throw new Error("probe failed");
    return { machines: inventory.map((name) => ({ name, state: name === "m3" ? m3 : "connected" })) };
  });
  const name = "terminal.status";
  const m2 = { name, arguments: { terminal: "m2/t1" } }, kids = { name, arguments: { children: true } };
  const poll = (req, cursor) => handlers["events/poll"]({ ...req, cursor }, ctx);
  const cursorOf = (req) => feed.cursor(feed.scope(req.arguments));
  try {
    feed.probe();
    await tick();
    let c2 = (await poll(m2, cursorOf(m2))).cursor, ck = (await poll(kids, cursorOf(kids))).cursor;
    m3 = "unreachable";
    const down = await poll(m2, c2);
    assert.equal(down.truncated, false, "m2/t1 stays healthy while m3 is down");
    c2 = down.cursor;
    const sent = await stream(handlers, ctx, m2.arguments, c2);
    assert.deepEqual(sent.map((n) => n.method), ["notifications/events/active"], "no coverage warning for m2/t1");
    assert.equal(sent[0].params.truncated, false);
    assert.equal((await poll(kids, ck)).truncated, true, "children stay conservative");
    m3 = "connected";
    assert.equal((await poll(m2, c2)).truncated, false, "m3 recovery does not reach m2/t1");
    const m3Scope = { name, arguments: { terminal: "m3/t1" } };
    const c3 = cursorOf(m3Scope);
    const live = (args, cursor) => {
      const abort = new AbortController(), sent = [];
      const mcpReq = { ...ctx.mcpReq, id: 8, signal: abort.signal, notify: async (n) => { sent.push(n); } };
      return { sent, done: handlers["events/stream"]({ name, arguments: args, cursor }, { mcpReq }), abort };
    };
    const gone = live(m3Scope.arguments, feed.cursor(feed.scope(m3Scope.arguments)));
    const kept = live(m2.arguments, c2);
    await tick();
    inventory = ["m2"];
    await feed.probe(true);
    await tick();
    gone.abort.abort(); kept.abort.abort();
    await Promise.all([gone.done, kept.done]);
    const actives = (sent) => sent.filter((n) => n.method === "notifications/events/active").map((n) => n.params.truncated);
    assert.deepEqual(actives(gone.sent), [false, true], "push reports the gap when its machine disappears");
    assert.deepEqual(actives(kept.sent), [false], "known m2 ignores m3's disappearance");
    assert.equal((await poll(m3Scope, c3)).truncated, true, "an absent machine truncates its own scope");
    assert.equal((await poll(m2, c2)).truncated, false);
    assert.ok(!feed.marks.has("m3"), "bookkeeping follows the current inventory");
    for (let i = 0; i < 20; i++) { inventory = ["m2", `x${i}`]; await feed.probe(true); }
    assert.ok(feed.marks.size <= 2, `marks bounded by inventory, got ${feed.marks.size}`);
    inventory = ["m2"];
    await feed.probe(true);
    c2 = (await poll(m2, c2)).cursor;
    fail = true;
    await feed.probe(true);
    const failedAt = feed.gen;
    assert.equal(feed.marks.get("m2"), failedAt, "a failed probe marks every known machine once");
    await feed.probe(true);
    assert.equal(feed.gen, failedAt, "repeated failures do not add gaps");
    assert.equal((await poll(m2, c2)).truncated, true, "a failed probe is shared uncertainty");
    fail = false;
    assert.equal((await poll(m2, c2)).truncated, true, "recovery from unknown health reports a gap");
    c2 = (await poll(m2, c2)).cursor;
    assert.equal((await poll(m2, c2)).truncated, false);
    feed.receive("missed", { seq: 20, terminals: [] });
    assert.equal((await poll(m2, c2)).truncated, true, "a feed-wide gap reaches m2/t1");
  } finally { feed.close(); }
} else if (scenario === "heartbeat") {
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
