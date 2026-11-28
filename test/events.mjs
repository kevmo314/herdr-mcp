import assert from "node:assert/strict";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { spawn } from "node:child_process";
import {
  mkdtempSync,
  writeFileSync,
  readFileSync,
  rmSync,
  existsSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { once } from "node:events";
import { TerminalEvents, registerEvents } from "../dist/events.js";
import { HcClient } from "../dist/hc.js";

const home = mkdtempSync(join(tmpdir(), "herdr-events-"));
const previousHc = process.env.HERDR_MCP_HC;
process.env.HERDR_MCP_HC = join(home, "nonexistent-hc");
const pids = join(home, "pids"),
  script = join(home, "fixture.json");
const snapshot = {
  seq: 10,
  terminals: [
    {
      address: "t1",
      name: "alpha",
      parent: "t3",
      status: { state: "working" },
    },
    {
      address: "m2/t1",
      name: "remote",
      parent: "t3",
      status: { state: "working" },
    },
    {
      address: "t9",
      name: "other",
      parent: null,
      status: { state: "working" },
    },
  ],
};
const event = (seq, terminal, type, data) => ({
  method: "event",
  params: { seq, terminal, type, data },
});
writeFileSync(
  script,
  JSON.stringify({
    snapshot,
    steps: [
      [{ method: "heartbeat", params: { seq: 100 } }],
      [
        event(11, "t1", "status", { status: { state: "done" } }),
        event(12, "t1", "status", { status: null }),
        event(13, "t1", "finished", {
          exit_code: 0,
          signal: null,
          reason: "exited",
          finished_ms: Date.now() - 60000,
        }),
        event(14, "t1", "removed", {}),
        event(15, "m2/t1", "status", {
          status: { state: "blocked", kind: "question" },
        }),
        event(16, "m2/t1", "status", { status: { state: "blocked", kind: "permission" } }),
        event(17, "m2/t1", "lost", { signal: 9, reason: "signaled" }),
        event(18, "m2/t1", "status", { status: null }),
      ],
      [
        {
          method: "missed",
          params: { seq: 20, terminals: snapshot.terminals },
        },
      ],
      [event(21, "t1", "status", { status: { state: "idle" } })],
      [
        event(22, "t1", "restarted", {
          address: "t1",
          name: "alpha",
          parent: "t3",
          status: { state: "working" },
        }),
        event(23, "t1", "status", { status: { state: "idle" } }),
      ],
      Array.from({ length: 1001 }, (_, i) =>
        event(24 + i, "t1", "status", {
          status: { state: i % 2 ? "idle" : "blocked" },
        }),
      ),
      { exit: true },
    ],
  }),
);
const env = {
  HOME: home,
  XDG_CONFIG_HOME: join(home, "config"),
  XDG_DATA_HOME: join(home, "data"),
  XDG_CACHE_HOME: join(home, "cache"),
  PATH: `${dirname(process.execPath)}:/usr/bin:/bin`,
  HERDR_MCP_HC: resolve("test/fake-hc.mjs"),
  FAKE_CORE_SCRIPT: script,
  FAKE_CORE_PIDS: pids,
  HC_TERMINAL_ID: "t3",
  HERDR_MCP_EVENTS: "1",
};
const meta = {
  "io.modelcontextprotocol/protocolVersion": "2026-07-28",
  "io.modelcontextprotocol/clientCapabilities": {},
};
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
function server(extra = {}) {
  const child = spawn(process.execPath, [resolve("dist/index.js")], {
    env: { ...env, ...extra },
    stdio: ["pipe", "pipe", "pipe"],
  });
  let errors = "",
    id = 0;
  const pending = new Map(),
    notes = [];
  child.stderr.on("data", (data) => {
    errors += data;
  });
  createInterface({ input: child.stdout }).on("line", (line) => {
    const msg = JSON.parse(line);
    if (msg.id !== undefined && pending.has(msg.id)) {
      pending.get(msg.id)(msg);
      pending.delete(msg.id);
    } else notes.push(msg);
  });
  return {
    child,
    notes,
    send(method, params = {}, requestId = ++id) {
      child.stdin.write(
        JSON.stringify({
          jsonrpc: "2.0",
          id: requestId,
          method,
          params: { _meta: meta, ...params },
        }) + "\n",
      );
      return new Promise((resolve) => pending.set(requestId, resolve));
    },
    notify(method, params) {
      child.stdin.write(
        JSON.stringify({ jsonrpc: "2.0", method, params }) + "\n",
      );
    },
    async close() {
      child.stdin.end();
      if (child.exitCode === null)
        await Promise.race([
          once(child, "exit"),
          pause(3000).then(() => {
            child.kill();
            throw Error(`server did not exit: ${errors}`);
          }),
        ]);
    },
  };
}
async function waitFor(predicate, label, attempts = 100) {
  for (let i = 0; i < attempts; i++) {
    if (predicate()) return;
    await pause(20);
  }
  throw Error(`Timed out: ${label}`);
}
const s = server();
try {
  const guarded = new HcClient();
  try { await assert.rejects(guarded.connect(), /could not start/); }
  finally { guarded.close(); }
  const discover = await s.send("server/discover");
  assert.deepEqual(
    discover.result.capabilities.extensions["io.modelcontextprotocol/events"],
    {},
  );
  const listing = await s.send("events/list");
  assert.deepEqual(listing.result.events[0].delivery, ["poll", "push"]);
  const args = { name: "terminal.status", arguments: { terminal: "t1" } };
  const initial = await s.send("events/poll", args);
  assert.equal(initial.result.events.length, 0);
  assert.ok(existsSync(pids + ".feed"));
  const feed = Number(readFileSync(pids + ".feed", "utf8"));
  const children = await s.send("events/poll", {
    name: args.name,
    arguments: { children: true },
  });
  const other = await s.send("events/poll", {
    ...args,
    arguments: { terminal: "t9" },
    cursor: initial.result.cursor,
  });
  assert.equal(other.error.code, -32602);
  assert.equal(
    (await s.send("events/poll", { ...args, arguments: {} })).error.code,
    -32602,
  );
  assert.equal(
    (
      await s.send("events/poll", {
        ...args,
        arguments: { terminal: "missing" },
      })
    ).error.code,
    -32602,
  );
  const streamId = 801;
  const secondStream = 802;
  void s.send(
    "events/stream",
    {
      name: args.name,
      arguments: { children: true },
      cursor: children.result.cursor,
      heartbeatMs: 5000,
    },
    secondStream,
  );
  await waitFor(
    () =>
      s.notes.some(
        (n) =>
          n.params?._meta?.["io.modelcontextprotocol/subscriptionId"] ===
          secondStream,
      ),
    "second stream active",
  );
  void s.send(
    "events/stream",
    { ...args, cursor: initial.result.cursor },
    streamId,
  );
  await waitFor(
    () => s.notes.some((n) => n.method === "notifications/events/active"),
    "stream active",
  );
  process.kill(feed, "SIGUSR1");
  await pause(60);
  const afterHeartbeat = await s.send("events/poll", {
    ...args,
    cursor: initial.result.cursor,
  });
  process.kill(feed, "SIGUSR1");
  await waitFor(
    () =>
      s.notes.filter(
        (n) =>
          n.method === "notifications/events/event" &&
          n.params._meta["io.modelcontextprotocol/subscriptionId"] === streamId,
      ).length === 2,
    "stream events",
  );
  const poll = await s.send("events/poll", {
    ...args,
    cursor: afterHeartbeat.result.cursor,
    maxEvents: 1,
  });
  assert.equal(poll.result.events[0].data.status, "done");
  assert.equal(poll.result.hasMore, true);
  const next = await s.send("events/poll", {
    ...args,
    cursor: poll.result.cursor,
  });
  assert.equal(next.result.events[0].data.change, "finished");
  const remote = await s.send("events/poll", {
    name: args.name,
    arguments: { children: true },
    cursor: children.result.cursor,
  });
  assert.deepEqual(
    remote.result.events.map((e) => e.data.terminal),
    ["t1", "t1", "m2/t1", "m2/t1", "m2/t1"],
  );
  assert.equal(remote.result.events[3].data.kind, "permission");
  assert.deepEqual(remote.result.events[4].data.exit, { code: null, signal: 9, reason: "signaled" });
  const age = await s.send("events/poll", {
    ...args,
    cursor: initial.result.cursor,
    maxAgeMs: 10000,
  });
  assert.equal(age.result.truncated, true);
  assert.deepEqual(
    age.result.events.map((e) => e.data.change),
    ["status"],
  );
  const ageId = 803;
  void s.send(
    "events/stream",
    { ...args, cursor: initial.result.cursor, maxAgeMs: 10000 },
    ageId,
  );
  await waitFor(
    () =>
      s.notes.some(
        (n) =>
          n.method === "notifications/events/event" &&
          n.params._meta["io.modelcontextprotocol/subscriptionId"] === ageId,
      ),
    "maxAge replay",
  );
  const ageNotes = s.notes.filter(
    (n) => n.params._meta["io.modelcontextprotocol/subscriptionId"] === ageId,
  );
  assert.equal(ageNotes[0].method, "notifications/events/active");
  assert.equal(ageNotes[0].params.truncated, true);
  assert.equal(ageNotes[1].params.data.change, "status");
  await waitFor(
    () =>
      s.notes.some(
        (n) =>
          n.method === "notifications/events/heartbeat" &&
          n.params._meta["io.modelcontextprotocol/subscriptionId"] ===
            secondStream,
      ),
    "stream heartbeat",
    400,
  );
  s.notify("notifications/cancelled", { requestId: ageId });
  s.notify("notifications/cancelled", { requestId: streamId });
  await pause(100);
  const count = s.notes.filter(
    (n) =>
      n.params._meta["io.modelcontextprotocol/subscriptionId"] === streamId,
  ).length;
  process.kill(feed, "SIGUSR1");
  await pause(100);
  assert.equal(
    s.notes.filter(
      (n) =>
        n.params._meta["io.modelcontextprotocol/subscriptionId"] === streamId,
    ).length,
    count,
  );
  await waitFor(
    () =>
      s.notes.some(
        (n) =>
          n.method === "notifications/events/active" &&
          n.params.truncated &&
          n.params._meta["io.modelcontextprotocol/subscriptionId"] ===
            secondStream,
      ),
    "second stream gap",
  );
  const missed = await s.send("events/poll", {
    ...args,
    cursor: next.result.cursor,
  });
  assert.equal(missed.result.truncated, true);
  assert.equal(missed.result.events.length, 0);
  process.kill(feed, "SIGUSR1");
  await pause(100);
  const acrossGap = await s.send("events/poll", {
    ...args,
    cursor: next.result.cursor,
  });
  assert.equal(acrossGap.result.truncated, true);
  const beforeReconnect = await s.send("events/poll", {
    ...args,
    cursor: missed.result.cursor,
  });
  assert.equal(beforeReconnect.result.events[0].data.status, "idle");
  process.kill(feed, "SIGUSR1");
  await pause(100);
  const restarted = await s.send("events/poll", {
    ...args,
    cursor: beforeReconnect.result.cursor,
  });
  assert.deepEqual(
    restarted.result.events.map((e) => e.data.change),
    ["restarted", "status"],
  );
  process.kill(feed, "SIGUSR1");
  await pause(100);
  const evicted = await s.send("events/poll", {
    ...args,
    cursor: restarted.result.cursor,
  });
  assert.equal(evicted.result.truncated, true);
  process.kill(feed, "SIGUSR1");
  await waitFor(
    () => Number(readFileSync(pids + ".feed", "utf8")) !== feed,
    "reconnect",
  );
  const reconnected = await s.send("events/poll", {
    ...args,
    cursor: beforeReconnect.result.cursor,
  });
  assert.equal(reconnected.result.truncated, true);
  s.notify("notifications/cancelled", { requestId: secondStream });
  const wrong = await s.send("events/list", {
    _meta: { ...meta, "io.modelcontextprotocol/protocolVersion": "2025-11-25" },
  });
  assert.equal(wrong.error.code, -32022);
  const tools = await s.send("tools/list");
  assert.ok(tools.result.tools.some((t) => t.name === "herdr_list"));
  const called = await s.send("tools/call", {
    name: "herdr_list",
    arguments: {},
  });
  assert.equal(called.result.isError, undefined);
  const off = server({ HERDR_MCP_EVENTS: "0" });
  try {
    const offDiscover = await off.send("server/discover");
    assert.equal(
      offDiscover.result.capabilities.extensions?.[
        "io.modelcontextprotocol/events"
      ],
      undefined,
    );
    assert.equal((await off.send("events/list")).error.code, -32601);
  } finally {
    await off.close();
  }
  const legacy = server();
  try {
    const initialized = await legacy.send("initialize", {
      _meta: undefined,
      protocolVersion: "2025-11-25",
      capabilities: {},
      clientInfo: { name: "fixture", version: "1" },
    });
    assert.equal(
      initialized.result.capabilities.extensions?.[
        "io.modelcontextprotocol/events"
      ],
      undefined,
    );
    legacy.notify("notifications/initialized", {});
    assert.equal(
      (await legacy.send("events/list", { _meta: undefined })).error.code,
      -32601,
    );
    assert.ok(
      (await legacy.send("tools/list", { _meta: undefined })).result.tools
        .length,
    );
  } finally {
    await legacy.close();
  }
  const sdk = new Client({ name: "fixture-sdk", version: "1" });
  const sdkTransport = new StdioClientTransport({
    command: process.execPath,
    args: [resolve("dist/index.js")],
    env,
  });
  try {
    await sdk.connect(sdkTransport);
    assert.ok(
      (await sdk.listTools()).tools.some((t) => t.name === "herdr_list"),
    );
    const result = await sdk.callTool({ name: "herdr_list", arguments: {} });
    assert.notEqual(result.isError, true);
  } finally {
    await sdk.close();
  }
  // A gap can arrive while the initial active notification is still in flight.
  // Events after the gap must be replayed from the gap, not the later head.
  const isolated = new TerminalEvents("t3");
  const handlers = {};
  registerEvents({ server: {
    registerCapabilities() {},
    setRequestHandler(method, _schema, handler) { handlers[method] = handler; },
  } }, isolated);
  isolated.ready = async () => {};
  isolated.online = true;
  isolated.seed(snapshot.terminals);
  let release;
  const sent = [];
  const controller = new AbortController();
  const pendingActive = new Promise((resolve) => { release = resolve; });
  const stream = handlers["events/stream"](
    { name: args.name, arguments: { terminal: "t1" } },
    { mcpReq: { id: 900, envelope: meta, signal: controller.signal,
      notify: async (note) => { sent.push(note); if (sent.length === 1) await pendingActive; } } },
  );
  try {
  await waitFor(() => sent.length === 1, "held active");
  isolated.receive("missed", { seq: 100, terminals: [] });
  isolated.receive("event", { seq: 101, terminal: "t1", type: "finished", data: { reason: "exited" } });
  release();
  await waitFor(() => sent.some((note) => note.method === "notifications/events/event"), "post-gap event");
  assert.equal(sent[1].params.truncated, true);
  assert.equal(sent[2].params.data.change, "finished");
  } finally {
    release();
    controller.abort();
    await stream;
    isolated.close();
  }
  // Retained matches survive unrelated eviction, gaps, and terminal removal.
  const replay = new TerminalEvents("t3");
  try {
    replay.online = true;
    replay.seed(snapshot.terminals);
    const selected = replay.scope({ terminal: "t1" });
    const start = replay.cursor(selected);
    replay.receive("event", { seq: 11, terminal: "t9", type: "finished", data: {} });
    replay.receive("event", { seq: 12, terminal: "t1", type: "finished", data: { reason: "exited" } });
    replay.receive("event", { seq: 13, terminal: "t1", type: "removed", data: {} });
    for (let i = 0; i < 999; i++) replay.receive("event", { seq: 14 + i, terminal: "t9", type: "finished", data: {} });
    replay.receive("missed", { seq: 2000, terminals: [] });
    const page = replay.batch(selected, replay.parseCursor(selected, start), 1);
    assert.equal(page.truncated, true);
    assert.equal(page.events[0].data.terminal, "t1");
    replay.validateFresh(selected, replay.parseCursor(selected, start));
    assert.throws(() => replay.validateFresh(selected, null), /address from herdr_run/);
    assert.equal(replay.batch(selected, replay.parseCursor(selected, page.cursor)).truncated, false);
    const oldId = page.events[0].eventId;
    replay.receive("event", { seq: 2001, terminal: "t1", type: "finished", data: {} });
    assert.notEqual(replay.batch(selected, replay.parseCursor(selected, page.cursor)).events[0].eventId, oldId);
  } finally { replay.close(); }

  // A stalled command hello holds the single probe slot; remote loss is reported once.
  let resolveProbe, calls = 0;
  const command = { close() {}, call: () => { calls++; return new Promise((resolve) => { resolveProbe = resolve; }); } };
  const health = new TerminalEvents("t3", command);
  try {
    health.online = true;
    health.seed(snapshot.terminals);
    const scope = health.scope({ children: true });
    const bootstrap = health.cursor(scope);
    health.probe();
    health.lastProbe = 0;
    health.probe();
    assert.equal(calls, 1);
    resolveProbe({ machines: [{ name: "m2", state: "unreachable" }] });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(health.batch(scope, health.parseCursor(scope, bootstrap)).truncated, true);
    const down = health.cursor(scope);
    health.lastProbe = 0;
    health.probe();
    resolveProbe({ machines: [{ name: "m2", state: "connected" }] });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(health.batch(scope, health.parseCursor(scope, down)).truncated, true);
    await new Promise((resolve) => setImmediate(resolve));
    const fresh = health.cursor(scope);
    assert.equal(health.batch(scope, health.parseCursor(scope, fresh)).truncated, false);
    health.lastProbe = 0;
    health.probe();
    resolveProbe({ machines: null });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(health.batch(scope, health.parseCursor(scope, fresh)).truncated, true);
    health.lastProbe = 0;
    health.probe();
    resolveProbe({ machines: [{ name: "m2", state: "connected" }] });
    await new Promise((resolve) => setImmediate(resolve));
    const cursor = health.cursor(scope);
    health.lastProbe = 0;
    health.probe();
    resolveProbe({ machines: [{ name: "m2", state: "unreachable" }] });
    await new Promise((resolve) => setImmediate(resolve));
    const loss = health.batch(scope, health.parseCursor(scope, cursor));
    assert.equal(loss.truncated, true);
    health.lastProbe = 0;
    health.probe();
    resolveProbe({ machines: [{ name: "m2", state: "unreachable" }] });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(health.batch(scope, health.parseCursor(scope, loss.cursor)).truncated, true);
    const unavailable = health.cursor(scope);
    health.lastProbe = 0;
    health.probe();
    resolveProbe({ machines: [{ name: "m2", state: "connected" }] });
    await new Promise((resolve) => setImmediate(resolve));
    const recovery = health.batch(scope, health.parseCursor(scope, unavailable));
    assert.equal(recovery.truncated, true);
    health.lastProbe = 0;
    health.probe();
    resolveProbe({ machines: [] });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(health.batch(scope, health.parseCursor(scope, recovery.cursor)).truncated, true);
  } finally { health.close(); }
  // An already uncertain stream warns once, stays quiet, then reports recovery.
  const degraded = new TerminalEvents("t3", { close() {}, call: async () => ({ machines: [] }) });
  degraded.online = true;
  degraded.machines = new Map([["m2", false]]);
  degraded.seed(snapshot.terminals);
  degraded.ready = async () => {};
  const degradedHandlers = {};
  registerEvents({ server: {
    registerCapabilities() {},
    setRequestHandler(method, _schema, handler) { degradedHandlers[method] = handler; },
  } }, degraded);
  const degradedAbort = new AbortController();
  const degradedNotes = [];
  const degradedStream = degradedHandlers["events/stream"](
    { name: args.name, arguments: { terminal: "m2/t1" }, cursor: degraded.cursor(degraded.scope({ terminal: "m2/t1" })) },
    { mcpReq: { id: 902, envelope: meta, signal: degradedAbort.signal,
      notify: async (note) => { degradedNotes.push(note); } } },
  );
  try {
    await waitFor(() => degradedNotes.length >= 2, "uncertain stream warning");
    assert.equal(degradedNotes[0].method, "notifications/events/active");
    assert.equal(degradedNotes[0].params.truncated, true);
    assert.equal(degradedNotes[1].method, "notifications/events/error");
    degraded.bus.emit("change", "coverage");
    await pause(100);
    assert.equal(degradedNotes.length, 2);
    degraded.machines = new Map([["m2", true]]);
    degraded.gap();
    await waitFor(() => degradedNotes.length === 3, "stream recovery");
    assert.equal(degradedNotes[2].method, "notifications/events/active");
    assert.equal(degradedNotes[2].params.truncated, true);
  } finally {
    degradedAbort.abort();
    await degradedStream;
    degraded.close();
  }
  const offline = new TerminalEvents("t3");
  try {
    offline.seed(snapshot.terminals);
    offline.started = true;
    offline.online = true;
    offline.gen = 1;
    const scope = offline.scope({ terminal: "t1" });
    const cursor = offline.cursor(scope);
    offline.receive("event", { seq: 11, terminal: "t1", type: "finished", data: {} });
    offline.disconnected(new Error("offline"));
    await offline.ready(true);
    const retained = offline.batch(scope, offline.parseCursor(scope, cursor));
    assert.equal(retained.truncated, true);
    assert.equal(retained.events.length, 1);
    offline.disconnected(new Error("still offline"));
    assert.equal(offline.batch(scope, offline.parseCursor(scope, retained.cursor)).truncated, true);
  } finally { offline.close(); }
  const waiting = new TerminalEvents();
  waiting.started = true;
  const readyOnClose = waiting.ready().catch(() => {});
  waiting.close();
  await readyOnClose;
  const cancelled = new TerminalEvents();
  cancelled.started = true;
  const readinessAbort = new AbortController();
  const readyOnAbort = cancelled.ready(false, readinessAbort.signal).catch(() => {});
  readinessAbort.abort();
  await readyOnAbort;
  cancelled.close();
  // Unrelated events must not postpone a quiet subscription's heartbeat.
  const quiet = new TerminalEvents("t3");
  const quietHandlers = {};
  registerEvents({ server: {
    registerCapabilities() {},
    setRequestHandler(method, _schema, handler) { quietHandlers[method] = handler; },
  } }, quiet);
  quiet.ready = async () => {};
  quiet.online = true;
  quiet.seed(snapshot.terminals);
  const quietAbort = new AbortController();
  const quietNotes = [];
  const quietStream = quietHandlers["events/stream"](
    { name: args.name, arguments: { terminal: "t1" }, heartbeatMs: 5000 },
    { mcpReq: { id: 901, envelope: meta, signal: quietAbort.signal,
      notify: async (note) => { quietNotes.push(note); } } },
  );
  let seq = 100;
  const traffic = setInterval(() => quiet.receive("event", {
    seq: ++seq, terminal: "t9", type: "finished", data: {},
  }), 400);
  try {
    await waitFor(() => quietNotes.some((note) => note.method === "notifications/events/heartbeat"), "heartbeat amid unrelated traffic", 300);
  } finally {
    clearInterval(traffic);
    quietAbort.abort();
    await quietStream;
    quiet.close();
  }
  // Run direct HcClient deadline checks in a child with fixture-only configuration.
  const deadlineChild = spawn(process.execPath, [resolve("test/hc-deadlines.mjs")], {
    env: { ...env, FIXTURE_MARKER: join(home, "deadline-marker") },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let deadlineErrors = "";
  deadlineChild.stderr.on("data", (data) => { deadlineErrors += data; });
  try {
    const [code] = await once(deadlineChild, "exit");
    assert.equal(code, 0, deadlineErrors);
  } finally {
    if (deadlineChild.exitCode === null && deadlineChild.signalCode === null) {
      deadlineChild.kill();
      await once(deadlineChild, "exit");
    }
  }
  // Events startup timing out must not cancel a concurrent ordinary tool hello.
  const slowServer = server({
    HERDR_MCP_HC: resolve("test/deadline-hc.mjs"),
    FIXTURE_MARKER: join(home, "slow-server-marker"),
    FIXTURE_SLOW_HELLO: "1",
  });
  try {
    const eventRequest = slowServer.send("events/poll", args);
    const toolRequest = slowServer.send("tools/call", { name: "herdr_list", arguments: {} });
    const [eventResult, toolResult] = await Promise.all([eventRequest, toolRequest]);
    assert.ok(eventResult.error);
    assert.equal(toolResult.result.isError, undefined);
  } finally { await slowServer.close(); }
  for (const scenario of ["coverage", "local", "heartbeat", "hello"]) {
    const child = spawn(process.execPath, [resolve("test/feed-health.mjs"), scenario], {
      env: { ...env, FIXTURE_MARKER: join(home, `health-${scenario}`), FIXTURE_SLOW_HELLO: "1" },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let errors = "";
    child.stderr.on("data", (data) => { errors += data; });
    try {
      const [code] = await once(child, "exit");
      assert.equal(code, 0, errors);
    } finally {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill();
        await once(child, "exit");
      }
    }
  }
  console.log("synthetic Events fixture passed");
} finally {
  try {
    await s.close();
    if (existsSync(pids))
      for (const pid of readFileSync(pids, "utf8")
        .trim()
        .split("\n")
        .map(Number)) {
        try {
          process.kill(pid, 0);
          throw Error(`fixture child ${pid} survived EOF`);
        } catch (e) {
          if (e.code !== "ESRCH") throw e;
        }
      }
  } finally {
    if (previousHc === undefined) delete process.env.HERDR_MCP_HC;
    else process.env.HERDR_MCP_HC = previousHc;
    rmSync(home, { recursive: true, force: true });
  }
}
