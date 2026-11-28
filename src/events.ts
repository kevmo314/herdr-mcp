import { randomBytes } from "node:crypto";
import { EventEmitter } from "node:events";
import {
  McpServer,
  ProtocolError,
  type ServerContext,
} from "@modelcontextprotocol/server";
import { z } from "zod";
import { HcClient } from "./hc.js";

const NAME = "terminal.status";
const VERSION = "2026-07-28";
type RecordInfo = {
  address: string;
  parent?: string | null;
  status?: { state?: string; kind?: string } | null;
};
type Occurrence = {
  eventId: string;
  name: string;
  timestamp: string;
  data: Record<string, unknown>;
  position: number;
  parent: string | null;
};
// `remote`: the scope can involve another machine, so machine health bears on its coverage;
// `machine` narrows that to one machine, null for every machine.
type Scope = { key: string; remote: boolean; machine: string | null; matches: (event: Occurrence) => boolean };
const machineOf = (address: string) => (address.includes("/") ? address.split("/")[0] : null);
// Core's default heartbeat; plain subscriptions do not negotiate it.
const CORE_HEARTBEAT_MS = 15000;
const invalid = (message: string): never => {
  throw new ProtocolError(-32602, message);
};
const missing = (message: string): never => {
  throw new ProtocolError(-32023, message);
};
const paramsSchema = z
  .object({
    name: z.string(),
    arguments: z.unknown(),
    cursor: z.string().nullable().optional(),
    maxAgeMs: z.number().int().nonnegative().optional(),
    maxEvents: z.number().int().positive().max(500).optional(),
    heartbeatMs: z.number().int().positive().optional(),
  })
  .passthrough();
const scopeSchema = z.union([
  z.strictObject({ terminal: z.string().min(1) }),
  z.strictObject({ children: z.literal(true) }),
]);
const descriptor = {
  name: NAME,
  description: "A terminal stops working or changes lifecycle state.",
  delivery: ["poll", "push"],
  inputSchema: z.toJSONSchema(scopeSchema),
  payloadSchema: {
    type: "object",
    properties: {
      terminal: { type: "string" },
      machine: { type: ["string", "null"] },
      parent: { type: ["string", "null"] },
      change: { type: "string" },
      status: { type: ["string", "null"] },
      kind: { type: "string" },
      exit: {
        type: "object",
        properties: {
          code: { type: ["integer", "null"] },
          signal: { type: ["integer", "string", "null"] },
          reason: { type: ["string", "null"] },
        },
      },
    },
    required: ["terminal", "machine", "parent", "change", "status"],
  },
};

export class TerminalEvents {
  private client: HcClient | null = null;
  private started = false;
  private stopped = false;
  private online = false;
  private error = "waiting for herdr-core";
  private retry: NodeJS.Timeout | undefined;
  private delay = 1000;
  private epoch = randomBytes(12).toString("hex");
  private gen = 0;
  private feedGap = 0;
  private watchdog?: NodeJS.Timeout;
  private lastProbe = 0;
  private probing: Promise<void> | null = null;
  private machines: Map<string, boolean> | null = null;
  private marks = new Map<string, number>();
  private position = 0;
  private floor = 0;
  private snapshotSeq = 0;
  private records = new Map<string, RecordInfo>();
  private ring: Occurrence[] = [];
  private bus = new EventEmitter();
  constructor(private readonly caller?: string, private readonly command?: HcClient) {
    this.bus.setMaxListeners(0);
  }
  private gap(feedWide = true) {
    this.gen++;
    if (feedWide) this.feedGap = this.gen;
    this.bus.emit("change", "gap");
  }
  private heartbeatMs() {
    const value = Number(process.env.HC_HEARTBEAT_MS);
    return Number.isFinite(value) ? Math.max(CORE_HEARTBEAT_MS, value) : CORE_HEARTBEAT_MS;
  }
  private arm(client: HcClient) {
    clearTimeout(this.watchdog);
    this.watchdog = setTimeout(() => {
      if (this.client !== client) return;
      client.close();
      this.client = null;
      this.disconnected(new Error("Core event feed timed out"));
    }, 3 * this.heartbeatMs());
  }
  private probe(force = false): Promise<void> {
    if (this.probing) return this.probing;
    if (!this.command || (!force && Date.now() - this.lastProbe < this.heartbeatMs())) return Promise.resolve();
    this.lastProbe = Date.now();
    this.probing = this.command.call<any>("machine.list", {}, { timeoutMs: 5000 }).then((result) => {
      if (this.stopped) return;
      if (!Array.isArray(result?.machines) || result.machines.some((m: any) =>
        !m || typeof m.name !== "string" || typeof m.state !== "string")) throw new Error("Invalid machine list");
      const next = new Map<string, boolean>(result.machines.map((m: any) => [m.name, m.state === "connected"]));
      const prev = this.machines;
      this.machines = next;
      const changed = [...new Set([...next.keys(), ...(prev?.keys() ?? [])])].filter((name) => prev?.get(name) !== next.get(name));
      for (const name of this.marks.keys()) if (!next.has(name)) this.marks.delete(name);
      if (changed.length) {
        this.gap(false);
        for (const name of changed) if (next.has(name)) this.marks.set(name, this.gen);
      } else this.bus.emit("change", "coverage");
    }).catch(() => {
      if (this.stopped) return;
      const prev = this.machines;
      this.machines = null;
      if (!prev) return void this.bus.emit("change", "coverage");
      this.gap(false);
      for (const name of prev.keys()) this.marks.set(name, this.gen);
    }).finally(() => { this.probing = null; });
    return this.probing;
  }
  async pollCoverage(scope: Scope, cursor: [string, string, number, number] | null) {
    if (cursor && this.online && scope.remote)
      await this.probe(true);
  }
  uncertain(scope: Scope) {
    if (!this.online) return true;
    if (!scope.remote || !this.command) return false;
    const m = this.machines;
    return m === null || (scope.machine === null ? [...m.values()].includes(false) : m.get(scope.machine) !== true);
  }
  // The newest gap a cursor for this scope must have seen: feed-wide ones, plus its own machine's health.
  // A machine without a mark has disappeared or was never seen, so any gap may be its own.
  private watermark(scope: Scope) {
    if (!scope.remote) return this.feedGap;
    return scope.machine === null ? this.gen : Math.max(this.feedGap, this.marks.get(scope.machine) ?? this.gen);
  }

  private seed(terminals: unknown) {
    this.records.clear();
    if (!Array.isArray(terminals)) return;
    for (const item of terminals)
      if (item && typeof item === "object" && typeof item.address === "string")
        this.records.set(item.address, { address: item.address, parent: item.parent, status: item.status });
  }
  private async connect() {
    if (this.stopped) return;
    let pending = true;
    const queue: [string, unknown][] = [];
    const client = new HcClient({
      helloTimeoutMs: 5000,
      onNotification: (m, p) => {
        if (this.client !== client) return;
        this.arm(client);
        if (pending) queue.push([m, p]);
        else this.receive(m, p);
      },
      onClose: (e) => { if (this.client === client) { this.client = null; this.disconnected(e); } },
    });
    this.client = client;
    this.arm(client);
    try {
      const snapshot = await client.call<{ seq: number; terminals: unknown }>(
        "events.subscribe",
        {},
        { timeoutMs: 5000 },
      );
      if (this.stopped || this.client !== client) return;
      if (!snapshot || typeof snapshot.seq !== "number" || !Array.isArray(snapshot.terminals)) throw new Error("Invalid Core snapshot");
      this.gap();
      this.snapshotSeq = snapshot.seq;
      this.seed(snapshot.terminals);
      this.online = true;
      this.delay = 1000;
      pending = false;
      this.bus.emit("change", "online");
      this.probe();
      for (const [m, p] of queue) this.receive(m, p);
    } catch (e) {
      if (this.stopped || this.client !== client) return;
      this.error = e instanceof Error ? e.message : String(e);
      client.close();
      this.client = null;
      this.disconnected(new Error(this.error));
    }
  }
  private disconnected(e: Error) {
    if (this.stopped) return;
    clearTimeout(this.watchdog);
    if (this.online) this.gap();
    this.online = false;
    this.error = e.message;
    this.bus.emit("change", "offline");
    if (!this.retry) {
      this.retry = setTimeout(() => {
        this.retry = undefined;
        void this.connect();
      }, this.delay);
      this.delay = Math.min(this.delay * 2, 30000);
    }
  }
  private receive(method: string, value: unknown) {
    this.probe();
    if (!value || typeof value !== "object") return;
    const p = value as Record<string, any>;
    if (method === "missed") {
      if (typeof p.seq !== "number" || !Array.isArray(p.terminals)) {
        this.client?.close();
        this.client = null;
        this.disconnected(new Error("Invalid Core missed snapshot"));
        return;
      }
      this.snapshotSeq = p.seq;
      this.seed(p.terminals);
      this.gap();
      return;
    }
    if (
      method !== "event" ||
      typeof p.seq !== "number" ||
      p.seq <= this.snapshotSeq ||
      typeof p.terminal !== "string"
    )
      return;
    const address = p.terminal as string,
      type = p.type as string,
      data = p.data ?? {};
    if (type === "created") {
      this.records.set(address, { address, parent: data.parent, status: data.status });
      return;
    }
    const record = this.records.get(address) ?? { address };
    if (type === "removed") {
      this.records.delete(address);
      return;
    }
    let status: string | null = record.status?.state ?? null;
    let kind: string | undefined;
    if (type === "status") {
      const next = data.status as RecordInfo["status"];
      const word = next?.state ?? null;
      const previousKind = record.status?.kind;
      record.status = next;
      this.records.set(address, record);
      if (
        word === "working" ||
        word === null ||
        (word === status && !(word === "blocked" && next?.kind !== previousKind))
      )
        return;
      status = word;
      kind = next?.kind;
    } else if (!["finished", "lost", "restarted"].includes(type)) return;
    if (type === "restarted") {
      record.parent = data.parent;
      record.status = data.status;
      this.records.set(address, record);
      status = record.status?.state ?? null;
    }
    const parent = record.parent ?? null;
    const payload: Record<string, unknown> = {
      terminal: address,
      machine: machineOf(address),
      parent,
      change: type,
      status,
    };
    if (kind) payload.kind = kind;
    if (type === "finished" || type === "lost")
      payload.exit = {
        code: data.exit_code ?? null,
        signal: data.signal ?? null,
        reason: data.reason ?? null,
      };
    const occurrence: Occurrence = {
      eventId: `${this.epoch}-${this.position + 1}`,
      name: NAME,
      timestamp: new Date(
        typeof data.finished_ms === "number" ? data.finished_ms : Date.now(),
      ).toISOString(),
      data: payload,
      position: ++this.position,
      parent,
    };
    this.ring.push(occurrence);
    if (this.ring.length > 1000) this.floor = this.ring.shift()!.position;
    this.bus.emit("change", "event");
  }
  async ready(allowReplay = false, signal?: AbortSignal) {
    if (!this.started) {
      this.started = true;
      void this.connect();
    }
    if (this.online || allowReplay) return;
    await new Promise<void>((resolve) => {
      const done = () => {
        clearTimeout(timer);
        this.bus.off("change", changed);
        signal?.removeEventListener("abort", done);
        resolve();
      };
      const changed = () => {
        if (this.online || this.stopped) done();
      };
      const timer = setTimeout(done, 5000);
      this.bus.on("change", changed);
      signal?.addEventListener("abort", done);
      if (this.stopped || signal?.aborted) done();
    });
    if (!this.online) throw new ProtocolError(-32603, this.error);
  }
  scope(args: unknown): Scope {
    const parsed = scopeSchema.safeParse(args);
    if (!parsed.success) return invalid("Supply exactly one of terminal or children");
    const a = parsed.data;
    if ("children" in a) {
      if (!this.caller) return invalid("children requires HC_TERMINAL_ID");
      const caller = this.caller;
      return { key: `children:${caller}`, remote: true, machine: null, matches: (e) => e.parent === caller };
    }
    const address = a.terminal, machine = machineOf(address);
    return {
      key: `terminal:${address}`, remote: machine !== null, machine,
      matches: (e) => e.data.terminal === address,
    };
  }
  cursor(scope: Scope, position = this.position, gen = this.gen) {
    return Buffer.from(
      JSON.stringify([scope.key, this.epoch, gen, position]),
    ).toString("base64url");
  }
  parseCursor(scope: Scope, cursor: string | null | undefined): [string, string, number, number] | null {
    if (cursor == null)
      return null;
    let parsed: unknown;
    try {
      parsed = JSON.parse(Buffer.from(cursor, "base64url").toString());
    } catch {
      return invalid("Invalid cursor");
    }
    if (
      !Array.isArray(parsed) ||
      parsed.length !== 4 ||
      typeof parsed[0] !== "string" ||
      typeof parsed[1] !== "string" ||
      !Number.isSafeInteger(parsed[2]) ||
      parsed[2] < 0 ||
      !Number.isSafeInteger(parsed[3]) || parsed[3] < 0
    )
      return invalid("Invalid cursor");
    if (parsed[0] !== scope.key)
      return invalid("Cursor belongs to another scope");
    return parsed as [string, string, number, number];
  }
  batch(
    scope: Scope,
    parsed: [string, string, number, number] | null,
    maxEvents = 100,
    maxAgeMs?: number,
  ) {
    const pos = parsed === null ? this.position : parsed[3];
    const from = parsed && (parsed[1] !== this.epoch || pos > this.position) ? this.floor : Math.max(pos, this.floor);
    const candidates = this.ring.filter((e) => e.position > from && scope.matches(e));
    const filtered = maxAgeMs === undefined ? candidates : candidates.filter((e) => Date.parse(e.timestamp) >= Date.now() - maxAgeMs);
    const events = filtered.slice(0, maxEvents);
    const hasMore = filtered.length > events.length;
    const stale = !!parsed && (parsed[1] !== this.epoch || pos > this.position || parsed[2] < this.watermark(scope) || pos < this.floor || filtered.length < candidates.length);
    return {
      events,
      stale,
      from: this.cursor(scope, from),
      cursor: this.cursor(scope, hasMore ? events[events.length - 1].position : this.position),
      truncated: !!parsed && (stale || this.uncertain(scope)),
      hasMore,
    };
  }
  listen(fn: (change: string) => void) {
    this.bus.on("change", fn);
    return () => this.bus.off("change", fn);
  }
  close() {
    this.stopped = true;
    if (this.retry) clearTimeout(this.retry);
    clearTimeout(this.watchdog);
    this.client?.close();
    this.command?.close();
    this.bus.emit("change", "shutdown");
    this.bus.removeAllListeners();
  }
}

function revision(ctx: ServerContext) {
  const requested = (
    ctx.mcpReq.envelope as Record<string, unknown> | undefined
  )?.["io.modelcontextprotocol/protocolVersion"];
  if (requested !== VERSION)
    throw new ProtocolError(-32022, "Unsupported protocol version", {
      supported: [VERSION],
      requested: requested ?? null,
    });
}
function wire(e: Occurrence) {
  const { position, parent, ...result } = e;
  return result;
}
export function registerEvents(server: McpServer, feed: TerminalEvents) {
  server.server.registerCapabilities({
    extensions: { "io.modelcontextprotocol/events": {} },
  });
  server.server.setRequestHandler(
    "events/list",
    { params: z.object({}).passthrough() },
    async (_p, ctx) => {
      revision(ctx);
      return { resultType: "complete", events: [descriptor] };
    },
  );
  server.server.setRequestHandler(
    "events/poll",
    { params: paramsSchema },
    async (p, ctx) => {
      revision(ctx);
      if (p.name !== NAME) return missing(`Unknown event: ${p.name}`);
      const scope = feed.scope(p.arguments);
      const cursor = feed.parseCursor(scope, p.cursor);
      await feed.ready(cursor !== null, ctx.mcpReq.signal);
      await feed.pollCoverage(scope, cursor);
      const result = feed.batch(scope, cursor, p.maxEvents, p.maxAgeMs);
      return {
        resultType: "complete",
        cursor: result.cursor,
        truncated: result.truncated,
        hasMore: result.hasMore,
        events: result.events.map(wire),
        nextPollMs: 1000,
      };
    },
  );
  server.server.setRequestHandler(
    "events/stream",
    { params: paramsSchema },
    async (p, ctx) => {
      revision(ctx);
      if (p.name !== NAME) return missing(`Unknown event: ${p.name}`);
      const scope = feed.scope(p.arguments);
      const parsedCursor = feed.parseCursor(scope, p.cursor);
      await feed.ready(parsedCursor !== null, ctx.mcpReq.signal);
      let cur = p.cursor ?? feed.cursor(scope);
      const heartbeatMs = Math.max(5000, Math.min(60000, p.heartbeatMs ?? 30000));
      let changed = false, warned = false;
      let wake: (() => void) | undefined;
      const unlisten = feed.listen(() => {
        changed = true;
        wake?.();
      });
      const abort = () => wake?.();
      ctx.mcpReq.signal.addEventListener("abort", abort);
      let lastSent = Date.now();
      const send = async (method: string, params: Record<string, unknown>) => {
        await ctx.mcpReq.notify({
          method: `notifications/events/${method}`,
          params: { ...params, _meta: { "io.modelcontextprotocol/subscriptionId": ctx.mcpReq.id } },
        });
        lastSent = Date.now();
      };
      try {
        let first = true;
        let age = p.maxAgeMs;
        while (!ctx.mcpReq.signal.aborted) {
          changed = false;
          const batch = feed.batch(scope, first && parsedCursor === null ? null : feed.parseCursor(scope, cur), 500, age);
          if (first || batch.stale) await send("active", { cursor: batch.from, truncated: batch.truncated, heartbeatMs });
          first = false;
          const uncertain = feed.uncertain(scope);
          if (uncertain && !warned) {
            await send("error", { error: { code: -32603, message: "Core event coverage uncertain" } });
            warned = true;
          } else if (!uncertain) warned = false;
          for (const event of batch.events) {
            if (ctx.mcpReq.signal.aborted) break;
            const next = feed.cursor(scope, event.position, feed.parseCursor(scope, batch.from)![2]);
            await send("event", { ...wire(event), cursor: next });
            cur = next;
          }
          if (ctx.mcpReq.signal.aborted) break;
          if (!batch.hasMore) { cur = batch.cursor; age = undefined; }
          if (Date.now() - lastSent >= heartbeatMs) {
            await send("heartbeat", { cursor: cur });
          }
          if (batch.hasMore || changed) continue;
          const timedOut = await new Promise<boolean>((resolve) => {
            const timer = setTimeout(() => { wake = undefined; resolve(true); }, Math.max(0, lastSent + heartbeatMs - Date.now()));
            wake = () => { clearTimeout(timer); wake = undefined; resolve(false); };
            if (ctx.mcpReq.signal.aborted || changed) wake();
          });
          if (timedOut && !ctx.mcpReq.signal.aborted) await send("heartbeat", { cursor: cur });
        }
      } finally {
        unlisten();
        ctx.mcpReq.signal.removeEventListener("abort", abort);
      }
      return { resultType: "complete", _meta: { "io.modelcontextprotocol/subscriptionId": ctx.mcpReq.id } };
    },
  );
}
