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
type Scope = { key: string; matches: (event: Occurrence) => boolean };
const invalid = (message: string): never => {
  throw new ProtocolError(-32602, message);
};
const missing = (message: string): never => {
  throw new ProtocolError(-32023, message);
};
const addressPattern = "^(?:[a-z0-9][a-z0-9_.-]{0,31}/)?t[1-9][0-9bcdfghjkmnpqrstvwxyz]*$";
const addressRegex = new RegExp(addressPattern);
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
const descriptor = {
  name: NAME,
  description: "A terminal stops working or changes lifecycle state.",
  delivery: ["poll", "push"],
  inputSchema: {
    type: "object",
    properties: { terminal: { type: "string", pattern: addressPattern }, children: { const: true } },
    oneOf: [{ required: ["terminal"] }, { required: ["children"] }],
    additionalProperties: false,
  },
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
  private position = 0;
  private floor = 0;
  private snapshotSeq = 0;
  private records = new Map<string, RecordInfo>();
  private ring: Occurrence[] = [];
  private bus = new EventEmitter();
  constructor(private readonly caller?: string) {
    this.bus.setMaxListeners(0);
  }
  private reset() {
    this.epoch = randomBytes(12).toString("hex");
    this.position = 0;
    this.floor = 0;
    this.ring = [];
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
      onNotification: (m, p) =>
        pending ? queue.push([m, p]) : this.receive(m, p),
      onClose: (e) => this.disconnected(e),
    });
    this.client = client;
    try {
      const snapshot = await client.call<{ seq: number; terminals: unknown }>(
        "events.subscribe",
        {},
      );
      if (this.stopped || this.client !== client) return;
      this.reset();
      this.snapshotSeq = snapshot.seq;
      this.seed(snapshot.terminals);
      this.online = true;
      this.delay = 1000;
      pending = false;
      this.bus.emit("change", "online");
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
    if (!value || typeof value !== "object") return;
    const p = value as Record<string, any>;
    if (method === "missed") {
      this.reset();
      this.snapshotSeq = p.seq;
      this.seed(p.terminals);
      this.bus.emit("change", "gap");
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
      machine: address.includes("/") ? address.split("/")[0] : null,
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
      eventId: `${this.epoch}-${p.seq}`,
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
  async ready() {
    if (!this.started) {
      this.started = true;
      void this.connect();
    }
    if (this.online) return;
    await new Promise<void>((resolve) => {
      const done = () => {
        clearTimeout(timer);
        this.bus.off("change", changed);
        resolve();
      };
      const changed = () => {
        if (this.online) done();
      };
      const timer = setTimeout(done, 5000);
      this.bus.on("change", changed);
    });
    if (!this.online) throw new ProtocolError(-32603, this.error);
  }
  scope(args: unknown): Scope {
    if (!args || typeof args !== "object" || Array.isArray(args))
      return invalid("Supply terminal or children");
    const a = args as Record<string, unknown>,
      keys = Object.keys(a);
    if (keys.length !== 1)
      return invalid("Supply exactly one of terminal or children");
    if (a.children === true) {
      if (!this.caller) return invalid("children requires HC_TERMINAL_ID");
      const caller = this.caller;
      return { key: `children:${caller}`, matches: (e) => e.parent === caller };
    }
    if (typeof a.terminal !== "string" || !addressRegex.test(a.terminal))
      return invalid("Supply a terminal address or children");
    const address = a.terminal;
    return {
      key: `terminal:${address}`,
      matches: (e) => e.data.terminal === address,
    };
  }
  cursor(scope: Scope, position = this.position) {
    return Buffer.from(
      JSON.stringify([scope.key, this.epoch, position]),
    ).toString("base64url");
  }
  parseCursor(scope: Scope, cursor: string | null | undefined): [string, string, number] | null {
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
      parsed.length !== 3 ||
      typeof parsed[0] !== "string" ||
      typeof parsed[1] !== "string" ||
      !Number.isSafeInteger(parsed[2]) ||
      parsed[2] < 0
    )
      return invalid("Invalid cursor");
    if (parsed[0] !== scope.key)
      return invalid("Cursor belongs to another scope");
    return parsed as [string, string, number];
  }
  batch(
    scope: Scope,
    parsed: [string, string, number] | null,
    maxEvents = 100,
    maxAgeMs?: number,
  ) {
    if (parsed === null)
      return {
        events: [] as Occurrence[],
        cursor: this.cursor(scope),
        truncated: false,
        hasMore: false,
      };
    if (
      parsed[1] !== this.epoch ||
      parsed[2] < this.floor ||
      parsed[2] > this.position
    )
      return {
        events: [],
        cursor: this.cursor(scope),
        truncated: true,
        hasMore: false,
      };
    const candidates = this.ring.filter(
      (e) => e.position > parsed![2] && scope.matches(e),
    );
    const filtered =
      maxAgeMs === undefined
        ? candidates
        : candidates.filter(
            (e) => Date.parse(e.timestamp) >= Date.now() - maxAgeMs,
          );
    const truncated = filtered.length < candidates.length;
    const events = filtered.slice(0, maxEvents),
      hasMore = filtered.length > events.length;
    return {
      events,
      cursor: this.cursor(
        scope,
        hasMore ? events[events.length - 1].position : this.position,
      ),
      truncated,
      hasMore,
      replayCursor: this.cursor(
        scope,
        events.length ? events[0].position - 1 : this.position,
      ),
    };
  }
  listen(fn: (change: string) => void) {
    this.bus.on("change", fn);
    return () => this.bus.off("change", fn);
  }
  close() {
    this.stopped = true;
    if (this.retry) clearTimeout(this.retry);
    this.client?.close();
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
      await feed.ready();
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
      await feed.ready();
      const first = feed.batch(scope, parsedCursor, 500, p.maxAgeMs);
      let cursor = p.cursor ?? first.cursor;
      let closed = false;
      let running = true;
      let dirty = false;
      let offline = false;
      let recovery = false;
      let recoveryCursor = "";
      let failure: unknown;
      let last = Date.now();
      let initialTruncationReported = first.truncated;
      let replayAge = p.maxAgeMs;
      const heartbeatMs = Math.max(
        5000,
        Math.min(60000, p.heartbeatMs ?? 30000),
      );
      let finish!: () => void;
      const done = new Promise<void>((resolve) => {
        finish = resolve;
      });
      const send = async (method: string, params: Record<string, unknown>) => {
        if (closed || ctx.mcpReq.signal.aborted) return;
        await ctx.mcpReq.notify({
          method: `notifications/events/${method}`,
          params: {
            ...params,
            _meta: { "io.modelcontextprotocol/subscriptionId": ctx.mcpReq.id },
          },
        });
        last = Date.now();
      };
      const drain = async () => {
        if (running || closed) return;
        running = true;
        try {
          while (dirty && !closed) {
            dirty = false;
            if (offline) {
              offline = false;
              await send("error", {
                error: { code: -32603, message: "Core connection lost" },
              });
            }
            if (recovery) {
              recovery = false;
              cursor = recoveryCursor;
              await send("active", { cursor, truncated: true, heartbeatMs });
            }
            let batch = feed.batch(scope, feed.parseCursor(scope, cursor), 500, replayAge);
            if (batch.truncated && !initialTruncationReported) {
              cursor =
                ("replayCursor" in batch ? batch.replayCursor : undefined) ??
                batch.cursor;
              await send("active", { cursor, truncated: true, heartbeatMs });
            }
            initialTruncationReported = false;
            do {
              for (const event of batch.events) {
                if (recovery || offline || closed) break;
                cursor = feed.cursor(scope, event.position);
                await send("event", { ...wire(event), cursor });
              }
              if (recovery || offline || closed) break;
              cursor = batch.cursor;
              if (!batch.hasMore) break;
              batch = feed.batch(scope, feed.parseCursor(scope, cursor), 500, replayAge);
            } while (true);
            replayAge = undefined;
          }
        } catch (e) {
          failure = e;
          closed = true;
          finish();
        } finally {
          running = false;
        }
      };
      const schedule = () => {
        dirty = true;
        void drain();
      };
      const unlisten = feed.listen((change) => {
        if (change === "offline") offline = true;
        else if (change === "online" || change === "gap") {
          recovery = true;
          recoveryCursor = feed.cursor(scope);
        }
        schedule();
      });
      const timer = setInterval(() => {
        if (!running && Date.now() - last >= heartbeatMs) {
          // Serialize heartbeats with the same drain as events.
          running = true;
          void send("heartbeat", { cursor })
            .catch((e) => {
              failure = e;
              closed = true;
              finish();
            })
            .finally(() => {
              running = false;
              if (dirty) void drain();
            });
        }
      }, 1000);
      const abort = () => {
        closed = true;
        finish();
      };
      ctx.mcpReq.signal.addEventListener("abort", abort, { once: true });
      try {
        if (first.truncated)
          cursor =
            ("replayCursor" in first ? first.replayCursor : undefined) ??
            first.cursor;
        await send("active", {
          cursor,
          truncated: first.truncated,
          heartbeatMs,
        });
        running = false;
        schedule();
        if (ctx.mcpReq.signal.aborted) abort();
        await done;
      } finally {
        closed = true;
        clearInterval(timer);
        unlisten();
        ctx.mcpReq.signal.removeEventListener("abort", abort);
      }
      if (failure) throw failure;
      return { resultType: "complete", _meta: { "io.modelcontextprotocol/subscriptionId": ctx.mcpReq.id } };
    },
  );
}
