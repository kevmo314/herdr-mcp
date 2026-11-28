#!/usr/bin/env node
// Synthetic Core: a test script controls notifications via SIGUSR1.
import { createInterface } from "node:readline";
import { readFileSync, writeFileSync, appendFileSync } from "node:fs";
if (!process.env.FAKE_CORE_SCRIPT || !process.env.FAKE_CORE_PIDS)
  throw Error("synthetic fixture required");
const script = JSON.parse(readFileSync(process.env.FAKE_CORE_SCRIPT, "utf8"));
const write = (message) => process.stdout.write(JSON.stringify(message) + "\n");
let subscribed = false,
  step = 0;
appendFileSync(process.env.FAKE_CORE_PIDS, `${process.pid}\n`);
process.on("SIGUSR1", () => {
  if (!subscribed) return;
  const item = script.steps[step++];
  if (!item) return;
  if (item.exit) process.exit(0);
  else
    for (const notification of item) write({ jsonrpc: "2.0", ...notification });
});
createInterface({ input: process.stdin }).on("line", (line) => {
  const req = JSON.parse(line);
  if (req.method === "hello")
    write({
      jsonrpc: "2.0",
      id: req.id,
      result: {
        generation: 1,
        version: "fixture",
        core: { id: "fixture", name: "fixture" },
        framed: false,
        methods: [],
        features: [],
      },
    });
  else if (req.method === "events.subscribe") {
    subscribed = true;
    writeFileSync(process.env.FAKE_CORE_PIDS + ".feed", String(process.pid));
    write({ jsonrpc: "2.0", id: req.id, result: script.snapshot });
  } else if (req.method === "machine.list")
    write({ jsonrpc: "2.0", id: req.id, result: { machines: [{ name: "m2", state: "connected" }] } });
  else if (req.method === "terminal.list")
    write({
      jsonrpc: "2.0",
      id: req.id,
      result: {
        terminals: script.snapshot.terminals,
        machines: [],
        hidden_finished: 0,
      },
    });
  else write({ jsonrpc: "2.0", id: req.id, result: {} });
});
