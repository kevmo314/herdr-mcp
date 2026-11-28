#!/usr/bin/env node
import { existsSync, writeFileSync } from "node:fs";
import { createInterface } from "node:readline";
const marker = process.env.FIXTURE_MARKER;
const stall = !existsSync(marker);
writeFileSync(marker, "started");
createInterface({ input: process.stdin }).on("line", (line) => {
  const req = JSON.parse(line);
  if (req.method === "hello" && process.env.FIXTURE_SLOW_HELLO) { setTimeout(() => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: req.id, result: {} }) + "\n"), 5500); return; }
  if (req.method === "hello" && stall) return;
  const reply = () => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: req.id, result: {} }) + "\n");
  if (req.method === "slow") setTimeout(reply, 200);
  else reply();
});
