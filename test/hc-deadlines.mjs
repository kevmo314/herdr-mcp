import assert from "node:assert/strict";
import { resolve } from "node:path";
import { HcClient } from "../dist/hc.js";
const guarded = new HcClient({ bin: resolve("test/nonexistent-hc") });
try { await assert.rejects(guarded.connect(), /could not start/); }
finally { guarded.close(); }
const client = new HcClient({ bin: resolve("test/deadline-hc.mjs"), helloTimeoutMs: 5000 });
try {
  const start = Date.now();
  await assert.rejects(client.call("probe", {}, { timeoutMs: 50 }), /timed out/);
  await assert.rejects(client.connect(), /timed out/);
  assert.ok(Date.now() - start < 6500);
  const short = client.call("slow", {}, { timeoutMs: 50 });
  const long = client.call("slow");
  await assert.rejects(short, /timed out/);
  assert.deepEqual(await long, {});
  assert.deepEqual(await client.call("slow"), {});
} finally {
  client.close();
}
