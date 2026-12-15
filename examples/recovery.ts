/**
 * Demo: the process "crashes" mid-saga. A fresh process recovers from the journal:
 *   - owed undos run (with ':undo' idempotency keys)
 *   - an in-doubt step is reconciled by asking the downstream system
 *   - a step nobody can reconcile becomes a dead letter with an owner
 *   - agent memory is restored from the compound checkpoint (digest checked)
 * Run: npm run demo:recovery
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { z } from "zod";
import { AgentMemory, InMemoryDeadLetterStore, Journal, Saga, ToolRegistry, recover,
         resolveDeadLetter } from "../src/index.js";

const dir = mkdtempSync(join(tmpdir(), "saga-recovery-"));
const path = join(dir, "journal.jsonl");

// The "downstream system": remembers which idempotency keys it has seen.
const charges = new Map<string, number>();
function makeRegistry() {
  const reg = new ToolRegistry();
  reg.define({
    name: "charge", input: z.object({ amount: z.number() }),
    run: ({ amount }, ctx) => { charges.set(ctx.idempotencyKey, amount); return { key: ctx.idempotencyKey }; },
    compensate: ({ key }) => { charges.delete(key); },
  });
  reg.define({
    name: "notify_partner", input: z.object({ msg: z.string() }), reversibility: "irreversible",
    run: () => { throw new Error("not reached in this demo"); },
  });
  return reg;
}

// ---- process 1: two charges, then dies with a third call in flight ----------
const memory = new AgentMemory({ goal: "charge twice" });
const before = memory.digest();
const s = new Saga(makeRegistry(), { journal: new Journal(path), memory });
await s.step("charge", { amount: 10 });
memory.working.note = "first charge done";
await s.step("charge", { amount: 20 });
// Simulate a crash between INTENT and DONE for two more calls:
const j = new Journal(path);
await j.write(s.id, "step_intent", { step: 2, tool: "charge", args: { amount: 30 }, idempotencyKey: `${s.id}:2`, reversibility: "reversible" });
charges.set(`${s.id}:2`, 30); // ...the downstream API did take it
await j.write(s.id, "step_intent", { step: 3, tool: "notify_partner", args: { msg: "hi" }, idempotencyKey: `${s.id}:3`, reversibility: "irreversible" });
console.log("charges before recovery:", Object.fromEntries(charges));

// ---- process 2: recover -----------------------------------------------------
const deadLetters = new InMemoryDeadLetterStore();
const summary = await recover(new Journal(path), makeRegistry(), {
  deadLetters, owner: "oncall@example.com",
  onDeadLetter: (dl) => console.log(`PAGE ${dl.owner}: ${dl.kind} ${dl.tool} (${dl.error})`),
  reconcilers: {
    // e.g. GET /charges?idempotency_key=...
    charge: (rec) => charges.has(rec.idempotencyKey!)
      ? { happened: true, result: { key: rec.idempotencyKey } } : { happened: false },
  },
});
const r = summary[s.id]!;
console.log("recovery:", { ...r, memory: r.memory && "(checkpoint)" });

const restored = AgentMemory.fromState(r.memory!);
console.log("charges after recovery:", Object.fromEntries(charges));
console.log("memory digest restored:", restored.digest() === before);

const [dl] = await deadLetters.list({ status: "open" });
await resolveDeadLetter(deadLetters, new Journal(path), dl!.id, "oncall@example.com", "partner confirmed nothing was sent");
console.log("open dead letters:", (await deadLetters.list({ status: "open" })).length);
rmSync(dir, { recursive: true });
if (charges.size !== 0 || restored.digest() !== before) process.exit(1);
