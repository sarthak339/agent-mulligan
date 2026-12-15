/**
 * Integration tests for agent-mulligan/prisma against a real Postgres.
 *
 *   npm run test:db        (docker compose up + prisma migrate deploy + these tests)
 *
 * Skipped when DATABASE_URL is unset. Every test uses fresh ids, so no cleanup is
 * needed (and the journal refuses DELETE/TRUNCATE anyway).
 */
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { afterAll, describe, expect, it } from "vitest";
import { z } from "zod";
import { AgentMemory, Journal, PolicyEngine, type Planner, Saga, SagaRunner, ToolRegistry,
         irreversibleNeedsApproval, recover, resolveDeadLetter } from "../src/index.js";

if (!process.env.DATABASE_URL && existsSync(".env") && typeof process.loadEnvFile === "function") {
  process.loadEnvFile(".env");
}
const HAS_DB = !!process.env.DATABASE_URL;
// Imported only when a database is configured (it needs the generated Prisma client).
const m = HAS_DB ? await import("../src/prisma.js") : undefined!;

const uid = (p: string) => `${p}-${randomUUID().slice(0, 8)}`;

function registry(items: Map<string, number>) {
  const reg = new ToolRegistry();
  reg.define({
    name: "put", input: z.object({ k: z.string(), v: z.number() }),
    run: ({ k, v }) => { items.set(k, v); return { k }; },
    compensate: ({ k }) => { items.delete(k); },
  });
  reg.define({
    name: "broken_undo", input: z.object({}),
    run: () => ({ ok: true }),
    compensate: () => { throw new Error("downstream is down"); },
  });
  return reg;
}

describe.skipIf(!HAS_DB)("agent-mulligan/prisma (Postgres)", () => {
  const db = m.createPrismaClient();
  const journal = new Journal(new m.PrismaJournalStore(db));
  afterAll(() => db.$disconnect());

  it("round-trips records and stores the checkpoint with its INTENT", async () => {
    const items = new Map<string, number>();
    const id = uid("saga");
    const s = new Saga(registry(items), { id, journal, compensationBaseMs: 1 });
    await s.step("put", { k: "a", v: 1 });
    await s.end(true);

    const recs = await journal.records(id);
    expect(recs.map((r) => r.event)).toEqual(["saga_start", "policy", "step_intent", "step_done", "saga_end"]);
    const done = recs.find((r) => r.event === "step_done")!;
    expect(done.result).toEqual({ k: "a" });
    expect(done.idempotencyKey).toBe(`${id}:0`);
    expect(recs.find((r) => r.event === "policy")!.decision).toBe("allow"); // extra fields via `data`

    const [cp] = await journal.checkpoints(id);
    expect(cp!.step).toBe(0);
    const row = await db.sagaCheckpoint.findUniqueOrThrow({ where: { sagaId_step: { sagaId: id, step: 0 } } });
    const intent = await db.sagaJournal.findFirstOrThrow({ where: { sagaId: id, event: "step_intent" } });
    expect(row.journalId).toBe(intent.id);
  });

  it("refuses UPDATE and DELETE on the journal", async () => {
    const id = uid("saga");
    await journal.write(id, "saga_start");
    await expect(db.$executeRaw`UPDATE saga_journal SET event = 'x' WHERE saga_id = ${id}`).rejects.toThrow(/append-only/);
    await expect(db.$executeRaw`DELETE FROM saga_journal WHERE saga_id = ${id}`).rejects.toThrow(/append-only/);
    await journal.write(id, "saga_end", { ok: true });
  });

  it("finds open sagas and recovers them after a crash, restoring memory", async () => {
    const items = new Map<string, number>();
    const id = uid("saga");
    const memory = new AgentMemory({ plan: "v1" });
    const before = memory.digest();
    const s = new Saga(registry(items), { id, journal, memory });
    await s.step("put", { k: "a", v: 1 });
    memory.working.plan = "v2";
    await s.step("put", { k: "b", v: 2 });
    // crash: no rollback, no saga_end
    expect(await journal.openSagas()).toContain(id);

    // A fresh process: new client, new journal.
    const db2 = m.createPrismaClient();
    try {
      const summary = await recover(new Journal(new m.PrismaJournalStore(db2)), registry(items), { compensationBaseMs: 1 });
      expect(summary[id]!.compensated).toEqual(["put", "put"]);
      expect(items.size).toBe(0);
      expect(AgentMemory.fromState(summary[id]!.memory!).digest()).toBe(before);
    } finally { await db2.$disconnect(); }
    expect(await journal.openSagas()).not.toContain(id);
  });

  it("dead-letters a stuck undo with an owner, and resolves it once", async () => {
    const deadLetters = new m.PrismaDeadLetterStore(db);
    const id = uid("saga");
    const s = new Saga(registry(new Map()), {
      id, journal, deadLetters, owner: "oncall", compensationAttempts: 2, compensationBaseMs: 1,
    });
    await s.step("broken_undo", {});
    const r = await s.rollback(0, "x");
    expect(r.stuck).toHaveLength(1);

    const [row] = await deadLetters.list({ sagaId: id, status: "open" });
    expect(row!.kind).toBe("stuck_undo");
    expect(row!.owner).toBe("oncall");
    expect(row!.result).toEqual({ ok: true });

    await resolveDeadLetter(deadLetters, journal, row!.id, "alice", "fixed by hand");
    expect(await deadLetters.list({ sagaId: id, status: "open" })).toHaveLength(0);
    expect((await journal.records(id)).at(-1)!.event).toBe("resolved");
    await expect(deadLetters.markResolved(row!.id, "bob", "again")).rejects.toThrow(/already resolved/);
    await s.end(false);
  });

  it("stores lessons per agent and returns the most recent N oldest-first", async () => {
    const lessons = new m.PrismaLessonStore(db);
    const agent = uid("agent");
    for (const l of ["one", "two", "three"]) {
      await lessons.add(agent, { lesson: l, data: { n: l } });
      await new Promise((r) => setTimeout(r, 5)); // distinct created_at
    }
    expect((await lessons.list(agent)).map((l) => l.lesson)).toEqual(["one", "two", "three"]);
    expect((await lessons.list(agent, 2)).map((l) => l.lesson)).toEqual(["two", "three"]);
    expect(await lessons.list(uid("nobody"))).toEqual([]);
  });

  it("a runner on Postgres starts the next run with the previous run's lessons", async () => {
    const lessons = new m.PrismaLessonStore(db);
    const agentId = uid("agent");
    const items = new Map<string, number>();
    const planner: Planner = {
      async plan(_g, mem) {
        const v = mem.lessons.some((l) => String(l.lesson).includes("v=1")) ? 2 : 1;
        return [{ tool: "put", args: { k: "a", v }, verify: () => [items.get("a") === 2, `v=${items.get("a")}`] }];
      },
    };
    const opts = { journal, lessons, agentId, log: () => {}, sagaOptions: { compensationBaseMs: 1 } };
    expect((await new SagaRunner(registry(items), planner, opts).run("a=2")).attempts).toBe(2);
    items.clear();
    const second = await new SagaRunner(registry(items), planner, opts).run("a=2", new AgentMemory());
    expect(second.ok).toBe(true);
    expect(second.attempts).toBe(1);
  });

  it("approval queue: a decision approves, silence expires to deny", async () => {
    const queue = new m.PrismaApprovalQueue(db, { timeoutMs: 300, pollMs: 25 });
    const reg = new ToolRegistry();
    const sent: string[] = [];
    reg.define({
      name: "email", input: z.object({ to: z.string() }), reversibility: "irreversible",
      run: ({ to }) => { sent.push(to); return { to }; },
    });
    const call = { tool: reg.get("email"), args: { to: "a@b.c" }, sagaId: uid("saga") };
    const verdict = { decision: "require_approval" as const, reason: "cannot be undone", policy: "irr" };

    const yes = await queue.create(call, verdict);
    setTimeout(() => void queue.decide(yes.id, true, "alice"), 50);
    expect(await queue.waitFor(yes.id)).toBe(true);

    const silent = await queue.create(call, verdict);
    expect(await queue.waitFor(silent.id)).toBe(false);
    expect((await db.approvalRequest.findUniqueOrThrow({ where: { id: silent.id } })).status).toBe("expired");
    await expect(queue.decide(silent.id, true, "late")).rejects.toThrow(/not pending/);

    // As a PolicyEngine approver: nobody answers, so the email is never sent.
    const policy = new PolicyEngine(queue.approver()).add("irr", irreversibleNeedsApproval);
    const saga = new Saga(reg, { policy, journal });
    await expect(saga.step("email", { to: "x@y.z" })).rejects.toThrow(/approval refused/);
    expect(sent).toEqual([]);
    await saga.end(false);
  }, 10_000);
});
