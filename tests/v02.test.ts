/** v0.2: the fixes from the UML review, plus the production persistence hooks. */
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { z } from "zod";
import {
  AgentMemory, InMemoryDeadLetterStore, InMemoryLessonStore, Journal, type JournalRecord, PolicyEngine,
  type Planner, Saga, SagaRunner, StepFailed, ToolRegistry, budgetLimit, irreversibleNeedsApproval,
  recover, resolveDeadLetter, withApprovalTimeout,
} from "../src/index.js";

type World = { items: Map<string, number>; keys: string[]; undoKeys: string[]; emails: string[] };
const world = (): World => ({ items: new Map(), keys: [], undoKeys: [], emails: [] });

function registry(w: World, opts: { failUndoTimes?: number; hangMs?: number } = {}) {
  let undoFailures = opts.failUndoTimes ?? 0;
  const reg = new ToolRegistry();
  reg.define({
    name: "put", input: z.object({ k: z.string(), v: z.number() }),
    run: ({ k, v }, ctx) => { w.keys.push(ctx.idempotencyKey); w.items.set(k, v); return { k }; },
    compensate: ({ k }, _args, ctx) => {
      if (undoFailures-- > 0) throw new Error("undo API flaky");
      w.undoKeys.push(ctx.idempotencyKey);
      w.items.delete(k);
    },
    dryRun: ({ v }) => ({ cost: v }),
  });
  reg.define({
    name: "hang", input: z.object({}), timeoutMs: 30,
    run: (_a, ctx) => new Promise((resolve) => {
      const t = setTimeout(() => resolve("late"), opts.hangMs ?? 5_000);
      ctx.signal?.addEventListener("abort", () => clearTimeout(t));
    }),
    compensate: () => {},
  });
  reg.define({
    name: "email", input: z.object({ to: z.string() }), reversibility: "irreversible",
    run: ({ to }) => { w.emails.push(to); return { to }; },
  });
  return reg;
}

const fast = { compensationBaseMs: 1 };

describe("finding 1: rollback preview + approver", () => {
  it("previews without undoing, and a refused approver aborts the rollback", async () => {
    const w = world();
    const s = new Saga(registry(w), fast);
    await s.step("put", { k: "a", v: 1 });
    await s.step("put", { k: "b", v: 2 });
    const preview = s.previewRollback(0);
    expect(preview.plan.map((p) => p.step)).toEqual([1, 0]);
    expect(w.items.size).toBe(2);

    const r = await s.rollback(0, "nope", { approver: () => false });
    expect(r.aborted).toBe(true);
    expect(r.clean).toBe(false);
    expect(w.items.size).toBe(2);

    const ok = await s.rollback(0, "yes", { approver: (p) => p.plan.length === 2 });
    expect(ok.aborted).toBe(false);
    expect(w.items.size).toBe(0);
  });
});

describe("findings 3 + 10: idempotency keys", () => {
  it("passes <saga>:<step> to run and <key>:undo to compensate", async () => {
    const w = world();
    const s = new Saga(registry(w), { ...fast, id: "saga-x" });
    await s.step("put", { k: "a", v: 1 });
    await s.step("put", { k: "b", v: 2 }, { idempotencyKey: "custom-key" });
    await s.rollback(0, "undo");
    expect(w.keys).toEqual(["saga-x:0", "custom-key"]);
    expect(w.undoKeys).toEqual(["custom-key:undo", "saga-x:0:undo"]);
    const starts = (await s.journal.records("saga-x")).filter((r) => r.event === "compensate_start");
    expect(starts.map((r) => r.idempotencyKey)).toEqual(["custom-key:undo", "saga-x:0:undo"]);
  });
});

describe("finding 8: timeouts", () => {
  it("fails a hung tool at its timeout", async () => {
    const s = new Saga(registry(world()));
    const t0 = Date.now();
    const err: any = await s.step("hang", {}).catch((e) => e);
    expect(err).toBeInstanceOf(StepFailed);
    expect(String(err.message)).toMatch(/timed out after 30 ms/);
    expect(Date.now() - t0).toBeLessThan(2_000);
  });
});

describe("findings 6 + 9: events and visible retries", () => {
  it("fires onEvent for every journal write, including compensate_retry", async () => {
    const w = world();
    const events: JournalRecord[] = [];
    const s = new Saga(registry(w, { failUndoTimes: 1 }), { ...fast, onEvent: (e) => events.push(e) });
    await s.step("put", { k: "a", v: 1 });
    const r = await s.rollback(0, "flaky undo");
    expect(r.clean).toBe(true);
    const names = events.map((e) => e.event);
    expect(names).toContain("compensate_retry");
    expect(names.length).toBe((await s.journal.records(s.id)).length);
  });
});

describe("finding 11: policy deny mid-plan rolls back earlier steps", () => {
  it("undoes step 1 when step 2 is denied", async () => {
    const w = world();
    const planner: Planner = {
      async plan(_g, m) {
        return m.lessons.length
          ? [{ tool: "put", args: { k: "a", v: 10 } }]
          : [{ tool: "put", args: { k: "a", v: 10 } }, { tool: "put", args: { k: "b", v: 500 } }];
      },
    };
    const policy = new PolicyEngine().add("budget", budgetLimit(100));
    const res = await new SagaRunner(registry(w), planner, { policy, log: () => {}, sagaOptions: fast }).run("g");
    expect(res.ok).toBe(true);
    expect(res.attempts).toBe(2);
    expect(res.rollbacks[0]!.compensated).toEqual(["put"]);
    expect([...w.items]).toEqual([["a", 10]]);
  });
});

describe("finding 12: exhausted", () => {
  it("emits exhausted when attempts run out, every attempt rolled back", async () => {
    const w = world();
    const events: string[] = [];
    const planner: Planner = { async plan() { return [{ tool: "put", args: { k: "a", v: 1 }, verify: () => [false, "never"] }]; } };
    const res = await new SagaRunner(registry(w), planner, {
      maxAttempts: 2, log: () => {}, onEvent: (e) => events.push(e.event), sagaOptions: fast,
    }).run("g");
    expect(res.ok).toBe(false);
    expect(res.escalated).toBe(false);
    expect(events.at(-1)).toBe("exhausted");
    expect(events.filter((e) => e === "plan")).toHaveLength(2);
    expect(w.items.size).toBe(0);
  });
});

describe("step 7: dead letters", () => {
  it("a stuck undo creates one dead letter with an owner; resolving it is journaled", async () => {
    const w = world();
    const deadLetters = new InMemoryDeadLetterStore();
    const paged: string[] = [];
    const s = new Saga(registry(w, { failUndoTimes: 99 }), {
      ...fast, deadLetters, owner: () => "oncall", onDeadLetter: (dl) => { paged.push(dl.tool); },
    });
    await s.step("put", { k: "a", v: 1 });
    const r = await s.rollback(0, "x");
    expect(r.stuck).toHaveLength(1);
    const rows = await deadLetters.list({ status: "open" });
    expect(rows).toHaveLength(1);
    expect(rows[0]!.owner).toBe("oncall");
    expect(rows[0]!.kind).toBe("stuck_undo");
    expect(paged).toEqual(["put"]);

    await resolveDeadLetter(deadLetters, s.journal, rows[0]!.id, "alice", "deleted by hand");
    expect(await deadLetters.list({ status: "open" })).toHaveLength(0);
    const last = (await s.journal.records(s.id)).at(-1)!;
    expect(last.event).toBe("resolved");
    expect(last.by).toBe("alice");
  });

  it("a rollback blocked by a pivot is dead-lettered too", async () => {
    const deadLetters = new InMemoryDeadLetterStore();
    const s = new Saga(registry(world()), {
      ...fast, deadLetters, policy: new PolicyEngine(() => true).add("irr", irreversibleNeedsApproval),
    });
    await s.step("put", { k: "a", v: 1 });
    await s.step("email", { to: "x@y.z" });
    await s.rollback(0, "too late");
    const [row] = await deadLetters.list();
    expect(row!.kind).toBe("blocked_by_pivot");
    expect(row!.tool).toBe("email");
  });
});

describe("steps 3 + 8: compound checkpoints and recovery", () => {
  it("restores memory to the checkpoint after a crash", async () => {
    const w = world();
    const path = join(mkdtempSync(join(tmpdir(), "v02-")), "j.jsonl");
    const memory = new AgentMemory({ plan: "v1" });
    const before = memory.digest();
    const s = new Saga(registry(w), { journal: new Journal(path), memory });
    await s.step("put", { k: "a", v: 1 });
    memory.working.plan = "v2";
    await s.step("put", { k: "b", v: 2 });
    // crash: no rollback, no saga_end
    const summary = await recover(new Journal(path), registry(w), fast);
    const r = summary[s.id]!;
    expect(r.compensated).toEqual(["put", "put"]);
    expect(w.items.size).toBe(0);
    expect(AgentMemory.fromState(r.memory!).digest()).toBe(before);
  });

  it("reconciles in-doubt steps, and dead-letters the ones nobody can answer", async () => {
    const w = world();
    const j = new Journal();
    await j.write("s1", "saga_start");
    await j.write("s1", "step_intent", { step: 0, tool: "put", args: { k: "a", v: 1 }, idempotencyKey: "s1:0", reversibility: "reversible" });
    w.items.set("a", 1); // it did happen downstream
    await j.write("s1", "step_intent", { step: 1, tool: "put", args: { k: "b", v: 2 }, idempotencyKey: "s1:1", reversibility: "reversible" });
    await j.write("s1", "step_intent", { step: 2, tool: "hang", args: {}, idempotencyKey: "s1:2", reversibility: "reversible" });
    const deadLetters = new InMemoryDeadLetterStore();
    const summary = await recover(j, registry(w), {
      ...fast, deadLetters,
      reconcilers: {
        put: (rec) => rec.idempotencyKey === "s1:0" ? { happened: true, result: { k: "a" } } : { happened: false },
      },
    });
    expect(summary.s1!.reconciled).toEqual(["put", "put"]);
    expect(summary.s1!.compensated).toEqual(["put"]);
    expect(summary.s1!.inDoubt).toEqual(["hang"]);
    expect(w.items.size).toBe(0);
    expect((await deadLetters.list())[0]!.kind).toBe("in_doubt");
    expect(await j.openSagas()).toEqual([]);
  });

  it("recovery never undoes steps behind an irreversible step", async () => {
    const w = world();
    const j = new Journal();
    const s = new Saga(registry(w), { journal: j, policy: new PolicyEngine(() => true).add("irr", irreversibleNeedsApproval) });
    await s.step("put", { k: "a", v: 1 });
    await s.step("email", { to: "x@y.z" });
    await s.step("put", { k: "b", v: 2 });
    const summary = await recover(j, registry(w), fast);
    expect(summary[s.id]!.compensated).toEqual(["put"]);
    expect(summary[s.id]!.blockedByPivot).toEqual(["put"]);
    expect([...w.items]).toEqual([["a", 1]]);
  });

  it("minAgeMs skips sagas that may still be live", async () => {
    const j = new Journal();
    const s = new Saga(registry(world()), { journal: j });
    await s.step("put", { k: "a", v: 1 });
    expect(await recover(j, registry(world()), { minAgeMs: 60_000 })).toEqual({});
  });
});

describe("step 4: async policies and approval timeouts", () => {
  it("an approver that never answers counts as no", async () => {
    const policy = new PolicyEngine(withApprovalTimeout(() => new Promise<boolean>(() => {}), 20))
      .add("irr", irreversibleNeedsApproval);
    const w = world();
    await expect(new Saga(registry(w), { policy }).step("email", { to: "a@b.c" })).rejects.toThrow(/approval refused/);
    expect(w.emails).toEqual([]);
  });

  it("supports async policies (OPA/Cedar style) and denies when one throws", async () => {
    const w = world();
    const policy = new PolicyEngine()
      .add("opa", async (call) => call.args.k === "secret" ? { decision: "deny", reason: "opa says no" } : null);
    const s = new Saga(registry(w), { policy });
    await expect(s.step("put", { k: "secret", v: 1 })).rejects.toThrow(/opa says no/);
    const broken = new PolicyEngine().add("down", async () => { throw new Error("opa unreachable"); });
    await expect(new Saga(registry(w), { policy: broken }).step("put", { k: "a", v: 1 })).rejects.toThrow(/policy error/);
    expect(w.items.size).toBe(0);
  });
});

describe("step 9: lessons persist per agent", () => {
  it("a later run starts with the earlier run's lessons", async () => {
    const lessons = new InMemoryLessonStore();
    const planner = (w: World): Planner => ({
      async plan(_g, m) {
        const v = m.lessons.some((l) => String(l.lesson).includes("v=1")) ? 2 : 1;
        return [{ tool: "put", args: { k: "a", v }, verify: (_r) => [w.items.get("a") === 2, `v=${w.items.get("a")}`] }];
      },
    });
    const w1 = world();
    const first = await new SagaRunner(registry(w1), planner(w1), {
      lessons, agentId: "bot", log: () => {}, sagaOptions: fast,
    }).run("make a=2");
    expect(first.attempts).toBe(2);
    expect(await lessons.list("bot")).toHaveLength(1);

    const w2 = world();
    const second = await new SagaRunner(registry(w2), planner(w2), {
      lessons, agentId: "bot", log: () => {}, sagaOptions: fast,
    }).run("make a=2", new AgentMemory());
    expect(second.ok).toBe(true);
    expect(second.attempts).toBe(1);
  });

  it("journals every plan", async () => {
    const j = new Journal();
    const planner: Planner = { async plan() { return [{ tool: "put", args: { k: "a", v: 1 } }]; } };
    await new SagaRunner(registry(world()), planner, { journal: j, log: () => {} }).run("g");
    const plan = (await j.records()).find((r) => r.event === "plan")!;
    expect(plan.plan).toEqual([{ tool: "put", args: { k: "a", v: 1 } }]);
  });
});
