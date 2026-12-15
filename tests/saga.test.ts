import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { z } from "zod";
import { AgentMemory, Journal, PolicyDenied, PolicyEngine, Saga, SagaRunner, ToolRegistry,
         irreversibleNeedsApproval, recover, type Planner } from "../src/index.js";

type State = Record<string, unknown> & { emails?: string[] };

function makeRegistry(state: State, failUndo = false) {
  const reg = new ToolRegistry();
  reg.define({
    name: "add",
    input: z.object({ key: z.string(), value: z.number() }),
    run: ({ key, value }) => { state[key] = value; return { key }; },
    compensate: ({ key }) => {
      if (failUndo) throw new Error("downstream API is down");
      delete state[key];
    },
  });
  reg.define({
    name: "email", input: z.object({ to: z.string() }), reversibility: "irreversible",
    run: ({ to }) => { (state.emails ??= []).push(to); return { to }; },
  });
  reg.define({
    name: "read", input: z.object({ key: z.string() }), reversibility: "read_only",
    run: ({ key }) => state[key],
  });
  return reg;
}

const approveAll = () => new PolicyEngine(() => true).add("irr", irreversibleNeedsApproval);

describe("ToolRegistry", () => {
  it("rejects a reversible tool without a compensate handler (type + runtime)", () => {
    const reg = new ToolRegistry();
    expect(() =>
      // @ts-expect-error  compensate is required for reversible tools
      reg.define({ name: "x", input: z.object({}), run: () => 1 }),
    ).toThrow(/no compensate/);
  });

  it("denies calls whose arguments fail the zod schema, before acting", async () => {
    const state: State = {};
    const s = new Saga(makeRegistry(state));
    await expect(s.step("add", { key: "a", value: "not-a-number" })).rejects.toBeInstanceOf(PolicyDenied);
    expect(state).toEqual({});
  });
});

describe("Saga", () => {
  it("full rollback restores world and memory but keeps lessons", async () => {
    const state: State = {};
    const memory = new AgentMemory({ plan: "v1" });
    const s = new Saga(makeRegistry(state), { memory });
    await s.step("add", { key: "a", value: 1 });
    memory.working.plan = "v2";
    await s.step("add", { key: "b", value: 2 });
    const r = await s.rollback(0, "bad outcome");
    expect(state).toEqual({});
    expect(r.compensated).toEqual(["add", "add"]);
    expect(r.clean).toBe(true);
    expect(memory.working).toEqual({ plan: "v1" });
    expect(memory.episodic).toEqual([]);
    expect(memory.lessons[0]!.lesson).toBe("bad outcome");
  });

  it("partial rollback to a named checkpoint", async () => {
    const state: State = {};
    const s = new Saga(makeRegistry(state));
    await s.step("add", { key: "a", value: 1 });
    s.checkpoint("after_a");
    await s.step("add", { key: "b", value: 2 });
    await s.rollback("after_a", "b was wrong");
    expect(state).toEqual({ a: 1 });
    expect(s.completed).toHaveLength(1);
  });

  it("irreversible tools need approval", async () => {
    const state: State = {};
    const denied = new Saga(makeRegistry(state), { policy: new PolicyEngine().add("irr", irreversibleNeedsApproval) });
    await expect(denied.step("email", { to: "x@y.z" })).rejects.toThrow(/approval refused/);
    expect(state.emails).toBeUndefined();
    await new Saga(makeRegistry(state), { policy: approveAll() }).step("email", { to: "x@y.z" });
    expect(state.emails).toEqual(["x@y.z"]);
  });

  it("never rolls back past an irreversible pivot", async () => {
    const state: State = {};
    const s = new Saga(makeRegistry(state), { policy: approveAll() });
    await s.step("add", { key: "a", value: 1 });
    await s.step("email", { to: "x@y.z" });
    await s.step("add", { key: "b", value: 2 });
    const r = await s.rollback(0, "oops");
    expect(r.compensated).toEqual(["add"]);
    expect(r.blockedByPivot).toEqual(["add", "email"]);
    expect(state.a).toBe(1);
    expect(state.b).toBeUndefined();
  });

  it("reports a failed compensation instead of swallowing it", async () => {
    const state: State = {};
    const s = new Saga(makeRegistry(state, true));
    await s.step("add", { key: "a", value: 1 });
    const r = await s.rollback(0, "x");
    expect(r.clean).toBe(false);
    expect(r.stuck[0]!.tool).toBe("add");
  });

  it("transaction() auto-rolls back on an exception", async () => {
    const state: State = {};
    await expect(new Saga(makeRegistry(state)).transaction(async (s) => {
      await s.step("add", { key: "a", value: 1 });
      throw new Error("agent crashed mid-task");
    })).rejects.toThrow("agent crashed");
    expect(state).toEqual({});
  });
});

describe("Journal", () => {
  it("recovers owed compensations after a crash", async () => {
    const state: State = {};
    const path = join(mkdtempSync(join(tmpdir(), "j-")), "saga.jsonl");
    const s = new Saga(makeRegistry(state), { journal: new Journal(path) });
    await s.step("add", { key: "a", value: 1 });
    await s.step("add", { key: "b", value: 2 });
    // process "dies": no rollback, no saga_end
    const summary = await recover(new Journal(path), makeRegistry(state));
    expect(state).toEqual({});
    const [only] = Object.values(summary);
    expect(only!.compensated).toEqual(["add", "add"]);
    expect(only!.inDoubt).toEqual([]);
    const lines = readFileSync(path, "utf8").trim().split("\n");
    expect(JSON.parse(lines.at(-1)!).event).toBe("saga_end");
  });

  it("flags in-doubt steps (intent without done)", async () => {
    const j = new Journal();
    await j.write("s1", "saga_start");
    await j.write("s1", "step_intent", { step: 0, tool: "add", args: {}, reversibility: "reversible" });
    const { owed, inDoubt } = await j.owedCompensations("s1");
    expect(owed).toEqual([]);
    expect(inDoubt[0]!.tool).toBe("add");
  });
});

describe("SagaRunner", () => {
  const planner = (st: State): Planner => ({
    async plan(_g, memory) {
      return [{ tool: "add", args: { key: "k", value: memory.lessons.length ? 2 : 1 },
                verify: () => [st.k === 2, `k=${st.k}`] }];
    },
  });
  const quiet = { log: () => {} };

  it("replans using lessons", async () => {
    const st: State = {};
    const res = await new SagaRunner(makeRegistry(st), planner(st), quiet).run("make k=2");
    expect(res.ok).toBe(true);
    expect(res.attempts).toBe(2);
    expect(st).toEqual({ k: 2 });
  });

  it("escalates when an undo is stuck", async () => {
    const st: State = {};
    const res = await new SagaRunner(makeRegistry(st, true), planner(st), quiet).run("x");
    expect(res.ok).toBe(false);
    expect(res.escalated).toBe(true);
  });
});
