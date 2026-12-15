/** The Saga: checkpointed tool execution with compensating rollback. */
import { randomUUID } from "node:crypto";
import { Journal, type JournalRecord } from "./journal.js";
import { AgentMemory, type MemoryState } from "./memory.js";
import { type Context, PolicyEngine, type ProposedCall, type Verdict } from "./policy.js";
import type { DeadLetter, DeadLetterInput, DeadLetterStore, LessonStore } from "./stores.js";
import { type ToolRegistry, type ToolSpec, withRetries, withTimeout } from "./tools.js";

export class PolicyDenied extends Error {
  constructor(readonly tool: string, readonly verdict: Verdict) {
    super(`${tool}: ${verdict.reason} [${verdict.policy ?? "policy"}]`);
    this.name = "PolicyDenied";
  }
}

export class StepFailed extends Error {
  constructor(readonly tool: string, readonly cause: unknown) {
    super(`${tool} failed: ${cause instanceof Error ? cause.message : String(cause)}`);
    this.name = "StepFailed";
  }
}

export interface CompletedStep {
  index: number; spec: ToolSpec; args: Record<string, unknown>;
  result: unknown; memorySnapshot: number; cost: number; idempotencyKey: string;
}

export interface RollbackStep { step: number; tool: string; args: Record<string, unknown>; result: unknown }

/** What a rollback would do, before it does it. */
export interface RollbackPreview {
  /** Index the saga will be rolled back to (never before the pivot). */
  target: number;
  /** Compensations to run, newest first. */
  plan: RollbackStep[];
  /** Steps the caller asked to undo that sit behind an irreversible pivot. */
  blockedByPivot: string[];
}

export interface RollbackReport {
  reason: string;
  plan: RollbackStep[];
  compensated: string[];
  stuck: Array<{ tool: string; error: string }>;
  blockedByPivot: string[];
  /** The rollback approver said no: nothing was undone. */
  aborted: boolean;
  clean: boolean;
}

export type RollbackApprover = (preview: RollbackPreview, reason: string) => boolean | Promise<boolean>;

/** Shared by Saga and recover(): where escalations go. */
export interface EscalationOptions {
  /** Every stuck undo / unreconciled step / pivot-blocked rollback gets a row here. */
  deadLetters?: DeadLetterStore;
  /** Owner assigned to new dead letters (e.g. the current on-call). */
  owner?: string | (() => string | undefined | Promise<string | undefined>);
  /** Called after each dead letter is written: page someone here. */
  onDeadLetter?: (dl: DeadLetter) => void | Promise<void>;
}

export interface SagaOptions extends EscalationOptions {
  memory?: AgentMemory; policy?: PolicyEngine; journal?: Journal;
  id?: string; context?: Context;
  /** Fires after every journal write (telemetry, audit UI). Errors in it are ignored. */
  onEvent?: (record: JournalRecord) => void;
  /** Attempts per compensation (default 3) and base backoff in ms (default 50). */
  compensationAttempts?: number;
  compensationBaseMs?: number;
  /** Asked before every rollback that would undo something. */
  rollbackApprover?: RollbackApprover;
  /** Persist rollback lessons for this agent, so later runs (and processes) see them. */
  lessons?: LessonStore;
  agentId?: string;
  /** Snapshot refs of external stores, saved with each checkpoint (DB branch id, git sha...). */
  storeRefs?: () => Record<string, unknown> | Promise<Record<string, unknown>>;
}

export interface StepOptions { idempotencyKey?: string }

export const errText = (e: unknown) => (e instanceof Error ? e.message : String(e));

async function escalate(opts: EscalationOptions, input: DeadLetterInput): Promise<DeadLetter | undefined> {
  if (!opts.deadLetters) return undefined;
  const owner = typeof opts.owner === "function" ? await opts.owner() : opts.owner;
  const dl = await opts.deadLetters.add({ ...input, owner: input.owner ?? owner });
  try { await opts.onDeadLetter?.(dl); } catch { /* paging failures never break a rollback */ }
  return dl;
}

export class Saga {
  readonly id: string;
  readonly memory: AgentMemory;
  readonly policy: PolicyEngine;
  readonly journal: Journal;
  readonly context: Context;
  completed: CompletedStep[] = [];
  private checkpoints = new Map<string, number>();
  private pivot = 0; // steps before this index can no longer be compensated
  private stepCounter = 0;
  private ended = false;
  private chain: Promise<unknown> = Promise.resolve();
  private readonly started: Promise<JournalRecord>;

  constructor(readonly registry: ToolRegistry, private opts: SagaOptions = {}) {
    this.memory = opts.memory ?? new AgentMemory();
    this.policy = opts.policy ?? new PolicyEngine();
    this.journal = opts.journal ?? new Journal();
    this.id = opts.id ?? `saga-${randomUUID().slice(0, 8)}`;
    this.context = opts.context ?? { spent: 0 };
    this.started = this.log("saga_start");
    this.started.catch(() => {}); // surfaced by the first step instead
  }

  get isEnded() { return this.ended; }
  get pivotIndex() { return this.pivot; }

  /** Journal writes are serialized, so records keep their order even if callers don't await. */
  private log(event: string, data: Record<string, unknown> = {},
              checkpoint?: { step: number; memory: MemoryState; storeRefs?: Record<string, unknown> }) {
    const p = this.chain.then(() =>
      this.journal.write(this.id, event, data, checkpoint && { saga: this.id, ...checkpoint }));
    this.chain = p.catch(() => {});
    return p.then((r) => {
      try { this.opts.onEvent?.(r); } catch { /* hooks never break a saga */ }
      return r;
    });
  }

  /** Journal an application event (a plan, a verification...) in order with the saga's own records. */
  async record(event: string, data: Record<string, unknown> = {}): Promise<JournalRecord> {
    await this.started;
    return this.log(event, data);
  }

  /** Run `fn`; if it throws, everything it did is rolled back, then the error is rethrown. */
  async transaction<T>(fn: (saga: Saga) => Promise<T>): Promise<T> {
    try {
      const out = await fn(this);
      await this.end(true);
      return out;
    } catch (e) {
      if (this.completed.length) await this.rollback(0, `unhandled error: ${errText(e)}`);
      await this.end(false);
      throw e;
    }
  }

  async end(ok: boolean) {
    await this.started;
    if (!this.ended) { this.ended = true; await this.log("saga_end", { ok }); }
  }

  // ---- forward path ------------------------------------------------------
  async dryRun(tool: string, rawArgs: Record<string, unknown>): Promise<[ProposedCall, Verdict]> {
    const spec = this.registry.get(tool);
    const parsed = spec.input.safeParse(rawArgs);
    if (!parsed.success) {
      const call = { tool: spec, args: rawArgs, sagaId: this.id };
      return [call, { decision: "deny", reason: `invalid arguments: ${parsed.error.message}`, policy: "schema" }];
    }
    const args = parsed.data as Record<string, unknown>;
    const prediction = spec.dryRun ? await spec.dryRun(args) : undefined;
    const call: ProposedCall = { tool: spec, args, prediction, sagaId: this.id };
    return [call, await this.policy.evaluate(call, this.context)];
  }

  async step<R = unknown>(tool: string, rawArgs: Record<string, unknown> = {}, opts: StepOptions = {}): Promise<R> {
    await this.started;
    if (this.ended) throw new Error(`saga ${this.id} has already ended`);
    const [call, verdict] = await this.dryRun(tool, rawArgs);
    const { tool: spec, args } = call;
    await this.log("policy", {
      tool, args, decision: verdict.decision, reason: verdict.reason, policy: verdict.policy, prediction: call.prediction,
    });
    if (verdict.decision !== "allow") {
      this.memory.remember("policy_denied", { tool, args, reason: verdict.reason });
      throw new PolicyDenied(tool, verdict);
    }

    const snap = this.memory.snapshot(); // checkpoint memory BEFORE acting
    const index = this.stepCounter++;
    const idempotencyKey = opts.idempotencyKey ?? `${this.id}:${index}`;
    const storeRefs = this.opts.storeRefs ? await this.opts.storeRefs() : undefined;
    // INTENT + compound checkpoint, written atomically, before any side effect.
    await this.log("step_intent",
      { step: index, tool, args, idempotencyKey, reversibility: spec.reversibility },
      { step: index, memory: this.memory.exportSnapshot(snap), storeRefs });

    let result: unknown;
    try {
      result = await withTimeout(
        (signal) => spec.run(args, { idempotencyKey, signal, sagaId: this.id }), spec.timeoutMs);
    } catch (e) {
      await this.log("step_failed", { step: index, tool, error: errText(e), idempotencyKey });
      this.memory.remember("tool_error", { tool, args, error: errText(e) });
      throw new StepFailed(tool, e);
    }

    const pred = call.prediction as { cost?: number } | undefined;
    const cost = Number(pred?.cost ?? 0);
    this.completed.push({ index, spec, args, result, memorySnapshot: snap, cost, idempotencyKey });
    await this.log("step_done", { step: index, tool, args, result, idempotencyKey, reversibility: spec.reversibility });
    if (spec.reversibility === "irreversible") this.pivot = this.completed.length;
    this.context.spent += cost;
    this.memory.remember("tool_result", { tool, args, result });
    return result as R;
  }

  checkpoint(label: string): number {
    this.checkpoints.set(label, this.completed.length);
    void this.log("checkpoint", { label, at: this.completed.length }).catch(() => {});
    return this.completed.length;
  }

  // ---- backward path -----------------------------------------------------
  private targetOf(to: number | string): number {
    const target = typeof to === "string" ? this.checkpoints.get(to) : to;
    if (target === undefined) throw new Error(`unknown checkpoint '${to}'`);
    return target;
  }

  /** What `rollback(to)` would undo, without undoing anything. */
  previewRollback(to: number | string = 0): RollbackPreview {
    let target = this.targetOf(to);
    // Never cross an irreversible step; roll back as far as is honest.
    const blockedByPivot = target < this.pivot ? this.completed.slice(target, this.pivot).map((s) => s.spec.name) : [];
    target = Math.max(target, this.pivot);
    const plan = this.completed.slice(target)
      .filter((s) => s.spec.reversibility !== "read_only")
      .reverse()
      .map((s) => ({ step: s.index, tool: s.spec.name, args: s.args, result: s.result }));
    return { target, plan, blockedByPivot };
  }

  async rollback(to: number | string = 0, reason = "",
                 opts: { approver?: RollbackApprover } = {}): Promise<RollbackReport> {
    await this.started;
    const preview = this.previewRollback(to);
    const report: RollbackReport = {
      reason, plan: preview.plan, compensated: [], stuck: [],
      blockedByPivot: preview.blockedByPivot, aborted: false, clean: true,
    };

    const approver = opts.approver ?? this.opts.rollbackApprover;
    if (approver && preview.plan.length) {
      let ok = false;
      try { ok = await approver(preview, reason); } catch { ok = false; }
      if (!ok) {
        report.aborted = true; report.clean = false;
        await this.log("rollback_aborted", { reason, plan: preview.plan });
        return report;
      }
    }

    const target = preview.target;
    const toUndo = this.completed.slice(target);
    await this.log("rollback_start", { to: target, reason, plan: preview.plan });
    const attempts = this.opts.compensationAttempts ?? 3;
    const baseMs = this.opts.compensationBaseMs ?? 50;

    for (const step of [...toUndo].reverse()) {
      if (step.spec.reversibility === "read_only") continue;
      const undoKey = `${step.idempotencyKey}:undo`;
      await this.log("compensate_start", { step: step.index, tool: step.spec.name, idempotencyKey: undoKey });
      try {
        await withRetries(async (attempt) => {
          if (attempt > 0) await this.log("compensate_retry", { step: step.index, tool: step.spec.name, attempt });
          return step.spec.compensate!(step.result, step.args, { idempotencyKey: undoKey, sagaId: this.id });
        }, attempts, baseMs);
        report.compensated.push(step.spec.name);
        this.context.spent -= step.cost;
        await this.log("compensate_done", { step: step.index, tool: step.spec.name });
      } catch (e) {
        report.stuck.push({ tool: step.spec.name, error: errText(e) });
        await this.log("compensate_failed", { step: step.index, tool: step.spec.name, error: errText(e) });
        // Dead-letter: a human must fix this. Never silently drop it.
        await escalate(this.opts, {
          sagaId: this.id, step: step.index, tool: step.spec.name, kind: "stuck_undo", error: errText(e),
          idempotencyKey: undoKey, args: step.args, result: step.result,
        });
      }
    }

    if (report.blockedByPivot.length) {
      const pivotStep = this.completed[this.pivot - 1];
      await escalate(this.opts, {
        sagaId: this.id, step: pivotStep?.index, tool: pivotStep?.spec.name ?? "unknown", kind: "blocked_by_pivot",
        error: `rollback blocked by irreversible step; not undone: [${report.blockedByPivot.join(", ")}]`,
      });
    }

    if (toUndo.length) this.memory.revert(toUndo[0]!.memorySnapshot);
    this.completed = this.completed.slice(0, target);
    for (const [k, v] of this.checkpoints) if (v > target) this.checkpoints.delete(k);
    // Keep the lesson so the replanner doesn't repeat the mistake.
    const lesson = reason || "rollback";
    const data = { sagaId: this.id, undone: report.compensated, stuck: report.stuck.map((s) => s.tool) };
    this.memory.learn(lesson, data);
    if (this.opts.lessons && this.opts.agentId) {
      try { await this.opts.lessons.add(this.opts.agentId, { lesson, sagaId: this.id, data }); }
      catch { /* the lesson is still in memory; the rollback itself succeeded */ }
    }
    report.clean = report.stuck.length === 0 && report.blockedByPivot.length === 0;
    await this.log("rollback_end", {
      compensated: report.compensated, stuck: report.stuck, blockedByPivot: report.blockedByPivot, clean: report.clean,
    });
    return report;
  }
}

// ---- crash recovery ----------------------------------------------------------

/** Did an in-doubt step happen? Ask the downstream system with `rec.idempotencyKey`. */
export type ReconcileResult = { happened: false } | { happened: true; result?: unknown };
/** Return `undefined` when the downstream system can't tell: the step is dead-lettered. */
export type Reconciler = (rec: JournalRecord) => ReconcileResult | undefined | Promise<ReconcileResult | undefined>;

export interface RecoverOptions extends EscalationOptions {
  onEvent?: (record: JournalRecord) => void;
  /** Per tool name. */
  reconcilers?: Record<string, Reconciler>;
  /** Only touch sagas started at least this long ago (don't race live sagas). Default 0. */
  minAgeMs?: number;
  compensationAttempts?: number;
  compensationBaseMs?: number;
}

export interface SagaRecovery {
  compensated: string[];
  stuck: string[];
  /** In-doubt steps nobody could reconcile (dead-lettered when a store is configured). */
  inDoubt: string[];
  /** In-doubt steps a reconciler settled. */
  reconciled: string[];
  /** Done steps left in place because an irreversible step came after them. */
  blockedByPivot: string[];
  /** Agent memory as it was before the first undone step: restore it with `AgentMemory.fromState()`. */
  memory?: MemoryState;
}

/** After a crash: settle every unfinished saga, newest step first. */
export async function recover(journal: Journal, registry: ToolRegistry,
                              opts: RecoverOptions = {}): Promise<Record<string, SagaRecovery>> {
  const summary: Record<string, SagaRecovery> = {};
  const write = async (saga: string, event: string, data: Record<string, unknown>) => {
    const r = await journal.write(saga, event, data);
    try { opts.onEvent?.(r); } catch { /* ignore */ }
    return r;
  };
  const cutoff = Date.now() - (opts.minAgeMs ?? 0);

  for (const { saga, startedAt } of await journal.openSagaInfo()) {
    if (startedAt > cutoff) continue;
    const out: SagaRecovery = { compensated: [], stuck: [], inDoubt: [], reconciled: [], blockedByPivot: [] };

    // 1. In-doubt steps: ask, never guess.
    for (const rec of (await journal.owedCompensations(saga)).inDoubt) {
      let verdict: ReconcileResult | undefined;
      try { verdict = await opts.reconcilers?.[rec.tool!]?.(rec); } catch { verdict = undefined; }
      if (!verdict) {
        out.inDoubt.push(rec.tool!);
        await escalate(opts, {
          sagaId: saga, step: rec.step, tool: rec.tool!, kind: "in_doubt", idempotencyKey: rec.idempotencyKey,
          args: rec.args, error: "intent recorded but no outcome; downstream state unknown",
        });
      } else if (!verdict.happened) {
        await write(saga, "step_failed", { step: rec.step, tool: rec.tool, error: "did not happen (reconciled)", reconciled: true });
        out.reconciled.push(rec.tool!);
      } else {
        await write(saga, "step_done", {
          step: rec.step, tool: rec.tool, args: rec.args, result: verdict.result,
          idempotencyKey: rec.idempotencyKey, reversibility: rec.reversibility, reconciled: true,
        });
        out.reconciled.push(rec.tool!);
      }
    }

    // 2. Owed undos, but never across an irreversible step that happened.
    const records = await journal.records(saga);
    const pivotStep = Math.max(-1, ...records
      .filter((r) => r.event === "step_done" && r.reversibility === "irreversible")
      .map((r) => r.step ?? -1));
    const { owed } = await journal.owedCompensations(saga);
    for (const rec of owed) {
      if (rec.step! < pivotStep) { out.blockedByPivot.push(rec.tool!); continue; }
      const spec = registry.get(rec.tool!);
      const undoKey = `${rec.idempotencyKey ?? `${saga}:${rec.step}`}:undo`;
      await write(saga, "compensate_start", { step: rec.step, tool: rec.tool, idempotencyKey: undoKey, recovered: true });
      try {
        await withRetries(async (attempt) => {
          if (attempt > 0) await write(saga, "compensate_retry", { step: rec.step, tool: rec.tool, attempt });
          return spec.compensate!(rec.result, rec.args ?? {}, { idempotencyKey: undoKey, sagaId: saga });
        }, opts.compensationAttempts ?? 3, opts.compensationBaseMs ?? 50);
        await write(saga, "compensate_done", { step: rec.step, tool: rec.tool, recovered: true });
        out.compensated.push(rec.tool!);
      } catch (e) {
        await write(saga, "compensate_failed", { step: rec.step, tool: rec.tool, error: errText(e) });
        out.stuck.push(rec.tool!);
        await escalate(opts, {
          sagaId: saga, step: rec.step, tool: rec.tool!, kind: "stuck_undo", error: errText(e),
          idempotencyKey: undoKey, args: rec.args, result: rec.result,
        });
      }
    }
    if (out.blockedByPivot.length) {
      const pivot = records.find((r) => r.event === "step_done" && r.step === pivotStep);
      await escalate(opts, {
        sagaId: saga, step: pivotStep, tool: pivot?.tool ?? "unknown", kind: "blocked_by_pivot",
        error: `recovery blocked by irreversible step; not undone: [${out.blockedByPivot.join(", ")}]`,
      });
    }

    // 3. Memory goes back to just before the first step that was undone.
    const revertFrom = pivotStep + 1;
    out.memory = (await journal.checkpoints(saga)).find((c) => c.step >= revertFrom)?.memory;

    await write(saga, "saga_end", { ok: false, recovered: true });
    summary[saga] = out;
  }
  return summary;
}

export interface RecoveryWorkerOptions extends RecoverOptions {
  /** Default 60 000. */
  intervalMs?: number;
  onSummary?: (summary: Record<string, SagaRecovery>) => void | Promise<void>;
  onError?: (e: unknown) => void;
}

/** Run `recover()` now and then every `intervalMs`. Returns a stop function. */
export function startRecoveryWorker(journal: Journal, registry: ToolRegistry,
                                    opts: RecoveryWorkerOptions = {}): () => void {
  let running = false;
  const tick = async () => {
    if (running) return;
    running = true;
    try {
      const summary = await recover(journal, registry, opts);
      if (Object.keys(summary).length) await opts.onSummary?.(summary);
    } catch (e) { opts.onError?.(e); } finally { running = false; }
  };
  void tick();
  const timer = setInterval(tick, opts.intervalMs ?? 60_000);
  timer.unref?.();
  return () => clearInterval(timer);
}
