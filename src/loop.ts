/**
 * The closed loop:
 *   Plan -> Dry-Run/Policy -> Act (checkpoint) -> Verify
 *     ^                                            |
 *     +---- Replan <- Revert memory <- Rollback <--+  (on failure)
 *
 * Every run ends in exactly one of: committed, out of attempts (each attempt
 * rolled back clean), or escalated (an undo is stuck, a pivot blocks the
 * rollback, or the rollback was not approved). Never halfway.
 */
import { Journal, type JournalRecord } from "./journal.js";
import { AgentMemory } from "./memory.js";
import { PolicyEngine } from "./policy.js";
import { errText, PolicyDenied, type RollbackReport, Saga, type SagaOptions, StepFailed } from "./saga.js";
import type { LessonStore } from "./stores.js";
import { mcpAnnotations, type ToolRegistry } from "./tools.js";

export type Verifier = (result: any, memory: AgentMemory) => [ok: boolean, reason: string];

export interface PlannedStep {
  tool: string;
  args?: Record<string, unknown>;
  verify?: Verifier;          // per-step postcondition
  saveAs?: string;            // store result in memory.working[saveAs]
}

export interface Planner {
  plan(goal: string, memory: AgentMemory, tools: ToolRegistry): Promise<PlannedStep[]>;
}

export interface RunResult {
  ok: boolean; attempts: number; memory: AgentMemory;
  rollbacks: RollbackReport[]; escalated: boolean; message: string;
}

export type Phase = "plan" | "act" | "verify" | "rollback";

export interface RunnerOptions {
  policy?: PolicyEngine; journal?: Journal; maxAttempts?: number;
  /** Human-readable progress lines (default console.log; pass `() => {}` to silence). */
  log?: (msg: string) => void;
  /** Every journal record plus runner events: plan, verify, success, failure, escalate, exhausted. */
  onEvent?: (record: JournalRecord) => void;
  /** Awaited between phases: lets a UI step through a run. */
  gate?: (phase: Phase) => void | Promise<void>;
  /** Passed to every Saga (rollbackApprover, deadLetters, compensationAttempts...). */
  sagaOptions?: Omit<SagaOptions, "memory" | "policy" | "journal" | "onEvent" | "lessons" | "agentId">;
  /** Load this agent's past lessons before planning and save new ones after each rollback. */
  lessons?: LessonStore;
  agentId?: string;
  /** How many stored lessons to load (most recent). Default 50. */
  lessonLimit?: number;
}

const fmt = (a?: Record<string, unknown>) => JSON.stringify(a ?? {});

export class SagaRunner {
  private policy: PolicyEngine;
  private journal: Journal;
  private maxAttempts: number;
  private log: (msg: string) => void;

  constructor(private registry: ToolRegistry, private planner: Planner, private opts: RunnerOptions = {}) {
    this.policy = opts.policy ?? new PolicyEngine();
    this.journal = opts.journal ?? new Journal();
    this.maxAttempts = opts.maxAttempts ?? 3;
    this.log = opts.log ?? console.log;
  }

  private emit(saga: string, event: string, data: Record<string, unknown> = {}) {
    try { this.opts.onEvent?.({ ts: Date.now(), saga, event, ...data }); } catch { /* ignore */ }
  }

  private async gate(phase: Phase) { await this.opts.gate?.(phase); }

  async run(goal: string, memory = new AgentMemory(),
            goalCheck?: (m: AgentMemory) => [boolean, string]): Promise<RunResult> {
    memory.working.goal = goal;
    const rollbacks: RollbackReport[] = [];
    const { lessons, agentId } = this.opts;
    if (lessons && agentId) {
      const stored = await lessons.list(agentId, this.opts.lessonLimit ?? 50);
      memory.addLessons(stored.map((l) => ({
        t: l.createdAt.getTime(), lesson: l.lesson, sagaId: l.sagaId, ...(l.data ?? {}),
      })));
    }

    let lastSaga = "runner";
    for (let attempt = 1; attempt <= this.maxAttempts; attempt++) {
      await this.gate("plan");
      let plan: PlannedStep[];
      try {
        plan = await this.planner.plan(goal, memory, this.registry);
      } catch (e) {
        // Nothing has run in this attempt, so there is nothing to undo.
        const message = `planner failed: ${errText(e)}`;
        this.log(`[attempt ${attempt}] ${message}`);
        this.emit(lastSaga, "planner_failed", { attempt, error: errText(e) });
        return { ok: false, attempts: attempt, memory, rollbacks, escalated: false, message };
      }

      const saga = new Saga(this.registry, {
        ...this.opts.sagaOptions, memory, policy: this.policy, journal: this.journal,
        onEvent: this.opts.onEvent, lessons, agentId,
      });
      lastSaga = saga.id;
      this.log(`\n[attempt ${attempt}] PLAN: ${plan.map((s) => `${s.tool}${fmt(s.args)}`).join(" -> ")}`);
      await saga.record("plan", { attempt, plan: plan.map((s) => ({ tool: s.tool, args: s.args ?? {} })) });
      let failure: string | null = null;

      for (const st of plan) {
        await this.gate("act");
        const sig = `${st.tool}(${fmt(st.args)})`;
        let result: unknown;
        try {
          result = await saga.step(st.tool, st.args ?? {});
        } catch (e) {
          if (e instanceof PolicyDenied) failure = `policy blocked ${sig}: ${e.verdict.reason}`;
          else if (e instanceof StepFailed) failure = `${sig} failed: ${errText(e.cause)}`;
          else failure = `${sig} raised: ${errText(e)}`; // still roll back what already ran
          break;
        }
        this.log(`  ACT  ${st.tool} -> ${JSON.stringify(result)}`);
        if (st.saveAs) memory.working[st.saveAs] = result;
        if (st.verify) {
          await this.gate("verify");
          let ok: boolean, why: string;
          try { [ok, why] = st.verify(result, memory); } catch (e) { [ok, why] = [false, `verifier threw: ${errText(e)}`]; }
          await saga.record("verify", { tool: st.tool, ok, why });
          if (!ok) { failure = `verification failed after ${sig}: ${why}`; break; }
          this.log(`  OK   ${why}`);
        }
      }

      if (!failure && goalCheck) {
        const [ok, why] = goalCheck(memory);
        if (!ok) failure = `goal check failed: ${why}`;
      }

      if (!failure) {
        await saga.end(true);
        this.log(`[attempt ${attempt}] SUCCESS`);
        this.emit(saga.id, "success", { attempt });
        return { ok: true, attempts: attempt, memory, rollbacks, escalated: false, message: "goal reached" };
      }

      this.log(`  FAIL ${failure}`);
      this.emit(saga.id, "failure", { attempt, failure });
      await this.gate("rollback");
      const report = await saga.rollback(0, failure);
      await saga.end(false);
      rollbacks.push(report);
      this.log(`  ROLLBACK undid [${report.compensated.join(", ") || "nothing"}]; memory reverted (lessons kept: ${memory.lessons.length})`);
      if (!report.clean) {
        const message = report.aborted
          ? "rollback was not approved"
          : `rollback incomplete: stuck=${JSON.stringify(report.stuck)} blocked=${JSON.stringify(report.blockedByPivot)}`;
        this.log(`  ESCALATE ${message}`);
        this.emit(saga.id, "escalate", { attempt, message });
        return { ok: false, attempts: attempt, memory, rollbacks, escalated: true, message };
      }
    }
    this.emit(lastSaga, "exhausted", { attempts: this.maxAttempts });
    return { ok: false, attempts: this.maxAttempts, memory, rollbacks, escalated: false,
             message: "out of attempts; system left in pre-run state" };
  }
}

export interface ClaudePlannerOptions {
  /** Per-request output cap. Default 16000. */
  maxTokens?: number;
  /** Total input+output tokens this planner may spend across all plan() calls. */
  tokenBudget?: number;
  /** Prompt log hook: called with each prompt and the raw reply text. */
  onPrompt?: (prompt: string, reply: string) => void;
}

/**
 * LLM planner using the Anthropic API. Lessons from earlier rollbacks go in the prompt.
 * Needs `npm i @anthropic-ai/sdk` and credentials (`ant auth login` or ANTHROPIC_API_KEY).
 * Refusals fall back server-side ("server-side-fallback-2026-07-01", fallbacks: "default").
 */
export class ClaudePlanner implements Planner {
  tokensUsed = 0;

  constructor(private model = "claude-sonnet-5-5", private verifiers: Record<string, Verifier> = {},
              private opts: ClaudePlannerOptions = {}) {}

  async plan(goal: string, memory: AgentMemory, tools: ToolRegistry): Promise<PlannedStep[]> {
    if (this.opts.tokenBudget !== undefined && this.tokensUsed >= this.opts.tokenBudget) {
      throw new Error(`planner token budget exhausted (${this.tokensUsed}/${this.opts.tokenBudget})`);
    }
    const pkg = "@anthropic-ai/sdk";
    const { default: Anthropic } = await import(pkg);
    const client = new Anthropic();
    const catalog = tools.names().map((n) => {
      const t = tools.get(n);
      return { name: n, description: t.description, annotations: mcpAnnotations(t) };
    });
    const prompt =
      `Goal: ${goal}\n\nTools:\n${JSON.stringify(catalog, null, 2)}\n\n` +
      `Lessons from earlier failed attempts (do NOT repeat these):\n` +
      `${JSON.stringify(memory.lessons.map((l) => l.lesson), null, 2)}\n\n` +
      `Reply with ONLY a JSON list: [{"tool": "...", "args": {...}, "saveAs": "..."}]`;
    const msg = await client.beta.messages.create({
      model: this.model,
      max_tokens: this.opts.maxTokens ?? 16000,
      betas: ["server-side-fallback-2026-07-01"],
      fallbacks: "default",
      messages: [{ role: "user", content: prompt }],
    });
    this.tokensUsed += (msg.usage?.input_tokens ?? 0) + (msg.usage?.output_tokens ?? 0);
    if (msg.stop_reason === "refusal") {
      throw new Error(`planner request was refused (${msg.stop_details?.category ?? "no category"})`);
    }
    const text: string = msg.content.filter((b: any) => b.type === "text").map((b: any) => b.text).join("");
    try { this.opts.onPrompt?.(prompt, text); } catch { /* ignore */ }
    const start = text.indexOf("[");
    const end = text.lastIndexOf("]");
    if (start < 0 || end < start) throw new Error("planner reply contained no JSON list");
    return (JSON.parse(text.slice(start, end + 1)) as PlannedStep[]).map((s) => ({ ...s, verify: this.verifiers[s.tool] }));
  }
}
