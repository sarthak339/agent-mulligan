/**
 * Pre-action policy checks: the "Dry-Run / Policy Check" stage.
 * Policies are plain (optionally async) functions, so OPA or Cedar can sit behind the same interface.
 */
import type { ToolSpec } from "./tools.js";

export type Decision = "allow" | "deny" | "require_approval";

export interface Verdict { decision: Decision; reason: string; policy?: string }

export interface ProposedCall { tool: ToolSpec; args: Record<string, unknown>; prediction?: unknown; sagaId?: string }

export type Context = { spent: number; [k: string]: unknown };

type Maybe<T> = T | null | undefined;
export type Policy = (call: ProposedCall, ctx: Context) => Maybe<Verdict> | Promise<Maybe<Verdict>>;
export type Approver = (call: ProposedCall, verdict: Verdict) => boolean | Promise<boolean>;

const RANK: Record<Decision, number> = { allow: 0, require_approval: 1, deny: 2 };

export class PolicyEngine {
  private policies: Array<[string, Policy]> = [];
  /** Default approver says no: unattended agents never approve themselves. */
  constructor(public approver: Approver = () => false) {}

  add(name: string, policy: Policy): this { this.policies.push([name, policy]); return this; }

  /** Most restrictive verdict wins: deny > require_approval > allow. A policy that throws denies. */
  async evaluate(call: ProposedCall, ctx: Context): Promise<Verdict> {
    let worst: Verdict = { decision: "allow", reason: "no policy objected" };
    for (const [name, p] of this.policies) {
      let v: Maybe<Verdict>;
      try { v = await p(call, ctx); } catch (e) {
        v = { decision: "deny", reason: `policy error: ${e instanceof Error ? e.message : String(e)}` };
      }
      if (!v) continue;
      const withName = { ...v, policy: v.policy ?? name };
      if (RANK[withName.decision] > RANK[worst.decision]) worst = withName;
    }
    if (worst.decision === "require_approval") {
      let ok = false;
      try { ok = await this.approver(call, worst); } catch { ok = false; }
      return ok
        ? { decision: "allow", reason: `approved: ${worst.reason}`, policy: worst.policy }
        : { decision: "deny", reason: `approval refused: ${worst.reason}`, policy: worst.policy };
    }
    return worst;
  }
}

/** Wrap an approver so that no answer within `ms` counts as "no". */
export function withApprovalTimeout(approver: Approver, ms: number): Approver {
  return (call, verdict) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<boolean>((r) => { timer = setTimeout(() => r(false), ms); });
    return Promise.race([Promise.resolve(approver(call, verdict)), timeout]).finally(() => clearTimeout(timer));
  };
}

// ---- built-in policies -------------------------------------------------------

/** Anything we can't undo is a saga "pivot": a human signs off first. */
export const irreversibleNeedsApproval: Policy = (call) =>
  call.tool.reversibility === "irreversible"
    ? { decision: "require_approval", reason: `'${call.tool.name}' cannot be rolled back` }
    : null;

/** Deny when the dry-run predicts spend beyond the remaining budget. */
export const budgetLimit = (maxSpend: number, key = "cost"): Policy => (call, ctx) => {
  const pred = call.prediction as Record<string, unknown> | undefined;
  const cost = Number(pred?.[key] ?? 0);
  return ctx.spent + cost > maxSpend
    ? { decision: "deny", reason: `predicted spend ${(ctx.spent + cost).toFixed(2)} exceeds budget ${maxSpend.toFixed(2)}` }
    : null;
};

/** e.g. denyTags("prod") for a staging-scoped agent. */
export const denyTags = (...tags: string[]): Policy => (call) => {
  const hit = tags.filter((t) => call.tool.tags.has(t));
  return hit.length ? { decision: "deny", reason: `tool carries forbidden tag(s): ${hit.join(", ")}` } : null;
};
