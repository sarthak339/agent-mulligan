/**
 * Tool registry: every side-effecting tool declares how to undo itself.
 *
 * Input is a zod object, which gives you three things at once:
 * TypeScript types for run/compensate, runtime validation before acting,
 * and the JSON schema the MCP server advertises.
 */
import { z } from "zod";

export type Reversibility = "read_only" | "reversible" | "irreversible";

type Args<S extends z.ZodObject> = z.infer<S>;

/** Passed to every `run`. Send `idempotencyKey` to the downstream API so a retry or recovery never acts twice. */
export interface RunContext {
  idempotencyKey: string;
  /** Aborted when the tool's `timeoutMs` elapses. */
  signal?: AbortSignal;
  sagaId: string;
}

/** Passed to every `compensate`. The key is the step's key plus ":undo": honour it so a re-run undo is safe. */
export interface CompensateContext {
  idempotencyKey: string;
  sagaId: string;
}

interface ToolBase<S extends z.ZodObject, R> {
  name: string;
  description?: string;
  input: S;
  run: (args: Args<S>, ctx: RunContext) => R | Promise<R>;
  /** Predict the effect without doing it. Return `{ cost }` to feed budget policies. */
  dryRun?: (args: Args<S>) => unknown | Promise<unknown>;
  /** Fail the step (and abort `ctx.signal`) after this many ms. 0 or unset = no timeout. */
  timeoutMs?: number;
  idempotent?: boolean;
  tags?: string[];
}

/** A reversible tool MUST supply compensate: enforced by the type and at runtime. */
export type ToolDef<S extends z.ZodObject = z.ZodObject, R = unknown> =
  | (ToolBase<S, R> & {
      reversibility?: "reversible";
      compensate: (result: R, args: Args<S>, ctx: CompensateContext) => unknown | Promise<unknown>;
    })
  | (ToolBase<S, R> & { reversibility: "read_only" | "irreversible"; compensate?: never });

export interface ToolSpec {
  name: string;
  description: string;
  input: z.ZodObject;
  reversibility: Reversibility;
  idempotent: boolean;
  tags: Set<string>;
  timeoutMs: number;
  run: (args: any, ctx: RunContext) => unknown | Promise<unknown>;
  compensate?: (result: any, args: any, ctx: CompensateContext) => unknown | Promise<unknown>;
  dryRun?: (args: any) => unknown | Promise<unknown>;
}

export function mcpAnnotations(spec: ToolSpec) {
  return {
    readOnlyHint: spec.reversibility === "read_only",
    destructiveHint: spec.reversibility === "irreversible",
    idempotentHint: spec.idempotent,
  };
}

export class ToolRegistry {
  private tools = new Map<string, ToolSpec>();

  define<S extends z.ZodObject, R>(def: ToolDef<S, R>): ToolSpec {
    const reversibility: Reversibility = def.reversibility ?? "reversible";
    if (reversibility === "reversible" && typeof def.compensate !== "function") {
      throw new Error(
        `Tool '${def.name}' is reversible but has no compensate handler. ` +
          `Mark it 'irreversible' (and gate it with policy) or supply an undo.`,
      );
    }
    return this.register({
      name: def.name,
      description: def.description ?? "",
      input: def.input,
      reversibility,
      idempotent: def.idempotent ?? false,
      tags: new Set(def.tags ?? []),
      timeoutMs: def.timeoutMs ?? 0,
      run: def.run as ToolSpec["run"],
      compensate: def.compensate as ToolSpec["compensate"],
      dryRun: def.dryRun as ToolSpec["dryRun"],
    });
  }

  /** Low-level registration (used by importDownstream). */
  register(spec: ToolSpec): ToolSpec {
    if (spec.reversibility === "reversible" && !spec.compensate) {
      throw new Error(`Tool '${spec.name}' is reversible but has no compensate handler.`);
    }
    if (spec.reversibility !== "reversible" && spec.compensate) {
      throw new Error(`Tool '${spec.name}' is ${spec.reversibility}; it must not declare compensate.`);
    }
    this.tools.set(spec.name, spec);
    return spec;
  }

  get(name: string): ToolSpec {
    const t = this.tools.get(name);
    if (!t) throw new Error(`Unknown tool '${name}'`);
    return t;
  }

  has(name: string) { return this.tools.has(name); }
  names() { return [...this.tools.keys()]; }
}

export const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

/**
 * Undos are retried with backoff: a failed undo is worse than a failed do.
 * `fn` receives the attempt number (0-based) so callers can log retries.
 */
export async function withRetries<T>(fn: (attempt: number) => Promise<T>, attempts = 3, baseMs = 50): Promise<T> {
  let last: unknown;
  for (let i = 0; i < attempts; i++) {
    try { return await fn(i); } catch (e) {
      last = e;
      if (i < attempts - 1) await sleep(baseMs * 2 ** i);
    }
  }
  throw last;
}

/** Race `fn` against a timer; on timeout the signal is aborted and the promise rejects. */
export async function withTimeout<T>(fn: (signal?: AbortSignal) => T | Promise<T>, ms: number): Promise<T> {
  if (!ms) return fn(undefined);
  const ctrl = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      ctrl.abort(new Error(`timed out after ${ms} ms`));
      reject(new Error(`timed out after ${ms} ms`));
    }, ms);
  });
  try {
    return await Promise.race([Promise.resolve(fn(ctrl.signal)), timeout]);
  } finally {
    clearTimeout(timer);
  }
}
