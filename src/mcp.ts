/**
 * MCP integration (official TypeScript SDK), both directions.
 *
 * 1. serve(registry)  - expose compensable tools as an MCP server so ANY MCP
 *    client (Claude Desktop, Cursor, IDE agents) gets checkpoint/rollback
 *    without changing the agent. Adds saga_checkpoint / saga_preview_rollback /
 *    saga_rollback / saga_status / saga_commit control tools. Each MCP session
 *    gets its own saga.
 *
 * 2. importDownstream(client, registry, undoMap) - wrap an existing MCP server
 *    (GitHub, Jira, a DB...) with declarative undo rules:
 *
 *      { create_issue: { undo: "close_issue", args: { number: "$result.number" } },
 *        delete_repo:  { irreversible: true } }
 *
 *    readOnlyHint tools become read-only. Mutating tools with no rule become
 *    IRREVERSIBLE, which the default policy routes to approval. Unknown == dangerous.
 */
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import type { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { z } from "zod";
import { Journal, type JournalRecord } from "./journal.js";
import { AgentMemory } from "./memory.js";
import { PolicyEngine } from "./policy.js";
import { PolicyDenied, Saga, type SagaOptions, StepFailed } from "./saga.js";
import { mcpAnnotations, type Reversibility, type ToolRegistry } from "./tools.js";

const asText = (value: unknown, isError = false) => ({
  content: [{ type: "text" as const, text: JSON.stringify(value, null, 2) ?? "null" }],
  ...(isError ? { isError: true } : {}),
});

export interface ServeOptions {
  policy?: PolicyEngine;
  /** Memory for each new session's saga (default: a fresh AgentMemory per session). */
  memory?: () => AgentMemory;
  journal?: Journal;
  onEvent?: (record: JournalRecord) => void;
  /** Extra options for every saga (deadLetters, rollbackApprover, lessons...). */
  sagaOptions?: Omit<SagaOptions, "memory" | "policy" | "journal" | "onEvent">;
  /** Pass your own to end sessions when their transport closes. */
  sessions?: SagaSessions;
  name?: string; version?: string;
}

/**
 * One saga per MCP session, so concurrent clients never share undo state:
 * rolling back client A can't undo client B's work.
 */
export class SagaSessions {
  private sagas = new Map<string, Saga>();
  constructor(private make: (sessionId: string) => Saga) {}

  /** The open saga for `sessionId` (stdio / in-memory transports have none: "default"). */
  current(sessionId = "default"): Saga {
    let s = this.sagas.get(sessionId);
    if (!s || s.isEnded) { s = this.make(sessionId); this.sagas.set(sessionId, s); }
    return s;
  }

  peek(sessionId = "default"): Saga | undefined { return this.sagas.get(sessionId); }

  /** Commit (or roll back, then end) and forget the session's saga. Call when a transport closes. */
  async close(sessionId = "default", mode: "commit" | "rollback" = "commit") {
    const s = this.sagas.get(sessionId);
    this.sagas.delete(sessionId);
    if (!s || s.isEnded) return undefined;
    const report = mode === "rollback" ? await s.rollback(0, "session closed") : undefined;
    await s.end(mode === "commit");
    return report;
  }

  get size() { return this.sagas.size; }
}

type Extra = { sessionId?: string };

export function serve(registry: ToolRegistry, opts: ServeOptions = {}): McpServer {
  const server = new McpServer(
    { name: opts.name ?? "agent-mulligan", version: opts.version ?? "0.2.0" },
    { instructions:
        "Every mutating tool here is checkpointed. Call saga_checkpoint before a risky sequence; " +
        "if an outcome looks wrong, call saga_rollback to undo side effects." },
  );
  const journal = opts.journal ?? new Journal();
  const policy = opts.policy ?? new PolicyEngine();
  const sessions = opts.sessions ?? new SagaSessions(() => new Saga(registry, {
    ...opts.sagaOptions, memory: opts.memory?.() ?? new AgentMemory(), policy, journal, onEvent: opts.onEvent,
  }));
  const current = (extra?: Extra) => sessions.current(extra?.sessionId);

  for (const name of registry.names()) {
    const spec = registry.get(name);
    server.registerTool(
      spec.name,
      { description: spec.description, inputSchema: spec.input.shape, annotations: mcpAnnotations(spec) },
      async (args: Record<string, unknown>, extra: Extra) => {
        try {
          return asText(await current(extra).step(spec.name, args));
        } catch (e) {
          if (e instanceof PolicyDenied) return asText({ error: "policy_denied", reason: e.verdict.reason }, true);
          if (e instanceof StepFailed) return asText({ error: "tool_failed", reason: e.message }, true);
          throw e;
        }
      },
    );
  }

  server.registerTool("saga_checkpoint",
    { description: "Mark a point you may want to roll back to.", inputSchema: { label: z.string() } },
    async ({ label }, extra) => asText({ checkpoint: label, atStep: current(extra).checkpoint(label) }));

  server.registerTool("saga_preview_rollback",
    { description: "Show what saga_rollback would undo, without undoing anything.",
      inputSchema: { to_checkpoint: z.string().optional() }, annotations: { readOnlyHint: true } },
    async ({ to_checkpoint }, extra) => asText(current(extra).previewRollback(to_checkpoint || 0)));

  server.registerTool("saga_rollback",
    { description: "Undo side effects (and agent memory) back to a checkpoint, or to the start.",
      inputSchema: { to_checkpoint: z.string().optional(), reason: z.string().optional() } },
    async ({ to_checkpoint, reason }, extra) => asText(await current(extra).rollback(to_checkpoint || 0, reason ?? "")));

  server.registerTool("saga_status",
    { description: "List steps that are currently undoable, plus lessons learned.",
      annotations: { readOnlyHint: true } },
    async (extra) => {
      const s = current(extra);
      return asText({ saga: s.id, steps: s.completed.map((c) => c.spec.name), lessons: s.memory.lessons.map((l) => l.lesson) });
    });

  server.registerTool("saga_commit",
    { description: "Accept the current work and start a fresh saga for what follows." },
    async (extra) => {
      const s = current(extra);
      const steps = s.completed.length;
      await sessions.close(extra?.sessionId, "commit");
      return asText({ committed: s.id, steps });
    });

  return server;
}

// ---------------------------------------------------------------------------

export interface UndoRule { undo?: string; args?: Record<string, unknown>; irreversible?: boolean }

/** "$result.a.b" / "$args.x" -> value; anything else passes through unchanged. */
export function resolveTemplate(tpl: unknown, result: unknown, args: Record<string, unknown>): unknown {
  if (typeof tpl !== "string" || !tpl.startsWith("$")) return tpl;
  const [root, ...path] = tpl.slice(1).split(".");
  let cur: any = root === "result" ? result : root === "args" ? args : undefined;
  if (cur === undefined) throw new Error(`bad template '${tpl}'`);
  for (const p of path) cur = cur?.[Array.isArray(cur) ? Number(p) : p];
  return cur;
}

export function payload(res: any): unknown {
  const text = (res.content ?? []).map((c: any) => c.text ?? "").join("");
  if (res.isError) throw new Error(text || "MCP tool error");
  if (res.structuredContent !== undefined) return res.structuredContent;
  try { return JSON.parse(text); } catch { return text; }
}

export async function importDownstream(
  client: Client, registry: ToolRegistry, undoMap: Record<string, UndoRule>, prefix = "",
): Promise<string[]> {
  const { tools } = await client.listTools();
  const imported: string[] = [];
  for (const t of tools) {
    const rule = undoMap[t.name] ?? {};
    const readOnly = t.annotations?.readOnlyHint === true;
    const reversibility: Reversibility = readOnly
      ? "read_only"
      : rule.undo && !rule.irreversible ? "reversible" : "irreversible";

    registry.register({
      name: prefix + t.name,
      description: t.description ?? "",
      input: z.looseObject({}), // downstream server validates against its own JSON schema
      reversibility,
      idempotent: t.annotations?.idempotentHint === true,
      tags: new Set(),
      timeoutMs: 0,
      // The idempotency key travels in _meta; the downstream server decides whether to honour it.
      run: async (args, ctx) => payload(await client.callTool(
        { name: t.name, arguments: args, _meta: { idempotencyKey: ctx.idempotencyKey } },
        undefined, { signal: ctx.signal })),
      compensate: reversibility === "reversible"
        ? async (result, args, ctx) => {
            const undoArgs = Object.fromEntries(
              Object.entries(rule.args ?? {}).map(([k, v]) => [k, resolveTemplate(v, result, args)]));
            return payload(await client.callTool(
              { name: rule.undo!, arguments: undoArgs, _meta: { idempotencyKey: ctx.idempotencyKey } }));
          }
        : undefined,
    });
    imported.push(prefix + t.name);
  }
  return imported;
}
