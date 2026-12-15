/**
 * Stores that outlive a saga, besides the journal:
 *
 *   LessonStore     - lessons per agent, fed to the planner on every run
 *   DeadLetterStore - stuck undos, unreconciled in-doubt steps and pivot-blocked rollbacks;
 *                     each one gets an owner
 *
 * In-memory versions live here; Postgres versions are in "agent-mulligan/prisma".
 */
import type { Journal } from "./journal.js";
import type { Json } from "./memory.js";

export interface LessonInput { lesson: string; sagaId?: string; data?: Json }
export interface StoredLesson extends LessonInput { agentId: string; createdAt: Date }

export interface LessonStore {
  add(agentId: string, lesson: LessonInput): Promise<void>;
  /** Oldest first; `limit` keeps the most recent N. */
  list(agentId: string, limit?: number): Promise<StoredLesson[]>;
}

export type DeadLetterKind = "stuck_undo" | "in_doubt" | "blocked_by_pivot";
export type DeadLetterStatus = "open" | "resolved";

export interface DeadLetterInput {
  sagaId: string; step?: number; tool: string; kind: DeadLetterKind; error: string; owner?: string;
  idempotencyKey?: string; args?: Record<string, unknown>; result?: unknown;
}
export interface DeadLetter extends DeadLetterInput {
  id: string; status: DeadLetterStatus; createdAt: Date;
  resolution?: string; resolvedBy?: string; resolvedAt?: Date;
}

export interface DeadLetterStore {
  add(input: DeadLetterInput): Promise<DeadLetter>;
  list(filter?: { status?: DeadLetterStatus; sagaId?: string }): Promise<DeadLetter[]>;
  /** Mark resolved. Use `resolveDeadLetter()` to also journal the resolution. */
  markResolved(id: string, by: string, resolution: string): Promise<DeadLetter>;
}

export class InMemoryLessonStore implements LessonStore {
  private rows: StoredLesson[] = [];
  async add(agentId: string, l: LessonInput) { this.rows.push({ ...l, agentId, createdAt: new Date() }); }
  async list(agentId: string, limit?: number) {
    const mine = this.rows.filter((r) => r.agentId === agentId);
    return limit ? mine.slice(-limit) : mine;
  }
}

export class InMemoryDeadLetterStore implements DeadLetterStore {
  private rows: DeadLetter[] = [];
  private n = 0;
  async add(input: DeadLetterInput) {
    const row: DeadLetter = { ...input, id: `dl-${++this.n}`, status: "open", createdAt: new Date() };
    this.rows.push(row);
    return { ...row };
  }
  async list(filter: { status?: DeadLetterStatus; sagaId?: string } = {}) {
    return this.rows
      .filter((r) => (!filter.status || r.status === filter.status) && (!filter.sagaId || r.sagaId === filter.sagaId))
      .map((r) => ({ ...r }));
  }
  async markResolved(id: string, by: string, resolution: string) {
    const row = this.rows.find((r) => r.id === id);
    if (!row) throw new Error(`no dead letter '${id}'`);
    Object.assign(row, { status: "resolved", resolvedBy: by, resolution, resolvedAt: new Date() });
    return { ...row };
  }
}

/**
 * The exit from "Escalated": the owner fixed it by hand. Marks the row resolved
 * and writes a `resolved` journal event, which settles the step for recovery.
 */
export async function resolveDeadLetter(store: DeadLetterStore, journal: Journal, id: string,
                                        by: string, resolution: string): Promise<DeadLetter> {
  const row = await store.markResolved(id, by, resolution);
  await journal.write(row.sagaId, "resolved", {
    step: row.step, tool: row.tool, deadLetterId: row.id, kind: row.kind, by, resolution,
  });
  return row;
}
