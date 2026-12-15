/**
 * PostgreSQL persistence via Prisma ("agent-mulligan/prisma").
 *
 *   PrismaJournalStore    - append-only journal; INTENT + memory checkpoint in one atomic write (steps 3, 5)
 *   PrismaLessonStore     - lessons per agent (step 9)
 *   PrismaDeadLetterStore - escalations with an owner (steps 7, 8)
 *   PrismaApprovalQueue   - asynchronous approvals that time out to deny (step 4)
 *
 * Schema: prisma/schema.prisma. Run `npm run prisma:generate` before building.
 */
import { PrismaPg } from "@prisma/adapter-pg";
import { Prisma, PrismaClient } from "./generated/prisma/client.js";
import type { JournalRecord, JournalStore, MemoryCheckpoint } from "./journal.js";
import type { Json } from "./memory.js";
import type { Approver, ProposedCall, Verdict } from "./policy.js";
import type { DeadLetter, DeadLetterInput, DeadLetterStatus, DeadLetterStore,
              LessonInput, LessonStore, StoredLesson } from "./stores.js";
import { sleep } from "./tools.js";

export { PrismaClient };

/** A PrismaClient on the pg driver adapter. Defaults to DATABASE_URL. */
export function createPrismaClient(connectionString = process.env.DATABASE_URL): PrismaClient {
  if (!connectionString) throw new Error("DATABASE_URL is not set");
  return new PrismaClient({ adapter: new PrismaPg({ connectionString }) });
}

/** JSON-safe value for a Json column: undefined stays unset, null becomes JSON null. */
function json(v: unknown): Prisma.InputJsonValue | typeof Prisma.JsonNull | undefined {
  if (v === undefined) return undefined;
  if (v === null) return Prisma.JsonNull;
  return JSON.parse(JSON.stringify(v)) as Prisma.InputJsonValue;
}

const opt = <T>(v: T | null): T | undefined => (v === null ? undefined : v);

// ---- journal -----------------------------------------------------------------

export class PrismaJournalStore implements JournalStore {
  constructor(private db: PrismaClient) {}

  async append(rec: JournalRecord, cp?: MemoryCheckpoint): Promise<void> {
    const { ts, saga, event, step, tool, args, result, idempotencyKey, reversibility, ...rest } = rec;
    const data: Prisma.SagaJournalCreateInput = {
      sagaId: saga, ts: new Date(ts), event,
      step: step ?? null, tool: tool ?? null,
      args: json(args), result: json(result),
      idempotencyKey: idempotencyKey ?? null, reversibility: reversibility ?? null,
      data: Object.keys(rest).length ? json(rest) : undefined,
    };
    if (cp) {
      // Nested create: the journal row and its checkpoint commit together or not at all.
      data.checkpoint = {
        create: {
          sagaId: cp.saga, step: cp.step, digest: cp.memory.digest,
          memory: json({ working: cp.memory.working, episodic: cp.memory.episodic })!,
          storeRefs: json(cp.storeRefs ?? {})!,
        },
      };
    }
    await this.db.sagaJournal.create({ data, select: { id: true } });
  }

  async list(saga?: string): Promise<JournalRecord[]> {
    const rows = await this.db.sagaJournal.findMany({
      where: saga ? { sagaId: saga } : undefined, orderBy: { id: "asc" },
    });
    return rows.map((r) => {
      const rec: JournalRecord = { ts: r.ts.getTime(), saga: r.sagaId, event: r.event };
      if (r.step !== null) rec.step = r.step;
      if (r.tool !== null) rec.tool = r.tool;
      if (r.args !== null) rec.args = r.args as Record<string, unknown>;
      if (r.result !== null) rec.result = r.result;
      if (r.idempotencyKey !== null) rec.idempotencyKey = r.idempotencyKey;
      if (r.reversibility !== null) rec.reversibility = r.reversibility;
      if (r.data && typeof r.data === "object" && !Array.isArray(r.data)) Object.assign(rec, r.data);
      return rec;
    });
  }

  async checkpoints(saga: string): Promise<MemoryCheckpoint[]> {
    const rows = await this.db.sagaCheckpoint.findMany({ where: { sagaId: saga }, orderBy: { step: "asc" } });
    return rows.map((r) => {
      const m = r.memory as { working: Json; episodic: Json[] };
      return {
        saga: r.sagaId, step: r.step,
        memory: { working: m.working, episodic: m.episodic, digest: r.digest },
        storeRefs: r.storeRefs as Record<string, unknown>,
      };
    });
  }

  /** Uses the partial index from the migration instead of scanning the journal. */
  async openSagas(): Promise<Array<{ saga: string; startedAt: number }>> {
    const rows = await this.db.$queryRaw<Array<{ saga_id: string; ts: Date }>>`
      SELECT s.saga_id, s.ts FROM saga_journal s
      WHERE s.event = 'saga_start'
        AND NOT EXISTS (SELECT 1 FROM saga_journal e WHERE e.saga_id = s.saga_id AND e.event = 'saga_end')
      ORDER BY s.id`;
    return rows.map((r) => ({ saga: r.saga_id, startedAt: new Date(r.ts).getTime() }));
  }
}

// ---- lessons -----------------------------------------------------------------

export class PrismaLessonStore implements LessonStore {
  constructor(private db: PrismaClient) {}

  async add(agentId: string, l: LessonInput): Promise<void> {
    await this.db.agentLesson.create({
      data: { agentId, sagaId: l.sagaId ?? null, lesson: l.lesson, data: json(l.data) },
    });
  }

  async list(agentId: string, limit?: number): Promise<StoredLesson[]> {
    const rows = await this.db.agentLesson.findMany({
      where: { agentId }, orderBy: { createdAt: limit ? "desc" : "asc" }, take: limit,
    });
    if (limit) rows.reverse();
    return rows.map((r) => ({
      agentId: r.agentId, sagaId: opt(r.sagaId), lesson: r.lesson,
      data: opt(r.data) as Json | undefined, createdAt: r.createdAt,
    }));
  }
}

// ---- dead letters ------------------------------------------------------------

type DeadLetterRow = Awaited<ReturnType<PrismaClient["deadLetter"]["create"]>>;

const toDeadLetter = (r: DeadLetterRow): DeadLetter => ({
  id: r.id, sagaId: r.sagaId, step: opt(r.step), tool: r.tool, kind: r.kind, error: r.error,
  owner: opt(r.owner), idempotencyKey: opt(r.idempotencyKey),
  args: opt(r.args) as Record<string, unknown> | undefined, result: opt(r.result),
  status: r.status, createdAt: r.createdAt,
  resolution: opt(r.resolution), resolvedBy: opt(r.resolvedBy), resolvedAt: opt(r.resolvedAt),
});

export class PrismaDeadLetterStore implements DeadLetterStore {
  constructor(private db: PrismaClient) {}

  async add(i: DeadLetterInput): Promise<DeadLetter> {
    return toDeadLetter(await this.db.deadLetter.create({
      data: {
        sagaId: i.sagaId, step: i.step ?? null, tool: i.tool, kind: i.kind, error: i.error,
        owner: i.owner ?? null, idempotencyKey: i.idempotencyKey ?? null,
        args: json(i.args), result: json(i.result),
      },
    }));
  }

  async list(filter: { status?: DeadLetterStatus; sagaId?: string } = {}): Promise<DeadLetter[]> {
    const rows = await this.db.deadLetter.findMany({
      where: { status: filter.status, sagaId: filter.sagaId }, orderBy: { createdAt: "asc" },
    });
    return rows.map(toDeadLetter);
  }

  async markResolved(id: string, by: string, resolution: string): Promise<DeadLetter> {
    const { count } = await this.db.deadLetter.updateMany({
      where: { id, status: "open" },
      data: { status: "resolved", resolvedBy: by, resolution, resolvedAt: new Date() },
    });
    if (!count) throw new Error(`dead letter '${id}' does not exist or is already resolved`);
    return toDeadLetter(await this.db.deadLetter.findUniqueOrThrow({ where: { id } }));
  }
}

// ---- approvals ---------------------------------------------------------------

export interface ApprovalQueueOptions {
  /** No decision within this long counts as "no". Default 15 minutes. */
  timeoutMs?: number;
  /** How often waitFor() checks the row. Default 2 s. */
  pollMs?: number;
  /** Called after a request is created: post it to Slack, email, a ticket... */
  notify?: (request: { id: string; tool: string; args: unknown; reason: string; expiresAt: Date }) => void | Promise<void>;
}

/**
 * Approvals as rows, so a human can answer from anywhere (a Slack button, an admin page)
 * and the agent never approves itself. Use `queue.approver()` as the PolicyEngine approver.
 */
export class PrismaApprovalQueue {
  constructor(private db: PrismaClient, private opts: ApprovalQueueOptions = {}) {}

  async create(call: ProposedCall, verdict: Verdict) {
    const row = await this.db.approvalRequest.create({
      data: {
        sagaId: call.sagaId ?? null, tool: call.tool.name, args: json(call.args) ?? {},
        reason: verdict.reason, policy: verdict.policy ?? null,
        expiresAt: new Date(Date.now() + (this.opts.timeoutMs ?? 15 * 60_000)),
      },
    });
    try { await this.opts.notify?.(row); } catch { /* the request still waits; it will time out to deny */ }
    return row;
  }

  /** Record a human's decision. Fails if the request already expired or was decided. */
  async decide(id: string, approved: boolean, by: string, note?: string) {
    const { count } = await this.db.approvalRequest.updateMany({
      where: { id, status: "pending", expiresAt: { gt: new Date() } },
      data: { status: approved ? "approved" : "denied", decidedBy: by, note: note ?? null, decidedAt: new Date() },
    });
    if (!count) throw new Error(`approval '${id}' is not pending (decided or expired)`);
  }

  /** Resolves true only on an explicit approval; expiry and denial both give false. */
  async waitFor(id: string, opts: { pollMs?: number; signal?: AbortSignal } = {}): Promise<boolean> {
    const pollMs = opts.pollMs ?? this.opts.pollMs ?? 2_000;
    for (;;) {
      const row = await this.db.approvalRequest.findUniqueOrThrow({ where: { id } });
      if (row.status !== "pending") return row.status === "approved";
      if (row.expiresAt.getTime() <= Date.now() || opts.signal?.aborted) {
        await this.db.approvalRequest.updateMany({ where: { id, status: "pending" }, data: { status: "expired" } });
        // A decision may have landed between the read and the update.
        const final = await this.db.approvalRequest.findUniqueOrThrow({ where: { id } });
        return final.status === "approved";
      }
      await sleep(Math.min(pollMs, Math.max(0, row.expiresAt.getTime() - Date.now())));
    }
  }

  listPending() {
    return this.db.approvalRequest.findMany({
      where: { status: "pending", expiresAt: { gt: new Date() } }, orderBy: { createdAt: "asc" },
    });
  }

  approver(): Approver {
    return async (call, verdict) => this.waitFor((await this.create(call, verdict)).id);
  }
}
