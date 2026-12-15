/**
 * Write-ahead journal over a pluggable, append-only store.
 *
 * INTENT is written before the side effect, DONE after. After a crash,
 * `recover()` runs the compensations that are still owed. A step with INTENT
 * but no DONE is "in doubt" (did it happen?) and is reconciled or dead-lettered,
 * never guessed.
 *
 * Each `step_intent` can carry a compound checkpoint (the memory snapshot taken
 * just before the step). Stores write the two atomically, so after a crash the
 * agent's memory can be restored to the same point as the world.
 */
import { appendFileSync, closeSync, existsSync, fsyncSync, mkdirSync, openSync, readFileSync, writeSync } from "node:fs";
import { dirname } from "node:path";
import type { MemoryState } from "./memory.js";

export interface JournalRecord {
  ts: number; saga: string; event: string; step?: number; tool?: string;
  args?: Record<string, unknown>; result?: unknown; idempotencyKey?: string; reversibility?: string;
  [k: string]: unknown;
}

/** A memory snapshot stored next to its journal position (the step it precedes). */
export interface MemoryCheckpoint {
  saga: string;
  step: number;
  memory: MemoryState;
  /** Pointers to external snapshots taken at the same moment (DB branch id, git sha...). */
  storeRefs?: Record<string, unknown>;
}

/** Where journal records live. Records are never edited or deleted. */
export interface JournalStore {
  /** Append `record`; if `checkpoint` is given, persist both or neither. */
  append(record: JournalRecord, checkpoint?: MemoryCheckpoint): Promise<void>;
  /** Records in write order, optionally for one saga. */
  list(saga?: string): Promise<JournalRecord[]>;
  /** Checkpoints of one saga, ordered by step. */
  checkpoints(saga: string): Promise<MemoryCheckpoint[]>;
  /** Optional fast path; the journal falls back to scanning `list()`. */
  openSagas?(): Promise<Array<{ saga: string; startedAt: number }>>;
}

const jsonClone = <T>(v: T): T => (v === undefined ? v : JSON.parse(JSON.stringify(v)));

export class MemoryJournalStore implements JournalStore {
  private rows: JournalRecord[] = [];
  private cps = new Map<string, MemoryCheckpoint[]>();

  async append(record: JournalRecord, checkpoint?: MemoryCheckpoint) {
    this.rows.push(jsonClone(record));
    if (checkpoint) {
      const list = this.cps.get(checkpoint.saga) ?? [];
      list.push(jsonClone(checkpoint));
      this.cps.set(checkpoint.saga, list);
    }
  }
  async list(saga?: string) {
    return jsonClone(saga ? this.rows.filter((r) => r.saga === saga) : this.rows);
  }
  async checkpoints(saga: string) {
    return jsonClone([...(this.cps.get(saga) ?? [])].sort((a, b) => a.step - b.step));
  }
}

/** JSONL file, fsync'd per record. The checkpoint rides in the same line, so the write is atomic. */
export class FileJournalStore implements JournalStore {
  constructor(readonly path: string) {
    mkdirSync(dirname(path), { recursive: true });
    if (!existsSync(path)) appendFileSync(path, "");
  }

  async append(record: JournalRecord, checkpoint?: MemoryCheckpoint) {
    const line = JSON.stringify(checkpoint ? { ...record, _checkpoint: checkpoint } : record) + "\n";
    const fd = openSync(this.path, "a");
    try { writeSync(fd, line); fsyncSync(fd); } finally { closeSync(fd); }
  }

  private lines(): Array<JournalRecord & { _checkpoint?: MemoryCheckpoint }> {
    return readFileSync(this.path, "utf8").split("\n").filter(Boolean).map((l) => JSON.parse(l));
  }

  async list(saga?: string) {
    return this.lines()
      .filter((r) => !saga || r.saga === saga)
      .map(({ _checkpoint, ...r }) => r as JournalRecord);
  }

  async checkpoints(saga: string) {
    return this.lines()
      .filter((r) => r.saga === saga && r._checkpoint)
      .map((r) => r._checkpoint!)
      .sort((a, b) => a.step - b.step);
  }
}

export interface OwedCompensations {
  /** Done, reversible, not yet undone: newest first. */
  owed: JournalRecord[];
  /** INTENT written, no DONE and no failure: did it happen? */
  inDoubt: JournalRecord[];
}

/** Events that close a step: nothing more is owed for it. */
const SETTLING = new Set(["compensate_done", "step_failed", "resolved"]);

export class Journal {
  readonly store: JournalStore;

  /** `new Journal()` keeps records in memory; `new Journal("x.jsonl")` uses a file; or pass any store. */
  constructor(store?: JournalStore | string) {
    this.store = typeof store === "string" ? new FileJournalStore(store) : store ?? new MemoryJournalStore();
  }

  async write(saga: string, event: string, data: Record<string, unknown> = {},
              checkpoint?: MemoryCheckpoint): Promise<JournalRecord> {
    const rec: JournalRecord = { ts: Date.now(), saga, event, ...data };
    await this.store.append(rec, checkpoint);
    return rec;
  }

  records(saga?: string): Promise<JournalRecord[]> { return this.store.list(saga); }

  checkpoints(saga: string): Promise<MemoryCheckpoint[]> { return this.store.checkpoints(saga); }

  /** Sagas with a start and no end, with when they started. */
  async openSagaInfo(): Promise<Array<{ saga: string; startedAt: number }>> {
    if (this.store.openSagas) return this.store.openSagas();
    const started: Array<{ saga: string; startedAt: number }> = [];
    const ended = new Set<string>();
    for (const r of await this.records()) {
      if (r.event === "saga_start") started.push({ saga: r.saga, startedAt: r.ts });
      else if (r.event === "saga_end") ended.add(r.saga);
    }
    return started.filter((s) => !ended.has(s.saga));
  }

  async openSagas(): Promise<string[]> {
    return (await this.openSagaInfo()).map((s) => s.saga);
  }

  async owedCompensations(saga: string): Promise<OwedCompensations> {
    const intents = new Map<number, JournalRecord>();
    const done = new Map<number, JournalRecord>();
    const settled = new Set<number>();
    for (const r of await this.records(saga)) {
      if (r.step === undefined) continue;
      if (r.event === "step_intent") intents.set(r.step, r);
      else if (r.event === "step_done") done.set(r.step, r);
      else if (SETTLING.has(r.event)) settled.add(r.step);
    }
    const owed = [...done.entries()]
      .filter(([i, r]) => !settled.has(i) && r.reversibility === "reversible")
      .sort(([a], [b]) => b - a).map(([, r]) => r);
    const inDoubt = [...intents.entries()]
      .filter(([i]) => !done.has(i) && !settled.has(i))
      .sort(([a], [b]) => a - b).map(([, r]) => r);
    return { owed, inDoubt };
  }
}
