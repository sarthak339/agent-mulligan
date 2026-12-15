/**
 * Agent memory with snapshots.
 *
 *   working  - scratchpad / plan / variables      (reverted on rollback)
 *   episodic - ordered log of what happened        (reverted on rollback)
 *   lessons  - what failed and why                 (NEVER reverted)
 *
 * "Revert the state, keep the lesson": without lessons the replanner would
 * make the exact same mistake on the next attempt.
 */
import { createHash } from "node:crypto";

export type Json = Record<string, unknown>;

/** The persistable part of a snapshot: what a compound checkpoint stores. */
export interface MemoryState { working: Json; episodic: Json[]; digest: string }

interface Snapshot extends MemoryState { id: number }

export function stableStringify(v: unknown): string {
  if (v === null || typeof v !== "object") return JSON.stringify(v) ?? "null";
  if (Array.isArray(v)) return `[${v.map(stableStringify).join(",")}]`;
  const o = v as Record<string, unknown>;
  return `{${Object.keys(o).sort().map((k) => `${JSON.stringify(k)}:${stableStringify(o[k])}`).join(",")}}`;
}

export function digestOf(working: Json, episodic: Json[]): string {
  return createHash("sha256").update(stableStringify({ w: working, e: episodic })).digest("hex").slice(0, 16);
}

export class AgentMemory {
  working: Json;
  episodic: Json[] = [];
  readonly lessons: Json[] = [];
  private snapshots = new Map<number, Snapshot>();
  private counter = 0;

  constructor(working: Json = {}) { this.working = working; }

  /** Rebuild memory from a persisted checkpoint (e.g. after a crash). Throws if the digest does not match. */
  static fromState(state: MemoryState, lessons: Json[] = []): AgentMemory {
    const m = new AgentMemory();
    m.restore(state);
    m.lessons.push(...lessons);
    return m;
  }

  remember(kind: string, data: Json = {}) { this.episodic.push({ t: Date.now(), kind, ...data }); }

  /** Append-only, survives every rollback. */
  learn(lesson: string, data: Json = {}) { this.lessons.push({ t: Date.now(), lesson, ...data }); }

  /** Add lessons loaded from a store, skipping ones already present (same text and saga). */
  addLessons(lessons: Json[]) {
    const key = (l: Json) => `${String(l.lesson)}\u0000${String(l.sagaId ?? "")}`;
    const seen = new Set(this.lessons.map(key));
    for (const l of lessons) {
      if (seen.has(key(l))) continue;
      seen.add(key(l));
      this.lessons.push(l);
    }
  }

  digest(): string { return digestOf(this.working, this.episodic); }

  snapshot(): number {
    const id = ++this.counter;
    this.snapshots.set(id, {
      id, working: structuredClone(this.working),
      episodic: structuredClone(this.episodic), digest: this.digest(),
    });
    return id;
  }

  /** The persistable copy of snapshot `id`. */
  exportSnapshot(id: number): MemoryState {
    const s = this.snapshots.get(id);
    if (!s) throw new Error(`no memory snapshot ${id}`);
    return { working: structuredClone(s.working), episodic: structuredClone(s.episodic), digest: s.digest };
  }

  revert(id: number) {
    const s = this.snapshots.get(id);
    if (!s) throw new Error(`no memory snapshot ${id}`);
    this.restore(s);
    for (const k of this.snapshots.keys()) if (k > id) this.snapshots.delete(k);
  }

  /** Overwrite working and episodic memory with `state`; lessons are untouched. */
  restore(state: MemoryState) {
    this.working = structuredClone(state.working);
    this.episodic = structuredClone(state.episodic);
    if (this.digest() !== state.digest) throw new Error("memory revert produced a different state");
  }

  toJSON() { return { working: this.working, episodic: this.episodic, lessons: this.lessons }; }
}
