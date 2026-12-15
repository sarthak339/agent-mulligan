# agent-mulligan v0.1 → v0.2: design notes

v0.2 came out of a design review of v0.1 (13 findings) and a 14-step checklist for
running the library in production. These notes record which findings changed the
engine, which production steps the library now covers, and the Prisma (PostgreSQL)
persistence layer added for the steps that need a database. Numbers refer to the
original review and checklist; only the items that led to code are listed.

## 1. Engine changes (findings fixed in v0.2)

| # | Finding | Change in `src/` |
|---|---------|------------------|
| 1 | Rollback planning and execution were one method | `Saga.previewRollback(to)` returns `{ target, plan, blockedByPivot }`; `rollback(to, reason, { approver })` can be refused (`report.aborted`) |
| 2 | Journal must outlive the saga | `JournalStore` interface (`MemoryJournalStore`, `FileJournalStore`, `PrismaJournalStore`); the journal API becomes async |
| 3 | Tools got no context | `run(args, ctx)` and `compensate(result, args, ctx)` receive `{ idempotencyKey, signal, sagaId }`; the undo key is `<key>:undo` |
| 6 | No transition hook | `onEvent(record)` fires on every journal write |
| 7 | Crash between `run()` and DONE | the idempotency key is written in INTENT; `recover()` accepts reconcilers for in-doubt steps |
| 8 | `run()` had no timeout | `timeoutMs` per tool, enforced with `AbortSignal` (`withTimeout`) |
| 9 | Compensation retries were invisible | `compensate_retry` events; `compensationAttempts` option |
| 10 | Undo had no INTENT | `compensate_start` carries the undo idempotency key |
| 11 | Policy deny skipped the rollback | already correct in code; covered by a test |
| 12 | No "out of attempts" state | runner emits `exhausted` (and `escalate`, `plan`, `verify`, `success`, `failure`) |

The runner also gains `gate(phase)` (step-through UIs) and `sagaOptions`.

## 2. Production steps implemented here

| Step | What |
|------|------|
| 3 | Compound checkpoint: the memory snapshot is persisted with each `step_intent` in one write or one transaction. `recover()` returns the pre-saga memory so it can be restored (digest checked) |
| 4 | Policies may be async (OPA/Cedar). `withApprovalTimeout()` turns a slow approver into a deny. `PrismaApprovalQueue` is a DB-backed approval queue |
| 5 | `PrismaJournalStore`: append-only table; migration triggers refuse UPDATE, DELETE and TRUNCATE |
| 7 | `DeadLetterStore`: every stuck undo or unreconciled in-doubt step gets a row, an owner and an `onDeadLetter` hook (pager). `resolve()` writes a `resolved` journal event |
| 8 | `recover(journal, registry, { reconcilers, deadLetters, minAgeMs })` plus `startRecoveryWorker()` |
| 9 | Lessons are persisted per agent (`LessonStore`) and loaded into memory before planning. Every plan is journaled. `ClaudePlanner` gets a token budget and an `onPrompt` log hook |
| 10 | `serve()` keeps one saga per MCP session ID |

Not done here (infrastructure, outside the library): OpenTelemetry wiring (11),
property, contract and chaos suites against vendor sandboxes (12), Docker and
canary deploys (13), staged rollout (14). The `onEvent` hook is the integration
point for step 11.

## 3. Database models (Prisma, PostgreSQL)

`prisma/schema.prisma`:

| Model / table | Purpose | Key fields |
|---------------|---------|-----------|
| `SagaJournal` / `saga_journal` | Append-only write-ahead log (step 5) | `id BigInt @id autoincrement`, `sagaId`, `ts`, `event`, `step?`, `tool?`, `args Json?`, `result Json?`, `idempotencyKey?`, `reversibility?`, `data Json?`; index `(sagaId, id)` |
| `SagaCheckpoint` / `saga_checkpoint` | Memory snapshot next to its journal position (step 3) | PK `(sagaId, step)`, `memory Json`, `digest`, `storeRefs Json`, `journalId BigInt?` |
| `AgentLesson` / `agent_lesson` | Lessons that survive rollbacks, per agent (step 9) | `id`, `agentId`, `sagaId?`, `lesson`, `data Json?`, `createdAt`; index `agentId` |
| `DeadLetter` / `dead_letter` | Stuck undos and unreconciled in-doubt steps, with an owner (steps 7, 8) | `id`, `sagaId`, `step?`, `tool`, `kind` (`stuck_undo`, `in_doubt`), `error`, `owner?`, `status` (`open`, `resolved`), `resolution?`, `resolvedBy?`, `resolvedAt?` |
| `ApprovalRequest` / `approval_request` | Asynchronous human approvals that time out to deny (step 4) | `id`, `sagaId?`, `tool`, `args Json`, `reason`, `status` (`pending`, `approved`, `denied`, `expired`), `decidedBy?`, `expiresAt`, `decidedAt?` |

The migration SQL also adds what Prisma cannot express: a partial index for open
sagas, and `REVOKE UPDATE, DELETE` on `saga_journal` for the app role.

## 4. Order of work

1. Engine: tools (ctx, timeout, retries), memory (export and restore), policy (async), journal (stores, async)
2. Saga: preview, approver, events, idempotency, dead letters, lessons; `recover()` with reconcilers and memory restore
3. Runner: events, gate, persisted lessons, journaled plans, exhausted; ClaudePlanner budget
4. MCP: per-session sagas
5. Prisma schema, migration, `agent-mulligan/prisma` stores
6. Update tests, examples and README

## 5. Breaking changes

* `Journal` methods are async: `await journal.records()`, `await journal.openSagas()`,
  `await journal.owedCompensations(id)` (now returns `{ owed, inDoubt }`).
* `new Journal(path)` still works (it uses `FileJournalStore`); `new Journal(store)` is new.
* `owedCompensations` returned a tuple and now returns an object.
