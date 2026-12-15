# Mulligan: do-overs for AI agents

[![CI](https://github.com/sarthak339/agent-mulligan/actions/workflows/ci.yml/badge.svg)](https://github.com/sarthak339/agent-mulligan/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

*A mulligan is a free second try: the bad shot doesn't count, you take it again.*

**`agent-mulligan` is checkpoint & rollback middleware for AI agents, for Node.js + the official MCP TypeScript SDK.**
It applies the saga pattern to agent tool calls. Every side-effecting tool call registers its undo. Every step snapshots the agent's
memory. When an outcome fails verification, side effects are compensated in reverse
order, memory is reverted, and the agent replans with a *lesson* about what went wrong.

```
Plan -> Dry-run / Policy -> Act (checkpoint) -> Verify
  ^                                               |
  +-- Replan <- Revert memory <- Rollback  <------+  on failure
```

## Quick start

```bash
npm install
npm run demo:travel    # 2 failed attempts rolled back, 3rd succeeds, no orphaned bookings
npm run demo:coding    # failing tests -> files restored; prod volume delete blocked
npm run demo:recovery  # crash mid-saga -> owed undos run, in-doubt step reconciled, memory restored
npm test               # 33 tests, incl. in-memory MCP and a real stdio MCP subprocess
npm run test:db        # + 7 Postgres integration tests (Docker; see "Postgres" below)
npm run build          # prisma generate + emits dist/ (ESM + .d.ts)
```

## Define a compensable tool

```ts
import { z } from "zod";
import { ToolRegistry, Saga } from "agent-mulligan";

const reg = new ToolRegistry();

reg.define({
  name: "book_hotel",
  input: z.object({ name: z.string() }),          // types + validation + MCP schema
  timeoutMs: 10_000,                              // a hung API fails the step; ctx.signal is aborted
  run: async ({ name }, ctx) =>                   // -> { bookingId: string }
    api.reserve(name, { idempotencyKey: ctx.idempotencyKey, signal: ctx.signal }),
  compensate: async (result, _args, ctx) =>       // `result` is typed from run()
    api.cancel(result.bookingId, { idempotencyKey: ctx.idempotencyKey }), // key ends in ":undo"
  dryRun: ({ name }) => ({ cost: priceOf(name) }),            // feeds budget policies
});

reg.define({
  name: "send_email",
  input: z.object({ to: z.string() }),
  reversibility: "irreversible",                  // no compensate allowed; policy gates it
  run: ({ to }) => mailer.send(to),
});

await new Saga(reg).transaction(async (saga) => { // throws -> everything rolled back
  await saga.step("book_hotel", { name: "Sea View" });
  saga.checkpoint("hotel booked");
  // ...
  await saga.rollback("hotel booked", "too far from venue");
});
```

TypeScript makes the core rule a compile error: a `reversible` tool (the default)
without `compensate` does not typecheck, and is also rejected at runtime.

## Wrap any MCP agent

```ts
import { serve, importDownstream } from "agent-mulligan/mcp";
```

* **`serve(registry, { policy })`** returns an `McpServer` exposing your tools plus
  `saga_checkpoint`, `saga_rollback`, `saga_status`, `saga_commit`. Connect it to any
  transport (stdio, Streamable HTTP). See `examples/mcp-server.ts`:

  ```json
  { "mcpServers": { "agent-mulligan": {
      "command": "npx", "args": ["tsx", "/abs/path/agent-mulligan/examples/mcp-server.ts"] } } }
  ```

* **`importDownstream(client, registry, undoMap)`** wraps an existing MCP server:

  ```ts
  await importDownstream(githubClient, reg, {
    create_issue: { undo: "close_issue", args: { number: "$result.number" } },
  });
  ```
  `readOnlyHint` tools become read-only; mutating tools without a rule become
  **irreversible** and need approval. Unknown means dangerous.

## v0.2: review fixes

```ts
const preview = saga.previewRollback("before-payment");          // what would be undone
const report = await saga.rollback("before-payment", reason, {
  approver: (p) => approvals.ask(`Undo ${p.plan.length} steps?`, p), // false -> report.aborted
});

new Saga(reg, {
  onEvent: (e) => telemetry.record(e),      // every journal write (OpenTelemetry, audit UI)
  compensationAttempts: 5,                  // retries show up as compensate_retry events
  deadLetters, owner: () => oncall(),       // stuck undos get a row and an owner...
  onDeadLetter: (dl) => pager.alert(dl),    // ...and page someone
  lessons, agentId: "travel-agent",         // lessons outlive the process
});

// After a crash (or every minute, for sagas older than minAgeMs):
const summary = await recover(journal, reg, {
  reconcilers: { refund_charge: (rec) => payments.lookup(rec.idempotencyKey) }, // in-doubt steps
  deadLetters, minAgeMs: 5 * 60_000,
});
const memory = AgentMemory.fromState(summary[sagaId].memory!); // digest-checked restore
await resolveDeadLetter(deadLetters, journal, id, "alice", "refunded by hand"); // writes "resolved"
```

The runner emits `plan`, `verify`, `success`, `failure`, `escalate` and `exhausted`,
accepts `gate(phase)` to step through a run, and journals every plan. See `PLAN.md`
for the design review behind v0.2 and how each finding maps to code.

**Breaking:** the journal is async (`await journal.records()`, `await journal.openSagas()`),
`owedCompensations()` returns `{ owed, inDoubt }`, and `saga.end()` returns a promise.

## Postgres (Prisma)

`prisma/schema.prisma` defines `saga_journal`, `saga_checkpoint`, `agent_lesson`,
`dead_letter` and `approval_request`. The migration makes the journal append-only
(a trigger refuses UPDATE, DELETE and TRUNCATE) and adds a partial index for open sagas.

Local Postgres via Docker (`docker-compose.yml`, host port 5433):

```bash
cp .env.example .env                    # DATABASE_URL for the compose database
npm run test:db                         # docker compose up --wait + migrate deploy + tests/prisma.test.ts
npx tsx examples/prisma-runner.ts       # run twice: the 2nd run starts with the 1st run's lessons
npm run db:down                         # stop (docker compose down -v also drops the data)
```

`npm run db:up` / `npm run prisma:migrate` / `npm run db:reset` do the steps one at a time.
`tests/prisma.test.ts` is skipped when `DATABASE_URL` is unset, so `npm test` needs no database.

```ts
import { createPrismaClient, PrismaJournalStore, PrismaLessonStore,
         PrismaDeadLetterStore, PrismaApprovalQueue } from "agent-mulligan/prisma";

const db = createPrismaClient();                         // pg driver adapter, DATABASE_URL
const journal = new Journal(new PrismaJournalStore(db)); // INTENT + memory checkpoint in one write
const approvals = new PrismaApprovalQueue(db, { timeoutMs: 15 * 60_000, notify: postToSlack });
const policy = new PolicyEngine(approvals.approver()).add("irreversible", irreversibleNeedsApproval);
// elsewhere, when a human clicks: await approvals.decide(id, true, "alice")
```

`@prisma/client`, `@prisma/adapter-pg` and `pg` are optional peer dependencies: only
`agent-mulligan/prisma` needs them.

## LLM planner

`ClaudePlanner` asks Claude for a JSON plan, with every past lesson in the prompt.
Install `@anthropic-ai/sdk` (optional peer dependency) and run `ant auth login`
(or set `ANTHROPIC_API_KEY`). Options: `tokenBudget` caps total tokens across
attempts, `onPrompt` logs each prompt and reply. Refusals fall back server-side
(`fallbacks: "default"`).

## Design rules

| Rule | Why |
|---|---|
| Reversible tools must ship an undo (compile time + runtime) | No silent gaps |
| Args are validated with zod before any side effect | Bad LLM output never reaches the API |
| Undo data comes from the do-time `result` | You can't undo what you didn't record |
| Write-ahead journal: INTENT before, DONE after (memory, JSONL or Postgres) | `recover()` finishes owed undos after a crash; INTENT-without-DONE is reconciled or dead-lettered |
| Every call carries an idempotency key (`<saga>:<step>`, undo: `:undo`) | Retries and recovery never act twice |
| Memory snapshot stored with each INTENT | After a crash, memory goes back with the world |
| Irreversible step = saga **pivot**; rollback never crosses it | Honest about what can't be undone |
| Undos retry with backoff; failures are dead-lettered and escalate | A failed undo is worse than a failed do |
| Revert memory, **keep lessons** | Otherwise the replanner repeats the mistake |
| Most restrictive policy verdict wins; default approver says no | Unattended agents never approve themselves |

## Layout

```
src/
  tools.ts    ToolRegistry.define(), reversibility, MCP annotations, retries, timeouts
  memory.ts   working + episodic memory, hash-checked snapshots, lessons
  policy.ts   PolicyEngine (async policies), budgetLimit, denyTags, withApprovalTimeout
  journal.ts  Journal over a JournalStore (memory / file), owed / in-doubt analysis
  stores.ts   LessonStore, DeadLetterStore (in-memory), resolveDeadLetter()
  saga.ts     Saga (step / preview / rollback / transaction), recover(), startRecoveryWorker()
  loop.ts     SagaRunner closed loop, ClaudePlanner
  mcp.ts      serve() with per-session sagas, importDownstream()   ("agent-mulligan/mcp")
  prisma.ts   Postgres stores and approval queue                  ("agent-mulligan/prisma")
prisma/       schema.prisma, migrations/
examples/     travel.ts, coding-agent.ts, recovery.ts, prisma-runner.ts, mcp-server.ts
tests/        saga.test.ts (12), v02.test.ts (16), mcp.test.ts (5), prisma.test.ts (7, needs Postgres)
docker-compose.yml  local Postgres for the Prisma tests
.github/workflows/ci.yml  typecheck, all 40 tests against a Postgres service, build, demos (Node 20 + 22)
```

## Limits

* Compensation is *semantic*: a refund leaves a charge + refund on the ledger.
* One saga per MCP session, but sagas don't lock shared resources: concurrent agents
  touching the same record still need locking or version checks.
* Run `recover()` only on sagas no live process owns (use `minAgeMs`).
* Truly irreversible actions are made explicit and gated, not made undoable.

## License

[Apache-2.0](LICENSE)
