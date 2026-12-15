/**
 * The travel demo on Postgres: durable journal + checkpoints, lessons per agent,
 * dead letters, and a DB-backed approval queue.
 *
 *   export DATABASE_URL=postgresql://user:pass@localhost:5432/mulligan
 *   npm run prisma:migrate
 *   npx tsx examples/prisma-runner.ts
 *
 * Run it twice: the second run starts with the first run's lessons and
 * succeeds on its first attempt.
 */
import { AgentMemory, Journal, PolicyEngine, SagaRunner, budgetLimit, irreversibleNeedsApproval,
         recover, type Planner } from "../src/index.js";
import { PrismaApprovalQueue, PrismaDeadLetterStore, PrismaJournalStore, PrismaLessonStore,
         createPrismaClient } from "../src/prisma.js";
import { HOTELS, reg } from "./travel-tools.js";

const db = createPrismaClient();
const journal = new Journal(new PrismaJournalStore(db));
const deadLetters = new PrismaDeadLetterStore(db);
const approvals = new PrismaApprovalQueue(db, {
  timeoutMs: 30_000,
  notify: (req) => console.log(`approval needed (${req.id}): ${req.reason}; auto-approving for the demo`),
});

// Boot: settle anything a previous crash left open.
console.log("recovered:", await recover(journal, reg, { deadLetters, minAgeMs: 60_000 }));

// A human would answer from Slack or an admin page; the demo answers itself.
const policy = new PolicyEngine(async (call, verdict) => {
  const req = await approvals.create(call, verdict);
  await approvals.decide(req.id, true, "demo-operator");
  return approvals.waitFor(req.id);
}).add("budget", budgetLimit(400)).add("irreversible", irreversibleNeedsApproval);

const planner: Planner = {
  async plan(_goal, memory) {
    const bad = memory.lessons.map((l) => l.lesson).join(" ");
    const hotel = Object.keys(HOTELS).find((h) => !bad.includes(h))!;
    return [
      { tool: "book_flight", args: { to: "Goa" }, saveAs: "flight" },
      { tool: "book_hotel", args: { name: hotel }, saveAs: "hotel",
        verify: (r) => [r.kmFromVenue <= 5, `hotel is ${r.kmFromVenue} km from venue`] },
      { tool: "send_confirmation", args: { to: "traveller@example.com" } },
    ];
  },
};

const res = await new SagaRunner(reg, planner, {
  policy, journal, maxAttempts: 4,
  lessons: new PrismaLessonStore(db), agentId: "travel-agent",
  sagaOptions: { deadLetters, owner: "oncall@example.com" },
}).run("Trip to Goa, hotel within 5 km of venue, budget 400", new AgentMemory());

console.log(`ok: ${res.ok} | attempts: ${res.attempts} | open dead letters: ${(await deadLetters.list({ status: "open" })).length}`);
await db.$disconnect();
