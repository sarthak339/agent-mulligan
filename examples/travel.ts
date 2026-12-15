/**
 * Demo: an agent books a trip. Two attempts fail and are rolled back cleanly.
 * Run: npm run demo:travel
 */
import { AgentMemory, PolicyEngine, SagaRunner, budgetLimit, irreversibleNeedsApproval,
         type Planner, type PlannedStep } from "../src/index.js";
import { HOTELS, WORLD, reg } from "./travel-tools.js";

/** Stand-in for an LLM: picks the first hotel not mentioned in any lesson. */
const planner: Planner = {
  async plan(_goal, memory: AgentMemory): Promise<PlannedStep[]> {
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

const policy = new PolicyEngine((_call, v) => { console.log(`  HUMAN approves: ${v.reason}`); return true; })
  .add("budget", budgetLimit(400))
  .add("irreversible", irreversibleNeedsApproval);

const res = await new SagaRunner(reg, planner, { policy, maxAttempts: 4 })
  .run("Trip to Goa, hotel within 5 km of venue, budget 400");

console.log("\n=== RESULT ===");
console.log(`ok: ${res.ok} | attempts: ${res.attempts} | rollbacks: ${res.rollbacks.length}`);
console.log("lessons:", res.memory.lessons.map((l) => l.lesson));
console.log("world:", { flights: [...WORLD.flights], hotels: [...WORLD.hotels], emails: WORLD.emails });
if (WORLD.flights.size !== 1 || WORLD.hotels.size !== 1) throw new Error("orphaned bookings!");
console.log("No orphaned bookings: every failed attempt was fully compensated.");
