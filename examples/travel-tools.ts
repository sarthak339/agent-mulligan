/** Shared fake "outside world" + travel tools (used by the demo and the MCP server). */
import { z } from "zod";
import { ToolRegistry } from "../src/index.js";

export const WORLD = {
  flights: new Map<string, { to: string; key: string }>(),
  hotels: new Map<string, string>(),
  emails: [] as string[],
};

export const HOTELS: Record<string, { price: number; km: number }> = {
  "Sea View Resort": { price: 180, km: 31 },
  "Beach Inn": { price: 420, km: 2 },
  "Budget Stay": { price: 95, km: 4 },
};

let nextId = 1001;
export const reg = new ToolRegistry();

reg.define({
  name: "book_flight",
  description: "Book a flight. Returns a booking id.",
  input: z.object({ to: z.string(), price: z.number().default(120) }),
  timeoutMs: 5_000,
  run: ({ to }, ctx) => {
    // Idempotent by key: a retry or a recovery replay returns the same booking.
    for (const [bookingId, f] of WORLD.flights) if (f.key === ctx.idempotencyKey) return { bookingId, to: f.to };
    const bookingId = `FL${nextId++}`;
    WORLD.flights.set(bookingId, { to, key: ctx.idempotencyKey });
    return { bookingId, to };
  },
  compensate: (result) => { WORLD.flights.delete(result.bookingId); }, // deleting twice is a no-op
  dryRun: ({ price }) => ({ cost: price }),
});

reg.define({
  name: "book_hotel",
  description: "Reserve a hotel by name.",
  input: z.object({ name: z.enum(Object.keys(HOTELS) as [string, ...string[]]) }),
  run: ({ name }) => {
    const h = HOTELS[name]!;
    const bookingId = `HT${nextId++}`;
    WORLD.hotels.set(bookingId, name);
    return { bookingId, name, price: h.price, kmFromVenue: h.km };
  },
  // `result` is fully typed from run()'s return type
  compensate: (result) => { WORLD.hotels.delete(result.bookingId); },
  dryRun: ({ name }) => ({ cost: HOTELS[name]!.price }),
});

reg.define({
  name: "send_confirmation",
  description: "Email the itinerary to the traveller. Cannot be unsent.",
  input: z.object({ to: z.string() }),
  reversibility: "irreversible",
  run: ({ to }) => { WORLD.emails.push(to); return { sentTo: to }; },
});
