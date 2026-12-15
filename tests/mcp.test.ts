/** End-to-end over real MCP: in-memory transport and a real stdio subprocess. */
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { describe, expect, it } from "vitest";
import { z } from "zod";
import { PolicyEngine, Saga, ToolRegistry, irreversibleNeedsApproval } from "../src/index.js";
import { SagaSessions, importDownstream, payload, serve } from "../src/mcp.js";

async function connect(server: McpServer) {
  const [a, b] = InMemoryTransport.createLinkedPair();
  const client = new Client({ name: "test", version: "1.0.0" });
  await Promise.all([server.connect(a), client.connect(b)]);
  return client;
}

describe("serve()", () => {
  it("exposes tools + saga controls and rolls back over MCP", async () => {
    const db = new Set<string>();
    const reg = new ToolRegistry();
    reg.define({
      name: "create_user", description: "Create a user",
      input: z.object({ name: z.string() }),
      run: ({ name }) => { db.add(name); return { name }; },
      compensate: ({ name }) => { db.delete(name); },
    });
    const c = await connect(serve(reg));
    const names = (await c.listTools()).tools.map((t) => t.name);
    expect(names).toEqual(expect.arrayContaining(["create_user", "saga_rollback", "saga_checkpoint"]));
    const ct = (await c.listTools()).tools.find((t) => t.name === "create_user")!;
    expect(ct.inputSchema.properties).toHaveProperty("name");      // schema came from zod
    expect(ct.annotations?.destructiveHint).toBe(false);

    await c.callTool({ name: "create_user", arguments: { name: "ana" } });
    await c.callTool({ name: "saga_checkpoint", arguments: { label: "one" } });
    await c.callTool({ name: "create_user", arguments: { name: "bo" } });
    expect([...db]).toEqual(["ana", "bo"]);
    await c.callTool({ name: "saga_rollback", arguments: { to_checkpoint: "one", reason: "bo was a typo" } });
    expect([...db]).toEqual(["ana"]);
    await c.callTool({ name: "saga_rollback", arguments: {} });
    expect(db.size).toBe(0);
    const status = payload(await c.callTool({ name: "saga_status", arguments: {} })) as any;
    expect(status.lessons).toContain("bo was a typo");
    await c.close();
  });
});

describe("SagaSessions (one saga per MCP session)", () => {
  it("rolling back client A leaves client B's work untouched", async () => {
    const db = new Set<string>();
    const reg = new ToolRegistry();
    reg.define({
      name: "create_user", input: z.object({ name: z.string() }),
      run: ({ name }) => { db.add(name); return { name }; },
      compensate: ({ name }) => { db.delete(name); },
    });
    const sessions = new SagaSessions(() => new Saga(reg));
    await Promise.all([
      sessions.current("A").step("create_user", { name: "a1" }),
      sessions.current("B").step("create_user", { name: "b1" }),
      sessions.current("A").step("create_user", { name: "a2" }),
    ]);
    expect(sessions.current("A").id).not.toBe(sessions.current("B").id);
    await sessions.current("A").rollback(0, "client A changed its mind");
    expect([...db]).toEqual(["b1"]);
    await sessions.close("B", "rollback");
    expect(db.size).toBe(0);
    expect(sessions.size).toBe(1);
  });

  it("serve() exposes saga_preview_rollback, which undoes nothing", async () => {
    const db = new Set<string>();
    const reg = new ToolRegistry();
    reg.define({
      name: "create_user", input: z.object({ name: z.string() }),
      run: ({ name }) => { db.add(name); return { name }; },
      compensate: ({ name }) => { db.delete(name); },
    });
    const c = await connect(serve(reg));
    await c.callTool({ name: "create_user", arguments: { name: "ana" } });
    const preview = payload(await c.callTool({ name: "saga_preview_rollback", arguments: {} })) as any;
    expect(preview.plan.map((p: any) => p.tool)).toEqual(["create_user"]);
    expect([...db]).toEqual(["ana"]);
    await c.close();
  });
});

describe("importDownstream()", () => {
  it("wraps a third-party MCP server with an undo map", async () => {
    const issues = new Map<number, { title: string; open: boolean }>();
    const gh = new McpServer({ name: "fake-github", version: "1.0.0" });
    const out = (v: unknown) => ({ content: [{ type: "text" as const, text: JSON.stringify(v) }] });
    gh.registerTool("create_issue", { inputSchema: { title: z.string() } }, async ({ title }) => {
      const n = issues.size + 1; issues.set(n, { title, open: true }); return out({ number: n });
    });
    gh.registerTool("close_issue", { inputSchema: { number: z.number() } }, async ({ number }) => {
      issues.get(number)!.open = false; return out({ closed: number });
    });
    gh.registerTool("list_issues", { annotations: { readOnlyHint: true } }, async () =>
      out([...issues].filter(([, i]) => i.open).map(([n]) => n)));
    gh.registerTool("delete_repo", { inputSchema: { repo: z.string() }, annotations: { destructiveHint: true } },
      async () => { throw new Error("must be blocked"); });

    const c = await connect(gh);
    const reg = new ToolRegistry();
    await importDownstream(c, reg, {
      create_issue: { undo: "close_issue", args: { number: "$result.number" } },
    });
    expect(reg.get("list_issues").reversibility).toBe("read_only");
    expect(reg.get("delete_repo").reversibility).toBe("irreversible");
    expect(reg.get("close_issue").reversibility).toBe("irreversible"); // no rule -> treated as unsafe

    const s = new Saga(reg, { policy: new PolicyEngine().add("irr", irreversibleNeedsApproval) });
    expect(await s.step("create_issue", { title: "flaky test" })).toEqual({ number: 1 });
    await expect(s.step("delete_repo", { repo: "prod" })).rejects.toThrow(/approval refused/);
    await s.rollback(0, "wrong repo");
    expect(issues.get(1)!.open).toBe(false);
    await c.close();
  });
});

describe("stdio server", () => {
  it("starts as a subprocess and refuses irreversible tools without approval", async () => {
    const client = new Client({ name: "test", version: "1.0.0" });
    await client.connect(new StdioClientTransport({ command: "npx", args: ["tsx", "examples/mcp-server.ts"] }));
    const names = (await client.listTools()).tools.map((t) => t.name).sort();
    expect(names).toEqual(["book_flight", "book_hotel", "saga_checkpoint", "saga_commit",
                           "saga_preview_rollback", "saga_rollback", "saga_status", "send_confirmation"]);
    const r = await client.callTool({ name: "send_confirmation", arguments: { to: "a@b.c" } });
    expect(r.isError).toBe(true);
    expect(JSON.stringify(r.content)).toMatch(/approval refused/);
    await client.close();
  }, 30_000);
});
