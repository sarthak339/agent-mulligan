/**
 * Run the travel tools as a checkpointed MCP server over stdio.
 *
 * Claude Desktop / Cursor config:
 *   { "mcpServers": { "agent-mulligan": {
 *       "command": "npx", "args": ["tsx", "/abs/path/agent-mulligan/examples/mcp-server.ts"] } } }
 *
 * The agent sees book_flight / book_hotel / send_confirmation plus
 * saga_checkpoint / saga_preview_rollback / saga_rollback / saga_status / saga_commit.
 * Each MCP session gets its own saga.
 */
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { PolicyEngine, budgetLimit, irreversibleNeedsApproval } from "../src/index.js";
import { serve } from "../src/mcp.js";
import { reg } from "./travel-tools.js";

// No approver: irreversible tools are refused when driven over MCP.
const policy = new PolicyEngine().add("budget", budgetLimit(400)).add("irreversible", irreversibleNeedsApproval);

await serve(reg, { policy }).connect(new StdioServerTransport());
console.error("agent-mulligan MCP server running on stdio"); // stderr: stdout is the protocol
