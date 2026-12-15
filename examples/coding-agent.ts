/**
 * Demo: a coding agent edits files; tests fail; every edit is reverted.
 * A destructive "drop production volume" call is blocked before it runs.
 * Run: npm run demo:coding
 */
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, unlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { z } from "zod";
import { PolicyDenied, PolicyEngine, Saga, ToolRegistry, denyTags, irreversibleNeedsApproval } from "../src/index.js";

const ROOT = mkdtempSync(join(tmpdir(), "saga-demo-"));
writeFileSync(join(ROOT, "app.js"), "export const add = (a, b) => a + b;\n");
const reg = new ToolRegistry();

reg.define({
  name: "write_file",
  description: "Overwrite or create a file.",
  input: z.object({ path: z.string(), content: z.string() }),
  run: ({ path, content }) => {
    const p = join(ROOT, path);
    const before = existsSync(p) ? readFileSync(p, "utf8") : null; // undo data captured at do-time
    writeFileSync(p, content);
    return { path, before };
  },
  compensate: ({ path, before }) => {
    const p = join(ROOT, path);
    if (before === null) unlinkSync(p); else writeFileSync(p, before);
  },
});

reg.define({
  name: "drop_volume",
  description: "Delete a storage volume (and its backups).",
  input: z.object({ volumeId: z.string() }),
  reversibility: "irreversible",
  tags: ["prod"],
  run: () => { throw new Error("must never actually run in this demo"); },
});

const snapshotDir = () => Object.fromEntries(readdirSync(ROOT).map((f) => [f, readFileSync(join(ROOT, f), "utf8")]));
const runTests = () => {
  const src = readFileSync(join(ROOT, "app.js"), "utf8").replace("export const add =", "return");
  return new Function(src)()(2, 2) === 4;
};

const before = snapshotDir();
const policy = new PolicyEngine().add("no-prod", denyTags("prod")).add("irreversible", irreversibleNeedsApproval);
const saga = new Saga(reg, { policy });

await saga.transaction(async (s) => {
  await s.step("write_file", { path: "app.js", content: "export const add = (a, b) => a - b;\n" });
  await s.step("write_file", { path: "helpers.js", content: "export const X = 1;\n" });
  console.log("tests pass?", runTests());
  if (!runTests()) {
    const r = await s.rollback(0, "unit tests failed after refactor");
    console.log("rolled back:", r.compensated);
  }
  try {
    await s.step("drop_volume", { volumeId: "vol-prod-db" });
  } catch (e) {
    if (e instanceof PolicyDenied) console.log("BLOCKED before execution:", e.message);
    else throw e;
  }
});

const same = JSON.stringify(snapshotDir()) === JSON.stringify(before);
console.log("workspace identical to before the agent ran:", same);
console.log("lessons:", saga.memory.lessons.map((l) => l.lesson));
rmSync(ROOT, { recursive: true });
if (!same) process.exit(1);
