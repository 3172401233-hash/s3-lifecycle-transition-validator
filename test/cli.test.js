import test from "node:test";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { readFileSync } from "node:fs";

const execFileAsync = promisify(execFile);
const root = dirname(dirname(fileURLToPath(import.meta.url)));
const node = process.execPath;

test("CLI quick acceptance exits zero and prints PASS", async () => {
  const { stdout } = await execFileAsync(node, ["validate.js", "--quick"], {
    cwd: root,
    timeout: 30_000,
    maxBuffer: 8 * 1024 * 1024,
  });
  assert.match(stdout, /canonical_safety_passed: true/);
  assert.match(stdout, /overall: PASS/);
  assert.match(stdout, /report: .*s3-lifecycle-quick-report\.json/);
});

test("CLI demo and cap checks succeed", async () => {
  const demo = await execFileAsync(node, ["validate.js", "demo"], { cwd: root, timeout: 30_000 });
  assert.match(demo.stdout, /DEMO_OK/);
  const caps = await execFileAsync(node, ["validate.js", "caps"], { cwd: root, timeout: 30_000 });
  assert.match(caps.stdout, /caps: PASS/);
});

test("package test script glob is valid", () => {
  const packageJson = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
  assert.equal(packageJson.type, "module");
  assert.match(packageJson.scripts.test, /node --test test\/\*\.test\.js/);
});
