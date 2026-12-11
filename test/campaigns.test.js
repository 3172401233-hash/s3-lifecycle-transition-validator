import test from "node:test";
import assert from "node:assert/strict";
import { runChaosMatrix, runCanonicalCampaign } from "../src/scenario.js";
import { runNaiveCanonical, REQUIRED_NAIVE_CODES } from "../src/naive.js";
import { runResourceCapChecks } from "../src/resource-check.js";

test("seeded chaos matrix remains safe within five seconds", () => {
  const matrix = runChaosMatrix({ seeds: 6 });
  assert.equal(matrix.allPassed, true, JSON.stringify(matrix.results.filter((r) => !r.passed), null, 2));
  assert.equal(matrix.passedCount, 6);
  assert.ok(matrix.maxConvergenceMs <= 5000);
  for (const result of matrix.results) {
    assert.deepEqual(result.violations, []);
    assert.ok(result.blockedCodes.includes("REPLICATION_STALE_AFTER_TOMBSTONE"));
  }
});

test("canonical campaign is deterministic across seeds", () => {
  const first = runCanonicalCampaign({ seed: 42 });
  const second = runCanonicalCampaign({ seed: 42 });
  assert.equal(first.passed, true);
  assert.equal(second.passed, true);
  assert.deepEqual(first.blocked.map((item) => item.code), second.blocked.map((item) => item.code));
  assert.equal(first.convergenceMs, second.convergenceMs);
});

test("legacy negative control reproduces every prompt incident class", () => {
  const naive = runNaiveCanonical();
  assert.equal(naive.reproduced, true, `missing=${naive.missingCodes.join(",")}`);
  for (const code of REQUIRED_NAIVE_CODES) assert.ok(naive.codes.includes(code), code);
  assert.ok(naive.violations.length >= REQUIRED_NAIVE_CODES.length);
  assert.equal(naive.finalState.targetCurrent.id, "v-old-1");
});

test("resource cap self checks all pass", () => {
  const result = runResourceCapChecks();
  assert.equal(result.passed, true, result.checks.filter((check) => !check.passed).map((check) => `${check.name}:${check.detail}`).join("\n"));
  assert.ok(result.checks.length >= 8);
});
