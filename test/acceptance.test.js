import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runAcceptance, buildAcceptanceReport } from "../src/acceptance.js";

test("quick acceptance report is complete and passing", () => {
  const report = buildAcceptanceReport({ quick: true, chaosCases: 2 });
  assert.equal(report.passed, true, JSON.stringify(report.checks.filter((check) => !check.passed), null, 2));
  for (const gateName of [
    "canonical_safety_passed", "invariant_checks_passed", "chaos_matrix_passed",
    "naive_baseline_reproduces_incident", "convergence_gate_passed",
    "throughput_gate_passed", "p99_gate_passed", "resource_caps_passed",
    "unaffected_bucket_stable", "overall_passed",
  ]) {
    assert.equal(report.gates[gateName], true, gateName);
  }
  assert.equal(report.gates.matrix_seed_count, 2);
  assert.ok(report.gates.convergence_max_ms <= 5000);
  assert.ok(report.gates.throughput_ratio >= 0.8);
  assert.ok(report.gates.p99_overhead_ratio <= 1.15);
});

test("runAcceptance writes report, trace and result files to requested paths", async () => {
  const directory = mkdtempSync(join(tmpdir(), "s3-lifecycle-acceptance-"));
  const outputPath = join(directory, "report.json");
  const tracePath = join(directory, "trace.jsonl");
  const resultPath = join(directory, "result.json");
  const result = await runAcceptance({ quick: true, chaosCases: 1, outputPath, tracePath, resultPath });
  assert.equal(result.report.passed, true);
  const reportOnDisk = JSON.parse(readFileSync(outputPath, "utf8"));
  const resultOnDisk = JSON.parse(readFileSync(resultPath, "utf8"));
  const traceLines = readFileSync(tracePath, "utf8").trim().split("\n");
  assert.equal(reportOnDisk.passed, true);
  assert.equal(resultOnDisk.passed, true);
  assert.ok(traceLines.length > 50);
  for (const line of traceLines) JSON.parse(line);
});
