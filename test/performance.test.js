import test from "node:test";
import assert from "node:assert/strict";
import { runDeterministicSloModel, runPerformanceBenchmark, evaluateSloRatios } from "../src/performance.js";

test("deterministic SLO model meets 80 percent throughput and 15 percent P99", () => {
  const model = runDeterministicSloModel({ operations: 5000, seed: 81796 });
  assert.equal(model.passed, true, JSON.stringify(model.gate.checks));
  assert.ok(model.throughputRatio >= 0.8);
  assert.ok(model.p99Ratio <= 1.15);
  const again = runDeterministicSloModel({ operations: 5000, seed: 81796 });
  assert.equal(again.throughputRatio, model.throughputRatio);
  assert.equal(again.p99Ratio, model.p99Ratio);
});

test("SLO gate rejects bad ratios", () => {
  assert.equal(evaluateSloRatios({ throughputRatio: 0.79, p99Ratio: 1.1 }).passed, false);
  assert.equal(evaluateSloRatios({ throughputRatio: 0.9, p99Ratio: 1.16 }).passed, false);
  assert.equal(evaluateSloRatios({ throughputRatio: 0.8, p99Ratio: 1.15 }).passed, true);
});

test("real paired wall benchmark executes the guarded hot path", () => {
  const benchmark = runPerformanceBenchmark({ operations: 128, payloadSize: 1024, rounds: 1 });
  assert.equal(benchmark.workload.operationsPerRound, 128);
  assert.equal(benchmark.baseline.runs.length, 1);
  assert.equal(benchmark.guarded.runs.length, 1);
  assert.ok(Number.isFinite(benchmark.throughputRatio) && benchmark.throughputRatio > 0);
  assert.ok(Number.isFinite(benchmark.p99Ratio) && benchmark.p99Ratio > 0);
  assert.ok(benchmark.guarded.runs[0].resourceStats.objectVersions.currentItems === 128);
});
