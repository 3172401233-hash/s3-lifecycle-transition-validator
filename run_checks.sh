#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

CHAOS_CASES="${CHAOS_CASES:-24}"

echo "== node version =="
node --version

echo "== syntax check =="
find src -type f -name '*.js' -print0 | xargs -0 -n1 node --check
node --check validate.js

echo "== node:test suite =="
node --test test/*.test.js

echo "== canonical demo =="
node validate.js demo

echo "== resource cap probes =="
node validate.js caps

echo "== quick acceptance =="
node validate.js --quick

echo "== full acceptance (${CHAOS_CASES} chaos seeds) =="
node validate.js acceptance --chaos-cases "$CHAOS_CASES" --output artifacts/s3-lifecycle-acceptance-report.json

echo "== verify generated acceptance artifacts =="
node --input-type=module - <<'NODE'
import { readFileSync } from "node:fs";

const report = JSON.parse(readFileSync("artifacts/s3-lifecycle-acceptance-report.json", "utf8"));
const result = JSON.parse(readFileSync("artifacts/result.json", "utf8"));
const traceLines = readFileSync("artifacts/s3-lifecycle-campaign-trace.jsonl", "utf8").trim().split("\n");
if (!report.passed) throw new Error("full acceptance report is not passing");
if (!result.passed) throw new Error("artifacts/result.json is not passing");
if (traceLines.length < 50) throw new Error("campaign trace is too short");
for (const line of traceLines) JSON.parse(line);
const resourceViolations = Object.values(report.canonical.resourceStats).filter((stats) =>
  Number.isFinite(stats.maxItems) && stats.peakItems > stats.maxItems ||
  Number.isFinite(stats.maxBytes) && stats.peakBytes > stats.maxBytes);
if (resourceViolations.length) throw new Error(`resource caps exceeded: ${resourceViolations.map((item) => item.name).join(", ")}`);
console.log(`report: PASS (${report.gates.invariant_checks_passed_count}/${report.gates.invariant_checks_total} invariants, ${report.gates.matrix_passed_count}/${report.gates.matrix_seed_count} seeds)`);
console.log(`deterministic SLO: throughput=${report.gates.throughput_ratio}, P99=${report.gates.p99_overhead_ratio}`);
console.log(`trace events: ${traceLines.length}`);
NODE

echo "ALL_CHECKS_PASSED"
