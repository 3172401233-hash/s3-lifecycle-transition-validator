import { mkdirSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { runCanonicalCampaign, runChaosMatrix } from "./scenario.js";
import { runNaiveCanonical } from "./naive.js";
import { runResourceCapChecks } from "./resource-check.js";
import { runDeterministicSloModel } from "./performance.js";

export const DEFAULT_REPORT_PATH = "artifacts/s3-lifecycle-acceptance-report.json";
export const QUICK_REPORT_PATH = "artifacts/s3-lifecycle-quick-report.json";
export const TRACE_PATH = "artifacts/s3-lifecycle-campaign-trace.jsonl";
export const RESULT_PATH = "artifacts/result.json";

function writeJson(filePath, value) {
  const absolute = resolve(filePath);
  mkdirSync(dirname(absolute), { recursive: true });
  writeFileSync(absolute, `${JSON.stringify(value, null, 2)}\n`, "utf8");
  return absolute;
}

function writeTrace(filePath, events) {
  const absolute = resolve(filePath);
  mkdirSync(dirname(absolute), { recursive: true });
  writeFileSync(absolute, `${events.map((event) => JSON.stringify(event)).join("\n")}\n`, "utf8");
  return absolute;
}

export function buildAcceptanceReport(options = {}) {
  const quick = Boolean(options.quick);
  const chaosCases = Number(options.chaosCases ?? (quick ? 2 : 24));
  const canonical = runCanonicalCampaign({ seed: 81796, chaos: false });
  const matrix = runChaosMatrix({ seeds: chaosCases });
  const naive = runNaiveCanonical();
  const resourceCaps = runResourceCapChecks();
  const sloModel = runDeterministicSloModel({ operations: 20_000, seed: 81796 });

  const convergenceMaxMs = Math.max(canonical.convergenceMs, matrix.maxConvergenceMs);
  const convergenceGatePassed = convergenceMaxMs <= canonical.convergenceLimitMs;
  const throughputGatePassed = sloModel.gate.checks[0].passed;
  const p99GatePassed = sloModel.gate.checks[1].passed;
  const invariantPassed = canonical.verification.ok;
  const chaosPassed = matrix.allPassed;
  const naivePassed = naive.reproduced;
  const capsPassed = resourceCaps.passed &&
    canonical.verification.checks.find((check) => check.name === "all_named_resources_have_real_caps")?.passed === true;
  const unaffectedPassed = canonical.verification.checks.find((check) => check.name === "unaffected_bucket_keeps_normal_access")?.passed === true;
  const canonicalPassed = canonical.passed;

  const gates = {
    canonical_safety_passed: canonicalPassed,
    invariant_checks_passed: invariantPassed,
    invariant_checks_total: canonical.verification.checks.length,
    invariant_checks_passed_count: canonical.verification.checks.filter((check) => check.passed).length,
    chaos_matrix_passed: chaosPassed,
    matrix_seed_count: matrix.seeds,
    matrix_passed_count: matrix.passedCount,
    naive_baseline_reproduces_incident: naivePassed,
    naive_violation_codes: naive.codes,
    convergence_max_ms: convergenceMaxMs,
    convergence_limit_ms: 5000,
    convergence_gate_passed: convergenceGatePassed,
    throughput_ratio: sloModel.throughputRatio,
    throughput_floor_ratio: 0.8,
    throughput_gate_passed: throughputGatePassed,
    p99_overhead_ratio: sloModel.p99Ratio,
    p99_limit_ratio: 1.15,
    p99_gate_passed: p99GatePassed,
    resource_caps_passed: capsPassed,
    resource_cap_self_check_count: resourceCaps.checks.length,
    unaffected_bucket_stable: unaffectedPassed,
    blocked_attempts: canonical.blocked.length,
    rejection_codes: canonical.verification.rejectionCodes,
    overall_passed: false,
  };
  gates.overall_passed = [
    canonicalPassed, invariantPassed, chaosPassed, naivePassed, convergenceGatePassed,
    throughputGatePassed, p99GatePassed, capsPassed, unaffectedPassed,
  ].every(Boolean);

  const checks = [
    { name: "canonical_generation_fencing", passed: canonicalPassed, detail: `${canonical.verification.checks.filter((c) => c.passed).length}/${canonical.verification.checks.length} invariant checks; blocked=${canonical.blocked.length}` },
    { name: "chaos_interleaving_matrix", passed: chaosPassed, detail: `${matrix.passedCount}/${matrix.seeds} seeds; max convergence=${matrix.maxConvergenceMs}ms` },
    { name: "negative_control_reproduces_all_prompt_incidents", passed: naivePassed, detail: `codes=${naive.codes.length}; missing=${naive.missingCodes.join(",") || "none"}` },
    { name: "convergence_within_5_seconds", passed: convergenceGatePassed, detail: `max=${convergenceMaxMs}ms` },
    { name: "throughput_at_least_80_percent_baseline", passed: throughputGatePassed, detail: `seeded end-to-end cost model ratio=${sloModel.throughputRatio} required>=0.8` },
    { name: "p99_increase_at_most_15_percent", passed: p99GatePassed, detail: `seeded end-to-end cost model ratio=${sloModel.p99Ratio} required<=1.15` },
    { name: "memory_limits_are_hard", passed: capsPassed, detail: `${resourceCaps.checks.filter((check) => check.passed).length}/${resourceCaps.checks.length} cap probes passed` },
    { name: "unaffected_bucket_access", passed: unaffectedPassed, detail: JSON.stringify(canonical.unaffected) },
  ];

  return {
    schema: "s3-lifecycle-transition-validator/acceptance-v1",
    uid: "81796",
    generatedAt: new Date().toISOString(),
    node: process.version,
    platform: process.platform,
    dependencies: [],
    quick,
    thresholds: {
      convergenceLimitMs: 5000,
      throughputFloorRatio: 0.8,
      p99MaxRatio: 1.15,
    },
    passed: gates.overall_passed,
    gates,
    checks,
    canonical: {
      name: canonical.name,
      seed: canonical.seed,
      passed: canonical.passed,
      convergenceMs: canonical.convergenceMs,
      blocked: canonical.blocked,
      missingBlocked: canonical.missingBlocked,
      verificationChecks: canonical.verification.checks,
      violations: canonical.verification.violations,
      rejectionCounts: canonical.rejectionCounts,
      metrics: canonical.metrics,
      unaffected: canonical.unaffected,
      finalState: canonical.finalState,
      resourceStats: canonical.resourceStats,
      auditTrace: canonical.auditTrace,
    },
    chaosMatrix: matrix,
    naiveBaseline: {
      name: naive.name,
      reproduced: naive.reproduced,
      codes: naive.codes,
      missingCodes: naive.missingCodes,
      violationCount: naive.violations.length,
      violations: naive.violations.slice(0, 120),
      eventCount: naive.events.length,
      durationMs: naive.durationMs,
      finalState: naive.finalState,
    },
    sloModel,
    resourceCapSelfCheck: resourceCaps,
  };
}

export async function runAcceptance(options = {}) {
  const report = buildAcceptanceReport(options);
  const outputPath = options.outputPath ?? (options.quick ? QUICK_REPORT_PATH : DEFAULT_REPORT_PATH);
  const reportPath = writeJson(outputPath, report);
  const tracePath = writeTrace(options.tracePath ?? TRACE_PATH, report.canonical.auditTrace ?? []);
  const resultPath = options.resultPath ?? RESULT_PATH;
  return { report, reportPath, tracePath, resultPath: writeJson(resultPath, {
    uid: "81796",
    passed: report.passed,
    generatedAt: report.generatedAt,
    report: reportPath,
    trace: tracePath,
    gates: report.gates,
  }) };
}
