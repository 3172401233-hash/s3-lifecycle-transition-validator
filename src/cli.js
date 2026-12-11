import { writeFileSync, mkdirSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { runAcceptance } from "./acceptance.js";
import { runCanonicalCampaign, runChaosMatrix } from "./scenario.js";
import { runNaiveCanonical } from "./naive.js";
import { runResourceCapChecks } from "./resource-check.js";
import { runPerformanceBenchmark } from "./performance.js";

function flagValue(args, name, defaultValue = undefined) {
  const index = args.indexOf(name);
  if (index === -1) return defaultValue;
  return args[index + 1];
}

function printGateLines(gates) {
  const lines = [
    ["canonical_safety_passed", gates.canonical_safety_passed],
    ["invariant_checks_passed", gates.invariant_checks_passed],
    ["invariant_checks", `${gates.invariant_checks_passed_count}/${gates.invariant_checks_total}`],
    ["chaos_matrix_passed", gates.chaos_matrix_passed],
    ["matrix_seed_count", gates.matrix_seed_count],
    ["naive_baseline_reproduces_incident", gates.naive_baseline_reproduces_incident],
    ["naive_violation_codes", gates.naive_violation_codes.join(",")],
    ["convergence_max_ms", gates.convergence_max_ms],
    ["convergence_limit_ms", gates.convergence_limit_ms],
    ["convergence_gate_passed", gates.convergence_gate_passed],
    ["throughput_ratio", gates.throughput_ratio],
    ["throughput_floor_ratio", gates.throughput_floor_ratio],
    ["throughput_gate_passed", gates.throughput_gate_passed],
    ["p99_overhead_ratio", gates.p99_overhead_ratio],
    ["p99_limit_ratio", gates.p99_limit_ratio],
    ["p99_gate_passed", gates.p99_gate_passed],
    ["resource_caps_passed", gates.resource_caps_passed],
    ["unaffected_bucket_stable", gates.unaffected_bucket_stable],
    ["overall_passed", gates.overall_passed],
  ];
  for (const [name, value] of lines) console.log(`  ${name}: ${Array.isArray(value) ? value.join(",") : value}`);
}

function printHelp() {
  console.log(`S3 lifecycle transition validator

Usage:
  node validate.js [acceptance] [--quick] [--chaos-cases N] [--output PATH]
  node validate.js demo [--json]
  node validate.js chaos [--cases N]
  node validate.js benchmark [--output PATH] [--operations N] [--rounds N]
  node validate.js caps

Examples:
  node validate.js --quick
  node validate.js acceptance --chaos-cases 24
  node --test test/*.test.js
`);
}

export async function main(argv = process.argv.slice(2)) {
  const args = [...argv];
  const command = args.find((argument) => !argument.startsWith("--")) ?? "acceptance";
  const quick = args.includes("--quick");

  if (command === "help" || command === "--help" || command === "-h") {
    printHelp();
    return 0;
  }

  if (command === "acceptance") {
    const chaosCases = Number(flagValue(args, "--chaos-cases", quick ? 2 : 24));
    const outputPath = flagValue(args, "--output", quick ? "artifacts/s3-lifecycle-quick-report.json" : "artifacts/s3-lifecycle-acceptance-report.json");
    console.log("S3 lifecycle transition validator");
    const result = await runAcceptance({ quick, chaosCases, outputPath });
    printGateLines(result.report.gates);
    console.log(`overall: ${result.report.passed ? "PASS" : "FAIL"}`);
    console.log(`report: ${resolve(result.reportPath)}`);
    console.log(`result: ${resolve("artifacts/result.json")}`);
    console.log(`trace: ${resolve(result.tracePath)}`);
    return result.report.passed ? 0 : 1;
  }

  if (command === "demo") {
    const campaign = runCanonicalCampaign({ seed: 81796 });
    const naive = runNaiveCanonical();
    if (args.includes("--json")) {
      console.log(JSON.stringify({
        passed: campaign.passed,
        checks: campaign.verification.checks.map((check) => ({ name: check.name, passed: check.passed, detail: check.detail })),
        convergenceMs: campaign.convergenceMs,
        blocked: campaign.blocked,
        rejectionCounts: campaign.rejectionCounts,
        finalState: campaign.finalState,
        naiveReproduced: naive.reproduced,
        naiveCodes: naive.codes,
      }, null, 2));
    } else {
      console.log(`canonical ok: ${campaign.passed}`);
      console.log(`checks: ${campaign.verification.checks.filter((check) => check.passed).length}/${campaign.verification.checks.length} passed`);
      console.log(`convergence: ${campaign.convergenceMs} ms (limit 5000 ms)`);
      console.log(`blocked codes: ${campaign.verification.rejectionCodes.join(", ")}`);
      console.log(`quarantined replication entries: ${campaign.finalState.quarantinedEntries.length}`);
      console.log(`unaffected traffic: ${campaign.unaffected.puts} puts / ${campaign.unaffected.gets} gets`);
      console.log(`negative control reproduced: ${naive.reproduced} (${naive.codes.length} codes)`);
      console.log(campaign.passed && naive.reproduced ? "DEMO_OK" : "DEMO_FAILED");
    }
    return campaign.passed && naive.reproduced ? 0 : 1;
  }

  if (command === "chaos") {
    const seeds = Number(flagValue(args, "--cases", 24));
    const matrix = runChaosMatrix({ seeds });
    console.log(`chaos matrix: ${matrix.passedCount}/${matrix.seeds} seeds passed`);
    console.log(`max convergence: ${matrix.maxConvergenceMs} ms (limit ${matrix.limitMs} ms)`);
    for (const result of matrix.results) {
      if (!result.passed) console.log(`FAIL seed=${result.seed} violations=${JSON.stringify(result.violations)}`);
    }
    return matrix.allPassed ? 0 : 1;
  }

  if (command === "benchmark") {
    const operations = Number(flagValue(args, "--operations", 2000));
    const rounds = Number(flagValue(args, "--rounds", 3));
    const benchmark = runPerformanceBenchmark({ operations, rounds });
    const outputPath = flagValue(args, "--output", "artifacts/s3-lifecycle-performance.json");
    const absolute = resolve(outputPath);
    mkdirSync(dirname(absolute), { recursive: true });
    writeFileSync(absolute, `${JSON.stringify(benchmark, null, 2)}\n`, "utf8");
    console.log(`throughput ratio: ${benchmark.throughputRatio} (floor 0.8)`);
    console.log(`P99 ratio: ${benchmark.p99Ratio} (max 1.15)`);
    console.log(`benchmark passed: ${benchmark.passed}`);
    console.log(`report: ${absolute}`);
    return benchmark.passed ? 0 : 1;
  }

  if (command === "caps") {
    const result = runResourceCapChecks();
    for (const check of result.checks) console.log(`  ${check.passed ? "PASS" : "FAIL"} ${check.name}: ${check.detail}`);
    console.log(`caps: ${result.passed ? "PASS" : "FAIL"}`);
    return result.passed ? 0 : 1;
  }

  printHelp();
  throw new Error(`Unknown command: ${command}`);
}
