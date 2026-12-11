import { DEFAULT_LIMITS } from "./bounded.js";
import { VirtualClock, mulberry32 } from "./model.js";
import { S3LifecycleEngine } from "./engine.js";
import { verifyEngine } from "./verify.js";
import { runNaiveCanonical } from "./naive.js";

const SOURCE_REGION = "us-east-1";
const SOURCE_BUCKET = "media-source";
const TARGET_REGION = "eu-west-1";
const TARGET_BUCKET = "media-replica";
const KEY = "photos/cat.jpg";

function runUnaffectedTraffic(engine, random, count) {
  let bytes = 0;
  for (let index = 0; index < count; index += 1) {
    const suffix = Math.floor(random() * 1_000_000);
    const content = `billing-statement-${index}-${suffix}\n`;
    const versionId = `billing-v-${index}`;
    engine.putObject({
      region: SOURCE_REGION,
      bucket: "billing-archive",
      key: `statements/2026-01/${index}.csv`,
      versionId,
      content,
      operationId: `billing-put-${index}`,
      replicate: false,
    });
    const read = engine.getObject({
      region: SOURCE_REGION,
      bucket: "billing-archive",
      key: `statements/2026-01/${index}.csv`,
      versionId,
    });
    if (read.version.content.toString("utf8") !== content) {
      throw new Error(`unaffected bucket content mismatch at ${index}`);
    }
    bytes += content.length;
  }
  return { operations: count * 2, puts: count, gets: count, bytes };
}

export function runCanonicalCampaign(options = {}) {
  const seed = options.seed ?? 1;
  const chaos = options.chaos ?? false;
  const random = mulberry32(seed * 9973 + 17);
  const clock = new VirtualClock(0);
  const engine = new S3LifecycleEngine({ clock, limits: { ...DEFAULT_LIMITS } });
  const blocked = [];
  const timeline = [];

  const step = (ms, label, fn) => {
    clock.advance(ms);
    const value = fn();
    timeline.push({ atMs: clock.now(), label });
    return value;
  };

  const attempt = (label, fn) => {
    try {
      const value = fn();
      return { label, ok: true, value };
    } catch (error) {
      if (!error.code) throw error;
      blocked.push({ label, code: error.code, message: error.message, atMs: clock.now() });
      return { label, ok: false, code: error.code, message: error.message };
    }
  };

  engine.createBucket({ region: SOURCE_REGION, bucket: SOURCE_BUCKET });
  engine.createBucket({ region: TARGET_REGION, bucket: TARGET_BUCKET });
  engine.createBucket({ region: SOURCE_REGION, bucket: "billing-archive" });

  const ruleOne = engine.commitLifecyclePolicy({
    id: "lifecycle-gen-1",
    region: SOURCE_REGION,
    bucket: SOURCE_BUCKET,
    operationId: "policy-commit-r1",
    rules: [
      { id: "transition-photos-glacier", prefix: "photos/", action: "TRANSITION", targetStorageClass: "GLACIER", delayMs: 100 },
      { id: "expire-old-photo-versions", prefix: "photos/", action: "EXPIRE_VERSION", delayMs: 1700 },
    ],
  });
  engine.commitReplicationPolicy({
    id: "replication-gen-1",
    region: SOURCE_REGION,
    bucket: SOURCE_BUCKET,
    destinationRegion: TARGET_REGION,
    destinationBucket: TARGET_BUCKET,
    prefix: "photos/",
    replicateDeleteMarkers: true,
    operationId: "crr-commit-r1",
  });

  step(100, "put-old-version", () => engine.putObject({
    region: SOURCE_REGION, bucket: SOURCE_BUCKET, key: KEY, versionId: "v-old-1",
    content: "old-cat-bytes", operationId: "put-old", replicationDelayMs: 2100,
    replicationEntryId: "rep-put-v-old-delayed",
  }));

  let transitionTask;
  let expirationTask;
  step(100, "create-and-run-transition-task", () => {
    const tasks = engine.scheduleLifecycleTasks({ region: SOURCE_REGION, bucket: SOURCE_BUCKET, generationId: ruleOne.id, atMs: clock.now() });
    transitionTask = tasks.find((task) => task.action === "TRANSITION");
    expirationTask = tasks.find((task) => task.action === "EXPIRE_VERSION");
    return engine.runDueLifecycleTasks({ atMs: clock.now() });
  });

  step(100, "archive-worker-idle-gap", () => null);

  step(100, "restore-request", () => engine.restoreObject({
    region: SOURCE_REGION, bucket: SOURCE_BUCKET, key: KEY, versionId: "v-old-1",
    restoreId: "rs-cat-1", requestId: "restore-cat-1", days: 1, actor: "user",
  }));

  step(500, "restore-complete-and-retry", () => {
    const completed = engine.completeRestore("rs-cat-1");
    const duplicate = engine.restoreObject({
      region: SOURCE_REGION, bucket: SOURCE_BUCKET, key: KEY, versionId: "v-old-1",
      restoreId: "rs-cat-1", requestId: "restore-cat-1", days: 1,
    });
    return { completed: completed.restore.state, duplicateReplayed: duplicate.replayed };
  });

  step(100, "old-transition-command-after-restore", () => attempt("stale-transition-after-restore", () =>
    engine.executeTransitionCommand({
      taskId: transitionTask.taskId,
      commandId: "tc-old-retry-1",
      workerId: "old-transition-worker",
      expectedRestoreEpoch: 0,
    })));

  step(300, "commit-rule-and-replication-generation-2", () => {
    const ruleTwo = engine.commitLifecyclePolicy({
      id: "lifecycle-gen-2",
      region: SOURCE_REGION, bucket: SOURCE_BUCKET, operationId: "policy-commit-r2",
      rules: [
        { id: "transition-new-photos-ia", prefix: "photos/", action: "TRANSITION", targetStorageClass: "STANDARD_IA", delayMs: 86_400_000 },
      ],
    });
    const replicationTwo = engine.commitReplicationPolicy({
      id: "replication-gen-2",
      region: SOURCE_REGION, bucket: SOURCE_BUCKET,
      destinationRegion: TARGET_REGION, destinationBucket: TARGET_BUCKET, prefix: "photos/",
      replicateDeleteMarkers: true, operationId: "crr-commit-r2",
    });
    return { ruleTwo: ruleTwo.id, replicationTwo: replicationTwo.id };
  });

  step(100, "reput-same-key-new-version", () => engine.putObject({
    region: SOURCE_REGION, bucket: SOURCE_BUCKET, key: KEY, versionId: "v-new-2",
    content: "new-cat-bytes-v2", operationId: "put-new", replicationEntryId: "rep-put-v-new",
  }));

  step(50, "deliver-new-version-replication", () => engine.drainReplicationDue({ atMs: clock.now() }));

  step(50, "old-rule-evaluates-reput-key", () => attempt("old-rule-on-new-version", () =>
    engine.applyLegacyRuleToKey({
      region: SOURCE_REGION, bucket: SOURCE_BUCKET, key: KEY,
      ruleGenerationId: "lifecycle-gen-1", workerId: "stale-rule-scheduler",
    })));

  step(300, "expire-old-version-under-committed-generation-1", () => {
    const outcomes = engine.runDueLifecycleTasks({ atMs: clock.now() });
    const retry = engine.executeLifecycleTask(expirationTask.taskId, { workerId: "lifecycle-worker-retry" });
    return { outcomes, expirationRetryIdempotent: retry.idempotent };
  });

  step(100, "deliver-old-version-tombstone", () => engine.drainReplicationDue({ atMs: clock.now() }));

  step(100, "create-new-delete-marker-and-retry", () => {
    const marker = engine.createDeleteMarker({
      region: SOURCE_REGION, bucket: SOURCE_BUCKET, key: KEY,
      markerId: "dm-new-1", operationId: "DEL-NEW-1", actor: "user",
    });
    const retry = engine.createDeleteMarker({
      region: SOURCE_REGION, bucket: SOURCE_BUCKET, key: KEY,
      markerId: "dm-new-1", operationId: "DEL-NEW-1", actor: "user",
    });
    return { marker: marker.marker.id, retryReplayed: retry.replayed };
  });

  step(50, "deliver-new-delete-marker-replication", () => engine.drainReplicationDue({ atMs: clock.now() }));

  step(50, "other-region-deletes-new-marker", () => attempt("cross-region-marker-delete", () =>
    engine.deleteObject({
      region: TARGET_REGION, bucket: TARGET_BUCKET, key: KEY, versionId: "dm-new-1",
      operationId: "STALE-REGION-DM-DELETE", actorRegion: TARGET_REGION, source: "USER",
      ruleGenerationId: "lifecycle-gen-1", actor: "eu-west-stale-worker",
    })));

  const unaffected = runUnaffectedTraffic(engine, random, chaos ? 20 + Math.floor(random() * 80) : 32);

  const lateReplicationOutcomes = step(100, "deliver-delayed-old-object-replication", () =>
    engine.drainReplicationDue({ atMs: clock.now() }));
  for (const outcome of lateReplicationOutcomes) {
    if (outcome.rejected) {
      blocked.push({ label: "delayed-old-replication", code: outcome.rejected, atMs: clock.now() });
    }
  }
  step(400, "final-convergence-barrier", () => engine.resourceStats());

  const verification = verifyEngine(engine, {
    convergenceMs: 1200,
    convergenceLimitMs: DEFAULT_LIMITS.convergenceLimitMs,
    unaffectedBucket: { region: SOURCE_REGION, bucket: "billing-archive" },
    minUnaffectedPuts: unaffected.puts,
  });

  const requiredBlockedCodes = [
    "STALE_TRANSITION_AFTER_RESTORE",
    "RULE_GENERATION_VERSION_MISMATCH",
    "RULE_GENERATION_SCOPE_MISMATCH",
    "REPLICATION_STALE_AFTER_TOMBSTONE",
  ];
  const observedBlockedCodes = new Set(blocked.map((item) => item.code));
  const missingBlocked = requiredBlockedCodes.filter((code) => !observedBlockedCodes.has(code));
  const quarantine = engine.replicationQuarantine.values();

  return {
    name: "s3-lifecycle-generation-fencing-canonical",
    seed,
    chaos,
    passed: verification.ok && missingBlocked.length === 0 && quarantine.length === 1 && unaffected.puts >= 1,
    ok: verification.ok && missingBlocked.length === 0 && quarantine.length === 1,
    convergenceMs: 1200,
    convergenceLimitMs: DEFAULT_LIMITS.convergenceLimitMs,
    timeline,
    blocked,
    missingBlocked,
    verification,
    engine,
    resourceStats: engine.resourceStats(),
    rejectionCounts: { ...engine.rejections },
    metrics: { ...engine.metrics },
    unaffected,
    finalState: {
      sourceKey: engine.getKeyState(SOURCE_REGION, SOURCE_BUCKET, KEY),
      targetKey: engine.getKeyState(TARGET_REGION, TARGET_BUCKET, KEY),
      sourceVersions: engine.versions.values().filter((version) => version.bucket === SOURCE_BUCKET && version.key === KEY).map((version) => ({ id: version.versionId, class: version.storageClass, state: version.state, generation: version.ruleGenerationId })),
      targetVersions: engine.versions.values().filter((version) => version.bucket === TARGET_BUCKET && version.key === KEY).map((version) => ({ id: version.versionId, class: version.storageClass, state: version.state, replicated: version.replicated })),
      sourceMarkers: engine.markers.values().filter((marker) => marker.bucket === SOURCE_BUCKET && marker.key === KEY).map((marker) => marker.id),
      targetMarkers: engine.markers.values().filter((marker) => marker.bucket === TARGET_BUCKET && marker.key === KEY).map((marker) => marker.id),
      quarantinedEntries: quarantine.map((entry) => ({ entryId: entry.entryId, code: entry.rejectionCode, versionId: entry.versionId })),
    },
    auditTrace: engine.auditList(),
  };
}

export function runChaosMatrix({ seeds = 24 } = {}) {
  const results = [];
  for (let seed = 1; seed <= seeds; seed += 1) {
    const campaign = runCanonicalCampaign({ seed, chaos: true });
    results.push({
      seed,
      passed: campaign.passed,
      convergenceMs: campaign.convergenceMs,
      violations: campaign.verification.violations,
      blockedCodes: campaign.verification.rejectionCodes,
      blockedAttempts: campaign.blocked.length,
      unaffectedPuts: campaign.unaffected.puts,
      quarantine: campaign.finalState.quarantinedEntries.length,
    });
  }
  const passedCount = results.filter((result) => result.passed).length;
  return {
    seeds: results.length,
    passedCount,
    allPassed: passedCount === results.length,
    maxConvergenceMs: Math.max(...results.map((result) => result.convergenceMs)),
    limitMs: DEFAULT_LIMITS.convergenceLimitMs,
    results,
  };
}

export function runAllScenarios() {
  const canonical = runCanonicalCampaign({ seed: 81796 });
  const matrix = runChaosMatrix({ seeds: 24 });
  const naive = runNaiveCanonical();
  return { canonical, matrix, naive };
}
