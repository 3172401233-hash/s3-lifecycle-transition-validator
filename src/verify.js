function check(name, passed, detail, code = "") {
  return { name, passed: Boolean(passed), detail, code };
}

function groupBy(items, keyFn) {
  const groups = new Map();
  for (const item of items) {
    const key = keyFn(item);
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(item);
  }
  return groups;
}

function recordSequence(record) {
  return typeof record.sequence === "number" ? record.sequence : (record.putSequence ?? 0);
}

export function verifyEngine(engine, options = {}) {
  const checks = [];
  const violations = [];
  const add = (name, passed, detail, code = "") => {
    const result = check(name, passed, detail, code);
    checks.push(result);
    if (!passed) violations.push({ code: code || name, message: detail, check: name });
  };

  const stats = engine.resourceStats();
  const capFailures = Object.values(stats).filter((item) =>
    (Number.isFinite(item.maxItems) && item.peakItems > item.maxItems) ||
    (Number.isFinite(item.maxBytes) && item.peakBytes > item.maxBytes));
  add(
    "all_named_resources_have_real_caps",
    capFailures.length === 0,
    capFailures.length === 0
      ? "all stores/queues/rings stayed within item and byte limits"
      : `cap exceeded: ${capFailures.map((item) => item.name).join(", ")}`,
    "RESOURCE_LIMIT_EXCEEDED",
  );

  const tasks = engine.tasks.values();
  const versions = engine.versions.values();
  const markers = engine.markers.values();
  const tombstones = engine.tombstones.values();
  const audits = engine.auditList();

  const policyIds = new Set([...engine.policies.keys()]);
  const taskBindingMismatches = [];
  const taskScopeMismatches = [];
  for (const task of tasks) {
    if (!policyIds.has(task.ruleGenerationId)) {
      taskBindingMismatches.push(`${task.taskId}:missing-policy-${task.ruleGenerationId}`);
    } else {
      const policy = engine.policies.get(task.ruleGenerationId);
      if (policy.region !== task.region || policy.bucket !== task.bucket) {
        taskScopeMismatches.push(`${task.taskId}:${task.ruleGenerationId}->${task.region}/${task.bucket}`);
      }
    }
    const version = engine.versions.get(task.storageKey);
    if (version?.ruleGenerationId && version.ruleGenerationId !== task.ruleGenerationId) {
      taskBindingMismatches.push(`${task.taskId}:task=${task.ruleGenerationId},version=${version.ruleGenerationId}`);
    }
  }
  add(
    "each_version_obeys_one_committed_rule_generation",
    taskBindingMismatches.length === 0 && taskScopeMismatches.length === 0,
    `binding mismatches=${taskBindingMismatches.length}; scope mismatches=${taskScopeMismatches.length}; ${[...taskBindingMismatches, ...taskScopeMismatches].slice(0, 5).join("; ")}`,
    "RULE_GENERATION_MIX",
  );

  const restoreGroups = groupBy(engine.restores.values(), (record) =>
    `${record.region}:${record.bucket}:${record.key}:${record.versionId}:${record.requestId}`);
  const duplicateRestores = [...restoreGroups.values()].filter((group) => group.length > 1);
  add(
    "restore_operations_are_single_and_traceable",
    duplicateRestores.length === 0 && engine.restores.values().every((record) => record.restoreId && record.requestId),
    `restore records=${engine.restores.size}; duplicate request groups=${duplicateRestores.length}`,
    "DUPLICATE_RESTORE",
  );

  const markerOperationGroups = groupBy(markers.filter((marker) => marker.region === marker.originRegion), (marker) =>
    `${marker.originRegion}:${marker.originBucket}:${marker.key}:${marker.operationId}`);
  const duplicateMarkers = [...markerOperationGroups.values()].filter((group) => group.length > 1);
  add(
    "delete_markers_are_single_and_traceable",
    duplicateMarkers.length === 0 && markers.every((marker) => marker.id && marker.operationId),
    `markers=${markers.length}; duplicate origin operations=${duplicateMarkers.length}`,
    "DUPLICATE_DELETE_MARKER",
  );

  const resurrectingTombstones = tombstones.filter((tombstone) => engine.versions.has(tombstone.storageKey));
  add(
    "tombstoned_versions_cannot_resurrect",
    resurrectingTombstones.length === 0,
    `tombstones=${tombstones.length}; active versions with same terminal key=${resurrectingTombstones.length}`,
    "REPLICATION_RESURRECTION",
  );

  const orphanCurrentPointers = [];
  const currentOverride = [];
  for (const keyState of engine.keyStates.values()) {
    if (!keyState.currentVersionId) continue;
    if (keyState.currentKind === "DELETE_MARKER") {
      const marker = engine.markers.get(`${keyState.region}:${keyState.bucket}:${keyState.key}:${keyState.currentVersionId}`);
      if (!marker) orphanCurrentPointers.push(keyState.storageKey);
    } else {
      const version = engine.versions.get(`${keyState.region}:${keyState.bucket}:${keyState.key}:${keyState.currentVersionId}`);
      if (!version) orphanCurrentPointers.push(keyState.storageKey);
    }
    const sameKeyRecords = [
      ...versions.filter((version) => version.region === keyState.region && version.bucket === keyState.bucket && version.key === keyState.key),
      ...markers.filter((marker) => marker.region === keyState.region && marker.bucket === keyState.bucket && marker.key === keyState.key),
    ];
    const latest = sameKeyRecords.sort((a, b) =>
      recordSequence(b) - recordSequence(a) || b.createdAtMs - a.createdAtMs)[0];
    const currentId = keyState.currentKind === "DELETE_MARKER" ? keyState.currentVersionId : keyState.currentVersionId;
    const latestId = latest?.kind === "DELETE_MARKER" ? latest.id : latest?.versionId;
    if (latest && currentId !== latestId) currentOverride.push(`${keyState.storageKey}:current=${currentId},latest=${latestId}`);
  }
  add(
    "current_key_pointer_is_the_latest_exact_version",
    orphanCurrentPointers.length === 0 && currentOverride.length === 0,
    `orphan pointers=${orphanCurrentPointers.length}; pointer overrides=${currentOverride.length}; ${currentOverride.slice(0, 3).join("; ")}`,
    "ARCHIVE_COPY_OVERWROTE_ONLINE",
  );

  const unauthorizedReplicas = [...versions, ...markers].filter((record) =>
    record.region !== record.originRegion && record.replicated !== true);
  add(
    "non_origin_region_records_are_replicated_only",
    unauthorizedReplicas.length === 0,
    `unauthorized region-local origin records=${unauthorizedReplicas.length}`,
    "CROSS_REGION_AUTHORITY_VIOLATION",
  );

  const restoreCompletionByVersion = new Map();
  for (const restore of engine.restores.values()) {
    if (restore.state !== "COMPLETED" || !restore.completedAtMs) continue;
    const key = `${restore.region}:${restore.bucket}:${restore.key}:${restore.versionId}`;
    const previous = restoreCompletionByVersion.get(key);
    if (!previous || restore.completedAtMs > previous.completedAtMs) {
      restoreCompletionByVersion.set(key, { completedAtMs: restore.completedAtMs, restoreEpoch: restore.restoreEpoch });
    }
  }
  const rearchiveAfterRestore = [];
  for (const event of audits.filter((event) => event.kind === "LIFECYCLE_TRANSITION_COMMITTED")) {
    const completion = restoreCompletionByVersion.get(event.subject);
    if (!completion || event.atMs <= completion.completedAtMs) continue;
    const taskId = event.data?.taskId;
    const task = taskId ? engine.tasks.get(taskId) : null;
    if (!task || task.restoreEpochAtCreation < completion.restoreEpoch) {
      rearchiveAfterRestore.push(`${event.subject}@${event.atMs}`);
    }
  }
  add(
    "restored_versions_are_not_rearchived_by_old_tasks",
    rearchiveAfterRestore.length === 0,
    `illegal post-restore transitions=${rearchiveAfterRestore.length}; ${rearchiveAfterRestore.slice(0, 3).join("; ")}`,
    "STALE_TRANSITION_REARCHIVED_RESTORED",
  );

  const malformedAudit = audits.filter((event) =>
    !Number.isInteger(event.ord) || !Number.isFinite(event.atMs) || typeof event.kind !== "string" || !event.kind);
  add(
    "audit_trace_is_complete_and_ordered",
    malformedAudit.length === 0 && audits.every((event, index) => index === 0 || event.ord > audits[index - 1].ord),
    `audit events=${audits.length}; malformed=${malformedAudit.length}; discarded ring records=${engine.audit.discarded}`,
    "AUDIT_TRACE_INCOMPLETE",
  );

  const trafficIssues = [];
  for (const [scope, traffic] of engine.bucketTraffic.entries()) {
    if (traffic.puts + traffic.gets > 0 && traffic.failures > 0) trafficIssues.push(`${scope}:failures=${traffic.failures}`);
  }
  const unaffectedScope = options.unaffectedBucket ? `${options.unaffectedBucket.region}:${options.unaffectedBucket.bucket}` : null;
  const unaffectedTraffic = unaffectedScope ? engine.bucketTraffic.get(unaffectedScope) : null;
  add(
    "unaffected_bucket_keeps_normal_access",
    !trafficIssues.length && (!unaffectedScope || (unaffectedTraffic && unaffectedTraffic.puts >= (options.minUnaffectedPuts ?? 1) && unaffectedTraffic.gets >= 1)),
    unaffectedTraffic
      ? `${unaffectedScope}: puts=${unaffectedTraffic.puts}, gets=${unaffectedTraffic.gets}, bytes=${unaffectedTraffic.bytes}, failures=${unaffectedTraffic.failures}`
      : "no unaffected bucket traffic recorded",
    "UNAFFECTED_BUCKET_IMPACT",
  );

  if (Number.isFinite(options.convergenceMs)) {
    const limit = options.convergenceLimitMs ?? engine.limits.convergenceLimitMs;
    add(
      "convergence_within_5_seconds",
      options.convergenceMs <= limit,
      `convergenceMs=${options.convergenceMs}; limitMs=${limit}`,
      "CONVERGENCE_TIMEOUT",
    );
  }

  const blockedCodes = Object.keys(engine.rejections).sort();
  return {
    ok: violations.length === 0,
    passed: violations.length === 0,
    checks,
    violations,
    blockedAttempts: engine.blockedAttempts,
    rejectionCodes: blockedCodes,
    rejectionCounts: { ...engine.rejections },
    stats,
    auditCount: audits.length,
  };
}

export function summarizeChecks(verification) {
  return `${verification.checks.filter((check) => check.passed).length}/${verification.checks.length} invariant checks passed`;
}
