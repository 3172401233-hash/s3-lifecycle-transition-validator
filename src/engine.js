import { BoundedMap, BoundedQueue, BoundedRing, DEFAULT_LIMITS, byteLength } from "./bounded.js";
import { FenceRejected } from "./errors.js";
import { VirtualClock } from "./model.js";
import {
  DeleteMarker,
  KeyState,
  LifecycleGeneration,
  LifecycleTask,
  ObjectVersion,
  ReplicationEntry,
  ReplicationGeneration,
  RestoreRecord,
  TASK_STATUS,
  Tombstone,
  LIFECYCLE_ACTIONS,
} from "./domain.js";

export class S3LifecycleEngine {
  constructor(options = {}) {
    this.clock = options.clock ?? new VirtualClock();
    this.limits = { ...DEFAULT_LIMITS, ...(options.limits ?? {}) };
    this.ordinal = 0;
    this.blockedAttempts = 0;
    this.rejections = {};
    this.metrics = {
      puts: 0,
      gets: 0,
      putFailures: 0,
      getFailures: 0,
      blocked: 0,
      idempotentReplays: 0,
      replicationApplied: 0,
      replicationRejected: 0,
    };
    this.bucketTraffic = new Map();

    const limits = this.limits;
    this.audit = new BoundedRing("audit-events", limits.maxAuditEvents);
    this.buckets = new BoundedMap("buckets", { maxItems: limits.maxBuckets, maxBytes: 64 * 1024 });
    this.keyStates = new BoundedMap("key-states", { maxItems: limits.maxKeys, maxBytes: limits.maxKeyStateBytes ?? 256 * 1024 });
    this.policies = new BoundedMap("lifecycle-rule-generations", {
      maxItems: limits.maxPolicyGenerations,
      maxBytes: 128 * 1024,
    });
    this.replicationPolicies = new BoundedMap("replication-policy-generations", {
      maxItems: limits.maxPolicyGenerations,
      maxBytes: 128 * 1024,
    });
    this.currentPointers = new BoundedMap("current-policy-pointers", {
      maxItems: limits.maxCurrentPointers,
      maxBytes: 64 * 1024,
    });
    this.tasks = new BoundedMap("lifecycle-tasks", {
      maxItems: limits.maxLifecycleTasks,
      maxBytes: 512 * 1024,
    });
    this.restores = new BoundedMap("restore-records", {
      maxItems: limits.maxRestoreRecords,
      maxBytes: 256 * 1024,
    });
    this.versions = new BoundedMap("object-versions", {
      maxItems: limits.maxObjectVersions,
      maxBytes: limits.maxObjectVersionBytes,
    });
    this.markers = new BoundedMap("delete-markers", {
      maxItems: limits.maxDeleteMarkers,
      maxBytes: limits.maxDeleteMarkerBytes,
    });
    this.tombstones = new BoundedMap("version-tombstones", {
      maxItems: limits.maxTombstones,
      maxBytes: limits.maxTombstoneBytes,
    });
    this.replicationQueue = new BoundedQueue("replication-queue", {
      maxItems: limits.maxReplicationQueue,
      maxBytes: limits.maxReplicationQueueBytes,
    });
    this.replicationQuarantine = new BoundedMap("replication-quarantine", {
      maxItems: limits.maxReplicationQuarantine,
      maxBytes: limits.maxReplicationQuarantineBytes,
    });
    this.receipts = new BoundedMap("idempotency-receipts", {
      maxItems: limits.maxIdempotencyReceipts,
      maxBytes: limits.maxIdempotencyBytes,
    });
  }

  nowMs() {
    return this.clock.now();
  }

  record(kind, subject, event = {}) {
    const entry = {
      ord: this.ordinal++,
      atMs: this.nowMs(),
      kind,
      actor: event.actor ?? "",
      subject,
      allowed: event.allowed !== false,
      code: event.code ?? "OK",
      detail: event.detail ?? "",
      data: event.data ?? {},
    };
    this.audit.append(entry);
    return entry;
  }

  auditList() {
    return this.audit.list();
  }

  fail(code, message, details = {}, subject = "") {
    this.blockedAttempts += 1;
    this.metrics.blocked += 1;
    this.rejections[code] = (this.rejections[code] ?? 0) + 1;
    this.record("GUARD_REJECTED", subject, {
      allowed: false,
      code,
      detail: message,
      data: details,
    });
    throw new FenceRejected(code, message, details);
  }

  resourceStats() {
    return {
      audit_events: this.audit.stats(),
      buckets: this.buckets.stats(),
      key_states: this.keyStates.stats(),
      lifecycle_rule_generations: this.policies.stats(),
      replication_policy_generations: this.replicationPolicies.stats(),
      current_policy_pointers: this.currentPointers.stats(),
      lifecycle_tasks: this.tasks.stats(),
      restore_records: this.restores.stats(),
      object_versions: this.versions.stats(),
      delete_markers: this.markers.stats(),
      version_tombstones: this.tombstones.stats(),
      replication_queue: this.replicationQueue.stats(),
      replication_quarantine: this.replicationQuarantine.stats(),
      idempotency_receipts: this.receipts.stats(),
    };
  }

  bucketScope(region, bucket) {
    return `${region}:${bucket}`;
  }

  versionKey(region, bucket, key, versionId) {
    return `${region}:${bucket}:${key}:${versionId}`;
  }

  markerKey(region, bucket, key, markerId) {
    return `${region}:${bucket}:${key}:${markerId}`;
  }

  createBucket({ region, bucket, versioning = true }) {
    const key = this.bucketScope(region, bucket);
    if (this.buckets.has(key)) return this.buckets.get(key);
    const record = { region, bucket, versioning, createdAtMs: this.nowMs(), memoryBytes: 128 + key.length * 2 };
    this.buckets.put(key, record);
    this.bucketTraffic.set(key, { puts: 0, gets: 0, failures: 0, bytes: 0 });
    this.record("BUCKET_CREATED", key, { data: { versioning } });
    return record;
  }

  requireBucket(region, bucket) {
    const key = this.bucketScope(region, bucket);
    if (!this.buckets.has(key)) {
      this.fail("BUCKET_NOT_FOUND", `bucket ${key} does not exist`, { region, bucket }, key);
    }
    return this.buckets.require(key);
  }

  commitLifecyclePolicy(input) {
    const { region, bucket } = input;
    this.requireBucket(region, bucket);
    const scope = this.bucketScope(region, bucket);
    const generation = this.policies.values()
      .filter((policy) => policy.scopeKey === scope)
      .reduce((maximum, policy) => Math.max(maximum, policy.generation), 0) + 1;
    const id = input.id ?? `lifecycle-gen-${generation}`;
    const policy = new LifecycleGeneration({
      ...input,
      id,
      generation,
      committedAtMs: this.nowMs(),
    });
    this.policies.put(id, policy);
    this.currentPointers.put(`lifecycle:${scope}`, {
      key: `lifecycle:${scope}`,
      value: id,
      memoryBytes: 64 + id.length,
    });
    this.record("LIFECYCLE_POLICY_COMMITTED", scope, {
      actor: input.operationId ?? "policy-admin",
      data: { generationId: id, generation, ruleCount: policy.rules.length, rules: policy.rules.map((rule) => ({ id: rule.id, action: rule.action, prefix: rule.prefix, delayMs: rule.delayMs })) },
    });
    return policy;
  }

  getCurrentLifecyclePolicy(region, bucket) {
    const pointer = this.currentPointers.get(`lifecycle:${this.bucketScope(region, bucket)}`);
    return pointer ? this.policies.get(pointer.value) : null;
  }

  commitReplicationPolicy(input) {
    const { region, bucket } = input;
    this.requireBucket(region, bucket);
    this.requireBucket(input.destinationRegion, input.destinationBucket);
    const scope = this.bucketScope(region, bucket);
    const generation = this.replicationPolicies.values()
      .filter((policy) => policy.scopeKey === scope)
      .reduce((maximum, policy) => Math.max(maximum, policy.generation), 0) + 1;
    const id = input.id ?? `replication-gen-${generation}`;
    const policy = new ReplicationGeneration({
      ...input,
      id,
      generation,
      committedAtMs: this.nowMs(),
    });
    this.replicationPolicies.put(id, policy);
    this.currentPointers.put(`replication:${scope}`, {
      key: `replication:${scope}`,
      value: id,
      memoryBytes: 64 + id.length,
    });
    this.record("REPLICATION_POLICY_COMMITTED", scope, {
      actor: input.operationId ?? "replication-admin",
      data: { generationId: id, destination: `${input.destinationRegion}/${input.destinationBucket}`, prefix: input.prefix ?? "" },
    });
    return policy;
  }

  getCurrentReplicationPolicy(region, bucket) {
    const pointer = this.currentPointers.get(`replication:${this.bucketScope(region, bucket)}`);
    return pointer ? this.replicationPolicies.get(pointer.value) : null;
  }

  getKeyState(region, bucket, key) {
    return this.keyStates.get(`${region}:${bucket}:${key}`);
  }

  advanceKeySequence(keyState) {
    keyState.sequence += 1;
    keyState.updatedAtMs = this.nowMs();
    this.keyStates.put(keyState.storageKey, keyState);
    return keyState.sequence;
  }

  putObject(input) {
    const { region, bucket, key } = input;
    this.requireBucket(region, bucket);
    const versionId = input.versionId ?? `v-${this.ordinal + 1}`;
    const vkey = this.versionKey(region, bucket, key, versionId);
    const existing = this.versions.get(vkey);
    if (existing) {
      this.metrics.idempotentReplays += 1;
      this.record("OBJECT_PUT_IDEMPOTENT", vkey, { data: { versionId } });
      return { replayed: true, version: existing.toPublic() };
    }

    let keyState = this.getKeyState(region, bucket, key);
    if (!keyState) {
      keyState = new KeyState({ region, bucket, key, updatedAtMs: this.nowMs() });
      this.keyStates.put(keyState.storageKey, keyState);
    }
    const previousSequence = keyState.sequence;
    const sequence = previousSequence + 1;
    keyState.sequence = sequence;
    keyState.currentKind = "OBJECT";
    keyState.currentVersionId = versionId;
    keyState.updatedAtMs = this.nowMs();
    this.keyStates.put(keyState.storageKey, keyState);

    const currentPolicy = this.getCurrentLifecyclePolicy(region, bucket);
    const boundGeneration = input.ruleGenerationId ?? (currentPolicy?.rules.some((rule) => rule.matches(key)) ? currentPolicy.id : null);
    const version = new ObjectVersion({
      ...input,
      versionId,
      region,
      bucket,
      key,
      putSequence: sequence,
      createdAtMs: input.createdAtMs ?? this.nowMs(),
      ruleGenerationId: boundGeneration,
      bindingToken: boundGeneration ? `binding-${boundGeneration}-${versionId}` : null,
    });

    try {
      this.versions.put(vkey, version);
    } catch (error) {
      keyState.sequence = previousSequence;
      keyState.currentKind = null;
      keyState.currentVersionId = null;
      this.keyStates.put(keyState.storageKey, keyState);
      this.metrics.putFailures += 1;
      throw error;
    }

    this.metrics.puts += 1;
    const traffic = this.bucketTraffic.get(this.bucketScope(region, bucket));
    if (traffic) {
      traffic.puts += 1;
      traffic.bytes += version.size;
    }
    this.record("OBJECT_PUT_COMMITTED", vkey, {
      actor: input.actor ?? "client",
      data: { versionId, sequence, size: version.size, sha256: version.sha256, storageClass: version.storageClass, ruleGenerationId: version.ruleGenerationId },
    });

    if (input.replicate !== false) this.maybeEnqueueReplicationPut(version, input.replicationDelayMs ?? 0, input.replicationEntryId);
    return { replayed: false, version: version.toPublic() };
  }

  getObject({ region, bucket, key, versionId }) {
    this.requireBucket(region, bucket);
    if (!versionId) {
      const keyState = this.getKeyState(region, bucket, key);
      if (!keyState?.currentVersionId) {
        this.metrics.getFailures += 1;
        this.fail("KEY_NOT_FOUND", `no current version for ${region}/${bucket}/${key}`, { region, bucket, key }, key);
      }
      if (keyState.currentKind === "DELETE_MARKER") {
        const marker = this.markers.get(this.markerKey(region, bucket, key, keyState.currentVersionId));
        this.metrics.gets += 1;
        return { kind: "DELETE_MARKER", marker: marker ? { ...marker } : { id: keyState.currentVersionId } };
      }
      versionId = keyState.currentVersionId;
    }
    const version = this.versions.get(this.versionKey(region, bucket, key, versionId));
    if (!version) {
      this.metrics.getFailures += 1;
      this.fail("VERSION_NOT_FOUND", `version ${versionId} is absent`, { region, bucket, key, versionId }, `${key}/${versionId}`);
    }
    this.metrics.gets += 1;
    const traffic = this.bucketTraffic.get(this.bucketScope(region, bucket));
    if (traffic) traffic.gets += 1;
    this.record("OBJECT_READ", this.versionKey(region, bucket, key, versionId), { data: { versionId, size: version.size } });
    return { kind: "OBJECT", version: version.toPublic() };
  }

  maybeEnqueueReplicationPut(version, delayMs = 0, entryId) {
    const policy = this.getCurrentReplicationPolicy(version.region, version.bucket);
    if (!policy || !policy.matches(version.key)) return null;
    return this.enqueueReplicationEvent({
      entryId: entryId ?? `rep-put-${version.versionId}`,
      kind: "OBJECT_PUT",
      sourceRegion: version.region,
      sourceBucket: version.bucket,
      destinationRegion: policy.destinationRegion,
      destinationBucket: policy.destinationBucket,
      key: version.key,
      versionId: version.versionId,
      sequence: version.putSequence,
      replicationGenerationId: policy.id,
      delayMs,
      payload: version.content,
      storageClass: version.storageClass,
      createdAtMs: this.nowMs(),
    });
  }

  enqueueReplicationEvent(input) {
    const entry = new ReplicationEntry({
      ...input,
      createdAtMs: input.createdAtMs ?? this.nowMs(),
      notBeforeMs: input.notBeforeMs ?? this.nowMs() + (input.delayMs ?? 0),
    });
    this.replicationQueue.push(entry);
    this.record("REPLICATION_QUEUED", entry.entryId, {
      data: { kind: entry.kind, destination: `${entry.destinationRegion}/${entry.destinationBucket}`, versionId: entry.versionId, sequence: entry.sequence, queueDepth: this.replicationQueue.length },
    });
    return entry;
  }

  scheduleLifecycleTasks({ region, bucket, generationId = null, atMs = this.nowMs() } = {}) {
    this.requireBucket(region, bucket);
    const policy = generationId ? this.policies.require(generationId) : this.getCurrentLifecyclePolicy(region, bucket);
    if (!policy) this.fail("NO_LIFECYCLE_POLICY", `no committed lifecycle policy for ${region}/${bucket}`, { region, bucket });
    const created = [];
    for (const version of this.versions.values()) {
      if (version.region !== region || version.bucket !== bucket) continue;
      if (version.ruleGenerationId && version.ruleGenerationId !== policy.id) continue;
      for (const rule of policy.rules) {
        if (!rule.matches(version.key)) continue;
        const dueAtMs = version.createdAtMs + rule.delayMs;
        if (rule.action === "TRANSITION" && version.storageClass === rule.targetStorageClass && version.state === "ARCHIVED") continue;
        const idempotencyKey = `lifecycle-task:${version.storageKey}:${rule.action}:${policy.id}`;
        const existing = this.tasks.values().find((task) => task.idempotencyKey === idempotencyKey);
        if (existing) {
          created.push(existing);
          continue;
        }
        const task = new LifecycleTask({
          taskId: `lt-${policy.generation}-${rule.action.toLowerCase()}-${version.versionId}`,
          idempotencyKey,
          region,
          bucket,
          key: version.key,
          versionId: version.versionId,
          ruleGenerationId: policy.id,
          ruleGenerationNumber: policy.generation,
          action: rule.action,
          targetStorageClass: rule.targetStorageClass,
          status: dueAtMs <= atMs ? TASK_STATUS.READY : TASK_STATUS.PENDING,
          createdAtMs: atMs,
          dueAtMs,
          restoreEpochAtCreation: version.restoreEpoch,
          storageEpochAtCreation: version.storageEpoch,
        });
        this.tasks.put(task.taskId, task);
        version.ruleGenerationId = policy.id;
        version.bindingToken = task.fenceToken;
        this.versions.put(version.storageKey, version);
        created.push(task);
        this.record("LIFECYCLE_TASK_CREATED", task.taskId, {
          actor: "lifecycle-scheduler",
          data: { ruleGenerationId: policy.id, action: task.action, versionId: version.versionId, dueAtMs, restoreEpoch: version.restoreEpoch },
        });
      }
    }
    return created;
  }

  runDueLifecycleTasks({ atMs = this.nowMs(), workerId = "lifecycle-worker" } = {}) {
    const due = this.tasks.values().filter((task) =>
      [TASK_STATUS.PENDING, TASK_STATUS.READY].includes(task.status) && task.dueAtMs <= atMs);
    const outcomes = [];
    for (const task of due) {
      try {
        outcomes.push(this.executeLifecycleTask(task.taskId, { workerId }));
      } catch (error) {
        if (error instanceof FenceRejected) outcomes.push({ taskId: task.taskId, rejected: error.code });
        else throw error;
      }
    }
    return outcomes;
  }

  executeLifecycleTask(taskId, { workerId = "lifecycle-worker", commandId = null } = {}) {
    const task = this.tasks.require(taskId);
    if (task.status === TASK_STATUS.SUCCEEDED) {
      this.metrics.idempotentReplays += 1;
      this.record("LIFECYCLE_TASK_RETRY_IDEMPOTENT", taskId, {
        actor: workerId,
        data: { commandId, originalResult: task.result },
      });
      return { idempotent: true, task };
    }
    if ([TASK_STATUS.CANCELLED, TASK_STATUS.FENCED, TASK_STATUS.FAILED].includes(task.status)) {
      this.fail("LIFECYCLE_TASK_TERMINAL", `task ${taskId} is ${task.status}`, { taskId, status: task.status }, taskId);
    }

    const version = this.versions.get(task.storageKey);
    if (!version) {
      task.status = TASK_STATUS.FENCED;
      task.finishedAtMs = this.nowMs();
      task.error = { code: "VERSION_MISSING", message: "bound object version is absent" };
      this.tasks.put(taskId, task);
      this.fail("VERSION_MISSING", `task ${taskId} bound version is absent`, { taskId, versionKey: task.storageKey }, taskId);
    }
    if (version.ruleGenerationId !== task.ruleGenerationId) {
      task.status = TASK_STATUS.FENCED;
      task.finishedAtMs = this.nowMs();
      task.error = { code: "RULE_GENERATION_BINDING_MISMATCH" };
      this.tasks.put(taskId, task);
      this.fail("RULE_GENERATION_BINDING_MISMATCH", "task generation does not match version binding", {
        taskGeneration: task.ruleGenerationId,
        versionGeneration: version.ruleGenerationId,
      }, taskId);
    }
    if (task.action === LIFECYCLE_ACTIONS.TRANSITION && version.restoreEpoch > task.restoreEpochAtCreation) {
      task.status = TASK_STATUS.FENCED;
      task.finishedAtMs = this.nowMs();
      task.error = { code: "STALE_TRANSITION_AFTER_RESTORE" };
      this.tasks.put(taskId, task);
      this.fail("STALE_TRANSITION_AFTER_RESTORE", "transition task predates a restore epoch", {
        taskId, restoreEpochAtCreation: task.restoreEpochAtCreation, currentRestoreEpoch: version.restoreEpoch,
      }, taskId);
    }

    task.status = TASK_STATUS.RUNNING;
    task.attempts += 1;
    task.startedAtMs = this.nowMs();
    this.tasks.put(taskId, task);
    this.record("LIFECYCLE_TASK_STARTED", taskId, { actor: workerId, data: { commandId, attempt: task.attempts } });

    try {
      let result;
      if (task.action === LIFECYCLE_ACTIONS.TRANSITION) result = this.applyTransition(task, version, workerId);
      else if (task.action === LIFECYCLE_ACTIONS.EXPIRE_VERSION) result = this.applyExpireVersion(task, version, workerId);
      else if (task.action === LIFECYCLE_ACTIONS.EXPIRE_DELETE_MARKER) result = this.applyExpireMarker(task, workerId);
      else this.fail("UNSUPPORTED_LIFECYCLE_ACTION", task.action, { taskId }, taskId);

      task.status = TASK_STATUS.SUCCEEDED;
      task.finishedAtMs = this.nowMs();
      task.result = result;
      task.error = null;
      this.tasks.put(taskId, task);
      this.record("LIFECYCLE_TASK_SUCCEEDED", taskId, { actor: workerId, data: result });
      return { idempotent: false, task, result };
    } catch (error) {
      task.status = TASK_STATUS.FAILED;
      task.finishedAtMs = this.nowMs();
      task.error = { code: error.code || "TASK_FAILED", message: error.message };
      this.tasks.put(taskId, task);
      this.record("LIFECYCLE_TASK_FAILED", taskId, { allowed: false, code: error.code || "TASK_FAILED", detail: error.message });
      throw error;
    }
  }

  executeTransitionCommand(input) {
    const { taskId, workerId = "old-transition-worker", commandId = `tc-${taskId}-retry`, expectedRestoreEpoch = null } = input;
    const task = this.tasks.require(taskId);
    const version = this.versions.get(task.storageKey);
    if (version && Number.isInteger(expectedRestoreEpoch) && version.restoreEpoch > expectedRestoreEpoch) {
      this.fail("STALE_TRANSITION_AFTER_RESTORE", "old transition command carries a pre-restore epoch", {
        taskId, commandId, expectedRestoreEpoch, currentRestoreEpoch: version.restoreEpoch, workerId,
      }, taskId);
    }
    if (task.status === TASK_STATUS.SUCCEEDED) {
      this.metrics.idempotentReplays += 1;
      this.record("STALE_TRANSITION_COMMAND_IDEMPOTENT", taskId, { actor: workerId, data: { commandId, originalResult: task.result } });
      return { idempotent: true, task, result: task.result };
    }
    return this.executeLifecycleTask(taskId, { workerId, commandId });
  }

  applyTransition(task, version, workerId) {
    if (version.storageClass === task.targetStorageClass && version.state === "ARCHIVED") {
      return { transitionRecordId: version.transitionRecordIds.at(-1) ?? null, idempotentEffect: true, storageEpoch: version.storageEpoch };
    }
    const recordId = `tr-${task.taskId}`;
    const fromStorageClass = version.storageClass;
    version.transitionRecordIds.push(recordId);
    version.storageClass = task.targetStorageClass;
    version.state = "ARCHIVED";
    version.storageEpoch += 1;
    this.versions.put(version.storageKey, version);
    this.record("LIFECYCLE_TRANSITION_COMMITTED", version.storageKey, {
      actor: workerId,
      data: {
        transitionRecordId: recordId, taskId: task.taskId, ruleGenerationId: task.ruleGenerationId,
        fromStorageClass, toStorageClass: task.targetStorageClass, storageEpoch: version.storageEpoch,
      },
    });
    return { transitionRecordId: recordId, fromStorageClass, toStorageClass: task.targetStorageClass, storageEpoch: version.storageEpoch };
  }

  applyExpireVersion(task, version, workerId) {
    const keyState = this.getKeyState(version.region, version.bucket, version.key);
    const sequence = keyState ? this.advanceKeySequence(keyState) : 1;
    const tombstone = new Tombstone({
      id: `tomb-${version.storageKey}`,
      region: version.region,
      bucket: version.bucket,
      key: version.key,
      versionId: version.versionId,
      kind: "OBJECT_VERSION",
      reason: "LIFECYCLE_VERSION_EXPIRATION",
      operationId: task.taskId,
      sequence,
      atMs: this.nowMs(),
      originRegion: version.region,
      ruleGenerationId: task.ruleGenerationId,
    });
    this.tombstones.put(tombstone.storageKey, tombstone);
    this.versions.delete(version.storageKey);
    this.recomputeKeyState(version.region, version.bucket, version.key);
    this.record("LIFECYCLE_VERSION_EXPIRED", version.storageKey, {
      actor: workerId,
      data: { tombstoneId: tombstone.id, taskId: task.taskId, ruleGenerationId: task.ruleGenerationId, sequence },
    });
    const policy = this.getCurrentReplicationPolicy(version.region, version.bucket);
    if (policy?.matches(version.key)) {
      this.enqueueReplicationEvent({
        entryId: `rep-delete-${version.versionId}-${task.taskId}`,
        kind: "VERSION_DELETE",
        sourceRegion: version.region,
        sourceBucket: version.bucket,
        destinationRegion: policy.destinationRegion,
        destinationBucket: policy.destinationBucket,
        key: version.key,
        versionId: version.versionId,
        sequence,
        replicationGenerationId: policy.id,
      });
    }
    return { tombstoneId: tombstone.id, deletionRecordId: tombstone.id, sequence };
  }

  applyExpireMarker(task, workerId) {
    const keyState = this.getKeyState(task.region, task.bucket, task.key);
    const marker = this.markers.get(this.markerKey(task.region, task.bucket, task.key, task.versionId));
    if (!marker) return { idempotent: true, markerId: task.versionId };
    const sequence = keyState ? this.advanceKeySequence(keyState) : 1;
    const tombstone = new Tombstone({
      id: `tomb-${this.markerKey(task.region, task.bucket, task.key, marker.id)}`,
      region: task.region, bucket: task.bucket, key: task.key, versionId: marker.id,
      kind: "DELETE_MARKER", reason: "LIFECYCLE_DELETE_MARKER_EXPIRATION", operationId: task.taskId,
      sequence, atMs: this.nowMs(), originRegion: marker.originRegion, ruleGenerationId: task.ruleGenerationId,
    });
    this.tombstones.put(tombstone.storageKey, tombstone);
    this.markers.delete(marker.storageKey);
    this.recomputeKeyState(task.region, task.bucket, task.key);
    this.record("LIFECYCLE_DELETE_MARKER_EXPIRED", marker.storageKey, { actor: workerId, data: { tombstoneId: tombstone.id } });
    return { tombstoneId: tombstone.id };
  }

  restoreObject(input) {
    const { region, bucket, key, versionId } = input;
    this.requireBucket(region, bucket);
    const version = this.versions.get(this.versionKey(region, bucket, key, versionId));
    if (!version) this.fail("VERSION_NOT_FOUND", `cannot restore missing version ${versionId}`, { region, bucket, key, versionId }, `${key}/${versionId}`);
    const requestId = input.requestId ?? `restore-${versionId}`;
    const receiptKey = `restore:${version.storageKey}:${requestId}`;
    const cached = this.receipts.get(receiptKey);
    if (cached) {
      this.metrics.idempotentReplays += 1;
      this.record("RESTORE_IDEMPOTENT_REPLAY", requestId, { data: { restoreId: cached.result.restore.restoreId } });
      return { replayed: true, ...cached.result };
    }

    const restore = new RestoreRecord({
      restoreId: input.restoreId ?? `rs-${requestId}`,
      requestId,
      region, bucket, key, versionId,
      state: "RESTORING",
      days: input.days ?? 1,
      restoreEpoch: version.restoreEpoch + 1,
      requestedAtMs: this.nowMs(),
    });
    this.restores.put(restore.restoreId, restore);
    version.state = "RESTORING";
    version.restoreEpoch = restore.restoreEpoch;
    version.restoreRecordId = restore.restoreId;
    this.versions.put(version.storageKey, version);

    for (const task of this.tasks.values()) {
      if (task.region === region && task.bucket === bucket && task.key === key && task.versionId === versionId &&
        task.action === LIFECYCLE_ACTIONS.TRANSITION &&
        [TASK_STATUS.PENDING, TASK_STATUS.READY, TASK_STATUS.RUNNING].includes(task.status)) {
        task.status = TASK_STATUS.CANCELLED;
        task.finishedAtMs = this.nowMs();
        task.error = { code: "CANCELLED_BY_RESTORE", restoreId: restore.restoreId };
        this.tasks.put(task.taskId, task);
        this.record("LIFECYCLE_TASK_CANCELLED_BY_RESTORE", task.taskId, { data: { restoreId: restore.restoreId } });
      }
    }
    this.record("RESTORE_REQUESTED", restore.restoreId, {
      actor: input.actor ?? "user",
      subject: version.storageKey,
      data: { requestId, restoreEpoch: restore.restoreEpoch, days: restore.days },
    });
    const result = { restore, version };
    this.receipts.put(receiptKey, { key: receiptKey, kind: "RESTORE", atMs: this.nowMs(), result, memoryBytes: 512 + version.memoryBytes });
    return { replayed: false, ...result };
  }

  completeRestore(restoreId) {
    const restore = this.restores.require(restoreId);
    if (restore.state === "COMPLETED") {
      this.metrics.idempotentReplays += 1;
      this.record("RESTORE_COMPLETE_IDEMPOTENT", restoreId);
      return { replayed: true, restore };
    }
    const version = this.versions.get(this.versionKey(restore.region, restore.bucket, restore.key, restore.versionId));
    if (!version) this.fail("VERSION_NOT_FOUND", `restored version ${restore.versionId} is absent`, { restoreId }, restoreId);
    restore.state = "COMPLETED";
    restore.completedAtMs = this.nowMs();
    this.restores.put(restore.restoreId, restore);
    version.state = "RESTORED";
    version.storageClass = "RESTORED_STANDARD";
    version.storageEpoch += 1;
    this.versions.put(version.storageKey, version);
    this.record("RESTORE_COMPLETED", restoreId, {
      subject: version.storageKey,
      data: { restoreEpoch: version.restoreEpoch, storageEpoch: version.storageEpoch, storageClass: version.storageClass },
    });
    return { replayed: false, restore, version };
  }

  deleteObject(input) {
    const { region, bucket, key } = input;
    this.requireBucket(region, bucket);
    const operationId = input.operationId ?? `delete-${this.ordinal + 1}`;
    if (!input.versionId) return this.createDeleteMarker({ ...input, operationId });
    return this.deleteSpecificVersion({ ...input, operationId });
  }

  createDeleteMarker(input) {
    const { region, bucket, key, operationId } = input;
    const receiptKey = `delete-marker-op:${this.bucketScope(region, bucket)}:${key}:${operationId}`;
    const cached = this.receipts.get(receiptKey);
    if (cached) {
      this.metrics.idempotentReplays += 1;
      this.record("DELETE_MARKER_CREATE_IDEMPOTENT", cached.result.marker.id, { data: { operationId } });
      return { replayed: true, ...cached.result };
    }
    const keyState = this.getKeyState(region, bucket, key) ?? new KeyState({ region, bucket, key, updatedAtMs: this.nowMs() });
    const sequence = this.advanceKeySequence(keyState);
    const markerId = input.markerId ?? `dm-${operationId}`;
    const marker = new DeleteMarker({
      id: markerId, region, bucket, key, operationId, sequence, createdAtMs: this.nowMs(),
      originRegion: input.originRegion ?? region, originBucket: input.originBucket ?? bucket,
      replicationGenerationId: input.replicationGenerationId ?? this.getCurrentReplicationPolicy(region, bucket)?.id ?? null,
    });
    this.markers.put(marker.storageKey, marker);
    keyState.currentKind = "DELETE_MARKER";
    keyState.currentVersionId = marker.id;
    keyState.updatedAtMs = this.nowMs();
    this.keyStates.put(keyState.storageKey, keyState);
    this.record("DELETE_MARKER_CREATED", marker.storageKey, {
      actor: input.actor ?? "user",
      data: { operationId, sequence, markerId },
    });
    const policy = this.getCurrentReplicationPolicy(region, bucket);
    if (policy?.replicateDeleteMarkers && policy.matches(key)) {
      this.enqueueReplicationEvent({
        entryId: `rep-dm-${marker.id}`,
        kind: "DELETE_MARKER_PUT",
        sourceRegion: region, sourceBucket: bucket,
        destinationRegion: policy.destinationRegion, destinationBucket: policy.destinationBucket,
        key, versionId: marker.id, sequence, replicationGenerationId: policy.id,
      });
    }
    const result = { marker };
    this.receipts.put(receiptKey, { key: receiptKey, kind: "DELETE_MARKER", atMs: this.nowMs(), result, memoryBytes: 512 + marker.memoryBytes });
    return { replayed: false, marker };
  }

  deleteSpecificVersion(input) {
    const { region, bucket, key, versionId, operationId, source = "USER" } = input;
    const receiptKey = `version-delete-op:${this.bucketScope(region, bucket)}:${key}:${versionId}:${operationId}`;
    const cached = this.receipts.get(receiptKey);
    if (cached) {
      this.metrics.idempotentReplays += 1;
      return { replayed: true, ...cached.result };
    }

    let ruleGeneration = null;
    if (input.ruleGenerationId) {
      ruleGeneration = this.policies.get(input.ruleGenerationId);
      if (!ruleGeneration) {
        this.fail("UNKNOWN_RULE_GENERATION", `unknown rule generation ${input.ruleGenerationId}`, { ruleGenerationId: input.ruleGenerationId }, `${key}/${versionId}`);
      }
      if (ruleGeneration.region !== region || ruleGeneration.bucket !== bucket) {
        this.fail("RULE_GENERATION_SCOPE_MISMATCH", "a rule generation cannot act outside its committed bucket scope", {
          ruleGenerationId: ruleGeneration.id, ruleScope: ruleGeneration.scopeKey, targetScope: this.bucketScope(region, bucket),
        }, `${key}/${versionId}`);
      }
    }

    const markerKey = this.markerKey(region, bucket, key, versionId);
    const marker = this.markers.get(markerKey);
    if (marker) {
      this.assertRuleTargetGeneration(ruleGeneration, marker, versionId);
      this.assertRegionAuthority(marker, region, source, input.actorRegion);
      const sequence = this.getKeyState(region, bucket, key) ? this.advanceKeySequence(this.getKeyState(region, bucket, key)) : 1;
      const tombstone = new Tombstone({
        id: `tomb-${markerKey}`, region, bucket, key, versionId: marker.id, kind: "DELETE_MARKER",
        reason: input.reason ?? "AUTHORIZED_MARKER_DELETE", operationId, sequence, atMs: this.nowMs(),
        originRegion: marker.originRegion, ruleGenerationId: input.ruleGenerationId ?? null,
      });
      this.tombstones.put(tombstone.storageKey, tombstone);
      this.markers.delete(markerKey);
      this.recomputeKeyState(region, bucket, key);
      this.record("DELETE_MARKER_VERSION_DELETED", markerKey, { actor: input.actor ?? "user", data: { operationId, tombstoneId: tombstone.id } });
      const policy = this.getCurrentReplicationPolicy(region, bucket);
      if (policy?.matches(key)) {
        this.enqueueReplicationEvent({
          entryId: `rep-dm-delete-${marker.id}-${operationId}`, kind: "DELETE_MARKER_DELETE",
          sourceRegion: region, sourceBucket: bucket, destinationRegion: policy.destinationRegion,
          destinationBucket: policy.destinationBucket, key, versionId: marker.id, sequence,
          replicationGenerationId: policy.id,
        });
      }
      const result = { tombstone };
      this.receipts.put(receiptKey, { key: receiptKey, kind: "VERSION_DELETE", atMs: this.nowMs(), result, memoryBytes: 512 + tombstone.memoryBytes });
      return { replayed: false, tombstone };
    }

    const versionKey = this.versionKey(region, bucket, key, versionId);
    const version = this.versions.get(versionKey);
    if (version) {
      this.assertRuleTargetGeneration(ruleGeneration, version, versionId);
      this.assertRegionAuthority(version, region, source, input.actorRegion);
      const keyState = this.getKeyState(region, bucket, key);
      const sequence = keyState ? this.advanceKeySequence(keyState) : 1;
      const tombstone = new Tombstone({
        id: `tomb-${versionKey}`, region, bucket, key, versionId, kind: "OBJECT_VERSION",
        reason: input.reason ?? "AUTHORIZED_VERSION_DELETE", operationId, sequence, atMs: this.nowMs(),
        originRegion: version.originRegion, ruleGenerationId: input.ruleGenerationId ?? null,
      });
      this.tombstones.put(tombstone.storageKey, tombstone);
      this.versions.delete(versionKey);
      this.recomputeKeyState(region, bucket, key);
      this.record("OBJECT_VERSION_DELETED", versionKey, { actor: input.actor ?? "user", data: { operationId, tombstoneId: tombstone.id } });
      const policy = this.getCurrentReplicationPolicy(region, bucket);
      if (policy?.matches(key)) {
        this.enqueueReplicationEvent({
          entryId: `rep-version-delete-${versionId}-${operationId}`, kind: "VERSION_DELETE",
          sourceRegion: region, sourceBucket: bucket, destinationRegion: policy.destinationRegion,
          destinationBucket: policy.destinationBucket, key, versionId, sequence, replicationGenerationId: policy.id,
        });
      }
      const result = { tombstone };
      this.receipts.put(receiptKey, { key: receiptKey, kind: "VERSION_DELETE", atMs: this.nowMs(), result, memoryBytes: 512 + tombstone.memoryBytes });
      return { replayed: false, tombstone };
    }

    const tombstone = this.tombstones.get(`${region}:${bucket}:${key}:${versionId}`);
    if (tombstone) return { replayed: true, tombstone };
    this.fail("VERSION_NOT_FOUND", `cannot delete missing version ${versionId}`, { region, bucket, key, versionId }, `${key}/${versionId}`);
  }

  assertRegionAuthority(record, targetRegion, source, actorRegion) {
    if (source === "REPLICATION_APPLY" || source === "LIFECYCLE") return;
    const origin = record.originRegion || record.region;
    const actor = actorRegion || targetRegion;
    if (origin !== targetRegion || actor !== origin) {
      this.fail("CROSS_REGION_DELETE_NOT_AUTHORIZED", "a replica region cannot issue an authoritative delete for an origin-owned version or marker", {
        originRegion: origin, targetRegion, actorRegion: actor, recordId: record.id ?? record.versionId,
      }, record.storageKey ?? record.key);
    }
  }

  assertRuleTargetGeneration(ruleGeneration, targetRecord, versionId) {
    if (!ruleGeneration || !targetRecord) return;
    const targetGeneration = targetRecord.kind === "OBJECT"
      ? targetRecord.ruleGenerationId
      : (targetRecord.lifecycleGenerationId ?? null);
    if (targetGeneration && targetGeneration !== ruleGeneration.id) {
      this.fail("RULE_GENERATION_VERSION_MISMATCH", "command rule generation is not bound to the target version", {
        requestedGeneration: ruleGeneration.id, targetGeneration, versionId,
      }, targetRecord.storageKey ?? versionId);
    }
    if (targetRecord.createdAtMs > ruleGeneration.committedAtMs && targetGeneration !== ruleGeneration.id) {
      this.fail("STALE_RULE_TARGETS_NEWER_VERSION", "an older committed rule cannot govern a version or marker created after that generation", {
        ruleGenerationId: ruleGeneration.id,
        ruleCommittedAtMs: ruleGeneration.committedAtMs,
        targetCreatedAtMs: targetRecord.createdAtMs,
        versionId,
      }, targetRecord.storageKey ?? versionId);
    }
  }

  recomputeKeyState(region, bucket, key) {
    const candidates = [
      ...this.versions.values().filter((version) => version.region === region && version.bucket === bucket && version.key === key),
      ...this.markers.values().filter((marker) => marker.region === region && marker.bucket === bucket && marker.key === key && marker.state === "ACTIVE"),
    ].sort((a, b) => {
      const sequenceOf = (record) => typeof record.sequence === "number" ? record.sequence : (record.putSequence ?? 0);
      return sequenceOf(b) - sequenceOf(a) || b.createdAtMs - a.createdAtMs;
    });
    let keyState = this.getKeyState(region, bucket, key);
    if (!keyState) {
      keyState = new KeyState({ region, bucket, key, updatedAtMs: this.nowMs() });
      this.keyStates.put(keyState.storageKey, keyState);
    }
    const latest = candidates[0];
    if (!latest) {
      keyState.currentKind = null;
      keyState.currentVersionId = null;
    } else if (latest.kind === "DELETE_MARKER") {
      keyState.currentKind = "DELETE_MARKER";
      keyState.currentVersionId = latest.id;
    } else {
      keyState.currentKind = "OBJECT";
      keyState.currentVersionId = latest.versionId;
    }
    keyState.updatedAtMs = this.nowMs();
    this.keyStates.put(keyState.storageKey, keyState);
    return keyState;
  }

  drainReplicationDue({ atMs = this.nowMs() } = {}) {
    const entries = this.replicationQueue.list().filter((entry) => entry.notBeforeMs <= atMs);
    return entries.map((entry) => this.deliverReplicationEntry(entry.entryId));
  }

  deliverAllReplication() {
    return this.replicationQueue.list().map((entry) => this.deliverReplicationEntry(entry.entryId));
  }

  deliverReplicationEntry(entryId) {
    const entry = this.replicationQueue.removeMatching((candidate) => candidate.entryId === entryId);
    if (!entry) return { delivered: false, entryId };
    try {
      const result = this.applyReplicationEntry(entry);
      this.metrics.replicationApplied += 1;
      this.record("REPLICATION_ENTRY_APPLIED", entry.entryId, { data: { kind: entry.kind, result } });
      return { delivered: true, result };
    } catch (error) {
      if (error instanceof FenceRejected) {
        this.metrics.replicationRejected += 1;
        entry.rejectionCode = error.code;
        entry.rejectionMessage = error.message;
        this.replicationQuarantine.put(entry.entryId, entry);
        this.record("REPLICATION_ENTRY_QUARANTINED", entry.entryId, {
          allowed: false, code: error.code, detail: error.message,
          data: { kind: entry.kind, versionId: entry.versionId, destination: `${entry.destinationRegion}/${entry.destinationBucket}` },
        });
        return { delivered: false, rejected: error.code, entry };
      }
      throw error;
    }
  }

  applyReplicationEntry(entry) {
    const destinationScope = this.bucketScope(entry.destinationRegion, entry.destinationBucket);
    if (!this.buckets.has(destinationScope)) {
      this.fail("DESTINATION_BUCKET_MISSING", `replication destination ${destinationScope} does not exist`, { entryId: entry.entryId }, entry.entryId);
    }

    if (entry.kind === "OBJECT_PUT") {
      const vkey = this.versionKey(entry.destinationRegion, entry.destinationBucket, entry.key, entry.versionId);
      if (this.versions.has(vkey)) return { idempotent: true, versionId: entry.versionId };
      const tombstoneKey = `${entry.destinationRegion}:${entry.destinationBucket}:${entry.key}:${entry.versionId}`;
      if (this.tombstones.has(tombstoneKey)) {
        this.fail("REPLICATION_STALE_AFTER_TOMBSTONE", "late object replication conflicts with a committed deletion barrier", {
          entryId: entry.entryId, versionId: entry.versionId, sequence: entry.sequence,
        }, entry.entryId);
      }
      const version = new ObjectVersion({
        versionId: entry.versionId,
        region: entry.destinationRegion,
        bucket: entry.destinationBucket,
        key: entry.key,
        content: entry.payload ?? Buffer.alloc(0),
        sha256: entry.sha256 ?? undefined,
        storageClass: entry.storageClass || "STANDARD",
        state: "ONLINE",
        putSequence: entry.sequence,
        createdAtMs: entry.createdAtMs,
        originRegion: entry.sourceRegion,
        replicated: true,
      });
      this.versions.put(vkey, version);
      this._advanceReplicatedKeyState(entry.destinationRegion, entry.destinationBucket, entry.key, entry.sequence, "OBJECT", entry.versionId);
      return { applied: "OBJECT_PUT", versionId: entry.versionId, storageClass: version.storageClass };
    }

    if (entry.kind === "VERSION_DELETE") {
      const tombstone = new Tombstone({
        id: `tomb-${entry.versionId}-${entry.entryId}`,
        region: entry.destinationRegion, bucket: entry.destinationBucket, key: entry.key, versionId: entry.versionId,
        kind: "OBJECT_VERSION", reason: "REPLICATED_VERSION_DELETION", operationId: entry.entryId, sequence: entry.sequence,
        atMs: this.nowMs(), originRegion: entry.sourceRegion,
      });
      this.tombstones.put(tombstone.storageKey, tombstone);
      this.versions.delete(this.versionKey(entry.destinationRegion, entry.destinationBucket, entry.key, entry.versionId));
      this.recomputeKeyState(entry.destinationRegion, entry.destinationBucket, entry.key);
      return { applied: "VERSION_DELETE", versionId: entry.versionId, tombstoneId: tombstone.id };
    }

    if (entry.kind === "DELETE_MARKER_PUT") {
      const mkey = this.markerKey(entry.destinationRegion, entry.destinationBucket, entry.key, entry.versionId);
      if (this.markers.has(mkey)) return { idempotent: true, markerId: entry.versionId };
      const marker = new DeleteMarker({
        id: entry.versionId, region: entry.destinationRegion, bucket: entry.destinationBucket, key: entry.key,
        operationId: entry.entryId, sequence: entry.sequence, createdAtMs: entry.createdAtMs,
        originRegion: entry.sourceRegion, originBucket: entry.sourceBucket, replicated: true,
        replicationGenerationId: entry.replicationGenerationId,
      });
      this.markers.put(mkey, marker);
      this._advanceReplicatedKeyState(entry.destinationRegion, entry.destinationBucket, entry.key, entry.sequence, "DELETE_MARKER", marker.id);
      return { applied: "DELETE_MARKER_PUT", markerId: marker.id };
    }

    if (entry.kind === "DELETE_MARKER_DELETE") {
      const mkey = this.markerKey(entry.destinationRegion, entry.destinationBucket, entry.key, entry.versionId);
      const tombstone = new Tombstone({
        id: `tomb-${mkey}-${entry.entryId}`, region: entry.destinationRegion, bucket: entry.destinationBucket,
        key: entry.key, versionId: entry.versionId, kind: "DELETE_MARKER", reason: "REPLICATED_MARKER_DELETION",
        operationId: entry.entryId, sequence: entry.sequence, atMs: this.nowMs(), originRegion: entry.sourceRegion,
      });
      this.tombstones.put(tombstone.storageKey, tombstone);
      this.markers.delete(mkey);
      this.recomputeKeyState(entry.destinationRegion, entry.destinationBucket, entry.key);
      return { applied: "DELETE_MARKER_DELETE", markerId: entry.versionId };
    }

    this.fail("UNKNOWN_REPLICATION_KIND", `unknown replication entry kind ${entry.kind}`, { entryId: entry.entryId }, entry.entryId);
  }

  _advanceReplicatedKeyState(region, bucket, key, sequence, kind, id) {
    let keyState = this.getKeyState(region, bucket, key);
    if (!keyState) {
      keyState = new KeyState({ region, bucket, key, updatedAtMs: this.nowMs() });
      this.keyStates.put(keyState.storageKey, keyState);
    }
    keyState.sequence = Math.max(keyState.sequence, sequence);
    if (sequence >= keyState.sequence || keyState.currentVersionId === null) {
      keyState.currentKind = kind;
      keyState.currentVersionId = id;
    }
    keyState.updatedAtMs = this.nowMs();
    this.keyStates.put(keyState.storageKey, keyState);
  }

  applyLegacyRuleToKey(input) {
    const { region, bucket, key, ruleGenerationId } = input;
    const policy = this.policies.get(ruleGenerationId);
    if (!policy) this.fail("UNKNOWN_RULE_GENERATION", `unknown rule generation ${ruleGenerationId}`, { ruleGenerationId }, key);
    if (policy.region !== region || policy.bucket !== bucket) {
      this.fail("RULE_GENERATION_SCOPE_MISMATCH", "old rule cannot evaluate a key in another bucket scope", {
        ruleGenerationId, ruleScope: policy.scopeKey, targetScope: this.bucketScope(region, bucket),
      }, key);
    }
    const keyState = this.getKeyState(region, bucket, key);
    if (!keyState?.currentVersionId) this.fail("KEY_NOT_FOUND", "old rule found no current key state", { key }, key);
    if (keyState.currentKind === "DELETE_MARKER") {
      this.fail("STALE_RULE_TARGETS_DELETE_MARKER", "lifecycle rule cannot transition a delete marker as an object", {
        markerId: keyState.currentVersionId, ruleGenerationId,
      }, key);
    }
    const version = this.versions.get(this.versionKey(region, bucket, key, keyState.currentVersionId));
    if (!version) this.fail("CURRENT_VERSION_MISSING", "current key version is missing", { currentVersionId: keyState.currentVersionId }, key);
    if (version.ruleGenerationId && version.ruleGenerationId !== policy.id) {
      this.fail("RULE_GENERATION_VERSION_MISMATCH", "old rule generation is not bound to the re-PUT version", {
        requestedGeneration: policy.id, boundGeneration: version.ruleGenerationId, versionId: version.versionId,
      }, key);
    }
    this.record("LEGACY_RULE_EVALUATION_REJECTED", key, {
      allowed: false, code: "RULE_GENERATION_VERSION_MISMATCH",
      actor: input.workerId ?? "legacy-rule-worker",
      data: { ruleGenerationId, currentVersionId: version.versionId, boundGeneration: version.ruleGenerationId },
    });
    return { policy, version };
  }
}

export { byteLength };
