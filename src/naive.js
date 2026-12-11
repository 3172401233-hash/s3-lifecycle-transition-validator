export const REQUIRED_NAIVE_CODES = Object.freeze([
  "STALE_TRANSITION_REARCHIVED_RESTORED",
  "RULE_GENERATION_APPLIED_TO_NEW_VERSION",
  "STALE_REGION_DELETED_NEW_DELETE_MARKER",
  "REPLICATION_DELAY_RESURRECTED_EXPIRED_VERSION",
  "ARCHIVE_COPY_OVERWROTE_ONLINE_VERSION",
  "DUPLICATE_RESTORE_EFFECT",
  "DUPLICATE_DELETE_MARKER",
]);

function createRegion() {
  return { buckets: new Map() };
}

function createBucket() {
  return { versions: new Map(), markers: new Map(), current: new Map(), restoreRecords: [] };
}

function bucketOf(world, regionName, bucketName) {
  const region = world.regions.get(regionName) ?? createRegion();
  world.regions.set(regionName, region);
  const bucket = region.buckets.get(bucketName) ?? createBucket();
  region.buckets.set(bucketName, bucket);
  return bucket;
}

export class LegacyLifecycleWorld {
  constructor() {
    this.atMs = 0;
    this.events = [];
    this.violations = [];
    this.codes = new Set();
    this.regions = new Map();
    this.ruleGenerations = new Map();
    this.currentRuleByScope = new Map();
    this.replicationQueue = [];
  }

  advance(ms) {
    this.atMs += ms;
    return this.atMs;
  }

  event(kind, subject, data = {}) {
    const entry = { ord: this.events.length, atMs: this.atMs, kind, subject, data };
    this.events.push(entry);
    return entry;
  }

  violate(code, subject, detail, evidence = {}) {
    const violation = { atMs: this.atMs, code, subject, detail, evidence };
    this.violations.push(violation);
    this.codes.add(code);
    this.event("NAIVE_VIOLATION", subject, { code, detail, ...evidence });
    return violation;
  }

  commitRule(region, bucket, id) {
    const scope = `${region}:${bucket}`;
    this.ruleGenerations.set(`${scope}:${id}`, { id, region, bucket, committedAtMs: this.atMs });
    this.currentRuleByScope.set(scope, id);
    this.event("RULE_COMMITTED", `${region}/${bucket}`, { ruleGenerationId: id });
  }

  put(region, bucket, key, versionId, content, sequence, storageClass = "STANDARD") {
    const store = bucketOf(this, region, bucket);
    const version = {
      versionId, key, content, sequence, storageClass, state: storageClass === "GLACIER" ? "ARCHIVED" : "ONLINE",
      restoreEpoch: 0, createdAtMs: this.atMs, ruleGenerationId: this.currentRuleByScope.get(`${region}:${bucket}`) ?? null,
    };
    store.versions.set(versionId, version);
    store.current.set(key, { kind: "OBJECT", id: versionId });
    this.event("PUT", `${region}/${bucket}/${key}`, { versionId, sequence, storageClass });
    return version;
  }

  transitionByKey(region, bucket, key, ruleGenerationId, targetClass = "GLACIER", workerId = "legacy-worker") {
    const store = bucketOf(this, region, bucket);
    const pointer = store.current.get(key);
    if (!pointer || pointer.kind !== "OBJECT") {
      this.violate("RULE_GENERATION_APPLIED_TO_NEW_VERSION", key, "old rule found no object current pointer", { ruleGenerationId, pointer });
      return null;
    }
    const version = store.versions.get(pointer.id);
    const wasRestored = version?.state === "RESTORED" || version?.restoreEpoch > 0;
    if (version?.ruleGenerationId && version.ruleGenerationId !== ruleGenerationId) {
      this.violate(
        "RULE_GENERATION_APPLIED_TO_NEW_VERSION",
        `${key}/${version.versionId}`,
        "a stale committed rule generation evaluated the current version created after a key re-PUT and overrode its newer rule binding",
        { requestedRuleGeneration: ruleGenerationId, boundRuleGeneration: version.ruleGenerationId, workerId, atMs: this.atMs },
      );
    }
    version.storageClass = targetClass;
    version.state = "ARCHIVED";
    this.event("TRANSITION", `${region}/${bucket}/${key}`, {
      versionId: version.versionId, ruleGenerationId, workerId, rearchivedRestored: wasRestored,
    });
    if (wasRestored) {
      this.violate(
        "STALE_TRANSITION_REARCHIVED_RESTORED",
        `${key}/${version.versionId}`,
        "legacy transition worker applied an old command after restore and moved the restored version back to archive",
        { ruleGenerationId, workerId, restoreEpoch: version.restoreEpoch, atMs: this.atMs },
      );
    }
    return version;
  }

  restore(region, bucket, key, versionId, requestId) {
    const store = bucketOf(this, region, bucket);
    const version = store.versions.get(versionId);
    const record = { requestId, versionId, atMs: this.atMs };
    const duplicate = store.restoreRecords.some((item) => item.requestId === requestId);
    store.restoreRecords.push(record);
    version.state = "RESTORED";
    version.storageClass = "RESTORED_STANDARD";
    version.restoreEpoch += 1;
    this.event("RESTORE", `${key}/${versionId}`, { requestId, restoreEpoch: version.restoreEpoch });
    if (duplicate) {
      this.violate("DUPLICATE_RESTORE_EFFECT", `${key}/${versionId}`, "legacy restore path executed the same request twice without an idempotency receipt", { requestId });
    }
    return record;
  }

  createDeleteMarker(region, bucket, key, markerId, operationId) {
    const store = bucketOf(this, region, bucket);
    const marker = { id: markerId, key, operationId, state: "ACTIVE", createdAtMs: this.atMs };
    const duplicateOperation = [...store.markers.values()].some((item) => item.operationId === operationId);
    store.markers.set(markerId, marker);
    store.current.set(key, { kind: "DELETE_MARKER", id: markerId });
    this.event("DELETE_MARKER_CREATED", `${region}/${bucket}/${key}`, { markerId, operationId });
    if (duplicateOperation) {
      this.violate("DUPLICATE_DELETE_MARKER", key, "same delete operation created another delete marker because the legacy path lacked idempotency", { operationId, markerId });
    }
    return marker;
  }

  deleteMarkerInRegion(region, bucket, key, markerId, actorRule = "lifecycle-gen-1") {
    const store = bucketOf(this, region, bucket);
    const marker = store.markers.get(markerId);
    if (!marker) return;
    store.markers.delete(markerId);
    store.current.set(key, { kind: "OBJECT", id: "v-new-2" });
    this.event("DELETE_MARKER_DELETED", `${region}/${bucket}/${key}`, { markerId, actorRule, region });
    this.violate(
      "STALE_REGION_DELETED_NEW_DELETE_MARKER",
      `${key}/${markerId}`,
      "a stale worker in another region deleted the new delete marker without origin authority or a replicated deletion barrier",
      { region, bucket, markerId, actorRule },
    );
  }

  expireVersion(region, bucket, key, versionId) {
    const store = bucketOf(this, region, bucket);
    store.versions.delete(versionId);
    store.tombstones ??= new Map();
    store.tombstones.set(versionId, { versionId, atMs: this.atMs });
    this.event("VERSION_EXPIRED", `${region}/${bucket}/${key}`, { versionId });
  }

  replicateDelete(destinationRegion, destinationBucket, key, versionId) {
    const store = bucketOf(this, destinationRegion, destinationBucket);
    store.versions.delete(versionId);
    store.tombstones ??= new Map();
    store.tombstones.set(versionId, { versionId, atMs: this.atMs, replicated: true });
    this.event("REPLICATION_DELETE", `${destinationRegion}/${destinationBucket}/${key}`, { versionId });
  }

  deliverLatePut(destinationRegion, destinationBucket, key, versionId, content, sequence, storageClass) {
    const store = bucketOf(this, destinationRegion, destinationBucket);
    const tombstoned = store.tombstones?.has(versionId);
    const version = { versionId, key, content, sequence, storageClass, state: storageClass === "GLACIER" ? "ARCHIVED" : "ONLINE", restoreEpoch: 0 };
    store.versions.set(versionId, version);
    store.current.set(key, { kind: "OBJECT", id: versionId });
    this.event("LATE_REPLICATION_PUT", `${destinationRegion}/${destinationBucket}/${key}`, { versionId, tombstoned, storageClass });
    if (tombstoned) {
      this.violate(
        "REPLICATION_DELAY_RESURRECTED_EXPIRED_VERSION",
        `${key}/${versionId}`,
        "a delayed replication PUT arrived after the destination had a deletion barrier and the legacy queue applied it anyway",
        { destination: `${destinationRegion}/${destinationBucket}`, versionId, atMs: this.atMs },
      );
      this.violate(
        "ARCHIVE_COPY_OVERWROTE_ONLINE_VERSION",
        key,
        "key-only replication application moved the destination current pointer to the expired archived version",
        { currentVersionId: versionId, storageClass, sequence },
      );
    }
  }
}

export function runNaiveCanonical() {
  const world = new LegacyLifecycleWorld();
  const source = "us-east-1";
  const sourceBucket = "media-source";
  const target = "eu-west-1";
  const targetBucket = "media-replica";
  const key = "photos/cat.jpg";

  world.commitRule(source, sourceBucket, "lifecycle-gen-1");
  world.advance(100);
  world.put(source, sourceBucket, key, "v-old-1", "old-cat-bytes", 1, "STANDARD");

  world.advance(100);
  world.transitionByKey(source, sourceBucket, key, "lifecycle-gen-1", "GLACIER", "old-transition-worker");

  world.advance(100);
  world.restore(source, sourceBucket, key, "v-old-1", "restore-cat-1");
  world.advance(500);
  world.restore(source, sourceBucket, key, "v-old-1", "restore-cat-1");

  world.advance(100);
  world.transitionByKey(source, sourceBucket, key, "lifecycle-gen-1", "GLACIER", "old-transition-worker-retry");

  world.advance(300);
  world.commitRule(source, sourceBucket, "lifecycle-gen-2");
  world.advance(100);
  world.put(source, sourceBucket, key, "v-new-2", "new-cat-bytes-v2", 2, "STANDARD");

  world.advance(100);
  world.transitionByKey(source, sourceBucket, key, "lifecycle-gen-1", "GLACIER", "stale-rule-scheduler");

  world.advance(300);
  world.expireVersion(source, sourceBucket, key, "v-old-1");
  world.advance(100);
  world.replicateDelete(target, targetBucket, key, "v-old-1");

  world.advance(100);
  world.createDeleteMarker(source, sourceBucket, key, "dm-new-1", "DEL-NEW-1");
  world.advance(50);
  world.createDeleteMarker(source, sourceBucket, key, "dm-new-1-retry", "DEL-NEW-1");
  world.createDeleteMarker(target, targetBucket, key, "dm-new-1", "REP-DM-NEW-1");

  world.advance(50);
  world.deleteMarkerInRegion(target, targetBucket, key, "dm-new-1", "lifecycle-gen-1");

  world.advance(100);
  world.deliverLatePut(target, targetBucket, key, "v-old-1", "old-cat-bytes", 1, "GLACIER");
  world.advance(400);

  const observedCodes = [...world.codes];
  const missingCodes = REQUIRED_NAIVE_CODES.filter((code) => !world.codes.has(code));
  return {
    name: "legacy-unfenced-lifecycle-campaign",
    passed: false,
    reproduced: missingCodes.length === 0,
    missingCodes,
    codes: observedCodes.sort(),
    requiredCodes: [...REQUIRED_NAIVE_CODES],
    violations: world.violations,
    events: world.events,
    durationMs: world.atMs,
    finalState: {
      sourceCurrent: bucketOf(world, source, sourceBucket).current.get(key),
      targetCurrent: bucketOf(world, target, targetBucket).current.get(key),
      targetVersions: [...bucketOf(world, target, targetBucket).versions.keys()],
      targetMarkers: [...bucketOf(world, target, targetBucket).markers.keys()],
    },
  };
}
