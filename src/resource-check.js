import { BoundedMap, BoundedQueue } from "./bounded.js";
import { S3LifecycleEngine } from "./engine.js";

function expectCapacity(name, operation) {
  try {
    operation();
  } catch (error) {
    return {
      name,
      passed: error.code === "CAPACITY_EXCEEDED",
      code: error.code || error.name,
      detail: error.message,
    };
  }
  return { name, passed: false, code: "CAPACITY_NOT_ENFORCED", detail: "operation exceeded limit without throwing" };
}

export function runResourceCapChecks() {
  const checks = [];

  checks.push(expectCapacity("bounded_map_item_cap", () => {
    const map = new BoundedMap("item-map", { maxItems: 1, maxBytes: 1024 });
    map.put("a", { memoryBytes: 8 });
    map.put("b", { memoryBytes: 8 });
  }));

  checks.push(expectCapacity("bounded_map_byte_cap", () => {
    const map = new BoundedMap("byte-map", { maxItems: 10, maxBytes: 12 });
    map.put("a", { memoryBytes: 8 });
    map.put("b", { memoryBytes: 8 });
  }));

  const byteMap = new BoundedMap("rollback-map", { maxItems: 2, maxBytes: 12 });
  byteMap.put("a", { memoryBytes: 8 });
  let rollbackError = null;
  try {
    byteMap.put("a", { memoryBytes: 20 });
  } catch (error) {
    rollbackError = error;
  }
  checks.push({
    name: "failed_upsert_does_not_mutate_value_or_budget",
    passed: rollbackError?.code === "CAPACITY_EXCEEDED" && byteMap.get("a").memoryBytes === 8 && byteMap.stats().currentBytes === 8,
    code: rollbackError?.code || "STATE_MUTATED_AFTER_REJECTION",
    detail: `currentBytes=${byteMap.stats().currentBytes}; valueBytes=${byteMap.get("a")?.memoryBytes}`,
  });

  checks.push(expectCapacity("bounded_queue_item_and_byte_cap", () => {
    const queue = new BoundedQueue("queue", { maxItems: 1, maxBytes: 1024, sizeFn: (item) => item.memoryBytes });
    queue.push({ id: "a", memoryBytes: 8 });
    queue.push({ id: "b", memoryBytes: 8 });
  }));

  checks.push(expectCapacity("lifecycle_task_store_cap", () => {
    const engine = new S3LifecycleEngine({ limits: { maxLifecycleTasks: 1 } });
    engine.createBucket({ region: "r1", bucket: "b" });
    engine.commitLifecyclePolicy({
      id: "g1", region: "r1", bucket: "b",
      rules: [{ id: "t", prefix: "", action: "TRANSITION", targetStorageClass: "GLACIER", delayMs: 0 }],
    });
    engine.putObject({ region: "r1", bucket: "b", key: "k1", versionId: "v1", content: "a", replicate: false });
    engine.putObject({ region: "r1", bucket: "b", key: "k2", versionId: "v2", content: "b", replicate: false });
    engine.scheduleLifecycleTasks({ region: "r1", bucket: "b", generationId: "g1" });
  }));

  checks.push(expectCapacity("object_version_store_cap", () => {
    const engine = new S3LifecycleEngine({ limits: { maxObjectVersions: 1 } });
    engine.createBucket({ region: "r1", bucket: "b" });
    engine.putObject({ region: "r1", bucket: "b", key: "k", versionId: "v1", content: "a", replicate: false });
    engine.putObject({ region: "r1", bucket: "b", key: "k", versionId: "v2", content: "bb", replicate: false });
  }));

  checks.push(expectCapacity("replication_queue_cap", () => {
    const engine = new S3LifecycleEngine({ limits: { maxReplicationQueue: 1 } });
    engine.createBucket({ region: "r1", bucket: "b" });
    engine.createBucket({ region: "r2", bucket: "target" });
    engine.commitReplicationPolicy({
      id: "crr1", region: "r1", bucket: "b", destinationRegion: "r2", destinationBucket: "target", prefix: "",
    });
    engine.putObject({ region: "r1", bucket: "b", key: "k1", versionId: "v1", content: "a" });
    engine.putObject({ region: "r1", bucket: "b", key: "k2", versionId: "v2", content: "b" });
  }));

  checks.push(expectCapacity("delete_marker_store_cap", () => {
    const engine = new S3LifecycleEngine({ limits: { maxDeleteMarkers: 1 } });
    engine.createBucket({ region: "r1", bucket: "b" });
    engine.createDeleteMarker({ region: "r1", bucket: "b", key: "k", markerId: "dm1", operationId: "op1" });
    engine.createDeleteMarker({ region: "r1", bucket: "b", key: "k", markerId: "dm2", operationId: "op2" });
  }));

  const passed = checks.every((check) => check.passed);
  return { passed, checks };
}
