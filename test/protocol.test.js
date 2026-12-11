import test from "node:test";
import assert from "node:assert/strict";
import { runCanonicalCampaign } from "../src/scenario.js";
import { S3LifecycleEngine } from "../src/engine.js";
import { VirtualClock } from "../src/model.js";
import { FenceRejected } from "../src/errors.js";

test("canonical campaign passes all independent invariants and blocks every stale channel", () => {
  const campaign = runCanonicalCampaign({ seed: 81796 });
  assert.equal(campaign.passed, true, campaign.verification.violations.map((v) => v.message).join("\n"));
  assert.equal(campaign.verification.ok, true);
  assert.deepEqual(campaign.missingBlocked, []);
  assert.equal(campaign.convergenceMs, 1200);
  assert.ok(campaign.convergenceMs <= 5000);
  assert.deepEqual(campaign.finalState.quarantinedEntries.map((entry) => entry.code), ["REPLICATION_STALE_AFTER_TOMBSTONE"]);
  assert.deepEqual(campaign.finalState.sourceMarkers, ["dm-new-1"]);
  assert.deepEqual(campaign.finalState.targetMarkers, ["dm-new-1"]);
  assert.equal(campaign.finalState.sourceKey.currentVersionId, "dm-new-1");
  assert.equal(campaign.finalState.targetKey.currentVersionId, "dm-new-1");
});

test("old transition command is fenced by restore epoch and cannot rearchive", () => {
  const clock = new VirtualClock(0);
  const engine = new S3LifecycleEngine({ clock });
  engine.createBucket({ region: "r1", bucket: "b" });
  const policy = engine.commitLifecyclePolicy({
    id: "g1", region: "r1", bucket: "b",
    rules: [{ id: "t", prefix: "", action: "TRANSITION", targetStorageClass: "GLACIER", delayMs: 0 }],
  });
  engine.putObject({ region: "r1", bucket: "b", key: "k", versionId: "v1", content: "data", replicate: false });
  const tasks = engine.scheduleLifecycleTasks({ region: "r1", bucket: "b", generationId: policy.id, atMs: 0 });
  engine.runDueLifecycleTasks({ atMs: 0 });
  const task = tasks[0];
  engine.restoreObject({ region: "r1", bucket: "b", key: "k", versionId: "v1", requestId: "r1" });
  engine.completeRestore("rs-r1");
  assert.throws(() => engine.executeTransitionCommand({
    taskId: task.taskId, commandId: "old", expectedRestoreEpoch: 0,
  }), (error) => error instanceof FenceRejected && error.code === "STALE_TRANSITION_AFTER_RESTORE");
  const version = engine.versions.get("r1:b:k:v1");
  assert.equal(version.state, "RESTORED");
  assert.equal(version.storageClass, "RESTORED_STANDARD");
});

test("old rule generation cannot act on a re-PUT new version", () => {
  const engine = new S3LifecycleEngine();
  engine.createBucket({ region: "r1", bucket: "b" });
  engine.commitLifecyclePolicy({
    id: "g1", region: "r1", bucket: "b",
    rules: [{ id: "old", prefix: "", action: "TRANSITION", targetStorageClass: "GLACIER", delayMs: 1000 }],
  });
  engine.putObject({ region: "r1", bucket: "b", key: "k", versionId: "v-old", content: "old", replicate: false });
  engine.commitLifecyclePolicy({
    id: "g2", region: "r1", bucket: "b",
    rules: [{ id: "new", prefix: "", action: "TRANSITION", targetStorageClass: "STANDARD_IA", delayMs: 1000 }],
  });
  engine.putObject({ region: "r1", bucket: "b", key: "k", versionId: "v-new", content: "new", replicate: false });
  assert.throws(() => engine.applyLegacyRuleToKey({
    region: "r1", bucket: "b", key: "k", ruleGenerationId: "g1",
  }), (error) => error.code === "RULE_GENERATION_VERSION_MISMATCH");
  const current = engine.versions.get("r1:b:k:v-new");
  assert.equal(current.ruleGenerationId, "g2");
  assert.equal(current.storageClass, "STANDARD");
});

test("replica region cannot delete an origin delete marker", () => {
  const engine = new S3LifecycleEngine();
  engine.createBucket({ region: "us", bucket: "source" });
  engine.createBucket({ region: "eu", bucket: "replica" });
  engine.createDeleteMarker({ region: "eu", bucket: "replica", key: "k", markerId: "dm1", operationId: "rep-dm", originRegion: "us" });
  assert.throws(() => engine.deleteObject({
    region: "eu", bucket: "replica", key: "k", versionId: "dm1", operationId: "stale", actorRegion: "eu",
  }), (error) => error.code === "CROSS_REGION_DELETE_NOT_AUTHORIZED");
  assert.ok(engine.markers.has("eu:replica:k:dm1"));
});

test("duplicate restore and delete marker requests are idempotent", () => {
  const engine = new S3LifecycleEngine();
  engine.createBucket({ region: "r", bucket: "b" });
  engine.putObject({ region: "r", bucket: "b", key: "k", versionId: "v", content: "x", replicate: false });
  const firstRestore = engine.restoreObject({ region: "r", bucket: "b", key: "k", versionId: "v", requestId: "req" });
  const secondRestore = engine.restoreObject({ region: "r", bucket: "b", key: "k", versionId: "v", requestId: "req" });
  assert.equal(firstRestore.replayed, false);
  assert.equal(secondRestore.replayed, true);
  assert.equal(engine.restores.size, 1);

  const firstMarker = engine.createDeleteMarker({ region: "r", bucket: "b", key: "k", markerId: "dm", operationId: "op" });
  const secondMarker = engine.createDeleteMarker({ region: "r", bucket: "b", key: "k", markerId: "dm", operationId: "op" });
  assert.equal(firstMarker.replayed, false);
  assert.equal(secondMarker.replayed, true);
  assert.equal(engine.markers.size, 1);
});

test("same-region old rule generation cannot delete a newer delete marker", () => {
  const clock = new VirtualClock(0);
  const engine = new S3LifecycleEngine({ clock });
  engine.createBucket({ region: "r", bucket: "b" });
  engine.commitLifecyclePolicy({
    id: "g-old", region: "r", bucket: "b",
    rules: [{ id: "rule", prefix: "", action: "EXPIRE_DELETE_MARKER", delayMs: 0 }],
  });
  clock.advance(2_000);
  engine.createDeleteMarker({ region: "r", bucket: "b", key: "k", markerId: "dm-new", operationId: "del-new" });
  assert.throws(() => engine.deleteObject({
    region: "r", bucket: "b", key: "k", versionId: "dm-new",
    operationId: "old-rule-delete", ruleGenerationId: "g-old",
  }), (error) => error.code === "STALE_RULE_TARGETS_NEWER_VERSION");
  assert.ok(engine.markers.has("r:b:k:dm-new"));
});
