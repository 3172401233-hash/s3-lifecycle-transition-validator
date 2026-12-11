import { sha256Hex, toBuffer } from "./model.js";

export const LIFECYCLE_ACTIONS = Object.freeze({
  TRANSITION: "TRANSITION",
  EXPIRE_VERSION: "EXPIRE_VERSION",
  EXPIRE_DELETE_MARKER: "EXPIRE_DELETE_MARKER",
});

export const TASK_STATUS = Object.freeze({
  PENDING: "PENDING",
  READY: "READY",
  RUNNING: "RUNNING",
  SUCCEEDED: "SUCCEEDED",
  FAILED: "FAILED",
  CANCELLED: "CANCELLED",
  FENCED: "FENCED",
});

export class KeyState {
  constructor({ region, bucket, key, sequence = 0, currentKind = null, currentVersionId = null, updatedAtMs = 0 }) {
    this.region = region;
    this.bucket = bucket;
    this.key = key;
    this.sequence = sequence;
    this.currentKind = currentKind;
    this.currentVersionId = currentVersionId;
    this.updatedAtMs = updatedAtMs;
  }

  get storageKey() {
    return `${this.region}:${this.bucket}:${this.key}`;
  }

  get memoryBytes() {
    return 160 + this.region.length * 2 + this.bucket.length * 2 + this.key.length * 2;
  }
}

export class ObjectVersion {
  constructor(input) {
    this.versionId = input.versionId;
    this.region = input.region;
    this.bucket = input.bucket;
    this.key = input.key;
    this.kind = "OBJECT";
    this.content = toBuffer(input.content ?? Buffer.alloc(0));
    this.size = this.content.byteLength;
    this.sha256 = input.sha256 ?? sha256Hex(this.content);
    this.contentType = input.contentType || "application/octet-stream";
    this.storageClass = input.storageClass || "STANDARD";
    this.state = input.state || "ONLINE";
    this.putSequence = input.putSequence || 0;
    this.createdAtMs = input.createdAtMs || 0;
    this.storageEpoch = input.storageEpoch || 1;
    this.restoreEpoch = input.restoreEpoch || 0;
    this.restoreRecordId = input.restoreRecordId || null;
    this.ruleGenerationId = input.ruleGenerationId || null;
    this.bindingToken = input.bindingToken || null;
    this.originRegion = input.originRegion || this.region;
    this.replicated = Boolean(input.replicated);
    this.transitionRecordIds = input.transitionRecordIds || [];
    this.metadata = input.metadata || {};
  }

  get storageKey() {
    return `${this.region}:${this.bucket}:${this.key}:${this.versionId}`;
  }

  get memoryBytes() {
    const metadata = {
      versionId: this.versionId, region: this.region, bucket: this.bucket, key: this.key,
      contentType: this.contentType, storageClass: this.storageClass, state: this.state,
      putSequence: this.putSequence, storageEpoch: this.storageEpoch, restoreEpoch: this.restoreEpoch,
      ruleGenerationId: this.ruleGenerationId, bindingToken: this.bindingToken,
      originRegion: this.originRegion, replicated: this.replicated,
      transitionRecordIds: this.transitionRecordIds, metadata: this.metadata, sha256: this.sha256,
    };
    return 256 + this.content.byteLength + Buffer.byteLength(JSON.stringify(metadata), "utf8");
  }

  toPublic() {
    return {
      ...this,
      content: Buffer.from(this.content),
      transitionRecordIds: [...this.transitionRecordIds],
      metadata: { ...this.metadata },
    };
  }
}

export class DeleteMarker {
  constructor(input) {
    this.id = input.id;
    this.kind = "DELETE_MARKER";
    this.region = input.region;
    this.bucket = input.bucket;
    this.key = input.key;
    this.operationId = input.operationId;
    this.sequence = input.sequence || 0;
    this.createdAtMs = input.createdAtMs || 0;
    this.originRegion = input.originRegion || input.region;
    this.originBucket = input.originBucket || input.bucket;
    this.state = input.state || "ACTIVE";
    this.replicated = Boolean(input.replicated);
    this.replicationGenerationId = input.replicationGenerationId || null;
  }

  get storageKey() {
    return `${this.region}:${this.bucket}:${this.key}:${this.id}`;
  }

  get memoryBytes() {
    return 256 + Buffer.byteLength(JSON.stringify({ ...this }), "utf8");
  }
}

export class LifecycleRule {
  constructor(input) {
    this.id = input.id || `rule-${Math.random().toString(36).slice(2, 8)}`;
    this.prefix = input.prefix || "";
    this.action = input.action;
    this.targetStorageClass = input.targetStorageClass || "GLACIER";
    this.delayMs = Math.max(0, Number(input.delayMs) || 0);
    if (!Object.values(LIFECYCLE_ACTIONS).includes(this.action)) {
      throw new Error(`Unsupported lifecycle action: ${String(this.action)}`);
    }
  }

  matches(key) {
    return this.prefix === "" || key.startsWith(this.prefix);
  }
}

export class LifecycleGeneration {
  constructor(input) {
    this.id = input.id;
    this.generation = input.generation;
    this.region = input.region;
    this.bucket = input.bucket;
    this.rules = input.rules.map((rule) => new LifecycleRule(rule));
    this.committedAtMs = input.committedAtMs || 0;
    this.operationId = input.operationId || `policy-${this.id}`;
  }

  get scopeKey() {
    return `${this.region}:${this.bucket}`;
  }

  get memoryBytes() {
    return 192 + Buffer.byteLength(JSON.stringify({ ...this, rules: this.rules }), "utf8");
  }
}

export class ReplicationGeneration {
  constructor(input) {
    this.id = input.id;
    this.generation = input.generation;
    this.region = input.region;
    this.bucket = input.bucket;
    this.destinationRegion = input.destinationRegion;
    this.destinationBucket = input.destinationBucket;
    this.prefix = input.prefix || "";
    this.replicateDeleteMarkers = input.replicateDeleteMarkers !== false;
    this.committedAtMs = input.committedAtMs || 0;
    this.operationId = input.operationId || `crr-${this.id}`;
  }

  get scopeKey() {
    return `${this.region}:${this.bucket}`;
  }

  matches(key) {
    return this.prefix === "" || key.startsWith(this.prefix);
  }

  get memoryBytes() {
    return 256 + Buffer.byteLength(JSON.stringify(this), "utf8");
  }
}

export class LifecycleTask {
  constructor(input) {
    this.taskId = input.taskId;
    this.idempotencyKey = input.idempotencyKey;
    this.region = input.region;
    this.bucket = input.bucket;
    this.key = input.key;
    this.versionId = input.versionId;
    this.ruleGenerationId = input.ruleGenerationId;
    this.ruleGenerationNumber = input.ruleGenerationNumber;
    this.action = input.action;
    this.targetStorageClass = input.targetStorageClass || null;
    this.status = input.status || TASK_STATUS.PENDING;
    this.createdAtMs = input.createdAtMs || 0;
    this.dueAtMs = input.dueAtMs || 0;
    this.startedAtMs = null;
    this.finishedAtMs = null;
    this.attempts = 0;
    this.restoreEpochAtCreation = input.restoreEpochAtCreation || 0;
    this.storageEpochAtCreation = input.storageEpochAtCreation || 1;
    this.fenceToken = input.fenceToken || `lf-${this.taskId}`;
    this.result = null;
    this.error = null;
  }

  get storageKey() {
    return `${this.region}:${this.bucket}:${this.key}:${this.versionId}`;
  }

  get memoryBytes() {
    return 320 + Buffer.byteLength(JSON.stringify({ ...this }), "utf8");
  }
}

export class RestoreRecord {
  constructor(input) {
    this.restoreId = input.restoreId;
    this.requestId = input.requestId;
    this.region = input.region;
    this.bucket = input.bucket;
    this.key = input.key;
    this.versionId = input.versionId;
    this.state = input.state || "RESTORING";
    this.days = input.days || 1;
    this.restoreEpoch = input.restoreEpoch || 1;
    this.requestedAtMs = input.requestedAtMs || 0;
    this.completedAtMs = null;
  }

  get memoryBytes() {
    return 224 + Buffer.byteLength(JSON.stringify(this), "utf8");
  }
}

export class Tombstone {
  constructor(input) {
    this.id = input.id;
    this.region = input.region;
    this.bucket = input.bucket;
    this.key = input.key;
    this.versionId = input.versionId;
    this.kind = input.kind || "OBJECT_VERSION";
    this.reason = input.reason;
    this.operationId = input.operationId;
    this.sequence = input.sequence || 0;
    this.atMs = input.atMs || 0;
    this.originRegion = input.originRegion || input.region;
    this.ruleGenerationId = input.ruleGenerationId || null;
  }

  get storageKey() {
    return `${this.region}:${this.bucket}:${this.key}:${this.versionId}`;
  }

  get memoryBytes() {
    return 224 + Buffer.byteLength(JSON.stringify(this), "utf8");
  }
}

export class ReplicationEntry {
  constructor(input) {
    this.entryId = input.entryId;
    this.kind = input.kind;
    this.sourceRegion = input.sourceRegion;
    this.sourceBucket = input.sourceBucket;
    this.destinationRegion = input.destinationRegion;
    this.destinationBucket = input.destinationBucket;
    this.key = input.key;
    this.versionId = input.versionId;
    this.sequence = input.sequence || 0;
    this.replicationGenerationId = input.replicationGenerationId || null;
    this.notBeforeMs = input.notBeforeMs || 0;
    this.createdAtMs = input.createdAtMs || 0;
    this.storageClass = input.storageClass || null;
    this.payload = input.payload ? toBuffer(input.payload) : null;
    this.sha256 = input.sha256 ?? (this.payload ? sha256Hex(this.payload) : null);
  }

  get memoryBytes() {
    const metadata = {
      entryId: this.entryId, kind: this.kind, sourceRegion: this.sourceRegion, sourceBucket: this.sourceBucket,
      destinationRegion: this.destinationRegion, destinationBucket: this.destinationBucket, key: this.key,
      versionId: this.versionId, sequence: this.sequence, replicationGenerationId: this.replicationGenerationId,
      notBeforeMs: this.notBeforeMs, createdAtMs: this.createdAtMs, storageClass: this.storageClass, sha256: this.sha256,
    };
    return 512 + (this.payload?.byteLength || 0) + Buffer.byteLength(JSON.stringify(metadata), "utf8");
  }
}
