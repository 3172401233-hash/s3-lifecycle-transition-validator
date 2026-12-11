import { CapacityExceeded } from "./errors.js";

export function byteLength(value) {
  if (value === null || value === undefined) return 0;
  if (typeof value === "string") return Buffer.byteLength(value, "utf8");
  if (typeof value === "number" || typeof value === "boolean") return 8;
  if (value instanceof Uint8Array) return value.byteLength;
  if (typeof value?.memoryBytes === "number") return Math.max(0, value.memoryBytes);
  try {
    return Buffer.byteLength(JSON.stringify(value) ?? "", "utf8");
  } catch {
    return 64;
  }
}

export class ResourceBudget {
  constructor(name, maxItems = Number.POSITIVE_INFINITY, maxBytes = Number.POSITIVE_INFINITY) {
    if (!Number.isFinite(maxItems) || maxItems < 0) throw new RangeError("maxItems must be a non-negative finite number");
    if (!Number.isFinite(maxBytes) || maxBytes < 0) throw new RangeError("maxBytes must be a non-negative finite number");
    this.name = name;
    this.maxItems = maxItems;
    this.maxBytes = maxBytes;
    this.currentItems = 0;
    this.currentBytes = 0;
    this.peakItems = 0;
    this.peakBytes = 0;
    this.rejected = 0;
  }

  reserve(items = 1, bytes = 0) {
    if (items < 0 || bytes < 0) throw new RangeError("reservation amounts must be non-negative");
    const nextItems = this.currentItems + items;
    const nextBytes = this.currentBytes + bytes;
    if (nextItems > this.maxItems || nextBytes > this.maxBytes) {
      this.rejected += 1;
      throw new CapacityExceeded({
        resource: this.name,
        requestedItems: items,
        requestedBytes: bytes,
        currentItems: this.currentItems,
        currentBytes: this.currentBytes,
        maxItems: this.maxItems,
        maxBytes: this.maxBytes,
      });
    }
    this.currentItems = nextItems;
    this.currentBytes = nextBytes;
    this.peakItems = Math.max(this.peakItems, this.currentItems);
    this.peakBytes = Math.max(this.peakBytes, this.currentBytes);
  }

  release(items = 1, bytes = 0) {
    this.currentItems = Math.max(0, this.currentItems - items);
    this.currentBytes = Math.max(0, this.currentBytes - bytes);
  }

  snapshot() {
    return {
      name: this.name,
      maxItems: this.maxItems,
      currentItems: this.currentItems,
      maxBytes: this.maxBytes,
      currentBytes: this.currentBytes,
      peakItems: this.peakItems,
      peakBytes: this.peakBytes,
      rejected: this.rejected,
    };
  }
}

export class BoundedMap {
  constructor(name, options = {}) {
    this.name = name;
    this.budget = new ResourceBudget(
      name,
      options.maxItems ?? Number.POSITIVE_INFINITY,
      options.maxBytes ?? Number.POSITIVE_INFINITY,
    );
    this._map = new Map();
    this.sizeFn = options.sizeFn ?? byteLength;
  }

  put(key, value) {
    const size = Math.max(0, Number(this.sizeFn(value)) || 0);
    const existing = this._map.get(key);
    if (existing === undefined) {
      this.budget.reserve(1, size);
    } else {
      const oldSize = Math.max(0, Number(this.sizeFn(existing)) || 0);
      const delta = size - oldSize;
      if (delta > 0) this.budget.reserve(0, delta);
      if (delta < 0) this.budget.release(0, -delta);
    }
    this._map.set(key, value);
    return value;
  }

  get(key, fallback = undefined) {
    return this._map.has(key) ? this._map.get(key) : fallback;
  }

  require(key) {
    if (!this._map.has(key)) throw new Error(`${this.name}: missing key ${String(key)}`);
    return this._map.get(key);
  }

  has(key) {
    return this._map.has(key);
  }

  delete(key) {
    const value = this._map.get(key);
    if (value === undefined) return false;
    const size = Math.max(0, Number(this.sizeFn(value)) || 0);
    this._map.delete(key);
    this.budget.release(1, size);
    return true;
  }

  clear() {
    this._map.clear();
    this.budget.currentItems = 0;
    this.budget.currentBytes = 0;
  }

  get size() {
    return this._map.size;
  }

  keys() {
    return [...this._map.keys()];
  }

  values() {
    return [...this._map.values()];
  }

  entries() {
    return [...this._map.entries()];
  }

  [Symbol.iterator]() {
    return this._map[Symbol.iterator]();
  }

  stats() {
    return this.budget.snapshot();
  }
}

export class BoundedQueue {
  constructor(name, options = {}) {
    this.name = name;
    this.budget = new ResourceBudget(
      name,
      options.maxItems ?? Number.POSITIVE_INFINITY,
      options.maxBytes ?? Number.POSITIVE_INFINITY,
    );
    this._items = [];
    this.sizeFn = options.sizeFn ?? byteLength;
  }

  push(item) {
    const size = Math.max(0, Number(this.sizeFn(item)) || 0);
    this.budget.reserve(1, size);
    this._items.push(item);
    return item;
  }

  pop() {
    const item = this._items.shift();
    if (item === undefined) return undefined;
    this.budget.release(1, Math.max(0, Number(this.sizeFn(item)) || 0));
    return item;
  }

  peek() {
    return this._items[0];
  }

  list() {
    return [...this._items];
  }

  removeMatching(predicate) {
    const index = this._items.findIndex(predicate);
    if (index < 0) return null;
    const [item] = this._items.splice(index, 1);
    this.budget.release(1, Math.max(0, Number(this.sizeFn(item)) || 0));
    return item;
  }

  clear() {
    this._items.length = 0;
    this.budget.currentItems = 0;
    this.budget.currentBytes = 0;
  }

  get length() {
    return this._items.length;
  }

  stats() {
    return this.budget.snapshot();
  }
}

export class BoundedRing {
  constructor(name, maxItems = 4096) {
    if (!Number.isInteger(maxItems) || maxItems <= 0) throw new RangeError("ring capacity must be a positive integer");
    this.name = name;
    this.maxItems = maxItems;
    this._items = [];
    this.discarded = 0;
  }

  append(item) {
    if (this._items.length >= this.maxItems) this.discarded += 1;
    this._items.push(item);
    if (this._items.length > this.maxItems) this._items.shift();
    return item;
  }

  list() {
    return [...this._items];
  }

  get length() {
    return this._items.length;
  }

  stats() {
    return {
      name: this.name,
      maxItems: this.maxItems,
      currentItems: this._items.length,
      discarded: this.discarded,
    };
  }
}

export const DEFAULT_LIMITS = Object.freeze({
  maxBuckets: 64,
  maxKeys: 4096,
  maxKeyStateBytes: 256 * 1024,
  maxPolicyGenerations: 128,
  maxCurrentPointers: 256,
  maxLifecycleTasks: 512,
  maxRestoreRecords: 256,
  maxObjectVersions: 2048,
  maxObjectVersionBytes: 64 * 1024 * 1024,
  maxDeleteMarkers: 1024,
  maxDeleteMarkerBytes: 4 * 1024 * 1024,
  maxTombstones: 4096,
  maxTombstoneBytes: 2 * 1024 * 1024,
  maxReplicationQueue: 1024,
  maxReplicationQueueBytes: 32 * 1024 * 1024,
  maxReplicationQuarantine: 256,
  maxReplicationQuarantineBytes: 2 * 1024 * 1024,
  maxIdempotencyReceipts: 4096,
  maxIdempotencyBytes: 2 * 1024 * 1024,
  maxAuditEvents: 4096,
  convergenceLimitMs: 5000,
  throughputFloorRatio: 0.8,
  p99MaxRatio: 1.15,
});
