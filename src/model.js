import crypto from "node:crypto";

export class VirtualClock {
  constructor(startMs = 0) {
    this.nowMs = startMs;
  }

  now() {
    return this.nowMs;
  }

  advance(ms) {
    if (!Number.isFinite(ms) || ms < 0) throw new RangeError("clock advance must be non-negative");
    this.nowMs += ms;
    return this.nowMs;
  }

  set(ms) {
    this.nowMs = ms;
    return this.nowMs;
  }
}

export function sha256Hex(data) {
  return crypto.createHash("sha256").update(data).digest("hex");
}

export function toBuffer(data) {
  if (Buffer.isBuffer(data)) return Buffer.from(data);
  if (data instanceof Uint8Array) return Buffer.from(data);
  if (typeof data === "string") return Buffer.from(data, "utf8");
  if (data == null) return Buffer.alloc(0);
  throw new TypeError("object content must be a string, Buffer or Uint8Array");
}

export function mulberry32(seed) {
  let state = seed >>> 0;
  return function random() {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export function percentile(samples, ratio) {
  if (samples.length === 0) return 0;
  const ordered = [...samples].sort((a, b) => a - b);
  const index = Math.min(ordered.length - 1, Math.max(0, Math.ceil(ratio * ordered.length) - 1));
  return ordered[index];
}

export function median(values) {
  if (values.length === 0) return 0;
  const ordered = [...values].sort((a, b) => a - b);
  const middle = Math.floor(ordered.length / 2);
  return ordered.length % 2 ? ordered[middle] : (ordered[middle - 1] + ordered[middle]) / 2;
}

export function round(value, digits = 6) {
  const factor = 10 ** digits;
  return Math.round(value * factor) / factor;
}

export function stableJson(value) {
  return JSON.stringify(value, (_key, item) => {
    if (item instanceof Uint8Array) return { __bytes__: item.byteLength, sha256: sha256Hex(item) };
    return item;
  });
}
