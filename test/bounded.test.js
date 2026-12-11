import test from "node:test";
import assert from "node:assert/strict";
import { BoundedMap, BoundedQueue, BoundedRing, ResourceBudget, byteLength } from "../src/bounded.js";
import { CapacityExceeded } from "../src/errors.js";

test("ResourceBudget enforces item and byte limits", () => {
  const budget = new ResourceBudget("test", 2, 100);
  budget.reserve(1, 40);
  budget.reserve(1, 50);
  assert.equal(budget.currentItems, 2);
  assert.equal(budget.currentBytes, 90);
  assert.throws(() => budget.reserve(1, 1), CapacityExceeded);
  budget.release(1, 50);
  budget.reserve(1, 50);
  assert.equal(budget.currentItems, 2);
});

test("BoundedMap rejects new entries and byte overflow", () => {
  const map = new BoundedMap("items", { maxItems: 1, maxBytes: 1024 });
  map.put("a", { memoryBytes: 8 });
  assert.throws(() => map.put("b", { memoryBytes: 8 }), CapacityExceeded);
  assert.equal(map.has("b"), false);

  const bytes = new BoundedMap("bytes", { maxItems: 10, maxBytes: 12 });
  bytes.put("a", { memoryBytes: 8 });
  assert.throws(() => bytes.put("b", { memoryBytes: 8 }), CapacityExceeded);
  assert.equal(bytes.stats().currentBytes, 8);
});

test("failed upsert keeps old value and accounting", () => {
  const map = new BoundedMap("upsert", { maxItems: 1, maxBytes: 12 });
  map.put("a", { memoryBytes: 8 });
  assert.throws(() => map.put("a", { memoryBytes: 20 }), CapacityExceeded);
  assert.equal(map.get("a").memoryBytes, 8);
  assert.equal(map.stats().currentBytes, 8);
  map.put("a", { memoryBytes: 4 });
  assert.equal(map.stats().currentBytes, 4);
});

test("BoundedQueue enforces count and bytes and supports removal", () => {
  const queue = new BoundedQueue("queue", { maxItems: 2, maxBytes: 100, sizeFn: (item) => item.bytes });
  queue.push({ id: "a", bytes: 10 });
  queue.push({ id: "b", bytes: 20 });
  assert.throws(() => queue.push({ id: "c", bytes: 30 }), CapacityExceeded);
  const removed = queue.removeMatching((item) => item.id === "b");
  assert.equal(removed.id, "b");
  assert.equal(queue.stats().currentItems, 1);
  assert.equal(queue.stats().currentBytes, 10);
  assert.equal(queue.pop().id, "a");
  assert.equal(queue.length, 0);
});

test("BoundedRing is a fixed trace ring", () => {
  const ring = new BoundedRing("events", 3);
  for (let index = 0; index < 5; index += 1) ring.append({ index });
  assert.equal(ring.length, 3);
  assert.equal(ring.discarded, 2);
  assert.deepEqual(ring.list().map((event) => event.index), [2, 3, 4]);
});

test("byteLength understands strings, buffers and accounted objects", () => {
  assert.equal(byteLength("abc"), 3);
  assert.equal(byteLength(Buffer.from("abcd")), 4);
  assert.equal(byteLength({ memoryBytes: 42 }), 42);
});
