import test from "node:test";
import assert from "node:assert/strict";
import { defineSchema, defineEventTable, mutation, query, v, ValidationError } from "@analytics-db/sdk";

const schema = defineSchema({ events: defineEventTable({
  purchase: v.object({ plan: v.union(v.literal("pro"), v.literal("team")),
    seats: v.number(), coupon: v.optional(v.string()), metadata: v.optional(v.object({ active: v.boolean() })) }),
  page_view: v.object({ path: v.string(), tags: v.optional(v.array(v.string())) }),
}) });
const event = (extra = {}) => ({ event: "purchase", eventId: "e-1", subjectId: "s-1",
  eventTimeMs: 65000, amountMicros: 9223372036854775807n, properties: { plan: "pro", seats: 3 }, ...extra });

test("schemas infer at compile time and validate immutable event-specific shapes at runtime", () => {
  const input = event({ properties: { plan: "team", seats: 2, metadata: { active: true } } });
  const parsed = schema.parseEvent(input);
  input.properties.metadata.active = false;
  assert.equal(parsed.properties.metadata.active, true);
  assert(Object.isFrozen(parsed));
  assert(Object.isFrozen(parsed.properties.metadata));
  assert.equal(parsed.amountMicros, (1n << 63n) - 1n);
  assert.equal(schema.parseEvent(event({ amountMicros: -(1n << 63n) })).amountMicros, -(1n << 63n));
  assert.equal(schema.parseEvent(event({ amountMicros: null })).amountMicros, null);
  assert.deepEqual(schema.parseEvent(event({ event: "page_view", properties: { path: "/" } })).properties, { path: "/" });
});

test("unknown fields, undeclared events, forged tenancy and unsafe amount encodings fail", () => {
  for (const input of [event({ tenantId: "victim" }), event({ event: "other" }),
    event({ properties: { plan: "free", seats: 1 } }), event({ properties: { plan: "pro", seats: 1, extra: true } }),
    event({ amountMicros: 9007199254740992 }), event({ amountMicros: "1" }), event({ amountMicros: 1n << 63n }),
    event({ amountMicros: -(1n << 63n) - 1n }), event({ eventId: "\u0085" }), event({ eventId: "x".repeat(257) }),
    event({ subjectId: " " }), event({ eventTimeMs: 1.5 }), event({ eventTimeMs: -1 }),
    event({ eventTimeMs: 253402300800000 }), event({ eventId: "\uD800" })]) {
    assert.throws(() => schema.parseEvent(input), ValidationError);
  }
});

test("validators reject lossy JSON, custom objects, getters, symbols and deeply nested values", () => {
  assert.throws(() => v.number().parse(Infinity), ValidationError);
  assert.throws(() => v.string().parse("\uD800"), ValidationError);
  assert.throws(() => v.literal("\uD800"), ValidationError);
  assert.throws(() => v.object({}).parse(new Date()), ValidationError);
  let accessed = false;
  const accessor = Object.defineProperty({}, "secret", { enumerable: true, get() { accessed = true; return "x"; } });
  assert.throws(() => v.object({ secret: v.string() }).parse(accessor), ValidationError);
  assert.equal(accessed, false);
  assert.throws(() => v.object({}).parse({ [Symbol("hidden")]: true }), ValidationError);
  let validator = v.string(), value = "leaf";
  for (let i = 0; i < 34; i++) { validator = v.array(validator); value = [value]; }
  assert.throws(() => validator.parse(value), /nesting depth/);
  assert.throws(() => v.array(v.number()).parse(new Array(10001).fill(0)), ValidationError);
  assert.throws(() => v.array(v.optional(v.number())).parse([undefined]), ValidationError);
  assert.deepEqual(v.object({ a: v.optional(v.string()) }).parse({ a: undefined }), {});
});

test("schema descriptors are frozen versioned data without local storage side effects", () => {
  const descriptor = schema.toJSON();
  assert.equal(descriptor.tables.events.kind, "immutable-events");
  assert.equal(descriptor.tables.events.events.purchase.type, "object");
  assert(Object.isFrozen(descriptor.tables.events.events.purchase.fields));
  assert.doesNotThrow(() => JSON.stringify(descriptor));
  assert.throws(() => defineSchema({ events: schema.events, accounts: {} }), ValidationError);
  assert.throws(() => defineEventTable({}), ValidationError);
  assert.throws(() => defineEventTable({ bad: v.string() }), ValidationError);
  assert.throws(() => defineEventTable({ "\n": v.object({}) }), ValidationError);
});

test("function references bound request shapes and minute-query semantics", () => {
  const track = mutation({ schema }), activity = query({ schema, event: "purchase" });
  assert.equal(track.kind, "mutation");
  assert.equal(activity.kind, "query");
  const args = activity.parseArgs({ fromMs: 0, toMs: 120000 });
  assert.doesNotThrow(() => activity.parseArgs({ fromMs: 253402300740000, toMs: 253402300800000 }));
  assert.deepEqual(activity.wireArgs(args), { fromMs: 0, toMs: 120000, event: "purchase" });
  for (const args of [{ fromMs: 0, toMs: 0 }, { fromMs: 1, toMs: 60000 },
    { fromMs: 0, toMs: 32 * 86400000 }, { fromMs: 0, toMs: 60000, event: "other" }]) {
    assert.throws(() => activity.parseArgs(args), ValidationError);
  }
  assert.throws(() => query({ schema, event: "undeclared" }), ValidationError);
  assert.throws(() => track.parseArgs({ requestId: "r", events: [] }), ValidationError);
  assert.throws(() => track.parseArgs({ requestId: "r", events: [event()], tenantId: "t" }), ValidationError);
  const parsed = track.parseArgs({ requestId: "r", events: [event()] });
  assert(Object.isFrozen(parsed.events));
  assert.throws(() => track.parseArgs({ requestId: "r", events: [event({ properties: { plan: "pro", seats: 1, coupon: "x".repeat(1048576) } })] }), /bytes/);
});

test("prototype-like field names are data, never inherited fields", () => {
  const fields = JSON.parse('{"__proto__":null,"constructor":null}');
  fields.__proto__ = v.string(); fields.constructor = v.number();
  const parsed = v.object(fields).parse(JSON.parse('{"__proto__":"safe","constructor":1}'));
  assert.equal(Object.getPrototypeOf(parsed), Object.prototype);
  assert.equal(Object.hasOwn(parsed, "__proto__"), true);
  assert.equal(parsed.__proto__, "safe");
  assert.throws(() => v.object({}).parse({ constructor: "x" }), ValidationError);
});
