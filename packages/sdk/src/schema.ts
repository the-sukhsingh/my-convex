import { identifier, plainObject, v, ValidationError } from "./values.js";
import type { Infer, Validator } from "./values.js";

export interface EventTable<E extends Readonly<Record<string, Validator<unknown>>>> {
  readonly events: E;
}

/** Keys are event names; each validator describes that event's properties. */
export function defineEventTable<const E extends Readonly<Record<string, Validator<unknown>>>>(events: E): EventTable<E> {
  plainObject(events);
  if (Object.keys(events).length === 0) throw new ValidationError("$", "declare at least one event");
  for (const [name, field] of Object.entries(events)) {
    identifier(name, "$.events");
    // Event properties are always objects on the wire, even for an empty shape.
    if (field.description.type !== "object") throw new ValidationError(`$.events.${name}`, "properties need v.object(...)");
  }
  return Object.freeze({ events: Object.freeze({ ...events }) });
}

export type EventInput<E extends Readonly<Record<string, Validator<unknown>>>> = {
  [K in keyof E & string]: Readonly<{
    event: K;
    eventId: string;
    subjectId: string;
    eventTimeMs: number;
    amountMicros?: bigint | null;
    properties: Infer<E[K]>;
  }>
}[keyof E & string];

export interface Schema<E extends Readonly<Record<string, Validator<unknown>>>> {
  readonly events: EventTable<E>;
  parseEvent(value: unknown): EventInput<E>;
  /** Informational artifact only; version 1 does not deploy/enforce this catalog. */
  toJSON(): Readonly<Record<string, unknown>>;
}
export type InferEvent<S extends { parseEvent(value: unknown): unknown }> = ReturnType<S["parseEvent"]>;

/** Version 1 has one immutable physical event table, named `events`. */
export function defineSchema<const E extends Readonly<Record<string, Validator<unknown>>>>(
  tables: { readonly events: EventTable<E> },
): Schema<E> {
  const object = plainObject(tables);
  if (Object.keys(object).length !== 1 || !Object.hasOwn(object, "events")) {
    throw new ValidationError("$", "version 1 supports only the events table");
  }
  const table = defineEventTable(tables.events.events);
  const envelope = v.object({ event: v.string(), eventId: v.string(), subjectId: v.string(),
    eventTimeMs: v.timestamp(), amountMicros: v.optional(v.union(v.int64(), v.null())) });
  const descriptor = Object.freeze({ version: 1, tables: Object.freeze({ events: Object.freeze({
    kind: "immutable-events", events: Object.freeze(Object.fromEntries(
      Object.entries(table.events).map(([key, field]) => [key, field.description]))),
  }) }) });
  return Object.freeze({ events: table,
    parseEvent(value: unknown): EventInput<E> {
      const input = plainObject(value);
      const { properties, ...rest } = input;
      const parsed = envelope.parse(rest);
      identifier(parsed.event, "$.event");
      identifier(parsed.eventId, "$.eventId");
      identifier(parsed.subjectId, "$.subjectId");
      if (!Object.hasOwn(table.events, parsed.event)) throw new ValidationError("$.event", "undeclared event");
      const field = table.events[parsed.event]!;
      const validated = field._parse(properties, "$.properties", 0);
      return Object.freeze({ ...parsed, properties: validated }) as EventInput<E>;
    },
    toJSON: () => descriptor,
  });
}
