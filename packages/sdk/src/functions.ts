import { defineEventTable, defineSchema } from "./schema.js";
import type { Schema, EventInput } from "./schema.js";
import { identifier, plainObject, v, ValidationError } from "./values.js";
import type { Validator } from "./values.js";
import { boundedJSON, parseReceipt, parseResult } from "./protocol.js";
import type { IngestReceipt, QueryResult } from "./protocol.js";
export { defineEventTable, defineSchema };

export interface FunctionReference<K extends "query" | "mutation", A, R> {
  readonly kind: K;
  readonly path: "/v1/query" | "/v1/ingest";
  readonly parseArgs: (value: unknown) => A;
  readonly wireArgs: (value: A) => unknown;
  readonly parseResult: (value: unknown) => R;
}
export type QueryReference<A = TimeRange, R = QueryResult> = FunctionReference<"query", A, R>;
export type MutationReference<A, R = IngestReceipt> = FunctionReference<"mutation", A, R>;
export type FunctionArgs<F> = F extends { readonly parseArgs: (value: unknown) => infer A } ? A : never;
export type FunctionReturnType<F> = F extends { readonly parseResult: (value: unknown) => infer R } ? R : never;
export interface TimeRange { readonly fromMs: number; readonly toMs: number }
export interface IngestArgs<E> { readonly requestId: string; readonly events: readonly E[] }

/** A typed binding to atomic event ingestion; no local/remote handler execution. */
export function mutation<const E extends Readonly<Record<string, Validator<unknown>>>>(
  { schema }: { readonly schema: Schema<E> },
): MutationReference<IngestArgs<EventInput<E>>> {
  return Object.freeze({ kind: "mutation", path: "/v1/ingest",
    parseArgs(value: unknown): IngestArgs<EventInput<E>> {
      const input = plainObject(value);
      if (Object.keys(input).length !== 2 || !Object.hasOwn(input, "events") || !Object.hasOwn(input, "requestId")) {
        throw new ValidationError("$", "expected requestId and events");
      }
      const requestId = identifier(input.requestId, "$.requestId");
      if (!Array.isArray(input.events) || input.events.length === 0 || input.events.length > 10_000) {
        throw new ValidationError("$.events", "batch needs 1–10000 events");
      }
      const events = Object.freeze(Array.from(input.events, event => schema.parseEvent(event)));
      // Match serde's defaults when checking the independent canonical batch cap.
      boundedJSON(events.map(event => ({ ...event, amountMicros: event.amountMicros ?? null })), 1_048_576);
      return Object.freeze({ requestId, events });
    },
    wireArgs: (args: IngestArgs<EventInput<E>>) => args,
    parseResult: parseReceipt,
  });
}

/** A fixed minute-series query, optionally bound to one declared event name. */
export function query<const E extends Readonly<Record<string, Validator<unknown>>>>({ schema, event }: {
  readonly schema: Schema<E>; readonly event?: keyof E & string;
}): QueryReference {
  if (event !== undefined && !Object.hasOwn(schema.events.events, event)) throw new ValidationError("$.event", "undeclared event");
  const range = v.object({ fromMs: v.timestamp(), toMs: v.number() });
  return Object.freeze({ kind: "query", path: "/v1/query",
    parseArgs(value: unknown): TimeRange {
      const args = range.parse(value);
      if (!Number.isSafeInteger(args.toMs) || args.toMs > 253_402_300_800_000
        || args.fromMs >= args.toMs || args.toMs - args.fromMs > 31 * 86_400_000
        || args.fromMs % 60_000 !== 0 || args.toMs % 60_000 !== 0) {
        throw new ValidationError("$", "range must be nonempty, minute-aligned, and at most 31 days");
      }
      return args;
    },
    wireArgs: (args: TimeRange) => event === undefined ? args : { ...args, event },
    parseResult: parseResult,
  });
}
