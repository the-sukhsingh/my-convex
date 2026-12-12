import { identifier, plainObject, ValidationError } from "./values.js";

export interface TimeseriesRow {
  readonly bucketStartMs: number;
  readonly event: string;
  readonly count: bigint;
  readonly totalAmountMicros: bigint;
}
export interface QueryResult {
  readonly freshThroughCommit: bigint;
  readonly rows: readonly TimeseriesRow[];
}
export interface IngestReceipt {
  readonly commitId: bigint;
  readonly inserted: number;
  readonly duplicates: number;
  readonly replayed: boolean;
}

export class ProtocolError extends Error {
  constructor(message = "Invalid analytics server response") { super(message); this.name = "ProtocolError"; }
}

export class ApiError extends Error {
  constructor(public readonly code: string, message: string,
    public readonly status?: number, public readonly retryAfterMs?: number) {
    super(message); this.name = "ApiError";
  }
  get outcomeUnknown(): boolean { return this.status === 504 || (this.status !== undefined && this.status >= 500); }
}

export class TransportError extends Error {
  constructor(message: string, public readonly outcomeUnknown: boolean) {
    super(message); this.name = "TransportError";
  }
}

function exact(value: unknown, keys: readonly string[]): Record<string, unknown> {
  const record = plainObject(value);
  if (Object.keys(record).length !== keys.length || keys.some(key => !Object.hasOwn(record, key))) throw new ProtocolError();
  return record;
}

export function decimal(value: unknown, signed = false, bits = 63): bigint {
  if (typeof value !== "string" || value.length > 40 || !(signed ? /^(0|-?[1-9]\d*)$/ : /^(0|[1-9]\d*)$/).test(value)) throw new ProtocolError();
  const number = BigInt(value);
  if (number < (signed ? -(1n << BigInt(bits - 1)) : 0n)
    || number >= (1n << BigInt(signed ? bits - 1 : bits))) throw new ProtocolError();
  return number;
}

export function parseResult(value: unknown): QueryResult {
  try {
    const object = exact(value, ["freshThroughCommit", "rows"]);
    if (!Array.isArray(object.rows) || object.rows.length > 10_000) throw new ProtocolError();
    let previous: TimeseriesRow | undefined;
    const rows = object.rows.map(value => {
      const row = exact(value, ["bucketStartMs", "event", "count", "totalAmountMicros"]);
      if (typeof row.bucketStartMs !== "number" || !Number.isSafeInteger(row.bucketStartMs)
        || row.bucketStartMs < 0 || row.bucketStartMs > 253_402_300_799_999 || row.bucketStartMs % 60_000 !== 0
        || typeof row.event !== "string") throw new ProtocolError();
      const parsed = Object.freeze({ bucketStartMs: row.bucketStartMs, event: row.event,
        count: decimal(row.count), totalAmountMicros: decimal(row.totalAmountMicros, true, 128) });
      identifier(parsed.event);
      // Server orders UTF-8 names; JS UTF-16 ordering differs for astral characters.
      if (previous && (parsed.bucketStartMs < previous.bucketStartMs
        || (parsed.bucketStartMs === previous.bucketStartMs && compareUtf8(parsed.event, previous.event) <= 0))) throw new ProtocolError();
      previous = parsed;
      return parsed;
    });
    return Object.freeze({ freshThroughCommit: decimal(object.freshThroughCommit), rows: Object.freeze(rows) });
  } catch (error) {
    if (error instanceof ValidationError) throw new ProtocolError();
    throw error;
  }
}

function compareUtf8(a: string, b: string): number {
  const left = new TextEncoder().encode(a), right = new TextEncoder().encode(b);
  for (let i = 0; i < Math.min(left.length, right.length); i++) {
    if (left[i] !== right[i]) return left[i]! - right[i]!;
  }
  return left.length - right.length;
}

export function parseReceipt(value: unknown): IngestReceipt {
  try {
    const receipt = exact(value, ["commitId", "inserted", "duplicates", "replayed"]);
    if (typeof receipt.inserted !== "number" || typeof receipt.duplicates !== "number"
      || !Number.isInteger(receipt.inserted) || !Number.isInteger(receipt.duplicates)
      || receipt.inserted < 0 || receipt.duplicates < 0 || receipt.inserted + receipt.duplicates > 10_000
      || typeof receipt.replayed !== "boolean") throw new ProtocolError();
    return Object.freeze({ commitId: decimal(receipt.commitId), inserted: receipt.inserted,
      duplicates: receipt.duplicates, replayed: receipt.replayed });
  } catch (error) {
    if (error instanceof ValidationError) throw new ProtocolError();
    throw error;
  }
}

/** BigInts are explicit exact decimal strings; undefined is never silently null. */
export function encodeJSON(value: unknown): string {
  return JSON.stringify(value, (_key, item: unknown) => {
    if (item === undefined || typeof item === "function" || typeof item === "symbol") throw new ValidationError("$", "value is not JSON encodable");
    return typeof item === "bigint" ? item.toString() : item;
  });
}

export function boundedJSON(value: unknown, bytes: number): string {
  const text = encodeJSON(value);
  if (new TextEncoder().encode(text).length > bytes) throw new ValidationError("$", `payload exceeds ${bytes} bytes`);
  return text;
}
