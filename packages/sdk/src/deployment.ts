import { decimal, ProtocolError } from "./protocol.js";
import { identifier, plainObject, ValidationError } from "./values.js";

export interface DeploymentOptions {
  readonly requestId: string;
  /** 0n for first deployment. Fetch getSchema() before replacing an active schema. */
  readonly expectedVersion: bigint;
}
export interface SchemaReceipt {
  readonly version: bigint;
  readonly commitId: bigint;
  readonly schemaHash: string;
  readonly validatedEvents: number;
  readonly replayed: boolean;
}
export interface DeployedSchema {
  readonly version: bigint;
  readonly commitId: bigint;
  readonly schemaHash: string;
  readonly schema: Readonly<Record<string, unknown>>;
}
export interface SchemaStatus {
  readonly freshThroughCommit: bigint;
  readonly active: DeployedSchema | null;
}

function exact(value: unknown, keys: readonly string[]): Record<string, unknown> {
  const object = plainObject(value);
  if (Object.keys(object).length !== keys.length || keys.some(key => !Object.hasOwn(object, key))) throw new ProtocolError();
  return object;
}
function hash(value: unknown): string {
  if (typeof value !== "string" || !/^[a-f0-9]{64}$/.test(value)) throw new ProtocolError();
  return value;
}
function positive(value: unknown): bigint {
  const parsed = decimal(value);
  if (parsed === 0n) throw new ProtocolError();
  return parsed;
}
function freezeJSON(value: unknown): unknown {
  if (Array.isArray(value)) return Object.freeze(value.map(freezeJSON));
  if (value !== null && typeof value === "object") {
    return Object.freeze(Object.fromEntries(Object.entries(plainObject(value)).map(([key, value]) => [key, freezeJSON(value)])));
  }
  return value;
}

export function deploymentArgs(schema: { toJSON(): Readonly<Record<string, unknown>> }, args: DeploymentOptions): unknown {
  const input = plainObject(args);
  if (Object.keys(input).length !== 2 || !Object.hasOwn(input, "requestId") || !Object.hasOwn(input, "expectedVersion")) {
    throw new ValidationError("$", "expected requestId and expectedVersion");
  }
  identifier(args.requestId, "$.requestId");
  if (typeof args.expectedVersion !== "bigint" || args.expectedVersion < 0n || args.expectedVersion >= 1n << 63n) {
    throw new ValidationError("$.expectedVersion", "expected nonnegative int64 bigint");
  }
  return { requestId: args.requestId, expectedVersion: args.expectedVersion.toString(), schema: schema.toJSON() };
}

export function parseSchemaReceipt(value: unknown): SchemaReceipt {
  const object = exact(value, ["version", "commitId", "schemaHash", "validatedEvents", "replayed"]);
  if (typeof object.validatedEvents !== "number" || !Number.isSafeInteger(object.validatedEvents)
    || object.validatedEvents < 0 || object.validatedEvents > 100_000 || typeof object.replayed !== "boolean") throw new ProtocolError();
  return Object.freeze({ version: positive(object.version), commitId: positive(object.commitId), schemaHash: hash(object.schemaHash),
    validatedEvents: object.validatedEvents, replayed: object.replayed });
}
export function parseSchemaStatus(value: unknown): SchemaStatus {
  const object = exact(value, ["freshThroughCommit", "active"]);
  const head = decimal(object.freshThroughCommit);
  if (object.active === null) return Object.freeze({ freshThroughCommit: head, active: null });
  const active = exact(object.active, ["version", "commitId", "schemaHash", "schema"]);
  const manifest = plainObject(active.schema);
  if (manifest.version !== 1 || !Object.hasOwn(manifest, "tables")) throw new ProtocolError();
  const commitId = positive(active.commitId);
  if (commitId > head) throw new ProtocolError();
  return Object.freeze({ freshThroughCommit: head, active: Object.freeze({ version: positive(active.version), commitId,
    schemaHash: hash(active.schemaHash), schema: freezeJSON(manifest) as Readonly<Record<string, unknown>> }) });
}
