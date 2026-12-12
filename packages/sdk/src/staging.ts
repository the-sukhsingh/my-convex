import { decimal, ProtocolError, TransportError } from "./protocol.js";
import { identifier, plainObject } from "./values.js";

export interface StageReceipt {
  readonly version: bigint;
  readonly commitId: bigint;
  readonly schemaHash: string;
  readonly validatedEvents: bigint;
}
export interface SchemaStage {
  readonly requestId: string;
  readonly state: "validating" | "active" | "failed" | "cancelled";
  readonly baselineCommit: bigint;
  readonly validatedEvents: bigint;
  readonly validatedBytes: bigint;
  readonly schemaHash: string;
  readonly errorCode: string | null;
  readonly receipt: StageReceipt | null;
}
export interface StageWaitOptions {
  readonly signal?: AbortSignal;
  readonly pollIntervalMs?: number;
}
function exact(value: unknown, keys: readonly string[]): Record<string, unknown> {
  const object = plainObject(value);
  if (Object.keys(object).length !== keys.length || keys.some(key => !Object.hasOwn(object, key))) throw new ProtocolError();
  return object;
}
export function parseSchemaStage(value: unknown, expectedId?: string): SchemaStage {
  const object = exact(value, ["requestId", "state", "baselineCommit", "validatedEvents", "validatedBytes", "schemaHash", "errorCode", "receipt"]);
  const requestId = identifier(object.requestId);
  if (expectedId !== undefined && requestId !== expectedId) throw new ProtocolError("Staged deployment response identity mismatch");
  if (!["validating", "active", "failed", "cancelled"].includes(String(object.state))
    || typeof object.schemaHash !== "string" || !/^[a-f0-9]{64}$/.test(object.schemaHash)
    || !(object.errorCode === null || (typeof object.errorCode === "string" && /^[a-z_]{1,64}$/.test(object.errorCode)))) throw new ProtocolError();
  const state = object.state as SchemaStage["state"];
  const baselineCommit = decimal(object.baselineCommit), validatedEvents = decimal(object.validatedEvents), validatedBytes = decimal(object.validatedBytes);
  let receipt: StageReceipt | null = null;
  if (state === "active") {
    const active = exact(object.receipt, ["version", "commitId", "schemaHash", "validatedEvents"]);
    const version = decimal(active.version), commitId = decimal(active.commitId);
    if (version === 0n || commitId <= baselineCommit || active.schemaHash !== object.schemaHash
      || decimal(active.validatedEvents) !== validatedEvents || object.errorCode !== null) throw new ProtocolError();
    receipt = Object.freeze({ version, commitId, schemaHash: object.schemaHash, validatedEvents });
  } else if (object.receipt !== null || (state === "validating" ? object.errorCode !== null : object.errorCode === null)) {
    throw new ProtocolError();
  }
  return Object.freeze({ requestId, state, baselineCommit, validatedEvents, validatedBytes,
    schemaHash: object.schemaHash, errorCode: object.errorCode, receipt });
}

export function pollDelay(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const abort = () => { clearTimeout(timer); signal?.removeEventListener("abort", abort);
      reject(new TransportError("Schema wait cancelled; server job remains unchanged", false)); };
    const timer = setTimeout(() => { signal?.removeEventListener("abort", abort); resolve(); }, ms);
    signal?.addEventListener("abort", abort, { once: true });
    if (signal?.aborted) abort();
  });
}
