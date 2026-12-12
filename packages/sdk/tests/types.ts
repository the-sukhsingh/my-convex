import { AnalyticsClient, type FunctionArgs, type FunctionReturnType, type InferEvent, type Infer, v } from "@analytics-db/sdk";
import { api, schema } from "../../../examples/product-analytics.js";
import { useMutation, useQuery, useQueryState } from "@analytics-db/sdk/react";
import { query } from "@analytics-db/sdk/server";

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false;
type Assert<T extends true> = T;
type Receipt = FunctionReturnType<typeof api.events.track>;
type _CommitIsExact = Assert<Equal<Receipt["commitId"], bigint>>;
type Args = FunctionArgs<typeof api.events.track>;
type _EventNames = Assert<Equal<Args["events"][number]["event"], "purchase" | "page_view">>;
const optional = v.object({ required: v.string(), optional: v.optional(v.number()) });
const valid: Infer<typeof optional> = { required: "x" };
void valid;
// @ts-expect-error required field cannot be omitted
const missing: Infer<typeof optional> = {};
void missing;

function compileOnly(client: AnalyticsClient): void {
  void client.deploySchema(schema, { requestId: "schema-1", expectedVersion: 0n });
  void client.stageSchema(schema, { requestId: "background-1", expectedVersion: 0n });
  void client.waitForSchemaStage("background-1").then(job => {
    const rows: bigint = job.validatedEvents;
    const commit: bigint | undefined = job.receipt?.commitId;
    void rows; void commit;
  });
  // @ts-expect-error stage expected versions require bigint
  void client.stageSchema(schema, { requestId: "background-1", expectedVersion: 0 });
  void client.getSchema().then(status => { const version: bigint | undefined = status.active?.version; void version; });
  // @ts-expect-error schema versions are bigint, never numbers
  void client.deploySchema(schema, { requestId: "schema-1", expectedVersion: 0 });
  // @ts-expect-error deployment cannot choose the credential's tenant
  void client.deploySchema(schema, { requestId: "schema-1", expectedVersion: 0n, tenantId: "victim" });
  const event: InferEvent<typeof schema> = { event: "purchase", eventId: "e", subjectId: "s",
    eventTimeMs: 65000, properties: { plan: "pro", seats: 1 }, amountMicros: 9223372036854775807n };
  void client.mutation(api.events.track, { requestId: "r", events: [event] });
  // @ts-expect-error event name narrows the properties union
  const bad: InferEvent<typeof schema> = { ...event, properties: { path: "/" } };
  void bad;
  // @ts-expect-error amounts must be bigint, never potentially unsafe numbers
  void client.mutation(api.events.track, { requestId: "r", events: [{ ...event, amountMicros: 9007199254740992 }] });
  // @ts-expect-error tenant identity is never a mutation argument
  void client.mutation(api.events.track, { requestId: "r", events: [event], tenantId: "victim" });
  // @ts-expect-error request ID is required to preserve explicit retry identity
  void client.mutation(api.events.track, { events: [event] });
  // @ts-expect-error a query cannot be passed to mutation
  void client.mutation(api.metrics.purchases, { fromMs: 0, toMs: 60000 });
  // @ts-expect-error a mutation cannot be passed to query
  void client.query(api.events.track, { requestId: "r", events: [event] });
  // @ts-expect-error fixed query references do not allow overriding the event
  void client.query(api.metrics.purchases, { fromMs: 0, toMs: 60000, event: "page_view" });
  // @ts-expect-error query event filters must exist in the schema
  query({ schema, event: "unknown" });
  void client.query(api.metrics.purchases, { fromMs: 0, toMs: 60000 }).then(result => {
    const count: bigint | undefined = result.rows[0]?.count;
    void count;
    // @ts-expect-error aggregate precision is not represented by number
    const unsafe: number = result.freshThroughCommit;
    void unsafe;
  });
}
void compileOnly;

function HookTypeChecks(): void {
  const track = useMutation(api.events.track);
  void track({ requestId: "r", events: [{ event: "page_view", eventId: "e", subjectId: "s", eventTimeMs: 1, properties: { path: "/" } }] });
  // @ts-expect-error hook arguments retain event property typing
  void track({ requestId: "r", events: [{ event: "purchase", eventId: "e", subjectId: "s", eventTimeMs: 1, properties: { path: "/" } }] });
  const result = useQuery(api.metrics.purchases, { fromMs: 0, toMs: 60000 });
  const count: bigint | undefined = result?.rows[0]?.count;
  void count;
  useQuery(api.metrics.purchases, "skip");
  useQueryState(api.metrics.purchases, "skip");
  // @ts-expect-error query hooks reject mutation references
  useQuery(api.events.track, { requestId: "r", events: [] });
}
void HookTypeChecks;
