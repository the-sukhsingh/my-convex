import { AnalyticsClient, defineEventTable, defineSchema, mutation, query, v } from "@analytics-db/sdk";
import type { DeploymentOptions, StageReceipt } from "@analytics-db/sdk";

export const schema = defineSchema({
  events: defineEventTable({
    purchase: v.object({ plan: v.union(v.literal("pro"), v.literal("team")), seats: v.number() }),
    page_view: v.object({ path: v.string(), referrer: v.optional(v.string()) }),
  }),
});

// References are ordinary imports; argument/result types flow through the API.
// These bind existing engine operations, rather than uploading JS handlers.
export const api = {
  events: { track: mutation({ schema }) },
  metrics: { purchases: query({ schema, event: "purchase" }), activity: query({ schema }) },
} as const;

/** Run from trusted deployment tooling with a separate tenant-scoped deploy key. */
export async function deployExample(url: string, token: string, options: DeploymentOptions): Promise<StageReceipt> {
  const admin = new AnalyticsClient({ url, token });
  try {
    await admin.stageSchema(schema, options);
    const job = await admin.waitForSchemaStage(options.requestId);
    if (job.state !== "active" || !job.receipt) throw new Error(`Schema deployment ${job.state}: ${job.errorCode}`);
    return job.receipt;
  }
  finally { admin.close(); }
}

/** Pass a read/ingest key from a trusted collector's configuration. */
export async function runExample(url: string, token: string): Promise<void> {
  const client = new AnalyticsClient({ url, token });
  const range = { fromMs: 0, toMs: 120_000 };
  const unsubscribe = client.onUpdate(api.metrics.purchases, range,
    result => console.log("live count:", result.rows[0]?.count ?? 0n),
    error => console.error(error.message));
  try {
    const receipt = await client.mutation(api.events.track, {
      // Persist this ID and identical events for retries after an unknown outcome.
      requestId: "example-purchase-batch-1",
      events: [{ event: "purchase", eventId: "example-purchase-1", subjectId: "user-1",
        eventTimeMs: 65_000, amountMicros: 9_990_000n, properties: { plan: "pro", seats: 1 } }],
    });
    const result = await client.query(api.metrics.purchases, range);
    console.log("committed:", receipt.commitId, "visible:", result.freshThroughCommit);
  } finally {
    unsubscribe();
    client.close();
  }
}
