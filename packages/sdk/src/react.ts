"use client";

import { createContext, createElement, useCallback, useContext, useMemo, useSyncExternalStore } from "react";
import type { ReactNode } from "react";
import type { AnalyticsClient, RequestOptions } from "./client.js";
import type { MutationReference, QueryReference } from "./functions.js";
import { encodeJSON } from "./protocol.js";
import type { QueryResult } from "./protocol.js";
import type { SubscriptionState } from "./subscription.js";

const ClientContext = createContext<AnalyticsClient | undefined>(undefined);
const INITIAL: SubscriptionState = Object.freeze({ status: "connecting", result: undefined, error: undefined });
const SKIPPED = Object.freeze({ status: "skipped" as const, result: undefined, error: undefined });
export type QueryState = SubscriptionState | typeof SKIPPED;

export function AnalyticsProvider({ client, children }: { readonly client: AnalyticsClient; readonly children?: ReactNode }): ReactNode {
  return createElement(ClientContext.Provider, { value: client }, children);
}

export function useAnalyticsClient(): AnalyticsClient {
  const client = useContext(ClientContext);
  if (!client) throw new Error("Analytics hooks require an AnalyticsProvider");
  return client;
}

/** Network effects begin on subscription, never during render or SSR. */
export function useQueryState<A>(reference: QueryReference<A>, args: A | "skip"): QueryState {
  const client = useAnalyticsClient();
  const parsed = args === "skip" ? "skip" : reference.parseArgs(args);
  const key = parsed === "skip" ? "skip" : encodeJSON(parsed);
  const store = useMemo(() => {
    if (parsed === "skip") return { subscribe: (_listener: () => void) => () => {},
      getSnapshot: () => SKIPPED, getServerSnapshot: () => SKIPPED };
    let subscription: ReturnType<typeof client.watchQuery<A>> | undefined;
    const listeners = new Set<() => void>();
    let detach: (() => void) | undefined;
    return {
      subscribe(listener: () => void): () => void {
        listeners.add(listener);
        if (!subscription) {
          subscription = client.watchQuery(reference, parsed);
          detach = subscription.subscribe(() => { for (const notify of [...listeners]) notify(); });
        }
        return () => {
          listeners.delete(listener);
          if (listeners.size === 0) {
            detach?.(); detach = undefined;
            subscription?.close(); subscription = undefined;
          }
        };
      },
      getSnapshot: () => subscription?.getSnapshot() ?? INITIAL,
      getServerSnapshot: () => INITIAL,
    };
    // `key` represents immutable validated argument values, so equal inline
    // objects do not reconnect on every component render.
  }, [client, reference, key]);
  return useSyncExternalStore<QueryState>(store.subscribe, store.getSnapshot, store.getServerSnapshot);
}

/** Undefined while loading/skipped. Reconnecting retains the previous result. */
export function useQuery<A>(reference: QueryReference<A>, args: A | "skip"): QueryResult | undefined {
  const state = useQueryState(reference, args);
  if (state.status === "error") throw state.error;
  return state.result;
}

/** The returned function preserves explicit request IDs and never auto-retries. */
export function useMutation<A, R>(reference: MutationReference<A, R>): (args: A, options?: RequestOptions) => Promise<R> {
  const client = useAnalyticsClient();
  return useCallback((args: A, options?: RequestOptions) => client.mutation(reference, args, options), [client, reference]);
}
