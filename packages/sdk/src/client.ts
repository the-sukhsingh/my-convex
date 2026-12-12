import type { MutationReference, QueryReference } from "./functions.js";
import { ApiError, boundedJSON, ProtocolError, TransportError } from "./protocol.js";
import type { QueryResult } from "./protocol.js";
import { QuerySubscription } from "./subscription.js";
import type { SubscriptionOptions } from "./subscription.js";
import { plainObject, ValidationError } from "./values.js";

export interface ClientOptions {
  readonly url: string;
  readonly token: string | (() => string | Promise<string>);
  readonly fetch?: typeof globalThis.fetch;
  readonly webSocket?: (url: string) => WebSocket;
  readonly timeoutMs?: number;
  readonly onListenerError?: (error: unknown) => void;
}
export interface RequestOptions { readonly signal?: AbortSignal }

export class AnalyticsClient {
  readonly #url: URL;
  readonly #options: ClientOptions;
  #closed = false;
  #requests = new Set<AbortController>();
  #subscriptions = new Set<{ close: () => void }>();

  constructor(options: ClientOptions) {
    this.#url = new URL(options.url);
    if (!["http:", "https:"].includes(this.#url.protocol) || this.#url.username || this.#url.password
      || this.#url.search || this.#url.hash) throw new TypeError("Use an HTTP(S) server URL without credentials, query, or fragment");
    if (options.timeoutMs !== undefined && (!Number.isSafeInteger(options.timeoutMs) || options.timeoutMs < 1 || options.timeoutMs > 300_000)) {
      throw new RangeError("timeoutMs must be 1–300000");
    }
    this.#url.pathname = this.#url.pathname.replace(/\/$/, "") + "/";
    this.#options = Object.freeze({ ...options });
  }

  query<A, R>(reference: QueryReference<A, R>, args: A, options: RequestOptions = {}): Promise<R> {
    if (reference.kind !== "query" || reference.path !== "/v1/query") throw new TypeError("Expected a query reference");
    return this.#request(reference, args, options);
  }
  mutation<A, R>(reference: MutationReference<A, R>, args: A, options: RequestOptions = {}): Promise<R> {
    if (reference.kind !== "mutation" || reference.path !== "/v1/ingest") throw new TypeError("Expected a mutation reference");
    return this.#request(reference, args, options);
  }
  watchQuery<A>(reference: QueryReference<A>, args: A, options: SubscriptionOptions = {}): QuerySubscription<A> {
    this.#assertOpen();
    if (reference.kind !== "query" || reference.path !== "/v1/query") throw new TypeError("Expected a query reference");
    const url = this.#endpoint("/v1/subscribe");
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
    const subscription = new QuerySubscription(reference, args, {
      url: url.href,
      token: signal => this.#token(signal),
      webSocket: this.#options.webSocket ?? (url => new WebSocket(url)),
      onClose: () => { this.#subscriptions.delete(subscription); },
      onListenerError: this.#options.onListenerError ?? (() => {}),
    }, options);
    this.#subscriptions.add(subscription);
    return subscription;
  }
  /** Convex-style convenience listener. Unsubscribe closes its socket. */
  onUpdate<A>(reference: QueryReference<A>, args: A, listener: (result: QueryResult) => void,
    onError?: (error: Error) => void): () => void {
    const subscription = this.watchQuery(reference, args);
    subscription.subscribe(() => {
      const state = subscription.getSnapshot();
      if (state.status === "live" && state.result) listener(state.result);
      else if (state.error) onError?.(state.error);
    });
    return subscription.close;
  }
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    for (const request of this.#requests) request.abort();
    for (const subscription of [...this.#subscriptions]) subscription.close();
  }
  #assertOpen(): void { if (this.#closed) throw new Error("Analytics client is closed"); }
  #endpoint(path: string): URL { return new URL(path.slice(1), this.#url); }

  async #token(signal: AbortSignal): Promise<string> {
    signal.throwIfAborted();
    let aborted: (() => void) | undefined;
    const cancellation = new Promise<never>((_resolve, reject) => {
      aborted = () => reject(new Error("Analytics request cancelled"));
      signal.addEventListener("abort", aborted, { once: true });
    });
    let token: unknown;
    try {
      token = await Promise.race([Promise.resolve().then(() =>
        typeof this.#options.token === "string" ? this.#options.token : this.#options.token()), cancellation]);
    } catch {
      throw new Error("Analytics credential provider failed or was cancelled");
    } finally {
      if (aborted) signal.removeEventListener("abort", aborted);
    }
    if (typeof token !== "string" || !/^[\x21-\x7E]{32,256}$/.test(token)) throw new ValidationError("$.token", "invalid API key format");
    return token;
  }

  async #request<A, R>(reference: QueryReference<A, R> | MutationReference<A, R>, args: A, options: RequestOptions): Promise<R> {
    this.#assertOpen();
    // Snapshot and encode before awaiting credentials. Never retry with mutated input.
    const body = boundedJSON(reference.wireArgs(reference.parseArgs(args)), 1_048_576);
    const controller = new AbortController();
    this.#requests.add(controller);
    const abort = () => controller.abort();
    options.signal?.addEventListener("abort", abort, { once: true });
    if (options.signal?.aborted) controller.abort();
    const timer = setTimeout(abort, this.#options.timeoutMs ?? 15_000);
    let sent = false;
    try {
      const token = await this.#token(controller.signal);
      controller.signal.throwIfAborted();
      sent = true;
      const response = await (this.#options.fetch ?? globalThis.fetch)(this.#endpoint(reference.path), {
        method: "POST", headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
        body, signal: controller.signal, redirect: "error", credentials: "omit", cache: "no-store",
      });
      const data = await readJSON(response);
      if (!response.ok) {
        const error = plainObject(plainObject(data).error);
        if (typeof error.code !== "string" || typeof error.message !== "string") throw new ProtocolError();
        const retry = response.headers.get("retry-after");
        const retryAfterMs = retry !== null && /^\d{1,6}$/.test(retry) ? Number(retry) * 1000 : undefined;
        throw new ApiError(error.code, error.message, response.status, retryAfterMs);
      }
      return reference.parseResult(data);
    } catch (error) {
      if (error instanceof ApiError) throw error;
      if (error instanceof ValidationError && !sent) throw error;
      // No raw transport/provider error: it may contain request headers or the key.
      throw new TransportError(error instanceof ProtocolError ? error.message : "Analytics request failed or was cancelled",
        sent && reference.kind === "mutation");
    } finally {
      clearTimeout(timer);
      options.signal?.removeEventListener("abort", abort);
      this.#requests.delete(controller);
    }
  }
}

async function readJSON(response: Response): Promise<unknown> {
  if (!response.body) throw new ProtocolError();
  const reader = response.body.getReader();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let length = 0, text = "";
  try {
    for (;;) {
      const chunk = await reader.read();
      if (chunk.done) break;
      length += chunk.value.length;
      if (length > 4 * 1_048_576) throw new ProtocolError("Analytics response exceeds 4 MiB");
      text += decoder.decode(chunk.value, { stream: true });
    }
    text += decoder.decode();
    return JSON.parse(text) as unknown;
  } catch {
    throw new ProtocolError();
  } finally {
    try { await reader.cancel(); } catch { /* network already closed */ }
    reader.releaseLock();
  }
}
