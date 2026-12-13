import type { QueryReference, TimeRange } from "./functions.js";
import { ApiError, boundedJSON, decimal, ProtocolError } from "./protocol.js";
import type { QueryResult } from "./protocol.js";
import { plainObject } from "./values.js";

export type SubscriptionStatus = "connecting" | "live" | "reconnecting" | "error" | "closed";
export interface SubscriptionState {
  readonly status: SubscriptionStatus;
  /** Retained while reconnecting; only `live` means connected to the current server. */
  readonly result: QueryResult | undefined;
  readonly error: Error | undefined;
}
export interface SubscriptionOptions {
  readonly reconnect?: boolean;
  readonly minReconnectMs?: number;
  readonly maxReconnectMs?: number;
  readonly connectTimeoutMs?: number;
}
export interface SubscriptionTransport {
  readonly url: string;
  readonly token: (signal: AbortSignal) => Promise<string>;
  readonly webSocket: (url: string) => WebSocket;
  readonly onClose: () => void;
  /** Listener errors are separate from database/protocol errors. */
  readonly onListenerError: (error: unknown) => void;
}

/** One socket and fixed query; immutable snapshots are suitable for external stores. */
export class QuerySubscription<A = TimeRange> {
  #state: SubscriptionState = Object.freeze({ status: "connecting", result: undefined, error: undefined });
  #listeners = new Set<() => void>();
  #socket: WebSocket | undefined;
  #controller: AbortController | undefined;
  #timer: ReturnType<typeof setTimeout> | undefined;
  #deadline: ReturnType<typeof setTimeout> | undefined;
  #generation = 0;
  #attempt = 0;
  #closed = false;
  readonly #query: unknown;
  readonly #options: Required<SubscriptionOptions>;

  constructor(private readonly reference: QueryReference<A>, args: A,
    private readonly transport: SubscriptionTransport, options: SubscriptionOptions = {}) {
    this.#query = reference.wireArgs(reference.parseArgs(args));
    this.#options = { reconnect: options.reconnect ?? true, minReconnectMs: options.minReconnectMs ?? 250,
      maxReconnectMs: options.maxReconnectMs ?? 15_000, connectTimeoutMs: options.connectTimeoutMs ?? 10_000 };
    const o = this.#options;
    if (![o.minReconnectMs, o.maxReconnectMs, o.connectTimeoutMs].every(x => Number.isSafeInteger(x) && x >= 1 && x <= 300_000)
      || o.minReconnectMs > o.maxReconnectMs) throw new RangeError("Invalid subscription limits");
    void this.#connect();
  }

  getSnapshot = (): SubscriptionState => this.#state;
  subscribe = (listener: () => void): (() => void) => {
    if (this.#closed) return () => {};
    this.#listeners.add(listener);
    return () => { this.#listeners.delete(listener); };
  };
  close = (): void => {
    if (this.#closed) return;
    this.#closed = true;
    this.#generation++;
    this.#clearConnection();
    clearTimeout(this.#timer);
    this.#publish("closed", this.#state.result, undefined);
    this.#listeners.clear();
    this.transport.onClose();
  };

  #publish(status: SubscriptionStatus, result: QueryResult | undefined, error: Error | undefined): void {
    this.#state = Object.freeze({ status, result, error });
    for (const listener of [...this.#listeners]) {
      try { listener(); } catch (error) {
        try { this.transport.onListenerError(error); } catch { /* observers cannot break synchronization */ }
      }
    }
  }
  #clearConnection(): void {
    clearTimeout(this.#deadline);
    this.#controller?.abort();
    this.#controller = undefined;
    const socket = this.#socket;
    this.#socket = undefined;
    if (socket && socket.readyState < 2) {
      try { socket.close(1000, "client resync"); } catch { /* connecting socket may reject close */ }
    }
  }
  #failed(generation: number, error: Error, retry: boolean): void {
    if (generation !== this.#generation || this.#closed) return;
    this.#generation++;
    this.#clearConnection();
    if (!retry || !this.#options.reconnect) {
      this.#closed = true;
      this.#publish("error", this.#state.result, error);
      this.#listeners.clear();
      this.transport.onClose();
      return;
    }
    this.#publish("reconnecting", this.#state.result, error);
    if (this.#closed) return;
    const cap = Math.min(this.#options.maxReconnectMs, this.#options.minReconnectMs * 2 ** Math.min(this.#attempt++, 20));
    const delay = Math.max(1, Math.floor(cap * (0.5 + Math.random() * 0.5)));
    this.#timer = setTimeout(() => { void this.#connect(); }, delay);
  }
  async #connect(): Promise<void> {
    if (this.#closed) return;
    const generation = ++this.#generation;
    const controller = new AbortController();
    this.#controller = controller;
    this.#deadline = setTimeout(() => this.#failed(generation,
      new Error("Analytics subscription connection timed out"), true), this.#options.connectTimeoutMs);
    let baseline = false;
    try {
      const token = await this.transport.token(controller.signal);
      if (generation !== this.#generation || this.#closed) return;
      const hello = boundedJSON({ type: "subscribe", protocolVersion: 1, token, query: this.#query }, 8192);
      const socket = this.transport.webSocket(this.transport.url);
      this.#socket = socket;
      socket.addEventListener("open", () => {
        if (generation !== this.#generation || this.#closed) return;
        try { socket.send(hello); }
        catch { this.#failed(generation, new Error("Analytics subscription send failed"), true); }
      });
      socket.addEventListener("message", event => {
        if (generation !== this.#generation || this.#closed) return;
        try {
          if (typeof event.data !== "string" || new TextEncoder().encode(event.data).length > 4 * 1_048_576) throw new ProtocolError();
          const frame = plainObject(JSON.parse(event.data));
          if (frame.protocolVersion !== 1) throw new ProtocolError("Unsupported analytics protocol version");
          if (frame.type === "error") {
            const detail = plainObject(frame.error);
            if (typeof detail.code !== "string" || typeof detail.message !== "string") throw new ProtocolError();
            this.#failed(generation, new ApiError(detail.code, detail.message),
              ["unavailable", "overloaded", "timeout", "deadline_exceeded"].includes(detail.code));
            return;
          }
          let result: QueryResult;
          if (frame.type === "snapshot") {
            if (baseline || frame.reset !== true) throw new ProtocolError();
            result = this.reference.parseResult(frame.result);
            baseline = true;
            this.#attempt = 0;
            clearTimeout(this.#deadline);
          } else {
            if (!baseline || !this.#state.result) throw new ProtocolError("Update arrived before reset snapshot");
            if (frame.type === "update") result = this.reference.parseResult(frame.result);
            else if (frame.type === "advance") result = Object.freeze({ ...this.#state.result, freshThroughCommit: decimal(frame.freshThroughCommit) });
            else throw new ProtocolError();
            if (result.freshThroughCommit < this.#state.result.freshThroughCommit) throw new ProtocolError("Commit visibility regressed within one connection");
          }
          this.#publish("live", result, undefined);
        } catch { this.#failed(generation, new ProtocolError(), false); }
      });
      socket.addEventListener("error", () => this.#failed(generation, new Error("Analytics WebSocket transport failed"), true));
      socket.addEventListener("close", event => this.#failed(generation,
        new Error(`Analytics subscription closed (${event.code})`), ![1002, 1003, 1008, 1009].includes(event.code)));
    } catch {
      this.#failed(generation, new Error("Analytics subscription connection or credential provider failed"), false);
    }
  }
}
