// Thin async NDJSON client over the daemon's private 0600 Unix domain socket.
// Handles UUID request/response correlation, byte-safe partial-line framing up to
// MAX_IPC_LINE_BYTES, write backpressure, server ping/pong heartbeats, and reconnect backoff.

import { randomUUID } from "node:crypto";
import type { Socket } from "bun";
import { MAX_IPC_LINE_BYTES } from "../env.ts";
import {
	type IpcClientRequest,
	type IpcErrorCode,
	type IpcServerMessage,
	type LeaseRevokedEvent,
	type PongNotice,
	type PushEvent,
	type StatusUpdateEvent,
	isRecord,
} from "../protocol.ts";

export type IpcClientErrorCode = IpcErrorCode | "disconnected" | "timeout" | "protocol_error";

export class IpcClientError extends Error {
	constructor(
		readonly code: IpcClientErrorCode,
		message: string,
		readonly details?: Record<string, unknown>,
	) {
		super(message);
		this.name = "IpcClientError";
	}
}

export interface DaemonIpcClientOptions {
	socketPath: string;
	requestTimeoutMs?: number;
	reconnectBaseMs?: number;
	reconnectMaxMs?: number;
	autoReconnect?: boolean;
	onConnect?: () => void | Promise<void>;
	onDisconnect?: (reason: string) => void;
	onPush?: (event: PushEvent) => void;
	onLeaseRevoked?: (event: LeaseRevokedEvent) => void;
	onStatusUpdate?: (event: StatusUpdateEvent) => void;
	onError?: (err: Error) => void;
}

interface PendingRequest {
	resolve: (data: unknown) => void;
	reject: (err: Error) => void;
	timer: NodeJS.Timeout;
}

const DEFAULT_REQUEST_TIMEOUT_MS = 15_000;
const DEFAULT_RECONNECT_BASE_MS = 1_000;
const DEFAULT_RECONNECT_MAX_MS = 30_000;

export class DaemonIpcClient {
	readonly socketPath: string;
	readonly #requestTimeoutMs: number;
	readonly #reconnectBaseMs: number;
	readonly #reconnectMaxMs: number;
	readonly #autoReconnect: boolean;
	readonly #opts: DaemonIpcClientOptions;

	#socket: Socket<undefined> | null = null;
	#connecting: Promise<void> | null = null;
	#closed = false;
	#started = false;
	#attempt = 0;
	#reconnectTimer: NodeJS.Timeout | null = null;
	#readBuf: Buffer<ArrayBufferLike> = Buffer.alloc(0);
	#writeQueue: Buffer<ArrayBufferLike>[] = [];
	readonly #pending = new Map<string, PendingRequest>();

	constructor(options: DaemonIpcClientOptions) {
		this.socketPath = options.socketPath;
		this.#requestTimeoutMs = options.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
		this.#reconnectBaseMs = options.reconnectBaseMs ?? DEFAULT_RECONNECT_BASE_MS;
		this.#reconnectMaxMs = options.reconnectMaxMs ?? DEFAULT_RECONNECT_MAX_MS;
		this.#autoReconnect = options.autoReconnect ?? true;
		this.#opts = options;
	}

	get connected(): boolean {
		return this.#socket !== null && !this.#closed;
	}

	get closed(): boolean {
		return this.#closed;
	}

	/** Starts the connection loop (auto-reconnecting on drop while open). */
	start(): void {
		if (this.#closed) return;
		this.#started = true;
		if (this.#socket || this.#connecting) return;
		void this.connect().catch(() => {
			// connect() already triggers reconnect backoff when autoReconnect is enabled.
		});
	}

	/** Connects once (or joins an in-flight connect attempt). */
	connect(): Promise<void> {
		if (this.#closed) {
			return Promise.reject(new IpcClientError("disconnected", "IPC client is closed"));
		}
		if (this.#socket) return Promise.resolve();
		if (this.#connecting) return this.#connecting;

		this.#clearReconnectTimer();
		const attemptPromise = this.#openSocket();
		this.#connecting = attemptPromise;
		void attemptPromise.finally(() => {
			if (this.#connecting === attemptPromise) this.#connecting = null;
		});
		return attemptPromise;
	}

	/** Immediately resets backoff, closes any existing socket, and opens a fresh connection. */
	triggerReconnect(): void {
		if (this.#closed) return;
		this.#started = true;
		this.#attempt = 0;
		this.#clearReconnectTimer();
		const existing = this.#socket;
		if (existing) {
			this.#socket = null;
			this.#readBuf = Buffer.alloc(0);
			this.#writeQueue = [];
			this.#rejectAllPending(new IpcClientError("disconnected", "IPC reconnecting"));
			try {
				existing.end();
			} catch {
				// ignore socket close races
			}
		}
		void this.connect().catch(() => {
			// backoff scheduled by connect failure
		});
	}

	/** Permanently stops reconnects, rejects pending requests, and closes the socket. */
	close(): void {
		if (this.#closed) return;
		this.#closed = true;
		this.#started = false;
		this.#clearReconnectTimer();
		const sock = this.#socket;
		this.#socket = null;
		this.#readBuf = Buffer.alloc(0);
		this.#writeQueue = [];
		this.#rejectAllPending(new IpcClientError("disconnected", "IPC client closed"));
		if (sock) {
			try {
				sock.end();
			} catch {
				// ignore socket close races
			}
		}
	}

	/** Sends a typed request and resolves with `data`, or rejects with `IpcClientError`. */
	request<TRes>(
		payload: Omit<IpcClientRequest, "id"> & Record<string, unknown>,
		timeoutMs: number = this.#requestTimeoutMs,
	): Promise<TRes> {
		if (this.#closed || !this.#socket) {
			return Promise.reject(new IpcClientError("disconnected", "Not connected to omp-mattermostd"));
		}
		const id = randomUUID();
		const frame = `${JSON.stringify({ ...payload, id })}\n`;
		const bytes = Buffer.from(frame, "utf8");
		if (bytes.byteLength > MAX_IPC_LINE_BYTES) {
			return Promise.reject(
				new IpcClientError(
					"protocol_error",
					`IPC request frame exceeds ${MAX_IPC_LINE_BYTES} bytes (${bytes.byteLength} bytes)`,
				),
			);
		}
		const { promise, resolve, reject } = Promise.withResolvers<TRes>();
		const timer = setTimeout(() => {
			if (!this.#pending.delete(id)) return;
			reject(new IpcClientError("timeout", `IPC request "${String(payload.type)}" timed out after ${timeoutMs}ms`));
		}, timeoutMs);
		this.#pending.set(id, {
			resolve: data => resolve(data as TRes),
			reject,
			timer,
		});
		try {
			this.#enqueueBytes(bytes);
		} catch (err) {
			const pending = this.#pending.get(id);
			if (pending) {
				clearTimeout(pending.timer);
				this.#pending.delete(id);
			}
			reject(err instanceof Error ? err : new IpcClientError("disconnected", String(err)));
		}
		return promise;
	}

	/** Sends a fire-and-forget client notice (e.g. `pong`). */
	sendNotice(notice: PongNotice): void {
		if (this.#closed || !this.#socket) return;
		const bytes = Buffer.from(`${JSON.stringify(notice)}\n`, "utf8");
		if (bytes.byteLength > MAX_IPC_LINE_BYTES) return;
		try {
			this.#enqueueBytes(bytes);
		} catch {
			// connection drop will be handled by close/error callbacks
		}
	}

	async #openSocket(): Promise<void> {
		const deferred = Promise.withResolvers<void>();
		let settled = false;
		const finishOk = (): void => {
			if (settled) return;
			settled = true;
			deferred.resolve();
		};
		const finishErr = (err: Error): void => {
			if (settled) return;
			settled = true;
			deferred.reject(err);
		};

		try {
			const sock = await Bun.connect({
				unix: this.socketPath,
				socket: {
					open: s => {
						if (this.#closed) {
							try {
								s.end();
							} catch {}
							finishErr(new IpcClientError("disconnected", "IPC client closed during connect"));
							return;
						}
						this.#socket = s;
						this.#readBuf = Buffer.alloc(0);
						this.#writeQueue = [];
						this.#attempt = 0;
						finishOk();
						try {
							const res = this.#opts.onConnect?.();
							if (res && typeof (res as Promise<void>).catch === "function") {
								void (res as Promise<void>).catch(err => {
									this.#opts.onError?.(err instanceof Error ? err : new Error(String(err)));
								});
							}
						} catch (err) {
							this.#opts.onError?.(err instanceof Error ? err : new Error(String(err)));
						}
					},
					data: (s, chunk) => {
						if (s !== this.#socket || this.#closed) return;
						this.#onData(Buffer.from(chunk));
					},
					drain: s => {
						if (s !== this.#socket || this.#closed) return;
						this.#flushWrites();
					},
					close: s => {
						if (s !== this.#socket) return;
						this.#handleDrop("socket closed");
					},
					error: (s, err) => {
						if (s !== this.#socket) return;
						this.#opts.onError?.(err);
						this.#handleDrop(err.message || "socket error");
					},
					connectError: (_s, err) => {
						const wrapped = new IpcClientError("disconnected", `Failed to connect to ${this.socketPath}: ${err.message}`);
						finishErr(wrapped);
						this.#scheduleReconnectIfNeeded();
					},
				},
			});
			// If Bun.connect resolved before `open` callback (or synchronously after), ensure settled.
			if (!this.#closed && !this.#socket) {
				this.#socket = sock;
				this.#attempt = 0;
				finishOk();
			}
		} catch (err) {
			const message = err instanceof Error ? err.message : String(err);
			const wrapped = new IpcClientError("disconnected", `Failed to connect to ${this.socketPath}: ${message}`);
			finishErr(wrapped);
			this.#scheduleReconnectIfNeeded();
		}

		return deferred.promise;
	}

	#enqueueBytes(bytes: Buffer<ArrayBufferLike>): void {
		const sock = this.#socket;
		if (!sock) throw new IpcClientError("disconnected", "Socket not connected");
		if (this.#writeQueue.length > 0) {
			this.#writeQueue.push(bytes);
			return;
		}
		const written = sock.write(bytes);
		if (written < bytes.byteLength) {
			this.#writeQueue.push(bytes.subarray(written));
		}
	}

	#flushWrites(): void {
		const sock = this.#socket;
		if (!sock) return;
		while (this.#writeQueue.length > 0) {
			const next = this.#writeQueue[0]!;
			const written = sock.write(next);
			if (written < next.byteLength) {
				this.#writeQueue[0] = next.subarray(written);
				return;
			}
			this.#writeQueue.shift();
		}
	}

	#onData(chunk: Buffer<ArrayBufferLike>): void {
		this.#readBuf = this.#readBuf.byteLength === 0 ? chunk : Buffer.concat([this.#readBuf, chunk]);

		while (true) {
			const nl = this.#readBuf.indexOf(0x0a);
			if (nl === -1) {
				if (this.#readBuf.byteLength > MAX_IPC_LINE_BYTES) {
					const err = new IpcClientError(
						"protocol_error",
						`Inbound IPC frame exceeded ${MAX_IPC_LINE_BYTES} bytes without newline`,
					);
					this.#opts.onError?.(err);
					this.#forceDrop("oversized inbound frame");
				}
				return;
			}
			const lineBytes = this.#readBuf.subarray(0, nl);
			this.#readBuf = this.#readBuf.subarray(nl + 1);
			if (lineBytes.byteLength > MAX_IPC_LINE_BYTES) {
				const err = new IpcClientError(
					"protocol_error",
					`Inbound IPC frame exceeded ${MAX_IPC_LINE_BYTES} bytes (${lineBytes.byteLength} bytes)`,
				);
				this.#opts.onError?.(err);
				this.#forceDrop("oversized inbound frame");
				return;
			}
			const raw = lineBytes.toString("utf8").trim();
			if (!raw) continue;
			let parsed: unknown;
			try {
				parsed = JSON.parse(raw);
			} catch (err) {
				this.#opts.onError?.(
					new IpcClientError("protocol_error", `Malformed JSON from daemon: ${(err as Error).message}`),
				);
				continue;
			}
			this.#dispatchMessage(parsed);
		}
	}

	#dispatchMessage(raw: unknown): void {
		if (!isRecord(raw)) return;
		const msg = raw as unknown as IpcServerMessage;

		// Server push events carry a string `type` and no `ok` boolean.
		if ("type" in msg && typeof msg.type === "string" && !("ok" in msg)) {
			if (msg.type === "ping" && typeof msg.seq === "number") {
				this.sendNotice({ type: "pong", seq: msg.seq });
				return;
			}
			if (msg.type === "push") {
				this.#opts.onPush?.(msg);
				return;
			}
			if (msg.type === "lease_revoked") {
				this.#opts.onLeaseRevoked?.(msg);
				return;
			}
			if (msg.type === "status_update") {
				this.#opts.onStatusUpdate?.(msg);
				return;
			}
			return;
		}

		// Correlated RPC response.
		if ("id" in msg && typeof msg.id === "string" && "ok" in msg && typeof msg.ok === "boolean") {
			const pending = this.#pending.get(msg.id);
			if (!pending) return;
			clearTimeout(pending.timer);
			this.#pending.delete(msg.id);
			if (msg.ok) {
				pending.resolve(msg.data);
			} else {
				const code = msg.error?.code ?? "internal_error";
				const message = msg.error?.message ?? "Unknown daemon error";
				pending.reject(new IpcClientError(code, message, msg.error?.details));
			}
		}
	}

	#forceDrop(reason: string): void {
		const sock = this.#socket;
		this.#handleDrop(reason);
		if (sock) {
			try {
				sock.end();
			} catch {}
		}
	}

	#handleDrop(reason: string): void {
		const hadSocket = this.#socket !== null;
		this.#socket = null;
		this.#readBuf = Buffer.alloc(0);
		this.#writeQueue = [];
		this.#rejectAllPending(new IpcClientError("disconnected", `IPC disconnected: ${reason}`));
		if (hadSocket && !this.#closed) {
			this.#opts.onDisconnect?.(reason);
		}
		this.#scheduleReconnectIfNeeded();
	}

	#rejectAllPending(err: Error): void {
		for (const pending of this.#pending.values()) {
			clearTimeout(pending.timer);
			pending.reject(err);
		}
		this.#pending.clear();
	}

	#clearReconnectTimer(): void {
		if (this.#reconnectTimer !== null) {
			clearTimeout(this.#reconnectTimer);
			this.#reconnectTimer = null;
		}
	}

	#scheduleReconnectIfNeeded(): void {
		if (this.#closed || !this.#started || !this.#autoReconnect || this.#reconnectTimer !== null) return;
		const exp = Math.min(this.#reconnectMaxMs, this.#reconnectBaseMs * 2 ** Math.min(this.#attempt, 10));
		this.#attempt++;
		const jitter = exp * (0.85 + Math.random() * 0.3);
		const delayMs = Math.max(50, Math.round(jitter));
		this.#reconnectTimer = setTimeout(() => {
			this.#reconnectTimer = null;
			if (this.#closed || !this.#started || this.#socket || this.#connecting) return;
			void this.connect().catch(() => {
				// failure reschedules via connectError / catch
			});
		}, delayMs);
	}
}
