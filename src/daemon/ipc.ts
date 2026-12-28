// Private 0600 Unix domain socket NDJSON IPC server with exclusive per-agent lease arbitration,
// M1 liveness ping/pong without timer reverts, M6 eligibility enforcement, and C4 hello reconciliation.

import { randomUUID } from "node:crypto";
import { chmodSync, lstatSync, mkdirSync, unlinkSync } from "node:fs";
import { createConnection } from "node:net";
import { dirname } from "node:path";
import type { Socket, UnixSocketListener } from "bun";
import { IPC_PROTOCOL_VERSION, MAX_IPC_LINE_BYTES } from "../env.ts";
import {
	type AckOkData,
	type AgentStatusSnapshot,
	type ByeOkData,
	type ChannelStatusSnapshot,
	type ChannelsOkData,
	type DaemonDefaults,
	type DeliveryBatch,
	type DownloadFileOkData,
	evaluateEligibility,
	FILE_ID_RE,
	type HelloOkData,
	type HelloRequest,
	type HeldOkData,
	type IpcClientMessage,
	type IpcClientRequest,
	type IpcErrorCode,
	type IpcErrorPayload,
	type IpcServerMessage,
	isRecord,
	type LeaseHolderInfo,
	type NackOkData,
	normalizeAgentKind,
	type PingOkData,
	type PolicyOkData,
	type PostAttachmentInput,
	type PostOkData,
	type PullOkData,
	type PullOverflowOkData,
	type ReadOkData,
	type ReconcileDeliveryRef,
	type ReconnectOkData,
	type SessionMode,
	type StatusOkData,
	type WakePolicy,
} from "../protocol.ts";

export class IpcError extends Error {
	readonly code: IpcErrorCode;
	readonly details?: Record<string, unknown>;

	constructor(code: IpcErrorCode, message: string, details?: Record<string, unknown>) {
		super(message);
		this.name = "IpcError";
		this.code = code;
		this.details = details;
	}

	toPayload(): IpcErrorPayload {
		return this.details ? { code: this.code, message: this.message, details: this.details } : { code: this.code, message: this.message };
	}
}

export interface LeaseSnapshot {
	role: "active" | "standby" | "none";
	holder?: LeaseHolderInfo;
}

export interface IpcAgentTarget {
	readonly agentId: string;
	readonly profilePath: string;
	readonly username: string;
	readonly userId: string;
	readonly defaults: DaemonDefaults;
	getStatus(lease: LeaseSnapshot): AgentStatusSnapshot;
	getChannelStatuses(): ChannelStatusSnapshot[];
	reconcileOnHello(
		heldDeliveries: readonly ReconcileDeliveryRef[],
		persistedDeliveries: readonly ReconcileDeliveryRef[],
	): { acked: number; reAdopted: number };
	pull(options: { maxPosts?: number; includeMuted?: boolean; reason: "backlog" | "sync" }): DeliveryBatch | null;
	pullOverflow(deliveryId: string, cursor?: number, maxPosts?: number, maxBytes?: number): PullOverflowOkData | null;
	ack(deliveryId: string): number;
	nack(deliveryId: string, reason?: string): number;
	held(deliveryId: string): number;
	revertInFlight(): number;
	hasInFlight(): boolean;
	onLeaseAcquired(): void;
	onLeaseReleased(): void;
	onPostAcked(): void;
	onPostNacked?(): void;
	post(params: {
		channel?: string;
		message: string;
		rootId?: string;
		replyToPostId?: string;
		attachments?: readonly PostAttachmentInput[];
	}): Promise<PostOkData>;
	reply(params: { postId: string; channel?: string; message: string }): Promise<PostOkData>;
	read(params: {
		channel?: string;
		rootId?: string;
		limit?: number;
		before?: string;
		after?: string;
		unreadOnly?: boolean;
	}): Promise<ReadOkData>;
	downloadFile(fileId: string): Promise<DownloadFileOkData>;
	updatePolicy(params: {
		channel?: string;
		wake?: WakePolicy;
		muted?: boolean;
		resetBreaker?: boolean;
	}): PolicyOkData;
	reconnect(): void;
}

export interface AgentEligibilityPreview {
	canonicalProfilePath: string;
	allowSubagentPresence: boolean;
	allowHeadless: boolean;
}

export interface IpcBackend {
	canonicalizeProfilePath(profilePath: string): string;
	/**
	 * Checks whether `profilePath` has an existing supervisor or valid sidecar without mutating
	 * `registry.json` yet, so refused clients never auto-register a profile.
	 */
	previewAgentForHello(profilePath: string): AgentEligibilityPreview;
	/**
	 * Returns the supervised agent for `canonicalProfilePath`, auto-registering a valid `0600`
	 * sidecar into `registry.json` and starting its supervisor if not yet running.
	 */
	ensureAgentForHello(canonicalProfilePath: string): Promise<IpcAgentTarget>;
	findAgentByProfilePath(profilePath: string): IpcAgentTarget | null;
	findAgentById(agentId: string): IpcAgentTarget | null;
	getFirstAgent(): IpcAgentTarget | null;
	getDaemonUptimeMs(): number;
	getSupervisedAgentCount(): number;
	getDefaultHeartbeat(): { ipcHeartbeatMs: number; ipcPongTimeoutMs: number };
	isProcessAlive?(pid: number): boolean;
	onLog?: (level: "info" | "warn" | "error", msg: string) => void;
}

interface ClientConn {
	readonly connId: string;
	readonly socket: Socket<ClientConn>;
	buffer: Buffer;
	writeQueue: Buffer[];
	closed: boolean;
	agentId: string | null;
	leaseId: string | null;
	role: "active" | "standby" | "none";
	sessionId: string | null;
	pid: number | null;
	pingSeq: number;
	awaitingPongSeq: number | null;
	heartbeatTimer: Timer | null;
	pongTimer: Timer | null;
}

interface ActiveLease {
	leaseId: string;
	agentId: string;
	profilePath: string;
	sessionId: string;
	pid: number;
	since: number;
	conn: ClientConn;
	target: IpcAgentTarget;
}

interface ReloadLeaseHold {
	sessionId: string;
	pid: number;
	since: number;
	conn: ClientConn;
	expiresAt: number;
}

/** Grace window preserving the active lease holder during `SIGHUP` `config_reloaded` re-handshake. */
const RELOAD_LEASE_HOLD_MS = 5_000;

const VALID_MODES: Record<SessionMode, true> = { tui: true, rpc: true, json: true, print: true };
const VALID_WAKE_POLICIES: Record<WakePolicy, true> = { all: true, mentions: true, muted: true };

function defaultIsProcessAlive(pid: number): boolean {
	if (!Number.isInteger(pid) || pid <= 0) return false;
	try {
		process.kill(pid, 0);
		return true;
	} catch (err) {
		const code = (err as NodeJS.ErrnoException).code;
		// EPERM means the PID exists (owned by another user); ESRCH means dead.
		return code === "EPERM";
	}
}

/**
 * Probes an existing Unix socket path via connect before unlinking.
 * Returns `true` if a live listener accepted the connection (caller MUST NOT unlink).
 */
export function probeUnixSocketAlive(socketPath: string, timeoutMs = 400): Promise<boolean> {
	const { promise, resolve } = Promise.withResolvers<boolean>();
	let settled = false;
	const sock = createConnection({ path: socketPath });
	const finish = (alive: boolean): void => {
		if (settled) return;
		settled = true;
		clearTimeout(timer);
		try {
			sock.destroy();
		} catch {
			// ignore
		}
		resolve(alive);
	};
	const timer = setTimeout(() => finish(true), timeoutMs);
	sock.once("connect", () => finish(true));
	sock.once("error", () => finish(false));
	return promise;
}

function parseReconcileRefs(raw: unknown): ReconcileDeliveryRef[] {
	if (!Array.isArray(raw)) return [];
	const out: ReconcileDeliveryRef[] = [];
	for (const item of raw) {
		if (!item || typeof item !== "object" || !("deliveryId" in item)) continue;
		const deliveryId = item.deliveryId;
		if (typeof deliveryId !== "string" || !deliveryId.trim()) continue;
		const rawIds = "postIds" in item ? item.postIds : undefined;
		const postIds = Array.isArray(rawIds)
			? rawIds.filter((id): id is string => typeof id === "string" && id.length > 0)
			: [];
		out.push({ deliveryId, postIds });
	}
	return out;
}

function parsePostAttachments(raw: unknown): PostAttachmentInput[] {
	if (raw === undefined || raw === null) return [];
	if (!Array.isArray(raw)) throw new IpcError("invalid_request", "post attachments must be an array");
	return raw.map((item: unknown) => {
		if (!isRecord(item) || typeof item.path !== "string" || !item.path.trim()) {
			throw new IpcError("invalid_request", "each post attachment requires a non-empty path");
		}
		if (item.filename !== undefined && item.filename !== null && typeof item.filename !== "string") {
			throw new IpcError("invalid_request", "post attachment filename must be a string");
		}
		return { path: item.path, ...(item.filename ? { filename: item.filename } : {}) };
	});
}

export interface IpcServerOptions {
	socketPath: string;
	backend: IpcBackend;
	now?: () => number;
	/** #62 #4 / #66: Defer handling incoming requests until `markReady()` is called after DB + agents finish initializing. */
	deferReady?: boolean;
}

export class IpcServer {
	readonly socketPath: string;
	readonly #backend: IpcBackend;
	readonly #now: () => number;
	readonly #isProcessAlive: (pid: number) => boolean;
	#listener: UnixSocketListener<ClientConn> | null = null;
	#ownsSocketFile = false;
	#stopped = false;
	#ready: boolean;
	#readyGate: { promise: Promise<void>; resolve: () => void; reject: (err: unknown) => void } | null;
	readonly #connections = new Set<ClientConn>();
	readonly #activeLeases = new Map<string, ActiveLease>(); // agentId -> ActiveLease
	readonly #standbyByAgent = new Map<string, Set<ClientConn>>(); // agentId -> standby conns
	readonly #reloadLeaseHold = new Map<string, ReloadLeaseHold>(); // agentId -> brief hold during config_reloaded

	constructor(options: IpcServerOptions) {
		this.socketPath = options.socketPath;
		this.#backend = options.backend;
		this.#now = options.now ?? Date.now;
		this.#isProcessAlive = options.backend.isProcessAlive ?? defaultIsProcessAlive;
		this.#ready = options.deferReady !== true;
		this.#readyGate = this.#ready ? null : Promise.withResolvers<void>();
	}

	/** Releases any clients waiting on daemon startup (after SQLite & agents are registered). */
	markReady(): void {
		if (this.#ready) return;
		this.#ready = true;
		this.#readyGate?.resolve();
		this.#readyGate = null;
	}

	/** Rejects any clients waiting on daemon startup when startup fails before `markReady()`. */
	failStartup(err: Error): void {
		if (this.#ready) return;
		this.#ready = true;
		this.#readyGate?.reject(err);
		this.#readyGate = null;
	}

	async start(): Promise<void> {
		if (this.#listener) return;
		this.#stopped = false;

		const dir = dirname(this.socketPath);
		mkdirSync(dir, { recursive: true, mode: 0o700 });
		chmodSync(dir, 0o700);

		const existing = lstatSync(this.socketPath, { throwIfNoEntry: false });
		if (existing) {
			if (!existing.isSocket()) {
				throw new Error(`Refusing to overwrite non-socket path: ${this.socketPath}`);
			}
			const alive = await probeUnixSocketAlive(this.socketPath);
			if (alive) {
				throw new Error(`Another omp-mattermostd instance is already listening on ${this.socketPath}`);
			}
			unlinkSync(this.socketPath);
		}

		const self = this;
		this.#listener = Bun.listen<ClientConn>({
			unix: this.socketPath,
			socket: {
				open(socket) {
					const conn: ClientConn = {
						connId: randomUUID(),
						socket,
						buffer: Buffer.alloc(0),
						writeQueue: [],
						closed: false,
						agentId: null,
						leaseId: null,
						role: "none",
						sessionId: null,
						pid: null,
						pingSeq: 0,
						awaitingPongSeq: null,
						heartbeatTimer: null,
						pongTimer: null,
					};
					socket.data = conn;
					self.#connections.add(conn);
					self.#armHeartbeat(conn);
				},
				data(socket, chunk) {
					const conn = socket.data;
					if (!conn || conn.closed) return;
					self.#onData(conn, chunk);
				},
				drain(socket) {
					const conn = socket.data;
					if (!conn || conn.closed) return;
					self.#flushWrites(conn);
				},
				close(socket) {
					const conn = socket.data;
					if (!conn) return;
					self.#onClose(conn);
				},
				error(socket, err) {
					const conn = socket.data;
					self.#backend.onLog?.("warn", `IPC socket error: ${err.message}`);
					if (conn) self.#onClose(conn);
				},
			},
		});

		this.#ownsSocketFile = true;
		chmodSync(this.socketPath, 0o600);
	}

	async stop(): Promise<void> {
		if (this.#stopped) return;
		this.#stopped = true;

		for (const agentId of [...this.#activeLeases.keys()]) {
			this.revokeAgentLeases(agentId, "shutdown");
		}
		for (const conn of [...this.#connections]) {
			this.#closeConn(conn);
		}
		this.#connections.clear();
		this.#activeLeases.clear();
		this.#standbyByAgent.clear();
		this.#reloadLeaseHold.clear();

		if (this.#listener) {
			try {
				this.#listener.stop(true);
			} catch {
				// ignore
			}
			this.#listener = null;
		}
		if (this.#ownsSocketFile) {
			this.#ownsSocketFile = false;
			try {
				unlinkSync(this.socketPath);
			} catch (err) {
				if ((err as NodeJS.ErrnoException).code !== "ENOENT") {
					this.#backend.onLog?.("warn", `Failed to remove socket ${this.socketPath}: ${(err as Error).message}`);
				}
			}
		}
	}

	/** Returns current lease snapshot for `agentId` (used by `AgentSupervisor.getStatus`). */
	getLeaseSnapshot(agentId: string, viewerRole?: "active" | "standby" | "none"): LeaseSnapshot {
		const active = this.#activeLeases.get(agentId);
		if (active) {
			const holder: LeaseHolderInfo = {
				sessionId: active.sessionId,
				pid: active.pid,
				since: active.since,
			};
			return { role: viewerRole ?? "active", holder };
		}
		const hold = this.#reloadLeaseHold.get(agentId);
		if (hold && hold.expiresAt > this.#now() && !hold.conn.closed) {
			return {
				role: viewerRole ?? "none",
				holder: { sessionId: hold.sessionId, pid: hold.pid, since: hold.since },
			};
		}
		return { role: "none" };
	}

	hasActiveLease(agentId: string): boolean {
		return this.#activeLeases.has(agentId);
	}

	/** Pushes a single delivery batch to the active lease holder for `agentId`. Returns true if sent. */
	pushDelivery(agentId: string, batch: DeliveryBatch): boolean {
		const active = this.#activeLeases.get(agentId);
		if (!active || active.conn.closed) return false;
		this.#send(active.conn, { type: "push", batch });
		return true;
	}

	/** Broadcasts updated agent status to the active lease holder and all standby watchers. */
	notifyStatusUpdate(agentId: string): void {
		const target = this.#backend.findAgentById(agentId);
		if (!target) return;
		const active = this.#activeLeases.get(agentId);
		if (active && !active.conn.closed) {
			this.#send(active.conn, {
				type: "status_update",
				status: target.getStatus(this.getLeaseSnapshot(agentId, "active")),
			});
		}
		const standby = this.#standbyByAgent.get(agentId);
		if (standby) {
			const snap = this.getLeaseSnapshot(agentId, "standby");
			const status = target.getStatus(snap);
			for (const conn of standby) {
				if (!conn.closed) this.#send(conn, { type: "status_update", status });
			}
		}
	}

	/** Revokes any active lease and drops standby registrations for `agentId` (shutdown, removal, or token reload). */
	revokeAgentLeases(agentId: string, reason: "shutdown" | "config_removed" | "config_reloaded"): void {
		// #71: When the agent ID stays unchanged across a `config_reloaded` credential swap,
		// keep standbys registered and notify only the active session (with a short lease reservation
		// so a racing standby or fresh session cannot steal the lease before the active session answers).
		const keepStandbys = reason === "config_reloaded" && this.#backend.findAgentById(agentId) !== null;
		const active = this.#activeLeases.get(agentId);
		if (active) {
			this.#activeLeases.delete(agentId);
			active.conn.leaseId = null;
			active.conn.role = "none";
			active.conn.agentId = null;
			active.target.revertInFlight();
			active.target.onLeaseReleased();
			if (keepStandbys && !active.conn.closed) {
				this.#reloadLeaseHold.set(agentId, {
					sessionId: active.sessionId,
					pid: active.pid,
					since: active.since,
					conn: active.conn,
					expiresAt: this.#now() + RELOAD_LEASE_HOLD_MS,
				});
			} else {
				this.#reloadLeaseHold.delete(agentId);
			}
			if (!active.conn.closed) {
				this.#send(active.conn, { type: "lease_revoked", leaseId: active.leaseId, reason });
			}
		} else {
			this.#reloadLeaseHold.delete(agentId);
		}
		if (!keepStandbys) {
			const standby = this.#standbyByAgent.get(agentId);
			if (standby) {
				for (const conn of standby) {
					conn.role = "none";
					conn.agentId = null;
					if (reason === "config_reloaded" && !conn.closed) {
						this.#send(conn, { type: "lease_revoked", leaseId: "", reason });
					}
				}
				this.#standbyByAgent.delete(agentId);
			}
		}
	}

	// ========================================================================
	// Socket Framing & Heartbeat (M1)
	// ========================================================================

	#armHeartbeat(conn: ClientConn): void {
		this.#clearHeartbeat(conn);
		const { ipcHeartbeatMs, ipcPongTimeoutMs } = this.#backend.getDefaultHeartbeat();
		if (ipcHeartbeatMs <= 0) return;

		conn.heartbeatTimer = setInterval(() => {
			if (conn.closed) {
				this.#clearHeartbeat(conn);
				return;
			}
			if (conn.awaitingPongSeq !== null) {
				// Already waiting on a pong that timed out.
				this.#backend.onLog?.("warn", `Closing unresponsive IPC client ${conn.connId} (missed pong)`);
				this.#closeConn(conn);
				return;
			}
			const seq = ++conn.pingSeq;
			conn.awaitingPongSeq = seq;
			this.#send(conn, { type: "ping", seq });
			if (ipcPongTimeoutMs > 0) {
				conn.pongTimer = setTimeout(() => {
					if (!conn.closed && conn.awaitingPongSeq === seq) {
						this.#backend.onLog?.("warn", `Closing unresponsive IPC client ${conn.connId} (pong timeout)`);
						this.#closeConn(conn);
					}
				}, ipcPongTimeoutMs);
			}
		}, ipcHeartbeatMs);
	}

	#clearHeartbeat(conn: ClientConn): void {
		if (conn.heartbeatTimer) {
			clearInterval(conn.heartbeatTimer);
			conn.heartbeatTimer = null;
		}
		if (conn.pongTimer) {
			clearTimeout(conn.pongTimer);
			conn.pongTimer = null;
		}
		conn.awaitingPongSeq = null;
	}

	#markAlive(conn: ClientConn): void {
		if (conn.awaitingPongSeq !== null) {
			conn.awaitingPongSeq = null;
		}
		if (conn.pongTimer) {
			clearTimeout(conn.pongTimer);
			conn.pongTimer = null;
		}
	}

	#send(conn: ClientConn, msg: IpcServerMessage): void {
		if (conn.closed) return;
		const line = Buffer.from(`${JSON.stringify(msg)}\n`, "utf8");
		conn.writeQueue.push(line);
		this.#flushWrites(conn);
	}

	#flushWrites(conn: ClientConn): void {
		while (!conn.closed && conn.writeQueue.length > 0) {
			const head = conn.writeQueue[0]!;
			let written: number;
			try {
				written = conn.socket.write(head);
			} catch {
				this.#closeConn(conn);
				return;
			}
			if (written <= 0) return;
			if (written < head.length) {
				conn.writeQueue[0] = head.subarray(written);
				return;
			}
			conn.writeQueue.shift();
		}
	}

	#closeConn(conn: ClientConn): void {
		if (conn.closed) return;
		try {
			conn.socket.end();
		} catch {
			// ignore
		}
		this.#onClose(conn);
	}

	#onClose(conn: ClientConn): void {
		if (conn.closed) return;
		conn.closed = true;
		this.#clearHeartbeat(conn);
		conn.writeQueue.length = 0;
		this.#connections.delete(conn);
		for (const [heldAgentId, hold] of this.#reloadLeaseHold) {
			if (hold.conn === conn) this.#reloadLeaseHold.delete(heldAgentId);
		}
		this.#detachConnFromAgent(conn, true);
	}

	#detachConnFromAgent(conn: ClientConn, notifyStandby: boolean): boolean {
		const agentId = conn.agentId;
		if (!agentId) return false;

		let releasedActive = false;
		const active = this.#activeLeases.get(agentId);
		if (active && active.conn === conn) {
			this.#activeLeases.delete(agentId);
			releasedActive = true;
			active.target.revertInFlight();
			active.target.onLeaseReleased();
		}

		const standby = this.#standbyByAgent.get(agentId);
		if (standby) {
			standby.delete(conn);
			if (standby.size === 0) this.#standbyByAgent.delete(agentId);
		}

		conn.agentId = null;
		conn.leaseId = null;
		conn.role = "none";

		if (releasedActive && notifyStandby) {
			this.notifyStatusUpdate(agentId);
		}
		return releasedActive;
	}

	#onData(conn: ClientConn, chunk: Buffer): void {
		this.#markAlive(conn);
		conn.buffer = conn.buffer.length === 0 ? Buffer.from(chunk) : Buffer.concat([conn.buffer, chunk]);

		while (!conn.closed) {
			const nl = conn.buffer.indexOf(0x0a);
			if (nl === -1) {
				if (conn.buffer.length > MAX_IPC_LINE_BYTES) {
					this.#send(conn, {
						id: "",
						ok: false,
						error: {
							code: "invalid_request",
							message: `IPC frame exceeded ${MAX_IPC_LINE_BYTES} byte limit`,
						},
					});
					this.#closeConn(conn);
				}
				return;
			}

			if (nl > MAX_IPC_LINE_BYTES) {
				this.#send(conn, {
					id: "",
					ok: false,
					error: {
						code: "invalid_request",
						message: `IPC frame exceeded ${MAX_IPC_LINE_BYTES} byte limit`,
					},
				});
				this.#closeConn(conn);
				return;
			}

			const rawLine = conn.buffer.subarray(0, nl).toString("utf8").replace(/\r$/, "");
			conn.buffer = conn.buffer.subarray(nl + 1);
			if (!rawLine.trim()) continue;

			let parsed: unknown;
			try {
				parsed = JSON.parse(rawLine);
			} catch {
				this.#send(conn, {
					id: "",
					ok: false,
					error: { code: "invalid_request", message: "Malformed JSON frame" },
				});
				continue;
			}
			this.#dispatchMessage(conn, parsed);
		}
	}

	// ========================================================================
	// Request Dispatch
	// ========================================================================

	#dispatchMessage(conn: ClientConn, raw: unknown): void {
		if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
			this.#send(conn, {
				id: "",
				ok: false,
				error: { code: "invalid_request", message: "IPC message must be a JSON object" },
			});
			return;
		}
		const msg = raw as Partial<IpcClientMessage>;
		if (msg.type === "pong") {
			this.#markAlive(conn);
			return;
		}
		const req = raw as Partial<IpcClientRequest>;
		const id = typeof req.id === "string" ? req.id : "";
		if (!id || typeof req.type !== "string") {
			this.#send(conn, {
				id,
				ok: false,
				error: { code: "invalid_request", message: "IPC request requires string id and type" },
			});
			return;
		}

		void this.#handleRequest(conn, req as IpcClientRequest)
			.then(data => {
				if (!conn.closed) this.#send(conn, { id, ok: true, data });
			})
			.catch(err => {
				if (conn.closed) return;
				if (err instanceof IpcError) {
					this.#send(conn, { id, ok: false, error: err.toPayload() });
				} else {
					const message = err instanceof Error ? err.message : String(err);
					this.#backend.onLog?.("error", `IPC request ${req.type} failed: ${message}`);
					this.#send(conn, { id, ok: false, error: { code: "internal_error", message } });
				}
			});
	}

	async #handleRequest(conn: ClientConn, req: IpcClientRequest): Promise<unknown> {
		// #62 #4 / #66: Wait for daemon store + agents to finish initializing before dispatching requests
		// so clients connecting right after socket bind never see spurious `unmapped_profile`.
		if (!this.#ready && this.#readyGate && req.type !== "ping") {
			await this.#readyGate.promise;
		}
		switch (req.type) {
			case "ping":
				return { ts: this.#now() } satisfies PingOkData;
			case "hello":
				return this.#handleHello(conn, req);
			case "pull":
				return this.#handlePull(conn, req);
			case "pull_overflow":
				return this.#handlePullOverflow(conn, req);
			case "ack":
				return this.#handleAck(conn, req);
			case "nack":
				return this.#handleNack(conn, req);
			case "held":
				return this.#handleHeld(conn, req);
			case "post":
				return this.#handlePost(conn, req);
			case "reply":
				return this.#handleReply(conn, req);
			case "read":
				return this.#handleRead(conn, req);
			case "download_file":
				return this.#handleDownloadFile(conn, req);
			case "channels":
				return this.#handleChannels(conn, req);
			case "policy":
				return this.#handlePolicy(conn, req);
			case "reconnect":
				return this.#handleReconnect(conn, req);
			case "status":
				return this.#handleStatus(conn, req);
			case "bye":
				return this.#handleBye(conn, req);
			default: {
				const unknownReq: unknown = req;
				const unknownType =
					unknownReq && typeof unknownReq === "object" && "type" in unknownReq ? String(unknownReq.type) : "unknown";
				throw new IpcError("invalid_request", `Unknown IPC request type: ${unknownType}`);
			}
		}
	}

	#requireActiveLease(conn: ClientConn, leaseId: unknown): ActiveLease {
		if (typeof leaseId !== "string" || !leaseId) {
			throw new IpcError("invalid_lease", "Missing leaseId");
		}
		if (!conn.agentId || conn.leaseId !== leaseId) {
			throw new IpcError("invalid_lease", "Lease is not active on this connection");
		}
		const active = this.#activeLeases.get(conn.agentId);
		if (!active || active.leaseId !== leaseId || active.conn !== conn) {
			throw new IpcError("invalid_lease", "Lease is no longer active");
		}
		return active;
	}

	#resolveReadOnlyTarget(conn: ClientConn, leaseId?: string, profilePath?: string): { target: IpcAgentTarget; lease: LeaseSnapshot } {
		if (leaseId) {
			const active = this.#requireActiveLease(conn, leaseId);
			return { target: active.target, lease: this.getLeaseSnapshot(active.agentId, "active") };
		}
		if (conn.agentId) {
			const target = this.#backend.findAgentById(conn.agentId);
			if (target) {
				const role = conn.role === "active" ? "active" : conn.role === "standby" ? "standby" : "none";
				return { target, lease: this.getLeaseSnapshot(target.agentId, role) };
			}
		}
		if (profilePath && typeof profilePath === "string") {
			const canonical = this.#backend.canonicalizeProfilePath(profilePath);
			const target = this.#backend.findAgentByProfilePath(canonical);
			if (!target) {
				throw new IpcError("unmapped_profile", `No supervised Mattermost agent for profile ${canonical}`);
			}
			return { target, lease: this.getLeaseSnapshot(target.agentId) };
		}
		const first = this.#backend.getFirstAgent();
		if (!first) {
			throw new IpcError("unmapped_profile", "No supervised Mattermost agents configured");
		}
		return { target: first, lease: this.getLeaseSnapshot(first.agentId) };
	}

	async #handleHello(conn: ClientConn, req: HelloRequest): Promise<HelloOkData> {
		if (req.version !== IPC_PROTOCOL_VERSION) {
			throw new IpcError("unsupported_version", `Unsupported IPC protocol version: ${String(req.version)}`);
		}
		if (typeof req.profilePath !== "string" || !req.profilePath.trim()) {
			throw new IpcError("invalid_request", "hello requires a non-empty profilePath");
		}
		if (typeof req.sessionId !== "string" || !req.sessionId.trim()) {
			throw new IpcError("invalid_request", "hello requires a non-empty sessionId");
		}
		if (typeof req.pid !== "number" || !Number.isInteger(req.pid) || req.pid <= 0) {
			throw new IpcError("invalid_request", "hello requires a positive integer pid");
		}
		if (typeof req.mode !== "string" || !Object.hasOwn(VALID_MODES, req.mode)) {
			throw new IpcError("invalid_request", `Invalid session mode: ${String(req.mode)}`);
		}
		if (typeof req.profileReadOnly !== "boolean") {
			throw new IpcError("invalid_request", "hello requires boolean profileReadOnly");
		}
		const agentKind = normalizeAgentKind(req.agentKind);

		// M6 fast refuse for read-only forks BEFORE inspecting or auto-registering any sidecar.
		if (req.profileReadOnly) {
			const check = evaluateEligibility({
				active: true,
				profilePath: req.profilePath,
				profileReadOnly: true,
				agentKind,
				mode: req.mode,
			});
			throw new IpcError("read_only_refused", check.eligible ? "Read-only profile refused" : check.reason);
		}

		// Preview sidecar/config defaults WITHOUT mutating registry.json so refused clients never auto-register.
		const preview = this.#backend.previewAgentForHello(req.profilePath);
		const eligibility = evaluateEligibility({
			active: true,
			profilePath: preview.canonicalProfilePath,
			profileReadOnly: req.profileReadOnly,
			agentKind,
			mode: req.mode,
			allowSubagentPresence: preview.allowSubagentPresence,
			allowHeadless: req.allowHeadless === true || preview.allowHeadless,
		});
		if (!eligibility.eligible) {
			const code: IpcErrorCode =
				eligibility.code === "read_only_refused"
					? "read_only_refused"
					: eligibility.code === "subagent_refused"
						? "subagent_refused"
						: eligibility.code === "mode_refused"
							? "mode_refused"
							: "invalid_request";
			throw new IpcError(code, eligibility.reason);
		}

		const target = await this.#backend.ensureAgentForHello(preview.canonicalProfilePath);

		// If this connection was bound to a different agent earlier (e.g. /autobio attach), detach it cleanly.
		if (conn.agentId && conn.agentId !== target.agentId) {
			this.#detachConnFromAgent(conn, true);
		}

		conn.sessionId = req.sessionId;
		conn.pid = req.pid;

		let existing = this.#activeLeases.get(target.agentId);

		// Dead-PID liveness probe: reclaim stale lease if holder process died without EOF yet.
		if (existing && existing.conn !== conn && existing.pid !== req.pid && !this.#isProcessAlive(existing.pid)) {
			this.#backend.onLog?.(
				"info",
				`Reclaiming stale lease for ${target.agentId} from dead PID ${existing.pid} (session ${existing.sessionId})`,
			);
			this.#activeLeases.delete(target.agentId);
			existing.conn.leaseId = null;
			existing.conn.role = "none";
			existing.conn.agentId = null;
			existing.target.revertInFlight();
			existing.target.onLeaseReleased();
			this.#closeConn(existing.conn);
			existing = undefined;
		}

		const heldDeliveries = parseReconcileRefs(req.heldDeliveries);
		const persistedDeliveries = parseReconcileRefs(req.persistedDeliveries);

		// #71: Preserve lease ownership briefly during `config_reloaded` so a racing standby or fresh
		// session cannot steal the active lease before the previous active holder finishes its re-hello.
		const reloadHold = this.#reloadLeaseHold.get(target.agentId);
		if (reloadHold) {
			const holdExpired =
				reloadHold.expiresAt <= this.#now() || reloadHold.conn.closed || !this.#isProcessAlive(reloadHold.pid);
			const callerIsHolder = conn === reloadHold.conn || req.pid === reloadHold.pid;
			if (holdExpired || callerIsHolder || req.takeover === true) {
				this.#reloadLeaseHold.delete(target.agentId);
			} else if (!existing) {
				if (target.defaults.leasePolicy === "reject") {
					throw new IpcError(
						"lease_held",
						`Presence lease for ${target.agentId} is reserved for PID ${reloadHold.pid} during reload`,
						{
							holder: { sessionId: reloadHold.sessionId, pid: reloadHold.pid, since: reloadHold.since },
						},
					);
				}
				conn.agentId = target.agentId;
				conn.leaseId = null;
				conn.role = "standby";
				this.#addStandby(target.agentId, conn);
				const snap = this.getLeaseSnapshot(target.agentId, "standby");
				const status = target.getStatus(snap);
				return {
					agentId: target.agentId,
					profilePath: target.profilePath,
					username: target.username,
					userId: target.userId,
					role: "standby",
					leaseId: null,
					holder: snap.holder,
					startupBacklogPolicy: target.defaults.startupBacklogPolicy,
					summarizerModel: target.defaults.summarizerModel,
					summarizerTimeoutMs: target.defaults.summarizerTimeoutMs,
					backlogSummaryMaxBytes: target.defaults.backlogSummaryMaxBytes,
					overflowPageMaxBytes: target.defaults.overflowPageMaxBytes,
					channels: target.getChannelStatuses(),
					unreadCount: status.unreadCount,
					status,
				};
			}
		}

		// Check whether an active lease is held by a DIFFERENT live PID.
		if (existing && existing.conn !== conn && existing.pid !== req.pid) {
			if (req.takeover === true) {
				// Revoke prior holder to standby and revert its unacked in_flight rows.
				this.#activeLeases.delete(target.agentId);
				const priorConn = existing.conn;
				const priorLeaseId = existing.leaseId;
				priorConn.leaseId = null;
				priorConn.role = "standby";
				priorConn.agentId = target.agentId;
				this.#addStandby(target.agentId, priorConn);
				if (!priorConn.closed) {
					this.#send(priorConn, {
						type: "lease_revoked",
						leaseId: priorLeaseId,
						reason: "takeover",
						newHolder: { sessionId: req.sessionId, pid: req.pid },
					});
				}
				target.revertInFlight();
				target.onLeaseReleased();
				existing = undefined;
			} else if (target.defaults.leasePolicy === "reject") {
				throw new IpcError("lease_held", `Presence lease for ${target.agentId} is already held by PID ${existing.pid}`, {
					holder: { sessionId: existing.sessionId, pid: existing.pid, since: existing.since },
				});
			} else {
				// Standby mode (default): keep socket open for read/status and explicit `/mattermost claim`.
				conn.agentId = target.agentId;
				conn.leaseId = null;
				conn.role = "standby";
				this.#addStandby(target.agentId, conn);
				const snap = this.getLeaseSnapshot(target.agentId, "standby");
				const status = target.getStatus(snap);
				return {
					agentId: target.agentId,
					profilePath: target.profilePath,
					username: target.username,
					userId: target.userId,
					role: "standby",
					leaseId: null,
					holder: snap.holder,
					startupBacklogPolicy: target.defaults.startupBacklogPolicy,
					summarizerModel: target.defaults.summarizerModel,
					summarizerTimeoutMs: target.defaults.summarizerTimeoutMs,
					backlogSummaryMaxBytes: target.defaults.backlogSummaryMaxBytes,
					overflowPageMaxBytes: target.defaults.overflowPageMaxBytes,
					channels: target.getChannelStatuses(),
					unreadCount: status.unreadCount,
					status,
				};
			}
		}

		// Same-PID handoff (e.g. /autobio roll or /reload or same-connection re-hello):
		// atomically transfer lease and revert unacked in_flight -> pending BEFORE C4 reconciliation.
		if (existing) {
			this.#activeLeases.delete(target.agentId);
			if (existing.conn !== conn) {
				existing.conn.leaseId = null;
				existing.conn.role = "none";
				existing.conn.agentId = null;
			}
			target.revertInFlight();
			target.onLeaseReleased();
		}

		// Remove from standby if this connection was previously in standby and just claimed.
		const standby = this.#standbyByAgent.get(target.agentId);
		if (standby) {
			standby.delete(conn);
			if (standby.size === 0) this.#standbyByAgent.delete(target.agentId);
		}

		// C4: Reconcile held and persisted deliveries BEFORE activating lease or pushing anything new.
		target.reconcileOnHello(heldDeliveries, persistedDeliveries);

		const leaseId = randomUUID();
		const lease: ActiveLease = {
			leaseId,
			agentId: target.agentId,
			profilePath: target.profilePath,
			sessionId: req.sessionId,
			pid: req.pid,
			since: this.#now(),
			conn,
			target,
		};
		this.#activeLeases.set(target.agentId, lease);
		conn.agentId = target.agentId;
		conn.leaseId = leaseId;
		conn.role = "active";

		target.onLeaseAcquired();
		// Notify standby watchers that holder changed.
		this.#notifyStandbyOnly(target.agentId);

		const status = target.getStatus(this.getLeaseSnapshot(target.agentId, "active"));
		return {
			agentId: target.agentId,
			profilePath: target.profilePath,
			username: target.username,
			userId: target.userId,
			role: "active",
			leaseId,
			startupBacklogPolicy: target.defaults.startupBacklogPolicy,
			summarizerModel: target.defaults.summarizerModel,
			summarizerTimeoutMs: target.defaults.summarizerTimeoutMs,
			backlogSummaryMaxBytes: target.defaults.backlogSummaryMaxBytes,
			overflowPageMaxBytes: target.defaults.overflowPageMaxBytes,
			channels: target.getChannelStatuses(),
			unreadCount: status.unreadCount,
			status,
		};
	}

	#addStandby(agentId: string, conn: ClientConn): void {
		let set = this.#standbyByAgent.get(agentId);
		if (!set) {
			set = new Set();
			this.#standbyByAgent.set(agentId, set);
		}
		set.add(conn);
	}

	#notifyStandbyOnly(agentId: string): void {
		const standby = this.#standbyByAgent.get(agentId);
		if (!standby || standby.size === 0) return;
		const target = this.#backend.findAgentById(agentId);
		if (!target) return;
		const status = target.getStatus(this.getLeaseSnapshot(agentId, "standby"));
		for (const conn of standby) {
			if (!conn.closed) this.#send(conn, { type: "status_update", status });
		}
	}

	#handlePull(conn: ClientConn, req: Extract<IpcClientRequest, { type: "pull" }>): PullOkData {
		const active = this.#requireActiveLease(conn, req.leaseId);
		// Single in_flight batch per lease: never snapshot a second batch while one is in flight.
		if (active.target.hasInFlight()) {
			return { batch: null };
		}
		const reason = req.reason === "backlog" ? "backlog" : "sync";
		// #54/#55: Only explicit `sync` may include muted channels; startup `backlog` never delivers muted rows.
		const includeMuted = reason === "sync" ? req.includeMuted !== false : false;
		const batch = active.target.pull({
			maxPosts: req.maxPosts,
			includeMuted,
			reason,
		});
		if (batch || reason === "sync") {
			this.notifyStatusUpdate(active.agentId);
		}
		return { batch };
	}

	#handlePullOverflow(conn: ClientConn, req: Extract<IpcClientRequest, { type: "pull_overflow" }>): PullOverflowOkData {
		const active = this.#requireActiveLease(conn, req.leaseId);
		if (typeof req.deliveryId !== "string" || !req.deliveryId.trim()) {
			throw new IpcError("invalid_request", "pull_overflow requires deliveryId");
		}
		const page = active.target.pullOverflow(req.deliveryId, req.cursor, req.maxPosts, req.maxBytes);
		if (!page) {
			throw new IpcError("invalid_request", `No overflow snapshot found for deliveryId "${req.deliveryId}"`);
		}
		return page;
	}

	#handleAck(conn: ClientConn, req: Extract<IpcClientRequest, { type: "ack" }>): AckOkData {
		const active = this.#requireActiveLease(conn, req.leaseId);
		if (typeof req.deliveryId !== "string" || !req.deliveryId.trim()) {
			throw new IpcError("invalid_request", "ack requires deliveryId");
		}
		const ackedPosts = active.target.ack(req.deliveryId);
		active.target.onPostAcked();
		this.notifyStatusUpdate(active.agentId);
		return { deliveryId: req.deliveryId, ackedPosts };
	}

	#handleNack(conn: ClientConn, req: Extract<IpcClientRequest, { type: "nack" }>): NackOkData {
		const active = this.#requireActiveLease(conn, req.leaseId);
		if (typeof req.deliveryId !== "string" || !req.deliveryId.trim()) {
			throw new IpcError("invalid_request", "nack requires deliveryId");
		}
		const revertedPosts = active.target.nack(req.deliveryId, req.reason);
		active.target.onPostNacked?.();
		this.notifyStatusUpdate(active.agentId);
		return { deliveryId: req.deliveryId, revertedPosts };
	}

	#handleHeld(conn: ClientConn, req: Extract<IpcClientRequest, { type: "held" }>): HeldOkData {
		const active = this.#requireActiveLease(conn, req.leaseId);
		if (typeof req.deliveryId !== "string" || !req.deliveryId.trim()) {
			throw new IpcError("invalid_request", "held requires deliveryId");
		}
		const inFlightPosts = active.target.held(req.deliveryId);
		return { deliveryId: req.deliveryId, inFlightPosts };
	}

	async #handlePost(conn: ClientConn, req: Extract<IpcClientRequest, { type: "post" }>): Promise<PostOkData> {
		const active = this.#requireActiveLease(conn, req.leaseId);
		const attachments = parsePostAttachments(req.attachments);
		if (typeof req.message !== "string" || (!req.message.trim() && attachments.length === 0)) {
			throw new IpcError("invalid_request", "post requires a non-empty message or at least one attachment");
		}
		const res = await active.target.post({
			channel: req.channel,
			message: req.message,
			rootId: req.rootId,
			replyToPostId: req.replyToPostId,
			attachments,
		});
		this.notifyStatusUpdate(active.agentId);
		return res;
	}

	async #handleReply(conn: ClientConn, req: Extract<IpcClientRequest, { type: "reply" }>): Promise<PostOkData> {
		const active = this.#requireActiveLease(conn, req.leaseId);
		if (typeof req.postId !== "string" || !req.postId.trim()) {
			throw new IpcError("invalid_request", "reply requires postId");
		}
		if (typeof req.message !== "string" || !req.message.trim()) {
			throw new IpcError("invalid_request", "reply requires a non-empty message");
		}
		const res = await active.target.reply({
			postId: req.postId,
			channel: req.channel,
			message: req.message,
		});
		this.notifyStatusUpdate(active.agentId);
		return res;
	}

	async #handleRead(conn: ClientConn, req: Extract<IpcClientRequest, { type: "read" }>): Promise<ReadOkData> {
		const { target } = this.#resolveReadOnlyTarget(conn, req.leaseId, req.profilePath);
		return target.read({
			channel: req.channel,
			rootId: req.rootId,
			limit: req.limit,
			before: req.before,
			after: req.after,
			unreadOnly: req.unreadOnly,
		});
	}

	async #handleDownloadFile(
		conn: ClientConn,
		req: Extract<IpcClientRequest, { type: "download_file" }>,
	): Promise<DownloadFileOkData> {
		if (typeof req.fileId !== "string" || !FILE_ID_RE.test(req.fileId)) {
			throw new IpcError("invalid_request", "download_file requires a valid Mattermost fileId");
		}
		const { target } = this.#resolveReadOnlyTarget(conn, req.leaseId, req.profilePath);
		return target.downloadFile(req.fileId);
	}

	#handleChannels(conn: ClientConn, req: Extract<IpcClientRequest, { type: "channels" }>): ChannelsOkData {
		const { target } = this.#resolveReadOnlyTarget(conn, req.leaseId, req.profilePath);
		return { channels: target.getChannelStatuses() };
	}

	#handlePolicy(conn: ClientConn, req: Extract<IpcClientRequest, { type: "policy" }>): PolicyOkData {
		const active = this.#requireActiveLease(conn, req.leaseId);
		if (req.wake !== undefined && !Object.hasOwn(VALID_WAKE_POLICIES, req.wake)) {
			throw new IpcError("invalid_request", `Invalid wake policy: ${String(req.wake)}`);
		}
		const res = active.target.updatePolicy({
			channel: req.channel,
			wake: req.wake,
			muted: req.muted,
			resetBreaker: req.resetBreaker,
		});
		this.notifyStatusUpdate(active.agentId);
		return res;
	}

	#handleReconnect(conn: ClientConn, req: Extract<IpcClientRequest, { type: "reconnect" }>): ReconnectOkData {
		const active = this.#requireActiveLease(conn, req.leaseId);
		active.target.reconnect();
		return { triggered: true };
	}

	#handleStatus(conn: ClientConn, req: Extract<IpcClientRequest, { type: "status" }>): StatusOkData {
		const { target, lease } = this.#resolveReadOnlyTarget(conn, req.leaseId, req.profilePath);
		return {
			status: target.getStatus(lease),
			daemonUptimeMs: this.#backend.getDaemonUptimeMs(),
			supervisedAgents: this.#backend.getSupervisedAgentCount(),
		};
	}

	#handleBye(conn: ClientConn, req: Extract<IpcClientRequest, { type: "bye" }>): ByeOkData {
		if (req.leaseId && conn.leaseId && req.leaseId !== conn.leaseId) {
			throw new IpcError("invalid_lease", "bye leaseId does not match active lease on this connection");
		}
		const released = this.#detachConnFromAgent(conn, true);
		return { released };
	}
}
