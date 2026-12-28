// Multi-agent daemon supervisor: coordinates per-agent Mattermost WS+REST transports,
// M2 catching_up -> caught_up backfill state machine, M8 outbound policy guard,
// dynamic 0600 sidecar auto-registration, SIGHUP hot-reload, and IPC lease delivery.

import { createHash } from "node:crypto";
import { resolve } from "node:path";
import {
	MAX_IPC_LINE_BYTES,
	resolveDefaultAttachmentsDir,
	resolveDefaultDbPath,
	resolveDefaultPidPath,
	resolveDefaultSocketPath,
} from "../env.ts";
import {
	type AgentStatusSnapshot,
	type AttachmentMeta,
	type ChannelCatchupState,
	type ChannelStatusSnapshot,
	computeThreadTag,
	type DaemonDefaults,
	DEFAULT_DAEMON_DEFAULTS,
	type DeliveryBatch,
	type DeliveryPost,
	type DownloadFileOkData,
	formatByteSize,
	isVerifiedOperatorUser,
	type MattermostFileInfoRaw,
	type MattermostPostRaw,
	type PolicyOkData,
	type PostAttachmentInput,
	type PostOkData,
	type PullOverflowOkData,
	type ReadOkData,
	type ReconcileDeliveryRef,
	redactSecrets,
	type ResolvedAgentConfig,
	type ResolvedChannelConfig,
	sanitizeAttachmentName,
	sanitizeSenderName,
	type WakePolicy,
	type WsConnectionState,
} from "../protocol.ts";
import {
	AttachmentCache,
	attachmentsFromPost,
	fileInfoToMeta,
	type PreparedAttachment,
	prepareUploadAttachments,
	sniffMagicMime,
} from "./attachments.ts";
import { configModule, expandHome } from "./config.ts";
import type {
	ConfigModuleApi,
	EnrichedInboxInput,
	MailboxStoreApi,
	MattermostClientApi,
	MattermostUserInfo,
} from "./contracts.ts";
import {
	type AgentEligibilityPreview,
	type IpcAgentTarget,
	type IpcBackend,
	IpcError,
	IpcServer,
	type LeaseSnapshot,
} from "./ipc.ts";
import { MattermostClient, MattermostFileTooLargeError, MattermostHttpError } from "./mm-client.ts";
import { CoalesceScheduler, matchesWakePolicy, OutboundPolicyGuard } from "./policy.ts";
import { MailboxStore } from "./store.ts";

const USER_CACHE_TTL_MS = 60 * 60 * 1_000; // 1 hour
const NACK_RETRY_DELAY_MS = 1_000;
const DEFAULT_BACKFILL_RETRY_BASE_MS = 1_000;
const DEFAULT_BACKFILL_RETRY_MAX_MS = 30_000;
/** Hard UTF-8 byte cap for `read` replies, keeping framed NDJSON well below `MAX_IPC_LINE_BYTES` (256 KiB). */
const MAX_READ_RESPONSE_BYTES = Math.min(180_000, MAX_IPC_LINE_BYTES - 32_768);
const MAX_SINGLE_READ_POST_CHARS = 120_000;

function capReadPostsByBytes(
	posts: readonly DeliveryPost[],
	direction: "backward" | "forward",
	maxBytes: number = MAX_READ_RESPONSE_BYTES,
): {
	posts: DeliveryPost[];
	truncated: boolean;
	totalAvailable: number;
	nextBefore?: string;
	nextAfter?: string;
} {
	const totalAvailable = posts.length;
	if (totalAvailable === 0) {
		return { posts: [], truncated: false, totalAvailable: 0 };
	}

	const fitOne = (post: DeliveryPost): DeliveryPost => {
		if (post.message.length <= MAX_SINGLE_READ_POST_CHARS) return post;
		const { isOperator: _withheld, ...rest } = post;
		return {
			...rest,
			message: post.message.slice(0, MAX_SINGLE_READ_POST_CHARS),
			truncated: true,
		};
	};

	let usedBytes = 0;
	if (direction === "forward") {
		const kept: DeliveryPost[] = [];
		for (const raw of posts) {
			const post = fitOne(raw);
			const sz = Buffer.byteLength(JSON.stringify(post), "utf8") + 16;
			if (kept.length > 0 && usedBytes + sz > maxBytes) {
				const lastKept = kept[kept.length - 1]!;
				return {
					posts: kept,
					truncated: true,
					totalAvailable,
					nextAfter: lastKept.postId,
				};
			}
			kept.push(post);
			usedBytes += sz;
		}
		return { posts: kept, truncated: false, totalAvailable };
	}

	// Backward / latest: keep newest posts fitting `maxBytes`, then reverse back to chronological order.
	const keptRev: DeliveryPost[] = [];
	for (let i = posts.length - 1; i >= 0; i--) {
		const post = fitOne(posts[i]!);
		const sz = Buffer.byteLength(JSON.stringify(post), "utf8") + 16;
		if (keptRev.length > 0 && usedBytes + sz > maxBytes) {
			const kept = keptRev.reverse();
			return {
				posts: kept,
				truncated: true,
				totalAvailable,
				nextBefore: kept[0]!.postId,
			};
		}
		keptRev.push(post);
		usedBytes += sz;
	}
	return { posts: keptRev.reverse(), truncated: false, totalAvailable };
}

export interface SupervisorDeps {
	config: ConfigModuleApi;
	createStore: (dbPath: string) => MailboxStoreApi;
	createClient: (agent: ResolvedAgentConfig) => MattermostClientApi;
	env?: Record<string, string | undefined>;
	now?: () => number;
	isProcessAlive?: (pid: number) => boolean;
	onLog?: (level: "info" | "warn" | "error", msg: string) => void;
}

export function createDefaultSupervisorDeps(
	overrides: Partial<SupervisorDeps> = {},
): SupervisorDeps {
	return {
		config: overrides.config ?? configModule,
		createStore: overrides.createStore ?? (dbPath => new MailboxStore(dbPath, { now: overrides.now })),
		createClient:
			overrides.createClient ??
			(agent =>
				new MattermostClient({
					url: agent.url,
					fallbackUrl: agent.fallbackUrl,
					token: agent.token,
					wsHeartbeatMs: agent.defaults.wsHeartbeatMs,
					wsPongTimeoutMs: agent.defaults.wsPongTimeoutMs,
					now: overrides.now,
				})),
		env: overrides.env,
		now: overrides.now,
		isProcessAlive: overrides.isProcessAlive,
		onLog: overrides.onLog,
	};
}

export interface DaemonSupervisorOptions {
	deps?: SupervisorDeps;
	socketPath?: string;
	dbPath?: string;
	attachmentsDir?: string;
	ipcHeartbeatMs?: number;
	ipcPongTimeoutMs?: number;
	backfillRetryBaseMs?: number;
	backfillRetryMaxMs?: number;
}

interface AgentSupervisorHost {
	readonly store: MailboxStoreApi;
	readonly ipc: IpcServer;
	readonly attachments: AttachmentCache;
	readonly env: Record<string, string | undefined>;
	/** Files and bearer tokens of the daemon and of every supervised agent. */
	readonly getUploadSecrets: () => { sensitivePaths: string[]; secrets: string[] };
	readonly now: () => number;
	readonly backfillRetryBaseMs?: number;
	readonly backfillRetryMaxMs?: number;
	readonly getDaemonUptimeMs: () => number;
	readonly log: (level: "info" | "warn" | "error", msg: string) => void;
}

function sameChannelList(a: readonly ResolvedChannelConfig[], b: readonly ResolvedChannelConfig[]): boolean {
	if (a.length !== b.length) return false;
	for (let i = 0; i < a.length; i++) {
		const ca = a[i]!;
		const cb = b[i]!;
		if (
			ca.id !== cb.id ||
			ca.name !== cb.name ||
			ca.wake !== cb.wake ||
			ca.wakeOnChannelMentions !== cb.wakeOnChannelMentions ||
			ca.boardRootId !== cb.boardRootId ||
			ca.legacyCursorFile !== cb.legacyCursorFile
		) {
			return false;
		}
	}
	return true;
}

function sameTransportCredentials(a: ResolvedAgentConfig, b: ResolvedAgentConfig): boolean {
	return (
		a.agentId === b.agentId &&
		a.url === b.url &&
		a.fallbackUrl === b.fallbackUrl &&
		a.token === b.token
	);
}

export class AgentSupervisor implements IpcAgentTarget {
	#config: ResolvedAgentConfig;
	readonly #client: MattermostClientApi;
	readonly #host: AgentSupervisorHost;
	readonly #outboundGuard: OutboundPolicyGuard;
	readonly #coalescer: CoalesceScheduler;
	readonly #channelById = new Map<string, ResolvedChannelConfig>();
	readonly #channelByName = new Map<string, ResolvedChannelConfig>();
	readonly #catchupState = new Map<string, ChannelCatchupState>();
	readonly #userMemoryCache = new Map<string, MattermostUserInfo>();
	/** Inserts in progress (live posts by post ID, seeds/backfills by channel ID) that a racing edit must outlast. */
	readonly #pendingInserts = new Map<string, Promise<unknown>>();

	#username: string;
	#userId: string;
	#wsState: WsConnectionState = "disconnected";
	#activeUrl: string;
	#usingFallback = false;
	#lastError: string | undefined;
	#running = false;
	#identityPromise: Promise<void> | null = null;
	#backfillInProgress = false;
	#backfillResyncRequested = false;
	#backfillRetryTimer: Timer | null = null;
	#backfillRetryAttempt = 0;
	#manualBacklogHold = false;
	#leaseHasSynced = false;
	#breakerResetTimer: Timer | null = null;
	#nackRetryTimer: Timer | null = null;

	constructor(config: ResolvedAgentConfig, client: MattermostClientApi, host: AgentSupervisorHost) {
		this.#config = config;
		this.#client = client;
		this.#host = host;
		this.#username = config.username?.trim() || config.agentId;
		this.#userId = config.userId?.trim() || "";
		this.#activeUrl = config.url;
		this.#rebuildChannelMaps(config.channels);

		this.#outboundGuard = new OutboundPolicyGuard(config.defaults, host.now);
		this.#coalescer = new CoalesceScheduler({
			quietMs: config.defaults.coalesceQuietMs,
			maxMs: config.defaults.coalesceMaxMs,
			now: host.now,
			onFlush: () => this.#flushCoalescedPush(),
			onError: err => this.#logError("Coalesced push flush failed", err),
		});
	}

	get agentId(): string {
		return this.#config.agentId;
	}

	get profilePath(): string {
		return this.#config.profilePath;
	}

	get username(): string {
		return this.#username;
	}

	get userId(): string {
		return this.#userId;
	}

	get defaults(): DaemonDefaults {
		return this.#config.defaults;
	}

	get config(): ResolvedAgentConfig {
		return this.#config;
	}

	get client(): MattermostClientApi {
		return this.#client;
	}

	#scrub(text: string): string {
		return redactSecrets(text, [this.#config.token]);
	}

	#logError(prefix: string, err: unknown): void {
		const raw = err instanceof Error ? err.message : String(err);
		const safe = this.#scrub(raw);
		this.#lastError = safe;
		this.#host.log("warn", `[${this.agentId}] ${prefix}: ${safe}`);
	}

	#rebuildChannelMaps(channels: readonly ResolvedChannelConfig[]): void {
		const prevCatchup = new Map(this.#catchupState);
		this.#channelById.clear();
		this.#channelByName.clear();
		this.#catchupState.clear();
		for (const ch of channels) {
			this.#channelById.set(ch.id, ch);
			this.#channelByName.set(ch.name.toLowerCase(), ch);
			this.#catchupState.set(ch.id, prevCatchup.get(ch.id) ?? "catching_up");
		}
	}

	#effectiveChannels(): ResolvedChannelConfig[] {
		return this.#config.channels.map(ch => {
			const cursor = this.#host.store.getChannelCursor(this.agentId, ch.id);
			const wake = cursor?.wakeOverride ?? ch.wake;
			return {
				...ch,
				wake: cursor?.muted ? "muted" : wake,
			};
		});
	}

	#effectiveChannel(ch: ResolvedChannelConfig): ResolvedChannelConfig & { muted: boolean } {
		const cursor = this.#host.store.getChannelCursor(this.agentId, ch.id);
		const wake = cursor?.wakeOverride ?? ch.wake;
		const muted = cursor?.muted === true || wake === "muted";
		return {
			...ch,
			wake,
			muted,
		};
	}

	#shouldWake(ch: ResolvedChannelConfig, input: EnrichedInboxInput): boolean {
		if (this.#userId && input.post.user_id === this.#userId) return false;
		// #53 #2 & #54/#55: Evaluate against underlying policy `wakeOverride ?? ch.wake` (ignoring transient
		// `cursor.muted`) so posts arriving while muted are stored as `pending` for `unread_only` & `/mattermost sync`,
		// while non-sync auto-push filters muted channels out.
		const cursor = this.#host.store.getChannelCursor(this.agentId, ch.id);
		const underlyingWake =
			cursor?.wakeOverride && cursor.wakeOverride !== "muted" ? cursor.wakeOverride : ch.wake;
		if (underlyingWake === "muted") return false;
		return matchesWakePolicy(input.post.message ?? "", this.#username, { ...ch, wake: underlyingWake });
	}

	start(): void {
		if (this.#running) return;
		this.#running = true;
		for (const ch of this.#config.channels) {
			this.#catchupState.set(ch.id, "catching_up");
		}
		void this.#ensureIdentity().catch(err => this.#logError("Initial getMe failed (will retry on WS connect)", err));
		this.#client.connectWs({
			onStateChange: (state, activeUrl, usingFallback, error) => {
				this.#wsState = state;
				this.#activeUrl = activeUrl;
				this.#usingFallback = usingFallback;
				if (error) this.#lastError = this.#scrub(error);
				else if (state === "connected") this.#lastError = undefined;
				this.#host.ipc.notifyStatusUpdate(this.agentId);
			},
			onHello: (_connectionId, activeUrl) => {
				if (!this.#running) return;
				this.#activeUrl = activeUrl;
				// M2: Mark every channel catching_up BEFORE any live WS events advance cursors.
				for (const ch of this.#config.channels) {
					this.#catchupState.set(ch.id, "catching_up");
				}
				void this.#triggerBackfillAll();
			},
			onPosted: (post, channelId, senderName) => {
				if (!this.#running) return;
				void this.#trackInsert(post.id, this.#handleWsPosted(post, channelId, senderName)).catch(err =>
					this.#logError("WS posted handler failed", err),
				);
			},
			onPostEdited: (post, channelId) => {
				if (!this.#running) return;
				void this.#handleWsPostEdited(post, channelId).catch(err =>
					this.#logError("WS post_edited handler failed", err),
				);
			},
			onPostDeleted: (post, channelId) => {
				if (!this.#running) return;
				this.#handleWsPostDeleted(post, channelId);
			},
			onDisconnect: reason => {
				if (!this.#running) return;
				for (const ch of this.#config.channels) {
					this.#catchupState.set(ch.id, "catching_up");
				}
				this.#lastError = this.#scrub(reason);
				this.#host.ipc.notifyStatusUpdate(this.agentId);
			},
		});
	}

	stop(): void {
		if (!this.#running) return;
		this.#running = false;
		this.#coalescer.stop();
		this.#clearTimers();
		this.#client.close();
		this.#wsState = "disconnected";
	}

	/**
	 * SIGHUP hot-reload in place when transport credentials are unchanged: updates policies and
	 * channels WITHOUT dropping the active Mattermost WebSocket connection.
	 */
	updateConfig(next: ResolvedAgentConfig): void {
		const prevChannelIds = new Set(this.#config.channels.map(c => c.id));
		const channelsChanged = !sameChannelList(this.#config.channels, next.channels);
		this.#config = next;
		if (next.username) this.#username = next.username;
		if (next.userId) this.#userId = next.userId;
		this.#outboundGuard.updateConfig(next.defaults);
		this.#coalescer.updateConfig({
			quietMs: next.defaults.coalesceQuietMs,
			maxMs: next.defaults.coalesceMaxMs,
		});
		if (channelsChanged) {
			this.#rebuildChannelMaps(next.channels);
			const added = next.channels.filter(c => !prevChannelIds.has(c.id));
			if (added.length > 0 && this.#running) {
				for (const ch of added) this.#catchupState.set(ch.id, "catching_up");
				void this.#syncChannels(added);
			}
		}
		this.#host.ipc.notifyStatusUpdate(this.agentId);
	}

	#clearTimers(): void {
		if (this.#breakerResetTimer) {
			clearTimeout(this.#breakerResetTimer);
			this.#breakerResetTimer = null;
		}
		if (this.#nackRetryTimer) {
			clearTimeout(this.#nackRetryTimer);
			this.#nackRetryTimer = null;
		}
		this.#clearBackfillRetryTimer();
	}

	#clearBackfillRetryTimer(): void {
		if (this.#backfillRetryTimer) {
			clearTimeout(this.#backfillRetryTimer);
			this.#backfillRetryTimer = null;
		}
	}

	#scheduleBackfillRetry(): void {
		if (!this.#running || this.#backfillRetryTimer) return;
		const base = Math.max(10, this.#host.backfillRetryBaseMs ?? DEFAULT_BACKFILL_RETRY_BASE_MS);
		const max = Math.max(base, this.#host.backfillRetryMaxMs ?? DEFAULT_BACKFILL_RETRY_MAX_MS);
		const delay = Math.min(max, base * 2 ** Math.min(this.#backfillRetryAttempt, 10));
		this.#backfillRetryAttempt++;
		this.#backfillRetryTimer = setTimeout(() => {
			this.#backfillRetryTimer = null;
			if (!this.#running) return;
			const pendingChannels = this.#config.channels.filter(
				ch => this.#catchupState.get(ch.id) !== "caught_up",
			);
			if (pendingChannels.length === 0) return;
			void this.#triggerBackfillChannels(pendingChannels);
		}, delay);
	}

	async #ensureIdentity(): Promise<void> {
		if (this.#userId && this.#username) return;
		if (!this.#identityPromise) {
			const serverKey = this.#config.url.replace(/\/+$/, "");
			this.#identityPromise = (async () => {
				const me = await this.#client.getMe();
				this.#userId = me.id;
				this.#username = me.username || this.#username;
				this.#userMemoryCache.set(me.id, me);
				this.#host.store.upsertUserCache(serverKey, me, this.#host.now());
			})().finally(() => {
				this.#identityPromise = null;
			});
		}
		await this.#identityPromise;
	}

	async #resolveUser(userId: string, _hintUsername?: string): Promise<MattermostUserInfo> {
		if (!userId) return { id: "", username: "unknown", isBot: null };
		if (userId === this.#userId) {
			return { id: userId, username: this.#username, isBot: true };
		}
		const mem = this.#userMemoryCache.get(userId);
		if (mem) return mem;
		const serverKey = this.#config.url.replace(/\/+$/, "");
		const cached = this.#host.store.getUserCached(serverKey, userId, USER_CACHE_TTL_MS);
		if (cached) {
			this.#userMemoryCache.set(userId, cached);
			return cached;
		}
		try {
			const fetched = await this.#client.getUser(userId);
			if (fetched.isBot !== null && fetched.id === userId) {
				this.#userMemoryCache.set(userId, fetched);
				this.#host.store.upsertUserCache(serverKey, fetched, this.#host.now());
				return fetched;
			}
			// Indeterminate / malformed user record: do not cache and keep immutable ID only.
			return { id: userId, username: sanitizeSenderName(userId), isBot: null };
		} catch {
			// #62 #8: Lookup failure -> unknown sender type (`isBot: null`), NEVER "human",
			// never cached, and never copies an unverified sender_name hint into the outer header.
			return { id: userId, username: sanitizeSenderName(userId), isBot: null };
		}
	}

	#trackInsert<T>(key: string, work: Promise<T>): Promise<T> {
		const settled = work
			.catch(() => {})
			.finally(() => {
				if (this.#pendingInserts.get(key) === settled) this.#pendingInserts.delete(key);
			});
		this.#pendingInserts.set(key, settled);
		return work;
	}

	/** Fetches details for `file_ids` missing from `metadata.files`; failures leave them to placeholder metadata. */
	async #hydrateFiles(post: MattermostPostRaw): Promise<MattermostPostRaw> {
		const files = new Map((post.metadata?.files ?? []).map(info => [info.id, info]));
		const missing = (post.file_ids ?? []).filter(id => !files.has(id));
		if (missing.length === 0) return post;
		const logFailure = (err: unknown): void => {
			const msg = this.#scrub(err instanceof Error ? err.message : String(err));
			this.#host.log("warn", `[${this.agentId}] Attachment metadata lookup failed for post ${post.id}: ${msg}`);
		};
		try {
			for (const info of await this.#client.getPostFilesInfo(post.id)) files.set(info.id, info);
		} catch (err) {
			logFailure(err);
		}
		// In parallel, so an unresponsive server costs one more timeout rather than one per file.
		await Promise.all(
			missing
				.filter(id => !files.has(id))
				.map(async id => {
					try {
						const info = await this.#client.getFileInfo(id);
						if (info) files.set(id, info);
					} catch (err) {
						logFailure(err);
					}
				}),
		);
		return { ...post, metadata: { files: [...files.values()] } };
	}

	async #enrichPost(ch: ResolvedChannelConfig, rawPost: MattermostPostRaw, hintUsername?: string): Promise<EnrichedInboxInput> {
		const [user, post] = await Promise.all([
			this.#resolveUser(rawPost.user_id, hintUsername),
			this.#hydrateFiles(rawPost),
		]);
		return {
			post,
			channelName: ch.name,
			username: user.username,
			isBot: user.isBot,
			boardRootId: ch.boardRootId,
		};
	}

	// ========================================================================
	// M2 Backfill State Machine (`catching_up` -> `caught_up`)
	// ========================================================================

	async #triggerBackfillAll(): Promise<void> {
		await this.#triggerBackfillChannels(this.#config.channels);
	}

	async #triggerBackfillChannels(channels: readonly ResolvedChannelConfig[]): Promise<void> {
		this.#clearBackfillRetryTimer();
		if (this.#backfillInProgress) {
			this.#backfillResyncRequested = true;
			return;
		}
		this.#backfillInProgress = true;
		let targetChannels: readonly ResolvedChannelConfig[] = channels;
		try {
			do {
				this.#backfillResyncRequested = false;
				await this.#syncChannels(targetChannels);
				targetChannels = this.#config.channels;
			} while (this.#backfillResyncRequested && this.#running);
		} finally {
			this.#backfillInProgress = false;
		}
	}

	async #syncChannels(channels: readonly ResolvedChannelConfig[]): Promise<void> {
		if (!this.#running) return;
		this.#wsState = "backfilling";
		this.#host.ipc.notifyStatusUpdate(this.agentId);

		try {
			await this.#ensureIdentity();
		} catch (err) {
			this.#logError("Backfill aborted: getMe failed (will retry with backoff)", err);
			this.#wsState = this.#client.wsState;
			this.#host.ipc.notifyStatusUpdate(this.agentId);
			// #62 #2: Retry with backoff so one transient getMe failure never leaves the agent deaf.
			this.#scheduleBackfillRetry();
			return;
		}

		let insertedAnyPending = false;
		let needsRetry = false;
		for (const ch of channels) {
			if (!this.#running) return;
			try {
				const outcome = await this.#trackInsert(ch.id, this.#backfillChannel(ch));
				if (outcome.insertedPending > 0) insertedAnyPending = true;
				if (outcome.hasUnclosedGap) needsRetry = true;
			} catch (err) {
				this.#logError(`Backfill failed for #${ch.name} (will retry with backoff)`, err);
				needsRetry = true;
			}
		}

		if (this.#running) {
			const anyUncaught = this.#config.channels.some(c => this.#catchupState.get(c.id) !== "caught_up");
			if (needsRetry || anyUncaught) {
				this.#scheduleBackfillRetry();
			} else {
				this.#backfillRetryAttempt = 0;
				this.#clearBackfillRetryTimer();
			}

			this.#wsState = this.#client.wsState === "connected" ? "connected" : this.#client.wsState;
			this.#host.store.enforcePendingCap(this.agentId, this.#config.defaults.maxPendingPerAgent);
			this.#host.store.pruneRetention(
				this.agentId,
				this.#config.defaults.retentionDays,
				this.#config.defaults.maxRetainedRowsPerAgent,
				this.#host.now(),
			);
			try {
				this.#host.attachments.prune();
			} catch (err) {
				this.#logError("Attachment cache pruning failed", err);
			}
			this.#host.ipc.notifyStatusUpdate(this.agentId);
			const deliverable = this.#host.store.getDeliverablePendingCount(this.agentId, this.#effectiveChannels());
			if (this.#manualBacklogHold && !this.#leaseHasSynced && deliverable === 0 && !anyUncaught) {
				// No deliverable backlog existed after initial backfill finished; allow live pushes normally.
				this.#manualBacklogHold = false;
			}
			// Also flush if live posts arrived during catching_up OR backfill added deliverable pending rows.
			if ((insertedAnyPending || deliverable > 0) && !this.#manualBacklogHold) {
				this.#maybeSchedulePush();
			}
		}
	}

	async #backfillChannel(ch: ResolvedChannelConfig): Promise<{ insertedPending: number; hasUnclosedGap: boolean }> {
		// M2: Snapshot durable cursor BEFORE fetching from REST.
		let cursor = this.#host.store.getChannelCursor(this.agentId, ch.id);

		// One-time legacy cursor import (e.g. ~/.local/state/legacy-cursor.json).
		if (!cursor && ch.legacyCursorFile) {
			const imported = this.#host.store.importLegacyCursorFile(this.agentId, ch.id, ch.legacyCursorFile);
			if (imported) {
				cursor = this.#host.store.getChannelCursor(this.agentId, ch.id);
			}
		}

		// Zero-flood initial seed (#13): store recent posts as `skipped`, queue 0 `pending`.
		if (!cursor) {
			const latest = await this.#client.getLatestPosts(ch.id, 60);
			const enriched: EnrichedInboxInput[] = [];
			for (const post of latest) {
				enriched.push(await this.#enrichPost(ch, post));
			}
			this.#host.store.seedChannelCursor(this.agentId, ch.id, enriched, this.#host.now());
			this.#catchupState.set(ch.id, "caught_up");
			return { insertedPending: 0, hasUnclosedGap: false };
		}

		// C1 / M3 backfill (`after` paging + missing-anchor probe + separate `since` + bounded resumable `before`).
		const knownPostIds = new Set(
			this.#host.store.readPosts(this.agentId, ch.id, { limit: 500, boardRootId: ch.boardRootId }).map(p => p.postId),
		);
		const result = await this.#client.fetchChannelBackfill(ch.id, cursor, {
			maxBackwardPages: this.#config.defaults.maxBackfillBackwardPages,
			knownPostIds,
		});

		const enrichedNew: EnrichedInboxInput[] = [];
		for (const post of result.newPosts) {
			const enriched = await this.#enrichPost(ch, post);
			// #62 #8: Only verified human (`isBot === false`) resets the outbound loop breaker — NEVER `null` (unknown).
			if (enriched.isBot === false && enriched.post.user_id !== this.#userId) {
				this.#outboundGuard.recordHumanInbound();
				this.#clearBreakerTimer();
			}
			enrichedNew.push(enriched);
		}
		const enrichedEdited: EnrichedInboxInput[] = [];
		for (const post of result.editedPosts) {
			enrichedEdited.push(await this.#enrichPost(ch, post));
		}

		// M2: Single SQLite transaction inserts backfill rows + edits/deletes + advances durable cursor (or preserves gap).
		const effCh = this.#effectiveChannel(ch);
		const committed = this.#host.store.commitBackfillTransaction(this.agentId, ch.id, {
			newPosts: enrichedNew,
			editedPosts: enrichedEdited,
			deletedPosts: result.deletedPosts,
			selfUserId: this.#userId,
			channelConfig: effCh,
			agentUsername: this.#username,
			shouldWake: input => this.#shouldWake(ch, input),
			nextLastPostId: result.nextLastPostId,
			nextLastCreateAt: result.nextLastCreateAt,
			nextLastUpdateAt: result.nextLastUpdateAt,
			gap: result.gap,
		});
		for (const post of result.deletedPosts) this.#dropCachedFiles(post);

		// #62 #6 / #66: Keep channel in `catching_up` while an unclosed gap exists so live WS posts
		// cannot advance `channel_cursors` past the gap; backoff retry resumes from `gap.resumeBeforePostId`.
		if (result.gap === null) {
			this.#catchupState.set(ch.id, "caught_up");
			return { insertedPending: committed.insertedPending, hasUnclosedGap: false };
		}
		this.#catchupState.set(ch.id, "catching_up");
		return { insertedPending: committed.insertedPending, hasUnclosedGap: true };
	}

	// ========================================================================
	// Live WebSocket Handlers (M2 cursor isolation)
	// ========================================================================

	async #handleWsPosted(post: MattermostPostRaw, channelId: string, senderName?: string): Promise<void> {
		const ch = this.#channelById.get(channelId || post.channel_id);
		if (!ch) return;
		if (post.type && post.type.trim().length > 0) return;

		if (!this.#userId) {
			await this.#ensureIdentity().catch(() => {});
		}

		const enriched = await this.#enrichPost(ch, post, senderName);
		if (!this.#running) return;
		const isSelf = Boolean(this.#userId && post.user_id === this.#userId);

		// Human inbound post immediately resets the M8 autonomous outbound loop breaker.
		// #62 #8: Require verified human (`isBot === false`), NEVER `null` (unknown lookup failure).
		if (!isSelf && enriched.isBot === false) {
			const wasTripped = this.#outboundGuard.getState().tripped;
			this.#outboundGuard.recordHumanInbound();
			this.#clearBreakerTimer();
			if (wasTripped) this.#host.ipc.notifyStatusUpdate(this.agentId);
		}

		const wakeEligible = !isSelf && this.#shouldWake(ch, enriched);
		// M2: Advance durable cursor ONLY when the channel is `caught_up`.
		const advanceCursor = this.#catchupState.get(ch.id) === "caught_up";
		const ingested = this.#host.store.ingestLivePost(this.agentId, enriched, {
			selfUserId: this.#userId,
			wakeEligible,
			advanceCursor,
		});

		if (ingested.inserted && ingested.status === "pending") {
			this.#host.store.enforcePendingCap(this.agentId, this.#config.defaults.maxPendingPerAgent);
			this.#host.ipc.notifyStatusUpdate(this.agentId);
			if (advanceCursor && !this.#effectiveChannel(ch).muted) {
				this.#maybeSchedulePush();
			}
		}
	}

	async #handleWsPostEdited(post: MattermostPostRaw, channelId: string): Promise<void> {
		const ch = this.#channelById.get(channelId || post.channel_id);
		if (!ch) return;
		const enriched = await this.#enrichPost(ch, post);
		if (!this.#running) return;
		this.#host.store.applyPostEdit(this.agentId, enriched);
		// An insert in progress may carry the pre-edit version, so apply the edit again once it lands.
		const inserts = [this.#pendingInserts.get(post.id), this.#pendingInserts.get(ch.id)].filter(p => p !== undefined);
		if (inserts.length === 0) return;
		await Promise.all(inserts);
		if (this.#running) this.#host.store.applyPostEdit(this.agentId, enriched);
	}

	#handleWsPostDeleted(post: MattermostPostRaw, channelId: string): void {
		const ch = this.#channelById.get(channelId || post.channel_id);
		if (!ch) return;
		this.#host.store.applyPostDelete(this.agentId, post.id, post.delete_at || this.#host.now(), post);
		this.#dropCachedFiles(post);
		this.#host.ipc.notifyStatusUpdate(this.agentId);
	}

	#dropCachedFiles(deletedPost: MattermostPostRaw): void {
		try {
			for (const fileId of deletedPost.file_ids ?? []) this.#host.attachments.remove(this.agentId, fileId);
		} catch (err) {
			this.#logError("Removing cached files of a deleted post failed", err);
		}
	}

	// ========================================================================
	// Coalesced Push Delivery (single in_flight invariant, M1, M8)
	// ========================================================================

	#maybeSchedulePush(): void {
		if (!this.#running) return;
		if (this.#manualBacklogHold) return;
		if (!this.#host.ipc.hasActiveLease(this.agentId)) return;
		if (this.#host.store.hasInFlight(this.agentId)) return;
		if (this.#outboundGuard.getState().tripped) return;
		if (this.#host.store.getDeliverablePendingCount(this.agentId, this.#effectiveChannels()) <= 0) return;
		this.#coalescer.schedule();
	}

	#flushCoalescedPush(): void {
		if (!this.#running) return;
		if (this.#manualBacklogHold) return;
		if (!this.#host.ipc.hasActiveLease(this.agentId)) return;
		if (this.#host.store.hasInFlight(this.agentId)) return;
		if (this.#outboundGuard.getState().tripped) return;

		const batch = this.#host.store.snapshotDeliveryBatch(this.agentId, {
			reason: "live",
			defaults: this.#config.defaults,
			agentUsername: this.#username,
			channels: this.#effectiveChannels(),
			includeMuted: false,
		});
		if (!batch) return;

		const sent = this.#host.ipc.pushDelivery(this.agentId, batch);
		if (!sent) {
			this.#host.store.nackDelivery(this.agentId, batch.deliveryId);
			return;
		}
		this.#host.ipc.notifyStatusUpdate(this.agentId);
	}

	#armBreakerResetTimer(nextResetAt?: number): void {
		this.#clearBreakerTimer();
		if (nextResetAt === undefined) return;
		const delay = Math.max(50, nextResetAt - this.#host.now() + 25);
		this.#breakerResetTimer = setTimeout(() => {
			this.#breakerResetTimer = null;
			this.#host.ipc.notifyStatusUpdate(this.agentId);
			this.#maybeSchedulePush();
		}, delay);
	}

	#clearBreakerTimer(): void {
		if (this.#breakerResetTimer) {
			clearTimeout(this.#breakerResetTimer);
			this.#breakerResetTimer = null;
		}
	}

	// ========================================================================
	// IpcAgentTarget Implementation
	// ========================================================================

	getChannelStatuses(): ChannelStatusSnapshot[] {
		return this.#config.channels.map(ch => {
			const cursor = this.#host.store.getChannelCursor(this.agentId, ch.id);
			const counts = this.#host.store.getCounts(this.agentId, ch.id);
			const wake = cursor?.wakeOverride ?? ch.wake;
			const muted = cursor?.muted === true || wake === "muted";
			return {
				id: ch.id,
				name: ch.name,
				wake,
				muted,
				...(ch.boardRootId ? { boardRootId: ch.boardRootId } : {}),
				catchupState: this.#catchupState.get(ch.id) ?? "catching_up",
				pendingCount: counts.pending,
				inFlightCount: counts.inFlight,
				lastCreateAt: cursor?.lastCreateAt ?? 0,
				lastPostId: cursor?.lastPostId ?? null,
				...(cursor?.gap ? { backfillGap: cursor.gap } : {}),
			};
		});
	}

	getStatus(lease: LeaseSnapshot): AgentStatusSnapshot {
		const counts = this.#host.store.getCounts(this.agentId);
		const guard = this.#outboundGuard.getState();
		return {
			agentId: this.agentId,
			profilePath: this.profilePath,
			username: this.#username,
			userId: this.#userId,
			wsState: this.#wsState,
			activeUrl: this.#activeUrl,
			usingFallback: this.#usingFallback,
			...(this.#lastError ? { lastError: this.#lastError } : {}),
			leaseRole: lease.role,
			...(lease.holder ? { leaseHolder: lease.holder } : {}),
			unreadCount: counts.pending,
			inFlightCount: counts.inFlight,
			loopBreakerTripped: guard.tripped,
			...(guard.reason ? { loopBreakerReason: guard.reason } : {}),
			outboundRemainingPerMin: guard.remainingPerMin,
			...(this.#config.defaults.operatorUserIds.length > 0
				? { operatorUserIds: [...this.#config.defaults.operatorUserIds] }
				: {}),
			channels: this.getChannelStatuses(),
			daemonUptimeMs: this.#host.getDaemonUptimeMs(),
		};
	}

	reconcileOnHello(
		heldDeliveries: readonly ReconcileDeliveryRef[],
		persistedDeliveries: readonly ReconcileDeliveryRef[],
	): { acked: number; reAdopted: number } {
		return this.#host.store.reconcileOnHello(this.agentId, heldDeliveries, persistedDeliveries);
	}

	pull(options: { maxPosts?: number; includeMuted?: boolean; reason: "backlog" | "sync" }): DeliveryBatch | null {
		if (options.reason === "sync") {
			this.#leaseHasSynced = true;
			this.#manualBacklogHold = false;
			this.#outboundGuard.resetBreaker();
			this.#clearBreakerTimer();
		}
		this.#coalescer.cancel();
		// #54/#55: Only `sync` may include muted rows; startup `backlog` excludes muted channels.
		const includeMuted = options.reason === "sync" ? options.includeMuted !== false : false;
		return this.#host.store.snapshotDeliveryBatch(this.agentId, {
			reason: options.reason,
			defaults: this.#config.defaults,
			agentUsername: this.#username,
			channels: this.#effectiveChannels(),
			includeMuted,
			maxPosts: options.maxPosts,
		});
	}

	pullOverflow(
		deliveryId: string,
		cursor?: number,
		maxPosts?: number,
		maxBytes?: number,
	): PullOverflowOkData | null {
		return this.#host.store.pullOverflowPage(
			this.agentId,
			deliveryId,
			cursor,
			maxPosts,
			maxBytes ?? this.#config.defaults.overflowPageMaxBytes,
			this.#config.defaults.operatorUserIds,
		);
	}

	ack(deliveryId: string): number {
		return this.#host.store.ackDelivery(this.agentId, deliveryId);
	}

	nack(deliveryId: string, _reason?: string): number {
		return this.#host.store.nackDelivery(this.agentId, deliveryId);
	}

	held(deliveryId: string): number {
		return this.#host.store.countInFlightForDelivery(this.agentId, deliveryId);
	}

	revertInFlight(): number {
		return this.#host.store.revertAgentInFlight(this.agentId);
	}

	hasInFlight(): boolean {
		return this.#host.store.hasInFlight(this.agentId);
	}

	onLeaseAcquired(): void {
		// #53 #6: When `startupBacklogPolicy === "manual"` and deliverable unread posts exist (or backfill
		// is still catching up) on connect, hold auto-push on this lease until explicit `/mattermost sync`.
		this.#leaseHasSynced = false;
		const deliverable = this.#host.store.getDeliverablePendingCount(this.agentId, this.#effectiveChannels());
		const anyCatchingUp = [...this.#catchupState.values()].some(state => state === "catching_up");
		this.#manualBacklogHold =
			this.#config.defaults.startupBacklogPolicy === "manual" && (deliverable > 0 || anyCatchingUp);
	}

	onLeaseReleased(): void {
		this.#leaseHasSynced = false;
		this.#manualBacklogHold = false;
		this.#coalescer.cancel();
		if (this.#nackRetryTimer) {
			clearTimeout(this.#nackRetryTimer);
			this.#nackRetryTimer = null;
		}
	}

	onPostAcked(): void {
		// Deliver any posts that arrived while the previous batch was in flight (e.g. mid-summary).
		this.#maybeSchedulePush();
	}

	onPostNacked(): void {
		if (!this.#running || !this.#host.ipc.hasActiveLease(this.agentId)) return;
		clearTimeout(this.#nackRetryTimer ?? undefined);
		this.#nackRetryTimer = setTimeout(() => {
			this.#nackRetryTimer = null;
			this.#maybeSchedulePush();
		}, NACK_RETRY_DELAY_MS);
	}

	#resolveChannel(channelRef?: string): ResolvedChannelConfig {
		if (!channelRef || !channelRef.trim()) {
			if (this.#config.channels.length === 1) return this.#config.channels[0]!;
			throw new IpcError(
				"channel_not_found",
				this.#config.channels.length === 0
					? `No channels configured for agent ${this.agentId}`
					: `Multiple channels configured (${this.#config.channels.map(c => c.name).join(", ")}); specify channel`,
			);
		}
		const trimmed = channelRef.trim().replace(/^#/, "");
		const byId = this.#channelById.get(trimmed);
		if (byId) return byId;
		const byName = this.#channelByName.get(trimmed.toLowerCase());
		if (byName) return byName;
		throw new IpcError("channel_not_found", `Unknown channel "${channelRef}" for agent ${this.agentId}`);
	}

	async #uploadAttachments(channelId: string, prepared: readonly PreparedAttachment[]): Promise<MattermostFileInfoRaw[]> {
		const uploaded: MattermostFileInfoRaw[] = [];
		for (const file of prepared) {
			try {
				uploaded.push(await this.#client.uploadFile(channelId, file.filename, file.bytes, file.mimeType));
			} catch (err) {
				const msg = this.#scrub(err instanceof Error ? err.message : String(err));
				throw new IpcError(
					err instanceof MattermostHttpError && err.status === 413 ? "file_too_large" : "upstream_error",
					`Mattermost upload of "${file.filename}" failed (nothing was posted): ${msg}`,
				);
			}
		}
		return uploaded;
	}

	async post(params: {
		channel?: string;
		message: string;
		rootId?: string;
		replyToPostId?: string;
		attachments?: readonly PostAttachmentInput[];
	}): Promise<PostOkData> {
		// #62 #7: Synchronously reserve an outbound rate-limit slot BEFORE any await so concurrent
		// calls cannot bypass `maxPostsPerMinute` or `maxBurstPosts`.
		const reserved = this.#outboundGuard.reserveOutboundSlot();
		if (!reserved.allowed) {
			throw new IpcError("rate_limited", reserved.reason, {
				retryAfterMs: reserved.retryAfterMs,
			});
		}

		let ch: ResolvedChannelConfig;
		let files: MattermostFileInfoRaw[] = [];
		let effectiveRootId = params.rootId?.trim() || "";
		let resolvedChannelRef = params.channel;

		try {
			// Top-level default (#13/#19): root_id stays "" unless rootId or replyToPostId is explicitly passed.
			if (!effectiveRootId && params.replyToPostId?.trim()) {
				const targetPostId = params.replyToPostId.trim();
				const local = this.#host.store.getPostById(this.agentId, targetPostId);
				if (local) {
					effectiveRootId = local.rootId || local.postId;
					if (!resolvedChannelRef) resolvedChannelRef = local.channelId;
				} else {
					const remote = await this.#client.getPost(targetPostId).catch(() => null);
					if (remote) {
						effectiveRootId = remote.root_id || remote.id;
						if (!resolvedChannelRef && this.#channelById.has(remote.channel_id)) {
							resolvedChannelRef = remote.channel_id;
						}
					} else {
						effectiveRootId = targetPostId;
					}
				}
			}

			ch = this.#resolveChannel(resolvedChannelRef);

			if (params.attachments && params.attachments.length > 0) {
				// Every file is validated before the first upload, so one bad path never leaks the others.
				const prepared = await prepareUploadAttachments(params.attachments, {
					limits: this.#config.defaults,
					...this.#host.getUploadSecrets(),
					env: this.#host.env,
				});
				files = await this.#uploadAttachments(ch.id, prepared);
			}
		} catch (err) {
			// Failed before createPost (channel, attachment, or upload) -> safely release reserved slot.
			this.#outboundGuard.releaseOutboundSlot(reserved.reservation);
			throw err;
		}

		let created: MattermostPostRaw;
		try {
			created = await this.#client.createPost(
				ch.id,
				params.message,
				effectiveRootId || undefined,
				undefined,
				files.map(f => f.id),
			);
		} catch (err) {
			const definitelyNotCreated = err instanceof MattermostHttpError && err.status >= 400 && err.status < 500;
			if (definitelyNotCreated) {
				// Server rejected with 4xx without creating post -> safe to release slot.
				this.#outboundGuard.releaseOutboundSlot(reserved.reservation);
			} else {
				this.#outboundGuard.consumeOutboundSlot(reserved.reservation);
			}
			const msg = this.#scrub(err instanceof Error ? err.message : String(err));
			const hint = definitelyNotCreated
				? ""
				: " (may have been posted; check mattermost_read before retrying)";
			throw new IpcError("upstream_error", `Mattermost createPost failed: ${msg}${hint}`);
		}

		const now = this.#host.now();
		const guardState = this.#outboundGuard.commitOutboundSlot(reserved.reservation, { autonomous: true, now });
		if (guardState.tripped) {
			this.#coalescer.cancel();
			this.#armBreakerResetTimer(guardState.nextResetAt);
		}

		const finalRootId = created.root_id || "";
		this.#host.store.recordOutboundPost(this.agentId, ch.id, finalRootId, created.id, true, now);
		// Store self-post as `skipped` locally so `mattermost_read` includes it immediately.
		this.#host.store.ingestLivePost(
			this.agentId,
			{
				post: files.length > 0 ? { ...created, file_ids: files.map(f => f.id), metadata: { files } } : created,
				channelName: ch.name,
				username: this.#username,
				isBot: true,
				boardRootId: ch.boardRootId,
			},
			{
				selfUserId: this.#userId || created.user_id,
				wakeEligible: false,
				advanceCursor: this.#catchupState.get(ch.id) === "caught_up",
			},
		);

		return {
			postId: created.id,
			channelId: ch.id,
			channelName: ch.name,
			rootId: finalRootId,
			createAt: created.create_at,
			loopBreakerTripped: guardState.tripped,
			...(files.length > 0 ? { attachments: files.map(fileInfoToMeta) } : {}),
		};
	}

	#fileError(fileId: string, err: unknown): IpcError {
		if (err instanceof MattermostFileTooLargeError) {
			const limit = formatByteSize(err.maxBytes);
			return new IpcError("file_too_large", `File ${fileId} exceeds the ${limit} download limit`);
		}
		if (err instanceof MattermostHttpError) {
			if (err.status === 404) return new IpcError("file_not_found", `File ${fileId} not found`);
			if (err.status === 403) {
				return new IpcError("channel_not_found", `File ${fileId} is not in a channel this agent can access`);
			}
		}
		const msg = this.#scrub(err instanceof Error ? err.message : String(err));
		return new IpcError("upstream_error", `Mattermost download of file ${fileId} failed: ${msg}`);
	}

	/**
	 * Resolves a file's metadata and owning channel from the mailbox, else from the server. Servers can keep
	 * reporting a file as live after its post is deleted, so the post itself must still exist and carry it.
	 */
	async #locateFile(fileId: string): Promise<{ meta: AttachmentMeta; channelId: string; postId?: string }> {
		const notFound = new IpcError("file_not_found", `File ${fileId} not found`);
		const stored = this.#host.store.getAttachmentMeta(this.agentId, fileId);
		if (stored?.deleted) throw notFound;
		// `size: 0` marks placeholder metadata recorded when the server lookup failed.
		if (stored && stored.size > 0) return { meta: stored, channelId: stored.channelId, postId: stored.postId };
		try {
			const info = await this.#client.getFileInfo(fileId);
			if (!info || info.delete_at) throw notFound;
			if (!info.post_id) return { meta: fileInfoToMeta(info), channelId: info.channel_id ?? "" };
			const post = await this.#client.getPost(info.post_id);
			if (!post || post.delete_at || (post.file_ids && !post.file_ids.includes(fileId))) throw notFound;
			return { meta: fileInfoToMeta(info), channelId: post.channel_id, postId: post.id };
		} catch (err) {
			throw err instanceof IpcError ? err : this.#fileError(fileId, err);
		}
	}

	async downloadFile(fileId: string): Promise<DownloadFileOkData> {
		try {
			return await this.#downloadLiveFile(fileId);
		} catch (err) {
			if (err instanceof IpcError && err.code === "file_not_found") this.#host.attachments.remove(this.agentId, fileId);
			throw err;
		}
	}

	async #downloadLiveFile(fileId: string): Promise<DownloadFileOkData> {
		const { meta, channelId, postId } = await this.#locateFile(fileId);
		const ch = this.#channelById.get(channelId);
		if (!ch) {
			throw new IpcError(
				"channel_not_found",
				`File ${fileId} does not belong to a configured channel for agent ${this.agentId}`,
			);
		}
		const maxBytes = this.#config.defaults.maxDownloadBytes;
		if (meta.size > maxBytes) throw this.#fileError(fileId, new MattermostFileTooLargeError(maxBytes));

		const cached = this.#host.attachments.get(this.agentId, fileId, meta.size);
		let bytes = cached?.bytes;
		if (!bytes) {
			try {
				bytes = await this.#client.downloadFile(fileId, maxBytes);
			} catch (err) {
				throw this.#fileError(fileId, err);
			}
		}
		// The post may have been deleted while the server was being queried.
		if (postId && this.#host.store.isPostDeleted(this.agentId, postId)) {
			throw new IpcError("file_not_found", `File ${fileId} not found`);
		}
		const localPath = cached?.path ?? this.#host.attachments.put(this.agentId, fileId, bytes);
		return {
			fileId,
			...(postId ? { postId } : {}),
			channelId: ch.id,
			channelName: ch.name,
			name: sanitizeAttachmentName(meta.name),
			mimeType: meta.mimeType,
			detectedMimeType: sniffMagicMime(bytes, meta.mimeType),
			size: bytes.length,
			...(meta.width ? { width: meta.width } : {}),
			...(meta.height ? { height: meta.height } : {}),
			localPath,
			sha256: createHash("sha256").update(bytes).digest("hex"),
			cached: cached !== null,
		};
	}

	async reply(params: { postId: string; channel?: string; message: string }): Promise<PostOkData> {
		return this.post({
			channel: params.channel,
			message: params.message,
			replyToPostId: params.postId,
		});
	}

	async read(params: {
		channel?: string;
		rootId?: string;
		limit?: number;
		before?: string;
		after?: string;
		unreadOnly?: boolean;
	}): Promise<ReadOkData> {
		const limit = Math.max(1, Math.min(200, Math.floor(params.limit ?? 30)));
		const direction: "forward" | "backward" = params.after && !params.before ? "forward" : "backward";
		let channelRef = params.channel;
		if (!channelRef && params.rootId) {
			const local = this.#host.store.getPostById(this.agentId, params.rootId);
			if (local) channelRef = local.channelId;
		}
		const ch = this.#resolveChannel(channelRef);

		const finalizeRead = (posts: DeliveryPost[], source: "live" | "mailbox"): ReadOkData => {
			const capped = capReadPostsByBytes(posts, direction);
			return {
				channelId: ch.id,
				channelName: ch.name,
				source,
				posts: capped.posts,
				...(capped.truncated
					? {
							truncated: true,
							totalAvailable: capped.totalAvailable,
							...(capped.nextBefore ? { nextBefore: capped.nextBefore } : {}),
							...(capped.nextAfter ? { nextAfter: capped.nextAfter } : {}),
						}
					: {}),
			};
		};

		if (params.unreadOnly) {
			const posts = this.#host.store.readPosts(this.agentId, ch.id, {
				rootId: params.rootId,
				limit,
				before: params.before,
				after: params.after,
				unreadOnly: true,
				boardRootId: ch.boardRootId,
				operatorUserIds: this.#config.defaults.operatorUserIds,
			});
			return finalizeRead(posts, "mailbox");
		}

		try {
			let rawPosts: MattermostPostRaw[];
			if (params.rootId) {
				rawPosts = await this.#client.getThread(params.rootId);
				// #62 #10: Reject threads belonging to another/unconfigured channel instead of mislabelling them.
				const foreign = rawPosts.find(p => p.channel_id && p.channel_id !== ch.id);
				if (foreign) {
					throw new IpcError(
						"channel_not_found",
						`Thread ${params.rootId} belongs to channel ${foreign.channel_id}, not configured channel #${ch.name}`,
					);
				}
			} else if (params.before) {
				rawPosts = await this.#client.getPostsBefore(ch.id, params.before, limit);
			} else if (params.after) {
				rawPosts = await this.#client.getPostsAfter(ch.id, params.after, limit);
			} else {
				rawPosts = await this.#client.getLatestPosts(ch.id, limit);
			}

			let filtered = rawPosts
				.filter(p => (!p.channel_id || p.channel_id === ch.id) && !p.delete_at && (!p.type || p.type.trim().length === 0))
				.sort((a, b) => a.create_at - b.create_at || a.id.localeCompare(b.id));

			// #66 detail 5: Support `before` / `after` slicing on `root_id` threads too so truncated thread reads page cleanly.
			if (params.rootId) {
				if (params.before) {
					const idx = filtered.findIndex(p => p.id === params.before);
					if (idx >= 0) filtered = filtered.slice(0, idx);
				}
				if (params.after) {
					const idx = filtered.findIndex(p => p.id === params.after);
					if (idx >= 0) filtered = filtered.slice(idx + 1);
				}
			}

			const sliced =
				filtered.length > limit
					? direction === "forward"
						? filtered.slice(0, limit)
						: filtered.slice(filtered.length - limit)
					: filtered;
			const resolvedRows: Array<{
				p: MattermostPostRaw;
				user: MattermostUserInfo;
				attachments: AttachmentMeta[];
			}> = [];
			for (const p of sliced) {
				const user = await this.#resolveUser(p.user_id);
				const attachments = attachmentsFromPost(await this.#hydrateFiles(p));
				resolvedRows.push({ p, user, attachments });
			}
			// Snapshot operator policy ONCE synchronously after all awaits complete so a concurrent
			// SIGHUP cannot produce mixed policy versions inside one response.
			const currentOperatorIds = this.#config.defaults.operatorUserIds;
			const posts: DeliveryPost[] = resolvedRows.map(({ p, user, attachments }) => {
				const isOperator = isVerifiedOperatorUser(p.user_id, user.isBot, currentOperatorIds);
				return {
					postId: p.id,
					channelId: p.channel_id || ch.id,
					channelName: ch.name,
					rootId: p.root_id || "",
					threadTag: computeThreadTag(p.id, p.root_id, ch.boardRootId),
					userId: p.user_id,
					username: user.username,
					isBot: user.isBot,
					...(isOperator ? { isOperator: true } : {}),
					message: p.message ?? "",
					truncated: false,
					createAt: p.create_at,
					updateAt: p.update_at,
					...(attachments.length > 0 ? { attachments } : {}),
				};
			});
			return finalizeRead(posts, "live");
		} catch (err) {
			if (err instanceof IpcError) throw err;
			const posts = this.#host.store.readPosts(this.agentId, ch.id, {
				rootId: params.rootId,
				limit,
				before: params.before,
				after: params.after,
				unreadOnly: false,
				boardRootId: ch.boardRootId,
				operatorUserIds: this.#config.defaults.operatorUserIds,
			});
			return finalizeRead(posts, "mailbox");
		}
	}

	updatePolicy(params: {
		channel?: string;
		wake?: WakePolicy;
		muted?: boolean;
		resetBreaker?: boolean;
	}): PolicyOkData {
		if (params.resetBreaker) {
			this.#outboundGuard.resetBreaker();
			this.#clearBreakerTimer();
		}
		if (params.wake !== undefined || params.muted !== undefined) {
			const targets = params.channel ? [this.#resolveChannel(params.channel)] : this.#config.channels;
			for (const ch of targets) {
				this.#host.store.setChannelPolicy(this.agentId, ch.id, {
					...(params.muted !== undefined ? { muted: params.muted } : {}),
					...(params.wake !== undefined ? { wakeOverride: params.wake } : {}),
				});
			}
		}
		this.#maybeSchedulePush();
		return {
			channels: this.getChannelStatuses(),
			loopBreakerTripped: this.#outboundGuard.getState().tripped,
		};
	}

	reconnect(): void {
		for (const ch of this.#config.channels) {
			this.#catchupState.set(ch.id, "catching_up");
		}
		this.#client.reconnectWs();
	}
}

// ============================================================================
// DaemonSupervisor (Multi-Agent Process Coordinator)
// ============================================================================

export class DaemonSupervisor implements IpcBackend {
	readonly #deps: SupervisorDeps;
	readonly #env: Record<string, string | undefined>;
	readonly #now: () => number;
	readonly #socketPathOverride?: string;
	readonly #dbPathOverride?: string;
	readonly #attachmentsDirOverride?: string;
	readonly #ipcHeartbeatMsOverride?: number;
	readonly #ipcPongTimeoutMsOverride?: number;
	readonly #backfillRetryBaseMsOverride?: number;
	readonly #backfillRetryMaxMsOverride?: number;

	#startedAt = 0;
	#started = false;
	#store: MailboxStoreApi | null = null;
	#ipc: IpcServer | null = null;
	#attachments: AttachmentCache | null = null;
	#configPath = "";
	#defaults: DaemonDefaults = { ...DEFAULT_DAEMON_DEFAULTS };
	#registryPath = "";
	#socketPath = "";
	#dbPath = "";
	readonly #agentsByProfile = new Map<string, AgentSupervisor>();
	readonly #agentsById = new Map<string, AgentSupervisor>();
	readonly #registeringProfiles = new Map<string, Promise<AgentSupervisor>>();

	constructor(options: DaemonSupervisorOptions = {}) {
		const deps = options.deps ?? createDefaultSupervisorDeps();
		this.#deps = deps;
		this.#env = deps.env ?? process.env;
		this.#now = deps.now ?? Date.now;
		this.#socketPathOverride = options.socketPath;
		this.#dbPathOverride = options.dbPath;
		this.#attachmentsDirOverride = options.attachmentsDir;
		this.#ipcHeartbeatMsOverride = options.ipcHeartbeatMs;
		this.#ipcPongTimeoutMsOverride = options.ipcPongTimeoutMs;
		this.#backfillRetryBaseMsOverride = options.backfillRetryBaseMs;
		this.#backfillRetryMaxMsOverride = options.backfillRetryMaxMs;
		this.isProcessAlive = deps.isProcessAlive;
		this.onLog = deps.onLog;
	}

	readonly isProcessAlive?: (pid: number) => boolean;
	readonly onLog?: (level: "info" | "warn" | "error", msg: string) => void;

	get socketPath(): string {
		return this.#socketPath;
	}

	get dbPath(): string {
		return this.#dbPath;
	}

	get store(): MailboxStoreApi {
		if (!this.#store) throw new Error("DaemonSupervisor is not started");
		return this.#store;
	}

	get ipc(): IpcServer {
		if (!this.#ipc) throw new Error("DaemonSupervisor is not started");
		return this.#ipc;
	}

	getAgentSupervisor(profilePath: string): AgentSupervisor | null {
		return this.#agentsByProfile.get(this.canonicalizeProfilePath(profilePath)) ?? null;
	}

	async start(): Promise<void> {
		if (this.#started) return;
		this.#startedAt = this.#now();

		const loaded = this.#deps.config.loadDaemonConfiguration(this.#env);
		for (const warn of loaded.warnings) this.onLog?.("warn", warn);

		this.#defaults = loaded.defaults;
		this.#configPath = loaded.configPath;
		this.#registryPath = loaded.registryPath;
		const attachmentsDir =
			this.#attachmentsDirOverride ?? loaded.defaults.attachmentsDir ?? resolveDefaultAttachmentsDir(this.#env);
		this.#attachments = new AttachmentCache(
			resolve(expandHome(attachmentsDir, this.#env)),
			{ maxBytes: loaded.defaults.attachmentCacheMaxBytes, retentionDays: loaded.defaults.retentionDays },
			this.#now,
		);
		this.#socketPath = this.#socketPathOverride ?? loaded.defaults.socketPath ?? resolveDefaultSocketPath(this.#env);
		this.#dbPath = this.#dbPathOverride ?? loaded.defaults.dbPath ?? resolveDefaultDbPath(this.#env);

		// #62 #4 / #66: Claim exclusive ownership of the Unix socket BEFORE opening SQLite or
		// reverting `in_flight` rows, while deferring incoming IPC requests until DB + agents are ready.
		const ipc = new IpcServer({
			socketPath: this.#socketPath,
			backend: this,
			now: this.#now,
			deferReady: true,
		});
		await ipc.start();
		this.#ipc = ipc;

		try {
			this.#store = this.#deps.createStore(this.#dbPath);
			// M1/C4: Revert any orphaned in_flight deliveries from a prior daemon process.
			const reverted = this.#store.revertAllInFlightOnStartup();
			if (reverted > 0) {
				this.onLog?.("info", `Reverted ${reverted} orphaned in-flight post(s) to pending on startup`);
			}

			this.#started = true;
			for (const [, agentCfg] of loaded.agents) {
				this.#startAgentSupervisor(agentCfg);
			}
			ipc.markReady();
		} catch (err) {
			const error = err instanceof Error ? err : new Error(String(err));
			ipc.failStartup(error);
			await ipc.stop().catch(() => {});
			this.#ipc = null;
			this.#started = false;
			if (this.#store) {
				this.#store.close();
				this.#store = null;
			}
			throw err;
		}
	}

	async stop(): Promise<void> {
		if (!this.#started) return;
		this.#started = false;

		if (this.#ipc) {
			await this.#ipc.stop();
			this.#ipc = null;
		}
		for (const agent of this.#agentsByProfile.values()) {
			agent.stop();
		}
		this.#agentsByProfile.clear();
		this.#agentsById.clear();
		this.#registeringProfiles.clear();

		if (this.#store) {
			this.#store.close();
			this.#store = null;
		}
	}

	/**
	 * SIGHUP hot-reload: diffs canonical `profilePath`s, updates unchanged agents in place WITHOUT
	 * dropping their live WebSocket connections, starts newly added agents, and stops removed ones.
	 */
	reloadConfig(): { added: string[]; updated: string[]; removed: string[]; warnings: string[] } {
		if (!this.#started) throw new Error("DaemonSupervisor is not started");
		const loaded = this.#deps.config.loadDaemonConfiguration(this.#env);
		for (const warn of loaded.warnings) this.onLog?.("warn", warn);

		this.#defaults = loaded.defaults;
		this.#registryPath = loaded.registryPath;
		this.#attachments?.updateLimits({
			maxBytes: loaded.defaults.attachmentCacheMaxBytes,
			retentionDays: loaded.defaults.retentionDays,
		});

		const added: string[] = [];
		const updated: string[] = [];
		const removed: string[] = [];

		// 1. Remove profiles no longer present in config/registry.
		for (const [profilePath, supervisor] of [...this.#agentsByProfile.entries()]) {
			if (!loaded.agents.has(profilePath)) {
				this.#ipc?.revokeAgentLeases(supervisor.agentId, "config_removed");
				supervisor.stop();
				this.#agentsByProfile.delete(profilePath);
				this.#agentsById.delete(supervisor.agentId);
				removed.push(supervisor.agentId);
			}
		}

		// 2. Add new or update existing profiles.
		for (const [profilePath, nextCfg] of loaded.agents) {
			const existing = this.#agentsByProfile.get(profilePath);
			if (!existing) {
				this.#startAgentSupervisor(nextCfg);
				added.push(nextCfg.agentId);
				continue;
			}
			if (sameTransportCredentials(existing.config, nextCfg)) {
				// Preserve live WebSocket connection!
				existing.updateConfig(nextCfg);
				updated.push(nextCfg.agentId);
			} else {
				// #62 #9: Transport credentials (e.g. rotated token) changed while profile stays configured:
				// swap in the new supervisor BEFORE emitting `lease_revoked { reason: "config_reloaded" }`
				// so the extension's immediate re-`hello` binds cleanly to the rotated client.
				existing.stop();
				this.#agentsByProfile.delete(profilePath);
				this.#agentsById.delete(existing.agentId);
				this.#startAgentSupervisor(nextCfg);
				this.#ipc?.revokeAgentLeases(existing.agentId, "config_reloaded");
				updated.push(nextCfg.agentId);
			}
		}

		return { added, updated, removed, warnings: loaded.warnings };
	}

	/**
	 * Dynamically registers a valid writable `profilePath` (with a strict `0600` sidecar) into
	 * `registry.json` and launches its supervisor so it stays supervised even after disconnecting.
	 */
	async registerDynamicProfile(profilePath: string): Promise<AgentSupervisor> {
		const canonical = this.canonicalizeProfilePath(profilePath);
		const existing = this.#agentsByProfile.get(canonical);
		if (existing) return existing;

		const pending = this.#registeringProfiles.get(canonical);
		if (pending) return pending;

		const task = (async () => {
			let resolved: ResolvedAgentConfig | null;
			const sidecarWarnings: string[] = [];
			try {
				resolved = this.#deps.config.resolveSidecarForProfile(canonical, this.#defaults, this.#env, sidecarWarnings);
			} catch (err) {
				const msg = err instanceof Error ? err.message : String(err);
				throw new IpcError("invalid_sidecar", `Invalid Mattermost sidecar for ${canonical}: ${msg}`);
			}
			if (!resolved) {
				throw new IpcError(
					"unmapped_profile",
					`No Mattermost sidecar (mattermost.json / mattermost.env) or config mapping found for ${canonical}`,
				);
			}

			// Avoid agentId collision with a different profilePath.
			const idCollision = this.#agentsById.get(resolved.agentId);
			if (idCollision && idCollision.profilePath !== canonical) {
				throw new IpcError(
					"invalid_sidecar",
					`Agent ID "${resolved.agentId}" is already bound to ${idCollision.profilePath}`,
				);
			}

			for (const warn of sidecarWarnings) this.onLog?.("warn", warn);
			this.#deps.config.registerProfileInRegistry(this.#registryPath, canonical, resolved.agentId);
			return this.#startAgentSupervisor(resolved);
		})().finally(() => {
			this.#registeringProfiles.delete(canonical);
		});

		this.#registeringProfiles.set(canonical, task);
		return task;
	}

	#uploadSecrets(): { sensitivePaths: string[]; secrets: string[] } {
		const agents = [...this.#agentsByProfile.values()].map(agent => agent.config);
		return {
			sensitivePaths: [
				this.#configPath,
				this.#registryPath,
				this.#dbPath,
				`${this.#dbPath}-wal`,
				`${this.#dbPath}-shm`,
				this.#socketPath,
				this.#defaults.pidPath ?? resolveDefaultPidPath(this.#env),
				...agents.flatMap(agent => agent.sensitivePaths ?? []),
			],
			secrets: agents.map(agent => agent.token),
		};
	}

	#startAgentSupervisor(cfg: ResolvedAgentConfig): AgentSupervisor {
		if (!this.#attachments) throw new Error("DaemonSupervisor is not started");
		const client = this.#deps.createClient(cfg);
		const supervisor = new AgentSupervisor(cfg, client, {
			store: this.store,
			ipc: this.ipc,
			attachments: this.#attachments,
			env: this.#env,
			getUploadSecrets: () => this.#uploadSecrets(),
			now: this.#now,
			backfillRetryBaseMs: this.#backfillRetryBaseMsOverride,
			backfillRetryMaxMs: this.#backfillRetryMaxMsOverride,
			getDaemonUptimeMs: () => this.getDaemonUptimeMs(),
			log: (level, msg) => this.onLog?.(level, msg),
		});
		this.#agentsByProfile.set(cfg.profilePath, supervisor);
		this.#agentsById.set(cfg.agentId, supervisor);
		supervisor.start();
		return supervisor;
	}

	// ========================================================================
	// IpcBackend Implementation
	// ========================================================================

	canonicalizeProfilePath(profilePath: string): string {
		return this.#deps.config.canonicalizeProfilePath(profilePath);
	}

	previewAgentForHello(profilePath: string): AgentEligibilityPreview {
		const canonical = this.canonicalizeProfilePath(profilePath);
		const existing = this.#agentsByProfile.get(canonical);
		if (existing) {
			return {
				canonicalProfilePath: canonical,
				allowSubagentPresence: existing.defaults.allowSubagentPresence,
				allowHeadless: existing.defaults.allowHeadless,
			};
		}
		let resolved: ResolvedAgentConfig | null;
		try {
			resolved = this.#deps.config.resolveSidecarForProfile(canonical, this.#defaults, this.#env);
		} catch (err) {
			const msg = err instanceof Error ? err.message : String(err);
			throw new IpcError("invalid_sidecar", `Invalid Mattermost sidecar for ${canonical}: ${msg}`);
		}
		if (!resolved) {
			throw new IpcError(
				"unmapped_profile",
				`No Mattermost sidecar (mattermost.json / mattermost.env) or config mapping found for ${canonical}`,
			);
		}
		return {
			canonicalProfilePath: canonical,
			allowSubagentPresence: resolved.defaults.allowSubagentPresence,
			allowHeadless: resolved.defaults.allowHeadless,
		};
	}

	async ensureAgentForHello(canonicalProfilePath: string): Promise<IpcAgentTarget> {
		return this.registerDynamicProfile(canonicalProfilePath);
	}

	findAgentByProfilePath(profilePath: string): IpcAgentTarget | null {
		return this.#agentsByProfile.get(this.canonicalizeProfilePath(profilePath)) ?? null;
	}

	findAgentById(agentId: string): IpcAgentTarget | null {
		return this.#agentsById.get(agentId) ?? null;
	}

	getFirstAgent(): IpcAgentTarget | null {
		for (const agent of this.#agentsByProfile.values()) return agent;
		return null;
	}

	getDaemonUptimeMs(): number {
		return this.#started ? Math.max(0, this.#now() - this.#startedAt) : 0;
	}

	getSupervisedAgentCount(): number {
		return this.#agentsByProfile.size;
	}

	getDefaultHeartbeat(): { ipcHeartbeatMs: number; ipcPongTimeoutMs: number } {
		return {
			ipcHeartbeatMs: this.#ipcHeartbeatMsOverride ?? this.#defaults.ipcHeartbeatMs,
			ipcPongTimeoutMs: this.#ipcPongTimeoutMsOverride ?? this.#defaults.ipcPongTimeoutMs,
		};
	}
}
