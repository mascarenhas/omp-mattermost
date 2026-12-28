// omp-mattermost extension entrypoint: binds an eligible persistent omp session to the host
// omp-mattermostd presence daemon over its private 0600 Unix domain socket (zero tokens in
// extension memory, LLM context, transcripts, or tool output).
//
// Enforces locked protocol clauses M1, M4, M5, M6, C2, C3, C4, #25, #28, and #29:
// - M6: Refuses `profileReadOnly: true` unconditionally; allows writable subagents
//   (`agentKind === "sub" && !profileReadOnly`, e.g. swarm members even in `mode: "print"`);
//   refuses headless main (`print` | `json`) unless opted in.
// - M1 / C4: No timer-based revert and no `agent_end` nack for unseen asides. Reconnect `hello`
//   reconciles `heldDeliveries` (`preparing` + `queued`) and `persistedDeliveries` before any new
//   push; duplicate pushes always reply `ack` (if persisted) or `held` (if preparing/queued).
// - M4 / C2: `ack(deliveryId)` requires confirming the `mattermost:incoming` entry on the live
//   session branch (with microtask + bounded rechecks + `turn_end`/`agent_end` rechecks; nacking
//   ONLY when `message_end` was seen, session is idle, and entry is still absent).
// - C3: Settles on `session_switch`, `session_clear`, `session_branch`, `session_tree`, and
//   `session_shutdown` (confirming persisted entries before transition via `session_before_*`,
//   aborting in-flight `"preparing"` summarizer calls, acking persisted entries including
//   pre-`/clear`, and nacking unpersisted entries while removing them from the seen set).
// - #25 / #28 / #29: Paged `pull_overflow` + speaker-preserving untrusted-frame LLM summarization
//   via `@memory` -> `ctx.model` with fail-open fallback and bounded per-deliveryId cache reuse.

import { realpathSync } from "node:fs";
import { homedir } from "node:os";
import { basename, dirname, join, resolve } from "node:path";
import { type ExtensionAPI, type ExtensionContext, type Settings, VERSION } from "@oh-my-pi/pi-coding-agent";
import { findScopedSettings } from "@oh-my-pi/pi-coding-agent/config/settings";
import {
	ALLOW_HEADLESS_ENV,
	AUTOBIO_GET_IDENTITY_EVENT,
	AUTOBIO_IDENTITY_CHANGED_EVENT,
	EXTENSION_NAME,
	INCOMING_CUSTOM_TYPE,
	PROFILE_PATH_ENV,
	resolveDefaultSocketPath,
	SUMMARIZER_MODEL_ENV,
	SUPPORTED_HOST,
} from "../env.ts";
import {
	type AgentStatusSnapshot,
	type AutobioIdentitySnapshot,
	type ChannelsOkData,
	type DeliveryBatch,
	type DeliveryPost,
	DEFAULT_DAEMON_DEFAULTS,
	type DownloadFileOkData,
	evaluateEligibility,
	formatDeliveryBatch,
	type GetIdentityEventPayload,
	type HelloOkData,
	isRecord,
	isVerifiedOperatorUser,
	type LeaseHolderInfo,
	type LeaseRevokedEvent,
	normalizeAgentKind,
	type PolicyOkData,
	type PostAttachmentInput,
	type PostOkData,
	type PullOkData,
	type PullOverflowOkData,
	type PushEvent,
	type ReadOkData,
	type ReconcileDeliveryRef,
	type ReconnectOkData,
	type StartupBacklogPolicy,
	type StatusOkData,
	type StatusUpdateEvent,
	type WakePolicy,
} from "../protocol.ts";
import { formatWidgetLine, registerMattermostCommands, type WidgetRenderState } from "./commands.ts";
import { DaemonIpcClient, IpcClientError } from "./ipc-client.ts";
import {
	type CompleteFn,
	isSecretsObfuscationEnabled,
	OverflowSummaryCache,
	summarizeOverflow,
} from "./summarize.ts";
import {
	type PostToolParams,
	type PresenceRole,
	type ReadToolParams,
	registerMattermostTools,
	syncOwnedTools,
} from "./tools.ts";

export { EXTENSION_NAME, SUPPORTED_HOST };

/** A download runs through the daemon's upstream HTTP request, which outlasts the default IPC timeout. */
const DOWNLOAD_TIMEOUT_MS = 45_000;
/** The daemon uploads attachments one after another, allowing each up to 60 s, before it creates the post. */
const UPLOAD_TIMEOUT_PER_FILE_MS = 65_000;
const UPLOAD_TIMEOUT_BASE_MS = 30_000;

export interface MattermostExtensionDeps {
	env?: Record<string, string | undefined>;
	socketPath?: string;
	profilePath?: string;
	allowSubagentPresence?: boolean;
	allowHeadless?: boolean;
	summarizerModel?: string;
	summarizerTimeoutMs?: number;
	complete?: CompleteFn;
	settings?: () => Settings | undefined;
	isSecretsEnabled?: () => boolean;
	now?: () => number;
	/** C2 bounded branch-recheck delays (ms) after `message_end` when entry is not yet visible. */
	recheckDelaysMs?: readonly number[];
	reconnectBaseMs?: number;
	reconnectMaxMs?: number;
	requestTimeoutMs?: number;
}

type DeliveryPhase = "preparing" | "queued";

interface TrackedDelivery {
	deliveryId: string;
	postIds: string[];
	phase: DeliveryPhase;
	sessionId: string;
	sessionGen: number;
	messageEndSeen: boolean;
	recheckTimers: Set<NodeJS.Timeout>;
	abortController?: AbortController;
}

const MAX_PERSISTED_CACHE = 200;
const DEFAULT_RECHECK_DELAYS_MS: readonly number[] = [25, 100];
const NON_RETRYABLE_HELLO_CODES: Readonly<Record<string, true>> = Object.freeze({
	read_only_refused: true,
	subagent_refused: true,
	mode_refused: true,
	unmapped_profile: true,
	invalid_sidecar: true,
	unsupported_version: true,
});

let warnedVersion = false;

function expandTilde(rawPath: string, env: Record<string, string | undefined>): string {
	const home = env.HOME?.trim() || homedir();
	if (rawPath === "~") return home;
	if (rawPath.startsWith("~/")) return join(home, rawPath.slice(2));
	return rawPath;
}

function canonicalizeProfilePath(rawPath: string, env: Record<string, string | undefined>): string {
	const expanded = expandTilde(rawPath.trim(), env);
	try {
		return realpathSync(expanded);
	} catch {
		return resolve(expanded);
	}
}

function parseBoolEnv(value: string | undefined): boolean {
	if (!value) return false;
	const v = value.trim().toLowerCase();
	return v === "1" || v === "true" || v === "yes";
}

function collectBatchPostIds(batch: DeliveryBatch): string[] {
	const out: string[] = [];
	const seen = new Set<string>();
	const add = (id: string): void => {
		if (id && !seen.has(id)) {
			seen.add(id);
			out.push(id);
		}
	};
	if (batch.overflow) {
		for (const id of batch.overflow.postIds) add(id);
	}
	for (const p of batch.preservedMentions ?? []) add(p.postId);
	for (const p of batch.posts) add(p.postId);
	return out;
}

function parseIdentitySnapshot(data: unknown): AutobioIdentitySnapshot | null {
	if (!isRecord(data)) return null;
	if (data.version !== 1) return null;
	if (typeof data.sessionId !== "string" || typeof data.active !== "boolean") return null;
	if (typeof data.profileReadOnly !== "boolean") return null;
	const profilePath = typeof data.profilePath === "string" && data.profilePath.trim() ? data.profilePath.trim() : null;
	const profileName = typeof data.profileName === "string" && data.profileName.trim() ? data.profileName.trim() : null;
	const personaName = typeof data.personaName === "string" && data.personaName.trim() ? data.personaName.trim() : null;
	return {
		version: 1,
		sessionId: data.sessionId,
		active: data.active,
		agentKind: normalizeAgentKind(data.agentKind),
		profileName,
		profilePath,
		profileReadOnly: data.profileReadOnly,
		personaName,
	};
}

function readBranchIncomingDeliveries(ctx: ExtensionContext): Map<string, string[]> {
	const found = new Map<string, string[]>();
	let branch: readonly unknown[];
	try {
		branch = ctx.sessionManager.getBranch() as readonly unknown[];
	} catch {
		return found;
	}
	for (const entry of branch) {
		if (!isRecord(entry) || entry.type !== "custom_message" || entry.customType !== INCOMING_CUSTOM_TYPE) continue;
		const details = isRecord(entry.details) ? entry.details : null;
		if (!details || typeof details.deliveryId !== "string" || !details.deliveryId) continue;
		const postIds = Array.isArray(details.postIds)
			? details.postIds.filter((x): x is string => typeof x === "string" && x.length > 0)
			: [];
		found.set(details.deliveryId, postIds);
	}
	return found;
}

function isDeliveryOnBranch(ctx: ExtensionContext, deliveryId: string): boolean {
	let branch: readonly unknown[];
	try {
		branch = ctx.sessionManager.getBranch() as readonly unknown[];
	} catch {
		return false;
	}
	for (let i = branch.length - 1; i >= 0; i--) {
		const entry = branch[i];
		if (!isRecord(entry) || entry.type !== "custom_message" || entry.customType !== INCOMING_CUSTOM_TYPE) continue;
		const details = isRecord(entry.details) ? entry.details : null;
		if (details && details.deliveryId === deliveryId) return true;
	}
	return false;
}

export class MattermostRuntime {
	readonly pi: ExtensionAPI;
	readonly deps: MattermostExtensionDeps;

	#ctx: ExtensionContext | undefined;
	#settings: Settings | undefined;
	#unsubscribeIdentity: (() => void) | undefined;
	#client: DaemonIpcClient | null = null;
	#identitiesBySession = new Map<string, AutobioIdentitySnapshot>();

	#eligible = false;
	#refusalReason: string | undefined;
	#unconfigured = false;
	#boundProfilePath: string | null = null;
	#boundProfileName: string | null = null;
	#activeIdentity: AutobioIdentitySnapshot | null = null;

	#activeSessionId: string | null = null;
	#helloSessionId: string | null = null;
	#identityChain: Promise<void> = Promise.resolve();

	#role: PresenceRole = "none";
	#leaseId: string | null = null;
	#holder: LeaseHolderInfo | undefined;
	#username: string | null = null;
	#statusSnapshot: AgentStatusSnapshot | null = null;
	#lastError: string | undefined;
	#helloConfig: {
		startupBacklogPolicy: StartupBacklogPolicy;
		summarizerModel?: string;
		summarizerTimeoutMs: number;
		backlogSummaryMaxBytes: number;
		overflowPageMaxBytes: number;
	} = {
		startupBacklogPolicy: DEFAULT_DAEMON_DEFAULTS.startupBacklogPolicy,
		summarizerTimeoutMs: DEFAULT_DAEMON_DEFAULTS.summarizerTimeoutMs,
		backlogSummaryMaxBytes: DEFAULT_DAEMON_DEFAULTS.backlogSummaryMaxBytes,
		overflowPageMaxBytes: DEFAULT_DAEMON_DEFAULTS.overflowPageMaxBytes,
	};

	#sessionGen = 0;
	#connectGen = 0;
	readonly #deliveries = new Map<string, TrackedDelivery>();
	readonly #persistedIds = new Map<string, string[]>();
	readonly #summaryCache = new OverflowSummaryCache(16);

	constructor(pi: ExtensionAPI, deps: MattermostExtensionDeps = {}) {
		this.pi = pi;
		this.deps = deps;
	}

	get role(): PresenceRole {
		return this.#role;
	}

	get connected(): boolean {
		return this.#client?.connected === true;
	}

	get boundProfilePath(): string | null {
		return this.#boundProfilePath;
	}

	get boundProfileName(): string | null {
		return this.#boundProfileName;
	}

	get username(): string | null {
		return this.#username;
	}

	get statusSnapshot(): AgentStatusSnapshot | null {
		return this.#statusSnapshot;
	}

	get lastError(): string | undefined {
		return this.#lastError;
	}

	get refusalReason(): string | undefined {
		return this.#refusalReason;
	}

	get holder(): LeaseHolderInfo | undefined {
		return this.#holder;
	}

	/** Introspection helpers for tests and diagnostics. */
	getTrackedDeliveries(): ReadonlyArray<{ deliveryId: string; phase: DeliveryPhase; messageEndSeen: boolean }> {
		return [...this.#deliveries.values()].map(d => ({
			deliveryId: d.deliveryId,
			phase: d.phase,
			messageEndSeen: d.messageEndSeen,
		}));
	}

	getPersistedDeliveryIds(): string[] {
		return [...this.#persistedIds.keys()];
	}

	getSocketPath(): string {
		return this.deps.socketPath ?? resolveDefaultSocketPath(this.#env());
	}

	getWidgetState(): WidgetRenderState {
		return {
			eligible: this.#eligible,
			connected: this.connected,
			role: this.#role,
			profileName: this.#boundProfileName,
			username: this.#username,
			status: this.#statusSnapshot,
			holder: this.#holder,
			lastError: this.#lastError,
			unconfigured: this.#unconfigured,
		};
	}

	refreshWidget(ctx: ExtensionContext | undefined = this.#ctx): void {
		const live = ctx ?? this.#ctx;
		if (!live?.hasUI) return;
		const line = formatWidgetLine(this.getWidgetState());
		live.ui.setWidget(EXTENSION_NAME, line ? [line] : undefined);
	}

	install(): void {
		const pi = this.pi;

		this.#unsubscribeIdentity = pi.events?.on(AUTOBIO_IDENTITY_CHANGED_EVENT, data => {
			const snap = parseIdentitySnapshot(data);
			if (!snap) return;
			this.#identitiesBySession.set(snap.sessionId, snap);
			const ctx = this.#ctx;
			if (!ctx) return;
			// Only apply live if this event targets our settled active session; during a
			// session_switch transition, our own session_switch handler applies it after settling.
			if (snap.sessionId !== this.#activeSessionId) return;
			void this.#enqueueIdentityOp(() => this.#applyIdentity(ctx, snap, { handoffOnChange: false }));
		});

		pi.on("session_start", (_event, ctx) => {
			this.#captureContext(ctx);
			this.#activeSessionId = ctx.sessionManager.getSessionId();
			this.#seedPersistedFromBranch(ctx);
			return this.#enqueueIdentityOp(() => this.#syncIdentityForSession(ctx, { handoffOnChange: false }));
		});

		pi.on("session_before_switch", (_event, ctx) => {
			// Confirm any already-persisted deliveries while the old branch is still live, and
			// drop cached identity snapshots so a stale snapshot from an earlier visit cannot
			// mask silence from omp-autobio:get-identity during session_switch (#45).
			this.#captureContext(ctx);
			this.#confirmAllPersistedOnBranch(ctx);
			this.#identitiesBySession.clear();
		});

		pi.on("session_switch", async (_event, ctx) => {
			this.#captureContext(ctx);
			this.#sessionGen++;
			await this.#settleDeliveriesOnTransition(ctx, "session_switch", { confirmBranchFirst: false });
			this.#activeSessionId = ctx.sessionManager.getSessionId();
			this.#seedPersistedFromBranch(ctx);
			await this.#enqueueIdentityOp(() => this.#syncIdentityForSession(ctx, { handoffOnChange: true }));
		});

		pi.on("session_clear", async (_event, ctx) => {
			// C3: On /clear, omp appends a reset boundary keeping pre-clear entries on the persisted
			// branch, while dropping queued/preparing asides. Confirm persisted entries first, then
			// abort preparing & nack unpersisted ones so retries are accepted.
			this.#captureContext(ctx);
			this.#sessionGen++;
			await this.#settleDeliveriesOnTransition(ctx, "session_clear", { confirmBranchFirst: true });
		});

		pi.on("session_before_branch", (_event, ctx) => {
			this.#captureContext(ctx);
			this.#confirmAllPersistedOnBranch(ctx);
		});

		pi.on("session_branch", async (_event, ctx) => {
			// C3: Rewind/branch drops queued asides (abortForRewind).
			this.#captureContext(ctx);
			this.#sessionGen++;
			await this.#settleDeliveriesOnTransition(ctx, "session_branch", { confirmBranchFirst: true });
			this.#seedPersistedFromBranch(ctx);
		});

		pi.on("session_before_tree", (_event, ctx) => {
			this.#captureContext(ctx);
			this.#confirmAllPersistedOnBranch(ctx);
		});

		pi.on("session_tree", async (_event, ctx) => {
			// C3: Tree navigation / rewind drops queued asides.
			this.#captureContext(ctx);
			this.#sessionGen++;
			await this.#settleDeliveriesOnTransition(ctx, "session_tree", { confirmBranchFirst: true });
			this.#seedPersistedFromBranch(ctx);
		});

		pi.on("message_end", (event, ctx) => {
			this.#captureContext(ctx);
			const msg = event.message as unknown;
			if (!isRecord(msg) || msg.role !== "custom" || msg.customType !== INCOMING_CUSTOM_TYPE) return;
			const details = isRecord(msg.details) ? msg.details : null;
			const deliveryId = typeof details?.deliveryId === "string" ? details.deliveryId : undefined;
			if (!deliveryId) return;
			this.#onIncomingMessageEnd(ctx, deliveryId);
		});

		pi.on("turn_end", (_event, ctx) => {
			this.#captureContext(ctx);
			// C2: Recheck queued deliveries in case persistence landed after message_end.
			this.#confirmAllPersistedOnBranch(ctx);
		});

		pi.on("agent_end", (_event, ctx) => {
			this.#captureContext(ctx);
			// C2 + M1: Confirm any newly persisted deliveries. Nack ONLY a delivery whose
			// `message_end` was seen, the session is now idle, and the entry is STILL absent from
			// the branch. NEVER nack an unseen queued aside (M1: stranded aside may wake next turn!).
			for (const tracked of [...this.#deliveries.values()]) {
				if (tracked.phase !== "queued") continue;
				if (this.#confirmAndAckIfOnBranch(tracked, ctx)) continue;
				if (tracked.messageEndSeen && ctx.isIdle()) {
					void this.#nackDelivery(tracked, "idle_absent_after_message_end");
				}
			}
		});

		pi.on("session_before_shutdown", (_event, ctx) => {
			this.#captureContext(ctx);
			this.#confirmAllPersistedOnBranch(ctx);
		});

		pi.on("session_shutdown", async (_event, ctx) => {
			this.#captureContext(ctx);
			this.#sessionGen++;
			this.#activeSessionId = null;
			this.#unsubscribeIdentity?.();
			this.#unsubscribeIdentity = undefined;
			await this.#settleDeliveriesOnTransition(ctx, "session_shutdown", { confirmBranchFirst: true });
			await this.#disconnectClient({ handoff: false });
			this.#role = "none";
			this.#leaseId = null;
			this.#helloSessionId = null;
			this.#holder = undefined;
			this.#eligible = false;
			if (ctx.hasUI) ctx.ui.setWidget(EXTENSION_NAME, undefined);
		});

		registerMattermostTools(pi, this);
		registerMattermostCommands(pi, this);
	}

	// =========================================================================
	// Tool & Command Operations
	// =========================================================================

	async readPosts(_ctx: ExtensionContext, params: ReadToolParams): Promise<ReadOkData> {
		const client = this.#requireConnectedClient();
		return client.request<ReadOkData>({
			type: "read",
			...(this.#leaseId ? { leaseId: this.#leaseId } : {}),
			...(this.#boundProfilePath ? { profilePath: this.#boundProfilePath } : {}),
			...(params.channel ? { channel: params.channel } : {}),
			...(params.root_id ? { rootId: params.root_id } : {}),
			...(params.limit !== undefined ? { limit: params.limit } : {}),
			...(params.before ? { before: params.before } : {}),
			...(params.after ? { after: params.after } : {}),
			...(params.unread_only !== undefined ? { unreadOnly: params.unread_only } : {}),
		});
	}

	/** Expands `~` and resolves relative paths against the session cwd; the daemon validates the file itself. */
	resolveAttachmentPath(ctx: ExtensionContext, rawPath: string): string {
		const trimmed = rawPath.trim();
		if (!trimmed) throw new Error("Attachment path cannot be empty.");
		return resolve(ctx.cwd, expandTilde(trimmed, this.#env()));
	}

	async downloadFile(_ctx: ExtensionContext, fileId: string): Promise<DownloadFileOkData> {
		const client = this.#requireConnectedClient();
		return client.request<DownloadFileOkData>(
			{
				type: "download_file",
				...(this.#leaseId ? { leaseId: this.#leaseId } : {}),
				...(this.#boundProfilePath ? { profilePath: this.#boundProfilePath } : {}),
				fileId,
			},
			DOWNLOAD_TIMEOUT_MS,
		);
	}

	async createPost(
		_ctx: ExtensionContext,
		params: Omit<PostToolParams, "message" | "attachments"> & { message: string; attachments?: PostAttachmentInput[] },
	): Promise<PostOkData> {
		const client = this.#requireConnectedClient();
		if (this.#role !== "active" || !this.#leaseId) {
			throw new Error("Active Mattermost lease is required to post (run /mattermost claim if in standby).");
		}
		// Top-level default: omit rootId & replyToPostId unless explicitly specified.
		const attachments = params.attachments?.length ? params.attachments : undefined;
		const request = client.request<PostOkData>(
			{
				type: "post",
				leaseId: this.#leaseId,
				...(params.channel ? { channel: params.channel } : {}),
				message: params.message,
				...(params.root_id ? { rootId: params.root_id } : {}),
				...(!params.root_id && params.reply_to_post_id ? { replyToPostId: params.reply_to_post_id } : {}),
				...(attachments ? { attachments } : {}),
			},
			attachments ? UPLOAD_TIMEOUT_BASE_MS + attachments.length * UPLOAD_TIMEOUT_PER_FILE_MS : undefined,
		);
		const res = await request.catch((err: unknown) => {
			// The daemon keeps working after the client gives up, so a blind retry could post twice.
			if (err instanceof IpcClientError && err.code === "timeout") {
				throw new IpcClientError(
					"timeout",
					`${err.message} (may have been posted; check mattermost_read before retrying)`,
				);
			}
			throw err;
		});
		if (res.loopBreakerTripped && this.#statusSnapshot) {
			this.#statusSnapshot = { ...this.#statusSnapshot, loopBreakerTripped: true };
			this.refreshWidget();
		}
		return res;
	}

	async listChannels(_ctx: ExtensionContext): Promise<ChannelsOkData> {
		const client = this.#requireConnectedClient();
		const res = await client.request<ChannelsOkData>({
			type: "channels",
			...(this.#leaseId ? { leaseId: this.#leaseId } : {}),
			...(this.#boundProfilePath ? { profilePath: this.#boundProfilePath } : {}),
		});
		if (this.#statusSnapshot) {
			this.#statusSnapshot = { ...this.#statusSnapshot, channels: res.channels };
			this.refreshWidget();
		}
		return res;
	}

	async fetchStatus(_ctx: ExtensionContext): Promise<StatusOkData> {
		const client = this.#requireConnectedClient();
		const res = await client.request<StatusOkData>({
			type: "status",
			...(this.#leaseId ? { leaseId: this.#leaseId } : {}),
			...(this.#boundProfilePath ? { profilePath: this.#boundProfilePath } : {}),
		});
		this.#statusSnapshot = res.status;
		this.#username = res.status.username || this.#username;
		this.refreshWidget();
		return res;
	}

	async manualSync(ctx: ExtensionContext): Promise<{ delivered: boolean; postCount: number; message: string }> {
		const client = this.#requireConnectedClient();
		if (this.#role !== "active" || !this.#leaseId) {
			throw new Error("Active Mattermost lease is required for /mattermost sync (run /mattermost claim first).");
		}
		const policyRes = await client.request<PolicyOkData>({
			type: "policy",
			leaseId: this.#leaseId,
			resetBreaker: true,
		});
		if (this.#statusSnapshot) {
			this.#statusSnapshot = {
				...this.#statusSnapshot,
				channels: policyRes.channels,
				loopBreakerTripped: policyRes.loopBreakerTripped,
				loopBreakerReason: policyRes.loopBreakerTripped ? this.#statusSnapshot.loopBreakerReason : undefined,
			};
			this.refreshWidget(ctx);
		}

		// #62 #11: Reconcile any existing in-flight delivery BEFORE pulling so a dropped idle wake
		// never stalls `/mattermost sync` (while strictly honoring M1 when the session is busy or has queued messages).
		const recoveredIds: string[] = [];
		const activeBlocked: TrackedDelivery[] = [];
		for (const tracked of [...this.#deliveries.values()]) {
			if (tracked.phase === "preparing") {
				activeBlocked.push(tracked);
				continue;
			}
			if (isDeliveryOnBranch(ctx, tracked.deliveryId)) {
				this.#clearTimers(tracked);
				this.#deliveries.delete(tracked.deliveryId);
				this.#recordPersisted(tracked.deliveryId, tracked.postIds);
				await this.#sendAck(tracked.deliveryId);
				continue;
			}
			if (ctx.isIdle() && !(ctx.hasPendingMessages?.() ?? false)) {
				// Session is idle with zero pending/queued messages and the delivery never landed on branch:
				// omp dropped the idle wake during setup. Safely recover via explicit operator-initiated sync.
				this.#clearTimers(tracked);
				this.#deliveries.delete(tracked.deliveryId);
				this.#persistedIds.delete(tracked.deliveryId);
				await this.#sendNack(tracked.deliveryId, "sync_recovered_dropped_wake");
				recoveredIds.push(tracked.deliveryId);
			} else {
				// M1: Do NOT nack an aside that may still be queued in a running turn!
				activeBlocked.push(tracked);
			}
		}

		if (activeBlocked.length > 0) {
			const summary = activeBlocked
				.map(t => `${t.deliveryId} (${t.phase}, ${t.postIds.length} post(s))`)
				.join(", ");
			return {
				delivered: false,
				postCount: 0,
				message: `Mattermost sync: loop guard reset, but ${activeBlocked.length} in-flight delivery (${summary}) is still queued for the active turn; wait for it to finish or run /mattermost sync once idle.`,
			};
		}

		const pullRes = await client.request<PullOkData>({
			type: "pull",
			leaseId: this.#leaseId,
			includeMuted: true,
			reason: "sync",
		});
		if (!pullRes.batch) {
			const st = await this.fetchStatus(ctx).catch(() => null);
			if (st && st.status.inFlightCount > 0) {
				return {
					delivered: false,
					postCount: 0,
					message: `Mattermost sync: loop guard reset; ${st.status.inFlightCount} post(s) remain in flight on the daemon (reconnect or wait for completion).`,
				};
			}
			return { delivered: false, postCount: 0, message: "Mattermost synced: loop guard reset, no unread messages." };
		}
		const total = collectBatchPostIds(pullRes.batch).length;
		void this.#handleIncomingBatch(pullRes.batch, "aside");
		const recoveredNote =
			recoveredIds.length > 0 ? ` (recovered ${recoveredIds.length} dropped idle delivery)` : "";
		return {
			delivered: true,
			postCount: total,
			message: `Mattermost synced: delivering ${total} unread message(s)${recoveredNote}.`,
		};
	}

	async updatePolicy(
		ctx: ExtensionContext,
		patch: { channel?: string; muted?: boolean; wake?: WakePolicy; resetBreaker?: boolean },
	): Promise<PolicyOkData> {
		const client = this.#requireConnectedClient();
		if (this.#role !== "active" || !this.#leaseId) {
			throw new Error("Active Mattermost lease is required to change channel policy.");
		}
		const res = await client.request<PolicyOkData>({
			type: "policy",
			leaseId: this.#leaseId,
			...(patch.channel ? { channel: patch.channel.replace(/^#/, "") } : {}),
			...(patch.muted !== undefined ? { muted: patch.muted } : {}),
			...(patch.wake ? { wake: patch.wake } : {}),
			...(patch.resetBreaker !== undefined ? { resetBreaker: patch.resetBreaker } : {}),
		});
		if (this.#statusSnapshot) {
			this.#statusSnapshot = {
				...this.#statusSnapshot,
				channels: res.channels,
				loopBreakerTripped: res.loopBreakerTripped,
			};
			this.refreshWidget(ctx);
		}
		return res;
	}

	async reconnect(ctx: ExtensionContext): Promise<{ ipcReconnected: boolean; wsTriggered: boolean }> {
		if (!this.#eligible || !this.#boundProfilePath) {
			throw new Error("Mattermost presence is not bound in this session.");
		}
		if (!this.#client) {
			this.#ensureClientConnected(ctx);
			return { ipcReconnected: false, wsTriggered: false };
		}
		if (this.#client.connected && this.#role === "active" && this.#leaseId) {
			const res = await this.#client.request<ReconnectOkData>({
				type: "reconnect",
				leaseId: this.#leaseId,
			});
			this.refreshWidget(ctx);
			return { ipcReconnected: true, wsTriggered: res.triggered };
		}
		this.#client.triggerReconnect();
		this.refreshWidget(ctx);
		return { ipcReconnected: false, wsTriggered: false };
	}

	async claimLease(ctx: ExtensionContext): Promise<HelloOkData> {
		if (!this.#eligible || !this.#boundProfilePath) {
			throw new Error("Mattermost presence is not bound in this session.");
		}
		if (!this.#client || !this.#client.connected) {
			await this.#ensureClientConnected(ctx);
			if (!this.#client?.connected) {
				await this.#client!.connect();
			}
		}
		return this.#sendHello(ctx, { takeover: true });
	}

	// =========================================================================
	// Identity Discovery & Connection Lifecycle
	// =========================================================================

	#enqueueIdentityOp(op: () => Promise<void>): Promise<void> {
		const next = this.#identityChain.then(op, op);
		this.#identityChain = next.catch(() => {});
		return next;
	}

	#env(): Record<string, string | undefined> {
		return this.deps.env ?? process.env;
	}

	#captureContext(ctx: ExtensionContext): void {
		this.#ctx = ctx;
		const scoped = this.deps.settings?.() ?? findScopedSettings();
		if (scoped) this.#settings = scoped;
	}

	#isSecretsEnabled(): boolean {
		if (this.deps.isSecretsEnabled) return this.deps.isSecretsEnabled();
		const settings = this.deps.settings?.() ?? findScopedSettings() ?? this.#settings;
		return isSecretsObfuscationEnabled(settings);
	}

	#queryIdentityFromBus(ctx: ExtensionContext): AutobioIdentitySnapshot | null {
		const sessionId = ctx.sessionManager.getSessionId();
		let responded: AutobioIdentitySnapshot | null = null;
		const payload: GetIdentityEventPayload = {
			version: 1,
			sessionId,
			respond: snap => {
				const parsed = parseIdentitySnapshot(snap);
				if (parsed) responded = parsed;
			},
		};
		this.pi.events?.emit(AUTOBIO_GET_IDENTITY_EVENT, payload);
		if (responded) {
			this.#identitiesBySession.set(sessionId, responded);
			return responded;
		}
		return this.#identitiesBySession.get(sessionId) ?? null;
	}

	#fallbackIdentity(ctx: ExtensionContext): AutobioIdentitySnapshot {
		const env = this.#env();
		const sessionId = ctx.sessionManager.getSessionId();
		const rawPath = this.deps.profilePath?.trim() || env[PROFILE_PATH_ENV]?.trim();
		const agentKind = normalizeAgentKind(ctx.agent.kind);
		if (!rawPath) {
			return {
				version: 1,
				sessionId,
				active: false,
				agentKind,
				profileName: null,
				profilePath: null,
				profileReadOnly: false,
				personaName: null,
			};
		}
		const canonical = canonicalizeProfilePath(rawPath, env);
		const dirName = basename(dirname(canonical)).replace(/^\./, "");
		return {
			version: 1,
			sessionId,
			active: true,
			agentKind,
			profileName: dirName || basename(canonical, ".md"),
			profilePath: canonical,
			profileReadOnly: false,
			personaName: null,
		};
	}

	async #syncIdentityForSession(ctx: ExtensionContext, options: { handoffOnChange: boolean }): Promise<void> {
		const fromBus = this.#queryIdentityFromBus(ctx);
		if (fromBus) {
			await this.#applyIdentity(ctx, fromBus, options);
			return;
		}
		// #45: If omp-autobio is loaded (listening on get-identity) and stayed silent during
		// session_switch (e.g. omp-mattermost ran before omp-autobio), clear the previous identity
		// immediately and wait for omp-autobio:identity-changed rather than retaining the old
		// profile or falling back to static env overrides.
		const autobioOwnsIdentity = this.pi.events?.hasListeners?.(AUTOBIO_GET_IDENTITY_EVENT) === true;
		const snap = autobioOwnsIdentity
			? {
					version: 1 as const,
					sessionId: ctx.sessionManager.getSessionId(),
					active: false,
					agentKind: normalizeAgentKind(ctx.agent.kind),
					profileName: null,
					profilePath: null,
					profileReadOnly: false,
					personaName: null,
				}
			: this.#fallbackIdentity(ctx);
		await this.#applyIdentity(ctx, snap, options);
	}

	async #applyIdentity(
		ctx: ExtensionContext,
		identity: AutobioIdentitySnapshot,
		options: { handoffOnChange: boolean },
	): Promise<void> {
		const env = this.#env();
		const canonicalPath = identity.profilePath ? canonicalizeProfilePath(identity.profilePath, env) : null;
		const allowSubagentPresence = this.deps.allowSubagentPresence ?? true;
		const allowHeadless = this.deps.allowHeadless ?? parseBoolEnv(env[ALLOW_HEADLESS_ENV]);

		const eligibility = evaluateEligibility({
			active: identity.active,
			profilePath: canonicalPath,
			profileReadOnly: identity.profileReadOnly,
			agentKind: identity.agentKind,
			mode: ctx.mode,
			allowSubagentPresence,
			allowHeadless,
		});

		this.#activeIdentity = { ...identity, profilePath: canonicalPath };

		if (!eligibility.eligible) {
			this.#eligible = false;
			this.#refusalReason = eligibility.reason;
			this.#unconfigured = false;
			this.#boundProfilePath = null;
			this.#boundProfileName = null;
			this.#username = null;
			this.#statusSnapshot = null;
			this.#lastError = undefined;
			await this.#settleDeliveriesOnTransition(ctx, "identity_ineligible", { confirmBranchFirst: true });
			await this.#disconnectClient({ handoff: options.handoffOnChange });
			this.#role = "none";
			this.#leaseId = null;
			this.#holder = undefined;
			await syncOwnedTools(this.pi, "none");
			this.refreshWidget(ctx);
			return;
		}

		const prevPath = this.#boundProfilePath;
		const prevSessionId = this.#helloSessionId;
		const nextSessionId = ctx.sessionManager.getSessionId();
		const needsRehandshake =
			!this.#client ||
			this.#client.closed ||
			prevPath !== canonicalPath ||
			(options.handoffOnChange && prevSessionId !== nextSessionId);

		this.#eligible = true;
		this.#refusalReason = undefined;
		this.#unconfigured = false;
		this.#boundProfilePath = canonicalPath;
		this.#boundProfileName = identity.personaName ?? identity.profileName ?? basename(dirname(canonicalPath!));

		if (!needsRehandshake) {
			this.refreshWidget(ctx);
			return;
		}

		if (this.#client && !this.#client.closed) {
			await this.#disconnectClient({ handoff: options.handoffOnChange && prevPath === canonicalPath });
		}
		await this.#ensureClientConnected(ctx);
		this.refreshWidget(ctx);
	}

	async #ensureClientConnected(ctx: ExtensionContext): Promise<void> {
		if (!this.#eligible || !this.#boundProfilePath) return;
		if (this.#client && !this.#client.closed) return;

		const connectGen = ++this.#connectGen;
		const initialHandshake = Promise.withResolvers<void>();
		let handshakeDone = false;
		const finishInitial = (): void => {
			if (handshakeDone) return;
			handshakeDone = true;
			initialHandshake.resolve();
		};

		// One socket read can hold the `hello` reply and the events sent right after it. The reply
		// resolves in a microtask, so handling events synchronously would run them without the new
		// lease and silently drop their `ack`/`held`.
		const afterReply = (handle: () => void): void => {
			queueMicrotask(() => {
				if (connectGen === this.#connectGen) handle();
			});
		};

		const client = new DaemonIpcClient({
			socketPath: this.getSocketPath(),
			requestTimeoutMs: this.deps.requestTimeoutMs,
			reconnectBaseMs: this.deps.reconnectBaseMs,
			reconnectMaxMs: this.deps.reconnectMaxMs,
			autoReconnect: true,
			onConnect: async () => {
				if (connectGen !== this.#connectGen || !this.#eligible) {
					finishInitial();
					return;
				}
				const liveCtx = this.#ctx ?? ctx;
				try {
					await this.#sendHello(liveCtx, { takeover: false });
				} catch (err) {
					if (connectGen !== this.#connectGen) return;
					if (err instanceof IpcClientError && Object.hasOwn(NON_RETRYABLE_HELLO_CODES, err.code)) {
						this.#lastError = err.message;
						if (err.code === "unmapped_profile" || err.code === "invalid_sidecar") {
							this.#unconfigured = true;
						} else {
							this.#eligible = false;
							this.#refusalReason = err.message;
						}
						this.#role = "none";
						this.#leaseId = null;
						await syncOwnedTools(this.pi, "none");
						client.close();
						this.refreshWidget(liveCtx);
						return;
					}
					this.#lastError = err instanceof Error ? err.message : String(err);
					this.refreshWidget(liveCtx);
				} finally {
					finishInitial();
				}
			},
			onDisconnect: reason => {
				if (connectGen !== this.#connectGen) return;
				this.#leaseId = null;
				this.#lastError = reason;
				this.refreshWidget();
				finishInitial();
			},
			onPush: event => afterReply(() => this.#onPushEvent(event)),
			onLeaseRevoked: event => afterReply(() => void this.#onLeaseRevoked(event)),
			onStatusUpdate: event => afterReply(() => this.#onStatusUpdate(event)),
			onError: err => {
				if (connectGen !== this.#connectGen) return;
				this.#lastError = err.message;
				this.refreshWidget();
			},
		});
		this.#client = client;
		client.start();
		// If the local daemon is offline, connect() rejects immediately so startup never stalls;
		// if it is running, await the initial hello + tool sync (bounded to 1.5s) before Turn 1.
		void client.connect().catch(() => finishInitial());
		const cap = Promise.withResolvers<void>();
		const timer = setTimeout(() => cap.resolve(), 1_500);
		try {
			await Promise.race([initialHandshake.promise, cap.promise]);
		} finally {
			clearTimeout(timer);
		}
	}

	async #disconnectClient(options: { handoff: boolean }): Promise<void> {
		this.#connectGen++;
		const client = this.#client;
		const leaseId = this.#leaseId;
		this.#client = null;
		this.#leaseId = null;
		this.#helloSessionId = null;
		if (!client) return;
		if (client.connected) {
			try {
				await client.request(
					{
						type: "bye",
						...(leaseId ? { leaseId } : {}),
						handoff: options.handoff,
					},
					1_500,
				);
			} catch {
				// best-effort goodbye before closing socket
			}
		}
		client.close();
	}

	async #sendHello(ctx: ExtensionContext, options: { takeover: boolean }): Promise<HelloOkData> {
		const client = this.#client;
		const profilePath = this.#boundProfilePath;
		const identity = this.#activeIdentity;
		if (!client || !client.connected || !profilePath || !identity) {
			throw new IpcClientError("disconnected", "IPC client is not connected");
		}

		// C4: Refresh branch-persisted deliveries and report BOTH held (`preparing` + `queued`)
		// and persisted deliveries on EVERY hello/reconnect before daemon pushes anything new.
		this.#seedPersistedFromBranch(ctx);
		const heldDeliveries: ReconcileDeliveryRef[] = [];
		for (const tracked of this.#deliveries.values()) {
			heldDeliveries.push({ deliveryId: tracked.deliveryId, postIds: tracked.postIds });
		}
		const persistedDeliveries: ReconcileDeliveryRef[] = [];
		for (const [deliveryId, postIds] of this.#persistedIds.entries()) {
			persistedDeliveries.push({ deliveryId, postIds });
		}

		const env = this.#env();
		const allowHeadless = this.deps.allowHeadless ?? parseBoolEnv(env[ALLOW_HEADLESS_ENV]);
		const res = await client.request<HelloOkData>({
			type: "hello",
			version: 1,
			profilePath,
			sessionId: ctx.sessionManager.getSessionId(),
			pid: process.pid,
			mode: ctx.mode,
			agentKind: identity.agentKind,
			profileReadOnly: identity.profileReadOnly,
			takeover: options.takeover,
			allowHeadless,
			clientVersion: VERSION,
			heldDeliveries,
			persistedDeliveries,
		});

		this.#role = res.role;
		this.#leaseId = res.leaseId;
		this.#helloSessionId = ctx.sessionManager.getSessionId();
		this.#holder = res.holder;
		this.#username = res.username || this.#username;
		this.#statusSnapshot = res.status;
		this.#lastError = undefined;
		this.#unconfigured = false;
		this.#helloConfig = {
			startupBacklogPolicy: res.startupBacklogPolicy,
			summarizerModel: res.summarizerModel,
			summarizerTimeoutMs: res.summarizerTimeoutMs || DEFAULT_DAEMON_DEFAULTS.summarizerTimeoutMs,
			backlogSummaryMaxBytes: res.backlogSummaryMaxBytes || DEFAULT_DAEMON_DEFAULTS.backlogSummaryMaxBytes,
			overflowPageMaxBytes: res.overflowPageMaxBytes || DEFAULT_DAEMON_DEFAULTS.overflowPageMaxBytes,
		};

		await syncOwnedTools(this.pi, this.#role);
		this.refreshWidget(ctx);

		// Drain offline backlog as ONE structured batch if active, unread > 0, no held delivery is
		// already in flight, and policy is not `"manual"`.
		if (
			res.role === "active" &&
			res.leaseId &&
			res.unreadCount > 0 &&
			this.#deliveries.size === 0 &&
			res.startupBacklogPolicy !== "manual"
		) {
			const pullMode = res.startupBacklogPolicy === "inject" ? "inject" : "aside";
			void this.#pullBacklog(res.leaseId, pullMode);
		}
		return res;
	}

	async #pullBacklog(leaseId: string, deliverMode: "aside" | "inject"): Promise<void> {
		const client = this.#client;
		if (!client || !client.connected || this.#leaseId !== leaseId || this.#role !== "active") return;
		try {
			const pullRes = await client.request<PullOkData>({
				type: "pull",
				leaseId,
				reason: "backlog",
			});
			if (pullRes.batch) {
				void this.#handleIncomingBatch(pullRes.batch, deliverMode);
			}
		} catch (err) {
			this.#lastError = err instanceof Error ? err.message : String(err);
			this.refreshWidget();
		}
	}

	#requireConnectedClient(): DaemonIpcClient {
		if (!this.#client || !this.#client.connected) {
			throw new IpcClientError(
				"disconnected",
				`Not connected to omp-mattermostd at ${this.getSocketPath()}${this.#lastError ? ` (${this.#lastError})` : ""}`,
			);
		}
		return this.#client;
	}

	// =========================================================================
	// Incoming Delivery State Machine (M1, M4, C2, C3, C4, #25, #28, #29)
	// =========================================================================

	#onPushEvent(event: PushEvent): void {
		void this.#handleIncomingBatch(event.batch, "aside");
	}

	async #onLeaseRevoked(event: LeaseRevokedEvent): Promise<void> {
		if (this.#leaseId && event.leaseId && event.leaseId !== this.#leaseId) return;
		// Abort any `"preparing"` deliveries since lease was revoked and daemon reverted in_flight.
		for (const tracked of [...this.#deliveries.values()]) {
			if (tracked.phase === "preparing") {
				this.#clearTimers(tracked);
				tracked.abortController?.abort(`lease_revoked:${event.reason}`);
				this.#deliveries.delete(tracked.deliveryId);
			}
		}
		this.#leaseId = null;
		if (event.reason === "config_reloaded") {
			// #62 #9: Daemon recycled this agent's transport (e.g. rotated token via SIGHUP);
			// immediately re-handshake on the live socket (or trigger reconnect) instead of dropping to `none`.
			this.#role = "none";
			this.refreshWidget();
			const ctx = this.#ctx;
			if (ctx && this.#eligible && this.#boundProfilePath) {
				if (this.#client?.connected) {
					try {
						await this.#sendHello(ctx, { takeover: false });
						return;
					} catch {
						// Fall through to reconnect if socket raced with reload.
					}
				}
				this.#client?.triggerReconnect();
			}
			return;
		}
		this.#role = event.reason === "takeover" ? "standby" : "none";
		if (event.newHolder) {
			this.#holder = {
				sessionId: event.newHolder.sessionId,
				pid: event.newHolder.pid,
				since: (this.deps.now ?? Date.now)(),
			};
		}
		await syncOwnedTools(this.pi, this.#role);
		this.refreshWidget();
	}

	#onStatusUpdate(event: StatusUpdateEvent): void {
		this.#statusSnapshot = event.status;
		this.#username = event.status.username || this.#username;
		this.refreshWidget();
	}

	async #handleIncomingBatch(batch: DeliveryBatch, deliverMode: "aside" | "inject"): Promise<void> {
		const ctx = this.#ctx;
		if (!ctx) return;

		// C4: Duplicate check MUST always send an explicit reply (`ack` if persisted, `held` if queued/preparing).
		if (this.#persistedIds.has(batch.deliveryId) || isDeliveryOnBranch(ctx, batch.deliveryId)) {
			this.#recordPersisted(batch.deliveryId, collectBatchPostIds(batch));
			void this.#sendAck(batch.deliveryId);
			return;
		}
		const existing = this.#deliveries.get(batch.deliveryId);
		if (existing) {
			void this.#sendHeld(batch.deliveryId);
			return;
		}

		const postIds = collectBatchPostIds(batch);
		const capturedGen = this.#sessionGen;
		const capturedSessionId = ctx.sessionManager.getSessionId();
		const abortController = new AbortController();

		const tracked: TrackedDelivery = {
			deliveryId: batch.deliveryId,
			postIds,
			phase: "preparing",
			sessionId: capturedSessionId,
			sessionGen: capturedGen,
			messageEndSeen: false,
			recheckTimers: new Set(),
			abortController,
		};
		this.#deliveries.set(batch.deliveryId, tracked);

		try {
			let overflowSummary: string | undefined;
			let summarized = false;
			let summarizedCount = 0;
			let fallbackReason: string | undefined;

			if (batch.overflow && batch.overflow.totalOlderCount > 0) {
				const env = this.#env();
				const configuredModel =
					this.deps.summarizerModel ??
					env[SUMMARIZER_MODEL_ENV]?.trim() ??
					this.#helloConfig.summarizerModel;
				const timeoutMs = this.deps.summarizerTimeoutMs ?? this.#helloConfig.summarizerTimeoutMs;

				const cached = this.#summaryCache.get(batch.deliveryId);
				if (cached) {
					overflowSummary = cached.summary;
					summarized = cached.summarized;
					summarizedCount = cached.summarizedCount;
					fallbackReason = cached.fallbackReason;
				} else if (configuredModel?.trim().toLowerCase() === "off") {
					fallbackReason = 'disabled by summarizerModel: "off"';
				} else if (this.#isSecretsEnabled()) {
					fallbackReason = "skipped because secrets.enabled is active";
				} else if (batch.overflow.summarizableCount > 0) {
					const fetched = await this.#fetchOverflowPosts(batch.deliveryId, abortController.signal);
					if (abortController.signal.aborted || !this.#isSameDeliveryContext(tracked, capturedGen, capturedSessionId)) {
						return;
					}
					if (fetched.error) {
						fallbackReason = fetched.error;
					} else if (fetched.posts.length > 0) {
						const sumRes = await summarizeOverflow({
							deliveryId: batch.deliveryId,
							posts: fetched.posts,
							agentUsername: this.#username ?? undefined,
							configuredModel,
							timeoutMs,
							ctx,
							signal: abortController.signal,
							cache: this.#summaryCache,
							completeFn: this.deps.complete,
							isSecretsEnabled: () => this.#isSecretsEnabled(),
							now: this.deps.now,
						});
						if (sumRes.aborted || abortController.signal.aborted) {
							return;
						}
						overflowSummary = sumRes.summary;
						summarized = sumRes.summarized;
						summarizedCount = sumRes.summarizedCount;
						fallbackReason = sumRes.fallbackReason;
					}
				} else {
					fallbackReason = "all older posts exceeded summarizer window";
				}
			}

			// #25 rule 1: Re-verify session identity, generation, lease role, and non-cancellation
			// immediately before calling `pi.sendMessage`.
			if (abortController.signal.aborted || !this.#isSameDeliveryContext(tracked, capturedGen, capturedSessionId)) {
				if (this.#deliveries.get(batch.deliveryId) === tracked) {
					await this.#nackDelivery(tracked, "session_changed_during_prepare");
				}
				return;
			}

			// Re-evaluate operator flags against the latest daemon status snapshot right before
			// formatting so a SIGHUP revocation arriving while backlog preparation was paused
			// never grants stale `(operator)` authority.
			const effectiveBatch = this.#applyCurrentOperatorPolicy(batch);
			const formatted = formatDeliveryBatch(effectiveBatch, {
				overflowSummary,
				summarized,
				summarizedCount,
				fallbackReason,
			});

			tracked.phase = "queued";
			tracked.abortController = undefined;

			this.pi.sendMessage(
				{
					customType: INCOMING_CUSTOM_TYPE,
					content: formatted.content,
					display: true,
					attribution: "agent",
					details: formatted.details,
				},
				deliverMode === "inject" ? { triggerTurn: false } : { deliverAs: "aside" },
			);
		} catch (err) {
			this.#lastError = err instanceof Error ? err.message : String(err);
			if (this.#deliveries.get(batch.deliveryId) === tracked && tracked.phase === "preparing") {
				await this.#nackDelivery(tracked, "prepare_failed");
			}
		}
	}

	async #fetchOverflowPosts(
		deliveryId: string,
		signal: AbortSignal,
	): Promise<{ posts: DeliveryPost[]; error?: string }> {
		const posts: DeliveryPost[] = [];
		const maxTotalBytes = this.#helloConfig.backlogSummaryMaxBytes;
		const maxPageBytes = this.#helloConfig.overflowPageMaxBytes;
		let totalBytes = 0;
		let cursor: number | null = 0;

		while (cursor !== null) {
			if (signal.aborted) return { posts: [] };
			const client = this.#client;
			const leaseId = this.#leaseId;
			if (!client || !client.connected || !leaseId) {
				return { posts: [], error: "daemon disconnected while fetching overflow pages" };
			}
			let page: PullOverflowOkData;
			try {
				page = await client.request<PullOverflowOkData>({
					type: "pull_overflow",
					leaseId,
					deliveryId,
					cursor,
					maxBytes: maxPageBytes,
				});
			} catch (err) {
				return {
					posts: [],
					error: `overflow fetch failed: ${err instanceof Error ? err.message : String(err)}`,
				};
			}
			if (signal.aborted) return { posts: [] };
			if (page.posts.length === 0) break;

			let hitCap = false;
			for (const post of page.posts) {
				const postBytes = Buffer.byteLength(post.message, "utf8") + 128;
				if (posts.length > 0 && totalBytes + postBytes > maxTotalBytes) {
					hitCap = true;
					break;
				}
				posts.push(post);
				totalBytes += postBytes;
			}
			if (hitCap) break;
			cursor = page.nextCursor;
		}

		return { posts };
	}

	#applyCurrentOperatorPolicy(batch: DeliveryBatch): DeliveryBatch {
		const status = this.#statusSnapshot;
		if (!status) return batch;
		const currentOperatorIds = status.operatorUserIds ?? [];
		const reconcilePost = (post: DeliveryPost): DeliveryPost => {
			const allowed = !post.truncated && isVerifiedOperatorUser(post.userId, post.isBot, currentOperatorIds);
			if (allowed === Boolean(post.isOperator)) return post;
			if (allowed) return { ...post, isOperator: true };
			const { isOperator: _revoked, ...rest } = post;
			return rest;
		};
		return {
			...batch,
			posts: batch.posts.map(reconcilePost),
			...(batch.preservedMentions ? { preservedMentions: batch.preservedMentions.map(reconcilePost) } : {}),
		};
	}

	#isSameDeliveryContext(tracked: TrackedDelivery, capturedGen: number, capturedSessionId: string): boolean {
		const liveCtx = this.#ctx;
		if (!liveCtx) return false;
		if (this.#sessionGen !== capturedGen) return false;
		if (liveCtx.sessionManager.getSessionId() !== capturedSessionId) return false;
		if (this.#role !== "active") return false;
		return this.#deliveries.get(tracked.deliveryId) === tracked;
	}

	#onIncomingMessageEnd(ctx: ExtensionContext, deliveryId: string): void {
		const tracked = this.#deliveries.get(deliveryId);
		if (!tracked) {
			if (this.#persistedIds.has(deliveryId)) return;
			if (isDeliveryOnBranch(ctx, deliveryId)) {
				const branchMap = readBranchIncomingDeliveries(ctx);
				this.#recordPersisted(deliveryId, branchMap.get(deliveryId) ?? []);
				void this.#sendAck(deliveryId);
			}
			return;
		}

		tracked.messageEndSeen = true;
		if (this.#confirmAndAckIfOnBranch(tracked, ctx)) return;

		// C2: omp queues session persistence asynchronously just before emitting `message_end`.
		// Recheck via microtask and bounded timers (in addition to `turn_end` and `agent_end`).
		queueMicrotask(() => {
			if (this.#deliveries.get(deliveryId) !== tracked) return;
			const liveCtx = this.#ctx ?? ctx;
			this.#confirmAndAckIfOnBranch(tracked, liveCtx);
		});

		const delays = this.deps.recheckDelaysMs ?? DEFAULT_RECHECK_DELAYS_MS;
		for (let i = 0; i < delays.length; i++) {
			const delayMs = delays[i]!;
			const isFinal = i === delays.length - 1;
			const timer = setTimeout(() => {
				tracked.recheckTimers.delete(timer);
				if (this.#deliveries.get(deliveryId) !== tracked) return;
				const liveCtx = this.#ctx ?? ctx;
				if (this.#confirmAndAckIfOnBranch(tracked, liveCtx)) return;
				if (isFinal && tracked.messageEndSeen && liveCtx.isIdle()) {
					// C2: The ONE allowed live-connection nack — message_end fired, session is idle,
					// and the entry never appeared on the branch.
					void this.#nackDelivery(tracked, "message_end_not_persisted");
				}
			}, delayMs);
			tracked.recheckTimers.add(timer);
		}
	}

	#confirmAllPersistedOnBranch(ctx: ExtensionContext): void {
		for (const tracked of [...this.#deliveries.values()]) {
			if (tracked.phase !== "queued") continue;
			this.#confirmAndAckIfOnBranch(tracked, ctx);
		}
	}

	#confirmAndAckIfOnBranch(tracked: TrackedDelivery, ctx: ExtensionContext): boolean {
		if (!isDeliveryOnBranch(ctx, tracked.deliveryId)) return false;
		this.#clearTimers(tracked);
		this.#deliveries.delete(tracked.deliveryId);
		this.#recordPersisted(tracked.deliveryId, tracked.postIds);
		void this.#sendAck(tracked.deliveryId);
		return true;
	}

	async #settleDeliveriesOnTransition(
		ctx: ExtensionContext,
		reason: string,
		options: { confirmBranchFirst: boolean },
	): Promise<void> {
		const pendingOps: Promise<void>[] = [];
		for (const tracked of [...this.#deliveries.values()]) {
			this.#clearTimers(tracked);
			if (tracked.phase === "preparing") {
				tracked.abortController?.abort(reason);
				this.#deliveries.delete(tracked.deliveryId);
				pendingOps.push(this.#sendNack(tracked.deliveryId, reason));
				continue;
			}
			const persisted =
				this.#persistedIds.has(tracked.deliveryId) ||
				(options.confirmBranchFirst && isDeliveryOnBranch(ctx, tracked.deliveryId));
			this.#deliveries.delete(tracked.deliveryId);
			if (persisted) {
				this.#recordPersisted(tracked.deliveryId, tracked.postIds);
				pendingOps.push(this.#sendAck(tracked.deliveryId));
			} else {
				pendingOps.push(this.#sendNack(tracked.deliveryId, reason));
			}
		}
		await Promise.allSettled(pendingOps);
	}

	async #nackDelivery(tracked: TrackedDelivery, reason: string): Promise<void> {
		this.#clearTimers(tracked);
		tracked.abortController?.abort(reason);
		// C4: Removing from `#deliveries` ensures retries of this deliveryId are NOT dropped!
		this.#deliveries.delete(tracked.deliveryId);
		await this.#sendNack(tracked.deliveryId, reason);
	}

	async #sendAck(deliveryId: string): Promise<void> {
		const client = this.#client;
		const leaseId = this.#leaseId;
		if (!client || !client.connected || !leaseId) return;
		try {
			await client.request({ type: "ack", leaseId, deliveryId });
		} catch {
			// On reconnect, `persistedDeliveries` in `hello` reconciles any unacknowledged ack.
		}
	}

	async #sendNack(deliveryId: string, reason: string): Promise<void> {
		const client = this.#client;
		const leaseId = this.#leaseId;
		if (!client || !client.connected || !leaseId) return;
		try {
			await client.request({ type: "nack", leaseId, deliveryId, reason }, 2_000);
		} catch {
			// On disconnect, daemon reverts in_flight -> pending automatically.
		}
	}

	async #sendHeld(deliveryId: string): Promise<void> {
		const client = this.#client;
		const leaseId = this.#leaseId;
		if (!client || !client.connected || !leaseId) return;
		try {
			await client.request({ type: "held", leaseId, deliveryId });
		} catch {
			// best effort
		}
	}

	#clearTimers(tracked: TrackedDelivery): void {
		for (const timer of tracked.recheckTimers) clearTimeout(timer);
		tracked.recheckTimers.clear();
	}

	#seedPersistedFromBranch(ctx: ExtensionContext): void {
		const fromBranch = readBranchIncomingDeliveries(ctx);
		for (const [deliveryId, postIds] of fromBranch.entries()) {
			this.#recordPersisted(deliveryId, postIds);
		}
	}

	#recordPersisted(deliveryId: string, postIds: string[]): void {
		if (this.#persistedIds.has(deliveryId)) this.#persistedIds.delete(deliveryId);
		this.#persistedIds.set(deliveryId, postIds);
		while (this.#persistedIds.size > MAX_PERSISTED_CACHE) {
			const oldest = this.#persistedIds.keys().next().value;
			if (oldest === undefined) break;
			this.#persistedIds.delete(oldest);
		}
	}
}

/** Installs the extension on `pi` and returns its runtime (tests drive the runtime through this). */
export function installMattermost(pi: ExtensionAPI, deps: MattermostExtensionDeps = {}): MattermostRuntime {
	const runtime = new MattermostRuntime(pi, deps);
	runtime.install();
	return runtime;
}

export default function mattermostExtension(pi: ExtensionAPI): void {
	if (!SUPPORTED_HOST.includes(VERSION) && !warnedVersion) {
		warnedVersion = true;
		process.stderr.write(`${EXTENSION_NAME}: tested with omp ${SUPPORTED_HOST.join(", ")}; this host is ${VERSION}\n`);
	}
	installMattermost(pi);
}
