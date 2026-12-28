// Internal daemon module contracts shared between Slice 1 (config, mm-client, store)
// and Slice 2 (policy, ipc, supervisor, main) so both slices compile against identical interfaces.

import type {
	AttachmentMeta,
	BackfillGap,
	DaemonDefaults,
	DeliveryBatch,
	DeliveryPost,
	MattermostFileInfoRaw,
	MattermostPostRaw,
	PullOverflowOkData,
	ReconcileDeliveryRef,
	RegistryFile,
	ResolvedAgentConfig,
	ResolvedChannelConfig,
	WakePolicy,
	WsConnectionState,
} from "../protocol.ts";

// ============================================================================
// Slice 1: Config & Sidecar Loader Contract (`src/daemon/config.ts`)
// ============================================================================

export interface LoadedDaemonConfig {
	defaults: DaemonDefaults;
	agents: Map<string, ResolvedAgentConfig>; // keyed by canonical profilePath
	warnings: string[];
	configPath: string;
	registryPath: string;
}

export interface ConfigModuleApi {
	canonicalizeProfilePath(profilePath: string): string;
	assertPrivateRegularFile(filePath: string, label: string): void;
	loadDaemonConfiguration(env?: Record<string, string | undefined>): LoadedDaemonConfig;
	resolveSidecarForProfile(
		profilePath: string,
		defaults: DaemonDefaults,
		env?: Record<string, string | undefined>,
		warnings?: string[],
	): ResolvedAgentConfig | null;
	loadRegistry(registryPath: string): RegistryFile;
	registerProfileInRegistry(registryPath: string, profilePath: string, agentId: string): RegistryFile;
	removeProfileFromRegistry(registryPath: string, profilePath: string): RegistryFile;
}

// ============================================================================
// Slice 1: Mattermost REST + WS Client Contract (`src/daemon/mm-client.ts`)
// ============================================================================

export interface MattermostUserInfo {
	id: string;
	username: string;
	/** `true` = bot, `false` = human, `null` = unknown (lookup failed; never resets loop guard). */
	isBot: boolean | null;
}

export interface MattermostChannelInfo {
	id: string;
	name: string;
	displayName: string;
	teamId: string;
}

export interface MattermostWsHandlers {
	onStateChange?: (state: WsConnectionState, activeUrl: string, usingFallback: boolean, error?: string) => void;
	onHello?: (connectionId: string, activeUrl: string) => void;
	onPosted?: (post: MattermostPostRaw, channelId: string, senderName?: string) => void;
	onPostEdited?: (post: MattermostPostRaw, channelId: string) => void;
	onPostDeleted?: (post: MattermostPostRaw, channelId: string) => void;
	onDisconnect?: (reason: string) => void;
}

export interface BackfillFetchResult {
	/** Newly discovered posts to insert (chronological). */
	newPosts: MattermostPostRaw[];
	/** Updated/edited posts from the separate `since` pass. */
	editedPosts: MattermostPostRaw[];
	/** Soft-deleted posts observed in the separate `since` pass. */
	deletedPosts: MattermostPostRaw[];
	/** Newest contiguous post ID after backfill (or existing anchor if none). */
	nextLastPostId: string | null;
	/** Newest create_at observed across backfill. */
	nextLastCreateAt: number;
	/** Newest update_at observed across backfill. */
	nextLastUpdateAt: number;
	/** Non-null if backward `before` recovery hit `maxBackfillBackwardPages` before reaching cutoff. */
	gap: BackfillGap | null;
}

export interface ChannelCursorRecord {
	agentId: string;
	channelId: string;
	lastCreateAt: number;
	lastUpdateAt: number;
	lastPostId: string | null;
	seededAt: number | null;
	muted: boolean;
	wakeOverride: WakePolicy | null;
	gap: BackfillGap | null;
}

export interface MattermostClientApi {
	readonly activeUrl: string;
	readonly usingFallback: boolean;
	readonly wsState: WsConnectionState;
	getMe(): Promise<MattermostUserInfo>;
	getUser(userId: string): Promise<MattermostUserInfo>;
	getChannel(channelId: string): Promise<MattermostChannelInfo>;
	/** Returns null when post is hard-deleted / missing (400/404) so C1 anchor probe distinguishes missing vs error. */
	getPost(postId: string): Promise<MattermostPostRaw | null>;
	getLatestPosts(channelId: string, perPage?: number): Promise<MattermostPostRaw[]>;
	getPostsAfter(channelId: string, afterPostId: string, perPage?: number): Promise<MattermostPostRaw[]>;
	getPostsBefore(channelId: string, beforePostId: string, perPage?: number): Promise<MattermostPostRaw[]>;
	getPostsSince(channelId: string, sinceMs: number): Promise<MattermostPostRaw[]>;
	getThread(rootId: string): Promise<MattermostPostRaw[]>;
	createPost(
		channelId: string,
		message: string,
		rootId?: string,
		pendingPostId?: string,
		fileIds?: readonly string[],
	): Promise<MattermostPostRaw>;
	/** Returns null when the file is missing (400/404). */
	getFileInfo(fileId: string): Promise<MattermostFileInfoRaw | null>;
	/** Returns [] when the post is missing (400/404). */
	getPostFilesInfo(postId: string): Promise<MattermostFileInfoRaw[]>;
	uploadFile(
		channelId: string,
		filename: string,
		bytes: Uint8Array<ArrayBuffer>,
		mimeType: string,
	): Promise<MattermostFileInfoRaw>;
	/** Streams the original file, aborting with `MattermostFileTooLargeError` past `maxBytes`. */
	downloadFile(fileId: string, maxBytes: number): Promise<Buffer>;
	/** C1/M3 backfill: `after` paging + missing-anchor probe + separate `since` pass + bounded `before` recovery. */
	fetchChannelBackfill(
		channelId: string,
		cursor: ChannelCursorRecord,
		options?: { maxBackwardPages?: number; knownPostIds?: ReadonlySet<string> },
	): Promise<BackfillFetchResult>;
	connectWs(handlers: MattermostWsHandlers): void;
	reconnectWs(): void;
	close(): void;
}

// ============================================================================
// Slice 1: SQLite Mailbox Store Contract (`src/daemon/store.ts`)
// ============================================================================

export interface EnrichedInboxInput {
	post: MattermostPostRaw;
	channelName: string;
	username: string;
	isBot: boolean | null;
	boardRootId?: string;
}

/** Attachment metadata plus the mailbox post it belongs to. */
export interface StoredAttachment extends AttachmentMeta {
	postId: string;
	channelId: string;
	/** True when that post has been deleted, so the file must no longer be served. */
	deleted: boolean;
}

export interface SnapshotBatchOptions {
	reason: "backlog" | "live" | "sync";
	defaults: DaemonDefaults;
	agentUsername: string;
	channels: readonly ResolvedChannelConfig[];
	includeMuted?: boolean;
	maxPosts?: number;
}

export interface MailboxStoreApi {
	close(): void;
	/** M1/C4: On daemon startup, revert all orphaned `in_flight` rows to `pending` and clear stale snapshots. */
	revertAllInFlightOnStartup(): number;
	getChannelCursor(agentId: string, channelId: string): ChannelCursorRecord | null;
	/** Imports a legacy cursor JSON file once if no cursor exists yet; returns imported timestamp/seen or null. */
	importLegacyCursorFile(
		agentId: string,
		channelId: string,
		legacyPath: string,
	): { lastCreateAt: number; seenIds: string[] } | null;
	/** Zero-flood initial seed: stores posts as `skipped` (readable via `mattermost_read`), sets cursor, queues 0 `pending`. */
	seedChannelCursor(
		agentId: string,
		channelId: string,
		posts: readonly EnrichedInboxInput[],
		now?: number,
	): ChannelCursorRecord;
	/** M2/C1: Single SQLite transaction inserting backfill posts, applying edits/deletes, and advancing channel cursor. */
	commitBackfillTransaction(
		agentId: string,
		channelId: string,
		params: {
			newPosts: readonly EnrichedInboxInput[];
			editedPosts: readonly EnrichedInboxInput[];
			deletedPosts: readonly MattermostPostRaw[];
			selfUserId: string;
			channelConfig: ResolvedChannelConfig;
			agentUsername: string;
			shouldWake: (input: EnrichedInboxInput) => boolean;
			nextLastPostId: string | null;
			nextLastCreateAt: number;
			nextLastUpdateAt: number;
			gap: BackfillGap | null;
		},
	): { insertedPending: number; insertedSkipped: number; updated: number; deleted: number };
	/** M2: Live WS ingest. When `advanceCursor` is false (`catching_up`), stores row without moving `channel_cursors`. */
	ingestLivePost(
		agentId: string,
		input: EnrichedInboxInput,
		options: {
			selfUserId: string;
			wakeEligible: boolean;
			advanceCursor: boolean;
		},
	): { inserted: boolean; status: "pending" | "skipped" | "deleted" };
	applyPostEdit(agentId: string, input: EnrichedInboxInput): boolean;
	/**
	 * Returns whether a live row was deleted. For a post not stored yet, passing `post` records a
	 * content-free `deleted` row, so an insert still in progress cannot bring the post back.
	 */
	applyPostDelete(agentId: string, postId: string, deleteAt: number, post?: MattermostPostRaw): boolean;
	isPostDeleted(agentId: string, postId: string): boolean;
	/** Marks oldest excess `pending` rows beyond `maxPendingPerAgent` as `skipped` (never deletes!) and returns overflow count. */
	enforcePendingCap(agentId: string, maxPendingPerAgent: number): number;
	getOverflowTruncatedCount(agentId: string): number;
	clearOverflowTruncatedCount(agentId: string): void;
	/** Snapshots pending rows into `in_flight` under one `deliveryId` with preserved mentions + `pull_overflow` metadata. */
	snapshotDeliveryBatch(agentId: string, options: SnapshotBatchOptions): DeliveryBatch | null;
	/** Paged retrieval of snapshotted summarizable overflow posts for an in-flight `deliveryId`. */
	pullOverflowPage(
		agentId: string,
		deliveryId: string,
		cursor?: number,
		maxPosts?: number,
		maxBytes?: number,
		operatorUserIds?: readonly string[],
	): PullOverflowOkData | null;
	/** C4: Reconcile `hello` held/persisted deliveries BEFORE pushing anything new. */
	reconcileOnHello(
		agentId: string,
		heldDeliveries: readonly ReconcileDeliveryRef[],
		persistedDeliveries: readonly ReconcileDeliveryRef[],
	): { acked: number; reAdopted: number };
	ackDelivery(agentId: string, deliveryId: string): number;
	nackDelivery(agentId: string, deliveryId: string): number;
	countInFlightForDelivery(agentId: string, deliveryId: string): number;
	revertAgentInFlight(agentId: string): number;
	hasInFlight(agentId: string): boolean;
	getCounts(agentId: string, channelId?: string): { pending: number; inFlight: number };
	/** Counts pending rows eligible for non-sync delivery (excludes muted channels). */
	getDeliverablePendingCount(agentId: string, channels?: readonly ResolvedChannelConfig[]): number;
	readPosts(
		agentId: string,
		channelId: string,
		options?: {
			rootId?: string;
			limit?: number;
			before?: string;
			after?: string;
			unreadOnly?: boolean;
			boardRootId?: string;
			operatorUserIds?: readonly string[];
		},
	): DeliveryPost[];
	getPostById(agentId: string, postId: string): { postId: string; channelId: string; rootId: string } | null;
	getAttachmentMeta(agentId: string, fileId: string): StoredAttachment | null;
	setChannelPolicy(
		agentId: string,
		channelId: string,
		patch: { muted?: boolean; wakeOverride?: WakePolicy | null },
	): void;
	getUserCached(serverKey: string, userId: string, maxAgeMs?: number): MattermostUserInfo | null;
	upsertUserCache(serverKey: string, user: MattermostUserInfo, now?: number): void;
	recordOutboundPost(
		agentId: string,
		channelId: string,
		rootId: string,
		postId: string,
		isAutonomous: boolean,
		now?: number,
	): void;
	pruneRetention(agentId: string, retentionDays: number, maxRetainedRows: number, now?: number): number;
}
