// Durable `0600` bun:sqlite WAL mailbox store implementing M1/M2/M3/C1/C4/#25 semantics.

import { Database } from "bun:sqlite";
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, lstatSync, mkdirSync, readFileSync } from "node:fs";
import { dirname } from "node:path";
import {
	computeThreadTag,
	isRecord,
	isVerifiedOperatorUser,
	type AttachmentMeta,
	type BackfillGap,
	type DeliveryBatch,
	type DeliveryOverflowMeta,
	type DeliveryPost,
	type InboxStatus,
	type MattermostPostRaw,
	type PullOverflowOkData,
	type ReconcileDeliveryRef,
	type ResolvedChannelConfig,
	type WakePolicy,
} from "../protocol.ts";
import { attachmentsFromPost } from "./attachments.ts";
import type {
	ChannelCursorRecord,
	EnrichedInboxInput,
	MailboxStoreApi,
	MattermostUserInfo,
	SnapshotBatchOptions,
	StoredAttachment,
} from "./contracts.ts";

interface CursorRow {
	agent_id: string;
	channel_id: string;
	last_create_at: number;
	last_update_at: number;
	last_post_id: string | null;
	seeded_at: number | null;
	muted: number;
	wake_override: string | null;
	gap_json: string | null;
}

interface InboxRow {
	agent_id: string;
	post_id: string;
	channel_id: string;
	channel_name: string;
	root_id: string;
	user_id: string;
	username: string;
	is_bot: number;
	message: string;
	create_at: number;
	update_at: number;
	delete_at: number;
	status: InboxStatus;
	delivery_id: string | null;
	delivered_at: number | null;
	acked_at: number | null;
	attachments_json: string;
}

const DEFAULT_USER_CACHE_TTL_MS = 3_600_000;
const FENCED_CODE_RE = /```[\s\S]*?```/g;

function escapeRegExp(s: string): string {
	return s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/** Case-insensitive word-boundary direct @mention detection outside fenced code blocks. */
export function containsDirectMention(message: string, username: string): boolean {
	const handle = username.trim().replace(/^@/, "");
	if (!handle) return false;
	const stripped = message.replace(FENCED_CODE_RE, " ");
	const re = new RegExp(`(?<![A-Za-z0-9_.-])@${escapeRegExp(handle)}(?![A-Za-z0-9_.-])`, "i");
	return re.test(stripped);
}

function parseGapJson(raw: string | null): BackfillGap | null {
	if (!raw) return null;
	try {
		const parsed = JSON.parse(raw);
		if (
			isRecord(parsed) &&
			typeof parsed.fromCreateAt === "number" &&
			typeof parsed.toCreateAt === "number" &&
			typeof parsed.detectedAt === "number" &&
			typeof parsed.reason === "string"
		) {
			return {
				fromCreateAt: parsed.fromCreateAt,
				toCreateAt: parsed.toCreateAt,
				detectedAt: parsed.detectedAt,
				reason: parsed.reason,
				...(typeof parsed.resumeBeforePostId === "string" && parsed.resumeBeforePostId
					? { resumeBeforePostId: parsed.resumeBeforePostId }
					: {}),
				...(typeof parsed.highWaterPostId === "string" && parsed.highWaterPostId
					? { highWaterPostId: parsed.highWaterPostId }
					: {}),
				...(typeof parsed.highWaterCreateAt === "number" && Number.isFinite(parsed.highWaterCreateAt)
					? { highWaterCreateAt: parsed.highWaterCreateAt }
					: {}),
			};
		}
	} catch {}
	return null;
}

function encodeIsBot(isBot: boolean | null): number {
	if (isBot === true) return 1;
	if (isBot === false) return 0;
	return -1;
}

function decodeIsBot(val: number): boolean | null {
	if (val === 1) return true;
	if (val === 0) return false;
	return null;
}

function rowToCursor(row: CursorRow): ChannelCursorRecord {
	const wake =
		row.wake_override === "all" || row.wake_override === "mentions" || row.wake_override === "muted"
			? row.wake_override
			: null;
	return {
		agentId: row.agent_id,
		channelId: row.channel_id,
		lastCreateAt: row.last_create_at,
		lastUpdateAt: row.last_update_at,
		lastPostId: row.last_post_id,
		seededAt: row.seeded_at,
		muted: row.muted === 1,
		wakeOverride: wake,
		gap: parseGapJson(row.gap_json),
	};
}

function rowToDeliveryPost(
	row: InboxRow,
	maxPostChars: number,
	boardRootId?: string,
	operatorUserIds?: readonly string[],
): DeliveryPost {
	let message = row.message;
	let truncated = false;
	if (maxPostChars > 0 && message.length > maxPostChars) {
		message = message.slice(0, maxPostChars);
		truncated = true;
	}
	const isBot = decodeIsBot(row.is_bot);
	const isOperator = !truncated && isVerifiedOperatorUser(row.user_id, isBot, operatorUserIds);
	const attachments = JSON.parse(row.attachments_json) as AttachmentMeta[];
	return {
		postId: row.post_id,
		channelId: row.channel_id,
		channelName: row.channel_name,
		rootId: row.root_id,
		threadTag: computeThreadTag(row.post_id, row.root_id, boardRootId),
		userId: row.user_id,
		username: row.username,
		isBot,
		...(isOperator ? { isOperator: true } : {}),
		message,
		truncated,
		createAt: row.create_at,
		updateAt: row.update_at,
		...(attachments.length > 0 ? { attachments } : {}),
	};
}

function estimatePostJsonBytes(post: DeliveryPost): number {
	return Buffer.byteLength(JSON.stringify(post), "utf8") + 16;
}

function isNewerCursorPosition(
	candidateCreateAt: number,
	candidatePostId: string | null,
	currentCreateAt: number,
	currentPostId: string | null,
): boolean {
	if (candidateCreateAt > currentCreateAt) return true;
	if (candidateCreateAt < currentCreateAt) return false;
	if (!candidatePostId) return false;
	if (!currentPostId) return true;
	return candidatePostId.localeCompare(currentPostId) > 0;
}

export interface MailboxStoreOptions {
	now?: () => number;
}

export class MailboxStore implements MailboxStoreApi {
	readonly #db: Database;
	readonly #dbPath: string;
	readonly #now: () => number;

	constructor(dbPath: string, options: MailboxStoreOptions = {}) {
		this.#dbPath = dbPath;
		this.#now = options.now ?? (() => Date.now());
		if (dbPath !== ":memory:") {
			const dir = dirname(dbPath);
			mkdirSync(dir, { recursive: true, mode: 0o700 });
			const st = lstatSync(dir);
			if (st.isSymbolicLink() || !st.isDirectory()) {
				throw new Error(`MailboxStore: state directory is not a regular directory: ${dir}`);
			}
			chmodSync(dir, 0o700);
		}
		this.#db = new Database(dbPath, { create: true });
		if (dbPath !== ":memory:") {
			chmodSync(dbPath, 0o600);
		}
		this.#db.exec("PRAGMA journal_mode = WAL;");
		this.#db.exec("PRAGMA synchronous = NORMAL;");
		this.#db.exec("PRAGMA busy_timeout = 5000;");
		this.#db.exec("PRAGMA foreign_keys = ON;");
		this.#initSchema();
		if (dbPath !== ":memory:") {
			this.#chmodSideFiles();
		}
	}

	#chmodSideFiles(): void {
		for (const suffix of ["", "-wal", "-shm"]) {
			const p = `${this.#dbPath}${suffix}`;
			if (existsSync(p)) {
				try {
					chmodSync(p, 0o600);
				} catch {}
			}
		}
	}

	#initSchema(): void {
		this.#db.exec(`
			CREATE TABLE IF NOT EXISTS channel_cursors (
				agent_id TEXT NOT NULL,
				channel_id TEXT NOT NULL,
				last_create_at INTEGER NOT NULL DEFAULT 0,
				last_update_at INTEGER NOT NULL DEFAULT 0,
				last_post_id TEXT,
				seeded_at INTEGER,
				muted INTEGER NOT NULL DEFAULT 0,
				wake_override TEXT,
				gap_json TEXT,
				PRIMARY KEY (agent_id, channel_id)
			);

			CREATE TABLE IF NOT EXISTS inbox (
				agent_id TEXT NOT NULL,
				post_id TEXT NOT NULL,
				channel_id TEXT NOT NULL,
				channel_name TEXT NOT NULL,
				root_id TEXT NOT NULL DEFAULT '',
				user_id TEXT NOT NULL,
				username TEXT NOT NULL,
				is_bot INTEGER NOT NULL DEFAULT 0,
				message TEXT NOT NULL DEFAULT '',
				create_at INTEGER NOT NULL,
				update_at INTEGER NOT NULL,
				delete_at INTEGER NOT NULL DEFAULT 0,
				status TEXT NOT NULL CHECK (status IN ('pending', 'in_flight', 'acked', 'skipped', 'deleted')),
				delivery_id TEXT,
				delivered_at INTEGER,
				acked_at INTEGER,
				attachments_json TEXT NOT NULL DEFAULT '[]',
				PRIMARY KEY (agent_id, post_id)
			);

			CREATE INDEX IF NOT EXISTS idx_inbox_agent_status_order
				ON inbox (agent_id, status, create_at, post_id);

			CREATE INDEX IF NOT EXISTS idx_inbox_agent_delivery
				ON inbox (agent_id, delivery_id);

			CREATE INDEX IF NOT EXISTS idx_inbox_agent_channel_order
				ON inbox (agent_id, channel_id, create_at, post_id);

			CREATE TABLE IF NOT EXISTS inbox_attachments (
				agent_id TEXT NOT NULL,
				file_id TEXT NOT NULL,
				post_id TEXT NOT NULL,
				PRIMARY KEY (agent_id, file_id)
			);

			CREATE INDEX IF NOT EXISTS idx_inbox_attachments_post
				ON inbox_attachments (agent_id, post_id);

			CREATE TABLE IF NOT EXISTS users_cache (
				server_key TEXT NOT NULL,
				user_id TEXT NOT NULL,
				username TEXT NOT NULL,
				is_bot INTEGER NOT NULL DEFAULT 0,
				fetched_at INTEGER NOT NULL,
				PRIMARY KEY (server_key, user_id)
			);

			CREATE TABLE IF NOT EXISTS outbound_log (
				id INTEGER PRIMARY KEY AUTOINCREMENT,
				agent_id TEXT NOT NULL,
				channel_id TEXT NOT NULL,
				root_id TEXT NOT NULL DEFAULT '',
				post_id TEXT NOT NULL,
				is_autonomous INTEGER NOT NULL DEFAULT 0,
				created_at INTEGER NOT NULL
			);

			CREATE INDEX IF NOT EXISTS idx_outbound_agent_time
				ON outbound_log (agent_id, created_at);

			CREATE TABLE IF NOT EXISTS delivery_snapshots (
				agent_id TEXT NOT NULL,
				delivery_id TEXT NOT NULL,
				overflow_post_ids_json TEXT NOT NULL,
				created_at INTEGER NOT NULL,
				PRIMARY KEY (agent_id, delivery_id)
			);

			CREATE TABLE IF NOT EXISTS agent_meta (
				agent_id TEXT PRIMARY KEY,
				overflow_truncated_count INTEGER NOT NULL DEFAULT 0
			);

			CREATE TABLE IF NOT EXISTS legacy_seen (
				agent_id TEXT NOT NULL,
				channel_id TEXT NOT NULL,
				post_id TEXT NOT NULL,
				PRIMARY KEY (agent_id, channel_id, post_id)
			);
		`);
		// v0.1.0 mailboxes predate attachments.
		const inboxColumns = this.#db.query("PRAGMA table_info(inbox)").all() as Array<{ name: string }>;
		if (!inboxColumns.some(col => col.name === "attachments_json")) {
			this.#db.exec("ALTER TABLE inbox ADD COLUMN attachments_json TEXT NOT NULL DEFAULT '[]'");
		}
		// v0.2.1 strict user-lookup verification: atomically purge pre-v0.2.1 `users_cache` rows
		// AND demote pre-v0.2.1 `inbox.is_bot = 0` classifications to `-1` (`isBot: null`, unknown)
		// while preserving messages, attachments, and queue state intact, so no leniently classified
		// pre-upgrade row can grant `(operator)` authority on push, mailbox read, or extension recheck.
		const uv = this.#db.query("PRAGMA user_version").get() as { user_version: number } | null;
		if ((uv?.user_version ?? 0) < 2) {
			const migrateV2 = this.#db.transaction(() => {
				this.#db.exec("DELETE FROM users_cache;");
				this.#db.exec("UPDATE inbox SET is_bot = -1 WHERE is_bot = 0;");
				this.#db.exec("PRAGMA user_version = 2;");
			});
			migrateV2();
		}
	}

	/** Points `inbox_attachments` at exactly the files currently attached to `postId`. */
	#indexAttachments(agentId: string, postId: string, attachments: readonly AttachmentMeta[]): void {
		this.#db.query("DELETE FROM inbox_attachments WHERE agent_id = ? AND post_id = ?").run(agentId, postId);
		const upsert = this.#db.query(
			`INSERT INTO inbox_attachments (agent_id, file_id, post_id) VALUES (?, ?, ?)
			 ON CONFLICT(agent_id, file_id) DO UPDATE SET post_id = excluded.post_id`,
		);
		for (const att of attachments) upsert.run(agentId, att.fileId, postId);
	}

	/** Applies an edited post to its non-deleted row; callers run it inside a transaction. */
	#updateEditedRow(agentId: string, input: EnrichedInboxInput): boolean {
		const p = input.post;
		const row = this.#db
			.query("SELECT attachments_json FROM inbox WHERE agent_id = ? AND post_id = ? AND status != 'deleted'")
			.get(agentId, p.id) as { attachments_json: string } | null;
		if (!row) return false;
		const updateAt = p.update_at || p.create_at;
		const message = p.message ?? "";
		const attachments = attachmentsFromPost(p, JSON.parse(row.attachments_json) as AttachmentMeta[]);
		const attachmentsJson = JSON.stringify(attachments);
		const res = this.#db
			.query(
				`UPDATE inbox
				 SET message = ?, update_at = ?, username = ?, is_bot = ?, channel_name = ?, attachments_json = ?
				 WHERE agent_id = ? AND post_id = ?
				   AND (update_at < ? OR (update_at = ? AND (message != ? OR attachments_json != ?)))`,
			)
			.run(
				message,
				updateAt,
				input.username,
				encodeIsBot(input.isBot),
				input.channelName,
				attachmentsJson,
				agentId,
				p.id,
				updateAt,
				updateAt,
				message,
				attachmentsJson,
			);
		if (res.changes === 0) return false;
		if (attachmentsJson !== row.attachments_json) this.#indexAttachments(agentId, p.id, attachments);
		return true;
	}

	#deletePost(agentId: string, postId: string, deleteAt: number, post: MattermostPostRaw | undefined): boolean {
		const updateAt = Math.max(post?.update_at ?? 0, deleteAt);
		const res = this.#db
			.query(
				`UPDATE inbox
				 SET status = 'deleted',
				     delete_at = ?,
				     update_at = MAX(update_at, ?),
				     delivery_id = CASE WHEN status = 'pending' THEN NULL ELSE delivery_id END
				 WHERE agent_id = ? AND post_id = ? AND status != 'deleted'`,
			)
			.run(deleteAt, updateAt, agentId, postId);
		if (res.changes > 0) return true;
		if (post) {
			this.#db
				.query(
					`INSERT OR IGNORE INTO inbox
					 (agent_id, post_id, channel_id, channel_name, root_id, user_id, username, create_at, update_at, delete_at, status)
					 VALUES (?, ?, ?, '', ?, ?, '', ?, ?, ?, 'deleted')`,
				)
				.run(agentId, postId, post.channel_id, post.root_id ?? "", post.user_id, post.create_at, updateAt, deleteAt);
		}
		return false;
	}

	close(): void {
		this.#db.close();
	}

	revertAllInFlightOnStartup(): number {
		const tx = this.#db.transaction(() => {
			const res = this.#db
				.query(
					`UPDATE inbox
					 SET status = 'pending', delivery_id = NULL, delivered_at = NULL
					 WHERE status = 'in_flight'`,
				)
				.run();
			this.#db.query("DELETE FROM delivery_snapshots").run();
			return res.changes;
		});
		return tx();
	}

	getChannelCursor(agentId: string, channelId: string): ChannelCursorRecord | null {
		const row = this.#db
			.query("SELECT * FROM channel_cursors WHERE agent_id = ? AND channel_id = ?")
			.get(agentId, channelId) as CursorRow | null;
		return row ? rowToCursor(row) : null;
	}

	importLegacyCursorFile(
		agentId: string,
		channelId: string,
		legacyPath: string,
	): { lastCreateAt: number; seenIds: string[] } | null {
		if (this.getChannelCursor(agentId, channelId) !== null) return null;
		if (!existsSync(legacyPath)) return null;
		let parsed: unknown;
		try {
			parsed = JSON.parse(readFileSync(legacyPath, "utf8"));
		} catch {
			return null;
		}
		if (!isRecord(parsed)) return null;
		const lastCreateAt =
			typeof parsed.last_create_at === "number" && Number.isFinite(parsed.last_create_at)
				? Math.floor(parsed.last_create_at)
				: 0;
		if (lastCreateAt <= 0) return null;
		const seenIds = Array.isArray(parsed.seen)
			? parsed.seen.filter((x): x is string => typeof x === "string" && x.trim().length > 0)
			: [];
		const lastPostId = seenIds.length > 0 ? seenIds[seenIds.length - 1]! : null;
		const now = this.#now();

		const tx = this.#db.transaction(() => {
			this.#db
				.query(
					`INSERT OR IGNORE INTO channel_cursors
					 (agent_id, channel_id, last_create_at, last_update_at, last_post_id, seeded_at, muted, wake_override, gap_json)
					 VALUES (?, ?, ?, ?, ?, ?, 0, NULL, NULL)`,
				)
				.run(agentId, channelId, lastCreateAt, lastCreateAt, lastPostId, now);
			const insSeen = this.#db.query(
				"INSERT OR IGNORE INTO legacy_seen (agent_id, channel_id, post_id) VALUES (?, ?, ?)",
			);
			for (const id of seenIds) {
				insSeen.run(agentId, channelId, id);
			}
		});
		tx();

		return { lastCreateAt, seenIds };
	}

	/** Zero-flood initial seed: stores recent posts as `skipped` (readable via `mattermost_read`), 0 `pending`. */
	seedChannelCursor(
		agentId: string,
		channelId: string,
		posts: readonly EnrichedInboxInput[],
		now: number = this.#now(),
	): ChannelCursorRecord {
		const insertInbox = this.#db.query(
			`INSERT OR IGNORE INTO inbox
			 (agent_id, post_id, channel_id, channel_name, root_id, user_id, username, is_bot, message, create_at, update_at, delete_at, status, delivery_id, delivered_at, acked_at, attachments_json)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'skipped', NULL, NULL, ?, ?)`,
		);

		const tx = this.#db.transaction(() => {
			let maxCreateAt = 0;
			let maxUpdateAt = 0;
			let newestPostId: string | null = null;

			for (const input of posts) {
				const p = input.post;
				if (p.type && p.type.trim().length > 0) continue;
				const deleteAt = p.delete_at ?? 0;
				const updateAt = p.update_at || p.create_at;
				if (deleteAt <= 0) {
					const attachments = attachmentsFromPost(p);
					const res = insertInbox.run(
						agentId,
						p.id,
						p.channel_id || channelId,
						input.channelName,
						p.root_id ?? "",
						p.user_id,
						input.username,
						encodeIsBot(input.isBot),
						p.message ?? "",
						p.create_at,
						updateAt,
						0,
						now,
						JSON.stringify(attachments),
					);
					if (res.changes > 0) this.#indexAttachments(agentId, p.id, attachments);
				}
				if (updateAt > maxUpdateAt) maxUpdateAt = updateAt;
				if (isNewerCursorPosition(p.create_at, p.id, maxCreateAt, newestPostId)) {
					maxCreateAt = p.create_at;
					newestPostId = p.id;
				}
			}

			if (maxCreateAt === 0) {
				maxCreateAt = now;
				maxUpdateAt = now;
			}

			this.#db
				.query(
					`INSERT INTO channel_cursors
					 (agent_id, channel_id, last_create_at, last_update_at, last_post_id, seeded_at, muted, wake_override, gap_json)
					 VALUES (?, ?, ?, ?, ?, ?, 0, NULL, NULL)
					 ON CONFLICT(agent_id, channel_id) DO UPDATE SET
					   last_create_at = MAX(channel_cursors.last_create_at, excluded.last_create_at),
					   last_update_at = MAX(channel_cursors.last_update_at, excluded.last_update_at),
					   last_post_id = COALESCE(excluded.last_post_id, channel_cursors.last_post_id),
					   seeded_at = COALESCE(channel_cursors.seeded_at, excluded.seeded_at),
					   gap_json = NULL`,
				)
				.run(agentId, channelId, maxCreateAt, maxUpdateAt, newestPostId, now);
		});

		tx();
		return this.getChannelCursor(agentId, channelId)!;
	}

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
	): { insertedPending: number; insertedSkipped: number; updated: number; deleted: number } {
		const checkExists = this.#db.query("SELECT 1 FROM inbox WHERE agent_id = ? AND post_id = ?");
		const checkLegacySeen = this.#db.query(
			"SELECT 1 FROM legacy_seen WHERE agent_id = ? AND channel_id = ? AND post_id = ?",
		);
		const deleteLegacySeen = this.#db.query(
			"DELETE FROM legacy_seen WHERE agent_id = ? AND channel_id = ? AND post_id = ?",
		);
		const insertInbox = this.#db.query(
			`INSERT OR IGNORE INTO inbox
			 (agent_id, post_id, channel_id, channel_name, root_id, user_id, username, is_bot, message, create_at, update_at, delete_at, status, delivery_id, delivered_at, acked_at, attachments_json)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?)`,
		);

		const tx = this.#db.transaction(() => {
			let insertedPending = 0;
			let insertedSkipped = 0;
			let updated = 0;
			let deleted = 0;

			for (const input of params.newPosts) {
				const p = input.post;
				if (p.type && p.type.trim().length > 0) continue;
				if (checkExists.get(agentId, p.id)) continue;

				const deleteAt = p.delete_at ?? 0;
				const wasLegacySeen = checkLegacySeen.get(agentId, channelId, p.id) !== null;
				if (wasLegacySeen) deleteLegacySeen.run(agentId, channelId, p.id);
				let status: InboxStatus;
				if (deleteAt > 0) {
					status = "deleted";
				} else if (wasLegacySeen || p.user_id === params.selfUserId) {
					status = "skipped";
				} else if (params.shouldWake(input)) {
					status = "pending";
				} else {
					status = "skipped";
				}

				const attachments = attachmentsFromPost(p);
				const res = insertInbox.run(
					agentId,
					p.id,
					p.channel_id || channelId,
					input.channelName,
					p.root_id ?? "",
					p.user_id,
					input.username,
					encodeIsBot(input.isBot),
					p.message ?? "",
					p.create_at,
					p.update_at || p.create_at,
					deleteAt,
					status,
					JSON.stringify(attachments),
				);
				if (res.changes > 0) {
					this.#indexAttachments(agentId, p.id, attachments);
					if (status === "pending") insertedPending++;
					else if (status === "skipped") insertedSkipped++;
					else if (status === "deleted") deleted++;
				}
			}

			for (const input of params.editedPosts) {
				if (input.post.type && input.post.type.trim().length > 0) continue;
				if (this.#updateEditedRow(agentId, input)) updated++;
			}

			for (const raw of params.deletedPosts) {
				const delAt = raw.delete_at && raw.delete_at > 0 ? raw.delete_at : this.#now();
				if (this.#deletePost(agentId, raw.id, delAt, raw)) deleted++;
			}

			const existing = this.getChannelCursor(agentId, channelId);
			if (params.gap !== null) {
				const gapJson = JSON.stringify(params.gap);
				if (existing) {
					// #23 item 3: Record the gap without advancing cursor as caught up.
					this.#db
						.query("UPDATE channel_cursors SET gap_json = ? WHERE agent_id = ? AND channel_id = ?")
						.run(gapJson, agentId, channelId);
				} else {
					this.#db
						.query(
							`INSERT INTO channel_cursors
							 (agent_id, channel_id, last_create_at, last_update_at, last_post_id, seeded_at, muted, wake_override, gap_json)
							 VALUES (?, ?, ?, ?, ?, ?, 0, NULL, ?)`,
						)
						.run(
							agentId,
							channelId,
							params.nextLastCreateAt,
							params.nextLastUpdateAt,
							params.nextLastPostId,
							this.#now(),
							gapJson,
						);
				}
			} else {
				const curCreate = existing?.lastCreateAt ?? 0;
				const curUpdate = existing?.lastUpdateAt ?? 0;
				const nextCreate = Math.max(curCreate, params.nextLastCreateAt);
				const nextUpdate = Math.max(curUpdate, params.nextLastUpdateAt);
				let nextPostId = existing?.lastPostId ?? null;
				if (params.nextLastPostId !== null) {
					if (
						!existing ||
						existing.lastPostId === null ||
						params.nextLastCreateAt >= curCreate ||
						params.nextLastPostId !== existing.lastPostId
					) {
						if (
							!existing ||
							existing.lastPostId === null ||
							isNewerCursorPosition(params.nextLastCreateAt, params.nextLastPostId, curCreate, existing.lastPostId) ||
							params.nextLastCreateAt === curCreate
						) {
							nextPostId = params.nextLastPostId;
						}
					}
				} else if (existing && params.nextLastPostId === null && params.nextLastCreateAt >= curCreate) {
					nextPostId = null;
				}

				this.#db
					.query(
						`INSERT INTO channel_cursors
						 (agent_id, channel_id, last_create_at, last_update_at, last_post_id, seeded_at, muted, wake_override, gap_json)
						 VALUES (?, ?, ?, ?, ?, ?, 0, NULL, NULL)
						 ON CONFLICT(agent_id, channel_id) DO UPDATE SET
						   last_create_at = excluded.last_create_at,
						   last_update_at = excluded.last_update_at,
						   last_post_id = excluded.last_post_id,
						   gap_json = NULL`,
					)
					.run(agentId, channelId, nextCreate, nextUpdate, nextPostId, existing?.seededAt ?? this.#now());
			}

			return { insertedPending, insertedSkipped, updated, deleted };
		});

		return tx();
	}

	/** M2: Live WS ingest. When `advanceCursor` is false (`catching_up`), stores row without moving `channel_cursors`. */
	ingestLivePost(
		agentId: string,
		input: EnrichedInboxInput,
		options: {
			selfUserId: string;
			wakeEligible: boolean;
			advanceCursor: boolean;
		},
	): { inserted: boolean; status: "pending" | "skipped" | "deleted" } {
		const p = input.post;
		const deleteAt = p.delete_at ?? 0;
		const status: "pending" | "skipped" | "deleted" =
			deleteAt > 0
				? "deleted"
				: p.user_id === options.selfUserId
					? "skipped"
					: options.wakeEligible
						? "pending"
						: "skipped";

		const tx = this.#db.transaction(() => {
			const updateAt = p.update_at || p.create_at;
			const attachments = attachmentsFromPost(p);
			const res = this.#db
				.query(
					`INSERT OR IGNORE INTO inbox
					 (agent_id, post_id, channel_id, channel_name, root_id, user_id, username, is_bot, message, create_at, update_at, delete_at, status, delivery_id, delivered_at, acked_at, attachments_json)
					 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?)`,
				)
				.run(
					agentId,
					p.id,
					p.channel_id,
					input.channelName,
					p.root_id ?? "",
					p.user_id,
					input.username,
					encodeIsBot(input.isBot),
					p.message ?? "",
					p.create_at,
					updateAt,
					deleteAt,
					status,
					JSON.stringify(attachments),
				);
			if (res.changes > 0) this.#indexAttachments(agentId, p.id, attachments);

			if (options.advanceCursor) {
				const existing = this.getChannelCursor(agentId, p.channel_id);
				const curCreate = existing?.lastCreateAt ?? 0;
				const curUpdate = existing?.lastUpdateAt ?? 0;
				const curPostId = existing?.lastPostId ?? null;
				const nextCreate = Math.max(curCreate, p.create_at);
				const nextUpdate = Math.max(curUpdate, updateAt);
				const nextPostId = isNewerCursorPosition(p.create_at, p.id, curCreate, curPostId) ? p.id : curPostId;

				this.#db
					.query(
						`INSERT INTO channel_cursors
						 (agent_id, channel_id, last_create_at, last_update_at, last_post_id, seeded_at, muted, wake_override, gap_json)
						 VALUES (?, ?, ?, ?, ?, ?, 0, NULL, NULL)
						 ON CONFLICT(agent_id, channel_id) DO UPDATE SET
						   last_create_at = excluded.last_create_at,
						   last_update_at = excluded.last_update_at,
						   last_post_id = excluded.last_post_id`,
					)
					.run(agentId, p.channel_id, nextCreate, nextUpdate, nextPostId, existing?.seededAt ?? this.#now());
			}

			return { inserted: res.changes > 0, status };
		});

		return tx();
	}

	applyPostEdit(agentId: string, input: EnrichedInboxInput): boolean {
		return this.#db.transaction(() => this.#updateEditedRow(agentId, input))();
	}

	applyPostDelete(agentId: string, postId: string, deleteAt: number, post?: MattermostPostRaw): boolean {
		const ts = deleteAt > 0 ? deleteAt : this.#now();
		return this.#db.transaction(() => this.#deletePost(agentId, postId, ts, post))();
	}

	isPostDeleted(agentId: string, postId: string): boolean {
		const row = this.#db
			.query("SELECT 1 FROM inbox WHERE agent_id = ? AND post_id = ? AND status = 'deleted'")
			.get(agentId, postId);
		return row !== null;
	}

	/** Marks oldest excess `pending` rows beyond `maxPendingPerAgent` as `skipped` (NEVER deletes!). */
	enforcePendingCap(agentId: string, maxPendingPerAgent: number): number {
		const cap = Math.max(1, maxPendingPerAgent);
		const tx = this.#db.transaction(() => {
			const countRow = this.#db
				.query("SELECT COUNT(*) AS cnt FROM inbox WHERE agent_id = ? AND status = 'pending'")
				.get(agentId) as { cnt: number };
			const excess = countRow.cnt - cap;
			if (excess <= 0) return 0;

			// #54/#55: Evict oldest muted-channel pending rows first so a busy muted channel cannot crowd out unmuted channels.
			const oldest = this.#db
				.query(
					`SELECT i.post_id FROM inbox i
					 LEFT JOIN channel_cursors c
					   ON c.agent_id = i.agent_id AND c.channel_id = i.channel_id
					 WHERE i.agent_id = ? AND i.status = 'pending'
					 ORDER BY
					   CASE WHEN COALESCE(c.muted, 0) = 1 OR c.wake_override = 'muted' THEN 1 ELSE 0 END DESC,
					   i.create_at ASC,
					   i.post_id ASC
					 LIMIT ?`,
				)
				.all(agentId, excess) as Array<{ post_id: string }>;

			const update = this.#db.query(
				"UPDATE inbox SET status = 'skipped', delivery_id = NULL WHERE agent_id = ? AND post_id = ? AND status = 'pending'",
			);
			let marked = 0;
			for (const row of oldest) {
				const r = update.run(agentId, row.post_id);
				marked += r.changes;
			}
			if (marked > 0) {
				this.#db
					.query(
						`INSERT INTO agent_meta (agent_id, overflow_truncated_count)
						 VALUES (?, ?)
						 ON CONFLICT(agent_id) DO UPDATE SET
						   overflow_truncated_count = agent_meta.overflow_truncated_count + excluded.overflow_truncated_count`,
					)
					.run(agentId, marked);
			}
			return marked;
		});
		return tx();
	}

	getOverflowTruncatedCount(agentId: string): number {
		const row = this.#db
			.query("SELECT overflow_truncated_count FROM agent_meta WHERE agent_id = ?")
			.get(agentId) as { overflow_truncated_count: number } | null;
		return row?.overflow_truncated_count ?? 0;
	}

	clearOverflowTruncatedCount(agentId: string): void {
		this.#db
			.query(
				`INSERT INTO agent_meta (agent_id, overflow_truncated_count)
				 VALUES (?, 0)
				 ON CONFLICT(agent_id) DO UPDATE SET overflow_truncated_count = 0`,
			)
			.run(agentId);
	}

	/**
	 * #25 snapshot delivery batch:
	 * - Strictly one `in_flight` delivery per agent (returns null if another delivery is already `in_flight`).
	 * - Hard byte cap `maxBatchBytes` wins over count caps (always guarantees >= 1 newest post verbatim).
	 * - For `backlog` / `sync`: preserves up to `backlogMentionCap` older direct @mentions verbatim in
	 *   `preservedMentions`, records up to `backlogSummaryMaxPosts` older postIds in `delivery_snapshots`
	 *   for byte-bounded `pullOverflowPage`, and snapshots ALL currently pending rows under one `deliveryId`
	 *   so any post arriving mid-summary remains `pending`.
	 */
	snapshotDeliveryBatch(agentId: string, options: SnapshotBatchOptions): DeliveryBatch | null {
		if (this.hasInFlight(agentId)) return null;

		const channelMap = new Map<string, ResolvedChannelConfig>();
		for (const ch of options.channels) channelMap.set(ch.id, ch);

		const includeMuted = options.includeMuted === true;
		const maxPostChars = options.defaults.maxPostChars;
		const maxBatchBytes = Math.max(1024, options.defaults.maxBatchBytes);

		const tx = this.#db.transaction((): DeliveryBatch | null => {
			const rawPendingRows = (
				includeMuted
					? this.#db
							.query(
								`SELECT i.* FROM inbox i
								 WHERE i.agent_id = ? AND i.status = 'pending'
								 ORDER BY i.create_at ASC, i.post_id ASC`,
							)
							.all(agentId)
					: this.#db
							.query(
								`SELECT i.* FROM inbox i
								 LEFT JOIN channel_cursors c
								   ON c.agent_id = i.agent_id AND c.channel_id = i.channel_id
								 WHERE i.agent_id = ? AND i.status = 'pending'
								   AND COALESCE(c.muted, 0) = 0
								   AND COALESCE(c.wake_override, '') != 'muted'
								 ORDER BY i.create_at ASC, i.post_id ASC`,
							)
							.all(agentId)
			) as InboxRow[];

			const pendingRows = includeMuted
				? rawPendingRows
				: rawPendingRows.filter(row => {
						const ch = channelMap.get(row.channel_id);
						return ch ? ch.wake !== "muted" : true;
					});

			if (pendingRows.length === 0) return null;

			const deliveryId = `dlv_${randomBytes(8).toString("hex")}`;
			const now = this.#now();
			const truncatedCount = this.getOverflowTruncatedCount(agentId);

			const convert = (row: InboxRow): DeliveryPost =>
				rowToDeliveryPost(
					row,
					maxPostChars,
					channelMap.get(row.channel_id)?.boardRootId,
					options.defaults.operatorUserIds,
				);

			const markInFlight = this.#db.query(
				`UPDATE inbox
				 SET status = 'in_flight', delivery_id = ?, delivered_at = ?
				 WHERE agent_id = ? AND post_id = ? AND status = 'pending'`,
			);

			// #53 #7 & #54 #2: Only deliver as an unsummarized `live` batch when eligible (unmuted) pending
			// rows fit within `backlogRecentLimit`. Larger post-outage / post-restart bursts promote to a
			// `backlog` snapshot with `preservedMentions` + `overflow` + `pull_overflow` for summarization.
			if (options.reason === "live" && pendingRows.length <= options.defaults.backlogRecentLimit) {
				const maxPosts = Math.max(1, options.maxPosts ?? options.defaults.maxBatchPosts);
				const takenRows: InboxRow[] = [];
				const takenPosts: DeliveryPost[] = [];
				let usedBytes = 0;

				for (const row of pendingRows) {
					if (takenPosts.length >= maxPosts) break;
					const dp = convert(row);
					const sz = estimatePostJsonBytes(dp);
					if (takenPosts.length > 0 && usedBytes + sz > maxBatchBytes) break;
					takenRows.push(row);
					takenPosts.push(dp);
					usedBytes += sz;
				}

				for (const row of takenRows) {
					markInFlight.run(deliveryId, now, agentId, row.post_id);
				}
				if (truncatedCount > 0) this.clearOverflowTruncatedCount(agentId);

				return {
					deliveryId,
					agentId,
					reason: "live",
					posts: takenPosts,
					truncatedCount,
					remainingCount: pendingRows.length - takenRows.length,
				};
			}

			// Backlog / sync (or large post-outage burst) snapshot: newest verbatim posts + preserved older direct mentions + lightweight overflow meta.
			const batchReason: "backlog" | "sync" = options.reason === "sync" ? "sync" : "backlog";
			const recentCap = Math.max(
				1,
				options.maxPosts !== undefined
					? Math.min(options.defaults.backlogRecentLimit, options.maxPosts)
					: options.defaults.backlogRecentLimit,
			);
			const mentionCap = Math.max(0, options.defaults.backlogMentionCap);
			const summaryCap = Math.max(0, options.defaults.backlogSummaryMaxPosts);

			// 1) Pick newest verbatim posts from tail, bounded by recentCap AND hard maxBatchBytes (always >=1 newest).
			const verbatimReversed: DeliveryPost[] = [];
			let verbatimCount = 0;
			let usedBytes = 0;
			for (let i = pendingRows.length - 1; i >= 0 && verbatimCount < recentCap; i--) {
				const dp = convert(pendingRows[i]!);
				const sz = estimatePostJsonBytes(dp);
				if (verbatimCount > 0 && usedBytes + sz > maxBatchBytes) break;
				verbatimReversed.push(dp);
				verbatimCount++;
				usedBytes += sz;
			}
			const verbatimPosts = verbatimReversed.reverse();
			const olderRows = pendingRows.slice(0, pendingRows.length - verbatimCount);

			// 2) Preserve up to `mentionCap` most-recent older direct @mentions verbatim (within remaining maxBatchBytes).
			const preservedMentionIds = new Set<string>();
			const preservedMentionsReversed: DeliveryPost[] = [];
			const unpreservedMentionIdsReversed: string[] = [];

			if (olderRows.length > 0 && options.agentUsername.trim()) {
				for (let i = olderRows.length - 1; i >= 0; i--) {
					const row = olderRows[i]!;
					if (!containsDirectMention(row.message, options.agentUsername)) continue;
					const dp = convert(row);
					const sz = estimatePostJsonBytes(dp);
					if (preservedMentionsReversed.length < mentionCap && usedBytes + sz <= maxBatchBytes) {
						preservedMentionIds.add(row.post_id);
						preservedMentionsReversed.push(dp);
						usedBytes += sz;
					} else {
						unpreservedMentionIdsReversed.push(row.post_id);
					}
				}
			}
			const preservedMentions = preservedMentionsReversed.reverse();
			const unpreservedMentionPostIds = unpreservedMentionIdsReversed.reverse();

			// 3) Remaining older rows form the overflow snapshot (chronological).
			const overflowRows = olderRows.filter(row => !preservedMentionIds.has(row.post_id));

			let overflowMeta: DeliveryOverflowMeta | undefined;
			if (overflowRows.length > 0) {
				const summarizableRows = summaryCap > 0 ? overflowRows.slice(-summaryCap) : [];
				const beyondCapCount = overflowRows.length - summarizableRows.length;
				const channelsSet = new Set<string>();
				for (const r of overflowRows) channelsSet.add(r.channel_name);
				const first = overflowRows[0]!;
				const last = overflowRows[overflowRows.length - 1]!;
				overflowMeta = {
					totalOlderCount: overflowRows.length,
					summarizableCount: summarizableRows.length,
					beyondCapCount,
					unpreservedMentionPostIds,
					channels: [...channelsSet],
					firstPostId: first.post_id,
					lastPostId: last.post_id,
					fromCreateAt: first.create_at,
					toCreateAt: last.create_at,
					postIds: overflowRows.map(r => r.post_id),
				};

				const boardRootIds: Record<string, string> = {};
				for (const [chId, chCfg] of channelMap.entries()) {
					if (chCfg.boardRootId) boardRootIds[chId] = chCfg.boardRootId;
				}
				this.#db
					.query(
						`INSERT INTO delivery_snapshots (agent_id, delivery_id, overflow_post_ids_json, created_at)
						 VALUES (?, ?, ?, ?)`,
					)
					.run(
						agentId,
						deliveryId,
						JSON.stringify({
							postIds: summarizableRows.map(r => r.post_id),
							maxPostChars,
							boardRootIds,
						}),
						now,
					);
			}

			// Mark ALL snapshotted rows in_flight under this deliveryId atomically.
			for (const row of pendingRows) {
				markInFlight.run(deliveryId, now, agentId, row.post_id);
			}
			if (truncatedCount > 0) this.clearOverflowTruncatedCount(agentId);

			return {
				deliveryId,
				agentId,
				reason: batchReason,
				posts: verbatimPosts,
				...(preservedMentions.length > 0 ? { preservedMentions } : {}),
				...(overflowMeta ? { overflow: overflowMeta } : {}),
				truncatedCount,
				remainingCount: 0,
			};
		});

		return tx();
	}

	pullOverflowPage(
		agentId: string,
		deliveryId: string,
		cursor = 0,
		maxPosts = 50,
		maxBytes = 49_152,
		operatorUserIds?: readonly string[],
	): PullOverflowOkData | null {
		const snap = this.#db
			.query("SELECT overflow_post_ids_json FROM delivery_snapshots WHERE agent_id = ? AND delivery_id = ?")
			.get(agentId, deliveryId) as { overflow_post_ids_json: string } | null;
		if (!snap) return null;

		let orderedIds: string[];
		let snapMaxPostChars = 4_096;
		let boardRootIds: Record<string, string> = {};
		try {
			const parsed = JSON.parse(snap.overflow_post_ids_json);
			if (Array.isArray(parsed)) {
				orderedIds = parsed.filter((x): x is string => typeof x === "string");
			} else if (isRecord(parsed) && Array.isArray(parsed.postIds)) {
				orderedIds = parsed.postIds.filter((x): x is string => typeof x === "string");
				if (typeof parsed.maxPostChars === "number" && parsed.maxPostChars > 0) {
					snapMaxPostChars = parsed.maxPostChars;
				}
				if (isRecord(parsed.boardRootIds)) {
					for (const [k, v] of Object.entries(parsed.boardRootIds)) {
						if (typeof v === "string") boardRootIds[k] = v;
					}
				}
			} else {
				return null;
			}
		} catch {
			return null;
		}

		const totalEligible = orderedIds.length;
		const start = Math.max(0, Math.floor(cursor));
		if (start >= totalEligible) {
			return { deliveryId, posts: [], nextCursor: null, totalEligible };
		}

		const limitPosts = Math.max(1, Math.floor(maxPosts));
		const limitBytes = Math.max(1024, Math.floor(maxBytes));
		const selectPost = this.#db.query("SELECT * FROM inbox WHERE agent_id = ? AND post_id = ?");

		const posts: DeliveryPost[] = [];
		let usedBytes = 0;
		let idx = start;
		while (idx < totalEligible && posts.length < limitPosts) {
			const pid = orderedIds[idx]!;
			const row = selectPost.get(agentId, pid) as InboxRow | null;
			if (!row) {
				idx++;
				continue;
			}
			const dp = rowToDeliveryPost(row, snapMaxPostChars, boardRootIds[row.channel_id], operatorUserIds);
			const sz = estimatePostJsonBytes(dp);
			if (posts.length > 0 && usedBytes + sz > limitBytes) break;
			posts.push(dp);
			usedBytes += sz;
			idx++;
		}

		const nextCursor = idx < totalEligible ? idx : null;
		return { deliveryId, posts, nextCursor, totalEligible };
	}

	/** C4: Reconcile `hello` persisted and held deliveries BEFORE daemon pushes anything new. */
	reconcileOnHello(
		agentId: string,
		heldDeliveries: readonly ReconcileDeliveryRef[],
		persistedDeliveries: readonly ReconcileDeliveryRef[],
	): { acked: number; reAdopted: number } {
		const now = this.#now();
		const tx = this.#db.transaction(() => {
			let acked = 0;
			let reAdopted = 0;
			const persistedDeliveryIds = new Set<string>();
			const persistedPostIds = new Set<string>();

			const ackByDelivery = this.#db.query(
				`UPDATE inbox
				 SET status = 'acked', acked_at = ?
				 WHERE agent_id = ? AND delivery_id = ? AND status IN ('pending', 'in_flight')`,
			);
			const ackByPost = this.#db.query(
				`UPDATE inbox
				 SET status = 'acked', acked_at = ?, delivery_id = ?
				 WHERE agent_id = ? AND post_id = ? AND status IN ('pending', 'in_flight')`,
			);
			const deleteSnap = this.#db.query(
				"DELETE FROM delivery_snapshots WHERE agent_id = ? AND delivery_id = ?",
			);

			for (const ref of persistedDeliveries) {
				if (!ref.deliveryId) continue;
				persistedDeliveryIds.add(ref.deliveryId);
				acked += ackByDelivery.run(now, agentId, ref.deliveryId).changes;
				for (const postId of ref.postIds) {
					persistedPostIds.add(postId);
					acked += ackByPost.run(now, ref.deliveryId, agentId, postId).changes;
				}
				deleteSnap.run(agentId, ref.deliveryId);
			}

			const adoptByPost = this.#db.query(
				`UPDATE inbox
				 SET status = 'in_flight', delivery_id = ?, delivered_at = COALESCE(delivered_at, ?)
				 WHERE agent_id = ? AND post_id = ? AND status IN ('pending', 'in_flight')`,
			);
			const adoptByDelivery = this.#db.query(
				`UPDATE inbox
				 SET status = 'in_flight', delivered_at = COALESCE(delivered_at, ?)
				 WHERE agent_id = ? AND delivery_id = ? AND status = 'pending'`,
			);

			for (const ref of heldDeliveries) {
				if (!ref.deliveryId || persistedDeliveryIds.has(ref.deliveryId)) continue;
				reAdopted += adoptByDelivery.run(now, agentId, ref.deliveryId).changes;
				for (const postId of ref.postIds) {
					if (persistedPostIds.has(postId)) continue;
					reAdopted += adoptByPost.run(ref.deliveryId, now, agentId, postId).changes;
				}
			}

			return { acked, reAdopted };
		});
		return tx();
	}

	ackDelivery(agentId: string, deliveryId: string): number {
		const now = this.#now();
		const tx = this.#db.transaction(() => {
			const res = this.#db
				.query(
					`UPDATE inbox
					 SET status = 'acked', acked_at = ?
					 WHERE agent_id = ? AND delivery_id = ? AND status = 'in_flight'`,
				)
				.run(now, agentId, deliveryId);
			this.#db
				.query("DELETE FROM delivery_snapshots WHERE agent_id = ? AND delivery_id = ?")
				.run(agentId, deliveryId);
			return res.changes;
		});
		return tx();
	}

	nackDelivery(agentId: string, deliveryId: string): number {
		const tx = this.#db.transaction(() => {
			const res = this.#db
				.query(
					`UPDATE inbox
					 SET status = 'pending', delivery_id = NULL, delivered_at = NULL
					 WHERE agent_id = ? AND delivery_id = ? AND status = 'in_flight'`,
				)
				.run(agentId, deliveryId);
			this.#db
				.query("DELETE FROM delivery_snapshots WHERE agent_id = ? AND delivery_id = ?")
				.run(agentId, deliveryId);
			return res.changes;
		});
		return tx();
	}

	countInFlightForDelivery(agentId: string, deliveryId: string): number {
		const row = this.#db
			.query("SELECT COUNT(*) AS cnt FROM inbox WHERE agent_id = ? AND delivery_id = ? AND status = 'in_flight'")
			.get(agentId, deliveryId) as { cnt: number };
		return row.cnt;
	}

	revertAgentInFlight(agentId: string): number {
		const tx = this.#db.transaction(() => {
			const res = this.#db
				.query(
					`UPDATE inbox
					 SET status = 'pending', delivery_id = NULL, delivered_at = NULL
					 WHERE agent_id = ? AND status = 'in_flight'`,
				)
				.run(agentId);
			this.#db.query("DELETE FROM delivery_snapshots WHERE agent_id = ?").run(agentId);
			return res.changes;
		});
		return tx();
	}

	hasInFlight(agentId: string): boolean {
		const row = this.#db
			.query("SELECT 1 FROM inbox WHERE agent_id = ? AND status = 'in_flight' LIMIT 1")
			.get(agentId);
		return row !== null;
	}

	getCounts(agentId: string, channelId?: string): { pending: number; inFlight: number } {
		const rows = (
			channelId
				? this.#db
						.query(
							`SELECT status, COUNT(*) AS cnt FROM inbox
							 WHERE agent_id = ? AND channel_id = ? AND status IN ('pending', 'in_flight')
							 GROUP BY status`,
						)
						.all(agentId, channelId)
				: this.#db
						.query(
							`SELECT status, COUNT(*) AS cnt FROM inbox
							 WHERE agent_id = ? AND status IN ('pending', 'in_flight')
							 GROUP BY status`,
						)
						.all(agentId)
		) as Array<{ status: string; cnt: number }>;

		let pending = 0;
		let inFlight = 0;
		for (const r of rows) {
			if (r.status === "pending") pending = r.cnt;
			else if (r.status === "in_flight") inFlight = r.cnt;
		}
		return { pending, inFlight };
	}

	getDeliverablePendingCount(agentId: string, channels?: readonly ResolvedChannelConfig[]): number {
		const rows = this.#db
			.query(
				`SELECT i.channel_id, COUNT(*) AS cnt FROM inbox i
				 LEFT JOIN channel_cursors c
				   ON c.agent_id = i.agent_id AND c.channel_id = i.channel_id
				 WHERE i.agent_id = ? AND i.status = 'pending'
				   AND COALESCE(c.muted, 0) = 0
				   AND COALESCE(c.wake_override, '') != 'muted'
				 GROUP BY i.channel_id`,
			)
			.all(agentId) as Array<{ channel_id: string; cnt: number }>;

		if (!channels || channels.length === 0) {
			let total = 0;
			for (const r of rows) total += r.cnt;
			return total;
		}
		const mutedIds = new Set<string>();
		for (const ch of channels) {
			if (ch.wake === "muted") mutedIds.add(ch.id);
		}
		let total = 0;
		for (const r of rows) {
			if (!mutedIds.has(r.channel_id)) total += r.cnt;
		}
		return total;
	}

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
	): DeliveryPost[] {
		const limit = Math.max(1, Math.min(500, Math.floor(options?.limit ?? 30)));
		const clauses: string[] = ["agent_id = ?", "channel_id = ?", "status != 'deleted'"];
		const args: Array<string | number> = [agentId, channelId];

		if (options?.unreadOnly) {
			clauses.push("status IN ('pending', 'in_flight')");
		}
		if (options?.rootId) {
			clauses.push("(root_id = ? OR post_id = ?)");
			args.push(options.rootId, options.rootId);
		}
		if (options?.before) {
			const anchor = this.#db
				.query("SELECT create_at, post_id FROM inbox WHERE agent_id = ? AND post_id = ?")
				.get(agentId, options.before) as { create_at: number; post_id: string } | null;
			if (anchor) {
				clauses.push("(create_at < ? OR (create_at = ? AND post_id < ?))");
				args.push(anchor.create_at, anchor.create_at, anchor.post_id);
			}
		}
		if (options?.after) {
			const anchor = this.#db
				.query("SELECT create_at, post_id FROM inbox WHERE agent_id = ? AND post_id = ?")
				.get(agentId, options.after) as { create_at: number; post_id: string } | null;
			if (anchor) {
				clauses.push("(create_at > ? OR (create_at = ? AND post_id > ?))");
				args.push(anchor.create_at, anchor.create_at, anchor.post_id);
			}
		}

		const forward = Boolean(options?.after && !options?.before);
		const sql = forward
			? `SELECT * FROM inbox WHERE ${clauses.join(" AND ")} ORDER BY create_at ASC, post_id ASC LIMIT ?`
			: `SELECT * FROM inbox WHERE ${clauses.join(" AND ")} ORDER BY create_at DESC, post_id DESC LIMIT ?`;
		args.push(limit);

		const rows = this.#db.query(sql).all(...args) as InboxRow[];
		if (!forward) rows.reverse();
		return rows.map(row => rowToDeliveryPost(row, 0, options?.boardRootId, options?.operatorUserIds));
	}

	getPostById(agentId: string, postId: string): { postId: string; channelId: string; rootId: string } | null {
		const row = this.#db
			.query("SELECT post_id, channel_id, root_id FROM inbox WHERE agent_id = ? AND post_id = ?")
			.get(agentId, postId) as { post_id: string; channel_id: string; root_id: string } | null;
		if (!row) return null;
		return { postId: row.post_id, channelId: row.channel_id, rootId: row.root_id };
	}

	/** Locates a file through the mailbox post carrying it. */
	getAttachmentMeta(agentId: string, fileId: string): StoredAttachment | null {
		const row = this.#db
			.query(
				`SELECT i.post_id, i.channel_id, i.status, i.attachments_json FROM inbox_attachments a
				 JOIN inbox i ON i.agent_id = a.agent_id AND i.post_id = a.post_id
				 WHERE a.agent_id = ? AND a.file_id = ?`,
			)
			.get(agentId, fileId) as {
			post_id: string;
			channel_id: string;
			status: InboxStatus;
			attachments_json: string;
		} | null;
		if (!row) return null;
		const meta = (JSON.parse(row.attachments_json) as AttachmentMeta[]).find(att => att.fileId === fileId);
		if (!meta) return null;
		return { ...meta, postId: row.post_id, channelId: row.channel_id, deleted: row.status === "deleted" };
	}

	setChannelPolicy(
		agentId: string,
		channelId: string,
		patch: { muted?: boolean; wakeOverride?: WakePolicy | null },
	): void {
		const existing = this.getChannelCursor(agentId, channelId);
		const muted = patch.muted !== undefined ? (patch.muted ? 1 : 0) : existing?.muted ? 1 : 0;
		const wakeOverride =
			patch.wakeOverride !== undefined ? patch.wakeOverride : (existing?.wakeOverride ?? null);

		this.#db
			.query(
				`INSERT INTO channel_cursors
				 (agent_id, channel_id, last_create_at, last_update_at, last_post_id, seeded_at, muted, wake_override, gap_json)
				 VALUES (?, ?, 0, 0, NULL, NULL, ?, ?, NULL)
				 ON CONFLICT(agent_id, channel_id) DO UPDATE SET
				   muted = excluded.muted,
				   wake_override = excluded.wake_override`,
			)
			.run(agentId, channelId, muted, wakeOverride);
	}

	getUserCached(
		serverKey: string,
		userId: string,
		maxAgeMs: number = DEFAULT_USER_CACHE_TTL_MS,
	): MattermostUserInfo | null {
		const row = this.#db
			.query("SELECT user_id, username, is_bot, fetched_at FROM users_cache WHERE server_key = ? AND user_id = ?")
			.get(serverKey, userId) as { user_id: string; username: string; is_bot: number; fetched_at: number } | null;
		if (!row) return null;
		if (this.#now() - row.fetched_at > maxAgeMs) return null;
		return { id: row.user_id, username: row.username, isBot: decodeIsBot(row.is_bot) };
	}

	upsertUserCache(serverKey: string, user: MattermostUserInfo, now: number = this.#now()): void {
		// #62 #8: Never cache failed/unknown lookups so transient lookup errors self-heal.
		if (user.isBot === null) return;
		this.#db
			.query(
				`INSERT INTO users_cache (server_key, user_id, username, is_bot, fetched_at)
				 VALUES (?, ?, ?, ?, ?)
				 ON CONFLICT(server_key, user_id) DO UPDATE SET
				   username = excluded.username,
				   is_bot = excluded.is_bot,
				   fetched_at = excluded.fetched_at`,
			)
			.run(serverKey, user.id, user.username, encodeIsBot(user.isBot), now);
	}

	recordOutboundPost(
		agentId: string,
		channelId: string,
		rootId: string,
		postId: string,
		isAutonomous: boolean,
		now: number = this.#now(),
	): void {
		this.#db
			.query(
				`INSERT INTO outbound_log (agent_id, channel_id, root_id, post_id, is_autonomous, created_at)
				 VALUES (?, ?, ?, ?, ?, ?)`,
			)
			.run(agentId, channelId, rootId, postId, isAutonomous ? 1 : 0, now);
	}

	/** Prunes ONLY terminal (`acked`/`skipped`/`deleted`) rows past retention age or max count; never touches `pending`/`in_flight`. */
	pruneRetention(
		agentId: string,
		retentionDays: number,
		maxRetainedRows: number,
		now: number = this.#now(),
	): number {
		const cutoffMs = now - Math.max(1, retentionDays) * 86_400_000;
		const cap = Math.max(1, maxRetainedRows);

		const tx = this.#db.transaction(() => {
			let deleted = 0;

			const aged = this.#db
				.query(
					`DELETE FROM inbox
					 WHERE agent_id = ?
					   AND status IN ('acked', 'skipped', 'deleted')
					   AND COALESCE(acked_at, update_at, create_at) < ?`,
				)
				.run(agentId, cutoffMs);
			deleted += aged.changes;

			const countRow = this.#db
				.query(
					`SELECT COUNT(*) AS cnt FROM inbox
					 WHERE agent_id = ? AND status IN ('acked', 'skipped', 'deleted')`,
				)
				.get(agentId) as { cnt: number };
			const excess = countRow.cnt - cap;
			if (excess > 0) {
				const stale = this.#db
					.query(
						`SELECT post_id FROM inbox
						 WHERE agent_id = ? AND status IN ('acked', 'skipped', 'deleted')
						 ORDER BY create_at ASC, post_id ASC
						 LIMIT ?`,
					)
					.all(agentId, excess) as Array<{ post_id: string }>;
				const delOne = this.#db.query(
					"DELETE FROM inbox WHERE agent_id = ? AND post_id = ? AND status IN ('acked', 'skipped', 'deleted')",
				);
				for (const row of stale) {
					deleted += delOne.run(agentId, row.post_id).changes;
				}
			}

			if (deleted > 0) {
				this.#db
					.query(
						`DELETE FROM inbox_attachments
						 WHERE agent_id = ?
						   AND post_id NOT IN (SELECT post_id FROM inbox WHERE agent_id = ?)`,
					)
					.run(agentId, agentId);
			}

			this.#db
				.query("DELETE FROM outbound_log WHERE agent_id = ? AND created_at < ?")
				.run(agentId, cutoffMs);

			return deleted;
		});

		return tx();
	}

	/** Helper returning known post IDs for a channel (used to seed C1 backfill `knownPostIds`). */
	getKnownPostIds(agentId: string, channelId: string, limit = 5_000): Set<string> {
		const rows = this.#db
			.query(
				`SELECT post_id FROM inbox
				 WHERE agent_id = ? AND channel_id = ?
				 ORDER BY create_at DESC, post_id DESC
				 LIMIT ?`,
			)
			.all(agentId, channelId, limit) as Array<{ post_id: string }>;
		return new Set(rows.map(r => r.post_id));
	}
}
