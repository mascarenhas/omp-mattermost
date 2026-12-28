import { Database } from "bun:sqlite";
import { afterEach, describe, expect, test } from "bun:test";
import { chmodSync, lstatSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { MAX_IPC_LINE_BYTES } from "../../src/env.ts";
import {
	DEFAULT_DAEMON_DEFAULTS,
	type MattermostPostRaw,
	type ResolvedChannelConfig,
} from "../../src/protocol.ts";
import type { EnrichedInboxInput } from "../../src/daemon/contracts.ts";
import { MailboxStore, containsDirectMention } from "../../src/daemon/store.ts";

const tempDirs: string[] = [];

function makeTempDir(prefix = "omp-mm-store-"): string {
	const dir = mkdtempSync(join(tmpdir(), prefix));
	tempDirs.push(dir);
	return dir;
}

function makeInput(
	id: string,
	createAt: number,
	overrides: Partial<MattermostPostRaw> & {
		channelName?: string;
		username?: string;
		isBot?: boolean;
		boardRootId?: string;
	} = {},
): EnrichedInboxInput {
	return {
		post: {
			id,
			create_at: createAt,
			update_at: overrides.update_at ?? createAt,
			delete_at: overrides.delete_at ?? 0,
			user_id: overrides.user_id ?? "u-peer",
			channel_id: overrides.channel_id ?? "ch-1",
			root_id: overrides.root_id ?? "",
			message: overrides.message ?? `post ${id}`,
			type: overrides.type ?? "",
			...(overrides.file_ids ? { file_ids: overrides.file_ids } : {}),
			...(overrides.metadata ? { metadata: overrides.metadata } : {}),
		},
		channelName: overrides.channelName ?? "mural",
		username: overrides.username ?? "codex",
		isBot: overrides.isBot ?? true,
		boardRootId: overrides.boardRootId,
	};
}

const CH_MURAL: ResolvedChannelConfig = {
	name: "mural",
	id: "ch-1",
	wake: "all",
	wakeOnChannelMentions: true,
	boardRootId: "root-shared",
};

afterEach(() => {
	while (tempDirs.length > 0) {
		const dir = tempDirs.pop()!;
		rmSync(dir, { recursive: true, force: true });
	}
});

const LIVE = { selfUserId: "u-vega", wakeEligible: true, advanceCursor: true };

function withFile(fileId: string, name = `${fileId}.png`): Pick<MattermostPostRaw, "file_ids" | "metadata"> {
	return {
		file_ids: [fileId],
		metadata: { files: [{ id: fileId, name, size: 42, mime_type: "image/png", width: 8, height: 6 }] },
	};
}

describe("MailboxStore attachments", () => {
	test("migrates a v0.1.0 mailbox in place, keeping its rows, and reopens idempotently", () => {
		const dbPath = join(makeTempDir(), "mailbox.db");
		const old = new Database(dbPath, { create: true });
		old.exec(`
			CREATE TABLE inbox (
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
				PRIMARY KEY (agent_id, post_id)
			);
			INSERT INTO inbox (agent_id, post_id, channel_id, channel_name, user_id, username, message, create_at, update_at, status)
			VALUES ('vega', 'p-old', 'ch-1', 'mural', 'u-peer', 'codex', 'before upgrade', 1000, 1000, 'pending');
		`);
		old.close();

		new MailboxStore(dbPath).close();
		const store = new MailboxStore(dbPath);
		try {
			const [migrated] = store.readPosts("vega", "ch-1");
			expect(migrated!.message).toBe("before upgrade");
			expect(migrated!.attachments).toBeUndefined();
			expect(store.getCounts("vega")).toEqual({ pending: 1, inFlight: 0 });

			// A later sync of the same post fills in the attachment v0.1.0 never recorded.
			expect(store.applyPostEdit("vega", makeInput("p-old", 1_000, { message: "before upgrade", ...withFile("f-old") }))).toBe(true);
			expect(store.getAttachmentMeta("vega", "f-old")?.postId).toBe("p-old");
		} finally {
			store.close();
		}
	});

	test("persists attachments from seed, backfill, and live ingest into reads and delivery batches", () => {
		const store = new MailboxStore(":memory:");
		try {
			store.seedChannelCursor("vega", "ch-1", [makeInput("p-seed", 1_000, withFile("f-seed"))]);
			store.commitBackfillTransaction("vega", "ch-1", {
				newPosts: [makeInput("p-back", 2_000, withFile("f-back"))],
				editedPosts: [],
				deletedPosts: [],
				selfUserId: "u-vega",
				channelConfig: CH_MURAL,
				agentUsername: "vega",
				shouldWake: () => true,
				nextLastPostId: "p-back",
				nextLastCreateAt: 2_000,
				nextLastUpdateAt: 2_000,
				gap: null,
			});
			store.ingestLivePost("vega", makeInput("p-live", 3_000, withFile("f-live")), LIVE);
			store.ingestLivePost("vega", makeInput("p-plain", 4_000), LIVE);

			const read = store.readPosts("vega", "ch-1");
			expect(read.map(p => p.attachments?.map(a => a.fileId))).toEqual([["f-seed"], ["f-back"], ["f-live"], undefined]);
			expect(read[2]!.attachments).toEqual([
				{ fileId: "f-live", name: "f-live.png", mimeType: "image/png", size: 42, width: 8, height: 6 },
			]);

			const batch = store.snapshotDeliveryBatch("vega", {
				reason: "live",
				defaults: DEFAULT_DAEMON_DEFAULTS,
				agentUsername: "vega",
				channels: [CH_MURAL],
			});
			expect(batch!.posts.map(p => p.attachments?.[0]?.fileId)).toEqual(["f-back", "f-live", undefined]);

			expect(store.getAttachmentMeta("vega", "f-live")).toMatchObject({ postId: "p-live", channelId: "ch-1", size: 42 });
			expect(store.getAttachmentMeta("other-agent", "f-live")).toBeNull();
		} finally {
			store.close();
		}
	});

	test("edits replace attachments, keep known details for bare ids, and clear them only when told to", () => {
		const store = new MailboxStore(":memory:");
		try {
			store.ingestLivePost("vega", makeInput("p1", 1_000, withFile("f1", "plot.png")), LIVE);
			const current = () => store.readPosts("vega", "ch-1")[0]!.attachments?.map(a => a.name);

			store.applyPostEdit("vega", makeInput("p1", 1_000, { update_at: 2_000, message: "text-only payload" }));
			expect(current()).toEqual(["plot.png"]);

			store.applyPostEdit("vega", makeInput("p1", 1_000, { update_at: 3_000, file_ids: ["f1", "f2"] }));
			expect(current()).toEqual(["plot.png", "attachment"]);

			store.applyPostEdit("vega", makeInput("p1", 1_000, { update_at: 4_000, file_ids: ["f2"] }));
			expect(store.getAttachmentMeta("vega", "f1")).toBeNull();
			expect(store.getAttachmentMeta("vega", "f2")?.postId).toBe("p1");

			store.applyPostEdit("vega", makeInput("p1", 1_000, { update_at: 5_000, file_ids: [] }));
			expect(current()).toBeUndefined();
		} finally {
			store.close();
		}
	});

	test("a late older edit never rolls back a newer one, while an equal-timestamp sync may add details", () => {
		const store = new MailboxStore(":memory:");
		try {
			store.ingestLivePost("vega", makeInput("p1", 1_000, { message: "same", file_ids: ["f1"] }), LIVE);
			const edit = (updateAt: number, extra: Partial<MattermostPostRaw>) =>
				store.applyPostEdit("vega", makeInput("p1", 1_000, { message: "same", update_at: updateAt, ...extra }));

			expect(edit(3_000, { file_ids: ["f3"] })).toBe(true);
			expect(edit(2_000, { file_ids: ["f2"], message: "stale" })).toBe(false);
			expect(store.readPosts("vega", "ch-1")[0]).toMatchObject({
				message: "same",
				updateAt: 3_000,
				attachments: [{ fileId: "f3", name: "attachment" }],
			});
			expect(store.getAttachmentMeta("vega", "f3")).not.toBeNull();
			expect(store.getAttachmentMeta("vega", "f2")).toBeNull();

			expect(edit(3_000, withFile("f3", "plot.png"))).toBe(true);
			expect(store.getAttachmentMeta("vega", "f3")?.name).toBe("plot.png");
			expect(edit(3_000, withFile("f3", "plot.png"))).toBe(false);
		} finally {
			store.close();
		}
	});

	test("a delete seen before its post blocks later live, seed, and backfill inserts without storing content", () => {
		const store = new MailboxStore(":memory:");
		try {
			const ids = ["p-live", "p-seed", "p-back"];
			const inputs = ids.map((id, i) => makeInput(id, 1_000 + i, { message: "secret", ...withFile(`f-${id}`) }));
			for (const { post } of inputs) {
				expect(store.applyPostDelete("vega", post.id, 2_000, post)).toBe(false);
				expect(store.isPostDeleted("vega", post.id)).toBe(true);
			}
			expect(store.isPostDeleted("vega", "p-unknown")).toBe(false);

			expect(store.ingestLivePost("vega", inputs[0]!, LIVE).inserted).toBe(false);
			store.seedChannelCursor("vega", "ch-1", [inputs[1]!]);
			store.commitBackfillTransaction("vega", "ch-1", {
				newPosts: [inputs[2]!],
				editedPosts: [],
				deletedPosts: [],
				selfUserId: "u-vega",
				channelConfig: CH_MURAL,
				agentUsername: "vega",
				shouldWake: () => true,
				nextLastPostId: "p-back",
				nextLastCreateAt: 1_002,
				nextLastUpdateAt: 1_002,
				gap: null,
			});
			expect(store.readPosts("vega", "ch-1")).toEqual([]);
			expect(store.getCounts("vega")).toEqual({ pending: 0, inFlight: 0 });
			for (const id of ids) expect(store.getAttachmentMeta("vega", `f-${id}`)).toBeNull();
		} finally {
			store.close();
		}
	});

	test("files of deleted posts are flagged, and pruned posts take their files with them", () => {
		const store = new MailboxStore(":memory:");
		try {
			store.seedChannelCursor("vega", "ch-1", [
				makeInput("p-old", 1_000, withFile("f-old")),
				makeInput("p-new", 2_000, withFile("f-new")),
			]);
			store.ingestLivePost("vega", makeInput("p-gone", 3_000, withFile("f-gone")), LIVE);
			store.applyPostDelete("vega", "p-gone", 3_500);
			expect(store.getAttachmentMeta("vega", "f-gone")?.deleted).toBe(true);

			store.pruneRetention("vega", 36_500, 2);
			expect(store.getAttachmentMeta("vega", "f-old")).toBeNull();
			expect(store.getAttachmentMeta("vega", "f-new")).toMatchObject({ postId: "p-new", deleted: false });
		} finally {
			store.close();
		}
	});
});

describe("MailboxStore permissions, seeding, legacy cursor, & M2 backfill", () => {
	test("creates 0700 state dir and 0600 WAL SQLite file", () => {
		const root = makeTempDir();
		const stateDir = join(root, "state");
		const dbPath = join(stateDir, "mailbox.db");
		const store = new MailboxStore(dbPath);
		try {
			expect(lstatSync(stateDir).mode & 0o777).toBe(0o700);
			expect(lstatSync(dbPath).mode & 0o777).toBe(0o600);
		} finally {
			store.close();
		}
	});

	test("seedChannelCursor stores posts as skipped (zero-flood, 0 pending) while keeping them readable", () => {
		const store = new MailboxStore(":memory:", { now: () => 50_000 });
		try {
			const cursor = store.seedChannelCursor("vega", "ch-1", [
				makeInput("p1", 10_000, { message: "old 1" }),
				makeInput("p2", 20_000, { message: "old 2", root_id: "root-shared" }),
			]);
			expect(cursor.lastCreateAt).toBe(20_000);
			expect(cursor.lastPostId).toBe("p2");
			expect(store.getCounts("vega")).toEqual({ pending: 0, inFlight: 0 });

			const read = store.readPosts("vega", "ch-1", { boardRootId: "root-shared" });
			expect(read.map(p => p.postId)).toEqual(["p1", "p2"]);
			expect(read[1]!.threadTag).toBe("shared");
		} finally {
			store.close();
		}
	});

	test("importLegacyCursorFile imports legacy-cursor.json once and is a no-op thereafter", () => {
		const dir = makeTempDir();
		const cursorFile = join(dir, "legacy-cursor.json");
		writeFileSync(
			cursorFile,
			JSON.stringify({ last_create_at: 1_700_000_005_000, seen: ["p-old-1", "p-old-2"] }),
			{ mode: 0o600 },
		);
		chmodSync(cursorFile, 0o600);

		const store = new MailboxStore(":memory:");
		try {
			const imported = store.importLegacyCursorFile("vega", "ch-1", cursorFile);
			expect(imported).toEqual({
				lastCreateAt: 1_700_000_005_000,
				seenIds: ["p-old-1", "p-old-2"],
			});
			expect(store.getChannelCursor("vega", "ch-1")?.lastPostId).toBe("p-old-2");
			// Second call returns null because cursor already exists.
			expect(store.importLegacyCursorFile("vega", "ch-1", cursorFile)).toBeNull();

			// Backfill returning a previously-seen post within the 5s overlap window stores it as skipped (never re-wakes!)
			const committed = store.commitBackfillTransaction("vega", "ch-1", {
				newPosts: [
					makeInput("p-old-1", 1_700_000_004_000, { message: "already seen in legacy watcher" }),
					makeInput("p-new-1", 1_700_000_006_000, { message: "brand new post" }),
				],
				editedPosts: [],
				deletedPosts: [],
				selfUserId: "u-vega",
				channelConfig: CH_MURAL,
				agentUsername: "vega",
				shouldWake: () => true,
				nextLastPostId: "p-new-1",
				nextLastCreateAt: 1_700_000_006_000,
				nextLastUpdateAt: 1_700_000_006_000,
				gap: null,
			});
			expect(committed.insertedSkipped).toBe(1);
			expect(committed.insertedPending).toBe(1);
			expect(store.getCounts("vega")).toEqual({ pending: 1, inFlight: 0 });
			expect(store.readPosts("vega", "ch-1").map(p => p.postId)).toEqual(["p-old-1", "p-new-1"]);
		} finally {
			store.close();
		}
	});

	test("M2: live post arriving during catching_up does NOT advance cursor; backfill commits outage gap atomically and deduplicates", () => {
		const store = new MailboxStore(":memory:", { now: () => 50_000 });
		try {
			// Initial seeded cursor at t=1000, p01
			store.seedChannelCursor("vega", "ch-1", [makeInput("p01", 1_000)]);

			// Channel enters catching_up. Live WS post p05 arrives at t=5000 BEFORE backfill finishes!
			const liveRes = store.ingestLivePost("vega", makeInput("p05", 5_000, { message: "live mid-backfill" }), {
				selfUserId: "u-vega",
				wakeEligible: true,
				advanceCursor: false,
			});
			expect(liveRes).toEqual({ inserted: true, status: "pending" });
			// Cursor MUST NOT have moved to 5000!
			expect(store.getChannelCursor("vega", "ch-1")?.lastCreateAt).toBe(1_000);
			expect(store.getChannelCursor("vega", "ch-1")?.lastPostId).toBe("p01");

			// Backfill commits outage posts p02 (self, skipped), p03 (peer, pending), p04 (peer, pending), p05 (dup!)
			const commit = store.commitBackfillTransaction("vega", "ch-1", {
				newPosts: [
					makeInput("p02", 2_000, { user_id: "u-vega" }),
					makeInput("p03", 3_000),
					makeInput("p04", 4_000),
					makeInput("p05", 5_000),
				],
				editedPosts: [makeInput("p01", 1_000, { update_at: 4_500, message: "p01 edited" })],
				deletedPosts: [],
				selfUserId: "u-vega",
				channelConfig: CH_MURAL,
				agentUsername: "vega",
				shouldWake: () => true,
				nextLastPostId: "p05",
				nextLastCreateAt: 5_000,
				nextLastUpdateAt: 5_000,
				gap: null,
			});

			// p05 was already inserted by live WS, so only p03 and p04 are newly pending; p02 is self->skipped!
			expect(commit.insertedPending).toBe(2);
			expect(commit.insertedSkipped).toBe(1);
			expect(commit.updated).toBe(1);
			expect(store.getCounts("vega")).toEqual({ pending: 3, inFlight: 0 });
			expect(store.getChannelCursor("vega", "ch-1")?.lastCreateAt).toBe(5_000);
			expect(store.getChannelCursor("vega", "ch-1")?.lastPostId).toBe("p05");

			// Once caught_up, live post advances cursor atomically.
			store.ingestLivePost("vega", makeInput("p06", 6_000), {
				selfUserId: "u-vega",
				wakeEligible: true,
				advanceCursor: true,
			});
			expect(store.getChannelCursor("vega", "ch-1")?.lastCreateAt).toBe(6_000);
			expect(store.getChannelCursor("vega", "ch-1")?.lastPostId).toBe("p06");
		} finally {
			store.close();
		}
	});

	test("edits/deletes update stored rows without re-waking acked/in_flight rows; pending cap marks excess skipped without deleting", () => {
		const store = new MailboxStore(":memory:", { now: () => 10_000 });
		try {
			for (let i = 1; i <= 5; i++) {
				store.ingestLivePost("vega", makeInput(`p${i}`, i * 1000, { message: `orig ${i}` }), {
					selfUserId: "u-vega",
					wakeEligible: true,
					advanceCursor: true,
				});
			}

			// Cap pending at 3 -> p1 & p2 marked skipped (NOT deleted!)
			expect(store.enforcePendingCap("vega", 3)).toBe(2);
			expect(store.getCounts("vega")).toEqual({ pending: 3, inFlight: 0 });
			expect(store.getOverflowTruncatedCount("vega")).toBe(2);
			// All 5 posts remain readable via mattermost_read!
			expect(store.readPosts("vega", "ch-1", { limit: 10 }).map(p => p.postId)).toEqual(["p1", "p2", "p3", "p4", "p5"]);

			// Snapshot live batch -> p3, p4, p5 move to in_flight; truncatedCount reported and cleared.
			const batch = store.snapshotDeliveryBatch("vega", {
				reason: "live",
				defaults: DEFAULT_DAEMON_DEFAULTS,
				agentUsername: "vega",
				channels: [CH_MURAL],
			});
			expect(batch).not.toBeNull();
			expect(batch!.truncatedCount).toBe(2);
			expect(store.getOverflowTruncatedCount("vega")).toBe(0);

			// Ack delivery -> p3, p4, p5 are acked.
			expect(store.ackDelivery("vega", batch!.deliveryId)).toBe(3);

			// Edit already-acked p3 -> message updated, stays acked (pending remains 0).
			expect(store.applyPostEdit("vega", makeInput("p3", 3000, { update_at: 9000, message: "edited p3" }))).toBe(true);
			expect(store.getCounts("vega")).toEqual({ pending: 0, inFlight: 0 });
			expect(store.readPosts("vega", "ch-1").find(p => p.postId === "p3")?.message).toBe("edited p3");

			// Delete p4 -> hidden from readPosts.
			expect(store.applyPostDelete("vega", "p4", 9500)).toBe(true);
			expect(store.readPosts("vega", "ch-1").find(p => p.postId === "p4")).toBeUndefined();
		} finally {
			store.close();
		}
	});
});

describe("MailboxStore #25 backlog snapshot, preserved mentions, paged pullOverflowPage & C4 reconcile", () => {
	test("containsDirectMention matches word-boundary handles and ignores fenced code blocks", () => {
		expect(containsDirectMention("hey @vega please check", "vega")).toBe(true);
		expect(containsDirectMention("@VEGA: ping", "vega")).toBe(true);
		expect(containsDirectMention("hello @vegan and foo@vega.com", "vega")).toBe(false);
		expect(containsDirectMention("```\n@vega inside code block\n```", "vega")).toBe(false);
		expect(containsDirectMention("```\n@vega\n```\nreal ping @vega", "vega")).toBe(true);
	});

	test("#25 snapshots 400 backlog posts with 25 verbatim, up to 10 preserved mentions, 200 summarizable overflow via paged pullOverflowPage, and leaves mid-summary arrivals pending", () => {
		const store = new MailboxStore(":memory:", { now: () => 500_000 });
		try {
			// Insert 400 pending posts; 13 of the older posts (indices 1..375) directly mention @vega!
			const mentionIndices = new Set([10, 20, 30, 50, 80, 100, 150, 200, 250, 300, 320, 340, 360]);
			for (let i = 1; i <= 400; i++) {
				const id = `p${String(i).padStart(3, "0")}`;
				const msg = mentionIndices.has(i)
					? `@vega urgent task #${i}`
					: i === 25
						? "```ts\n// @vega inside code block should not count\n```"
						: `regular message #${i}`;
				store.ingestLivePost(
					"vega",
					makeInput(id, i * 1000, {
						message: msg,
						root_id: i % 2 === 0 ? "root-shared" : "",
					}),
					{ selfUserId: "u-vega", wakeEligible: true, advanceCursor: true },
				);
			}

			const batch = store.snapshotDeliveryBatch("vega", {
				reason: "backlog",
				defaults: {
					...DEFAULT_DAEMON_DEFAULTS,
					backlogRecentLimit: 25,
					backlogMentionCap: 10,
					backlogSummaryMaxPosts: 200,
				},
				agentUsername: "vega",
				channels: [CH_MURAL],
			});

			expect(batch).not.toBeNull();
			// Single in_flight guarantee: second snapshot returns null!
			expect(
				store.snapshotDeliveryBatch("vega", {
					reason: "backlog",
					defaults: DEFAULT_DAEMON_DEFAULTS,
					agentUsername: "vega",
					channels: [CH_MURAL],
				}),
			).toBeNull();

			// Newest 25 verbatim (p376..p400)
			expect(batch!.posts.length).toBe(25);
			expect(batch!.posts[0]!.postId).toBe("p376");
			expect(batch!.posts[24]!.postId).toBe("p400");

			// 10 most recent older direct mentions preserved verbatim (indices 50..360)
			expect(batch!.preservedMentions?.length).toBe(10);
			expect(batch!.preservedMentions![0]!.postId).toBe("p050");
			expect(batch!.preservedMentions![9]!.postId).toBe("p360");

			// Overflow covers the remaining 400 - 25 - 10 = 365 older posts (including the 3 unpreserved older mentions p010, p020, p030)
			expect(batch!.overflow).toBeDefined();
			expect(batch!.overflow!.totalOlderCount).toBe(365);
			expect(batch!.overflow!.summarizableCount).toBe(200);
			expect(batch!.overflow!.beyondCapCount).toBe(165);
			expect(batch!.overflow!.unpreservedMentionPostIds).toEqual(["p010", "p020", "p030"]);
			expect(batch!.overflow!.postIds.length).toBe(365);
			expect(batch!.remainingCount).toBe(0);

			// Total serialized DeliveryBatch frame is well under MAX_IPC_LINE_BYTES!
			expect(Buffer.byteLength(JSON.stringify(batch), "utf8")).toBeLessThan(MAX_IPC_LINE_BYTES);

			// Page through all 200 summarizable overflow posts with tight maxBytes
			const paged: string[] = [];
			let cursor: number | undefined = 0;
			let pages = 0;
			while (cursor !== null) {
				const page = store.pullOverflowPage("vega", batch!.deliveryId, cursor, 50, 4096);
				expect(page).not.toBeNull();
				expect(page!.totalEligible).toBe(200);
				pages++;
				for (const p of page!.posts) {
					paged.push(p.postId);
					// Board root tagging preserved inside pullOverflowPage!
					if (p.rootId === "root-shared") expect(p.threadTag).toBe("shared");
				}
				cursor = page!.nextCursor === null ? (null as unknown as number) : page!.nextCursor;
				if (page!.nextCursor === null) break;
			}
			expect(pages).toBeGreaterThan(3);
			expect(paged.length).toBe(200);
			// Must NOT contain any preserved mention IDs (zero double-counting!)
			expect(paged.includes("p360")).toBe(false);
			expect(paged[paged.length - 1]).toBe("p375");

			// A new live post p401 arrives MID-SUMMARY while batch is in_flight!
			store.ingestLivePost("vega", makeInput("p401", 401_000, { message: "mid-summary arrival" }), {
				selfUserId: "u-vega",
				wakeEligible: true,
				advanceCursor: true,
			});
			expect(store.getCounts("vega")).toEqual({ pending: 1, inFlight: 400 });

			// Acking the snapshot acks ONLY the 400 snapshotted rows; p401 stays pending!
			expect(store.ackDelivery("vega", batch!.deliveryId)).toBe(400);
			expect(store.getCounts("vega")).toEqual({ pending: 1, inFlight: 0 });
			expect(store.pullOverflowPage("vega", batch!.deliveryId, 0)).toBeNull();
		} finally {
			store.close();
		}
	});

	test("#25 hard maxBatchBytes wins over backlogRecentLimit when posts are 4 KiB each, keeping IPC frame bounded", () => {
		const store = new MailboxStore(":memory:");
		try {
			const bigMsg = "x".repeat(4_096);
			for (let i = 1; i <= 25; i++) {
				store.ingestLivePost("vega", makeInput(`big${String(i).padStart(2, "0")}`, i * 1000, { message: bigMsg }), {
					selfUserId: "u-vega",
					wakeEligible: true,
					advanceCursor: true,
				});
			}
			const batch = store.snapshotDeliveryBatch("vega", {
				reason: "backlog",
				defaults: {
					...DEFAULT_DAEMON_DEFAULTS,
					backlogRecentLimit: 25,
					maxBatchBytes: 32_768,
					maxPostChars: 4_096,
				},
				agentUsername: "vega",
				channels: [CH_MURAL],
			});
			expect(batch).not.toBeNull();
			// Fewer than 25 verbatim posts because 32 KiB byte cap won!
			expect(batch!.posts.length).toBeGreaterThanOrEqual(1);
			expect(batch!.posts.length).toBeLessThan(10);
			expect(batch!.overflow).toBeDefined();
			expect(batch!.posts.length + batch!.overflow!.totalOlderCount).toBe(25);
			expect(Buffer.byteLength(JSON.stringify(batch), "utf8")).toBeLessThan(64_000);
		} finally {
			store.close();
		}
	});

	test("C4 reconcileOnHello marks persisted deliveries acked and re-adopts held deliveries as in_flight across daemon restart", () => {
		const store = new MailboxStore(":memory:", { now: () => 20_000 });
		try {
			for (let i = 1; i <= 4; i++) {
				store.ingestLivePost("vega", makeInput(`p${i}`, i * 1000), {
					selfUserId: "u-vega",
					wakeEligible: true,
					advanceCursor: true,
				});
			}

			// First batch delivers p1, p2; simulate daemon crash/restart reverting in_flight -> pending.
			const b1 = store.snapshotDeliveryBatch("vega", {
				reason: "live",
				maxPosts: 2,
				defaults: DEFAULT_DAEMON_DEFAULTS,
				agentUsername: "vega",
				channels: [CH_MURAL],
			})!;
			expect(b1.posts.map(p => p.postId)).toEqual(["p1", "p2"]);
			expect(store.revertAllInFlightOnStartup()).toBe(2);
			expect(store.getCounts("vega")).toEqual({ pending: 4, inFlight: 0 });

			// Session reconnects: p1 was persisted in dlv_old, p2+p3 are still held in dlv_held!
			const recon = store.reconcileOnHello(
				"vega",
				[
					{ deliveryId: "dlv_held", postIds: ["p2", "p3"] },
					{ deliveryId: "dlv_old", postIds: ["p1"] }, // also in persisted -> persisted wins!
				],
				[{ deliveryId: "dlv_old", postIds: ["p1"] }],
			);
			expect(recon.acked).toBe(1);
			expect(recon.reAdopted).toBe(2);
			expect(store.hasInFlight("vega")).toBe(true);
			expect(store.countInFlightForDelivery("vega", "dlv_held")).toBe(2);
			expect(store.getCounts("vega")).toEqual({ pending: 1, inFlight: 2 });

			// Because dlv_held is in_flight, no new push snapshots until dlv_held is acked!
			expect(
				store.snapshotDeliveryBatch("vega", {
					reason: "live",
					defaults: DEFAULT_DAEMON_DEFAULTS,
					agentUsername: "vega",
					channels: [CH_MURAL],
				}),
			).toBeNull();

			// Once dlv_held acks, only p4 remains pending and gets delivered cleanly!
			expect(store.ackDelivery("vega", "dlv_held")).toBe(2);
			const next = store.snapshotDeliveryBatch("vega", {
				reason: "live",
				defaults: DEFAULT_DAEMON_DEFAULTS,
				agentUsername: "vega",
				channels: [CH_MURAL],
			})!;
			expect(next.posts.map(p => p.postId)).toEqual(["p4"]);
		} finally {
			store.close();
		}
	});

	test("mute channel policy, readPosts pagination, user cache TTL, and retention pruning preserve pending/in_flight", () => {
		let clock = 1_000_000_000_000;
		const store = new MailboxStore(":memory:", { now: () => clock });
		try {
			store.ingestLivePost("vega", makeInput("p1", clock - 20 * 86_400_000), {
				selfUserId: "u-vega",
				wakeEligible: false, // skipped (old terminal)
				advanceCursor: true,
			});
			store.ingestLivePost("vega", makeInput("p2", clock - 20 * 86_400_000), {
				selfUserId: "u-vega",
				wakeEligible: true, // pending (must NEVER be pruned!)
				advanceCursor: true,
			});
			store.ingestLivePost("vega", makeInput("p3", clock - 1000, { root_id: "r1" }), {
				selfUserId: "u-vega",
				wakeEligible: true,
				advanceCursor: true,
			});

			// Muted channel excluded unless includeMuted: true
			store.setChannelPolicy("vega", "ch-1", { muted: true, wakeOverride: "muted" });
			expect(
				store.snapshotDeliveryBatch("vega", {
					reason: "live",
					defaults: DEFAULT_DAEMON_DEFAULTS,
					agentUsername: "vega",
					channels: [CH_MURAL],
				}),
			).toBeNull();
			const forced = store.snapshotDeliveryBatch("vega", {
				reason: "sync",
				includeMuted: true,
				defaults: DEFAULT_DAEMON_DEFAULTS,
				agentUsername: "vega",
				channels: [CH_MURAL],
			});
			expect(forced?.posts.map(p => p.postId)).toEqual(["p2", "p3"]);

			// Prune retention deletes old skipped p1, leaves in_flight p2 & p3 untouched!
			expect(store.pruneRetention("vega", 14, 100, clock)).toBe(1);
			expect(store.getPostById("vega", "p1")).toBeNull();
			expect(store.getPostById("vega", "p2")).not.toBeNull();
			expect(store.getPostById("vega", "p3")?.rootId).toBe("r1");

			// readPosts before/after/rootId
			expect(store.readPosts("vega", "ch-1", { before: "p3" }).map(p => p.postId)).toEqual(["p2"]);
			expect(store.readPosts("vega", "ch-1", { after: "p2" }).map(p => p.postId)).toEqual(["p3"]);
			expect(store.readPosts("vega", "ch-1", { rootId: "r1" }).map(p => p.postId)).toEqual(["p3"]);

			// User cache TTL
			store.upsertUserCache("http://mm:8065", { id: "u1", username: "alice", isBot: false }, clock);
			expect(store.getUserCached("http://mm:8065", "u1", 60_000)?.username).toBe("alice");
			clock += 120_000;
			expect(store.getUserCached("http://mm:8065", "u1", 60_000)).toBeNull();
		} finally {
			store.close();
		}
	});

	test("#54/#55: enforcePendingCap evicts muted-channel pending rows first, and live push excludes muted rows when checking backlog promotion (#53 #7)", () => {
		const store = new MailboxStore(":memory:");
		const chActive = { ...CH_MURAL, id: "ch-active", name: "mural" };
		const chMuted = { ...CH_MURAL, id: "ch-muted", name: "noisy" };
		try {
			store.setChannelPolicy("vega", "ch-muted", { muted: true });

			// 3 unmuted posts (older timestamps!) + 30 muted posts (newer timestamps!)
			for (let i = 1; i <= 3; i++) {
				store.ingestLivePost("vega", makeInput(`a_${i}`, 1_000 + i, { channel_id: "ch-active", channelName: "mural" }), {
					selfUserId: "u-vega",
					wakeEligible: true,
					advanceCursor: true,
				});
			}
			for (let i = 1; i <= 30; i++) {
				store.ingestLivePost("vega", makeInput(`m_${i}`, 2_000 + i, { channel_id: "ch-muted", channelName: "noisy" }), {
					selfUserId: "u-vega",
					wakeEligible: true,
					advanceCursor: true,
				});
			}

			// Enforce cap of 10: MUST evict 23 muted rows first, keeping ALL 3 unmuted rows intact!
			const evicted = store.enforcePendingCap("vega", 10);
			expect(evicted).toBe(23);
			expect(store.getCounts("vega", "ch-active").pending).toBe(3);
			expect(store.getCounts("vega", "ch-muted").pending).toBe(7);
			expect(store.getDeliverablePendingCount("vega", [chActive, chMuted])).toBe(3);

			// Live push with backlogRecentLimit=5: only 3 deliverable unmuted rows (muted 7 excluded from threshold!) -> stays `live` with no overflow!
			const smallLive = store.snapshotDeliveryBatch("vega", {
				reason: "live",
				defaults: { ...DEFAULT_DAEMON_DEFAULTS, backlogRecentLimit: 5 },
				agentUsername: "vega",
				channels: [chActive, chMuted],
				includeMuted: false,
			})!;
			expect(smallLive.reason).toBe("live");
			expect(smallLive.posts.map(p => p.postId)).toEqual(["a_1", "a_2", "a_3"]);
			expect(smallLive.overflow).toBeUndefined();
			store.ackDelivery("vega", smallLive.deliveryId);

			// #53 #7: Now insert 8 unmuted posts (exceeding backlogRecentLimit=5) -> live flush promotes to `backlog` with overflow + pullOverflowPage!
			for (let i = 1; i <= 8; i++) {
				store.ingestLivePost(
					"vega",
					makeInput(`burst_${i}`, 5_000 + i, { channel_id: "ch-active", message: `burst ${i}`, channelName: "mural" }),
					{ selfUserId: "u-vega", wakeEligible: true, advanceCursor: true },
				);
			}
			const promoted = store.snapshotDeliveryBatch("vega", {
				reason: "live",
				defaults: { ...DEFAULT_DAEMON_DEFAULTS, backlogRecentLimit: 5 },
				agentUsername: "vega",
				channels: [chActive, chMuted],
				includeMuted: false,
			})!;
			expect(promoted.reason).toBe("backlog");
			expect(promoted.posts.length).toBe(5);
			expect(promoted.overflow?.totalOlderCount).toBe(3);
			const page = store.pullOverflowPage("vega", promoted.deliveryId, 0, 50, 49_152);
			expect(page?.posts.map(p => p.postId)).toEqual(["burst_1", "burst_2", "burst_3"]);
		} finally {
			store.close();
		}
	});

	test("v0.2.1 migration invalidates pre-upgrade users_cache and inbox human rows once while preserving queue state, and withholds isOperator on truncated push posts", () => {
		const dbPath = join(makeTempDir(), "mailbox-v020.db");
		const old = new Database(dbPath, { create: true });
		old.exec(`
			CREATE TABLE inbox (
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
			INSERT INTO inbox (agent_id, post_id, channel_id, channel_name, user_id, username, is_bot, message, create_at, update_at, status)
			VALUES
				('vega', 'p-legacy-op', 'ch-1', 'mural', 'u-op', 'alice', 0, 'legacy pending operator post', 1000, 1000, 'pending'),
				('vega', 'p-legacy-bot', 'ch-1', 'mural', 'u-bot', 'helper', 1, 'legacy pending bot post', 1001, 1001, 'pending');
			CREATE TABLE users_cache (
				server_key TEXT NOT NULL,
				user_id TEXT NOT NULL,
				username TEXT NOT NULL,
				is_bot INTEGER NOT NULL DEFAULT 0,
				fetched_at INTEGER NOT NULL,
				PRIMARY KEY (server_key, user_id)
			);
			INSERT INTO users_cache (server_key, user_id, username, is_bot, fetched_at)
			VALUES ('http://mm:8065', 'u-stale', 'stalehuman', 0, ${Date.now()});
		`);
		old.close();

		const upgraded = new MailboxStore(dbPath);
		try {
			// Pre-v0.2.1 cached user classification MUST be purged so strict lookup re-verifies it.
			expect(upgraded.getUserCached("http://mm:8065", "u-stale", 60 * 60_000)).toBeNull();
			// Newly cached strict verification survives reopen at user_version >= 2.
			upgraded.upsertUserCache("http://mm:8065", { id: "u-fresh", username: "fresh", isBot: false });
		} finally {
			upgraded.close();
		}

		const reopened = new MailboxStore(dbPath);
		try {
			expect(reopened.getUserCached("http://mm:8065", "u-fresh", 60 * 60_000)?.username).toBe("fresh");
			// Queue state and message bodies are preserved intact across migration.
			expect(reopened.getCounts("vega")).toEqual({ pending: 2, inFlight: 0 });

			// Pre-upgrade pending human row (`is_bot = 0`) was demoted to unknown (`isBot: null`) so neither
			// mailbox read, push delivery, nor extension re-evaluation can elevate it to `(operator)`.
			const legacyRead = reopened.readPosts("vega", "ch-1", { operatorUserIds: ["u-op"] });
			const legacyOpRead = legacyRead.find(p => p.postId === "p-legacy-op")!;
			const legacyBotRead = legacyRead.find(p => p.postId === "p-legacy-bot")!;
			expect(legacyOpRead.message).toBe("legacy pending operator post");
			expect(legacyOpRead.isBot).toBeNull();
			expect(legacyOpRead.isOperator).toBeUndefined();
			expect(legacyBotRead.isBot).toBe(true);
			expect(legacyBotRead.isOperator).toBeUndefined();

			const legacyPush = reopened.snapshotDeliveryBatch("vega", {
				reason: "live",
				defaults: { ...DEFAULT_DAEMON_DEFAULTS, operatorUserIds: ["u-op"] },
				agentUsername: "vega",
				channels: [CH_MURAL],
			})!;
			const legacyOpPush = legacyPush.posts.find(p => p.postId === "p-legacy-op")!;
			expect(legacyOpPush.isBot).toBeNull();
			expect(legacyOpPush.isOperator).toBeUndefined();
			reopened.ackDelivery("vega", legacyPush.deliveryId);

			// Post-upgrade strictly verified human row keeps `isBot: false` and `isOperator: true` on full read,
			// while push truncation (`maxPostChars`) MUST withhold `isOperator`.
			reopened.ingestLivePost(
				"vega",
				makeInput("p-long-op", 10_000, {
					channel_id: "ch-1",
					user_id: "u-op",
					username: "alice",
					isBot: false,
					message: "A".repeat(120),
				}),
				{ selfUserId: "u-vega", wakeEligible: true, advanceCursor: true },
			);
			const clippedBatch = reopened.snapshotDeliveryBatch("vega", {
				reason: "live",
				defaults: { ...DEFAULT_DAEMON_DEFAULTS, maxPostChars: 50, operatorUserIds: ["u-op"] },
				agentUsername: "vega",
				channels: [CH_MURAL],
			})!;
			expect(clippedBatch.posts[0]!.truncated).toBe(true);
			expect(clippedBatch.posts[0]!.isOperator).toBeUndefined();

			const fullRead = reopened.readPosts("vega", "ch-1", { operatorUserIds: ["u-op"] });
			const newOpRead = fullRead.find(p => p.postId === "p-long-op")!;
			expect(newOpRead.truncated).toBe(false);
			expect(newOpRead.isBot).toBe(false);
			expect(newOpRead.isOperator).toBe(true);
		} finally {
			reopened.close();
		}
	});
});
