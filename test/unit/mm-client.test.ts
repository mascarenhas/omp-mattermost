import { describe, expect, test } from "bun:test";
import type { MattermostPostRaw, WsConnectionState } from "../../src/protocol.ts";
import type { ChannelCursorRecord } from "../../src/daemon/contracts.ts";
import {
	MattermostClient,
	MattermostFileTooLargeError,
	MattermostHttpError,
	parseMattermostUser,
	type TimerAdapter,
	type TimerHandle,
	type WebSocketLike,
} from "../../src/daemon/mm-client.ts";

function makePost(
	id: string,
	createAt: number,
	overrides: Partial<MattermostPostRaw> = {},
): MattermostPostRaw {
	return {
		id,
		create_at: createAt,
		update_at: overrides.update_at ?? createAt,
		delete_at: overrides.delete_at ?? 0,
		user_id: overrides.user_id ?? "u-peer",
		channel_id: overrides.channel_id ?? "ch-1",
		root_id: overrides.root_id ?? "",
		message: overrides.message ?? `msg-${id}`,
		type: overrides.type ?? "",
	};
}

function postsPayload(posts: readonly MattermostPostRaw[]): string {
	const map: Record<string, MattermostPostRaw> = {};
	const order: string[] = [];
	for (const p of posts) {
		map[p.id] = p;
		order.push(p.id);
	}
	return JSON.stringify({ order, posts: map });
}

class FakeWebSocket implements WebSocketLike {
	readyState = 0;
	onopen: ((ev: unknown) => void) | null = null;
	onmessage: ((ev: { data: unknown }) => void) | null = null;
	onerror: ((ev: unknown) => void) | null = null;
	onclose: ((ev: { code?: number; reason?: string }) => void) | null = null;
	readonly sent: string[] = [];
	closed = false;

	constructor(readonly url: string) {}

	send(data: string): void {
		this.sent.push(data);
	}

	close(code = 1000, reason = ""): void {
		if (this.closed) return;
		this.closed = true;
		this.readyState = 3;
		this.onclose?.({ code, reason });
	}

	emitOpen(): void {
		this.readyState = 1;
		this.onopen?.({});
	}

	emitMessage(payload: unknown): void {
		this.onmessage?.({ data: typeof payload === "string" ? payload : JSON.stringify(payload) });
	}

	emitClose(code = 1006, reason = "dropped"): void {
		this.readyState = 3;
		this.onclose?.({ code, reason });
	}
}

class FakeTimers implements TimerAdapter {
	#nextId = 1;
	readonly timeouts = new Map<number, { fn: () => void; ms: number }>();
	readonly intervals = new Map<number, { fn: () => void; ms: number }>();

	setTimeout(fn: () => void, ms: number): TimerHandle {
		const id = this.#nextId++;
		this.timeouts.set(id, { fn, ms });
		return id as unknown as TimerHandle;
	}

	clearTimeout(id: TimerHandle): void {
		this.timeouts.delete(id as unknown as number);
	}

	setInterval(fn: () => void, ms: number): TimerHandle {
		const id = this.#nextId++;
		this.intervals.set(id, { fn, ms });
		return id as unknown as TimerHandle;
	}

	clearInterval(id: TimerHandle): void {
		this.intervals.delete(id as unknown as number);
	}

	fireAllTimeouts(): void {
		const entries = [...this.timeouts.entries()];
		this.timeouts.clear();
		for (const [, entry] of entries) entry.fn();
	}

	fireAllIntervals(): void {
		for (const [, entry] of [...this.intervals.entries()]) entry.fn();
	}
}

describe("MattermostClient REST failover & token redaction", () => {
	test("fails over on network/5xx, sticks to healthy fallback, never fails over on 4xx, and redacts token", async () => {
		const seenUrls: string[] = [];
		let primaryMode: "network_err" | "502" | "401" = "502";
		const secretToken = "mm-super-secret-bearer-token";

		const fetchImpl = (async (input: RequestInfo | URL) => {
			const url = String(input);
			seenUrls.push(url);
			if (url.startsWith("http://primary:8065")) {
				if (primaryMode === "network_err") throw new Error(`ECONNREFUSED with ${secretToken}`);
				if (primaryMode === "502") return new Response(`bad gateway ${secretToken}`, { status: 502 });
				return new Response(`unauthorized ${secretToken}`, { status: 401 });
			}
			return new Response(JSON.stringify({ id: "u-1", username: "vega", is_bot: true }), { status: 200 });
		}) as unknown as typeof fetch;

		const client = new MattermostClient({
			url: "http://primary:8065",
			fallbackUrl: "http://fallback:8065",
			token: secretToken,
			fetchImpl,
		});

		// 502 on primary -> fails over to fallback and sticks to fallback.
		const me1 = await client.getMe();
		expect(me1).toEqual({ id: "u-1", username: "vega", isBot: true });
		expect(client.usingFallback).toBe(true);
		expect(client.activeUrl).toBe("http://fallback:8065");

		// Second call goes directly to sticky fallback first.
		seenUrls.length = 0;
		await client.getMe();
		expect(seenUrls).toEqual(["http://fallback:8065/api/v4/users/me"]);

		// 4xx on primary NEVER fails over to fallback, and token is redacted from error!
		const client401 = new MattermostClient({
			url: "http://primary:8065",
			fallbackUrl: "http://fallback:8065",
			token: secretToken,
			fetchImpl,
		});
		primaryMode = "401";
		seenUrls.length = 0;
		let caught: Error | undefined;
		try {
			await client401.getMe();
		} catch (err) {
			caught = err as Error;
		}
		expect(caught).toBeInstanceOf(MattermostHttpError);
		expect((caught as MattermostHttpError).status).toBe(401);
		expect(caught!.message).not.toContain(secretToken);
		expect(caught!.message).toContain("[REDACTED]");
		expect(seenUrls).toEqual(["http://primary:8065/api/v4/users/me"]);
	});

	test("createPost defaults to top-level (no root_id) and includes root_id only when passed", async () => {
		const bodies: Array<Record<string, unknown>> = [];
		const fetchImpl = (async (_input: RequestInfo | URL, init?: RequestInit) => {
			const parsed = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
			bodies.push(parsed);
			return new Response(
				JSON.stringify(makePost("p-out", 1000, { root_id: String(parsed.root_id ?? ""), message: String(parsed.message) })),
				{ status: 201 },
			);
		}) as unknown as typeof fetch;

		const client = new MattermostClient({ url: "http://mm:8065", token: "tok", fetchImpl });
		await client.createPost("ch-1", "top level hello");
		await client.createPost("ch-1", "threaded hello", "root-42");

		expect(bodies[0]).toMatchObject({ channel_id: "ch-1", message: "top level hello" });
		expect(bodies[0]?.root_id).toBeUndefined();
		expect(typeof bodies[0]?.pending_post_id).toBe("string");
		expect(bodies[1]).toMatchObject({ channel_id: "ch-1", message: "threaded hello", root_id: "root-42" });
		expect(typeof bodies[1]?.pending_post_id).toBe("string");
		expect(bodies[0]?.pending_post_id).not.toBe(bodies[1]?.pending_post_id);
	});
});

describe("MattermostClient files", () => {
	const TOKEN = "mm-synthetic-file-token";

	/** Client with a primary and a fallback URL whose responses come from `respond`. */
	function fileClient(respond: (url: URL, init: RequestInit | undefined) => Response | Promise<Response>) {
		const urls: string[] = [];
		const client = new MattermostClient({
			url: "http://primary:8065",
			fallbackUrl: "http://fallback:8065",
			token: TOKEN,
			fetchImpl: (async (input: RequestInfo | URL, init?: RequestInit) => {
				urls.push(String(input));
				return respond(new URL(String(input)), init);
			}) as unknown as typeof fetch,
		});
		return { client, urls };
	}

	const bytes = new Uint8Array([1, 2, 3, 4]);

	test("uploadFile sends channel_id then the named file as multipart, and fails over on 5xx", async () => {
		let form: FormData | undefined;
		const { client, urls } = fileClient((url, init) => {
			if (url.hostname === "primary") return new Response("bad gateway", { status: 502 });
			form = init?.body as FormData;
			expect(new Headers(init?.headers).has("content-type")).toBe(false); // fetch must set the boundary itself
			return Response.json(
				{ file_infos: [{ id: "f1", name: "a.png", size: 4, mime_type: "image/png", mini_preview: "AAAA" }] },
				{ status: 201 },
			);
		});
		const info = await client.uploadFile("ch-1", "a.png", bytes, "image/png");
		expect(info).toMatchObject({ id: "f1", name: "a.png", size: 4, mime_type: "image/png" });
		expect(info).not.toHaveProperty("mini_preview");
		expect([...form!.keys()]).toEqual(["channel_id", "files"]);
		expect(form!.get("channel_id")).toBe("ch-1");
		const file = form!.get("files") as File;
		expect(file.name).toBe("a.png");
		expect(file.type).toBe("image/png");
		expect(new Uint8Array(await file.arrayBuffer())).toEqual(bytes);
		expect(urls).toEqual(["http://primary:8065/api/v4/files", "http://fallback:8065/api/v4/files"]);
	});

	test("uploadFile and downloadFile never fail over on 4xx and redact the token", async () => {
		const { client, urls } = fileClient(() => new Response(`denied ${TOKEN}`, { status: 403 }));
		const errors = [
			await client.uploadFile("ch-1", "a.png", bytes, "image/png").catch((err: unknown) => err),
			await client.downloadFile("f1", 100).catch((err: unknown) => err),
		];
		for (const err of errors) {
			expect(err).toBeInstanceOf(MattermostHttpError);
			expect((err as Error).message).toContain("[REDACTED]");
			expect((err as Error).message).not.toContain(TOKEN);
		}
		expect(urls).toEqual(["http://primary:8065/api/v4/files", "http://primary:8065/api/v4/files/f1"]);
	});

	test("downloadFile returns the original bytes up to exactly the cap, failing over on 5xx", async () => {
		const { client, urls } = fileClient(url =>
			url.hostname === "primary" ? new Response("", { status: 503 }) : new Response(bytes),
		);
		expect([...(await client.downloadFile("f1", 4))]).toEqual([1, 2, 3, 4]);
		expect(urls.at(-1)).toBe("http://fallback:8065/api/v4/files/f1");
	});

	test("downloadFile cancels an undeclared oversized stream mid-flight without trying the fallback", async () => {
		let pulled = 0;
		let cancelled = false;
		const { client, urls } = fileClient(
			() =>
				new Response(
					new ReadableStream<Uint8Array>({
						pull(controller) {
							pulled++;
							controller.enqueue(new Uint8Array(1_000));
						},
						cancel() {
							cancelled = true;
						},
					}),
				),
		);
		const err = await client.downloadFile("f1", 2_500).catch((e: unknown) => e);
		expect(err).toBeInstanceOf(MattermostFileTooLargeError);
		expect(cancelled).toBe(true);
		expect(pulled).toBeLessThan(10);
		expect(urls).toHaveLength(1);
	});

	test("downloadFile refuses a declared oversize before reading the body", async () => {
		const { client } = fileClient(() => new Response("tiny", { headers: { "content-length": "999999" } }));
		expect(await client.downloadFile("f1", 100).catch((e: unknown) => e)).toBeInstanceOf(MattermostFileTooLargeError);
	});

	test("file info lookups map a missing file or post to null and []", async () => {
		const { client, urls } = fileClient(() => new Response("{}", { status: 404 }));
		expect(await client.getFileInfo("f1")).toBeNull();
		expect(await client.getPostFilesInfo("p1")).toEqual([]);
		expect(urls.map(u => new URL(u).pathname)).toEqual(["/api/v4/files/f1/info", "/api/v4/posts/p1/files/info"]);
	});

	test("posts keep file_ids and compact metadata, and createPost sends file_ids only when given", async () => {
		const bodies: Array<Record<string, unknown>> = [];
		const { client } = fileClient((_url, init) => {
			bodies.push(JSON.parse(String(init?.body)) as Record<string, unknown>);
			return Response.json({
				...makePost("p1", 1_000),
				file_ids: ["f1", "../escape"],
				metadata: { files: [{ id: "f1", name: "a.png", size: 4, mime_type: "image/png", mini_preview: "AAAA" }] },
			});
		});
		const post = await client.createPost("ch-1", "", undefined, undefined, ["f1"]);
		expect(post.file_ids).toEqual(["f1"]);
		expect(post.metadata?.files?.[0]).toMatchObject({ id: "f1", name: "a.png" });
		expect(JSON.stringify(post)).not.toContain("mini_preview");
		await client.createPost("ch-1", "no files", undefined, undefined, []);
		expect(bodies[0]!.file_ids).toEqual(["f1"]);
		expect(bodies[1]).not.toHaveProperty("file_ids");
	});
});

describe("MattermostClient C1/M3 fetchChannelBackfill", () => {
	test("pages forward with after (never combining since+after), captures same-ms tie via separate since, applies edits/deletes, and ignores old thread root bump", async () => {
		const requests: string[] = [];
		const pAnchor = makePost("p02", 20_000);
		const pTie = makePost("p02b", 20_000, { message: "same millisecond as anchor!" });
		const p3 = makePost("p03", 21_000);
		const p4 = makePost("p04", 22_000);
		const p5 = makePost("p05", 23_000);
		const pSys = makePost("p06", 24_000, { type: "system_join_channel" });
		const pOldRoot = makePost("p_old_root", 1_000, { update_at: 25_000, message: "ancient root" });
		const pKnownEdited = makePost("p01", 15_500, { update_at: 26_000, message: "edited body" });
		const pKnownDeleted = makePost("p00", 12_000, { update_at: 27_000, delete_at: 27_000 });

		const fetchImpl = (async (input: RequestInfo | URL) => {
			const url = new URL(String(input));
			requests.push(url.pathname + url.search);
			// Assert M3: NEVER combine since with after/before/per_page!
			if (url.searchParams.has("since")) {
				expect(url.searchParams.has("after")).toBe(false);
				expect(url.searchParams.has("before")).toBe(false);
				expect(url.searchParams.has("per_page")).toBe(false);
				return new Response(
					postsPayload([pAnchor, pTie, pOldRoot, pKnownEdited, pKnownDeleted, pSys]),
					{ status: 200 },
				);
			}
			const after = url.searchParams.get("after");
			if (after === "p02") {
				return new Response(postsPayload([p3, p4]), { status: 200 });
			}
			if (after === "p04") {
				return new Response(postsPayload([p5, pSys]), { status: 200 });
			}
			return new Response(postsPayload([]), { status: 200 });
		}) as unknown as typeof fetch;

		const client = new MattermostClient({
			url: "http://mm:8065",
			token: "tok",
			backfillPerPage: 2,
			fetchImpl,
		});

		const cursor: ChannelCursorRecord = {
			agentId: "vega",
			channelId: "ch-1",
			lastCreateAt: 20_000,
			lastUpdateAt: 20_000,
			lastPostId: "p02",
			seededAt: 1_000,
			muted: false,
			wakeOverride: null,
			gap: null,
		};

		const res = await client.fetchChannelBackfill("ch-1", cursor, {
			knownPostIds: new Set(["p00", "p01", "p02"]),
		});

		expect(res.gap).toBeNull();
		// Same-ms tie p02b was captured by since; p3/p4/p5 by multi-page after; pSys & pOldRoot excluded!
		expect(res.newPosts.map(p => p.id)).toEqual(["p02b", "p03", "p04", "p05"]);
		expect(res.editedPosts.some(p => p.id === "p01" && p.message === "edited body")).toBe(true);
		expect(res.deletedPosts.map(p => p.id)).toEqual(["p00"]);
		expect(res.nextLastPostId).toBe("p06"); // newest raw post in channel for subsequent after
		expect(res.nextLastCreateAt).toBe(24_000);
		expect(res.nextLastUpdateAt).toBe(27_000);
		expect(requests.some(r => r.includes("after=p02&per_page=2"))).toBe(true);
		expect(requests.some(r => r.includes("after=p04&per_page=2"))).toBe(true);
		expect(requests.some(r => r.includes("since=15000"))).toBe(true);
	});

	test("C1 detects hard-deleted anchor returning empty 200 via getPost probe and recovers newer posts via backward before paging", async () => {
		// Server holds p10 (pre-outage known), p11..p15 (newer). Anchor p10_deleted was hard-deleted!
		const allPosts = [
			makePost("p09", 9_000),
			makePost("p10", 10_000),
			makePost("p12", 16_000),
			makePost("p13", 17_000),
			makePost("p14", 18_000),
			makePost("p15", 19_000),
		];
		const probeCalls: string[] = [];

		const fetchImpl = (async (input: RequestInfo | URL) => {
			const url = new URL(String(input));
			if (url.pathname.endsWith("/posts/p11_deleted")) {
				probeCalls.push("p11_deleted");
				return new Response(JSON.stringify({ message: "not found" }), { status: 404 });
			}
			if (url.searchParams.has("after")) {
				// Mattermost returns empty 200 when anchor row is hard-deleted (CreateAt > NULL)!
				return new Response(postsPayload([]), { status: 200 });
			}
			if (url.searchParams.has("since")) {
				// Simulate since missing older posts or only returning partial set; backward scan must recover all!
				return new Response(postsPayload([allPosts[5]!]), { status: 200 });
			}
			const before = url.searchParams.get("before");
			const perPage = Number(url.searchParams.get("per_page") ?? "200");
			if (!before) {
				return new Response(postsPayload(allPosts.slice(-perPage)), { status: 200 });
			}
			const idx = allPosts.findIndex(p => p.id === before);
			const slice = idx > 0 ? allPosts.slice(Math.max(0, idx - perPage), idx) : [];
			return new Response(postsPayload(slice), { status: 200 });
		}) as unknown as typeof fetch;

		const client = new MattermostClient({
			url: "http://mm:8065",
			token: "tok",
			backfillPerPage: 2,
			fetchImpl,
		});

		const cursor: ChannelCursorRecord = {
			agentId: "vega",
			channelId: "ch-1",
			lastCreateAt: 15_000,
			lastUpdateAt: 15_000,
			lastPostId: "p11_deleted",
			seededAt: 1_000,
			muted: false,
			wakeOverride: null,
			gap: null,
		};

		const res = await client.fetchChannelBackfill("ch-1", cursor, {
			knownPostIds: new Set(["p09", "p10"]),
			maxBackwardPages: 10,
		});

		expect(probeCalls).toEqual(["p11_deleted"]);
		expect(res.gap).toBeNull();
		expect(res.newPosts.map(p => p.id)).toEqual(["p12", "p13", "p14", "p15"]);
		expect(res.nextLastPostId).toBe("p15");
		expect(res.nextLastCreateAt).toBe(19_000);
	});

	test("C1/#23 records BackfillGap and does NOT advance cursor when bounded backward scan hits maxBackwardPages before cutoff", async () => {
		// 10 newer posts (p21..p30), backfillPerPage=2, maxBackwardPages=2 -> recovers 4 posts, misses 6 -> gap!
		const serverPosts: MattermostPostRaw[] = [];
		for (let i = 1; i <= 10; i++) {
			serverPosts.push(makePost(`p${String(i).padStart(2, "0")}`, 50_000 + i * 1_000));
		}

		const fetchImpl = (async (input: RequestInfo | URL) => {
			const url = new URL(String(input));
			if (url.pathname.endsWith("/posts/p00_gone")) {
				return new Response("not found", { status: 404 });
			}
			if (url.searchParams.has("after")) {
				return new Response(postsPayload([]), { status: 200 });
			}
			if (url.searchParams.has("since")) {
				return new Response(postsPayload([]), { status: 200 });
			}
			const before = url.searchParams.get("before");
			const perPage = Number(url.searchParams.get("per_page") ?? "200");
			if (!before) {
				return new Response(postsPayload(serverPosts.slice(-perPage)), { status: 200 });
			}
			const idx = serverPosts.findIndex(p => p.id === before);
			const slice = idx > 0 ? serverPosts.slice(Math.max(0, idx - perPage), idx) : [];
			return new Response(postsPayload(slice), { status: 200 });
		}) as unknown as typeof fetch;

		const client = new MattermostClient({
			url: "http://mm:8065",
			token: "tok",
			backfillPerPage: 2,
			now: () => 99_999,
			fetchImpl,
		});

		const cursor: ChannelCursorRecord = {
			agentId: "vega",
			channelId: "ch-1",
			lastCreateAt: 20_000,
			lastUpdateAt: 20_000,
			lastPostId: "p00_gone",
			seededAt: 1_000,
			muted: false,
			wakeOverride: null,
			gap: null,
		};

		const res = await client.fetchChannelBackfill("ch-1", cursor, {
			maxBackwardPages: 2,
			knownPostIds: new Set(),
		});

		expect(res.gap).not.toBeNull();
		expect(res.gap!.fromCreateAt).toBe(20_000);
		expect(res.gap!.toCreateAt).toBe(57_000); // oldest reached across 2 pages of 2 (p07..p10)
		// Cursor MUST NOT advance when gap detected!
		expect(res.nextLastPostId).toBe("p00_gone");
		expect(res.nextLastCreateAt).toBe(20_000);
		expect(res.nextLastUpdateAt).toBe(20_000);
		// Still returns the 4 recovered posts so nothing fetched is wasted.
		expect(res.newPosts.map(p => p.id)).toEqual(["p07", "p08", "p09", "p10"]);
	});

	test("C1 triggers backward recovery when since hits ceiling", async () => {
		const serverPosts = [makePost("p01", 10_000), makePost("p02", 11_000), makePost("p03", 12_000), makePost("p04", 13_000)];
		let backwardCalled = false;

		const fetchImpl = (async (input: RequestInfo | URL) => {
			const url = new URL(String(input));
			if (url.searchParams.has("after")) {
				return new Response(postsPayload([serverPosts[1]!]), { status: 200 });
			}
			if (url.searchParams.has("since")) {
				// Return >= sinceCeilingTrigger (2) posts, simulating unordered LIMIT 1000 overflow
				return new Response(postsPayload([serverPosts[1]!, serverPosts[2]!]), { status: 200 });
			}
			backwardCalled = true;
			return new Response(postsPayload(serverPosts), { status: 200 });
		}) as unknown as typeof fetch;

		const client = new MattermostClient({
			url: "http://mm:8065",
			token: "tok",
			sinceCeilingTrigger: 2,
			fetchImpl,
		});

		const res = await client.fetchChannelBackfill(
			"ch-1",
			{
				agentId: "vega",
				channelId: "ch-1",
				lastCreateAt: 10_000,
				lastUpdateAt: 10_000,
				lastPostId: "p01",
				seededAt: 100,
				muted: false,
				wakeOverride: null,
				gap: null,
			},
			{ knownPostIds: new Set(["p01"]) },
		);

		expect(backwardCalled).toBe(true);
		expect(res.gap).toBeNull();
		expect(res.newPosts.map(p => p.id)).toEqual(["p02", "p03", "p04"]);
	});
});

describe("MattermostClient WebSocket handshake, events, heartbeat & failover reconnect", () => {
	test("authenticates, handles hello/posted/post_edited/post_deleted, filters system posts, heartbeats, and fails over on disconnect", () => {
		const sockets: FakeWebSocket[] = [];
		const timers = new FakeTimers();
		const states: WsConnectionState[] = [];
		const hellos: string[] = [];
		const posted: string[] = [];
		const edited: string[] = [];
		const deleted: string[] = [];
		const disconnects: string[] = [];

		const client = new MattermostClient({
			url: "http://primary:8065",
			fallbackUrl: "http://fallback:8065",
			token: "secret-ws-tok",
			wsHeartbeatMs: 30_000,
			wsPongTimeoutMs: 15_000,
			reconnectBaseMs: 1_000,
			timers,
			random: () => 0.5,
			webSocketFactory: wsUrl => {
				const s = new FakeWebSocket(wsUrl);
				sockets.push(s);
				return s;
			},
		});

		client.connectWs({
			onStateChange: state => states.push(state),
			onHello: connId => hellos.push(connId),
			onPosted: post => posted.push(post.id),
			onPostEdited: post => edited.push(post.id),
			onPostDeleted: post => deleted.push(post.id),
			onDisconnect: reason => disconnects.push(reason),
		});

		expect(sockets.length).toBe(1);
		expect(sockets[0]!.url).toBe("ws://primary:8065/api/v4/websocket");

		// Open -> sends authentication_challenge
		sockets[0]!.emitOpen();
		expect(sockets[0]!.sent.length).toBe(1);
		const authMsg = JSON.parse(sockets[0]!.sent[0]!) as { seq: number; action: string; data: { token: string } };
		expect(authMsg.action).toBe("authentication_challenge");
		expect(authMsg.data.token).toBe("secret-ws-tok");

		// Simulate hello arriving BEFORE seq_reply OK (both orderings must work!)
		sockets[0]!.emitMessage({ event: "hello", data: { connection_id: "conn-1" } });
		expect(hellos).toEqual([]);
		sockets[0]!.emitMessage({ status: "OK", seq_reply: authMsg.seq });
		expect(hellos).toEqual(["conn-1"]);
		expect(client.wsState).toBe("connected");

		// Posted, system post (ignored), edited, deleted
		sockets[0]!.emitMessage({
			event: "posted",
			data: { post: JSON.stringify(makePost("p1", 1000)), sender_name: "@alice" },
			broadcast: { channel_id: "ch-1" },
		});
		sockets[0]!.emitMessage({
			event: "posted",
			data: { post: JSON.stringify(makePost("p_sys", 1001, { type: "system_add_to_channel" })) },
		});
		sockets[0]!.emitMessage({
			event: "post_edited",
			data: { post: JSON.stringify(makePost("p1", 1000, { update_at: 2000, message: "edited" })) },
		});
		sockets[0]!.emitMessage({
			event: "post_deleted",
			data: { post: JSON.stringify(makePost("p1", 1000, { delete_at: 3000 })) },
		});

		expect(posted).toEqual(["p1"]);
		expect(edited).toEqual(["p1"]);
		expect(deleted).toEqual(["p1"]);

		// Heartbeat fires -> sends ping; pong timeout fires -> drops socket & schedules reconnect to fallback!
		timers.fireAllIntervals();
		expect(sockets[0]!.sent.length).toBe(2);
		const pingMsg = JSON.parse(sockets[0]!.sent[1]!) as { action: string };
		expect(pingMsg.action).toBe("ping");

		// Expire pong watchdog
		timers.fireAllTimeouts();
		expect(disconnects.some(d => d.includes("watchdog timeout"))).toBe(true);
		expect(sockets.length).toBe(1);

		// Fire reconnect timer -> opens fallback URL (wsAttempt = 1 -> idx 1)!
		timers.fireAllTimeouts();
		expect(sockets.length).toBe(2);
		expect(sockets[1]!.url).toBe("ws://fallback:8065/api/v4/websocket");

		// Explicit reconnectWs probes primary URL first!
		client.reconnectWs();
		expect(sockets.length).toBe(3);
		expect(sockets[2]!.url).toBe("ws://primary:8065/api/v4/websocket");

		client.close();
		expect(client.wsState).toBe("disconnected");
		expect(states.length).toBeGreaterThan(0);
	});

	test("dropping a connected fallback WebSocket retries primary first before falling back again", () => {
		const sockets: FakeWebSocket[] = [];
		const timers = new FakeTimers();
		const client = new MattermostClient({
			url: "http://primary:8065",
			fallbackUrl: "http://fallback:8065",
			token: "secret-ws-tok",
			reconnectBaseMs: 1_000,
			primaryProbeMs: 0, // isolate disconnect-driven reconnect ordering
			timers,
			random: () => 0.5,
			webSocketFactory: wsUrl => {
				const s = new FakeWebSocket(wsUrl);
				sockets.push(s);
				return s;
			},
		});

		client.connectWs({});
		// 1. Primary fails at startup -> reconnect lands on fallback.
		expect(sockets[0]!.url).toBe("ws://primary:8065/api/v4/websocket");
		sockets[0]!.emitClose(1006, "dns failure");
		timers.fireAllTimeouts();
		expect(sockets[1]!.url).toBe("ws://fallback:8065/api/v4/websocket");

		// 2. Fallback authenticates and finishes hello.
		sockets[1]!.emitOpen();
		const auth = JSON.parse(sockets[1]!.sent[0]!) as { seq: number };
		sockets[1]!.emitMessage({ status: "OK", seq_reply: auth.seq });
		sockets[1]!.emitMessage({ event: "hello", data: { connection_id: "fb-1" } });
		expect(client.usingFallback).toBe(true);
		expect(client.wsState).toBe("connected");

		// 3. Fallback drops -> first reconnect attempt MUST try primary, not fallback again!
		sockets[1]!.emitClose(1006, "fallback dropped");
		timers.fireAllTimeouts();
		expect(sockets[2]!.url).toBe("ws://primary:8065/api/v4/websocket");

		// 4. If primary also fails, next attempt alternates back to fallback.
		sockets[2]!.emitClose(1006, "primary still down");
		timers.fireAllTimeouts();
		expect(sockets[3]!.url).toBe("ws://fallback:8065/api/v4/websocket");

		client.close();
	});

	test("connected fallback periodically probes primary, backs off on failure/broken-WS, recovers cleanly, and aborts on close", async () => {
		const flushMicrotasks = async (): Promise<void> => {
			for (let i = 0; i < 6; i++) await Promise.resolve();
		};
		const completeHandshake = (sock: FakeWebSocket, connId: string): void => {
			sock.emitOpen();
			const auth = JSON.parse(sock.sent[0]!) as { seq: number };
			sock.emitMessage({ status: "OK", seq_reply: auth.seq });
			sock.emitMessage({ event: "hello", data: { connection_id: connId } });
		};

		const sockets: FakeWebSocket[] = [];
		const timers = new FakeTimers();
		const probeCalls: string[] = [];
		const hellos: Array<{ connId: string; url: string }> = [];
		const stateEvents: Array<{ state: WsConnectionState; url: string; fallback: boolean }> = [];
		let primaryHealth: "502" | "html" | "ok" = "502";

		const fetchImpl = (async (input: RequestInfo | URL) => {
			const url = String(input);
			probeCalls.push(url);
			if (primaryHealth === "502") return new Response("bad gateway", { status: 502 });
			if (primaryHealth === "html") return new Response("<html>captive portal</html>", { status: 200 });
			return new Response(
				JSON.stringify({ id: "u-1", username: "vega", roles: "system_user", create_at: 1_700_000_000_000, delete_at: 0 }),
				{ status: 200 },
			);
		}) as unknown as typeof fetch;

		const client = new MattermostClient({
			url: "http://primary:8065",
			fallbackUrl: "http://fallback:8065",
			token: "secret-ws-tok",
			reconnectBaseMs: 1_000,
			primaryProbeMs: 10_000,
			primaryProbeMaxMs: 40_000,
			fetchImpl,
			timers,
			random: () => 0.5,
			webSocketFactory: wsUrl => {
				const s = new FakeWebSocket(wsUrl);
				sockets.push(s);
				return s;
			},
		});

		client.connectWs({
			onStateChange: (state, activeUrl, usingFallback) => stateEvents.push({ state, url: activeUrl, fallback: usingFallback }),
			onHello: (connId, activeUrl) => hellos.push({ connId, url: activeUrl }),
		});

		// Boot race: primary fails initially -> connects on fallback -> arms 10_000ms primary probe.
		sockets[0]!.emitClose(1006, "boot dns race");
		timers.fireAllTimeouts();
		expect(sockets[1]!.url).toBe("ws://fallback:8065/api/v4/websocket");
		completeHandshake(sockets[1]!, "fb-1");
		expect(client.usingFallback).toBe(true);
		expect([...timers.timeouts.values()].map(t => t.ms)).toEqual([10_000]);

		// Probe 1: primary returns 502 -> stays on fallback without dropping socket, backs off to 20_000ms.
		timers.fireAllTimeouts();
		await flushMicrotasks();
		expect(probeCalls).toEqual(["http://primary:8065/api/v4/users/me"]);
		expect(sockets.length).toBe(2);
		expect(client.usingFallback).toBe(true);
		expect([...timers.timeouts.values()].map(t => t.ms)).toEqual([20_000]);

		// Probe 2: primary returns 200 non-JSON HTML (captive portal) -> rejected, backs off to 40_000ms cap.
		primaryHealth = "html";
		timers.fireAllTimeouts();
		await flushMicrotasks();
		expect(sockets.length).toBe(2);
		expect([...timers.timeouts.values()].map(t => t.ms)).toEqual([40_000]);

		// Probe 3: primary HTTP returns valid Mattermost user -> attempts primary WS failback.
		primaryHealth = "ok";
		timers.fireAllTimeouts();
		await flushMicrotasks();
		expect(sockets.length).toBe(3);
		expect(sockets[2]!.url).toBe("ws://primary:8065/api/v4/websocket");
		expect(sockets[1]!.closed).toBe(true);

		// Simulate broken WS proxy on primary: WS drops before auth -> falls back to fallback with capped 40_000ms backoff (no flapping).
		sockets[2]!.emitClose(1006, "ws upgrade rejected");
		timers.fireAllTimeouts(); // reconnect timer -> fallback
		expect(sockets[3]!.url).toBe("ws://fallback:8065/api/v4/websocket");
		completeHandshake(sockets[3]!, "fb-2");
		expect(client.usingFallback).toBe(true);
		expect([...timers.timeouts.values()].map(t => t.ms)).toEqual([40_000]);

		// Probe 4: primary HTTP ok AND primary WS succeeds -> recovers cleanly to primary, clears fallback, resets probe backoff.
		timers.fireAllTimeouts();
		await flushMicrotasks();
		expect(sockets[4]!.url).toBe("ws://primary:8065/api/v4/websocket");
		completeHandshake(sockets[4]!, "pri-1");
		expect(client.usingFallback).toBe(false);
		expect(client.activeUrl).toBe("http://primary:8065");
		expect(hellos[hellos.length - 1]).toEqual({ connId: "pri-1", url: "http://primary:8065" });
		expect(stateEvents[stateEvents.length - 1]).toEqual({ state: "connected", url: "http://primary:8065", fallback: false });
		// No primary probe timer armed while connected on primary.
		expect(timers.timeouts.size).toBe(0);

		// Verify backoff was reset: if primary drops later and fallback connects, next probe starts back at 10_000ms.
		sockets[4]!.emitClose(1006, "later hiccup");
		timers.fireAllTimeouts();
		expect(sockets[5]!.url).toBe("ws://fallback:8065/api/v4/websocket");
		completeHandshake(sockets[5]!, "fb-3");
		expect([...timers.timeouts.values()].map(t => t.ms)).toEqual([10_000]);

		// Close while an in-flight probe is pending: aborts signal and opens no stale socket on late resolve.
		let probeSignal: AbortSignal | undefined;
		let resolvePendingProbe: ((res: Response) => void) | undefined;
		const client2Sockets: FakeWebSocket[] = [];
		const client2Timers = new FakeTimers();
		const client2 = new MattermostClient({
			url: "http://primary:8065",
			fallbackUrl: "http://fallback:8065",
			token: "secret-ws-tok",
			primaryProbeMs: 5_000,
			timers: client2Timers,
			random: () => 0.5,
			fetchImpl: ((_input: RequestInfo | URL, init?: RequestInit) => {
				probeSignal = init?.signal ?? undefined;
				return new Promise<Response>(resolve => {
					resolvePendingProbe = resolve;
				});
			}) as unknown as typeof fetch,
			webSocketFactory: wsUrl => {
				const s = new FakeWebSocket(wsUrl);
				client2Sockets.push(s);
				return s;
			},
		});
		client2.connectWs({});
		client2Sockets[0]!.emitClose(1006, "boot fail");
		client2Timers.fireAllTimeouts();
		completeHandshake(client2Sockets[1]!, "fb-c2");
		client2Timers.fireAllTimeouts(); // starts pending fetch
		expect(probeSignal?.aborted).toBe(false);
		client2.close();
		expect(probeSignal?.aborted).toBe(true);
		resolvePendingProbe?.(new Response(JSON.stringify({ id: "u-1", username: "vega", is_bot: true }), { status: 200 }));
		await flushMicrotasks();
		expect(client2Sockets.length).toBe(2);
		expect(client2Timers.timeouts.size).toBe(0);

		client.close();
	});

	test("#62 #1: parsePostsListPayload builds pages strictly from `order`, ignoring thread root/reply extras in `posts`", async () => {
		const ancientRoot = makePost("old_root", 1_000, { message: "@vega ancient ask" });
		const ancientReply = makePost("old_reply", 2_000, { root_id: "old_root", message: "ancient reply" });
		const anchor = makePost("anchor", 9_000_000);
		const freshReply = makePost("new_reply", 9_100_000, { root_id: "old_root", message: "new reply" });
		const all = [ancientRoot, ancientReply, anchor, freshReply];

		const withThreadExtras = (pageRows: MattermostPostRaw[]) => {
			const roots = new Set(pageRows.flatMap(p => (p.root_id ? [p.id, p.root_id] : [p.id])));
			const posts: Record<string, MattermostPostRaw> = {};
			for (const p of [...pageRows, ...all.filter(x => roots.has(x.id) || roots.has(x.root_id ?? ""))]) {
				posts[p.id] = p;
			}
			return { order: pageRows.map(p => p.id), posts };
		};

		const fetchImpl = (async (input: string | URL | Request) => {
			const u = new URL(typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url);
			if (u.searchParams.has("after")) {
				return Response.json(withThreadExtras([freshReply]));
			}
			if (u.searchParams.has("since")) {
				return Response.json(withThreadExtras([freshReply]));
			}
			if (u.searchParams.has("before")) {
				return Response.json(withThreadExtras([ancientReply]));
			}
			return Response.json(withThreadExtras([freshReply]));
		}) as unknown as typeof fetch;

		const client = new MattermostClient({ url: "http://mm.example.test:8065", token: "tok", fetchImpl });
		const res = await client.fetchChannelBackfill("ch-1", {
			agentId: "vega",
			channelId: "ch-1",
			lastCreateAt: 9_000_000,
			lastUpdateAt: 9_000_000,
			lastPostId: "anchor",
			seededAt: 1,
			muted: false,
			wakeOverride: null,
			gap: null,
		});
		expect(res.newPosts.map(p => p.id)).toEqual(["new_reply"]);
		expect(res.newPosts.map(p => p.id)).not.toContain("old_root");
		expect(res.newPosts.map(p => p.id)).not.toContain("old_reply");

		const beforePage = await client.getPostsBefore("ch-1", "anchor", 5);
		expect(beforePage.map(p => p.id)).toEqual(["old_reply"]);
	});

	test("#62 #3: createPost sends the exact same pending_post_id on both primary and fallback attempts", async () => {
		const seenPayloads: Array<{ host: string; pending_post_id?: string }> = [];
		const fetchImpl = (async (input: string | URL | Request, init?: RequestInit) => {
			const u = new URL(typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url);
			const body = JSON.parse(String(init?.body ?? "{}")) as { pending_post_id?: string; channel_id?: string; message?: string };
			seenPayloads.push({ host: u.host, pending_post_id: body.pending_post_id });
			if (u.host === "primary.example.test:8065") {
				throw new Error("socket closed after server accepted request");
			}
			return Response.json(makePost("srv-1", 5_000, { message: body.message ?? "" }), { status: 201 });
		}) as unknown as typeof fetch;

		const client = new MattermostClient({
			url: "http://primary.example.test:8065",
			fallbackUrl: "http://198.51.100.10:8065",
			token: "tok-dedup",
			fetchImpl,
		});
		const created = await client.createPost("ch-1", "idempotent hello");
		expect(created.id).toBe("srv-1");
		expect(seenPayloads.length).toBe(2);
		expect(seenPayloads[0]!.pending_post_id).toBeTruthy();
		expect(seenPayloads[1]!.pending_post_id).toBe(seenPayloads[0]!.pending_post_id);
	});

	test("#62 #6 & #66: hard-deleted anchor does not stop early on live known post, and resumable gap closes across attempts without refetching pages", async () => {
		const base = 100_000;
		const posts: MattermostPostRaw[] = [];
		for (let i = 0; i < 12; i++) {
			posts.push(makePost(`m_${String(i).padStart(2, "0")}`, base + (i + 1) * 1_000));
		}
		const beforeCalls: string[] = [];

		const fetchImpl = (async (input: string | URL | Request) => {
			const u = new URL(typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url);
			if (u.pathname.endsWith("/posts/gone")) return Response.json({}, { status: 404 });
			const postProbe = /\/posts\/([^/]+)$/.exec(u.pathname);
			if (postProbe) {
				const found = posts.find(p => p.id === postProbe[1]);
				return found ? Response.json(found) : Response.json({}, { status: 404 });
			}
			const perPage = Number(u.searchParams.get("per_page") ?? "200");
			if (u.searchParams.has("after")) {
				const a = posts.find(p => p.id === u.searchParams.get("after"));
				const rows = a ? posts.filter(p => p.create_at > a.create_at).slice(0, perPage) : [];
				return Response.json({ order: rows.map(p => p.id), posts: Object.fromEntries(rows.map(p => [p.id, p])) });
			}
			if (u.searchParams.has("since")) {
				// Simulate Mattermost 1000-row unordered CTE cap (small cap here via sinceCeilingTrigger=5)
				const rows = posts.slice(0, 5);
				return Response.json({ order: rows.map(p => p.id), posts: Object.fromEntries(rows.map(p => [p.id, p])) });
			}
			if (u.searchParams.has("before")) {
				const bId = u.searchParams.get("before")!;
				beforeCalls.push(bId);
				const a = posts.find(p => p.id === bId);
				const rows = a ? posts.filter(p => p.create_at < a.create_at).slice(-perPage) : [];
				return Response.json({ order: rows.map(p => p.id), posts: Object.fromEntries(rows.map(p => [p.id, p])) });
			}
			const rows = posts.slice(-perPage);
			return Response.json({ order: rows.map(p => p.id), posts: Object.fromEntries(rows.map(p => [p.id, p])) });
		}) as unknown as typeof fetch;

		const client = new MattermostClient({
			url: "http://mm.example.test:8065",
			token: "tok",
			backfillPerPage: 3,
			sinceCeilingTrigger: 5,
			fetchImpl,
		});

		const initialCursor = {
			agentId: "vega",
			channelId: "ch-1",
			lastCreateAt: base,
			lastUpdateAt: base,
			lastPostId: "gone",
			seededAt: 1,
			muted: false,
			wakeOverride: null,
			gap: null,
		};

		// Even when the newest post `m_11` already arrived live (in knownPostIds), backward recovery MUST NOT stop early!
		const attempt1 = await client.fetchChannelBackfill("ch-1", initialCursor, {
			maxBackwardPages: 2, // fetches 6 newest (m_11..m_06) -> hits bound, records resumable gap at m_06
			knownPostIds: new Set(["m_11"]),
		});
		expect(attempt1.gap).not.toBeNull();
		expect(attempt1.gap?.resumeBeforePostId).toBe("m_06");
		expect(attempt1.gap?.highWaterPostId).toBe("m_11");
		expect(attempt1.nextLastPostId).toBe("gone"); // cursor NOT advanced past gap

		// Attempt 2 resumes directly at `before=m_06` without refetching m_11..m_06, closes gap, and advances cursor to m_11!
		const callsBeforeAttempt2 = beforeCalls.length;
		const attempt2 = await client.fetchChannelBackfill(
			"ch-1",
			{ ...initialCursor, gap: attempt1.gap },
			{ maxBackwardPages: 3, knownPostIds: new Set(["m_11", ...attempt1.newPosts.map(p => p.id)]) },
		);
		expect(beforeCalls[callsBeforeAttempt2]).toBe("m_06");
		expect(attempt2.gap).toBeNull();
		expect(attempt2.nextLastPostId).toBe("m_11");
		const recoveredIds = new Set(["m_11", ...attempt1.newPosts.map(p => p.id), ...attempt2.newPosts.map(p => p.id)]);
		expect(recoveredIds.size).toBe(12);
	});

	test("parseMattermostUser and getUser fail closed on malformed/mismatched records while accepting real Go omitempty human records", async () => {
		// Explicit booleans
		expect(parseMattermostUser({ id: "u-1", username: "alice", is_bot: false }, "u-1")).toEqual({
			id: "u-1",
			username: "alice",
			isBot: false,
		});
		expect(parseMattermostUser({ id: "u-2", username: "bot1", is_bot: true }, "u-2")).toEqual({
			id: "u-2",
			username: "bot1",
			isBot: true,
		});
		// Valid Mattermost handles with leading/trailing underscores or remote colons stay verbatim for routing/mentions.
		expect(parseMattermostUser({ id: "u-3", username: "ops_", is_bot: false }, "u-3")).toEqual({
			id: "u-3",
			username: "ops_",
			isBot: false,
		});
		expect(parseMattermostUser({ id: "u-4", username: "_ops_", is_bot: true }, "u-4")).toEqual({
			id: "u-4",
			username: "_ops_",
			isBot: true,
		});
		expect(parseMattermostUser({ id: "u-5", username: "remote:alice", is_bot: false }, "u-5")).toEqual({
			id: "u-5",
			username: "remote:alice",
			isBot: false,
		});
		// Real Mattermost Go `json:"is_bot,omitempty"` human record (omits `is_bot` when false)
		expect(
			parseMattermostUser(
				{
					id: "u-human",
					username: "realhuman",
					roles: "system_admin system_user",
					create_at: 1_700_000_000_000,
					delete_at: 0,
				},
				"u-human",
			),
		).toEqual({
			id: "u-human",
			username: "realhuman",
			isBot: false,
		});

		// Malformed / indeterminate records MUST return null (fail closed)
		const badPayloads: unknown[] = [
			null,
			"ok",
			[],
			{ username: "alice", is_bot: false }, // missing id
			{ id: "u-other", username: "alice", is_bot: false }, // mismatched id
			{ id: "u-bad", username: "", is_bot: false }, // empty username
			{ id: "u-bad", username: "alice", is_bot: null }, // null is_bot
			{ id: "u-bad", username: "alice", is_bot: 0 }, // numeric zero
			{ id: "u-bad", username: "alice", is_bot: "false" }, // string boolean
			{ id: "u-bad", username: "alice" }, // bare stub omitting is_bot & MM user metadata
			{
				id: "u-bad",
				username: "botstub",
				bot_description: "a bot",
				roles: "system_user",
				create_at: 1_700_000_000_000,
				delete_at: 0,
			}, // bot_description without boolean is_bot
		];
		for (const payload of badPayloads) {
			expect(parseMattermostUser(payload, "u-bad")).toBeNull();
		}

		// getUser returns unknown (`isBot: null`) with immutable userId on malformed 200 JSON
		let body: unknown = { id: "u-other", username: "spoofed", is_bot: false };
		const client = new MattermostClient({
			url: "http://mm.example.test:8065",
			token: "tok",
			fetchImpl: (async () => new Response(JSON.stringify(body), { status: 200 })) as unknown as typeof fetch,
		});
		expect(await client.getUser("u-req")).toEqual({ id: "u-req", username: "u-req", isBot: null });

		body = { id: "u-req", username: "spoofed", is_bot: 0 };
		expect(await client.getUser("u-req")).toEqual({ id: "u-req", username: "u-req", isBot: null });
	});
});
