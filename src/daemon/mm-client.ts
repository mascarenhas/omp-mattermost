// Mattermost API v4 REST + WebSocket client with primary->fallback URL failover,
// token redaction, and C1/M3 zero-loss backfill (`after` paging + anchor probe +
// separate `since` pass + bounded `before` recovery).

import { randomBytes } from "node:crypto";
import {
	FILE_ID_RE,
	isRecord,
	redactSecrets,
	sanitizeSenderName,
	type BackfillGap,
	type MattermostFileInfoRaw,
	type MattermostPostRaw,
	type WsConnectionState,
} from "../protocol.ts";
import type {
	BackfillFetchResult,
	ChannelCursorRecord,
	MattermostChannelInfo,
	MattermostClientApi,
	MattermostUserInfo,
	MattermostWsHandlers,
} from "./contracts.ts";

/**
 * Strictly validates a Mattermost `/api/v4/users/*` response before classifying `isBot`.
 *
 * Mattermost's Go `model.User` tags `IsBot bool` with `json:"is_bot,omitempty"`, so real
 * human accounts omit the `is_bot` key when `false` while always carrying `roles`,
 * `create_at > 0`, and `delete_at` (and never `bot_description`). Any explicit non-boolean
 * `is_bot` (`null`, `0`, `"false"`, etc.), missing/mismatched `id`, missing `username`,
 * `bot_description` without boolean `is_bot`, or bare stub omitting both `is_bot` and
 * Mattermost user metadata fails closed (`null`).
 */
export function parseMattermostUser(data: unknown, expectedUserId?: string): MattermostUserInfo | null {
	if (!isRecord(data)) return null;
	const id = typeof data.id === "string" ? data.id.trim() : "";
	if (!id || (expectedUserId !== undefined && id !== expectedUserId)) return null;
	const rawUsername = typeof data.username === "string" ? data.username.trim() : "";
	if (!rawUsername) return null;

	let isBot: boolean;
	if (Object.hasOwn(data, "is_bot")) {
		if (typeof data.is_bot !== "boolean") return null;
		isBot = data.is_bot;
	} else if (Object.hasOwn(data, "bot_description")) {
		return null;
	} else if (
		typeof data.roles === "string" &&
		data.roles.trim().length > 0 &&
		typeof data.create_at === "number" &&
		Number.isFinite(data.create_at) &&
		data.create_at > 0 &&
		typeof data.delete_at === "number" &&
		Number.isFinite(data.delete_at)
	) {
		isBot = false;
	} else {
		return null;
	}

	return {
		id,
		username: rawUsername,
		isBot,
	};
}

export class MattermostHttpError extends Error {
	constructor(
		readonly status: number,
		message: string,
	) {
		super(message);
		this.name = "MattermostHttpError";
	}
}

export class MattermostFileTooLargeError extends Error {
	constructor(readonly maxBytes: number) {
		super(`Mattermost file exceeds the ${maxBytes} byte download limit`);
		this.name = "MattermostFileTooLargeError";
	}
}

export interface WebSocketLike {
	readonly readyState: number;
	onopen: ((ev: unknown) => void) | null;
	onmessage: ((ev: { data: unknown }) => void) | null;
	onerror: ((ev: unknown) => void) | null;
	onclose: ((ev: { code?: number; reason?: string }) => void) | null;
	send(data: string): void;
	close(code?: number, reason?: string): void;
}

export type TimerHandle = NodeJS.Timeout;

export interface TimerAdapter {
	setTimeout(fn: () => void, ms: number): TimerHandle;
	clearTimeout(id: TimerHandle): void;
	setInterval(fn: () => void, ms: number): TimerHandle;
	clearInterval(id: TimerHandle): void;
}

export interface MattermostClientOptions {
	url: string;
	fallbackUrl?: string;
	token: string;
	wsHeartbeatMs?: number;
	wsPongTimeoutMs?: number;
	requestTimeoutMs?: number;
	/** Per-attempt deadline for file uploads and downloads. */
	transferTimeoutMs?: number;
	reconnectBaseMs?: number;
	reconnectMaxMs?: number;
	/** Initial interval (ms) between primary reachability probes while connected on a fallback URL (0 disables). */
	primaryProbeMs?: number;
	/** Maximum backoff interval (ms) between primary failback probes. */
	primaryProbeMaxMs?: number;
	backfillPerPage?: number;
	sinceCeilingTrigger?: number;
	fetchImpl?: typeof fetch;
	webSocketFactory?: (wsUrl: string) => WebSocketLike;
	timers?: TimerAdapter;
	now?: () => number;
	random?: () => number;
}

const DEFAULT_REQUEST_TIMEOUT_MS = 15_000;
const DEFAULT_TRANSFER_TIMEOUT_MS = 60_000;
const DEFAULT_WS_HEARTBEAT_MS = 30_000;
const DEFAULT_WS_PONG_TIMEOUT_MS = 15_000;
const DEFAULT_RECONNECT_BASE_MS = 1_000;
const DEFAULT_RECONNECT_MAX_MS = 30_000;
const DEFAULT_PRIMARY_PROBE_MS = 60_000;
const DEFAULT_PRIMARY_PROBE_MAX_MS = 1_800_000;
const PRIMARY_PROBE_TIMEOUT_MS = 5_000;
const BACKFILL_PER_PAGE = 200;
const BACKFILL_MAX_FORWARD_PAGES = 500;
const BACKFILL_SINCE_OVERLAP_MS = 5_000;
/** Mattermost `GetPostsSince` uses an unordered `LIMIT 1000` CTE; trigger backward scan near ceiling. */
const SINCE_CEILING_TRIGGER = 900;

const DEFAULT_TIMERS: TimerAdapter = {
	setTimeout: (fn, ms) => setTimeout(fn, ms),
	clearTimeout: id => clearTimeout(id),
	setInterval: (fn, ms) => setInterval(fn, ms),
	clearInterval: id => clearInterval(id),
};

function normalizeBaseUrl(url: string): string {
	return url.trim().replace(/\/+$/, "");
}

function toWebSocketUrl(httpUrl: string): string {
	const normalized = normalizeBaseUrl(httpUrl);
	if (normalized.startsWith("https://")) return `wss://${normalized.slice(8)}/api/v4/websocket`;
	if (normalized.startsWith("http://")) return `ws://${normalized.slice(7)}/api/v4/websocket`;
	return `${normalized}/api/v4/websocket`;
}

function comparePostsChrono(a: MattermostPostRaw, b: MattermostPostRaw): number {
	const diff = (a.create_at ?? 0) - (b.create_at ?? 0);
	if (diff !== 0) return diff;
	return a.id.localeCompare(b.id);
}

function optionalNumber(value: unknown): number | undefined {
	return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

/** Copies only known fields, dropping the bulky `mini_preview` thumbnail. */
function normalizeFileInfo(raw: unknown): MattermostFileInfoRaw | null {
	if (!isRecord(raw) || typeof raw.id !== "string" || !FILE_ID_RE.test(raw.id)) return null;
	const width = optionalNumber(raw.width);
	const height = optionalNumber(raw.height);
	return {
		id: raw.id,
		name: typeof raw.name === "string" && raw.name ? raw.name : "attachment",
		size: optionalNumber(raw.size) ?? 0,
		mime_type: typeof raw.mime_type === "string" && raw.mime_type ? raw.mime_type : "application/octet-stream",
		...(typeof raw.post_id === "string" && raw.post_id ? { post_id: raw.post_id } : {}),
		...(typeof raw.channel_id === "string" && raw.channel_id ? { channel_id: raw.channel_id } : {}),
		...(typeof raw.extension === "string" && raw.extension ? { extension: raw.extension } : {}),
		...(width ? { width } : {}),
		...(height ? { height } : {}),
		delete_at: optionalNumber(raw.delete_at) ?? 0,
	};
}

function normalizeFileInfoList(raw: unknown): MattermostFileInfoRaw[] {
	if (!Array.isArray(raw)) return [];
	return raw.map(normalizeFileInfo).filter(info => info !== null);
}

function normalizeRawPost(raw: unknown): MattermostPostRaw | null {
	if (!isRecord(raw)) return null;
	const id = typeof raw.id === "string" ? raw.id : "";
	const channelId = typeof raw.channel_id === "string" ? raw.channel_id : "";
	if (!id || !channelId) return null;
	const createAt = typeof raw.create_at === "number" && Number.isFinite(raw.create_at) ? raw.create_at : 0;
	const updateAt =
		typeof raw.update_at === "number" && Number.isFinite(raw.update_at) ? raw.update_at : createAt;
	const deleteAt = typeof raw.delete_at === "number" && Number.isFinite(raw.delete_at) ? raw.delete_at : 0;
	// Mattermost serializes "no files" as `null`; only an absent field means "not reported".
	const fileIds =
		raw.file_ids === null
			? []
			: Array.isArray(raw.file_ids)
				? raw.file_ids.filter((fid): fid is string => typeof fid === "string" && FILE_ID_RE.test(fid))
				: undefined;
	const files = isRecord(raw.metadata) ? normalizeFileInfoList(raw.metadata.files) : [];
	return {
		id,
		create_at: createAt,
		update_at: updateAt,
		delete_at: deleteAt,
		user_id: typeof raw.user_id === "string" ? raw.user_id : "",
		channel_id: channelId,
		root_id: typeof raw.root_id === "string" ? raw.root_id : "",
		message: typeof raw.message === "string" ? raw.message : "",
		type: typeof raw.type === "string" ? raw.type : "",
		...(fileIds ? { file_ids: fileIds } : {}),
		...(files.length > 0 ? { metadata: { files } } : {}),
	};
}

/**
 * #62 #1: Mattermost v4 post list responses (`after`, `before`, `since`, latest page, thread) put
 * extra thread roots and sibling replies in `posts` outside the requested page. Only `order` lists
 * the actual page items. Build pages strictly from `order` whenever `Array.isArray(data.order)`.
 */
function parsePostsListPayload(data: unknown): MattermostPostRaw[] {
	if (!isRecord(data) || !isRecord(data.posts)) return [];
	const postsMap = data.posts;
	const out: MattermostPostRaw[] = [];
	if (Array.isArray(data.order)) {
		const seen = new Set<string>();
		for (const id of data.order) {
			if (typeof id !== "string" || !id || seen.has(id)) continue;
			seen.add(id);
			const post = normalizeRawPost(postsMap[id]);
			if (post) out.push(post);
		}
	} else {
		for (const value of Object.values(postsMap)) {
			const post = normalizeRawPost(value);
			if (post) out.push(post);
		}
	}
	out.sort(comparePostsChrono);
	return out;
}

function isSystemPost(post: MattermostPostRaw): boolean {
	return Boolean(post.type && post.type.trim().length > 0);
}

function isDeletedPost(post: MattermostPostRaw): boolean {
	return Boolean(post.delete_at && post.delete_at > 0);
}

function parseWsPostPayload(raw: unknown): MattermostPostRaw | null {
	if (typeof raw === "string") {
		try {
			return normalizeRawPost(JSON.parse(raw));
		} catch {
			return null;
		}
	}
	return normalizeRawPost(raw);
}

async function readBodyCapped(res: Response, maxBytes: number): Promise<Buffer> {
	const declared = Number(res.headers.get("content-length") ?? 0);
	if (declared > maxBytes) {
		await res.body?.cancel().catch(() => {});
		throw new MattermostFileTooLargeError(maxBytes);
	}
	if (!res.body) return Buffer.alloc(0);
	const reader = res.body.getReader();
	const chunks: Uint8Array[] = [];
	let total = 0;
	for (;;) {
		const { done, value } = await reader.read();
		if (done) return Buffer.concat(chunks, total);
		total += value.byteLength;
		if (total > maxBytes) {
			await reader.cancel().catch(() => {});
			throw new MattermostFileTooLargeError(maxBytes);
		}
		chunks.push(value);
	}
}

interface RequestSpec<T> {
	method: "GET" | "POST";
	path: string;
	accept: string;
	contentType?: string;
	body?: string | FormData;
	timeoutMs: number;
	/** Reads a 2xx body; runs under the same deadline as the request itself. */
	consume: (res: Response) => Promise<T>;
}

export class MattermostClient implements MattermostClientApi {
	readonly #urls: string[];
	readonly #token: string;
	readonly #wsHeartbeatMs: number;
	readonly #wsPongTimeoutMs: number;
	readonly #requestTimeoutMs: number;
	readonly #transferTimeoutMs: number;
	readonly #reconnectBaseMs: number;
	readonly #reconnectMaxMs: number;
	readonly #primaryProbeMs: number;
	readonly #primaryProbeMaxMs: number;
	readonly #backfillPerPage: number;
	readonly #sinceCeilingTrigger: number;
	readonly #fetchImpl: typeof fetch;
	readonly #webSocketFactory: (wsUrl: string) => WebSocketLike;
	readonly #timers: TimerAdapter;
	readonly #now: () => number;
	readonly #random: () => number;

	#activeIdx = 0;
	#wsState: WsConnectionState = "disconnected";
	#handlers: MattermostWsHandlers | null = null;
	#ws: WebSocketLike | null = null;
	#wsClosed = true;
	#wsSeq = 0;
	#wsAttempt = 0;
	#wsActiveUrlIdx = 0;
	#wsDisconnectBaseIdx = 0;
	#wsAuthenticated = false;
	#pendingHelloConnectionId: string | null = null;
	#helloEmitted = false;
	#authSeq: number | null = null;
	#pendingPingSeq: number | null = null;
	#heartbeatTimer: TimerHandle | null = null;
	#pongTimer: TimerHandle | null = null;
	#reconnectTimer: TimerHandle | null = null;
	#primaryProbeTimer: TimerHandle | null = null;
	#primaryProbeAbort: AbortController | null = null;
	#primaryProbeFailCount = 0;
	#probingPrimaryFailback = false;
	#wsGeneration = 0;

	constructor(options: MattermostClientOptions) {
		const primary = normalizeBaseUrl(options.url);
		const fallback = options.fallbackUrl ? normalizeBaseUrl(options.fallbackUrl) : "";
		if (!primary) throw new Error("MattermostClient: primary url is required");
		if (!options.token.trim()) throw new Error("MattermostClient: token is required");
		this.#urls = fallback && fallback !== primary ? [primary, fallback] : [primary];
		this.#token = options.token.trim();
		this.#wsHeartbeatMs = options.wsHeartbeatMs ?? DEFAULT_WS_HEARTBEAT_MS;
		this.#wsPongTimeoutMs = options.wsPongTimeoutMs ?? DEFAULT_WS_PONG_TIMEOUT_MS;
		this.#requestTimeoutMs = options.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
		this.#transferTimeoutMs = options.transferTimeoutMs ?? DEFAULT_TRANSFER_TIMEOUT_MS;
		this.#reconnectBaseMs = options.reconnectBaseMs ?? DEFAULT_RECONNECT_BASE_MS;
		this.#reconnectMaxMs = options.reconnectMaxMs ?? DEFAULT_RECONNECT_MAX_MS;
		this.#primaryProbeMs =
			options.primaryProbeMs !== undefined && Number.isFinite(options.primaryProbeMs)
				? Math.max(0, options.primaryProbeMs)
				: DEFAULT_PRIMARY_PROBE_MS;
		this.#primaryProbeMaxMs = Math.max(
			this.#primaryProbeMs,
			options.primaryProbeMaxMs !== undefined && Number.isFinite(options.primaryProbeMaxMs)
				? Math.max(0, options.primaryProbeMaxMs)
				: DEFAULT_PRIMARY_PROBE_MAX_MS,
		);
		this.#backfillPerPage = Math.max(1, Math.min(200, options.backfillPerPage ?? BACKFILL_PER_PAGE));
		this.#sinceCeilingTrigger = Math.max(1, options.sinceCeilingTrigger ?? SINCE_CEILING_TRIGGER);
		this.#fetchImpl = options.fetchImpl ?? fetch;
		this.#webSocketFactory = options.webSocketFactory ?? (wsUrl => new WebSocket(wsUrl) as unknown as WebSocketLike);
		this.#timers = options.timers ?? DEFAULT_TIMERS;
		this.#now = options.now ?? (() => Date.now());
		this.#random = options.random ?? (() => Math.random());
	}

	get activeUrl(): string {
		return this.#urls[this.#activeIdx]!;
	}

	get usingFallback(): boolean {
		return this.#activeIdx > 0;
	}

	get wsState(): WsConnectionState {
		return this.#wsState;
	}

	#redact(text: string): string {
		return redactSecrets(text, [this.#token]);
	}

	#setWsState(state: WsConnectionState, error?: string): void {
		this.#wsState = state;
		const cleanError = error ? this.#redact(error) : undefined;
		this.#handlers?.onStateChange?.(state, this.activeUrl, this.usingFallback, cleanError);
	}

	#restRequest<T>(method: "GET" | "POST", path: string, body?: unknown): Promise<T> {
		return this.#request<T>({
			method,
			path,
			accept: "application/json",
			...(body !== undefined ? { contentType: "application/json", body: JSON.stringify(body) } : {}),
			timeoutMs: this.#requestTimeoutMs,
			consume: async res => {
				const text = await res.text();
				if (!text.trim()) return {} as T;
				return JSON.parse(text) as T;
			},
		});
	}

	async #request<T>(spec: RequestSpec<T>): Promise<T> {
		const { method, path } = spec;
		const order: number[] = [this.#activeIdx];
		for (let i = 0; i < this.#urls.length; i++) {
			if (i !== this.#activeIdx) order.push(i);
		}
		let lastError: Error | undefined;
		const cleanPath = path.replace(/^\/+/, "");

		for (const idx of order) {
			const base = this.#urls[idx]!;
			const endpoint = `${base}/api/v4/${cleanPath}`;
			const controller = new AbortController();
			const timeoutId = this.#timers.setTimeout(() => controller.abort(), spec.timeoutMs);
			try {
				const headers: Record<string, string> = {
					Authorization: `Bearer ${this.#token}`,
					Accept: spec.accept,
				};
				const init: RequestInit = {
					method,
					headers,
					signal: controller.signal,
				};
				if (spec.contentType) headers["Content-Type"] = spec.contentType;
				if (spec.body !== undefined) init.body = spec.body;
				const res = await this.#fetchImpl(endpoint, init);
				if (res.ok) {
					this.#activeIdx = idx;
					return await spec.consume(res);
				}
				const errText = this.#redact((await res.text().catch(() => "")).slice(0, 500));
				const httpErr = new MattermostHttpError(
					res.status,
					`Mattermost HTTP ${res.status} on ${method} /${cleanPath}${errText ? `: ${errText}` : ""}`,
				);
				// Never fail over to fallback URL on 4xx client/auth/not-found errors.
				if (res.status >= 400 && res.status < 500) {
					throw httpErr;
				}
				lastError = httpErr;
			} catch (err) {
				if (
					err instanceof MattermostFileTooLargeError ||
					(err instanceof MattermostHttpError && err.status >= 400 && err.status < 500)
				) {
					throw err;
				}
				const rawMsg = err instanceof Error ? err.message : String(err);
				lastError = new Error(this.#redact(`Mattermost ${method} /${cleanPath} failed: ${rawMsg}`));
			} finally {
				this.#timers.clearTimeout(timeoutId);
			}
		}

		throw lastError ?? new Error(`Mattermost ${method} /${cleanPath} failed`);
	}

	async getMe(): Promise<MattermostUserInfo> {
		const data = await this.#restRequest<unknown>("GET", "users/me");
		const parsed = parseMattermostUser(data);
		if (parsed) return parsed;
		const rec = isRecord(data) ? data : {};
		const id = typeof rec.id === "string" ? rec.id.trim() : "";
		const username = typeof rec.username === "string" ? rec.username.trim() : "";
		return {
			id,
			username,
			isBot: typeof rec.is_bot === "boolean" ? rec.is_bot : null,
		};
	}

	async getUser(userId: string): Promise<MattermostUserInfo> {
		const data = await this.#restRequest<unknown>("GET", `users/${encodeURIComponent(userId)}`);
		const parsed = parseMattermostUser(data, userId);
		if (parsed) return parsed;
		// Indeterminate or mismatched user record: fail closed to unknown (`isBot: null`)
		// using only the immutable requested userId so the caller never caches or elevates it.
		return {
			id: userId,
			username: sanitizeSenderName(userId),
			isBot: null,
		};
	}

	async getChannel(channelId: string): Promise<MattermostChannelInfo> {
		const data = await this.#restRequest<Record<string, unknown>>("GET", `channels/${encodeURIComponent(channelId)}`);
		const name = typeof data.name === "string" ? data.name : channelId;
		return {
			id: typeof data.id === "string" ? data.id : channelId,
			name,
			displayName: typeof data.display_name === "string" && data.display_name.trim() ? data.display_name : name,
			teamId: typeof data.team_id === "string" ? data.team_id : "",
		};
	}

	/** Returns null when post is hard-deleted or invalid/missing (400/404) so C1 can detect empty-200 anchors. */
	async getPost(postId: string): Promise<MattermostPostRaw | null> {
		try {
			const data = await this.#restRequest<unknown>("GET", `posts/${encodeURIComponent(postId)}`);
			return normalizeRawPost(data);
		} catch (err) {
			if (err instanceof MattermostHttpError && (err.status === 404 || err.status === 400)) {
				return null;
			}
			throw err;
		}
	}

	async #fetchPostsRaw(path: string): Promise<MattermostPostRaw[]> {
		const data = await this.#restRequest<unknown>("GET", path);
		return parsePostsListPayload(data);
	}

	async getLatestPosts(channelId: string, perPage = 60): Promise<MattermostPostRaw[]> {
		const raw = await this.#fetchPostsRaw(
			`channels/${encodeURIComponent(channelId)}/posts?per_page=${Math.max(1, Math.min(200, perPage))}`,
		);
		return raw.filter(p => !isSystemPost(p) && !isDeletedPost(p));
	}

	async getPostsAfter(channelId: string, afterPostId: string, perPage = BACKFILL_PER_PAGE): Promise<MattermostPostRaw[]> {
		const raw = await this.#fetchPostsRaw(
			`channels/${encodeURIComponent(channelId)}/posts?after=${encodeURIComponent(afterPostId)}&per_page=${Math.max(1, Math.min(200, perPage))}`,
		);
		return raw.filter(p => !isSystemPost(p) && !isDeletedPost(p));
	}

	async getPostsBefore(channelId: string, beforePostId: string, perPage = BACKFILL_PER_PAGE): Promise<MattermostPostRaw[]> {
		const raw = await this.#fetchPostsRaw(
			`channels/${encodeURIComponent(channelId)}/posts?before=${encodeURIComponent(beforePostId)}&per_page=${Math.max(1, Math.min(200, perPage))}`,
		);
		return raw.filter(p => !isSystemPost(p) && !isDeletedPost(p));
	}

	/** Standalone `since` endpoint — NEVER combined with `after`, `before`, `page`, or `per_page`. */
	async getPostsSince(channelId: string, sinceMs: number): Promise<MattermostPostRaw[]> {
		const safeSince = Math.max(0, Math.floor(sinceMs));
		const raw = await this.#fetchPostsRaw(
			`channels/${encodeURIComponent(channelId)}/posts?since=${safeSince}`,
		);
		return raw.filter(p => !isSystemPost(p));
	}

	async getThread(rootId: string): Promise<MattermostPostRaw[]> {
		const raw = await this.#fetchPostsRaw(`posts/${encodeURIComponent(rootId)}/thread`);
		return raw.filter(p => !isSystemPost(p) && !isDeletedPost(p));
	}

	async createPost(
		channelId: string,
		message: string,
		rootId?: string,
		pendingPostId?: string,
		fileIds?: readonly string[],
	): Promise<MattermostPostRaw> {
		// #62 #3: Attach one stable `pending_post_id` across primary & fallback attempts so
		// Mattermost's 30 s server-side deduplication prevents duplicate posts on dropped replies.
		const dedupId = pendingPostId?.trim() || `omp:${this.#now()}:${randomBytes(6).toString("hex")}`;
		const payload: Record<string, string | readonly string[]> = {
			channel_id: channelId,
			message,
			pending_post_id: dedupId,
		};
		if (rootId && rootId.trim()) {
			payload.root_id = rootId.trim();
		}
		if (fileIds && fileIds.length > 0) payload.file_ids = fileIds;
		const data = await this.#restRequest<unknown>("POST", "posts", payload);
		const parsed = normalizeRawPost(data);
		if (!parsed) throw new Error("Mattermost POST /posts returned malformed post object");
		return parsed;
	}

	async getFileInfo(fileId: string): Promise<MattermostFileInfoRaw | null> {
		try {
			return normalizeFileInfo(await this.#restRequest<unknown>("GET", `files/${encodeURIComponent(fileId)}/info`));
		} catch (err) {
			if (err instanceof MattermostHttpError && (err.status === 404 || err.status === 400)) return null;
			throw err;
		}
	}

	async getPostFilesInfo(postId: string): Promise<MattermostFileInfoRaw[]> {
		try {
			return normalizeFileInfoList(
				await this.#restRequest<unknown>("GET", `posts/${encodeURIComponent(postId)}/files/info`),
			);
		} catch (err) {
			if (err instanceof MattermostHttpError && (err.status === 404 || err.status === 400)) return [];
			throw err;
		}
	}

	async uploadFile(
		channelId: string,
		filename: string,
		bytes: Uint8Array<ArrayBuffer>,
		mimeType: string,
	): Promise<MattermostFileInfoRaw> {
		const form = new FormData();
		// Mattermost parses the multipart stream in order and needs the channel before the file.
		form.append("channel_id", channelId);
		form.append("files", new Blob([bytes], { type: mimeType }), filename);
		const data = await this.#request<unknown>({
			method: "POST",
			path: "files",
			accept: "application/json",
			body: form,
			timeoutMs: this.#transferTimeoutMs,
			consume: res => res.json(),
		});
		const info = isRecord(data) ? normalizeFileInfoList(data.file_infos)[0] : undefined;
		if (!info) throw new Error("Mattermost POST /files returned no file info");
		return info;
	}

	downloadFile(fileId: string, maxBytes: number): Promise<Buffer> {
		return this.#request({
			method: "GET",
			path: `files/${encodeURIComponent(fileId)}`,
			accept: "*/*",
			timeoutMs: this.#transferTimeoutMs,
			consume: res => readBodyCapped(res, maxBytes),
		});
	}

	/**
	 * C1/M3 channel backfill:
	 * 1. Page forward with `after=<lastPostId>&per_page=200` (never combined with `since`).
	 * 2. If `after` returns 0 rows, probe `getPost(lastPostId)` to catch hard-deleted empty-200 anchors.
	 * 3. Run standalone `since=max(0, lastUpdateAt - 5000)` to sync edits/deletes AND capture unseen posts
	 *    passing `create_at >= lastCreateAt - 5000` (catches same-ms ties skipped by `CreateAt >`).
	 * 4. If `after` errored, anchor was hard-deleted/missing, or `since` approached its 1000-row unordered
	 *    CTE limit (>=900 rows), page backward from newest via `before` up to `maxBackwardPages`.
	 *    If the backward bound is hit before reaching the cutoff or a known post, record a `BackfillGap`
	 *    and do NOT advance the cursor as if caught up.
	 */
	async fetchChannelBackfill(
		channelId: string,
		cursor: ChannelCursorRecord,
		options?: { maxBackwardPages?: number; knownPostIds?: ReadonlySet<string> },
	): Promise<BackfillFetchResult> {
		const maxBackwardPages = Math.max(1, options?.maxBackwardPages ?? 25);
		const knownPostIds = options?.knownPostIds ?? new Set<string>();
		const encodedCh = encodeURIComponent(channelId);
		const cutoffCreateAt = Math.max(0, cursor.lastCreateAt - BACKFILL_SINCE_OVERLAP_MS);
		const sinceBase = cursor.lastUpdateAt > 0 ? cursor.lastUpdateAt : cursor.lastCreateAt;
		const sinceMs = Math.max(0, sinceBase - BACKFILL_SINCE_OVERLAP_MS);

		const existingGap = cursor.gap;
		const newPostsMap = new Map<string, MattermostPostRaw>();
		const editedPostsMap = new Map<string, MattermostPostRaw>();
		const deletedPostsMap = new Map<string, MattermostPostRaw>();

		let needBackwardRecovery = existingGap !== null;
		let recoveryReason = existingGap ? "resuming-gap" : "";
		let anchorMissing = existingGap !== null;
		let afterReturnedAny = false;
		let newestObservedPost: MattermostPostRaw | null =
			existingGap?.highWaterPostId && existingGap.highWaterCreateAt !== undefined
				? {
						id: existingGap.highWaterPostId,
						create_at: existingGap.highWaterCreateAt,
						update_at: existingGap.highWaterCreateAt,
						user_id: "",
						channel_id: channelId,
					}
				: null;
		let maxCreateAt = Math.max(cursor.lastCreateAt, existingGap?.highWaterCreateAt ?? 0);
		let maxUpdateAt = Math.max(cursor.lastUpdateAt || cursor.lastCreateAt, existingGap?.highWaterCreateAt ?? 0);

		const observePostCursor = (post: MattermostPostRaw): void => {
			if (post.update_at > maxUpdateAt) maxUpdateAt = post.update_at;
			if (post.create_at > maxCreateAt) maxCreateAt = post.create_at;
			if (!newestObservedPost || comparePostsChrono(post, newestObservedPost) > 0) {
				newestObservedPost = post;
			}
		};

		const classifyPost = (post: MattermostPostRaw, allowUnseenBeforeCutoff: boolean): void => {
			if (isSystemPost(post)) return;
			if (isDeletedPost(post)) {
				deletedPostsMap.set(post.id, post);
				newPostsMap.delete(post.id);
				editedPostsMap.delete(post.id);
				return;
			}
			const isKnown = knownPostIds.has(post.id) || (cursor.lastPostId !== null && post.id === cursor.lastPostId);
			if (isKnown) {
				editedPostsMap.set(post.id, post);
				return;
			}
			if (allowUnseenBeforeCutoff || post.create_at >= cutoffCreateAt) {
				newPostsMap.set(post.id, post);
			}
		};

		// Step 1: Forward `after` paging (NEVER combined with `since`).
		// When resuming an existing gap that recorded a high-water post, also catch up forward from that high-water post!
		const forwardStartAnchor = existingGap?.highWaterPostId ?? cursor.lastPostId;
		if (forwardStartAnchor) {
			let anchor = forwardStartAnchor;
			const visitedAnchors = new Set<string>([anchor]);
			for (let page = 0; page < BACKFILL_MAX_FORWARD_PAGES; page++) {
				let rawPage: MattermostPostRaw[];
				try {
					rawPage = await this.#fetchPostsRaw(
						`channels/${encodedCh}/posts?after=${encodeURIComponent(anchor)}&per_page=${this.#backfillPerPage}`,
					);
				} catch (err) {
					if (err instanceof MattermostHttpError && (err.status === 400 || err.status === 404)) {
						needBackwardRecovery = true;
						anchorMissing = true;
						recoveryReason = recoveryReason ? `${recoveryReason}+after-http-${err.status}` : `after-http-${err.status}`;
						break;
					}
					throw err;
				}
				const fresh = rawPage.filter(p => p.id !== anchor);
				if (fresh.length === 0) break;
				afterReturnedAny = true;
				for (const post of fresh) {
					observePostCursor(post);
					classifyPost(post, true);
				}
				const newestInPage = fresh[fresh.length - 1]!;
				if (rawPage.length < this.#backfillPerPage || visitedAnchors.has(newestInPage.id)) break;
				visitedAnchors.add(newestInPage.id);
				anchor = newestInPage.id;
			}
		} else {
			needBackwardRecovery = true;
			anchorMissing = true;
			recoveryReason = "missing-anchor-id";
		}

		// Step 2 (C1): Detect hard-deleted anchor returning an empty 200.
		if (cursor.lastPostId && !afterReturnedAny && !needBackwardRecovery) {
			const probed = await this.getPost(cursor.lastPostId);
			if (probed === null) {
				needBackwardRecovery = true;
				anchorMissing = true;
				recoveryReason = "anchor-hard-deleted";
			}
		}

		// Step 3 (C1): Standalone `since` pass (edits/deletes + same-ms unseen ties).
		const sinceRaw = await this.#fetchPostsRaw(`channels/${encodedCh}/posts?since=${sinceMs}`);
		if (sinceRaw.length >= this.#sinceCeilingTrigger) {
			needBackwardRecovery = true;
			recoveryReason = recoveryReason ? `${recoveryReason}+since-ceiling` : "since-ceiling";
		}
		for (const post of sinceRaw) {
			if (post.update_at > maxUpdateAt) maxUpdateAt = post.update_at;
			if (!isSystemPost(post)) {
				if (isDeletedPost(post)) {
					deletedPostsMap.set(post.id, post);
					newPostsMap.delete(post.id);
					editedPostsMap.delete(post.id);
				} else {
					const isKnown = knownPostIds.has(post.id) || (cursor.lastPostId !== null && post.id === cursor.lastPostId);
					if (isKnown) {
						editedPostsMap.set(post.id, post);
					} else if (post.create_at >= cutoffCreateAt) {
						observePostCursor(post);
						const existing = newPostsMap.get(post.id);
						if (!existing || post.update_at > existing.update_at) {
							newPostsMap.set(post.id, post);
						}
					}
				}
			}
		}

		// Step 4 (C1 + #62 #6 + #66): Bounded, resumable backward `before` recovery.
		// Stops ONLY on cutoff time (never early on a known/live-arrived post!) and saves
		// `resumeBeforePostId` + high-water mark so large outages close cleanly across attempts.
		let gap: BackfillGap | null = null;
		if (needBackwardRecovery) {
			let reachedCutoff = false;
			let pagesFetched = 0;
			let oldestObservedCreateAt = existingGap?.toCreateAt ?? Number.POSITIVE_INFINITY;
			let beforeAnchor: string | null = existingGap?.resumeBeforePostId ?? null;
			let resumingSavedAnchor = beforeAnchor !== null;
			const visitedBefore = new Set<string>();

			while (!reachedCutoff && pagesFetched < maxBackwardPages) {
				let rawPage: MattermostPostRaw[];
				if (beforeAnchor === null) {
					rawPage = await this.#fetchPostsRaw(`channels/${encodedCh}/posts?per_page=${this.#backfillPerPage}`);
				} else {
					if (visitedBefore.has(beforeAnchor)) {
						reachedCutoff = true;
						break;
					}
					visitedBefore.add(beforeAnchor);
					rawPage = await this.#fetchPostsRaw(
						`channels/${encodedCh}/posts?before=${encodeURIComponent(beforeAnchor)}&per_page=${this.#backfillPerPage}`,
					);
					if (rawPage.length === 0 && resumingSavedAnchor) {
						// Saved resume anchor may have been hard-deleted between attempts; probe and restart from latest if gone.
						const resumeAlive = await this.getPost(beforeAnchor);
						resumingSavedAnchor = false;
						if (resumeAlive === null) {
							beforeAnchor = null;
							continue;
						}
					}
				}
				resumingSavedAnchor = false;
				pagesFetched++;

				if (rawPage.length === 0) {
					reachedCutoff = true;
					break;
				}

				for (const post of rawPage) {
					if (post.create_at < oldestObservedCreateAt) {
						oldestObservedCreateAt = post.create_at;
					}
					observePostCursor(post);
					if (isSystemPost(post)) continue;
					if (isDeletedPost(post)) {
						deletedPostsMap.set(post.id, post);
						newPostsMap.delete(post.id);
						editedPostsMap.delete(post.id);
						continue;
					}
					const isKnown = knownPostIds.has(post.id) || (cursor.lastPostId !== null && post.id === cursor.lastPostId);
					if (isKnown) {
						// #62 #6: NEVER stop backward recovery early on a known/live-arrived post; only update edits!
						editedPostsMap.set(post.id, post);
					} else if (post.create_at >= cutoffCreateAt) {
						newPostsMap.set(post.id, post);
					} else {
						reachedCutoff = true;
					}
				}

				const oldestInPage = rawPage[0]!;
				beforeAnchor = oldestInPage.id;

				if (rawPage.length < this.#backfillPerPage || oldestObservedCreateAt <= cutoffCreateAt) {
					reachedCutoff = true;
				}
			}

			if (!reachedCutoff) {
				const latestObserved = newestObservedPost as MattermostPostRaw | null;
				gap = {
					fromCreateAt: cursor.lastCreateAt,
					toCreateAt: Number.isFinite(oldestObservedCreateAt) ? oldestObservedCreateAt : this.#now(),
					detectedAt: existingGap?.detectedAt ?? this.#now(),
					reason: `Backward recovery hit ${maxBackwardPages}-page limit (${recoveryReason || "recovery"}) before reaching cursor cutoff`,
					...(beforeAnchor ? { resumeBeforePostId: beforeAnchor } : {}),
					...(latestObserved
						? { highWaterPostId: latestObserved.id, highWaterCreateAt: latestObserved.create_at }
						: {}),
				};
			}
		}

		const newPosts = [...newPostsMap.values()].sort(comparePostsChrono);
		const editedPosts = [...editedPostsMap.values()].sort(comparePostsChrono);
		const deletedPosts = [...deletedPostsMap.values()].sort(comparePostsChrono);

		// #23 item 3 & #62 #6: While a gap remains unclosed, preserve `cursor.lastPostId`/`lastCreateAt`
		// and record the resumable gap (with `resumeBeforePostId` + high-water mark).
		if (gap !== null) {
			return {
				newPosts,
				editedPosts,
				deletedPosts,
				nextLastPostId: cursor.lastPostId,
				nextLastCreateAt: cursor.lastCreateAt,
				nextLastUpdateAt: cursor.lastUpdateAt || cursor.lastCreateAt,
				gap,
			};
		}

		let nextLastPostId = cursor.lastPostId;
		const latest = newestObservedPost as MattermostPostRaw | null;
		if (latest) {
			if (
				anchorMissing ||
				!cursor.lastPostId ||
				latest.create_at > cursor.lastCreateAt ||
				(latest.create_at === cursor.lastCreateAt && latest.id.localeCompare(cursor.lastPostId) > 0)
			) {
				nextLastPostId = latest.id;
			}
		} else if (anchorMissing) {
			nextLastPostId = null;
		}

		return {
			newPosts,
			editedPosts,
			deletedPosts,
			nextLastPostId,
			nextLastCreateAt: maxCreateAt,
			nextLastUpdateAt: maxUpdateAt,
			gap: null,
		};
	}

	connectWs(handlers: MattermostWsHandlers): void {
		this.#handlers = handlers;
		this.#wsClosed = false;
		this.#wsAttempt = 0;
		this.#wsDisconnectBaseIdx = 0;
		this.#primaryProbeFailCount = 0;
		this.#probingPrimaryFailback = false;
		this.#openWs(true);
	}

	reconnectWs(): void {
		if (!this.#handlers) return;
		this.#wsClosed = false;
		this.#wsAttempt = 0;
		this.#wsDisconnectBaseIdx = 0;
		this.#primaryProbeFailCount = 0;
		this.#probingPrimaryFailback = false;
		this.#teardownSocketOnly();
		this.#clearReconnectTimer();
		this.#openWs(true);
	}

	close(): void {
		this.#wsClosed = true;
		this.#wsGeneration++;
		this.#probingPrimaryFailback = false;
		this.#clearReconnectTimer();
		this.#teardownSocketOnly();
		this.#setWsState("disconnected");
	}

	#clearHeartbeatTimers(): void {
		if (this.#heartbeatTimer !== null) {
			this.#timers.clearInterval(this.#heartbeatTimer);
			this.#heartbeatTimer = null;
		}
		if (this.#pongTimer !== null) {
			this.#timers.clearTimeout(this.#pongTimer);
			this.#pongTimer = null;
		}
		this.#pendingPingSeq = null;
	}

	#clearReconnectTimer(): void {
		if (this.#reconnectTimer !== null) {
			this.#timers.clearTimeout(this.#reconnectTimer);
			this.#reconnectTimer = null;
		}
	}

	#clearPrimaryProbe(): void {
		if (this.#primaryProbeTimer !== null) {
			this.#timers.clearTimeout(this.#primaryProbeTimer);
			this.#primaryProbeTimer = null;
		}
		if (this.#primaryProbeAbort !== null) {
			const controller = this.#primaryProbeAbort;
			this.#primaryProbeAbort = null;
			try {
				controller.abort();
			} catch {}
		}
	}

	#teardownSocketOnly(): void {
		this.#clearHeartbeatTimers();
		this.#clearPrimaryProbe();
		this.#wsAuthenticated = false;
		this.#pendingHelloConnectionId = null;
		this.#helloEmitted = false;
		this.#authSeq = null;
		const socket = this.#ws;
		this.#ws = null;
		if (socket) {
			socket.onopen = null;
			socket.onmessage = null;
			socket.onerror = null;
			socket.onclose = null;
			try {
				socket.close();
			} catch {}
		}
	}

	#openWs(tryPrimaryFirst: boolean): void {
		if (this.#wsClosed) return;
		this.#clearReconnectTimer();
		this.#teardownSocketOnly();

		if (tryPrimaryFirst || this.#urls.length <= 1) {
			this.#wsActiveUrlIdx = 0;
			this.#wsDisconnectBaseIdx = 0;
		} else {
			this.#wsActiveUrlIdx = (this.#wsDisconnectBaseIdx + this.#wsAttempt) % this.#urls.length;
		}

		this.#activeIdx = this.#wsActiveUrlIdx;
		const targetHttpUrl = this.#urls[this.#wsActiveUrlIdx]!;
		const wsUrl = toWebSocketUrl(targetHttpUrl);
		const gen = ++this.#wsGeneration;

		this.#setWsState("connecting");

		let ws: WebSocketLike;
		try {
			ws = this.#webSocketFactory(wsUrl);
		} catch (err) {
			const msg = err instanceof Error ? err.message : String(err);
			this.#handleSocketDrop(gen, `WebSocket constructor failed: ${msg}`);
			return;
		}
		this.#ws = ws;

		ws.onopen = () => {
			if (gen !== this.#wsGeneration || this.#wsClosed) return;
			this.#setWsState("authenticating");
			const seq = ++this.#wsSeq;
			this.#authSeq = seq;
			try {
				ws.send(
					JSON.stringify({
						seq,
						action: "authentication_challenge",
						data: { token: this.#token },
					}),
				);
			} catch (err) {
				const msg = err instanceof Error ? err.message : String(err);
				this.#handleSocketDrop(gen, `authentication_challenge send failed: ${msg}`);
				return;
			}
			this.#pongTimer = this.#timers.setTimeout(() => {
				if (gen !== this.#wsGeneration || this.#wsAuthenticated) return;
				this.#handleSocketDrop(gen, "WebSocket authentication timeout");
			}, this.#wsPongTimeoutMs);
		};

		ws.onmessage = ev => {
			if (gen !== this.#wsGeneration || this.#wsClosed) return;
			this.#handleWsMessage(gen, ev.data);
		};

		ws.onerror = ev => {
			if (gen !== this.#wsGeneration || this.#wsClosed) return;
			const msg = isRecord(ev) && typeof ev.message === "string" ? ev.message : "WebSocket transport error";
			this.#setWsState("error", msg);
		};

		ws.onclose = ev => {
			if (gen !== this.#wsGeneration) return;
			const reason = ev?.reason ? `close(${ev.code ?? 0}): ${ev.reason}` : `close(${ev?.code ?? 0})`;
			this.#handleSocketDrop(gen, reason);
		};
	}

	#handleWsMessage(gen: number, rawData: unknown): void {
		const text = typeof rawData === "string" ? rawData : String(rawData ?? "");
		let msg: unknown;
		try {
			msg = JSON.parse(text);
		} catch {
			return;
		}
		if (!isRecord(msg)) return;

		if (typeof msg.seq_reply === "number") {
			if (this.#authSeq !== null && msg.seq_reply === this.#authSeq) {
				this.#authSeq = null;
				if (this.#pongTimer !== null) {
					this.#timers.clearTimeout(this.#pongTimer);
					this.#pongTimer = null;
				}
				if (msg.status === "OK") {
					this.#wsAuthenticated = true;
					this.#wsAttempt = 0;
					this.#activeIdx = this.#wsActiveUrlIdx;
					this.#wsDisconnectBaseIdx = this.#wsActiveUrlIdx;
					this.#startHeartbeat(gen);
					if (this.#pendingHelloConnectionId !== null && !this.#helloEmitted) {
						const connId = this.#pendingHelloConnectionId;
						this.#pendingHelloConnectionId = null;
						this.#completeWsHandshake(gen, connId);
					}
				} else {
					const errText = isRecord(msg.error) && typeof msg.error.message === "string"
						? msg.error.message
						: "authentication_challenge rejected";
					this.#setWsState("error", errText);
					this.#handleSocketDrop(gen, `auth rejected: ${errText}`);
				}
				return;
			}
			if (this.#pendingPingSeq !== null && msg.seq_reply === this.#pendingPingSeq) {
				this.#pendingPingSeq = null;
				if (this.#pongTimer !== null) {
					this.#timers.clearTimeout(this.#pongTimer);
					this.#pongTimer = null;
				}
			}
			return;
		}

		const event = typeof msg.event === "string" ? msg.event : "";
		const data = isRecord(msg.data) ? msg.data : {};
		const broadcast = isRecord(msg.broadcast) ? msg.broadcast : {};
		const channelId =
			(typeof broadcast.channel_id === "string" && broadcast.channel_id) ||
			(typeof data.channel_id === "string" && data.channel_id) ||
			"";

		switch (event) {
			case "hello": {
				const connId = typeof data.connection_id === "string" ? data.connection_id : "";
				if (this.#wsAuthenticated) {
					if (!this.#helloEmitted) {
						this.#completeWsHandshake(gen, connId);
					}
				} else {
					this.#pendingHelloConnectionId = connId;
				}
				break;
			}
			case "posted": {
				const post = parseWsPostPayload(data.post);
				if (!post || isSystemPost(post)) return;
				const senderName = typeof data.sender_name === "string" ? data.sender_name.replace(/^@/, "") : undefined;
				this.#handlers?.onPosted?.(post, post.channel_id || channelId, senderName);
				break;
			}
			case "post_edited": {
				const post = parseWsPostPayload(data.post);
				if (!post || isSystemPost(post)) return;
				this.#handlers?.onPostEdited?.(post, post.channel_id || channelId);
				break;
			}
			case "post_deleted": {
				const post = parseWsPostPayload(data.post);
				if (!post || isSystemPost(post)) return;
				this.#handlers?.onPostDeleted?.(post, post.channel_id || channelId);
				break;
			}
			default:
				break;
		}
	}

	#startHeartbeat(gen: number): void {
		this.#clearHeartbeatTimers();
		this.#heartbeatTimer = this.#timers.setInterval(() => {
			if (gen !== this.#wsGeneration || this.#wsClosed || !this.#ws) return;
			if (this.#pendingPingSeq !== null) return;
			const seq = ++this.#wsSeq;
			this.#pendingPingSeq = seq;
			try {
				this.#ws.send(JSON.stringify({ seq, action: "ping" }));
			} catch (err) {
				const msg = err instanceof Error ? err.message : String(err);
				this.#handleSocketDrop(gen, `WS ping send failed: ${msg}`);
				return;
			}
			this.#pongTimer = this.#timers.setTimeout(() => {
				if (gen !== this.#wsGeneration || this.#pendingPingSeq !== seq) return;
				this.#handleSocketDrop(gen, "WebSocket ping/pong watchdog timeout");
			}, this.#wsPongTimeoutMs);
		}, this.#wsHeartbeatMs);
	}

	#completeWsHandshake(gen: number, connId: string): void {
		if (gen !== this.#wsGeneration || this.#wsClosed || this.#helloEmitted) return;
		this.#helloEmitted = true;
		this.#activeIdx = this.#wsActiveUrlIdx;
		this.#wsDisconnectBaseIdx = this.#wsActiveUrlIdx;
		if (this.#wsActiveUrlIdx === 0) {
			this.#probingPrimaryFailback = false;
			this.#primaryProbeFailCount = 0;
			this.#clearPrimaryProbe();
		} else {
			this.#probingPrimaryFailback = false;
		}
		this.#setWsState("connected");
		this.#handlers?.onHello?.(connId, this.activeUrl);
		if (gen === this.#wsGeneration && !this.#wsClosed && this.#wsAuthenticated && this.#wsActiveUrlIdx > 0) {
			this.#schedulePrimaryProbe(gen);
		}
	}

	#schedulePrimaryProbe(gen: number): void {
		this.#clearPrimaryProbe();
		if (
			gen !== this.#wsGeneration ||
			this.#wsClosed ||
			!this.#wsAuthenticated ||
			this.#wsActiveUrlIdx === 0 ||
			this.#urls.length <= 1 ||
			this.#primaryProbeMs <= 0
		) {
			return;
		}
		const delayMs = Math.min(
			this.#primaryProbeMaxMs,
			this.#primaryProbeMs * 2 ** Math.min(this.#primaryProbeFailCount, 10),
		);
		this.#primaryProbeTimer = this.#timers.setTimeout(() => {
			this.#primaryProbeTimer = null;
			void this.#probePrimary(gen);
		}, delayMs);
	}

	async #probePrimary(gen: number): Promise<void> {
		if (
			gen !== this.#wsGeneration ||
			this.#wsClosed ||
			!this.#wsAuthenticated ||
			this.#wsActiveUrlIdx === 0 ||
			this.#urls.length <= 1
		) {
			return;
		}
		const primary = this.#urls[0]!;
		const controller = new AbortController();
		this.#primaryProbeAbort = controller;
		const timeoutMs = Math.min(this.#requestTimeoutMs, PRIMARY_PROBE_TIMEOUT_MS);
		const timeoutId = this.#timers.setTimeout(() => controller.abort(), timeoutMs);
		let healthy = false;
		try {
			const res = await this.#fetchImpl(`${primary}/api/v4/users/me`, {
				method: "GET",
				headers: {
					Authorization: `Bearer ${this.#token}`,
					Accept: "application/json",
				},
				signal: controller.signal,
			});
			if (res.ok) {
				const text = await res.text();
				const parsed = text.trim() ? parseMattermostUser(JSON.parse(text)) : null;
				healthy = parsed !== null;
			} else {
				await res.body?.cancel?.().catch(() => {});
			}
		} catch {
			healthy = false;
		} finally {
			this.#timers.clearTimeout(timeoutId);
			if (this.#primaryProbeAbort === controller) {
				this.#primaryProbeAbort = null;
			}
		}

		if (
			gen !== this.#wsGeneration ||
			this.#wsClosed ||
			!this.#wsAuthenticated ||
			this.#wsActiveUrlIdx === 0
		) {
			return;
		}

		if (healthy) {
			this.#probingPrimaryFailback = true;
			this.#wsAttempt = 0;
			this.#openWs(true);
		} else {
			this.#primaryProbeFailCount++;
			this.#schedulePrimaryProbe(gen);
		}
	}

	#handleSocketDrop(gen: number, reason: string): void {
		if (gen !== this.#wsGeneration) return;
		this.#wsGeneration++;
		if (this.#probingPrimaryFailback) {
			this.#probingPrimaryFailback = false;
			this.#primaryProbeFailCount++;
		}
		this.#teardownSocketOnly();
		const cleanReason = this.#redact(reason);
		this.#handlers?.onDisconnect?.(cleanReason);
		if (this.#wsClosed) {
			this.#setWsState("disconnected");
			return;
		}
		this.#setWsState("disconnected", cleanReason);
		const expDelay = Math.min(this.#reconnectMaxMs, this.#reconnectBaseMs * 2 ** Math.min(this.#wsAttempt, 10));
		const jitter = 0.8 + this.#random() * 0.4;
		const delayMs = Math.max(10, Math.round(expDelay * jitter));
		this.#wsAttempt++;
		this.#reconnectTimer = this.#timers.setTimeout(() => {
			this.#reconnectTimer = null;
			if (!this.#wsClosed) {
				this.#openWs(false);
			}
		}, delayMs);
	}
}
