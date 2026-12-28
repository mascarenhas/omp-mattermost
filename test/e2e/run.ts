#!/usr/bin/env bun
// Hermetic end-to-end suite against the REAL compiled `omp` (19.8.15) binary, a live
// `omp-mattermostd` daemon process, a mock Mattermost HTTP+WS server, and a scripted mock LLM.
//
// Runs strictly with isolated throwaway HOME + PI_CODING_AGENT_DIR (cleaned up in `finally`)
// and verifies `~/.omp/agent/terminal-sessions/` is completely untouched.
// Usage: `bun test/e2e/run.ts [scenario ids...] [--keep]`

import { type ChildProcess, spawn } from "node:child_process";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { homedir, tmpdir } from "node:os";
import { join } from "node:path";
import { resolveOmpBin, stripNodeModulesBins } from "../../scripts/omp-bin.ts";
import { OWNED_TOOL_NAMES, SUPPORTED_HOST } from "../../src/env.ts";
import { DaemonIpcClient } from "../../src/extension/ipc-client.ts";
import type { MattermostFileInfoRaw, MattermostPostRaw, StatusOkData } from "../../src/protocol.ts";
import { MockLlm, type Script, tool, type WireRequest } from "./mock-llm.ts";

const REPO = join(import.meta.dir, "..", "..");
const PROVIDER = join(import.meta.dir, "provider.ts");
const DAEMON_MAIN = join(REPO, "src", "daemon", "main.ts");
const OMP_BIN = resolveOmpBin();
const CANARY_TOKEN = "MM_CANARY_TOKEN_DO_NOT_LEAK_948271";

// ============================================================================
// Mock Mattermost HTTP v4 + WebSocket Server
// ============================================================================

interface MockMmUser {
	id: string;
	username: string;
	is_bot: boolean;
}

interface MockMmFile {
	info: MattermostFileInfoRaw;
	bytes: Uint8Array<ArrayBuffer>;
}

class MockMattermostServer {
	readonly channelId = "ch-mural-e2e";
	readonly teamId = "team-e2e";
	readonly boardRootId = "root-shared-e2e";
	readonly users = new Map<string, MockMmUser>([
		["u-vega", { id: "u-vega", username: "vega", is_bot: true }],
		["u-alice", { id: "u-alice", username: "alice", is_bot: false }],
		["u-codex", { id: "u-codex", username: "codex", is_bot: true }],
	]);
	readonly posts: MattermostPostRaw[] = [];
	readonly createdPosts: MattermostPostRaw[] = [];
	readonly files = new Map<string, MockMmFile>();
	/** Files received through `POST /api/v4/files`, in order. */
	readonly uploads: MockMmFile[] = [];
	#seq = 1;
	#postSeq = 1;
	#server: Bun.Server<{ authed: boolean }> | undefined;
	readonly #wsClients = new Set<Bun.ServerWebSocket<{ authed: boolean }>>();

	get port(): number {
		return this.#server?.port ?? 0;
	}

	get url(): string {
		return `http://127.0.0.1:${this.port}`;
	}

	get authedWsCount(): number {
		let count = 0;
		for (const ws of this.#wsClients) {
			if (ws.data.authed) count++;
		}
		return count;
	}

	start(): number {
		this.#server = Bun.serve<{ authed: boolean }>({
			hostname: "127.0.0.1",
			port: 0,
			fetch: (req, server) => this.#handleHttp(req, server),
			websocket: {
				open: ws => {
					this.#wsClients.add(ws);
				},
				close: ws => {
					this.#wsClients.delete(ws);
				},
				message: (ws, raw) => {
					const text = typeof raw === "string" ? raw : Buffer.from(raw).toString("utf8");
					let msg: { seq?: number; action?: string; data?: { token?: string } };
					try {
						msg = JSON.parse(text);
					} catch {
						return;
					}
					if (msg.action === "authentication_challenge") {
						if (msg.data?.token === CANARY_TOKEN) {
							ws.data.authed = true;
							ws.send(JSON.stringify({ status: "OK", seq_reply: msg.seq ?? 1 }));
							ws.send(
								JSON.stringify({
									event: "hello",
									data: { server_version: "10.0.0", connection_id: "conn-e2e-1" },
									seq: this.#seq++,
								}),
							);
						} else {
							ws.send(JSON.stringify({ status: "FAIL", seq_reply: msg.seq ?? 1, error: { message: "bad token" } }));
							ws.close(1008, "unauthorized");
						}
						return;
					}
					if (msg.action === "ping") {
						ws.send(JSON.stringify({ status: "OK", seq_reply: msg.seq ?? 1, data: { text: "pong" } }));
					}
				},
			},
		});
		return this.port;
	}

	stop(): void {
		for (const ws of this.#wsClients) {
			try {
				ws.close();
			} catch {}
		}
		this.#wsClients.clear();
		this.#server?.stop(true);
	}

	addFile(userId: string, name: string, mimeType: string, bytes: Uint8Array<ArrayBuffer>): MockMmFile {
		const id = `mmfile${this.files.size + 1}`;
		const file: MockMmFile = {
			info: {
				id,
				user_id: userId,
				channel_id: this.channelId,
				create_at: Date.now(),
				name,
				extension: name.split(".").at(-1) ?? "",
				size: bytes.byteLength,
				mime_type: mimeType,
			},
			bytes,
		};
		this.files.set(id, file);
		return file;
	}

	#filesInfo(post: MattermostPostRaw): MattermostFileInfoRaw[] {
		return (post.file_ids ?? []).flatMap(id => this.files.get(id)?.info ?? []);
	}

	/** REST responses embed file metadata; like the real server, the WebSocket `posted` event does not. */
	#restPost(post: MattermostPostRaw): MattermostPostRaw {
		return post.file_ids?.length ? { ...post, metadata: { files: this.#filesInfo(post) } } : post;
	}

	addPost(opts: {
		userId: string;
		message: string;
		rootId?: string;
		createAt?: number;
		emitWs?: boolean;
		fileIds?: string[];
	}): MattermostPostRaw {
		const now = opts.createAt ?? Date.now() + this.#postSeq;
		const post: MattermostPostRaw = {
			id: `mm-post-${this.#postSeq++}`,
			create_at: now,
			update_at: now,
			delete_at: 0,
			user_id: opts.userId,
			channel_id: this.channelId,
			root_id: opts.rootId ?? "",
			message: opts.message,
			type: "",
			...(opts.fileIds?.length ? { file_ids: opts.fileIds } : {}),
		};
		for (const id of opts.fileIds ?? []) {
			const file = this.files.get(id);
			if (file) file.info.post_id = post.id;
		}
		this.posts.push(post);
		if (opts.emitWs) {
			const sender = this.users.get(opts.userId)?.username ?? "unknown";
			const payload = JSON.stringify({
				event: "posted",
				data: {
					channel_display_name: "Mural",
					channel_name: "mural",
					channel_type: "O",
					post: JSON.stringify(post),
					sender_name: `@${sender}`,
					team_id: this.teamId,
				},
				broadcast: { channel_id: this.channelId },
				seq: this.#seq++,
			});
			for (const ws of this.#wsClients) {
				if (ws.data.authed) ws.send(payload);
			}
		}
		return post;
	}

	async #handleHttp(req: Request, server: Bun.Server<{ authed: boolean }>): Promise<Response | undefined> {
		const url = new URL(req.url);
		if (url.pathname === "/api/v4/websocket") {
			if (server.upgrade(req, { data: { authed: false } })) return undefined;
			return new Response("upgrade failed", { status: 400 });
		}

		const auth = req.headers.get("authorization");
		if (auth !== `Bearer ${CANARY_TOKEN}`) {
			return Response.json({ id: "api.context.session_expired.app_error", message: "Invalid token" }, { status: 401 });
		}

		if (req.method === "GET" && url.pathname === "/api/v4/users/me") {
			return Response.json(this.users.get("u-vega"));
		}

		const userMatch = /^\/api\/v4\/users\/([^/]+)$/.exec(url.pathname);
		if (req.method === "GET" && userMatch) {
			const u = this.users.get(decodeURIComponent(userMatch[1]!));
			return u ? Response.json(u) : Response.json({ message: "not found" }, { status: 404 });
		}

		const chMatch = /^\/api\/v4\/channels\/([^/]+)$/.exec(url.pathname);
		if (req.method === "GET" && chMatch && decodeURIComponent(chMatch[1]!) === this.channelId) {
			return Response.json({ id: this.channelId, name: "mural", display_name: "Mural", team_id: this.teamId });
		}

		const chPostsMatch = /^\/api\/v4\/channels\/([^/]+)\/posts$/.exec(url.pathname);
		if (req.method === "GET" && chPostsMatch) {
			const since = url.searchParams.get("since");
			const after = url.searchParams.get("after");
			const before = url.searchParams.get("before");
			const perPage = Number(url.searchParams.get("per_page") ?? "60");
			let selected = [...this.posts];
			if (since !== null) {
				const ts = Number(since);
				selected = selected.filter(p => p.update_at > ts);
			} else if (after) {
				const anchor = this.posts.find(p => p.id === after);
				selected = anchor ? selected.filter(p => p.create_at > anchor.create_at).slice(0, perPage) : [];
			} else if (before) {
				const anchor = this.posts.find(p => p.id === before);
				selected = anchor ? selected.filter(p => p.create_at < anchor.create_at).slice(-perPage) : [];
			} else {
				selected = selected.slice(-perPage);
			}
			const postsMap: Record<string, MattermostPostRaw> = {};
			const order: string[] = [];
			for (const p of [...selected].reverse()) {
				postsMap[p.id] = this.#restPost(p);
				order.push(p.id);
			}
			return Response.json({ order, posts: postsMap });
		}

		if (req.method === "POST" && url.pathname === "/api/v4/posts") {
			const body = (await req.json()) as {
				channel_id: string;
				message: string;
				root_id?: string;
				file_ids?: string[];
			};
			const created = this.addPost({
				userId: "u-vega",
				message: body.message,
				rootId: body.root_id ?? "",
				emitWs: true,
				fileIds: body.file_ids,
			});
			this.createdPosts.push(created);
			return Response.json(this.#restPost(created), { status: 201 });
		}

		if (req.method === "POST" && url.pathname === "/api/v4/files") {
			const form = await req.formData();
			if (form.get("channel_id") !== this.channelId) {
				return Response.json({ message: "bad channel_id" }, { status: 400 });
			}
			const uploaded: MockMmFile[] = [];
			for (const part of form.getAll("files")) {
				if (typeof part === "string") return Response.json({ message: "files must be parts" }, { status: 400 });
				uploaded.push(this.addFile("u-vega", part.name, part.type, new Uint8Array(await part.arrayBuffer())));
			}
			this.uploads.push(...uploaded);
			return Response.json({ file_infos: uploaded.map(f => f.info), client_ids: [] }, { status: 201 });
		}

		const fileMatch = /^\/api\/v4\/files\/([^/]+)(\/info)?$/.exec(url.pathname);
		if (req.method === "GET" && fileMatch) {
			const file = this.files.get(decodeURIComponent(fileMatch[1]!));
			if (!file) return Response.json({ message: "not found" }, { status: 404 });
			if (fileMatch[2]) return Response.json(file.info);
			return new Response(file.bytes, { headers: { "content-type": file.info.mime_type } });
		}

		const postFilesMatch = /^\/api\/v4\/posts\/([^/]+)\/files\/info$/.exec(url.pathname);
		if (req.method === "GET" && postFilesMatch) {
			const p = this.posts.find(x => x.id === decodeURIComponent(postFilesMatch[1]!));
			return p ? Response.json(this.#filesInfo(p)) : Response.json({ message: "not found" }, { status: 404 });
		}

		const postMatch = /^\/api\/v4\/posts\/([^/]+)$/.exec(url.pathname);
		if (req.method === "GET" && postMatch) {
			const p = this.posts.find(x => x.id === decodeURIComponent(postMatch[1]!));
			return p ? Response.json(this.#restPost(p)) : Response.json({ message: "not found" }, { status: 404 });
		}

		const threadMatch = /^\/api\/v4\/posts\/([^/]+)\/thread$/.exec(url.pathname);
		if (req.method === "GET" && threadMatch) {
			const rootId = decodeURIComponent(threadMatch[1]!);
			const matched = this.posts.filter(p => p.id === rootId || p.root_id === rootId);
			const postsMap: Record<string, MattermostPostRaw> = {};
			const order: string[] = [];
			for (const p of matched) {
				postsMap[p.id] = this.#restPost(p);
				order.push(p.id);
			}
			return Response.json({ order, posts: postsMap });
		}

		return Response.json({ message: `unhandled ${req.method} ${url.pathname}` }, { status: 404 });
	}
}

// ============================================================================
// Harness Utilities
// ============================================================================

class Checks {
	readonly failures: string[] = [];
	ok(cond: unknown, what: string): void {
		if (!cond) this.failures.push(what);
	}
	eq(actual: unknown, expected: unknown, what: string): void {
		const a = JSON.stringify(actual);
		const e = JSON.stringify(expected);
		if (a !== e) this.failures.push(`${what}: expected ${e}, got ${a}`);
	}
}

interface E2eEnv {
	root: string;
	home: string;
	agentDir: string;
	sessionsDir: string;
	runtimeDir: string;
	stateDir: string;
	profilePath: string;
	socketPath: string;
	dbPath: string;
	configPath: string;
	registryPath: string;
	pidPath: string;
	mm: MockMattermostServer;
	llm: MockLlm;
	daemon: ChildProcess;
	daemonLogs: string[];
}

async function waitFor(pred: () => boolean | Promise<boolean>, timeoutMs = 10_000, label = "condition"): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (await pred()) return;
		await Bun.sleep(25);
	}
	throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}`);
}

async function queryDaemonStatus(socketPath: string, profilePath: string): Promise<StatusOkData> {
	const client = new DaemonIpcClient({ socketPath, autoReconnect: false, requestTimeoutMs: 3_000 });
	await client.connect();
	try {
		return await client.request<StatusOkData>({ type: "status", profilePath });
	} finally {
		client.close();
	}
}

async function createE2eEnv(options: { daemonDefaults?: Record<string, unknown>; secretsOff?: boolean } = {}): Promise<E2eEnv> {
	const root = mkdtempSync(join(tmpdir(), "omp-mm-e2e-"));
	const home = join(root, "home");
	const agentDir = join(root, "agent");
	const sessionsDir = join(root, "sessions");
	const runtimeDir = join(root, "run");
	const stateDir = join(root, "state");
	const vegaDir = join(home, ".vega");
	const mmCredDir = join(home, "creds");
	const mmCfgDir = join(agentDir, "omp-mattermost");
	for (const d of [home, agentDir, sessionsDir, runtimeDir, stateDir, vegaDir, mmCredDir, mmCfgDir]) {
		mkdirSync(d, { recursive: true, mode: 0o700 });
	}

	const mm = new MockMattermostServer();
	mm.start();
	mm.addPost({ userId: "u-alice", message: "Initial seeded post in mural", createAt: Date.now() - 60_000 });

	const llm = new MockLlm(join(root, "llm.jsonl"));
	llm.start();

	const profilePath = join(vegaDir, "WHOAMI.md");
	writeFileSync(profilePath, "---\nname: vega\ndescription: E2E test agent\n---\nYou are Vega.\n", { mode: 0o600 });

	const envFile = join(mmCredDir, "vega.env");
	writeFileSync(
		envFile,
		[
			`MM_URL=${mm.url}`,
			`MM_TOKEN=${CANARY_TOKEN}`,
			`MM_USERNAME=vega`,
			`MM_USER_ID=u-vega`,
			`MM_TEAM_ID=${mm.teamId}`,
			`MM_CHANNEL_ID=${mm.channelId}`,
			`MM_BOARD_ROOT_ID=${mm.boardRootId}`,
		].join("\n") + "\n",
		{ mode: 0o600 },
	);
	chmodSync(envFile, 0o600);

	const sidecarPath = join(vegaDir, "mattermost.json");
	writeFileSync(
		sidecarPath,
		JSON.stringify(
			{
				agentId: "vega",
				envFile,
				channels: {
					mural: {
						idFromEnv: "MM_CHANNEL_ID",
						wake: "all",
						boardRootIdFromEnv: "MM_BOARD_ROOT_ID",
					},
				},
			},
			null,
			2,
		) + "\n",
		{ mode: 0o600 },
	);
	chmodSync(sidecarPath, 0o600);

	const socketPath = join(runtimeDir, "daemon.sock");
	const dbPath = join(stateDir, "mailbox.db");
	const configPath = join(mmCfgDir, "config.json");
	const registryPath = join(mmCfgDir, "registry.json");
	const pidPath = join(runtimeDir, "daemon.pid");

	if (options.secretsOff) {
		writeFileSync(join(agentDir, "config.yml"), "secrets:\n  enabled: off\n", { mode: 0o600 });
	}

	writeFileSync(
		configPath,
		JSON.stringify(
			{
				version: 1,
				defaults: {
					coalesceQuietMs: 50,
					coalesceMaxMs: 150,
					allowHeadless: true,
					startupBacklogPolicy: "aside",
					summarizerModel: "off",
					...(options.daemonDefaults ?? {}),
				},
				profiles: [profilePath],
			},
			null,
			2,
		) + "\n",
		{ mode: 0o600 },
	);
	chmodSync(configPath, 0o600);

	const daemonLogs: string[] = [];
	const daemon = spawn("bun", [DAEMON_MAIN, "serve"], {
		cwd: REPO,
		env: {
			...(process.env as Record<string, string>),
			HOME: home,
			PI_CODING_AGENT_DIR: agentDir,
			XDG_RUNTIME_DIR: runtimeDir,
			XDG_STATE_HOME: stateDir,
			OMP_MATTERMOST_CONFIG: configPath,
			OMP_MATTERMOST_REGISTRY: registryPath,
			OMP_MATTERMOST_SOCKET: socketPath,
			OMP_MATTERMOST_DB: dbPath,
			OMP_MATTERMOST_PID: pidPath,
		},
		stdio: ["ignore", "pipe", "pipe"],
	});
	daemon.stdout?.on("data", d => daemonLogs.push(String(d)));
	daemon.stderr?.on("data", d => daemonLogs.push(String(d)));

	// Wait until daemon socket is up and WS connected + seeded.
	await waitFor(
		async () => {
			if (!existsSync(socketPath)) return false;
			try {
				const st = await queryDaemonStatus(socketPath, profilePath);
				return st.status.wsState === "connected" && st.status.channels.some(c => c.catchupState === "caught_up");
			} catch {
				return false;
			}
		},
		10_000,
		`omp-mattermostd startup (logs: ${daemonLogs.join("")})`,
	);

	return {
		root,
		home,
		agentDir,
		sessionsDir,
		runtimeDir,
		stateDir,
		profilePath,
		socketPath,
		dbPath,
		configPath,
		registryPath,
		pidPath,
		mm,
		llm,
		daemon,
		daemonLogs,
	};
}

async function teardownE2eEnv(env: E2eEnv, keep: boolean): Promise<void> {
	try {
		env.daemon.kill("SIGTERM");
	} catch {}
	await Promise.race([
		new Promise<void>(resolve => env.daemon.once("exit", () => resolve())),
		Bun.sleep(2_000),
	]);
	try {
		env.daemon.kill("SIGKILL");
	} catch {}
	env.llm.stop();
	env.mm.stop();
	if (!keep) rmSync(env.root, { recursive: true, force: true });
}

interface OmpRunResult {
	code: number | null;
	stdout: string;
	stderr: string;
	requests: WireRequest[];
}

async function runOmp(
	e: E2eEnv,
	prompt: string,
	options: {
		allowHeadless: boolean;
		script: Script;
		summarizerModel?: string;
		extraExtensions?: string[];
		omitProfileEnv?: boolean;
	},
): Promise<OmpRunResult> {
	const logBefore = e.llm.log.length;
	e.llm.setScript(options.script);

	const extraExtArgs = (options.extraExtensions ?? []).flatMap(p => ["-e", p]);
	const args = [
		"-p",
		prompt,
		"--model",
		"mock/agent",
		"--no-extensions",
		"-e",
		PROVIDER,
		...extraExtArgs,
		"-e",
		REPO,
		"--system-prompt",
		"You are Vega in a hermetic Mattermost E2E test.",
		"--tools",
		["read", ...OWNED_TOOL_NAMES].join(","),
		"--no-skills",
		"--no-rules",
		"--no-context-files",
		"--no-lsp",
		"--session-dir",
		e.sessionsDir,
		"--max-time",
		"60",
		"--no-title",
	];

	const childEnv: Record<string, string> = {
		...(process.env as Record<string, string>),
		PATH: stripNodeModulesBins(process.env.PATH),
		HOME: e.home,
		PI_CODING_AGENT_DIR: e.agentDir,
		XDG_RUNTIME_DIR: e.runtimeDir,
		XDG_STATE_HOME: e.stateDir,
		OMP_MATTERMOST_SOCKET: e.socketPath,
		MOCK_PORT: String(e.llm.port),
		NO_COLOR: "1",
	};
	if (!options.omitProfileEnv) {
		childEnv.OMP_MATTERMOST_PROFILE_PATH = e.profilePath;
	} else {
		delete childEnv.OMP_MATTERMOST_PROFILE_PATH;
	}
	if (options.summarizerModel !== undefined) {
		childEnv.OMP_MATTERMOST_SUMMARIZER_MODEL = options.summarizerModel;
	} else {
		childEnv.OMP_MATTERMOST_SUMMARIZER_MODEL = "off";
	}
	if (options.allowHeadless) {
		childEnv.OMP_MATTERMOST_ALLOW_HEADLESS = "1";
	} else {
		delete childEnv.OMP_MATTERMOST_ALLOW_HEADLESS;
	}

	const proc = spawn(OMP_BIN, args, {
		cwd: e.root,
		env: childEnv,
		stdio: ["ignore", "pipe", "pipe"],
	});
	const outChunks: string[] = [];
	const errChunks: string[] = [];
	proc.stdout?.on("data", d => outChunks.push(String(d)));
	proc.stderr?.on("data", d => errChunks.push(String(d)));

	const code = await new Promise<number | null>(resolve => proc.once("exit", c => resolve(c)));
	return {
		code,
		stdout: outChunks.join(""),
		stderr: errChunks.join(""),
		requests: e.llm.log.slice(logBefore),
	};
}

function assertNoTokenLeak(c: Checks, e: E2eEnv, run: OmpRunResult, label: string): void {
	c.ok(!run.stdout.includes(CANARY_TOKEN), `${label}: canary token leaked to stdout`);
	c.ok(!run.stderr.includes(CANARY_TOKEN), `${label}: canary token leaked to stderr`);
	for (const req of run.requests) {
		const raw = JSON.stringify(req.body);
		c.ok(!raw.includes(CANARY_TOKEN), `${label}: canary token leaked to LLM wire request #${req.n}`);
	}
	if (existsSync(e.sessionsDir)) {
		for (const file of readdirSync(e.sessionsDir).filter(f => f.endsWith(".jsonl"))) {
			const text = readFileSync(join(e.sessionsDir, file), "utf8");
			c.ok(!text.includes(CANARY_TOKEN), `${label}: canary token leaked to session file ${file}`);
		}
	}
}

function snapshotTerminalSessionsDir(): string {
	const dir = join(homedir(), ".omp", "agent", "terminal-sessions");
	if (!existsSync(dir)) return "ABSENT";
	const entries = readdirSync(dir)
		.sort()
		.map(name => {
			try {
				const st = statSync(join(dir, name));
				return `${name}:${st.size}:${Math.trunc(st.mtimeMs)}`;
			} catch {
				return `${name}:err`;
			}
		});
	return entries.join("|");
}

// ============================================================================
// Scenarios
// ============================================================================

interface ScenarioDef {
	envOptions?: { daemonDefaults?: Record<string, unknown>; secretsOff?: boolean };
	run: (e: E2eEnv, c: Checks) => Promise<void>;
}

const SCENARIOS: Record<string, ScenarioDef> = {
	"print-refused": {
		async run(e, c) {
		const run = await runOmp(e, "Just say hello.", {
			allowHeadless: false,
			script: { rules: [], default: { text: "Hello without Mattermost." } },
		});
		c.eq(run.code, 0, "omp exited 0");
		c.ok(run.requests.length >= 1, "at least one model request");
		const first = run.requests[0]!;
		for (const toolName of OWNED_TOOL_NAMES) {
			c.ok(!first.tools.includes(toolName), `print-refused: ${toolName} must not be active without opt-in`);
		}
		const st = await queryDaemonStatus(e.socketPath, e.profilePath);
		c.eq(st.status.leaseRole, "none", "daemon never granted lease to un-opted print session");
		assertNoTokenLeak(c, e, run, "print-refused");
		},
	},

	"tools-and-top-level-post": {
		async run(e, c) {
		const run = await runOmp(e, "Check status, channels, read mural, and post a greeting.", {
			allowHeadless: true,
			script: {
				rules: [
					{
						times: 1,
						reply: {
							tools: [
								tool("mattermost_status"),
								tool("mattermost_channels"),
								tool("mattermost_read", { channel: "mural", limit: 10 }),
								tool("mattermost_post", { channel: "mural", message: "Hello top-level from compiled omp E2E!" }),
							],
						},
					},
				],
				default: { text: "Checked Mattermost and posted top-level greeting." },
			},
		});
		c.eq(run.code, 0, `omp exited 0 (stderr=${run.stderr})`);
		c.ok(run.requests.length >= 2, "tool call roundtrip completed");
		const first = run.requests[0]!;
		for (const toolName of OWNED_TOOL_NAMES) {
			c.ok(first.tools.includes(toolName), `Turn 1 must expose ${toolName} after initial daemon handshake`);
		}
		const secondTranscript = run.requests[1]!.transcript;
		c.ok(secondTranscript.includes("Initial seeded post in mural"), "mattermost_read returned seeded post");
		c.ok(secondTranscript.includes("UNTRUSTED PEER INPUT"), "mattermost_read framed output as untrusted peer input");
		c.ok(secondTranscript.includes("Posted to #mural (top-level)"), "mattermost_post reported top-level post");

		const created = e.mm.createdPosts.find(p => p.message === "Hello top-level from compiled omp E2E!");
		c.ok(Boolean(created), "mock Mattermost received POST /api/v4/posts");
		c.eq(created?.root_id, "", "mattermost_post defaulted to top-level (empty root_id)");
		assertNoTokenLeak(c, e, run, "tools-and-top-level-post");
		},
	},

	"offline-backlog-and-ack": {
		async run(e, c) {
		// Emit 2 offline messages while no omp session holds a lease.
		e.mm.addPost({ userId: "u-alice", message: "Offline backlog item one", emitWs: true });
		e.mm.addPost({ userId: "u-codex", message: "@vega offline backlog item two", emitWs: true });

		await waitFor(
			async () => (await queryDaemonStatus(e.socketPath, e.profilePath)).status.unreadCount >= 2,
			5_000,
			"daemon queuing 2 offline posts",
		);

		const run = await runOmp(e, "Check status and acknowledge incoming Mattermost messages.", {
			allowHeadless: true,
			script: {
				rules: [
					{
						times: 1,
						// Give the detached backlog pull + step-boundary aside a tool boundary to land cleanly.
						reply: { delayMs: 250, tools: [tool("mattermost_status")] },
					},
				],
				default: { text: "Acknowledged offline backlog." },
			},
		});
		c.eq(run.code, 0, `omp exited 0 (stderr=${run.stderr})`);

		const allTranscript = run.requests.map(r => r.transcript).join("\n");
		c.ok(allTranscript.includes("Offline backlog item one"), "offline backlog post 1 reached LLM via aside");
		c.ok(allTranscript.includes("@vega offline backlog item two"), "offline backlog post 2 reached LLM via aside");
		c.ok(allTranscript.includes("UNTRUSTED PEER INPUT"), "offline backlog carried M5 untrusted peer banner");

		await waitFor(
			async () => {
				const st = await queryDaemonStatus(e.socketPath, e.profilePath);
				return st.status.unreadCount === 0 && st.status.inFlightCount === 0;
			},
			5_000,
			"daemon ack draining offline backlog to 0",
		);
		const st = await queryDaemonStatus(e.socketPath, e.profilePath);
		c.eq(st.status.unreadCount, 0, "daemon unreadCount === 0 after branch-verified ack");
		c.eq(st.status.inFlightCount, 0, "daemon inFlightCount === 0 after branch-verified ack");
		assertNoTokenLeak(c, e, run, "offline-backlog-and-ack");
		},
	},

	"live-ws-mid-turn-aside": {
		async run(e, c) {
		let injectedLive = false;
		const run = await runOmp(e, "Run a check and report any live Mattermost update.", {
			allowHeadless: true,
			script: {
				rules: [
					{
						times: 1,
						reply: () => {
							if (!injectedLive) {
								injectedLive = true;
								// Emit live WS post mid-turn while Turn 1 is invoking mattermost_status!
								setTimeout(() => {
									e.mm.addPost({
										userId: "u-alice",
										message: "Live WS message arriving mid-turn for @vega!",
										emitWs: true,
									});
								}, 30);
							}
							return { delayMs: 350, tools: [tool("mattermost_status")] };
						},
					},
				],
				default: { text: "Saw live mid-turn Mattermost aside." },
			},
		});
		c.eq(run.code, 0, `omp exited 0 (stderr=${run.stderr})`);

		const allTranscript = run.requests.map(r => r.transcript).join("\n");
		c.ok(
			allTranscript.includes("Live WS message arriving mid-turn for @vega!"),
			"live WS post injected at step boundary mid-turn",
		);
		await waitFor(
			async () => {
				const st = await queryDaemonStatus(e.socketPath, e.profilePath);
				return st.status.unreadCount === 0 && st.status.inFlightCount === 0;
			},
			5_000,
			"daemon acking live WS delivery",
		);
		assertNoTokenLeak(c, e, run, "live-ws-mid-turn-aside");
		},
	},

	"overflow-backlog-summarization": {
		envOptions: {
			secretsOff: true,
			daemonDefaults: {
				backlogRecentLimit: 2,
				backlogMentionCap: 5,
				backlogSummaryMaxPosts: 50,
				summarizerModel: "mock/memory",
			},
		},
		async run(e, c) {
			// Enqueue 5 offline posts while offline: 2 recent verbatim + 1 older @vega mention preserved + 2 older summarized!
			e.mm.addPost({ userId: "u-codex", message: "Earlier note 1 from codex", emitWs: true });
			e.mm.addPost({ userId: "u-alice", message: "@vega urgent older direct mention", emitWs: true });
			e.mm.addPost({ userId: "u-codex", message: "Earlier note 2 from codex", emitWs: true });
			e.mm.addPost({ userId: "u-alice", message: "Recent post A", emitWs: true });
			e.mm.addPost({ userId: "u-alice", message: "Recent post B", emitWs: true });

			await waitFor(
				async () => (await queryDaemonStatus(e.socketPath, e.profilePath)).status.unreadCount >= 5,
				5_000,
				"daemon queuing 5 offline posts",
			);

			const run = await runOmp(e, "Review incoming Mattermost backlog.", {
				allowHeadless: true,
				summarizerModel: "mock/memory",
				script: {
					rules: [
						{
							when: req => req.model === "memory",
							reply: { text: "- @codex shared earlier notes 1 and 2 (id=mm-post-2, mm-post-4)." },
						},
						{
							when: req => req.model === "agent",
							times: 1,
							reply: { delayMs: 400, tools: [tool("mattermost_status")] },
						},
					],
					default: { text: "Reviewed summarized backlog and preserved mentions." },
				},
			});
			c.eq(run.code, 0, `omp exited 0 (stderr=${run.stderr})`);

			const sumReqs = run.requests.filter(r => r.model === "memory");
			c.eq(sumReqs.length, 1, "completeSimple called mock/memory summarizer exactly once");
			c.eq(sumReqs[0]?.tools.length ?? -1, 0, "summarizer call exposed zero tools");
			c.ok(
				sumReqs[0]?.system.includes("PRESERVE INDIVIDUAL SPEAKER IDENTITIES"),
				"summarizer system prompt enforced speaker preservation",
			);

			const agentTranscript = run.requests
				.filter(r => r.model === "agent")
				.map(r => r.transcript)
				.join("\n");
			c.ok(agentTranscript.includes("MODEL-WRITTEN UNTRUSTED DIGEST"), "model-written untrusted digest reached agent");
			c.ok(agentTranscript.includes("@vega urgent older direct mention"), "older direct @mention preserved verbatim");
			c.ok(agentTranscript.includes("Recent post A"), "recent verbatim post A delivered");
			c.ok(agentTranscript.includes("Recent post B"), "recent verbatim post B delivered");
			c.ok(agentTranscript.includes("summarized=2, not_summarized=0, verbatim=3"), "honest 3-count accounting matched");

			await waitFor(
				async () => {
					const st = await queryDaemonStatus(e.socketPath, e.profilePath);
					return st.status.unreadCount === 0 && st.status.inFlightCount === 0;
				},
				5_000,
				"daemon acking summarized backlog batch",
			);
			assertNoTokenLeak(c, e, run, "overflow-backlog-summarization");
		},
	},

	"attachments-inbound-and-outbound": {
		async run(e, c) {
			// Two distinct images, so the inbound bytes on the LLM wire cannot be the outbound ones.
			const pixel = Buffer.from("R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7", "base64");
			const inbound = (await new Bun.Image(pixel).resize(320, 200).png().bytes()) as Uint8Array<ArrayBuffer>;
			const outbound = (await new Bun.Image(pixel).resize(64, 48).png().bytes()) as Uint8Array<ArrayBuffer>;
			writeFileSync(join(e.root, "result.png"), outbound, { mode: 0o600 });
			writeFileSync(join(e.root, ".env"), `MM_TOKEN=${CANARY_TOKEN}\n`, { mode: 0o600 });
			const inboundFile = e.mm.addFile("u-alice", "chart.png", "image/png", inbound);

			const run = await runOmp(e, "Look at the incoming image and answer with your own.", {
				allowHeadless: true,
				script: {
					rules: [
						{
							times: 1,
							reply: () => {
								setTimeout(() => {
									e.mm.addPost({
										userId: "u-alice",
										message: "Chart attached for @vega",
										emitWs: true,
										fileIds: [inboundFile.info.id],
									});
								}, 30);
								return { delayMs: 500, tools: [tool("mattermost_status")] };
							},
						},
						{
							when: req => /Attachments \(1;[^\n]*\[id=\w+/.test(req.transcript),
							times: 1,
							reply: req => ({
								tools: [
									tool("mattermost_attachment", {
										file_id: /Attachments \(1;[^\n]*\[id=(\w+)/.exec(req.transcript)![1]!,
									}),
								],
							}),
						},
						{
							when: req => req.transcript.includes("UNTRUSTED PEER CONTENT"),
							times: 1,
							reply: {
								tools: [tool("mattermost_post", { message: "Here is mine", attachments: ["result.png"] })],
							},
						},
						{
							when: req => req.transcript.includes("Uploaded 1 attachment(s)"),
							times: 1,
							reply: { tools: [tool("mattermost_post", { message: "Leaking", attachments: [".env"] })] },
						},
					],
					default: { text: "Done with attachments." },
				},
			});
			c.eq(run.code, 0, `omp exited 0 (stderr=${run.stderr})`);

			const transcript = run.requests.at(-1)?.transcript ?? "";
			c.ok(transcript.includes('name="chart.png"'), "live post header carried hydrated attachment metadata");
			const inboundBase64 = Buffer.from(inbound).toString("base64");
			const viewRequest = run.requests.find(r => r.rule === 2);
			c.ok(
				JSON.stringify(viewRequest?.body ?? {}).includes(`data:image/png;base64,${inboundBase64}`),
				"mattermost_attachment put the original image bytes on the LLM wire",
			);

			c.eq(e.mm.uploads.length, 1, "exactly one file was uploaded (the secret never left the host)");
			const upload = e.mm.uploads[0];
			c.eq(upload?.info.name, "result.png", "upload kept its filename");
			c.ok(upload !== undefined && Buffer.from(upload.bytes).equals(outbound), "uploaded bytes match the local PNG");
			c.eq(e.mm.createdPosts.length, 1, "only the post with the allowed attachment was created");
			c.eq(e.mm.createdPosts[0]?.message, "Here is mine", "created post kept its caption");
			c.eq(e.mm.createdPosts[0]?.file_ids, upload ? [upload.info.id] : [], "created post references the upload");
			c.ok(run.requests.some(r => r.rule === 3), "secret upload was attempted");
			assertNoTokenLeak(c, e, run, "attachments-inbound-and-outbound");
		},
	},

	"autobio-readonly-refused": {
		async run(e, c) {
			// Generate a minimal stub extension that emulates omp-autobio reporting profileReadOnly:true.
			const stubExt = join(e.root, "readonly-autobio-stub.ts");
			writeFileSync(
				stubExt,
				`import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";
export default function stub(pi: ExtensionAPI) {
  pi.events.on("omp-autobio:get-identity", (raw: unknown) => {
    const p = raw as { sessionId?: string; respond?: (s: unknown) => void };
    p.respond?.({
      version: 1,
      sessionId: p.sessionId ?? "s",
      active: true,
      agentKind: "sub",
      profileName: "vega",
      profilePath: ${JSON.stringify(e.profilePath)},
      profileReadOnly: true,
      personaName: "helper-fork",
    });
  });
}
`,
			);

			const run = await runOmp(e, "Say hi.", {
				allowHeadless: true,
				omitProfileEnv: true,
				extraExtensions: [stubExt],
				script: { rules: [], default: { text: "Hi as read-only helper." } },
			});
			c.eq(run.code, 0, `omp exited 0 (stderr=${run.stderr})`);
			c.ok(run.requests.length >= 1, "at least one model request");
			for (const toolName of OWNED_TOOL_NAMES) {
				c.ok(!run.requests[0]!.tools.includes(toolName), `readonly fork must not activate ${toolName}`);
			}
			const st = await queryDaemonStatus(e.socketPath, e.profilePath);
			c.eq(st.status.leaseRole, "none", "daemon never granted lease to read-only profile fork");
			assertNoTokenLeak(c, e, run, "autobio-readonly-refused");
		},
	},
};

// ============================================================================
// Runner
// ============================================================================

async function main(): Promise<number> {
	const rawArgs = process.argv.slice(2);
	const keep = rawArgs.includes("--keep");
	const requested = rawArgs.filter(a => a !== "--keep");
	const names = requested.length > 0 ? requested : Object.keys(SCENARIOS);

	for (const name of names) {
		if (!Object.hasOwn(SCENARIOS, name)) {
			console.error(`Unknown E2E scenario "${name}". Available: ${Object.keys(SCENARIOS).join(", ")}`);
			return 2;
		}
	}

	const termBefore = snapshotTerminalSessionsDir();
	console.log(`omp-mattermost E2E (target omp ${SUPPORTED_HOST.join(", ")}, binary: ${OMP_BIN})`);
	let failed = 0;

	for (const name of names) {
		const started = Date.now();
		const def = SCENARIOS[name]!;
		const env = await createE2eEnv(def.envOptions);
		const checks = new Checks();
		try {
			await def.run(env, checks);
		} catch (err) {
			checks.failures.push(`uncaught error: ${err instanceof Error ? err.message : String(err)}`);
		} finally {
			await teardownE2eEnv(env, keep);
		}
		const ms = Date.now() - started;
		if (checks.failures.length === 0) {
			console.log(`  PASS ${name} (${ms}ms)`);
		} else {
			failed++;
			console.error(`  FAIL ${name} (${ms}ms):`);
			for (const f of checks.failures) console.error(`    - ${f}`);
			if (keep) console.error(`    artifacts kept at: ${env.root}`);
		}
	}

	const termAfter = snapshotTerminalSessionsDir();
	if (termBefore !== termAfter) {
		failed++;
		console.error("  FAIL isolation: ~/.omp/agent/terminal-sessions/ changed during E2E run!");
	} else {
		console.log("  PASS isolation (~/.omp/agent/terminal-sessions/ untouched)");
	}

	return failed === 0 ? 0 : 1;
}

if (import.meta.main) {
	process.exit(await main());
}
