// Sidecar (`mattermost.json` / `mattermost.env`), global `config.json`, and daemon-owned
// `registry.json` loader with strict `0600` non-symlink ownership enforcement and atomic writes.

import { randomBytes } from "node:crypto";
import {
	chmodSync,
	closeSync,
	constants as fsConstants,
	existsSync,
	fsyncSync,
	lstatSync,
	mkdirSync,
	openSync,
	readFileSync,
	realpathSync,
	renameSync,
	unlinkSync,
	writeSync,
} from "node:fs";
import { basename, dirname, isAbsolute, join, resolve } from "node:path";
import {
	ALLOW_HEADLESS_ENV,
	ATTACHMENTS_DIR_ENV,
	DB_PATH_ENV,
	MAX_IPC_LINE_BYTES,
	PID_PATH_ENV,
	REGISTRY_PATH_ENV,
	SIDECAR_ENV_FILENAME,
	SIDECAR_JSON_FILENAME,
	SOCKET_PATH_ENV,
	SUMMARIZER_MODEL_ENV,
	resolveDefaultConfigPath,
	resolveDefaultRegistryPath,
	resolveHomeDir,
} from "../env.ts";
import {
	DEFAULT_DAEMON_DEFAULTS,
	FILE_ID_RE,
	isRecord,
	type ChannelConfigInput,
	type DaemonDefaults,
	type GlobalConfigFile,
	type LeasePolicy,
	type LegacyAgentOverride,
	type RegistryEntry,
	type RegistryFile,
	type ResolvedAgentConfig,
	type ResolvedChannelConfig,
	type SidecarJsonConfig,
	type StartupBacklogPolicy,
	type WakePolicy,
} from "../protocol.ts";
import type { ConfigModuleApi, LoadedDaemonConfig } from "./contracts.ts";

export type ConfigErrorCode = "permission_denied" | "invalid_sidecar" | "invalid_config" | "not_found";

export class ConfigError extends Error {
	constructor(
		readonly code: ConfigErrorCode,
		message: string,
	) {
		super(message);
		this.name = "ConfigError";
	}
}

const VALID_WAKE: Readonly<Record<WakePolicy, true>> = { all: true, mentions: true, muted: true };
const VALID_STARTUP_POLICY: Readonly<Record<StartupBacklogPolicy, true>> = { aside: true, inject: true, manual: true };
const VALID_LEASE_POLICY: Readonly<Record<LeasePolicy, true>> = { standby: true, reject: true };
const MAX_SAFE_BATCH_BYTES = MAX_IPC_LINE_BYTES - 16_384;
/** Upper bound for `maxUploadBytes` / `maxDownloadBytes`; transfers are buffered in memory. */
const MAX_TRANSFER_BYTES = 50 * 1024 * 1024;

export function expandHome(inputPath: string, env: Record<string, string | undefined> = process.env): string {
	const trimmed = inputPath.trim();
	const home = resolveHomeDir(env);
	if (trimmed === "~") return home;
	if (trimmed.startsWith("~/")) return join(home, trimmed.slice(2));
	return trimmed;
}

export function canonicalizeProfilePath(
	profilePath: string,
	env: Record<string, string | undefined> = process.env,
): string {
	const expanded = resolve(expandHome(profilePath, env));
	try {
		return realpathSync(expanded);
	} catch {
		try {
			return join(realpathSync(dirname(expanded)), basename(expanded));
		} catch {
			return expanded;
		}
	}
}

function resolveRelativeTo(
	rawPath: string,
	baseDir: string,
	env: Record<string, string | undefined>,
): string {
	const expanded = expandHome(rawPath, env);
	return isAbsolute(expanded) ? resolve(expanded) : resolve(baseDir, expanded);
}

/**
 * Enforces strict private-file hygiene: must exist, must NOT be a symlink, must be a regular
 * file, must be owned by the current UID, and must have exact permission mode `0600`.
 */
export function assertPrivateRegularFile(filePath: string, label: string): void {
	let st;
	try {
		st = lstatSync(filePath);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") {
			throw new ConfigError("not_found", `${label}: file not found at ${filePath}`);
		}
		throw new ConfigError("permission_denied", `${label}: cannot stat ${filePath}: ${(error as Error).message}`);
	}
	if (st.isSymbolicLink()) {
		throw new ConfigError("permission_denied", `${label}: refusing symlink at ${filePath}`);
	}
	if (!st.isFile()) {
		throw new ConfigError("invalid_sidecar", `${label}: expected regular file at ${filePath}`);
	}
	if (typeof process.getuid === "function" && st.uid !== process.getuid()) {
		throw new ConfigError(
			"permission_denied",
			`${label}: refusing file owned by uid ${st.uid} (expected ${process.getuid()}) at ${filePath}`,
		);
	}
	const mode = st.mode & 0o777;
	if (mode !== 0o600) {
		throw new ConfigError(
			"permission_denied",
			`${label}: refusing mode 0${mode.toString(8).padStart(3, "0")} (expected 0600) at ${filePath}`,
		);
	}
}

function ensureDir(dirPath: string, chmodPrivate: boolean): void {
	if (!existsSync(dirPath)) {
		mkdirSync(dirPath, { recursive: true, mode: chmodPrivate ? 0o700 : 0o755 });
	}
	const st = lstatSync(dirPath);
	if (st.isSymbolicLink() || !st.isDirectory()) {
		throw new ConfigError("permission_denied", `directory path is not a regular directory: ${dirPath}`);
	}
	if (chmodPrivate) {
		chmodSync(dirPath, 0o700);
	}
}

export function writePrivateTextAtomic(
	filePath: string,
	content: string,
	options: { chmodDir?: boolean } = {},
): void {
	const dir = dirname(filePath);
	ensureDir(dir, options.chmodDir !== false);
	const tmp = join(dir, `.${basename(filePath)}.${process.pid}.${randomBytes(6).toString("hex")}.tmp`);
	const flags = fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL;
	const fd = openSync(tmp, flags, 0o600);
	try {
		writeSync(fd, content, 0, "utf8");
		fsyncSync(fd);
	} catch (err) {
		try {
			closeSync(fd);
		} catch {}
		try {
			unlinkSync(tmp);
		} catch {}
		throw err;
	}
	closeSync(fd);
	try {
		chmodSync(tmp, 0o600);
		renameSync(tmp, filePath);
	} catch (err) {
		try {
			unlinkSync(tmp);
		} catch {}
		throw err;
	}
}

export function writePrivateJsonAtomic(
	filePath: string,
	value: unknown,
	options: { chmodDir?: boolean } = {},
): void {
	writePrivateTextAtomic(filePath, `${JSON.stringify(value, null, 2)}\n`, options);
}

/**
 * Pure parser for Mattermost `.env` files (`MM_URL`, `MM_TOKEN`, `MM_CHANNEL_ID`, etc.).
 * Never includes line values in error messages so credentials cannot leak.
 */
export function parseEnvContent(raw: string, label = "env"): Record<string, string> {
	const out: Record<string, string> = {};
	const lines = raw.split(/\r?\n/);
	for (let i = 0; i < lines.length; i++) {
		const trimmed = lines[i]!.trim();
		if (!trimmed || trimmed.startsWith("#")) continue;
		const body = trimmed.startsWith("export ") ? trimmed.slice(7).trim() : trimmed;
		const eq = body.indexOf("=");
		if (eq <= 0) {
			throw new ConfigError("invalid_sidecar", `${label}: malformed assignment on line ${i + 1}`);
		}
		const key = body.slice(0, eq).trim();
		if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)) {
			throw new ConfigError("invalid_sidecar", `${label}: invalid variable name on line ${i + 1}`);
		}
		let val = body.slice(eq + 1).trim();
		if (val.length >= 2 && val[0] === val[val.length - 1] && (val[0] === "'" || val[0] === '"')) {
			val = val.slice(1, -1);
		}
		out[key] = val;
	}
	return out;
}

export function parseEnvFileStrict(filePath: string, label = "envFile"): Record<string, string> {
	assertPrivateRegularFile(filePath, label);
	const raw = readFileSync(filePath, "utf8");
	return parseEnvContent(raw, label);
}

function readPrivateJsonFile(filePath: string, label: string): unknown {
	assertPrivateRegularFile(filePath, label);
	const raw = readFileSync(filePath, "utf8");
	try {
		return JSON.parse(raw);
	} catch {
		throw new ConfigError("invalid_sidecar", `${label}: invalid JSON in ${filePath}`);
	}
}

function validateHttpUrl(raw: string, label: string): string {
	const trimmed = raw.trim().replace(/\/+$/, "");
	let parsed: URL;
	try {
		parsed = new URL(trimmed);
	} catch {
		throw new ConfigError("invalid_sidecar", `${label}: invalid URL`);
	}
	if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
		throw new ConfigError("invalid_sidecar", `${label}: URL protocol must be http: or https:`);
	}
	return trimmed;
}

function isPositiveFinite(v: unknown, min = 1): v is number {
	return typeof v === "number" && Number.isFinite(v) && v >= min;
}

function isFiniteInRange(v: unknown, min: number, max: number): v is number {
	return isPositiveFinite(v, min) && v <= max;
}

function isNonNegativeFinite(v: unknown): v is number {
	return typeof v === "number" && Number.isFinite(v) && v >= 0;
}

function applyDefaultsPatch(
	base: DaemonDefaults,
	patch: Record<string, unknown> | undefined,
	label: string,
	warnings: string[],
): DaemonDefaults {
	const out: DaemonDefaults = { ...base, operatorUserIds: [...base.operatorUserIds] };
	if (!patch) return out;

	const warn = (key: string): void => {
		warnings.push(`${label}: invalid value for "${key}" ignored`);
	};

	if (patch.socketPath !== undefined) {
		if (typeof patch.socketPath === "string" && patch.socketPath.trim()) out.socketPath = patch.socketPath.trim();
		else warn("socketPath");
	}
	if (patch.dbPath !== undefined) {
		if (typeof patch.dbPath === "string" && patch.dbPath.trim()) out.dbPath = patch.dbPath.trim();
		else warn("dbPath");
	}
	if (patch.attachmentsDir !== undefined) {
		if (typeof patch.attachmentsDir === "string" && patch.attachmentsDir.trim()) {
			out.attachmentsDir = patch.attachmentsDir.trim();
		} else warn("attachmentsDir");
	}
	if (patch.registryPath !== undefined) {
		if (typeof patch.registryPath === "string" && patch.registryPath.trim()) out.registryPath = patch.registryPath.trim();
		else warn("registryPath");
	}
	if (patch.pidPath !== undefined) {
		if (typeof patch.pidPath === "string" && patch.pidPath.trim()) out.pidPath = patch.pidPath.trim();
		else warn("pidPath");
	}
	if (patch.wake !== undefined) {
		if (typeof patch.wake === "string" && Object.hasOwn(VALID_WAKE, patch.wake)) out.wake = patch.wake as WakePolicy;
		else warn("wake");
	}
	if (patch.wakeOnChannelMentions !== undefined) {
		if (typeof patch.wakeOnChannelMentions === "boolean") out.wakeOnChannelMentions = patch.wakeOnChannelMentions;
		else warn("wakeOnChannelMentions");
	}
	if (patch.coalesceQuietMs !== undefined) {
		if (isNonNegativeFinite(patch.coalesceQuietMs)) out.coalesceQuietMs = Math.floor(patch.coalesceQuietMs);
		else warn("coalesceQuietMs");
	}
	if (patch.coalesceMaxMs !== undefined) {
		if (isNonNegativeFinite(patch.coalesceMaxMs)) out.coalesceMaxMs = Math.floor(patch.coalesceMaxMs);
		else warn("coalesceMaxMs");
	}
	if (patch.maxPostsPerMinute !== undefined) {
		if (isPositiveFinite(patch.maxPostsPerMinute)) out.maxPostsPerMinute = Math.floor(patch.maxPostsPerMinute);
		else warn("maxPostsPerMinute");
	}
	if (patch.maxBurstPosts !== undefined) {
		if (isPositiveFinite(patch.maxBurstPosts)) out.maxBurstPosts = Math.floor(patch.maxBurstPosts);
		else warn("maxBurstPosts");
	}
	if (patch.burstWindowMs !== undefined) {
		if (isPositiveFinite(patch.burstWindowMs, 100)) out.burstWindowMs = Math.floor(patch.burstWindowMs);
		else warn("burstWindowMs");
	}
	if (patch.maxAutoOutboundReplies !== undefined) {
		if (isPositiveFinite(patch.maxAutoOutboundReplies)) {
			out.maxAutoOutboundReplies = Math.floor(patch.maxAutoOutboundReplies);
		} else warn("maxAutoOutboundReplies");
	}
	if (patch.autoOutboundWindowMs !== undefined) {
		if (isPositiveFinite(patch.autoOutboundWindowMs, 1000)) {
			out.autoOutboundWindowMs = Math.floor(patch.autoOutboundWindowMs);
		} else warn("autoOutboundWindowMs");
	}
	if (patch.maxPendingPerAgent !== undefined) {
		if (isPositiveFinite(patch.maxPendingPerAgent)) out.maxPendingPerAgent = Math.floor(patch.maxPendingPerAgent);
		else warn("maxPendingPerAgent");
	}
	if (patch.backlogRecentLimit !== undefined) {
		if (isPositiveFinite(patch.backlogRecentLimit)) out.backlogRecentLimit = Math.floor(patch.backlogRecentLimit);
		else warn("backlogRecentLimit");
	}
	if (patch.backlogMentionCap !== undefined) {
		if (isNonNegativeFinite(patch.backlogMentionCap)) out.backlogMentionCap = Math.floor(patch.backlogMentionCap);
		else warn("backlogMentionCap");
	}
	if (patch.backlogSummaryMaxPosts !== undefined) {
		if (isNonNegativeFinite(patch.backlogSummaryMaxPosts)) {
			out.backlogSummaryMaxPosts = Math.floor(patch.backlogSummaryMaxPosts);
		} else warn("backlogSummaryMaxPosts");
	}
	if (patch.backlogSummaryMaxBytes !== undefined) {
		if (isPositiveFinite(patch.backlogSummaryMaxBytes, 1024)) {
			out.backlogSummaryMaxBytes = Math.floor(patch.backlogSummaryMaxBytes);
		} else warn("backlogSummaryMaxBytes");
	}
	if (patch.overflowPageMaxBytes !== undefined) {
		if (isPositiveFinite(patch.overflowPageMaxBytes, 1024)) {
			out.overflowPageMaxBytes = Math.min(MAX_SAFE_BATCH_BYTES, Math.floor(patch.overflowPageMaxBytes));
		} else warn("overflowPageMaxBytes");
	}
	if (patch.maxBatchPosts !== undefined) {
		if (isPositiveFinite(patch.maxBatchPosts)) out.maxBatchPosts = Math.floor(patch.maxBatchPosts);
		else warn("maxBatchPosts");
	}
	if (patch.maxBatchBytes !== undefined) {
		if (isPositiveFinite(patch.maxBatchBytes, 1024)) {
			out.maxBatchBytes = Math.min(MAX_SAFE_BATCH_BYTES, Math.floor(patch.maxBatchBytes));
		} else warn("maxBatchBytes");
	}
	if (patch.maxPostChars !== undefined) {
		if (isPositiveFinite(patch.maxPostChars, 128)) out.maxPostChars = Math.floor(patch.maxPostChars);
		else warn("maxPostChars");
	}
	if (patch.retentionDays !== undefined) {
		if (isPositiveFinite(patch.retentionDays)) out.retentionDays = Math.floor(patch.retentionDays);
		else warn("retentionDays");
	}
	if (patch.maxRetainedRowsPerAgent !== undefined) {
		if (isPositiveFinite(patch.maxRetainedRowsPerAgent)) {
			out.maxRetainedRowsPerAgent = Math.floor(patch.maxRetainedRowsPerAgent);
		} else warn("maxRetainedRowsPerAgent");
	}
	if (patch.startupBacklogPolicy !== undefined) {
		if (typeof patch.startupBacklogPolicy === "string" && Object.hasOwn(VALID_STARTUP_POLICY, patch.startupBacklogPolicy)) {
			out.startupBacklogPolicy = patch.startupBacklogPolicy as StartupBacklogPolicy;
		} else warn("startupBacklogPolicy");
	}
	if (patch.leasePolicy !== undefined) {
		if (typeof patch.leasePolicy === "string" && Object.hasOwn(VALID_LEASE_POLICY, patch.leasePolicy)) {
			out.leasePolicy = patch.leasePolicy as LeasePolicy;
		} else warn("leasePolicy");
	}
	if (patch.allowSubagentPresence !== undefined) {
		if (typeof patch.allowSubagentPresence === "boolean") out.allowSubagentPresence = patch.allowSubagentPresence;
		else warn("allowSubagentPresence");
	}
	if (patch.allowHeadless !== undefined) {
		if (typeof patch.allowHeadless === "boolean") out.allowHeadless = patch.allowHeadless;
		else warn("allowHeadless");
	}
	if (patch.summarizerModel !== undefined) {
		if (typeof patch.summarizerModel === "string" && patch.summarizerModel.trim()) {
			out.summarizerModel = patch.summarizerModel.trim();
		} else warn("summarizerModel");
	}
	if (patch.summarizerTimeoutMs !== undefined) {
		if (isPositiveFinite(patch.summarizerTimeoutMs, 100)) {
			out.summarizerTimeoutMs = Math.floor(patch.summarizerTimeoutMs);
		} else warn("summarizerTimeoutMs");
	}
	if (patch.wsHeartbeatMs !== undefined) {
		if (isPositiveFinite(patch.wsHeartbeatMs, 1000)) out.wsHeartbeatMs = Math.floor(patch.wsHeartbeatMs);
		else warn("wsHeartbeatMs");
	}
	if (patch.wsPongTimeoutMs !== undefined) {
		if (isPositiveFinite(patch.wsPongTimeoutMs, 500)) out.wsPongTimeoutMs = Math.floor(patch.wsPongTimeoutMs);
		else warn("wsPongTimeoutMs");
	}
	if (patch.ipcHeartbeatMs !== undefined) {
		if (isPositiveFinite(patch.ipcHeartbeatMs, 1000)) out.ipcHeartbeatMs = Math.floor(patch.ipcHeartbeatMs);
		else warn("ipcHeartbeatMs");
	}
	if (patch.ipcPongTimeoutMs !== undefined) {
		if (isPositiveFinite(patch.ipcPongTimeoutMs, 500)) out.ipcPongTimeoutMs = Math.floor(patch.ipcPongTimeoutMs);
		else warn("ipcPongTimeoutMs");
	}
	if (patch.maxBackfillBackwardPages !== undefined) {
		if (isPositiveFinite(patch.maxBackfillBackwardPages)) {
			out.maxBackfillBackwardPages = Math.floor(patch.maxBackfillBackwardPages);
		} else warn("maxBackfillBackwardPages");
	}
	if (patch.maxAttachmentsPerPost !== undefined) {
		if (isFiniteInRange(patch.maxAttachmentsPerPost, 1, 10)) {
			out.maxAttachmentsPerPost = Math.floor(patch.maxAttachmentsPerPost);
		} else warn("maxAttachmentsPerPost");
	}
	if (patch.maxUploadBytes !== undefined) {
		if (isFiniteInRange(patch.maxUploadBytes, 1024, MAX_TRANSFER_BYTES)) {
			out.maxUploadBytes = Math.floor(patch.maxUploadBytes);
		} else warn("maxUploadBytes");
	}
	if (patch.maxDownloadBytes !== undefined) {
		if (isFiniteInRange(patch.maxDownloadBytes, 1024, MAX_TRANSFER_BYTES)) {
			out.maxDownloadBytes = Math.floor(patch.maxDownloadBytes);
		} else warn("maxDownloadBytes");
	}
	if (patch.attachmentCacheMaxBytes !== undefined) {
		if (isFiniteInRange(patch.attachmentCacheMaxBytes, 1024 * 1024, 1024 * 1024 * 1024)) {
			out.attachmentCacheMaxBytes = Math.floor(patch.attachmentCacheMaxBytes);
		} else warn("attachmentCacheMaxBytes");
	}
	if (patch.transcodePngToJpeg !== undefined) {
		if (typeof patch.transcodePngToJpeg === "boolean") out.transcodePngToJpeg = patch.transcodePngToJpeg;
		else warn("transcodePngToJpeg");
	}
	if (patch.operatorUserIds !== undefined) {
		if (Array.isArray(patch.operatorUserIds)) {
			const valid: string[] = [];
			const seen = new Set<string>();
			let hadInvalid = false;
			for (const raw of patch.operatorUserIds) {
				if (typeof raw === "string") {
					const trimmed = raw.trim();
					if (trimmed && FILE_ID_RE.test(trimmed)) {
						if (!seen.has(trimmed)) {
							seen.add(trimmed);
							valid.push(trimmed);
						}
						continue;
					}
				}
				hadInvalid = true;
			}
			if (hadInvalid) warn("operatorUserIds");
			out.operatorUserIds = valid;
		} else {
			// Fail closed: an explicit malformed override must never silently retain an inherited allowlist.
			out.operatorUserIds = [];
			warn("operatorUserIds");
		}
	}

	return out;
}

function applyEnvDefaultOverrides(
	defaults: DaemonDefaults,
	env: Record<string, string | undefined>,
): DaemonDefaults {
	const out: DaemonDefaults = { ...defaults, operatorUserIds: [...defaults.operatorUserIds] };
	const headless = env[ALLOW_HEADLESS_ENV]?.trim().toLowerCase();
	if (headless === "1" || headless === "true" || headless === "yes") out.allowHeadless = true;
	else if (headless === "0" || headless === "false" || headless === "no") out.allowHeadless = false;

	const summarizer = env[SUMMARIZER_MODEL_ENV]?.trim();
	if (summarizer) out.summarizerModel = summarizer;

	if (env[SOCKET_PATH_ENV]?.trim()) out.socketPath = env[SOCKET_PATH_ENV]!.trim();
	if (env[DB_PATH_ENV]?.trim()) out.dbPath = env[DB_PATH_ENV]!.trim();
	if (env[ATTACHMENTS_DIR_ENV]?.trim()) out.attachmentsDir = env[ATTACHMENTS_DIR_ENV]!.trim();
	if (env[REGISTRY_PATH_ENV]?.trim()) out.registryPath = env[REGISTRY_PATH_ENV]!.trim();
	if (env[PID_PATH_ENV]?.trim()) out.pidPath = env[PID_PATH_ENV]!.trim();
	return out;
}

function deriveAgentId(canonicalProfile: string, explicitId?: string, username?: string): string {
	const trimmedExplicit = explicitId?.trim();
	if (trimmedExplicit) return trimmedExplicit;
	const trimmedUser = username?.trim();
	if (trimmedUser) return trimmedUser;
	const file = basename(canonicalProfile);
	if (file.toLowerCase() === "whoami.md") {
		const dirName = basename(dirname(canonicalProfile)).replace(/^\.+/, "");
		if (dirName) return dirName;
	}
	const stem = file.replace(/\.md$/i, "").replace(/^\.+/, "");
	return stem || "agent";
}

function resolveChannelEntries(
	rawChannels: Record<string, ChannelConfigInput> | undefined,
	fallbackChannelId: string | undefined,
	fallbackChannelName: string | undefined,
	fallbackBoardRootId: string | undefined,
	fallbackLegacyCursorFile: string | undefined,
	envVars: Record<string, string>,
	agentDefaults: DaemonDefaults,
	baseDir: string,
	env: Record<string, string | undefined>,
	label: string,
): ResolvedChannelConfig[] {
	const resolved: ResolvedChannelConfig[] = [];
	const seenIds = new Set<string>();

	if (rawChannels && Object.keys(rawChannels).length > 0) {
		for (const [chName, raw] of Object.entries(rawChannels)) {
			if (!isRecord(raw)) {
				throw new ConfigError("invalid_sidecar", `${label}: channel "${chName}" must be an object`);
			}
			const cfg = raw as ChannelConfigInput;
			const id =
				(typeof cfg.id === "string" && cfg.id.trim()) ||
				(typeof cfg.idFromEnv === "string" && cfg.idFromEnv.trim() ? envVars[cfg.idFromEnv.trim()]?.trim() : "") ||
				"";
			if (!id) {
				throw new ConfigError("invalid_sidecar", `${label}: channel "${chName}" is missing a resolved channel id`);
			}
			if (seenIds.has(id)) continue;
			seenIds.add(id);

			let wake = agentDefaults.wake;
			if (cfg.wake !== undefined) {
				if (typeof cfg.wake === "string" && Object.hasOwn(VALID_WAKE, cfg.wake)) {
					wake = cfg.wake as WakePolicy;
				} else {
					throw new ConfigError("invalid_sidecar", `${label}: channel "${chName}" has invalid wake policy`);
				}
			}
			const wakeOnChannelMentions =
				typeof cfg.wakeOnChannelMentions === "boolean"
					? cfg.wakeOnChannelMentions
					: agentDefaults.wakeOnChannelMentions;
			const boardRootId =
				(typeof cfg.boardRootId === "string" && cfg.boardRootId.trim()) ||
				(typeof cfg.defaultRootId === "string" && cfg.defaultRootId.trim()) ||
				(typeof cfg.boardRootIdFromEnv === "string" && cfg.boardRootIdFromEnv.trim()
					? envVars[cfg.boardRootIdFromEnv.trim()]?.trim()
					: "") ||
				undefined;
			const legacyCursorFile =
				typeof cfg.legacyCursorFile === "string" && cfg.legacyCursorFile.trim()
					? resolveRelativeTo(cfg.legacyCursorFile, baseDir, env)
					: undefined;

			resolved.push({
				name: chName.trim() || id,
				id,
				wake,
				wakeOnChannelMentions,
				...(boardRootId ? { boardRootId } : {}),
				...(legacyCursorFile ? { legacyCursorFile } : {}),
			});
		}
	} else if (fallbackChannelId?.trim()) {
		const id = fallbackChannelId.trim();
		const boardRootId = fallbackBoardRootId?.trim() || undefined;
		const legacyCursorFile = fallbackLegacyCursorFile?.trim()
			? resolveRelativeTo(fallbackLegacyCursorFile, baseDir, env)
			: undefined;
		resolved.push({
			name: fallbackChannelName?.trim() || "default",
			id,
			wake: agentDefaults.wake,
			wakeOnChannelMentions: agentDefaults.wakeOnChannelMentions,
			...(boardRootId ? { boardRootId } : {}),
			...(legacyCursorFile ? { legacyCursorFile } : {}),
		});
	}

	if (resolved.length === 0) {
		throw new ConfigError("invalid_sidecar", `${label}: at least one Mattermost channel must be configured`);
	}
	return resolved;
}

/** Files that identify or authenticate an agent and must never be uploaded as attachments. */
function agentSensitivePaths(
	canonicalProfile: string,
	extraFiles: readonly string[],
	env: Record<string, string | undefined>,
): string[] {
	const dir = dirname(canonicalProfile);
	const files = [
		canonicalProfile,
		join(dir, SIDECAR_JSON_FILENAME),
		join(dir, SIDECAR_ENV_FILENAME),
		...extraFiles.map(file => canonicalizeProfilePath(file, env)),
	];
	return [...new Set(files)];
}

function buildResolvedAgentFromSidecarObject(
	canonicalProfile: string,
	rawObj: SidecarJsonConfig,
	baseDir: string,
	source: "sidecar-json" | "config-override",
	baseDefaults: DaemonDefaults,
	env: Record<string, string | undefined>,
	label: string,
	warnings: string[],
	explicitAgentId?: string,
): ResolvedAgentConfig {
	const credentialFiles: string[] = [];
	let envVars: Record<string, string> = {};
	if (typeof rawObj.envFile === "string" && rawObj.envFile.trim()) {
		const resolvedEnvPath = resolveRelativeTo(rawObj.envFile, baseDir, env);
		credentialFiles.push(resolvedEnvPath);
		envVars = parseEnvFileStrict(resolvedEnvPath, `${label}.envFile`);
	}

	let tokenFromFile = "";
	if (typeof rawObj.tokenFile === "string" && rawObj.tokenFile.trim()) {
		const resolvedTokenPath = resolveRelativeTo(rawObj.tokenFile, baseDir, env);
		credentialFiles.push(resolvedTokenPath);
		assertPrivateRegularFile(resolvedTokenPath, `${label}.tokenFile`);
		tokenFromFile = readFileSync(resolvedTokenPath, "utf8").trim();
	}

	const rawUrl = (typeof rawObj.url === "string" && rawObj.url.trim()) || envVars.MM_URL?.trim() || "";
	if (!rawUrl) {
		throw new ConfigError("invalid_sidecar", `${label}: missing Mattermost url (or MM_URL in envFile)`);
	}
	const url = validateHttpUrl(rawUrl, `${label}.url`);

	const rawFallback =
		(typeof rawObj.fallbackUrl === "string" && rawObj.fallbackUrl.trim()) || envVars.MM_FALLBACK_URL?.trim() || "";
	const fallbackUrl = rawFallback ? validateHttpUrl(rawFallback, `${label}.fallbackUrl`) : undefined;

	const token =
		(typeof rawObj.token === "string" && rawObj.token.trim()) ||
		tokenFromFile ||
		envVars.MM_TOKEN?.trim() ||
		"";
	if (!token) {
		throw new ConfigError("invalid_sidecar", `${label}: missing Mattermost token (or MM_TOKEN in envFile)`);
	}

	const username =
		(typeof rawObj.username === "string" && rawObj.username.trim()) || envVars.MM_USERNAME?.trim() || undefined;
	const userId =
		(typeof rawObj.userId === "string" && rawObj.userId.trim()) || envVars.MM_USER_ID?.trim() || undefined;
	const teamId =
		(typeof rawObj.teamId === "string" && rawObj.teamId.trim()) || envVars.MM_TEAM_ID?.trim() || undefined;

	const agentDefaults = applyDefaultsPatch(
		baseDefaults,
		rawObj as unknown as Record<string, unknown>,
		label,
		warnings,
	);
	const effectiveDefaults = applyEnvDefaultOverrides(agentDefaults, env);

	const fallbackChannelId =
		(typeof rawObj.channelId === "string" && rawObj.channelId.trim()) || envVars.MM_CHANNEL_ID?.trim() || undefined;
	const fallbackChannelName =
		(typeof rawObj.channelName === "string" && rawObj.channelName.trim()) ||
		envVars.MM_CHANNEL_NAME?.trim() ||
		undefined;
	const fallbackBoardRootId =
		(typeof rawObj.boardRootId === "string" && rawObj.boardRootId.trim()) ||
		(typeof rawObj.defaultRootId === "string" && rawObj.defaultRootId.trim()) ||
		envVars.MM_BOARD_ROOT_ID?.trim() ||
		undefined;

	const channels = resolveChannelEntries(
		rawObj.channels,
		fallbackChannelId,
		fallbackChannelName,
		fallbackBoardRootId,
		rawObj.legacyCursorFile,
		envVars,
		effectiveDefaults,
		baseDir,
		env,
		label,
	);

	const agentId = deriveAgentId(canonicalProfile, rawObj.agentId ?? explicitAgentId, username);

	return {
		agentId,
		profilePath: canonicalProfile,
		source,
		url,
		...(fallbackUrl ? { fallbackUrl } : {}),
		token,
		...(username ? { username } : {}),
		...(userId ? { userId } : {}),
		...(teamId ? { teamId } : {}),
		channels,
		defaults: effectiveDefaults,
		sensitivePaths: agentSensitivePaths(canonicalProfile, credentialFiles, env),
	};
}

function buildResolvedAgentFromEnvFile(
	canonicalProfile: string,
	envFilePath: string,
	baseDefaults: DaemonDefaults,
	env: Record<string, string | undefined>,
): ResolvedAgentConfig {
	const label = `sidecar(${envFilePath})`;
	const envVars = parseEnvFileStrict(envFilePath, label);
	const rawUrl = envVars.MM_URL?.trim() || "";
	if (!rawUrl) {
		throw new ConfigError("invalid_sidecar", `${label}: MM_URL is required`);
	}
	const url = validateHttpUrl(rawUrl, `${label}.MM_URL`);
	const rawFallback = envVars.MM_FALLBACK_URL?.trim() || "";
	const fallbackUrl = rawFallback ? validateHttpUrl(rawFallback, `${label}.MM_FALLBACK_URL`) : undefined;
	const token = envVars.MM_TOKEN?.trim() || "";
	if (!token) {
		throw new ConfigError("invalid_sidecar", `${label}: MM_TOKEN is required`);
	}
	const channelId = envVars.MM_CHANNEL_ID?.trim() || "";
	if (!channelId) {
		throw new ConfigError("invalid_sidecar", `${label}: MM_CHANNEL_ID is required`);
	}

	const effectiveDefaults = applyEnvDefaultOverrides(baseDefaults, env);
	const username = envVars.MM_USERNAME?.trim() || undefined;
	const userId = envVars.MM_USER_ID?.trim() || undefined;
	const teamId = envVars.MM_TEAM_ID?.trim() || undefined;
	const boardRootId = envVars.MM_BOARD_ROOT_ID?.trim() || undefined;
	const channelName = envVars.MM_CHANNEL_NAME?.trim() || "default";

	return {
		agentId: deriveAgentId(canonicalProfile, undefined, username),
		profilePath: canonicalProfile,
		source: "sidecar-env",
		url,
		...(fallbackUrl ? { fallbackUrl } : {}),
		token,
		...(username ? { username } : {}),
		...(userId ? { userId } : {}),
		...(teamId ? { teamId } : {}),
		channels: [
			{
				name: channelName,
				id: channelId,
				wake: effectiveDefaults.wake,
				wakeOnChannelMentions: effectiveDefaults.wakeOnChannelMentions,
				...(boardRootId ? { boardRootId } : {}),
			},
		],
		defaults: effectiveDefaults,
		sensitivePaths: agentSensitivePaths(canonicalProfile, [], env),
	};
}

function entryExists(path: string): boolean {
	try {
		lstatSync(path);
		return true;
	} catch (err) {
		if ((err as NodeJS.ErrnoException).code === "ENOENT") return false;
		return true;
	}
}

/**
 * Resolves a profile's strict `0600` non-symlink sidecar (`dirname(profilePath)/mattermost.json`,
 * or fallback `dirname(profilePath)/mattermost.env`). Returns `null` when neither sidecar exists.
 * Throws `ConfigError` when a sidecar exists but fails `0600`/symlink/UID/schema validation.
 */
export function resolveSidecarForProfile(
	profilePath: string,
	defaults: DaemonDefaults = DEFAULT_DAEMON_DEFAULTS,
	env: Record<string, string | undefined> = process.env,
	warnings: string[] = [],
): ResolvedAgentConfig | null {
	const canonical = canonicalizeProfilePath(profilePath, env);
	const dir = dirname(canonical);
	const jsonPath = join(dir, SIDECAR_JSON_FILENAME);
	const envPath = join(dir, SIDECAR_ENV_FILENAME);

	if (entryExists(jsonPath)) {
		const raw = readPrivateJsonFile(jsonPath, `sidecar(${jsonPath})`);
		if (!isRecord(raw)) {
			throw new ConfigError("invalid_sidecar", `sidecar(${jsonPath}): expected JSON object`);
		}
		const sidecarObj = raw as SidecarJsonConfig;
		if (sidecarObj.profile !== undefined) {
			if (typeof sidecarObj.profile !== "string" || !sidecarObj.profile.trim()) {
				throw new ConfigError("invalid_sidecar", `sidecar(${jsonPath}): "profile" must be a non-empty filename string`);
			}
			const pinned = sidecarObj.profile.trim();
			const matches = pinned.includes("/")
				? canonicalizeProfilePath(pinned, env) === canonical
				: basename(canonical) === pinned;
			if (!matches) return null;
		}
		return buildResolvedAgentFromSidecarObject(
			canonical,
			sidecarObj,
			dir,
			"sidecar-json",
			defaults,
			env,
			`sidecar(${jsonPath})`,
			warnings,
		);
	}

	if (entryExists(envPath)) {
		return buildResolvedAgentFromEnvFile(canonical, envPath, defaults, env);
	}

	return null;
}

export function loadRegistry(registryPath: string): RegistryFile {
	if (!entryExists(registryPath)) {
		return { version: 1, profiles: [] };
	}
	const raw = readPrivateJsonFile(registryPath, `registry(${registryPath})`);
	if (!isRecord(raw) || raw.version !== 1 || !Array.isArray(raw.profiles)) {
		throw new ConfigError("invalid_config", `registry(${registryPath}): expected version 1 registry object`);
	}
	const seen = new Set<string>();
	const profiles: RegistryEntry[] = [];
	for (const item of raw.profiles) {
		if (!isRecord(item)) continue;
		const profilePath = typeof item.profilePath === "string" ? item.profilePath.trim() : "";
		const agentId = typeof item.agentId === "string" ? item.agentId.trim() : "";
		const registeredAt =
			typeof item.registeredAt === "number" && Number.isFinite(item.registeredAt) ? item.registeredAt : 0;
		if (!profilePath || !agentId) continue;
		const canonical = canonicalizeProfilePath(profilePath);
		if (seen.has(canonical)) continue;
		seen.add(canonical);
		profiles.push({ profilePath: canonical, agentId, registeredAt });
	}
	return { version: 1, profiles };
}

export function registerProfileInRegistry(
	registryPath: string,
	profilePath: string,
	agentId: string,
): RegistryFile {
	const current = loadRegistry(registryPath);
	const canonical = canonicalizeProfilePath(profilePath);
	const nextProfiles = current.profiles.filter(entry => entry.profilePath !== canonical);
	const existing = current.profiles.find(entry => entry.profilePath === canonical);
	nextProfiles.push({
		profilePath: canonical,
		agentId: agentId.trim() || existing?.agentId || deriveAgentId(canonical),
		registeredAt: existing?.registeredAt || Date.now(),
	});
	const next: RegistryFile = { version: 1, profiles: nextProfiles };
	writePrivateJsonAtomic(registryPath, next);
	return next;
}

export function removeProfileFromRegistry(registryPath: string, profilePath: string): RegistryFile {
	const current = loadRegistry(registryPath);
	const canonical = canonicalizeProfilePath(profilePath);
	const nextProfiles = current.profiles.filter(entry => entry.profilePath !== canonical);
	const next: RegistryFile = { version: 1, profiles: nextProfiles };
	if (entryExists(registryPath) || nextProfiles.length !== current.profiles.length) {
		writePrivateJsonAtomic(registryPath, next);
	}
	return next;
}

function loadGlobalConfigRaw(configPath: string): GlobalConfigFile | null {
	if (!entryExists(configPath)) return null;
	const raw = readPrivateJsonFile(configPath, `config(${configPath})`);
	if (!isRecord(raw) || raw.version !== 1) {
		throw new ConfigError("invalid_config", `config(${configPath}): expected version 1 JSON object`);
	}
	return raw as unknown as GlobalConfigFile;
}

export function addProfileToConfig(
	configPath: string,
	profilePath: string,
	env: Record<string, string | undefined> = process.env,
): GlobalConfigFile {
	const existing = loadGlobalConfigRaw(configPath) ?? { version: 1, profiles: [] };
	const canonical = canonicalizeProfilePath(profilePath, env);
	const existingProfiles = Array.isArray(existing.profiles) ? existing.profiles : [];
	const canonicalExisting = new Set(existingProfiles.map(p => canonicalizeProfilePath(p, env)));
	const profiles = canonicalExisting.has(canonical) ? [...existingProfiles] : [...existingProfiles, canonical];
	const next: GlobalConfigFile = {
		version: 1,
		...(existing.defaults ? { defaults: existing.defaults } : {}),
		profiles,
		...(existing.agents ? { agents: existing.agents } : {}),
	};
	writePrivateJsonAtomic(configPath, next);
	return next;
}

export function removeProfileFromConfig(
	configPath: string,
	profilePath: string,
	env: Record<string, string | undefined> = process.env,
): GlobalConfigFile {
	const existing = loadGlobalConfigRaw(configPath) ?? { version: 1, profiles: [] };
	const canonical = canonicalizeProfilePath(profilePath, env);
	const existingProfiles = Array.isArray(existing.profiles) ? existing.profiles : [];
	const profiles = existingProfiles.filter(p => canonicalizeProfilePath(p, env) !== canonical);

	let agents: Record<string, LegacyAgentOverride> | undefined;
	let removedAgentEntry = false;
	if (existing.agents && isRecord(existing.agents)) {
		const filtered: Record<string, LegacyAgentOverride> = {};
		for (const [key, entry] of Object.entries(existing.agents)) {
			if (
				entry &&
				typeof entry.profilePath === "string" &&
				canonicalizeProfilePath(entry.profilePath, env) === canonical
			) {
				removedAgentEntry = true;
				continue;
			}
			filtered[key] = entry;
		}
		if (Object.keys(filtered).length > 0) agents = filtered;
	}

	const next: GlobalConfigFile = {
		version: 1,
		...(existing.defaults ? { defaults: existing.defaults } : {}),
		profiles,
		...(agents ? { agents } : {}),
	};
	if (entryExists(configPath) || profiles.length !== existingProfiles.length || removedAgentEntry) {
		writePrivateJsonAtomic(configPath, next);
	}
	return next;
}

export function writeSidecarJson(
	profilePath: string,
	sidecar: SidecarJsonConfig,
	env: Record<string, string | undefined> = process.env,
	options: { force?: boolean } = {},
): string {
	const canonical = canonicalizeProfilePath(profilePath, env);
	const sidecarPath = join(dirname(canonical), SIDECAR_JSON_FILENAME);
	if (entryExists(sidecarPath) && options.force !== true) {
		throw new ConfigError(
			"invalid_config",
			`sidecar already exists at ${sidecarPath}; pass --force to overwrite`,
		);
	}
	// Never chmod an existing profile directory (e.g. ~/.omp/agent/agents or ~/.my-agent); only set 0600 on the sidecar file.
	writePrivateJsonAtomic(sidecarPath, sidecar, { chmodDir: false });
	return sidecarPath;
}

export function loadDaemonConfiguration(
	env: Record<string, string | undefined> = process.env,
): LoadedDaemonConfig {
	const warnings: string[] = [];
	const configPath = resolveDefaultConfigPath(env);
	let defaults: DaemonDefaults = { ...DEFAULT_DAEMON_DEFAULTS };

	let globalCfg: GlobalConfigFile | null = null;
	if (entryExists(configPath)) {
		try {
			globalCfg = loadGlobalConfigRaw(configPath);
			if (globalCfg?.defaults && isRecord(globalCfg.defaults)) {
				defaults = applyDefaultsPatch(
					defaults,
					globalCfg.defaults as Record<string, unknown>,
					"config.defaults",
					warnings,
				);
			}
		} catch (err) {
			warnings.push(`config: ${(err as Error).message}`);
		}
	}

	defaults = applyEnvDefaultOverrides(defaults, env);

	const registryPath = env[REGISTRY_PATH_ENV]?.trim()
		? expandHome(env[REGISTRY_PATH_ENV]!, env)
		: defaults.registryPath
			? expandHome(defaults.registryPath, env)
			: resolveDefaultRegistryPath(env);

	let registry: RegistryFile = { version: 1, profiles: [] };
	try {
		registry = loadRegistry(registryPath);
	} catch (err) {
		warnings.push(`registry: ${(err as Error).message}`);
	}

	const agents = new Map<string, ResolvedAgentConfig>();
	const agentIdOwners = new Map<string, string>(); // agentId -> canonicalProfilePath

	const registerResolved = (canonical: string, resolved: ResolvedAgentConfig, label: string): void => {
		const existingForProfile = agents.get(canonical);
		const existingOwner = agentIdOwners.get(resolved.agentId);
		if (existingOwner && existingOwner !== canonical) {
			warnings.push(
				`${label}: duplicate agentId "${resolved.agentId}" already claimed by ${existingOwner}; skipped`,
			);
			return;
		}
		if (existingForProfile && existingForProfile.agentId !== resolved.agentId) {
			if (agentIdOwners.get(existingForProfile.agentId) === canonical) {
				agentIdOwners.delete(existingForProfile.agentId);
			}
		}
		agents.set(canonical, resolved);
		agentIdOwners.set(resolved.agentId, canonical);
	};

	const candidateProfiles = new Set<string>();
	if (Array.isArray(globalCfg?.profiles)) {
		for (const p of globalCfg.profiles) {
			if (typeof p === "string" && p.trim()) candidateProfiles.add(canonicalizeProfilePath(p, env));
		}
	}
	for (const entry of registry.profiles) {
		candidateProfiles.add(canonicalizeProfilePath(entry.profilePath, env));
	}

	for (const canonical of candidateProfiles) {
		try {
			const resolved = resolveSidecarForProfile(canonical, defaults, env, warnings);
			if (!resolved) {
				warnings.push(`profile ${canonical}: no matching ${SIDECAR_JSON_FILENAME} or ${SIDECAR_ENV_FILENAME} sidecar found`);
				continue;
			}
			registerResolved(canonical, resolved, `profile ${canonical}`);
		} catch (err) {
			warnings.push(`profile ${canonical}: ${(err as Error).message}`);
		}
	}

	if (globalCfg?.agents && isRecord(globalCfg.agents)) {
		const configDir = dirname(configPath);
		for (const [agentKey, rawOverride] of Object.entries(globalCfg.agents)) {
			if (!isRecord(rawOverride)) {
				warnings.push(`config.agents.${agentKey}: expected object`);
				continue;
			}
			const ov = rawOverride as unknown as LegacyAgentOverride;
			if (typeof ov.profilePath !== "string" || !ov.profilePath.trim()) {
				warnings.push(`config.agents.${agentKey}: missing profilePath`);
				continue;
			}
			const canonical = canonicalizeProfilePath(ov.profilePath, env);
			try {
				const resolved = buildResolvedAgentFromSidecarObject(
					canonical,
					ov,
					configDir,
					"config-override",
					defaults,
					env,
					`config.agents.${agentKey}`,
					warnings,
					agentKey,
				);
				registerResolved(canonical, resolved, `config.agents.${agentKey}`);
			} catch (err) {
				warnings.push(`config.agents.${agentKey}: ${(err as Error).message}`);
			}
		}
	}

	return {
		defaults,
		agents,
		warnings,
		configPath,
		registryPath,
	};
}

export const configModule: ConfigModuleApi = {
	canonicalizeProfilePath,
	assertPrivateRegularFile,
	loadDaemonConfiguration,
	resolveSidecarForProfile,
	loadRegistry,
	registerProfileInRegistry,
	removeProfileFromRegistry,
};
