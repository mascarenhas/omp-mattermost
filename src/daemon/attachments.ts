// Outbound attachment validation (secret denylist + extension/magic-byte allowlist), attachment
// metadata normalization, and the daemon's private 0700/0600 download cache.

import { isUtf8 } from "node:buffer";
import { createHash, randomBytes } from "node:crypto";
import {
	chmodSync,
	closeSync,
	constants as fsConstants,
	fstatSync,
	lstatSync,
	mkdirSync,
	openSync,
	readdirSync,
	readFileSync,
	readSync,
	realpathSync,
	renameSync,
	statSync,
	unlinkSync,
	utimesSync,
	writeFileSync,
} from "node:fs";
import { basename, dirname, extname, isAbsolute, join, resolve, sep } from "node:path";
import { resolveAgentDir, resolveHomeDir } from "../env.ts";
import {
	type AttachmentMeta,
	type DaemonDefaults,
	FILE_ID_RE,
	formatByteSize,
	type MattermostFileInfoRaw,
	type MattermostPostRaw,
	type PostAttachmentInput,
	sanitizeAttachmentName,
} from "../protocol.ts";
import { IpcError } from "./ipc.ts";

const OCTET_STREAM = "application/octet-stream";

// ============================================================================
// Attachment Metadata
// ============================================================================

export function fileInfoToMeta(info: MattermostFileInfoRaw): AttachmentMeta {
	return {
		fileId: info.id,
		name: info.name,
		mimeType: info.mime_type,
		size: info.size,
		...(info.width ? { width: info.width } : {}),
		...(info.height ? { height: info.height } : {}),
		...(info.extension ? { extension: info.extension } : {}),
	};
}

/**
 * Attachment metadata of `post` in `file_ids` order. IDs without `metadata.files` details reuse the
 * matching `known` entry, else a minimal placeholder (`size: 0`). A payload carrying no file fields
 * at all says nothing about attachments, so `known` is returned unchanged.
 */
export function attachmentsFromPost(post: MattermostPostRaw, known: readonly AttachmentMeta[] = []): AttachmentMeta[] {
	const files = post.metadata?.files;
	if (!post.file_ids && !files) return [...known];
	const ids = new Set(post.file_ids ?? files?.map(f => f.id));
	const out: AttachmentMeta[] = [];
	for (const id of ids) {
		const info = files?.find(f => f.id === id);
		out.push(
			info
				? fileInfoToMeta(info)
				: (known.find(k => k.fileId === id) ?? { fileId: id, name: "attachment", mimeType: OCTET_STREAM, size: 0 }),
		);
	}
	return out;
}

// ============================================================================
// Magic-Byte Detection
// ============================================================================

const PNG_MAGIC = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
/** Types whose magic bytes are always checked, so an unverified claim of one of them is never echoed back. */
const MAGIC_VERIFIED_MIMES: Readonly<Record<string, true>> = {
	"image/png": true,
	"image/jpeg": true,
	"image/webp": true,
	"image/gif": true,
	"application/pdf": true,
};
const SVG_DOCUMENT_RE = /^\uFEFF?(?:\s|<\?xml[^>]*>|<!--[\s\S]*?-->|<!doctype\s+svg[^>]*>)*<svg[\s>/]/i;

function sniffBinaryMime(buf: Buffer): string | null {
	if (buf.subarray(0, 8).equals(PNG_MAGIC)) return "image/png";
	if (buf.length >= 3 && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) return "image/jpeg";
	const head = buf.toString("latin1", 0, 12);
	if (head.startsWith("RIFF") && head.slice(8) === "WEBP") return "image/webp";
	if (head.startsWith("GIF87a") || head.startsWith("GIF89a")) return "image/gif";
	if (head.startsWith("%PDF-")) return "application/pdf";
	return null;
}

function isPlainText(buf: Buffer): boolean {
	return !buf.includes(0) && isUtf8(buf);
}

/** MIME type proven by the content, else `fallbackMime` unless the content disproves it. */
export function sniffMagicMime(bytes: Uint8Array, fallbackMime?: string): string {
	const buf = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
	const binary = sniffBinaryMime(buf);
	if (binary) return binary;
	if (SVG_DOCUMENT_RE.test(buf.toString("utf8", 0, 4_096)) && isPlainText(buf)) return "image/svg+xml";
	const claimed = fallbackMime?.split(";")[0]!.trim().toLowerCase();
	return fallbackMime && claimed && !Object.hasOwn(MAGIC_VERIFIED_MIMES, claimed) ? fallbackMime : OCTET_STREAM;
}

// ============================================================================
// Outbound Upload Validation
// ============================================================================

const UPLOAD_MIME_BY_EXT: Readonly<Record<string, string>> = {
	".png": "image/png",
	".jpg": "image/jpeg",
	".jpeg": "image/jpeg",
	".webp": "image/webp",
	".gif": "image/gif",
	".svg": "image/svg+xml",
	".pdf": "application/pdf",
	".txt": "text/plain",
	".md": "text/markdown",
	".csv": "text/csv",
};

const SECRET_FILENAME_RES: readonly RegExp[] = [
	/^\.env(\..+)?$/i,
	/\.env$/i,
	/^mattermost\.(json|env)$/i,
	/^auth\.json$/i,
	/^credentials(\..+)?$/i,
	/\.pem$/i,
	/\.key$/i,
	/\.p12$/i,
	/\.pfx$/i,
	/^id_(rsa|dsa|ecdsa|ed25519)(\.pub)?$/i,
	/^WHOAMI\.md$/i,
];
const PRIVATE_KEY_RE = /-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY(?: BLOCK)?-----/;
/** Shorter tokens would match ordinary text. */
const MIN_SCANNED_SECRET_LENGTH = 8;
/** Keeps the extension clear of `sanitizeAttachmentName`'s 120-character truncation. */
const MAX_UPLOAD_STEM_CHARS = 100;

export interface PrepareUploadOptions {
	limits: Pick<DaemonDefaults, "maxAttachmentsPerPost" | "maxUploadBytes" | "transcodePngToJpeg">;
	/** Daemon and agent config, sidecar, credential, and state files. */
	sensitivePaths: readonly string[];
	/** Bearer tokens that must never appear inside an uploaded file. */
	secrets?: readonly string[];
	env?: Record<string, string | undefined>;
}

export interface PreparedAttachment {
	filename: string;
	mimeType: string;
	bytes: Uint8Array<ArrayBuffer>;
}

function realpathOrSelf(path: string): string {
	try {
		return realpathSync(path);
	} catch {
		return path;
	}
}

function sensitiveDirs(env: Record<string, string | undefined>): string[] {
	const home = resolveHomeDir(env);
	const dirs = [
		join(home, ".ssh"),
		join(home, ".gnupg"),
		join(home, ".aws"),
		join(home, ".omp", "agent", "omp-mattermost"),
		join(resolveAgentDir(env), "omp-mattermost"),
		"/proc",
		"/sys",
		"/dev",
		"/etc",
	];
	return [...new Set(dirs.flatMap(dir => [dir, realpathOrSelf(dir)]))];
}

interface SecretGuard {
	paths: ReadonlySet<string>;
	/** `dev:ino` of each existing sensitive file, so hard links to them are refused too. */
	inodes: ReadonlySet<string>;
	dirs: readonly string[];
	secrets: readonly string[];
}

function buildSecretGuard(opts: PrepareUploadOptions): SecretGuard {
	const paths = new Set<string>();
	const inodes = new Set<string>();
	for (const path of opts.sensitivePaths) {
		paths.add(resolve(path));
		paths.add(realpathOrSelf(path));
		const st = statSync(path, { throwIfNoEntry: false });
		if (st) inodes.add(`${st.dev}:${st.ino}`);
	}
	return {
		paths,
		inodes,
		dirs: sensitiveDirs(opts.env ?? process.env),
		secrets: (opts.secrets ?? []).filter(s => s.length >= MIN_SCANNED_SECRET_LENGTH),
	};
}

function rejected(path: string, why: string): IpcError {
	return new IpcError("file_rejected", `Refusing attachment ${path}: ${why}`);
}

function assertNotSecretPath(path: string, guard: SecretGuard): void {
	if (guard.paths.has(path) || SECRET_FILENAME_RES.some(re => re.test(basename(path)))) {
		throw rejected(path, "credential, identity, or daemon-private file");
	}
	if (guard.dirs.some(dir => path === dir || path.startsWith(dir + sep))) {
		throw rejected(path, "located in a protected directory");
	}
}

/** Opens without following a final symlink and reads at most `maxBytes`, validating the opened descriptor. */
function readUploadFile(path: string, maxBytes: number, guard: SecretGuard): Buffer<ArrayBuffer> {
	let fd: number;
	try {
		// O_NONBLOCK keeps a FIFO from blocking the daemon in open(2).
		fd = openSync(path, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW | fsConstants.O_NONBLOCK);
	} catch (err) {
		const code = (err as NodeJS.ErrnoException).code;
		if (code === "ENOENT" || code === "ENOTDIR") throw new IpcError("file_not_found", `Attachment not found: ${path}`);
		throw rejected(path, code === "ELOOP" ? "symlinks are not allowed" : `cannot open (${code ?? "unknown error"})`);
	}
	try {
		const st = fstatSync(fd);
		if (!st.isFile()) throw rejected(path, "not a regular file");
		if (typeof process.getuid === "function" && st.uid !== process.getuid()) {
			throw rejected(path, "owned by another user");
		}
		if (guard.inodes.has(`${st.dev}:${st.ino}`)) throw rejected(path, "credential, identity, or daemon-private file");
		if (st.size === 0) throw rejected(path, "file is empty");
		if (st.size > maxBytes) {
			throw new IpcError("file_too_large", `Attachment ${path} exceeds the ${formatByteSize(maxBytes)} upload limit`);
		}

		// One spare byte detects a file that grew after fstat.
		const buf = Buffer.alloc(st.size + 1);
		let used = 0;
		while (used < buf.length) {
			const n = readSync(fd, buf, used, buf.length - used, null);
			if (n === 0) break;
			used += n;
		}
		if (used !== st.size) throw rejected(path, "file changed while it was being read");
		return buf.subarray(0, used);
	} finally {
		closeSync(fd);
	}
}

function assertContentMatchesExtension(path: string, name: string, buf: Buffer): string {
	const ext = extname(name).toLowerCase();
	const mimeType = Object.hasOwn(UPLOAD_MIME_BY_EXT, ext) ? UPLOAD_MIME_BY_EXT[ext] : undefined;
	if (!mimeType) {
		throw rejected(path, `unsupported file type "${ext || "none"}" (allowed: ${Object.keys(UPLOAD_MIME_BY_EXT).join(", ")})`);
	}
	const matches = Object.hasOwn(MAGIC_VERIFIED_MIMES, mimeType)
		? sniffBinaryMime(buf) === mimeType
		: isPlainText(buf) && (ext !== ".svg" || /<svg[\s>/]/i.test(buf.toString("utf8")));
	if (!matches) throw rejected(path, `content does not match its ${ext} extension`);
	return mimeType;
}

/** Sanitized display name that always keeps a real extension (the source's when the override has none). */
function uploadFilename(path: string, override: string | undefined): string {
	const requested = basename((override?.trim() || path).replaceAll("\\", "/"));
	const ext = extname(requested);
	const stem = ext ? requested.slice(0, -ext.length) : requested;
	return sanitizeAttachmentName(`${stem.slice(0, MAX_UPLOAD_STEM_CHARS)}${ext || extname(path)}`);
}

async function transcodeToJpeg(png: PreparedAttachment, maxBytes: number): Promise<PreparedAttachment> {
	try {
		const jpeg = await new Bun.Image(png.bytes).jpeg({ quality: 92 }).buffer();
		if (sniffBinaryMime(jpeg) !== "image/jpeg" || jpeg.length > maxBytes) return png;
		return {
			filename: png.filename.replace(/\.png$/i, ".jpg"),
			mimeType: "image/jpeg",
			bytes: new Uint8Array(jpeg),
		};
	} catch {
		// The transcode only works around a preview bug; the verified PNG is still a valid upload.
		return png;
	}
}

/** Validates and loads every requested attachment; throws `IpcError` before anything is uploaded. */
export async function prepareUploadAttachments(
	inputs: readonly PostAttachmentInput[],
	opts: PrepareUploadOptions,
): Promise<PreparedAttachment[]> {
	const { maxAttachmentsPerPost, maxUploadBytes, transcodePngToJpeg } = opts.limits;
	if (inputs.length > maxAttachmentsPerPost) {
		throw new IpcError("invalid_request", `Too many attachments: ${inputs.length} (max ${maxAttachmentsPerPost} per post)`);
	}
	const guard = buildSecretGuard(opts);
	const out: PreparedAttachment[] = [];
	for (const input of inputs) {
		if (!isAbsolute(input.path)) {
			throw new IpcError("invalid_request", `Attachment path must be absolute: "${input.path}"`);
		}
		const path = resolve(input.path);
		assertNotSecretPath(path, guard);
		let realPath: string;
		try {
			realPath = join(realpathSync(dirname(path)), basename(path));
		} catch {
			throw new IpcError("file_not_found", `Attachment not found: ${path}`);
		}
		assertNotSecretPath(realPath, guard);

		const buf = readUploadFile(realPath, maxUploadBytes, guard);
		// The source extension must qualify too, or a rename could smuggle out an unlisted type.
		assertContentMatchesExtension(path, path, buf);
		const filename = uploadFilename(path, input.filename);
		const mimeType = assertContentMatchesExtension(path, filename, buf);
		if (guard.secrets.some(secret => buf.includes(secret)) || PRIVATE_KEY_RE.test(buf.toString("latin1"))) {
			throw rejected(path, "content contains a bearer token or private key");
		}

		const prepared: PreparedAttachment = { filename, mimeType, bytes: buf };
		out.push(
			transcodePngToJpeg && mimeType === "image/png" ? await transcodeToJpeg(prepared, maxUploadBytes) : prepared,
		);
	}
	return out;
}

// ============================================================================
// Private Download Cache
// ============================================================================

const CACHE_TAG_FILENAME = "CACHEDIR.TAG";
const CACHE_TAG_CONTENT = "Signature: 8a477f597d28d172789f06886806bc55\n# omp-mattermost attachment cache\n";

export interface AttachmentCacheLimits {
	maxBytes: number;
	retentionDays: number;
}

export interface CachedFile {
	path: string;
	bytes: Buffer;
}

function agentDirName(agentId: string): string {
	const safe = agentId.replace(/[^A-Za-z0-9_-]/g, "_").slice(0, 64);
	return safe === agentId ? safe : `${safe}-${createHash("sha256").update(agentId).digest("hex").slice(0, 8)}`;
}

/** True for an existing directory of ours that is not reached through a symlink. */
function isOwnedDir(dir: string): boolean {
	const st = lstatSync(dir, { throwIfNoEntry: false });
	return st !== undefined && st.isDirectory() && (typeof process.getuid !== "function" || st.uid === process.getuid());
}

function unlinkIfPresent(path: string): void {
	try {
		unlinkSync(path);
	} catch (err) {
		if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
	}
}

/** `<root>/<agent>/<fileId>` cache of downloaded files, created on first write and pruned by age, then LRU. */
export class AttachmentCache {
	readonly #root: string;
	readonly #now: () => number;
	#limits: AttachmentCacheLimits;

	constructor(root: string, limits: AttachmentCacheLimits, now: () => number = Date.now) {
		this.#root = root;
		this.#limits = limits;
		this.#now = now;
	}

	updateLimits(limits: AttachmentCacheLimits): void {
		this.#limits = limits;
	}

	#filePath(agentId: string, fileId: string): string {
		if (!FILE_ID_RE.test(fileId)) throw new IpcError("invalid_request", "Invalid Mattermost file ID");
		return join(this.#root, agentDirName(agentId), fileId);
	}

	#touch(path: string): void {
		const seconds = this.#now() / 1_000;
		utimesSync(path, seconds, seconds);
	}

	/** Returns the cached file, or null when absent, not a private regular file, or not `expectedSize` bytes long. */
	get(agentId: string, fileId: string, expectedSize: number): CachedFile | null {
		const path = this.#filePath(agentId, fileId);
		if (!this.#hasValidRoot() || !isOwnedDir(dirname(path))) return null;
		let fd: number;
		try {
			fd = openSync(path, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW | fsConstants.O_NONBLOCK);
		} catch {
			return null;
		}
		try {
			const st = fstatSync(fd);
			const owned = typeof process.getuid !== "function" || st.uid === process.getuid();
			if (!st.isFile() || !owned || (st.mode & 0o777) !== 0o600 || st.size !== expectedSize) return null;
			const bytes = Buffer.alloc(st.size);
			let used = 0;
			while (used < bytes.length) {
				const n = readSync(fd, bytes, used, bytes.length - used, null);
				if (n === 0) return null;
				used += n;
			}
			this.#touch(path);
			return { path, bytes };
		} finally {
			closeSync(fd);
		}
	}

	put(agentId: string, fileId: string, bytes: Uint8Array): string {
		const path = this.#filePath(agentId, fileId);
		const dir = dirname(path);
		this.#ensureRoot();
		mkdirSync(dir, { recursive: true, mode: 0o700 });
		if (!isOwnedDir(dir)) throw new Error(`Attachment cache path is not a directory owned by this user: ${dir}`);
		chmodSync(dir, 0o700);
		const tmp = join(dir, `.${randomBytes(8).toString("hex")}.tmp`);
		try {
			writeFileSync(tmp, bytes, { mode: 0o600, flag: "wx" });
			chmodSync(tmp, 0o600);
			this.#touch(tmp);
			renameSync(tmp, path);
		} catch (err) {
			unlinkIfPresent(tmp);
			throw err;
		}
		this.prune(path);
		return path;
	}

	remove(agentId: string, fileId: string): void {
		const path = this.#filePath(agentId, fileId);
		if (this.#hasValidRoot() && isOwnedDir(dirname(path))) unlinkIfPresent(path);
	}

	/**
	 * Whether the root carries our own tag. Checked before anything under it is read, changed, or deleted,
	 * because a misconfigured `attachmentsDir` may hold the user's files or another program's cache.
	 */
	#hasValidRoot(): boolean {
		if (!isOwnedDir(this.#root)) return false;
		const tagPath = join(this.#root, CACHE_TAG_FILENAME);
		const tag = lstatSync(tagPath, { throwIfNoEntry: false });
		return tag !== undefined && tag.isFile() && readFileSync(tagPath, "utf8") === CACHE_TAG_CONTENT;
	}

	/** Creates and tags the root, or adopts an empty one; any other directory is refused untouched. */
	#ensureRoot(): void {
		if (!this.#hasValidRoot()) {
			mkdirSync(this.#root, { recursive: true, mode: 0o700 });
			if (!isOwnedDir(this.#root)) {
				throw new Error(`attachmentsDir is not a directory owned by this user: ${this.#root}`);
			}
			if (readdirSync(this.#root).length > 0) {
				throw new Error(`attachmentsDir is not empty and is not an omp-mattermost cache: ${this.#root}`);
			}
			writeFileSync(join(this.#root, CACHE_TAG_FILENAME), CACHE_TAG_CONTENT, { mode: 0o600, flag: "wx" });
		}
		chmodSync(this.#root, 0o700);
	}

	/** Drops files unused for `retentionDays`, then least-recently-used ones beyond `maxBytes` (never `keepPath`). */
	prune(keepPath?: string): void {
		if (!this.#hasValidRoot()) return;
		const cutoffMs = this.#now() - this.#limits.retentionDays * 86_400_000;
		const files: Array<{ path: string; size: number; mtimeMs: number }> = [];
		let total = 0;
		for (const agentDir of readdirSync(this.#root, { withFileTypes: true })) {
			if (!agentDir.isDirectory()) continue;
			const dir = join(this.#root, agentDir.name);
			for (const name of readdirSync(dir)) {
				const path = join(dir, name);
				const st = lstatSync(path, { throwIfNoEntry: false });
				if (!st?.isFile()) continue;
				if (path !== keepPath && st.mtimeMs < cutoffMs) {
					unlinkIfPresent(path);
					continue;
				}
				total += st.size;
				if (path !== keepPath) files.push({ path, size: st.size, mtimeMs: st.mtimeMs });
			}
		}
		if (total <= this.#limits.maxBytes) return;
		files.sort((a, b) => a.mtimeMs - b.mtimeMs);
		for (const file of files) {
			if (total <= this.#limits.maxBytes) break;
			unlinkIfPresent(file.path);
			total -= file.size;
		}
	}
}
