import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { spawnSync } from "node:child_process";
import {
	chmodSync,
	existsSync,
	linkSync,
	lstatSync,
	mkdirSync,
	mkdtempSync,
	readdirSync,
	readFileSync,
	realpathSync,
	rmSync,
	symlinkSync,
	truncateSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { DEFAULT_DAEMON_DEFAULTS } from "../../src/protocol.ts";
import {
	AttachmentCache,
	prepareUploadAttachments,
	type PrepareUploadOptions,
	sniffMagicMime,
} from "../../src/daemon/attachments.ts";
import { IpcError } from "../../src/daemon/ipc.ts";

const PNG = Buffer.from(
	"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==",
	"base64",
);
const JPEG_HEAD = Buffer.from([0xff, 0xd8, 0xff, 0xe0, 0, 16]);
const WEBP_HEAD = Buffer.from("RIFF\x10\0\0\0WEBPVP8 ", "latin1");
const TOKEN = "synthetic-bearer-token";

let root: string;
let home: string;

beforeEach(() => {
	root = realpathSync(mkdtempSync(join(tmpdir(), "omp-mm-att-")));
	home = join(root, "home");
	mkdirSync(home);
});

afterEach(() => {
	rmSync(root, { recursive: true, force: true });
});

function writeFile(relPath: string, content: string | Uint8Array): string {
	const path = join(root, relPath);
	mkdirSync(dirname(path), { recursive: true });
	writeFileSync(path, content);
	return path;
}

function options(
	limits: Partial<PrepareUploadOptions["limits"]> = {},
	extra: Partial<PrepareUploadOptions> = {},
): PrepareUploadOptions {
	return {
		limits: { ...DEFAULT_DAEMON_DEFAULTS, ...limits },
		sensitivePaths: [],
		secrets: [TOKEN],
		env: { HOME: home },
		...extra,
	};
}

async function refusal(path: string, opts = options(), filename?: string): Promise<string> {
	try {
		await prepareUploadAttachments([{ path, filename }], opts);
		return "accepted";
	} catch (err) {
		if (!(err instanceof IpcError)) throw err;
		return err.code;
	}
}

describe("prepareUploadAttachments content allowlist", () => {
	test.each([
		["a.png", PNG, "image/png"],
		["A.PNG", PNG, "image/png"],
		["a.jpg", JPEG_HEAD, "image/jpeg"],
		["a.jpeg", JPEG_HEAD, "image/jpeg"],
		["a.webp", WEBP_HEAD, "image/webp"],
		["a.gif", "GIF89a...", "image/gif"],
		["a.pdf", "%PDF-1.7\n", "application/pdf"],
		["a.svg", '<?xml version="1.0"?><SVG xmlns="x"/>', "image/svg+xml"],
		["a.txt", "héllo", "text/plain"],
		["a.md", "# hi", "text/markdown"],
		["a.csv", "a,b\n1,2\n", "text/csv"],
	])("accepts %s", async (name, content, mimeType) => {
		const path = writeFile(name, content);
		const [prepared] = await prepareUploadAttachments([{ path }], options());
		expect(prepared).toMatchObject({ filename: name, mimeType });
		expect(Buffer.from(prepared!.bytes)).toEqual(readFileSync(path));
	});

	test.each([
		["text disguised as PNG", "a.png", "not an image"],
		["JPEG named .png", "a.png", JPEG_HEAD],
		["PNG disguised as PDF", "a.pdf", PNG],
		["binary disguised as text", "a.txt", new Uint8Array([65, 0, 66])],
		["invalid UTF-8 text", "a.md", new Uint8Array([0xc3, 0x28])],
		["SVG without an svg element", "a.svg", "<html></html>"],
		["JSON", "data.json", "{}"],
		["no extension", "README", "text"],
		["empty file", "a.txt", ""],
	])("rejects %s", async (_label, name, content) => {
		expect(await refusal(writeFile(name, content))).toBe("file_rejected");
	});

	test("a display name cannot launder the source type, escape its directory, or lose its extension", async () => {
		expect(await refusal(writeFile("data.json", "{}"), options(), "data.txt")).toBe("file_rejected");
		const text = writeFile("notes.txt", "hello");
		expect(await refusal(text, options(), "notes.png")).toBe("file_rejected");

		const names = await prepareUploadAttachments(
			[
				{ path: text, filename: "../../x\n[y].md" },
				{ path: text, filename: "report" },
				{ path: text, filename: `${"n".repeat(300)}.txt` },
			],
			options(),
		);
		expect(names[0]!.filename).toBe("x _y_.md");
		expect(names[1]!.filename).toBe("report.txt");
		expect(names[2]!.filename).toMatch(/^n{100}\.txt$/);
	});
});

describe("prepareUploadAttachments file and secret guards", () => {
	test("enforces count, absolute paths, existence, and size", async () => {
		const path = writeFile("a.txt", "x".repeat(2_000));
		const many = Array.from({ length: 3 }, () => ({ path }));
		expect(await prepareUploadAttachments(many, options({ maxAttachmentsPerPost: 3 }))).toHaveLength(3);
		await expect(prepareUploadAttachments(many, options({ maxAttachmentsPerPost: 2 }))).rejects.toMatchObject({
			code: "invalid_request",
		});
		expect(await refusal("a.txt")).toBe("invalid_request");
		expect(await refusal(join(root, "missing.txt"))).toBe("file_not_found");
		expect(await refusal(join(root, "missing-dir", "a.txt"))).toBe("file_not_found");
		expect(await refusal(path, options({ maxUploadBytes: 2_000 }))).toBe("accepted");
		expect(await refusal(path, options({ maxUploadBytes: 1_999 }))).toBe("file_too_large");
	});

	test("rejects symlinks, directories, and FIFOs without blocking", async () => {
		const link = join(root, "link.txt");
		symlinkSync(writeFile("a.txt", "x"), link);
		expect(await refusal(link)).toBe("file_rejected");

		const dir = join(root, "dir.txt");
		mkdirSync(dir);
		expect(await refusal(dir)).toBe("file_rejected");

		const fifo = join(root, "pipe.txt");
		expect(spawnSync("mkfifo", [fifo]).status).toBe(0);
		expect(await refusal(fifo)).toBe("file_rejected");
	});

	test.each([
		".env",
		".env.txt",
		"prod.env",
		"mattermost.json",
		"mattermost.env",
		"auth.json",
		"credentials",
		"credentials.csv",
		"server.pem",
		"server.key",
		"cert.p12",
		"cert.pfx",
		"id_ed25519",
		"id_rsa.pub",
		"whoami.md",
	])("rejects secret filename %s for its name", async name => {
		const path = writeFile(name, "harmless");
		await expect(prepareUploadAttachments([{ path }], options())).rejects.toThrow(/credential, identity/);
	});

	test("rejects protected directories, including through a symlinked parent", async () => {
		const key = writeFile("home/.ssh/notes.txt", "x");
		expect(await refusal(key)).toBe("file_rejected");
		symlinkSync(join(home, ".ssh"), join(root, "innocent"));
		expect(await refusal(join(root, "innocent", "notes.txt"))).toBe("file_rejected");

		const agentDir = join(root, "custom-agent");
		const state = writeFile("custom-agent/omp-mattermost/notes.txt", "x");
		expect(await refusal(state, options({}, { env: { HOME: home, PI_CODING_AGENT_DIR: agentDir } }))).toBe("file_rejected");
		expect(await refusal("/proc/self/status")).toBe("file_rejected");
	});

	test("rejects sensitive paths directly, through a symlinked parent, and through a hard link", async () => {
		const secret = writeFile("creds/token.txt", "opaque");
		const opts = options({}, { sensitivePaths: [secret, join(root, "not-created-yet")] });
		expect(await refusal(secret, opts)).toBe("file_rejected");

		symlinkSync(join(root, "creds"), join(root, "alias"));
		expect(await refusal(join(root, "alias", "token.txt"), opts)).toBe("file_rejected");

		const hardLink = join(root, "copy.txt");
		linkSync(secret, hardLink);
		expect(await refusal(hardLink, opts)).toBe("file_rejected");
		expect(await refusal(writeFile("other.txt", "opaque"), opts)).toBe("accepted");
	});

	test("rejects content carrying a bearer token or private key, without echoing it", async () => {
		const leak = writeFile("log.txt", `Authorization: Bearer ${TOKEN}\n`);
		const err = await prepareUploadAttachments([{ path: leak }], options()).catch((e: unknown) => e);
		expect(err).toMatchObject({ code: "file_rejected" });
		expect((err as Error).message).not.toContain(TOKEN);
		expect(await refusal(writeFile("key.txt", "-----BEGIN OPENSSH PRIVATE KEY-----\nabc"))).toBe("file_rejected");
	});
});

describe("transcodePngToJpeg", () => {
	test("re-encodes PNG as a renamed JPEG only when enabled", async () => {
		const path = writeFile("chart.png", PNG);
		const [jpeg] = await prepareUploadAttachments([{ path }], options({ transcodePngToJpeg: true }));
		expect(jpeg).toMatchObject({ filename: "chart.jpg", mimeType: "image/jpeg" });
		expect(await new Bun.Image(jpeg!.bytes).metadata()).toEqual({ width: 1, height: 1, format: "jpeg" });

		const [png] = await prepareUploadAttachments([{ path }], options());
		expect(png!.filename).toBe("chart.png");
	});

	test("falls back to the original PNG when it cannot be decoded or the JPEG exceeds the cap", async () => {
		const truncated = writeFile("broken.png", PNG.subarray(0, 40));
		const [broken] = await prepareUploadAttachments([{ path: truncated }], options({ transcodePngToJpeg: true }));
		expect(broken).toMatchObject({ filename: "broken.png", mimeType: "image/png" });

		// A 1x1 JPEG carries hundreds of bytes of tables, so it outgrows a cap the PNG just fits.
		const path = writeFile("tiny.png", PNG);
		const [tiny] = await prepareUploadAttachments(
			[{ path }],
			options({ transcodePngToJpeg: true, maxUploadBytes: PNG.length }),
		);
		expect(tiny!.filename).toBe("tiny.png");
	});
});

describe("sniffMagicMime", () => {
	test("trusts content over the claim and never echoes a disproved claim", () => {
		expect(sniffMagicMime(PNG, "text/plain")).toBe("image/png");
		expect(sniffMagicMime(JPEG_HEAD, "image/png")).toBe("image/jpeg");
		expect(sniffMagicMime(WEBP_HEAD)).toBe("image/webp");
		expect(sniffMagicMime(Buffer.from("GIF87a"))).toBe("image/gif");
		expect(sniffMagicMime(Buffer.from("%PDF-1.4"))).toBe("application/pdf");
		expect(sniffMagicMime(Buffer.from('<?xml version="1.0"?>\n<!-- c -->\n<svg width="1"/>'))).toBe("image/svg+xml");
		expect(sniffMagicMime(Buffer.from("see <svg> tags"), "text/plain")).toBe("text/plain");
		expect(sniffMagicMime(Buffer.from("not an image"), "image/png")).toBe("application/octet-stream");
		expect(sniffMagicMime(Buffer.from("PK\x03\x04"), "application/zip")).toBe("application/zip");
		expect(sniffMagicMime(Buffer.from("??"))).toBe("application/octet-stream");
	});
});

describe("AttachmentCache", () => {
	const DAY_MS = 86_400_000;
	let now: number;
	let cacheRoot: string;

	beforeEach(() => {
		now = 1_800_000_000_000;
		cacheRoot = join(root, "cache");
	});

	function cache(maxBytes = 1_000_000, retentionDays = 14): AttachmentCache {
		return new AttachmentCache(cacheRoot, { maxBytes, retentionDays }, () => now);
	}

	test("creates nothing until the first write, then stores 0600 files under 0700 per-agent directories", () => {
		const c = cache();
		c.prune();
		expect(c.get("vega", "f1", 4)).toBeNull();
		expect(existsSync(cacheRoot)).toBe(false);

		const path = c.put("vega", "f1", Buffer.from("data"));
		expect(path).toBe(join(cacheRoot, "vega", "f1"));
		expect(lstatSync(path).mode & 0o777).toBe(0o600);
		expect(lstatSync(dirname(path)).mode & 0o777).toBe(0o700);
		expect(lstatSync(cacheRoot).mode & 0o777).toBe(0o700);
		expect(readdirSync(dirname(path))).toEqual(["f1"]);
		expect(c.get("vega", "f1", 4)?.bytes.toString()).toBe("data");
		expect(c.get("other", "f1", 4)).toBeNull();
	});

	test("confines hostile agent and file ids to the cache root", () => {
		const c = cache();
		const dirs = ["../../evil", "..", "a/b", "a_b"].map(agent => dirname(c.put(agent, "f1", Buffer.from("x"))));
		for (const dir of dirs) expect(dirname(dir)).toBe(cacheRoot);
		expect(new Set(dirs).size).toBe(4);
		expect(() => c.put("vega", "../f1", Buffer.from("x"))).toThrow(IpcError);
	});

	test("treats symlinked, loosened, or resized entries as misses", () => {
		const c = cache();
		const path = c.put("vega", "f1", Buffer.from("data"));
		chmodSync(path, 0o644);
		expect(c.get("vega", "f1", 4)).toBeNull();

		c.put("vega", "f1", Buffer.from("data"));
		expect(c.get("vega", "f1", 4)).not.toBeNull();
		truncateSync(path, 2);
		expect(c.get("vega", "f1", 4)).toBeNull();

		rmSync(path);
		symlinkSync(writeFile("target", "data"), path);
		expect(c.get("vega", "f1", 4)).toBeNull();
	});

	test("evicts least-recently-used files across agents but never the one just written", () => {
		const c = cache(1_300);
		const block = Buffer.alloc(400);
		for (const [agent, id] of [["vega", "a"], ["lyra", "b"], ["vega", "c"]] as const) {
			c.put(agent, id, block);
			now += 1_000;
		}
		expect(c.get("vega", "a", 400)).not.toBeNull(); // refreshes "a"
		now += 1_000;
		c.put("vega", "d", block);
		expect(c.get("lyra", "b", 400)).toBeNull();
		expect(c.get("vega", "a", 400)).not.toBeNull();
		expect(c.get("vega", "c", 400)).not.toBeNull();

		c.put("vega", "huge", Buffer.alloc(5_000));
		expect(readdirSync(join(cacheRoot, "vega"))).toEqual(["huge"]);
	});

	test("drops files unused past retention", () => {
		const c = cache(1_000_000, 2);
		c.put("vega", "old", Buffer.from("x"));
		now += DAY_MS;
		c.put("vega", "recent", Buffer.from("x"));
		now += DAY_MS + 1_000;
		c.prune();
		expect(readdirSync(join(cacheRoot, "vega"))).toEqual(["recent"]);
	});

	test("remove deletes one entry and tolerates a missing one", () => {
		const c = cache();
		c.remove("vega", "f1");
		c.put("vega", "f1", Buffer.from("x"));
		c.put("vega", "f2", Buffer.from("x"));
		c.remove("vega", "f1");
		expect(readdirSync(join(cacheRoot, "vega"))).toEqual(["f2"]);
	});

	test("adopts an empty directory", () => {
		mkdirSync(cacheRoot, { mode: 0o755 });
		cache().put("vega", "f1", Buffer.from("x"));
		expect(lstatSync(cacheRoot).mode & 0o777).toBe(0o700);
	});

	describe("roots that are not ours", () => {
		const STANDARD_SIGNATURE = "Signature: 8a477f597d28d172789f06886806bc55\n";

		/** Exercises every operation and expects `victim`, its mtime, and both directory modes to be unchanged. */
		function expectUntouched(dir: string): void {
			const victim = join(dir, "vega", "f1");
			mkdirSync(dirname(victim), { recursive: true });
			writeFileSync(victim, "keep", { mode: 0o600 });
			chmodSync(victim, 0o600);
			chmodSync(dir, 0o755);
			chmodSync(dirname(victim), 0o755);
			const { mtimeMs } = lstatSync(victim);
			const entries = readdirSync(dir);

			const c = cache(1, 1);
			now = mtimeMs + 400 * DAY_MS;
			c.prune();
			c.remove("vega", "f1");
			expect(c.get("vega", "f1", 4)).toBeNull();
			expect(() => c.put("vega", "f2", Buffer.from("x"))).toThrow(/attachmentsDir is not/);

			expect(readFileSync(victim, "utf8")).toBe("keep");
			expect(lstatSync(victim).mtimeMs).toBe(mtimeMs);
			expect(lstatSync(dir).mode & 0o777).toBe(0o755);
			expect(lstatSync(dirname(victim)).mode & 0o777).toBe(0o755);
			expect(readdirSync(dir)).toEqual(entries);
		}

		test("an untagged directory with files is left alone", () => {
			mkdirSync(cacheRoot);
			expectUntouched(cacheRoot);
		});

		test("another program's cache is left alone", () => {
			writeFile("cache/CACHEDIR.TAG", `${STANDARD_SIGNATURE}# Other cache\n`);
			expectUntouched(cacheRoot);
		});

		test("a symlinked root or a symlinked tag is left alone, even if the target is one of our caches", () => {
			const real = join(root, "real");
			new AttachmentCache(real, { maxBytes: 1_000, retentionDays: 14 }).put("seed", "s", Buffer.from("x"));
			symlinkSync(real, cacheRoot);
			expectUntouched(real);

			rmSync(cacheRoot);
			mkdirSync(cacheRoot);
			symlinkSync(join(real, "CACHEDIR.TAG"), join(cacheRoot, "CACHEDIR.TAG"));
			expectUntouched(cacheRoot);
		});
	});

	test("never reads or writes through a symlinked agent directory", () => {
		const c = cache();
		c.put("lyra", "f1", Buffer.from("data"));
		const outside = join(root, "outside");
		mkdirSync(outside, { mode: 0o755 });
		writeFileSync(join(outside, "f1"), "keep", { mode: 0o600 });
		symlinkSync(outside, join(cacheRoot, "vega"));
		expect(c.get("vega", "f1", 4)).toBeNull();
		c.remove("vega", "f1");
		expect(() => c.put("vega", "f2", Buffer.from("x"))).toThrow(/not a directory owned/);
		expect(readdirSync(outside)).toEqual(["f1"]);
	});
});
