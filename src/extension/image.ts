// Turns a downloaded attachment into an inline image block that vision providers accept.
// Uses the native `Bun.Image` directly: the host's own `utils/image-resize` is an internal subpath
// that the compiled `omp` binary does not promise to extensions.
//
// Attachment bytes come from untrusted peers, and an image a provider rejects stays in the
// session history and fails every later request. Anything that does not fully decode, or that is
// smaller than one vision patch, is therefore refused here instead of being sent.

import { closeSync, constants, fstatSync, openSync, readSync } from "node:fs";

export const VISION_IMAGE_MIMES: ReadonlySet<string> = new Set(["image/png", "image/jpeg", "image/webp", "image/gif"]);

/** Longest edge vision providers use before downscaling on their side. */
const DEFAULT_MAX_EDGE = 1568;
const DEFAULT_MAX_INLINE_BYTES = 1_500_000;
const DEFAULT_MAX_READ_BYTES = 25 * 1024 * 1024;
const FALLBACK_EDGE = 1024;
/** Edge of one vision patch; providers answer a hard 400 to anything smaller. */
const MIN_EDGE = 28;
/** Refused from the header alone, before any pixel buffer is allocated (decompression bombs). */
const MAX_PIXELS = 64_000_000;

export interface VisionImageOptions {
	maxEdge?: number;
	maxInlineBytes?: number;
	maxReadBytes?: number;
}

export type VisionImageResult =
	| {
			ok: true;
			image: { type: "image"; data: string; mimeType: string };
			width: number;
			height: number;
			originalWidth: number;
			originalHeight: number;
			wasResized: boolean;
			byteLength: number;
	  }
	| { ok: false; reason: string };

function readOwnedRegularFile(path: string, maxBytes: number): Uint8Array<ArrayBuffer> {
	// O_NONBLOCK keeps the open itself from hanging on a FIFO before `fstat` can refuse it.
	const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
	try {
		const st = fstatSync(fd);
		if (!st.isFile()) throw new Error("not a regular file");
		if (process.getuid && st.uid !== process.getuid()) throw new Error("file is owned by another user");
		if (st.size === 0) throw new Error("file is empty");
		if (st.size > maxBytes) throw new Error(`file is ${st.size} bytes (limit ${maxBytes})`);
		const bytes = new Uint8Array(st.size);
		let offset = 0;
		while (offset < bytes.byteLength) {
			const count = readSync(fd, bytes, offset, bytes.byteLength - offset, null);
			if (count === 0) throw new Error("file shrank while being read");
			offset += count;
		}
		return bytes;
	} finally {
		closeSync(fd);
	}
}

// Bun's JPEG and GIF decoders fill in missing pixel data instead of failing, so decoding does not
// reveal a truncated file. These walk the container to its end marker instead.

/** Follows segment lengths, so the end marker of a thumbnail embedded in metadata does not count. */
function isCompleteJpeg(bytes: Uint8Array): boolean {
	let offset = 2; // past the start-of-image marker
	let inScan = false;
	while (offset + 1 < bytes.byteLength) {
		if (bytes[offset] !== 0xff) {
			if (!inScan) return false;
			offset = bytes.indexOf(0xff, offset);
			if (offset === -1) return false;
			continue;
		}
		const marker = bytes[offset + 1]!;
		if (marker === 0xff) {
			offset++; // fill byte
		} else if (inScan && (marker === 0x00 || (marker >= 0xd0 && marker <= 0xd7))) {
			offset += 2; // stuffed 0xFF or restart marker inside scan data
		} else if (marker === 0xd9) {
			return inScan;
		} else {
			if (offset + 3 >= bytes.byteLength) return false;
			const length = (bytes[offset + 2]! << 8) | bytes[offset + 3]!;
			if (length < 2) return false;
			if (marker === 0xda) inScan = true;
			offset += 2 + length;
		}
	}
	return false;
}

/** Follows block lengths to the trailer. A read past the end yields `undefined`, which ends the walk. */
function isCompleteGif(bytes: Uint8Array): boolean {
	const colorTableBytes = (flags: number): number => (flags & 0x80 ? 3 * 2 ** ((flags & 0x07) + 1) : 0);
	let offset = 13 + colorTableBytes(bytes[10] ?? 0);
	let hasFrame = false;
	while (offset < bytes.byteLength) {
		const block = bytes[offset];
		if (block === 0x3b) return hasFrame;
		if (block === 0x2c) {
			hasFrame = true;
			offset += 11 + colorTableBytes(bytes[offset + 9] ?? 0); // descriptor and LZW code size
		} else if (block === 0x21) {
			offset += 2; // extension label
		} else {
			return false;
		}
		for (let size = bytes[offset]; size; size = bytes[offset]) offset += 1 + size;
		offset++; // zero-length terminator
	}
	return false;
}

function decode(bytes: Uint8Array<ArrayBuffer>): Bun.Image {
	return new Bun.Image(bytes, { maxPixels: MAX_PIXELS });
}

export async function prepareVisionImage(
	localPath: string,
	detectedMimeType: string,
	options: VisionImageOptions = {},
): Promise<VisionImageResult> {
	const maxEdge = options.maxEdge ?? DEFAULT_MAX_EDGE;
	const maxInlineBytes = options.maxInlineBytes ?? DEFAULT_MAX_INLINE_BYTES;
	try {
		const source = readOwnedRegularFile(localPath, options.maxReadBytes ?? DEFAULT_MAX_READ_BYTES);
		const { width: originalWidth, height: originalHeight, format } = await decode(source).metadata();
		const sourceMime = `image/${format}`;
		if (sourceMime !== detectedMimeType || !VISION_IMAGE_MIMES.has(sourceMime)) {
			return { ok: false, reason: `content is ${sourceMime}, expected ${detectedMimeType}` };
		}

		if (
			(sourceMime === "image/jpeg" && !isCompleteJpeg(source)) ||
			(sourceMime === "image/gif" && !isCompleteGif(source))
		) {
			return { ok: false, reason: `${sourceMime} data is truncated or malformed` };
		}

		const finish = (bytes: Uint8Array, mimeType: string, width: number, height: number): VisionImageResult => ({
			ok: true,
			image: { type: "image", data: Buffer.from(bytes).toString("base64"), mimeType },
			width,
			height,
			originalWidth,
			originalHeight,
			wasResized: width !== originalWidth || height !== originalHeight,
			byteLength: bytes.byteLength,
		});

		const longEdge = Math.max(originalWidth, originalHeight);
		const shortEdge = Math.min(originalWidth, originalHeight);
		const fitted = shortEdge * Math.min(1, maxEdge / longEdge);
		if (fitted < MIN_EDGE) {
			return {
				ok: false,
				reason: `${originalWidth}x${originalHeight} leaves an edge under ${MIN_EDGE}px, which vision models reject`,
			};
		}

		if (sourceMime !== "image/webp" && longEdge <= maxEdge && source.byteLength <= maxInlineBytes) {
			// `metadata()` reads only the header; decode every pixel before passing the bytes through.
			await decode(source).resize(16, 16, { fit: "inside" }).jpeg().bytes();
			return finish(source, sourceMime, originalWidth, originalHeight);
		}

		const resized = (edge: number): Bun.Image =>
			decode(source).resize(edge, edge, { fit: "inside", withoutEnlargement: true });
		const smallEdge = Math.min(maxEdge, FALLBACK_EDGE);
		const attempts: Array<{ mimeType: string; encode: () => Bun.Image }> = [
			{ mimeType: "image/jpeg", encode: () => resized(maxEdge).jpeg({ quality: 85 }) },
			{ mimeType: "image/jpeg", encode: () => resized(maxEdge).jpeg({ quality: 70 }) },
			{ mimeType: "image/jpeg", encode: () => resized(smallEdge).jpeg({ quality: 70 }) },
		];
		// JPEG has no alpha and paints transparent areas black, so formats that may carry alpha
		// become PNG when that fits.
		if (sourceMime !== "image/jpeg") {
			attempts.unshift({ mimeType: "image/png", encode: () => resized(maxEdge).png() });
		}
		for (const { mimeType, encode } of attempts) {
			const bytes = (await encode().bytes()) as Uint8Array<ArrayBuffer>;
			if (bytes.byteLength > maxInlineBytes) continue;
			const { width, height } = await decode(bytes).metadata();
			return finish(bytes, mimeType, width, height);
		}
		return { ok: false, reason: `still larger than ${maxInlineBytes} bytes after downscaling` };
	} catch (err) {
		return { ok: false, reason: err instanceof Error ? err.message : String(err) };
	}
}
