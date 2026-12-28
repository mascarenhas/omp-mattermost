// Mention matching, channel wake policy, debounced coalescing, hard outbound rate limits,
// and the M8 autonomous outbound bot-loop breaker.

import type { DaemonDefaults, ResolvedChannelConfig, WakePolicy } from "../protocol.ts";

function escapeRegExp(literal: string): string {
	return literal.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/**
 * Strips triple-backtick fenced code blocks (including unclosed trailing fences) so mentions
 * inside code examples never wake an agent.
 */
export function stripFencedCodeBlocks(message: string): string {
	if (!message.includes("```")) return message;
	const lines = message.split(/\r?\n/);
	const out: string[] = [];
	let inFence = false;
	for (const line of lines) {
		const trimmed = line.trimStart();
		if (trimmed.startsWith("```")) {
			inFence = !inFence;
			continue;
		}
		if (!inFence) out.push(line);
	}
	return out.join("\n");
}

function buildMentionRegex(handle: string): RegExp {
	const escaped = escapeRegExp(handle);
	// Match @handle at word/handle boundaries:
	// - not preceded by [A-Za-z0-9._-] (prevents matching email addresses like foo@alpha)
	// - not followed by [A-Za-z0-9_-], nor by `.` followed by [A-Za-z0-9_-]
	//   (prevents @alpha matching @alpha-2, @alpha_bot, or @alpha.com, while allowing sentence-ending "@alpha.")
	return new RegExp(`(?:^|[^A-Za-z0-9._-])@${escaped}(?=$|[^A-Za-z0-9._-]|\\.(?![A-Za-z0-9_-]))`, "i");
}

const CHANNEL_WIDE_MENTION_RE =
	/(?:^|[^A-Za-z0-9._-])@(?:all|channel|here)(?=$|[^A-Za-z0-9._-]|\.(?![A-Za-z0-9_-]))/i;

/**
 * Word-boundary case-insensitive `@username` check outside triple-backtick fenced code blocks.
 */
export function isDirectMention(message: string, username: string): boolean {
	const normalized = username.trim().replace(/^@+/, "");
	if (!normalized || !message) return false;
	const visible = stripFencedCodeBlocks(message);
	if (!visible.includes("@")) return false;
	return buildMentionRegex(normalized).test(visible);
}

/**
 * Checks for Mattermost channel-wide mentions (`@all`, `@channel`, `@here`) outside fenced code blocks.
 */
export function isChannelWideMention(message: string): boolean {
	if (!message || !message.includes("@")) return false;
	const visible = stripFencedCodeBlocks(message);
	if (!visible.includes("@")) return false;
	return CHANNEL_WIDE_MENTION_RE.test(visible);
}

export interface EffectiveChannelWakePolicy {
	wake: WakePolicy;
	wakeOnChannelMentions: boolean;
	muted?: boolean;
}

/**
 * Evaluates whether an inbound post should wake the agent under the channel's effective policy.
 */
export function matchesWakePolicy(
	message: string,
	username: string,
	channelConfig: Pick<ResolvedChannelConfig, "wake" | "wakeOnChannelMentions"> & { muted?: boolean },
): boolean {
	if (channelConfig.muted || channelConfig.wake === "muted") return false;
	if (channelConfig.wake === "all") return true;
	if (isDirectMention(message, username)) return true;
	if (channelConfig.wakeOnChannelMentions && isChannelWideMention(message)) return true;
	return false;
}

// ============================================================================
// Debounced Coalescing Scheduler (500ms quiet / 2s cap)
// ============================================================================

export interface CoalesceSchedulerOptions {
	quietMs: number;
	maxMs: number;
	onFlush: () => void | Promise<void>;
	onError?: (err: unknown) => void;
	now?: () => number;
}

/**
 * Debounced per-agent flush scheduler: resets `quietMs` on each new arrival while enforcing a
 * hard `maxMs` cap from the first arrival in a burst.
 */
export class CoalesceScheduler {
	#quietMs: number;
	#maxMs: number;
	readonly #onFlush: () => void | Promise<void>;
	readonly #onError?: (err: unknown) => void;
	readonly #now: () => number;
	#firstEventAt: number | null = null;
	#quietTimer: Timer | null = null;
	#maxTimer: Timer | null = null;
	#stopped = false;

	constructor(options: CoalesceSchedulerOptions) {
		this.#quietMs = Math.max(0, options.quietMs);
		this.#maxMs = Math.max(0, options.maxMs);
		this.#onFlush = options.onFlush;
		this.#onError = options.onError;
		this.#now = options.now ?? Date.now;
	}

	get isPending(): boolean {
		return this.#firstEventAt !== null;
	}

	updateConfig(config: { quietMs: number; maxMs: number }): void {
		this.#quietMs = Math.max(0, config.quietMs);
		this.#maxMs = Math.max(0, config.maxMs);
	}

	schedule(): void {
		if (this.#stopped) return;
		const now = this.#now();
		if (this.#firstEventAt === null) {
			this.#firstEventAt = now;
			const maxDelay = this.#maxMs;
			if (maxDelay > 0) {
				this.#maxTimer = setTimeout(() => this.#fire(), maxDelay);
			}
		}
		if (this.#quietTimer !== null) {
			clearTimeout(this.#quietTimer);
			this.#quietTimer = null;
		}
		const elapsed = now - this.#firstEventAt;
		const remainingMax = this.#maxMs > 0 ? Math.max(0, this.#maxMs - elapsed) : this.#quietMs;
		const delay = this.#maxMs > 0 ? Math.min(this.#quietMs, remainingMax) : this.#quietMs;
		if (delay <= 0) {
			this.#fire();
			return;
		}
		this.#quietTimer = setTimeout(() => this.#fire(), delay);
	}

	flushNow(): void {
		if (this.#stopped || this.#firstEventAt === null) return;
		this.#fire();
	}

	cancel(): void {
		if (this.#quietTimer !== null) {
			clearTimeout(this.#quietTimer);
			this.#quietTimer = null;
		}
		if (this.#maxTimer !== null) {
			clearTimeout(this.#maxTimer);
			this.#maxTimer = null;
		}
		this.#firstEventAt = null;
	}

	stop(): void {
		this.#stopped = true;
		this.cancel();
	}

	#fire(): void {
		this.cancel();
		if (this.#stopped) return;
		try {
			const res = this.#onFlush();
			if (res && typeof (res as Promise<unknown>).catch === "function") {
				(res as Promise<unknown>).catch(err => this.#onError?.(err));
			}
		} catch (err) {
			this.#onError?.(err);
		}
	}
}

// ============================================================================
// Outbound Rate Limiter + M8 Autonomous Outbound Bot-Loop Breaker
// ============================================================================

export interface OutboundPolicyConfig {
	maxPostsPerMinute: number;
	maxBurstPosts: number;
	burstWindowMs: number;
	maxAutoOutboundReplies: number;
	autoOutboundWindowMs: number;
}

export interface OutboundRateCheckResult {
	allowed: boolean;
	retryAfterMs: number;
	remainingPerMin: number;
	reason?: string;
}

/** Handle for one outbound post in progress; it holds a slot until committed, consumed, or released. */
export interface OutboundSlotReservation {
	readonly reservedAt: number;
}

export interface OutboundPolicyState {
	tripped: boolean;
	reason?: string;
	remainingPerMin: number;
	recentAutoCount: number;
	nextResetAt?: number;
}

const MINUTE_MS = 60_000;

/**
 * Enforces hard per-agent outbound rate limits (`maxPostsPerMinute`, `maxBurstPosts` in `burstWindowMs`)
 * and the M8 autonomous outbound bot-loop breaker (#19/#27): trips after `maxAutoOutboundReplies`
 * autonomous outbound posts by THIS agent within `autoOutboundWindowMs` without an intervening human
 * inbound post or manual sync/reset. Silent agents never trip regardless of channel bot chatter.
 */
export class OutboundPolicyGuard {
	#config: OutboundPolicyConfig;
	readonly #now: () => number;
	/** Posts still uploading or awaiting createPost; they count against every window however long they take. */
	readonly #inFlight = new Set<OutboundSlotReservation>();
	/** Completion times, so limits apply to when posts were sent rather than when they were requested. */
	readonly #outboundTimestamps: number[] = [];
	readonly #autoOutboundTimestamps: number[] = [];

	constructor(
		config: Pick<
			DaemonDefaults,
			"maxPostsPerMinute" | "maxBurstPosts" | "burstWindowMs" | "maxAutoOutboundReplies" | "autoOutboundWindowMs"
		>,
		now: () => number = Date.now,
	) {
		this.#config = {
			maxPostsPerMinute: config.maxPostsPerMinute,
			maxBurstPosts: config.maxBurstPosts,
			burstWindowMs: config.burstWindowMs,
			maxAutoOutboundReplies: config.maxAutoOutboundReplies,
			autoOutboundWindowMs: config.autoOutboundWindowMs,
		};
		this.#now = now;
	}

	updateConfig(config: OutboundPolicyConfig): void {
		this.#config = { ...config };
	}

	#prune(now: number): void {
		const maxOutboundWindow = Math.max(MINUTE_MS, this.#config.burstWindowMs);
		const outboundCutoff = now - maxOutboundWindow;
		while (this.#outboundTimestamps.length > 0 && this.#outboundTimestamps[0]! <= outboundCutoff) {
			this.#outboundTimestamps.shift();
		}
		const autoCutoff = now - this.#config.autoOutboundWindowMs;
		while (this.#autoOutboundTimestamps.length > 0 && this.#autoOutboundTimestamps[0]! <= autoCutoff) {
			this.#autoOutboundTimestamps.shift();
		}
	}

	/** Counts in-flight posts plus those completed within `windowMs`. */
	#countRecentOutbound(now: number, windowMs: number): { count: number; oldestInWindow: number | null } {
		const cutoff = now - windowMs;
		let count = this.#inFlight.size;
		let oldestInWindow: number | null = null;
		for (const ts of this.#outboundTimestamps) {
			if (ts > cutoff) {
				if (oldestInWindow === null) oldestInWindow = ts;
				count++;
			}
		}
		return { count, oldestInWindow };
	}

	/** Checks hard rate limits without recording a post. */
	canPost(now: number = this.#now()): OutboundRateCheckResult {
		this.#prune(now);
		const minute = this.#countRecentOutbound(now, MINUTE_MS);
		const remainingPerMin =
			this.#config.maxPostsPerMinute > 0 ? Math.max(0, this.#config.maxPostsPerMinute - minute.count) : Number.MAX_SAFE_INTEGER;

		if (this.#config.maxBurstPosts > 0 && this.#config.burstWindowMs > 0) {
			const burst = this.#countRecentOutbound(now, this.#config.burstWindowMs);
			if (burst.count >= this.#config.maxBurstPosts) {
				const retryAfterMs = Math.max(1, (burst.oldestInWindow ?? now) + this.#config.burstWindowMs - now);
				return {
					allowed: false,
					retryAfterMs,
					remainingPerMin,
					reason: `Outbound burst limit reached (${this.#config.maxBurstPosts} posts per ${Math.round(this.#config.burstWindowMs / 1000)}s); retry in ${Math.ceil(retryAfterMs / 1000)}s`,
				};
			}
		}

		if (this.#config.maxPostsPerMinute > 0 && minute.count >= this.#config.maxPostsPerMinute) {
			const retryAfterMs = Math.max(1, (minute.oldestInWindow ?? now) + MINUTE_MS - now);
			return {
				allowed: false,
				retryAfterMs,
				remainingPerMin: 0,
				reason: `Outbound rate limit reached (${this.#config.maxPostsPerMinute} posts/min); retry in ${Math.ceil(retryAfterMs / 1000)}s`,
			};
		}

		return { allowed: true, retryAfterMs: 0, remainingPerMin };
	}

	/**
	 * #62 #7: Synchronously checks AND reserves an outbound rate-limit slot BEFORE awaiting HTTP createPost,
	 * preventing parallel calls from bypassing `maxPostsPerMinute` or `maxBurstPosts`.
	 */
	reserveOutboundSlot(now: number = this.#now()):
		| { allowed: true; reservation: OutboundSlotReservation; remainingPerMin: number }
		| { allowed: false; retryAfterMs: number; remainingPerMin: number; reason: string } {
		const check = this.canPost(now);
		if (!check.allowed) {
			return {
				allowed: false,
				retryAfterMs: check.retryAfterMs,
				remainingPerMin: check.remainingPerMin,
				reason: check.reason ?? "Outbound rate limit reached",
			};
		}
		const reservation: OutboundSlotReservation = { reservedAt: now };
		this.#inFlight.add(reservation);
		const minute = this.#countRecentOutbound(now, MINUTE_MS);
		const remainingPerMin =
			this.#config.maxPostsPerMinute > 0
				? Math.max(0, this.#config.maxPostsPerMinute - minute.count)
				: Number.MAX_SAFE_INTEGER;
		return {
			allowed: true,
			reservation,
			remainingPerMin,
		};
	}

	/** Commits a previously reserved slot after createPost succeeds (recording autonomous outbound count for M8 breaker). */
	commitOutboundSlot(
		reservation: OutboundSlotReservation,
		options?: { autonomous?: boolean; now?: number },
	): OutboundPolicyState {
		const now = options?.now ?? this.#now();
		if (this.consumeOutboundSlot(reservation, now) && options?.autonomous !== false) {
			this.#autoOutboundTimestamps.push(now);
		}
		return this.getState(now);
	}

	/**
	 * Settles a slot whose post may or may not exist (e.g. createPost timed out or returned 5xx): it counts
	 * against the hard limits from `now` but not toward the loop breaker. Returns false if already settled.
	 */
	consumeOutboundSlot(reservation: OutboundSlotReservation, now: number = this.#now()): boolean {
		if (!this.#inFlight.delete(reservation)) return false;
		this.#outboundTimestamps.push(now);
		return true;
	}

	/** Releases a reserved slot when a post definitely did not reach the server (e.g. local/4xx error before creation). */
	releaseOutboundSlot(reservation: OutboundSlotReservation): void {
		this.#inFlight.delete(reservation);
	}

	/** Records an outbound post by this agent and returns updated breaker + rate-limit state. */
	recordOutbound(options?: { autonomous?: boolean; now?: number }): OutboundPolicyState {
		const now = options?.now ?? this.#now();
		this.#prune(now);
		this.#outboundTimestamps.push(now);
		if (options?.autonomous !== false) {
			this.#autoOutboundTimestamps.push(now);
		}
		return this.getState(now);
	}

	/** Resets the M8 bot-loop breaker when a human posts in a supervised channel. */
	recordHumanInbound(): void {
		this.#autoOutboundTimestamps.length = 0;
	}

	/** Resets the M8 bot-loop breaker (e.g. `/mattermost sync` or `policy { resetBreaker: true }`). */
	resetBreaker(): void {
		this.#autoOutboundTimestamps.length = 0;
	}

	getState(now: number = this.#now()): OutboundPolicyState {
		this.#prune(now);
		const minute = this.#countRecentOutbound(now, MINUTE_MS);
		const remainingPerMin =
			this.#config.maxPostsPerMinute > 0 ? Math.max(0, this.#config.maxPostsPerMinute - minute.count) : 0;
		const limit = this.#config.maxAutoOutboundReplies;
		const recentAutoCount = this.#autoOutboundTimestamps.length;
		const tripped = limit > 0 && this.#config.autoOutboundWindowMs > 0 && recentAutoCount >= limit;
		if (!tripped) {
			return { tripped: false, remainingPerMin, recentAutoCount };
		}
		const oldest = this.#autoOutboundTimestamps[0]!;
		const nextResetAt = oldest + this.#config.autoOutboundWindowMs;
		const windowMin = Math.max(1, Math.round(this.#config.autoOutboundWindowMs / 60_000));
		return {
			tripped: true,
			reason: `Autonomous outbound loop guard paused wakes (${recentAutoCount}/${limit} autonomous posts in ${windowMin}m without human post or /mattermost sync)`,
			remainingPerMin,
			recentAutoCount,
			nextResetAt,
		};
	}
}
