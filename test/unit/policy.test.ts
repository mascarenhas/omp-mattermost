import { afterEach, describe, expect, test, vi } from "bun:test";
import { DEFAULT_DAEMON_DEFAULTS } from "../../src/protocol.ts";
import {
	CoalesceScheduler,
	isChannelWideMention,
	isDirectMention,
	matchesWakePolicy,
	OutboundPolicyGuard,
	stripFencedCodeBlocks,
} from "../../src/daemon/policy.ts";

describe("mention and wake policy", () => {
	test("isDirectMention matches word boundaries case-insensitively and handles trailing punctuation", () => {
		expect(isDirectMention("@vega check this", "vega")).toBe(true);
		expect(isDirectMention("Hello @Vega!", "vega")).toBe(true);
		expect(isDirectMention("Please review @vega.", "vega")).toBe(true);
		expect(isDirectMention("Please review @vega. Next line.", "vega")).toBe(true);
		expect(isDirectMention("(@vega) ping", "vega")).toBe(true);
		expect(isDirectMention("**@vega**: thoughts?", "vega")).toBe(true);
		expect(isDirectMention("ping @vega's queue", "vega")).toBe(true);
		expect(isDirectMention("ping @agent-personal", "agent-personal")).toBe(true);

		// Negative boundaries
		expect(isDirectMention("email foo@vega.com", "vega")).toBe(false);
		expect(isDirectMention("contact user@vega", "vega")).toBe(false);
		expect(isDirectMention("ping @vega-2", "vega")).toBe(false);
		expect(isDirectMention("ping @vega_bot", "vega")).toBe(false);
		expect(isDirectMention("ping @vega.bot", "vega")).toBe(false);
		expect(isDirectMention("ping @agent-personal", "agent")).toBe(false);
		expect(isDirectMention("hello vega without at sign", "vega")).toBe(false);
		expect(isDirectMention("@vega", "")).toBe(false);
	});

	test("isDirectMention and isChannelWideMention ignore triple-backtick fenced code blocks", () => {
		const msg = [
			"Here is an example:",
			"```markdown",
			"@vega @all @channel @here do not wake",
			"```",
			"No mention outside the code block.",
		].join("\n");
		expect(isDirectMention(msg, "vega")).toBe(false);
		expect(isChannelWideMention(msg)).toBe(false);

		const unclosedFence = "intro\n```\n@vega inside unclosed fence";
		expect(isDirectMention(unclosedFence, "vega")).toBe(false);
		expect(stripFencedCodeBlocks(unclosedFence)).toBe("intro");

		const outsideAfterFence = "```\n@vega\n```\nNow really pinging @vega.";
		expect(isDirectMention(outsideAfterFence, "vega")).toBe(true);
	});

	test("matchesWakePolicy enforces all, mentions, muted, and wakeOnChannelMentions", () => {
		expect(matchesWakePolicy("plain message", "vega", { wake: "all", wakeOnChannelMentions: false })).toBe(true);
		expect(matchesWakePolicy("plain message", "vega", { wake: "all", wakeOnChannelMentions: false, muted: true })).toBe(
			false,
		);
		expect(matchesWakePolicy("@vega urgent", "vega", { wake: "muted", wakeOnChannelMentions: true })).toBe(false);
		expect(matchesWakePolicy("plain message", "vega", { wake: "mentions", wakeOnChannelMentions: true })).toBe(false);
		expect(matchesWakePolicy("hey @vega", "vega", { wake: "mentions", wakeOnChannelMentions: false })).toBe(true);
		expect(matchesWakePolicy("hey @all", "vega", { wake: "mentions", wakeOnChannelMentions: true })).toBe(true);
		expect(matchesWakePolicy("hey @channel", "vega", { wake: "mentions", wakeOnChannelMentions: true })).toBe(true);
		expect(matchesWakePolicy("hey @here", "vega", { wake: "mentions", wakeOnChannelMentions: true })).toBe(true);
		expect(matchesWakePolicy("hey @all", "vega", { wake: "mentions", wakeOnChannelMentions: false })).toBe(false);
	});
});

describe("CoalesceScheduler", () => {
	afterEach(() => {
		vi.useRealTimers();
	});

	test("debounces arrivals during quiet window and flushes once after quietMs", () => {
		vi.useFakeTimers();
		let flushes = 0;
		const scheduler = new CoalesceScheduler({
			quietMs: 500,
			maxMs: 2_000,
			onFlush: () => {
				flushes++;
			},
		});

		scheduler.schedule();
		vi.advanceTimersByTime(300);
		scheduler.schedule();
		vi.advanceTimersByTime(300);
		scheduler.schedule();
		expect(flushes).toBe(0);
		expect(scheduler.isPending).toBe(true);

		vi.advanceTimersByTime(500);
		expect(flushes).toBe(1);
		expect(scheduler.isPending).toBe(false);
		scheduler.stop();
	});

	test("flushes at maxMs cap under continuous arrivals", () => {
		vi.useFakeTimers();
		let flushes = 0;
		const scheduler = new CoalesceScheduler({
			quietMs: 500,
			maxMs: 2_000,
			onFlush: () => {
				flushes++;
			},
		});

		scheduler.schedule();
		for (let i = 0; i < 6; i++) {
			vi.advanceTimersByTime(350);
			scheduler.schedule();
		}
		expect(flushes).toBe(1);
		scheduler.stop();
	});

	test("cancel prevents pending flush and stop ignores subsequent schedules", () => {
		vi.useFakeTimers();
		let flushes = 0;
		const scheduler = new CoalesceScheduler({
			quietMs: 500,
			maxMs: 2_000,
			onFlush: () => {
				flushes++;
			},
		});

		scheduler.schedule();
		scheduler.cancel();
		vi.advanceTimersByTime(2_500);
		expect(flushes).toBe(0);

		scheduler.stop();
		scheduler.schedule();
		vi.advanceTimersByTime(2_500);
		expect(flushes).toBe(0);
	});
});

describe("OutboundPolicyGuard", () => {
	test("enforces burst limit (3/10s) and per-minute limit (10/60s)", () => {
		let now = 1_000_000;
		const guard = new OutboundPolicyGuard(DEFAULT_DAEMON_DEFAULTS, () => now);

		// 3 posts in burst window allowed
		for (let i = 0; i < 3; i++) {
			expect(guard.canPost(now).allowed).toBe(true);
			guard.recordOutbound({ now });
			now += 1_000;
		}
		// 4th within 10s hits burst limit
		const burstBlocked = guard.canPost(now);
		expect(burstBlocked.allowed).toBe(false);
		expect(burstBlocked.reason).toContain("burst");
		expect(burstBlocked.retryAfterMs).toBeGreaterThan(0);

		// Advance past 10s burst window and post up to 10 total within 60s
		now += 10_000;
		for (let i = 0; i < 3; i++) {
			expect(guard.canPost(now).allowed).toBe(true);
			guard.recordOutbound({ now });
			now += 500;
		}
		now += 10_000;
		for (let i = 0; i < 3; i++) {
			expect(guard.canPost(now).allowed).toBe(true);
			guard.recordOutbound({ now });
			now += 500;
		}
		now += 10_000;
		expect(guard.canPost(now).allowed).toBe(true);
		guard.recordOutbound({ now });

		// 11th within 60s hits per-minute limit
		const minBlocked = guard.canPost(now + 100);
		expect(minBlocked.allowed).toBe(false);
		expect(minBlocked.remainingPerMin).toBe(0);
		expect(minBlocked.reason).toContain("rate limit");

		// After oldest rolls off 60s window, allowed again
		now = 1_061_000;
		expect(guard.canPost(now).allowed).toBe(true);
	});

	test("M8 autonomous outbound loop breaker trips at 6 posts in 3 min and resets on human post, sync, or window expiry", () => {
		let now = 5_000_000;
		const guard = new OutboundPolicyGuard(
			{
				...DEFAULT_DAEMON_DEFAULTS,
				maxPostsPerMinute: 20,
				maxBurstPosts: 20,
			},
			() => now,
		);

		// Silent agent with zero outbound posts never trips
		expect(guard.getState(now).tripped).toBe(false);

		for (let i = 0; i < 5; i++) {
			const state = guard.recordOutbound({ autonomous: true, now });
			expect(state.tripped).toBe(false);
			expect(state.recentAutoCount).toBe(i + 1);
			now += 10_000;
		}

		// 6th autonomous outbound post within 3 min trips the breaker
		const tripped = guard.recordOutbound({ autonomous: true, now });
		expect(tripped.tripped).toBe(true);
		expect(tripped.reason).toContain("6/6");

		// Human inbound post immediately resets breaker (without erasing hard rate-limit history)
		guard.recordHumanInbound();
		const afterHuman = guard.getState(now);
		expect(afterHuman.tripped).toBe(false);
		expect(afterHuman.recentAutoCount).toBe(0);
		expect(afterHuman.remainingPerMin).toBe(14);

		// Trip again, then reset via manual sync (`resetBreaker`)
		for (let i = 0; i < 6; i++) {
			guard.recordOutbound({ autonomous: true, now });
			now += 1_000;
		}
		expect(guard.getState(now).tripped).toBe(true);
		guard.resetBreaker();
		expect(guard.getState(now).tripped).toBe(false);

		// Trip again, then verify natural window expiry after 3 minutes
		const windowStart = now;
		for (let i = 0; i < 6; i++) {
			guard.recordOutbound({ autonomous: true, now });
			now += 1_000;
		}
		expect(guard.getState(now).tripped).toBe(true);
		expect(guard.getState(windowStart + 180_001).tripped).toBe(false);
	});

	test("#62 #7: reserveOutboundSlot blocks synchronous parallel bursts and releaseOutboundSlot restores unused slots", () => {
		const now = 9_000_000;
		const guard = new OutboundPolicyGuard(
			{
				...DEFAULT_DAEMON_DEFAULTS,
				maxPostsPerMinute: 10,
				maxBurstPosts: 3,
				burstWindowMs: 10_000,
			},
			() => now,
		);

		const results = Array.from({ length: 12 }, () => guard.reserveOutboundSlot(now));
		const accepted = results.filter(r => r.allowed);
		const rejected = results.filter(r => !r.allowed);
		expect(accepted.length).toBe(3);
		expect(rejected.length).toBe(9);

		// Releasing one failed local/4xx reservation frees exactly one slot.
		const first = accepted[0]!;
		if (first.allowed) {
			guard.releaseOutboundSlot(first.reservation);
		}
		const retry = guard.reserveOutboundSlot(now);
		expect(retry.allowed).toBe(true);
		expect(guard.reserveOutboundSlot(now).allowed).toBe(false);
	});

	describe("slots held by slow posts", () => {
		let now: number;
		let guard: OutboundPolicyGuard;

		function reserve() {
			const res = guard.reserveOutboundSlot();
			if (!res.allowed) throw new Error(res.reason);
			return res.reservation;
		}

		function useLimits(limits: { maxPostsPerMinute: number; maxBurstPosts: number }): void {
			now = 9_000_000;
			guard = new OutboundPolicyGuard({ ...DEFAULT_DAEMON_DEFAULTS, ...limits }, () => now);
		}

		test.each([
			["per-minute", { maxPostsPerMinute: 1, maxBurstPosts: 5 }, 60_000],
			["burst", { maxPostsPerMinute: 5, maxBurstPosts: 1 }, 10_000],
		])("%s limit counts an upload that outlasts its window, then restarts at completion", (_name, limits, windowMs) => {
			useLimits(limits);
			const slow = reserve();
			now += 5 * 60_000;
			const blocked = guard.canPost();
			expect(blocked.allowed).toBe(false);
			expect(blocked.retryAfterMs).toBe(windowMs);

			guard.commitOutboundSlot(slow);
			now += windowMs - 1;
			expect(guard.canPost().allowed).toBe(false);
			now += 1;
			expect(guard.canPost().allowed).toBe(true);
		});

		test("releasing a slow reservation frees its slot at once", () => {
			useLimits({ maxPostsPerMinute: 1, maxBurstPosts: 1 });
			const slow = reserve();
			now += 120_000;
			guard.releaseOutboundSlot(slow);
			expect(guard.canPost().allowed).toBe(true);
			expect(guard.getState().remainingPerMin).toBe(1);
		});

		test("an ambiguous outcome uses the slot for one window without counting toward the loop breaker", () => {
			useLimits({ maxPostsPerMinute: 1, maxBurstPosts: 5 });
			const slow = reserve();
			now += 90_000;
			guard.consumeOutboundSlot(slow);
			expect(guard.canPost().allowed).toBe(false);
			expect(guard.getState().recentAutoCount).toBe(0);
			now += 60_000;
			expect(guard.canPost().allowed).toBe(true);
		});

		test("a slot settles only once", () => {
			useLimits({ maxPostsPerMinute: 3, maxBurstPosts: 3 });
			const slot = reserve();
			guard.commitOutboundSlot(slot);
			guard.commitOutboundSlot(slot);
			guard.consumeOutboundSlot(slot);
			guard.releaseOutboundSlot(slot);
			expect(guard.getState()).toMatchObject({ remainingPerMin: 2, recentAutoCount: 1 });
		});
	});
});
