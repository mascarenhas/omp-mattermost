// `/mattermost` operator command, custom incoming-message renderer, and compact status widget.
// Strictly guards all UI operations behind `ctx.hasUI` so non-TUI swarm workers never crash.

import type {
	ExtensionAPI,
	ExtensionCommandContext,
	ExtensionContext,
	ExtensionRender,
	ExtensionTheme,
	MessageRenderOptions,
} from "@oh-my-pi/pi-coding-agent";
import { EXTENSION_NAME, INCOMING_CUSTOM_TYPE, STATUS_CUSTOM_TYPE } from "../env.ts";
import type { AgentStatusSnapshot, IncomingMessageDetails, LeaseHolderInfo } from "../protocol.ts";
import type { MattermostRuntime } from "./index.ts";
import { formatStatusOutput, type PresenceRole } from "./tools.ts";

const SUBCOMMANDS: Readonly<Record<string, string>> = Object.freeze({
	status: "Show daemon, WebSocket, lease, channel, and loop-breaker status",
	sync: "Reset loop breaker and pull any unread messages immediately",
	mute: "Mute autonomous wakes for a channel (or all channels): mute [channel]",
	unmute: "Unmute a channel (or all channels): unmute [channel]",
	reconnect: "Force IPC and Mattermost WebSocket reconnection",
	claim: "Take over the active presence lease from another live session",
});

type Level = "info" | "warning" | "error";

export interface WidgetRenderState {
	eligible: boolean;
	connected: boolean;
	role: PresenceRole;
	profileName: string | null;
	username: string | null;
	status: AgentStatusSnapshot | null;
	holder?: LeaseHolderInfo;
	lastError?: string;
	unconfigured?: boolean;
}

/**
 * Formats the compact one-line status widget for interactive TUI sessions:
 * - `mm alpha · #general · live`
 * - `mm alpha · #general · live · 3 unread`
 * - `mm alpha · #general · paused (loop guard)`
 * - `mm alpha · #general · standby (pid 1234)`
 * - `mm alpha · reconnecting`
 * Returns `undefined` when this session has no eligible Mattermost presence binding.
 */
export function formatWidgetLine(state: WidgetRenderState): string | undefined {
	if (!state.eligible) return undefined;
	const who = state.username || state.status?.username || state.profileName || "agent";
	if (state.unconfigured) return `mm ${who} · unconfigured`;
	if (!state.connected) {
		return state.lastError ? `mm ${who} · reconnecting` : `mm ${who} · daemon offline`;
	}

	const st = state.status;
	const chNames = st?.channels.map(c => `#${c.name}`).join(",") ?? "";
	const chPart = chNames ? ` · ${chNames}` : "";

	if (state.role === "standby") {
		const pid = state.holder?.pid ?? st?.leaseHolder?.pid;
		return `mm ${who}${chPart} · standby${pid ? ` (pid ${pid})` : ""}`;
	}

	const ws = st?.wsState ?? "connected";
	let modeTag: string;
	if (st?.loopBreakerTripped) {
		modeTag = "paused (loop guard)";
	} else if (ws === "connected") {
		modeTag = "live";
	} else if (ws === "backfilling") {
		modeTag = "syncing";
	} else {
		modeTag = "reconnecting";
	}

	const extras: string[] = [];
	if (st && st.unreadCount > 0) extras.push(`${st.unreadCount} unread`);
	if (st && st.channels.length > 0 && st.channels.every(c => c.muted)) extras.push("muted");
	if (st?.channels.some(c => Boolean(c.backfillGap))) extras.push("gap");
	if (st?.usingFallback) extras.push("fallback");

	return `mm ${who}${chPart} · ${modeTag}${extras.length > 0 ? ` · ${extras.join(" · ")}` : ""}`;
}

function wrapLine(line: string, width: number): string[] {
	const safeWidth = Math.max(20, width);
	if (line.length <= safeWidth) return [line];
	const out: string[] = [];
	for (let i = 0; i < line.length; i += safeWidth) {
		out.push(line.slice(i, i + safeWidth));
	}
	return out;
}

/** Custom renderer for `mattermost:incoming` messages in interactive TUI/Tern transcripts. */
export function renderIncomingMattermostMessage(
	message: { content: unknown; details?: IncomingMessageDetails },
	options: MessageRenderOptions,
	theme: ExtensionTheme,
): ExtensionRender | undefined {
	const details = message.details;
	const rawText = typeof message.content === "string" ? message.content : "";
	const reason = details?.reason ?? "live";
	const channels = details?.channels?.length ? details.channels.map(c => `#${c}`).join(", ") : "#mattermost";
	const verbatim = details?.verbatimCount ?? details?.postIds?.length ?? 0;
	const summarized = details?.summarizedCount ?? 0;
	const notSummarized = details?.notSummarizedCount ?? 0;

	const countParts = [`${verbatim} verbatim`];
	if (summarized > 0) countParts.push(`${summarized} summarized`);
	if (notSummarized > 0) countParts.push(`${notSummarized} omitted`);
	if (details?.preservedMentionCount && details.preservedMentionCount > 0) {
		countParts.push(`${details.preservedMentionCount} mention(s)`);
	}
	const header = theme.bold(`Mattermost [${reason}] · ${channels} · ${countParts.join(" · ")}`);

	return {
		isTranscriptBlockCompact: () => !options.expanded,
		render(width: number): readonly string[] {
			if (!options.expanded) {
				return wrapLine(header, width);
			}
			const rows: string[] = [...wrapLine(header, width)];
			for (const line of rawText.split("\n")) {
				rows.push(...wrapLine(line, width));
			}
			return rows;
		},
	};
}

function report(ctx: ExtensionContext, text: string, level: Level = "info"): void {
	if (ctx.hasUI) ctx.ui.notify(text, level);
	else (ctx.mode === "print" && level === "info" ? process.stdout : process.stderr).write(`${text}\n`);
}

function reportBlock(
	pi: ExtensionAPI,
	ctx: ExtensionContext,
	plainText: string,
	level: Level = "info",
): void {
	if (ctx.hasUI && ctx.mode === "tui") {
		pi.sendMessage(
			{
				customType: STATUS_CUSTOM_TYPE,
				content: plainText,
				display: true,
				excludeFromContext: true,
				details: { level },
			},
			{ triggerTurn: false },
		);
		if (!ctx.isIdle()) ctx.ui.notify(`${EXTENSION_NAME}: status queued for transcript at turn end`, "info");
	} else {
		(ctx.mode === "print" && level === "info" ? process.stdout : process.stderr).write(`${plainText}\n`);
	}
}

export function registerMattermostCommands(pi: ExtensionAPI, runtime: MattermostRuntime): void {
	pi.registerMessageRenderer<IncomingMessageDetails>(INCOMING_CUSTOM_TYPE, (message, options, theme) =>
		renderIncomingMattermostMessage(message, options, theme),
	);

	pi.registerCommand("mattermost", {
		description: "Control Mattermost presence daemon connection, sync, mute/unmute, reconnect, or claim lease",
		getArgumentCompletions(prefix: string) {
			const trimmed = prefix.trimStart();
			if (trimmed.includes(" ")) return null;
			const items = Object.entries(SUBCOMMANDS)
				.filter(([name]) => name.startsWith(trimmed))
				.map(([name, description]) => ({ value: name, label: name, description }));
			return items.length > 0 ? items : null;
		},
		async handler(rawArgs: string, ctx: ExtensionCommandContext): Promise<void> {
			const parts = rawArgs.trim().split(/\s+/).filter(Boolean);
			const sub = (parts[0] ?? "status").toLowerCase();
			const arg = parts[1];

			try {
				switch (sub) {
					case "status": {
						if (!runtime.boundProfilePath) {
							report(
								ctx,
								`Mattermost presence inactive${runtime.refusalReason ? `: ${runtime.refusalReason}` : " (no eligible identity profile bound)"}.`,
								"warning",
							);
							return;
						}
						const data = await runtime.fetchStatus(ctx);
						reportBlock(
							pi,
							ctx,
							formatStatusOutput(data.status, {
								daemonUptimeMs: data.daemonUptimeMs,
								supervisedAgents: data.supervisedAgents,
							}),
						);
						return;
					}
					case "sync": {
						const res = await runtime.manualSync(ctx);
						report(ctx, res.message, res.delivered ? "info" : "info");
						return;
					}
					case "mute": {
						await runtime.updatePolicy(ctx, { channel: arg, muted: true });
						report(ctx, `Muted Mattermost autonomous wakes${arg ? ` for #${arg.replace(/^#/, "")}` : ""}.`, "info");
						return;
					}
					case "unmute": {
						await runtime.updatePolicy(ctx, { channel: arg, muted: false });
						report(
							ctx,
							`Unmuted Mattermost autonomous wakes${arg ? ` for #${arg.replace(/^#/, "")}` : ""}.`,
							"info",
						);
						return;
					}
					case "reconnect": {
						const res = await runtime.reconnect(ctx);
						report(
							ctx,
							`Reconnected Mattermost presence (ipc=${res.ipcReconnected ? "ok" : "pending"}, ws=${res.wsTriggered ? "triggered" : "n/a"}).`,
							"info",
						);
						return;
					}
					case "claim": {
						const res = await runtime.claimLease(ctx);
						if (res.role === "active") {
							report(ctx, `Claimed active Mattermost lease for ${res.agentId} (@${res.username}).`, "info");
						} else {
							report(ctx, `Could not claim active lease (current role: ${res.role}).`, "warning");
						}
						return;
					}
					default: {
						const help = Object.entries(SUBCOMMANDS)
							.map(([k, desc]) => `  /mattermost ${k} — ${desc}`)
							.join("\n");
						report(ctx, `Unknown /mattermost subcommand "${sub}". Usage:\n${help}`, "warning");
					}
				}
			} catch (err) {
				report(ctx, `/mattermost ${sub} failed: ${err instanceof Error ? err.message : String(err)}`, "error");
			}
		},
	});
}
