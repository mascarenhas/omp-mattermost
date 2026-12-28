#!/usr/bin/env bun
// omp-mattermostd CLI entrypoint: `serve`, `add-profile`, `remove-profile`, `status`.

import { randomUUID } from "node:crypto";
import { existsSync, readFileSync, unlinkSync } from "node:fs";
import { createConnection } from "node:net";
import { dirname, join } from "node:path";
import {
	DAEMON_NAME,
	resolveDefaultConfigPath,
	resolveDefaultPidPath,
	resolveDefaultRegistryPath,
	resolveDefaultSocketPath,
	SIDECAR_ENV_FILENAME,
	SIDECAR_JSON_FILENAME,
} from "../env.ts";
import {
	type AgentStatusSnapshot,
	type IpcClientRequest,
	type IpcResponse,
	type PingOkData,
	redactSecrets,
	type SidecarJsonConfig,
	type StatusOkData,
	type WakePolicy,
} from "../protocol.ts";
import {
	addProfileToConfig,
	assertPrivateRegularFile,
	canonicalizeProfilePath,
	loadDaemonConfiguration,
	parseEnvFileStrict,
	removeProfileFromConfig,
	removeProfileFromRegistry,
	resolveSidecarForProfile,
	writePrivateTextAtomic,
	writeSidecarJson,
} from "./config.ts";
import { MattermostClient } from "./mm-client.ts";
import { createDefaultSupervisorDeps, DaemonSupervisor } from "./supervisor.ts";

const VALID_WAKE: Record<WakePolicy, true> = { all: true, mentions: true, muted: true };

function usage(): string {
	return [
		`Usage: ${DAEMON_NAME} <command> [options]`,
		"",
		"Commands:",
		"  serve                                  Run the Mattermost presence daemon (default)",
		"  add-profile --profile <WHOAMI.md>      Verify sidecar, add profile to config.json, and SIGHUP daemon",
		"    [--env-file <path>]                  Create 0600 sidecar mattermost.json pointing at an existing 0600 .env file",
		"    [--force]                            Overwrite an existing mattermost.json when used with --env-file",
		"    [--wake <all|mentions|muted>]        Default wake policy when creating a new sidecar (requires --env-file)",
		"    [--channel-name <name>]              Channel label when creating a new sidecar (default: default; requires --env-file)",
		"    [--offline]                          Skip live Mattermost users/me verification",
		"    [--no-reload]                        Do not send SIGHUP to a running daemon",
		"  remove-profile --profile <WHOAMI.md>   Remove profile from config.json + registry.json and SIGHUP daemon",
		"    [--no-reload]                        Do not send SIGHUP to a running daemon",
		"  status [--profile <WHOAMI.md>] [--json] Query running daemon status over the 0600 Unix socket",
		"  -h, --help                             Show this help message",
	].join("\n");
}

function readLiveDaemonPid(pidPath: string): number | null {
	if (!existsSync(pidPath)) return null;
	try {
		const raw = readFileSync(pidPath, "utf8").trim();
		const pid = Number.parseInt(raw, 10);
		if (!Number.isInteger(pid) || pid <= 0) return null;
		process.kill(pid, 0);
		return pid;
	} catch {
		return null;
	}
}

function signalDaemonReload(pidPath: string): { reloaded: boolean; pid?: number } {
	const pid = readLiveDaemonPid(pidPath);
	if (pid === null) return { reloaded: false };
	try {
		process.kill(pid, "SIGHUP");
		return { reloaded: true, pid };
	} catch {
		return { reloaded: false };
	}
}

function sendSingleIpcRequest<T>(
	socketPath: string,
	req: IpcClientRequest,
	timeoutMs = 5_000,
): Promise<IpcResponse<T>> {
	const { promise, resolve, reject } = Promise.withResolvers<IpcResponse<T>>();
	const sock = createConnection({ path: socketPath });
	let buffer = "";
	let done = false;

	const finishOk = (resp: IpcResponse<T>): void => {
		if (done) return;
		done = true;
		clearTimeout(timer);
		sock.destroy();
		resolve(resp);
	};
	const finishErr = (err: Error): void => {
		if (done) return;
		done = true;
		clearTimeout(timer);
		sock.destroy();
		reject(err);
	};

	const timer = setTimeout(() => finishErr(new Error(`IPC request ${req.type} timed out after ${timeoutMs}ms`)), timeoutMs);

	sock.once("connect", () => {
		sock.write(`${JSON.stringify(req)}\n`);
	});
	sock.on("data", chunk => {
		buffer += chunk.toString("utf8");
		let idx: number;
		while ((idx = buffer.indexOf("\n")) !== -1) {
			const line = buffer.slice(0, idx).replace(/\r$/, "").trim();
			buffer = buffer.slice(idx + 1);
			if (!line) continue;
			let parsed: unknown;
			try {
				parsed = JSON.parse(line);
			} catch {
				continue;
			}
			if (parsed && typeof parsed === "object" && "id" in parsed && parsed.id === req.id && "ok" in parsed) {
				finishOk(parsed as IpcResponse<T>);
				return;
			}
		}
	});
	sock.once("error", err => finishErr(err));
	sock.once("close", () => {
		if (!done) finishErr(new Error("Daemon closed IPC connection before responding"));
	});

	return promise;
}

interface ParsedFlags {
	positionals: string[];
	values: Map<string, string>;
	booleans: Set<string>;
}

function parseFlags(argv: readonly string[], valueFlags: Readonly<Record<string, true>>): ParsedFlags {
	const positionals: string[] = [];
	const values = new Map<string, string>();
	const booleans = new Set<string>();
	for (let i = 0; i < argv.length; i++) {
		const arg = argv[i]!;
		if (arg === "-h" || arg === "--help") {
			booleans.add("help");
		} else if (arg.startsWith("--")) {
			const eq = arg.indexOf("=");
			const key = eq >= 0 ? arg.slice(2, eq) : arg.slice(2);
			if (Object.hasOwn(valueFlags, key)) {
				const val = eq >= 0 ? arg.slice(eq + 1) : argv[++i];
				if (val === undefined || val.startsWith("--")) {
					throw new Error(`Flag --${key} requires a value`);
				}
				values.set(key, val);
			} else if (eq >= 0) {
				throw new Error(`Unexpected value for boolean flag --${key}`);
			} else {
				booleans.add(key);
			}
		} else {
			positionals.push(arg);
		}
	}
	return { positionals, values, booleans };
}

async function cmdServe(env: Record<string, string | undefined>): Promise<number> {
	const log = (level: "info" | "warn" | "error", msg: string): void => {
		const line = `[${new Date().toISOString()}] [${DAEMON_NAME}] [${level}] ${msg}\n`;
		if (level === "info") process.stdout.write(line);
		else process.stderr.write(line);
	};

	const pidPath = resolveDefaultPidPath(env);
	const supervisor = new DaemonSupervisor({
		deps: createDefaultSupervisorDeps({ env, onLog: log }),
	});

	await supervisor.start();
	writePrivateTextAtomic(pidPath, `${process.pid}\n`);
	log("info", `Listening on ${supervisor.socketPath} (db=${supervisor.dbPath}, agents=${supervisor.getSupervisedAgentCount()})`);

	const { promise: donePromise, resolve: resolveDone } = Promise.withResolvers<number>();
	let stopping = false;

	const cleanupPid = (): void => {
		try {
			if (existsSync(pidPath) && readFileSync(pidPath, "utf8").trim() === String(process.pid)) {
				unlinkSync(pidPath);
			}
		} catch {
			// ignore
		}
	};

	const onReload = (): void => {
		try {
			const res = supervisor.reloadConfig();
			log(
				"info",
				`Reloaded configuration (added=${res.added.length}, updated=${res.updated.length}, removed=${res.removed.length})`,
			);
		} catch (err) {
			log("error", `SIGHUP reload failed: ${err instanceof Error ? err.message : String(err)}`);
		}
	};

	const onShutdown = (sig: string): void => {
		if (stopping) return;
		stopping = true;
		log("info", `Received ${sig}; shutting down...`);
		process.off("SIGHUP", onReload);
		process.off("SIGINT", onSigInt);
		process.off("SIGTERM", onSigTerm);
		void supervisor
			.stop()
			.catch(err => log("error", `Shutdown error: ${err instanceof Error ? err.message : String(err)}`))
			.finally(() => {
				cleanupPid();
				resolveDone(0);
			});
	};

	const onSigInt = (): void => onShutdown("SIGINT");
	const onSigTerm = (): void => onShutdown("SIGTERM");
	process.on("SIGHUP", onReload);
	process.on("SIGINT", onSigInt);
	process.on("SIGTERM", onSigTerm);

	return donePromise;
}

async function cmdAddProfile(argv: readonly string[], env: Record<string, string | undefined>): Promise<number> {
	const parsed = parseFlags(argv, {
		profile: true,
		"env-file": true,
		wake: true,
		"channel-name": true,
	});
	if (parsed.booleans.has("help")) {
		console.log(usage());
		return 0;
	}
	const profileArg = parsed.values.get("profile") ?? parsed.positionals[0];
	if (!profileArg) {
		console.error(`${DAEMON_NAME} add-profile: --profile <WHOAMI.md> is required`);
		return 2;
	}
	const canonicalProfile = canonicalizeProfilePath(profileArg, env);
	if (!existsSync(canonicalProfile)) {
		console.error(`${DAEMON_NAME} add-profile: profile file not found: ${canonicalProfile}`);
		return 1;
	}

	const envFileArg = parsed.values.get("env-file");
	const wakeArg = parsed.values.get("wake");
	if (wakeArg !== undefined && !Object.hasOwn(VALID_WAKE, wakeArg)) {
		console.error(`${DAEMON_NAME} add-profile: invalid --wake value "${wakeArg}" (expected all|mentions|muted)`);
		return 2;
	}
	const channelNameArg = parsed.values.get("channel-name");
	const force = parsed.booleans.has("force");

	if (!envFileArg && (wakeArg !== undefined || channelNameArg !== undefined || force)) {
		console.error(
			`${DAEMON_NAME} add-profile: --wake, --channel-name, and --force require --env-file (they only apply when writing a sidecar)`,
		);
		return 2;
	}

	if (envFileArg) {
		const canonicalEnvFile = canonicalizeProfilePath(envFileArg, env);
		assertPrivateRegularFile(canonicalEnvFile, "envFile");
		// Validate env file syntax & required vars before writing sidecar (never echoing token).
		parseEnvFileStrict(canonicalEnvFile, "envFile");
		const sidecar: SidecarJsonConfig = {
			envFile: canonicalEnvFile,
			...(wakeArg ? { wake: wakeArg as WakePolicy } : {}),
			...(channelNameArg ? { channelName: channelNameArg } : {}),
		};
		const sidecarPath = writeSidecarJson(canonicalProfile, sidecar, env, { force });
		console.log(`Wrote 0600 sidecar: ${sidecarPath} (referencing envFile, zero tokens copied)`);
	}

	const loaded = loadDaemonConfiguration(env);
	const sidecarWarnings: string[] = [];
	const resolved = resolveSidecarForProfile(canonicalProfile, loaded.defaults, env, sidecarWarnings);
	for (const warn of sidecarWarnings) console.error(`${DAEMON_NAME} warning: ${warn}`);
	if (!resolved) {
		console.error(
			`${DAEMON_NAME} add-profile: no valid 0600 sidecar (mattermost.json or mattermost.env) beside ${canonicalProfile}. Pass --env-file <0600-env> to create one.`,
		);
		return 1;
	}

	let verifiedUser: string | undefined;
	if (!parsed.booleans.has("offline")) {
		const client = new MattermostClient({
			url: resolved.url,
			fallbackUrl: resolved.fallbackUrl,
			token: resolved.token,
		});
		try {
			const me = await client.getMe();
			verifiedUser = `@${me.username} (${me.id})`;
		} catch (err) {
			const safe = redactSecrets(err instanceof Error ? err.message : String(err), [resolved.token]);
			console.error(`${DAEMON_NAME} add-profile: Mattermost users/me check failed: ${safe}`);
			return 1;
		} finally {
			client.close();
		}
	}

	const configPath = resolveDefaultConfigPath(env);
	addProfileToConfig(configPath, canonicalProfile, env);

	const pidPath = resolveDefaultPidPath(env);
	const reloadResult = parsed.booleans.has("no-reload") ? { reloaded: false } : signalDaemonReload(pidPath);

	console.log(
		`Added profile ${canonicalProfile} (agent=${resolved.agentId}${verifiedUser ? `, user=${verifiedUser}` : ""}, channels=${resolved.channels.map(c => `#${c.name}`).join(", ")})`,
	);
	console.log(
		reloadResult.reloaded
			? `Signaled running daemon (PID ${reloadResult.pid}) via SIGHUP.`
			: "Daemon not running (or --no-reload); change will apply on next start.",
	);
	return 0;
}

function cmdRemoveProfile(argv: readonly string[], env: Record<string, string | undefined>): number {
	const parsed = parseFlags(argv, { profile: true });
	if (parsed.booleans.has("help")) {
		console.log(usage());
		return 0;
	}
	const profileArg = parsed.values.get("profile") ?? parsed.positionals[0];
	if (!profileArg) {
		console.error(`${DAEMON_NAME} remove-profile: --profile <WHOAMI.md> is required`);
		return 2;
	}
	const canonicalProfile = canonicalizeProfilePath(profileArg, env);
	removeProfileFromConfig(resolveDefaultConfigPath(env), canonicalProfile, env);
	removeProfileFromRegistry(resolveDefaultRegistryPath(env), canonicalProfile);

	const pidPath = resolveDefaultPidPath(env);
	const reloadResult = parsed.booleans.has("no-reload") ? { reloaded: false } : signalDaemonReload(pidPath);
	console.log(`Removed profile ${canonicalProfile} from config and registry.`);
	const profileDir = dirname(canonicalProfile);
	const sidecarJson = join(profileDir, SIDECAR_JSON_FILENAME);
	const sidecarEnv = join(profileDir, SIDECAR_ENV_FILENAME);
	if (existsSync(sidecarJson) || existsSync(sidecarEnv)) {
		const found = existsSync(sidecarJson) ? sidecarJson : sidecarEnv;
		console.log(
			`Note: sidecar still exists at ${found}; remove it too if you do not want this profile to auto-register on next connect.`,
		);
	}
	if (reloadResult.reloaded) {
		console.log(`Signaled running daemon (PID ${reloadResult.pid}) via SIGHUP.`);
	}
	return 0;
}

async function cmdStatus(argv: readonly string[], env: Record<string, string | undefined>): Promise<number> {
	const parsed = parseFlags(argv, { profile: true });
	if (parsed.booleans.has("help")) {
		console.log(usage());
		return 0;
	}
	const jsonMode = parsed.booleans.has("json");
	const profileArg = parsed.values.get("profile");
	const socketPath = resolveDefaultSocketPath(env);

	let pingRes: IpcResponse<PingOkData>;
	try {
		pingRes = await sendSingleIpcRequest<PingOkData>(socketPath, { id: randomUUID(), type: "ping" });
	} catch (err) {
		const msg = err instanceof Error ? err.message : String(err);
		if (jsonMode) {
			console.log(JSON.stringify({ running: false, socketPath, error: msg }, null, 2));
		} else {
			console.error(`${DAEMON_NAME}: not running at ${socketPath} (${msg})`);
		}
		return 1;
	}
	if (!pingRes.ok) {
		console.error(`${DAEMON_NAME}: ping failed: ${pingRes.error.message}`);
		return 1;
	}

	const profilesToQuery: Array<string | undefined> = [];
	if (profileArg) {
		profilesToQuery.push(canonicalizeProfilePath(profileArg, env));
	} else {
		const loaded = loadDaemonConfiguration(env);
		for (const p of loaded.agents.keys()) profilesToQuery.push(p);
		if (profilesToQuery.length === 0) profilesToQuery.push(undefined);
	}

	const statuses: AgentStatusSnapshot[] = [];
	let daemonUptimeMs = 0;
	let supervisedAgents = 0;

	for (const p of profilesToQuery) {
		const res = await sendSingleIpcRequest<StatusOkData>(socketPath, {
			id: randomUUID(),
			type: "status",
			...(p ? { profilePath: p } : {}),
		});
		if (res.ok) {
			statuses.push(res.data.status);
			daemonUptimeMs = res.data.daemonUptimeMs;
			supervisedAgents = res.data.supervisedAgents;
		} else if (profileArg) {
			console.error(`${DAEMON_NAME} status: ${res.error.message}`);
			return 1;
		}
	}

	if (jsonMode) {
		console.log(
			JSON.stringify(
				{
					running: true,
					socketPath,
					daemonUptimeMs,
					supervisedAgents,
					agents: statuses,
				},
				null,
				2,
			),
		);
		return 0;
	}

	console.log(
		`${DAEMON_NAME}: running (socket=${socketPath}, uptime=${Math.round(daemonUptimeMs / 1000)}s, supervised=${supervisedAgents})`,
	);
	for (const st of statuses) {
		const leaseDesc = !st.leaseHolder
			? "offline (no lease)"
			: `${st.leaseRole} (pid=${st.leaseHolder.pid}, session=${st.leaseHolder.sessionId.slice(0, 12)})`;
		const breakerDesc = st.loopBreakerTripped ? " [LOOP GUARD PAUSED]" : "";
		console.log(
			`  - ${st.agentId} (@${st.username}) | ws=${st.wsState}${st.usingFallback ? " (fallback)" : ""} | lease=${leaseDesc} | unread=${st.unreadCount} in_flight=${st.inFlightCount}${breakerDesc}`,
		);
		for (const ch of st.channels) {
			const gap = ch.backfillGap ? ` GAP(${ch.backfillGap.reason})` : "";
			console.log(
				`      #${ch.name} (${ch.id}) wake=${ch.muted ? "muted" : ch.wake} state=${ch.catchupState} pending=${ch.pendingCount}${gap}`,
			);
		}
	}
	return 0;
}

export async function runCli(
	argv: readonly string[],
	env: Record<string, string | undefined> = process.env,
): Promise<number> {
	const first = argv[0];
	if (!first || first === "serve") {
		if (argv.includes("-h") || argv.includes("--help")) {
			console.log(usage());
			return 0;
		}
		return cmdServe(env);
	}
	if (first === "-h" || first === "--help") {
		console.log(usage());
		return 0;
	}
	if (first === "add-profile") {
		return cmdAddProfile(argv.slice(1), env);
	}
	if (first === "remove-profile") {
		return cmdRemoveProfile(argv.slice(1), env);
	}
	if (first === "status") {
		return cmdStatus(argv.slice(1), env);
	}
	console.error(`${DAEMON_NAME}: unknown command "${first}"\n\n${usage()}`);
	return 2;
}

if (import.meta.main) {
	runCli(process.argv.slice(2))
		.then(code => process.exit(code))
		.catch(err => {
			console.error(`${DAEMON_NAME}: ${err instanceof Error ? err.message : String(err)}`);
			process.exit(1);
		});
}
