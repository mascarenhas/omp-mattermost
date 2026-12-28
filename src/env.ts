import { homedir } from "node:os";
import { join } from "node:path";

export const SUPPORTED_HOST: readonly string[] = ["19.8.15"];

export const EXTENSION_NAME = "omp-mattermost";
export const DAEMON_NAME = "omp-mattermostd";
export const IPC_PROTOCOL_VERSION = 1 as const;
export const MAX_IPC_LINE_BYTES = 262_144; // 256 KiB per NDJSON frame

export const INCOMING_CUSTOM_TYPE = "mattermost:incoming";
export const STATUS_CUSTOM_TYPE = "mattermost:status";

/** omp-autobio v0.3.8 read-only identity bus events (zero secrets). */
export const AUTOBIO_IDENTITY_CHANGED_EVENT = "omp-autobio:identity-changed";
export const AUTOBIO_GET_IDENTITY_EVENT = "omp-autobio:get-identity";

/** Environment overrides (used for isolated tests & optional non-autobio runs). */
export const CONFIG_PATH_ENV = "OMP_MATTERMOST_CONFIG";
export const REGISTRY_PATH_ENV = "OMP_MATTERMOST_REGISTRY";
export const SOCKET_PATH_ENV = "OMP_MATTERMOST_SOCKET";
export const DB_PATH_ENV = "OMP_MATTERMOST_DB";
export const ATTACHMENTS_DIR_ENV = "OMP_MATTERMOST_ATTACHMENTS_DIR";
export const PID_PATH_ENV = "OMP_MATTERMOST_PID";
export const PROFILE_PATH_ENV = "OMP_MATTERMOST_PROFILE_PATH";
export const ALLOW_HEADLESS_ENV = "OMP_MATTERMOST_ALLOW_HEADLESS";
export const SUMMARIZER_MODEL_ENV = "OMP_MATTERMOST_SUMMARIZER_MODEL";

export const SIDECAR_JSON_FILENAME = "mattermost.json";
export const SIDECAR_ENV_FILENAME = "mattermost.env";

export const OWNED_TOOL_NAMES = [
	"mattermost_read",
	"mattermost_post",
	"mattermost_attachment",
	"mattermost_channels",
	"mattermost_status",
] as const;

export type OwnedToolName = (typeof OWNED_TOOL_NAMES)[number];

export function resolveHomeDir(env: Record<string, string | undefined> = process.env): string {
	return env.HOME?.trim() || homedir();
}

export function resolveAgentDir(env: Record<string, string | undefined> = process.env): string {
	const configured = env.PI_CODING_AGENT_DIR?.trim();
	return configured || join(resolveHomeDir(env), ".omp", "agent");
}

export function resolveStateDir(env: Record<string, string | undefined> = process.env): string {
	const xdgState = env.XDG_STATE_HOME?.trim();
	return join(xdgState || join(resolveHomeDir(env), ".local", "state"), "omp-mattermost");
}

export function resolveRuntimeDir(env: Record<string, string | undefined> = process.env): string {
	const xdgRuntime = env.XDG_RUNTIME_DIR?.trim();
	return xdgRuntime ? join(xdgRuntime, "omp-mattermost") : resolveStateDir(env);
}

export function resolveDefaultConfigPath(env: Record<string, string | undefined> = process.env): string {
	return env[CONFIG_PATH_ENV]?.trim() || join(resolveAgentDir(env), "omp-mattermost", "config.json");
}

export function resolveDefaultRegistryPath(env: Record<string, string | undefined> = process.env): string {
	return env[REGISTRY_PATH_ENV]?.trim() || join(resolveAgentDir(env), "omp-mattermost", "registry.json");
}

export function resolveDefaultSocketPath(env: Record<string, string | undefined> = process.env): string {
	return env[SOCKET_PATH_ENV]?.trim() || join(resolveRuntimeDir(env), "daemon.sock");
}

export function resolveDefaultDbPath(env: Record<string, string | undefined> = process.env): string {
	return env[DB_PATH_ENV]?.trim() || join(resolveStateDir(env), "mailbox.db");
}

export function resolveDefaultAttachmentsDir(env: Record<string, string | undefined> = process.env): string {
	return env[ATTACHMENTS_DIR_ENV]?.trim() || join(resolveStateDir(env), "attachments");
}

export function resolveDefaultPidPath(env: Record<string, string | undefined> = process.env): string {
	return env[PID_PATH_ENV]?.trim() || join(resolveRuntimeDir(env), "daemon.pid");
}
