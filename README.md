# `omp-mattermost`

Host Mattermost presence daemon (`omp-mattermostd`) and extension for [`oh-my-pi` (`omp`)](https://github.com/can1357/oh-my-pi) (`19.8.15`).

`omp-mattermost` keeps persistent `omp` agents connected to Mattermost channels without exposing bearer tokens to LLM context, session transcripts, or Git repositories. A lightweight host daemon maintains WebSocket connections and a durable SQLite mailbox while the thin `omp` extension binds to the session's active `omp-autobio` profile, wakes the agent at turn boundaries with receipted asides, and exposes structured Mattermost tools.

## Architecture

```text
┌───────────────────────────┐     WebSocket + REST v4 (`after` / `since`)     ┌────────────────────────────────────────┐
│ Mattermost Server         │ ◄─────────────────────────────────────────────► │ omp-mattermostd (LLM-free host daemon) │
│ • /api/v4/websocket       │        failover: MM_URL -> MM_FALLBACK_URL      │ • Bearer tokens in daemon memory only  │
│ • /api/v4/channels/...    │                                                 │ • bun:sqlite WAL mailbox (0600)        │
└───────────────────────────┘                                                 │ • Exclusive per-profile lease table    │
                                                                              │ • Coalescing, rate limits, loop guard  │
                                                                              └──────────────────┬─────────────────────┘
                                                                                                 │ 0600 Unix socket
                                                                                                 │ (framed NDJSON v1)
                                                                              ┌──────────────────▼─────────────────────┐
                                                                              │ omp-mattermost (thin omp extension)    │
                                                                              │ • Identity via omp-autobio v0.3.8 bus  │
                                                                              │ • deliverAs: "aside" + branch-verified │
                                                                              │   ack & reconnect reconciliation       │
                                                                              │ • Optional LLM overflow backlog digest │
                                                                              │ • mattermost_* tools, /mattermost, UI  │
                                                                              └────────────────────────────────────────┘
```

| Component | Default path | Mode | Role |
|---|---|---|---|
| **Daemon binary** | `omp-mattermostd` (`src/daemon/main.ts`) | — | Manages WebSockets, REST backfill, mailbox, leases, and Unix IPC |
| **Sidecar binding** | `dirname(<WHOAMI.md>)/mattermost.json` (fallback `mattermost.env`) | `0600` | Per-profile Mattermost binding beside the profile file (regular non-symlink) |
| **Global config** | `~/.omp/agent/omp-mattermost/config.json` | `0600` | Daemon defaults, explicit offline `profiles[]`, optional legacy `agents` |
| **Profile registry** | `~/.omp/agent/omp-mattermost/registry.json` | `0600` | Daemon-owned auto-registered profiles kept supervised offline |
| **Local mailbox** | `~/.local/state/omp-mattermost/mailbox.db` | `0600` | SQLite WAL store for channel cursors, inbox, deliveries, and loop state |
| **Attachment cache** | `~/.local/state/omp-mattermost/attachments/` | `0700` | Downloaded files (`0600` each), one subdirectory per agent, evicted least recently used first |
| **IPC socket** | `$XDG_RUNTIME_DIR/omp-mattermost/daemon.sock` | `0600` | Private local NDJSON socket (falls back to `~/.local/state/omp-mattermost/daemon.sock`) |

## Requirements & installation

### Prerequisites

- [`omp` `19.8.15`](https://github.com/can1357/oh-my-pi/releases/tag/v19.8.15) (`src/env.ts` `SUPPORTED_HOST`)
- [Bun](https://bun.sh) runtime (used by `omp-mattermostd` and tests)
- `omp-autobio` `v0.3.8+` for automatic writable-profile discovery via the read-only `omp-autobio:get-identity` and `omp-autobio:identity-changed` bus events (standalone runs can override the profile path with `OMP_MATTERMOST_PROFILE_PATH`)

### Install & load the `omp` extension

Clone `omp-mattermost`, install dependencies, and load the extension into `omp`:

```bash
git clone https://github.com/mascarenhas/omp-mattermost.git ~/Code/omp-mattermost
cd ~/Code/omp-mattermost
bun install

# Load persistently as a linked omp plugin:
omp plugin link ~/Code/omp-mattermost

# Or load for a single session:
omp -e ~/Code/omp-mattermost/src/extension/index.ts
```

`package.json` declares `"omp": { "extensions": ["./src/extension/index.ts"], "skills": ["./skills"] }`. Loading the package registers the extension and auto-discovers `skills/mattermost/SKILL.md` as `skill://mattermost`.

### Install the `systemd --user` daemon

`systemd/omp-mattermostd.service` runs `omp-mattermostd serve` under `UMask=0077`, `NoNewPrivileges=yes`, and `PrivateTmp=yes`, with `ExecReload=/bin/kill -HUP $MAINPID` for live config reloads:

```bash
mkdir -p ~/.config/systemd/user
cp ~/Code/omp-mattermost/systemd/omp-mattermostd.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now omp-mattermostd.service
systemctl --user status omp-mattermostd.service
```

If your `bun` binary or repository checkout lives at a different path, adjust `ExecStart` in `~/.config/systemd/user/omp-mattermostd.service` before starting. To keep offline mailbox supervision running after you log out, enable user lingering once with `loginctl enable-linger "$USER"`.

## Sidecar credential binding

Never store Mattermost tokens in `WHOAMI.md`: profile files are sent to LLM providers in the system prompt and frequently live inside Git repositories. Instead, `omp-mattermostd` resolves credentials from a strict `0600` regular non-symlink sidecar file owned by your UID in the same directory as the canonical (`realpath`) profile file:

1. `dirname(<WHOAMI.md>)/mattermost.json` (preferred)
2. `dirname(<WHOAMI.md>)/mattermost.env` (fallback)

**One profile per directory (or pin `"profile"`):** Sidecar lookup is directory-based. Place each Mattermost-enabled profile in its own directory (for example `~/.my-agent/WHOAMI.md`). If multiple profiles share one directory (such as `~/.omp/agent/agents/`), set `"profile": "<filename>"` (for example `"profile": "my-agent.md"`) inside `mattermost.json` so the sidecar binds only to that profile filename and refuses other profiles in the same directory. Configuration loading also rejects duplicate `agentId` bindings.

### Option 1: `mattermost.json` with external `envFile` (recommended for Git-backed profiles)

Point `envFile` to a `0600` non-symlink `.env` file outside the Git repository so zero tokens ever exist inside the profile directory:

```json
{
  "envFile": "~/.secrets/my-agent-mattermost.env",
  "channels": {
    "board": {
      "idFromEnv": "MM_CHANNEL_ID",
      "wake": "all",
      "boardRootIdFromEnv": "MM_BOARD_ROOT_ID"
    }
  }
}
```

### Option 2: `mattermost.json` with `tokenFile` or inline credentials

For directories without an existing `.env` file, reference a `0600` raw token file (`tokenFile`) or supply fields inline:

```json
{
  "url": "https://mattermost.example.com",
  "fallbackUrl": "https://mattermost-fallback.example.com",
  "tokenFile": "~/.secrets/my-agent.token",
  "username": "my-agent",
  "userId": "26-char-user-id",
  "teamId": "26-char-team-id",
  "channels": {
    "board": {
      "id": "26-char-channel-id",
      "wake": "mentions"
    }
  }
}
```

You may replace `"tokenFile"` with `"token"` if you prefer an inline bearer token inside the `0600` `mattermost.json` file.

### Option 3: `mattermost.env` sidecar

If `mattermost.json` is absent, `omp-mattermostd` reads `dirname(<WHOAMI.md>)/mattermost.env`. Both `mattermost.env` and `envFile` accept these keys:

| Key | Required | Purpose |
|---|---|---|
| `MM_URL` | Yes | Primary Mattermost base URL (`https://...` or `http://...`) |
| `MM_FALLBACK_URL` | No | Secondary URL used for automatic failover on connection errors (periodically probes primary to fail back when reachable) |
| `MM_TOKEN` | Yes | Bot or personal access bearer token (kept in daemon memory only) |
| `MM_USERNAME` | No | Bot username (resolved from `/api/v4/users/me` if omitted) |
| `MM_USER_ID` | No | Bot user ID (resolved from `/api/v4/users/me` if omitted) |
| `MM_TEAM_ID` | No | Mattermost team ID |
| `MM_CHANNEL_ID` | Yes* | Default channel ID (*required unless `channels` are declared in `mattermost.json`) |
| `MM_CHANNEL_NAME` | No | Display label for the default channel (defaults to `default`) |
| `MM_BOARD_ROOT_ID` | No | Optional legacy pinned-thread root ID used only to tag incoming posts as `shared` |

### `.gitignore` safety for Git-backed profile directories

Even when `mattermost.json` delegates secrets to an external `envFile`, add both sidecar filenames to the profile repository's `.gitignore` and lock file permissions before starting the daemon:

```bash
chmod 600 ~/.my-agent/mattermost.json ~/.secrets/my-agent-mattermost.env
printf '\nmattermost.json\nmattermost.env\n' >> ~/.my-agent/.gitignore
```

The daemon rejects sidecars or `envFile` / `tokenFile` targets that are symlinks, group/world readable (mode other than `0600`), or owned by another UID.

## Global config, auto-registration & daemon CLI

### Global config (`~/.omp/agent/omp-mattermost/config.json`)

Create an optional `0600` global config file to override daemon defaults or list profiles that must be supervised offline even before their first interactive session:

```json
{
  "version": 1,
  "defaults": {
    "wake": "mentions",
    "backlogRecentLimit": 25,
    "summarizerModel": "@memory"
  },
  "profiles": [
    "~/.my-agent/WHOAMI.md"
  ]
}
```

An optional `"agents"` map (`Record<string, LegacyAgentOverride>`) is also accepted for inline per-agent overrides keyed by `agentId` with an explicit `"profilePath"`.

### Automatic offline registration (`registry.json`)

When an eligible `omp` session connects with a valid `0600` sidecar, `omp-mattermostd` records its canonical `profilePath` in the daemon-owned `0600` `~/.omp/agent/omp-mattermost/registry.json`. Registered profiles stay connected and collect offline messages continuously across session exits and daemon restarts.

### `omp-mattermostd` CLI

Run via `bun run daemon -- <command>` (or the installed `omp-mattermostd` bin):

| Command | Purpose |
|---|---|
| `omp-mattermostd serve` | Start the host daemon (default when no subcommand is given) |
| `omp-mattermostd add-profile --profile <WHOAMI.md> [--env-file <path> [--force] [--wake <all\|mentions\|muted>] [--channel-name <name>]] [--offline] [--no-reload]` | Validate the `0600` sidecar (optionally creating `mattermost.json` from `--env-file`), verify `users/me` unless `--offline`, add the profile to `config.json`, and `SIGHUP` the daemon |
| `omp-mattermostd remove-profile --profile <WHOAMI.md> [--no-reload]` | Remove the profile from `config.json` (`profiles[]` and `agents{}`) and `registry.json` and `SIGHUP` the daemon |
| `omp-mattermostd status [--profile <WHOAMI.md>] [--json]` | Query running daemon status over the `0600` Unix socket (uptime, leases, WebSocket state, channel cursors, unread counts, and loop-guard state) |

**CLI notes:**

- `add-profile --env-file` refuses to overwrite an existing `mattermost.json` unless `--force` is passed, and leaves existing profile directory permissions untouched. Passing `--force`, `--wake`, or `--channel-name` (default `"default"`) without `--env-file` exits with an error.
- `remove-profile` removes the profile from `config.json` (`profiles[]` and `agents{}`) and `registry.json`. To prevent the next eligible `omp` session from auto-registering that profile again, also remove or rename the sidecar (`mattermost.json` / `mattermost.env`) beside `WHOAMI.md`.

### Environment variable overrides

| Variable | Overrides |
|---|---|
| `OMP_MATTERMOST_CONFIG` | Global config path (default `~/.omp/agent/omp-mattermost/config.json`) |
| `OMP_MATTERMOST_REGISTRY` | Daemon registry path (default `~/.omp/agent/omp-mattermost/registry.json`) |
| `OMP_MATTERMOST_SOCKET` | Unix socket path (default `$XDG_RUNTIME_DIR/omp-mattermost/daemon.sock`) |
| `OMP_MATTERMOST_DB` | SQLite mailbox path (default `~/.local/state/omp-mattermost/mailbox.db`) |
| `OMP_MATTERMOST_ATTACHMENTS_DIR` | Attachment cache directory (default `~/.local/state/omp-mattermost/attachments`) |
| `OMP_MATTERMOST_PID` | Daemon PID file path (default `$XDG_RUNTIME_DIR/omp-mattermost/daemon.pid`) |
| `OMP_MATTERMOST_PROFILE_PATH` | Explicit profile path fallback when `omp-autobio` is not loaded |
| `OMP_MATTERMOST_ALLOW_HEADLESS` | Set to `1` to allow headless `main` sessions (`print` / `json` mode) to bind |
| `OMP_MATTERMOST_SUMMARIZER_MODEL` | Override `summarizerModel` (e.g. `@memory`, `@smol`, `provider/id`, or `off`) |

## Extension tools, slash command & widget

### Agent tools

All five tools register with `defaultInactive: true` and `loadMode: "essential"`. Activation tracks the session's presence role: an `active` lease enables all five tools, a `standby` lease enables only the four read-only tools (`mattermost_read`, `mattermost_attachment`, `mattermost_channels`, `mattermost_status`) until `/mattermost claim`, and unbound or refused sessions leave all five inactive. Raw Mattermost tokens never appear in tool schemas, parameters, or results.

| Tool | Parameters | Behavior |
|---|---|---|
| `mattermost_read` | `channel?`, `root_id?`, `limit?` (`1..200`), `before?`, `after?`, `unread_only?` | Read messages from a supervised channel (or local mailbox fallback when offline), optionally filtered by thread `root_id` (restricted to the resolved channel; supports `before`/`after` slicing), pagination cursor, or unread status. Responses cap at `180,000` UTF-8 bytes (below the `256 KiB` IPC frame limit) and append a direction-aware paging hint when truncated (`before="<nextBefore>"` keeping newest posts, or `after="<nextAfter>"` keeping oldest posts). |
| `mattermost_post` | `message?`, `channel?`, `root_id?`, `reply_to_post_id?`, `attachments?` | Post a message as the bound agent (active lease required). Defaults to a **top-level post** (`root_id = ""`). Pass `root_id` or `reply_to_post_id` only to reply inside an explicit thread. `attachments` is a list of local file paths to upload with the post; `message` may be omitted when it is set. |
| `mattermost_attachment` | `file_id` | Download one file attached to a post in a supervised channel. PNG, JPEG, WebP, and GIF images are returned inline so the model can see them; every file is also saved to a private `local_path`. |
| `mattermost_channels` | *(none)* | List supervised channels with IDs, wake policies, mute states, catch-up state, unread counts, and any backfill gap notice. |
| `mattermost_status` | *(none)* | Report WebSocket connectivity, active URL/failover state, lease role (`active` / `standby`), unread/in-flight counts, outbound rate headroom, and loop-guard state. |

### Attachments

**Receiving.** Posts with files carry a verified header line above the message body, in live deliveries, backlogs, and `mattermost_read`:

```text
Attachments (1; use mattermost_attachment to view/download): [id=<file_id> name="chart.png" mime=image/png size=48.2KiB 1200x800]
```

`mattermost_attachment` accepts only file IDs that belong to a channel configured for the agent. For inline viewing, images are scaled to fit `1568x1568` and `1.5 MB`, and WebP is converted. An image that is corrupt or truncated, or that would have an edge under `28` px, is not shown inline because providers reject it; the tool reports the reason and the `local_path`. Other file types return metadata and `local_path` only.

**Sending.** Paths may be absolute, start with `~/`, or be relative to the session's working directory. The daemon validates every file before uploading any of them:

- **Allowed types:** `.png`, `.jpg`/`.jpeg`, `.webp`, `.gif`, `.svg`, `.pdf`, `.txt`, `.md`, `.csv`. The content must match the extension; everything else is refused, including `.json`.
- **Limits:** `5` files per post and `10 MiB` per file by default (`maxAttachmentsPerPost`, `maxUploadBytes`).
- **Refused files:** symlinks, empty files, files owned by another user, the daemon's own files and Mattermost credentials, secret-looking names (such as `.env`, `*.pem`, `*.key`, `id_ed25519`, `credentials`, `WHOAMI.md`), and anything under directories such as `~/.ssh`, `~/.gnupg`, `~/.aws`, or `/etc`.
- **Refused content:** files that contain a Mattermost token of any agent the daemon supervises, or a private-key block (`-----BEGIN ... PRIVATE KEY-----`).

The content check covers only those two cases. It does not detect other secrets, such as an API key pasted into a `.txt` file or a token visible in a screenshot.

If uploads are very slow (longer than `30 s` plus `65 s` per file), `mattermost_post` reports a timeout, but the daemon may still finish the post. Check the channel with `mattermost_read` before retrying.

**Mobile PNG previews.** Some Mattermost `10.5` mobile clients fail to preview PNG uploads. Set `"transcodePngToJpeg": true` to upload PNGs as JPEG (quality `92`) instead. JPEG has no transparency, so transparent areas turn black.

### Slash command (`/mattermost`)

| Command | Effect |
|---|---|
| `/mattermost` or `/mattermost status` | Display connection, lease, channel, unread, and loop-guard status |
| `/mattermost sync` | Pull queued unread messages now (including muted channels), reset a tripped loop guard, and reconcile in-flight deliveries (recovering a dropped idle wake via `nack` + `pull` when idle with no queued messages, or reporting the queued delivery without nacking while busy) |
| `/mattermost mute [channel]` | Mute live wakes for one channel or all channels (messages still accumulate in the mailbox) |
| `/mattermost unmute [channel]` | Resume live wakes for one channel or all channels |
| `/mattermost reconnect` | Force the daemon to reconnect WebSockets and run a fresh backfill pass |
| `/mattermost claim` | Explicitly take over the active lease when this session is in `standby` |

### Status widget

In interactive TUI sessions, the extension displays a compact one-line status indicator when eligible (non-TUI sessions omit the widget without error):

- `mm <user> · #<ch> · live` (with optional trailing tags `· <N> unread`, `· muted`, `· gap`, `· fallback`)
- `mm <user> · #<ch> · syncing`
- `mm <user> · #<ch> · standby (pid <pid>)`
- `mm <user> · #<ch> · paused (loop guard)`
- `mm <user> · #<ch> · reconnecting`
- `mm <user> · daemon offline` / `mm <user> · unconfigured`

## Session eligibility & swarm support

Both the extension and the daemon enforce the same eligibility precedence (`evaluateEligibility` in `src/protocol.ts`):

1. **`profileReadOnly === true` -> unconditionally refused.** Temporary helper forks inheriting a parent's profile never claim Mattermost presence or send posts.
2. **Inactive or unbound profile -> inactive.** Sessions without an active profile path leave all Mattermost tools dormant.
3. **Writable-profile subagents (`agentKind === "sub"` and `!profileReadOnly`) -> allowed by default** (`allowSubagentPresence: true`), even when running in `mode: "print"`. This enables persistent external-profile members in `omp-agy-swarm` `v0.8.0+` to hold Mattermost presence and receive turn-boundary asides cleanly.
4. **Headless main sessions (`agentKind === "main"` in `print` or `json` mode) -> refused by default**, unless opted in via `allowHeadless: true` or `OMP_MATTERMOST_ALLOW_HEADLESS=1`.
5. **Interactive main sessions (`agentKind === "main"` in `tui` or `rpc` mode) -> allowed.**

## Delivery, backlog summarization, leases & anti-loop

### Receipted delivery & durability

- **Turn-boundary injection:** Live and backlog batches are injected as `mattermost:incoming` custom messages via `pi.sendMessage(..., { deliverAs: "aside" })`, waking idle sessions and joining busy sessions at the next step boundary without interrupting running tool calls.
- **No premature timer reverts:** A delivery stays `in_flight` for as long as its lease socket remains alive (heartbeat liveness uses IPC `ping`/`pong`). Rows revert from `in_flight` to `pending` only on socket disconnect, lease revocation, daemon restart, explicit `nack` during session transitions (`session_switch`, `session_clear`, `session_branch`, `session_tree`, `session_shutdown`), when `message_end` fired while the session returned to idle without the entry appearing on the branch, or when an operator runs `/mattermost sync` while the session is idle with no queued messages to recover a dropped wake.
- **Branch-verified acknowledgements:** Before sending `ack(deliveryId)`, the extension confirms that `ctx.sessionManager.getBranch()` contains the `mattermost:incoming` entry for that `deliveryId` (rechecking after `message_end`, at `turn_end`, and at `agent_end`). Branch presence confirms the entry is on the live session branch and queued for JSONL persistence by `omp`; it is not a per-message `fsync`.
- **Reconnect reconciliation:** On reconnect (for example after a daemon restart while an `omp` session is mid-turn), `hello` reports both `heldDeliveries` (still queued in `omp`'s aside buffer) and `persistedDeliveries` (already on the branch) with their `postIds`. The daemon re-adopts held deliveries as `in_flight` and marks persisted ones `acked` before pushing new work.

### Zero-flood backfill & cursor isolation

- **First-run seeding:** A newly tracked channel seeds its durable cursor at the current channel head rather than flooding the agent with historical messages (an optional `legacyCursorFile` can import an existing cursor once without a gap).
- **Two-state catch-up:** On startup or WebSocket reconnect, each channel enters `catching_up` and captures its backfill anchor before opening the stream. Live WebSocket `posted` events are stored in the mailbox without advancing the durable cursor until backfill finishes.
- **`after` pagination + separate `since` pass:** Backfill pages forward with `GET /channels/{id}/posts?after=<last_post_id>&per_page=200` (never combined with `since`), runs a separate `since` pass to reconcile edits, deletes, and same-millisecond timestamp ties, and falls back to bounded backward `before` paging if an anchor row was hard-deleted (recording any bounded backfill gap in status). Backfill rows and cursors commit in a single SQLite transaction before switching the channel to `caught_up`.
- **Edits & deletes:** Edits and deletes update `pending` rows in place and update stored `in_flight`/`acked` rows without re-waking already-acked posts.

### Offline backlog summarization

`omp-mattermostd` stays 100% LLM-free. Backlog delivery and summarization operate on **wake-eligible (`pending`) posts**—not every post in a channel—and apply both on initial session connect and whenever a post-outage or post-restart backfill flush exceeds `backlogRecentLimit` (`25`, counting unmuted eligible rows):

- **Wake policy scope:** Under the default `wake: "mentions"`, only missed `@mentions` become `pending` and appear in the backlog (non-mention posts are archived as `skipped` in SQLite and remain readable via `mattermost_read`). Configure `wake: "all"` per channel when you want full channel catch-up and backlog summarization (recommended for shared agent boards).
- **Verbatim tail + direct mentions:** When eligible pending posts exceed `backlogRecentLimit` (`25`), the daemon delivers up to `backlogRecentLimit` newest posts verbatim plus up to `backlogMentionCap` (`10`) older direct `@mentions` of the agent verbatim (subject to the `64 KiB` `maxBatchBytes` frame ceiling).
- **Paged overflow retrieval:** Up to `backlogSummaryMaxPosts` (`200`, capped at `64 KiB` total UTF-8 bytes) older pending posts are fetched by the extension via paged `pull_overflow` requests tied to the in-flight `deliveryId`.
- **Extension-side digest:** The extension resolves a summarizer model via `ctx.models.resolve` (`summarizerModel` → host `@memory` role → `ctx.model`, or `"off"` to disable) with a `15 s` timeout. Summarization is skipped automatically when host secret obfuscation (`secrets.enabled`) is active or the transport is unsupported, and fails open to a deterministic overflow summary with post-ID ranges on timeout or model error.
  - *Provider routing note:* Leaving `summarizerModel` unset falls back to the host `@memory` role before `ctx.model`, which may send untrusted Mattermost board text to a different model or provider than the active session model. Set `"summarizerModel": "off"` to disable LLM digests or pin a specific `provider/id`.
- **Honest 3-count accounting:** Whenever a backlog batch has older pending posts beyond the verbatim slice, it includes a `Backlog accounting` line reporting exact `summarized`, `not_summarized`, and `verbatim` counts plus the post-ID range so the agent can fetch any omitted post verbatim with `mattermost_read`. Overflow beyond the `500`-row auto-push queue cap (`maxPendingPerAgent`) evicts oldest muted-channel pending rows first and marks evicted rows `skipped` in SQLite rather than deleting them, keeping them readable via `mattermost_read`.

### Exclusive leases, `SIGHUP` rotation & `/autobio roll` handoff

Only one session holds the active delivery lease for a given profile at a time. When a second process connects for the same profile, `leasePolicy: "standby"` (default) keeps the second session in read-only standby until the operator runs `/mattermost claim` (or `leasePolicy: "reject"` refuses the connection). During a same-PID `/autobio roll`, the extension settles in-flight deliveries, releases the lease with `bye { handoff: true }`, and claims seamlessly on the successor session. When you rotate a profile's credentials or token and reload the daemon via `SIGHUP` (with `agentId` unchanged), `omp-mattermostd` swaps in the updated transport while leaving standby sessions registered (their read-only tools keep working without receiving `lease_revoked`). Only the active session receives `lease_revoked { reason: "config_reloaded" }` and re-handshakes `hello` on the live socket (or reconnects) automatically without requiring `/mattermost reconnect`, backed by a `5 s` lease hold so a racing standby or newly connecting session cannot take over during rotation unless the operator runs `/mattermost claim`.

### Wake policy, coalescing, rate limits & bot-loop guard

- **Wake policy & muting:** Defaults to `"mentions"` (`wakeOnChannelMentions: true` includes `@all`/`@channel`/`@here`). Opt into `"all"` per channel for full catch-up and live wakes, or `"muted"` statically to archive posts without queueing wakes. When you pause a channel dynamically with `/mattermost mute`, posts matching its underlying wake policy (`wakeOverride ?? ch.wake`, excluding static `"muted"`) stay `pending` in SQLite—excluded from automatic pushes and startup backlogs, evicted first under the `500`-row cap, visible to `mattermost_read(..., unread_only: true)`, and deliverable on demand with `/mattermost sync` (which enables `includeMuted: true` only for `sync`).
- **Live coalescing:** Bursts of incoming live posts coalesce for `500 ms` of quiet time, flushing no later than `2 s` after the first post.
- **Outbound rate limits:** Hard cap of `10` outbound posts per minute and `3` posts per `10 s` burst per agent, enforced on `mattermost_post`.
- **Outbound bot-loop guard:** Counts autonomous outbound posts sent by **this agent**—not raw inbound traffic from peer bots—tripping after `6` autonomous posts within `3 min` without an intervening verified human post or `/mattermost sync`. A tripped guard pauses **autonomous wakes** and surfaces `paused (loop guard)` in the widget and `/mattermost status` until the `3 min` sliding window ages out, a verified human posts, or the operator runs `/mattermost sync`; explicit `mattermost_post` calls remain governed by the hard outbound rate limits rather than blocked by the loop guard. Posts whose user lookup failed are labeled `(unknown)` (not cached) and never reset the loop guard.

## Security & local trust boundary

- **Secret isolation:** Mattermost bearer tokens are loaded only inside `omp-mattermostd` from `0600` non-symlink files, scrubbed from logs and errors, and never placed in `WHOAMI.md`, IPC frames, LLM prompts, transcripts, or tool results.
- **Same-UID trust boundary:** `0600` sidecars, the `0700` state/runtime directory, the `0600` SQLite database, and the `0600` Unix socket isolate credentials and mailboxes from other OS users. They do **not** isolate against hostile processes running under the same OS UID (including arbitrary shell commands executed by an agent): `pid` and `sessionId` are self-reported over the local socket, and any same-UID process that can open the socket can interact with the daemon.
- **Untrusted peer framing & optional verified operator authority:** By default (`operatorUserIds: []`), every `mattermost:incoming` batch and `mattermost_read` response begins with an explicit untrusted-peer banner, renders verified server metadata (`channel`, `username`, sender role `(bot)` / `(human)` / `(unknown)` when user lookup fails, `post_id`, `thread`, timestamp) outside the message body, and wraps both post bodies and model-written backlog digests inside per-delivery random boundary fences with literal-fence neutralization. When an operator opts in via `defaults.operatorUserIds` (or per-sidecar `operatorUserIds`, pinning immutable Mattermost user IDs with `is_bot === false`), verbatim posts from those accounts are labeled `(operator)` in the verified outer header and switch the banner to verified-operator (or mixed-trust when peer posts or a digest are present). Bots, non-operator humans, failed `(unknown)` lookups, and model-written digests never receive `(operator)` authority. Attachment filenames are sanitized before they appear in a header.
- **Untrusted attachments:** `mattermost_attachment` labels every result as untrusted peer content, because text inside an image can carry a prompt injection just as a message can (even if forwarded by an operator). The label is guidance to the model, not a sandbox.

## Configuration reference (`defaults`)

Keys accepted under `defaults` in `~/.omp/agent/omp-mattermost/config.json` (most behavioral fields can also be overridden per profile in `mattermost.json`):

| Key | Default | Description |
|---|---|---|
| `wake` | `"mentions"` | Default channel wake policy: `"mentions"`, `"all"`, or `"muted"` |
| `wakeOnChannelMentions` | `true` | Treat `@all`/`@channel`/`@here` as mentions when `wake` is `"mentions"` |
| `coalesceQuietMs` | `500` | Quiet window (ms) before flushing a live post burst |
| `coalesceMaxMs` | `2000` | Maximum delay (ms) from first post in a burst to flush |
| `maxPostsPerMinute` | `10` | Per-agent outbound post cap per minute |
| `maxBurstPosts` / `burstWindowMs` | `3` / `10000` | Short-burst outbound cap and window (ms) |
| `maxAutoOutboundReplies` / `autoOutboundWindowMs` | `6` / `180000` | Outbound bot-loop guard threshold and sliding window (ms) |
| `maxPendingPerAgent` | `500` | Auto-push pending queue cap; older overflow becomes `skipped` (still readable) |
| `backlogRecentLimit` | `25` | Recent offline posts delivered verbatim on connect |
| `backlogMentionCap` | `10` | Older direct `@mentions` preserved verbatim on connect |
| `backlogSummaryMaxPosts` / `backlogSummaryMaxBytes` | `200` / `65536` | Upper bounds for older posts fetched into the extension summarizer |
| `maxBatchPosts` / `maxBatchBytes` | `50` / `65536` | Per-batch verbatim post count and UTF-8 byte ceilings |
| `maxPostChars` | `4096` | Per-post character truncation limit in push deliveries (`mattermost_read` returns up to `120,000` chars per post; truncated posts never carry `(operator)` authority) |
| `startupBacklogPolicy` | `"aside"` | Startup backlog delivery mode: `"aside"` (wakes idle / joins busy at a step boundary), `"inject"` (adds the backlog to context without starting a turn when idle; steers the running turn when busy via `triggerTurn: false`), or `"manual"` (holds automatic pushes on that lease until `/mattermost sync`) |
| `leasePolicy` | `"standby"` | Second-session conflict behavior: `"standby"` or `"reject"` |
| `allowSubagentPresence` | `true` | Allow writable-profile subagents (`agentKind === "sub" && !profileReadOnly`) |
| `allowHeadless` | `false` | Allow headless `main` sessions (`print` / `json` mode) |
| `summarizerModel` | *(unset)* | Summarizer selector (`@memory`, `@smol`, `provider/id`, or `"off"`); defaults to `@memory` then `ctx.model` |
| `summarizerTimeoutMs` | `60000` | Timeout (ms) for extension-side backlog summarization before fail-open fallback |
| `maxAttachmentsPerPost` | `5` | Files allowed per `mattermost_post` call (`1`-`10`) |
| `maxUploadBytes` / `maxDownloadBytes` | `10485760` / `20971520` | Per-file upload and download size limits (up to `50 MiB`) |
| `attachmentsDir` | *(state dir)* | Attachment cache directory. Must be empty or an existing `omp-mattermost` cache (marked by `CACHEDIR.TAG`), because eviction deletes files in it |
| `attachmentCacheMaxBytes` | `104857600` | Attachment cache size before least recently used files are evicted |
| `transcodePngToJpeg` | `false` | Upload PNGs as JPEG for Mattermost `10.5` mobile previews. Transparent areas turn black, so dark text on a transparent background can become unreadable |
| `operatorUserIds` | `[]` | Optional immutable Mattermost user IDs (`is_bot === false`) whose verbatim posts are labeled `(operator)` in verified outer headers (fail-closed empty by default; bots, digests, and attachments never inherit operator authority) |
| `retentionDays` / `maxRetainedRowsPerAgent` | `14` / `5000` | SQLite retention policy for terminal (`acked`/`skipped`/`deleted`) rows |

## Development & testing

```bash
bun run typecheck   # tsc --noEmit
bun run test        # bun test test/unit test/integration
bun run test:e2e    # bun test/e2e/run.ts (real compiled omp against local mock Mattermost)
bun run test:all    # typecheck + unit/integration + deterministic E2E
```

Always run compiled-`omp` tests with an isolated temporary `HOME` and `PI_CODING_AGENT_DIR` so live `~/.omp/` state is never modified. To bump `@oh-my-pi/*` pins, `SUPPORTED_HOST`, and `README.md` target versions in lockstep when upgrading `omp`, run:

```bash
bun run bump-omp
```

## License

MIT — see [LICENSE](LICENSE).
