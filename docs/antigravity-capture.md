# Antigravity (AGY) transcript capture

Status: design, 2026-12-13. Implemented on branch `feat/agy-capture`.

## Goal

Capture every Antigravity session transcript (Google's Gemini agent: the `agy`
CLI, the Antigravity App, and the standalone Antigravity IDE) on every host, exactly once per content
change, with the bytes preserved verbatim, using the same cheap scan-then-load
pattern the other harnesses use. Transcripts only: nothing else under
`~/.gemini` is read.

## Identifiers

| Field | Value | Why |
| --- | --- | --- |
| `agent` | `Antigravity` | One product, three surfaces (CLI, App, IDE) writing the same on-disk format. The surface is recorded in `metadata.source_path` (below). |
| `source_format` | `antigravity-transcript-jsonl` | Follows the code's existing `<harness>-<artifact>-<serialization>` values (`claude-code-jsonl`, `codex-rollout-jsonl`, `cursor-state-vscdb`). One format for both surfaces: the line schema is identical. |
| `session_id` | the brain directory name, a UUID | It is the conversation id: `agy --conversation <id>` resumes it, `conversations/<id>.db` holds its state, and a parent's `.system_generated/subagents/<id>.json` names it. UUIDv4, so it does not collide with Claude/Codex ids or across hosts. Directories whose name is not a UUID are skipped (for example `tempmediaStorage`). |
| `parent_session_id` | not set | Subagent conversations are separate brain dirs and are captured as their own sessions. Linking them needs the parent's `.system_generated/subagents/` listing; deferred (see Risks). |

## Discovery

One root, `ANTIGRAVITY_ROOT` (default `~/.gemini`). Under it, exactly these
paths are candidates, at fixed depth, with no recursion:

```
<root>/antigravity-cli/brain/<uuid>/.system_generated/logs/transcript_full.jsonl   (CLI)
<root>/antigravity/brain/<uuid>/.system_generated/logs/transcript_full.jsonl       (App)
<root>/antigravity-ide/brain/<uuid>/.system_generated/logs/transcript_full.jsonl   (standalone IDE)
```

Below the surface, `brain`, the session dir, `.system_generated`, `logs` and
the transcript itself must each be a real directory or regular file (checked
with `symlink_metadata`, so no symlink there is followed). The root and the
surface dir are operator-controlled and MAY be symlinks (for example a
dotfile-managed `~/.gemini`). A missing root or surface dir is not an error.

A single root (rather than one env var per surface) makes the backfill below a
one-variable change: point it at an extracted copy of `~/.gemini`.

Observed layouts (2026-12-13, all read-only):

| Host | agy | CLI sessions | App sessions | Notes |
| --- | --- | --- | --- | --- |
| MacBook (darwin arm64) | 1.5.30 | 460 dirs, 459 with `transcript_full.jsonl` | 3 dirs, 2 with it | the dirs without it hold only `.user_uploaded` or are `tempmediaStorage` |
| tower (Linux x86_64) | 1.5.30 | 311, all with it | none | same layout, `chunks/` present |
| flywheel VPS (Linux x86_64) | 1.1.4 | 13, all with it | none | older build: no `chunks/`, otherwise identical paths |

No `transcript_full.jsonl` exists outside `.system_generated/logs/` on any
host. The tower backup tarball mirrors `~/.gemini` (`antigravity-cli/brain/...`,
`antigravity/brain/...`) and also carries macOS AppleDouble `._*` siblings;
the exact-filename match ignores those.

## What is excluded, and why

Per session dir, only `transcript_full.jsonl` is read. Not read: `scratch/`,
`.user_uploaded/`, `media/`, `steps/`, `messages/`, `tasks/`, `subagents/`,
`logs/chunks/`, `logs/transcript.jsonl`, and everything outside `brain/`
(`oauth_creds.json`, `conversations/*.db`, `projects.json`, ...).

Verified on all 463 MacBook session dirs (shapes and byte comparisons only,
no content printed):

- `logs/chunks/transcript_full/*` concatenated is byte-identical to
  `transcript_full.jsonl` in 439/439 sessions that have chunks (22 have none).
  `logs/chunks/transcript/*` is byte-identical to `transcript.jsonl` likewise.
  Chunks are a 100 KiB byte-split of the two logs, so they add nothing.
- `transcript.jsonl` is a truncated view of `transcript_full.jsonl`: every
  field of every row is equal, JSON-encoded-equal, or a truncation carrying a
  `truncated_fields` marker (24.5k rows), matched by `step_index`.
- Exception: 2 rows in 2 sessions (of 124,250 rows) exist in `transcript.jsonl`
  and not in `transcript_full.jsonl` (one `SYSTEM_MESSAGE`, one
  `PLANNER_RESPONSE`, both 2026-12-10). Only their truncated form exists
  anywhere on disk. Accepted loss: ingesting `transcript.jsonl` would double
  storage for 2 truncated rows, and it is not the harness's full record.

No host here has `antigravity-ide/`. It is scanned because Google's hooks
docs name `~/.gemini/antigravity-ide` as the standalone IDE's app data dir,
with the same `brain/<conversationId>/.system_generated/logs/` layout; a
missing surface dir is skipped.

## Fingerprint and load

Same as Claude/Codex: the scan stats each candidate and records
`<mtime_secs>:<size>`; a candidate whose fingerprint matches state is skipped
without being read. Only changed files are read and parsed, one at a time,
and the fingerprint marked is the one taken at read time. State keys are the
absolute transcript path, so surfaces never share a key.

The transcript is append-only while the session runs (rows also appear with
`status: RUNNING` and are later re-appended as `DONE` with the same
`step_index`), so a live session re-uploads on each sweep that sees growth,
and growth always changes the size. Second-resolution `mtime:size` cannot see
a same-size rewrite within one second; agy never rewrites the log in place,
and the fingerprint matches the other file harnesses, so it is kept.

The parser walks the transcript one line at a time and never holds the parsed
rows, so peak memory per transcript is about twice its bytes (the read buffer
and `raw`, as for Claude), not the several-fold cost of parsed JSON values.

## Parsing and metadata

`raw` is the file's bytes as a JSON string, verbatim (non-UTF-8 is skipped
with a warning, as for Claude). Rows are parsed only to derive header fields;
malformed lines (for example a half-written last line) are skipped for
metadata and kept in `raw`.

| Envelope field | Derived from |
| --- | --- |
| `started_at` / `last_activity_at` | min / max row `created_at` (RFC3339) |
| `metadata.model` | first non-empty `model` |
| `metadata.message_count` | distinct `(type, step_index)` among `USER_INPUT` and `PLANNER_RESPONSE` rows. Re-appended rows are not double counted, and a real log does reuse one index across row types, so the index alone would undercount. |
| `metadata.source_path` | path relative to `ANTIGRAVITY_ROOT`, for example `antigravity-cli/brain/<uuid>/.system_generated/logs/transcript_full.jsonl`. Says which surface wrote it and never leaks a backfill extraction dir. |
| `metadata.cwd` / `repo` / `project` | not set: rows carry no working directory. `projects.json` maps cwd to project name, not sessions, so it cannot attribute a session. |

A file with no well-formed row is `Empty` and skipped silently, as elsewhere.

## Store changes (seshmagic_session_store)

- `projection.rs`: a row reader for `antigravity-transcript-jsonl` on the
  existing streaming NDJSON path: `content` (USER_INPUT, PLANNER_RESPONSE,
  tool outputs), `thinking`, `tool_calls[].name` and capped `args`, `error`.
  Without it the generic harvester would index the whole JSON string as one
  value, which is useless for search.
- `blob_gc::KNOWN_SOURCE_FORMATS`: add the value so GC provenance can prove it.
- MCP tool description: list `Antigravity` as an agent value.
- Ingest, hashing, sanitizing, supersede and blob offload are format-agnostic
  and unchanged. `message_count` and timestamps come from the envelope.
- **Deploy order matters.** An identical re-send takes the store's duplicate
  path, which reconciles metadata but does not recompute `search_text`. So the
  store with the projector must be deployed before any exporter that captures
  AGY points at it; otherwise those sessions stay on the generic harvest until
  their transcript changes.

## APSS changes

The reconstitution registry only lists resumable formats. Antigravity resume
state lives in `conversations/<id>.db`, not in the transcript, so writing
`transcript_full.jsonl` back would not make `agy --conversation` resume it.
Add a comment entry beside Cursor's documenting that Antigravity is captured
and searchable but not reconstitutable. No version bump (spec 8.2).

## Backfill for this MacBook after the wipe

The raw backup is `tower:~/backups/macbook-agy/macbook-agy-transcripts-20261213.tar.gz`
(+ `.sha256`): every `.system_generated/logs` plus `projects.json`/`history`,
461 transcripts (459 CLI, 2 App).

1. Copy the tarball and checksum to the new machine; `shasum -a 256 -c`.
2. Extract into an empty dir, for example `~/agy-backfill/gemini`.
3. Run one sweep with an empty scratch state file and every other source
   pointed at an empty dir, so only AGY is sent:

   ```bash
   ANTIGRAVITY_ROOT=~/agy-backfill/gemini \
   CLAUDE_PROJECTS_ROOT=/nonexistent CODEX_SESSIONS_ROOT=/nonexistent \
   CURSOR_STATE_DB=~/agy-backfill/empty.vscdb \
   EXPORTER_STATE_FILE=~/agy-backfill/state.json \
   SESSION_STORE_ORIGIN_HOST=<this Mac's existing origin host> \
   SESSION_STORE_ORIGIN_ENV=local \
   SESSION_STORE_URL=... SESSIONS_WRITE_TOKEN=... apss-session-exporter --json
   ```

   `SESSION_STORE_ORIGIN_HOST` must equal the host value the old Mac's other
   sessions carry (check one stored Claude session's `origin.host`), so the
   AGY sessions attribute to this Mac and not to the new install.
   A missing Cursor DB is an open error that aborts the sweep, and leaving
   `CURSOR_STATE_DB` unset would capture the NEW machine's Cursor threads
   under the old host name. So point it at an empty DB first:
   `sqlite3 ~/agy-backfill/empty.vscdb 'CREATE TABLE cursorDiskKV (key TEXT UNIQUE, value BLOB)'`.
4. Reconcile before deleting anything. The first run must exit 0 and its JSON
   must show `discovered` 461 (459 CLI + 2 App, the count of
   `transcript_full.jsonl` in the tarball, excluding `._*`) with
   `accepted + duplicate` 461 and `rejected`, `failed`, `skipped_oversize`,
   `unconfirmed` all 0. "0 uploads on a re-run" alone would also pass for a
   wrong root that discovered nothing. Then query the store for
   `agent=Antigravity&origin_host=<host>` and expect 461 sessions.
5. Re-run: expect `skipped_unchanged` 461 and 0 uploads. Delete the
   extraction dir afterwards; the tarball on tower stays the archive.

The store must already run the AGY projector (see Deploy order above).

`source_path` is relative, and the store dedups on `(session_id,
content_hash)`, so a later re-capture of the same bytes from anywhere is a
duplicate, not a new row.

## Risks

- **Two rows exist only truncated** (above). Accepted.
- **Same UUID in two surfaces**: not observed (0 overlap locally). If it ever
  happens, both upload under one `session_id` and the store keeps whichever
  arrived last. Would need surface-prefixed ids; not worth the identity change
  today.
- **Format drift**: agy 1.1.4 and 1.5.30 share the layout. If a future build
  moves or renames the log, discovery finds nothing and silently captures
  nothing. The sweep summary has only an aggregate count, so check AGY alone
  with a dry run whose other sources point at empty dirs
  (`CLAUDE_PROJECTS_ROOT=/nonexistent CODEX_SESSIONS_ROOT=/nonexistent
  CURSOR_STATE_DB=<empty db> apss-session-exporter --dry-run`) and compare with
  `ls ~/.gemini/*/brain | wc -l`.
- **Large transcripts**: max observed 37.6 MB, p99 22 MB, total 400 MB on the
  Mac. Within `MAX_ENVELOPE_BYTES` (512 MiB); one transcript in memory at a time.
- **Privacy**: transcripts contain whatever the session saw, as with every
  harness; the store sanitizes on ingest. No file outside `brain/<uuid>/
  .system_generated/logs/transcript_full.jsonl` is opened, no symlink below the
  surface dir is followed, and `oauth_creds.json` is never in a candidate path.
- **No cwd/repo**: AGY sessions are not filterable by repo. A follow-up could
  read the workspace from `conversations/<id>.db`; out of scope (transcripts
  only).
- **Subagent linkage** deferred: children are captured, but not linked to the
  parent. The child id is the filename under the parent's
  `.system_generated/subagents/`, so a later change can add it from a
  directory listing without reading files. The MacBook tarball holds only
  `logs/`, so backfilled Mac sessions cannot be linked later.
- **Stale overwrite** (pre-existing, every harness): the store's upsert is
  last-writer-wins per `session_id`, so an older revision sent after a newer
  one replaces it. Not reachable for AGY today: each UUID has one writer, and
  the Mac backfill is the only copy of those sessions (none were captured
  live). Worth a store-side guard (reject a strict prefix of the current raw).
- **Scan-to-read race**: the scan refuses symlinks on every component inside
  `brain/`, but the load reopens by path, so a process that can write
  `~/.gemini` could swap a component in between. Such a process already owns
  every transcript; same exposure as the other file harnesses.
- **Sanitizer reach** (pre-existing, every JSONL harness): the store's regex
  sanitizer runs over the JSONL string, so a secret inside a JSON-escaped
  value can survive into `raw` and the projection. AGY tool args are indexed
  capped, as Claude tool inputs already are.

## Design review (Codex gpt-6.2-sol, adversarial, 2026-12-13)

| # | Finding | Disposition |
| --- | --- | --- |
| 1 | Older revision can overwrite newer (store last-writer-wins) | Pre-existing, all harnesses; not reachable for AGY now. Risk noted, store follow-up. |
| 2 | Same UUID from two writers merges sessions, can misassign acks | Not observed; UUIDv4 per conversation. Risk kept; surface-qualified ids would break `agy --conversation` mapping. |
| 3 | Symlink boundary only on last component; scan-to-read race | Implemented no-follow checks on every component under `brain/` (tested). Race noted as same exposure as other harnesses. |
| 4 | Sanitizer misses JSON-escaped secrets; projector indexes args | Pre-existing for JSONL harnesses; noted. Args capped as for Claude. |
| 5 | Transcript vanishing before acceptance is lost | Pre-existing exporter property (state is per-path, unmarked items retry while the file exists); agy does not delete brain dirs. No change. |
| 6 | Backfill used invalid `ORIGIN_ENV=laptop`; "0 on re-run" can mask zero discovery | Fixed: `local`, plus explicit 461-count reconciliation. |
| 7 | `mtime:size` misses same-second same-size rewrites | Kept: append-only log, matches other harnesses, operator-specified. Noted. |
| 8 | Full log misses rows; step_index reused across types | Confirmed independently (2 rows). Accepted loss, reported. `message_count` now keys on `(type, step_index)`. |
| 9 | Duplicate re-send does not re-project, so deploy order matters | Adopted: store before exporter. |
| 10 | Parser materialized all rows | Fixed: streaming line walk. |
| 11 | Subagent path wording; backup lacks subagents | Fixed wording; noted the backup gap. |

## PR review (Codex gpt-6.2-sol, pass 1)

Exporter: added the `antigravity-ide` surface (raised on the APSS PR). Not
changed, with reasons: root/surface symlinks and the scan-to-read race (same
threat model as above: a writer of `~/.gemini` already controls the
transcripts); same-UUID across surfaces (not observed, risk above);
permission errors counted as skips, unbounded load before the envelope cap,
relative roots in state keys, and hardwired harness wiring (all pre-existing
behaviour shared with the Claude/Codex harnesses, not introduced here);
version bump (release is a separate step); fake-store request bytes
(content sent is covered by the scan/load raw-equality tests and the
real-data run).
