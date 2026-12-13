<p align="center">
  <img src="assets/banner.svg" alt="agentic-session-exporter" width="100%">
</p>

<p align="center">
  <a href="https://github.com/AgentParadise/agentic-session-exporter/actions/workflows/ci.yml"><img alt="CI" src="https://img.shields.io/github/actions/workflow/status/AgentParadise/agentic-session-exporter/ci.yml?branch=main&label=CI&style=for-the-badge&labelColor=0d1117&color=2dd4a7"></a>
  <a href="https://github.com/AgentParadise/agentic-session-exporter/actions/workflows/release.yml"><img alt="Release" src="https://img.shields.io/github/actions/workflow/status/AgentParadise/agentic-session-exporter/release.yml?label=release&style=for-the-badge&labelColor=0d1117&color=2dd4a7"></a>
  <a href="https://github.com/AgentParadise/agentic-session-exporter/releases"><img alt="Latest release" src="https://img.shields.io/github/v/release/AgentParadise/agentic-session-exporter?style=for-the-badge&labelColor=0d1117&color=2dd4a7"></a>
</p>

<p align="center">
  <a href="LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/license-MIT-8b9bb4?style=flat&labelColor=0d1117"></a>
  <img alt="Rust 1.88+" src="https://img.shields.io/badge/rust-1.88%2B-8b9bb4?style=flat&labelColor=0d1117">
  <img alt="Platforms" src="https://img.shields.io/badge/platforms-linux%20%C2%B7%20macos%20%C2%B7%20windows-8b9bb4?style=flat&labelColor=0d1117">
  <img alt="Harnesses" src="https://img.shields.io/badge/harnesses-claude%20%C2%B7%20codex%20%C2%B7%20antigravity%20%C2%B7%20cursor-8b9bb4?style=flat&labelColor=0d1117">
  <a href="#the-standard-this-implements"><img alt="Implements APS-V1-0004" src="https://img.shields.io/badge/implements-APS--V1--0004-2dd4a7?style=flat&labelColor=0d1117"></a>
</p>

# agentic-session-exporter

Back up your agent sessions.

Claude Code, Codex, and Cursor each write transcripts to your disk in their own
format, where they stay until you lose the machine. This command reads them,
wraps each one in a standard envelope that keeps the original bytes untouched,
and uploads it to a session store you choose. Your sessions become searchable,
attributable, and resumable somewhere else.

It runs on a laptop, on a server, or inside a container, and it needs no daemon
and no runtime installed.

It implements a public standard rather than a product, so it depends on the
standard and on no store at all. Point it at whichever store you run, or write
your own receive side against the same spec.

## The standard this implements

**[APS-V1-0004 - Session Capture](https://github.com/AgentParadise/agent-paradise-standards-system/tree/main/standards/v1/APS-V1-0004-session-capture)**

That identifier is opaque until you have seen one, so briefly: APS-V1-0004 is a
public specification from the [Agent Paradise Standards
System](https://github.com/AgentParadise/agent-paradise-standards-system). It
answers one question - *what does a captured agent session look like, so
that any tool can write one and any store can read it* - and it answers it
without requiring anyone to agree on a provider's internal transcript format.

The core idea is a thin **envelope**: a small set of fields a store can sort,
deduplicate and attribute by (who, when, where from, which agent), wrapped
around the provider's raw transcript preserved **byte for byte**. Because the
standard never claims to understand a provider's internals, it cannot rot when
those internals change.

It defines three conformance profiles:

| Profile | Meaning |
| --- | --- |
| **Source** | read a provider's local transcripts into envelopes |
| **Exporter** | push envelopes to a store's batch endpoint |
| **Reconstitutor** | write a stored session back to disk and resume it natively |

**This repository is the reference implementation of the Exporter profile** (and
of Source, since it has to read transcripts to export them). A store implements
the receive side. Neither depends on the other - both depend on the
standard, which is the entire point: you can swap either half without the other
noticing.

Worth reading if you are integrating: the
[specification](https://github.com/AgentParadise/agent-paradise-standards-system/blob/main/standards/v1/APS-V1-0004-session-capture/docs/01_spec.md)
and the
[envelope JSON Schema](https://github.com/AgentParadise/agent-paradise-standards-system/blob/main/standards/v1/APS-V1-0004-session-capture/schemas/session-envelope.schema.json).

## Quick start

Capture the sessions already on your machine:

```bash
# Where to send them.
export SESSION_STORE_URL="https://sessions.example.com"
export SESSIONS_WRITE_TOKEN="..."          # omit for an unauthenticated store

# Who is sending them. Both optional, both worth setting.
export SESSION_STORE_ORIGIN_ENV="local"    # local | vps | container | workflow
export SESSION_STORE_ORIGIN_HOST="$(hostname)"
export SESSION_STORE_ORIGIN_DEPLOYMENT=""  # optional: which deployment, e.g. myapp__prod

apss-session-exporter --dry-run            # show what it would send, send nothing
apss-session-exporter                      # sweep and upload
apss-session-exporter --health             # can it reach the store?
```

It finds transcripts in each harness's usual location, so there is normally
nothing else to configure. Re-running is always safe: the store deduplicates on
content hash, so nothing uploads twice.

### Say where the sessions came from

`SESSION_STORE_ORIGIN_ENV` and `SESSION_STORE_ORIGIN_HOST` are what make a
multi-machine corpus readable. They cost one line each and they are the
difference between "3,000 sessions" and "3,000 sessions I can filter".

`ORIGIN_ENV` must be one of the four classes APS-V1-0004 defines: `local`,
`vps`, `container`, `workflow`. Anything else is refused at startup, because the
field is a required enum and a store filtering on those classes silently misses
anything outside them.

Leave it unset and it is detected (`container` inside one, `local` otherwise).
Leave `ORIGIN_HOST` unset and every session reports whatever hostname the
machine happens to give. That is fine for one laptop. It stops
being fine the moment a second source appears, and it is actively misleading in
a container, where the hostname is a short-lived container id that will never be
seen again.

Pick values and keep them stable, because a store groups on the exact string:

```bash
# A developer machine
export SESSION_STORE_ORIGIN_ENV="local"

# A long-lived box
export SESSION_STORE_ORIGIN_ENV="vps"
export SESSION_STORE_ORIGIN_HOST="build-01"

# CI or an orchestrated workspace: name the DEPLOYMENT, and set the host to
# something that outlives the container, such as the worker node.
export SESSION_STORE_ORIGIN_ENV="workflow"
export SESSION_STORE_ORIGIN_DEPLOYMENT="myapp__prod"
export SESSION_STORE_ORIGIN_HOST="worker-07"
```

**`ORIGIN_ENV` is a namespace, not an enum.** It is a free string, so you can put
a hierarchy in it, and the `<app>__<tier>` shape above is exactly that: two
levels separated by a double underscore.

```
laptop                    one level,  no app
myapp__prod               two levels, app and tier
myapp__prod__eu           three,      if a region matters to you
```

A store splits on the FIRST `__`, so the part before it is the app and
everything after is the tier, however many segments that turns out to be. A
value with no `__` is perfectly valid and renders as a flat group, which is why
plain `laptop` keeps working.

Double underscore rather than a dot or a hyphen because app names and hostnames
routinely contain dots and hyphens, and a separator that appears inside the
values it separates is not a separator.

None of this is enforced by the exporter. It sends the string you give it, and
the convention only pays off if you keep it stable.

### Keep it running

```bash
apss-session-exporter --loop
```

Or drive it from cron, a systemd timer, or a launchd agent. It holds no state
between runs beyond its own state file, so a repeated invocation is always safe.

A sweep reads only what changed since the last one: transcripts are
fingerprinted from file metadata (and, for Cursor, inside SQLite) before any is
read, and an unchanged Cursor database is not opened at all. A no-change sweep
takes well under a second. On macOS, prefer a launchd agent that runs a
one-shot sweep on `StartInterval` with `KeepAlive` false over a resident
`--loop`: the process exits between sweeps, so it holds no memory while idle.
[`scripts/install.sh`](#install) sets exactly that up (and a `systemd --user`
unit on Linux); see [the quick start](docs/runbooks/quick-start.md#6-keep-it-running) for the
plist.

### Bring a session back

```bash
apss-session-reconstitute <session-id>
```

Writes a stored session back to disk on another machine so the original harness
can resume it.

## Supported harnesses

| Harness | `source_format` | Read from | Override with |
| --- | --- | --- | --- |
| Claude Code | `claude-jsonl-v1` | `~/.claude/projects` | `CLAUDE_PROJECTS_ROOT` |
| Codex | `codex-turns-v1` | `~/.codex/sessions` | `CODEX_SESSIONS_ROOT` |
| Antigravity (`agy` CLI, App, IDE) | `antigravity-transcript-jsonl` | `~/.gemini` (holds `antigravity-cli/`, `antigravity/`, `antigravity-ide/`, each with `brain/`) | `ANTIGRAVITY_ROOT` (the dir holding the surface dirs, not a `brain` dir) |
| Cursor | SQLite state db | Cursor's state database | `CURSOR_STATE_DB` |

Adding one is meant to be a small, contained change - one module, registered.
See [docs/REQUIREMENTS.md](docs/REQUIREMENTS.md) section 6 for the shape a
harness has to take, and why the rest of the pipeline must not need editing.

## Supported machines

Every release publishes all five, signed, with checksums:

| Platform | Target | Typical use |
| --- | --- | --- |
| Linux x86-64 | `x86_64-unknown-linux-musl` | workspace containers, servers |
| Linux ARM64 | `aarch64-unknown-linux-musl` | ARM containers, ARM servers |
| macOS Apple Silicon | `aarch64-apple-darwin` | developer laptops |
| macOS Intel | `x86_64-apple-darwin` | developer laptops |
| Windows x86-64 | `x86_64-pc-windows-msvc` | developer laptops |

A platform that is not built is a platform where capture does not exist, so this
list is a product decision rather than a build detail.

## Install

**As a background service (macOS or Linux)** - one command, pinned to a
release. Available from v0.7.0:

```bash
curl -fsSL https://raw.githubusercontent.com/AgentParadise/agentic-session-exporter/v0.7.0/scripts/install.sh \
  | SESSION_STORE_URL=http://store.example:18090 SESSIONS_WRITE_TOKEN=... bash
```

It needs [`cosign`](https://docs.sigstore.dev/cosign/system_config/installation/)
on the host: it verifies the cosign signature over the release's `SHA256SUMS`
and refuses to install when it cannot (set `EXPORTER_ALLOW_UNSIGNED=1` to rely
on checksums alone, which is also the only way to install a release before
v0.7.0). It then checks the asset for the host against `SHA256SUMS`, installs `apss-session-exporter` and `apss-session-reconstitute` into
`~/.local/bin`, writes the configuration to a 0600 env file
(`~/.config/seshmagic-session-store/exporter.env`), and starts one service for
every source: a launchd agent running a one-shot sweep every
`EXPORTER_INTERVAL` seconds on macOS, a `systemd --user` unit running `--loop`
on Linux.

Re-running it is an in-place upgrade. Values already in the env file are kept
unless you set them again, the state file is never touched, and the existing
service is replaced rather than joined by a second one. If it finds another unit
already running an exporter it stops and says so instead of starting a
duplicate.

```bash
bash install.sh --dry-run      # verify the download, print every file it would write
bash install.sh --uninstall    # remove the service; PURGE=1 also removes env file and logs
~/.config/seshmagic-session-store/SeshMagicSessionExporter.sh --health
```

The header of [`scripts/install.sh`](scripts/install.sh) lists every setting.

**From a release, by hand** - download the binary for your platform, then
verify before trusting it:

```bash
# One manifest covers every asset; one signature covers the manifest.
# The bundle is published from v0.7.0; earlier releases carry a bare
# SHA256SUMS.sig that cannot be verified without its certificate.
cosign verify-blob --bundle SHA256SUMS.sigstore.json \
  --certificate-identity-regexp '^https://github.com/AgentParadise/agentic-session-exporter/\.github/workflows/release\.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  SHA256SUMS
sha256sum --check SHA256SUMS --ignore-missing
```

**Into a container image** - copy from the published OCI image by digest, never
by tag:

```dockerfile
COPY --from=ghcr.io/agentparadise/agentic-session-exporter@sha256:… \
     /apss-session-exporter /usr/local/bin/apss-session-exporter
```

A digest is the only immutable reference. Pinning a tag means an upstream push
silently changes what your image ships.

## Binaries

| Name | Purpose |
| --- | --- |
| `apss-session-exporter` | discover local transcripts, upload envelopes |
| `apss-session-reconstitute` | write a stored session back to disk to resume it |

`SeshMagicSessionExporter` and `SeshMagicSessionReconstitute` are built from the
same sources as **compatibility aliases** for deployments that hardcode the
pre-rename names. They are scheduled for removal in a declared major release,
never silently: an operator whose capture stops with no message is worse off
than one told to rename a file.

The `apss-` prefix is deliberate - this is the reference client of a standard, so
its executables are named for the standard rather than for a vendor or for this
repository.

## Documentation

| | |
| --- | --- |
| [Requirements](docs/REQUIREMENTS.md) | what this repo is held to, and why |
| [Quick start runbook](docs/runbooks/quick-start.md) | first capture, start to finish |
| [Container embedding](docs/runbooks/embedding-in-a-container-image.md) | baking it into a workspace image |
| [Troubleshooting](docs/runbooks/troubleshooting.md) | when nothing is arriving |

## Security

Artifacts are signed with cosign keyless OIDC. The write token is never printed
to stdout, stderr, or a log line - [there is a test for it](tests/cli.rs),
because this binary's output is routinely captured into durable logs by whatever
invokes it.

Report vulnerabilities privately via GitHub Security Advisories.

## License

MIT - see [LICENSE](LICENSE).
