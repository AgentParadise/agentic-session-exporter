#!/usr/bin/env bash
# Install, upgrade, or remove apss-session-exporter as a per-user background
# service: launchd on macOS, systemd --user on Linux.
#
#   curl -fsSL https://raw.githubusercontent.com/AgentParadise/agentic-session-exporter/v0.7.0/scripts/install.sh \
#     | SESSION_STORE_URL=http://store.example:18090 SESSIONS_WRITE_TOKEN=... bash
#
# The release this script installs defaults to the version it shipped with, so
# a URL pinned to a tag installs that tag. Override with EXPORTER_VERSION.
#
# What it does:
#   1. Downloads the release asset for this host, verifies the cosign
#      signature over the release's SHA256SUMS (needs cosign; fails closed),
#      and checks the asset against SHA256SUMS.
#   2. Installs apss-session-exporter and apss-session-reconstitute into
#      EXPORTER_INSTALL_DIR (~/.local/bin).
#   3. Writes the 0600 env file and a wrapper that sources it.
#   4. Installs and (re)starts ONE service covering every source.
#
# Re-running is an in-place upgrade. Values already in the env file are kept
# unless the caller sets them again, the fingerprint state file is never touched
# (its path is carried over), and the service is replaced, never duplicated.
#
# Lessons baked in (do not regress):
#   1. One daemon for all sources (never one-agent-per-daemon).
#   2. The log directory is created BEFORE the unit starts (a missing log dir
#      crashed a prior daemon with status 209/STDOUT).
#   3. The write token lives in a 0600 env file, never in the unit file, and
#      is never printed.
#   4. The store URL and all other config come from that env file.
#   5. On macOS the process must not stay resident between sweeps: allocators
#      rarely hand memory back to the OS, so a --loop process kept its peak RSS
#      (10-20 GB on a host with a large Cursor DB) for its whole uptime. launchd
#      runs a one-shot sweep every StartInterval with KeepAlive false.
#   6. On macOS an installed binary is replaced with a NEW inode, never
#      overwritten in place: writing over a signed Mach-O that the kernel has
#      already validated gets the next exec SIGKILLed (exit 137).
#   7. A health result may span one delayed sweep: max age defaults to three
#      intervals.
#
# The service names and config directory default to the layout existing
# deployments already use (com.seshmagic.SeshMagicSessionExporter,
# SeshMagicSessionExporter.service, ~/.config/seshmagic-session-store), so an
# upgrade lands on the running service instead of starting a second one. The
# binary's own default state path lives under ~/.cache/seshmagic-session-store
# for the same reason.
#
# Usage:
#   install.sh               install or upgrade
#   install.sh --dry-run     download and verify, print the plan, write nothing
#   install.sh --uninstall   stop and remove the service (PURGE=1 also removes
#                            the env file and logs; state is always kept)
#   install.sh --help
#
# Environment (all optional on upgrade, SESSION_STORE_URL required on first
# install):
#   SESSION_STORE_URL, SESSIONS_WRITE_TOKEN, SESSION_STORE_ORIGIN_ENV (local|vps|container|workflow;
#   unset lets the binary detect local or container),
#   SESSION_STORE_ORIGIN_HOST (hostname), SESSION_STORE_ORIGIN_DEPLOYMENT,
#   SESSION_STORE_TAGS, EXPORTER_INTERVAL (300), EXPORTER_HEALTH_MAX_AGE
#   (3 x interval), EXPORTER_STATE_FILE, EXPORTER_HEALTH_FILE, RUST_LOG (info)
#   EXPORTER_VERSION          release to install, e.g. 0.7.0 or v0.7.0
#   EXPORTER_INSTALL_DIR      where binaries go (~/.local/bin)
#   EXPORTER_CONFIG_DIR       env file + wrapper (~/.config/seshmagic-session-store)
#   EXPORTER_SERVICE_LABEL    launchd label / systemd unit stem
#   EXPORTER_REPLACE_UNITS=1  stop and remove OTHER units found running an
#                             exporter, instead of refusing to install
#   EXPORTER_ALLOW_UNSIGNED=1 install without a verified cosign signature
#                             (releases before v0.7.0, or no cosign on the host)
#   EXPORTER_RELEASE_BASE_URL release download base (tests point this at file://)
#   EXPORTER_SKIP_SERVICE=1   install files but do not touch launchd/systemd
set -euo pipefail

# Everything runs inside main, called on the last line: a piped install reads
# the script as it executes, so a truncated download, or any command that reads
# stdin, would otherwise run half a script.
main() {
# The token passes through variables; never trace them.
set +x
# Kept equal to Cargo.toml's version by scripts/install_test.sh.
DEFAULT_VERSION="0.7.0"
REPO="AgentParadise/agentic-session-exporter"
# The signer identity is pinned to the exact tag requested (see verify step).
SIGNER_WORKFLOW="https://github.com/${REPO}/.github/workflows/release.yml"
SIGNER_ISSUER="https://token.actions.githubusercontent.com"

# Every name an exporter unit could reference. Used only to FIND other units
# that would duplicate this one; matching is on unit file contents.
EXPORTER_PATTERN='apss-session-exporter|SeshMagicSessionExporter|SESSIONS_WRITE_TOKEN'
# Earlier names for this same service. Always swept on install.
LEGACY_LAUNCHD_LABELS=("com.seshmagic.session-store.exporter")
LEGACY_SYSTEMD_UNITS=("seshmagic-session-store-exporter.service")

say() { printf '%s\n' "$*"; }
warn() { printf 'warning: %s\n' "$*" >&2; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

usage() { sed -n '2,/^set -euo pipefail$/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'; }

MODE=install
for arg in "$@"; do
  case "${arg}" in
    --dry-run) MODE=dry-run ;;
    --uninstall) MODE=uninstall ;;
    -h|--help) MODE=help ;;
    *) die "unknown argument: ${arg} (see --help)" ;;
  esac
done
if [[ "${MODE}" == "help" ]]; then
  if [[ -f "$0" ]]; then usage; else say "see the header of scripts/install.sh in ${REPO}"; fi
  exit 0
fi

# --- layout ----------------------------------------------------------------
: "${HOME:?HOME must be set}"
OS="$(uname -s)"
CONFIG_DIR="${EXPORTER_CONFIG_DIR:-${HOME}/.config/seshmagic-session-store}"
ENV_FILE="${CONFIG_DIR}/exporter.env"
LOG_DIR="${HOME}/.cache/seshmagic-session-store/logs"
INSTALL_DIR="${EXPORTER_INSTALL_DIR:-${HOME}/.local/bin}"
case "${OS}" in
  Darwin) LABEL="${EXPORTER_SERVICE_LABEL:-com.seshmagic.SeshMagicSessionExporter}" ;;
  Linux) LABEL="${EXPORTER_SERVICE_LABEL:-SeshMagicSessionExporter}" ;;
  *) die "unsupported OS: ${OS} (macOS and Linux only; on Windows run the binary from Task Scheduler)" ;;
esac
RUN_WRAPPER="${CONFIG_DIR}/SeshMagicSessionExporter.sh"
PLIST="${HOME}/Library/LaunchAgents/${LABEL}.plist"
SYSTEMD_DIR="${HOME}/.config/systemd/user"
SERVICE="${LABEL}.service"
UNIT="${SYSTEMD_DIR}/${SERVICE}"

# --- uninstall -------------------------------------------------------------
uninstall() {
  local os="${OS}"
  # Tests run against a throwaway HOME; never touch the real service manager.
  [[ "${EXPORTER_SKIP_SERVICE:-0}" == "1" ]] && os=skip
  case "${os}" in
    skip) say "EXPORTER_SKIP_SERVICE=1: service manager not touched" ;;
    Darwin)
      for lbl in "${LABEL}" "${LEGACY_LAUNCHD_LABELS[@]}"; do
        launchctl bootout "gui/$(id -u)/${lbl}" 2>/dev/null || true
        rm -f "${HOME}/Library/LaunchAgents/${lbl}.plist"
      done
      say "removed launchd agent ${LABEL}"
      ;;
    Linux)
      for svc in "${SERVICE}" "${LEGACY_SYSTEMD_UNITS[@]}"; do
        systemctl --user disable --now "${svc}" 2>/dev/null || true
        rm -f "${SYSTEMD_DIR}/${svc}"
      done
      systemctl --user daemon-reload 2>/dev/null || true
      say "removed systemd --user service ${SERVICE}"
      ;;
  esac
  rm -f "${RUN_WRAPPER}" "${CONFIG_DIR}/run-exporter.sh"
  if [[ "${PURGE:-0}" == "1" ]]; then
    rm -f "${ENV_FILE}"
    rm -rf "${LOG_DIR}"
    say "purged env file and logs (state files kept)"
  else
    say "kept ${ENV_FILE}, logs and state; set PURGE=1 to remove the env file and logs"
  fi
  say "binaries in ${INSTALL_DIR} were left in place"
}
if [[ "${MODE}" == "uninstall" ]]; then
  uninstall
  exit 0
fi

# --- resolve configuration: explicit env > existing env file > default -----
CONFIG_KEYS=(SESSION_STORE_URL SESSIONS_WRITE_TOKEN SESSION_STORE_ORIGIN_ENV
  SESSION_STORE_ORIGIN_HOST SESSION_STORE_ORIGIN_DEPLOYMENT SESSION_STORE_TAGS
  EXPORTER_STATE_FILE EXPORTER_HEALTH_FILE EXPORTER_INTERVAL
  EXPORTER_HEALTH_MAX_AGE RUST_LOG)

# Read the existing env file in a subshell so it cannot clobber what the caller
# set explicitly. It is this user's own 0600 file, written by this script.
# Plain prefixed variables rather than an associative array: macOS ships bash
# 3.2, which has none, and a piped install runs whatever bash is first on PATH.
if [[ -f "${ENV_FILE}" ]]; then
  while IFS= read -r -d '' key && IFS= read -r -d '' value; do
    printf -v "PREV_${key}" '%s' "${value}"
  done < <(
    set -a
    # shellcheck source=/dev/null
    source "${ENV_FILE}" >/dev/null 2>&1
    set +a
    for k in "${CONFIG_KEYS[@]}"; do
      if [[ -n "${!k+x}" ]]; then printf '%s\0%s\0' "${k}" "${!k}"; fi
    done
  )
fi

# Lines for settings this script does not manage (CLAUDE_PROJECTS_ROOT,
# CURSOR_STATE_DB, ...) are carried over verbatim, so an upgrade never drops a
# setting someone added by hand. They are already in the file's quoted form.
MANAGED_RE="^($(IFS='|'; printf '%s' "${CONFIG_KEYS[*]}")|EXPORTER_BIN)="
EXTRA_LINES=""
if [[ -f "${ENV_FILE}" ]]; then
  EXTRA_LINES="$(grep -E '^[A-Za-z_][A-Za-z0-9_]*=' "${ENV_FILE}" | grep -Ev "${MANAGED_RE}" || true)"
fi

# pick KEY DEFAULT: the caller's value if set (even empty), else the env file's,
# else DEFAULT.
pick() {
  local key="$1" default="${2-}"
  local prev="PREV_${key}"
  if [[ -n "${!key+x}" ]]; then
    printf '%s' "${!key}"
  elif [[ -n "${!prev+x}" ]]; then
    printf '%s' "${!prev}"
  else
    printf '%s' "${default}"
  fi
}

STORE_URL="$(pick SESSION_STORE_URL)"
[[ -n "${STORE_URL}" ]] || die "set SESSION_STORE_URL (for example http://100.x.y.z:18090); no existing ${ENV_FILE} to take it from"
WRITE_TOKEN="$(pick SESSIONS_WRITE_TOKEN)"
ORIGIN_ENV="$(pick SESSION_STORE_ORIGIN_ENV)"
# The binary accepts only the classes APS-V1-0004 4.2.1 defines and exits on
# anything else, so an install carrying an older value (earlier installers
# wrote "laptop") would start a service that fails every sweep. Changing it
# also changes how the store groups this machine, so that is the operator's
# call, made explicitly.
case "${ORIGIN_ENV}" in
  ""|local|vps|container|workflow) ;;
  *) die "SESSION_STORE_ORIGIN_ENV=${ORIGIN_ENV} is not local, vps, container or workflow, and the exporter rejects it. Re-run with SESSION_STORE_ORIGIN_ENV set to one of those (the store will list this machine under the new value from then on)" ;;
esac
ORIGIN_HOST="$(pick SESSION_STORE_ORIGIN_HOST "$(hostname)")"
# Optional, and absent is meaningful: a machine hosting a single deployment has
# none. Stamped onto every envelope, so it must reach the service environment.
ORIGIN_DEPLOYMENT="$(pick SESSION_STORE_ORIGIN_DEPLOYMENT)"
STORE_TAGS="$(pick SESSION_STORE_TAGS)"
INTERVAL="$(pick EXPORTER_INTERVAL 300)"
[[ "${INTERVAL}" =~ ^[1-9][0-9]*$ ]] || die "EXPORTER_INTERVAL must be a positive whole number of seconds"
HEALTH_MAX_AGE="$(pick EXPORTER_HEALTH_MAX_AGE "$((INTERVAL * 3))")"
[[ "${HEALTH_MAX_AGE}" =~ ^[1-9][0-9]*$ ]] || die "EXPORTER_HEALTH_MAX_AGE must be a positive whole number of seconds"
RUST_LOG_VALUE="$(pick RUST_LOG info)"

# State is isolated per machine and its path is the same one the binary derives
# by default, so an install that had no explicit path keeps its state.
sanitize_host() {
  local host="$1"
  host="${host//[^a-zA-Z0-9._-]/_}"
  printf '%s' "${host:-unknown-host}"
}
STATE_FILE="$(pick EXPORTER_STATE_FILE "${HOME}/.cache/seshmagic-session-store/exporter-state-$(sanitize_host "${ORIGIN_HOST}").json")"
HEALTH_FILE="$(pick EXPORTER_HEALTH_FILE "${STATE_FILE}.last-success")"

VERSION="${EXPORTER_VERSION:-${DEFAULT_VERSION}}"
VERSION="${VERSION#v}"
[[ "${VERSION}" =~ ^[0-9]+\.[0-9]+\.[0-9]+([-.+][0-9A-Za-z.-]+)?$ ]] || die "EXPORTER_VERSION is not a version: ${VERSION}"
TAG="v${VERSION}"
BASE_URL="${EXPORTER_RELEASE_BASE_URL:-https://github.com/${REPO}/releases/download/${TAG}}"

case "${OS}/$(uname -m)" in
  Darwin/arm64) PLATFORM=darwin-arm64 ;;
  Darwin/x86_64) PLATFORM=darwin-amd64 ;;
  Linux/x86_64|Linux/amd64) PLATFORM=linux-amd64 ;;
  Linux/aarch64|Linux/arm64) PLATFORM=linux-arm64 ;;
  *) die "no release asset for $(uname -s)/$(uname -m)" ;;
esac
BINARIES=(apss-session-exporter apss-session-reconstitute)
EXPORTER_BIN="${INSTALL_DIR}/apss-session-exporter"

# --- find other units that would duplicate this one -------------------------
# Returns "kind<TAB>name<TAB>path" lines for units that reference an exporter
# and are not this service or a known legacy name for it.
find_conflicts() {
  local f name
  case "${OS}" in
    Darwin)
      for f in "${HOME}/Library/LaunchAgents/"*.plist; do
        [[ -f "${f}" ]] || continue
        # The job is addressed by its Label, which need not match the filename.
        # The target file itself counts when it holds a different label, since
        # overwriting it would orphan that job.
        name="$(plutil -extract Label raw -o - "${f}" 2>/dev/null || basename "${f}" .plist)"
        [[ "${name}" == "${LABEL}" ]] && continue
        [[ " ${LEGACY_LAUNCHD_LABELS[*]} " == *" ${name} "* && "${f}" != "${PLIST}" ]] && continue
        if grep -qE "${EXPORTER_PATTERN}" "${f}" 2>/dev/null; then
          printf 'launchd\t%s\t%s\n' "${name}" "${f}"
        fi
      done
      # Administrator-installed agents load into every user session.
      for f in /Library/LaunchAgents/*.plist /Library/LaunchDaemons/*.plist; do
        [[ -f "${f}" ]] || continue
        if grep -qE "${EXPORTER_PATTERN}" "${f}" 2>/dev/null; then
          printf 'system\t%s\t%s\n' "$(basename "${f}" .plist)" "${f}"
        fi
      done
      ;;
    Linux)
      local dir
      for dir in "${SYSTEMD_DIR}" /etc/systemd/user /usr/lib/systemd/user /usr/local/lib/systemd/user; do
        for f in "${dir}"/*.service; do
          [[ -f "${f}" ]] || continue
          name="$(basename "${f}")"
          [[ "${f}" == "${UNIT}" ]] && continue
          [[ " ${LEGACY_SYSTEMD_UNITS[*]} " == *" ${name} "* ]] && continue
          if grep -qE "${EXPORTER_PATTERN}" "${f}" 2>/dev/null; then
            printf 'user\t%s\t%s\n' "${name}" "${f}"
          fi
        done
      done
      for dir in /etc/systemd/system /lib/systemd/system /usr/lib/systemd/system; do
        for f in "${dir}"/*.service; do
          [[ -f "${f}" ]] || continue
          if grep -qE "${EXPORTER_PATTERN}" "${f}" 2>/dev/null; then
            printf 'system\t%s\t%s\n' "$(basename "${f}")" "${f}"
          fi
        done
      done
      ;;
  esac
}

CONFLICTS="$(find_conflicts)"
if [[ -n "${CONFLICTS}" ]]; then
  say "other exporter units found (a second service would upload in parallel):"
  printf '%s\n' "${CONFLICTS}" | while IFS=$'\t' read -r kind name path; do
    say "  ${kind}: ${name} (${path})"
  done
  if grep -q '^system' <<<"${CONFLICTS}"; then
    if [[ "${MODE}" == "install" ]]; then
      die "a system-wide unit or agent runs an exporter; remove it as an administrator, then re-run"
    fi
  elif [[ "${EXPORTER_REPLACE_UNITS:-0}" != "1" && "${MODE}" == "install" ]]; then
    die "re-run with EXPORTER_REPLACE_UNITS=1 to stop and remove them, or EXPORTER_SERVICE_LABEL=<name> to upgrade one of them in place"
  fi
fi

# --- download and verify ----------------------------------------------------
WORK="$(mktemp -d)"
trap 'rm -rf "${WORK}"' EXIT

fetch() { curl -fsSL --retry 3 -o "${WORK}/$1" "${BASE_URL}/$1" || die "download failed: ${BASE_URL}/$1"; }

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | cut -d' ' -f1
  else
    shasum -a 256 "$1" | cut -d' ' -f1
  fi
}

say "installing ${REPO} ${TAG} (${PLATFORM})"
fetch SHA256SUMS

# Signature over the manifest. Releases before the bundle existed carry no
# verifiable signature; say so rather than pretending.
# Fail closed: an unverified manifest proves nothing, since whoever can swap a
# binary can swap its checksum too. Releases before v0.7.0 publish no usable
# signature, so installing one needs an explicit EXPORTER_ALLOW_UNSIGNED=1.
SIGNED=0
if ! curl -fsSL -o "${WORK}/SHA256SUMS.sigstore.json" "${BASE_URL}/SHA256SUMS.sigstore.json" 2>/dev/null; then
  UNSIGNED_REASON="${TAG} has no SHA256SUMS.sigstore.json (or it could not be downloaded)"
elif ! command -v cosign >/dev/null 2>&1; then
  UNSIGNED_REASON="cosign is not installed, so the signature over SHA256SUMS cannot be checked (https://docs.sigstore.dev/cosign/system_config/installation/)"
else
  cosign verify-blob --bundle "${WORK}/SHA256SUMS.sigstore.json" \
    --certificate-identity "${SIGNER_WORKFLOW}@refs/tags/${TAG}" \
    --certificate-oidc-issuer "${SIGNER_ISSUER}" \
    "${WORK}/SHA256SUMS" >/dev/null 2>&1 \
    || die "cosign signature over SHA256SUMS did NOT verify; refusing to install"
  SIGNED=1
  say "verified cosign signature over SHA256SUMS"
fi
if [[ "${SIGNED}" != "1" ]]; then
  if [[ "${EXPORTER_ALLOW_UNSIGNED:-0}" == "1" ]]; then
    warn "${UNSIGNED_REASON}; continuing on checksums alone (EXPORTER_ALLOW_UNSIGNED=1)"
  else
    die "${UNSIGNED_REASON}. Set EXPORTER_ALLOW_UNSIGNED=1 to install on checksums alone"
  fi
fi

for bin in "${BINARIES[@]}"; do
  asset="${bin}-${PLATFORM}"
  fetch "${asset}"
  want="$(awk -v a="${asset}" '$2 == a || $2 == "*"a { print $1 }' "${WORK}/SHA256SUMS")"
  [[ -n "${want}" ]] || die "${asset} is not listed in SHA256SUMS"
  got="$(sha256_of "${WORK}/${asset}")"
  [[ "${got}" == "${want}" ]] || die "checksum mismatch for ${asset}"
  chmod 0755 "${WORK}/${asset}"
done
say "verified checksums"

# The binary must self-report the tag it was downloaded as. A mismatch is the
# manifest-vs-tag drift that made releases lie about their version before.
# Run with an empty environment so a token the caller exported never reaches
# a binary that has only just been downloaded.
reported="$(env -i PATH=/usr/bin:/bin "${WORK}/apss-session-exporter-${PLATFORM}" --version 2>&1 || true)"
[[ "${reported}" == *" ${VERSION} "* || "${reported}" == *" ${VERSION}" ]] \
  || die "downloaded binary reports '${reported}', expected ${VERSION}"

# --- render files -------------------------------------------------------------
render_env() {
  # %q keeps arbitrary token/path values safe when the wrapper sources this
  # bash-only file.
  printf 'SESSION_STORE_URL=%q\n' "${STORE_URL}"
  printf 'SESSIONS_WRITE_TOKEN=%q\n' "$1"
  if [[ -n "${ORIGIN_ENV}" ]]; then
    printf 'SESSION_STORE_ORIGIN_ENV=%q\n' "${ORIGIN_ENV}"
  fi
  printf 'SESSION_STORE_ORIGIN_HOST=%q\n' "${ORIGIN_HOST}"
  if [[ -n "${ORIGIN_DEPLOYMENT}" ]]; then
    printf 'SESSION_STORE_ORIGIN_DEPLOYMENT=%q\n' "${ORIGIN_DEPLOYMENT}"
  fi
  printf 'SESSION_STORE_TAGS=%q\n' "${STORE_TAGS}"
  printf 'EXPORTER_BIN=%q\n' "${EXPORTER_BIN}"
  printf 'EXPORTER_STATE_FILE=%q\n' "${STATE_FILE}"
  printf 'EXPORTER_HEALTH_FILE=%q\n' "${HEALTH_FILE}"
  printf 'EXPORTER_INTERVAL=%q\n' "${INTERVAL}"
  printf 'EXPORTER_HEALTH_MAX_AGE=%q\n' "${HEALTH_MAX_AGE}"
  printf 'RUST_LOG=%q\n' "${RUST_LOG_VALUE}"
  if [[ -n "${EXTRA_LINES}" ]]; then
    printf '%s\n' "${EXTRA_LINES}"
  fi
}

# Both launchd and systemd invoke this wrapper, so no secret or binary path
# appears in a unit. With no arguments it runs the service mode (one sweep on
# macOS, --loop on Linux); with arguments it passes them through, so
# `<wrapper> --health` probes the installed exporter with its real config.
render_wrapper() {
  local service_args
  if [[ "${OS}" == "Darwin" ]]; then
    service_args=''
  else
    # shellcheck disable=SC2016
    service_args='--loop "${EXPORTER_INTERVAL}"'
  fi
  cat <<EOF
#!/usr/bin/env bash
set -euo pipefail
# The env file holds the write token; never trace it, even under bash -x.
set +x
set -a
# shellcheck source=/dev/null
source $(printf '%q' "${ENV_FILE}")
set +a
if [[ \$# -eq 0 ]]; then
  set -- ${service_args}
fi
exec "\${EXPORTER_BIN}" "\$@"
EOF
}

# Paths are user-controlled (HOME, EXPORTER_CONFIG_DIR), so escape them for XML.
# sed rather than ${v//&/...}: bash 5.2+ expands & in a substitution's
# replacement to the matched text, which bash 3.2 does not.
xml_escape() {
  printf '%s' "$1" | sed -e 's/&/\&amp;/g' -e 's/</\&lt;/g' -e 's/>/\&gt;/g'
}

render_plist() {
  cat <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>$(xml_escape "${LABEL}")</string>
  <key>ProgramArguments</key>
  <array><string>$(xml_escape "${RUN_WRAPPER}")</string></array>
  <key>RunAtLoad</key><true/>
  <!-- One sweep per StartInterval; the process exits in between (lesson 5).
       launchd never starts a second instance while a sweep is still running. -->
  <key>StartInterval</key><integer>${INTERVAL}</integer>
  <key>KeepAlive</key><false/>
  <key>StandardOutPath</key><string>$(xml_escape "${LOG_DIR}/exporter.out.log")</string>
  <key>StandardErrorPath</key><string>$(xml_escape "${LOG_DIR}/exporter.err.log")</string>
</dict>
</plist>
EOF
}

render_unit() {
  cat <<EOF
[Unit]
Description=apss-session-exporter (all sources)
After=network-online.target

[Service]
Type=simple
# The wrapper sources the 0600 env file; no secret or runtime setting lives in
# this unit, and installer re-runs update the wrapper before restarting us.
ExecStart="${RUN_WRAPPER}"
Restart=always
RestartSec=15
StandardOutput=append:${LOG_DIR}/exporter.out.log
StandardError=append:${LOG_DIR}/exporter.err.log

[Install]
WantedBy=default.target
EOF
}

if [[ "${MODE}" == "dry-run" ]]; then
  say ""
  say "dry run: nothing below was written"
  say "binaries -> ${INSTALL_DIR}/{${BINARIES[*]// /,}}"
  if [[ -f "${ENV_FILE}" ]]; then say "env file (upgrade) -> ${ENV_FILE}"; else say "env file (new) -> ${ENV_FILE}"; fi
  if [[ -n "${WRITE_TOKEN}" ]]; then render_env "<redacted>"; else render_env ""; fi | sed 's/^/    /'
  say "state file (kept, never modified here): ${STATE_FILE}"
  say "wrapper -> ${RUN_WRAPPER}"
  render_wrapper | sed 's/^/    /'
  if [[ "${OS}" == "Darwin" ]]; then
    say "launchd agent -> ${PLIST}"
    render_plist | sed 's/^/    /'
  else
    say "systemd --user unit -> ${UNIT}"
    render_unit | sed 's/^/    /'
  fi
  if [[ -n "${CONFLICTS}" ]]; then
    say "an install would refuse until the units listed above are handled"
  fi
  exit 0
fi

# --- install ------------------------------------------------------------------
mkdir -p "${CONFIG_DIR}" "${LOG_DIR}" "${INSTALL_DIR}" \
  "$(dirname "${STATE_FILE}")" "$(dirname "${HEALTH_FILE}")"
chmod 700 "${CONFIG_DIR}"

# Lesson 6: stage beside the target, then rename over it. A rename gives the
# path a new inode atomically, so a running sweep keeps its old binary and the
# next exec gets a fresh, unvalidated file instead of a modified signed one.
for bin in "${BINARIES[@]}"; do
  staged="${INSTALL_DIR}/.${bin}.new.$$"
  cp "${WORK}/${bin}-${PLATFORM}" "${staged}"
  chmod 0755 "${staged}"
  mv -f "${staged}" "${INSTALL_DIR}/${bin}"
done
say "installed ${BINARIES[*]} into ${INSTALL_DIR}"
"${EXPORTER_BIN}" --version

(
  umask 077
  render_env "${WRITE_TOKEN}" > "${ENV_FILE}.new.$$"
)
chmod 600 "${ENV_FILE}.new.$$"
mv -f "${ENV_FILE}.new.$$" "${ENV_FILE}"
say "wrote ${ENV_FILE} (0600)"

render_wrapper > "${RUN_WRAPPER}.new.$$"
chmod 700 "${RUN_WRAPPER}.new.$$"
mv -f "${RUN_WRAPPER}.new.$$" "${RUN_WRAPPER}"

if [[ "${EXPORTER_SKIP_SERVICE:-0}" == "1" ]]; then
  say "EXPORTER_SKIP_SERVICE=1: service not installed; run ${RUN_WRAPPER} to sweep"
  exit 0
fi

# Stop a job and prove it stopped. A failed stop followed by a successful start
# is exactly the duplicate this script exists to prevent, so never ignore one.
stop_launchd() {
  local name="$1"
  launchctl bootout "gui/$(id -u)/${name}" 2>/dev/null || true
  for _ in $(seq 1 25); do
    launchctl print "gui/$(id -u)/${name}" >/dev/null 2>&1 || return 0
    sleep 0.2
  done
  die "could not stop launchd job ${name}; not starting a second exporter"
}

stop_user_unit() {
  local name="$1" state
  systemctl --user disable --now "${name}" 2>/dev/null || true
  # is-active exits non-zero for errors and transitional states too, so read
  # the state and accept only the two that mean nothing is running.
  state="$(systemctl --user show -p ActiveState --value "${name}" 2>/dev/null || true)"
  case "${state}" in
    inactive|failed|"") ;;
    *) die "could not stop ${name} (ActiveState=${state}); not starting a second exporter" ;;
  esac
}

remove_conflicts() {
  [[ -n "${CONFLICTS}" ]] || return 0
  local backup="${CONFIG_DIR}/replaced-units"
  mkdir -p "${backup}"
  while IFS=$'\t' read -r kind name path; do
    case "${kind}" in
      launchd) stop_launchd "${name}" ;;
      user) stop_user_unit "${name}" ;;
    esac
    mv -f "${path}" "${backup}/"
    say "stopped ${name}; its unit file is kept in ${backup}"
  done <<<"${CONFLICTS}"
}

install_launchd() {
  mkdir -p "$(dirname "${PLIST}")"
  # Everything else is stopped BEFORE our plist is written: a plist in
  # LaunchAgents loads at next login even if this run dies half way.
  for lbl in "${LEGACY_LAUNCHD_LABELS[@]}"; do
    [[ "${lbl}" == "${LABEL}" ]] && continue
    stop_launchd "${lbl}"
    rm -f "${HOME}/Library/LaunchAgents/${lbl}.plist"
  done
  rm -f "${CONFIG_DIR}/run-exporter.sh"
  remove_conflicts
  # bootout is asynchronous; re-bootstrapping a still-loaded label fails with
  # "Bootstrap failed: 5: Input/output error", so stop_launchd waits for it.
  stop_launchd "${LABEL}"
  render_plist > "${PLIST}"
  # Enable first: bootstrap refuses a label that was persistently disabled.
  launchctl enable "gui/$(id -u)/${LABEL}" 2>/dev/null || true
  launchctl bootstrap "gui/$(id -u)" "${PLIST}"
  say "launchd agent installed and started: ${LABEL}"
}

install_systemd() {
  mkdir -p "${SYSTEMD_DIR}"
  for svc in "${LEGACY_SYSTEMD_UNITS[@]}"; do
    [[ "${svc}" == "${SERVICE}" ]] && continue
    stop_user_unit "${svc}"
    rm -f "${SYSTEMD_DIR}/${svc}"
  done
  remove_conflicts
  render_unit > "${UNIT}"
  systemctl --user daemon-reload
  systemctl --user enable "${SERVICE}"
  # A daemon-reload alone does not apply a changed ExecStart to an active unit.
  systemctl --user restart "${SERVICE}"
  say "systemd --user service installed and started: ${SERVICE}"
  if command -v loginctl >/dev/null 2>&1 \
    && [[ "$(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null || true)" == "no" ]]; then
    warn "lingering is off: the service stops when you log out (enable with: loginctl enable-linger $(id -un))"
  fi
}

case "${OS}" in
  Darwin) install_launchd ;;
  Linux) install_systemd ;;
esac
say "logs: ${LOG_DIR}/exporter.{out,err}.log"
say "health: ${RUN_WRAPPER} --health"
}

main "$@"
