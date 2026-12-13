#!/usr/bin/env bash
# Black-box tests for scripts/install.sh. Each case runs the installer in a
# throwaway HOME against a fake release served from file://, with
# EXPORTER_SKIP_SERVICE=1 so no launchd or systemd state is touched.
#
#   bash scripts/install_test.sh
# The checks are eval'd strings, so single quotes and late-bound variables are intended.
# shellcheck disable=SC2016,SC2034
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
INSTALLER="${ROOT}/scripts/install.sh"
CARGO_VERSION="$(grep -m1 '^version' "${ROOT}/Cargo.toml" | cut -d'"' -f2)"
VERSION="9.8.7"
T="$(mktemp -d)"
trap 'rm -rf "${T}"' EXIT

pass=0
fail=0
ok() { pass=$((pass + 1)); printf 'ok   %s\n' "$1"; }
bad() { fail=$((fail + 1)); printf 'FAIL %s\n' "$1"; }
check() { if eval "$2"; then ok "$1"; else bad "$1"; fi; }

case "$(uname -s)/$(uname -m)" in
  Darwin/arm64) PLATFORM=darwin-arm64 ;;
  Darwin/x86_64) PLATFORM=darwin-amd64 ;;
  Linux/x86_64|Linux/amd64) PLATFORM=linux-amd64 ;;
  Linux/aarch64|Linux/arm64) PLATFORM=linux-arm64 ;;
  *) echo "skip: unsupported platform"; exit 0 ;;
esac

sha() { if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -d' ' -f1; else shasum -a 256 "$1" | cut -d' ' -f1; fi; }

# make_release DIR REPORTED_VERSION
make_release() {
  local dir="$1" reported="$2" bin
  mkdir -p "${dir}"
  for bin in apss-session-exporter apss-session-reconstitute; do
    printf '#!/bin/sh\necho "%s %s (APS-V1-0004 SCS 1.0)"\n' "${bin}" "${reported}" > "${dir}/${bin}-${PLATFORM}"
    chmod +x "${dir}/${bin}-${PLATFORM}"
  done
  (cd "${dir}" && for f in *-"${PLATFORM}"; do printf '%s  %s\n' "$(sha "${f}")" "${f}"; done > SHA256SUMS)
}

# run HOME [VAR=value ...] -- [installer args]; output in $OUT, status in $RC
run() {
  local home="$1"; shift
  local envs=()
  while [[ $# -gt 0 && "$1" != "--" ]]; do envs+=("$1"); shift; done
  [[ "${1-}" == "--" ]] && shift
  mkdir -p "${home}"
  set +e
  # The fake release is unsigned, so every case opts in to checksums only;
  # the case that proves the default refuses an unsigned release overrides it.
  OUT="$(env -i PATH="${PATH}" HOME="${home}" EXPORTER_SKIP_SERVICE=1 \
    EXPORTER_ALLOW_UNSIGNED=1 \
    EXPORTER_SERVICE_LABEL=test.apss-installer.$$ \
    EXPORTER_VERSION="${VERSION}" EXPORTER_RELEASE_BASE_URL="file://${T}/release" \
    ${envs[@]+"${envs[@]}"} bash "${INSTALLER}" "$@" 2>&1)"
  RC=$?
  set -e
}

perm() { if stat -c %a "$1" >/dev/null 2>&1; then stat -c %a "$1"; else stat -f %Lp "$1"; fi; }
inode() { if stat -c %i "$1" >/dev/null 2>&1; then stat -c %i "$1"; else stat -f %i "$1"; fi; }

make_release "${T}/release" "${VERSION}"

# --- the pinned default tracks the crate version -----------------------------
check "DEFAULT_VERSION equals Cargo.toml version (${CARGO_VERSION})" \
  "grep -qx 'DEFAULT_VERSION=\"${CARGO_VERSION}\"' '${INSTALLER}'"

# --- argument handling ------------------------------------------------------
run "${T}/h0" -- --bogus
check "unknown argument is rejected" '[[ ${RC} -ne 0 && "${OUT}" == *"unknown argument"* ]]'
run "${T}/h0" -- --help
check "--help answers" '[[ ${RC} -eq 0 && "${OUT}" == *"--uninstall"* ]]'

# --- fresh install ----------------------------------------------------------
H="${T}/fresh"
run "${H}" --
check "first install without SESSION_STORE_URL fails" '[[ ${RC} -ne 0 && "${OUT}" == *"SESSION_STORE_URL"* ]]'

run "${H}" SESSION_STORE_URL=http://store.test:18090 SESSIONS_WRITE_TOKEN=s3cr3t-token -- --dry-run
check "dry run succeeds" '[[ ${RC} -eq 0 ]]'
check "dry run writes nothing" '[[ -z "$(find "${H}" -mindepth 1 -print -quit)" ]]'
check "dry run never prints the token" '[[ "${OUT}" != *s3cr3t-token* ]]'

run "${H}" SESSION_STORE_URL=http://store.test:18090 SESSIONS_WRITE_TOKEN=s3cr3t-token SESSION_STORE_ORIGIN_HOST=box --
ENV_FILE="${H}/.config/seshmagic-session-store/exporter.env"
check "fresh install succeeds" '[[ ${RC} -eq 0 ]]'
check "install never prints the token" '[[ "${OUT}" != *s3cr3t-token* ]]'
check "env file is 0600" '[[ "$(perm "${ENV_FILE}")" == 600 ]]'
check "config dir is 0700" '[[ "$(perm "${H}/.config/seshmagic-session-store")" == 700 ]]'
check "log dir exists before any service starts" '[[ -d "${H}/.cache/seshmagic-session-store/logs" ]]'
check "binaries installed" '[[ -x "${H}/.local/bin/apss-session-exporter" && -x "${H}/.local/bin/apss-session-reconstitute" ]]'
check "default state path matches the binary default" \
  'grep -q "^EXPORTER_STATE_FILE=${H}/.cache/seshmagic-session-store/exporter-state-box.json$" "${ENV_FILE}"'
check "EXPORTER_BIN points at the installed binary" \
  'grep -q "^EXPORTER_BIN=${H}/.local/bin/apss-session-exporter$" "${ENV_FILE}"'
WRAPPER="${H}/.config/seshmagic-session-store/SeshMagicSessionExporter.sh"
check "wrapper passes arguments through" '[[ "$("${WRAPPER}" --version)" == "apss-session-exporter ${VERSION} "* ]]'
check "an unset origin env is left for the binary to detect" '! grep -q "^SESSION_STORE_ORIGIN_ENV=" "${ENV_FILE}"'

# --- an origin env the binary would reject ----------------------------------
H="${T}/laptop"
mkdir -p "${H}/.config/seshmagic-session-store"
printf 'SESSION_STORE_URL=%q\nSESSION_STORE_ORIGIN_ENV=laptop\n' "http://old.test:18090" \
  > "${H}/.config/seshmagic-session-store/exporter.env"
run "${H}" --
check "a legacy 'laptop' origin env is refused, not installed to fail every sweep" \
  '[[ ${RC} -ne 0 && "${OUT}" == *"SESSION_STORE_ORIGIN_ENV=laptop"* && ! -e "${H}/.local/bin/apss-session-exporter" ]]'
run "${H}" SESSION_STORE_ORIGIN_ENV=local --
check "an explicit valid origin env upgrades it" \
  '[[ ${RC} -eq 0 ]] && grep -q "^SESSION_STORE_ORIGIN_ENV=local$" "${H}/.config/seshmagic-session-store/exporter.env"'

# --- in-place upgrade -------------------------------------------------------
H="${T}/upgrade"
CFG="${H}/.config/seshmagic-session-store"
STATE="${H}/custom/state.json"
mkdir -p "${CFG}" "${H}/custom" "${H}/.local/bin"
{
  printf 'SESSION_STORE_URL=%q\n' "http://old.test:18090"
  printf 'SESSIONS_WRITE_TOKEN=%q\n' "tok with space"
  printf 'SESSION_STORE_ORIGIN_ENV=%q\n' "vps"
  printf 'SESSION_STORE_ORIGIN_HOST=%q\n' "old-host"
  printf 'SESSION_STORE_ORIGIN_DEPLOYMENT=%q\n' "app__prod"
  printf 'SESSION_STORE_TAGS=%q\n' ""
  printf 'EXPORTER_BIN=%q\n' "/repo/target/release/SeshMagicSessionExporter"
  printf 'EXPORTER_STATE_FILE=%q\n' "${STATE}"
  printf 'EXPORTER_HEALTH_FILE=%q\n' "${STATE}.last-success"
  printf 'EXPORTER_INTERVAL=%q\n' "120"
  printf 'EXPORTER_HEALTH_MAX_AGE=%q\n' "360"
  printf 'RUST_LOG=%q\n' "debug"
  printf 'CODEX_SESSIONS_ROOT=%q\n' "/data/codex sessions"
} > "${CFG}/exporter.env"
echo '{"config_digest":"d","seen":{"a":"b"}}' > "${STATE}"
STATE_BEFORE="$(sha "${STATE}")"
echo old > "${H}/.local/bin/apss-session-exporter"
INODE_BEFORE="$(inode "${H}/.local/bin/apss-session-exporter")"

run "${H}" SESSION_STORE_TAGS=team:a --
ENV_FILE="${CFG}/exporter.env"
check "upgrade with no inputs succeeds" '[[ ${RC} -eq 0 ]]'
check "upgrade keeps the store URL" 'grep -q "^SESSION_STORE_URL=http://old.test:18090$" "${ENV_FILE}"'
check "upgrade keeps the token verbatim" '( set -a; source "${ENV_FILE}"; [[ "${SESSIONS_WRITE_TOKEN}" == "tok with space" ]] )'
check "upgrade keeps origin env, host and deployment" \
  'grep -q "^SESSION_STORE_ORIGIN_ENV=vps$" "${ENV_FILE}" && grep -q "^SESSION_STORE_ORIGIN_HOST=old-host$" "${ENV_FILE}" && grep -q "^SESSION_STORE_ORIGIN_DEPLOYMENT=app__prod$" "${ENV_FILE}"'
check "upgrade keeps interval, max age and log level" \
  'grep -q "^EXPORTER_INTERVAL=120$" "${ENV_FILE}" && grep -q "^EXPORTER_HEALTH_MAX_AGE=360$" "${ENV_FILE}" && grep -q "^RUST_LOG=debug$" "${ENV_FILE}"'
check "upgrade keeps the state file path" 'grep -q "^EXPORTER_STATE_FILE=${STATE}$" "${ENV_FILE}"'
check "upgrade leaves the state file untouched" '[[ "$(sha "${STATE}")" == "${STATE_BEFORE}" ]]'
check "explicit value overrides the env file" 'grep -q "^SESSION_STORE_TAGS=team:a$" "${ENV_FILE}"'
check "upgrade repoints EXPORTER_BIN at the installed binary" \
  'grep -q "^EXPORTER_BIN=${H}/.local/bin/apss-session-exporter$" "${ENV_FILE}"'
check "upgrade carries over settings it does not manage" \
  '( set -a; source "${ENV_FILE}"; [[ "${CODEX_SESSIONS_ROOT}" == "/data/codex sessions" ]] ) && [[ $(grep -c "^CODEX_SESSIONS_ROOT=" "${ENV_FILE}") -eq 1 ]]'
check "binary replaced with a new inode" '[[ "$(inode "${H}/.local/bin/apss-session-exporter")" != "${INODE_BEFORE}" ]]'
run "${H}" --
check "a second upgrade does not duplicate carried-over settings" \
  '[[ ${RC} -eq 0 && $(grep -c "^CODEX_SESSIONS_ROOT=" "${ENV_FILE}") -eq 1 && $(grep -c "^EXPORTER_BIN=" "${ENV_FILE}") -eq 1 ]]'

# --- duplicate prevention ---------------------------------------------------
H="${T}/conflict"
if [[ "$(uname -s)" == "Darwin" ]]; then
  UNIT_DIR="${H}/Library/LaunchAgents"; UNIT_FILE="${UNIT_DIR}/com.other.exporter.plist"
else
  UNIT_DIR="${H}/.config/systemd/user"; UNIT_FILE="${UNIT_DIR}/session-exporter.service"
fi
mkdir -p "${UNIT_DIR}"
echo "ExecStart=/opt/bin/SeshMagicSessionExporter --loop" > "${UNIT_FILE}"
run "${H}" SESSION_STORE_URL=http://store.test:18090 --
check "another exporter unit blocks the install" '[[ ${RC} -ne 0 && "${OUT}" == *EXPORTER_REPLACE_UNITS* ]]'
check "a refused install writes no env file" '[[ ! -e "${H}/.config/seshmagic-session-store/exporter.env" ]]'

# --- verification failures --------------------------------------------------
make_release "${T}/badsum" "${VERSION}"
echo tampered >> "${T}/badsum/apss-session-exporter-${PLATFORM}"
run "${T}/badsum-home" SESSION_STORE_URL=http://store.test:18090 EXPORTER_RELEASE_BASE_URL="file://${T}/badsum" --
check "checksum mismatch is refused" '[[ ${RC} -ne 0 && "${OUT}" == *"checksum mismatch"* ]]'
check "checksum mismatch installs nothing" '[[ ! -e "${T}/badsum-home/.local/bin/apss-session-exporter" ]]'

make_release "${T}/drift" "0.0.1"
run "${T}/drift-home" SESSION_STORE_URL=http://store.test:18090 EXPORTER_RELEASE_BASE_URL="file://${T}/drift" --
check "a binary reporting another version is refused" '[[ ${RC} -ne 0 && "${OUT}" == *"expected ${VERSION}"* ]]'

run "${T}/unsigned-home" SESSION_STORE_URL=http://store.test:18090 EXPORTER_ALLOW_UNSIGNED=0 --
check "an unsigned release is refused by default" \
  '[[ ${RC} -ne 0 && "${OUT}" == *"EXPORTER_ALLOW_UNSIGNED=1"* && ! -e "${T}/unsigned-home/.local/bin/apss-session-exporter" ]]'

# --- uninstall ----------------------------------------------------------------
H="${T}/fresh"
run "${H}" -- --uninstall
check "uninstall removes the wrapper and keeps the env file" \
  '[[ ${RC} -eq 0 && ! -e "${H}/.config/seshmagic-session-store/SeshMagicSessionExporter.sh" && -f "${H}/.config/seshmagic-session-store/exporter.env" ]]'
run "${H}" PURGE=1 -- --uninstall
check "PURGE=1 removes the env file" '[[ ${RC} -eq 0 && ! -e "${H}/.config/seshmagic-session-store/exporter.env" ]]'

printf '\n%d passed, %d failed\n' "${pass}" "${fail}"
[[ ${fail} -eq 0 ]]
