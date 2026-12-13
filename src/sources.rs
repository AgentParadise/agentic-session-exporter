//! Transcript discovery + envelope building for each source.
//!
//! One function per source that yields `(fingerprint, SessionEnvelope)` for
//! every transcript found. The fingerprint (path + mtime + size) lets the
//! caller skip unchanged files; the store's content_hash dedup is the real
//! idempotency guarantee, this is just a network-saving fast path.
//!
//! All sources reuse the envelope crate's provider readers, so `raw` is kept
//! verbatim (never flattened). Metadata is enriched here: `origin` is stamped,
//! and `repo` / `git_remote` are derived from the transcript cwd via `gitmeta`.

use std::path::{Path, PathBuf};

use crate::parsers::{read_antigravity, read_claude, read_codex, ParseError};
use session_capture::{Origin, SessionEnvelope};

use crate::cursor::CursorDb;
use crate::gitmeta;

/// A discovered transcript plus a change fingerprint.
pub struct Discovered {
    /// Absolute transcript path (the fingerprint key).
    pub path: PathBuf,
    /// `<mtime_secs>:<size>` used to detect changes cheaply.
    pub fingerprint: String,
    pub envelope: SessionEnvelope,
}

/// Errors that abort a whole source scan (not a single-file skip).
#[derive(Debug, thiserror::Error)]
pub enum SourceError {
    #[error("io error at {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("cursor db read failed: {0}")]
    Cursor(#[from] crate::cursor::CursorError),
}

/// Cheap change-detection token for an opened file: `<mtime_secs>:<size>`.
fn fingerprint_of(meta: &std::fs::Metadata) -> String {
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format!("{mtime}:{}", meta.len())
}

/// What reading one transcript produced.
enum Transcript {
    Bytes(String, Vec<u8>),
    /// Larger than the caller's bound. Nothing beyond the bound was allocated.
    Oversize,
}

/// Read a discovered transcript's fingerprint and bytes together, never
/// allocating more than `limit + 1` bytes. The size is checked on the open
/// handle before any read, and the read itself is capped, so a file that
/// grows between the two checks is still reported oversize rather than read.
/// Returns `None` (the caller skips the file) when it vanished or became
/// unreadable between the directory walk and this read.
fn read_transcript(path: &Path, limit: u64) -> Option<Transcript> {
    use std::io::Read;
    let file = std::fs::File::open(path).ok()?;
    let meta = file.metadata().ok()?;
    let mut bytes = Vec::new();
    if meta.len() <= limit {
        bytes.reserve_exact(usize::try_from(meta.len()).ok()?.saturating_add(1));
        file.take(limit.saturating_add(1))
            .read_to_end(&mut bytes)
            .ok()?;
    }
    if meta.len() > limit || bytes.len() as u64 > limit {
        return Some(Transcript::Oversize);
    }
    Some(Transcript::Bytes(fingerprint_of(&meta), bytes))
}

/// One visited source item.
pub enum Found {
    Transcript(Box<Discovered>),
    /// A transcript whose source bytes exceed the bound. Never read into memory.
    Oversize(PathBuf),
    /// Transcripts left out because a source held more candidates than the
    /// count bound. Reported so a truncated sweep is never mistaken for a
    /// complete one.
    Overflow(u64),
}

/// A visit stopped by the source scan or by the visitor itself.
#[derive(Debug)]
pub enum VisitError<E> {
    Source(SourceError),
    Visitor(E),
}

impl<E> From<SourceError> for VisitError<E> {
    fn from(error: SourceError) -> Self {
        Self::Source(error)
    }
}

/// Collect every discovered transcript: the unbounded, in-memory form used by
/// the upload sweep. Streaming callers use the `visit_*` functions instead.
fn collect(
    scan: impl FnOnce(
        &mut dyn FnMut(Found) -> Result<(), std::convert::Infallible>,
    ) -> Result<(), VisitError<std::convert::Infallible>>,
) -> Result<Vec<Discovered>, SourceError> {
    let mut out = Vec::new();
    scan(&mut |found| {
        if let Found::Transcript(discovered) = found {
            out.push(*discovered);
        }
        Ok(())
    })
    .map_err(|error| match error {
        VisitError::Source(error) => error,
        VisitError::Visitor(never) => match never {},
    })?;
    // The walk streams in directory order; callers of the collected form
    // have always received path order.
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(out)
}

type Parse<'a> = &'a dyn Fn(&Path, &[u8]) -> Result<SessionEnvelope, ParseError>;

/// Read, parse, and hand over one file, so peak memory is one transcript
/// rather than the whole corpus.
fn visit_file<E>(
    path: PathBuf,
    limit: u64,
    parse: Parse<'_>,
    warn: fn(&Path, &ParseError),
    visit: &mut dyn FnMut(Found) -> Result<(), E>,
) -> Result<(), VisitError<E>> {
    let found = match read_transcript(&path, limit) {
        None => return Ok(()),
        Some(Transcript::Oversize) => Found::Oversize(path),
        Some(Transcript::Bytes(fingerprint, bytes)) => match parse(&path, &bytes) {
            Ok(env) => Found::Transcript(Box::new(Discovered {
                path,
                fingerprint,
                envelope: enrich(env),
            })),
            Err(ParseError::Empty) => return Ok(()),
            Err(e) => {
                warn(&path, &e);
                return Ok(());
            }
        },
    };
    visit(found).map_err(VisitError::Visitor)
}

/// Enrich an envelope's metadata with repo/git_remote derived from its cwd.
fn enrich(mut env: SessionEnvelope) -> SessionEnvelope {
    if let Some(metadata) = env.metadata.as_mut() {
        if let Some(cwd) = metadata.cwd.clone() {
            let info = gitmeta::resolve(Path::new(&cwd));
            if metadata.repo.is_none() {
                metadata.repo = info.repo;
            }
            if metadata.git_remote.is_none() {
                metadata.git_remote = info.git_remote;
            }
        }
    }
    env
}

/// Recursively hand each file under `root` matching `keep` to `on_file` as
/// the directory is read. Nothing is buffered, so memory does not grow with the
/// number of files: only one open directory per level of nesting is held. The
/// missing-root early return, the `read_dir` failure (a file where a directory
/// is expected), the entry iteration, the recursion, and the keep logic are all
/// measured and tested. Only the per-entry extraction (whose only failure is an
/// un-forceable mid-walk filesystem race that skips the entry) lives in the
/// coverage-excluded `child_of` helper.
fn walk<E>(
    root: &Path,
    keep: &dyn Fn(&Path) -> bool,
    on_file: &mut dyn FnMut(PathBuf) -> Result<(), VisitError<E>>,
) -> Result<(), VisitError<E>> {
    if !root.exists() {
        return Ok(());
    }
    let entries = std::fs::read_dir(root).map_err(|e| SourceError::Io {
        path: root.display().to_string(),
        source: e,
    })?;
    for (path, file_type) in entries.filter_map(child_of) {
        if file_type.is_dir() {
            walk(&path, keep, on_file)?;
        } else if file_type.is_file() && keep(&path) {
            on_file(path)?;
        }
    }
    Ok(())
}

/// Extract one directory entry's path and file type, or `None` to skip it.
///
/// Coverage-excluded: an individual `DirEntry` read or `file_type` call fails
/// only on a filesystem race (the entry vanishing between `read_dir` and this
/// point), which cannot be forced in-process; such an entry is skipped, matching
/// `read_transcript`'s tolerance of mid-sweep races. Isolating the two
/// un-forceable `?`/skip edges here (rather than in `walk`) keeps the loop, the
/// recursion, and the forceable `read_dir` failure fully measured in `walk`.
#[cfg_attr(coverage_nightly, coverage(off))]
fn child_of(entry: std::io::Result<std::fs::DirEntry>) -> Option<(PathBuf, std::fs::FileType)> {
    let entry = entry.ok()?;
    let path = entry.path();
    let file_type = entry.file_type().ok()?;
    Some((path, file_type))
}

/// Emit the "skipped a malformed transcript" warning for a Claude file.
/// Extracted and coverage-excluded because a `warn!`'s field-value sub-region
/// (`path.display()`) is counted nondeterministically by llvm-cov instrumentation
/// (tracing evaluates field closures lazily), which would flake the coverage
/// gate. The `Err(e)` skip branch that calls this is covered; only the
/// diagnostic log line is excluded. No logic lives here.
#[cfg_attr(coverage_nightly, coverage(off))]
fn warn_skip_claude(path: &Path, error: &ParseError) {
    tracing::warn!(path = %path.display(), %error, "skip claude transcript");
}

/// Codex counterpart of `warn_skip_claude`; coverage-excluded for the same reason.
#[cfg_attr(coverage_nightly, coverage(off))]
fn warn_skip_codex(path: &Path, error: &ParseError) {
    tracing::warn!(path = %path.display(), %error, "skip codex transcript");
}

/// Antigravity counterpart of `warn_skip_claude`; coverage-excluded for the same reason.
#[cfg_attr(coverage_nightly, coverage(off))]
fn warn_skip_antigravity(path: &Path, error: &ParseError) {
    tracing::warn!(path = %path.display(), %error, "skip antigravity transcript");
}

/// Discover Claude Code transcripts under `root` (`~/.claude/projects`).
/// Each `<sessionUuid>.jsonl` (including nested subagent transcripts) becomes an
/// envelope. The file stem is the native session id.
pub fn discover_claude(root: &Path, origin: &Origin) -> Result<Vec<Discovered>, SourceError> {
    collect(|visit| visit_claude(root, origin, u64::MAX, visit))
}

/// Streaming form of [`discover_claude`]: files larger than `limit` bytes are
/// reported as [`Found::Oversize`] without being read.
pub fn visit_claude<E>(
    root: &Path,
    origin: &Origin,
    limit: u64,
    visit: &mut dyn FnMut(Found) -> Result<(), E>,
) -> Result<(), VisitError<E>> {
    let parse = |path: &Path, bytes: &[u8]| {
        let native_id = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        read_claude(bytes, native_id, origin.clone())
    };
    walk(root, &is_claude_transcript, &mut |path| {
        visit_file(path, limit, &parse, warn_skip_claude, visit)
    })
}

/// A Claude Code transcript: any `.jsonl` file under the projects root.
fn is_claude_transcript(path: &Path) -> bool {
    path.extension().and_then(|s| s.to_str()) == Some("jsonl")
}

/// A Codex rollout transcript: `rollout-*.jsonl`.
fn is_codex_rollout(path: &Path) -> bool {
    is_claude_transcript(path)
        && path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("rollout-"))
}

/// The session id a Codex rollout falls back to when its payload has none.
fn codex_fallback_id(stem: &str) -> &str {
    stem.strip_prefix("rollout-").unwrap_or(stem)
}

/// Discover Codex rollout transcripts under `root` (`~/.codex/sessions`).
/// Only `rollout-*.jsonl` files (possibly nested under YYYY/MM/DD) are read.
pub fn discover_codex(root: &Path, origin: &Origin) -> Result<Vec<Discovered>, SourceError> {
    collect(|visit| visit_codex(root, origin, u64::MAX, visit))
}

/// Streaming form of [`discover_codex`], bounded like [`visit_claude`].
pub fn visit_codex<E>(
    root: &Path,
    origin: &Origin,
    limit: u64,
    visit: &mut dyn FnMut(Found) -> Result<(), E>,
) -> Result<(), VisitError<E>> {
    let parse = |path: &Path, bytes: &[u8]| {
        let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        read_codex(bytes, codex_fallback_id(stem), origin.clone())
    };
    walk(root, &is_codex_rollout, &mut |path| {
        visit_file(path, limit, &parse, warn_skip_codex, visit)
    })
}

/// The synthetic per-thread path a Cursor thread is keyed by.
pub fn cursor_path(db: &Path, composer_id: &str) -> PathBuf {
    PathBuf::from(format!("{}#composer:{composer_id}", db.display()))
}

/// Discover Cursor chat threads from the state DB.
///
/// Opens `state.vscdb` read-only/immutable, reconstructs each `composerData:*`
/// thread (handling both inline and separate-bubble-row layouts), and yields one
/// envelope per non-empty thread with `raw` preserved losslessly. See
/// `crate::cursor` for the full storage-shape notes. `limit` caps the number of
/// (newest) threads, for a bounded ingest.
///
/// Each thread maps to a synthetic `Discovered.path` of
/// `<db_path>#composer:<composerId>` so the fingerprint state file dedups per
/// thread (not per DB file). The fingerprint is the thread's
/// `lastUpdatedAt:message_count`, so an edited thread re-uploads while unchanged
/// threads are skipped.
pub fn discover_cursor(
    db: &Path,
    origin: &Origin,
    limit: Option<usize>,
) -> Result<Vec<Discovered>, SourceError> {
    let threads = crate::cursor::read_threads(db, origin, limit)?;
    let mut out = Vec::with_capacity(threads.len());
    for t in threads {
        out.push(Discovered {
            path: cursor_path(db, &t.envelope.session_id),
            fingerprint: t.fingerprint,
            envelope: t.envelope,
        });
    }
    Ok(out)
}

// --- scan, then load -------------------------------------------------------
//
// The capture run splits discovery in two so it never materialises a transcript
// it is about to skip:
//
//   - SCAN (`scan_claude` / `scan_codex` / `scan_cursor`) yields a lightweight
//     `Candidate { path, fingerprint, kind }` per transcript. Claude / Codex
//     scans read file metadata only (no file reads); the Cursor scan computes
//     each thread's fingerprint inside SQLite (see `crate::cursor`).
//   - LOAD (`load`) reads, parses and enriches ONE candidate into an envelope.
//     The run only loads candidates whose fingerprint is not current in the
//     state file, one at a time, so peak memory is one upload batch rather than
//     the whole corpus.
//
// The fingerprints are the same strings the `discover_*` readers produce, so a
// state file written by an earlier build stays valid.

/// Which source a candidate came from, plus what `load` needs to fetch it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceKind {
    Claude,
    Codex,
    /// An Antigravity `transcript_full.jsonl`. The session id and the
    /// root-relative path are fixed by where the scan found the file.
    Antigravity {
        session_id: String,
        source_path: String,
    },
    /// A Cursor thread, loaded by its composer row key from the run's open
    /// `CursorDb`.
    Cursor {
        key: String,
    },
}

/// A transcript found by a cheap scan: enough to decide whether to load it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    /// State key: the absolute transcript path, or for Cursor the synthetic
    /// `<db_path>#composer:<composerId>` (see [`cursor_path`]).
    pub path: PathBuf,
    /// Claude / Codex: `<mtime_secs>:<size>`. Cursor: `<updated|created>:<count>`.
    pub fingerprint: String,
    pub kind: SourceKind,
}

/// A loaded candidate: its envelope plus the fingerprint to record in state.
/// For Claude / Codex that is the one taken AT READ TIME (the file may have
/// changed since the scan; marking the read-time value never records content
/// that was not sent). For Cursor it is the scan fingerprint (see `load`).
pub struct Loaded {
    pub fingerprint: String,
    pub envelope: SessionEnvelope,
}

/// Scan Claude Code transcripts under `root` (`~/.claude/projects`): every
/// `<sessionUuid>.jsonl` (including nested subagent transcripts), in path order.
/// Metadata only; no file is read.
pub fn scan_claude(root: &Path) -> Result<Vec<Candidate>, SourceError> {
    scan_files(root, &is_claude_transcript, SourceKind::Claude)
}

/// Scan Codex rollout transcripts under `root` (`~/.codex/sessions`): only
/// `rollout-*.jsonl` files (possibly nested under YYYY/MM/DD), in path order.
/// Metadata only.
pub fn scan_codex(root: &Path) -> Result<Vec<Candidate>, SourceError> {
    scan_files(root, &is_codex_rollout, SourceKind::Codex)
}

/// Walk `root`, keep matching files in path order (the order the collected
/// `discover_*` form has always used), and fingerprint each from its metadata.
/// A file that vanishes between the walk and its `stat` is dropped, as a
/// vanished file is skipped by `read_transcript`.
fn scan_files(
    root: &Path,
    keep: &dyn Fn(&Path) -> bool,
    kind: SourceKind,
) -> Result<Vec<Candidate>, SourceError> {
    let mut files = Vec::new();
    walk::<std::convert::Infallible>(root, keep, &mut |path| {
        files.push(path);
        Ok(())
    })
    .map_err(|error| match error {
        VisitError::Source(error) => error,
        VisitError::Visitor(never) => match never {},
    })?;
    files.sort();
    Ok(files
        .into_iter()
        .filter_map(|path| {
            let fingerprint = fingerprint_of(&std::fs::metadata(&path).ok()?);
            Some(Candidate {
                path,
                fingerprint,
                kind: kind.clone(),
            })
        })
        .collect())
}

/// The Antigravity surfaces under the root (normally `~/.gemini`): the `agy`
/// CLI, the Antigravity App, and the standalone Antigravity IDE write the same
/// layout under different directories (Google's hooks docs name each as that
/// surface's app data dir).
pub const ANTIGRAVITY_SURFACES: [&str; 3] = ["antigravity-cli", "antigravity", "antigravity-ide"];

/// Where a session's transcript sits inside its brain directory. Only this file
/// is read: `transcript.jsonl` is a truncated view of it, `chunks/` a byte-split
/// copy of both, and the rest of the brain dir (scratch, uploads, media) is not
/// transcript.
const ANTIGRAVITY_DIRS: [&str; 2] = [".system_generated", "logs"];
const ANTIGRAVITY_FILE: &str = "transcript_full.jsonl";

/// True for a canonical hyphenated UUID, the shape of every Antigravity
/// conversation id. Anything else under `brain/` (for example
/// `tempmediaStorage`) is not a session.
fn is_uuid(name: &str) -> bool {
    name.len() == 36
        && name.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
}

/// The transcript inside one brain dir, if every component on the way is a
/// real directory and the transcript a regular file. Nothing is followed
/// through a symlink, so a link planted in a brain dir cannot point the
/// exporter at a file outside it. Returns the transcript's own metadata.
fn antigravity_transcript(session_dir: &Path) -> Option<(PathBuf, std::fs::Metadata)> {
    let mut path = session_dir.to_path_buf();
    for dir in ANTIGRAVITY_DIRS {
        path.push(dir);
        if !std::fs::symlink_metadata(&path).ok()?.is_dir() {
            return None;
        }
    }
    path.push(ANTIGRAVITY_FILE);
    let meta = std::fs::symlink_metadata(&path).ok()?;
    meta.is_file().then_some((path, meta))
}

/// One Antigravity session found by the scan.
struct AgySession {
    path: PathBuf,
    fingerprint: String,
    session_id: String,
    source_path: String,
}

/// Walk both surfaces at fixed depth, in path order. Metadata only.
fn scan_agy_sessions(root: &Path) -> Result<Vec<AgySession>, SourceError> {
    let mut out = Vec::new();
    for surface in ANTIGRAVITY_SURFACES {
        let brain = root.join(surface).join("brain");
        if !std::fs::symlink_metadata(&brain).is_ok_and(|m| m.is_dir()) {
            continue;
        }
        let entries = std::fs::read_dir(&brain).map_err(|e| SourceError::Io {
            path: brain.display().to_string(),
            source: e,
        })?;
        for (dir, file_type) in entries.filter_map(child_of) {
            // A name that is not UTF-8 is lossily decoded and so fails the UUID
            // check, like any other non-session entry.
            let id = dir
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            if !file_type.is_dir() || !is_uuid(&id) {
                continue;
            }
            let Some((path, meta)) = antigravity_transcript(&dir) else {
                continue;
            };
            let source_path = [surface, "brain", &id]
                .into_iter()
                .chain(ANTIGRAVITY_DIRS)
                .chain([ANTIGRAVITY_FILE])
                .collect::<Vec<_>>()
                .join("/");
            out.push(AgySession {
                path,
                fingerprint: fingerprint_of(&meta),
                session_id: id,
                source_path,
            });
        }
    }
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(out)
}

/// Scan Antigravity transcripts under `root` (`~/.gemini`): for each surface,
/// `<surface>/brain/<uuid>/.system_generated/logs/transcript_full.jsonl`, at
/// fixed depth, in path order. Metadata only; no file is read. A missing
/// surface is skipped; a `brain` that cannot be listed is an error, as an
/// unreadable Claude or Codex root is.
pub fn scan_antigravity(root: &Path) -> Result<Vec<Candidate>, SourceError> {
    Ok(scan_agy_sessions(root)?
        .into_iter()
        .map(|s| Candidate {
            path: s.path,
            fingerprint: s.fingerprint,
            kind: SourceKind::Antigravity {
                session_id: s.session_id,
                source_path: s.source_path,
            },
        })
        .collect())
}

/// Discover Antigravity transcripts under `root`: the collected form, as
/// [`discover_claude`].
pub fn discover_antigravity(root: &Path, origin: &Origin) -> Result<Vec<Discovered>, SourceError> {
    collect(|visit| visit_antigravity(root, origin, u64::MAX, visit))
}

/// Streaming form of [`discover_antigravity`], bounded like [`visit_claude`].
pub fn visit_antigravity<E>(
    root: &Path,
    origin: &Origin,
    limit: u64,
    visit: &mut dyn FnMut(Found) -> Result<(), E>,
) -> Result<(), VisitError<E>> {
    for session in scan_agy_sessions(root)? {
        let parse = |_: &Path, bytes: &[u8]| {
            read_antigravity(
                bytes,
                &session.session_id,
                Some(session.source_path.clone()),
                origin.clone(),
            )
        };
        visit_file(
            session.path.clone(),
            limit,
            &parse,
            warn_skip_antigravity,
            visit,
        )?;
    }
    Ok(())
}

/// Scan Cursor chat threads from an open state DB, newest first, capped at the
/// newest `limit` non-empty threads. Each maps to the same synthetic state key
/// and `<lastUpdatedAt|createdAt>:<message_count>` fingerprint as
/// [`discover_cursor`], without reconstructing any thread.
pub fn scan_cursor(
    cursor: &CursorDb,
    db: &Path,
    limit: Option<usize>,
) -> Result<Vec<Candidate>, SourceError> {
    Ok(cursor
        .scan(limit)?
        .into_iter()
        .map(|t| Candidate {
            path: cursor_path(db, &t.composer_id),
            fingerprint: t.fingerprint,
            kind: SourceKind::Cursor { key: t.key },
        })
        .collect())
}

/// Load one candidate into an enriched envelope.
///
/// `Ok(None)` skips the candidate without marking it, exactly as discovery
/// skips it: the file vanished or became unreadable, it is empty, it failed to
/// parse (warned), or the Cursor thread vanished or reconstructs empty. A
/// Cursor candidate with no open `cursor` is also skipped (it cannot arise from
/// a run, which only scans Cursor through that DB). `Err` is reserved for a
/// Cursor query failure, which aborts the run as a Cursor read failure always
/// has.
pub fn load(
    candidate: &Candidate,
    origin: &Origin,
    cursor: Option<&CursorDb>,
) -> Result<Option<Loaded>, SourceError> {
    match &candidate.kind {
        SourceKind::Claude => Ok(load_file(
            &candidate.path,
            warn_skip_claude,
            |bytes, stem| read_claude(bytes, stem, origin.clone()),
        )),
        SourceKind::Codex => Ok(load_file(
            &candidate.path,
            warn_skip_codex,
            |bytes, stem| read_codex(bytes, codex_fallback_id(stem), origin.clone()),
        )),
        SourceKind::Antigravity {
            session_id,
            source_path,
        } => Ok(load_file(
            &candidate.path,
            warn_skip_antigravity,
            |bytes, _| {
                read_antigravity(bytes, session_id, Some(source_path.clone()), origin.clone())
            },
        )),
        SourceKind::Cursor { key } => {
            let Some(cursor) = cursor else {
                return Ok(None);
            };
            // Mark the SCAN fingerprint, not `reconstruct`'s. They are equal
            // except for the SQLite/serde divergences listed on
            // `cursor::SCAN_SQL`; for those, marking the value the next scan
            // computes keeps the thread from re-sending on every run.
            Ok(cursor.load(key, origin)?.map(|t| Loaded {
                fingerprint: candidate.fingerprint.clone(),
                envelope: t.envelope,
            }))
        }
    }
}

/// Read + parse + enrich one transcript file, unbounded, as `discover_*` does.
/// `parse` receives the bytes and the file stem.
fn load_file(
    path: &Path,
    warn: fn(&Path, &ParseError),
    parse: impl Fn(&[u8], &str) -> Result<SessionEnvelope, ParseError>,
) -> Option<Loaded> {
    // A vanished or unreadable file is skipped; an unbounded read is never
    // Oversize.
    let Some(Transcript::Bytes(fingerprint, bytes)) = read_transcript(path, u64::MAX) else {
        return None;
    };
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    match parse(&bytes, stem) {
        Ok(env) => Some(Loaded {
            fingerprint,
            envelope: enrich(env),
        }),
        Err(ParseError::Empty) => None,
        Err(e) => {
            warn(path, &e);
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn origin() -> Origin {
        Origin::new("test-host", "laptop")
    }

    fn write(path: &Path, body: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut f = std::fs::File::create(path).unwrap();
        f.write_all(body.as_bytes()).unwrap();
    }

    #[test]
    fn claude_discovery_reads_and_enriches() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("projects");
        // A repo whose cwd the transcript references.
        let repo = tmp.path().join("work").join("proj");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        std::fs::write(
            repo.join(".git").join("config"),
            "[remote \"origin\"]\n url = git@github.com:acme/proj.git\n",
        )
        .unwrap();
        let cwd = repo.to_string_lossy().to_string();

        let f = root
            .join("-work-proj")
            .join("11111111-2222-3333-4444-555555555555.jsonl");
        write(
            &f,
            &format!(
                "{{\"type\":\"user\",\"timestamp\":\"2026-07-01T00:00:00Z\",\"cwd\":\"{cwd}\",\"message\":{{\"role\":\"user\",\"content\":\"hi\"}}}}\n"
            ),
        );

        let found = discover_claude(&root, &origin()).unwrap();
        assert_eq!(found.len(), 1);
        let env = &found[0].envelope;
        assert_eq!(env.agent, "ClaudeCode");
        assert_eq!(env.session_id, "11111111-2222-3333-4444-555555555555");
        assert_eq!(env.origin.host, "test-host");
        let metadata = env.metadata.as_ref().unwrap();
        assert_eq!(metadata.repo.as_deref(), Some("acme/proj"));
        assert_eq!(
            metadata.git_remote.as_deref(),
            Some("git@github.com:acme/proj.git")
        );
        // Claude raw is the original JSONL string, not a parsed/re-serialized
        // rows array. That preserves byte-exact resume and I-JSON hashing.
        let raw = env.raw.as_str().expect("Claude raw is a verbatim string");
        assert!(raw.contains("\"content\":\"hi\""));
        assert!(raw.ends_with('\n'));
        assert!(!found[0].fingerprint.is_empty());
    }

    #[test]
    fn codex_discovery_only_rollout_files() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp
            .path()
            .join("sessions")
            .join("2026")
            .join("07")
            .join("01");
        let good = root.join("rollout-2026-07-01T00-00-00-abc.jsonl");
        write(
            &good,
            "{\"type\":\"session_meta\",\"payload\":{\"id\":\"cid\"}}\n{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":\"go\"}}\n",
        );
        let ignored = root.join("notes.jsonl");
        write(&ignored, "{\"type\":\"response_item\"}\n");

        let found = discover_codex(&tmp.path().join("sessions"), &origin()).unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].envelope.session_id, "cid");
        assert_eq!(found[0].envelope.agent, "Codex");
    }

    #[test]
    fn missing_roots_are_graceful() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(discover_claude(&tmp.path().join("nope"), &origin())
            .unwrap()
            .is_empty());
        assert!(discover_codex(&tmp.path().join("nope"), &origin())
            .unwrap()
            .is_empty());
    }

    #[test]
    fn cursor_maps_threads_to_discovered_with_synthetic_path_and_limit() {
        use rusqlite::{params, Connection};
        use serde_json::json;

        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("state.vscdb");
        let conn = Connection::open(&db).unwrap();
        conn.execute(
            "CREATE TABLE cursorDiskKV (key TEXT UNIQUE ON CONFLICT REPLACE, value BLOB)",
            [],
        )
        .unwrap();
        for (cid, created) in [("c-old", 100i64), ("c-new", 999i64)] {
            let cd = json!({
                "composerId": cid,
                "createdAt": created,
                "conversation": [{"bubbleId": "b", "type": 1, "text": "hello cursor"}]
            });
            conn.execute(
                "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
                params![
                    format!("composerData:{cid}"),
                    serde_json::to_vec(&cd).unwrap()
                ],
            )
            .unwrap();
        }
        drop(conn);

        // Full discovery: two threads, each with a synthetic per-thread path key.
        let all = discover_cursor(&db, &origin(), None).unwrap();
        assert_eq!(all.len(), 2);
        assert!(all
            .iter()
            .all(|d| d.path.to_string_lossy().contains("#composer:")));
        assert!(!all[0].fingerprint.is_empty());

        // Limit caps to the newest thread only.
        let limited = discover_cursor(&db, &origin(), Some(1)).unwrap();
        assert_eq!(limited.len(), 1);
        assert_eq!(limited[0].envelope.session_id, "c-new");
    }

    // Test-only extractors. Each is exercised with a matching and a non-matching
    // error across the tests below, so both arms are covered with no exclusion
    // while the assertions stay strong (exact variant).
    fn is_cursor_err(e: &SourceError) -> bool {
        matches!(e, SourceError::Cursor(_))
    }

    fn is_io_err(e: &SourceError) -> bool {
        matches!(e, SourceError::Io { .. })
    }

    #[test]
    fn cursor_missing_db_errors_cleanly() {
        // A non-existent DB path surfaces a Cursor open error, not a panic.
        let tmp = tempfile::tempdir().unwrap();
        let err = discover_cursor(&tmp.path().join("nope.vscdb"), &origin(), None)
            .err()
            .unwrap();
        assert!(is_cursor_err(&err));
        // A Cursor error covers the `is_io_err` false arm.
        assert!(!is_io_err(&err));
    }

    #[test]
    fn walk_on_a_file_root_is_an_io_error() {
        // `root` exists but is a file, not a directory: `read_dir` errors, which
        // surfaces as SourceError::Io (exercises the read_dir map_err branch).
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("not-a-dir.jsonl");
        std::fs::write(&file, b"x").unwrap();
        let err = discover_claude(&file, &origin()).err().unwrap();
        assert!(is_io_err(&err));
        // An Io error covers the `is_cursor_err` false arm.
        assert!(!is_cursor_err(&err));
    }

    #[test]
    fn claude_skips_invalid_utf8_transcript_with_warn() {
        // Non-empty but invalid UTF-8 -> read_claude returns a non-Empty error,
        // so the `Err(e) => warn` skip branch (not the silent Empty branch) runs.
        crate::install_warn_logging();
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("projects");
        let f = root.join("-x").join("bad.jsonl");
        write(&f, ""); // create parents
        std::fs::write(&f, [0x7b, 0xff, 0xfe, 0x7d, b'\n']).unwrap(); // { <bad utf8> }
        let found = discover_claude(&root, &origin()).unwrap();
        assert!(found.is_empty());
    }

    #[test]
    fn codex_skips_transcript_without_session_id_with_warn() {
        // A rollout file whose stem strips to an empty fallback id and whose rows
        // carry no session_meta id -> read_codex returns NoSessionId (non-Empty),
        // hitting the warn skip branch.
        crate::install_warn_logging();
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("sessions");
        let f = root.join("rollout-.jsonl");
        write(
            &f,
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\"}}\n",
        );
        let found = discover_codex(&root, &origin()).unwrap();
        assert!(found.is_empty());
    }

    #[test]
    fn claude_and_codex_skip_empty_transcripts_silently() {
        // Empty (whitespace-only) files -> ParseError::Empty -> silently skipped
        // (the `Err(ParseError::Empty) => {}` arm, distinct from the warn arm).
        let tmp = tempfile::tempdir().unwrap();
        let croot = tmp.path().join("projects");
        write(&croot.join("-x").join("empty.jsonl"), "\n  \n");
        assert!(discover_claude(&croot, &origin()).unwrap().is_empty());

        let droot = tmp.path().join("sessions");
        write(&droot.join("rollout-abc.jsonl"), "\n");
        assert!(discover_codex(&droot, &origin()).unwrap().is_empty());
    }

    #[test]
    fn enrich_keeps_preexisting_repo_and_git_remote() {
        use serde_json::json;
        use session_capture::{Metadata, SCS_VERSION};

        // Metadata already has repo + git_remote: enrich must NOT overwrite them
        // (covers the `is_none()` false branches), even with a real cwd.
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(tmp.path().join(".git")).unwrap();
        std::fs::write(
            tmp.path().join(".git").join("config"),
            "[remote \"origin\"]\n url = git@github.com:derived/repo.git\n",
        )
        .unwrap();

        let env = SessionEnvelope {
            scs_version: SCS_VERSION.to_string(),
            origin: origin(),
            agent: "ClaudeCode".into(),
            source_format: "claude-code-jsonl".into(),
            session_id: "s".into(),
            parent_session_id: None,
            started_at: "2026-07-01T00:00:00Z".into(),
            last_activity_at: "2026-07-01T00:00:00Z".into(),
            content_hash: None,
            metadata: Some(Metadata {
                repo: Some("preset/repo".into()),
                git_remote: Some("preset-remote".into()),
                cwd: Some(tmp.path().to_string_lossy().to_string()),
                ..Default::default()
            }),
            raw: json!("x"),
        };
        let out = enrich(env);
        let meta = out.metadata.unwrap();
        assert_eq!(meta.repo.as_deref(), Some("preset/repo"));
        assert_eq!(meta.git_remote.as_deref(), Some("preset-remote"));
    }

    #[test]
    fn codex_on_a_file_root_is_an_io_error() {
        // discover_codex propagates a walk IO error the same way discover_claude
        // does (covers the `?` on the walk call in discover_codex).
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("rollout-x.jsonl");
        std::fs::write(&file, b"x").unwrap();
        let err = discover_codex(&file, &origin()).err().unwrap();
        assert!(is_io_err(&err));
    }

    #[test]
    fn unreadable_transcripts_are_skipped() {
        use std::os::unix::fs::PermissionsExt;
        // A discovered file that becomes unreadable (mode 000) makes
        // read_transcript return None, so the discover loop's skip branch runs.
        let tmp = tempfile::tempdir().unwrap();

        let croot = tmp.path().join("projects");
        let cfile = croot.join("-x").join("11111111.jsonl");
        write(&cfile, "{\"type\":\"user\"}\n");
        std::fs::set_permissions(&cfile, std::fs::Permissions::from_mode(0o000)).unwrap();
        assert!(discover_claude(&croot, &origin()).unwrap().is_empty());

        let droot = tmp.path().join("sessions");
        let dfile = droot.join("rollout-abc.jsonl");
        write(&dfile, "{\"type\":\"response_item\"}\n");
        std::fs::set_permissions(&dfile, std::fs::Permissions::from_mode(0o000)).unwrap();
        assert!(discover_codex(&droot, &origin()).unwrap().is_empty());

        // Restore perms so tempdir cleanup can remove them.
        std::fs::set_permissions(&cfile, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::set_permissions(&dfile, std::fs::Permissions::from_mode(0o644)).unwrap();
    }

    #[test]
    fn enrich_without_metadata_block_is_a_noop() {
        use serde_json::json;
        use session_capture::SCS_VERSION;
        // metadata None -> the `if let Some(metadata)` guard is skipped entirely.
        let env = SessionEnvelope {
            scs_version: SCS_VERSION.to_string(),
            origin: origin(),
            agent: "Cursor".into(),
            source_format: "cursor-state-vscdb".into(),
            session_id: "s".into(),
            parent_session_id: None,
            started_at: "2026-07-01T00:00:00Z".into(),
            last_activity_at: "2026-07-01T00:00:00Z".into(),
            content_hash: None,
            metadata: None,
            raw: json!("x"),
        };
        assert!(enrich(env).metadata.is_none());
    }

    #[test]
    fn enrich_without_cwd_is_a_noop() {
        use serde_json::json;
        use session_capture::{Metadata, SCS_VERSION};
        // metadata present but cwd None -> the inner `if let Some(cwd)` is skipped.
        let env = SessionEnvelope {
            scs_version: SCS_VERSION.to_string(),
            origin: origin(),
            agent: "Cursor".into(),
            source_format: "cursor-state-vscdb".into(),
            session_id: "s".into(),
            parent_session_id: None,
            started_at: "2026-07-01T00:00:00Z".into(),
            last_activity_at: "2026-07-01T00:00:00Z".into(),
            content_hash: None,
            metadata: Some(Metadata {
                cwd: None,
                ..Default::default()
            }),
            raw: json!("x"),
        };
        let out = enrich(env);
        assert!(out.metadata.unwrap().repo.is_none());
    }

    #[test]
    fn fingerprint_and_read_transcript_report_a_real_file() {
        // Measures fingerprint's success path (metadata + mtime + len) and
        // read_transcript's happy path directly.
        let tmp = tempfile::tempdir().unwrap();
        let f = tmp.path().join("t.jsonl");
        write(&f, "payload");
        assert!(matches!(
            read_transcript(&f, 7),
            Some(Transcript::Bytes(fp, bytes)) if fp.ends_with(":7") && bytes == b"payload"
        ));
        assert!(matches!(read_transcript(&f, 6), Some(Transcript::Oversize)));
    }

    #[test]
    fn fingerprint_and_read_transcript_are_none_for_a_missing_file() {
        // A path with no file: `metadata` fails, so `fingerprint` hits its `?`
        // None edge, and `read_transcript` short-circuits through its own `?`.
        let tmp = tempfile::tempdir().unwrap();
        let missing = tmp.path().join("gone.jsonl");
        assert!(read_transcript(&missing, u64::MAX).is_none());
    }

    #[test]
    fn walk_propagates_an_error_from_an_unreadable_subdirectory() {
        use std::os::unix::fs::PermissionsExt;
        // read_dir(root) succeeds and lists a subdirectory, but recursing into it
        // fails because the subdirectory is unreadable: exercises the recursion
        // `?` error edge in walk.
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("projects");
        let locked = root.join("locked");
        std::fs::create_dir_all(&locked).unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
        let result = discover_claude(&root, &origin());
        // Restore perms so tempdir cleanup can remove the tree.
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(is_io_err(&result.err().unwrap()));
    }

    #[test]
    fn walk_recurses_keeps_matching_and_ignores_others() {
        // A nested directory (recursion), a kept `.jsonl`, and an ignored `.txt`
        // (the `keep(&path)` false path) all in one walk. discover_claude only
        // returns the matching transcript.
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("projects");
        write(
            &root.join("-a").join("11111111.jsonl"),
            "{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"hi\"}}\n",
        );
        write(&root.join("-a").join("notes.txt"), "ignored");
        let found = discover_claude(&root, &origin()).unwrap();
        assert_eq!(found.len(), 1);
    }

    // --- scan, then load ------------------------------------------------------

    /// Scan + load every candidate, as a capture run with empty state would.
    fn scan_and_load(
        candidates: Vec<Candidate>,
        cursor: Option<&CursorDb>,
    ) -> Vec<(PathBuf, String, String)> {
        candidates
            .into_iter()
            .filter_map(|c| {
                load(&c, &origin(), cursor)
                    .unwrap()
                    .map(|l| (c.path, l.fingerprint, l.envelope.session_id))
            })
            .collect()
    }

    fn discovered(found: Vec<Discovered>) -> Vec<(PathBuf, String, String)> {
        found
            .into_iter()
            .map(|d| (d.path, d.fingerprint, d.envelope.session_id))
            .collect()
    }

    #[test]
    fn scan_then_load_finds_what_discovery_finds_with_the_same_fingerprints() {
        let tmp = tempfile::tempdir().unwrap();
        let claude = tmp.path().join("projects");
        let user = "{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"hi\"}}\n";
        write(&claude.join("-b").join("22222222.jsonl"), user);
        write(&claude.join("-a").join("11111111.jsonl"), user);
        // Empty and malformed transcripts scan as candidates but never load,
        // exactly as discovery skips them.
        write(&claude.join("-a").join("empty.jsonl"), "");
        write(&claude.join("-a").join("bad.jsonl"), "not json\n");
        std::fs::write(claude.join("-a").join("utf8.jsonl"), [0xff, 0xfe]).unwrap();
        write(&claude.join("-a").join("notes.txt"), user);
        let scanned = scan_claude(&claude).unwrap();
        assert_eq!(scanned.len(), 5);
        assert!(scanned.iter().all(|c| c.kind == SourceKind::Claude));
        assert_eq!(
            scan_and_load(scanned, None),
            discovered(discover_claude(&claude, &origin()).unwrap())
        );

        let codex = tmp.path().join("sessions");
        let rollout = "{\"type\":\"session_meta\",\"payload\":{\"id\":\"from-payload\"}}\n";
        write(&codex.join("2026/07/02").join("rollout-b.jsonl"), rollout);
        write(&codex.join("2026/07/01").join("rollout-a.jsonl"), rollout);
        write(&codex.join("2026/07/01").join("other.jsonl"), rollout);
        let scanned = scan_codex(&codex).unwrap();
        assert_eq!(scanned.len(), 2);
        assert_eq!(
            scan_and_load(scanned, None),
            discovered(discover_codex(&codex, &origin()).unwrap())
        );

        // A missing root scans as empty; a root that is a file is an error.
        assert!(scan_claude(&tmp.path().join("absent")).unwrap().is_empty());
        let file = tmp.path().join("a-file");
        write(&file, "x");
        assert!(scan_codex(&file).is_err());
    }

    #[test]
    fn scan_fingerprint_is_the_read_time_fingerprint_for_an_unchanged_file() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("projects");
        write(
            &root.join("-a").join("11111111.jsonl"),
            "{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"hi\"}}\n",
        );
        let scanned = scan_claude(&root).unwrap();
        let loaded = load(&scanned[0], &origin(), None).unwrap().unwrap();
        assert_eq!(loaded.fingerprint, scanned[0].fingerprint);
    }

    #[test]
    fn a_file_that_vanishes_after_the_scan_is_skipped_at_load() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("sessions");
        let f = root.join("rollout-abc.jsonl");
        write(&f, "{\"type\":\"response_item\"}\n");
        let scanned = scan_codex(&root).unwrap();
        std::fs::remove_file(&f).unwrap();
        assert!(load(&scanned[0], &origin(), None).unwrap().is_none());
    }

    #[test]
    fn cursor_scan_then_load_matches_discovery() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("state.vscdb");
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "CREATE TABLE cursorDiskKV (key TEXT UNIQUE, value BLOB);
             INSERT INTO cursorDiskKV VALUES ('composerData:a',
               '{\"composerId\":\"a\",\"createdAt\":1,\"conversation\":[{\"text\":\"x\"}]}');
             INSERT INTO cursorDiskKV VALUES ('composerData:b',
               '{\"composerId\":\"b\",\"createdAt\":2,\"lastUpdatedAt\":3,
                 \"fullConversationHeadersOnly\":[{\"bubbleId\":\"h\"}]}');
             INSERT INTO cursorDiskKV VALUES ('bubbleId:b:h', '{\"text\":\"y\"}');
             INSERT INTO cursorDiskKV VALUES ('composerData:empty',
               '{\"composerId\":\"empty\",\"createdAt\":4,\"conversation\":[]}');",
        )
        .unwrap();
        drop(conn);
        let cursor = CursorDb::open(&db).unwrap();
        for limit in [None, Some(1), Some(2), Some(5)] {
            let scanned = scan_cursor(&cursor, &db, limit).unwrap();
            assert_eq!(
                scan_and_load(scanned, Some(&cursor)),
                discovered(discover_cursor(&db, &origin(), limit).unwrap()),
                "limit {limit:?}"
            );
        }
        let scanned = scan_cursor(&cursor, &db, None).unwrap();
        assert_eq!(scanned[0].path, cursor_path(&db, "b"));
        assert_eq!(scanned[0].fingerprint, "3:1");
        // A Cursor candidate with no open DB (not something a run produces) is
        // skipped rather than guessed at.
        assert!(load(&scanned[0], &origin(), None).unwrap().is_none());
        // A Cursor read failure at load time is an error, not a skip.
        let broken = Candidate {
            kind: SourceKind::Cursor {
                key: "composerData:b".into(),
            },
            ..scanned[0].clone()
        };
        let empty = rusqlite::Connection::open(tmp.path().join("empty.vscdb")).unwrap();
        drop(empty);
        let no_table = CursorDb::open(&tmp.path().join("empty.vscdb")).unwrap();
        assert!(load(&broken, &origin(), Some(&no_table)).is_err());
        assert!(scan_cursor(&no_table, &db, None).is_err());
    }

    // --- Antigravity ----------------------------------------------------------

    const AGY_FIXTURE: &str = include_str!("../tests/fixtures/antigravity/transcript_full.jsonl");
    const AGY_CLI: &str = "0d4f2a7e-1c3b-4e5f-8a9b-0c1d2e3f4a5b";
    const AGY_APP: &str = "9e8d7c6b-5a4f-4e3d-8c2b-1a0f9e8d7c6b";
    const AGY_IDE: &str = "5a5a5a5a-5a4f-4e3d-8c2b-1a0f9e8d7c6b";

    fn agy_logs(root: &Path, surface: &str, id: &str) -> PathBuf {
        root.join(surface)
            .join("brain")
            .join(id)
            .join(".system_generated")
            .join("logs")
    }

    /// A real-shaped `~/.gemini`: one session per surface, plus everything
    /// the scan must ignore.
    fn agy_tree(root: &Path) {
        let cli = agy_logs(root, "antigravity-cli", AGY_CLI);
        write(&cli.join("transcript_full.jsonl"), AGY_FIXTURE);
        // Truncated view, byte chunks, AppleDouble sibling, and non-transcript
        // dirs: none of them is a candidate.
        write(&cli.join("transcript.jsonl"), AGY_FIXTURE);
        write(
            &cli.join("chunks/transcript_full/00000000.jsonl"),
            AGY_FIXTURE,
        );
        write(&cli.join("._transcript_full.jsonl"), "x");
        let session = root.join("antigravity-cli/brain").join(AGY_CLI);
        write(&session.join("scratch/transcript_full.jsonl"), AGY_FIXTURE);
        write(&session.join(".user_uploaded/a.txt"), "x");
        write(
            &agy_logs(root, "antigravity", AGY_APP).join("transcript_full.jsonl"),
            AGY_FIXTURE,
        );
        write(
            &agy_logs(root, "antigravity-ide", AGY_IDE).join("transcript_full.jsonl"),
            AGY_FIXTURE,
        );
        // Not a session: a non-UUID dir with the same layout, a session dir
        // with no logs, a stray file in brain/, and credentials beside it.
        write(
            &agy_logs(root, "antigravity", "tempmediaStorage").join("transcript_full.jsonl"),
            AGY_FIXTURE,
        );
        std::fs::create_dir_all(
            root.join("antigravity-cli/brain/11111111-2222-3333-4444-555555555555/.user_uploaded"),
        )
        .unwrap();
        write(&root.join("antigravity-cli/brain/notes.txt"), "x");
        write(&root.join("oauth_creds.json"), "{}");
    }

    #[test]
    fn antigravity_scan_finds_only_full_transcripts_of_uuid_sessions() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("gemini");
        agy_tree(&root);
        let scanned = scan_antigravity(&root).unwrap();
        let got: Vec<_> = scanned
            .iter()
            .map(|c| (c.path.clone(), c.kind.clone()))
            .collect();
        assert_eq!(
            got,
            vec![
                (
                    agy_logs(&root, "antigravity", AGY_APP).join("transcript_full.jsonl"),
                    SourceKind::Antigravity {
                        session_id: AGY_APP.into(),
                        source_path: format!(
                            "antigravity/brain/{AGY_APP}/.system_generated/logs/transcript_full.jsonl"
                        ),
                    }
                ),
                (
                    agy_logs(&root, "antigravity-cli", AGY_CLI).join("transcript_full.jsonl"),
                    SourceKind::Antigravity {
                        session_id: AGY_CLI.into(),
                        source_path: format!(
                            "antigravity-cli/brain/{AGY_CLI}/.system_generated/logs/transcript_full.jsonl"
                        ),
                    }
                ),
                (
                    agy_logs(&root, "antigravity-ide", AGY_IDE).join("transcript_full.jsonl"),
                    SourceKind::Antigravity {
                        session_id: AGY_IDE.into(),
                        source_path: format!(
                            "antigravity-ide/brain/{AGY_IDE}/.system_generated/logs/transcript_full.jsonl"
                        ),
                    }
                ),
            ]
        );
        let size = format!(":{}", AGY_FIXTURE.len());
        assert!(scanned.iter().all(|c| c.fingerprint.ends_with(&size)));

        // Scan then load is exactly what discovery finds, with the same
        // fingerprints and ids.
        assert_eq!(
            scan_and_load(scanned, None),
            discovered(discover_antigravity(&root, &origin()).unwrap())
        );
        let found = discover_antigravity(&root, &origin()).unwrap();
        assert_eq!(found.len(), 3);
        for d in &found {
            let e = &d.envelope;
            assert_eq!(e.agent, "Antigravity");
            assert_eq!(e.raw.as_str(), Some(AGY_FIXTURE));
            assert_eq!(e.origin.host, "test-host");
        }
    }

    #[test]
    fn antigravity_scan_never_follows_symlinks() {
        use std::os::unix::fs::symlink;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("gemini");
        let secret = tmp.path().join("secret.jsonl");
        write(&secret, AGY_FIXTURE);
        let real = tmp.path().join("elsewhere");
        write(
            &real.join(".system_generated/logs/transcript_full.jsonl"),
            AGY_FIXTURE,
        );
        // A symlinked transcript.
        let a = agy_logs(&root, "antigravity-cli", AGY_CLI);
        std::fs::create_dir_all(&a).unwrap();
        symlink(&secret, a.join("transcript_full.jsonl")).unwrap();
        // A symlinked logs dir.
        let b = root
            .join("antigravity-cli/brain/22222222-2222-3333-4444-555555555555/.system_generated");
        std::fs::create_dir_all(&b).unwrap();
        symlink(real.join(".system_generated/logs"), b.join("logs")).unwrap();
        // A symlinked .system_generated.
        let c = root.join("antigravity-cli/brain/33333333-2222-3333-4444-555555555555");
        std::fs::create_dir_all(&c).unwrap();
        symlink(real.join(".system_generated"), c.join(".system_generated")).unwrap();
        // A symlinked session dir.
        symlink(
            &real,
            root.join("antigravity-cli/brain/44444444-2222-3333-4444-555555555555"),
        )
        .unwrap();
        // A symlinked brain dir.
        let other_brain = tmp.path().join("other-brain");
        std::fs::create_dir_all(&other_brain).unwrap();
        symlink(&real, other_brain.join(AGY_APP)).unwrap();
        std::fs::create_dir_all(root.join("antigravity")).unwrap();
        symlink(&other_brain, root.join("antigravity/brain")).unwrap();
        assert!(scan_antigravity(&root).unwrap().is_empty());
    }

    #[test]
    fn antigravity_missing_root_is_empty_and_unlistable_brain_is_an_error() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        assert!(scan_antigravity(&tmp.path().join("absent"))
            .unwrap()
            .is_empty());
        // `brain` as a regular file is not a surface: skipped, not an error.
        write(&tmp.path().join("g1/antigravity-cli/brain"), "x");
        assert!(scan_antigravity(&tmp.path().join("g1")).unwrap().is_empty());

        let brain = tmp.path().join("g2/antigravity-cli/brain");
        std::fs::create_dir_all(&brain).unwrap();
        std::fs::set_permissions(&brain, std::fs::Permissions::from_mode(0o000)).unwrap();
        let scanned = scan_antigravity(&tmp.path().join("g2"));
        let visited = visit_antigravity::<std::convert::Infallible>(
            &tmp.path().join("g2"),
            &origin(),
            u64::MAX,
            &mut |_| Ok(()),
        );
        std::fs::set_permissions(&brain, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(is_io_err(&scanned.err().unwrap()));
        assert!(matches!(
            visited,
            Err(VisitError::Source(SourceError::Io { .. }))
        ));
    }

    #[test]
    fn antigravity_visit_reports_oversize_and_skips_unparseable() {
        crate::install_warn_logging();
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("gemini");
        write(
            &agy_logs(&root, "antigravity-cli", AGY_CLI).join("transcript_full.jsonl"),
            AGY_FIXTURE,
        );
        // Invalid UTF-8 (warned and skipped) and a blank file (silently skipped).
        let bad = agy_logs(
            &root,
            "antigravity-cli",
            "22222222-2222-3333-4444-555555555555",
        )
        .join("transcript_full.jsonl");
        write(&bad, "");
        std::fs::write(&bad, [0x7b, 0xff, 0x7d, b'\n']).unwrap();
        write(
            &agy_logs(
                &root,
                "antigravity-cli",
                "33333333-2222-3333-4444-555555555555",
            )
            .join("transcript_full.jsonl"),
            "\n",
        );
        let mut seen = Vec::new();
        visit_antigravity::<std::convert::Infallible>(&root, &origin(), 10, &mut |found| {
            seen.push(match found {
                Found::Transcript(d) => format!("transcript:{}", d.envelope.session_id),
                Found::Oversize(p) => format!("oversize:{}", p.display()),
                Found::Overflow(n) => format!("overflow:{n}"),
            });
            Ok(())
        })
        .unwrap();
        // Only the fixture exceeds 10 bytes; the other two are under the bound
        // and are skipped at parse.
        assert_eq!(seen.len(), 1);
        assert!(seen[0].starts_with("oversize:") && seen[0].contains(AGY_CLI));

        let scanned = scan_antigravity(&root).unwrap();
        assert_eq!(scanned.len(), 3);
        let loaded = scan_and_load(scanned, None);
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].2, AGY_CLI);
    }

    #[test]
    fn uuid_shape_is_strict() {
        assert!(is_uuid(AGY_CLI));
        assert!(is_uuid("0D4F2A7E-1C3B-4E5F-8A9B-0C1D2E3F4A5B"));
        assert!(!is_uuid("tempmediaStorage"));
        assert!(!is_uuid("0d4f2a7e-1c3b-4e5f-8a9b-0c1d2e3f4a5"));
        assert!(!is_uuid("0d4f2a7e_1c3b-4e5f-8a9b-0c1d2e3f4a5b"));
        assert!(!is_uuid("0d4f2a7e-1c3b-4e5f-8a9b-0c1d2e3f4a5g"));
    }
}
