//! Per-table statement commit log.
//!
//! An auto-commit statement stages every file append it produces (deletion
//! vector log frames, index delta records, durable-tail frames) in a
//! statement scope. At the end of the statement the scope writes one framed
//! commit record containing all staged `(relative path, offset, bytes)` ops
//! into `<table>/statement_commit/commit.log` with a single fsync, then
//! materializes the target files. A crash before the log fsync loses the
//! uncommitted bytes; a crash after it replays the ops on startup.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, OnceLock};

use crc32fast::Hasher;
use uuid::Uuid;

use crate::common::error::{Result, TaibaiError};
use crate::storage::core::durable_tail::PreparedTailAppend;

const COMMIT_MAGIC: &[u8; 8] = b"TBSCOM01";
const COMMIT_DIR: &str = "statement_commit";
const COMMIT_FILE: &str = "commit.log";
const FRAME_HEADER: usize = 8;
const MAX_RECORD_BYTES: usize = 1024 * 1024 * 1024;
/// Reject oversized statements while they are still staging, so the
/// statement's own error path rolls its in-memory state back. The commit-time
/// `MAX_RECORD_BYTES` check stays as a backstop for tail-frame compression
/// drift and encoding overhead.
const STAGED_BYTES_BUDGET: usize = MAX_RECORD_BYTES - 16 * 1024 * 1024;
const CHECKPOINT_THRESHOLD_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Clone)]
struct StagedOp {
    path: PathBuf,
    bytes: Vec<u8>,
    /// The caller's file magic, recorded on the first stage for this path
    /// within the scope. Whether it is actually prepended is decided at
    /// finalize time under the global finalize lock, when the target file's
    /// freshness can be observed atomically with materialization — deciding
    /// here races with a concurrent scope staging the same new file, and both
    /// would prepend magic, leaving it mid-file after both commits append.
    magic_hint: Option<Vec<u8>>,
}

#[cfg(test)]
static TEST_STAGED_BYTES_BUDGET: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn staged_bytes_budget() -> usize {
    #[cfg(test)]
    {
        let override_budget = TEST_STAGED_BYTES_BUDGET.load(std::sync::atomic::Ordering::Relaxed);
        if override_budget > 0 {
            return override_budget;
        }
    }
    STAGED_BYTES_BUDGET
}

struct StagedTailFrame {
    table_dir: PathBuf,
    id: Uuid,
    partition_key: String,
    prepared: PreparedTailAppend,
}

struct ScopeInner {
    table_dir: PathBuf,
    ops: Vec<StagedOp>,
    virtual_files: HashSet<PathBuf>,
    staged_bytes: usize,
    tail_frames: Vec<StagedTailFrame>,
    removals: Vec<PathBuf>,
}

pub(crate) struct StatementScope {
    inner: Mutex<ScopeInner>,
}

thread_local! {
    static ACTIVE_SCOPE: RefCell<Option<Arc<StatementScope>>> = const { RefCell::new(None) };
}

pub(crate) struct StatementScopeGuard {
    scope: Option<Arc<StatementScope>>,
    table_dir: Option<PathBuf>,
}

#[derive(Default)]
struct ScopeRegistryEntry {
    active: usize,
    rewriting: usize,
}

fn scope_registry() -> &'static (Mutex<HashMap<PathBuf, ScopeRegistryEntry>>, Condvar) {
    static REGISTRY: OnceLock<(Mutex<HashMap<PathBuf, ScopeRegistryEntry>>, Condvar)> =
        OnceLock::new();
    REGISTRY.get_or_init(|| (Mutex::new(HashMap::new()), Condvar::new()))
}

fn register_scope(table_dir: &Path) -> PathBuf {
    let key = table_dir.to_path_buf();
    let (lock, cv) = scope_registry();
    let mut tables = lock.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        let entry = tables.entry(key.clone()).or_default();
        if entry.rewriting == 0 {
            entry.active += 1;
            return key;
        }
        tables = cv.wait(tables).unwrap_or_else(|e| e.into_inner());
    }
}

fn unregister_scope(table_dir: &Path) {
    let (lock, cv) = scope_registry();
    let mut tables = lock.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(entry) = tables.get_mut(table_dir) {
        entry.active = entry.active.saturating_sub(1);
        if entry.active == 0 && entry.rewriting == 0 {
            tables.remove(table_dir);
        }
    }
    cv.notify_all();
}

/// A guard that serializes component-level rewrites against statement scopes.
/// Acquisition fails when any scope is currently active on the table; while
/// held, new scopes wait until the rewrite finishes.
pub(crate) struct ComponentRewriteGuard {
    table_dir: PathBuf,
}

impl ComponentRewriteGuard {
    pub(crate) fn try_acquire(table_dir: &Path) -> Option<Self> {
        let key = table_dir.to_path_buf();
        let (lock, _) = scope_registry();
        let mut tables = lock.lock().unwrap_or_else(|e| e.into_inner());
        let entry = tables.entry(key.clone()).or_default();
        if entry.active > 0 {
            return None;
        }
        entry.rewriting += 1;
        Some(Self { table_dir: key })
    }
}

impl Drop for ComponentRewriteGuard {
    fn drop(&mut self) {
        let (lock, cv) = scope_registry();
        let mut tables = lock.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = tables.get_mut(&self.table_dir) {
            entry.rewriting = entry.rewriting.saturating_sub(1);
            if entry.active == 0 && entry.rewriting == 0 {
                tables.remove(&self.table_dir);
            }
        }
        cv.notify_all();
    }
}

/// Whether any thread has an active statement scope rooted at `table_dir`.
pub(crate) fn scope_active_for_table(table_dir: &Path) -> bool {
    let (lock, _) = scope_registry();
    let tables = lock.lock().unwrap_or_else(|e| e.into_inner());
    tables
        .iter()
        .any(|(dir, entry)| entry.active > 0 && table_dir.starts_with(dir))
}

/// Whether a thread OTHER than the current one has an active statement scope
/// on `table_dir`. Background component rewrites use this to back off instead
/// of interleaving with staged statement ops that are not yet in the commit
/// log; the current thread's own scope must not block its explicit flushes.
pub(crate) fn other_thread_scope_active_for_table(table_dir: &Path) -> bool {
    let own_table = ACTIVE_SCOPE.with(|cell| {
        cell.borrow().as_ref().and_then(|scope| {
            let table = scope.inner.lock().unwrap().table_dir.clone();
            table_dir.starts_with(&table).then_some(table)
        })
    });
    let (lock, _) = scope_registry();
    let tables = lock.lock().unwrap_or_else(|e| e.into_inner());
    tables.iter().any(|(dir, entry)| {
        if entry.active == 0 || !table_dir.starts_with(dir) {
            return false;
        }
        if own_table.as_deref() == Some(dir.as_path()) {
            entry.active > 1
        } else {
            true
        }
    })
}

fn finalize_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

fn log_path(table_dir: &Path) -> PathBuf {
    table_dir.join(COMMIT_DIR).join(COMMIT_FILE)
}

pub(crate) fn begin(table_dir: &Path) -> StatementScopeGuard {
    let already_active = ACTIVE_SCOPE.with(|cell| cell.borrow().is_some());
    if already_active {
        return StatementScopeGuard {
            scope: None,
            table_dir: None,
        };
    }
    let registered_table = register_scope(table_dir);
    let scope = Arc::new(StatementScope {
        inner: Mutex::new(ScopeInner {
            table_dir: table_dir.to_path_buf(),
            ops: Vec::new(),
            virtual_files: HashSet::new(),
            staged_bytes: 0,
            tail_frames: Vec::new(),
            removals: Vec::new(),
        }),
    });
    ACTIVE_SCOPE.with(|cell| {
        *cell.borrow_mut() = Some(Arc::clone(&scope));
    });
    StatementScopeGuard {
        scope: Some(scope),
        table_dir: Some(registered_table),
    }
}

impl StatementScopeGuard {
    pub(crate) fn commit(mut self) -> Result<()> {
        let Some(scope) = self.scope.take() else {
            return Ok(());
        };
        clear_active(&scope);
        let table_dir = self.table_dir.take();
        let result = finalize_scope(&scope, true);
        if let Some(table_dir) = table_dir {
            unregister_scope(&table_dir);
        }
        result
    }

    pub(crate) fn abort(mut self) {
        if let Some(scope) = self.scope.take() {
            clear_active(&scope);
        }
        if let Some(table_dir) = self.table_dir.take() {
            unregister_scope(&table_dir);
        }
    }
}

impl Drop for StatementScopeGuard {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.take() {
            clear_active(&scope);
        }
        if let Some(table_dir) = self.table_dir.take() {
            unregister_scope(&table_dir);
        }
    }
}

fn clear_active(scope: &Arc<StatementScope>) {
    ACTIVE_SCOPE.with(|cell| {
        let mut active = cell.borrow_mut();
        let matches = active
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, scope));
        if matches {
            *active = None;
        }
    });
}

pub(crate) fn active_scope_for_table(table_dir: &Path) -> Option<Arc<StatementScope>> {
    ACTIVE_SCOPE.with(|cell| {
        let active = cell.borrow();
        active.as_ref().and_then(|scope| {
            let table = scope.inner.lock().unwrap().table_dir.clone();
            table_dir.starts_with(&table).then(|| Arc::clone(scope))
        })
    })
}

pub(crate) fn scope_active_for_path(path: &Path) -> bool {
    let (lock, _) = scope_registry();
    let tables = lock.lock().unwrap_or_else(|e| e.into_inner());
    tables
        .iter()
        .any(|(dir, entry)| entry.active > 0 && path.starts_with(dir))
}

fn active_scope_for_path(path: &Path) -> Option<Arc<StatementScope>> {
    ACTIVE_SCOPE.with(|cell| {
        let active = cell.borrow();
        active.as_ref().and_then(|scope| {
            path.starts_with(&scope.inner.lock().unwrap().table_dir)
                .then(|| Arc::clone(scope))
        })
    })
}

fn needs_magic(path: &Path, already_staged: bool) -> bool {
    if already_staged {
        return false;
    }
    match fs::metadata(path) {
        Ok(meta) => meta.len() == 0,
        Err(_) => !path.exists(),
    }
}

fn stage_append(
    scope: &Arc<StatementScope>,
    path: &Path,
    magic: Option<&[u8]>,
    body: &[u8],
) -> Result<()> {
    let mut inner = scope.inner.lock().unwrap();
    let first_stage_for_path = inner.virtual_files.insert(path.to_path_buf());
    let would_be = inner
        .staged_bytes
        .checked_add(body.len())
        .ok_or_else(|| TaibaiError::Storage("statement staging size overflow".into()))?;
    if would_be > staged_bytes_budget() {
        return Err(TaibaiError::Storage(format!(
            "statement staging exceeds the single-commit budget of {} bytes",
            staged_bytes_budget()
        )));
    }
    inner.staged_bytes = would_be;
    inner.ops.push(StagedOp {
        path: path.to_path_buf(),
        bytes: body.to_vec(),
        magic_hint: if first_stage_for_path {
            magic.map(|magic| magic.to_vec())
        } else {
            None
        },
    });
    Ok(())
}

fn append_direct(
    path: &Path,
    magic: Option<&[u8]>,
    body: &[u8],
    sync: bool,
) -> Result<Option<File>> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    // Freshness and the magic write are one atomic step: deciding from the
    // filesystem before opening would let a concurrent creator append its own
    // magic in between, leaving magic bytes mid-file.
    let mut file = {
        let _guard = finalize_lock().lock().unwrap_or_else(|e| e.into_inner());
        let is_new = needs_magic(path, false);
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        if is_new {
            if let Some(magic) = magic {
                file.write_all(magic)?;
            }
        }
        file
    };
    file.write_all(body)?;
    if sync {
        file.sync_all()?;
        Ok(None)
    } else {
        Ok(Some(file))
    }
}

/// Append `body` to `path` (prepending `magic` when creating an empty file).
/// Inside an active statement scope the bytes are staged in memory and
/// materialized by the single statement commit at the end.
pub(crate) fn append_file_bytes(
    path: &Path,
    magic: Option<&[u8]>,
    body: &[u8],
    sync_if_direct: bool,
) -> Result<()> {
    if let Some(scope) = active_scope_for_path(path) {
        return stage_append(&scope, path, magic, body);
    }
    append_direct(path, magic, body, sync_if_direct)?;
    Ok(())
}

/// Stage a brand-new file's complete bytes in the active scope, skipping the
/// caller's own fsync/rename. Returns false when no scope is active so the
/// caller keeps its atomic direct-write path.
pub(crate) fn stage_new_file_if_active(path: &Path, bytes: &[u8]) -> Result<bool> {
    let Some(scope) = active_scope_for_path(path) else {
        return Ok(false);
    };
    stage_append(&scope, path, None, bytes)?;
    Ok(true)
}

/// Paths of files with pending staged writes in the current thread's scope
/// for `table_dir` (deduplicated).
pub(crate) fn staged_file_paths(table_dir: &Path) -> Vec<PathBuf> {
    let Some(scope) = active_scope_for_table(table_dir) else {
        return Vec::new();
    };
    let inner = scope.inner.lock().unwrap();
    let mut paths = Vec::new();
    for op in &inner.ops {
        if op.path.starts_with(table_dir) && !paths.contains(&op.path) {
            paths.push(op.path.clone());
        }
    }
    paths
}

/// Drop pending staged writes for a path that has not yet been written to the
/// commit log (e.g. a staged statement guard cancelled before commit).
pub(crate) fn cancel_staged_file(path: &Path) -> bool {
    let Some(scope) = active_scope_for_path(path) else {
        return false;
    };
    let mut inner = scope.inner.lock().unwrap();
    let before = inner.ops.len();
    inner.ops.retain(|op| op.path != path);
    let removed = inner.ops.len() != before;
    if removed {
        inner.staged_bytes = inner.ops.iter().map(|op| op.bytes.len()).sum();
        if !inner.ops.iter().any(|op| op.path == path) {
            inner.virtual_files.remove(path);
        }
    }
    removed
}

/// Deferred-sync variant: returns the open file when written directly so the
/// caller can batch one fsync per file; returns `None` when staged.
pub(crate) fn append_file_bytes_deferred(
    path: &Path,
    magic: Option<&[u8]>,
    body: &[u8],
) -> Result<Option<File>> {
    if let Some(scope) = active_scope_for_path(path) {
        stage_append(&scope, path, magic, body)?;
        return Ok(None);
    }
    append_direct(path, magic, body, false)
}

pub(crate) fn stage_tail_frame(
    scope: &Arc<StatementScope>,
    table_dir: &Path,
    id: Uuid,
    partition_key: &str,
    prepared: PreparedTailAppend,
) -> Result<()> {
    let cost = prepared.encoded_len();
    let mut inner = scope.inner.lock().unwrap();
    let would_be = inner
        .staged_bytes
        .checked_add(cost)
        .ok_or_else(|| TaibaiError::Storage("statement staging size overflow".into()))?;
    if would_be > staged_bytes_budget() {
        return Err(TaibaiError::Storage(format!(
            "statement staging exceeds the single-commit budget of {} bytes",
            staged_bytes_budget()
        )));
    }
    inner.staged_bytes = would_be;
    inner.tail_frames.push(StagedTailFrame {
        table_dir: table_dir.to_path_buf(),
        id,
        partition_key: partition_key.to_string(),
        prepared,
    });
    Ok(())
}

/// Defer removing `path` until the statement commit log has fsynced and its
/// target ops are materialized. Returns false when no scope is active.
pub(crate) fn defer_remove_file(path: &Path) -> bool {
    let Some(scope) = active_scope_for_path(path) else {
        return false;
    };
    let mut inner = scope.inner.lock().unwrap();
    if !inner.removals.iter().any(|pending| pending == path) {
        inner.removals.push(path.to_path_buf());
    }
    true
}

/// Cancel a pending deferred removal when the same path is about to be
/// rewritten inside the same scope.
pub(crate) fn cancel_deferred_remove(path: &Path) {
    let Some(scope) = active_scope_for_path(path) else {
        return;
    };
    let mut inner = scope.inner.lock().unwrap();
    inner.removals.retain(|pending| pending != path);
}

/// Finalize everything staged so far while keeping the scope active for later
/// work in the same statement. Used before component-level rewrites or rare
/// synchronous maintenance so the statement log never refers to superseded
/// file contents.
pub(crate) fn flush_active() -> Result<()> {
    let scope = ACTIVE_SCOPE.with(|cell| cell.borrow().clone());
    match scope {
        Some(scope) => finalize_scope(&scope, true),
        None => Ok(()),
    }
}

fn encode_record(table_dir: &Path, ops: &[(PathBuf, u64, Vec<u8>)]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.push(1u8);
    out.extend_from_slice(&(ops.len() as u32).to_le_bytes());
    for (path, offset, bytes) in ops {
        let rel = path.strip_prefix(table_dir).map_err(|_| {
            TaibaiError::Internal(format!(
                "staged statement op outside table dir: {}",
                path.display()
            ))
        })?;
        let rel = rel.to_string_lossy();
        let rel_bytes = rel.as_bytes();
        out.extend_from_slice(&(rel_bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(rel_bytes);
        out.extend_from_slice(&offset.to_le_bytes());
        out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(bytes);
    }
    Ok(out)
}

fn decode_record(table_dir: &Path, payload: &[u8]) -> Result<Vec<(PathBuf, u64, Vec<u8>)>> {
    let mut pos = 0usize;
    let take = |pos: &mut usize, len: usize| -> Result<&[u8]> {
        let end = pos
            .checked_add(len)
            .ok_or_else(|| TaibaiError::Storage("statement commit record overflow".into()))?;
        let slice = payload
            .get(*pos..end)
            .ok_or_else(|| TaibaiError::Storage("statement commit record truncated".into()))?;
        *pos = end;
        Ok(slice)
    };
    let version = take(&mut pos, 1)?[0];
    if version != 1 {
        return Err(TaibaiError::Storage(format!(
            "unsupported statement commit record version {version}"
        )));
    }
    let count = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
    let mut ops = Vec::with_capacity(count);
    for _ in 0..count {
        let rel_len = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
        let rel = String::from_utf8(take(&mut pos, rel_len)?.to_vec())
            .map_err(|_| TaibaiError::Storage("statement commit path not utf8".into()))?;
        let rel_path = Path::new(&rel);
        if rel_path.is_absolute()
            || rel_path
                .components()
                .any(|component| matches!(component, std::path::Component::ParentDir))
        {
            return Err(TaibaiError::Storage(
                "statement commit path escapes table directory".into(),
            ));
        }
        let offset = u64::from_le_bytes(take(&mut pos, 8)?.try_into().unwrap());
        let byte_len = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
        let bytes = take(&mut pos, byte_len)?.to_vec();
        ops.push((table_dir.join(rel_path), offset, bytes));
    }
    if pos != payload.len() {
        return Err(TaibaiError::Storage(
            "statement commit record has trailing bytes".into(),
        ));
    }
    Ok(ops)
}

fn read_log_ops(table_dir: &Path, repair: bool) -> Result<Vec<(PathBuf, u64, Vec<u8>)>> {
    let path = log_path(table_dir);
    let Ok(mut file) = File::open(&path) else {
        return Ok(Vec::new());
    };
    let file_len = file.metadata()?.len();
    if file_len == 0 {
        return Ok(Vec::new());
    }
    let mut magic = [0u8; 8];
    let read = read_up_to(&mut file, &mut magic)?;
    if read < magic.len() || magic != *COMMIT_MAGIC {
        // The initial magic + first record are only durable together after
        // the fsync; a torn prefix is an uncommitted statement.
        if repair {
            truncate_log(&path, 0)?;
        }
        return Ok(Vec::new());
    }
    let mut ops = Vec::new();
    loop {
        let frame_start = file.stream_position()?;
        let mut header = [0u8; FRAME_HEADER];
        let read = read_up_to(&mut file, &mut header)?;
        if read == 0 {
            break;
        }
        let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        if len > MAX_RECORD_BYTES {
            return Err(TaibaiError::Storage(
                "statement commit record length out of range".into(),
            ));
        }
        let frame_len = FRAME_HEADER + len;
        if read < FRAME_HEADER || frame_start + frame_len as u64 > file_len {
            drop(file);
            if repair {
                truncate_log(&path, frame_start)?;
            }
            break;
        }
        let mut frame = vec![0u8; frame_len];
        frame[..FRAME_HEADER].copy_from_slice(&header);
        read_up_to(&mut file, &mut frame[FRAME_HEADER..])?;
        let expected = u32::from_le_bytes(frame[4..8].try_into().unwrap());
        let payload = &frame[FRAME_HEADER..];
        let mut hasher = Hasher::new();
        hasher.update(payload);
        if hasher.finalize() != expected {
            return Err(TaibaiError::Storage(
                "statement commit record failed its CRC".into(),
            ));
        }
        ops.extend(decode_record(table_dir, payload)?);
    }
    Ok(ops)
}

fn read_up_to(file: &mut File, buf: &mut [u8]) -> Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..])? {
            0 => break,
            read => filled += read,
        }
    }
    Ok(filled)
}

fn truncate_log(path: &Path, len: u64) -> Result<()> {
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(len)?;
    file.sync_data()?;
    Ok(())
}

fn sync_parent_dir(path: &Path) {
    if let Some(parent) = path.parent() {
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
    }
}

fn apply_ops(ops: &[(PathBuf, u64, Vec<u8>)], sync: bool) -> Result<()> {
    let mut touched = Vec::new();
    let mut seen = HashSet::new();
    for (path, offset, bytes) in ops {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new().create(true).write(true).open(path)?;
        file.seek(SeekFrom::Start(*offset))?;
        file.write_all(bytes)?;
        if seen.insert(path.clone()) {
            touched.push(path.clone());
        }
    }
    if sync {
        for path in &touched {
            let file = OpenOptions::new().create(true).write(true).open(path)?;
            file.sync_all()?;
            sync_parent_dir(path);
        }
    }
    Ok(())
}

fn write_empty_checkpoint(table_dir: &Path) -> Result<()> {
    let path = log_path(table_dir);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("log.tmp");
    let result = (|| -> Result<()> {
        let mut file = File::create(&tmp)?;
        file.write_all(COMMIT_MAGIC)?;
        file.sync_all()?;
        fs::rename(&tmp, &path)?;
        sync_parent_dir(&path);
        Ok(())
    })();
    if let Err(error) = result {
        let _ = fs::remove_file(&tmp);
        return Err(error);
    }
    Ok(())
}

/// Replay committed statement-log ops for a table, sync touched files, and
/// replace the log with an empty checkpoint. Safe to call at startup before
/// component loaders, and before component rewrites/deletions at runtime.
pub(crate) fn barrier_table(table_dir: &Path) -> Result<()> {
    flush_active()?;
    let _guard = finalize_lock().lock().unwrap_or_else(|e| e.into_inner());
    let ops = read_log_ops(table_dir, true)?;
    if !ops.is_empty() {
        apply_ops(&ops, true)?;
    }
    if log_path(table_dir).exists() {
        write_empty_checkpoint(table_dir)?;
    }
    Ok(())
}

pub(crate) fn barrier_for_component_path(path: &Path) -> Result<()> {
    let mut current = path.parent();
    while let Some(dir) = current {
        if matches!(
            dir.file_name().and_then(|name| name.to_str()),
            Some("indexes" | "deletions" | "memtable_tail")
        ) {
            if let Some(table_dir) = dir.parent() {
                return barrier_table(table_dir);
            }
            break;
        }
        current = dir.parent();
    }
    Ok(())
}

pub(crate) fn recover_table(table_dir: &Path) -> Result<()> {
    barrier_table(table_dir)
}

fn apply_removals(removals: &[PathBuf]) {
    for path in removals {
        match fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::debug!(
                    path = %path.display(),
                    error = %error,
                    "deferred statement file removal failed"
                );
            }
        }
    }
}

fn finalize_scope(scope: &Arc<StatementScope>, take_tail: bool) -> Result<()> {
    let (table_dir, ops, tail_frames, removals) = {
        let mut inner = scope.inner.lock().unwrap();
        let table_dir = inner.table_dir.clone();
        let ops = std::mem::take(&mut inner.ops);
        let tail_frames = if take_tail {
            std::mem::take(&mut inner.tail_frames)
        } else {
            Vec::new()
        };
        let removals = std::mem::take(&mut inner.removals);
        inner.virtual_files.clear();
        inner.staged_bytes = 0;
        (table_dir, ops, tail_frames, removals)
    };
    if ops.is_empty() && tail_frames.is_empty() {
        if !removals.is_empty() {
            let _guard = finalize_lock().lock().unwrap_or_else(|e| e.into_inner());
            apply_removals(&removals);
        }
        return Ok(());
    }
    let _guard = finalize_lock().lock().unwrap_or_else(|e| e.into_inner());

    let mut all_ops: Vec<(PathBuf, Vec<u8>, Option<Vec<u8>>)> = ops
        .into_iter()
        .map(|op| (op.path, op.bytes, op.magic_hint))
        .collect();

    if !tail_frames.is_empty() {
        let mut compressor = zstd::bulk::Compressor::new(3)
            .map_err(|e| TaibaiError::Storage(format!("tail compressor init: {e}")))?;
        let commit_ts_micros = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as i64)
            .unwrap_or(0);
        let mut iter = tail_frames.into_iter().peekable();
        while let Some(first) = iter.next() {
            let frame_table = first.table_dir.clone();
            let frame_id = first.id;
            let partition_key = first.partition_key.clone();
            let mut group = vec![first];
            while let Some(next) = iter.peek() {
                if next.table_dir == frame_table
                    && next.id == frame_id
                    && next.partition_key == partition_key
                {
                    group.push(iter.next().unwrap());
                } else {
                    break;
                }
            }
            let mut frames = Vec::new();
            for mut frame in group {
                let lsn = crate::storage::core::durable_tail::alloc_tail_lsn();
                frame
                    .prepared
                    .finish(&mut compressor, lsn, commit_ts_micros)?;
                frames.extend_from_slice(frame.prepared.frame());
            }
            let (path, _offset, bytes) =
                crate::storage::core::durable_tail::plan_statement_tail_append(
                    &frame_table,
                    frame_id,
                    &partition_key,
                    &frames,
                )?;
            all_ops.push((path, bytes, None));
        }
    }

    let mut next_offsets: HashMap<PathBuf, u64> = HashMap::new();
    let mut magic_applied: HashSet<PathBuf> = HashSet::new();
    let mut assigned: Vec<(PathBuf, u64, Vec<u8>)> = Vec::with_capacity(all_ops.len());
    for (path, mut bytes, magic_hint) in all_ops {
        let physical_len = fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
        let offset = *next_offsets.entry(path.clone()).or_insert(physical_len);
        // The finalize lock makes this freshness observation atomic with the
        // materialization below and with every other scope's finalize and
        // direct append, so a file is fresh here iff no committed bytes have
        // reached it yet. A concurrent scope that staged the same new file
        // resolves its own hint at its own finalize, after ours — never both.
        if offset == 0 && magic_applied.insert(path.clone()) {
            if let Some(magic) = magic_hint {
                let mut with_magic = Vec::with_capacity(magic.len() + bytes.len());
                with_magic.extend_from_slice(&magic);
                with_magic.extend_from_slice(&bytes);
                bytes = with_magic;
            }
        }
        next_offsets.insert(path.clone(), offset.saturating_add(bytes.len() as u64));
        assigned.push((path, offset, bytes));
    }
    if assigned.is_empty() {
        apply_removals(&removals);
        return Ok(());
    }

    let payload = encode_record(&table_dir, &assigned)?;
    if payload.len() > MAX_RECORD_BYTES {
        return Err(TaibaiError::Storage(
            "statement commit record exceeds maximum size".into(),
        ));
    }
    let mut frame = Vec::with_capacity(FRAME_HEADER + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    let crc = {
        let mut hasher = Hasher::new();
        hasher.update(&payload);
        hasher.finalize()
    };
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&payload);

    let path = log_path(&table_dir);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let fresh = fs::metadata(&path).map(|meta| meta.len() == 0).unwrap_or(true);
    {
        let mut log = OpenOptions::new().create(true).append(true).open(&path)?;
        if fresh {
            log.write_all(COMMIT_MAGIC)?;
        }
        log.write_all(&frame)?;
        log.sync_all()?;
    }

    apply_ops(&assigned, false)?;

    let log_len = fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
    if log_len > CHECKPOINT_THRESHOLD_BYTES {
        // Rare compaction of the commit log: make all current log ops durable
        // in their target files first, then reset the log. Idempotent.
        let ops = read_log_ops(&table_dir, true)?;
        apply_ops(&ops, true)?;
        write_empty_checkpoint(&table_dir)?;
    }
    apply_removals(&removals);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn count_frames(log: &[u8]) -> usize {
        assert_eq!(&log[..8], COMMIT_MAGIC);
        let mut pos = 8;
        let mut frames = 0;
        while pos < log.len() {
            let len = u32::from_le_bytes(log[pos..pos + 4].try_into().unwrap()) as usize;
            pos += FRAME_HEADER + len;
            frames += 1;
        }
        assert_eq!(pos, log.len());
        frames
    }

    #[test]
    fn scope_commit_materializes_all_ops_with_one_record() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path();
        let index_file = table.join("indexes/unique/idx/delta.tbi");
        let dv_file = table.join("deletions/dv.log");

        let scope = begin(table);
        append_file_bytes(&index_file, Some(b"IDX1"), b"aaa", true).unwrap();
        append_file_bytes(&dv_file, Some(b"DEL1"), b"bbb", true).unwrap();
        append_file_bytes(&index_file, None, b"ccc", true).unwrap();
        scope.commit().unwrap();

        assert_eq!(fs::read(&index_file).unwrap(), b"IDX1aaaccc");
        assert_eq!(fs::read(&dv_file).unwrap(), b"DEL1bbb");
        let log = fs::read(log_path(table)).unwrap();
        assert_eq!(count_frames(&log), 1);
    }

    #[test]
    fn flush_active_keeps_scope_open_and_appends_next_record() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path();
        let target = table.join("indexes/unique/delta.tbi");

        let scope = begin(table);
        append_file_bytes(&target, Some(b"MAG!"), b"one", true).unwrap();
        flush_active().unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"MAG!one");
        append_file_bytes(&target, None, b"two", true).unwrap();
        scope.commit().unwrap();

        assert_eq!(fs::read(&target).unwrap(), b"MAG!onetwo");
        let log = fs::read(log_path(table)).unwrap();
        assert_eq!(count_frames(&log), 2);
    }

    #[test]
    fn recover_table_replays_committed_ops_missing_from_target() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path();
        let target = table.join("indexes/unique/delta.tbi");
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        fs::write(&target, b"old").unwrap();

        let scope = begin(table);
        append_file_bytes(&target, None, b"new", true).unwrap();
        scope.commit().unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"oldnew");

        // Simulate a crash after the commit log fsync but before the target
        // file materialization reached disk.
        fs::write(&target, b"old").unwrap();
        recover_table(table).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"oldnew");
        assert_eq!(fs::read(log_path(table)).unwrap(), COMMIT_MAGIC);
    }

    #[test]
    fn torn_trailing_record_is_truncated_and_valid_prefix_kept() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path();
        let target = table.join("deletions/dv.log");
        let scope = begin(table);
        append_file_bytes(&target, Some(b"DEL1"), b"payload", true).unwrap();
        scope.commit().unwrap();

        let log_path = log_path(table);
        let mut log = fs::read(&log_path).unwrap();
        let valid_len = log.len();
        log.extend_from_slice(&[0x20, 0x00, 0x00, 0x00, 0xAA]);
        fs::write(&log_path, &log).unwrap();

        let ops = read_log_ops(table, true).unwrap();
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0].0, target);
        assert_eq!(fs::metadata(&log_path).unwrap().len() as usize, valid_len);
    }

    #[test]
    fn corrupt_record_crc_fails_recovery() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path();
        let log_path = log_path(table);
        fs::create_dir_all(log_path.parent().unwrap()).unwrap();
        let payload = encode_record(table, &[(table.join("x.bin"), 0, b"payload".to_vec())]).unwrap();
        let mut log = Vec::new();
        log.extend_from_slice(COMMIT_MAGIC);
        log.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        log.extend_from_slice(&0xDEAD_BEEFu32.to_le_bytes());
        log.extend_from_slice(&payload);
        fs::write(&log_path, log).unwrap();

        assert!(read_log_ops(table, true).is_err());
    }

    #[test]
    fn incomplete_magic_is_treated_as_uncommitted() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path();
        let log_path = log_path(table);
        fs::create_dir_all(log_path.parent().unwrap()).unwrap();
        fs::write(&log_path, b"TBS").unwrap();

        assert!(read_log_ops(table, true).unwrap().is_empty());
        assert_eq!(fs::metadata(&log_path).unwrap().len(), 0);
    }

    #[test]
    fn deferred_removal_waits_for_commit_and_is_discarded_on_abort() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path();
        let target = table.join("indexes/unique/delta.tbi");
        let guard_file = table.join("memtable_tail/x.1.guard");
        fs::create_dir_all(guard_file.parent().unwrap()).unwrap();
        fs::write(&guard_file, b"guard").unwrap();

        let outside = tempfile::tempdir().unwrap();
        let scope = begin(table);
        assert!(defer_remove_file(&guard_file));
        assert!(!defer_remove_file(&outside.path().join("outside.bin")));
        append_file_bytes(&target, Some(b"MAG!"), b"data", true).unwrap();
        assert!(guard_file.exists());
        scope.commit().unwrap();
        assert!(!guard_file.exists());
        assert_eq!(fs::read(&target).unwrap(), b"MAG!data");

        fs::write(&guard_file, b"guard").unwrap();
        let scope = begin(table);
        assert!(defer_remove_file(&guard_file));
        scope.abort();
        assert!(guard_file.exists());
    }

    #[test]
    fn rewrite_guard_and_scope_are_mutually_exclusive() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path();
        let scope = begin(table);
        assert!(scope_active_for_table(table));
        assert!(ComponentRewriteGuard::try_acquire(table).is_none());
        scope.abort();
        assert!(!scope_active_for_table(table));

        let rewrite = ComponentRewriteGuard::try_acquire(table).unwrap();
        assert!(!scope_active_for_table(table));
        drop(rewrite);
        let scope = begin(table);
        assert!(scope_active_for_table(table));
        scope.abort();
    }

    #[test]
    fn other_thread_scope_detection_ignores_only_the_current_thread() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path().to_path_buf();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();
        let worker_table = table.clone();
        let handle = std::thread::spawn(move || {
            let scope = begin(&worker_table);
            started_tx.send(()).unwrap();
            stop_rx.recv().unwrap();
            scope.abort();
        });
        started_rx.recv().unwrap();
        assert!(other_thread_scope_active_for_table(&table));
        let own = begin(&table);
        assert!(
            other_thread_scope_active_for_table(&table),
            "a second active scope means another thread is still pending"
        );
        own.abort();
        stop_tx.send(()).unwrap();
        handle.join().unwrap();
        assert!(!other_thread_scope_active_for_table(&table));

        let own = begin(&table);
        assert!(!other_thread_scope_active_for_table(&table));
        own.abort();
    }

    /// Both scopes stage while the target file is still absent; only the
    /// finalize-time decision (under the global lock) may prepend magic.
    /// Deciding at stage time used to leave magic bytes mid-file.
    #[test]
    fn two_concurrent_scopes_staging_a_fresh_file_write_magic_once() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path().to_path_buf();
        let target = table.join("deletions/dv.log");

        let (tx1, rx1) = std::sync::mpsc::channel::<StatementScopeGuard>();
        let t1_table = table.clone();
        let t1_target = target.clone();
        let h1 = std::thread::spawn(move || {
            let scope = begin(&t1_table);
            append_file_bytes(&t1_target, Some(b"DEL1"), b"aaa", true).unwrap();
            tx1.send(scope).unwrap();
        });
        h1.join().unwrap();

        let (tx2, rx2) = std::sync::mpsc::channel::<StatementScopeGuard>();
        let t2_table = table.clone();
        let t2_target = target.clone();
        let h2 = std::thread::spawn(move || {
            let scope = begin(&t2_table);
            // The first scope has staged but not committed, so this stage
            // observes the same absent file.
            append_file_bytes(&t2_target, Some(b"DEL1"), b"bbb", true).unwrap();
            tx2.send(scope).unwrap();
        });
        h2.join().unwrap();
        assert!(!target.exists(), "neither scope may have materialized yet");

        rx1.recv().unwrap().commit().unwrap();
        rx2.recv().unwrap().commit().unwrap();

        assert_eq!(fs::read(&target).unwrap(), b"DEL1aaabbb");
        recover_table(&table).unwrap();
        assert_eq!(
            fs::read(&target).unwrap(),
            b"DEL1aaabbb",
            "replay must reproduce the same bytes"
        );
    }

    #[test]
    fn staging_beyond_the_budget_fails_the_append_and_leaves_no_bytes() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path();
        let target = table.join("deletions/dv.log");
        TEST_STAGED_BYTES_BUDGET.store(64 * 1024, std::sync::atomic::Ordering::Relaxed);

        let scope = begin(table);
        let body = vec![0u8; 30 * 1024];
        append_file_bytes(&target, Some(b"DEL1"), &body, true).unwrap();
        append_file_bytes(&target, None, &body, true).unwrap();
        let error = append_file_bytes(&target, None, &body, true).unwrap_err();
        assert!(
            error.to_string().contains("budget"),
            "unexpected error: {error}"
        );
        scope.abort();

        TEST_STAGED_BYTES_BUDGET.store(0, std::sync::atomic::Ordering::Relaxed);
        assert!(!target.exists(), "staged bytes must never reach the disk");
    }
}
