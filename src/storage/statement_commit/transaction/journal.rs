//! A single pending decision per data root. The caller holds finalize_lock
//! from offset allocation through durable retirement. A pending decision
//! fences subsequent writes, including component rewrites and checkpoints.

use super::decision;
use super::super::{recovery::Operation, MAX_RECORD_BYTES};
use super::{Result, TaibaiError, Uuid};
use crate::storage::segment::meta::{atomic_replace, sync_parent_dir};
use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

const DIRECTORY: &str = ".taibai-txn";
const PENDING: &str = "pending.redo";
const RETIRED: &str = "retired.redo";
const FRAME_OVERHEAD: usize = 8 + 16 + 4 + 4;

fn invalid(reason: &str) -> TaibaiError {
    TaibaiError::Storage(format!("transaction journal: {reason}"))
}

fn pending_path(root: &Path) -> PathBuf {
    root.join(DIRECTORY).join(PENDING)
}

fn pending_roots() -> &'static Mutex<HashSet<PathBuf>> {
    static ROOTS: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
    ROOTS.get_or_init(|| Mutex::new(HashSet::new()))
}

fn register_pending_root(root: &Path) {
    pending_roots()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(root.to_path_buf());
}

fn unregister_pending_root(root: &Path) {
    pending_roots()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(root);
}

/// Runtime write fence for an unresolved decision: once published, no new
/// append, statement commit, checkpoint or component rewrite may touch a
/// target under `root` until recovery retires it. Without this, a failed
/// materialization leaves a live server free to append past the decision's
/// recorded ranges, making restart recovery fail validation permanently.
pub(crate) fn ensure_no_pending_decision(path: &Path) -> Result<()> {
    let roots = pending_roots().lock().unwrap_or_else(|e| e.into_inner());
    if roots.iter().any(|root| path.starts_with(root)) {
        return Err(invalid("previous decision requires recovery before new writes"));
    }
    Ok(())
}

/// Never treat permission errors or an unexpected directory as an empty slot.
fn require_empty(root: &Path) -> Result<()> {
    match fs::symlink_metadata(pending_path(root)) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
        Ok(_) => Err(invalid("previous decision requires recovery")),
    }
}

/// A prepared file is not a commit. Startup ignores all temporary files.
pub(super) struct PreparedDecision {
    root: PathBuf,
    temporary: PathBuf,
}

impl Drop for PreparedDecision {
    fn drop(&mut self) {
        // Never remove the published name, even after a failed directory sync.
        let _ = fs::remove_file(&self.temporary);
    }
}

/// Reject impossible append destinations before publishing a decision.
/// A missing directory may be created during materialization, but an
/// existing non-directory ancestor cannot become a valid parent. Some
/// platforms report NotFound for both cases when probing the leaf.
/// Recovery still validates targets independently after the decision.
fn preflight_target_parents(root: &Path, ops: &[Operation]) -> Result<()> {
    use std::collections::HashSet;
    let mut checked = HashSet::new();
    for (target, _, _) in ops {
        let relative = target.strip_prefix(root)
            .map_err(|_| invalid("target outside data root"))?;
        let parent = relative.parent()
            .ok_or_else(|| invalid("target has no parent"))?;
        let mut current = root.to_path_buf();
        for part in parent.components() {
            let std::path::Component::Normal(name) = part else {
                return Err(invalid("invalid target directory component"));
            };
            current.push(name);
            if !checked.insert(current.clone()) {
                continue;
            }
            match fs::symlink_metadata(&current) {
                Ok(meta) if meta.is_dir() => {}
                Ok(_) => return Err(TaibaiError::Storage(format!(
                    "transaction target parent is not a directory: {}",
                    current.display()
                ))),
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    Ok(())
}

impl PreparedDecision {
    pub(super) fn prepare(root: &Path, id: Uuid, ops: &[Operation]) -> Result<Self> {
        require_empty(root)?;
        let frame = decision::encode(root, id, ops)?;
        preflight_target_parents(root, ops)?;
        let directory = root.join(DIRECTORY);
        fs::create_dir_all(&directory)?;
        sync_parent_dir(&directory)?;
        let temporary = directory.join(format!("{}.tmp", Uuid::new_v4()));
        let mut file = OpenOptions::new().create_new(true).write(true).open(&temporary)?;
        let prepared = Self { root: root.to_owned(), temporary };
        let result = file.write_all(&frame).and_then(|_| file.sync_all());
        drop(file);
        result?;
        Ok(prepared)
    }

    /// Only call inside the state machine's decision closure. A failure here
    /// is not evidence that the decision was absent after a power loss.
    pub(super) fn publish(self) -> Result<()> {
        require_empty(&self.root)?;
        let pending = pending_path(&self.root);
        atomic_replace(&self.temporary, &pending)?;
        register_pending_root(&self.root);
        sync_parent_dir(&pending)
    }
}

/// Read and validate the entire decision before touching any component.
pub(super) fn read_pending(root: &Path) -> Result<Option<(Uuid, Vec<Operation>)>> {
    let path = pending_path(root);
    let meta = match fs::symlink_metadata(&path) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
        Ok(meta) => meta,
    };
    let limit = (MAX_RECORD_BYTES + FRAME_OVERHEAD) as u64;
    if !meta.is_file() || meta.len() < FRAME_OVERHEAD as u64 || meta.len() > limit {
        return Err(invalid("invalid pending decision file"));
    }
    let mut frame = Vec::new();
    File::open(&path)?.take(limit + 1).read_to_end(&mut frame)?;
    if frame.len() as u64 != meta.len() {
        return Err(invalid("pending decision changed while reading"));
    }
    let id = Uuid::from_slice(&frame[8..24]).map_err(|_| invalid("invalid identity"))?;
    let ops = decision::decode(root, id, &frame)?;
    Ok(Some((id, ops)))
}

/// Retire only after every target is synchronized. Rename instead of unlink
/// so Windows uses the same write-through primitive as publication.
fn retire(root: &Path) -> Result<()> {
    let pending = pending_path(root);
    let retired = pending.with_file_name(RETIRED);
    atomic_replace(&pending, &retired)?;
    unregister_pending_root(root);
    sync_parent_dir(&retired)?;
    // The retired name is never replayed. Cleanup is not a commit boundary.
    let _ = fs::remove_file(retired);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn operations(root: &Path) -> Vec<Operation> {
        vec![
            (root.join("db/a/deletions/a.log"), 0, vec![1, 2]),
            (root.join("db/b/memtable_tail/b.tail"), 0, vec![3, 4]),
        ]
    }

    #[test]
    fn preparation_is_not_a_commit() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let prepared = PreparedDecision::prepare(root, Uuid::new_v4(), &operations(root)).unwrap();
        assert!(prepared.temporary.is_file());
        assert!(read_pending(root).unwrap().is_none());
        let temporary = prepared.temporary.clone();
        drop(prepared);
        assert!(!temporary.try_exists().unwrap());
        assert!(read_pending(root).unwrap().is_none());
    }

    #[test]
    fn pending_decision_cannot_be_replaced_by_another_prepare() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let id = Uuid::new_v4();
        let ops = operations(root);
        let first = PreparedDecision::prepare(root, id, &ops).unwrap();
        let second = PreparedDecision::prepare(root, Uuid::new_v4(), &ops).unwrap();
        first.publish().unwrap();
        assert!(second.publish().is_err());
        assert!(PreparedDecision::prepare(root, Uuid::new_v4(), &ops).is_err());
        assert_eq!(read_pending(root).unwrap(), Some((id, ops.clone())));
        super::super::super::apply_ops(&ops, true).unwrap();
        retire(root).unwrap();
        assert!(read_pending(root).unwrap().is_none());
        for (path, _, expected) in ops {
            assert_eq!(fs::read(path).unwrap(), expected);
        }
    }

    #[test]
    fn damaged_pending_decision_is_preserved_and_blocks_reuse() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let ops = operations(root);
        PreparedDecision::prepare(root, Uuid::new_v4(), &ops).unwrap().publish().unwrap();
        let path = pending_path(root);
        let mut frame = fs::read(&path).unwrap();
        frame[28] ^= 1;
        fs::write(&path, &frame).unwrap();
        assert!(read_pending(root).is_err());
        assert!(PreparedDecision::prepare(root, Uuid::new_v4(), &ops).is_err());
        assert_eq!(fs::read(path).unwrap(), frame);
        assert!(ops.iter().all(|(target, _, _)| !target.try_exists().unwrap()));
    }
}

/// Startup only, after DDL recovery and legacy statement replay, before
/// any component loader or background writer can observe these files.
pub(super) fn recover_pending(root: &Path) -> Result<()> {
    let _guard = super::super::finalize_lock().lock().unwrap_or_else(|e| e.into_inner());
    match fs::symlink_metadata(pending_path(root)) {
        Ok(_) => register_pending_root(root),
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    let Some((id, ops)) = read_pending(root)? else {
        return Ok(());
    };
    apply_decision_locked(root, &ops)?;
    tracing::info!(decision = %id, operations = ops.len(), "recovered cross-table decision");
    Ok(())
}

/// A crash may leave any prefix of an append on disk. Never manufacture a
/// missing base, overwrite conflicting bytes, or truncate a newer append.
fn validate_targets(ops: &[Operation]) -> Result<()> {
    use std::collections::HashMap;
    use std::io::{Seek, SeekFrom};
    let mut ranges = HashMap::new();
    for (path, offset, bytes) in ops {
        let end = offset.checked_add(bytes.len() as u64)
            .ok_or_else(|| invalid("target offset overflow"))?;
        ranges.entry(path).or_insert((*offset, end)).1 = end;
    }
    for (path, (begin, end)) in ranges {
        let len = match fs::symlink_metadata(path) {
            Ok(meta) if meta.is_file() => meta.len(),
            Ok(_) => return Err(invalid("target is not a regular file")),
            Err(e) if e.kind() == ErrorKind::NotFound => 0,
            Err(e) => return Err(e.into()),
        };
        if len < begin || len > end {
            return Err(invalid("target length outside decision range"));
        }
    }
    let mut buf = [0u8; 16384];
    for (path, offset, bytes) in ops {
        let mut file = match File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        let overlap = file.metadata()?.len().saturating_sub(*offset).min(bytes.len() as u64);
        if overlap == 0 { continue; }
        file.seek(SeekFrom::Start(*offset))?;
        for expected in bytes[..overlap as usize].chunks(buf.len()) {
            let actual = &mut buf[..expected.len()];
            file.read_exact(actual)?;
            if &*actual != expected {
                return Err(invalid("existing bytes conflict with pending decision"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod recovery_tests {
    use super::*;

    fn prepare(root: &Path) -> Vec<Operation> {
        let a = root.join("db/a/deletions/a.log");
        let b = root.join("db/b/memtable_tail/b.tail");
        for path in [&a, &b] {
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, [9, 8]).unwrap();
        }
        let ops = vec![(a.clone(), 2, vec![1, 2]), (b, 2, vec![3, 4]), (a, 4, vec![5, 6])];
        PreparedDecision::prepare(root, Uuid::new_v4(), &ops).unwrap().publish().unwrap();
        ops
    }

    #[test]
    fn replay_every_partial_cross_table_append_is_idempotent() {
        for a_len in 0..=4 {
            for b_len in 0..=2 {
                let dir = tempfile::tempdir().unwrap();
                let root = dir.path();
                let ops = prepare(root);
                let a = &ops[0].0;
                let b = &ops[1].0;
                let expected_a = [9, 8, 1, 2, 5, 6];
                let expected_b = [9, 8, 3, 4];
                fs::write(a, &expected_a[..2 + a_len]).unwrap();
                fs::write(b, &expected_b[..2 + b_len]).unwrap();
                recover_pending(root).unwrap();
                assert!(read_pending(root).unwrap().is_none());
                recover_pending(root).unwrap();
                assert_eq!(fs::read(a).unwrap(), expected_a);
                assert_eq!(fs::read(b).unwrap(), expected_b);
            }
        }
    }

    #[test]
    fn conflicting_second_table_blocks_all_writes_and_preserves_decision() {
        for bad in [vec![9], vec![9, 8, 7], vec![9, 8, 3, 4, 5]] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let ops = prepare(root);
            let before = fs::read(pending_path(root)).unwrap();
            fs::write(&ops[1].0, &bad).unwrap();
            assert!(recover_pending(root).is_err());
            assert_eq!(fs::read(&ops[0].0).unwrap(), [9, 8]);
            assert_eq!(fs::read(&ops[1].0).unwrap(), bad);
            assert_eq!(fs::read(pending_path(root)).unwrap(), before);
        }
    }

    #[test]
    fn missing_nonzero_base_is_not_recreated() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let ops = prepare(root);
        fs::remove_file(&ops[1].0).unwrap();
        assert!(recover_pending(root).is_err());
        assert!(!ops[1].0.try_exists().unwrap());
        assert_eq!(fs::read(&ops[0].0).unwrap(), [9, 8]);
        assert!(read_pending(root).unwrap().is_some());
    }
}

/// The caller owns finalize_lock from offset allocation through retirement.
/// Do not call recover_pending here: it acquires the same non-reentrant lock.
/// A missing or different decision must never count as successful application.
pub(super) fn materialize_decision_locked(root: &Path, expected: Uuid) -> Result<()> {
    let (actual, ops) = read_pending(root)?
        .ok_or_else(|| invalid("durable decision missing before materialization"))?;
    if actual != expected {
        return Err(invalid("pending decision identity mismatch"));
    }
    apply_decision_locked(root, &ops)
}

fn apply_decision_locked(root: &Path, ops: &[Operation]) -> Result<()> {
    validate_targets(ops)?;
    super::super::apply_ops(ops, true)?;
    retire(root)
}
