//! Replication bridge: sidecar emission to the replication log and
//! application of replicated raw frames on standbys.

use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, RwLock};

use uuid::Uuid;

use crate::common::error::{Result, TaibaiError};

use super::api::*;
use super::committer::*;
use super::format::*;
use super::generations::*;
use super::sidecar::*;

/// Replication logs keyed by data-directory root. Multiple engines in one
/// process (tests, embedded instances) each have their own log; a table's
/// writes must only publish to the log that owns its data directory.
static REPLICATION_LOGS: OnceLock<RwLock<HashMap<PathBuf, Arc<crate::storage::replication::RepLog>>>> =
    OnceLock::new();

fn logs() -> &'static RwLock<HashMap<PathBuf, Arc<crate::storage::replication::RepLog>>> {
    REPLICATION_LOGS.get_or_init(|| RwLock::new(HashMap::new()))
}

fn normalize_root(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn table_data_root(table_dir: &Path) -> Option<PathBuf> {
    let db_dir = table_dir.parent()?;
    let root = db_dir.parent()?;
    Some(normalize_root(root))
}

fn log_for_root(root: &Path) -> Option<Arc<crate::storage::replication::RepLog>> {
    let key = normalize_root(root);
    logs()
        .read()
        .unwrap_or_else(|poison| poison.into_inner())
        .get(&key)
        .cloned()
}

fn log_for_table(table_dir: &Path) -> Option<Arc<crate::storage::replication::RepLog>> {
    let root = table_data_root(table_dir)?;
    logs()
        .read()
        .unwrap_or_else(|poison| poison.into_inner())
        .get(&root)
        .cloned()
}

/// Wire the replication log for a data directory (primary only). Sidecars
/// and durable-tail writes are routed to the log that owns their table.
pub fn set_rep_log(data_dir: &Path, log: Arc<crate::storage::replication::RepLog>) {
    logs()
        .write()
        .unwrap_or_else(|poison| poison.into_inner())
        .insert(normalize_root(data_dir), log);
}

pub(crate) fn replication_enabled(table_dir: &Path) -> bool {
    let Some(root) = table_data_root(table_dir) else {
        return false;
    };
    logs()
        .read()
        .unwrap_or_else(|poison| poison.into_inner())
        .contains_key(&root)
}

fn replication_topic(table_dir: &Path) -> Option<(String, String)> {
    let db = table_dir
        .parent()
        .and_then(|parent| parent.file_name())
        .map(|name| name.to_string_lossy().into_owned())?;
    let table = table_dir
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())?;
    Some((db, table))
}

/// Enqueue all events produced by one durable statement commit, in causal
/// order. Callers emit only after the local commit is durable, so the
/// standby never observes operations the primary rolled back or failed to
/// materialize. `RepLog::enqueue` records a publication gap on failure.
pub(crate) fn publish_replication_events(
    table_dir: &Path,
    events: Vec<crate::storage::replication::ReplicationEvent>,
) {
    let Some(log) = log_for_table(table_dir) else {
        return;
    };
    for event in events {
        log.enqueue(event);
    }
}

pub(crate) fn publish_replication_events_root(
    root: &Path,
    events: Vec<crate::storage::replication::ReplicationEvent>,
) {
    let Some(log) = log_for_root(root) else {
        return;
    };
    for event in events {
        log.enqueue(event);
    }
}

/// Record that a locally durable decision could not publish all of its
/// replication events (I/O error after the commit decision, materialization
/// failure). Standbys must bootstrap rather than resume across the hole.
pub(crate) fn record_replication_gap(table_dir: &Path) {
    if let Some(log) = log_for_table(table_dir) {
        log.record_publication_gap();
    }
}

pub(crate) fn record_replication_gap_root(root: &Path) {
    if let Some(log) = log_for_root(root) {
        log.record_publication_gap();
    }
}

pub(crate) fn sidecar_replication_event(
    table_dir: &Path,
    id: Uuid,
    is_update: bool,
    sequence: u64,
    payload: &[u8],
) -> Option<crate::storage::replication::ReplicationEvent> {
    if !replication_enabled(table_dir) {
        return None;
    }
    let (db, table) = replication_topic(table_dir)?;
    Some(
        crate::storage::replication::ReplicationEvent::TailMutation {
            db,
            table,
            memtable_id: id,
            is_update,
            sequence,
            payload: payload.to_vec(),
        },
    )
}

pub(crate) fn tail_replace_replication_event(
    table_dir: &Path,
    id: Uuid,
    partition: &str,
    sequence: u64,
    payload: &[u8],
) -> Option<crate::storage::replication::ReplicationEvent> {
    if !replication_enabled(table_dir) {
        return None;
    }
    let (db, table) = replication_topic(table_dir)?;
    Some(
        crate::storage::replication::ReplicationEvent::TailReplace {
            db,
            table,
            memtable_id: id,
            partition: partition.to_string(),
            sequence,
            payload: payload.to_vec(),
        },
    )
}

pub(crate) fn tail_clear_replication_event(
    table_dir: &Path,
    id: Uuid,
    sequence: u64,
) -> Option<crate::storage::replication::ReplicationEvent> {
    if !replication_enabled(table_dir) {
        return None;
    }
    let (db, table) = replication_topic(table_dir)?;
    Some(
        crate::storage::replication::ReplicationEvent::TailClear {
            db,
            table,
            memtable_id: id,
            sequence,
        },
    )
}

pub(crate) fn tail_append_replication_event(
    table_dir: &Path,
    id: Uuid,
    partition: &str,
    first_lsn: u64,
    last_lsn: u64,
    frames: &[u8],
) -> Option<crate::storage::replication::ReplicationEvent> {
    if !replication_enabled(table_dir) {
        return None;
    }
    let (db, table) = replication_topic(table_dir)?;
    Some(
        crate::storage::replication::ReplicationEvent::TailAppend {
            db,
            table,
            partition: partition.to_string(),
            memtable_id: id,
            first_lsn,
            last_lsn,
            frames: frames.to_vec(),
        },
    )
}

/// Ship one just-written sidecar to standbys. Best-effort enqueue: the
/// event ring persists events in dequeue order, and callers drain the tail
/// committer before writing a sidecar, so the standby applies prior append
/// frames first — exactly the primary's on-disk order.
pub(super) fn emit_sidecar_replication(
    table_dir: &Path,
    id: Uuid,
    is_update: bool,
    sequence: u64,
    payload: &[u8],
) {
    if let Some(event) = sidecar_replication_event(table_dir, id, is_update, sequence, payload) {
        publish_replication_events(table_dir, vec![event]);
    }
}

/// Standby apply of a `ReplicationEvent::TailMutation`: validate the
/// payload decodes (fail loudly on corruption), then write it as this
/// node's own sidecar generation against the same tail. Replays are
/// idempotent — a duplicate delete removes already-removed positions, a
/// duplicate update rewrites the same values.
pub fn apply_replicated_sidecar(
    table_dir: &Path,
    id: Uuid,
    is_update: bool,
    sequence: u64,
    payload: &[u8],
) -> Result<()> {
    // Decode purely to validate: applying garbage positions or an invalid
    // update set at recovery would corrupt the standby's tail state.
    if is_update {
        decode_update_set(payload)?;
    } else {
        decode_delete_positions(payload)?;
    }
    let tail_dir = table_dir.join(TAIL_DIR);
    fs::create_dir_all(&tail_dir)?;
    // The PRIMARY's sequence names the file: replaying an event (crash
    // before the seq watermark persists) replaces the same generation
    // instead of duplicating it — delete positions are not idempotent on
    // their own. Events apply in primary order, so the borrowed sequences
    // order the standby's generations exactly as the primary's.
    let extension = if is_update { "upd" } else { "del" };
    let stem = format!("{}.{}", id.simple(), sequence);
    let tmp_path = tail_dir.join(format!(".{stem}.{extension}.tmp"));
    let final_path = tail_dir.join(format!("{stem}.{extension}"));
    // A replayed event rewrites the same generation; remove a stale tmp from
    // a crashed attempt and replace atomically (Windows rename refuses an
    // existing destination).
    let _ = fs::remove_file(&tmp_path);
    write_new_synced(&tmp_path, payload)?;
    if let Err(error) = crate::storage::segment::meta::atomic_replace(&tmp_path, &final_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(error);
    }
    sync_dir_best_effort(&tail_dir);
    Ok(())
}

fn validate_tail_payload(payload: &[u8], expected_partition: &str) -> Result<u64> {
    if payload.len() < 8 {
        return Err(TaibaiError::Storage(
            "replicated tail replace payload is truncated".into(),
        ));
    }
    let magic = u32::from_le_bytes(payload[0..4].try_into().unwrap());
    if TailFormat::from_magic(magic).is_none() {
        return Err(TaibaiError::Storage(
            "replicated tail replace payload has an unsupported magic".into(),
        ));
    }
    let partition_len = u32::from_le_bytes(payload[4..8].try_into().unwrap()) as usize;
    let key_start = 8usize;
    let key_end = key_start
        .checked_add(partition_len)
        .ok_or_else(|| TaibaiError::Storage("replicated tail partition length overflow".into()))?;
    if key_end > payload.len() {
        return Err(TaibaiError::Storage(
            "replicated tail replace header is truncated".into(),
        ));
    }
    let partition = std::str::from_utf8(&payload[key_start..key_end])
        .map_err(|_| TaibaiError::Storage("replicated tail partition key is not UTF-8".into()))?;
    if partition != expected_partition {
        return Err(TaibaiError::Storage(format!(
            "replicated tail partition '{}' does not match event '{}'",
            partition, expected_partition
        )));
    }
    scan_tail_log_rows(payload).ok_or_else(|| {
        TaibaiError::Storage("replicated tail replace payload failed validation".into())
    })
}

/// Standby apply of `TailReplace`: validate the snapshot, install it under
/// the primary's generation sequence, and drop every generation it
/// supersedes (older tails, sidecars, guards). Returns the snapshot's row
/// count for memtable registration.
pub(crate) fn apply_replicated_tail_replace(
    table_dir: &Path,
    id: Uuid,
    partition: &str,
    sequence: u64,
    payload: &[u8],
) -> Result<u64> {
    let rows = validate_tail_payload(payload, partition)?;
    let tail_dir = table_dir.join(TAIL_DIR);
    fs::create_dir_all(&tail_dir)?;
    let stem = format!("{}.{}", id.simple(), sequence);
    let tmp_path = tail_dir.join(format!(".{stem}.tail.tmp"));
    let final_path = tail_dir.join(format!("{stem}.tail"));
    let _ = fs::remove_file(&tmp_path);
    write_new_synced(&tmp_path, payload)?;
    if let Err(error) = crate::storage::segment::meta::atomic_replace(&tmp_path, &final_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(error);
    }
    sync_dir_best_effort(&tail_dir);
    remove_other_generations(&tail_dir, id, &final_path)?;
    Ok(rows)
}

/// Standby apply of `TailClear`: install the clear tombstone under the
/// primary's generation sequence and remove the superseded tail generations.
/// Idempotent on replay because the marker replaces the same path.
pub(crate) fn apply_replicated_tail_clear(
    table_dir: &Path,
    id: Uuid,
    sequence: u64,
) -> Result<()> {
    let tail_dir = table_dir.join(TAIL_DIR);
    fs::create_dir_all(&tail_dir)?;
    let stem = format!("{}.{}", id.simple(), sequence);
    let tmp_path = tail_dir.join(format!(".{stem}.clear.tmp"));
    let final_path = tail_dir.join(format!("{stem}.clear"));
    let _ = fs::remove_file(&tmp_path);
    write_new_synced(&tmp_path, &TAIL_MAGIC.to_le_bytes())?;
    if let Err(error) = crate::storage::segment::meta::atomic_replace(&tmp_path, &final_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(error);
    }
    sync_dir_best_effort(&tail_dir);
    remove_other_generations(&tail_dir, id, &final_path)?;
    Ok(())
}

/// Newest live tail file for a memtable, applying the same clear/flush-intent
/// arbitration as crash recovery. Used by the spill path.
/// Standby replication apply: append already-encoded V3 frames to the
/// memtable's tail file, creating the generation on first append. Durable
/// before returning (fsync), matching the standby's strict write semantics.
pub fn append_raw_frames(
    table_dir: &Path,
    id: Uuid,
    partition_key: &str,
    frames: &[u8],
) -> Result<()> {
    let tail_dir = table_dir.join(TAIL_DIR);
    fs::create_dir_all(&tail_dir)?;
    if let Some(path) = live_tail_path(table_dir, id)? {
        let mut file = fs::OpenOptions::new().append(true).open(&path)?;
        file.write_all(frames)?;
        file.sync_all()?;
        return Ok(());
    }
    let (mut file, tmp_path, final_path) = create_tail_log_file(&tail_dir, id, partition_key)?;
    file.write_all(frames)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp_path, &final_path)?;
    Ok(())
}

/// Sum of the `rows` fields across V3 frames in a buffer (header walk only).
pub fn count_v3_frame_rows(frames: &[u8]) -> u64 {
    let mut rows = 0u64;
    let mut offset = 0usize;
    while offset + 32 <= frames.len() {
        let payload_len =
            u64::from_le_bytes(frames[offset..offset + 8].try_into().unwrap()) as usize;
        let frame_rows = u64::from_le_bytes(frames[offset + 8..offset + 16].try_into().unwrap());
        let frame_end = offset + 32 + payload_len + 4;
        if frame_end > frames.len() {
            break;
        }
        rows = rows.saturating_add(frame_rows);
        offset = frame_end;
    }
    rows
}
