//! Standby replication applier: connects to the primary, replays the
//! physical operation stream, and serves reads from the converged data.
//!
//! Apply model (R1):
//! - `TailAppend` → fsync the V3 frames into the standby's local tail file
//!   and register/refresh a spilled memtable (lazy decode on first read).
//! - `SegmentUpdate` → fetch the segment bytes from the primary (atomic
//!   tmp+rename locally), then retire the memtables the segment supersedes.
//!
//! Durability: every applied seq is persisted (`<data>/wal/replication_applied`,
//! fsync + rename) at `ACK_EVERY` intervals; on restart the standby resumes
//! from that seq. When that seq has fallen behind the primary's event ring,
//! the primary answers the handshake with a consistent cut
//! (`REPL_BOOTSTRAP_BEGIN`) that the applier installs in place — see
//! [`apply_bootstrap`].

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use tokio_util::codec::Framed;

use crate::common::error::{Result, TaibaiError};
use crate::net::handler::build_error;
use crate::protocol::codec::MessageCodec;
use crate::protocol::message::{
    Message, MSG_TYPE_AUTH_FAIL, MSG_TYPE_AUTH_OK, MSG_TYPE_ERROR, MSG_TYPE_LOGIN, MSG_TYPE_OK,
    MSG_TYPE_REPL_ACK, MSG_TYPE_REPL_BOOTSTRAP_BEGIN, MSG_TYPE_REPL_BOOTSTRAP_DONE,
    MSG_TYPE_REPL_EVENT, MSG_TYPE_REPL_HELLO, MSG_TYPE_REPL_SEGMENT_CHUNK,
    MSG_TYPE_REPL_SEGMENT_FETCH, MSG_TYPE_REPL_SEGMENT_GONE,
};
use crate::storage::core::durable_tail::{append_raw_frames, count_v3_frame_rows};
use crate::storage::replication::bootstrap::{self, BootstrapCut};
use crate::storage::replication::{AppliedSeqState, ReplicationEvent};

use super::{apply_log, SegmentUpdateKind};

const MAX_MESSAGE_SIZE: usize = 256 * 1024 * 1024;
const ACK_EVERY: u64 = 256;

/// Byte cap on replication events deferred while a segment fetch is in flight.
const DEFERRED_EVENT_BUDGET_BYTES: u64 = 256 * 1024 * 1024;
const MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Debug, Clone)]
pub struct StandbyConfig {
    pub primary_addr: String,
    pub user: String,
    pub password: String,
    pub database: String,
}

/// Run the applier forever (reconnecting with exponential backoff). Spawned
/// on a dedicated thread by the server startup.
/// Handle for tests and graceful shutdown: `stop` ends the applier thread.
#[derive(Clone)]
pub struct ApplierHandle {
    pub stop: Arc<std::sync::atomic::AtomicBool>,
}

impl ApplierHandle {
    pub fn stop(&self) {
        use std::sync::atomic::Ordering;
        self.stop.store(true, Ordering::Release);
    }
}

pub fn spawn(engine: Arc<crate::sql::execution::Engine>, config: StandbyConfig) -> ApplierHandle {
    spawn_with_stop(
        engine,
        config,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    )
}

pub fn spawn_with_stop(
    engine: Arc<crate::sql::execution::Engine>,
    config: StandbyConfig,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> ApplierHandle {
    let handle = ApplierHandle {
        stop: Arc::clone(&stop),
    };
    std::thread::Builder::new()
        .name("taibai-standby".into())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("standby tokio runtime must build");
            runtime.block_on(run_forever(engine, config, stop));
        })
        .expect("failed to spawn standby replication thread");
    handle
}

async fn run_forever(
    engine: Arc<crate::sql::execution::Engine>,
    config: StandbyConfig,
    stop: Arc<std::sync::atomic::AtomicBool>,
) {
    use std::sync::atomic::Ordering;
    let mut backoff = Duration::from_secs(1);
    loop {
        if stop.load(Ordering::Acquire) {
            return;
        }
        let started = std::time::Instant::now();
        match connect_and_stream(&engine, &config, &stop).await {
            Ok(()) => unreachable!("replication stream only ends on error"),
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    backoff_ms = backoff.as_millis() as u64,
                    "replication stream ended; reconnecting"
                );
            }
        }
        if stop.load(Ordering::Acquire) {
            return;
        }
        // A connection that lasted a while resets the backoff.
        if started.elapsed() > MAX_BACKOFF {
            backoff = Duration::from_secs(1);
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn connect_and_stream(
    engine: &Arc<crate::sql::execution::Engine>,
    config: &StandbyConfig,
    stop: &Arc<std::sync::atomic::AtomicBool>,
) -> Result<()> {
    let wal = engine.data_dir().join("wal");
    std::fs::create_dir_all(&wal)?;
    let lease = std::fs::File::options().create(true).truncate(false).write(true).open(wal.join("replication_writer.lock"))?;
    lease.try_lock().map_err(|e| TaibaiError::Storage(format!("standby writer lock: {e}")))?;
    bootstrap::resume_install(engine)?;
    let tcp = tokio::net::TcpStream::connect(&config.primary_addr)
        .await
        .map_err(|error| TaibaiError::Storage(format!("connect primary: {error}")))?;
    let mut framed = Framed::new(tcp, MessageCodec::new(MAX_MESSAGE_SIZE));

    // LOGIN (payload mirrors net/client.rs: user, password, database, tz, streaming flag).
    let mut login = Vec::new();
    put_str(&mut login, &config.user);
    put_str(&mut login, &config.password);
    put_str(&mut login, &config.database);
    login.extend_from_slice(&0i32.to_le_bytes());
    login.push(0);
    framed
        .send(Message::new(MSG_TYPE_LOGIN, Bytes::from(login)))
        .await?;
    expect(&mut framed, &[MSG_TYPE_AUTH_OK, MSG_TYPE_AUTH_FAIL]).await?;

    let applied = AppliedSeqState::open(engine.data_dir())?;
    let mut hello = Vec::new();
    put_str(&mut hello, &config.user);
    put_str(&mut hello, &config.password);
    hello.extend_from_slice(&applied.applied().to_le_bytes());
    framed
        .send(Message::new(MSG_TYPE_REPL_HELLO, Bytes::from(hello)))
        .await?;

    tracing::info!(
        primary = %config.primary_addr,
        from_seq = applied.applied(),
        "replication stream connected"
    );

    // Deferred events buffered while a segment fetch is in flight, bounded
    // by DEFERRED_EVENT_BUDGET_BYTES: a GB-scale fetch under heavy write
    // traffic used to buffer every incoming TailAppend (up to ~16MB of
    // frames each) without limit. Blowing the budget fails the applier on
    // purpose — it reconnects and resumes from the persisted applied seq,
    // losing nothing.
    let mut deferred: VecDeque<(u64, ReplicationEvent, u64)> = VecDeque::new();
    let mut deferred_bytes: u64 = 0;
    // Cumulative live-row counts per tail path. Tails are append-only, so
    // each event adds exactly its own frames' rows; re-reading the whole
    // tail file per event (the old behavior) cost O(N²) bytes of I/O over
    // a replication session. Entries are re-seeded from the file whenever
    // a path is first seen (or after the conservative clear below).
    let mut tail_rows_cache: std::collections::HashMap<String, u64> =
        std::collections::HashMap::new();
    // Delete tombstones for segments the standby has not received yet: the
    // primary can tombstone an ACTIVE segment before any SegmentUpdate
    // shipped it. Queued rewrites are applied when the segment materializes.
    let (mut pending_rewrites, mut pending_retirements) = load_pending(engine.data_dir())?;
    let mut since_ack = 0u64;
    if let Some((seq, digest, bytes)) = applied.inflight()? {
        if seq != applied.applied().saturating_add(1) { return Err(TaibaiError::Storage("inflight replication sequence is not contiguous".into())); }
        let event = ReplicationEvent::decode(&bytes)?;
        if crc32fast::hash(&event.encode()) != digest { return Err(TaibaiError::Storage("inflight replication event checksum mismatch".into())); }
        apply(engine, &applied, seq, event, &mut framed, &mut deferred, &mut deferred_bytes, &mut tail_rows_cache, &mut pending_rewrites, &mut pending_retirements).await?;
    }
    loop {
        if stop.load(std::sync::atomic::Ordering::Acquire) {
            return Err(TaibaiError::Storage("applier stopped".into()));
        }
        if let Some((seq, event, event_bytes)) = deferred.pop_front() {
            deferred_bytes -= event_bytes;
            apply(
                engine,
                &applied,
                seq,
                event,
                &mut framed,
                &mut deferred,
                &mut deferred_bytes,
                &mut tail_rows_cache,
                &mut pending_rewrites,
                &mut pending_retirements,
            )
            .await?;
            since_ack += 1;
            if since_ack >= ACK_EVERY {
                send_ack(&mut framed, applied.applied()).await?;
                since_ack = 0;
            }
            continue;
        }
        let message = framed
            .next()
            .await
            .ok_or_else(|| TaibaiError::Storage("primary closed the stream".into()))??;
        match message.msg_type {
            MSG_TYPE_OK => {}
            MSG_TYPE_ERROR => {
                return Err(TaibaiError::Storage(format!(
                    "primary rejected the replication handshake: {}",
                    String::from_utf8_lossy(&message.payload)
                )));
            }
            MSG_TYPE_REPL_EVENT => {
                if message.payload.len() < 12 {
                    return Err(TaibaiError::Storage("REPL_EVENT truncated".into()));
                }
                let seq = u64::from_le_bytes(message.payload[..8].try_into().unwrap());
                let len = u32::from_le_bytes(message.payload[8..12].try_into().unwrap()) as usize;
                if message.payload.len() < 12 + len {
                    return Err(TaibaiError::Storage("REPL_EVENT payload truncated".into()));
                }
                let event = ReplicationEvent::decode(&message.payload[12..12 + len])?;
                if seq <= applied.applied() {
                    continue;
                }
                if seq != applied.applied().saturating_add(1) {
                    return Err(TaibaiError::Storage("replication sequence gap; reconnecting".into()));
                }
                // Stop check AFTER the frame arrives but BEFORE applying: a
                // dropped event is replayed by the next applier from the
                // persisted seq (exactly-once via the seq watermark).
                if stop.load(std::sync::atomic::Ordering::Acquire) {
                    return Err(TaibaiError::Storage("applier stopped".into()));
                }
                apply(
                    engine,
                    &applied,
                    seq,
                    event,
                    &mut framed,
                    &mut deferred,
                    &mut deferred_bytes,
                    &mut tail_rows_cache,
                    &mut pending_rewrites,
                    &mut pending_retirements,
                )
                .await?;
                since_ack += 1;
                if since_ack >= ACK_EVERY {
                    send_ack(&mut framed, applied.applied()).await?;
                    since_ack = 0;
                }
            }
            MSG_TYPE_REPL_BOOTSTRAP_BEGIN => {
                let cut = BootstrapCut::decode(&message.payload)?;
                tracing::warn!(
                    cut_seq = cut.seq,
                    db = %cut.db,
                    tables = cut.tables.len(),
                    "installing online bootstrap cut from the primary"
                );
                apply_bootstrap(
                    engine,
                    &mut framed,
                    &applied,
                    cut,
                    &mut deferred,
                    &mut deferred_bytes,
                    &mut tail_rows_cache,
                    &mut pending_rewrites,
                    &mut pending_retirements,
                )
                .await?;
                since_ack = 0;
            }
            other => {
                tracing::debug!(msg_type = other, "ignoring frame on replication stream");
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn apply(
    engine: &Arc<crate::sql::execution::Engine>,
    applied: &AppliedSeqState,
    seq: u64,
    event: ReplicationEvent,
    framed: &mut Framed<tokio::net::TcpStream, MessageCodec>,
    deferred: &mut VecDeque<(u64, ReplicationEvent, u64)>,
    deferred_bytes: &mut u64,
    tail_rows_cache: &mut std::collections::HashMap<String, u64>,
    pending_rewrites: &mut PendingRewrites,
    pending_retirements: &mut PendingRetirements,
) -> Result<()> {
    if seq <= applied.applied() { return Ok(()); }
    let event_bytes = event.encode();
    let digest = crc32fast::hash(&event_bytes);
    applied.prepare(seq, digest, &event_bytes)?;
    let track_pending = matches!(&event, ReplicationEvent::ManifestCommit { .. } | ReplicationEvent::SegmentUpdate { .. });
    let had_pending = !pending_rewrites.is_empty() || !pending_retirements.is_empty();
    match event {
        ReplicationEvent::TailAppend {
            db,
            table,
            partition,
            memtable_id,
            first_lsn,
            last_lsn,
            frames,
        } => {
            let table_dir = engine.data_dir().join(&db).join(&table);
            // Replay dedup: the applied watermark persists only AFTER the
            // tail append is fsynced, so a standby crash in that window
            // replays this event from the persisted (stale) seq. Re-appending
            // blindly would double the tail's rows. Skip when the tail
            // already covers the event's LSN range; fail loudly on a partial
            // overlap (cannot be patched safely).
            let replayed = match crate::storage::core::durable_tail::live_tail_path(
                &table_dir,
                memtable_id,
            )? {
                Some(path) => match crate::storage::core::durable_tail::tail_last_lsn(&path)? {
                    Some(tail_lsn) if tail_lsn >= last_lsn => true,
                    Some(tail_lsn) if tail_lsn >= first_lsn => {
                        return Err(TaibaiError::Storage(format!(
                                "replication replay for memtable {memtable_id} partially applied \
                                 (tail ends at lsn {tail_lsn}, event spans {first_lsn}..{last_lsn}); \
                                 the tail needs manual inspection"
                            )));
                    }
                    _ => false,
                },
                None => false,
            };
            if !replayed {
                append_raw_frames(&table_dir, memtable_id, &partition, &frames)?;
            }
            // The spilled row count must reflect the WHOLE tail file (delta
            // frames from several events accumulate in one file).
            let live_path =
                crate::storage::core::durable_tail::live_tail_path(&table_dir, memtable_id)?;
            let rows = match &live_path {
                Some(path) => {
                    if replayed {
                        // The per-path cache assumed append-only progression
                        // from events this session applied; a replay invalidates
                        // it, so re-read the file once.
                        tail_rows_cache.remove(&path.to_string_lossy().into_owned());
                    }
                    if tail_rows_cache.len() > 1024 {
                        // Conservative bound on paths from tails that were
                        // replaced by compaction; the next event re-seeds.
                        tail_rows_cache.clear();
                    }
                    let key = path.to_string_lossy().into_owned();
                    let rows = match tail_rows_cache.get(&key) {
                        // Append-only tail: previous total plus this event's
                        // frames. The first sight reads the file once (it
                        // already contains this event's frames).
                        Some(cached) => cached.saturating_add(count_v3_frame_rows(&frames)),
                        None => {
                            crate::storage::core::durable_tail::tail_log_rows(path)?.unwrap_or(0)
                        }
                    };
                    tail_rows_cache.insert(key, rows);
                    rows
                }
                None => count_v3_frame_rows(&frames),
            };
            match table_schema(engine, &db, &table) {
                Some(schema) => {
                    // Register on first sight; refresh the count afterwards.
                    let tail_path = crate::storage::core::durable_tail::live_tail_path(
                        &table_dir,
                        memtable_id,
                    )?
                    .ok_or_else(|| TaibaiError::Storage("tail vanished after append".into()))?;
                    engine.memtable_manager().restore_spilled_tail(
                        memtable_id,
                        &db,
                        &table,
                        &partition,
                        schema,
                        rows,
                        tail_path,
                    );
                    engine.memtable_manager().set_tail_rows(memtable_id, rows);
                }
                None => {
                    // DDL events are R2: the table must exist via bootstrap.
                    return Err(TaibaiError::Storage(format!(
                        "replicated table '{db}.{table}' is missing from the standby catalog; \
                         re-bootstrap from a fresh backup"
                    )));
                }
            }
            tracing::info!(seq, db = %db, table = %table, rows, "standby applied tail append");
        }
        ReplicationEvent::SegmentUpdate {
            db,
            table,
            segment,
            kind,
        } => {
            let fetched = fetch_segment(
                engine,
                framed,
                deferred,
                deferred_bytes,
                &db,
                &table,
                &segment,
            )
            .await?;
            if let Some(bytes) = fetched {
                let dest = engine.data_dir().join(&db).join(&table).join(&segment);
                if let Some(parent) = dest.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                apply_log::replace(&dest, &bytes)?;
                // The fetched bytes carry the primary's CURRENT tombstone state,
                // which covers any sidecar queued for this segment before the
                // fetch; retirements queued with it apply now.
                let table_dir = engine.data_dir().join(&db).join(&table);
                apply_pending_sidecars(
                    engine,
                    &table_dir,
                    &segment,
                    pending_rewrites,
                    pending_retirements,
                )?;
                if kind == SegmentUpdateKind::Final {
                    tracing::debug!(seq, segment = %segment, "standby segment update finalized");
                }
            } else {
                // SEGMENT_GONE: the primary compacted/TTL-removed the
                // segment between this update's commit and the fetch.
                // The retirement event later in this same stream ships
                // the replacement (or deletes the local copy), so the
                // skipped update cannot lose rows.
                tracing::info!(
                    seq,
                    db = %db,
                    table = %table,
                    segment = %segment,
                    "segment superseded on primary; skipping stale update"
                );
            }
        }
        ReplicationEvent::TailMutation {
            db,
            table,
            memtable_id,
            is_update,
            sequence,
            payload,
        } => {
            // The tail file here holds the identical frame history the
            // primary's sidecar positions were recorded against (events
            // apply in primary order), so replaying the same encoded bytes
            // mutates the same rows. Without this arm the standby kept
            // serving deleted rows from its tail until the next flush.
            let table_dir = engine.data_dir().join(&db).join(&table);
            crate::storage::core::durable_tail::apply_replicated_sidecar(
                &table_dir,
                memtable_id,
                is_update,
                sequence,
                &payload,
            )?;
            // The sidecar changed the durable content behind any resident
            // copy; drop it so the next read re-decodes the tail plus the
            // full sidecar chain instead of serving stale rows.
            engine
                .memtable_manager()
                .invalidate_replicated_tail(memtable_id);
        }
        ReplicationEvent::TailReplace {
            db,
            table,
            memtable_id,
            partition,
            sequence,
            payload,
        } => {
            let table_dir = engine.data_dir().join(&db).join(&table);
            let rows = crate::storage::core::durable_tail::apply_replicated_tail_replace(
                &table_dir,
                memtable_id,
                &partition,
                sequence,
                &payload,
            )?;
            tail_rows_cache.clear();
            match table_schema(engine, &db, &table) {
                Some(schema) => {
                    let tail_path = crate::storage::core::durable_tail::live_tail_path(
                        &table_dir,
                        memtable_id,
                    )?
                    .ok_or_else(|| {
                        TaibaiError::Storage("replaced tail vanished after apply".into())
                    })?;
                    engine.memtable_manager().reset_replicated_tail(
                        memtable_id,
                        &db,
                        &table,
                        &partition,
                        schema,
                        rows,
                        tail_path,
                    );
                }
                None => {
                    return Err(TaibaiError::Storage(format!(
                        "replicated table '{db}.{table}' is missing from the standby catalog; re-bootstrap from a fresh backup"
                    )));
                }
            }
            tracing::info!(seq, db = %db, table = %table, rows, "standby applied tail replace");
        }
        ReplicationEvent::TailClear {
            db,
            table,
            memtable_id,
            sequence,
        } => {
            let table_dir = engine.data_dir().join(&db).join(&table);
            crate::storage::core::durable_tail::apply_replicated_tail_clear(
                &table_dir,
                memtable_id,
                sequence,
            )?;
            tail_rows_cache.clear();
            // The tombstone already carries the primary's generation
            // sequence; only the in-memory registration needs retiring.
            engine
                .memtable_manager()
                .retire_replicated_memtables(&[memtable_id]);
            tracing::info!(seq, db = %db, table = %table, "standby applied tail clear");
        }
        ReplicationEvent::CatalogSnapshot { db, json } => {
            let dest = engine
                .data_dir()
                .join("meta")
                .join("catalogs")
                .join(format!("{db}.json"));
            if json.is_empty() {
                // DROP DATABASE: the snapshot is absent on the primary.
                if dest.parent().is_some_and(|p| p.exists()) { apply_log::remove(&dest)?; }
                engine.remove_catalog(&db);
            } else {
                if let Some(parent) = dest.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                apply_log::replace(&dest, &json)?;
                engine.reload_catalog(&db)?;
            }
        }
        ReplicationEvent::AuthSnapshot { json } => {
            let dest = engine.data_dir().join("meta").join("auth.json");
            if let Some(parent) = dest.parent() {
                std::fs::create_dir_all(parent)?;
            }
            apply_log::replace(&dest, &json)?;
            engine.auth_manager().reload()?;
        }
        ReplicationEvent::ManifestCommit {
            db,
            table,
            record,
            bitmaps,
            retired_memtables,
            retired_segments,
        } => {
            // The commit log drives structural convergence: a newly applied
            // commit names the segments it added (fetch their bytes now if
            // missing) and the ones it retired (drop the local copies). The
            // commit also carries the sidecars that have no manifest entry
            // of their own: segment delete bitmaps and memtable retirements.
            let effects = super::manifest_mirror::prepare(
                engine.data_dir(),
                &db,
                &table,
                &record, digest,
            )?;
            let table_dir = engine.data_dir().join(&db).join(&table);
            // Sidecar bitmaps land before the commit's delete cross-check
            // reads the local deletion vectors. Applying only when the local
            // view is behind keeps replays idempotent (and restores deletes a
            // crash lost after the mirror persisted the version).
            for sidecar in &bitmaps {
                let path = table_dir.join(&sidecar.segment);
                if !path.exists() {
                    // Segment not fetched yet: wait for its SegmentUpdate.
                    pending_rewrites
                        .entry(pending_key(&table_dir, &sidecar.segment))
                        .or_default()
                        .push((sidecar.bitmap.clone(), sidecar.deleted));
                    continue;
                }
                let local = engine
                    .segment_mgr()
                    .open_reader_cached(&path)?
                    .deleted_row_count();
                if local < sidecar.deleted {
                    let target = crate::storage::segment_manager::DeleteTarget {
                        path,
                        bitmap: sidecar.bitmap.clone(),
                    };
                    engine.segment_mgr().publish_deletes(
                        std::slice::from_ref(&target),
                        &crate::storage::deletion_vector::StatementKind::Final,
                    )?;
                }
            }
            let added_entries: Vec<crate::storage::manifest::SegmentEntry> = match &record {
                crate::storage::manifest::ManifestRecord::Commit { added, .. } => added
                    .iter()
                    .map(|addition| addition.entry.clone())
                    .collect(),
                crate::storage::manifest::ManifestRecord::Snapshot { .. } => Vec::new(),
            };
            materialize_added_segments(
                engine,
                framed,
                deferred,
                deferred_bytes,
                &db,
                &table,
                &added_entries,
            )
            .await?;
            let table_dir = engine.data_dir().join(&db).join(&table);
            for entry in &added_entries {
                if table_dir.join(&entry.path).exists() {
                    if let Some(name) = entry.path.file_name().and_then(|n| n.to_str()) {
                        apply_pending_sidecars(engine, &table_dir, name, pending_rewrites, pending_retirements)?;
                    }
                }
            }
            for relative in retired_segments
                .iter()
                .map(std::path::PathBuf::from)
                .chain(effects.retired.iter().cloned())
            {
                if let Some(name) = relative.file_name().and_then(|name| name.to_str()) {
                    let key = pending_key(&table_dir, name);
                    pending_rewrites.remove(&key);
                    if let Some(ids) = pending_retirements.remove(&key) {
                        retire_pending_memtables(engine, &table_dir, ids)?;
                    }
                }
                let path = table_dir.join(&relative);
                if table_dir.exists() {
                    apply_log::remove(&path)?;
                    apply_log::remove(&crate::storage::segment::meta::sidecar_meta_path(&path))?;
                }
            }
            if effects.applied {
                if let Err(error) = verify_manifest_effects(engine, &db, &table, &effects) {
                    record_divergence();
                    tracing::error!(
                        seq,
                        db = %db,
                        table = %table,
                        %error,
                        "standby diverged from the primary manifest"
                    );
                    return Err(error);
                }
            }
            for retirement in &retired_memtables {
                let path = table_dir.join(&retirement.segment);
                if path.exists() {
                    retire_pending_memtables(engine, &table_dir, vec![retirement.memtable_id])?;
                } else {
                    pending_retirements
                        .entry(pending_key(&table_dir, &retirement.segment))
                        .or_default()
                        .push(retirement.memtable_id);
                }
            }
            super::manifest_mirror::commit(engine.data_dir(), &db, &table, &record, digest)?;
        }
    }
    if track_pending && (had_pending || !pending_rewrites.is_empty() || !pending_retirements.is_empty()) {
        save_pending(engine.data_dir(), pending_rewrites, pending_retirements)?;
    }
    applied.persist(seq)
}

/// Count of manifest cross-check failures since process start (tests assert on
/// it; production only needs the loud error path).
static DIVERGENCES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn record_divergence() {
    DIVERGENCES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

#[doc(hidden)]
pub fn divergence_count() -> u64 {
    DIVERGENCES.load(std::sync::atomic::Ordering::Relaxed)
}

/// Cross-check one applied manifest commit against the standby's own copy of
/// the table. Only facts about files that already exist locally are checked:
/// a segment the commit adds may not have been fetched yet (the R1
/// SegmentUpdate that ships its bytes follows), and a delete change may target
/// a segment seeded by bootstrap that this mirror never listed. Those are
/// skipped, not failures; everything present must agree exactly.
fn verify_manifest_effects(
    engine: &crate::sql::execution::Engine,
    db: &str,
    table: &str,
    effects: &super::manifest_mirror::CommitEffects,
) -> Result<()> {
    let table_dir = engine.data_dir().join(db).join(table);
    for entry in &effects.added {
        let path = table_dir.join(&entry.path);
        if !path.exists() {
            continue;
        }
        let local = crate::storage::manifest::shadow::read_segment_id(&path)?;
        if !local.is_nil() && local != entry.id {
            return Err(TaibaiError::Storage(format!(
                "manifest divergence for {db}.{table}: commit adds segment {} at '{}', \
                 but the local file carries segment id {local}",
                entry.id,
                entry.path.display()
            )));
        }
    }
    for change in &effects.deleted {
        let Some(relative) = change.path.as_ref() else {
            continue;
        };
        let path = table_dir.join(relative);
        if !path.exists() {
            continue;
        }
        let local = engine
            .segment_mgr()
            .open_reader_cached(&path)?
            .deleted_row_count();
        if local != change.deleted {
            return Err(TaibaiError::Storage(format!(
                "manifest divergence for {db}.{table}: commit says segment {} at '{}' has {} \
                 deleted rows, the local deletion vector reports {local}",
                change.id,
                relative.display(),
                change.deleted
            )));
        }
    }
    Ok(())
}

/// Fetch the bytes of every segment a manifest commit added that is not on
/// disk yet. Names are never reused (the primary's `.segment-seq.hwm`
/// makes that a write-path invariant), so an existing file is never stale
/// and the fetch can skip it. A fetch answered with SEGMENT_GONE means a
/// later manifest commit in the ring already retired the segment.
#[allow(clippy::too_many_arguments)]
async fn materialize_added_segments(
    engine: &crate::sql::execution::Engine,
    framed: &mut Framed<tokio::net::TcpStream, MessageCodec>,
    deferred: &mut VecDeque<(u64, ReplicationEvent, u64)>,
    deferred_bytes: &mut u64,
    db: &str,
    table: &str,
    added: &[crate::storage::manifest::SegmentEntry],
) -> Result<()> {
    let table_dir = engine.data_dir().join(db).join(table);
    for entry in added {
        let dest = table_dir.join(&entry.path);
        if dest.exists() {
            continue;
        }
        let Some(name) = entry.path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        let Some(bytes) =
            fetch_segment(engine, framed, deferred, deferred_bytes, db, table, name).await?
        else {
            tracing::info!(
                db = %db,
                table = %table,
                segment = %name,
                "manifest-added segment already retired on primary; skipping"
            );
            continue;
        };
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)?;
        }
        apply_log::replace(&dest, &bytes)?;
        tracing::info!(
            db = %db,
            table = %table,
            segment = %name,
            bytes = bytes.len(),
            "standby fetched manifest-added segment"
        );
    }
    Ok(())
}

type PendingRewrites = std::collections::HashMap<String, Vec<(Vec<u8>, u64)>>;
type PendingRetirements = std::collections::HashMap<String, Vec<uuid::Uuid>>;

fn pending_key(table_dir: &std::path::Path, segment: &str) -> String {
    format!("{}|{segment}", table_dir.to_string_lossy())
}

fn pending_path(data_dir: &std::path::Path) -> std::path::PathBuf {
    data_dir.join("wal").join("replication_pending")
}

fn save_pending(root: &std::path::Path, rewrites: &PendingRewrites, retirements: &PendingRetirements) -> Result<()> {
    let mut body = Vec::new();
    body.extend_from_slice(&(rewrites.len() as u32).to_le_bytes());
    for (key, entries) in rewrites {
        write_blob(&mut body, key.as_bytes());
        body.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for (bitmap, deleted) in entries {
            write_blob(&mut body, bitmap);
            body.extend_from_slice(&deleted.to_le_bytes());
        }
    }
    body.extend_from_slice(&(retirements.len() as u32).to_le_bytes());
    for (key, ids) in retirements {
        write_blob(&mut body, key.as_bytes());
        body.extend_from_slice(&(ids.len() as u32).to_le_bytes());
        for id in ids { body.extend_from_slice(id.as_bytes()); }
    }
    apply_log::save(&pending_path(root), &body)
}

fn write_blob(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn load_pending(root: &std::path::Path) -> Result<(PendingRewrites, PendingRetirements)> {
    use std::io::ErrorKind;
    let Some(body) = apply_log::read(&pending_path(root))? else { return Ok((Default::default(), Default::default())); };
    let mut pos = 0usize;
    let take_u32 = |p: &mut usize| -> Result<u32> {
        let end = p.checked_add(4).filter(|e| *e <= body.len()).ok_or_else(|| TaibaiError::Storage("truncated pending journal".into()))?;
        let v = u32::from_le_bytes(body[*p..end].try_into().unwrap()); *p=end; Ok(v)
    };
    let take_blob = |p: &mut usize| -> Result<Vec<u8>> {
        let n = take_u32(p)? as usize; let end=p.checked_add(n).filter(|e| *e<=body.len()).ok_or_else(|| TaibaiError::Storage("truncated pending journal".into()))?;
        let v=body[*p..end].to_vec(); *p=end; Ok(v)
    };
    let mut rewrites = PendingRewrites::new();
    for _ in 0..take_u32(&mut pos)? {
        let key=String::from_utf8(take_blob(&mut pos)?).map_err(|e| TaibaiError::Storage(e.to_string()))?;
        let mut entries=Vec::new();
        for _ in 0..take_u32(&mut pos)? { let bitmap=take_blob(&mut pos)?; let end=pos.checked_add(8).filter(|e| *e<=body.len()).ok_or_else(|| TaibaiError::Storage("truncated pending journal".into()))?; let deleted=u64::from_le_bytes(body[pos..end].try_into().unwrap());pos=end;entries.push((bitmap,deleted)); }
        rewrites.insert(key,entries);
    }
    let mut retirements = PendingRetirements::new();
    for _ in 0..take_u32(&mut pos)? {
        let key=String::from_utf8(take_blob(&mut pos)?).map_err(|e| TaibaiError::Storage(e.to_string()))?;
        let mut ids=Vec::new();
        for _ in 0..take_u32(&mut pos)? { let end=pos.checked_add(16).filter(|e| *e<=body.len()).ok_or_else(|| TaibaiError::Storage("truncated pending journal".into()))?; ids.push(uuid::Uuid::from_slice(&body[pos..end]).map_err(|e| TaibaiError::Storage(e.to_string()))?);pos=end; }
        retirements.insert(key,ids);
    }
    if pos != body.len() { return Err(TaibaiError::Storage("trailing pending journal bytes".into())); }
    let _ = ErrorKind::InvalidData;
    Ok((rewrites, retirements))
}


/// Apply sidecars queued before the segment's bytes arrived. The fetched
/// copy carries the primary's state at fetch time, which is at least as new
/// as anything queued: a queued bitmap is published only when its delete
/// count still exceeds the local view (a queued deletion lost in the window
/// between its commit and the fetch). Retirements always apply — the
/// segment now durably holds those rows.
fn apply_pending_sidecars(
    engine: &crate::sql::execution::Engine,
    table_dir: &std::path::Path,
    segment: &str,
    pending_rewrites: &mut PendingRewrites,
    pending_retirements: &mut PendingRetirements,
) -> Result<()> {
    if let Some(rewrites) = pending_rewrites.remove(&pending_key(table_dir,segment)) {
        if let Some((bitmap, deleted)) = rewrites.into_iter().last() {
            let path = table_dir.join(segment);
            let local = engine
                .segment_mgr()
                .open_reader_cached(&path)?
                .deleted_row_count();
            if deleted > local {
                let target = crate::storage::segment_manager::DeleteTarget { path, bitmap };
                engine.segment_mgr().publish_deletes(
                    std::slice::from_ref(&target),
                    &crate::storage::deletion_vector::StatementKind::Final,
                )?;
            }
        }
    }
    retire_pending_memtables(
        engine,
        table_dir,
        pending_retirements.remove(&pending_key(table_dir,segment)).unwrap_or_default(),
    )
}

/// Retire replicated memtables (and their durable tails) whose rows a
/// segment now holds for good.
fn retire_pending_memtables(
    engine: &crate::sql::execution::Engine,
    table_dir: &std::path::Path,
    memtable_ids: Vec<uuid::Uuid>,
) -> Result<()> {
    if memtable_ids.is_empty() {
        return Ok(());
    }
    for id in &memtable_ids {
        // Standby-side retirement writes only local tombstones; emitting a
        // clear event here would echo back into the replication stream.
        crate::storage::core::durable_tail::clear_local(table_dir, *id)?;
    }
    engine
        .memtable_manager()
        .retire_replicated_memtables(&memtable_ids);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn apply_bootstrap(
    engine: &Arc<crate::sql::execution::Engine>,
    framed: &mut Framed<tokio::net::TcpStream, MessageCodec>,
    applied: &AppliedSeqState,
    cut: BootstrapCut,
    deferred: &mut VecDeque<(u64, ReplicationEvent, u64)>,
    deferred_bytes: &mut u64,
    tail_rows_cache: &mut std::collections::HashMap<String, u64>,
    pending_rewrites: &mut PendingRewrites,
    pending_retirements: &mut PendingRetirements,
) -> Result<()> {
    deferred.clear();
    *deferred_bytes = 0;
    tail_rows_cache.clear();
    pending_rewrites.clear();
    pending_retirements.clear();

    let db = cut.db.clone();
    let stage = bootstrap::begin_stage(engine.data_dir())?;
    for table in &cut.tables {
        let table_dir = stage.join(&table.table);
        std::fs::create_dir_all(&table_dir)?;
        for segment in &table.segments {
            let Some(bytes) = fetch_segment(
                engine,
                framed,
                deferred,
                deferred_bytes,
                &db,
                &table.table,
                &segment.name,
            )
            .await?
            else {
                return Err(TaibaiError::Storage("bootstrap cut changed during fetch; retrying".into()));
            };
            let dest = table_dir.join(&segment.name);
            apply_log::replace(&dest,&bytes)?;
            let reader = crate::storage::segment::SegmentReader::open(&dest)?;
            if reader.row_count() != segment.rows {
                return Err(TaibaiError::Storage(format!(
                    "online bootstrap segment '{}' of {db}.{} holds {} rows, the cut says {}; \
                     reconnecting to retry the bootstrap",
                    segment.name,
                    table.table,
                    reader.row_count(),
                    segment.rows
                )));
            }
            if segment.bitmap.iter().any(|byte| *byte != 0) {
                let target = crate::storage::segment_manager::DeleteTarget {
                    path: dest.clone(),
                    bitmap: segment.bitmap.clone(),
                };
                engine.segment_mgr().publish_deletes(
                    std::slice::from_ref(&target),
                    &crate::storage::deletion_vector::StatementKind::Final,
                )?;
            }
        }
    }
    bootstrap::install_stage(engine, &cut)?;
    applied.commit_bootstrap(cut.seq)?;
    framed
        .send(Message::empty(MSG_TYPE_REPL_BOOTSTRAP_DONE))
        .await?;
    tracing::warn!(
        cut_seq = cut.seq,
        db = %db,
        tables = cut.tables.len(),
        "online bootstrap installed; live stream resumes at the cut"
    );
    Ok(())
}

fn table_schema(
    engine: &crate::sql::execution::Engine,
    db: &str,
    table: &str,
) -> Option<crate::types::batch::Schema> {
    let meta = engine.get_table_meta(db, table)?;
    Some(crate::types::batch::Schema::new(meta.columns.clone()))
}

/// Stream a segment file from the primary. Frames that arrive while the
/// fetch is in flight (later replication events) are buffered in `deferred`
/// so apply order is preserved. `Ok(None)` means the primary answered
/// SEGMENT_GONE: the segment was retired by a later manifest commit in the
/// stream, so the triggering update is stale and must be skipped.
#[allow(clippy::type_complexity)]
async fn fetch_segment(
    engine: &crate::sql::execution::Engine,
    framed: &mut Framed<tokio::net::TcpStream, MessageCodec>,
    deferred: &mut VecDeque<(u64, ReplicationEvent, u64)>,
    deferred_bytes: &mut u64,
    db: &str,
    table: &str,
    segment: &str,
) -> Result<Option<Bytes>> {
    let _ = engine;
    let mut request = Vec::new();
    put_str(&mut request, db);
    put_str(&mut request, table);
    put_str(&mut request, segment);
    request.extend_from_slice(&0u64.to_le_bytes());
    request.extend_from_slice(&(4 * 1024 * 1024u32).to_le_bytes());
    framed
        .send(Message::new(
            MSG_TYPE_REPL_SEGMENT_FETCH,
            Bytes::from(request),
        ))
        .await?;

    let mut bytes: Option<Bytes> = None;
    let mut expected_total = None;
    loop {
        let message = framed.next().await.ok_or_else(|| {
            TaibaiError::Storage("primary closed the stream during fetch".into())
        })??;
        match message.msg_type {
            MSG_TYPE_REPL_SEGMENT_GONE => {
                return Ok(None);
            }
            MSG_TYPE_REPL_SEGMENT_CHUNK => {
                if message.payload.len() < 16 {
                    return Err(TaibaiError::Storage("REPL_SEGMENT_CHUNK truncated".into()));
                }
                let total_len =
                    u64::from_le_bytes(message.payload[..8].try_into().unwrap()) as usize;
                let offset =
                    u64::from_le_bytes(message.payload[8..16].try_into().unwrap()) as usize;
                let chunk = message.payload.slice(16..);
                if total_len == 0 || total_len > MAX_MESSAGE_SIZE.saturating_mul(64)
                    || expected_total.is_some_and(|n| n != total_len)
                    || offset != bytes.as_ref().map_or(0, Bytes::len)
                {
                    return Err(TaibaiError::Storage("invalid segment chunk offset or length".into()));
                }
                expected_total = Some(total_len);
                let merged = match bytes.take() {
                    Some(existing) => {
                        let mut buf = Vec::with_capacity(total_len);
                        buf.extend_from_slice(&existing);
                        buf.extend_from_slice(&chunk);
                        Bytes::from(buf)
                    }
                    None => {
                        if offset != 0 {
                            return Err(TaibaiError::Storage(
                                "REPL_SEGMENT_CHUNK started at a non-zero offset".into(),
                            ));
                        }
                        let mut buf = Vec::with_capacity(total_len);
                        buf.extend_from_slice(&chunk);
                        Bytes::from(buf)
                    }
                };
                if merged.len() == total_len {
                    return Ok(Some(merged));
                }
                bytes = Some(merged);
            }
            MSG_TYPE_REPL_EVENT => {
                if message.payload.len() < 12 {
                    return Err(TaibaiError::Storage("REPL_EVENT truncated".into()));
                }
                let seq = u64::from_le_bytes(message.payload[..8].try_into().unwrap());
                let len = u32::from_le_bytes(message.payload[8..12].try_into().unwrap()) as usize;
                if message.payload.len() < 12 + len {
                    return Err(TaibaiError::Storage("REPL_EVENT payload truncated".into()));
                }
                let event = ReplicationEvent::decode(&message.payload[12..12 + len])?;
                let expected_seq = deferred.back().map_or(seq, |(last, _, _)| last.saturating_add(1));
                if seq != expected_seq { return Err(TaibaiError::Storage("deferred replication sequence gap".into())); }
                let event_bytes = len as u64;
                if *deferred_bytes + event_bytes > DEFERRED_EVENT_BUDGET_BYTES {
                    return Err(TaibaiError::Storage(format!(
                        "deferred replication events exceeded the {} byte budget                          during a segment fetch; reconnecting to resume from the                          applied sequence",
                        DEFERRED_EVENT_BUDGET_BYTES
                    )));
                }
                *deferred_bytes += event_bytes;
                deferred.push_back((seq, event, event_bytes));
            }
            MSG_TYPE_ERROR => {
                return Err(TaibaiError::Storage(format!(
                    "segment fetch rejected: {}",
                    String::from_utf8_lossy(&message.payload)
                )));
            }
            _ => {}
        }
    }
}

async fn send_ack(
    framed: &mut Framed<tokio::net::TcpStream, MessageCodec>,
    applied_seq: u64,
) -> Result<()> {
    framed
        .send(Message::new(
            MSG_TYPE_REPL_ACK,
            Bytes::from(applied_seq.to_le_bytes().to_vec()),
        ))
        .await
}

/// Read one frame and require it to be one of `ok_or_fail`: AUTH_OK/OK pass,
/// AUTH_FAIL/ERROR fail with the message text.
async fn expect(
    framed: &mut Framed<tokio::net::TcpStream, MessageCodec>,
    ok_or_fail: &[u8],
) -> Result<()> {
    let message = framed
        .next()
        .await
        .ok_or_else(|| TaibaiError::Storage("connection closed during handshake".into()))??;
    let text = String::from_utf8_lossy(&message.payload).to_string();
    if ok_or_fail.contains(&message.msg_type) && message.msg_type != MSG_TYPE_AUTH_FAIL {
        return Ok(());
    }
    Err(TaibaiError::Auth(if text.is_empty() {
        format!("handshake failed (frame {:#04X})", message.msg_type)
    } else {
        text
    }))
}

fn put_str(buf: &mut Vec<u8>, value: &str) {
    buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
    buf.extend_from_slice(value.as_bytes());
}

// Silence unused import when build_error is only used in future variants.
#[allow(dead_code)]
fn _assert_build_error_in_scope(_: fn(&str) -> Message) {
    let _ = build_error;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::types::DataType;
    use crate::storage::manifest::SegmentEntry;
    use crate::storage::segment::{SegmentReader, SegmentWriter};
    use crate::types::batch::{ColumnDef, RecordBatch, Schema};
    use crate::types::scalar::ScalarValue;

    fn write_segment(path: &std::path::Path) {
        let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
        let mut batch = RecordBatch::new(schema.clone());
        for value in [1i64, 2] {
            batch
                .column_mut(0)
                .unwrap()
                .push(&ScalarValue::Int64(Some(value)))
                .unwrap();
        }
        let mut writer = SegmentWriter::create(path, schema, 8192, 3).unwrap();
        writer.write_batch(&batch).unwrap();
        writer.seal().unwrap();
    }

    fn entry(id: uuid::Uuid, path: &str) -> SegmentEntry {
        SegmentEntry {
            id,
            path: std::path::PathBuf::from(path),
            partition: String::new(),
            rows: 2,
            deleted: 0,
        }
    }

    fn effects(
        added: Vec<SegmentEntry>,
        deleted: Vec<super::super::manifest_mirror::DeleteEffect>,
    ) -> super::super::manifest_mirror::CommitEffects {
        super::super::manifest_mirror::CommitEffects {
            applied: true,
            added,
            retired: Vec::new(),
            deleted,
        }
    }

    #[test]
    fn manifest_added_segments_are_fetched_skipped_or_tolerated_gone() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::sql::execution::Engine::new(dir.path(), "main").unwrap();
        let table_dir = dir.path().join("main").join("t_fetch");
        std::fs::create_dir_all(&table_dir).unwrap();
        let source = table_dir.join("seg_source.dat");
        write_segment(&source);
        let source_bytes = std::fs::read(&source).unwrap();

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_bytes = source_bytes.clone();
            let server = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut framed = Framed::new(tcp, MessageCodec::new(MAX_MESSAGE_SIZE));
                while let Some(Ok(message)) = framed.next().await {
                    assert_eq!(message.msg_type, MSG_TYPE_REPL_SEGMENT_FETCH);
                    let mut cursor = 0usize;
                    let mut read_str = || {
                        let len =
                            u32::from_le_bytes(message.payload[cursor..cursor + 4].try_into().unwrap())
                                as usize;
                        cursor += 4;
                        let text = String::from_utf8(
                            message.payload[cursor..cursor + len].to_vec(),
                        )
                        .unwrap();
                        cursor += len;
                        text
                    };
                    let _db = read_str();
                    let _table = read_str();
                    let segment = read_str();
                    let reply = if segment == "seg_gone.dat" {
                        Message::empty(MSG_TYPE_REPL_SEGMENT_GONE)
                    } else {
                        assert_eq!(segment, "seg_new.dat");
                        let mut payload = Vec::new();
                        payload.extend_from_slice(&(server_bytes.len() as u64).to_le_bytes());
                        payload.extend_from_slice(&0u64.to_le_bytes());
                        payload.extend_from_slice(&server_bytes);
                        Message::new(MSG_TYPE_REPL_SEGMENT_CHUNK, Bytes::from(payload))
                    };
                    framed.send(reply).await.unwrap();
                }
            });

            let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
            let mut framed = Framed::new(tcp, MessageCodec::new(MAX_MESSAGE_SIZE));
            let added = vec![
                entry(uuid::Uuid::new_v4(), "seg_source.dat"),
                entry(uuid::Uuid::new_v4(), "seg_new.dat"),
                entry(uuid::Uuid::new_v4(), "seg_gone.dat"),
            ];
            materialize_added_segments(
                &engine,
                &mut framed,
                &mut VecDeque::new(),
                &mut 0,
                "main",
                "t_fetch",
                &added,
            )
            .await
            .unwrap();
            assert_eq!(
                std::fs::read(table_dir.join("seg_new.dat")).unwrap(),
                source_bytes
            );
            assert!(!table_dir.join("seg_gone.dat").exists());
            drop(framed);
            server.await.unwrap();
        });
    }

    #[test]
    fn manifest_cross_check_flags_id_and_delete_count_divergence() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::sql::execution::Engine::new(dir.path(), "main").unwrap();
        let table_dir = dir.path().join("main").join("t_verify");
        std::fs::create_dir_all(&table_dir).unwrap();
        let path = table_dir.join("seg_00001.dat");
        write_segment(&path);
        let id = SegmentReader::open(&path).unwrap().segment_id();
        assert!(!id.is_nil());

        // Matching id and delete count pass.
        verify_manifest_effects(
            &engine,
            "main",
            "t_verify",
            &effects(vec![entry(id, "seg_00001.dat")], Vec::new()),
        )
        .unwrap();
        verify_manifest_effects(
            &engine,
            "main",
            "t_verify",
            &effects(
                Vec::new(),
                vec![super::super::manifest_mirror::DeleteEffect {
                    id,
                    deleted: 0,
                    path: Some("seg_00001.dat".into()),
                }],
            ),
        )
        .unwrap();

        // A commit claiming a different segment id for this path is divergence.
        let error = verify_manifest_effects(
            &engine,
            "main",
            "t_verify",
            &effects(vec![entry(uuid::Uuid::new_v4(), "seg_00001.dat")], Vec::new()),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("segment id"),
            "unexpected error: {error}"
        );

        // A commit delete count that the local deletion vector does not show
        // is divergence too.
        let error = verify_manifest_effects(
            &engine,
            "main",
            "t_verify",
            &effects(
                Vec::new(),
                vec![super::super::manifest_mirror::DeleteEffect {
                    id,
                    deleted: 1,
                    path: Some("seg_00001.dat".into()),
                }],
            ),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("deleted rows"),
            "unexpected error: {error}"
        );

        // A missing file or an unknown mirror path is skipped, not an error.
        verify_manifest_effects(
            &engine,
            "main",
            "t_verify",
            &effects(vec![entry(uuid::Uuid::new_v4(), "seg_missing.dat")], Vec::new()),
        )
        .unwrap();
        verify_manifest_effects(
            &engine,
            "main",
            "t_verify",
            &effects(
                Vec::new(),
                vec![super::super::manifest_mirror::DeleteEffect {
                    id: uuid::Uuid::new_v4(),
                    deleted: 9,
                    path: None,
                }],
            ),
        )
        .unwrap();
    }
}
