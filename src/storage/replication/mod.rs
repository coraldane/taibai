//! Primary-standby replication: physical operation stream (R1).
//!
//! The primary's single tail-commit thread is the only globally serialized
//! mutation point, so replication events flow through the same commit
//! channel: every event is seq-stamped when the commit thread dequeues it,
//! which makes `rep_seq` order identical to the primary's durable-mutation
//! order. The standby replays events in seq order and converges to the same
//! physical state.
//!
//! R1 event set:
//! - [`ReplicationEvent::TailAppend`]: durable-tail V3 frames (all INSERT
//!   deltas and committed transaction deltas).
//! - [`ReplicationEvent::SegmentUpdate`]: a segment file's published state
//!   grew (`Prefix`, after a flush landed row groups in the active segment)
//!   or is final (`Final`, after a seal). Segment bytes are fetched by the
//!   standby on demand (`REPL_SEGMENT_FETCH`), so the in-memory event ring
//!   holds metadata only.
//! - [`ReplicationEvent::ManifestCommit`]: the primary's per-table manifest
//!   commit, carrying optional sidecars: absolute delete bitmaps for the
//!   segments the statement tombstoned and the memtable retirements of a
//!   flush group. A commit with empty manifest changes still ships when it
//!   only carries sidecars (the carrier commit).
//!
//! R1 scope cuts (documented in docs/operations/replication.md):
//! memtable DELETE/UPDATE sidecars ship as [`ReplicationEvent::TailMutation`];
//! structural add/retire rides `ManifestCommit` (`added` entries plus the
//! `retired_segments` sidecar names); SQL-level TTL/DDL events land in R2;
//! a primary with `replication.enabled` rejects bulk/RELAXED direct writes
//! (the only WAL bypass) and a standby engine is read-only.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use uuid::Uuid;

use crate::common::error::{Result, TaibaiError};

pub mod bootstrap;
mod apply_log;
pub mod standby;
mod manifest_mirror;

/// R1 event kinds. Binary layout is self-describing (tag + length-prefixed
/// fields) so newer primaries cannot silently desync older standbys: an
/// unknown tag fails the decode loudly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplicationEvent {
    /// Durable-tail frames appended on the primary (already V3-encoded and
    /// LSN-stamped). The standby appends the same bytes to the same
    /// memtable's tail file.
    TailAppend {
        db: String,
        table: String,
        partition: String,
        memtable_id: Uuid,
        first_lsn: u64,
        last_lsn: u64,
        /// Concatenated V3 frames, exactly as written to the primary's file.
        frames: Vec<u8>,
    },
    /// A segment's readable content advanced. `Prefix(data_end)` after a
    /// flush landed row groups in the active segment; `Final` after a seal.
    /// Memtable retirements do NOT ride this event: they ship as
    /// [`ReplicationEvent::ManifestCommit`] sidecars, so the standby clears a
    /// tail only when the commit proves a segment holds its rows.
    SegmentUpdate {
        db: String,
        table: String,
        segment: String,
        kind: SegmentUpdateKind,
    },
    /// A memtable-level mutation shipped as the EXACT sidecar bytes the
    /// primary wrote (`.del` positions or `.upd` update set). The standby's
    /// tail file holds the identical frame history, so replaying the same
    /// sidecar generation applies the mutation to the same rows. Without
    /// this event a standby kept serving deleted rows from its tail until
    /// the next flush superseded it.
    TailMutation {
        db: String,
        table: String,
        memtable_id: Uuid,
        /// `false` = delete positions, `true` = update set.
        is_update: bool,
        /// The primary's sidecar GENERATION SEQUENCE: the standby names its
        /// copy identically, so a replayed event (crash before the seq
        /// watermark persists) replaces the file instead of duplicating the
        /// mutation — delete positions are not idempotent on their own.
        sequence: u64,
        /// The primary's encoded sidecar payload, verbatim.
        payload: Vec<u8>,
    },
    /// A complete tail generation replacing all of a memtable's durable
    /// state (full-tail rewrite: UPDATE layout fallback, REPLACE rollback
    /// restore, sidecar consolidation). The standby installs the exact
    /// primary payload under the primary's generation sequence and drops
    /// superseded generations, so sidecars/guards never linger on top of a
    /// snapshot that already contains their effect.
    TailReplace {
        db: String,
        table: String,
        memtable_id: Uuid,
        partition: String,
        sequence: u64,
        payload: Vec<u8>,
    },
    /// A clear tombstone suppressing a memtable's tail (full clear after
    /// deleting every row, table/partition clear, or rollback restore to
    /// empty). The standby installs the tombstone under the primary's
    /// sequence so ordering against earlier tail generations is preserved.
    TailClear {
        db: String,
        table: String,
        memtable_id: Uuid,
        sequence: u64,
    },
    /// Full catalog snapshot for one database (DDL replication). Standby
    /// replaces its `<data>/meta/catalogs/<db>.json` and reloads.
    CatalogSnapshot { db: String, json: Vec<u8> },
    /// Full auth store snapshot (user/role/GRANT statements).
    AuthSnapshot { json: Vec<u8> },
    /// One of the primary's manifest commits for a table. The record carries
    /// the structural changes (`added` / `retired` / `deleted`); the sidecars
    /// carry the two payloads that cannot be re-derived from the record:
    /// ABSOLUTE delete bitmaps for the segments a statement tombstoned, and
    /// the memtable retirements of one flush group (memtable id + the
    /// segment file that now holds its rows). The pair `(version, record)`
    /// is carried whole: a standby that already holds this version treats
    /// the event as an idempotent replay, and the same version with
    /// different contents is a hard error. Sidecars ride the event only (not
    /// the manifest log): a carrier commit with empty changes exists solely
    /// to ship them at the primary's exact commit point, which pins each
    /// bitmap to the seq that produced it.
    ManifestCommit {
        db: String,
        table: String,
        record: crate::storage::manifest::ManifestRecord,
        bitmaps: Vec<ManifestCommitBitmap>,
        retired_memtables: Vec<ManifestCommitRetirement>,
        /// 退役段相对表目录的路径名（与 `record.retired` 的段 ID 一一对应）。
        /// 备机据此清删本地文件，不依赖镜像清单跨重启记住段 ID→路径。
        retired_segments: Vec<String>,
    },
}

/// One absolute delete bitmap shipped with a [`ReplicationEvent::ManifestCommit`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestCommitBitmap {
    /// Segment file name relative to the table directory.
    pub segment: String,
    /// The segment's complete delete state (footer ∪ deletion vector).
    pub bitmap: Vec<u8>,
    pub deleted: u64,
}

/// One memtable retired by a flush group inside a
/// [`ReplicationEvent::ManifestCommit`]: `segment` is the file that now
/// holds the memtable's rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestCommitRetirement {
    pub memtable_id: Uuid,
    pub segment: String,
}

/// One added segment inside a [`ReplicationEvent::ManifestCommit`]: a
/// wire-friendly copy of the manifest entry (`path` is the file name
/// relative to the table directory).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestCommitSegment {
    pub id: Uuid,
    pub path: String,
    pub partition: String,
    pub rows: u64,
    pub deleted: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentUpdateKind {
    Prefix,
    Final,
}

impl SegmentUpdateKind {
    fn tag(self) -> u8 {
        match self {
            Self::Prefix => 0,
            Self::Final => 1,
        }
    }

    fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            0 => Ok(Self::Prefix),
            1 => Ok(Self::Final),
            other => Err(TaibaiError::Storage(format!(
                "unknown replication segment-update kind tag {other}"
            ))),
        }
    }
}

const TAG_TAIL_APPEND: u16 = 1;
const TAG_SEGMENT_UPDATE: u16 = 2;
const TAG_CATALOG_SNAPSHOT: u16 = 6;
const TAG_AUTH_SNAPSHOT: u16 = 7;
const TAG_TAIL_MUTATION: u16 = 8;
const TAG_MANIFEST_COMMIT: u16 = 9;
const TAG_TAIL_REPLACE: u16 = 10;
const TAG_TAIL_CLEAR: u16 = 11;

impl ReplicationEvent {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(128);
        match self {
            Self::TailAppend {
                db,
                table,
                partition,
                memtable_id,
                first_lsn,
                last_lsn,
                frames,
            } => {
                buf.extend_from_slice(&TAG_TAIL_APPEND.to_le_bytes());
                put_str(&mut buf, db);
                put_str(&mut buf, table);
                put_str(&mut buf, partition);
                buf.extend_from_slice(memtable_id.as_bytes());
                buf.extend_from_slice(&first_lsn.to_le_bytes());
                buf.extend_from_slice(&last_lsn.to_le_bytes());
                buf.extend_from_slice(&(frames.len() as u32).to_le_bytes());
                buf.extend_from_slice(frames);
            }
            Self::TailMutation {
                db,
                table,
                memtable_id,
                is_update,
                sequence,
                payload,
            } => {
                buf.extend_from_slice(&TAG_TAIL_MUTATION.to_le_bytes());
                put_str(&mut buf, db);
                put_str(&mut buf, table);
                buf.extend_from_slice(memtable_id.as_bytes());
                buf.push(u8::from(*is_update));
                buf.extend_from_slice(&sequence.to_le_bytes());
                buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
                buf.extend_from_slice(payload);
            }
            Self::TailReplace {
                db,
                table,
                memtable_id,
                partition,
                sequence,
                payload,
            } => {
                buf.extend_from_slice(&TAG_TAIL_REPLACE.to_le_bytes());
                put_str(&mut buf, db);
                put_str(&mut buf, table);
                buf.extend_from_slice(memtable_id.as_bytes());
                put_str(&mut buf, partition);
                buf.extend_from_slice(&sequence.to_le_bytes());
                buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
                buf.extend_from_slice(payload);
            }
            Self::TailClear {
                db,
                table,
                memtable_id,
                sequence,
            } => {
                buf.extend_from_slice(&TAG_TAIL_CLEAR.to_le_bytes());
                put_str(&mut buf, db);
                put_str(&mut buf, table);
                buf.extend_from_slice(memtable_id.as_bytes());
                buf.extend_from_slice(&sequence.to_le_bytes());
            }
            Self::SegmentUpdate {
                db,
                table,
                segment,
                kind,
            } => {
                buf.extend_from_slice(&TAG_SEGMENT_UPDATE.to_le_bytes());
                put_str(&mut buf, db);
                put_str(&mut buf, table);
                put_str(&mut buf, segment);
                buf.push(kind.tag());
            }
            Self::CatalogSnapshot { db, json } => {
                buf.extend_from_slice(&TAG_CATALOG_SNAPSHOT.to_le_bytes());
                put_str(&mut buf, db);
                buf.extend_from_slice(&(json.len() as u32).to_le_bytes());
                buf.extend_from_slice(json);
            }
            Self::AuthSnapshot { json } => {
                buf.extend_from_slice(&TAG_AUTH_SNAPSHOT.to_le_bytes());
                buf.extend_from_slice(&(json.len() as u32).to_le_bytes());
                buf.extend_from_slice(json);
            }
            Self::ManifestCommit {
                db,
                table,
                record,
                bitmaps,
                retired_memtables,
                retired_segments,
            } => {
                buf.extend_from_slice(&TAG_MANIFEST_COMMIT.to_le_bytes());
                put_str(&mut buf, db);
                put_str(&mut buf, table);
                let mut sidecars = Vec::with_capacity(64);
                sidecars.extend_from_slice(&(bitmaps.len() as u32).to_le_bytes());
                for bitmap in bitmaps {
                    put_str(&mut sidecars, &bitmap.segment);
                    sidecars.extend_from_slice(&(bitmap.bitmap.len() as u32).to_le_bytes());
                    sidecars.extend_from_slice(&bitmap.bitmap);
                    sidecars.extend_from_slice(&bitmap.deleted.to_le_bytes());
                }
                sidecars.extend_from_slice(&(retired_memtables.len() as u32).to_le_bytes());
                for retirement in retired_memtables {
                    sidecars.extend_from_slice(retirement.memtable_id.as_bytes());
                    put_str(&mut sidecars, &retirement.segment);
                }
                sidecars.extend_from_slice(&(retired_segments.len() as u32).to_le_bytes());
                for segment in retired_segments {
                    put_str(&mut sidecars, segment);
                }
                buf.extend_from_slice(&(sidecars.len() as u32).to_le_bytes());
                buf.extend_from_slice(&sidecars);
                crate::storage::manifest::log::encode_into(&mut buf, record);
            }
        }
        buf
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut decoder = Decoder { bytes, cursor: 0 };
        match decoder.read_u16()? {
            TAG_TAIL_APPEND => {
                let db = decoder.read_str("db")?;
                let table = decoder.read_str("table")?;
                let partition = decoder.read_str("partition")?;
                let memtable_id =
                    Uuid::from_slice(decoder.take(16, "memtable id")?).map_err(|error| {
                        TaibaiError::Storage(format!("invalid memtable id: {error}"))
                    })?;
                let first_lsn = decoder.read_u64()?;
                let last_lsn = decoder.read_u64()?;
                let frames_len = decoder.read_u32()? as usize;
                let frames = decoder.take(frames_len, "frames")?.to_vec();
                Ok(Self::TailAppend {
                    db,
                    table,
                    partition,
                    memtable_id,
                    first_lsn,
                    last_lsn,
                    frames,
                })
            }
            TAG_SEGMENT_UPDATE => {
                let db = decoder.read_str("db")?;
                let table = decoder.read_str("table")?;
                let segment = decoder.read_str("segment")?;
                let kind = SegmentUpdateKind::from_tag(decoder.take(1, "kind")?[0])?;
                Ok(Self::SegmentUpdate {
                    db,
                    table,
                    segment,
                    kind,
                })
            }
            TAG_TAIL_MUTATION => {
                let db = decoder.read_str("db")?;
                let table = decoder.read_str("table")?;
                let memtable_id =
                    Uuid::from_slice(decoder.take(16, "memtable id")?).map_err(|error| {
                        TaibaiError::Storage(format!("invalid memtable id: {error}"))
                    })?;
                let is_update = decoder.take(1, "is_update")?[0] != 0;
                let sequence = decoder.read_u64()?;
                let payload_len = decoder.read_u32()? as usize;
                let payload = decoder.take(payload_len, "tail mutation payload")?.to_vec();
                Ok(Self::TailMutation {
                    db,
                    table,
                    memtable_id,
                    is_update,
                    sequence,
                    payload,
                })
            }
            TAG_TAIL_REPLACE => {
                let db = decoder.read_str("db")?;
                let table = decoder.read_str("table")?;
                let memtable_id =
                    Uuid::from_slice(decoder.take(16, "memtable id")?).map_err(|error| {
                        TaibaiError::Storage(format!("invalid memtable id: {error}"))
                    })?;
                let partition = decoder.read_str("partition")?;
                let sequence = decoder.read_u64()?;
                let payload_len = decoder.read_u32()? as usize;
                let payload = decoder.take(payload_len, "tail replace payload")?.to_vec();
                Ok(Self::TailReplace {
                    db,
                    table,
                    memtable_id,
                    partition,
                    sequence,
                    payload,
                })
            }
            TAG_TAIL_CLEAR => {
                let db = decoder.read_str("db")?;
                let table = decoder.read_str("table")?;
                let memtable_id =
                    Uuid::from_slice(decoder.take(16, "memtable id")?).map_err(|error| {
                        TaibaiError::Storage(format!("invalid memtable id: {error}"))
                    })?;
                let sequence = decoder.read_u64()?;
                Ok(Self::TailClear {
                    db,
                    table,
                    memtable_id,
                    sequence,
                })
            }
            TAG_CATALOG_SNAPSHOT => {
                let db = decoder.read_str("db")?;
                let json_len = decoder.read_u32()? as usize;
                let json = decoder.take(json_len, "catalog json")?.to_vec();
                Ok(Self::CatalogSnapshot { db, json })
            }
            TAG_AUTH_SNAPSHOT => {
                let json_len = decoder.read_u32()? as usize;
                let json = decoder.take(json_len, "auth json")?.to_vec();
                Ok(Self::AuthSnapshot { json })
            }
            TAG_MANIFEST_COMMIT => {
                let db = decoder.read_str("db")?;
                let table = decoder.read_str("table")?;
                let sidecar_len = decoder.read_u32()? as usize;
                let mut sidecars = Decoder {
                    bytes: decoder.take(sidecar_len, "manifest sidecars")?,
                    cursor: 0,
                };
                let bitmap_count = sidecars.read_u32()? as usize;
                let mut bitmaps = Vec::with_capacity(bitmap_count.min(1024));
                for _ in 0..bitmap_count {
                    let segment = sidecars.read_str("bitmap segment")?;
                    let len = sidecars.read_u32()? as usize;
                    let bitmap = sidecars.take(len, "bitmap")?.to_vec();
                    let deleted = sidecars.read_u64()?;
                    bitmaps.push(ManifestCommitBitmap {
                        segment,
                        bitmap,
                        deleted,
                    });
                }
                let retirement_count = sidecars.read_u32()? as usize;
                let mut retired_memtables = Vec::with_capacity(retirement_count.min(4096));
                for _ in 0..retirement_count {
                    let memtable_id = Uuid::from_slice(sidecars.take(16, "memtable id")?)
                        .map_err(|error| {
                            TaibaiError::Storage(format!("invalid memtable id: {error}"))
                        })?;
                    let segment = sidecars.read_str("retirement segment")?;
                    retired_memtables.push(ManifestCommitRetirement {
                        memtable_id,
                        segment,
                    });
                }
                let retired_segment_count = sidecars.read_u32()? as usize;
                let mut retired_segments = Vec::with_capacity(retired_segment_count.min(4096));
                for _ in 0..retired_segment_count {
                    retired_segments.push(sidecars.read_str("retired segment")?);
                }
                let remaining = &decoder.bytes[decoder.cursor..];
                let record = crate::storage::manifest::log::decode_from(remaining)?;
                Ok(Self::ManifestCommit {
                    db,
                    table,
                    record,
                    bitmaps,
                    retired_memtables,
                    retired_segments,
                })
            }
            tag => Err(TaibaiError::Storage(format!(
                "unknown replication event tag {tag}"
            ))),
        }
    }

    /// `(db, table)` the event touches; used for standby-side routing.
    pub fn topic(&self) -> Option<(&str, &str)> {
        match self {
            Self::TailAppend { db, table, .. }
            | Self::TailMutation { db, table, .. }
            | Self::TailReplace { db, table, .. }
            | Self::TailClear { db, table, .. }
            | Self::SegmentUpdate { db, table, .. }
            | Self::ManifestCommit { db, table, .. } => Some((db, table)),
            Self::CatalogSnapshot { .. } | Self::AuthSnapshot { .. } => None,
        }
    }
}

fn put_str(buf: &mut Vec<u8>, value: &str) {
    buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
    buf.extend_from_slice(value.as_bytes());
}
/// Cursor over an encoded event payload.
struct Decoder<'a> {
    bytes: &'a [u8],
    cursor: usize,
}

impl<'a> Decoder<'a> {
    fn take(&mut self, n: usize, what: &str) -> Result<&'a [u8]> {
        if self.cursor + n > self.bytes.len() {
            return Err(TaibaiError::Storage(format!(
                "replication event truncated while reading {what}"
            )));
        }
        let slice = &self.bytes[self.cursor..self.cursor + n];
        self.cursor += n;
        Ok(slice)
    }

    fn read_u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2, "tag")?.try_into().unwrap()))
    }

    fn read_u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4, "u32")?.try_into().unwrap()))
    }

    fn read_u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8, "u64")?.try_into().unwrap()))
    }

    fn read_str(&mut self, what: &str) -> Result<String> {
        let len = self.read_u32()? as usize;
        let raw = self.take(len, what)?;
        String::from_utf8(raw.to_vec())
            .map_err(|_| TaibaiError::Storage(format!("invalid UTF-8 in {what}")))
    }
}

// ---------------------------------------------------------------------------
// RepLog: sequence assignment, ring buffer, session fan-out
// ---------------------------------------------------------------------------

/// One connected standby's event pipe. Bounded: a stuck consumer is dropped
/// after the send timeout rather than stalling the primary's commit thread.
pub type SessionSink = crossbeam_channel::Sender<(u64, Arc<ReplicationEvent>)>;

struct RepLogState {
    next_seq: u64,
    ring: VecDeque<(u64, Arc<ReplicationEvent>)>,
    /// Approximate heap bytes held by `ring`. The ring is bounded by entry
    /// count, not bytes, so this is the only visibility into how much memory
    /// the retained events actually pin (exposed via `ring_stats`).
    ring_bytes: u64,
    sessions: Vec<SessionSink>,
    /// Sequence position where a locally committed event could not be
    /// published (seq file failure, enqueue timeout, etc). The local mutation
    /// is already durable while the event stream skipped it, so no standby
    /// behind this point may resume from the ring; it must bootstrap instead.
    gap_from: Option<u64>,
}

/// Rough heap footprint of a buffered event — the payload Vec dominates for
/// the frame-carrying variants; the rest is fixed fields plus strings. Used
/// only for accounting/reporting, never for correctness.
fn estimated_event_bytes(event: &ReplicationEvent) -> u64 {
    const WORDS: u64 = 192;
    match event {
        ReplicationEvent::TailAppend {
            db,
            table,
            partition,
            frames,
            ..
        } => WORDS + (db.len() + table.len() + partition.len() + frames.len()) as u64,
        ReplicationEvent::TailMutation {
            db, table, payload, ..
        } => WORDS + (db.len() + table.len() + payload.len()) as u64,
        ReplicationEvent::TailReplace {
            db,
            table,
            partition,
            payload,
            ..
        } => WORDS + (db.len() + table.len() + partition.len() + payload.len()) as u64,
        ReplicationEvent::TailClear { db, table, .. } => {
            WORDS + (db.len() + table.len()) as u64
        }
        ReplicationEvent::SegmentUpdate {
            db, table, segment, ..
        } => WORDS + (db.len() + table.len() + segment.len()) as u64,
        ReplicationEvent::CatalogSnapshot { db, json } => WORDS + (db.len() + json.len()) as u64,
        ReplicationEvent::AuthSnapshot { json } => WORDS + json.len() as u64,
        ReplicationEvent::ManifestCommit {
            db,
            table,
            record,
            bitmaps,
            retired_memtables,
            retired_segments,
        } => {
            let sidecars: u64 = bitmaps
                .iter()
                .map(|bitmap| (bitmap.segment.len() + bitmap.bitmap.len()) as u64 + 24)
                .sum::<u64>()
                + (retired_memtables.len() as u64) * 40
                + retired_segments
                    .iter()
                    .map(|segment| segment.len() as u64 + 4)
                    .sum::<u64>();
            WORDS
                + (db.len() + table.len()) as u64
                + crate::storage::manifest::log::encoded_len(record)
                + sidecars
        }
    }
}

/// Sequence source + ring + fan-out. All mutation happens on the tail-commit
/// thread (see `CommitCommand::Replicate`), so `next_seq` needs no lock of
/// its own; the Mutex guards the ring against the session-registration path
/// running on connection threads.
pub struct RepLog {
    state: Mutex<RepLogState>,
    capacity: usize,
    /// Byte ceiling for the ring; the entry cap alone lets write-heavy
    /// primaries retain hundreds of GB (each event carries a whole
    /// compressed write group, up to 16 MiB). At least the newest event is
    /// always kept, even when it alone exceeds the ceiling.
    ring_max_bytes: u64,
    /// `<data>/wal/replication_seq` — durable high-water for bootstrap.
    seq_file: Mutex<Option<PathBuf>>,
    persisted_seq: AtomicU64,
    /// Events persisted per flush of the seq file.
    persist_every: u64,
    /// Commit-thread handle for structural events (`SegmentUpdate`, and
    /// R2's DML/DDL events): they queue through the commit channel and are
    /// seq-stamped at dequeue, after the tail appends they causally follow.
    tail_committer: OnceLock<Arc<crate::storage::core::durable_tail::TailCommitter>>,
}

const DEFAULT_PERSIST_EVERY: u64 = 256;

impl RepLog {
    pub fn new(capacity: usize, ring_max_bytes: u64, data_dir: &Path) -> Self {
        let seq_file = data_dir.join("wal").join("replication_seq");
        let persisted = read_seq_file(&seq_file).unwrap_or(0);
        Self::from_watermark(capacity, ring_max_bytes, seq_file, persisted)
    }

    fn from_watermark(
        capacity: usize,
        ring_max_bytes: u64,
        seq_file: PathBuf,
        persisted: u64,
    ) -> Self {
        Self {
            state: Mutex::new(RepLogState {
                // Resume after the last durable seq so a primary restart never
                // re-stamps events a standby may have already applied.
                next_seq: persisted + 1,
                ring: VecDeque::new(),
                ring_bytes: 0,
                sessions: Vec::new(),
                gap_from: None,
            }),
            capacity: capacity.max(16),
            ring_max_bytes: ring_max_bytes.max(1024 * 1024),
            seq_file: Mutex::new(Some(seq_file)),
            persisted_seq: AtomicU64::new(persisted),
            persist_every: DEFAULT_PERSIST_EVERY,
            tail_committer: OnceLock::new(),
        }
    }

    /// Primary engine startup: the process's ring starts empty, and events
    /// whose disk mutations committed but whose seq file update was lost in
    /// a hard kill are gone for good. Any seq a previous-incarnation standby
    /// could have applied is within one `persist_every` window above the
    /// loaded high-water (publish flushes the file every `persist_every`
    /// events), so reserve that window: every pre-restart applied seq then
    /// fails `events_after` and goes through online bootstrap instead of
    /// silently resuming past lost events.
    pub fn new_primary(capacity: usize, ring_max_bytes: u64, data_dir: &Path) -> Result<Self> {
        let seq_file = data_dir.join("wal").join("replication_seq");
        let persisted = match std::fs::read_to_string(&seq_file) {
            Ok(raw) => raw.trim().parse::<u64>().map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid replication sequence: {}", seq_file.display()),
                )
            })?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e.into()),
        };
        let exhausted = || std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "replication sequence space exhausted",
        );
        let reserved = persisted.checked_add(DEFAULT_PERSIST_EVERY).ok_or_else(exhausted)?;
        let next = reserved.checked_add(1).ok_or_else(exhausted)?;
        // Keep enough room to advance the cursor through a full publish window.
        next.checked_add(DEFAULT_PERSIST_EVERY).ok_or_else(exhausted)?;
        let mut log = Self::from_watermark(capacity, ring_max_bytes, seq_file, persisted);
        log.try_persist_seq(reserved)?;
        log.state.get_mut().unwrap().next_seq = next;
        Ok(log)
    }

    /// Wire the commit-thread handle (engine startup, after the batch writer
    /// exists).
    pub(crate) fn set_tail_committer(
        &self,
        committer: Arc<crate::storage::core::durable_tail::TailCommitter>,
    ) {
        let _ = self.tail_committer.set(committer);
    }

    /// Enqueue a structural event through the commit channel.
    pub fn enqueue(&self, event: ReplicationEvent) {
        let accepted = match self.tail_committer.get() {
            Some(committer) => committer.submit_event(event),
            None => {
                tracing::warn!("replication event dropped: no commit thread wired");
                false
            }
        };
        if !accepted {
            self.record_publication_gap();
        }
    }

    /// Mark the stream broken at the current sequence position and drop live
    /// sessions. Their sockets may have already received later events, so
    /// letting them reconnect with `events_after` would silently skip the
    /// locally durable mutation whose event was lost.
    pub fn record_publication_gap(&self) {
        let mut state = self.state.lock().unwrap();
        let at = state.next_seq;
        state.gap_from = Some(state.gap_from.map_or(at, |current| current.min(at)));
        state.sessions.clear();
    }

    /// Whether the ring records a compaction/TTL retirement of `segment`.
    /// The fetch path consults this to answer a standby racing a compaction:
    /// the segment's rows live on in the replacement event later in the same
    /// stream, so the stale `SegmentUpdate` can be skipped. A file missing
    /// without a provable retirement still fails loudly (bootstrap drift).
    pub fn segment_retired(&self, db: &str, table: &str, segment: &str) -> bool {
        let state = self.state.lock().unwrap();
        state
            .ring
            .iter()
            .rev()
            .any(|(_, event)| match event.as_ref() {
                ReplicationEvent::ManifestCommit {
                    db: d,
                    table: t,
                    retired_segments,
                    ..
                } => d == db && t == table && retired_segments.iter().any(|name| name == segment),
                _ => false,
            })
    }

    /// Test-only injection of the seq file location.
    #[cfg(test)]
    fn with_persist_every(mut self, every: u64) -> Self {
        self.persist_every = every;
        self
    }

    /// Called only from the tail-commit thread while processing
    /// `CommitCommand::Replicate`: stamp the next seq, buffer, fan out.
    pub fn try_publish(&self, event: ReplicationEvent) -> Result<u64> {
        let mut state = self.state.lock().unwrap();
        let seq = state.next_seq;
        let exhausted = || std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "replication sequence space exhausted",
        );
        let fail = |state: &mut RepLogState, error: TaibaiError| -> Result<u64> {
            state.gap_from = Some(state.gap_from.map_or(seq, |current| current.min(seq)));
            state.sessions.clear();
            Err(error)
        };
        let next = match seq.checked_add(1) {
            Some(next) => next,
            None => return fail(&mut state, exhausted().into()),
        };
        // Reserve before making any event observable. The durable ceiling is
        // not the published cursor; only state.next_seq tracks publication.
        if seq > self.persisted_seq.load(Ordering::Acquire) {
            let width = self.persist_every.max(1);
            let ceiling = match seq.checked_add(width - 1) {
                Some(ceiling) if ceiling.checked_add(1).is_some() => ceiling,
                _ => return fail(&mut state, exhausted().into()),
            };
            if let Err(error) = self.try_persist_seq(ceiling) {
                return fail(&mut state, error.into());
            }
        }
        state.next_seq = next;
        let event = Arc::new(event);
        state.ring.push_back((seq, Arc::clone(&event)));
        state.ring_bytes += estimated_event_bytes(&event);
        while state.ring.len() > self.capacity
            || (state.ring.len() > 1 && state.ring_bytes > self.ring_max_bytes)
        {
            match state.ring.pop_front() {
                Some((_, evicted)) => {
                    state.ring_bytes = state
                        .ring_bytes
                        .saturating_sub(estimated_event_bytes(&evicted));
                }
                None => break,
            }
        }
        // Fan out. A session that cannot keep up is dropped: it will
        // reconnect, resume from its persisted applied seq, and re-pull the
        // ring history. Losing the session is far better than stalling the
        // commit thread — this runs on the only group-commit/fsync thread,
        // so a slow standby used to freeze every table's writes for up to
        // the full timeout per event. The bounded per-session queue absorbs
        // normal jitter; only a genuinely wedged consumer trips the drop.
        state.sessions.retain(|sink| {
            match sink.send_timeout(
                (seq, Arc::clone(&event)),
                std::time::Duration::from_millis(500),
            ) {
                Ok(()) => true,
                Err(crossbeam_channel::SendTimeoutError::Timeout(_)) => {
                    tracing::warn!("replication session fell behind and was dropped");
                    false
                }
                Err(crossbeam_channel::SendTimeoutError::Disconnected(_)) => false,
            }
        });
        Ok(seq)
    }

    /// Durable seq high-water (tmp + rename). Called from the commit thread.
    fn persist_seq(&self, seq: u64) {
        if let Err(error) = self.try_persist_seq(seq) {
            tracing::error!(seq, error = %error, "replication sequence persistence failed");
        }
    }

    fn try_persist_seq(&self, seq: u64) -> Result<()> {
        use crate::storage::segment::meta::{atomic_replace, sync_parent_dir};
        use std::io::Write;

        if seq <= self.persisted_seq.load(Ordering::Acquire) {
            return Ok(());
        }
        let guard = self.seq_file.lock().unwrap();
        // A concurrent ACK may have advanced the watermark while we waited.
        if seq <= self.persisted_seq.load(Ordering::Acquire) {
            return Ok(());
        }
        let path = guard.as_ref().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::NotFound, "missing replication sequence path")
        })?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension("seq.tmp");
        {
            let mut file = std::fs::File::create(&tmp)?;
            file.write_all(seq.to_string().as_bytes())?;
            file.sync_all()?;
        }
        atomic_replace(&tmp, path)?;
        sync_parent_dir(path)?;
        self.persisted_seq.store(seq, Ordering::Release);
        drop(guard);
        Ok(())
    }

    /// Flush the seq file on shutdown.
    pub fn flush_seq(&self) {
        self.persist_seq(self.current_seq());
    }

    /// A standby reported `seq` durably applied (REPL_ACK, or its last_seq at
    /// REPL_HELLO). Advance the persisted high-water to it: the periodic
    /// `persist_every` cadence alone leaves the seq file up to 255 events
    /// behind, and a primary crash then reuses seqs the standby already
    /// consumed — the standby skips the re-delivered events as stale and
    /// silently loses them. Monotonic; acks for already-persisted seqs are
    /// no-ops, so the steady state adds no writes.
    pub fn note_standby_applied(&self, seq: u64) {
        if seq > self.persisted_seq.load(Ordering::Acquire) {
            self.persist_seq(seq);
        }
        // A restart resumes next_seq from the durable file, which can lag a
        // standby's applied watermark by up to `persist_every` events. Any
        // events published in that gap carry seqs the standby already
        // consumed, and every resume filter (events_after, the bridge, the
        // standby's own dedup) silently drops them — the new data they carry
        // is lost with no error. Re-stamp the surviving ring entries above
        // the watermark: they were published after the restart, so they are
        // causally new even though numerically stale. A standby that was
        // behind the watermark now fails events_after explicitly and
        // re-bootstraps instead of silently diverging.
        let mut state = self.state.lock().unwrap();
        if seq + 1 > state.next_seq {
            let mut next = seq + 1;
            for slot in state.ring.iter_mut() {
                slot.0 = next;
                next += 1;
            }
            tracing::warn!(
                standby_applied = seq,
                renumbered = state.ring.len(),
                new_next_seq = next,
                "replication seq fell behind a standby watermark (primary restarted on a stale seq file); ring re-stamped"
            );
            state.next_seq = next;
        }
    }

    /// Bootstrap installed a snapshot cut at `seq`. That snapshot includes
    /// every mutation the primary had committed at or below the cut, even
    /// those whose replication events were lost to a publication gap, so a
    /// cut at the gap boundary clears the gap for resuming from `seq`.
    pub fn note_bootstrap_applied(&self, seq: u64) {
        self.note_standby_applied(seq);
        let mut state = self.state.lock().unwrap();
        if let Some(gap) = state.gap_from {
            if seq.saturating_add(1) >= gap {
                state.gap_from = None;
            }
        }
    }

    pub fn current_seq(&self) -> u64 {
        self.state.lock().unwrap().next_seq - 1
    }

    pub fn persisted_seq(&self) -> u64 {
        self.persisted_seq.load(Ordering::Acquire)
    }

    /// Snapshot for a (re)connecting standby: events strictly after
    /// `after_seq`. `Err(())` when the gap is older than the ring
    /// (re-bootstrap required).
    pub fn events_after(&self, after_seq: u64) -> Result<Vec<(u64, Arc<ReplicationEvent>)>> {
        let state = self.state.lock().unwrap();
        let oldest = state
            .ring
            .front()
            .map(|(seq, _)| *seq)
            .unwrap_or(state.next_seq);
        if let Some(gap) = state.gap_from {
            if after_seq < gap {
                return Err(TaibaiError::Storage(format!(
                    "standby at seq {after_seq} missed a locally committed event at seq {gap} \
                     (replication publication failed); re-bootstrap from a backup is required"
                )));
            }
        }
        if after_seq.checked_add(1).is_none_or(|next| next < oldest) {
            return Err(TaibaiError::Storage(format!(
                "standby at seq {after_seq} is behind the replication ring (oldest {}); \
                 re-bootstrap from a backup is required",
                oldest.saturating_sub(1)
            )));
        }
        Ok(state
            .ring
            .iter()
            .filter(|(seq, _)| *seq > after_seq)
            .map(|(seq, event)| (*seq, Arc::clone(event)))
            .collect())
    }

    /// Register a live standby session; returns `(oldest_available,
    /// next_seq)` for the resume decision.
    pub fn register_session(&self, sink: &SessionSink) -> (u64, u64) {
        let mut state = self.state.lock().unwrap();
        let oldest = state
            .ring
            .front()
            .map(|(seq, _)| *seq)
            .unwrap_or(state.next_seq);
        state.sessions.push(sink.clone());
        (oldest.saturating_sub(1), state.next_seq - 1)
    }

    pub fn remove_session(&self, sink: &SessionSink) {
        let mut state = self.state.lock().unwrap();
        state.sessions.retain(|sender| !sender.same_channel(sink));
    }

    /// Whether `sink` is still registered. The fan-out drops a session that
    /// cannot keep up; the push thread polls this because it holds its own
    /// sender clone, so its receiver would never observe a disconnect.
    pub fn has_session(&self, sink: &SessionSink) -> bool {
        let state = self.state.lock().unwrap();
        state
            .sessions
            .iter()
            .any(|sender| sender.same_channel(sink))
    }

    pub fn session_count(&self) -> usize {
        self.state.lock().unwrap().sessions.len()
    }

    /// `(retained events, approximate heap bytes)` for the ring. The ring is
    /// entry-bounded only, so bytes are what `SHOW MEMORY` needs to report.
    pub fn ring_stats(&self) -> (usize, u64) {
        let state = self.state.lock().unwrap();
        (state.ring.len(), state.ring_bytes)
    }

    /// Configured byte ceiling for the ring (`SHOW MEMORY`).
    pub fn ring_byte_limit(&self) -> u64 {
        self.ring_max_bytes
    }
}

fn read_seq_file(path: &Path) -> Option<u64> {
    let raw = std::fs::read_to_string(path).ok()?;
    raw.trim().parse::<u64>().ok()
}

/// Standby-side mirrored manifest version for `(db, table)` (test surface).
#[doc(hidden)]
pub fn mirrored_manifest_version(db: &str, table: &str) -> Option<u64> {
    manifest_mirror::version(db, table)
}

/// Persisted standby manifest version for `(db, table)` (test surface):
/// reads the per-table version file, falling back to the legacy aggregate.
#[doc(hidden)]
pub fn persisted_manifest_version(data_dir: &Path, db: &str, table: &str) -> Option<u64> {
    manifest_mirror::persisted_version(data_dir, db, table)
}

/// Drop the in-process mirror state (test surface; the file on disk stays).
#[doc(hidden)]
pub fn reset_manifest_mirror() {
    manifest_mirror::reset();
}

/// Read the durable replication seq for a data directory (used by the backup
/// tool to stamp manifests).
pub fn durable_replication_seq(data_dir: &Path) -> u64 {
    read_seq_file(&data_dir.join("wal").join("replication_seq")).unwrap_or(0)
}

/// Standby-side durable applied-seq state (`<data>/wal/replication_applied`).
pub struct AppliedSeqState {
    path: PathBuf,
    pending: Mutex<u64>,
    persisted: AtomicU64,
}

impl AppliedSeqState {
    pub fn load(data_dir: &Path) -> Self {
        let path = data_dir.join("wal").join("replication_applied");
        let persisted = read_seq_file(&path).unwrap_or(0);
        Self::from_seq(path, persisted)
    }

    fn from_seq(path: PathBuf, persisted: u64) -> Self {
        Self {
            path,
            pending: Mutex::new(persisted),
            persisted: AtomicU64::new(persisted),
        }
    }

    pub fn applied(&self) -> u64 {
        self.persisted.load(Ordering::Acquire)
    }

    pub(super) fn prepare(&self, seq: u64, digest: u32, event: &[u8]) -> Result<()> {
        apply_log::prepare(self, seq, digest, event)
    }

    pub(super) fn inflight(&self) -> Result<Option<(u64, u32, Vec<u8>)>> {
        apply_log::inflight(self)
    }

    /// Commit the prepared event as applied. The sequence must advance by
    /// exactly one from the durable watermark and match the prepared intent.
    pub fn persist(&self, seq: u64) -> Result<()> {
        let pending_path = self.path.with_file_name("replication_inflight");
        let Some(intent) = apply_log::read(&pending_path)? else {
            return Err(TaibaiError::Storage("replication commit has no prepared event".into()));
        };
        if intent.len() < 24
            || u64::from_le_bytes(intent[0..8].try_into().unwrap()) != self.applied()
            || u64::from_le_bytes(intent[8..16].try_into().unwrap()) != seq
            || u32::from_le_bytes(intent[20..24].try_into().unwrap()) as usize != intent.len() - 24
            || self.applied().checked_add(1) != Some(seq)
        {
            return Err(TaibaiError::Storage("replication commit does not match prepared event".into()));
        }
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        apply_log::replace(&self.path, seq.to_string().as_bytes())?;
        self.persisted.store(seq, Ordering::Release);
        apply_log::remove(&pending_path)?;
        Ok(())
    }

    pub(super) fn commit_bootstrap(&self, seq: u64) -> Result<()> {
        apply_log::replace(&self.path, seq.to_string().as_bytes())?;
        *self.pending.lock().unwrap() = seq;
        self.persisted.store(seq, Ordering::Release);
        apply_log::remove(&self.path.with_file_name("replication_inflight"))?;
        apply_log::remove(&self.path.with_file_name("replication_pending"))?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "replication_test.rs"]
mod tests;
