//! Online bootstrap: replace "re-bootstrap from a backup is required" with a
//! consistent snapshot served over the replication connection.
//!
//! When a standby's applied seq has fallen behind the primary's in-memory
//! event ring, `handle_repl_hello` captures a cut instead of failing:
//!
//! 1. Take the database-wide mutation gate (same locks DROP DATABASE uses),
//!    which freezes every writer, TTL purge, compaction and background flush
//!    of that database.
//! 2. Flush every table's memtables / durable tails into sealed segments and
//!    seal the hot active writers, so nothing table-resident is left in a
//!    mutable file.
//! 3. Drain the tail-commit channel and record the watermark. Every
//!    replication event the captured files reflect has been seq-stamped by
//!    then, so the standby can skip everything `<= seq`.
//! 4. Read each table's manifest version and segment list. Segment files are
//!    immutable once sealed, and their delete bitmaps are read from the
//!    deletion vector (the footer bitmap is already composed in the reader).
//!
//! The catalog / auth bytes are read after the gate is released: their saves
//! happen before their snapshot events are published, so a copy after the
//! watermark either already contains the change (event `<= seq`, skipped but
//! reflected) or the change's event is `> seq` and replays idempotently.
//!
//! The standby installs the cut (see `standby::apply_bootstrap`), then answers
//! REPL_BOOTSTRAP_DONE and the live stream resumes at `seq + 1`.

use std::path::Path;

use crate::common::error::{Result, TaibaiError};
use crate::sql::execution::engine::Engine;
use crate::storage::manifest::{log as manifest_log, TableManifest};
use crate::storage::segment::SegmentReader;
use crate::storage::segment_manager::SegmentManager;

/// One sealed segment in the cut: name relative to the table directory, row
/// count, and the complete visible delete bitmap (footer + deletion vector).
#[derive(Debug, Clone)]
pub struct BootstrapSegment {
    pub name: String,
    pub rows: u64,
    pub bitmap: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct BootstrapTable {
    pub db: String,
    pub table: String,
    /// Manifest version at the cut; the next commit event continues at +1.
    pub version: u64,
    pub segments: Vec<BootstrapSegment>,
}

/// A consistent snapshot of one database at replication seq `seq`.
#[derive(Debug, Clone)]
pub struct BootstrapCut {
    pub seq: u64,
    pub db: String,
    pub catalog: Vec<u8>,
    pub auth: Vec<u8>,
    pub tables: Vec<BootstrapTable>,
}

impl BootstrapCut {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&self.seq.to_le_bytes());
        put_str(&mut buf, &self.db);
        put_bytes(&mut buf, &self.catalog);
        put_bytes(&mut buf, &self.auth);
        buf.extend_from_slice(&(self.tables.len() as u32).to_le_bytes());
        for table in &self.tables {
            put_str(&mut buf, &table.db);
            put_str(&mut buf, &table.table);
            buf.extend_from_slice(&table.version.to_le_bytes());
            buf.extend_from_slice(&(table.segments.len() as u32).to_le_bytes());
            for segment in &table.segments {
                put_str(&mut buf, &segment.name);
                buf.extend_from_slice(&segment.rows.to_le_bytes());
                put_bytes(&mut buf, &segment.bitmap);
            }
        }
        buf
    }

    pub fn decode(payload: &[u8]) -> Result<Self> {
        let mut cursor = 0usize;
        let seq = take_u64(payload, &mut cursor)?;
        let db = take_str(payload, &mut cursor)?;
        let catalog = take_bytes(payload, &mut cursor)?;
        let auth = take_bytes(payload, &mut cursor)?;
        let table_count = take_u32(payload, &mut cursor)? as usize;
        let mut tables = Vec::with_capacity(table_count.min(1024));
        for _ in 0..table_count {
            let table_db = take_str(payload, &mut cursor)?;
            let table = take_str(payload, &mut cursor)?;
            let version = take_u64(payload, &mut cursor)?;
            let segment_count = take_u32(payload, &mut cursor)? as usize;
            let mut segments = Vec::with_capacity(segment_count.min(1024));
            for _ in 0..segment_count {
                let name = take_str(payload, &mut cursor)?;
                let rows = take_u64(payload, &mut cursor)?;
                let bitmap = take_bytes(payload, &mut cursor)?;
                segments.push(BootstrapSegment {
                    name,
                    rows,
                    bitmap,
                });
            }
            tables.push(BootstrapTable {
                db: table_db,
                table,
                version,
                segments,
            });
        }
        if cursor != payload.len() {
            return Err(TaibaiError::Storage(
                "REPL_BOOTSTRAP_BEGIN payload has trailing bytes".into(),
            ));
        }
        Ok(Self {
            seq,
            db,
            catalog,
            auth,
            tables,
        })
    }
}

fn put_str(buf: &mut Vec<u8>, value: &str) {
    put_bytes(buf, value.as_bytes());
}

fn put_bytes(buf: &mut Vec<u8>, value: &[u8]) {
    buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
    buf.extend_from_slice(value);
}

fn take_u32(payload: &[u8], cursor: &mut usize) -> Result<u32> {
    let end = cursor
        .checked_add(4)
        .filter(|end| *end <= payload.len())
        .ok_or_else(|| TaibaiError::Storage("bootstrap payload truncated".into()))?;
    let value = u32::from_le_bytes(payload[*cursor..end].try_into().unwrap());
    *cursor = end;
    Ok(value)
}

fn take_u64(payload: &[u8], cursor: &mut usize) -> Result<u64> {
    let end = cursor
        .checked_add(8)
        .filter(|end| *end <= payload.len())
        .ok_or_else(|| TaibaiError::Storage("bootstrap payload truncated".into()))?;
    let value = u64::from_le_bytes(payload[*cursor..end].try_into().unwrap());
    *cursor = end;
    Ok(value)
}

fn take_slice<'a>(payload: &'a [u8], cursor: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = cursor
        .checked_add(len)
        .filter(|end| *end <= payload.len())
        .ok_or_else(|| TaibaiError::Storage("bootstrap payload truncated".into()))?;
    let slice = &payload[*cursor..end];
    *cursor = end;
    Ok(slice)
}

fn take_bytes(payload: &[u8], cursor: &mut usize) -> Result<Vec<u8>> {
    let len = take_u32(payload, cursor)? as usize;
    Ok(take_slice(payload, cursor, len)?.to_vec())
}

fn take_str(payload: &[u8], cursor: &mut usize) -> Result<String> {
    let len = take_u32(payload, cursor)? as usize;
    String::from_utf8(take_slice(payload, cursor, len)?.to_vec())
        .map_err(|error| TaibaiError::Storage(format!("bootstrap payload string: {error}")))
}

/// Capture a consistent cut of `db` on the primary. Blocks while every table
/// of the database is flushed and sealed; concurrent writes to the database
/// wait on the mutation gate for the duration.
pub fn capture(engine: &Engine, db: &str) -> Result<BootstrapCut> {
    let tables = {
        let catalogs = engine.catalogs().read().unwrap();
        let catalog = catalogs.get(db).ok_or_else(|| {
            TaibaiError::Storage(format!(
                "online bootstrap: database '{db}' does not exist on the primary"
            ))
        })?;
        catalog
            .table_names()
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>()
    };

    let seg_mgr = engine.segment_mgr();
    let (seq, captured) = seg_mgr.with_database_mutation_locks(db, &tables, || {
        for table in &tables {
            engine
                .batch_writer()
                .flush_table_under_table_lock(db, table)?;
            seg_mgr.seal_table_active_under_table_lock(db, table)?;
        }
        engine.batch_writer().sync_commit_watermark()?;
        let seq = engine.rep_log().map(|log| log.current_seq()).unwrap_or(0);

        let mut captured = Vec::with_capacity(tables.len());
        for table in &tables {
            // A table dropped between listing and the gate would still be in
            // `tables`; skip what no longer exists.
            if engine.get_table_meta(db, table).is_none() {
                continue;
            }
            let table_dir = seg_mgr.table_dir(db, table);
            let version = manifest_log::read(&manifest_log::log_path(&table_dir), false)
                .map(|(records, _)| TableManifest::replay(&records).version())
                .unwrap_or(0);
            let mut segments = Vec::new();
            for path in SegmentManager::discover_segments(&table_dir)? {
                let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                    continue;
                };
                let reader = SegmentReader::open(&path)?;
                segments.push(BootstrapSegment {
                    name: name.to_string(),
                    rows: reader.row_count(),
                    bitmap: reader.delete_bitmap().to_vec(),
                });
            }
            captured.push(BootstrapTable {
                db: db.to_string(),
                table: table.clone(),
                version,
                segments,
            });
        }
        Ok((seq, captured))
    })?;

    let meta_dir = engine.data_dir().join("meta");
    let catalog = std::fs::read(meta_dir.join("catalogs").join(format!("{db}.json")))
        .map_err(|error| {
            TaibaiError::Storage(format!(
                "online bootstrap: cannot read the catalog of '{db}': {error}"
            ))
        })?;
    let auth = std::fs::read(meta_dir.join("auth.json")).unwrap_or_default();

    Ok(BootstrapCut {
        seq,
        db: db.to_string(),
        catalog,
        auth,
        tables: captured,
    })
}

/// Tear a standby-side table down to an empty table directory so the cut can
/// be installed. Mirrors the DDL drop sequence: drain writes, drop cached
/// handles/states (Windows cannot remove open files), forget per-table
/// registries, then remove the directory.
pub(crate) fn reset_table_storage(engine: &Engine, db: &str, table: &str) -> Result<()> {
    let table_dir = engine.segment_mgr().table_dir(db, table);
    engine.clear_hot_partition_segments(&table_dir);
    engine.batch_writer().drain_table_tail(db, table)?;
    engine.segment_mgr().close_table_state_handles(db, table);
    engine.segment_mgr().invalidate_readers_under(&table_dir);
    engine.index_manager().drop_table_index_states(db, table);
    engine.memtable_manager().clear_table(db, table);
    engine.segment_mgr().remove_table_state(db, table);
    crate::storage::deletion_vector::forget_table(&table_dir);
    crate::storage::manifest::shadow::forget_registry_entry(&table_dir);
    if table_dir.exists() {
        std::fs::remove_dir_all(&table_dir)?;
    }
    Ok(())
}

/// Write bytes atomically (tmp + fsync + rename) below `path`.
pub(crate) fn write_file_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("bootstrap_tmp");
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    crate::storage::segment::meta::atomic_replace(&tmp, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cut_payload_round_trips() {
        let cut = BootstrapCut {
            seq: 42,
            db: "main".to_string(),
            catalog: b"{\"tables\":{}}".to_vec(),
            auth: Vec::new(),
            tables: vec![BootstrapTable {
                db: "main".to_string(),
                table: "t".to_string(),
                version: 7,
                segments: vec![
                    BootstrapSegment {
                        name: "seg_00001.dat".to_string(),
                        rows: 10,
                        bitmap: vec![0b0000_0101],
                    },
                    BootstrapSegment {
                        name: "p20250101_0002.dat".to_string(),
                        rows: 0,
                        bitmap: Vec::new(),
                    },
                ],
            }],
        };
        let decoded = BootstrapCut::decode(&cut.encode()).unwrap();
        assert_eq!(decoded.seq, 42);
        assert_eq!(decoded.db, "main");
        assert_eq!(decoded.catalog, b"{\"tables\":{}}");
        assert!(decoded.auth.is_empty());
        assert_eq!(decoded.tables.len(), 1);
        assert_eq!(decoded.tables[0].version, 7);
        assert_eq!(decoded.tables[0].segments.len(), 2);
        assert_eq!(decoded.tables[0].segments[1].name, "p20250101_0002.dat");
        assert_eq!(decoded.tables[0].segments[0].bitmap, vec![0b0000_0101]);
    }

    #[test]
    fn truncated_payload_is_rejected() {
        let cut = BootstrapCut {
            seq: 1,
            db: "main".to_string(),
            catalog: Vec::new(),
            auth: Vec::new(),
            tables: Vec::new(),
        };
        let mut encoded = cut.encode();
        encoded.truncate(encoded.len() - 1);
        assert!(BootstrapCut::decode(&encoded).is_err());
    }

    #[test]
    fn capture_reads_sealed_segments_and_bitmaps() {
        use crate::net::session::Session;
        use crate::sql::execution::engine::ExecResult;

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::new(dir.path(), "main").unwrap();
        let mut session = Session::new("root".to_string(), "main".to_string());
        let statements = {
            let values: Vec<String> = (0..1_000).map(|id| format!("({id},{id})")).collect();
            vec![
                "CREATE TABLE bt (id INT64 PRIMARY KEY, v INT64)".to_string(),
                format!("INSERT INTO bt (id, v) VALUES {}", values.join(",")),
                "FLUSH TABLE bt".to_string(),
                // Delete AFTER the flush so the tombstone lives in the
                // deletion vector instead of being dropped at flush time.
                "DELETE FROM bt WHERE id = 10".to_string(),
            ]
        };
        for sql in &statements {
            let result = engine.execute(&mut session, sql).expect(sql);
            assert!(matches!(result, ExecResult::Ok { .. }), "{sql}");
        }

        let cut = capture(&engine, "main").unwrap();
        assert_eq!(cut.db, "main");
        assert!(!cut.catalog.is_empty());
        assert_eq!(cut.tables.len(), 1);
        let table = &cut.tables[0];
        assert_eq!(table.table, "bt");
        assert_eq!(table.segments.len(), 1);
        let segment = &table.segments[0];
        assert_eq!(segment.rows, 1_000);
        assert_eq!(
            segment.bitmap.iter().map(|byte| byte.count_ones()).sum::<u32>(),
            1,
            "the deleted row must be in the captured bitmap"
        );
    }
}
