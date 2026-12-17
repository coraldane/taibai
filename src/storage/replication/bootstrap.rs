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

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use crate::storage::segment::meta::{atomic_replace, sync_parent_dir};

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
                segments.push(BootstrapSegment { name, rows, bitmap });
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
        let cut = Self {
            seq,
            db,
            catalog,
            auth,
            tables,
        };
        validate_cut(&cut)?;
        Ok(cut)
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
    let catalog =
        std::fs::read(meta_dir.join("catalogs").join(format!("{db}.json"))).map_err(|error| {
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

fn clear_table_cache(engine: &Engine, db: &str, table: &str) -> Result<()> {
    let table_dir = engine.segment_mgr().table_dir(db, table);
    engine.clear_hot_partition_segments(&table_dir);
    engine.batch_writer().drain_table_tail(db, table)?;
    engine.segment_mgr().close_table_state_handles(db, table);
    engine.segment_mgr().invalidate_readers_under(&table_dir);
    engine.index_manager().drop_table_index_states(db, table);
    engine.memtable_manager().clear_table(db, table);
    forget_storage(&table_dir);
    Ok(())
}

fn forget_storage(dir: &Path) {
    crate::storage::deletion_vector::forget_table(dir);
    crate::storage::manifest::shadow::forget_registry_entry(dir);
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
    atomic_replace(&tmp, path)?;
    sync_parent_dir(path)
}

// One standby receiver owns this hidden generation. Only the durable intent
// distinguishes an interrupted download (discardable) from an install (redo).
const GENERATION: &str = ".replication-bootstrap";
const MAGIC: &[u8] = b"TBBOOT01";

fn sync_dir(dir: &Path) -> Result<()> {
    sync_parent_dir(&dir.join("entry"))
}

fn check_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.starts_with('.')
        || name.ends_with([' ', '.'])
        || name.contains(['/', '\\', ':'])
        || name.chars().any(char::is_control)
    {
        return Err(TaibaiError::Storage(format!(
            "invalid bootstrap name: {name:?}"
        )));
    }
    Ok(())
}

fn validate_cut(cut: &BootstrapCut) -> Result<()> {
    check_name(&cut.db)?;
    if cut.db.eq_ignore_ascii_case("wal") || cut.db.eq_ignore_ascii_case("meta") {
        return Err(TaibaiError::Storage("reserved bootstrap database".into()));
    }
    let mut names = BTreeSet::new();
    for table in &cut.tables {
        check_name(&table.table)?;
        if table.db != cut.db || !names.insert(&table.table) {
            return Err(TaibaiError::Storage(
                "inconsistent bootstrap table list".into(),
            ));
        }
        for segment in &table.segments {
            check_name(&segment.name)?;
        }
    }
    Ok(())
}

fn ensure_undecided(root: &Path) -> Result<()> {
    if root.join("intent").try_exists()? {
        return Err(TaibaiError::Storage(
            "bootstrap install must be resumed first".into(),
        ));
    }
    Ok(())
}

pub(crate) fn begin_stage(data_dir: &Path) -> Result<PathBuf> {
    let root = data_dir.join(GENERATION);
    ensure_undecided(&root)?;
    let stage = root.join("new");
    if root.try_exists()? {
        if stage.try_exists()? {
            for entry in fs::read_dir(&stage)? {
                let entry = entry?;
                let path = entry.path();
                if entry.file_type()?.is_dir() {
                    forget_storage(&path);
                }
                crate::storage::deletion_vector::forget_table(&path);
                crate::storage::manifest::shadow::forget_registry_entry(&path);
            }
        }
        fs::remove_dir_all(&root)?;
    }
    fs::create_dir_all(&stage)?;
    fs::create_dir(root.join("old"))?;
    sync_dir(&root)?;
    sync_dir(data_dir)?;
    Ok(stage)
}

// Include nested deletion-vector logs, not just the segment files.
fn sync_tree(dir: &Path) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            sync_tree(&entry.path())?;
        } else if kind.is_file() {
            fs::OpenOptions::new()
                .write(true)
                .open(entry.path())?
                .sync_all()?;
        } else {
            return Err(TaibaiError::Storage(
                "unexpected bootstrap staging entry".into(),
            ));
        }
    }
    sync_dir(dir)
}

fn decide(data_dir: &Path, cut: &BootstrapCut) -> Result<Vec<String>> {
    validate_cut(cut)?;
    let root = data_dir.join(GENERATION);
    ensure_undecided(&root)?;
    let stage = root.join("new");
    for table in &cut.tables {
        let dir = stage.join(&table.table);
        if table.segments.is_empty() && !dir.try_exists()? {
            fs::create_dir(&dir)?;
        }
        if !fs::symlink_metadata(&dir)?.is_dir() {
            return Err(TaibaiError::Storage(
                "invalid staged table directory".into(),
            ));
        }
    }
    sync_tree(&stage)?;
    for table in &cut.tables {
        forget_storage(&stage.join(&table.table));
    }
    let live = data_dir.join(&cut.db);
    fs::create_dir_all(&live)?;
    sync_dir(data_dir)?;
    let mut old = Vec::new();
    for entry in fs::read_dir(live)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| TaibaiError::Storage("non-UTF8 table directory".into()))?;
        if name.starts_with('.') {
            continue;
        } // DDL tombstone registries
        check_name(&name)?;
        old.push(name);
    }
    let mut bytes = MAGIC.to_vec();
    bytes.extend_from_slice(&(old.len() as u32).to_le_bytes());
    for name in &old {
        put_str(&mut bytes, name);
    }
    let cut_bytes = cut.encode();
    put_bytes(&mut bytes, &cut_bytes);
    let crc = crc32fast::hash(&bytes);
    bytes.extend_from_slice(&crc.to_le_bytes());
    write_file_atomic(&root.join("intent"), &bytes)?;
    Ok(old)
}

fn read_intent(root: &Path) -> Result<Option<(BootstrapCut, Vec<String>)>> {
    let bytes = match fs::read(root.join("intent")) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if bytes.len() < MAGIC.len() + 4 {
        return Err(TaibaiError::Storage(
            "truncated bootstrap install intent".into(),
        ));
    }
    let (body, crc) = bytes.split_at(bytes.len() - 4);
    if !body.starts_with(MAGIC) || crc != crc32fast::hash(body).to_le_bytes() {
        return Err(TaibaiError::Storage(
            "corrupt bootstrap install intent".into(),
        ));
    }
    let mut cursor = MAGIC.len();
    let mut old = Vec::new();
    for _ in 0..take_u32(body, &mut cursor)? {
        let name = take_str(body, &mut cursor)?;
        check_name(&name)?;
        old.push(name);
    }
    let cut_bytes = take_bytes(body, &mut cursor)?;
    if cursor != body.len() {
        return Err(TaibaiError::Storage(
            "bootstrap install intent has trailing bytes".into(),
        ));
    }
    let cut = BootstrapCut::decode(&cut_bytes)?;
    validate_cut(&cut)?;
    Ok(Some((cut, old)))
}

fn switch_tables(data_dir: &Path, cut: &BootstrapCut, old: &[String]) -> Result<()> {
    let root = data_dir.join(GENERATION);
    let stage = root.join("new");
    let backup = root.join("old");
    let live = data_dir.join(&cut.db);
    // Never re-enumerate live on replay. A saved old directory is a durable
    // receipt: the same name in live now belongs to the NEW generation.
    for name in old {
        let saved = backup.join(name);
        if !saved.try_exists()? {
            let current = live.join(name);
            if current.try_exists()? {
                atomic_replace(&current, &saved)?;
            } else if !cut.tables.iter().any(|table| table.table == *name) {
                return Err(TaibaiError::Storage(format!(
                    "old bootstrap table disappeared before it was preserved: {name}"
                )));
            }
        }
    }
    sync_dir(&backup)?;
    sync_dir(&live)?;
    for table in &cut.tables {
        let src = stage.join(&table.table);
        let dst = live.join(&table.table);
        crate::storage::deletion_vector::forget_table(&src);
        crate::storage::manifest::shadow::forget_registry_entry(&src);
        if src.try_exists()? {
            if dst.try_exists()? {
                return Err(TaibaiError::Storage(format!(
                    "unexpected live table: {}",
                    dst.display()
                )));
            }
            atomic_replace(&src, &dst)?;
        } else if !fs::symlink_metadata(&dst)?.is_dir() {
            return Err(TaibaiError::Storage("missing installed table".into()));
        }
    }
    sync_dir(&live)?;
    sync_dir(&stage)
}

fn finish_install(
    data_dir: &Path,
    engine: Option<&Engine>,
    cut: &BootstrapCut,
    old: &[String],
) -> Result<()> {
    let root = data_dir.join(GENERATION);
    sync_dir(&root)?; // retry a failed intent directory sync before moving anything
    switch_tables(data_dir, cut, old)?;
    let meta = data_dir.join("meta");
    let catalog = meta.join("catalogs").join(format!("{}.json", cut.db));
    write_file_atomic(&catalog, &cut.catalog)?;
    if !cut.auth.is_empty() {
        write_file_atomic(&meta.join("auth.json"), &cut.auth)?;
    }
    sync_dir(&meta)?;
    sync_dir(data_dir)?;
    if let Some(engine) = engine {
        engine.reload_catalog(&cut.db)?;
        if !cut.auth.is_empty() {
            engine.auth_manager().reload()?;
        }
        let live = data_dir.join(&cut.db);
        for table in &cut.tables {
            let table_dir = live.join(&table.table);
            crate::storage::deletion_vector::load_table(&table_dir)?;
            crate::storage::manifest::shadow::forget_registry_entry(&table_dir);
        }
    }
    let entries: Vec<_> = cut
        .tables
        .iter()
        .map(|t| (t.db.clone(), t.table.clone(), t.version))
        .collect();
    super::manifest_mirror::seed(data_dir, &entries)?;
    let wal = data_dir.join("wal");
    let versions = wal.join("replication_manifest_versions.d");
    if versions.try_exists()? {
        sync_dir(&versions)?;
    }
    super::AppliedSeqState::load(data_dir).commit_bootstrap(cut.seq)?;
    sync_dir(&wal)?;
    sync_dir(data_dir)?;
    for file in ["replication_inflight", "replication_pending"] {
        match fs::remove_file(wal.join(file)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    sync_dir(&wal)?;
    fs::remove_file(root.join("intent"))?;
    sync_dir(&root)?;
    // Cleanup is not part of the decision. begin_stage retries it if a reader
    // still holds a Windows handle or we crash during removal.
    let _ = fs::remove_dir_all(&root);
    sync_dir(data_dir)
}

fn install_live(engine: &Engine, cut: &BootstrapCut, old: &[String]) -> Result<()> {
    let db = &cut.db;
    let mut names: BTreeSet<_> = old.iter().cloned().collect();
    names.extend(cut.tables.iter().map(|t| t.table.clone()));
    if let Some(catalog) = engine.catalogs().read().unwrap().get(db) {
        names.extend(catalog.table_names().into_iter().map(str::to_string));
    }
    let tables: Vec<_> = names.into_iter().collect();
    let mgr = engine.segment_mgr();
    mgr.with_database_mutation_locks(db, &tables, || {
        for table in &tables {
            clear_table_cache(engine, db, table)?;
        }
        let result = finish_install(engine.data_dir(), Some(engine), cut, old);
        for table in &tables {
            mgr.remove_table_state(db, table);
        }
        result
    })
}

pub(crate) fn install_stage(engine: &Engine, cut: &BootstrapCut) -> Result<()> {
    let old = decide(engine.data_dir(), cut)?;
    install_live(engine, cut, &old)
}

pub(crate) fn recover_install(data_dir: &Path) -> Result<()> {
    if let Some((cut, old)) = read_intent(&data_dir.join(GENERATION))? {
        finish_install(data_dir, None, &cut, &old)?;
    }
    Ok(())
}

pub(crate) fn resume_install(engine: &Engine) -> Result<()> {
    if let Some((cut, old)) = read_intent(&engine.data_dir().join(GENERATION))? {
        install_live(engine, &cut, &old)?;
    }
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
    fn install_intent_recovers_partial_table_swaps_without_losing_old_tables() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        let root = data.join(GENERATION);
        let live = data.join("main");
        fs::create_dir_all(live.join("old_only")).unwrap();
        fs::write(live.join("old_only").join("marker"), b"old").unwrap();
        fs::create_dir_all(root.join("new").join("new_table")).unwrap();
        fs::create_dir_all(root.join("old")).unwrap();
        let cut = BootstrapCut {
            seq: 91,
            db: "main".into(),
            catalog: b"{}".to_vec(),
            auth: Vec::new(),
            tables: vec![BootstrapTable {
                db: "main".into(),
                table: "new_table".into(),
                version: 4,
                segments: Vec::new(),
            }],
        };
        let old = decide(data, &cut).unwrap();
        assert_eq!(old, vec!["old_only".to_string()]);
        // Simulate a crash after saving old directories and installing one table.
        atomic_replace(&live.join("old_only"), &root.join("old").join("old_only")).unwrap();
        atomic_replace(&root.join("new").join("new_table"), &live.join("new_table")).unwrap();
        recover_install(data).unwrap();
        assert!(live.join("new_table").is_dir());
        assert!(!live.join("old_only").exists());
        assert_eq!(
            fs::read_to_string(data.join("meta").join("catalogs").join("main.json")).unwrap(),
            "{}"
        );
        assert_eq!(
            super::super::read_seq_file(&data.join("wal").join("replication_applied")).unwrap(),
            91
        );
        assert!(!root.join("intent").exists());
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
            segment
                .bitmap
                .iter()
                .map(|byte| byte.count_ones())
                .sum::<u32>(),
            1,
            "the deleted row must be in the captured bitmap"
        );
    }
}
