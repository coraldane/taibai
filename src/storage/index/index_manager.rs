use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, RwLock};

use crate::common::error::{Result, TaibaiError};
use crate::storage::segment_manager::SegmentManager;
use crate::types::scalar::ScalarValue;

mod codec;
mod compaction;
mod state_ops;
mod stream_build;
mod types;

use self::codec::*;
#[cfg(test)]
use self::compaction::UniqueIndexCompactionJob;
#[cfg(test)]
use self::compaction::UniqueIndexRunMergeJob;
use self::state_ops::*;
use self::types::*;
pub use self::types::{
    PreparedUniqueIndexEntry, UniqueIndexBlock, UniqueIndexData, UniqueIndexEntry,
    UniqueIndexSnapshot, UniqueRowLocation,
};
pub const PRIMARY_LOCATION_INDEX_NAME: &str = "__taibai_primary_location";

/// Unique/PK keys published per explicit transaction, per (db, table), per
/// index name — the statement-time visibility record ROLLBACK retracts.
type TxnPublishedUniqueKeys =
    std::sync::Mutex<HashMap<u64, HashMap<(String, String), Vec<(String, Vec<Vec<ScalarValue>>)>>>>;

pub struct IndexManager {
    unique_indexes: Arc<RwLock<HashMap<String, Arc<UniqueIndexState>>>>,
    primary_key_indexes: RwLock<HashMap<String, HashSet<Vec<u8>>>>,
    segment_mgr: Arc<SegmentManager>,
    data_dir: PathBuf,
    unique_index_compaction: Mutex<UniqueIndexCompactionSchedule>,
    /// 索引文件的发布与加载互斥。发布方（重建、压缩）在这把锁里换基座文件、撤掉或改写
    /// 增量与进度文件；缓存未命中的加载方在同一把锁里把这几份文件读全。不互斥的话，
    /// 加载会撞上「文件刚被撤掉」而报找不到文件，或者读出「旧基座 + 已撤掉的增量」
    /// 这种缺条目的状态。
    index_files: Arc<Mutex<()>>,
    /// Unique/PK keys that explicit-transaction INSERT statements published
    /// at statement time. Entries become visible to constraint probes before
    /// COMMIT, so ROLLBACK must retract exactly these keys — otherwise the
    /// next INSERT of the same key sees a phantom duplicate until the next
    /// snapshot refresh. COMMIT only drops the record.
    txn_published: TxnPublishedUniqueKeys,
}

#[derive(Default)]
struct UniqueIndexCompactionSchedule {
    pause_count: usize,
    pending: HashSet<(String, String, String)>,
}

/// 读一份可有可无的索引文件。调用方持着发布锁（`IndexManager::index_files`），所以
/// 「不存在」就是真的不存在，不是发布方正要换掉它。
fn read_index_file_if_present(path: &Path) -> Result<Option<Vec<u8>>> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

impl IndexManager {
    pub fn new(segment_mgr: Arc<SegmentManager>) -> Self {
        Self::new_with_data_dir(segment_mgr, PathBuf::from("/tmp/taibai_default"))
    }

    pub fn new_with_data_dir(segment_mgr: Arc<SegmentManager>, data_dir: PathBuf) -> Self {
        Self {
            unique_indexes: Arc::new(RwLock::new(HashMap::new())),
            primary_key_indexes: RwLock::new(HashMap::new()),
            segment_mgr,
            data_dir,
            unique_index_compaction: Mutex::new(UniqueIndexCompactionSchedule::default()),
            index_files: Arc::new(Mutex::new(())),
            txn_published: Mutex::new(HashMap::new()),
        }
    }

    /// Records the unique-index/PK keys a transactional INSERT just published,
    /// so ROLLBACK can retract them (see `discard_txn_published_entries_at_rollback`).
    pub fn record_txn_published_keys(
        &self,
        txn_id: u64,
        db: &str,
        table: &str,
        index_name: &str,
        keys: Vec<Vec<ScalarValue>>,
    ) {
        if txn_id == 0 || keys.is_empty() {
            return;
        }
        let mut guard = self.txn_published.lock().unwrap();
        let per_table = guard.entry(txn_id).or_default();
        let per_index = per_table
            .entry((db.to_string(), table.to_string()))
            .or_default();
        if let Some(existing) = per_index.iter_mut().find(|(name, _)| name == index_name) {
            existing.1.extend(keys);
        } else {
            per_index.push((index_name.to_string(), keys));
        }
    }

    /// COMMIT path: the published entries are now authoritative, drop the
    /// rollback record.
    pub fn forget_txn_published_entries(&self, txn_id: u64) {
        if txn_id == 0 {
            return;
        }
        self.txn_published.lock().unwrap().remove(&txn_id);
    }

    /// Removes keys from the in-memory primary-key existence cache. Returns
    /// false when the cache is absent or a key cannot be encoded, so callers
    /// can fall back to dropping the whole cache.
    pub fn remove_primary_keys(&self, db: &str, table: &str, keys: &[Vec<ScalarValue>]) -> bool {
        let cache_key = format!("{}\0{}", db, table);
        let mut indexes = self.primary_key_indexes.write().unwrap();
        let Some(current) = indexes.get_mut(&cache_key) else {
            return false;
        };
        for key in keys {
            let Ok(encoded) = encode_unique_key(key) else {
                return false;
            };
            current.remove(&encoded);
        }
        true
    }

    /// ROLLBACK path: retract the index entries this transaction published at
    /// statement time. Key removal is precise and persisted (delta removal
    /// records); when a snapshot cannot be maintained it is invalidated so
    /// probes fall back to a full scan until the next rebuild — slow, never
    /// wrong.
    pub fn discard_txn_published_entries_at_rollback(&self, txn_id: u64) {
        if txn_id == 0 {
            return;
        }
        let Some(per_table) = self.txn_published.lock().unwrap().remove(&txn_id) else {
            return;
        };
        for ((db, table), per_index) in per_table {
            for (index_name, keys) in per_index {
                let is_primary = index_name == PRIMARY_LOCATION_INDEX_NAME;
                if is_primary && !self.remove_primary_keys(&db, &table, &keys) {
                    self.invalidate_primary_key_cache(&db, &table);
                }
                match self.remove_unique_index_keys(&db, &table, &index_name, &keys) {
                    Ok(true) => {}
                    _ => {
                        if is_primary {
                            self.invalidate_primary_key_index(&db, &table);
                        } else {
                            self.invalidate_unique_index_snapshot(&db, &table, &index_name);
                        }
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn persist_unique_index_entries(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        columns: &[String],
        entries: Vec<UniqueIndexEntry>,
        flush_epoch: Option<u64>,
        segment_watermarks: Option<HashMap<String, u64>>,
    ) -> Result<()> {
        let segment_watermarks = match segment_watermarks {
            Some(watermarks) => watermarks,
            None => self.current_segment_watermarks(db, table)?,
        };
        let dir = self.unique_index_dir(db, table);
        std::fs::create_dir_all(&dir)?;
        let mut data = UniqueIndexData {
            db: db.to_string(),
            table: table.to_string(),
            index_name: index_name.to_string(),
            columns: columns.to_vec(),
            entries,
            flush_epoch,
            segment_watermarks,
            tombstones: HashSet::new(),
            encoded_keys: Vec::new(),
            blocks: Vec::new(),
        };
        prepare_unique_index_data(&mut data)?;
        self.persist_prepared_unique_index_data(db, table, index_name, data)
    }

    /// Persist an already-prepared snapshot (entries and encoded keys aligned)
    /// by streaming it into the on-demand base format, then install a state
    /// that reads that file lazily. Peak memory stays at the caller's prepared
    /// snapshot; nothing re-encodes the whole index into one buffer.
    fn persist_prepared_unique_index_data(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        data: UniqueIndexData,
    ) -> Result<()> {
        let dir = self.unique_index_dir(db, table);
        std::fs::create_dir_all(&dir)?;
        let base = sanitize_file_component(index_name);
        let data_path = dir.join(format!("{}.keys.tbi", base));
        let data_tmp = data_path.with_extension("keys.tbi.tmp");
        let invalid_path = dir.join(format!("{}.invalid", base));
        let file = std::fs::File::create(&data_tmp)?;
        let mut writer = UniqueIndexBaseWriter::new(
            std::io::BufWriter::new(file),
            db,
            table,
            index_name,
            data.columns.clone(),
            data.entries.len(),
        )?;
        for (encoded, entry) in data.encoded_keys.iter().zip(&data.entries) {
            writer.push_entry(encoded, &entry.location)?;
        }
        let buffered = writer.finish(data.flush_epoch, &data.segment_watermarks)?;
        let file = buffered
            .into_inner()
            .map_err(|error| TaibaiError::Storage(error.to_string()))?;
        file.sync_all()?;
        std::fs::rename(&data_tmp, &data_path)?;
        let delta_path = dir.join(format!("{}.delta.tbi", base));
        let _ = std::fs::remove_file(delta_path);
        let _ = std::fs::remove_file(dir.join(format!("{}.progress.tbi", base)));
        remove_unique_index_run_files(&dir, &base);
        let _ = std::fs::remove_file(invalid_path);
        let base_reader = UniqueIndexBase::open(&data_path)?;
        self.unique_indexes.write().unwrap().insert(
            unique_index_key(db, table, index_name),
            Arc::new(UniqueIndexState::new(
                base_reader,
                UniqueIndexDeltaState::default(),
            )),
        );
        Ok(())
    }

    pub fn load_unique_index_snapshot(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
    ) -> Result<Option<UniqueIndexSnapshot>> {
        let Some(state) = self.load_unique_index_state(db, table, index_name)? else {
            return Ok(None);
        };
        let delta = state.delta.read().unwrap();
        Ok(Some(UniqueIndexSnapshot {
            db: state.base.db.clone(),
            table: state.base.table.clone(),
            index_name: state.base.index_name.clone(),
            columns: state.base.columns.clone(),
            key_count: state.base.entry_count + delta.entry_count as usize,
        }))
    }

    pub(crate) fn preload_unique_index(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
    ) -> Result<bool> {
        Ok(self
            .load_unique_index_state(db, table, index_name)?
            .is_some())
    }

    fn load_unique_index_state(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
    ) -> Result<Option<Arc<UniqueIndexState>>> {
        let cache_key = unique_index_key(db, table, index_name);
        if let Some(state) = self.unique_indexes.read().unwrap().get(&cache_key).cloned() {
            return Ok(Some(state));
        }
        let t_load = std::time::Instant::now();
        log_index_profile("load_state_cache_miss", 0, std::time::Duration::ZERO);
        let base = sanitize_file_component(index_name);
        let dir = self.unique_index_dir(db, table);
        // 和发布互斥（见 `index_files`）：读到的要么都是发布前的文件，要么都是发布后的。
        let (base_reader, runs, delta_bytes, progress_bytes) = {
            let _publishing = self
                .index_files
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if dir.join(format!("{}.invalid", base)).exists() {
                return Ok(None);
            }
            let path = dir.join(format!("{}.keys.tbi", base));
            if !path.exists() {
                return Ok(None);
            }
            let base_reader = self.open_unique_index_base(&path)?;
            let mut runs = Vec::new();
            for (seq, generation, run_path) in unique_index_run_files(&dir, &base)? {
                let run_base = self.open_unique_index_base(&run_path)?;
                runs.push(UniqueIndexRun {
                    seq,
                    generation,
                    base: Arc::new(run_base),
                    path: run_path,
                });
            }
            let delta = read_index_file_if_present(&dir.join(format!("{}.delta.tbi", base)))?;
            let progress = read_index_file_if_present(&dir.join(format!("{}.progress.tbi", base)))?;
            (base_reader, runs, delta, progress)
        };
        let delta = match delta_bytes {
            Some(bytes) => decode_unique_index_delta(&bytes)?.into_state()?,
            None => UniqueIndexDeltaState::default(),
        };
        let state = Arc::new(
            match progress_bytes {
                Some(bytes) => {
                    let progress = decode_unique_index_progress(&bytes);
                    UniqueIndexState::with_progress(base_reader, delta, progress)
                }
                None => UniqueIndexState::new(base_reader, delta),
            }
            .with_runs(runs),
        );
        let current = self
            .unique_indexes
            .write()
            .unwrap()
            .entry(cache_key)
            .or_insert_with(|| Arc::clone(&state))
            .clone();
        log_index_profile("load_state_full_decode", 0, t_load.elapsed());
        Ok(Some(current))
    }

    /// Open a persisted base snapshot. On-demand (V6) files parse their
    /// header and footer only, so a 500 MB index loads in microseconds and
    /// stays resident at one small directory; legacy (V5) files fall back to
    /// a full in-memory decode until the next compaction rewrites them.
    fn open_unique_index_base(&self, path: &Path) -> Result<UniqueIndexBase> {
        use std::io::Read;
        let mut file = std::fs::File::open(path)?;
        let mut magic = [0u8; 8];
        file.read_exact(&mut magic)?;
        drop(file);
        if magic == *UNIQUE_INDEX_MAGIC_V6 {
            return UniqueIndexBase::open(path);
        }
        let bytes = std::fs::read(path)?;
        let Some(mut data) = decode_unique_index_data(&bytes)? else {
            return Err(TaibaiError::Storage(
                "unsupported unique index version".to_string(),
            ));
        };
        if data.encoded_keys.len() != data.entries.len() {
            prepare_unique_index_data(&mut data)?;
        }
        Ok(UniqueIndexBase::from_decoded(data))
    }

    pub fn unique_index_columns(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
    ) -> Result<Option<Vec<String>>> {
        Ok(self
            .load_unique_index_state(db, table, index_name)?
            .map(|state| state.base.columns.clone()))
    }

    pub fn primary_keys_exist(
        &self,
        db: &str,
        table: &str,
        keys: &[Vec<ScalarValue>],
    ) -> Result<Option<bool>> {
        let cache_key = format!("{}\0{}", db, table);
        let indexes = self.primary_key_indexes.read().unwrap();
        let Some(index) = indexes.get(&cache_key) else {
            return Ok(None);
        };
        for key in keys {
            if index.contains(&encode_unique_key(key)?) {
                return Ok(Some(true));
            }
        }
        Ok(Some(false))
    }

    pub fn install_primary_key_index(
        &self,
        db: &str,
        table: &str,
        keys: impl IntoIterator<Item = Vec<ScalarValue>>,
    ) -> Result<()> {
        let encoded = keys
            .into_iter()
            .map(|key| encode_unique_key(&key))
            .collect::<Result<HashSet<_>>>()?;
        self.primary_key_indexes
            .write()
            .unwrap()
            .insert(format!("{}\0{}", db, table), encoded);
        Ok(())
    }

    pub fn append_primary_keys(
        &self,
        db: &str,
        table: &str,
        keys: &[Vec<ScalarValue>],
    ) -> Result<bool> {
        let t0 = std::time::Instant::now();
        let cache_key = format!("{}\0{}", db, table);
        let mut indexes = self.primary_key_indexes.write().unwrap();
        let Some(current) = indexes.get_mut(&cache_key) else {
            return Ok(false);
        };
        for key in keys {
            current.insert(encode_unique_key(key)?);
        }
        log_index_profile("append_pk_insert", keys.len(), t0.elapsed());
        Ok(true)
    }

    pub fn invalidate_primary_key_cache(&self, db: &str, table: &str) {
        self.primary_key_indexes
            .write()
            .unwrap()
            .remove(&format!("{}\0{}", db, table));
    }

    pub fn invalidate_primary_key_index(&self, db: &str, table: &str) {
        self.invalidate_primary_key_cache(db, table);
        self.invalidate_unique_index_snapshot_if_present(db, table, PRIMARY_LOCATION_INDEX_NAME);
    }

    /// Load the index state for a probe, incrementally refreshing it first
    /// when it went stale against the table's memtable-flush epoch (a flush
    /// after the snapshot was built may have moved rows into segments
    /// without index entries). `Ok(None)` — no state, or the incremental
    /// refresh could not run — makes the caller fall back to its
    /// no-snapshot behavior. See `unique_keys_exist_if_current` for the
    /// deliberately refresh-free variant used by the bulk write path.
    fn fresh_unique_index_state(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
    ) -> Result<Option<Arc<UniqueIndexState>>> {
        let Some(mut state) = self.load_unique_index_state(db, table, index_name)? else {
            return Ok(None);
        };
        if state.progress_epoch() != Some(self.segment_mgr.memtable_flush_epoch(db, table)) {
            let Some(refreshed) =
                self.refresh_stale_unique_index_state(db, table, index_name, &state)?
            else {
                return Ok(None);
            };
            state = refreshed;
        }
        Ok(Some(state))
    }

    pub fn unique_key_exists(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        key: &[ScalarValue],
    ) -> Result<Option<bool>> {
        let Some(state) = self.fresh_unique_index_state(db, table, index_name)? else {
            return Ok(None);
        };
        let encoded = encode_unique_key(key)?;
        Ok(Some(unique_index_state_contains_key(
            &self.segment_mgr,
            &state,
            &encoded,
        )?))
    }

    fn current_segment_watermarks(&self, db: &str, table: &str) -> Result<HashMap<String, u64>> {
        let table_dir = self.data_dir.join(db).join(table);
        let mut watermarks = HashMap::new();
        if table_dir.exists() {
            for seg_path in SegmentManager::discover_segments(&table_dir)? {
                let reader = self.segment_mgr.open_reader_cached(&seg_path)?;
                watermarks.insert(seg_path.to_string_lossy().to_string(), reader.row_count());
            }
        }
        Ok(watermarks)
    }

    /// Incrementally catch a stale unique-index snapshot up to the current
    /// memtable-flush epoch: only rows appended to segments beyond the
    /// snapshot's per-segment watermarks are scanned, instead of rebuilding
    /// the whole snapshot from every segment. Returns the refreshed state, or
    /// `None` when a safe incremental refresh is not possible and callers
    /// should fall back to a full rebuild.
    fn refresh_stale_unique_index_state(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        state: &Arc<UniqueIndexState>,
    ) -> Result<Option<Arc<UniqueIndexState>>> {
        if state.base.columns.is_empty() {
            return Ok(None);
        }
        let epoch_before = self.segment_mgr.memtable_flush_epoch(db, table);
        let _mutation_guard = state.mutation_lock.lock().unwrap();
        let cache_key = unique_index_key(db, table, index_name);
        let is_current = self
            .unique_indexes
            .read()
            .unwrap()
            .get(&cache_key)
            .is_some_and(|current| Arc::ptr_eq(current, state));
        if !is_current {
            // Another thread refreshed, compacted, or replaced the state
            // concurrently. Retry against the newly installed state instead
            // of returning `None` (which would make the caller fall back to
            // a full-table validation scan).
            let current = self.unique_indexes.read().unwrap().get(&cache_key).cloned();
            drop(_mutation_guard);
            let Some(current) = current else {
                return Ok(None);
            };
            if current.progress_epoch() == Some(self.segment_mgr.memtable_flush_epoch(db, table)) {
                return Ok(Some(current));
            }
            return self.refresh_stale_unique_index_state(db, table, index_name, &current);
        }
        let prof_start = std::time::Instant::now();
        let progress_watermarks = state.progress_watermarks();
        let mut additions = Vec::new();
        let mut watermarks = HashMap::new();
        let mut prof_scanned_rows: u64 = 0;
        let table_dir = self.data_dir.join(db).join(table);
        if table_dir.exists() {
            for seg_path in SegmentManager::discover_segments(&table_dir)? {
                let segment_path = seg_path.to_string_lossy().to_string();
                let known_watermark = progress_watermarks.get(&segment_path).copied();
                let reader_t = std::time::Instant::now();
                let reader = self
                    .segment_mgr
                    .open_reader_for_incremental_scan(&seg_path)?;
                let current_rows = reader.row_count();
                let reader_open_us = reader_t.elapsed().as_micros() as u64;
                if reader_open_us > 1000 {
                    log_index_profile(
                        "stale_reader_open",
                        current_rows as usize,
                        std::time::Duration::from_micros(reader_open_us),
                    );
                }
                let watermark = known_watermark.unwrap_or(0);
                watermarks.insert(segment_path, current_rows);
                if current_rows <= watermark {
                    continue;
                }
                let schema = reader.schema();
                let indices = state
                    .base
                    .columns
                    .iter()
                    .map(|column| {
                        schema.index_of(column).ok_or_else(|| {
                            TaibaiError::Storage(format!(
                                "unique index column '{}' missing from segment {}",
                                column,
                                seg_path.display()
                            ))
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                for rg_idx in 0..reader.num_row_groups() {
                    let rg_start = reader.row_group_start_row(rg_idx);
                    let rg_rows = reader.row_group_rows(rg_idx);
                    if rg_start + rg_rows <= watermark {
                        continue;
                    }
                    let rg_t = std::time::Instant::now();
                    let batch = reader.read_row_group_with_projection(rg_idx, &indices)?;
                    prof_scanned_rows += batch.num_rows() as u64;
                    let rg_us = rg_t.elapsed().as_micros() as u64;
                    if rg_us > 5000 {
                        log_index_profile(
                            "stale_rg_read",
                            batch.num_rows(),
                            std::time::Duration::from_micros(rg_us),
                        );
                    }
                    let delete_bitmap = reader.delete_bitmap();
                    for row_idx in 0..batch.num_rows() {
                        let row_id = rg_start + row_idx as u64;
                        if crate::storage::segment::delete_bitmap::is_deleted(delete_bitmap, row_id)
                        {
                            continue;
                        }
                        let key = projected_unique_key_for_row(&batch, row_idx);
                        let Some(key) = key else { continue };
                        additions.push(UniqueIndexEntry {
                            key,
                            location: UniqueRowLocation {
                                segment_path: seg_path.to_string_lossy().to_string(),
                                row_id,
                            },
                        });
                    }
                }
            }
        }
        log_index_profile(
            "stale_scan_total",
            prof_scanned_rows as usize,
            prof_start.elapsed(),
        );
        let prep_t = std::time::Instant::now();
        let prepared_additions = self.prepare_unique_index_entries(additions)?;
        log_index_profile("stale_prepare", prepared_additions.len(), prep_t.elapsed());
        let delta_path = self
            .unique_index_dir(db, table)
            .join(format!("{}.delta.tbi", sanitize_file_component(index_name)));
        // A placeholder still sitting in the delta is removed in place; only a
        // placeholder that already spilled into an immutable base/run layer
        // needs a persistent cross-layer retirement mark. Marking every
        // refreshed key would make `placeholder_retired` grow with the whole
        // table and get re-sorted on every delta run rewrite.
        let retire_placeholder = if state.compaction_snapshot_active.load(Ordering::Acquire) {
            // A placeholder present in the snapshot delta will be merged
            // into the compacted base; a PlaceholderDrop only clears the
            // suffix delta and would let the base placeholder resurface.
            vec![true; prepared_additions.len()]
        } else {
            let delta = state.delta.read().unwrap();
            prepared_additions
                .iter()
                .map(|addition| {
                    !delta
                        .key_locations
                        .get(&addition.encoded_key)
                        .is_some_and(|locations| {
                            locations
                                .iter()
                                .any(|location| location.segment_path.is_empty())
                        })
                })
                .collect::<Vec<_>>()
        };
        let delta_t = std::time::Instant::now();
        append_unique_index_replacement_delta_with_retire(
            &delta_path,
            &prepared_additions,
            &retire_placeholder,
        )?;
        log_index_profile(
            "stale_delta_append",
            prepared_additions.len(),
            delta_t.elapsed(),
        );
        let delta_count = {
            let mut delta = state.delta.write().unwrap();
            for (addition, retire) in prepared_additions.into_iter().zip(retire_placeholder) {
                let PreparedUniqueIndexEntry { encoded_key, entry } = addition;
                // The flushed row's real location supersedes the key's
                // empty-path placeholder (recorded at INSERT time); real
                // locations of the same key stay untouched, matching the
                // PlaceholderRetire/PlaceholderDrop+Entry pair written above.
                let (removed, became_empty) = match delta.key_locations.get_mut(&encoded_key) {
                    Some(locations) => {
                        let before = locations.len();
                        locations.retain(|location| !location.segment_path.is_empty());
                        (before - locations.len(), locations.is_empty())
                    }
                    None => (0, false),
                };
                delta.entry_count = delta.entry_count.saturating_sub(removed as u64);
                delta.placeholder_count = delta.placeholder_count.saturating_sub(removed as u64);
                if became_empty {
                    delta.key_locations.remove(&encoded_key);
                }
                if retire {
                    delta.placeholder_retired.insert(encoded_key.clone());
                }
                delta.insert_location(encoded_key, entry.location);
            }
            delta
                .entry_count
                .saturating_add(delta.tombstones.len() as u64)
                .saturating_add(delta.retired_paths.len() as u64)
        };
        let delta_needs_compaction =
            unique_index_delta_needs_compaction(delta_count, state.base.entry_count);
        let should_flush_run =
            !delta_needs_compaction || state.compaction_in_flight.load(Ordering::Acquire);
        if should_flush_run {
            self.flush_unique_index_delta_run_locked(db, table, index_name, state)?;
        }
        let needs_compaction =
            delta_needs_compaction || unique_index_runs_need_merge(&state.runs.read().unwrap());
        state.set_progress(Some(epoch_before), watermarks);
        let prog_t = std::time::Instant::now();
        self.persist_unique_index_progress(db, table, index_name)?;
        log_index_profile(
            "stale_progress_persist",
            delta_count as usize,
            prog_t.elapsed(),
        );
        log_index_profile(
            "stale_needs_compaction",
            if needs_compaction { 1 } else { 0 },
            std::time::Duration::ZERO,
        );
        drop(_mutation_guard);
        if needs_compaction {
            self.try_dispatch_unique_index_compaction(db, table, index_name, state);
        }
        Ok(Some(Arc::clone(state)))
    }

    /// Persist the in-memory refresh progress (epoch plus per-segment
    /// watermarks) as a small sidecar file so restarts resume from it
    /// instead of rescanning already-indexed segment tails.
    fn persist_unique_index_progress(&self, db: &str, table: &str, index_name: &str) -> Result<()> {
        let cache_key = unique_index_key(db, table, index_name);
        let Some(state) = self.unique_indexes.read().unwrap().get(&cache_key).cloned() else {
            return Ok(());
        };
        let progress = state.progress.read().unwrap().clone();
        let dir = self.unique_index_dir(db, table);
        std::fs::create_dir_all(&dir)?;
        let base = sanitize_file_component(index_name);
        let path = dir.join(format!("{}.progress.tbi", base));
        let tmp = dir.join(format!("{}.progress.tbi.tmp", base));
        std::fs::write(&tmp, encode_unique_index_progress(&progress))?;
        std::fs::rename(tmp, path)?;
        Ok(())
    }

    /// Bring a persisted unique-index snapshot up to the current
    /// segment-content epoch without probing keys: the incremental refresh
    /// appends only the newly written segment tail to the delta. Bulk write
    /// paths call this after a successful write so the next batch starts
    /// against an up-to-date index instead of paying a full snapshot rewrite.
    pub fn refresh_unique_index_state(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
    ) -> Result<()> {
        let t0 = std::time::Instant::now();
        let Some(state) = self.load_unique_index_state(db, table, index_name)? else {
            log_index_profile("refresh_no_state", 0, t0.elapsed());
            return Ok(());
        };
        if state.progress_epoch() == Some(self.segment_mgr.memtable_flush_epoch(db, table)) {
            log_index_profile("refresh_current", 0, t0.elapsed());
            return Ok(());
        }
        let t1 = std::time::Instant::now();
        self.refresh_stale_unique_index_state(db, table, index_name, &state)?;
        log_index_profile("refresh_stale", 0, t1.elapsed());
        Ok(())
    }

    /// `keys` is generic so callers can pass a slice, a `HashSet` of keys, or
    /// an empty iterator without cloning the key set into a `Vec` first.
    pub fn unique_key_locations<I>(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        keys: I,
    ) -> Result<Option<Vec<UniqueRowLocation>>>
    where
        I: IntoIterator,
        I::Item: std::borrow::Borrow<Vec<ScalarValue>>,
    {
        let Some(state) = self.fresh_unique_index_state(db, table, index_name)? else {
            return Ok(None);
        };
        let encoded_keys = keys
            .into_iter()
            .map(|key| encode_unique_key(key.borrow()))
            .collect::<Result<Vec<_>>>()?;
        let runs = state.runs_snapshot();
        let mut locations = {
            let delta = state.delta.read().unwrap();
            // Build the tombstone probe index once for the whole key loop:
            // per-location linear scans made many-key probes quadratic in the
            // tombstone count.
            let tombstone_index = UniqueTombstoneIndex::build(&delta.tombstones);
            let mut locations = Vec::new();
            for encoded in &encoded_keys {
                if let Some(matches) = delta.key_locations.get(encoded) {
                    locations.extend(
                        matches
                            .iter()
                            .filter(|location| {
                                !location.segment_path.is_empty()
                                    && !tombstone_index.contains(location)
                                    && !is_retired_path(
                                        &delta.retired_paths,
                                        &location.segment_path,
                                    )
                            })
                            .cloned(),
                    );
                }
                if !unique_index_layer_hidden(&delta, encoded, 0) {
                    for location in state.base.find_locations(encoded)? {
                        if !location.segment_path.is_empty()
                            && !tombstone_index.contains(&location)
                            && !is_retired_path(&delta.retired_paths, &location.segment_path)
                        {
                            locations.push(location);
                        }
                    }
                }
                for run in &runs {
                    if unique_index_layer_hidden(&delta, encoded, run.seq) {
                        continue;
                    }
                    for location in run.base.find_locations(encoded)? {
                        if !location.segment_path.is_empty()
                            && !tombstone_index.contains(&location)
                            && !is_retired_path(&delta.retired_paths, &location.segment_path)
                        {
                            locations.push(location);
                        }
                    }
                }
            }
            locations
        };
        locations.sort_by(|left, right| {
            left.segment_path
                .cmp(&right.segment_path)
                .then(left.row_id.cmp(&right.row_id))
        });
        locations.dedup();
        // Retired segments (compaction inputs) may still be named by base
        // entries; their rows are dead, not a reason to fall back to a
        // full-table rebuild. Segment paths are never reused (sequence
        // high-water mark), so a missing file is unambiguously a dead entry.
        let mut live = Vec::with_capacity(locations.len());
        let mut start = 0;
        while start < locations.len() {
            let group_path = locations[start].segment_path.clone();
            let mut end = start + 1;
            while end < locations.len() && locations[end].segment_path == group_path {
                end += 1;
            }
            let path = Path::new(&group_path);
            if path.exists() {
                let reader = self.segment_mgr.open_reader_cached(path)?;
                if locations[start..end]
                    .iter()
                    .any(|location| location.row_id >= reader.row_count())
                {
                    return Ok(None);
                }
                live.extend_from_slice(&locations[start..end]);
            }
            start = end;
        }
        Ok(Some(live))
    }

    /// Generic for the same reason as `unique_key_locations`.
    pub fn unique_keys_exist<I>(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        keys: I,
    ) -> Result<Option<bool>>
    where
        I: IntoIterator,
        I::Item: std::borrow::Borrow<Vec<ScalarValue>>,
    {
        let Some(state) = self.fresh_unique_index_state(db, table, index_name)? else {
            return Ok(None);
        };
        Self::state_contains_any_encoded_key(&self.segment_mgr, state, keys)
    }

    pub fn unique_keys_exist_if_current<I>(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        keys: I,
    ) -> Result<Option<bool>>
    where
        I: IntoIterator,
        I::Item: std::borrow::Borrow<Vec<ScalarValue>>,
    {
        let Some(state) = self.load_unique_index_state(db, table, index_name)? else {
            return Ok(None);
        };
        if state.progress_epoch() != Some(self.segment_mgr.memtable_flush_epoch(db, table)) {
            // Stale state: a synchronous refresh can cost a full-table
            // scan, which a bulk import must not pay on its write path.
            // Post-write index refresh keeps uniqueness tracked either way.
            return Ok(None);
        }
        Self::state_contains_any_encoded_key(&self.segment_mgr, state, keys)
    }

    fn state_contains_any_encoded_key<I>(
        segment_mgr: &SegmentManager,
        state: Arc<UniqueIndexState>,
        keys: I,
    ) -> Result<Option<bool>>
    where
        I: IntoIterator,
        I::Item: std::borrow::Borrow<Vec<ScalarValue>>,
    {
        let mut encoded_keys = keys
            .into_iter()
            .map(|key| encode_unique_key(key.borrow()))
            .collect::<Result<Vec<_>>>()?;
        encoded_keys.sort();
        encoded_keys.dedup();
        Ok(Some(unique_index_state_contains_any_key(
            segment_mgr,
            &state,
            &encoded_keys,
        )?))
    }

    pub fn prepare_unique_index_entries(
        &self,
        entries: Vec<UniqueIndexEntry>,
    ) -> Result<Vec<PreparedUniqueIndexEntry>> {
        entries
            .into_iter()
            .map(|entry| {
                Ok(PreparedUniqueIndexEntry {
                    encoded_key: encode_unique_key(&entry.key)?,
                    entry,
                })
            })
            .collect()
    }

    pub fn append_prepared_unique_index_entries(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        entries: Vec<PreparedUniqueIndexEntry>,
    ) -> Result<bool> {
        if entries.is_empty() {
            return Ok(true);
        }
        let Some(state) = self.load_unique_index_state(db, table, index_name)? else {
            return Ok(false);
        };
        let needs_compaction = {
            let _mutation_guard = state.mutation_lock.lock().unwrap();
            let cache_key = unique_index_key(db, table, index_name);
            let is_current = self
                .unique_indexes
                .read()
                .unwrap()
                .get(&cache_key)
                .is_some_and(|current| Arc::ptr_eq(current, &state));
            if !is_current {
                drop(_mutation_guard);
                return self.append_prepared_unique_index_entries(db, table, index_name, entries);
            }
            let dir = self.unique_index_dir(db, table);
            std::fs::create_dir_all(&dir)?;
            let base = sanitize_file_component(index_name);
            let delta_path = dir.join(format!("{}.delta.tbi", base));
            append_prepared_unique_index_delta(&delta_path, &entries)?;
            {
                let mut delta = state.delta.write().unwrap();
                for addition in entries {
                    let PreparedUniqueIndexEntry { encoded_key, entry } = addition;
                    // A placeholder resurrects the key's existence marker
                    // after a DELETE, matching the replay semantics.
                    if entry.location.segment_path.is_empty() {
                        delta.placeholder_retired.remove(&encoded_key);
                    }
                    delta.insert_location(encoded_key, entry.location);
                }
            }
            let delta_count = {
                let delta = state.delta.read().unwrap();
                delta
                    .entry_count
                    .saturating_add(delta.tombstones.len() as u64)
                    .saturating_add(delta.retired_paths.len() as u64)
            };
            let delta_needs_compaction =
                unique_index_delta_needs_compaction(delta_count, state.base.entry_count);
            let should_flush_run =
                !delta_needs_compaction || state.compaction_in_flight.load(Ordering::Acquire);
            if should_flush_run {
                crate::storage::statement_commit::flush_active()?;
                self.flush_unique_index_delta_run_locked(db, table, index_name, &state)?;
            }
            delta_needs_compaction || unique_index_runs_need_merge(&state.runs.read().unwrap())
        };
        if needs_compaction
            && !crate::storage::statement_commit::scope_active_for_path(
                &self.unique_index_dir(db, table),
            )
        {
            self.try_dispatch_unique_index_compaction(db, table, index_name, &state);
        }
        Ok(true)
    }

    pub fn append_unique_index_entries(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        entries: Vec<UniqueIndexEntry>,
    ) -> Result<bool> {
        let prepared = self.prepare_unique_index_entries(entries)?;
        self.append_prepared_unique_index_entries(db, table, index_name, prepared)
    }

    /// Batched variant of `append_prepared_unique_index_entries` for one
    /// statement's entries across all of a table's location indexes (named
    /// unique indexes plus the primary-key location index). Instead of a full
    /// load-state / lock / write / fsync cycle per index, every state is
    /// loaded once up front, every index's mutation lock is held across the
    /// whole batch, the delta files are appended without per-append fsyncs,
    /// and each written file is then fsynced exactly once before the locks
    /// are released — one shared lock pass and one fsync per delta file per
    /// statement. Per-index lock semantics and the on-disk delta format are
    /// unchanged; an index whose entries are empty or whose snapshot is
    /// absent is skipped exactly as the per-index path's early returns did,
    /// and an index whose state was concurrently replaced falls back to the
    /// single-index append (which reloads and rechecks). `Err` carries the
    /// index name whose append failed so the caller can invalidate exactly
    /// that one snapshot, as the previous per-index loop did.
    pub fn append_prepared_unique_index_entries_batch(
        &self,
        db: &str,
        table: &str,
        batches: Vec<(String, Vec<PreparedUniqueIndexEntry>)>,
    ) -> std::result::Result<(), (String, TaibaiError)> {
        // Phase 1 (no locks): resolve every state up front so cache-miss
        // loads and their full-file decodes never run inside a mutation
        // lock. Empty entry lists and absent snapshots are no-ops, matching
        // the per-index early `Ok(true)`/`Ok(false)` returns.
        let mut pending: Vec<(String, Vec<PreparedUniqueIndexEntry>, Arc<UniqueIndexState>)> =
            Vec::new();
        for (index_name, entries) in batches {
            if entries.is_empty() {
                continue;
            }
            match self.load_unique_index_state(db, table, &index_name) {
                Ok(Some(state)) => pending.push((index_name, entries, state)),
                Ok(None) => {}
                Err(error) => return Err((index_name, error)),
            }
        }
        if pending.is_empty() {
            return Ok(());
        }

        // Phase 2: take every index's mutation lock in list order and hold
        // all of them for the whole statement. No other code path acquires
        // two of these per-index locks, so the ordering cannot deadlock.
        let guards: Vec<_> = pending
            .iter()
            .map(|(_, _, state)| state.mutation_lock.lock().unwrap())
            .collect();
        let mut failure: Option<(String, TaibaiError)> = None;
        let mut deferred: Vec<usize> = Vec::new();
        let mut to_sync: Vec<(String, Option<std::fs::File>)> = Vec::new();
        let mut to_maintain: Vec<(String, Arc<UniqueIndexState>)> = Vec::new();
        for (pos, (index_name, entries, state)) in pending.iter().enumerate() {
            let _guard = &guards[pos];
            let cache_key = unique_index_key(db, table, index_name);
            let is_current = self
                .unique_indexes
                .read()
                .unwrap()
                .get(&cache_key)
                .is_some_and(|current| Arc::ptr_eq(current, state));
            if !is_current {
                // The loaded state was replaced (refresh/rebuild) after the
                // phase-1 load; retry through the single-index path once the
                // locks are released, exactly as its self-retry did.
                deferred.push(pos);
                continue;
            }
            let append_result = (|| -> Result<Option<std::fs::File>> {
                let dir = self.unique_index_dir(db, table);
                std::fs::create_dir_all(&dir)?;
                let base = sanitize_file_component(index_name);
                let delta_path = dir.join(format!("{}.delta.tbi", base));
                append_prepared_unique_index_delta_deferred_sync(&delta_path, entries)
            })();
            let file = match append_result {
                Ok(file) => file,
                Err(error) => {
                    failure = Some((index_name.clone(), error));
                    break;
                }
            };
            to_sync.push((index_name.clone(), file));
            let needs_compaction = {
                let mut delta = state.delta.write().unwrap();
                for addition in entries {
                    if addition.entry.location.segment_path.is_empty() {
                        delta.placeholder_retired.remove(&addition.encoded_key);
                    }
                    delta.insert_location(
                        addition.encoded_key.clone(),
                        addition.entry.location.clone(),
                    );
                }
                let delta_count = delta
                    .entry_count
                    .saturating_add(delta.tombstones.len() as u64)
                    .saturating_add(delta.retired_paths.len() as u64);
                unique_index_state_needs_compaction(state, delta_count)
            };
            let current_delta_count = {
                let delta = state.delta.read().unwrap();
                delta
                    .entry_count
                    .saturating_add(delta.tombstones.len() as u64)
                    .saturating_add(delta.retired_paths.len() as u64)
            };
            let should_maintain =
                needs_compaction || current_delta_count >= UNIQUE_INDEX_RUN_FLUSH_MIN_ENTRIES;
            if should_maintain {
                to_maintain.push((index_name.clone(), Arc::clone(state)));
            }
        }
        // Phase 3: one fsync per written file, still under the shared lock
        // pass — the delta bytes must be durable before a concurrent
        // compaction could rename the file out from under this append.
        if failure.is_none() {
            for (index_name, file) in &mut to_sync {
                let Some(file) = file.as_mut() else {
                    continue;
                };
                if let Err(error) = file.sync_all() {
                    failure = Some((index_name.clone(), error.into()));
                    break;
                }
            }
        }
        drop(guards);

        if let Some((index_name, error)) = failure {
            return Err((index_name, error));
        }
        for (index_name, state) in &to_maintain {
            if let Err(error) = crate::storage::statement_commit::flush_active() {
                return Err((index_name.clone(), error));
            }
            if let Err(error) = self.maintain_unique_index_delta(db, table, index_name, state) {
                return Err((index_name.clone(), error));
            }
        }
        for pos in deferred {
            let (index_name, entries, _) = &mut pending[pos];
            let index_name = index_name.clone();
            let entries = std::mem::take(entries);
            if let Err(error) =
                self.append_prepared_unique_index_entries(db, table, &index_name, entries)
            {
                return Err((index_name, error));
            }
        }
        Ok(())
    }

    pub fn append_unique_index_tombstones(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        tombstones: Vec<UniqueRowLocation>,
    ) -> Result<bool> {
        if tombstones.is_empty() {
            return Ok(true);
        }
        let Some(state) = self.load_unique_index_state(db, table, index_name)? else {
            return Ok(false);
        };
        let needs_compaction = {
            let _mutation_guard = state.mutation_lock.lock().unwrap();
            let cache_key = unique_index_key(db, table, index_name);
            let is_current = self
                .unique_indexes
                .read()
                .unwrap()
                .get(&cache_key)
                .is_some_and(|current| Arc::ptr_eq(current, &state));
            if !is_current {
                drop(_mutation_guard);
                return self.append_unique_index_tombstones(db, table, index_name, tombstones);
            }
            let dir = self.unique_index_dir(db, table);
            let base = sanitize_file_component(index_name);
            let data_path = dir.join(format!("{}.keys.tbi", base));
            if !data_path.exists() {
                return Ok(false);
            }
            std::fs::create_dir_all(&dir)?;
            let delta_path = dir.join(format!("{}.delta.tbi", base));
            append_unique_index_tombstone_delta(&delta_path, &tombstones)?;
            let delta_count = {
                let mut delta = state.delta.write().unwrap();
                delta.tombstones.extend(tombstones);
                (
                    delta.entry_count,
                    (delta.tombstones.len() as u64)
                        .saturating_add(delta.retired_paths.len() as u64),
                )
            };
            unique_index_delta_needs_compaction(
                delta_count.0.saturating_add(delta_count.1),
                state.base.entry_count,
            )
        };
        if needs_compaction
            && !crate::storage::statement_commit::scope_active_for_path(
                &self.unique_index_dir(db, table),
            )
        {
            self.try_dispatch_unique_index_compaction(db, table, index_name, &state);
        }
        Ok(true)
    }

    /// Removes every delta entry for the given keys (memtable placeholders
    /// and segment-backed locations recorded after a flush) and persists the
    /// removal as an ordered delta record, so reloads and compaction replay
    /// it before any later re-insert of the same key. Base entries for these
    /// keys are expected to be handled by location tombstones. Returns
    /// Ok(false) when the snapshot cannot be maintained (base file missing
    /// under a live state); callers fall back to snapshot invalidation.
    pub fn remove_unique_index_keys(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        keys: &[Vec<ScalarValue>],
    ) -> Result<bool> {
        let mut encoded_keys = keys
            .iter()
            .map(|key| encode_unique_key(key))
            .collect::<Result<Vec<_>>>()?;
        encoded_keys.sort();
        encoded_keys.dedup();
        if encoded_keys.is_empty() {
            return Ok(true);
        }
        let Some(state) = self.load_unique_index_state(db, table, index_name)? else {
            return Ok(true);
        };
        let needs_compaction = {
            let _mutation_guard = state.mutation_lock.lock().unwrap();
            let cache_key = unique_index_key(db, table, index_name);
            let is_current = self
                .unique_indexes
                .read()
                .unwrap()
                .get(&cache_key)
                .is_some_and(|current| Arc::ptr_eq(current, &state));
            if !is_current {
                drop(_mutation_guard);
                return self.remove_unique_index_keys(db, table, index_name, keys);
            }
            let dir = self.unique_index_dir(db, table);
            let base = sanitize_file_component(index_name);
            if !dir.join(format!("{}.keys.tbi", base)).exists() {
                return Ok(false);
            }
            std::fs::create_dir_all(&dir)?;
            let delta_path = dir.join(format!("{}.delta.tbi", base));
            let generation = state.max_generation();
            append_unique_index_removed_key_delta_at(&delta_path, &encoded_keys, generation)?;
            let delta_count = {
                let mut delta = state.delta.write().unwrap();
                for encoded in &encoded_keys {
                    let _ = delta.remove_key_locations(encoded);
                    delta.removed_keys.insert(encoded.clone());
                    delta
                        .removed_generations
                        .entry(encoded.clone())
                        .and_modify(|current| *current = (*current).max(generation))
                        .or_insert(generation);
                }
                delta
                    .entry_count
                    .saturating_add(delta.tombstones.len() as u64)
                    .saturating_add(delta.retired_paths.len() as u64)
            };
            unique_index_delta_needs_compaction(delta_count, state.base.entry_count)
        };
        if needs_compaction
            && !crate::storage::statement_commit::scope_active_for_path(
                &self.unique_index_dir(db, table),
            )
        {
            self.try_dispatch_unique_index_compaction(db, table, index_name, &state);
        }
        Ok(true)
    }

    /// Marks compaction inputs as dead in every location index of the table
    /// (the primary-key location index plus each unique index). Persisted as
    /// ordered delta records so restarts filter them before any physical
    /// removal, and the next base rewrite drops their entries entirely.
    /// Segment paths are never reused (sequence high-water mark), so retiring
    /// one is permanent and idempotent.
    pub fn retire_segment_paths(
        &self,
        db: &str,
        table: &str,
        index_names: &[String],
        retired_paths: &[String],
    ) -> Result<()> {
        if retired_paths.is_empty() {
            return Ok(());
        }
        for index_name in index_names {
            self.retire_single_index_paths(db, table, index_name, retired_paths)?;
        }
        Ok(())
    }

    fn retire_single_index_paths(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        retired_paths: &[String],
    ) -> Result<()> {
        let Some(state) = self.load_unique_index_state(db, table, index_name)? else {
            return Ok(());
        };
        let needs_compaction = {
            let _mutation_guard = state.mutation_lock.lock().unwrap();
            let cache_key = unique_index_key(db, table, index_name);
            let is_current = self
                .unique_indexes
                .read()
                .unwrap()
                .get(&cache_key)
                .is_some_and(|current| Arc::ptr_eq(current, &state));
            if !is_current {
                drop(_mutation_guard);
                return self.retire_single_index_paths(db, table, index_name, retired_paths);
            }
            let dir = self.unique_index_dir(db, table);
            let base = sanitize_file_component(index_name);
            if !dir.join(format!("{}.keys.tbi", base)).exists() {
                return Ok(());
            }
            std::fs::create_dir_all(&dir)?;
            let delta_path = dir.join(format!("{}.delta.tbi", base));
            append_unique_index_retired_path_delta(&delta_path, retired_paths)?;
            let delta_count = {
                let mut delta = state.delta.write().unwrap();
                for path in retired_paths {
                    delta
                        .retired_paths
                        .insert(normalize_unique_segment_path(path));
                }
                delta
                    .entry_count
                    .saturating_add(delta.tombstones.len() as u64)
                    .saturating_add(delta.retired_paths.len() as u64)
            };
            unique_index_delta_needs_compaction(delta_count, state.base.entry_count)
        };
        if needs_compaction
            && !crate::storage::statement_commit::scope_active_for_path(
                &self.unique_index_dir(db, table),
            )
        {
            self.try_dispatch_unique_index_compaction(db, table, index_name, &state);
        }
        Ok(())
    }

    pub fn invalidate_unique_index_snapshot_if_present(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
    ) {
        let base = sanitize_file_component(index_name);
        let dir = self.unique_index_dir(db, table);
        if dir.join(format!("{}.keys.tbi", base)).exists()
            || self
                .unique_indexes
                .read()
                .unwrap()
                .contains_key(&unique_index_key(db, table, index_name))
        {
            self.invalidate_unique_index_snapshot(db, table, index_name);
        }
    }

    pub fn invalidate_unique_index_snapshot(&self, db: &str, table: &str, index_name: &str) {
        let dir = self.unique_index_dir(db, table);
        let base = sanitize_file_component(index_name);
        let _ = std::fs::create_dir_all(&dir);
        let _ = std::fs::write(dir.join(format!("{}.invalid", base)), []);
        self.unique_indexes
            .write()
            .unwrap()
            .remove(&unique_index_key(db, table, index_name));
    }

    /// Evict every cached index state of the table WITHOUT touching the
    /// on-disk files. Base states pin open file handles (the rename-race
    /// fix in `UniqueIndexBase`), so directory-level operations — RENAME
    /// TABLE, TRUNCATE's staged move, DROP TABLE — must call this first:
    /// on Windows, renaming or removing a directory that still has an open
    /// handle inside fails with PermissionDenied.
    pub fn drop_table_index_states(&self, db: &str, table: &str) {
        self.primary_key_indexes
            .write()
            .unwrap()
            .remove(&format!("{}\0{}", db, table));
        self.unique_indexes
            .write()
            .unwrap()
            .retain(|key, _| !key.starts_with(&format!("{}\0{}\0", db, table)));
    }

    pub fn invalidate_table_unique_index_snapshots(
        &self,
        db: &str,
        table: &str,
        index_names: &[String],
    ) {
        self.invalidate_primary_key_index(db, table);
        for index_name in index_names {
            self.invalidate_unique_index_snapshot(db, table, index_name);
        }
    }

    pub fn remove_unique_index_snapshot(&self, db: &str, table: &str, index_name: &str) {
        let dir = self.unique_index_dir(db, table);
        let base = sanitize_file_component(index_name);
        let _ = crate::storage::statement_commit::barrier_for_component_path(
            &dir.join(format!("{}.keys.tbi", base)),
        );
        let _ = std::fs::remove_file(dir.join(format!("{}.keys.tbi", base)));
        let _ = std::fs::remove_file(dir.join(format!("{}.delta.tbi", base)));
        remove_unique_index_run_files(&dir, &base);
        let _ = std::fs::remove_file(dir.join(format!("{}.invalid", base)));
        self.unique_indexes
            .write()
            .unwrap()
            .remove(&unique_index_key(db, table, index_name));
    }

    pub fn remove_table_unique_index_snapshots(
        &self,
        db: &str,
        table: &str,
        index_names: &[String],
    ) {
        self.invalidate_primary_key_cache(db, table);
        self.remove_unique_index_snapshot(db, table, PRIMARY_LOCATION_INDEX_NAME);
        for index_name in index_names {
            self.remove_unique_index_snapshot(db, table, index_name);
        }
    }

    fn maintain_unique_index_delta(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        state: &Arc<UniqueIndexState>,
    ) -> Result<()> {
        crate::storage::statement_commit::flush_active()?;
        let needs_compaction = {
            let _guard = state.mutation_lock.lock().unwrap();
            let cache_key = unique_index_key(db, table, index_name);
            let is_current = self
                .unique_indexes
                .read()
                .unwrap()
                .get(&cache_key)
                .is_some_and(|current| Arc::ptr_eq(current, state));
            if !is_current {
                return Ok(());
            }
            let delta_needs_compaction = {
                let delta = state.delta.read().unwrap();
                let delta_count = delta
                    .entry_count
                    .saturating_add(delta.tombstones.len() as u64)
                    .saturating_add(delta.retired_paths.len() as u64);
                unique_index_delta_needs_compaction(delta_count, state.base.entry_count)
            };
            let should_flush_run =
                !delta_needs_compaction || state.compaction_in_flight.load(Ordering::Acquire);
            if should_flush_run {
                self.flush_unique_index_delta_run_locked(db, table, index_name, state)?;
            }
            delta_needs_compaction || unique_index_runs_need_merge(&state.runs.read().unwrap())
        };
        if needs_compaction
            && !crate::storage::statement_commit::scope_active_for_path(
                &self.unique_index_dir(db, table),
            )
        {
            self.try_dispatch_unique_index_compaction(db, table, index_name, state);
        }
        Ok(())
    }

    /// Spill pending materialized locations into a new immutable V6 run
    /// layer while leaving memtable placeholders in the small delta file.
    /// Caller holds `state.mutation_lock`, so the delta snapshot cannot race
    /// another writer.
    fn flush_unique_index_delta_run_locked(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        state: &Arc<UniqueIndexState>,
    ) -> Result<bool> {
        crate::storage::statement_commit::flush_active()?;
        let dir = self.unique_index_dir(db, table);
        let base_name = sanitize_file_component(index_name);
        let delta_guard = state.delta.read().unwrap();
        let (mut run_entries, path_table): (Vec<(&[u8], u32, u64)>, Vec<String>) = {
            let delta = &*delta_guard;
            let delta_count = delta
                .entry_count
                .saturating_add(delta.tombstones.len() as u64)
                .saturating_add(delta.retired_paths.len() as u64);
            if delta_count < UNIQUE_INDEX_RUN_FLUSH_MIN_ENTRIES
                || !delta.tombstones.is_empty()
                || !delta.removed_keys.is_empty()
                || !delta.retired_paths.is_empty()
            {
                return Ok(false);
            }
            let mut entries = Vec::new();
            let mut paths: Vec<String> = Vec::new();
            let mut path_ids: HashMap<&str, u32> = HashMap::new();
            let mut last_path_idx: Option<(u32, &str)> = None;
            for (key, locations) in &delta.key_locations {
                // Memtable placeholders (empty segment path) must stay in
                // the delta: spilling them into an immutable layer forces a
                // permanent `placeholder_retired` tombstone when the flushed
                // row later records its real location, and that retired set
                // would grow with every imported key.
                for location in locations {
                    let location_path = location.segment_path.as_str();
                    if location_path.is_empty() {
                        continue;
                    }
                    let path_idx = match last_path_idx {
                        Some((idx, path)) if path == location_path => idx,
                        _ => {
                            let idx = if let Some(&idx) = path_ids.get(location_path) {
                                idx
                            } else {
                                let idx = paths.len() as u32;
                                paths.push(location.segment_path.clone());
                                path_ids.insert(location_path, idx);
                                idx
                            };
                            last_path_idx = Some((idx, location_path));
                            idx
                        }
                    };
                    entries.push((key.as_slice(), path_idx, location.row_id));
                }
            }
            (entries, paths)
        };
        if (run_entries.len() as u64) < UNIQUE_INDEX_RUN_FLUSH_MIN_ENTRIES {
            return Ok(false);
        }
        std::fs::create_dir_all(&dir)?;
        run_entries.sort_unstable_by(|left, right| left.0.cmp(right.0));
        let seq = state.allocate_run_id();
        let generation = state.max_generation().saturating_add(1);
        let final_path = dir.join(format!(
            "{}.run.{:020}.g{:020}.tbi",
            base_name, seq, generation
        ));
        let tmp_path = final_path.with_extension("tbi.tmp");
        let file = std::fs::File::create(&tmp_path)?;
        let mut writer = UniqueIndexBaseWriter::new(
            std::io::BufWriter::new(file),
            db,
            table,
            index_name,
            state.base.columns.clone(),
            run_entries.len(),
        )?;
        let writer_path_ids: Vec<u32> = path_table
            .iter()
            .map(|path| writer.register_segment_path(path))
            .collect();
        for (key, path_idx, row_id) in &run_entries {
            writer.push_entry_with_path_id(key, writer_path_ids[*path_idx as usize], *row_id)?;
        }
        let file = writer
            .finish(None, &HashMap::new())?
            .into_inner()
            .map_err(|error| TaibaiError::Storage(error.to_string()))?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp_path, &final_path)?;
        let run_base = match UniqueIndexBase::open(&final_path) {
            Ok(base) => base,
            Err(error) => {
                let _ = std::fs::remove_file(&final_path);
                return Err(error);
            }
        };
        // While a compaction snapshot is live the delta file must stay
        // append-only: publish slices post-snapshot records by byte offset.
        // Record the spilled locations so publish can drop their duplicate
        // entries from the suffix delta while keeping this run layer.
        let snapshot_active = state.compaction_snapshot_active.load(Ordering::Acquire);
        if snapshot_active {
            let mut flushed = state.compaction_flushed.lock().unwrap();
            for (_, path_idx, row_id) in &run_entries {
                flushed.insert(UniqueRowLocation {
                    segment_path: path_table[*path_idx as usize].clone(),
                    row_id: *row_id,
                });
            }
        }
        drop(run_entries);
        drop(delta_guard);
        let mut delta = state.delta.write().unwrap();
        // Every materialized (non-empty-path) delta location was gathered
        // into the run above, so rebuild the pending map with only live
        // memtable placeholders. The common import case has no placeholders
        // pending, so avoid allocating a Vec per spilled key on the way out.
        let old_locations = std::mem::take(&mut delta.key_locations);
        let has_live_placeholders = delta.placeholder_count > 0
            && old_locations.iter().any(|(key, locations)| {
                locations.iter().any(|location| {
                    location.segment_path.is_empty()
                        && !delta.placeholder_retired.contains(key.as_slice())
                })
            });
        let mut new_locations = HashMap::new();
        let mut retained = Vec::new();
        let deferred_drop = if has_live_placeholders {
            for (key, locations) in old_locations {
                let mut kept = Vec::new();
                for location in locations {
                    if location.segment_path.is_empty()
                        && !delta.placeholder_retired.contains(key.as_slice())
                    {
                        kept.push(location);
                    }
                }
                if kept.is_empty() {
                    continue;
                }
                let scalar_key = decode_unique_key(&key)?;
                for location in &kept {
                    retained.push(PreparedUniqueIndexEntry {
                        encoded_key: key.clone(),
                        entry: UniqueIndexEntry {
                            key: scalar_key.clone(),
                            location: location.clone(),
                        },
                    });
                }
                new_locations.insert(key, kept);
            }
            None
        } else {
            Some(old_locations)
        };
        delta.key_locations = new_locations;
        delta.entry_count = retained.len() as u64;
        delta.placeholder_count = retained.len() as u64;
        if !snapshot_active {
            let rewrite_result = {
                let _publishing = self
                    .index_files
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                rewrite_unique_index_delta_entries(
                    &dir.join(format!("{}.delta.tbi", base_name)),
                    &retained,
                    &delta.placeholder_retired,
                )
            };
            if let Err(error) = rewrite_result {
                drop(delta);
                let _ = std::fs::remove_file(&final_path);
                return Err(error);
            }
        }
        drop(delta);
        if let Some(old_locations) = deferred_drop {
            if old_locations.capacity() >= 1024 {
                // Releasing ~140k spilled keys/segments is pure allocator
                // cleanup; keep it off the statement's critical path.
                std::thread::spawn(move || drop(old_locations));
            } else {
                drop(old_locations);
            }
        }
        state.runs.write().unwrap().push(UniqueIndexRun {
            seq,
            generation,
            base: Arc::new(run_base),
            path: final_path,
        });
        Ok(true)
    }

    fn unique_index_dir(&self, db: &str, table: &str) -> PathBuf {
        self.data_dir
            .join(db)
            .join(table)
            .join("indexes")
            .join("unique")
    }
}

#[cfg(test)]
#[path = "index_manager_test.rs"]
mod tests;

impl Default for IndexManager {
    fn default() -> Self {
        let segment_mgr = SegmentManager::new(std::path::Path::new("/tmp/taibai_default"))
            .expect("failed to create default SegmentManager");
        Self::new(Arc::new(segment_mgr))
    }
}

fn unique_index_run_prefix(base: &str) -> String {
    format!("{}.run.", base)
}

fn unique_index_run_files(dir: &Path, base: &str) -> Result<Vec<(u64, u64, PathBuf)>> {
    let prefix = unique_index_run_prefix(base);
    let mut runs = Vec::new();
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(runs),
        Err(error) => return Err(error.into()),
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let Some(middle) = name
            .strip_prefix(&prefix)
            .and_then(|rest| rest.strip_suffix(".tbi"))
        else {
            continue;
        };
        let (seq_part, generation_part) = middle
            .split_once(".g")
            .map_or((middle, None), |(seq, generation)| (seq, Some(generation)));
        let Ok(seq) = seq_part.parse::<u64>() else {
            continue;
        };
        let generation = match generation_part {
            Some(part) => match part.parse::<u64>() {
                Ok(generation) => generation,
                Err(_) => continue,
            },
            None => seq,
        };
        runs.push((seq, generation, entry.path()));
    }
    runs.sort_by_key(|(seq, _, _)| *seq);
    Ok(runs)
}

fn unique_index_select_run_merge_indices(runs: &[UniqueIndexRun]) -> Option<Vec<usize>> {
    if runs.len() < UNIQUE_INDEX_RUN_MERGE_FANOUT {
        return None;
    }
    let mut order: Vec<usize> = (0..runs.len()).collect();
    order.sort_by_key(|&idx| runs[idx].base.entry_count);
    for start in 0..=order.len() - UNIQUE_INDEX_RUN_MERGE_FANOUT {
        let group = &order[start..start + UNIQUE_INDEX_RUN_MERGE_FANOUT];
        let min = runs[group[0]].base.entry_count.max(1);
        let max = runs[group[group.len() - 1]].base.entry_count;
        if max > min.saturating_mul(2) {
            continue;
        }
        let total = group.iter().try_fold(0usize, |sum, &idx| {
            sum.checked_add(runs[idx].base.entry_count)
        });
        if total.is_some_and(|total| total <= UNIQUE_INDEX_RUN_MERGE_MAX_ENTRIES) {
            return Some(group.to_vec());
        }
    }
    None
}

fn unique_index_runs_need_merge(runs: &[UniqueIndexRun]) -> bool {
    unique_index_select_run_merge_indices(runs).is_some()
}

fn unique_index_state_needs_compaction(state: &UniqueIndexState, delta_count: u64) -> bool {
    unique_index_delta_needs_compaction(delta_count, state.base.entry_count)
        || unique_index_runs_need_merge(&state.runs.read().unwrap())
}

fn remove_unique_index_run_files(dir: &Path, base: &str) {
    if let Ok(runs) = unique_index_run_files(dir, base) {
        for (_, _, path) in runs {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn log_index_profile(stage: &str, rows: usize, elapsed: std::time::Duration) {
    if crate::common::config::insert_profile_enabled() {
        println!(
            "[insert-profile] stage=index_{} rows={} elapsed_us={}",
            stage,
            rows,
            elapsed.as_micros()
        );
    }
}
