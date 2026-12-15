use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use super::codec::*;
use super::state_ops::*;
use super::types::*;
use super::unique_index_select_run_merge_indices;
use super::IndexManager;
use crate::common::error::Result;
impl IndexManager {
    pub fn pause_unique_index_compaction(&self) {
        let mut schedule = self.unique_index_compaction.lock().unwrap();
        schedule.pause_count = schedule.pause_count.saturating_add(1);
    }

    /// Whether physical maintenance that rewrites location-index base
    /// snapshots must currently stay deferred (an active bulk import holds
    /// the compaction pause).
    pub fn unique_index_compaction_paused(&self) -> bool {
        self.unique_index_compaction.lock().unwrap().pause_count > 0
    }

    pub fn resume_unique_index_compaction(&self) {
        let pending = {
            let mut schedule = self.unique_index_compaction.lock().unwrap();
            schedule.pause_count = schedule.pause_count.saturating_sub(1);
            if schedule.pause_count > 0 {
                return;
            }
            std::mem::take(&mut schedule.pending)
        };
        for (db, table, index_name) in pending {
            let cache_key = unique_index_key(&db, &table, &index_name);
            let state = self.unique_indexes.read().unwrap().get(&cache_key).cloned();
            let Some(state) = state else {
                continue;
            };
            let delta_count = {
                let delta = state.delta.read().unwrap();
                delta
                    .entry_count
                    .saturating_add(delta.tombstones.len() as u64)
                    .saturating_add(delta.retired_paths.len() as u64)
            };
            let needs_compaction =
                unique_index_delta_needs_compaction(delta_count, state.base.entry_count)
                    || unique_index_select_run_merge_indices(&state.runs.read().unwrap()).is_some();
            if needs_compaction {
                self.dispatch_unique_index_compaction(&db, &table, &index_name, &state);
            }
        }
    }

    pub(super) fn try_dispatch_unique_index_compaction(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        state: &Arc<UniqueIndexState>,
    ) {
        let mut schedule = self.unique_index_compaction.lock().unwrap();
        if schedule.pause_count > 0 {
            schedule
                .pending
                .insert((db.to_string(), table.to_string(), index_name.to_string()));
            return;
        }
        drop(schedule);
        self.dispatch_unique_index_compaction(db, table, index_name, state);
    }

    fn dispatch_unique_index_compaction(
        &self,
        db: &str,
        table: &str,
        index_name: &str,
        state: &Arc<UniqueIndexState>,
    ) {
        let table_dir = self.data_dir.join(db).join(table);
        if crate::storage::statement_commit::scope_active_for_table(&table_dir) {
            return;
        }
        // Final re-check under the schedule lock: a dispatch racing a fresh
        // `begin_bulk_import` (e.g. a resume draining its pending set while a
        // new import pauses compaction) must re-queue instead of rewriting the
        // base snapshot mid-import. Every dispatch path funnels through here,
        // so this is the single choke point that keeps the pause airtight.
        {
            let mut schedule = self.unique_index_compaction.lock().unwrap();
            if schedule.pause_count > 0 {
                schedule.pending.insert((
                    db.to_string(),
                    table.to_string(),
                    index_name.to_string(),
                ));
                return;
            }
        }
        let delta_needs_compaction = {
            let delta = state.delta.read().unwrap();
            let delta_count = delta
                .entry_count
                .saturating_add(delta.tombstones.len() as u64)
                .saturating_add(delta.retired_paths.len() as u64);
            unique_index_delta_needs_compaction(delta_count, state.base.entry_count)
        };
        let run_merge_needed = !delta_needs_compaction
            && unique_index_select_run_merge_indices(&state.runs.read().unwrap()).is_some();
        if !delta_needs_compaction && !run_merge_needed {
            return;
        }
        if state.compaction_in_flight.swap(true, Ordering::AcqRel) {
            return;
        }
        if delta_needs_compaction {
            let job = UniqueIndexCompactionJob::new(self, db, table, index_name, state);
            #[cfg(test)]
            {
                job.run();
            }
            #[cfg(not(test))]
            {
                if std::thread::Builder::new()
                    .name("taibai-unique-index-compaction".to_string())
                    .spawn(move || job.run())
                    .is_err()
                {
                    state.compaction_in_flight.store(false, Ordering::Release);
                }
            }
        } else {
            let job = UniqueIndexRunMergeJob::new(self, db, table, index_name, state);
            #[cfg(test)]
            {
                job.run();
            }
            #[cfg(not(test))]
            {
                if std::thread::Builder::new()
                    .name("taibai-unique-index-merge".to_string())
                    .spawn(move || job.run())
                    .is_err()
                {
                    state.compaction_in_flight.store(false, Ordering::Release);
                }
            }
        }
    }
}

pub(super) struct UniqueIndexCompactionSnapshot {
    pub(super) delta_bytes: Vec<u8>,
    tombstones: HashSet<UniqueRowLocation>,
    removed_keys: HashSet<Vec<u8>>,
    removed_generations: HashMap<Vec<u8>, u64>,
    retired_paths: HashSet<String>,
    placeholder_retired: HashSet<Vec<u8>>,
    runs: Vec<UniqueIndexRun>,
}

/// Single-flight background compaction of the delta back into the base
/// snapshot. Split into snapshot -> unlocked merge -> publish so appends
/// that race the merge (records appended past the snapshot length) are
/// preserved: publish rewrites the delta file to exactly that suffix.
pub(super) struct UniqueIndexCompactionJob {
    pub(super) db: String,
    pub(super) table: String,
    pub(super) index_name: String,
    pub(super) state: Arc<UniqueIndexState>,
    pub(super) unique_indexes: Arc<RwLock<HashMap<String, Arc<UniqueIndexState>>>>,
    /// 和加载方互斥的那把锁，见 `IndexManager::index_files`。
    pub(super) index_files: Arc<Mutex<()>>,
    pub(super) data_dir: PathBuf,
    snapshot_max_run_seq: AtomicU64,
}

impl UniqueIndexCompactionJob {
    pub(super) fn new(
        manager: &IndexManager,
        db: &str,
        table: &str,
        index_name: &str,
        state: &Arc<UniqueIndexState>,
    ) -> Self {
        Self {
            db: db.to_string(),
            table: table.to_string(),
            index_name: index_name.to_string(),
            state: Arc::clone(state),
            unique_indexes: Arc::clone(&manager.unique_indexes),
            index_files: Arc::clone(&manager.index_files),
            data_dir: manager.data_dir.clone(),
            snapshot_max_run_seq: AtomicU64::new(0),
        }
    }

    /// Best effort: any failure leaves the pre-compaction base and delta
    /// untouched (still a valid, merely larger, index) and the next
    /// threshold crossing retries.
    fn run(self) {
        if let Err(_error) = self.execute() {}
        self.state.compaction_flushed.lock().unwrap().clear();
        self.state
            .compaction_snapshot_active
            .store(false, Ordering::Release);
        self.state
            .compaction_in_flight
            .store(false, Ordering::Release);
    }

    fn execute(&self) -> Result<()> {
        let Some(snapshot) = self.snapshot()? else {
            return Ok(());
        };
        let tmp_path = self.build_compacted_base(&snapshot)?;
        let published = self.publish(snapshot.delta_bytes.len(), &tmp_path)?;
        if !published {
            let _ = std::fs::remove_file(&tmp_path);
        }
        Ok(())
    }

    pub(super) fn snapshot(&self) -> Result<Option<UniqueIndexCompactionSnapshot>> {
        let _guard = self.state.mutation_lock.lock().unwrap();
        if !self.state_is_current() {
            return Ok(None);
        }
        let delta_path = self.delta_path();
        let delta_bytes = if delta_path.exists() {
            std::fs::read(&delta_path)?
        } else {
            Vec::new()
        };
        let (tombstones, removed_keys, removed_generations, retired_paths, placeholder_retired) = {
            let delta = self.state.delta.read().unwrap();
            (
                delta.tombstones.clone(),
                delta.removed_keys.clone(),
                delta.removed_generations.clone(),
                delta.retired_paths.clone(),
                delta.placeholder_retired.clone(),
            )
        };
        let runs = self.state.runs_snapshot();
        let max_run_seq = runs.iter().map(|run| run.seq).max().unwrap_or(0);
        self.snapshot_max_run_seq
            .store(max_run_seq, Ordering::Release);
        self.state.compaction_flushed.lock().unwrap().clear();
        self.state
            .compaction_snapshot_active
            .store(true, Ordering::Release);
        Ok(Some(UniqueIndexCompactionSnapshot {
            delta_bytes,
            tombstones,
            removed_keys,
            removed_generations,
            retired_paths,
            placeholder_retired,
            runs,
        }))
    }

    fn state_is_current(&self) -> bool {
        self.unique_indexes
            .read()
            .unwrap()
            .get(&unique_index_key(&self.db, &self.table, &self.index_name))
            .is_some_and(|current| Arc::ptr_eq(current, &self.state))
    }

    fn index_dir(&self) -> PathBuf {
        self.data_dir
            .join(&self.db)
            .join(&self.table)
            .join("indexes")
            .join("unique")
    }

    pub(super) fn delta_path(&self) -> PathBuf {
        self.index_dir().join(format!(
            "{}.delta.tbi",
            sanitize_file_component(&self.index_name)
        ))
    }

    pub(super) fn base_path(&self) -> PathBuf {
        self.index_dir().join(format!(
            "{}.keys.tbi",
            sanitize_file_component(&self.index_name)
        ))
    }

    pub(super) fn build_compacted_base(
        &self,
        snapshot: &UniqueIndexCompactionSnapshot,
    ) -> Result<PathBuf> {
        // Replay the delta to its final per-key state, then merge it into the
        // sorted base in one streaming pass: base blocks are decoded one at a
        // time and entry runs go straight to the output file, so peak memory
        // is the delta (already capped by the compaction threshold) plus one
        // block buffer instead of two whole snapshots.
        let (replayed, removed_generations) = replay_unique_index_delta_with_generations(
            &snapshot.delta_bytes,
            snapshot.removed_keys.clone(),
            snapshot.removed_generations.clone(),
            snapshot.tombstones.clone(),
            snapshot.retired_paths.clone(),
            snapshot.placeholder_retired.clone(),
        )?;
        // Embed the snapshot progress: the progress sidecar file may
        // advance during the merge and outranks this on restart.
        let flush_epoch = self.state.progress_epoch();
        let segment_watermarks = self.state.progress_watermarks();
        let expected_entries = self
            .state
            .base
            .entry_count
            .saturating_add(
                snapshot
                    .runs
                    .iter()
                    .map(|run| run.base.entry_count)
                    .sum::<usize>(),
            )
            .saturating_add(replayed.additions.values().map(Vec::len).sum::<usize>());
        let tmp = self.base_path().with_extension("keys.tbi.tmp");
        let file = std::fs::File::create(&tmp)?;
        let mut writer = UniqueIndexBaseWriter::new(
            std::io::BufWriter::new(file),
            &self.state.base.db,
            &self.state.base.table,
            &self.state.base.index_name,
            self.state.base.columns.clone(),
            expected_entries,
        )?;
        stream_merge_unique_index_layers(
            &self.state.base,
            &snapshot.runs,
            replayed,
            &removed_generations,
            &mut writer,
        )?;
        let file = writer.finish(flush_epoch, &segment_watermarks)?;
        file.into_inner()
            .map_err(|error| crate::common::error::TaibaiError::Storage(error.to_string()))?
            .sync_all()?;
        Ok(tmp)
    }

    /// Publishes the compacted base. Appends that raced the merge (records
    /// past `snapshot_len`) survive as the rewritten delta file's only
    /// content. The base rename happens before the delta rewrite: a crash
    /// in between leaves duplicate-but-benign entries, never lost ones.
    pub(super) fn publish(&self, snapshot_len: usize, tmp_path: &Path) -> Result<bool> {
        let Some(table_dir) = self
            .index_dir()
            .parent()
            .and_then(|indexes| indexes.parent())
            .map(|table| table.to_path_buf())
        else {
            return Ok(false);
        };
        let Some(_rewrite_guard) =
            crate::storage::statement_commit::ComponentRewriteGuard::try_acquire(&table_dir)
        else {
            return Ok(false);
        };
        let _guard = self.state.mutation_lock.lock().unwrap();
        // 和加载互斥（见 `IndexManager::index_files`）。锁序固定：先状态的写入锁，后它；
        // 加载方只拿这一把。
        let _publishing = self
            .index_files
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !self.state_is_current() {
            return Ok(false);
        }
        crate::storage::statement_commit::barrier_table(&table_dir)?;
        let delta_path = self.delta_path();
        let current = if delta_path.exists() {
            std::fs::read(&delta_path)?
        } else {
            Vec::new()
        };
        // A delta file created after an absent snapshot starts with the
        // format magic; snapshot_len == 0 means there was no file then.
        let suffix_offset = if snapshot_len == 0 && current.starts_with(UNIQUE_INDEX_DELTA_MAGIC_V2)
        {
            UNIQUE_INDEX_DELTA_MAGIC_V2.len()
        } else {
            snapshot_len.min(current.len())
        };
        let suffix = current[suffix_offset..].to_vec();
        let mut suffix_state = decode_unique_index_delta_records(&suffix, 0)?.into_state()?;
        let flushed = {
            let mut flushed = self.state.compaction_flushed.lock().unwrap();
            std::mem::take(&mut *flushed)
        };
        if !flushed.is_empty() {
            suffix_state.key_locations.retain(|_, locations| {
                locations.retain(|location| !flushed.contains(location));
                !locations.is_empty()
            });
            suffix_state.entry_count = suffix_state
                .key_locations
                .values()
                .map(|locations| locations.len() as u64)
                .sum();
            suffix_state.placeholder_count = suffix_state
                .key_locations
                .values()
                .flatten()
                .filter(|location| location.segment_path.is_empty())
                .count() as u64;
        }
        std::fs::rename(tmp_path, self.base_path())?;
        let snapshot_max_run_seq = self.snapshot_max_run_seq.load(Ordering::Acquire);
        let dir = self.index_dir();
        let base_name = sanitize_file_component(&self.index_name);
        if let Ok(run_files) = super::unique_index_run_files(&dir, &base_name) {
            for (seq, _generation, path) in run_files {
                if seq <= snapshot_max_run_seq {
                    let _ = std::fs::remove_file(path);
                }
            }
        }
        let kept_runs: Vec<UniqueIndexRun> = self
            .state
            .runs
            .read()
            .unwrap()
            .iter()
            .filter(|run| run.seq > snapshot_max_run_seq)
            .cloned()
            .collect();
        if suffix.is_empty() {
            let _ = std::fs::remove_file(&delta_path);
        } else {
            use std::io::Write;
            let mut suffix_file = UNIQUE_INDEX_DELTA_MAGIC_V2.to_vec();
            suffix_file.extend_from_slice(&suffix);
            let delta_tmp = delta_path.with_extension("delta.tbi.tmp");
            // The publish already emptied the statement commit log, so this
            // file has no journal to replay from: its bytes must be durable
            // before the rename exposes them, like the compacted base above.
            let mut tmp = std::fs::File::create(&delta_tmp)?;
            tmp.write_all(&suffix_file)?;
            tmp.sync_all()?;
            drop(tmp);
            std::fs::rename(delta_tmp, &delta_path)?;
        }
        // The new state opens the renamed file (pinned by handle); a failure
        // here leaves the old state installed, whose block loads keep reading
        // its own pinned snapshot — NOT the renamed file's bytes, whose block
        // layout (offsets, first keys, path table) does not match the old
        // directory. That mismatch is exactly why the base pins a handle
        // instead of reading by path.
        let base = UniqueIndexBase::open(&self.base_path())?;
        let progress = self.state.progress.read().unwrap().clone();
        let next_run_id = self.state.next_run_id.load(Ordering::Acquire);
        let new_state =
            UniqueIndexState::with_progress(base, suffix_state, progress).with_runs(kept_runs);
        new_state.ensure_next_run_id_at_least(next_run_id);
        self.unique_indexes.write().unwrap().insert(
            unique_index_key(&self.db, &self.table, &self.index_name),
            Arc::new(new_state),
        );
        self.state
            .compaction_snapshot_active
            .store(false, Ordering::Release);
        Ok(true)
    }
}

pub(super) struct UniqueIndexRunMergeSnapshot {
    runs: Vec<UniqueIndexRun>,
    removed_keys: HashSet<Vec<u8>>,
    removed_generations: HashMap<Vec<u8>, u64>,
    tombstones: HashSet<UniqueRowLocation>,
    retired_paths: HashSet<String>,
    placeholder_retired: HashSet<Vec<u8>>,
    new_seq: u64,
    generation: u64,
}

/// Background size-tiered merge of a bounded group of immutable run layers.
/// The base snapshot and append-only delta stay untouched; only the selected
/// run files are replaced by one merged run whose generation is the maximum
/// input generation (post-snapshot removals have newer generations and keep
/// hiding it).
pub(super) struct UniqueIndexRunMergeJob {
    db: String,
    table: String,
    index_name: String,
    state: Arc<UniqueIndexState>,
    unique_indexes: Arc<RwLock<HashMap<String, Arc<UniqueIndexState>>>>,
    index_files: Arc<Mutex<()>>,
    data_dir: PathBuf,
}

impl UniqueIndexRunMergeJob {
    pub(super) fn new(
        manager: &IndexManager,
        db: &str,
        table: &str,
        index_name: &str,
        state: &Arc<UniqueIndexState>,
    ) -> Self {
        Self {
            db: db.to_string(),
            table: table.to_string(),
            index_name: index_name.to_string(),
            state: Arc::clone(state),
            unique_indexes: Arc::clone(&manager.unique_indexes),
            index_files: Arc::clone(&manager.index_files),
            data_dir: manager.data_dir.clone(),
        }
    }

    fn run(self) {
        if let Err(_error) = self.execute() {}
        self.state
            .compaction_in_flight
            .store(false, Ordering::Release);
    }

    fn execute(&self) -> Result<()> {
        let Some(snapshot) = self.snapshot()? else {
            return Ok(());
        };
        let tmp = self.build_merged_run(&snapshot)?;
        let published = self.publish_merged_run(&snapshot, &tmp)?;
        if !published {
            let _ = std::fs::remove_file(&tmp);
        }
        Ok(())
    }

    pub(super) fn snapshot(&self) -> Result<Option<UniqueIndexRunMergeSnapshot>> {
        let _guard = self.state.mutation_lock.lock().unwrap();
        if !self.state_is_current() {
            return Ok(None);
        }
        let all_runs = self.state.runs_snapshot();
        let Some(indices) = super::unique_index_select_run_merge_indices(&all_runs) else {
            return Ok(None);
        };
        let runs: Vec<UniqueIndexRun> = indices
            .into_iter()
            .map(|idx| all_runs[idx].clone())
            .collect();
        let generation = runs.iter().map(|run| run.generation).max().unwrap_or(0);
        let new_seq = self.state.allocate_run_id();
        let (tombstones, removed_keys, removed_generations, retired_paths, placeholder_retired) = {
            let delta = self.state.delta.read().unwrap();
            (
                delta.tombstones.clone(),
                delta.removed_keys.clone(),
                delta.removed_generations.clone(),
                delta.retired_paths.clone(),
                delta.placeholder_retired.clone(),
            )
        };
        Ok(Some(UniqueIndexRunMergeSnapshot {
            runs,
            removed_keys,
            removed_generations,
            tombstones,
            retired_paths,
            placeholder_retired,
            new_seq,
            generation,
        }))
    }

    fn state_is_current(&self) -> bool {
        self.unique_indexes
            .read()
            .unwrap()
            .get(&unique_index_key(&self.db, &self.table, &self.index_name))
            .is_some_and(|current| Arc::ptr_eq(current, &self.state))
    }

    fn index_dir(&self) -> PathBuf {
        self.data_dir
            .join(&self.db)
            .join(&self.table)
            .join("indexes")
            .join("unique")
    }

    fn run_path(&self, seq: u64, generation: u64) -> PathBuf {
        self.index_dir().join(format!(
            "{}.run.{:020}.g{:020}.tbi",
            sanitize_file_component(&self.index_name),
            seq,
            generation
        ))
    }

    pub(super) fn build_merged_run(
        &self,
        snapshot: &UniqueIndexRunMergeSnapshot,
    ) -> Result<PathBuf> {
        let expected_entries = snapshot
            .runs
            .iter()
            .map(|run| run.base.entry_count)
            .sum::<usize>();
        let tmp = self
            .run_path(snapshot.new_seq, snapshot.generation)
            .with_extension("tbi.tmp");
        let file = std::fs::File::create(&tmp)?;
        let mut writer = UniqueIndexBaseWriter::new(
            std::io::BufWriter::new(file),
            &self.state.base.db,
            &self.state.base.table,
            &self.state.base.index_name,
            self.state.base.columns.clone(),
            expected_entries,
        )?;
        stream_merge_unique_index_runs(
            &snapshot.runs,
            &snapshot.removed_keys,
            &snapshot.removed_generations,
            &snapshot.tombstones,
            &snapshot.retired_paths,
            &snapshot.placeholder_retired,
            &mut writer,
        )?;
        let file = writer
            .finish(None, &HashMap::new())?
            .into_inner()
            .map_err(|error| crate::common::error::TaibaiError::Storage(error.to_string()))?;
        file.sync_all()?;
        Ok(tmp)
    }

    pub(super) fn publish_merged_run(
        &self,
        snapshot: &UniqueIndexRunMergeSnapshot,
        tmp_path: &Path,
    ) -> Result<bool> {
        let Some(table_dir) = self
            .index_dir()
            .parent()
            .and_then(|indexes| indexes.parent())
            .map(|table| table.to_path_buf())
        else {
            return Ok(false);
        };
        let Some(_rewrite_guard) =
            crate::storage::statement_commit::ComponentRewriteGuard::try_acquire(&table_dir)
        else {
            return Ok(false);
        };
        let _guard = self.state.mutation_lock.lock().unwrap();
        let _publishing = self
            .index_files
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !self.state_is_current() {
            return Ok(false);
        }
        crate::storage::statement_commit::barrier_table(&table_dir)?;
        let final_path = self.run_path(snapshot.new_seq, snapshot.generation);
        std::fs::rename(tmp_path, &final_path)?;
        let merged_base = match UniqueIndexBase::open(&final_path) {
            Ok(base) => base,
            Err(error) => {
                let _ = std::fs::remove_file(&final_path);
                return Err(error);
            }
        };
        let selected_seqs: HashSet<u64> = snapshot.runs.iter().map(|run| run.seq).collect();
        for run in &snapshot.runs {
            if run.path != final_path {
                let _ = std::fs::remove_file(&run.path);
            }
        }
        let mut runs = self.state.runs.write().unwrap();
        runs.retain(|run| !selected_seqs.contains(&run.seq));
        runs.push(UniqueIndexRun {
            seq: snapshot.new_seq,
            generation: snapshot.generation,
            base: Arc::new(merged_base),
            path: final_path,
        });
        runs.sort_by_key(|run| run.seq);
        Ok(true)
    }
}
