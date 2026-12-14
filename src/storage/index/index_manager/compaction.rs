use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use super::codec::*;
use super::state_ops::*;
use super::types::*;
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
            if unique_index_delta_needs_compaction(delta_count, state.base.entry_count) {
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
        if state.compaction_in_flight.swap(true, Ordering::AcqRel) {
            return;
        }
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
        self.state
            .compaction_in_flight
            .store(false, Ordering::Release);
    }

    fn execute(&self) -> Result<()> {
        let Some(snapshot) = self.snapshot()? else {
            return Ok(());
        };
        let tmp_path = self.build_compacted_base(&snapshot)?;
        if !self.publish(snapshot.delta_bytes.len(), &tmp_path)? {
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
        let (
            tombstones,
            removed_keys,
            removed_generations,
            retired_paths,
            placeholder_retired,
        ) = {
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
        let tmp = self.base_path().with_extension("keys.tbi.tmp");
        let file = std::fs::File::create(&tmp)?;
        let mut writer = UniqueIndexBaseWriter::new(
            std::io::BufWriter::new(file),
            &self.state.base.db,
            &self.state.base.table,
            &self.state.base.index_name,
            self.state.base.columns.clone(),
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
        let suffix = current[snapshot_len.min(current.len())..].to_vec();
        let suffix_state = decode_unique_index_delta_records(&suffix, 0)?.into_state()?;
        std::fs::rename(tmp_path, self.base_path())?;
        let snapshot_max_run_seq = self.snapshot_max_run_seq.load(Ordering::Acquire);
        let dir = self.index_dir();
        let base_name = sanitize_file_component(&self.index_name);
        if let Ok(run_files) = super::unique_index_run_files(&dir, &base_name) {
            for (seq, path) in run_files {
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
            let mut suffix_file = UNIQUE_INDEX_DELTA_MAGIC_V2.to_vec();
            suffix_file.extend_from_slice(&suffix);
            let delta_tmp = delta_path.with_extension("delta.tbi.tmp");
            std::fs::write(&delta_tmp, suffix_file)?;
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
        self.unique_indexes.write().unwrap().insert(
            unique_index_key(&self.db, &self.table, &self.index_name),
            Arc::new(
                UniqueIndexState::with_progress(base, suffix_state, progress)
                    .with_runs(kept_runs),
            ),
        );
        Ok(true)
    }
}
