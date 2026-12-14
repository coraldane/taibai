use super::*;

static FLUSH_TRANSITION_DELAY_MS: AtomicU64 = AtomicU64::new(0);

/// Attempts made to open a scan reader that exposes at least the row-group
/// count the scan pinned at snapshot time (see `open_scan_reader_at_least`).
const SCAN_READER_MIN_ROW_GROUP_RETRIES: usize = 5;

/// Striped mutexes serializing per-table flush-epoch file persistence outside
/// the global epoch lock. Hashing the table key to one of N stripes keeps
/// same-table writes ordered while unrelated tables usually proceed in
/// parallel; the critical section is one small tmp+rename, so stripe sharing
/// between different tables is immaterial. Instance-local semantics are not
/// needed: the persisted value is re-read from the owning manager's memory
/// inside the stripe lock (see `persist_flush_epoch`).
fn flush_epoch_persist_lock(key: &str) -> &std::sync::Mutex<()> {
    const STRIPES: usize = 16;
    static LOCKS: std::sync::OnceLock<Vec<std::sync::Mutex<()>>> = std::sync::OnceLock::new();
    let locks = LOCKS.get_or_init(|| (0..STRIPES).map(|_| std::sync::Mutex::new(())).collect());
    // FNV-1a: stable, allocation-free stripe selection for short table keys.
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in key.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    &locks[(hash as usize) % locks.len()]
}

/// Whether the mutable reader cache must evict one entry before accepting an
/// entry charged `charged_bytes`. An empty cache always accepts: refusing to
/// cache an entry larger than the whole budget would disable the cache for
/// big active segments entirely, and the entry ceiling reclaims it later.
fn mutable_cache_needs_eviction(
    entries: usize,
    used_bytes: u64,
    charged_bytes: u64,
    entry_capacity: usize,
    budget_bytes: u64,
) -> bool {
    entries >= entry_capacity
        || (used_bytes.saturating_add(charged_bytes) > budget_bytes && entries > 0)
}

fn mutable_cache_used_bytes(cache: &HashMap<PathBuf, (std::sync::Arc<SegmentReader>, u64)>) -> u64 {
    cache.values().map(|(_, charged)| *charged).sum()
}

impl SegmentManager {
    pub fn set_flush_transition_delay_for_tests(&self, ms: u64) {
        FLUSH_TRANSITION_DELAY_MS.store(ms, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn partition_lock_arc_for_tests(
        &self,
        db: &str,
        table: &str,
        partition_key: &str,
    ) -> Arc<FairMutex> {
        let key = table_key(db, table);
        let state = self.get_or_create_state(&key);
        partition_mutation_lock_arc(&state, partition_key)
    }

    pub(crate) fn flush_transition_delay() -> u64 {
        FLUSH_TRANSITION_DELAY_MS.load(Ordering::Acquire)
    }

    pub(crate) fn sleep_flush_transition_delay() {
        let ms = Self::flush_transition_delay();
        if ms > 0 {
            std::thread::sleep(Duration::from_millis(ms));
        }
    }
}

impl SegmentManager {
    pub fn new(data_dir: &Path) -> Result<Self> {
        Self::with_config(data_dir, SegmentConfig::default())
    }

    pub fn with_config(data_dir: &Path, config: SegmentConfig) -> Result<Self> {
        let mut tables = HashMap::new();

        if data_dir.exists() {
            if let Ok(dbs) = std::fs::read_dir(data_dir) {
                for db_entry in dbs.flatten() {
                    if !db_entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                        continue;
                    }
                    let db_name = db_entry.file_name().to_string_lossy().to_string();
                    if db_name.starts_with('.') || db_name == "meta" || db_name == "wal" {
                        continue;
                    }
                    let db_dir = data_dir.join(&db_name);
                    if let Ok(tables_dir) = std::fs::read_dir(&db_dir) {
                        for tbl_entry in tables_dir.flatten() {
                            if !tbl_entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                                continue;
                            }
                            let table_name = tbl_entry.file_name().to_string_lossy().to_string();
                            if matches!(
                                table_name.as_str(),
                                ".taibai-drop-tombstones"
                                    | ".taibai-truncate-tombstones"
                                    | ".taibai-partition-tombstones"
                                    | ".taibai-rename-tombstones"
                            ) {
                                continue;
                            }
                            let tbl_dir = tbl_entry.path();
                            cleanup_incomplete_compaction_files(&tbl_dir);
                            recover_replace_journals(&tbl_dir);
                            // 旧版本把删除写在 footer 里，重写之前留 `<段>.del` 日志；
                            // 升级后先把那一刻留在磁盘上的收尾（可能改写 footer）。
                            crate::storage::segment::reader::recover_legacy_delete_journals(
                                &tbl_dir,
                            );
                            // 重放删除向量。未定稿的多腿语句按水位裁决，要读磁盘上的
                            // 事务日志，所以必须在 durable tail 恢复之前；段文件被 DDL
                            // 恢复搬回原位之后才轮到这里，所以也必须排在它之后。
                            crate::storage::deletion_vector::load_table(&tbl_dir)?;
                            let max_seq = discover_max_seq(&tbl_dir);
                            let partition_seq = discover_max_partition_seq(&tbl_dir);
                            let key = table_key(&db_name, &table_name);
                            tables.insert(
                                key,
                                Arc::new(TableSegmentState::with_partition_seq(
                                    max_seq,
                                    partition_seq,
                                )),
                            );
                        }
                    }
                }
            }
        }

        let flush_stop = Arc::new(AtomicBool::new(false));
        let flush_paused = Arc::new(AtomicBool::new(false));

        Ok(Self {
            data_dir: data_dir.to_path_buf(),
            tables: RwLock::new(tables),
            reader_cache: Mutex::new(ReaderCache::with_budget_bytes(
                crate::common::config::reader_cache_budget_bytes(),
            )),
            segment_meta_cache: Mutex::new(SegmentMetaCache::new(
                crate::common::config::segment_meta_cache_budget_bytes(),
            )),
            cluster_meta_cache: Mutex::new(ClusterMetaCache::new()),
            mutable_reader_cache: Mutex::new(HashMap::new()),
            flush_epochs: RwLock::new(HashMap::new()),
            flush_stop,
            flush_paused,
            next_txn_id: AtomicU64::new(1),
            config,
            pubsub: std::sync::OnceLock::new(),
            txn_mutations: std::sync::OnceLock::new(),
            rep_log: std::sync::OnceLock::new(),
        })
    }

    /// Wire the replication log once at engine startup (primaries only).
    pub fn set_rep_log(&self, log: std::sync::Arc<crate::storage::replication::RepLog>) {
        let _ = self.rep_log.set(log);
    }

    pub fn rep_log(&self) -> Option<&std::sync::Arc<crate::storage::replication::RepLog>> {
        self.rep_log.get()
    }

    /// Emit a `SegmentsReplaced` after a compaction/UPDATE replacement commit
    /// (derive db/table from the final segment path).
    pub(crate) fn emit_segments_replaced(&self, final_path: &Path, old_segments: &[PathBuf]) {
        let Some(log) = self.rep_log() else {
            return;
        };
        let Some((db, table)) = db_table_from_segment_path(final_path) else {
            return;
        };
        let Some(new_name) = final_path.file_name().and_then(|name| name.to_str()) else {
            return;
        };
        let retired = old_segments
            .iter()
            .filter(|old| old.as_path() != final_path)
            .filter_map(|old| old.file_name().and_then(|name| name.to_str()))
            .map(str::to_string)
            .collect();
        log.enqueue(
            crate::storage::replication::ReplicationEvent::SegmentsReplaced {
                db,
                table,
                new_segments: vec![new_name.to_string()],
                retired,
            },
        );
    }

    /// Emit a `SegmentsRemoved` for a TTL/DROP purge batch (db/table derived
    /// from the table dir).
    pub(crate) fn emit_segments_removed(&self, table_dir: &Path, segments: &[String]) {
        if segments.is_empty() {
            return;
        }
        let Some(log) = self.rep_log() else {
            return;
        };
        let Some(table) = table_dir.file_name().and_then(|name| name.to_str()) else {
            return;
        };
        let Some(db) = table_dir
            .parent()
            .and_then(|parent| parent.file_name())
            .and_then(|name| name.to_str())
        else {
            return;
        };
        log.enqueue(
            crate::storage::replication::ReplicationEvent::SegmentsRemoved {
                db: db.to_string(),
                table: table.to_string(),
                segments: segments.to_vec(),
            },
        );
    }

    /// Current active segment file name for `(db, table, partition)`.
    pub(crate) fn active_segment_name_for(
        &self,
        db: &str,
        table: &str,
        partition_key: &str,
    ) -> Option<String> {
        let key = table_key(db, table);
        let state = self.tables.read().unwrap().get(&key).cloned()?;
        let guard = state.active_segments.lock().unwrap();
        let seg = guard.get(partition_key)?;
        Self::active_segment_file_name(&seg.path).ok()
    }

    /// Enqueue a `SegmentUpdate` for replication (no-op without a log).
    /// `new_segment = Some(name)` marks a freshly written sealed segment
    /// (`Final`); `None` marks the active segment's published prefix.
    /// Memtable retirements ride the manifest commit as sidecars instead of
    /// this event (see [`Self::shadow_carry_flushed_memtables`]).
    pub(crate) fn emit_segment_update(
        &self,
        db: &str,
        table: &str,
        partition_key: &str,
        new_segment: Option<&str>,
    ) {
        let Some(log) = self.rep_log() else {
            return;
        };
        let (segment, kind) = match new_segment {
            Some(name) => (
                name.to_string(),
                crate::storage::replication::SegmentUpdateKind::Final,
            ),
            None => {
                let Some(segment) = self.active_segment_name_for(db, table, partition_key) else {
                    return;
                };
                (
                    segment,
                    crate::storage::replication::SegmentUpdateKind::Prefix,
                )
            }
        };
        log.enqueue(
            crate::storage::replication::ReplicationEvent::SegmentUpdate {
                db: db.to_string(),
                table: table.to_string(),
                segment,
                kind,
            },
        );
    }

    /// Emit a `Final` update for a just-sealed active segment, deriving
    /// db/table from the segment path (used by seal sites that only hold the
    /// writer).
    pub(crate) fn emit_segment_update_final_path(&self, segment_path: &std::path::Path) {
        let Some(log) = self.rep_log() else {
            return;
        };
        let Some(name) = segment_path.file_name().and_then(|name| name.to_str()) else {
            return;
        };
        let Some(table_dir) = segment_path.parent() else {
            return;
        };
        let (Some(table), Some(db)) = (
            table_dir.file_name().and_then(|name| name.to_str()),
            table_dir
                .parent()
                .and_then(|parent| parent.file_name())
                .and_then(|name| name.to_str()),
        ) else {
            return;
        };
        log.enqueue(
            crate::storage::replication::ReplicationEvent::SegmentUpdate {
                db: db.to_string(),
                table: table.to_string(),
                segment: name.to_string(),
                kind: crate::storage::replication::SegmentUpdateKind::Final,
            },
        );
    }

    /// Wire the pub/sub hub once at engine startup. Deferred bulk/RELAXED
    /// writes publish their change notifications when the segment footer
    /// makes their rows visible.
    pub fn set_pubsub(&self, hub: std::sync::Arc<crate::pubsub::PubSubHub>) {
        let _ = self.pubsub.set(hub);
    }

    /// Wire the deferred-DML registry once at engine startup.
    pub fn set_txn_mutations(
        &self,
        registry: std::sync::Arc<crate::storage::core::txn_mutations::TxnMutationRegistry>,
    ) {
        let _ = self.txn_mutations.set(registry);
    }

    pub fn txn_mutations(
        &self,
    ) -> Option<&std::sync::Arc<crate::storage::core::txn_mutations::TxnMutationRegistry>> {
        self.txn_mutations.get()
    }

    /// Open a reader that is guaranteed to expose at least `min_row_groups`
    /// row groups.
    ///
    /// A scan pins its segment's row-group count under the flush read lock
    /// (`snapshot_row_group_bound`) and only opens the file in its decode
    /// phase. Footer republication is not atomic with that open: a reader that
    /// captured the file length *before* the publisher appended the new footer
    /// parses the previous — still perfectly valid — footer, and
    /// `open_reader_cached` then caches it after the publisher's
    /// `invalidate_reader` already ran. Such a reader is a strict prefix of the
    /// snapshot's row groups, so the rows of the newest group are read from
    /// neither leg: the memtable that held them was retired by the same flush.
    /// The pinned count is a floor a correct read can never undershoot, so
    /// retry against the cache-cleared path instead of accepting the prefix.
    pub fn open_scan_reader_at_least(
        &self,
        path: &Path,
        reader_txn_id: u64,
        min_row_groups: usize,
    ) -> Result<std::sync::Arc<SegmentReader>> {
        if min_row_groups == 0 {
            return self.open_scan_reader(path, reader_txn_id);
        }
        let mut delay = std::time::Duration::from_millis(1);
        let mut last_seen = 0usize;
        for attempt in 1..=SCAN_READER_MIN_ROW_GROUP_RETRIES {
            let reader = self.open_scan_reader(path, reader_txn_id)?;
            let row_groups = reader.num_row_groups();
            if row_groups >= min_row_groups {
                return Ok(reader);
            }
            last_seen = row_groups;
            if attempt == SCAN_READER_MIN_ROW_GROUP_RETRIES {
                break;
            }
            tracing::debug!(
                path = %path.display(),
                row_groups,
                min_row_groups,
                attempt,
                "scan reader is behind the snapshot's row groups; reopening"
            );
            self.invalidate_reader(path);
            std::thread::sleep(delay);
            delay *= 2;
        }
        Err(TaibaiError::Storage(format!(
            "segment '{}' exposes {} row group(s) but the scan snapshot pinned {}; \
             the footer publication the snapshot observed never became readable",
            path.display(),
            last_seen,
            min_row_groups
        )))
    }

    /// Open a reader for a query. Transactions that ran deferred DELETE or
    /// UPDATE read through a fresh instance carrying their composed
    /// tombstone overlay; every other reader takes the shared cache. The
    /// overlay composition is the single choke point that makes all scan
    /// paths (strategy, row filter, count, metadata aggregates) honor the
    /// transaction's uncommitted DML.
    pub fn open_scan_reader(
        &self,
        path: &Path,
        reader_txn_id: u64,
    ) -> Result<std::sync::Arc<SegmentReader>> {
        let cached = self.open_reader_cached(path)?;
        if reader_txn_id == 0 {
            return Ok(cached);
        }
        let Some(registry) = self.txn_mutations() else {
            return Ok(cached);
        };
        let Some(overlay) = registry.segment_overlay(reader_txn_id, path) else {
            return Ok(cached);
        };
        // 同一份数据的另一个视图，只多挂这一层事务自己的删除：不重读段文件。
        Ok(std::sync::Arc::new(cached.with_txn_delete_overlay(overlay)))
    }

    /// True when this transaction carries deferred tombstones for the
    /// segment. Metadata fast paths that answer from footer counts or sums
    /// must fall back to the overlay-aware reader for such segments.
    pub fn txn_has_segment_overlay(&self, path: &Path, reader_txn_id: u64) -> bool {
        reader_txn_id != 0
            && self
                .txn_mutations()
                .is_some_and(|registry| registry.segment_overlay(reader_txn_id, path).is_some())
    }

    pub(super) fn pubsub(&self) -> Option<std::sync::Arc<crate::pubsub::PubSubHub>> {
        self.pubsub.get().cloned()
    }

    pub(super) fn min_segment_seal_size(&self) -> u64 {
        self.config.min_segment_size
    }

    pub(super) fn max_segment_size(&self) -> u64 {
        self.config.max_segment_size
    }

    pub fn row_group_target_rows(&self) -> usize {
        self.config.row_group_target_rows.max(1)
    }

    pub fn start_flush_thread(mgr: &Arc<Self>) {
        let mgr_clone = Arc::clone(mgr);
        let stop = mgr.flush_stop.clone();
        let paused = mgr.flush_paused.clone();
        let body_stop = Arc::clone(&stop);
        let body = move || {
            // One supervised round = one iteration of the original polling
            // loop. The supervisor (audit P1-5) catches a panicking
            // `periodic_flush_check` — e.g. a poisoned-lock `unwrap` — logs
            // it and retries with backoff instead of leaving periodic
            // sealing silently dead until process restart.
            crate::common::thread_supervisor::sleep_interruptibly(
                &body_stop,
                Duration::from_secs(FLUSH_CHECK_INTERVAL_SECS),
            );
            if body_stop.load(Ordering::Acquire) {
                return;
            }
            if paused.load(Ordering::Acquire) {
                tracing::debug!("flush thread paused, skipping periodic check");
                return;
            }
            if let Err(e) = mgr_clone.periodic_flush_check() {
                tracing::warn!(error = %e, "periodic flush check failed");
            }
        };
        // The supervisor shares `flush_stop`, so `SegmentManager::shutdown`
        // stops the loop exactly as before supervision; the returned handle
        // detaches (dropped here), matching the previous discarded
        // JoinHandle. Pause/resume semantics are unchanged: the flag is
        // re-read at the top of every round.
        let _ = crate::common::thread_supervisor::spawn_supervised_with_stop(
            "taibai-flush",
            stop,
            body,
        );
    }

    pub fn shutdown(&self) {
        self.flush_stop.store(true, Ordering::Release);
        if let Err(e) = self.flush_all_active() {
            tracing::warn!(error = %e, "failed to flush all active segments during shutdown");
        }
    }

    pub fn pause_flush(&self) {
        self.flush_paused.store(true, Ordering::Release);
        tracing::info!("flush thread paused");
    }

    pub fn resume_flush(&self) {
        self.flush_paused.store(false, Ordering::Release);
        tracing::info!("flush thread resumed");
    }

    pub fn alloc_txn_id(&self) -> u64 {
        self.next_txn_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn table_dir(&self, db: &str, table: &str) -> PathBuf {
        self.data_dir.join(db).join(table)
    }

    fn flush_epoch_file_path(&self, db: &str, table: &str) -> PathBuf {
        self.data_dir
            .join("meta")
            .join("flush_epochs")
            .join(format!(
                "{}--{}.epoch",
                sanitize_component(db),
                sanitize_component(table)
            ))
    }

    /// Current memtable-flush epoch for a table. Lazily restored from the
    /// on-disk marker so epochs survive restarts.
    pub fn memtable_flush_epoch(&self, db: &str, table: &str) -> u64 {
        let key = table_key(db, table);
        if let Some(epoch) = self.flush_epochs.read().unwrap().get(&key) {
            return *epoch;
        }
        let epoch = read_flush_epoch_file(&self.flush_epoch_file_path(db, table));
        self.flush_epochs.write().unwrap().insert(key, epoch);
        epoch
    }

    /// Bump the segment-content epoch: rows reached segments for this table
    /// outside a primitive that already bumps (`replace_segments_with_tmp`
    /// and `rewrite_delete_footer` bump on their own; direct appends, flush
    /// installs, and removal-only paths do not). Unique index snapshots
    /// stamped with the previous epoch are potentially incomplete and must
    /// be refreshed before probing.
    ///
    /// The global epoch lock only covers the in-memory bump — the file write
    /// runs outside it, serialized per table through a stripe lock — so one
    /// table's `fsync` no longer blocks every other table's epoch reads.
    pub fn note_segments_changed(&self, db: &str, table: &str) {
        let key = table_key(db, table);
        let path = self.flush_epoch_file_path(db, table);
        {
            let mut epochs = self.flush_epochs.write().unwrap();
            let current = epochs
                .get(&key)
                .copied()
                .unwrap_or_else(|| read_flush_epoch_file(&path));
            let next = current.saturating_add(1);
            epochs.insert(key.clone(), next);
        }
        self.persist_flush_epoch(&key, &path);
    }

    /// Persist the table's epoch file outside the global epoch lock.
    ///
    /// Same-table persistence is serialized by a stripe mutex, and the value
    /// written is re-read from memory INSIDE that mutex, so a concurrent
    /// newer bump always wins and the file never regresses (a bump's own
    /// value may be superseded before it reaches disk — persisting the newer
    /// one implies it). Losing the very last persistence to a crash is
    /// acceptable by design: restart restores the epoch from the file, the
    /// only lost value is the in-memory maximum, and the sole consequence is
    /// one extra index-snapshot invalidation after the next write.
    fn persist_flush_epoch(&self, key: &str, path: &Path) {
        let _stripe = flush_epoch_persist_lock(key)
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let value = self
            .flush_epochs
            .read()
            .unwrap()
            .get(key)
            .copied()
            .unwrap_or_else(|| read_flush_epoch_file(path));
        if let Some(parent) = path.parent() {
            // tmp+rename: a torn in-place overwrite of the epoch file made
            // it fall back to 0 on read, wrongly marking index snapshots as
            // stale (or fresh) after a crash.
            let tmp = path.with_extension("epoch.tmp");
            if let Err(error) = std::fs::create_dir_all(parent).and_then(|_| {
                std::fs::write(&tmp, value.to_string())?;
                std::fs::rename(&tmp, path)
            }) {
                let _ = std::fs::remove_file(&tmp);
                tracing::error!(
                    key,
                    error = %error,
                    "failed to persist memtable flush epoch; in-memory epoch still advanced"
                );
            }
        }
    }

    /// Bump the content epoch for the table owning `path`, derived from the
    /// `<data_dir>/<db>/<table>/` layout. Used by the segment-change
    /// primitives so every content change bumps exactly where it lands; a
    /// path outside a table dir (scratch files) logs and skips.
    fn bump_flush_epoch_for_segment(&self, path: &Path) {
        let Some(table_dir) = path.parent() else {
            return;
        };
        let (db, table) = match self.db_table_for_segment_path(table_dir) {
            Ok(names) => names,
            Err(error) => {
                tracing::debug!(
                    path = %path.display(),
                    error = %error,
                    "cannot resolve table for content-epoch bump"
                );
                return;
            }
        };
        self.note_segments_changed(&db, &table);
    }

    fn db_table_for_segment_path(&self, table_dir: &Path) -> Result<(String, String)> {
        let relative = table_dir.strip_prefix(&self.data_dir).map_err(|_| {
            TaibaiError::Storage(format!(
                "table dir '{}' is outside data dir '{}'",
                table_dir.display(),
                self.data_dir.display()
            ))
        })?;
        let mut components = relative.components();
        let db = components
            .next()
            .ok_or_else(|| TaibaiError::Storage("table dir is missing database name".into()))?;
        let table = components
            .next()
            .ok_or_else(|| TaibaiError::Storage("table dir is missing table name".into()))?;
        Ok((
            db.as_os_str().to_string_lossy().into_owned(),
            table.as_os_str().to_string_lossy().into_owned(),
        ))
    }

    /// Run `f` while holding the table's flush-visibility read lock. Scan and
    /// count paths use this so a concurrent memtable flush cannot expose the
    /// same rows via both a segment and the still-readable memtable.
    pub fn with_table_flush_read_lock<T>(
        &self,
        db: &str,
        table: &str,
        f: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let key = table_key(db, table);
        let state = self.get_or_create_state(&key);
        let _guard = state.flush_visibility.read().unwrap();
        let _segments =
            crate::storage::segment::snapshot::pin_directory(&self.data_dir.join(db).join(table));
        f()
    }

    /// Run `f` while holding the table's flush-visibility write lock. The
    /// memtable flush transition (rows become segment-visible, then the
    /// memtable is retired) runs under this so readers observe either the
    /// memtable or the segment, never both.
    pub(crate) fn with_flush_transition<T>(
        &self,
        db: &str,
        table: &str,
        f: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let key = table_key(db, table);
        let state = self.get_or_create_state(&key);
        let _guard = state.flush_visibility.write().unwrap();
        f()
    }

    pub(super) fn get_or_create_state(&self, key: &str) -> Arc<TableSegmentState> {
        {
            let tables = self.tables.read().unwrap();
            if let Some(state) = tables.get(key) {
                return Arc::clone(state);
            }
        }
        let mut tables = self.tables.write().unwrap();
        tables
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(TableSegmentState::new(0)))
            .clone()
    }

    /// Refresh the per-table zstd level override used by storage-internal
    /// writers (memtable flush, recovery, direct bulk). Called from DDL and
    /// the engine write paths that hold fresh `TableMeta`.
    pub fn set_table_compression_level(&self, db: &str, table: &str, level: Option<i32>) {
        let key = table_key(db, table);
        let state = self.get_or_create_state(&key);
        state.set_compression_level_override(level);
    }

    /// Refresh the table's cluster-key column names, used by the memtable
    /// flush to sort merged row groups. Called from DDL and the engine write
    /// paths that hold fresh `TableMeta`, alongside the compression override.
    pub fn set_table_cluster_key(&self, db: &str, table: &str, keys: &[String]) {
        let key = table_key(db, table);
        let state = self.get_or_create_state(&key);
        state.set_cluster_key(keys);
    }

    /// Refresh both storage-side writer hints (compression level, cluster
    /// key) from the current catalog metadata. Called from DDL and engine
    /// write paths before any append/flush can create a writer.
    pub fn set_table_write_hints(
        &self,
        db: &str,
        table: &str,
        table_meta: &crate::storage::catalog::schema::TableMeta,
    ) {
        self.set_table_compression_level(db, table, table_meta.compression_level);
        self.set_table_cluster_key(db, table, &table_meta.cluster_key);
    }

    pub(crate) fn table_cluster_key(&self, db: &str, table: &str) -> Vec<String> {
        let key = table_key(db, table);
        let tables = self.tables.read().unwrap();
        tables
            .get(&key)
            .map(|state| state.cluster_key())
            .unwrap_or_default()
    }

    /// Effective level for the table right now: its DDL override, or the
    /// global configured level when unset. Test-only observation point —
    /// production writers resolve through `table_compression_level_for_path`.
    #[cfg(test)]
    pub(crate) fn table_compression_level(&self, db: &str, table: &str) -> i32 {
        let key = table_key(db, table);
        let tables = self.tables.read().unwrap();
        let override_level = tables
            .get(&key)
            .and_then(|state| state.compression_level_override());
        crate::storage::segment_manager::config::resolve_compression_level(override_level)
    }

    /// Same resolution, keyed by any path inside the table directory (a
    /// segment file or the dir itself). Used by writers that only carry a
    /// path, e.g. recovery and standalone tail-flush segments.
    pub(super) fn table_compression_level_for_path(&self, path: &Path) -> Result<i32> {
        let key = self.table_state_key_from_dir(path)?;
        let tables = self.tables.read().unwrap();
        let override_level = tables
            .get(&key)
            .and_then(|state| state.compression_level_override());
        Ok(crate::storage::segment_manager::config::resolve_compression_level(override_level))
    }

    fn table_state_key_from_dir(&self, table_dir: &Path) -> Result<String> {
        let relative = table_dir.strip_prefix(&self.data_dir).map_err(|_| {
            TaibaiError::Storage(format!(
                "table dir '{}' is outside data dir '{}'",
                table_dir.display(),
                self.data_dir.display()
            ))
        })?;

        let mut components = relative.components();
        let db = components
            .next()
            .ok_or_else(|| TaibaiError::Storage("table dir is missing database name".into()))?;
        let table = components
            .next()
            .ok_or_else(|| TaibaiError::Storage("table dir is missing table name".into()))?;

        Ok(table_key(
            &db.as_os_str().to_string_lossy(),
            &table.as_os_str().to_string_lossy(),
        ))
    }

    fn get_or_create_state_for_table_dir(
        &self,
        table_dir: &Path,
    ) -> Result<Arc<TableSegmentState>> {
        let key = self.table_state_key_from_dir(table_dir)?;
        Ok(self.get_or_create_state(&key))
    }

    pub fn discover_segments(table_dir: &Path) -> Result<Vec<PathBuf>> {
        store::discover_segments(table_dir)
    }

    pub fn discover_inactive_segments(
        &self,
        db: &str,
        table: &str,
        table_dir: &Path,
    ) -> Result<Vec<PathBuf>> {
        let segments = Self::discover_segments(table_dir)?;
        let key = table_key(db, table);
        let (active_paths, sealing_paths) = {
            let tables = self.tables.read().unwrap();
            tables
                .get(&key)
                .map(|state| {
                    let active_guard = state.active_segments.lock().unwrap();
                    let active = active_guard
                        .values()
                        .map(|segment| segment.path.clone())
                        .collect::<HashSet<_>>();
                    (active, state.sealing_paths())
                })
                .unwrap_or_default()
        };

        if active_paths.is_empty() && sealing_paths.is_empty() {
            return Ok(segments);
        }

        Ok(segments
            .into_iter()
            .filter(|path| !active_paths.contains(path) && !sealing_paths.contains(path))
            .collect())
    }

    /// 影子清单：把「当前已封存段」与清单求差，有变化就记一笔提交。
    /// 默认关闭（见 `manifest::shadow::ENABLE_ENV`）；任何失败只告警，
    /// 绝不影响写入。
    pub(crate) fn shadow_sync_sealed(&self, table_dir: &Path) {
        if !crate::storage::manifest::shadow::enabled() {
            return;
        }
        let identities = match self.sealed_identities(table_dir) {
            Ok(identities) => identities,
            Err(error) => {
                tracing::warn!(
                    table_dir = %table_dir.display(),
                    %error,
                    "manifest shadow: sealed scan failed"
                );
                return;
            }
        };
        let result = crate::storage::manifest::shadow::sync(table_dir, &identities);
        if let Err(error) = result {
            tracing::warn!(
                table_dir = %table_dir.display(),
                %error,
                "manifest shadow: commit failed"
            );
            self.disable_manifest_reads(table_dir);
        }
    }

    /// 扫描读路径的段快照：
    /// - 清单读未启用 → 目录发现（原行为）。
    /// - 清单可用 → 已封存段取清单，活动段/封存中段取内存状态。
    /// - bootstrap 失败、表里有旧段（无段 ID）、或提交失败 → 退回目录发现。
    pub fn snapshot_visible_segments(
        &self,
        table_dir: &Path,
    ) -> Result<std::sync::Arc<crate::storage::segment::snapshot::SegmentSnapshot>> {
        use crate::storage::segment::snapshot;
        match self.visible_segment_paths(table_dir)? {
            Some(paths) => snapshot::snapshot_with_paths(table_dir, paths),
            None => snapshot::snapshot_segments(table_dir),
        }
    }

    /// 清单可用时的可见段路径：已封存段（清单）∪ 内存活动段 ∪ 封存中段。
    /// 返回 `None` 表示该表此刻不能由清单表示（未启用、未 bootstrap、旧段、
    /// 提交失败），调用方应退回目录发现。
    ///
    /// 写入与压缩决策也走这里：清单驱动后，段枚举不再每语句扫一遍目录。
    pub fn visible_segment_paths(&self, table_dir: &Path) -> Result<Option<Vec<PathBuf>>> {
        if !crate::storage::manifest::shadow::reads_enabled() {
            return Ok(None);
        }
        let Ok(state) = self.get_or_create_state_for_table_dir(table_dir) else {
            return Ok(None);
        };
        match state.manifest_reads_state() {
            0 => {
                if !self.bootstrap_manifest_reads(table_dir, &state) {
                    return Ok(None);
                }
            }
            2 => return Ok(None),
            _ => {}
        }
        let sealed = match crate::storage::manifest::shadow::sealed_paths(table_dir) {
            Ok(Some(paths)) => paths,
            _ => return Ok(None),
        };
        let mut paths = sealed;
        {
            let active = state.active_segments.lock().unwrap();
            paths.extend(active.values().map(|writer| writer.path.clone()));
        }
        paths.extend(state.sealing_paths());
        paths.retain(|path| path.exists());
        paths.sort();
        paths.dedup();
        Ok(Some(paths))
    }

    /// 决策用的段枚举：清单可用时按可见段集合，否则目录发现。语义与
    /// `store::discover_segments` 对齐（含活动/封存中段），只是不再扫目录。
    pub fn discover_visible_segments(&self, table_dir: &Path) -> Result<Vec<PathBuf>> {
        match self.visible_segment_paths(table_dir)? {
            Some(paths) => Ok(paths),
            None => store::discover_segments(table_dir),
        }
    }

    /// 读路径首次启用时与目录对账一次：有旧段（无段 ID）说明清单表示不了
    /// 全部段，退回目录发现；否则用一次全量 `sync` 把清单对齐到磁盘已封存
    /// 段集合，之后读路径只看清单 + 内存活动段。
    fn bootstrap_manifest_reads(
        &self,
        table_dir: &Path,
        state: &std::sync::Arc<TableSegmentState>,
    ) -> bool {
        // 持久日志优先：提交在发布前已 fsync 并写了持久标记，重放结果就是
        // 可见段集合，不必再扫一遍目录。
        match crate::storage::manifest::shadow::replay_ready(table_dir) {
            Ok(true) => {
                crate::storage::manifest::shadow::trust_replayed(table_dir);
                state.set_manifest_reads_state(1);
                return true;
            }
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(
                    table_dir = %table_dir.display(),
                    %error,
                    "manifest reads: log replay failed, falling back to directory bootstrap"
                );
            }
        }
        crate::storage::manifest::shadow::note_directory_bootstrap();
        let paths = match store::discover_segments(table_dir) {
            Ok(paths) => paths,
            Err(error) => {
                tracing::warn!(
                    table_dir = %table_dir.display(),
                    %error,
                    "manifest reads: discovery failed, falling back to directory"
                );
                state.set_manifest_reads_state(2);
                return false;
            }
        };
        for path in &paths {
            match crate::storage::manifest::shadow::read_segment_id(path) {
                Ok(id) if id.is_nil() => {
                    // 旧段没有稳定段 ID，清单无法表示；这表退回目录发现。
                    state.set_manifest_reads_state(2);
                    return false;
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(
                        path = %path.display(),
                        %error,
                        "manifest reads: header read failed, falling back to directory"
                    );
                    state.set_manifest_reads_state(2);
                    return false;
                }
            }
        }
        let identities = match self.sealed_identities(table_dir) {
            Ok(identities) => identities,
            Err(error) => {
                tracing::warn!(
                    table_dir = %table_dir.display(),
                    %error,
                    "manifest reads: sealed scan failed, falling back to directory"
                );
                state.set_manifest_reads_state(2);
                return false;
            }
        };
        if let Err(error) = crate::storage::manifest::shadow::sync(table_dir, &identities) {
            tracing::warn!(
                table_dir = %table_dir.display(),
                %error,
                "manifest reads: bootstrap commit failed, falling back to directory"
            );
            state.set_manifest_reads_state(2);
            return false;
        }
        state.set_manifest_reads_state(1);
        true
    }

    fn state_for_dir(
        &self,
        table_dir: &Path,
    ) -> Option<std::sync::Arc<TableSegmentState>> {
        let key = self.table_state_key_from_dir(table_dir).ok()?;
        self.tables.read().unwrap().get(&key).cloned()
    }

    fn disable_manifest_reads(&self, table_dir: &Path) {
        if !crate::storage::manifest::shadow::reads_enabled() {
            return;
        }
        crate::storage::manifest::shadow::disable_reads(table_dir);
        if let Some(state) = self.state_for_dir(table_dir) {
            state.set_manifest_reads_state(2);
        }
    }

    /// 把一个刚封存的段显式记入清单。调用点在它离开活动/封存中集合之前，
    /// 读路径因此不会出现「两边都不认」的空窗。失败即退回目录发现。
    pub(crate) fn shadow_add_sealed_path(&self, table_dir: &Path, path: &Path) {
        use crate::storage::manifest::shadow;
        if !shadow::enabled() {
            return;
        }
        match shadow::read_segment_id(path) {
            Ok(id) if !id.is_nil() => {
                let identity = shadow::Identity {
                    id,
                    path: path.to_path_buf(),
                };
                if let Err(error) = shadow::add_sealed(table_dir, std::slice::from_ref(&identity)) {
                    tracing::warn!(
                        table_dir = %table_dir.display(),
                        path = %path.display(),
                        %error,
                        "manifest shadow: explicit sealed add failed"
                    );
                    self.disable_manifest_reads(table_dir);
                }
            }
            Ok(_) => self.disable_manifest_reads(table_dir),
            Err(error) => {
                tracing::warn!(
                    path = %path.display(),
                    %error,
                    "manifest shadow: sealed header read failed"
                );
                self.disable_manifest_reads(table_dir);
            }
        }
    }

    /// 一次删除语句发布后，把变化段的删除数并入影子清单的提交。只动已在清单
    /// 里的段（已封存）；活动段跳过，封存时由 `shadow_sync_sealed` 以 footer
    /// 的当前删除数为种子。非持久、失败不影响语句结果——影子阶段对齐靠对账。
    fn shadow_record_deletes(
        &self,
        any_target: &Path,
        changes: &[crate::storage::manifest::DeleteChange],
        bitmaps: &[(PathBuf, Vec<u8>, u64)],
    ) {
        if (changes.is_empty() && bitmaps.is_empty())
            || !crate::storage::manifest::shadow::enabled()
        {
            return;
        }
        let Some(table_dir) = any_target.parent() else {
            return;
        };
        if let Err(error) =
            crate::storage::manifest::shadow::record_deleted(table_dir, changes, bitmaps)
        {
            tracing::warn!(
                table_dir = %table_dir.display(),
                %error,
                "manifest shadow: delete commit failed"
            );
            self.disable_manifest_reads(table_dir);
        }
    }

    /// 把段删除位图搭到一条空清单提交上发布（复制主库的删除状态出口）。
    /// 备机按版本顺序重放：段已落地就地发布删除向量，未落地先排队。
    pub(crate) fn shadow_carry_bitmap(&self, path: &Path, bitmap: &[u8], deleted_count: u64) {
        use crate::storage::manifest::shadow;
        let Some(table_dir) = path.parent() else {
            return;
        };
        if !shadow::enabled() {
            return;
        }
        let bitmaps = [(path.to_path_buf(), bitmap.to_vec(), deleted_count)];
        if let Err(error) = shadow::carry_sidecars(table_dir, &bitmaps, &[]) {
            tracing::warn!(
                table_dir = %table_dir.display(),
                path = %path.display(),
                %error,
                "manifest shadow: bitmap carrier commit failed"
            );
            self.disable_manifest_reads(table_dir);
        }
    }

    /// 把「这些 memtable 的行已落进该段」告诉备机：备机据此清掉对应
    /// tail 并退役复制的 memtable，避免重启时同一批行被重放两遍。
    pub(crate) fn shadow_carry_flushed_memtables(
        &self,
        table_dir: &Path,
        db: &str,
        table: &str,
        partition_key: &str,
        new_segment: Option<&str>,
        memtables: &[uuid::Uuid],
    ) {
        use crate::storage::manifest::shadow;
        if memtables.is_empty() || !shadow::enabled() {
            return;
        }
        let segment = match new_segment {
            Some(name) => name.to_string(),
            None => match self.active_segment_name_for(db, table, partition_key) {
                Some(name) => name,
                None => return,
            },
        };
        let retirements: Vec<(uuid::Uuid, String)> =
            memtables.iter().map(|id| (*id, segment.clone())).collect();
        if let Err(error) = shadow::carry_sidecars(table_dir, &[], &retirements) {
            tracing::warn!(
                table_dir = %table_dir.display(),
                %error,
                "manifest shadow: retirement carrier commit failed"
            );
            self.disable_manifest_reads(table_dir);
        }
    }

    /// 磁盘上已封存段的身份：存在、且不在活动/封存中集合里。段头只读 32
    /// 字节取段 ID；没有 ID 的旧段暂不纳入影子清单。
    fn sealed_identities(
        &self,
        table_dir: &Path,
    ) -> Result<Vec<crate::storage::manifest::shadow::Identity>> {
        let paths = store::discover_segments(table_dir)?;
        let (active, sealing) = match self.table_state_key_from_dir(table_dir) {
            Ok(key) => {
                let tables = self.tables.read().unwrap();
                match tables.get(&key) {
                    Some(state) => {
                        let active = state
                            .active_segments
                            .lock()
                            .unwrap()
                            .values()
                            .map(|segment| segment.path.clone())
                            .collect::<HashSet<_>>();
                        (active, state.sealing_paths())
                    }
                    None => (HashSet::new(), HashSet::new()),
                }
            }
            Err(_) => (HashSet::new(), HashSet::new()),
        };

        let mut identities = Vec::new();
        for path in paths {
            if active.contains(&path) || sealing.contains(&path) {
                continue;
            }
            match crate::storage::manifest::shadow::read_segment_id(&path) {
                Ok(id) if !id.is_nil() => identities.push(
                    crate::storage::manifest::shadow::Identity { id, path },
                ),
                Ok(_) => {
                    // 清单驱动读路径下，无法定址的旧段必须让读退回目录发现，
                    // 否则 sync 会把该段视为「磁盘上已不存在」而退役，数据丢失。
                    if crate::storage::manifest::shadow::reads_enabled() {
                        return Err(TaibaiError::Storage(format!(
                            "segment without id under manifest reads: {}",
                            path.display()
                        )));
                    }
                }
                Err(error) => {
                    if crate::storage::manifest::shadow::reads_enabled() {
                        return Err(error);
                    }
                    tracing::debug!(
                        path = %path.display(),
                        %error,
                        "manifest shadow: segment header read skipped"
                    );
                }
            }
        }
        Ok(identities)
    }

    /// 影子对账：清单（按日志重放）与当前已封存段比较身份与路径。诊断用，
    /// 只读段头取 ID，不解析 footer。
    pub fn manifest_reconcile(
        &self,
        db: &str,
        table: &str,
    ) -> Result<crate::storage::manifest::ManifestDiff> {
        let table_dir = self.table_dir(db, table);
        let identities = self.sealed_identities(&table_dir)?;
        let records = crate::storage::manifest::read_all(&table_dir)?;
        let manifest = crate::storage::manifest::TableManifest::replay(&records);
        // 对账身份与删除数（不比行数：已封存段可被重新打开追加）。读每个已
        // 封存段的当前删除数，含 footer 位图与删除向量。
        let mut observed = Vec::with_capacity(identities.len());
        for identity in &identities {
            let reader = SegmentReader::open(&identity.path)?;
            observed.push(crate::storage::manifest::Observation {
                id: identity.id,
                path: identity.path.clone(),
                rows: reader.row_count(),
                deleted: reader.deleted_row_count(),
            });
        }
        // 磁盘上仍存在、但此刻不在已封存集合里的段（被重新打开追加的活动段、
        // 正处封存中的段）：不算丢失。
        let other_present = self.all_segment_ids(&table_dir)?;
        Ok(crate::storage::manifest::reconcile_deleted(
            &manifest,
            &observed,
            &other_present,
        ))
    }

    /// 磁盘上全部段文件（含活动段与封存中的段）的稳定段 ID。读不出来的跳过。
    fn all_segment_ids(&self, table_dir: &Path) -> Result<std::collections::BTreeSet<uuid::Uuid>> {
        let mut ids = std::collections::BTreeSet::new();
        for path in store::discover_segments(table_dir)? {
            match crate::storage::manifest::shadow::read_segment_id(&path) {
                Ok(id) if !id.is_nil() => {
                    ids.insert(id);
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::debug!(
                        path = %path.display(),
                        %error,
                        "manifest reconcile: segment header read skipped"
                    );
                }
            }
        }
        Ok(ids)
    }

    pub fn find_unsealed_segment(
        table_dir: &Path,
        min_seal_size: u64,
        exclude: &HashSet<PathBuf>,
    ) -> Result<Option<(PathBuf, Schema, u64)>> {
        let segments = Self::discover_segments(table_dir)?;

        for seg_path in segments.iter().rev() {
            // This search serves the unpartitioned bucket (empty partition
            // key, regular `seg_*.dat` files) and unpartitioned tables.
            // Partition files must be skipped: appending NULL-key rows to a
            // `p<key>_*.dat` segment silently relocates them into a named
            // partition, where filename-based partition pruning then hides
            // them from every range-bounded scan.
            if let Some(name) = seg_path.file_name().and_then(|n| n.to_str()) {
                if crate::storage::partition::is_partition_segment(name) {
                    continue;
                }
            }
            // A path excluded here is mid-seal outside the locks: its footer
            // is about to be finalized by its own seal, so it must never be
            // resumed for append or reported as an append target.
            if exclude.contains(seg_path) {
                continue;
            }
            let file_len = match std::fs::metadata(seg_path) {
                Ok(m) => m.len(),
                Err(_) => continue,
            };

            if file_len < SEGMENT_HEADER_SIZE as u64 {
                continue;
            }

            if let Ok(reader) = SegmentReader::open(seg_path) {
                let seg_size = file_len;
                if seg_size < min_seal_size && reader.row_count() > 0 {
                    return Ok(Some((
                        seg_path.clone(),
                        reader.schema().clone(),
                        reader.row_count(),
                    )));
                }
            }
        }

        Ok(None)
    }

    pub fn next_segment_path(&self, table_dir: &Path, _partition_key: &str) -> Result<PathBuf> {
        loop {
            let state = self.get_or_create_state_for_table_dir(table_dir)?;
            let seq = state.seq.fetch_add(1, Ordering::Relaxed) + 1;
            // A segment path is part of every unique-index location's
            // identity, so the sequence must also clear names whose files
            // were already deleted (compaction cleanup): consult the
            // persistent high-water mark, not just the in-process counter.
            let hwm = store::segment_seq_hwm(table_dir, None);
            if seq <= hwm {
                state.seq.fetch_max(hwm, Ordering::Relaxed);
                continue;
            }
            let path = table_dir.join(store::regular_segment_filename(seq));
            if !path.exists() {
                store::bump_segment_seq_hwm(table_dir, None, seq)?;
                state.publish_maintenance_segment(&path);
                return Ok(path);
            }
            // The in-process counter fell behind the directory — a scan-based
            // allocation (compaction replacement) owns this sequence. Reseed
            // from the on-disk truth and retry; opening with truncate would
            // silently destroy the replacement segment.
            let dir_max = store::max_segment_seq_by_scan(table_dir, None)?.max(hwm);
            tracing::warn!(
                seq,
                dir_max,
                table_dir = %table_dir.display(),
                "segment sequence collision; reseeding counter from directory"
            );
            state.seq.fetch_max(dir_max, Ordering::Relaxed);
        }
    }

    pub fn next_partition_segment_path(
        &self,
        table_dir: &Path,
        partition_key: &str,
    ) -> Result<PathBuf> {
        loop {
            let state = self.get_or_create_state_for_table_dir(table_dir)?;
            let seq = {
                let mut partition_seq = state.partition_seq.lock().unwrap();
                let entry = partition_seq.entry(partition_key.to_string()).or_insert(0);
                *entry += 1;
                *entry
            };
            let hwm = store::segment_seq_hwm(table_dir, Some(partition_key));
            if seq <= hwm {
                let mut partition_seq = state.partition_seq.lock().unwrap();
                if let Some(entry) = partition_seq.get_mut(partition_key) {
                    *entry = (*entry).max(hwm);
                }
                continue;
            }
            let path = table_dir.join(store::partition_segment_filename(partition_key, seq));
            if !path.exists() {
                store::bump_segment_seq_hwm(table_dir, Some(partition_key), seq)?;
                state.publish_maintenance_segment(&path);
                return Ok(path);
            }
            let dir_max = store::max_segment_seq_by_scan(table_dir, Some(partition_key))?
                .max(hwm);
            tracing::warn!(
                seq,
                dir_max,
                partition_key,
                table_dir = %table_dir.display(),
                "partition segment sequence collision; reseeding counter from directory"
            );
            let mut partition_seq = state.partition_seq.lock().unwrap();
            if let Some(entry) = partition_seq.get_mut(partition_key) {
                *entry = (*entry).max(dir_max);
            }
        }
    }

    pub fn next_replacement_segment_path(
        &self,
        table_dir: &Path,
        partition_key: Option<&str>,
    ) -> Result<PathBuf> {
        let path = store::next_segment_path_by_scan(table_dir, partition_key)?;
        // Fold the scan-based allocation back into the in-process counters so
        // `next_segment_path`/`next_partition_segment_path` can never hand out
        // the same sequence again (their `truncate`-on-create would destroy
        // this replacement segment). Failure to sync is non-fatal: the
        // exists-check loop in the counter allocators still self-heals.
        if let Some(name) = path.file_name().and_then(|name| name.to_str()) {
            let seq = match partition_key {
                Some(key) => store::parse_partition_seq(name, key),
                None => store::parse_regular_seq(name),
            };
            if let Some(seq) = seq {
                if let Ok(state) = self.get_or_create_state_for_table_dir(table_dir) {
                    match partition_key {
                        Some(key) => {
                            let mut partition_seq = state.partition_seq.lock().unwrap();
                            if let Some(entry) = partition_seq.get_mut(key) {
                                *entry = (*entry).max(seq);
                            } else {
                                partition_seq.insert(key.to_string(), seq);
                            }
                        }
                        None => {
                            state.seq.fetch_max(seq, Ordering::Relaxed);
                        }
                    }
                }
            }
        }
        if let Ok(state) = self.get_or_create_state_for_table_dir(table_dir) {
            state.publish_maintenance_segment(&path);
        }
        Ok(path)
    }

    pub fn open_reader(&self, path: &Path) -> Result<SegmentReader> {
        if self.requires_owned_reader(path) {
            return self.open_mutable_reader_owned(path);
        }

        match SegmentReader::open(path) {
            Ok(reader) => Ok(reader),
            Err(err) if is_transient_footer_error(&err) => self.open_mutable_reader_owned(path),
            Err(err) => Err(self.quarantine_on_permanent_open_error(path, err)),
        }
    }

    /// A reader-open failure that is NOT transient (footer-in-flux while a
    /// writer holds the segment) and NOT on a mutable segment means the file
    /// is permanently corrupt — e.g. a process died mid-write before the
    /// atomic-publish protocol existed, leaving a torn segment. Quarantine it
    /// by renaming it out of the segment-filename pattern: the bytes stay on
    /// disk for forensics, the rest of the table keeps serving, and the next
    /// discovery simply stops seeing the file. Without this, ONE bad segment
    /// poisoned EVERY query (and DELETE) against the table with opaque
    /// decode errors — the 2026-11-07 `t_theme_snapshot` outage.
    ///
    /// An I/O error is not evidence of corruption: the file being locked by
    /// another program, mid-replacement, or on a late mount says nothing
    /// about its bytes. Quarantining on one took a healthy segment out of
    /// every later query until someone noticed the renamed file, so those
    /// errors are returned as they are and the next open simply retries.
    fn quarantine_on_permanent_open_error(&self, path: &Path, err: TaibaiError) -> TaibaiError {
        if is_transient_footer_error(&err)
            || matches!(err, TaibaiError::Io(_))
            || self.is_mutable_segment_path(path)
        {
            return err;
        }
        let name = path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| "segment".to_string());
        let epoch = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let quarantined = path.with_file_name(format!("{name}.corrupt-{epoch}"));
        match std::fs::rename(path, &quarantined) {
            Ok(()) => {
                tracing::error!(
                    original = %path.display(),
                    quarantined = %quarantined.display(),
                    error = %err,
                    "corrupt segment quarantined; the rest of the table stays readable"
                );
                self.invalidate_reader(path);
            }
            Err(rename_err) => {
                // Cannot move the file aside (locked, permission): keep it so
                // the same precise error surfaces on every attempt.
                tracing::error!(
                    file = %path.display(),
                    error = %err,
                    rename_error = %rename_err,
                    "corrupt segment could not be quarantined"
                );
            }
        }
        err
    }

    pub fn open_reader_cached(&self, path: &Path) -> Result<Arc<SegmentReader>> {
        // Active writers can change their data and sidecar footer at any time,
        // but between writes the published state is stable. Reopening a large
        // active segment costs a full footer/sidecar parse per query, which
        // dominated read latency on write-heavy tables, so reuse the last
        // opened reader while the writer has nothing pending. Any append
        // falls back to the reopen path, whose `open_mutable_reader_owned`
        // also publishes a dirty footer first (preserving old semantics).
        if self.is_mutable_segment_path(path) {
            let cached = self
                .mutable_reader_cache
                .lock()
                .unwrap()
                .get(path)
                .map(|(reader, _)| reader.clone());
            if let Some(reader) = cached {
                if !self.mutable_segment_has_pending_writes(path) {
                    if reader.deletion_is_current() {
                        return Ok(reader);
                    }
                    // The file did not change; only the delete state may
                    // have, and then the sibling view carries the new one —
                    // unless this is a legacy view: it still holds the all-zero
                    // id from before the file was stamped, so it is dropped
                    // and the reopen below reads the real id.
                    if !reader.segment_id().is_nil() {
                        return Ok(std::sync::Arc::new(reader.with_current_deletion_vector()));
                    }
                    self.mutable_reader_cache.lock().unwrap().remove(path);
                }
            }
            self.invalidate_reader(path);
            let reader = std::sync::Arc::new(self.open_mutable_reader_owned(path)?);
            let charged_bytes = std::fs::metadata(path).map(|meta| meta.len()).unwrap_or(0);
            let mut cache = self.mutable_reader_cache.lock().unwrap();
            // Evict single entries instead of clearing the whole cache: a full
            // clear made every other active segment's next read pay a full
            // reopen + footer parse at once. The victim is the first entry in
            // iteration order — cache correctness never depended on the
            // choice: `invalidate_reader` evicts on every visibility change
            // regardless. Both ceilings apply: the entry count (4x the reader
            // cache capacity) and the byte budget
            // (`storage.mutable_reader_cache_mb`), because entries are full
            // heap copies of up to `min_segment_seal_size` each.
            if !reader.deletion_is_current() {
                return Ok(reader);
            }
            let entry_capacity = reader_cache_capacity().max(1) * 4;
            let budget = crate::common::config::mutable_reader_cache_budget_bytes();
            while mutable_cache_needs_eviction(
                cache.len(),
                mutable_cache_used_bytes(&cache),
                charged_bytes,
                entry_capacity,
                budget,
            ) {
                match cache.keys().next().cloned() {
                    Some(victim) => {
                        cache.remove(&victim);
                    }
                    None => break,
                }
            }
            cache.insert(path.to_path_buf(), (reader.clone(), charged_bytes));
            return Ok(reader);
        }

        {
            let mut cache = self.reader_cache.lock().unwrap();
            if let Some(reader) = cache.get(path) {
                if reader.deletion_is_current() {
                    return Ok(reader);
                }
                if reader.segment_id().is_nil() {
                    // A legacy view from before the file was stamped: the id
                    // it holds is void, there is nothing to swap. The reopen
                    // below reads the real one.
                    cache.invalidate(path);
                } else {
                    // The file did not change; a newer deletion vector did.
                    // Swap the cached reader for its sibling instead of
                    // re-reading.
                    cache.replace(path, SegmentReader::with_current_deletion_vector);
                    if let Some(reader) = cache.get(path) {
                        return Ok(reader);
                    }
                }
            }
        }

        // The reader cache is bounded by BYTES, not entry count: owned
        // readers hold a full heap copy of the file, so before a5b116b's
        // smaller replacement segments the count-bounded cache could retain
        // `capacity` copies of up to ~255 MB each. Charge each entry by its
        // real footprint — file length for owned readers, a small fixed
        // constant for mmap readers (whose mapping lives in the page cache).
        let (reader, owned) = if self.requires_owned_reader(path) {
            match SegmentReader::open_owned(path) {
                Ok(reader) => (reader, true),
                Err(err) if is_transient_footer_error(&err) => {
                    (self.open_mutable_reader_owned(path)?, true)
                }
                Err(err) => return Err(self.quarantine_on_permanent_open_error(path, err)),
            }
        } else {
            match SegmentReader::open(path) {
                Ok(reader) => (reader, false),
                Err(err) if is_transient_footer_error(&err) => {
                    (self.open_mutable_reader_owned(path)?, true)
                }
                Err(err) => return Err(self.quarantine_on_permanent_open_error(path, err)),
            }
        };
        // Charge the parsed footer on BOTH paths. An mmap reader keeps its
        // column payload in the page cache, but its footer is a heap object
        // graph — ~68 MiB for a 2 GiB segment with 28k row groups. The old
        // flat 256 KiB charge for mmap readers is how a nominal 256 MiB
        // budget became effectively unbounded.
        let footer_bytes = reader.footer_heap_bytes();
        let cost_bytes = if owned {
            footer_bytes
                + std::fs::metadata(path)
                    .map(|meta| meta.len())
                    .unwrap_or(reader_cache::AVG_READER_COST_BYTES)
        } else {
            footer_bytes
        };
        // 打开期间发布过别的删除向量的，这个视图钉的是旧向量：交给调用方，不进缓存。
        if !reader.deletion_is_current() {
            return Ok(Arc::new(reader));
        }
        Ok(self
            .reader_cache
            .lock()
            .unwrap()
            .put(path.to_path_buf(), reader, cost_bytes))
    }

    /// True when the active segment for `path` has appended rows that are not
    /// part of its published footer yet (dirty meta, append buffer, or
    /// row groups written without a footer publish). While this is false, a
    /// cached mutable reader exposes exactly the state a fresh open would.
    fn mutable_segment_has_pending_writes(&self, path: &Path) -> bool {
        let Some(state) = self.state_for_segment_path(path) else {
            return true;
        };
        let active_guard = state.active_segments.lock().unwrap();
        for segment in active_guard.values() {
            if same_segment_path(&segment.path, path) {
                return segment.dirty_meta
                    || segment.buffered_rows > 0
                    || segment.unpublished_row_count() > 0;
            }
        }
        true
    }

    /// Row groups of `path` that a reader opening it right now would see.
    ///
    /// A scan pins this count under the table flush read lock and refuses to
    /// read row groups beyond it. The ceiling matters because a segment can
    /// gain row groups after the snapshot: an active segment republishes its
    /// footer on every append, and an unsealed segment that no writer owns yet
    /// can still be adopted by the next flush (`find_unsealed_segment`). Those
    /// appended rows come from a memtable that is already part of the same
    /// snapshot, so reading them from the segment as well would return them
    /// twice. For a sealed segment the count is immutable and the ceiling is a
    /// no-op.
    ///
    /// `None` means the count could not be established (unreadable footer);
    /// callers then keep the historic unbounded behaviour.
    pub fn snapshot_row_group_bound(&self, path: &Path) -> Option<usize> {
        // Covers both sealed segments (cached footer, immutable — the ceiling
        // is a no-op) and unsealed segments no writer owns yet, which can
        // still be adopted by the next flush (`find_unsealed_segment`).
        if let Ok(Some(meta)) = self.segment_meta(path) {
            return Some(meta.row_group_count());
        }
        // A writer owns this segment: freeze the row-group set it holds now.
        if let Some(state) = self.state_for_segment_path(path) {
            let active_guard = state.active_segments.lock().unwrap();
            if let Some(segment) = active_guard
                .values()
                .find(|segment| same_segment_path(&segment.path, path))
            {
                return Some(segment.visible_row_group_count());
            }
        }
        crate::storage::segment::meta::read_embedded_segment_meta(path)
            .ok()
            .map(|meta| meta.row_group_count())
    }

    /// Rows written to this table's active segments that a fresh reader
    /// cannot see yet (footer not published / still in the append buffer).
    /// Hot-store reclamation must not count these as persisted.
    pub fn unpublished_active_rows(&self, db: &str, table: &str) -> u64 {
        let state = {
            let tables = self.tables.read().unwrap();
            match tables.get(&table_key(db, table)) {
                Some(state) => state.clone(),
                None => return 0,
            }
        };
        let guard = state.active_segments.lock().unwrap();
        guard.values().map(|seg| seg.unpublished_row_count()).sum()
    }

    pub fn invalidate_reader(&self, path: &Path) {
        self.mutable_reader_cache.lock().unwrap().remove(path);
        self.reader_cache.lock().unwrap().invalidate(path);
        self.segment_meta_cache.lock().unwrap().invalidate(path);
        self.cluster_meta_cache.lock().unwrap().invalidate(path);
        if let Some(state) = self.state_for_segment_path(path) {
            state.bump_maintenance_revision(path);
        }
    }

    pub fn invalidate_readers_under(&self, dir: &Path) {
        self.mutable_reader_cache
            .lock()
            .unwrap()
            .retain(|path, _| !path.starts_with(dir));
        self.reader_cache.lock().unwrap().invalidate_under(dir);
        self.segment_meta_cache
            .lock()
            .unwrap()
            .invalidate_under(dir);
        self.cluster_meta_cache
            .lock()
            .unwrap()
            .invalidate_under(dir);
        if let Ok(key) = self.table_state_key_from_dir(dir) {
            let state = self.tables.read().unwrap().get(&key).cloned();
            if let Some(state) = state {
                let paths = state
                    .maintenance_entries
                    .lock()
                    .unwrap()
                    .keys()
                    .filter(|path| path.starts_with(dir))
                    .cloned()
                    .collect::<Vec<_>>();
                for path in paths {
                    state.bump_maintenance_revision(&path);
                }
            }
        }
    }

    /// `(entries, charged heap bytes, budget bytes)` of the sealed-segment
    /// reader cache, for `SHOW MEMORY`.
    pub fn reader_cache_stats(&self) -> (usize, u64, u64) {
        self.reader_cache.lock().unwrap().stats()
    }

    /// `(entries, charged heap bytes, budget bytes)` of the mutable-segment
    /// reader cache. Each entry is a full heap copy of an active segment
    /// file, so both ceilings apply: the entry count (4x the reader cache
    /// capacity) and `storage.mutable_reader_cache_mb`.
    pub fn mutable_reader_cache_stats(&self) -> (usize, u64) {
        let cache = self.mutable_reader_cache.lock().unwrap();
        (
            cache.len(),
            cache.values().map(|(_, charged)| *charged).sum(),
        )
    }

    /// `(entries, charged heap bytes, budget bytes)` of the parsed
    /// segment-metadata cache, for `SHOW MEMORY`. This is the cache that used
    /// to be entry-counted and invisible: it held one parsed footer per
    /// scanned segment — tens of MiB each — and grew to the whole RSS
    /// without appearing in any memory report.
    pub fn segment_meta_cache_stats(&self) -> (usize, u64, u64) {
        self.segment_meta_cache.lock().unwrap().stats()
    }

    /// Read-side metadata cache for a sealed segment's cluster-key column zone map.
    ///
    /// Returns the cached zone map for the catalog column `col_idx` (resolved
    /// against `table_schema`) in `path`, deriving and caching it on first
    /// access. Returns `None` when the segment has no usable bounds for the
    /// column (empty/null) or the footer predates the column. Mutable
    /// (unsealed) segments are never cached because their footer can still
    /// change. The cache shares the reader-cache invalidation lifecycle, so
    /// compaction/seal/delete automatically clears stale entries.
    pub fn cluster_zone_map_cached(
        &self,
        path: &Path,
        table_schema: &crate::types::batch::Schema,
        col_idx: usize,
    ) -> Option<crate::storage::partition::pruning::ZoneMap> {
        // Resolve the catalog column to the footer index BY NAME. Positional
        // use of the catalog index reads the wrong physical column once a
        // DROP/RENAME COLUMN shifts catalog indices while sealed footers
        // keep their layout — pruning then skips segments that hold matching
        // rows. The footer index also keys the cache: for a fixed segment
        // file it identifies the physical column, so post-DDL lookups land
        // on a fresh key instead of a stale entry.
        let footer_idx = self.resolve_footer_column_index(path, table_schema, col_idx)?;
        if self.is_mutable_segment_path(path) {
            return self.derive_cluster_zone_map(path, footer_idx);
        }

        if let Some(cached) = self
            .cluster_meta_cache
            .lock()
            .unwrap()
            .get(path, footer_idx)
        {
            return cached;
        }

        let derived = self.derive_cluster_zone_map(path, footer_idx);
        self.cluster_meta_cache.lock().unwrap().put(
            path.to_path_buf(),
            footer_idx,
            derived.clone(),
        );
        derived
    }

    /// Translate a catalog column index into the segment's footer index by
    /// name (current name first, then the column's historical names), so
    /// positional metadata access below lands on the right physical column.
    fn resolve_footer_column_index(
        &self,
        path: &Path,
        table_schema: &crate::types::batch::Schema,
        catalog_idx: usize,
    ) -> Option<usize> {
        let column = table_schema.columns.get(catalog_idx)?;
        if let Some(meta) = self.segment_meta(path).ok().flatten() {
            let mut names = Vec::with_capacity(column.previous_names.len() + 1);
            names.push(column.name.as_str());
            names.extend(column.previous_names.iter().map(String::as_str));
            return names
                .iter()
                .find_map(|name| meta.footer_schema().index_of(name));
        }
        let reader = self.open_reader_cached(path).ok()?;
        let mut names = Vec::with_capacity(column.previous_names.len() + 1);
        names.push(column.name.as_str());
        names.extend(column.previous_names.iter().map(String::as_str));
        names.iter().find_map(|name| reader.schema().index_of(name))
    }

    /// Positional zone-map access in FOOTER space: `footer_idx` must already
    /// have been translated from the catalog index by name (see
    /// [`Self::resolve_footer_column_index`]).
    fn derive_cluster_zone_map(
        &self,
        path: &Path,
        footer_idx: usize,
    ) -> Option<crate::storage::partition::pruning::ZoneMap> {
        if let Some(meta) = self.segment_meta(path).ok().flatten() {
            let zm = meta.footer_zone_maps().get(footer_idx)?;
            if zm.row_count == 0 || zm.min_value.is_null() || zm.max_value.is_null() {
                return None;
            }
            return Some(zm.clone());
        }
        let reader = self.open_reader_cached(path).ok()?;
        let zm = reader.segment_zone_maps().get(footer_idx)?;
        if zm.row_count == 0 || zm.min_value.is_null() || zm.max_value.is_null() {
            return None;
        }
        Some(zm.clone())
    }

    pub fn segment_meta(&self, path: &Path) -> Result<Option<Arc<SegmentMetaSnapshot>>> {
        if self.is_mutable_segment_path(path) {
            return Ok(None);
        }
        {
            let mut cache = self.segment_meta_cache.lock().unwrap();
            if let Some(meta) = cache.get(path) {
                if meta.deletion_is_current(path) {
                    return Ok(Some(meta));
                }
                // 发布和这里的读取撞在了一起，快照没跟上：重读。
                cache.invalidate(path);
            }
        }
        match read_embedded_segment_meta(path) {
            Ok(meta) => {
                // 快照里的删除行数叠着删除向量。读完发现中间发布过的，这份可能已经
                // 旧了：交给调用方用完即弃，不进缓存。
                if !meta.deletion_is_current(path) {
                    return Ok(Some(Arc::new(meta)));
                }
                Ok(Some(
                    self.segment_meta_cache
                        .lock()
                        .unwrap()
                        .put(path.to_path_buf(), meta),
                ))
            }
            Err(_) => Ok(None),
        }
    }

    pub fn remove_segment_file(&self, path: &Path) -> Result<()> {
        // 段头随文件一起消失，ID 要先读出来。
        let segment_id = deletion_vector::segment_id(path).ok();
        self.invalidate_reader(path);
        std::fs::remove_file(path)?;
        remove_sidecar_meta(path)?;
        if let Some(state) = self.state_for_segment_path(path) {
            state.retire_maintenance_segment(path);
        }
        if let (Some(table_dir), Some(id)) = (path.parent(), segment_id) {
            deletion_vector::retire(table_dir, id);
        }
        Ok(())
    }

    /// 段文件的删除向量随段退役。段头已经读不出来的跳过：它的向量会在下一次
    /// 检查点或启动重放时按「文件不在了」出清。
    fn retire_deletion_vectors(table_dir: &Path, paths: &[PathBuf]) {
        for path in paths {
            match deletion_vector::segment_id(path) {
                Ok(id) => deletion_vector::retire(table_dir, id),
                Err(error) => tracing::debug!(
                    segment = %path.display(),
                    error = %error,
                    "segment id unreadable at retirement"
                ),
            }
        }
    }

    pub fn replace_segments_with_tmp(
        &self,
        tmp_path: &Path,
        final_path: &Path,
        old_segments: &[PathBuf],
    ) -> Result<()> {
        let table_dir = final_path
            .parent()
            .ok_or_else(|| TaibaiError::Storage("segment has no parent directory".into()))?;
        crate::storage::segment::snapshot::with_directory(table_dir, |directory| {
            if final_path.exists() {
                return Err(TaibaiError::Storage(format!(
                    "segment target already exists: {}",
                    final_path.display()
                )));
            }

            let final_meta = sidecar_meta_path(final_path);
            if final_meta.exists() {
                return Err(TaibaiError::Storage(format!(
                    "segment meta target already exists: {}",
                    final_meta.display()
                )));
            }
            // Compaction output is sealed and self-contained. Validate its embedded
            // footer before replacing any source segment; no sidecar is required.
            read_embedded_segment_meta(tmp_path)?;

            // Two-phase commit: the journal records which old segments the
            // replacement must retire. A crash between the rename and the old
            // file removals used to leave the new AND old segments on disk, and
            // every scan then counted those rows twice. Startup recovery
            // (`recover_replace_journals`) finishes the retirement.
            let journal = replace_journal_path(final_path);
            write_replace_journal(&journal, old_segments)?;

            if let Err(error) = std::fs::rename(tmp_path, final_path) {
                let _ = std::fs::remove_file(&journal);
                return Err(error.into());
            }
            if let Some(state) = self.state_for_segment_path(final_path) {
                state.publish_maintenance_segment(final_path);
            }
            // Manifest-driven reads: commit "add new, retire old" atomically
            // before the old files can be physically removed below.
            if crate::storage::manifest::shadow::reads_enabled() {
                let new_id = crate::storage::manifest::shadow::read_segment_id(final_path);
                let mut old_known = true;
                let mut old_ids = Vec::with_capacity(old_segments.len());
                for old in old_segments {
                    match crate::storage::manifest::shadow::read_segment_id(old) {
                        Ok(id) if !id.is_nil() => old_ids.push(id),
                        _ => old_known = false,
                    }
                }
                match new_id {
                    Ok(id) if !id.is_nil() && old_known => {
                        let identity = crate::storage::manifest::shadow::Identity {
                            id,
                            path: final_path.to_path_buf(),
                        };
                        if let Err(error) = crate::storage::manifest::shadow::replace_sealed(
                            table_dir,
                            std::slice::from_ref(&identity),
                            &old_ids,
                        ) {
                            tracing::warn!(
                                table_dir = %table_dir.display(),
                                %error,
                                "manifest shadow: replacement commit failed"
                            );
                            self.disable_manifest_reads(table_dir);
                        }
                    }
                    _ => self.disable_manifest_reads(table_dir),
                }
            }
            // The journal now retires the old paths for discovery. Existing
            // leases retain their files; failed physical deletion remains
            // recoverable without exposing duplicate rows to new scans.
            for old_seg in old_segments {
                self.invalidate_reader(old_seg);
                if let Some(state) = self.state_for_segment_path(old_seg) {
                    state.retire_maintenance_segment(old_seg);
                }
            }
            directory.retire(journal, old_segments.to_vec());
            Ok(())
        })?;
        Self::retire_deletion_vectors(table_dir, old_segments);

        let _ = remove_sidecar_meta(tmp_path);
        let _ = self.open_reader_cached(final_path);
        // The replacement changed this table's on-disk content: bump the
        // epoch here so no caller can forget (persisted unique-index
        // snapshots pointing at the old segments must refresh).
        self.bump_flush_epoch_for_segment(final_path);
        self.emit_segments_replaced(final_path, old_segments);
        self.shadow_sync_sealed(table_dir);
        Ok(())
    }

    /// Logical retirement is atomic for discovery; physical deletion waits
    /// for existing scans and can be retried from the durable journal.
    pub(crate) fn retire_segments(&self, table_dir: &Path, paths: &[PathBuf]) -> Result<()> {
        crate::storage::segment::snapshot::with_directory(table_dir, |directory| {
            let journal = table_dir.join(format!("{}.retire", uuid::Uuid::new_v4()));
            write_replace_journal(&journal, paths)?;
            for path in paths {
                self.invalidate_reader(path);
                if let Some(state) = self.state_for_segment_path(path) {
                    state.retire_maintenance_segment(path);
                }
            }
            directory.retire(journal, paths.to_vec());
            Ok(())
        })?;
        Self::retire_deletion_vectors(table_dir, paths);
        self.shadow_sync_sealed(table_dir);
        Ok(())
    }

    /// Publish one statement's deletes. Each target carries the complete
    /// delete state its segment should report afterwards — footer ∪ deletion
    /// vector — exactly what the caller computed from a reader of that
    /// segment plus the rows it matched. All targets belong to one statement
    /// and one table: they switch together or not at all.
    ///
    /// The segment files are not touched. The net change of every target goes
    /// into the table's deletion-vector log as a single durable record, and
    /// only then do the in-memory vectors switch, the cached readers take the
    /// new view and the replication event go out.
    pub fn publish_deletes(
        &self,
        targets: &[DeleteTarget],
        kind: &StatementKind,
    ) -> Result<DeletePublication> {
        // The cached reader supplies the footer's own state, which the vector
        // is layered on — the very reader the caller computed its target
        // from, under the same table lock. On an active segment a cache miss
        // opens through the mutable path, which also lands any footer the
        // writer has not published yet, so row counts are current. A fresh
        // open per target would read every segment below the seal size back
        // into memory on each statement.
        let readers = targets
            .iter()
            .map(|target| self.open_reader_cached(&target.path))
            .collect::<Result<Vec<_>>>()?;
        let states: Vec<SegmentTarget<'_>> = targets
            .iter()
            .zip(&readers)
            .map(|(target, reader)| SegmentTarget {
                path: &target.path,
                footer_bitmap: reader.footer_delete_bitmap(),
                footer_deleted: reader.footer_deleted_row_count(),
                row_count: reader.row_count(),
                target: &target.bitmap,
            })
            .collect();
        let publication = deletion_vector::publish(&states, kind, self.rep_log().is_some())?;
        // 段 ID 用来把删除数记进清单；必须在 reader 释放前取。
        let ids: Vec<uuid::Uuid> = readers.iter().map(|reader| reader.segment_id()).collect();
        drop(readers);

        let mut changed = false;
        let mut bitmaps: Vec<(PathBuf, Vec<u8>, u64)> = Vec::new();
        for (target, outcome) in targets.iter().zip(&publication.outcomes) {
            if outcome.changed {
                changed = true;
                self.refresh_after_delete_publish(&target.path, outcome.deleted_count);
                bitmaps.push((
                    target.path.clone(),
                    outcome.bitmap.clone(),
                    outcome.deleted_count,
                ));
            } else if let Some(state) = self.state_for_segment_path(&target.path) {
                // Nothing switched, so every cached view of the segment is
                // still right. Callers do treat a delete statement as a
                // touch: maintenance plans and index snapshots pinned before
                // it retire as usual.
                state.bump_maintenance_revision(&target.path);
            }
        }
        if changed {
            // Deleted rows changed this table's on-disk content: bump the
            // epoch here so no caller can forget (a stale unique-index
            // snapshot must not keep pointing at rows the vector just hid).
            self.bump_flush_epoch_for_segment(&targets[0].path);
        }
        let changes: Vec<crate::storage::manifest::DeleteChange> = targets
            .iter()
            .zip(&ids)
            .zip(&publication.outcomes)
            .filter_map(|((_, &id), outcome)| {
                (outcome.changed && !id.is_nil()).then_some(
                    crate::storage::manifest::DeleteChange {
                        id,
                        deleted: outcome.deleted_count,
                    },
                )
            })
            .collect();
        if let Some(first) = targets.first() {
            self.shadow_record_deletes(&first.path, &changes, &bitmaps);
        }
        Ok(DeletePublication {
            outcomes: targets
                .iter()
                .zip(publication.outcomes)
                .map(|(target, outcome)| DeleteOutcome {
                    path: target.path.clone(),
                    changed: outcome.changed,
                    deleted_count: outcome.deleted_count,
                })
                .collect(),
            provisional: publication.provisional.map(|stmt| ProvisionalDeletes {
                table_dir: targets[0]
                    .path
                    .parent()
                    .map(Path::to_path_buf)
                    .unwrap_or_default(),
                stmt,
            }),
        })
    }

    /// A delete publication changed what the rows of `path` report without
    /// touching the segment file, so everything cached for it stays valid
    /// except the delete state. Cached readers are swapped for siblings
    /// carrying the new view (same data, same cache charge) and the cached
    /// metadata snapshot only has its deleted-row count updated; nothing is
    /// re-read from disk. A statement already holding the previous reader
    /// keeps seeing the state it started with.
    ///
    /// A view of a legacy segment cannot be swapped: its reader still holds
    /// the all-zero id from before this publication stamped one, so the
    /// entry is dropped and the next open reads the file again.
    fn refresh_after_delete_publish(&self, path: &Path, deleted_count: u64) {
        {
            let mut cache = self.mutable_reader_cache.lock().unwrap();
            match cache.get(path).cloned() {
                Some((reader, _)) if reader.segment_id().is_nil() => {
                    cache.remove(path);
                }
                Some((reader, bytes)) => {
                    let refreshed = Arc::new(reader.with_current_deletion_vector());
                    cache.insert(path.to_path_buf(), (refreshed, bytes));
                }
                None => {}
            }
        }
        {
            let mut cache = self.reader_cache.lock().unwrap();
            if cache
                .get(path)
                .is_some_and(|reader| reader.segment_id().is_nil())
            {
                cache.invalidate(path);
            } else {
                cache.replace(path, SegmentReader::with_current_deletion_vector);
            }
        }
        self.segment_meta_cache
            .lock()
            .unwrap()
            .refresh_deletion(path, deleted_count);
        if let Some(state) = self.state_for_segment_path(path) {
            state.bump_maintenance_revision(path);
        }
    }

    /// The other legs of a multi-leg statement are durable: its deletes are
    /// final. A leftover (the process died before this call) is confirmed by
    /// watermark at the next start, so nothing waits on this.
    pub fn settle_deletes(&self, provisional: &ProvisionalDeletes) {
        deletion_vector::settle(&provisional.table_dir, provisional.stmt);
    }

    /// Run `f` while holding the table-wide mutation gate. The gate excludes
    /// every other mutator of the table: other table-wide operations (via
    /// `mutation_lock`) and all partition-scoped writers (via the frozen
    /// `partition_locks` registry plus every partition mutex held for the
    /// duration of `f`). Partition-scoped writers should prefer
    /// `with_partition_mutation_lock` so unrelated partitions stay parallel.
    pub fn with_table_mutation_lock<T>(
        &self,
        db: &str,
        table: &str,
        f: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let key = table_key(db, table);
        let state = self.get_or_create_state(&key);
        self.with_state_table_mutation_lock(&state, &key, || {
            ensure_state_not_retired(&state, db, table)?;
            f()
        })
    }

    /// Acquire the wide mutation gate for an already-resolved table state.
    /// Callers are responsible for the retired-state check.
    ///
    /// The gate freezes partition-scoped writers through `partition_gate`:
    /// the registry write guard is only held for the partition-mutex
    /// snapshot, then released while `f` runs so new partitions can still be
    /// created (their writers will self-freeze on the gate flag).
    fn with_state_table_mutation_lock<T>(
        &self,
        state: &Arc<TableSegmentState>,
        key: &str,
        f: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let _mutation_guard = acquire_mutation_lock(state, key)?;
        let critical_started = Instant::now();
        let result = self.run_under_table_wide_gate(state, key, f);
        let held = critical_started.elapsed();
        let warn_after = Duration::from_secs(
            crate::common::config::storage_timeouts()
                .mutation_lock_warn_secs
                .max(1),
        );
        if held >= warn_after {
            // 2026-10-13 生产事故教训：等待侧有 slow-acquisition 告警，持有侧却
            // 全程静默，刷盘/压缩/重建等后台持有者无法归因。持锁超过告警阈值
            // 时在这里留下持有方证据（表、持锁时长）。
            tracing::warn!(
                table = key,
                hold_ms = held.as_millis() as u64,
                "table mutation lock held for a long critical section"
            );
        }
        result
    }

    fn run_under_table_wide_gate<T>(
        &self,
        state: &Arc<TableSegmentState>,
        key: &str,
        f: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        state.partition_gate.store(true, Ordering::Release);
        let _gate_reset = PartitionGateReset(Arc::clone(state));
        let registry = state.partition_locks.write().unwrap();
        let (partition_keys, partition_locks) = sorted_partition_locks(&registry);
        drop(registry);
        let timeouts = crate::common::config::storage_timeouts();
        let timeout = Duration::from_secs(timeouts.mutation_lock_timeout_secs.max(1));
        let mut partition_guards = Vec::with_capacity(partition_locks.len());
        for (partition, lock) in partition_keys.iter().zip(&partition_locks) {
            partition_guards.push(acquire_partition_lock_for_wide_gate(
                lock, key, partition, timeout,
            )?);
        }
        state.wait_sealing_segments_drained(timeout)?;
        f()
    }

    pub fn with_database_mutation_locks<T>(
        &self,
        db: &str,
        tables: &[String],
        f: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let mut keys = tables
            .iter()
            .map(|table| table_key(db, table))
            .collect::<Vec<_>>();
        keys.sort();
        keys.dedup();
        let states = keys
            .iter()
            .map(|key| self.get_or_create_state(key))
            .collect::<Vec<_>>();
        let mut mutation_guards = Vec::with_capacity(states.len());
        for (key, state) in keys.iter().zip(states.iter()) {
            mutation_guards.push(acquire_mutation_lock(state, key)?);
        }
        for state in &states {
            state.partition_gate.store(true, Ordering::Release);
        }
        let _gate_reset = DatabaseGatesReset(states.clone());
        let mut registries = Vec::with_capacity(states.len());
        let mut partition_arc_sets = Vec::with_capacity(states.len());
        let mut partition_key_sets = Vec::with_capacity(states.len());
        for state in &states {
            let registry = state.partition_locks.write().unwrap();
            let (partition_keys, arcs) = sorted_partition_locks(&registry);
            partition_arc_sets.push(arcs);
            partition_key_sets.push(partition_keys);
            registries.push(registry);
        }
        drop(registries);
        let timeouts = crate::common::config::storage_timeouts();
        let timeout = Duration::from_secs(timeouts.mutation_lock_timeout_secs.max(1));
        let mut partition_guard_sets = Vec::with_capacity(states.len());
        for (table_idx, key) in keys.iter().enumerate() {
            let mut guards = Vec::new();
            let partitions = &partition_key_sets[table_idx];
            for (partition, lock) in partitions.iter().zip(&partition_arc_sets[table_idx]) {
                match acquire_partition_lock_for_wide_gate(lock, key, partition, timeout) {
                    Ok(guard) => guards.push(guard),
                    Err(error) => return Err(error),
                }
            }
            partition_guard_sets.push(guards);
        }
        for state in &states {
            state.wait_sealing_segments_drained(timeout)?;
        }
        f()
    }

    /// Run `f` while holding only one partition's mutation lock. Mutators of
    /// other partitions of the same table proceed in parallel; table-wide
    /// mutation operations still exclude this writer through the wide gate.
    pub fn with_partition_mutation_lock<T>(
        &self,
        db: &str,
        table: &str,
        partition_key: &str,
        f: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let key = table_key(db, table);
        let state = self.get_or_create_state(&key);
        let lock = partition_mutation_lock_arc(&state, partition_key);
        let _guard = acquire_partition_mutation_lock(&state, &lock, &key, partition_key)?;
        ensure_state_not_retired(&state, db, table)?;
        f()
    }

    /// Run `f` while holding the mutation locks of an explicit partition
    /// subset. Locks are acquired in sorted order so overlapping subset
    /// operations cannot deadlock; table-wide mutations exclude this caller
    /// through the wide-gate re-check inside each partition acquisition, and
    /// partitions outside the set stay fully parallel.
    pub fn with_partition_set_mutation_lock<T>(
        &self,
        db: &str,
        table: &str,
        partition_keys: &[&str],
        f: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        if partition_keys.is_empty() {
            return f();
        }
        let key = table_key(db, table);
        let state = self.get_or_create_state(&key);
        let mut sorted: Vec<&str> = partition_keys.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        let locks = sorted
            .iter()
            .map(|partition| partition_mutation_lock_arc(&state, partition))
            .collect::<Vec<_>>();
        let mut guards = Vec::with_capacity(locks.len());
        for (partition, lock) in sorted.iter().zip(&locks) {
            guards.push(acquire_partition_mutation_lock(
                &state, lock, &key, partition,
            )?);
        }
        ensure_state_not_retired(&state, db, table)?;
        f()
    }

    pub fn try_with_partition_mutation_lock<T>(
        &self,
        db: &str,
        table: &str,
        partition_key: &str,
        f: impl FnOnce() -> Result<T>,
    ) -> Result<Option<T>> {
        let key = table_key(db, table);
        let state = self.get_or_create_state(&key);
        let lock = {
            let registry = match state.partition_locks.try_read() {
                Ok(registry) => registry,
                Err(_) => return Ok(None),
            };
            match registry.get(partition_key) {
                Some(lock) => Some(Arc::clone(lock)),
                None => None,
            }
        };
        let lock = match lock {
            Some(lock) => lock,
            None => partition_mutation_lock_arc(&state, partition_key),
        };
        let _guard = match lock.try_lock_or_none("partition mutation lock") {
            Some(guard) if !state.partition_gate.load(Ordering::Acquire) => guard,
            Some(_) => return Ok(None),
            None => return Ok(None),
        };
        ensure_state_not_retired(&state, db, table)?;
        f().map(Some)
    }

    /// Lock-free counterpart of [`Self::with_table_mutation_lock`]. The
    /// freeze protocol differs from the blocking variant on purpose: the
    /// wide gate flag is not set; instead the registry write guard stays
    /// held through `f`, which blocks new partition creation for its
    /// duration.
    pub fn try_with_table_mutation_lock<T>(
        &self,
        db: &str,
        table: &str,
        f: impl FnOnce() -> Result<T>,
    ) -> Result<Option<T>> {
        let key = table_key(db, table);
        let state = self.get_or_create_state(&key);
        let _mutation_guard = match state.mutation_lock.try_lock_or_none("table mutation lock") {
            Some(guard) => guard,
            None => return Ok(None),
        };
        let registry = match state.partition_locks.try_write() {
            Ok(registry) => registry,
            Err(_) => return Ok(None),
        };
        let (_partition_keys, partition_locks) = sorted_partition_locks(&registry);
        let mut partition_guards = Vec::with_capacity(partition_locks.len());
        for lock in &partition_locks {
            match lock.try_lock_or_none("partition mutation lock") {
                Some(guard) => partition_guards.push(guard),
                None => return Ok(None),
            }
        }
        if state.has_sealing_segments() {
            return Ok(None);
        }
        ensure_state_not_retired(&state, db, table)?;
        let result = f().map(Some);
        drop(partition_guards);
        drop(partition_locks);
        drop(registry);
        result
    }

    /// Lock-free counterpart of [`Self::with_database_mutation_locks`],
    /// with the same registry-held freeze protocol as
    /// [`Self::try_with_table_mutation_lock`].
    pub fn try_with_database_mutation_locks<T>(
        &self,
        db: &str,
        tables: &[String],
        f: impl FnOnce() -> Result<T>,
    ) -> Result<Option<T>> {
        let mut keys = tables
            .iter()
            .map(|table| table_key(db, table))
            .collect::<Vec<_>>();
        keys.sort();
        keys.dedup();
        let states = keys
            .iter()
            .map(|key| self.get_or_create_state(key))
            .collect::<Vec<_>>();
        let mut mutation_guards = Vec::with_capacity(states.len());
        let mut registries = Vec::with_capacity(states.len());
        let mut partition_arc_sets = Vec::with_capacity(states.len());
        for (_key, state) in keys.iter().zip(states.iter()) {
            let mutation_guard = match state.mutation_lock.try_lock_or_none("table mutation lock") {
                Some(guard) => guard,
                None => return Ok(None),
            };
            let registry = match state.partition_locks.try_write() {
                Ok(registry) => registry,
                Err(_) => return Ok(None),
            };
            let (_partition_keys, arcs) = sorted_partition_locks(&registry);
            mutation_guards.push(mutation_guard);
            partition_arc_sets.push(arcs);
            registries.push(registry);
        }
        let mut partition_guard_sets = Vec::with_capacity(states.len());
        for partition_locks in &partition_arc_sets {
            let mut guards = Vec::new();
            for lock in partition_locks {
                match lock.try_lock_or_none("partition mutation lock") {
                    Some(guard) => guards.push(guard),
                    None => return Ok(None),
                }
            }
            partition_guard_sets.push(guards);
        }
        if states.iter().any(|state| state.has_sealing_segments()) {
            return Ok(None);
        }
        f().map(Some)
    }

    fn open_mutable_reader_owned(&self, path: &Path) -> Result<SegmentReader> {
        let Some(state) = self.state_for_segment_path(path) else {
            // No table state (table never opened this process): still guard
            // against a corrupt segment file leaking into every later read —
            // quarantine only files that match the segment naming pattern.
            return SegmentReader::open_owned(path).map_err(|err| {
                let is_segment_named = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(crate::storage::segment::store::is_segment_filename);
                if is_segment_named {
                    self.quarantine_on_permanent_open_error(path, err)
                } else {
                    err
                }
            });
        };

        // A segment removed from the active map is sealed outside every lock:
        // its footer is published by the seal, so a reader that lands in that
        // window waits for the seal instead of failing on a torn footer. The
        // old in-lock seal blocked here on the active-segments mutex; the
        // bounded wait preserves that serialization without stalling writers.
        if state.sealing_paths().contains(path) {
            let timeout = Duration::from_secs(
                crate::common::config::storage_timeouts()
                    .mutation_lock_timeout_secs
                    .max(1),
            );
            state.wait_sealing_segments_drained(timeout)?;
        }

        let mut active_hit = false;
        {
            let mut active_guard = state.active_segments.lock().unwrap();
            for segment in active_guard.values_mut() {
                if same_segment_path(&segment.path, path) {
                    // Flush buffered rows as well, not just dirty metadata:
                    // rows sitting in the writer's buffer are invisible to a
                    // reader, which made DELETE skip them.
                    if segment.buffered_rows > 0 {
                        segment.flush_buffer(&|path| self.invalidate_reader(path))?;
                    }
                    if segment.dirty_meta {
                        segment.flush_meta(&|path| self.invalidate_reader(path))?;
                    }
                    active_hit = true;
                    break;
                }
            }
        }
        if active_hit {
            // Active segment: the sidecar footer carries visibility while the
            // embedded one is unwritten; a failure here is the writer's
            // in-flight state, never a quarantine candidate.
            return SegmentReader::open_owned(path);
        }
        // Not active, not sealing: a permanent open failure means the sealed
        // file is corrupt.
        SegmentReader::open_owned(path)
            .map_err(|err| self.quarantine_on_permanent_open_error(path, err))
    }

    fn is_mutable_segment_path(&self, path: &Path) -> bool {
        self.is_active_segment_path(path)
    }

    fn requires_owned_reader(&self, path: &Path) -> bool {
        if self.is_mutable_segment_path(path) {
            return true;
        }
        std::fs::metadata(path)
            .map(|meta| meta.len() < self.min_segment_seal_size())
            .unwrap_or(false)
    }

    fn is_active_segment_path(&self, path: &Path) -> bool {
        let Some(state) = self.state_for_segment_path(path) else {
            return false;
        };

        let active_guard = state.active_segments.lock().unwrap();
        active_guard
            .values()
            .any(|segment| same_segment_path(&segment.path, path))
    }

    pub(super) fn state_for_segment_path(&self, path: &Path) -> Option<Arc<TableSegmentState>> {
        let tables = self.tables.read().unwrap();
        let table_dir = path.parent()?;
        let key = self.table_state_key_from_dir(table_dir).ok()?;
        tables.get(&key).cloned()
    }

    pub fn write_new_segment(
        &self,
        path: &Path,
        schema: Schema,
        row_group_size: usize,
        batch: &RecordBatch,
        compression_level: i32,
    ) -> Result<()> {
        let mut writer = SegmentWriter::create(path, schema, row_group_size, compression_level)?;
        writer.write_batch(batch)?;
        writer.seal()?;
        self.note_direct_segment_write(path);
        Ok(())
    }

    pub fn write_new_segment_batches(
        &self,
        path: &Path,
        schema: Schema,
        row_group_size: usize,
        batches: &[std::sync::Arc<RecordBatch>],
        compression_level: i32,
    ) -> Result<()> {
        // Validate up front so a malformed batch cannot leave a half-written
        // segment behind (the merge-based version validated before creating
        // the file).
        for batch in batches {
            if batch.num_columns() != schema.num_columns() {
                return Err(TaibaiError::Storage(format!(
                    "replacement batch has {} columns, expected {}",
                    batch.num_columns(),
                    schema.num_columns()
                )));
            }
        }
        // Feed the batches to the writer one by one: `write_batch` buffers a
        // partially-filled row group across calls, so the row-group layout is
        // identical to the old merge-everything-first approach, without the
        // full-payload copy into a combined batch.
        let mut writer = SegmentWriter::create(path, schema, row_group_size, compression_level)?;
        for batch in batches {
            writer.write_batch(batch)?;
        }
        writer.seal()?;
        self.note_direct_segment_write(path);
        Ok(())
    }

    /// A direct segment write bypassed every index-maintenance primitive, so
    /// unique-index snapshots stamped with the previous epoch are potentially
    /// INCOMPLETE (they cannot know these rows' keys). Bumping the epoch here
    /// forces the next probe to refresh from the segments — without it, a
    /// directly-seeded table's empty-but-"fresh" snapshot wrongly answered
    /// "key absent" to uniqueness probes.
    fn note_direct_segment_write(&self, path: &Path) {
        let Some(table_dir) = path.parent() else {
            return;
        };
        let Ok(relative) = table_dir.strip_prefix(&self.data_dir) else {
            return;
        };
        let mut components = relative.components();
        let (Some(db), Some(table)) = (components.next(), components.next()) else {
            return;
        };
        if let Some(state) = self.state_for_segment_path(path) {
            state.publish_maintenance_segment(path);
        }
        self.note_segments_changed(
            &db.as_os_str().to_string_lossy(),
            &table.as_os_str().to_string_lossy(),
        );
        self.shadow_sync_sealed(table_dir);
    }

    pub(super) fn table_states_snapshot(&self) -> Vec<Arc<TableSegmentState>> {
        self.tables.read().unwrap().values().cloned().collect()
    }

    pub fn clear_active_segments(&self, db: &str, table: &str) {
        let key = table_key(db, table);
        let state = self.tables.read().unwrap().get(&key).cloned();
        if let Some(state) = state {
            state.active_segments.lock().unwrap().clear();
        }
    }

    /// Return partition keys that currently have buffered or persisted rows in
    /// an active writer. Callers that need to act on the just-written
    /// partitions must capture this before sealing removes those writers.
    pub fn active_partition_keys(&self, db: &str, table: &str) -> Vec<String> {
        let key = table_key(db, table);
        let state = self.tables.read().unwrap().get(&key).cloned();
        let Some(state) = state else {
            return Vec::new();
        };
        let active_segments = state.active_segments.lock().unwrap();
        active_segments
            .iter()
            .filter(|(_, segment)| segment.total_rows > 0 || segment.buffered_rows > 0)
            .map(|(partition_key, _)| partition_key.clone())
            .collect()
    }

    /// Per-partition row counts still resident in active writers, live rows
    /// only (`total_rows` minus deleted, plus buffered rows awaiting their
    /// row group). SHOW PARTITIONS merges this with the sealed-segment scan
    /// so an unflushed partition is listed, not invisible.
    pub fn active_partition_live_rows(&self, db: &str, table: &str) -> Vec<(String, u64)> {
        let key = table_key(db, table);
        let state = self.tables.read().unwrap().get(&key).cloned();
        let Some(state) = state else {
            return Vec::new();
        };
        let active_segments = state.active_segments.lock().unwrap();
        active_segments
            .iter()
            .filter(|(_, segment)| segment.total_rows > 0 || segment.buffered_rows > 0)
            .map(|(partition_key, segment)| {
                // 活动段自己只记 footer 里的删除；之后删的行在删除向量里。
                let deleted = deletion_vector::visible_deleted_rows(
                    &segment.path,
                    &segment.delete_bitmap,
                    segment.deleted_row_count,
                    segment.total_rows,
                );
                let live = segment
                    .total_rows
                    .saturating_sub(deleted)
                    .saturating_add(segment.buffered_rows as u64);
                (partition_key.clone(), live)
            })
            .collect()
    }

    pub fn remove_table_state(&self, db: &str, table: &str) {
        let key = table_key(db, table);
        let state = self.tables.write().unwrap().remove(&key);
        if let Some(state) = state {
            state.retired.store(true, Ordering::Release);
            state.active_segments.lock().unwrap().clear();
        }
    }

    /// Close mutable file handles without changing the lock identity. DDL uses
    /// this while holding `mutation_lock`, then retires the state only after
    /// the directory operation is complete. Removing the map entry too early
    /// would let a waiting writer create a second lock for the same table.
    pub fn close_table_state_handles(&self, db: &str, table: &str) {
        let key = table_key(db, table);
        let state = self.tables.read().unwrap().get(&key).cloned();
        if let Some(state) = state {
            state.active_segments.lock().unwrap().clear();
        }
    }

    pub fn remove_database_state(&self, db: &str) {
        let prefix = format!("{}:", db);
        let states = {
            let mut tables = self.tables.write().unwrap();
            let keys = tables
                .keys()
                .filter(|key| key.starts_with(&prefix))
                .cloned()
                .collect::<Vec<_>>();
            keys.into_iter()
                .filter_map(|key| tables.remove(&key))
                .collect::<Vec<_>>()
        };
        for state in states {
            state.retired.store(true, Ordering::Release);
            state.active_segments.lock().unwrap().clear();
        }
    }
}

/// Acquire a table mutation lock with a bounded wait. A stalled lock holder
/// (slow fsync, durable-tail rewrite, compaction) must surface as an explicit
/// timeout error instead of blocking the caller forever, and slow acquisitions
/// are logged so lock queueing is visible in the server log.
struct PartitionGateReset(Arc<TableSegmentState>);

impl Drop for PartitionGateReset {
    fn drop(&mut self) {
        self.0.partition_gate.store(false, Ordering::Release);
    }
}

struct DatabaseGatesReset(Vec<Arc<TableSegmentState>>);

impl Drop for DatabaseGatesReset {
    fn drop(&mut self) {
        for state in &self.0 {
            state.partition_gate.store(false, Ordering::Release);
        }
    }
}

/// Snapshot a state's partition locks as (sorted key, arc) pairs under a
/// registry write guard the caller already holds. How long that guard is
/// kept is the caller's freeze strategy: the blocking wide gate drops it
/// before running `f` (the gate flag freezes new partitions instead),
/// while the try variants keep it held through `f`.
fn sorted_partition_locks(
    registry: &std::sync::RwLockWriteGuard<'_, std::collections::HashMap<String, Arc<FairMutex>>>,
) -> (Vec<String>, Vec<Arc<FairMutex>>) {
    let mut partition_keys: Vec<String> = registry.keys().cloned().collect();
    partition_keys.sort();
    let partition_locks = partition_keys
        .iter()
        .map(|partition| Arc::clone(&registry[partition]))
        .collect::<Vec<_>>();
    (partition_keys, partition_locks)
}

pub(super) fn acquire_mutation_lock<'a>(
    state: &'a TableSegmentState,
    key: &str,
) -> Result<std::sync::MutexGuard<'a, ()>> {
    let timeouts = crate::common::config::storage_timeouts();
    let timeout = Duration::from_secs(timeouts.mutation_lock_timeout_secs.max(1));
    let warn_after = Duration::from_secs(timeouts.mutation_lock_warn_secs.max(1));
    let start = Instant::now();
    let mut backoff = Duration::from_millis(1);
    // Uncontended fast path: taken only while no waiter is queued, so a
    // fresh arrival cannot barge ahead of the queue head.
    if state.mutation_lock.queue_empty() {
        if let Ok(guard) = state.mutation_lock.try_lock() {
            return Ok(guard);
        }
    }
    let mut ticket = state.mutation_lock.enter_queue();
    loop {
        // Only the queue head polls the mutex; later arrivals sleep until
        // the head acquires or abandons the wait, so they cannot overtake
        // it no matter how long the contention lasts.
        if ticket.is_head() {
            match state.mutation_lock.try_lock() {
                Ok(guard) => {
                    let waited = start.elapsed();
                    if waited >= warn_after {
                        tracing::warn!(
                            table = key,
                            wait_ms = waited.as_millis() as u64,
                            "table mutation lock acquisition was slow"
                        );
                    }
                    // Hand the head position over before returning: the
                    // successor starts polling while this guard is still
                    // held, picking the mutex up within one poll tick of
                    // the release.
                    ticket.release();
                    return Ok(guard);
                }
                Err(std::sync::TryLockError::WouldBlock) => {}
                Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                    panic!("table mutation lock poisoned: {}", poisoned)
                }
            }
        }
        if start.elapsed() >= timeout {
            return Err(TaibaiError::ResourceBusy(format!(
                "table mutation lock timeout after {}ms waiting on {}",
                timeout.as_millis(),
                key
            )));
        }
        // A queued writer whose client disconnected (or whose
        // statement deadline expired) must leave the queue at the
        // next poll instead of occupying it until the lock timeout.
        // Background callers (flusher/compactor) run without an
        // ambient context, where this check is a no-op.
        crate::common::query_cancel::check()?;
        std::thread::sleep(backoff);
        backoff = (backoff * 2).min(Duration::from_millis(16));
    }
}

/// Bounded acquisition of one partition mutex by a wide-gate holder. The
/// caller has already set `partition_gate`, so the gate re-check loop of
/// `acquire_partition_mutation_lock` must not be reused here (it would retry
/// against our own gate until its timeout); this variant bounds only the
/// wait. A long-held partition lock (slow partition-scoped mutation) must
/// surface as an explicit timeout instead of freezing every partition
/// writer behind the raised gate for the same duration.
///
/// This path deliberately bypasses the partition mutex's FIFO queue: the
/// gate already parks every queued partition writer (they re-check
/// `partition_gate` before polling and never touch the mutex while it is
/// raised), so the collector can always win the mutex within one poll tick.
/// Going through the queue instead would deadlock — the queue head would
/// park on the gate while the gate holder waits behind that same head for
/// the mutex. Fresh partition writers cannot starve the collector either:
/// the gate flag keeps them out of the fast path entirely.
pub(super) fn acquire_partition_lock_for_wide_gate<'a>(
    lock: &'a FairMutex,
    key: &str,
    partition_key: &str,
    timeout: Duration,
) -> Result<std::sync::MutexGuard<'a, ()>> {
    let start = Instant::now();
    let mut backoff = Duration::from_millis(1);
    loop {
        match lock.try_lock() {
            Ok(guard) => return Ok(guard),
            Err(std::sync::TryLockError::WouldBlock) => {}
            Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                panic!(
                    "partition mutation lock poisoned on {} partition {}: {}",
                    key, partition_key, poisoned
                )
            }
        }
        if start.elapsed() >= timeout {
            return Err(TaibaiError::ResourceBusy(format!(
                "table-wide mutation gate timed out after {}ms waiting on {} partition {}; a long partition mutation is in flight",
                timeout.as_millis(),
                key,
                partition_key
            )));
        }
        crate::common::query_cancel::check()?;
        std::thread::sleep(backoff);
        backoff = (backoff * 2).min(Duration::from_millis(16));
    }
}

/// Clone (or lazily create) the partition's mutation lock. The Arc is owned
/// by the caller's scope so the subsequent `MutexGuard` borrows a stable
/// local instead of registry internals.
pub(super) fn partition_mutation_lock_arc(
    state: &TableSegmentState,
    partition_key: &str,
) -> Arc<FairMutex> {
    if let Some(lock) = state.partition_locks.read().unwrap().get(partition_key) {
        return Arc::clone(lock);
    }
    let mut registry = state.partition_locks.write().unwrap();
    Arc::clone(
        registry
            .entry(partition_key.to_string())
            .or_insert_with(|| Arc::new(FairMutex::new())),
    )
}

/// Acquire a partition mutation lock with the same bounded wait, slow-lock
/// warning, and timeout error as the table-wide mutation lock, so partition
/// lock queueing is equally visible in the server log. Admission goes
/// through the partition mutex's FIFO queue: the oldest queued writer polls
/// the mutex, later arrivals wait behind it, and an abandoned wait (cancel
/// or timeout) leaves the ticket so the successor takes over. After
/// acquiring the mutex the writer re-checks the table's wide-gate flag: a
/// table-wide mutation operation that has already snapshotted this
/// partition holds the mutex, so the writer releases and retries until the
/// gate clears. While the gate is raised a queued writer stays parked
/// without touching the mutex, which is what lets the wide-gate collector
/// (which bypasses the queue, see
/// [`acquire_partition_lock_for_wide_gate`]) take the mutex instead of
/// deadlocking against the queue head.
pub(super) fn acquire_partition_mutation_lock<'a>(
    state: &TableSegmentState,
    lock: &'a FairMutex,
    key: &str,
    partition_key: &str,
) -> Result<std::sync::MutexGuard<'a, ()>> {
    let timeouts = crate::common::config::storage_timeouts();
    let timeout = Duration::from_secs(timeouts.mutation_lock_timeout_secs.max(1));
    let warn_after = Duration::from_secs(timeouts.mutation_lock_warn_secs.max(1));
    let start = Instant::now();
    let mut backoff = Duration::from_millis(1);
    // Uncontended fast path: only while no waiter is queued and the wide
    // gate is clear, so a fresh arrival can neither barge ahead of the
    // queue head nor slip under the gate.
    if lock.queue_empty() && !state.partition_gate.load(Ordering::Acquire) {
        if let Ok(guard) = lock.try_lock() {
            if !state.partition_gate.load(Ordering::Acquire) {
                return Ok(guard);
            }
            drop(guard);
        }
    }
    let mut ticket = lock.enter_queue();
    loop {
        // While the wide gate is raised, stay parked without polling the
        // mutex: the gate holder collects partition mutexes through the
        // queue-bypassing path above, and a queued head that kept polling
        // could hold the admission against the very operation the gate is
        // freezing the table for.
        if !state.partition_gate.load(Ordering::Acquire) && ticket.is_head() {
            match lock.try_lock() {
                Ok(guard) => {
                    if !state.partition_gate.load(Ordering::Acquire) {
                        let waited = start.elapsed();
                        if waited >= warn_after {
                            tracing::warn!(
                                table = key,
                                partition = partition_key,
                                wait_ms = waited.as_millis() as u64,
                                "partition mutation lock acquisition was slow"
                            );
                        }
                        ticket.release();
                        return Ok(guard);
                    }
                    // The gate rose between the checks: release the mutex
                    // and stay queued until it clears.
                    drop(guard);
                }
                Err(std::sync::TryLockError::WouldBlock) => {}
                Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                    panic!("partition mutation lock poisoned: {}", poisoned)
                }
            }
        }
        if start.elapsed() >= timeout {
            return Err(TaibaiError::ResourceBusy(format!(
                "partition mutation lock timeout after {}ms waiting on {} partition {}",
                timeout.as_millis(),
                key,
                partition_key
            )));
        }
        crate::common::query_cancel::check()?;
        std::thread::sleep(backoff);
        backoff = (backoff * 2).min(Duration::from_millis(16));
    }
}

// ---------------------------------------------------------------------------
// Segment replacement journal (`<final>.replace`)
//
// Records the old segments a `replace_segments_with_tmp` call must retire, so
// a crash between the rename and the removals cannot leave the new and old
// segments visible at the same time (double-counted rows).
// Layout: magic(8) | old_count u32 | per old: len u32 + utf8 path | crc32 u32
// ---------------------------------------------------------------------------

const REPLACE_JOURNAL_MAGIC: &[u8; 8] = b"TBREPJ01";

pub(crate) fn replace_journal_path(final_path: &Path) -> PathBuf {
    let mut name = final_path.as_os_str().to_os_string();
    name.push(".replace");
    PathBuf::from(name)
}

pub(crate) fn write_replace_journal(journal: &Path, old_segments: &[PathBuf]) -> Result<()> {
    let mut body = Vec::new();
    body.extend_from_slice(&(old_segments.len() as u32).to_le_bytes());
    for old in old_segments {
        let text = old.to_string_lossy();
        body.extend_from_slice(&(text.len() as u32).to_le_bytes());
        body.extend_from_slice(text.as_bytes());
    }
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&body);
    let crc = hasher.finalize();

    let tmp = {
        let mut name = journal.as_os_str().to_os_string();
        name.push(".tmp");
        PathBuf::from(name)
    };
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp)?;
    use std::io::Write as _;
    file.write_all(REPLACE_JOURNAL_MAGIC)?;
    file.write_all(&body)?;
    file.write_all(&crc.to_le_bytes())?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, journal)?;
    Ok(())
}

/// Finish or discard interrupted segment replacements at startup. With the
/// final segment present the rename had committed, so the retirement of the
/// listed old segments is completed; without it the rename never happened.
pub(crate) fn recover_replace_journals(table_dir: &Path) {
    let Ok(entries) = std::fs::read_dir(table_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(final_name) = name
            .strip_suffix(".replace")
            .or_else(|| name.strip_suffix(".retire"))
        else {
            continue;
        };
        let final_path = table_dir.join(final_name);
        let committed = name.ends_with(".retire") || final_path.exists();
        let Some(olds) = read_replace_journal(&path) else {
            if committed {
                // The journal is written BEFORE the rename, so a journal whose
                // final segment exists means the replacement committed — but an
                // unreadable journal (torn write / CRC mismatch) leaves the old
                // segments it listed unretirable. Deleting the journal here
                // would turn a crash-window double-count into a permanent,
                // silent one: preserve it for inspection and keep alarming at
                // every startup instead.
                let corrupt = path.with_extension("replace.corrupt");
                let preserved = std::fs::rename(&path, &corrupt).is_ok();
                tracing::error!(
                    journal = %path.display(),
                    preserved_as = %corrupt.display(),
                    preserved,
                    final_segment = %final_path.display(),
                    "replace journal is unreadable but the replacement had committed; the old \
                     segments it listed cannot be retired automatically and scans may double-count \
                     their rows until they are removed manually"
                );
            } else {
                // No final segment: the rename never committed, so discarding
                // the journal loses nothing.
                tracing::debug!(
                    journal = %path.display(),
                    "discarding journal of a replacement whose rename never committed"
                );
                let _ = std::fs::remove_file(&path);
            }
            continue;
        };
        if committed {
            // Table/database renames move journals with the directory. Never
            // let their old absolute paths retire a newly recreated table at
            // the former location.
            let olds = olds
                .iter()
                .filter_map(|old| old.file_name().map(|name| table_dir.join(name)))
                .collect();
            let _ = crate::storage::segment::snapshot::with_directory(table_dir, |directory| {
                directory.retire(path.clone(), olds);
                Ok(())
            });
        } else {
            let _ = std::fs::remove_file(&path);
        }
    }
}

pub(crate) fn read_replace_journal(journal: &Path) -> Option<Vec<PathBuf>> {
    let bytes = std::fs::read(journal).ok()?;
    if bytes.len() < 8 + 4 + 4 || !bytes.starts_with(REPLACE_JOURNAL_MAGIC) {
        return None;
    }
    let body = &bytes[8..bytes.len() - 4];
    let crc = u32::from_le_bytes(
        bytes[bytes.len() - 4..]
            .try_into()
            .expect("crc slice has fixed length"),
    );
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(body);
    if hasher.finalize() != crc {
        return None;
    }
    let count = u32::from_le_bytes(body[0..4].try_into().expect("u32 slice")) as usize;
    let mut olds = Vec::with_capacity(count.min(4096));
    let mut pos = 4usize;
    for _ in 0..count {
        if pos + 4 > body.len() {
            return None;
        }
        let len = u32::from_le_bytes(body[pos..pos + 4].try_into().expect("u32 slice")) as usize;
        pos += 4;
        if pos + len > body.len() {
            return None;
        }
        olds.push(PathBuf::from(
            String::from_utf8_lossy(&body[pos..pos + len]).into_owned(),
        ));
        pos += len;
    }
    Some(olds)
}

/// `<data>/<db>/<table>/<segment>` path -> `(db, table)`.
fn db_table_from_segment_path(path: &Path) -> Option<(String, String)> {
    let table = path.parent()?.file_name()?.to_string_lossy().to_string();
    let db = path
        .parent()?
        .parent()?
        .file_name()?
        .to_string_lossy()
        .to_string();
    Some((db, table))
}

/// Test-only re-exports of the replacement journal internals.
#[cfg(test)]
pub mod manager_core_test_support {
    pub(in crate::storage::segment_manager) use super::{
        acquire_mutation_lock as acquire_mutation_lock_for_test,
        acquire_partition_mutation_lock as acquire_partition_mutation_lock_for_test,
    };
    pub(crate) use super::{
        recover_replace_journals as recover_replace_journals_for_test,
        replace_journal_path as replace_journal_path_for_test,
        write_replace_journal as write_replace_journal_for_test,
    };
}

#[cfg(test)]
mod mutable_cache_budget_tests {
    use super::mutable_cache_needs_eviction as needs_eviction;

    #[test]
    fn empty_cache_always_accepts_even_an_oversized_entry() {
        // Refusing here would disable the cache for large active segments
        // entirely; the entry ceiling reclaims the oversized entry later.
        assert!(!needs_eviction(0, 0, u64::MAX, 4, 1024));
    }

    #[test]
    fn entry_ceiling_triggers_eviction() {
        assert!(needs_eviction(4, 0, 1, 4, u64::MAX));
        assert!(!needs_eviction(3, 0, 1, 4, u64::MAX));
    }

    #[test]
    fn byte_budget_triggers_eviction_only_over_the_ceiling() {
        assert!(needs_eviction(1, 900, 200, 4, 1024));
        assert!(!needs_eviction(1, 900, 100, 4, 1024));
        // Exactly at the budget plus one more byte evicts.
        assert!(needs_eviction(1, 1024, 1, 4, 1024));
    }

    #[test]
    fn used_bytes_saturate_instead_of_overflowing() {
        // A wrapping add would compute u64::MAX + 1 == 0 and wrongly accept.
        assert!(needs_eviction(1, u64::MAX, 1, 4, 100));
    }
}

#[cfg(test)]
mod segment_quarantine_tests {
    use std::path::{Path, PathBuf};

    use super::{SegmentManager, TaibaiError};

    /// 一个不在任何活跃写入里的段文件：段管理器不认识它，按已封口的段处理。
    fn sealed_segment(dir: &Path) -> PathBuf {
        let table_dir = dir.join("main").join("t");
        std::fs::create_dir_all(&table_dir).unwrap();
        let path = table_dir.join("seg_00001.dat");
        std::fs::write(&path, [7u8; 64]).unwrap();
        path
    }

    fn quarantined_files(dir: &Path) -> Vec<String> {
        std::fs::read_dir(dir.join("main").join("t"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .filter(|name| name.contains(".corrupt-"))
            .collect()
    }

    #[test]
    fn an_io_error_on_open_leaves_a_healthy_segment_where_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let path = sealed_segment(dir.path());
        let mgr = SegmentManager::new(dir.path()).unwrap();

        let returned = mgr.quarantine_on_permanent_open_error(
            &path,
            TaibaiError::Io(std::io::Error::other("file is locked by another process")),
        );

        assert!(
            matches!(returned, TaibaiError::Io(ref error) if error.to_string() == "file is locked by another process"),
            "the I/O error must come back unchanged, got {returned:?}"
        );
        assert!(path.exists());
        assert!(quarantined_files(dir.path()).is_empty());
    }

    #[test]
    fn a_decode_error_on_open_still_quarantines_the_segment() {
        let dir = tempfile::tempdir().unwrap();
        let path = sealed_segment(dir.path());
        let mgr = SegmentManager::new(dir.path()).unwrap();

        let _ = mgr.quarantine_on_permanent_open_error(
            &path,
            TaibaiError::Storage("bad scalar tag: 0".into()),
        );

        assert!(!path.exists());
        assert_eq!(quarantined_files(dir.path()).len(), 1);
    }
}
