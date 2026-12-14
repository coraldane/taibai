use super::*;

impl SegmentManager {
    pub fn bulk_insert_batch_partitioned(
        &self,
        db: &str,
        table: &str,
        table_meta: &crate::storage::catalog::schema::TableMeta,
        batch: RecordBatch,
    ) -> Result<u64> {
        self.bulk_insert_batch_partitioned_inner(db, table, table_meta, batch, true, false)
    }

    pub fn bulk_insert_batch_partitioned_deferred(
        &self,
        db: &str,
        table: &str,
        table_meta: &crate::storage::catalog::schema::TableMeta,
        batch: RecordBatch,
    ) -> Result<u64> {
        self.bulk_insert_batch_partitioned_inner(db, table, table_meta, batch, false, true)
    }

    fn bulk_insert_batch_partitioned_inner(
        &self,
        db: &str,
        table: &str,
        table_meta: &crate::storage::catalog::schema::TableMeta,
        batch: RecordBatch,
        flush_immediately: bool,
        pubsub_deferred: bool,
    ) -> Result<u64> {
        if !table_meta.is_partitioned() {
            return self.bulk_insert_batch_with_partition_owned_inner(
                db,
                table,
                "",
                batch,
                flush_immediately,
                pubsub_deferred,
            );
        }

        let pk_idx = match table_meta.get_partition_column_index_cached() {
            Some(idx) => idx,
            None => {
                return self.bulk_insert_batch_with_partition_owned_inner(
                    db,
                    table,
                    "",
                    batch,
                    flush_immediately,
                    pubsub_deferred,
                )
            }
        };
        let partition_strategy = table_meta.partition_strategy();
        let partition_column = batch.column(pk_idx);
        let mut keys = partition_column
            .map(|column| {
                crate::storage::partition::partition_function::PartitionKeysAt::new(
                    crate::storage::partition::partition_function::PartitionKeyKind::Strategy(
                        partition_strategy,
                    ),
                    column,
                )
            })
            .expect("partitioned table must expose its partition column");
        let first_key = keys.key_at(0).to_string();
        let mut single_partition = true;
        for row_idx in 1..batch.num_rows() {
            if keys.key_at(row_idx) != first_key {
                single_partition = false;
                break;
            }
        }
        if single_partition {
            return self.bulk_insert_batch_with_partition_owned_inner(
                db,
                table,
                &first_key,
                batch,
                flush_immediately,
                pubsub_deferred,
            );
        }

        let mut ranges: Vec<(String, usize, usize)> = Vec::new();
        let mut contiguous = true;
        let mut current_key = first_key.clone();
        let mut current_start = 0usize;
        let mut seen_keys = HashSet::new();
        seen_keys.insert(first_key.clone());
        for row_idx in 1..batch.num_rows() {
            let key = keys.key_at(row_idx);
            if key != current_key {
                if seen_keys.contains(key) {
                    contiguous = false;
                    break;
                }
                ranges.push((current_key, current_start, row_idx - current_start));
                seen_keys.insert(key.to_string());
                current_key = key.to_string();
                current_start = row_idx;
            }
        }
        if contiguous {
            ranges.push((current_key, current_start, batch.num_rows() - current_start));
            let mut written = 0;
            for (partition_key, start, len) in ranges {
                let part_batch = slice_batch_fast(&batch, start, len)?;
                written += self.bulk_insert_batch_with_partition_owned_inner(
                    db,
                    table,
                    &partition_key,
                    part_batch,
                    flush_immediately,
                    pubsub_deferred,
                )?;
            }
            return Ok(written);
        }

        // Group by row indices (total O(rows)) instead of one N-wide bool
        // mask per partition, which was O(partitions x rows) of pure memory.
        let mut key_order = Vec::new();
        let mut groups: HashMap<String, Vec<u32>> = HashMap::new();
        for row_idx in 0..batch.num_rows() {
            let key = keys.key_at(row_idx);
            if !groups.contains_key(key) {
                key_order.push(key.to_string());
                groups.insert(key.to_string(), Vec::new());
            }
            groups.get_mut(key).unwrap().push(row_idx as u32);
        }

        let mut written = 0;
        for partition_key in key_order {
            let Some(indices) = groups.remove(&partition_key) else {
                continue;
            };
            let part_batch = take_batch_rows(&batch, &indices)?;
            written += self.bulk_insert_batch_with_partition_owned_inner(
                db,
                table,
                &partition_key,
                part_batch,
                flush_immediately,
                pubsub_deferred,
            )?;
        }
        Ok(written)
    }

    /// Seal extracted writers outside every lock and report the sealed row
    /// count. Used by the flush/seal lifecycle entry points so their footer
    /// fsyncs no longer stall the table's other partitions.
    fn seal_pending_writers_outside_locks(
        &self,
        pending_seals: Vec<PendingSeal>,
        log_stage: Option<&str>,
    ) -> Result<u64> {
        let table_dir = pending_seals
            .first()
            .and_then(|pending| pending.writer.path.parent().map(|dir| dir.to_path_buf()));
        let mut sealed_rows = 0u64;
        for mut pending in pending_seals {
            let partition = pending.partition.clone();
            let size_bytes = pending.writer.current_size;
            let rows = pending.writer.total_rows;
            let result = pending.writer.seal(&|path| self.invalidate_reader(path));
            if let Err(error) = &result {
                tracing::error!(
                    partition_key = %partition,
                    error = %error,
                    "segment seal failed outside the locks"
                );
            } else {
                self.emit_segment_update_final_path(&pending.writer.path);
                if let Some(stage) = log_stage {
                    tracing::info!(
                        path = %pending.writer.path.display(),
                        size_mb = size_bytes / (1024 * 1024),
                        rows,
                        partition_key = %partition,
                        "{stage}"
                    );
                }
                sealed_rows += rows;
                // 读路径翻到清单后，段必须在离开「封存中」集合之前就进清单，
                // 否则读会有一小段既不在活动/封存中、也不在清单的空窗。
                if let Some(dir) = pending.writer.path.parent() {
                    self.shadow_add_sealed_path(dir, &pending.writer.path);
                }
            }
            drop(pending.token);
            result?;
        }
        if let Some(table_dir) = table_dir {
            self.shadow_sync_sealed(&table_dir);
        }
        Ok(sealed_rows)
    }

    pub fn flush_table_active(&self, db: &str, table: &str) -> Result<u64> {
        let key = table_key(db, table);
        let mut total = 0u64;
        let state = self.tables.read().unwrap().get(&key).cloned();
        if let Some(state) = state {
            let pending_seals = {
                let mut active_guard = state.active_segments.lock().unwrap();
                let keys_to_seal: Vec<String> = active_guard
                    .iter()
                    .filter(|(_, seg)| {
                        seg.total_rows > 0 && seg.current_size >= self.min_segment_seal_size()
                    })
                    .map(|(k, _)| k.clone())
                    .collect();
                extract_pending_seals(&state, &mut active_guard, &keys_to_seal)
            };
            total += self.seal_pending_writers_outside_locks(pending_seals, None)?;

            let mut active_guard = state.active_segments.lock().unwrap();
            for (_, seg) in active_guard.iter_mut() {
                if seg.total_rows > 0 || seg.buffered_rows > 0 {
                    seg.flush_buffer(&|path| self.invalidate_reader(path))?;
                    seg.flush_meta(&|path| self.invalidate_reader(path))?;
                    total += seg.total_rows;
                }
            }
        }
        Ok(total)
    }

    /// Flush and seal every non-empty active segment for one table, regardless
    /// of the normal minimum segment size. Close-of-day optimization needs the
    /// segments to become immutable so they are visible to the compactor.
    pub fn seal_table_active(&self, db: &str, table: &str) -> Result<u64> {
        let key = table_key(db, table);
        let state = self.tables.read().unwrap().get(&key).cloned();
        let Some(state) = state else {
            return Ok(0);
        };
        let pending_seals = {
            let mut active_guard = state.active_segments.lock().unwrap();
            let keys_to_seal = active_guard
                .iter()
                .filter(|(_, segment)| segment.total_rows > 0 || segment.buffered_rows > 0)
                .map(|(partition_key, _)| partition_key.clone())
                .collect::<Vec<_>>();
            extract_pending_seals(&state, &mut active_guard, &keys_to_seal)
        };
        self.seal_pending_writers_outside_locks(
            pending_seals,
            Some("sealing active segment for close-of-day optimization"),
        )
    }

    pub fn flush_partition_active(
        &self,
        db: &str,
        table: &str,
        partition_key: &str,
    ) -> Result<u64> {
        let key = table_key(db, table);
        let mut total = 0u64;
        let state = self.tables.read().unwrap().get(&key).cloned();
        if let Some(state) = state {
            let (pending_seal, should_seal) = {
                let mut active_guard = state.active_segments.lock().unwrap();
                let should_seal = active_guard.get(partition_key).is_some_and(|segment| {
                    segment.total_rows > 0 && segment.current_size >= self.min_segment_seal_size()
                });
                let pending_seal = if should_seal {
                    extract_pending_seals(&state, &mut active_guard, &[partition_key.to_string()])
                } else {
                    Vec::new()
                };
                (pending_seal, should_seal)
            };
            if should_seal {
                return self.seal_pending_writers_outside_locks(pending_seal, None);
            }
            let mut active_guard = state.active_segments.lock().unwrap();
            if let Some(segment) = active_guard.get_mut(partition_key) {
                if segment.total_rows > 0 || segment.buffered_rows > 0 {
                    segment.flush_buffer(&|path| self.invalidate_reader(path))?;
                    segment.flush_meta(&|path| self.invalidate_reader(path))?;
                    total = total.saturating_add(segment.total_rows);
                }
            }
        }
        Ok(total)
    }

    /// Seal the target table's active writers while its mutation lock is held.
    /// Unlike a checkpoint flush this deliberately leaves the table WAL alone:
    /// pending memtables may still depend on it.
    pub(crate) fn seal_table_active_under_table_lock(&self, db: &str, table: &str) -> Result<u64> {
        let key = table_key(db, table);
        let state = self.tables.read().unwrap().get(&key).cloned();
        let Some(state) = state else {
            return Ok(0);
        };
        let pending_seals = {
            let mut active_guard = state.active_segments.lock().unwrap();
            let keys_to_seal = active_guard
                .iter()
                .filter(|(_, segment)| segment.total_rows > 0 || segment.buffered_rows > 0)
                .map(|(partition_key, _)| partition_key.clone())
                .collect::<Vec<_>>();
            extract_pending_seals(&state, &mut active_guard, &keys_to_seal)
        };
        self.seal_pending_writers_outside_locks(pending_seals, None)
    }

    pub(crate) fn seal_partition_active_under_table_lock(
        &self,
        db: &str,
        table: &str,
        partition_key: &str,
    ) -> Result<u64> {
        let key = table_key(db, table);
        let state = self.tables.read().unwrap().get(&key).cloned();
        let Some(state) = state else {
            return Ok(0);
        };
        let pending_seal = {
            let mut active_guard = state.active_segments.lock().unwrap();
            let Some(segment) = active_guard.get(partition_key) else {
                return Ok(0);
            };
            if segment.total_rows == 0 && segment.buffered_rows == 0 {
                return Ok(0);
            }
            extract_pending_seals(&state, &mut active_guard, &[partition_key.to_string()])
        };
        self.seal_pending_writers_outside_locks(pending_seal, None)
    }

    pub(crate) fn seal_partition_active(
        &self,
        db: &str,
        table: &str,
        partition_key: &str,
    ) -> Result<u64> {
        let state = self.get_or_create_state(&table_key(db, table));
        let pending = self.with_partition_mutation_lock(db, table, partition_key, || {
            let mut active = state.active_segments.lock().unwrap();
            Ok(extract_pending_seals(
                &state,
                &mut active,
                &[partition_key.to_string()],
            ))
        })?;
        self.seal_pending_writers_outside_locks(pending, None)
    }

    pub fn flush_all_active(&self) -> Result<u64> {
        let mut total = 0u64;
        let states = self.table_states_snapshot();
        for state in states {
            let pending_seals = {
                let mut active_guard = state.active_segments.lock().unwrap();
                let keys_to_seal: Vec<String> = active_guard
                    .iter()
                    .filter(|(_, seg)| {
                        seg.total_rows > 0 && seg.current_size >= self.min_segment_seal_size()
                    })
                    .map(|(k, _)| k.clone())
                    .collect();
                extract_pending_seals(&state, &mut active_guard, &keys_to_seal)
            };
            total += self.seal_pending_writers_outside_locks(
                pending_seals,
                Some("sealing segment on flush (meets minimum size threshold)"),
            )?;

            let mut active_guard = state.active_segments.lock().unwrap();
            for (_, seg) in active_guard.iter_mut() {
                if seg.total_rows > 0 || seg.buffered_rows > 0 {
                    seg.flush_buffer(&|path| self.invalidate_reader(path))?;
                    seg.flush_meta(&|path| self.invalidate_reader(path))?;
                    total += seg.total_rows;
                    tracing::info!(
                        path = %seg.path.display(),
                        size_mb = seg.current_size / (1024 * 1024),
                        rows = seg.total_rows,
                        buffered = seg.buffered_rows,
                        "active segment flushed but kept open (below minimum seal size)"
                    );
                }
            }
        }

        Ok(total)
    }

    pub(super) fn periodic_flush_check(&self) -> Result<u64> {
        let now = Instant::now();
        let mut total = 0u64;
        let states = self.table_states_snapshot();
        for state in states {
            let mut active_guard = state.active_segments.lock().unwrap();
            for (_, seg) in active_guard.iter_mut() {
                if !seg.dirty_meta && seg.buffered_rows == 0 {
                    continue;
                }
                let idle = now.duration_since(seg.last_write_at).as_secs();
                if idle < FLUSH_IDLE_THRESHOLD_SECS {
                    continue;
                }
                if seg.buffered_rows > 0 {
                    seg.flush_buffer(&|path| self.invalidate_reader(path))?;
                }
                if seg.dirty_meta {
                    seg.flush_meta(&|path| self.invalidate_reader(path))?;
                }
                total += seg.total_rows;
            }
        }
        Ok(total)
    }

    pub fn begin_txn(&self) -> u64 {
        self.alloc_txn_id()
    }

    pub fn commit_txn(&self, txn_id: u64) -> Result<()> {
        tracing::debug!(txn_id, "transaction committed in storage layer");
        Ok(())
    }

    pub fn rollback_txn(&self, txn_id: u64) -> Result<()> {
        tracing::debug!(txn_id, "transaction rolled back in storage layer");
        Ok(())
    }
}

/// Extract the named writers from the active map under its lock, registering
/// each in the sealing registry so wide gates, readers and segment discovery
/// treat them as mid-seal until the lock-free seal finishes.
fn extract_pending_seals(
    state: &Arc<TableSegmentState>,
    active_guard: &mut std::sync::MutexGuard<'_, HashMap<String, ActiveSegmentWriter>>,
    keys: &[String],
) -> Vec<PendingSeal> {
    let mut pending = Vec::with_capacity(keys.len());
    for key in keys {
        if let Some(seg) = active_guard.remove(key) {
            state.register_sealing_segment(key, seg.path.clone());
            pending.push(PendingSeal::new(Arc::clone(state), key, seg));
        }
    }
    pending
}

/// Gather the selected rows of a batch (columnar take, no per-cell boxing).
pub(super) fn take_batch_rows(
    batch: &crate::types::batch::RecordBatch,
    indices: &[u32],
) -> crate::common::error::Result<crate::types::batch::RecordBatch> {
    let columns = batch
        .columns
        .iter()
        .map(|col| col.take(indices))
        .collect::<Vec<_>>();
    crate::types::batch::RecordBatch::try_new(batch.schema.clone(), columns)
}
