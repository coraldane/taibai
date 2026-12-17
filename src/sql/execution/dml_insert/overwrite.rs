//! `INSERT OVERWRITE`: atomically replace every row of the partitions the
//! incoming rows belong to.
//!
//! The statement reuses REPLACE's staged-image protocol. The replacement
//! rows are staged invisibly in a private transaction; every visible segment
//! of a covered partition is published under ONE provisional delete
//! statement carrying that staging's durability watermark; the covered
//! committed memtables are masked through the same plan/apply pair REPLACE
//! uses; the staging then commits. Readers before the commit see only the
//! old rows, after it only the new ones — a crash in between rolls the whole
//! statement back at startup.
//!
//! Scope restriction: on a partitioned table every primary/unique key must
//! include the partition column. The statement deletes whole partitions and
//! therefore cannot detect key conflicts with live rows in partitions it did
//! not touch; requiring the partition column inside each key makes such a
//! conflict impossible.

use super::write::{
    exec_materialized_insert_batch, materialize_insert_values, partition_row_indices,
    rollback_replace_under_table_lock,
};
use super::*;
use crate::sql::execution::dml_delete::{
    apply_replace_memtable_conflicts, ReplaceDeleteUndo, ReplaceMemtableConflictPlan,
};
use crate::storage::core::memtable::TxnVisibility;
use crate::storage::deletion_vector::{ImageDurabilityCheck, StatementKind};
use crate::storage::partition::partition::parse_partition_key;
use crate::storage::segment_manager::DeleteTarget;
use std::collections::HashSet;
use std::path::PathBuf;

pub fn exec_insert_overwrite(
    engine: &Engine,
    db: &str,
    table: &str,
    columns: &[String],
    values: &[Vec<Expr>],
    timezone_offset_hours: i32,
    txn_id: u64,
) -> Result<ExecResult> {
    if txn_id > 0 {
        return Err(TaibaiError::Sql(
            "INSERT OVERWRITE is not supported inside an explicit transaction".to_string(),
        ));
    }
    // Same pin-exclusion as REPLACE: masking memtable rows shifts positions,
    // which would make an open transaction's COMMIT delete the wrong rows.
    if engine.txn_mutations().table_has_pins(db, table) {
        return Err(TaibaiError::ResourceBusy(format!(
            "table '{}.{}' is pinned by an open transaction; retry after it commits or rolls back",
            db, table
        )));
    }

    let _unique_guard = acquire_constraint_insert_lock(db, table)?;
    let MaterializedInsert {
        table_meta,
        schema,
        batch,
        missing_auto_inc,
    } = materialize_insert_values(
        engine,
        db,
        table,
        columns,
        values,
        timezone_offset_hours,
    )?;
    // Covered partitions are derived from the incoming rows, so a statement
    // that inserts nothing overwrites nothing.
    if batch.num_rows() == 0 {
        return Ok(ExecResult::Ok { rows_affected: 0 });
    }

    let unique = unique_constraints(&table_meta, &schema)?;
    let pk_indices = primary_key_indices(&schema);
    let mut key_constraints = Vec::new();
    if !pk_indices.is_empty() {
        key_constraints.push((
            crate::storage::index::index_manager::PRIMARY_LOCATION_INDEX_NAME.to_string(),
            pk_indices.clone(),
        ));
    }
    key_constraints.extend(unique.iter().cloned());
    ensure_overwrite_key_scope(&table_meta, &key_constraints)?;

    let covered: HashSet<String> = partition_row_indices(&table_meta, &batch)
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    if !table_meta.partition_key.is_empty() && covered.len() == 1 && covered.contains("") {
        return Err(TaibaiError::Sql(format!(
            "INSERT OVERWRITE cannot derive partition keys for table '{}.{}'",
            db, table
        )));
    }
    let inserted_rows = batch.num_rows() as u64;

    // Existence markers for the replacement rows, published only after the
    // staged insert commits (the same protocol as REPLACE).
    let mut publish_entries =
        build_unique_index_entries_for_batch(&table_meta, &schema, &batch, &unique)?;
    if !pk_indices.is_empty() {
        publish_entries.push((
            crate::storage::index::index_manager::PRIMARY_LOCATION_INDEX_NAME.to_string(),
            primary_location_entries_for_batch(&schema, &batch, &pk_indices),
        ));
    }

    let internal_txn_id = engine.alloc_txn_id();
    let (deleted, undo, pending_commits) = engine.segment_mgr().with_table_mutation_lock(
        db,
        table,
        || {
            crate::sql::execution::txn_dml::refuse_auto_commit_dml_while_pinned(engine, db, table)?;
            let staged_images = match crate::sql::execution::dml_staging::stage_image_transaction(
                engine,
                db,
                table,
                internal_txn_id,
                |staged_txn| {
                    exec_materialized_insert_batch(
                        engine,
                        db,
                        table,
                        &table_meta,
                        schema,
                        batch,
                        staged_txn,
                        false,
                        false,
                        false,
                        true,
                        missing_auto_inc,
                        false,
                        false,
                    )
                    .map(|_| ())
                },
            ) {
                Ok(staged) => staged,
                Err((staged_txn, error)) => {
                    if let Err(rollback_error) = engine.batch_writer().rollback_txn(staged_txn) {
                        tracing::warn!(
                            db,
                            table,
                            txn_id = staged_txn,
                            error = %rollback_error,
                            "INSERT OVERWRITE staged-insert rollback failed; staged rows may linger invisibly"
                        );
                    }
                    let _ = engine.txn_mutations().remove(staged_txn);
                    return Err(error);
                }
            };
            let watermark = staged_images.watermark;

            let (mut undo, dead_paths) = match delete_covered_partitions_under_table_lock(
                engine,
                db,
                table,
                &covered,
                watermark.as_slice(),
            ) {
                Ok(result) => result,
                Err(error) => {
                    // The delete leg publishes atomically: nothing was
                    // deleted. Discard the staged rows. Best effort — the
                    // original error wins.
                    if let Err(rollback_error) = engine.batch_writer().rollback_txn(internal_txn_id) {
                        tracing::warn!(
                            db,
                            table,
                            txn_id = internal_txn_id,
                            error = %rollback_error,
                            "INSERT OVERWRITE staged-insert rollback after failed partition delete failed"
                        );
                    }
                    let _ = engine.txn_mutations().remove(internal_txn_id);
                    return Err(error);
                }
            };
            // The resident hot store is append-only and cannot remove the
            // overwritten rows. Drop it so subsequent reads rebuild from the
            // authoritative segments plus memtables.
            engine.hot_store_manager().remove(db, table);
            let (memtable_plans, removed_keys) =
                plan_overwrite_memtable_rows(engine, db, table, &covered, &key_constraints)?;
            match apply_replace_memtable_conflicts(
                engine,
                db,
                table,
                memtable_plans,
                watermark.as_slice(),
            ) {
                Ok(memtable_undo) => undo.merge(memtable_undo),
                Err(error) => {
                    if let Err(rollback_error) = rollback_replace_under_table_lock(
                        engine,
                        db,
                        table,
                        &table_meta,
                        internal_txn_id,
                        &undo,
                    ) {
                        tracing::warn!(
                            db,
                            table,
                            error = %rollback_error,
                            "INSERT OVERWRITE rollback after failed memtable overwrite failed"
                        );
                    }
                    return Err(error);
                }
            }
            let deleted = undo.deleted_rows();

            let pending_commits = match engine
                .batch_writer()
                .commit_txn_submit_under_table_lock(internal_txn_id)
            {
                Ok(pending_commits) => pending_commits,
                Err(error) if error.requires_commit_recovery() => return Err(error),
                Err(error) => {
                    rollback_replace_under_table_lock(
                        engine,
                        db,
                        table,
                        &table_meta,
                        internal_txn_id,
                        &undo,
                    )?;
                    return Err(error);
                }
            };

            // The rows are committed: retire the fully-dead segments and the
            // overwritten memtable keys, then publish the replacement rows'
            // existence markers. A failure downgrades to a wholesale
            // snapshot invalidation (the next probe rebuilds); the statement
            // itself is already committed and must not fail here.
            maintain_overwrite_indexes(
                engine,
                db,
                table,
                &table_meta,
                &dead_paths,
                &removed_keys,
                publish_entries,
            );

            Ok((deleted, undo, pending_commits))
        },
    )?;

    if let Err(error) = engine
        .batch_writer()
        .wait_pending_tail_commits(pending_commits)
    {
        if error.requires_commit_recovery() {
            return Err(error);
        }
        let rollback_result = engine
            .segment_mgr()
            .with_table_mutation_lock(db, table, || {
                rollback_replace_under_table_lock(
                    engine,
                    db,
                    table,
                    &table_meta,
                    internal_txn_id,
                    &undo,
                )
            });
        if let Err(rollback_error) = rollback_result {
            tracing::warn!(
                db,
                table,
                error = %rollback_error,
                "failed to restore overwritten rows after durable commit failure"
            );
        }
        return Err(error);
    }

    // The staged replacement rows are durable: the segment deletes and the
    // memtable masks are unconditionally correct. Settling is keyed by the
    // statement's own number, so it cannot touch a later statement's deletes.
    if let Some(provisional) = &undo.provisional {
        engine.segment_mgr().settle_deletes(provisional);
    }
    {
        let table_dir = engine.data_dir().join(db).join(table);
        for memtable in undo.guarded_memtables() {
            crate::storage::core::durable_tail::clear_statement_guards(&table_dir, memtable.id());
        }
    }
    let _ = engine.txn_mutations().remove(internal_txn_id);

    super::replace::finalize_replace_delete(engine, db, table, &table_meta, &undo)?;
    engine.record_inserted_rows(db, table, inserted_rows as i64, false, true)?;
    if table_meta.columns.iter().any(|column| column.auto_increment) {
        engine.persist_auto_increment_next_value(db, table, false)?;
    }
    // INSERT OVERWRITE writes through its own internal transaction and never
    // mirrors into the hot store; retire the resident fast path.
    engine.invalidate_hot_store(db, table);

    Ok(ExecResult::Ok {
        rows_affected: deleted + inserted_rows,
    })
}

/// Delete every live row of the covered partitions' visible segments as ONE
/// provisional statement. Returns the undo journal plus the paths that are
/// now fully dead (their index entries can be retired immediately).
fn delete_covered_partitions_under_table_lock(
    engine: &Engine,
    db: &str,
    table: &str,
    covered: &HashSet<String>,
    watermark: &[ImageDurabilityCheck],
) -> Result<(ReplaceDeleteUndo, Vec<String>)> {
    let mut undo = ReplaceDeleteUndo::default();
    let table_dir = engine.data_dir().join(db).join(table);
    if !table_dir.exists() {
        return Ok((undo, Vec::new()));
    }
    let mgr = engine.segment_mgr();
    // (发布前的完整删除状态, 目标段)。先把所有段读好再一起发布：任何一个段读
    // 失败时，没有删除发出去。
    let mut footer_backups: Vec<(PathBuf, Vec<u8>)> = Vec::new();
    let mut targets: Vec<DeleteTarget> = Vec::new();
    let mut deleted_rows = 0u64;
    for seg_path in mgr.discover_visible_segments(&table_dir)? {
        // Unpartitioned segments (regular `seg_*.dat`, and the writer's
        // fallback bucket for rows without a derivable key) belong to the
        // empty partition key.
        let partition_key = seg_path
            .file_name()
            .and_then(|name| parse_partition_key(&name.to_string_lossy()))
            .unwrap_or_default();
        if !covered.contains(&partition_key) {
            continue;
        }
        // Opening through the mutable path lands any row groups the active
        // writer has buffered but not yet published, so no in-flight row is
        // missed.
        let reader = mgr.open_reader_cached(&seg_path)?;
        let total_rows = reader.row_count();
        if total_rows == 0 {
            continue;
        }
        let old_bitmap = reader.delete_bitmap().to_vec();
        if reader.deleted_row_count() >= total_rows {
            // Already fully dead; maintenance handles its physical removal.
            continue;
        }
        let mut new_bitmap = vec![0xFFu8; total_rows.div_ceil(8) as usize];
        let tail_bits = (total_rows % 8) as u32;
        if tail_bits != 0 {
            if let Some(last) = new_bitmap.last_mut() {
                *last = ((1u16 << tail_bits) - 1) as u8;
            }
        }
        deleted_rows += total_rows - reader.deleted_row_count();
        footer_backups.push((seg_path.clone(), old_bitmap));
        targets.push(DeleteTarget {
            path: seg_path,
            bitmap: new_bitmap,
        });
    }
    if targets.is_empty() {
        return Ok((undo, Vec::new()));
    }
    // ONE provisional statement: crash recovery either keeps every delete
    // (the staged replacement rows are durable) or revives every old row.
    let publication = mgr.publish_deletes(
        &targets,
        &StatementKind::Provisional(watermark.to_vec()),
    )?;
    let dead_paths = targets
        .iter()
        .map(|target| target.path.to_string_lossy().to_string())
        .collect();
    undo.segment_footers = footer_backups;
    undo.provisional = publication.provisional;
    undo.deleted_rows = deleted_rows;
    Ok((undo, dead_paths))
}

/// Every live row of the covered partitions' committed memtables, plus the
/// unique-key values of those rows (the memtable's placeholder index entries
/// are removed by key; a retired segment path cannot cover them).
fn plan_overwrite_memtable_rows(
    engine: &Engine,
    db: &str,
    table: &str,
    covered: &HashSet<String>,
    key_constraints: &[(String, Vec<usize>)],
) -> Result<(
    Vec<ReplaceMemtableConflictPlan>,
    Vec<(String, Vec<Vec<ScalarValue>>)>,
)> {
    let mut plans = Vec::new();
    let mut removed_keys: Vec<(String, Vec<Vec<ScalarValue>>)> = key_constraints
        .iter()
        .map(|(name, _)| (name.clone(), Vec::new()))
        .collect();
    for memtable in engine.memtable_manager().get_by_table(db, table) {
        if memtable.is_transactional() || memtable.visibility() != TxnVisibility::Committed {
            continue;
        }
        if !covered.contains(memtable.partition_key()) {
            continue;
        }
        let batch = match memtable.read_mutation_snapshot().map_err(|error| {
            TaibaiError::Storage(format!(
                "cannot read memtable {} for INSERT OVERWRITE: {}",
                memtable.id(),
                error
            ))
        })? {
            Some(batch) => batch,
            None => continue,
        };
        if batch.num_rows() == 0 {
            continue;
        }
        let mask = memtable
            .has_deleted_rows()
            .then(|| memtable.deleted_rows_snapshot());
        let mut positions = Vec::new();
        for row in 0..batch.num_rows() {
            let position = row as u32;
            if mask
                .as_ref()
                .is_some_and(|mask| mask.is_deleted(position))
            {
                continue;
            }
            positions.push(position);
            for ((_, indices), (_, keys)) in key_constraints.iter().zip(removed_keys.iter_mut()) {
                if let Some(key) = non_null_key_at(&batch, row, indices) {
                    keys.push(key);
                }
            }
        }
        if positions.is_empty() {
            continue;
        }
        plans.push(ReplaceMemtableConflictPlan {
            memtable,
            original: batch,
            removed_positions: positions,
        });
    }
    Ok((plans, removed_keys))
}

fn non_null_key_at(batch: &RecordBatch, row: usize, indices: &[usize]) -> Option<Vec<ScalarValue>> {
    let mut key = Vec::with_capacity(indices.len());
    for &column in indices {
        let value = batch.scalar(row, column)?;
        if value.is_null() {
            return None;
        }
        key.push(value);
    }
    Some(key)
}

/// On a partitioned table every primary/unique key must include the
/// partition column: overwrite deletes whole partitions and never probes for
/// conflicts in partitions outside the covered set.
fn ensure_overwrite_key_scope(
    table_meta: &crate::storage::catalog::schema::TableMeta,
    key_constraints: &[(String, Vec<usize>)],
) -> Result<()> {
    if table_meta.partition_key.is_empty() {
        return Ok(());
    }
    let partition_index = table_meta
        .get_partition_column_index_cached()
        .or_else(|| {
            table_meta
                .columns
                .iter()
                .position(|column| column.name.eq_ignore_ascii_case(&table_meta.partition_key))
        })
        .ok_or_else(|| {
            TaibaiError::Internal(format!(
                "table '{}.{}' has an unresolvable partition column",
                table_meta.database, table_meta.name
            ))
        })?;
    for (name, indices) in key_constraints {
        if !indices.is_empty() && !indices.contains(&partition_index) {
            return Err(TaibaiError::Sql(format!(
                "INSERT OVERWRITE of partitioned table '{}.{}' requires every primary/unique key \
                 to include the partition column '{}'; key '{}' does not, so rows overwritten in \
                 one partition could conflict with live keys in another",
                table_meta.database, table_meta.name, table_meta.partition_key, name
            )));
        }
    }
    Ok(())
}

/// Post-commit index maintenance. The overwritten segments are 100% dead, so
/// their location-index entries are retired by path (O(#segments)); the
/// memtable-resident rows' placeholder entries are removed by key. The
/// replacement rows' existence markers go out last, so a key that survives
/// the overwrite (present in both old and new rows) keeps its new marker.
/// Any failure downgrades to a wholesale snapshot invalidation: the probe
/// rebuilds from segments plus memtables, which is always correct.
fn maintain_overwrite_indexes(
    engine: &Engine,
    db: &str,
    table: &str,
    table_meta: &crate::storage::catalog::schema::TableMeta,
    dead_paths: &[String],
    removed_keys: &[(String, Vec<Vec<ScalarValue>>)],
    publish_entries: Vec<(String, Vec<crate::storage::index::index_manager::UniqueIndexEntry>)>,
) {
    let mut index_names = vec![
        crate::storage::index::index_manager::PRIMARY_LOCATION_INDEX_NAME.to_string(),
    ];
    index_names.extend(
        table_meta
            .unique_indexes
            .iter()
            .map(|index| index.name.clone()),
    );
    let mut failed = false;
    if let Err(error) = engine
        .index_manager()
        .retire_segment_paths(db, table, &index_names, dead_paths)
    {
        tracing::warn!(
            db,
            table,
            error = %error,
            "INSERT OVERWRITE failed to retire overwritten segment paths"
        );
        failed = true;
    }
    if !failed {
        for (index_name, keys) in removed_keys {
            if keys.is_empty() {
                continue;
            }
            match engine
                .index_manager()
                .remove_unique_index_keys(db, table, index_name, keys)
            {
                Ok(true) => {}
                Ok(false) => {
                    failed = true;
                    break;
                }
                Err(error) => {
                    tracing::warn!(
                        db,
                        table,
                        index = %index_name,
                        error = %error,
                        "INSERT OVERWRITE failed to remove overwritten memtable keys"
                    );
                    failed = true;
                    break;
                }
            }
        }
    }
    engine.index_manager().invalidate_primary_key_cache(db, table);
    if failed {
        engine
            .index_manager()
            .invalidate_table_unique_index_snapshots(db, table, &index_names);
        return;
    }
    if let Err(error) = append_unique_index_entries_after_insert(engine, db, table, publish_entries) {
        tracing::warn!(
            db,
            table,
            error = %error,
            "failed to publish INSERT OVERWRITE unique-index entries; invalidating indexes"
        );
        engine
            .index_manager()
            .invalidate_table_unique_index_snapshots(db, table, &index_names);
    }
}
