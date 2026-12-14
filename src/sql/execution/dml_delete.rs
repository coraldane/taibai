use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use crate::common::error::{Result, TaibaiError};
use crate::storage::catalog::schema::{PartitionType, TableMeta};
use crate::storage::core::memtable::{MemTable, TxnVisibility};
use crate::storage::index::index_manager::UniqueRowLocation;
use crate::storage::index::sort_key::compare_scalars_for_sort;
use crate::storage::partition::{
    parse_partition_key, partition_function::compute_partition_key_from_scalar,
};
use crate::storage::segment::delete_bitmap;
use crate::storage::segment::RangeOp;
use crate::storage::deletion_vector::StatementKind;
use crate::storage::segment_manager::{DeleteTarget, ProvisionalDeletes, SegmentManager};
use crate::types::batch::{RecordBatch, Schema};
use crate::types::scalar::ScalarValue;

use super::engine::{Engine, ExecResult};
use super::helpers::{eval_expr_to_scalar, eval_where_clause_batch};
use super::scan::cluster_prune;
use super::scan::row_filter::ClusterKeyBounds;
use crate::sql::parser::ast::{BinOp, Expr};

/// One segment touched by a REPLACE statement's conflict deletes: its path
/// and the complete delete state it reported before the statement. Restoring
/// that state rolls the deletes back.
pub(crate) type ReplaceSegmentFooterWrite = (PathBuf, Vec<u8>);

/// How one memtable was mutated by a statement, enough to roll it back.
pub(crate) enum MemtableDeleteBackup {
    /// Rows were logically masked in memory (the durable tail got an
    /// incremental `.del` sidecar at view coordinates). Rollback unmasks.
    Masked {
        memtable: Arc<MemTable>,
        positions: Vec<u32>,
    },
    /// The memtable had no live durable tail, so the statement had to
    /// persist its post-delete view; rollback swaps the prior view back.
    Replaced {
        memtable: Arc<MemTable>,
        batch: Arc<RecordBatch>,
    },
}

impl MemtableDeleteBackup {
    fn memtable(&self) -> &Arc<MemTable> {
        match self {
            Self::Masked { memtable, .. } | Self::Replaced { memtable, .. } => memtable,
        }
    }
}

#[derive(Default)]
pub(crate) struct ReplaceDeleteUndo {
    pub(crate) segment_footers: Vec<ReplaceSegmentFooterWrite>,
    /// 多腿发布出去的删除腿；替换行落盘之后拿它定稿。
    pub(crate) provisional: Option<ProvisionalDeletes>,
    pub(crate) deleted_rows: u64,
    pub(crate) deleted_locations: Vec<UniqueRowLocation>,
    /// Memtables mutated by the statement's delete legs, undone in reverse.
    pub(crate) memtable_backups: Vec<MemtableDeleteBackup>,
}

impl ReplaceDeleteUndo {
    pub(crate) fn deleted_rows(&self) -> u64 {
        self.deleted_rows
    }

    /// Memtables whose batches were filtered by this statement — the owners
    /// of any guarded `.del` sidecars, for guard cleanup after the
    /// statement's images become durable.
    pub(crate) fn guarded_memtables(&self) -> impl Iterator<Item = &Arc<MemTable>> {
        self.memtable_backups.iter().map(|backup| backup.memtable())
    }

    pub(crate) fn merge(&mut self, other: ReplaceDeleteUndo) {
        self.segment_footers.extend(other.segment_footers);
        self.provisional = other.provisional.or_else(|| self.provisional.take());
        self.deleted_rows += other.deleted_rows;
        self.deleted_locations.extend(other.deleted_locations);
        self.memtable_backups.extend(other.memtable_backups);
    }
}

pub(crate) fn restore_replace_memtable_undo(
    engine: &Engine,
    undo: &ReplaceDeleteUndo,
) -> Result<()> {
    let mut first_error = None;
    for backup in undo.memtable_backups.iter().rev() {
        let memtable = backup.memtable();
        match backup {
            MemtableDeleteBackup::Masked { positions, .. } => {
                memtable.unmark_rows_deleted(positions);
            }
            MemtableDeleteBackup::Replaced { batch, .. } => {
                if !memtable.replace_pending_batch(batch.clone()) {
                    let error = TaibaiError::Internal(
                        "REPLACE rollback could not restore a flushed memtable".to_string(),
                    );
                    tracing::error!(
                        db = memtable.db(),
                        table = memtable.table(),
                        "REPLACE rollback: memtable left pending state before restore"
                    );
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    continue;
                }
            }
        }
        let table_dir = engine.data_dir().join(memtable.db()).join(memtable.table());
        // Persist the pre-statement live view: it supersedes the guarded
        // sidecar and keeps the durable tail on the same coordinates as the
        // memtable's own (unmasked, compacted) batch.
        let view = memtable.read_snapshot_arc();
        let persisted = match view.as_ref() {
            Some(batch) if batch.num_rows() > 0 => crate::storage::core::durable_tail::persist(
                &table_dir,
                memtable.id(),
                memtable.partition_key(),
                batch,
            ),
            _ => crate::storage::core::durable_tail::clear(&table_dir, memtable.id()),
        };
        if let Err(error) = persisted {
            tracing::warn!(
                db = memtable.db(),
                table = memtable.table(),
                error = %error,
                "REPLACE rollback: failed to restore durable tail; flushing memtable"
            );
            if let Err(flush_error) = engine
                .batch_writer()
                .flush_memtable_restore_fallback_under_table_lock(memtable)
            {
                tracing::error!(
                    db = memtable.db(),
                    table = memtable.table(),
                    error = %flush_error,
                    "REPLACE rollback: fallback flush failed"
                );
                if first_error.is_none() {
                    first_error = Some(flush_error);
                }
                continue;
            }
            if first_error.is_none() {
                first_error = Some(error);
            }
        } else {
            // Compacting in-memory to the persisted view keeps future
            // sidecar coordinates aligned with the new tail generation.
            if let Some(batch) = view {
                memtable.replace_pending_batch(batch);
            }
            // The restored snapshot supersedes the guarded sidecar: the
            // rollback has decided the delete undone, so its guard must not
            // gate this memtable's flush any longer.
            crate::storage::core::durable_tail::clear_statement_guards(&table_dir, memtable.id());
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

pub(crate) struct ReplaceMemtableConflictPlan {
    pub(crate) memtable: Arc<MemTable>,
    /// Physical snapshot at planning time; `removed_positions` are absolute
    /// positions against it. The batch is no longer copied for the delete:
    /// the apply step marks these positions in the memtable's logical mask.
    pub(crate) original: Arc<RecordBatch>,
    pub(crate) removed_positions: Vec<u32>,
}

fn filter_batch_keep(batch: &RecordBatch, keep: &[bool], keep_count: usize) -> Result<RecordBatch> {
    let columns = batch
        .columns
        .iter()
        .map(|column| column.filter_by_mask_fast(keep, keep_count))
        .collect();
    RecordBatch::try_new(batch.schema.clone(), columns)
}

/// Find rows in the table's committed, non-transactional pending memtables
/// conflicting with `key_sets`. The caller holds the table mutation lock, so
/// no INSERT or flush can mutate the memtables between this plan and
/// `apply_replace_memtable_conflicts`. Conflict matching probes a lazily
/// built per-memtable key index (incrementally maintained across appends)
/// instead of rescanning every memtable row per statement.
pub(crate) fn plan_replace_memtable_conflicts(
    engine: &Engine,
    db: &str,
    table: &str,
    key_sets: &[(Vec<usize>, HashSet<Vec<ScalarValue>>)],
) -> Result<Vec<ReplaceMemtableConflictPlan>> {
    let mut plans = Vec::new();
    if key_sets.is_empty() {
        return Ok(plans);
    }
    for memtable in engine.memtable_manager().get_by_table(db, table) {
        if memtable.is_transactional() || memtable.visibility() != TxnVisibility::Committed {
            continue;
        }
        // Probe the PHYSICAL snapshot: the conflict index stores absolute
        // batch positions and stays valid across logical deletes, whose
        // masked rows the probe itself filters out.
        let planned = memtable.read_mutation_snapshot().ok().flatten().and_then(|batch| {
            if batch.num_rows() == 0 {
                return None;
            }
            let positions = engine
                .memtable_manager()
                .replace_key_conflicts(&memtable, key_sets, &batch);
            if positions.is_empty() {
                return None;
            }
            Some((batch, positions))
        });
        if let Some((original, removed_positions)) = planned {
            plans.push(ReplaceMemtableConflictPlan {
                memtable,
                original,
                removed_positions,
            });
        }
    }
    Ok(plans)
}

/// Scan the table's committed, non-transactional pending memtables for rows
/// matching the DELETE predicate. Reuses the REPLACE two-phase plan/apply
/// machinery so the physical removal and durable-tail rewrite are identical.
/// The single walk over a table's visible memtables shared by the DELETE
/// planner, auto-commit UPDATE, and transactional UPDATE: memtables visible
/// to the statement's transaction, optionally narrowed to one partition,
/// each yielded with
/// - its original snapshot (positions in plans, tombstone registrations and
///   events are absolute against this batch), and
/// - the registry's transaction-tombstone view of it (`live_positions`
///   maps view coordinates back to original ones; an identity view when
///   nothing is tombstoned — including every auto-commit statement).
///
/// The walk-and-view they used to re-derive per caller is
/// `TxnMutationRegistry::memtable_batch_visible_to_txn`; new memtable-side
/// consumers must iterate through here so the visibility rules stay in one
/// place.///
/// One segment's DELETE match result (auto-commit and deferred transactional
/// paths share the walk).
pub(crate) struct SegmentDeleteMatch {
    /// The segment's tombstone bitmap as it was before this statement —
    /// deferred-DML registration needs the pre-statement state.
    pub footer_bitmap: Vec<u8>,
    /// The working bitmap: footer tombstones + `seed_tombstones` + every
    /// newly matched row marked.
    pub new_bitmap: Vec<u8>,
    /// Absolute row ids newly matched by this statement, in row order.
    pub matched_ids: Vec<u64>,
}

#[allow(clippy::too_many_arguments)]
/// The shared per-segment DELETE match walk: seed the working bitmap from
/// the segment's footer tombstones plus `seed_tombstones` (tombstones
/// recorded by earlier statements of the same transaction), then walk row
/// groups — skipping fully-deleted ranges and zone-map-pruned groups —
/// marking every row the WHERE clause selects.
///
/// `need_batches` reads each candidate row group even without a WHERE
/// clause so batch-granularity consumers can run; the auto-commit path sets
/// it for change events and index maintenance, the transactional path leaves
/// it off for WHERE-less deletes (which today publish no events — nothing
/// was read to publish). `read_row_group` picks full vs projected reads;
/// `on_row_group` observes each candidate group's matches as
/// (in-group index, absolute row id) pairs against the read batch.
pub(crate) fn match_segment_for_delete(
    reader: &crate::storage::segment::SegmentReader,
    table_schema: &Schema,
    predicate: Option<&crate::storage::segment::RowGroupPredicate>,
    where_clause: Option<&Expr>,
    seed_tombstones: &[u64],
    need_batches: bool,
    read_row_group: impl Fn(&crate::storage::segment::SegmentReader, usize) -> Result<RecordBatch>,
    mut on_row_group: impl FnMut(&RecordBatch, &[(u32, u64)]) -> Result<()>,
) -> Result<SegmentDeleteMatch> {
    let total_rows = reader.row_count();
    let bitmap_bytes = total_rows.div_ceil(8) as usize;
    let footer_bitmap = reader.delete_bitmap().to_vec();
    let mut new_bitmap = vec![0u8; bitmap_bytes];
    let copy_len = footer_bitmap.len().min(bitmap_bytes);
    new_bitmap[..copy_len].copy_from_slice(&footer_bitmap[..copy_len]);
    for row_id in seed_tombstones {
        delete_bitmap::mark_deleted(&mut new_bitmap, *row_id);
    }
    // Re-anchor the catalog-space predicate onto this segment's footer zone
    // maps — positional use after a DROP/RENAME COLUMN prunes the WRONG row
    // groups. A column absent from this older segment carries its DEFAULT on
    // every row (default-fill semantics, shared with UPDATE/SELECT/COUNT):
    // zone maps cannot decide such clauses, so keep every row group a
    // candidate and let the row-wise mask on default-filled batches decide —
    // the silent "no match" used here dropped rows a DELETE had to remove.
    let aligned_predicate = match predicate {
        Some(pred) => {
            let clause_columns: Vec<usize> = pred
                .clauses
                .iter()
                .map(|clause| clause.column_index)
                .collect();
            if crate::storage::segment::reader::any_column_absent_in_schema(
                table_schema,
                reader.schema(),
                &clause_columns,
            ) {
                None
            } else {
                match reader.align_row_group_predicate(table_schema, pred) {
                    Ok(aligned) => Some(aligned),
                    // Out-of-range catalog index is an internal error, not a
                    // provable no-match: fail loudly instead of skipping the
                    // segment silently.
                    Err(error) => return Err(error),
                }
            }
        }
        None => None,
    };

    let mut matched_ids = Vec::new();
    let mut row_id: u64 = 0;
    for rg_idx in 0..reader.num_row_groups() {
        let rg_rows = reader.row_group_rows(rg_idx);
        if delete_bitmap::row_range_all_deleted(&new_bitmap, row_id, rg_rows) {
            row_id += rg_rows;
            continue;
        }
        if let Some(pred) = &aligned_predicate {
            if !pred.matches_row_group(&reader.zone_maps(rg_idx)) {
                row_id += rg_rows;
                continue;
            }
        }
        if where_clause.is_none() && !need_batches {
            // Delete-everything-in-the-group fast path: no batch is read, so
            // there is nothing for batch-granularity consumers to observe.
            for i in 0..rg_rows {
                if delete_bitmap::mark_deleted(&mut new_bitmap, row_id + i) {
                    matched_ids.push(row_id + i);
                }
            }
            row_id += rg_rows;
            continue;
        }
        let batch = read_row_group(reader, rg_idx)?;
        let mask = match where_clause {
            Some(where_expr) => eval_where_clause_batch(where_expr, &batch, &batch.schema)?,
            None => vec![true; batch.num_rows()],
        };
        let mut matched: Vec<(u32, u64)> = Vec::new();
        for (i, matches) in mask.into_iter().enumerate() {
            if matches && delete_bitmap::mark_deleted(&mut new_bitmap, row_id + i as u64) {
                matched.push((i as u32, row_id + i as u64));
            }
        }
        if !matched.is_empty() {
            on_row_group(&batch, &matched)?;
            matched_ids.extend(matched.iter().map(|(_, absolute)| *absolute));
        }
        row_id += batch.num_rows() as u64;
    }
    Ok(SegmentDeleteMatch {
        footer_bitmap,
        new_bitmap,
        matched_ids,
    })
}

pub(crate) fn for_each_visible_memtable(
    engine: &Engine,
    db: &str,
    table: &str,
    table_schema: &Schema,
    reader_txn_id: u64,
    narrowed_partition: Option<&str>,
    mut consume: impl FnMut(
        Arc<crate::storage::core::memtable::MemTable>,
        Arc<RecordBatch>,
        Arc<RecordBatch>,
        Option<Vec<u32>>,
    ) -> Result<()>,
) -> Result<()> {
    // Visible-to-this-transaction memtables: committed rows plus this
    // transaction's own uncommitted INSERTs (so a DELETE/UPDATE inside a
    // transaction reaches rows the same transaction just wrote). Rows of
    // other still-open transactions stay untouched.
    for memtable in engine
        .memtable_manager()
        .get_visible_to(db, table, reader_txn_id)
    {
        if let Some(key) = narrowed_partition {
            if memtable.partition_key() != key {
                continue;
            }
        }
        let Some(original) = memtable.read_mutation_snapshot()? else {
            continue;
        };
        if original.num_rows() == 0 {
            continue;
        }
        let (txn_view, txn_positions) = engine.txn_mutations().memtable_batch_visible_to_txn(
            reader_txn_id,
            &memtable,
            &original,
        )?;
        // Compose the memtable's logical delete mask into the transaction
        // view: the yielded view must hide masked rows, and `live_positions`
        // must keep mapping view coordinates back to `original` positions.
        let (view, live_positions) = if memtable.has_deleted_rows() {
            let deleted = memtable.deleted_rows_snapshot();
            match txn_positions {
                Some(map) => {
                    let kept: Vec<u32> = (0..map.len() as u32)
                        .filter(|index| !deleted.is_deleted(map[*index as usize]))
                        .collect();
                    if kept.len() == map.len() {
                        (txn_view, Some(map))
                    } else {
                        let view = txn_view.take_rows_shared(kept.clone().into())?;
                        let positions: Vec<u32> =
                            kept.into_iter().map(|index| map[index as usize]).collect();
                        (Arc::new(view), Some(positions))
                    }
                }
                None => {
                    let positions: Vec<u32> = (0..original.num_rows() as u32)
                        .filter(|position| !deleted.is_deleted(*position))
                        .collect();
                    if positions.len() == original.num_rows() {
                        (txn_view, None)
                    } else if let Some(view) = memtable.read_snapshot_arc() {
                        // Reuse the memtable's cached mask-filtered view
                        // instead of copying rows again per statement.
                        (view, Some(positions))
                    } else {
                        let view = txn_view.take_rows_shared(positions.clone().into())?;
                        (Arc::new(view), Some(positions))
                    }
                }
            }
        } else {
            (txn_view, txn_positions)
        };
        // A memtable recovered from a pre-ALTER durable tail keeps its
        // insert-time layout while the plan speaks catalog positions and
        // names. Align the view to the catalog before any consumer touches
        // it — the DELETE planner resolves predicate columns against
        // table_schema and would otherwise read the wrong physical column
        // after a DROP COLUMN shifted positions. Alignment is
        // row-preserving, so `live_positions` and the consumers'
        // absolute-position lifts stay valid. `original` stays untouched:
        // the memtable's own batch (and its tail) keep their layout until
        // an UPDATE swaps in an aligned replacement.
        let view = if crate::storage::core::memtable::batch_matches_schema(&view, table_schema) {
            view
        } else {
            Arc::new(crate::storage::core::memtable::align_batch_to_schema(
                &view,
                table_schema,
            )?)
        };
        consume(memtable, original, view, live_positions)?;
    }
    Ok(())
}

/// The caller holds the table mutation lock.
pub(crate) fn plan_delete_memtable_rows(
    engine: &Engine,
    db: &str,
    table: &str,
    where_clause: &Option<Expr>,
    table_schema: &Schema,
    target_partition_key: Option<&str>,
    reader_txn_id: u64,
) -> Result<Vec<ReplaceMemtableConflictPlan>> {
    let mut plans = Vec::new();
    let mut budget = super::dml_staging::MutationBudget::new();
    for_each_visible_memtable(
        engine,
        db,
        table,
        table_schema,
        reader_txn_id,
        target_partition_key,
        |memtable, original, view, live_positions| {
            if view.num_rows() == 0 {
                return Ok(());
            }
            // Propagate evaluation errors: swallowing them here used to make the
            // memtable look "no match", deleting segment rows while leaving the
            // memtable rows alive.
            let mask = match where_clause.as_ref() {
                Some(expr) => eval_where_clause_batch(expr, &view, table_schema)?,
                None => vec![true; view.num_rows()],
            };
            // Lift the matches back to absolute positions in the original batch
            // so plans, tombstone registrations and delete events all speak the
            // same coordinate system.
            let mut absolute_mask = vec![false; original.num_rows()];
            for (filtered_idx, &matches) in mask.iter().enumerate() {
                if matches {
                    let absolute = live_positions
                        .as_ref()
                        .map_or(filtered_idx as u32, |map| map[filtered_idx]);
                    absolute_mask[absolute as usize] = true;
                }
            }
            let removed = absolute_mask.iter().filter(|matches| **matches).count();
            if removed > 0 {
                let removed_positions = absolute_mask
                    .iter()
                    .enumerate()
                    .filter_map(|(row_idx, matches)| matches.then_some(row_idx as u32))
                    .collect::<Vec<_>>();
                budget.charge(removed_positions.len() * 4)?;
                plans.push(ReplaceMemtableConflictPlan {
                    memtable,
                    original,
                    removed_positions,
                });
            }
            Ok(())
        },
    )?;
    Ok(plans)
}

/// Apply previously planned memtable conflict deletes: mask the removed rows
/// logically and rewrite the durable tail so crash recovery cannot resurrect
/// them. The durable delete runs under a statement guard naming the staged
/// replacement rows' watermark: until those rows are durable, a crash must
/// roll this delete back instead of losing the replaced rows. On any failure
/// everything applied so far is restored before the error is returned.
pub(crate) fn apply_replace_memtable_conflicts(
    engine: &Engine,
    db: &str,
    table: &str,
    plans: Vec<ReplaceMemtableConflictPlan>,
    watermark: &[crate::storage::deletion_vector::ImageDurabilityCheck],
) -> Result<ReplaceDeleteUndo> {
    let mut undo = ReplaceDeleteUndo::default();
    if plans.is_empty() {
        return Ok(undo);
    }
    // Drain group-committed tail appends so no in-flight INSERT delta can land
    // after a rewritten tail snapshot.
    engine.batch_writer().drain_table_tail(db, table)?;
    let table_dir = engine.data_dir().join(db).join(table);
    for plan in plans {
        let removed = plan.removed_positions.len() as u64;
        if plan.memtable.state() != crate::storage::core::memtable::MemTableState::Pending {
            let _ = restore_replace_memtable_undo(engine, &undo);
            return Err(TaibaiError::Internal(
                "REPLACE conflict delete raced with a memtable flush".to_string(),
            ));
        }
        // A transactional memtable has no durable tail yet — its rows only
        // reach the tail at COMMIT — so only committed memtables touch a
        // tail here. Masking is exactly what ROLLBACK/abort needs to undo.
        if plan.memtable.is_transactional() {
            if !plan.memtable.mark_rows_deleted(&plan.removed_positions) {
                let _ = restore_replace_memtable_undo(engine, &undo);
                return Err(TaibaiError::Internal(
                    "REPLACE conflict delete raced with a memtable flush".to_string(),
                ));
            }
            undo.memtable_backups.push(MemtableDeleteBackup::Masked {
                memtable: plan.memtable,
                positions: plan.removed_positions,
            });
            undo.deleted_rows += removed;
            continue;
        }
        // The tail the sidecar will delete from is the decoded view (mask
        // filtered), so the sidecar must name view coordinates, not the
        // physical positions the plan speaks.
        let view = plan
            .memtable
            .read_snapshot_arc()
            .unwrap_or_else(|| plan.original.clone());
        let visible = plan.memtable.visible_positions(&plan.removed_positions);
        match crate::storage::core::durable_tail::delete_rows_guarded(
            &table_dir,
            plan.memtable.id(),
            &visible,
            watermark,
        ) {
            Ok(true) => {
                // Guarded incremental delete landed: a sidecar costs
                // O(affected rows) instead of rewriting the whole tail
                // snapshot, and its statement guard lets recovery drop it
                // while the staged replacement rows are not yet durable —
                // the crash window between this fsync and the commit's tail
                // fsync.
                if !plan.memtable.mark_rows_deleted(&plan.removed_positions) {
                    let _ = crate::storage::core::durable_tail::persist(
                        &table_dir,
                        plan.memtable.id(),
                        plan.memtable.partition_key(),
                        &view,
                    );
                    crate::storage::core::durable_tail::clear_statement_guards(
                        &table_dir,
                        plan.memtable.id(),
                    );
                    let _ = restore_replace_memtable_undo(engine, &undo);
                    return Err(TaibaiError::Internal(
                        "REPLACE conflict delete raced with a memtable flush".to_string(),
                    ));
                }
                undo.memtable_backups.push(MemtableDeleteBackup::Masked {
                    memtable: plan.memtable,
                    positions: plan.removed_positions,
                });
                undo.deleted_rows += removed;
            }
            Ok(false) => {
                // No live tail: recovery cannot resurrect masked rows of
                // earlier statements either, so compact the memtable to its
                // post-delete view and persist that as the first generation.
                // Masked rows stay excluded, keeping earlier deletes
                // effective.
                let mut keep = vec![true; view.num_rows()];
                for &index in &visible {
                    keep[index as usize] = false;
                }
                let filtered = match filter_batch_keep(&view, &keep, keep.len() - visible.len()) {
                    Ok(filtered) => Arc::new(filtered),
                    Err(error) => {
                        let _ = restore_replace_memtable_undo(engine, &undo);
                        return Err(error);
                    }
                };
                let persisted = if filtered.num_rows() == 0 {
                    crate::storage::core::durable_tail::clear(&table_dir, plan.memtable.id())
                } else {
                    crate::storage::core::durable_tail::persist(
                        &table_dir,
                        plan.memtable.id(),
                        plan.memtable.partition_key(),
                        &filtered,
                    )
                };
                if let Err(error) = persisted {
                    let _ = restore_replace_memtable_undo(engine, &undo);
                    return Err(error);
                }
                if !plan.memtable.replace_pending_batch(filtered) {
                    let _ = crate::storage::core::durable_tail::persist(
                        &table_dir,
                        plan.memtable.id(),
                        plan.memtable.partition_key(),
                        &view,
                    );
                    let _ = restore_replace_memtable_undo(engine, &undo);
                    return Err(TaibaiError::Internal(
                        "REPLACE conflict delete raced with a memtable flush".to_string(),
                    ));
                }
                undo.memtable_backups.push(MemtableDeleteBackup::Replaced {
                    memtable: plan.memtable,
                    batch: view,
                });
                undo.deleted_rows += removed;
            }
            Err(error) => {
                let _ = restore_replace_memtable_undo(engine, &undo);
                return Err(error);
            }
        }
    }
    Ok(undo)
}

/// Incremental unique-index bookkeeping for DELETE: per-index key sets and
/// segment row locations of every deleted row, applied as location
/// tombstones plus key removals after the physical delete, instead of
/// invalidating the snapshots and forcing a full-table rebuild.
/// Upper bound on per-statement precise index maintenance. Deletes larger
/// than this abandon incremental bookkeeping and fall back to one wholesale
/// snapshot invalidation, where a single amortized rebuild is cheaper than
/// recording every deleted row.
const MAX_PRECISELY_MAINTAINED_DELETE_ROWS: usize = 65_536;

pub(crate) struct DeleteIndexMaintenance {
    indexes: Vec<(String, Vec<usize>)>,
    /// Key-column positions inside a full-schema batch, per index.
    schema_key_positions: Vec<Vec<usize>>,
    keys: Vec<HashSet<Vec<ScalarValue>>>,
    /// Interned segment paths: one String per segment touched by the
    /// statement, referenced by id from `locations`. Recording one String
    /// clone per deleted row allocated the same path up to 65k times per
    /// statement.
    segment_paths: Vec<String>,
    /// (segment id into `segment_paths`, absolute row id) of every recorded
    /// row.
    locations: Vec<(u32, u64)>,
    maintained: bool,
    rows_seen: usize,
    key_bytes: usize,
    key_budget: usize,
}

impl DeleteIndexMaintenance {
    pub(crate) fn plan(table_meta: &TableMeta, schema: &Schema) -> Self {
        let mut indexes = Vec::new();
        for index in &table_meta.unique_indexes {
            let indices = index
                .columns
                .iter()
                .map(|column| schema.index_of(column))
                .collect::<Option<Vec<_>>>();
            if let Some(indices) = indices {
                indexes.push((index.name.clone(), indices));
            }
        }
        let primary_indices = schema
            .columns
            .iter()
            .enumerate()
            .filter(|(_, column)| column.primary_key)
            .map(|(idx, _)| idx)
            .collect::<Vec<_>>();
        if !primary_indices.is_empty() {
            indexes.push((
                crate::storage::index::index_manager::PRIMARY_LOCATION_INDEX_NAME.to_string(),
                primary_indices,
            ));
        }
        let schema_key_positions = indexes.iter().map(|(_, indices)| indices.clone()).collect();
        let keys = vec![HashSet::new(); indexes.len()];
        Self {
            indexes,
            schema_key_positions,
            keys,
            segment_paths: Vec::new(),
            locations: Vec::new(),
            maintained: true,
            rows_seen: 0,
            key_bytes: 0,
            key_budget: (crate::storage::core::txn_mutations::txn_mutation_budget_bytes() / 8)
                .min(8 * 1024 * 1024) as usize,
        }
    }

    /// Return the id of `path` in the statement's segment table, interning it
    /// on first sight.
    pub(crate) fn intern_segment(&mut self, path: &str) -> u32 {
        if let Some(pos) = self
            .segment_paths
            .iter()
            .position(|existing| existing == path)
        {
            return pos as u32;
        }
        self.segment_paths.push(path.to_string());
        (self.segment_paths.len() - 1) as u32
    }

    fn has_indexes(&self) -> bool {
        !self.indexes.is_empty()
    }

    pub(crate) fn still_maintaining(&self) -> bool {
        self.maintained && self.has_indexes()
    }

    /// Schema-space key column positions per maintained index, for callers
    /// (the UPDATE reinsert path) recording rows from catalog-ordered
    /// batches outside this module.
    pub(crate) fn schema_key_positions(&self) -> &[Vec<usize>] {
        &self.schema_key_positions
    }

    fn abandon_precise_maintenance(&mut self) {
        self.maintained = false;
        for keys in &mut self.keys {
            *keys = HashSet::new();
        }
        self.locations = Vec::new();
        self.key_bytes = 0;
    }

    fn retain_key(&mut self, index: usize, key: Vec<ScalarValue>) {
        if !self.maintained || self.keys[index].contains(&key) {
            return;
        }
        let bytes = key.capacity() * std::mem::size_of::<ScalarValue>()
            + key
                .iter()
                .map(super::spill::scalar_heap_bytes)
                .sum::<usize>()
            + 64;
        if self.key_bytes.saturating_add(bytes) > self.key_budget {
            self.abandon_precise_maintenance();
            return;
        }
        self.key_bytes += bytes;
        self.keys[index].insert(key);
    }

    fn admit_row(&mut self) -> bool {
        if !self.has_indexes() || !self.maintained {
            return false;
        }
        if self.rows_seen >= MAX_PRECISELY_MAINTAINED_DELETE_ROWS {
            self.abandon_precise_maintenance();
            return false;
        }
        self.rows_seen += 1;
        true
    }

    /// Row-group projection covering the WHERE columns plus every index key
    /// column. Identical to the predicate-only projection when the table has
    /// no unique indexes.
    fn projection(&self, predicate_projection: &[usize]) -> Vec<usize> {
        if !self.has_indexes() {
            return predicate_projection.to_vec();
        }
        let mut projection = predicate_projection.to_vec();
        for (_, indices) in &self.indexes {
            projection.extend(indices.iter().copied());
        }
        projection.sort_unstable();
        projection.dedup();
        projection
    }

    /// For each index, the positions of its key columns inside the merged
    /// row-group projection.
    fn projected_key_positions(&self, projection: &[usize]) -> Vec<Vec<usize>> {
        self.indexes
            .iter()
            .map(|(_, indices)| {
                indices
                    .iter()
                    .map(|index| {
                        projection
                            .iter()
                            .position(|projected| projected == index)
                            .expect("projection contains every index key column")
                    })
                    .collect()
            })
            .collect()
    }

    fn record_memtable_rows(&mut self, plans: &[ReplaceMemtableConflictPlan]) {
        for plan in plans {
            for &row_idx in &plan.removed_positions {
                if !self.admit_row() {
                    return;
                }
                self.record_keys_from_positions(&plan.original, row_idx as usize);
            }
        }
    }

    /// Retire changed resident keys through the same maintenance plan as
    /// segment keys. Unchanged indexes keep their existing placeholders.
    pub(crate) fn record_memtable_update(
        &mut self,
        batch: &RecordBatch,
        rows: &[u32],
        assigned: &std::collections::HashMap<usize, ScalarValue>,
    ) {
        for &row in rows {
            if !self.admit_row() {
                return;
            }
            for idx in 0..self.indexes.len() {
                let columns = &self.indexes[idx].1;
                if !columns.iter().any(|column| assigned.contains_key(column)) {
                    continue;
                }
                let key: Vec<_> = columns
                    .iter()
                    .map(|&c| batch.columns[c].scalar(row as usize))
                    .collect();
                if key.iter().all(|value| !value.is_null()) {
                    self.retain_key(idx, key);
                }
            }
        }
    }

    fn record_keys_from_positions(&mut self, batch: &RecordBatch, row_idx: usize) {
        for index_offset in 0..self.schema_key_positions.len() {
            let key_positions = &self.schema_key_positions[index_offset];
            let mut key = Vec::with_capacity(key_positions.len());
            let mut valid = true;
            for &position in key_positions {
                let value = batch.scalar(row_idx, position).unwrap_or_else(|| {
                    ScalarValue::null_for_type(batch.schema.columns[position].data_type)
                });
                if value.is_null() {
                    valid = false;
                    break;
                }
                key.push(value);
            }
            if valid {
                self.retain_key(index_offset, key);
            }
        }
    }

    pub(crate) fn record_segment_row(
        &mut self,
        segment_id: u32,
        row_id: u64,
        batch: &RecordBatch,
        row_idx: usize,
        projected_positions: &[Vec<usize>],
    ) {
        if !self.admit_row() {
            return;
        }
        self.locations.push((segment_id, row_id));
        for (index_offset, key_positions) in projected_positions.iter().enumerate() {
            let mut key = Vec::with_capacity(key_positions.len());
            let mut valid = true;
            for &position in key_positions {
                let value = batch.scalar(row_idx, position).unwrap_or_else(|| {
                    ScalarValue::null_for_type(batch.schema.columns[position].data_type)
                });
                if value.is_null() {
                    valid = false;
                    break;
                }
                key.push(value);
            }
            if valid {
                self.retain_key(index_offset, key);
            }
        }
    }

    /// Publishes the recorded maintenance. Any failure means the caller must
    /// fall back to wholesale snapshot invalidation.
    pub(crate) fn apply(&self, engine: &Engine, db: &str, table: &str) -> bool {
        if !self.has_indexes() {
            return true;
        }
        if !self.maintained {
            return false;
        }
        let locations: Vec<UniqueRowLocation> = self
            .locations
            .iter()
            .map(|(segment_id, row_id)| UniqueRowLocation {
                segment_path: self.segment_paths[*segment_id as usize].clone(),
                row_id: *row_id,
            })
            .collect();
        for (index_offset, (index_name, _)) in self.indexes.iter().enumerate() {
            let snapshot_missing = || {
                matches!(
                    engine
                        .index_manager()
                        .unique_index_columns(db, table, index_name),
                    Ok(None)
                )
            };
            match engine.index_manager().append_unique_index_tombstones(
                db,
                table,
                index_name,
                locations.clone(),
            ) {
                Ok(true) => {}
                Ok(false) if snapshot_missing() => {}
                Ok(false) => return false,
                Err(error) => {
                    tracing::warn!(
                        db,
                        table,
                        index = %index_name,
                        error = %error,
                        "DELETE failed to append index tombstones; falling back to invalidation"
                    );
                    return false;
                }
            }
            let keys = self.keys[index_offset].iter().cloned().collect::<Vec<_>>();
            if index_name == crate::storage::index::index_manager::PRIMARY_LOCATION_INDEX_NAME {
                engine.index_manager().remove_primary_keys(db, table, &keys);
            }
            match engine
                .index_manager()
                .remove_unique_index_keys(db, table, index_name, &keys)
            {
                Ok(true) => {}
                Ok(false) if snapshot_missing() => {}
                Ok(false) => return false,
                Err(error) => {
                    tracing::warn!(
                        db,
                        table,
                        index = %index_name,
                        error = %error,
                        "DELETE failed to remove index keys; falling back to invalidation"
                    );
                    return false;
                }
            }
        }
        true
    }
}

pub fn exec_delete(
    engine: &Engine,
    db: &str,
    table: &str,
    where_clause: &Option<Expr>,
    reader_txn_id: u64,
) -> Result<ExecResult> {
    if reader_txn_id > 0 {
        return super::txn_dml::exec_delete_in_txn(engine, db, table, where_clause, reader_txn_id);
    }

    let ctx = super::txn_dml::DmlStatementContext::plan(engine, db, table, where_clause)?;
    let resolved_where_clause = &ctx.resolved_where;
    let table_schema = &ctx.table_schema;
    let table_meta = &ctx.table_meta;
    let target_partition_key = ctx.narrowed_partition();
    let predicate = ctx.predicate.as_ref();
    let predicate_projection = &ctx.predicate_projection;

    super::txn_dml::refuse_auto_commit_dml_while_pinned(engine, db, table)?;

    // Join the INSERT/REPLACE writer protocol: the probe→publish window on
    // the INSERT side is guarded by this striped lock, so row-rewriting
    // statements must hold it too (index maintenance, footer rewrites, and
    // snapshot invalidation below are invisible to a concurrent INSERT probe
    // otherwise). Acquired before any table/partition mutation lock to keep
    // the global order constraint_insert_lock → mutation lock identical to
    // the INSERT path; REPLACE holds the same lock across its own body and
    // never re-enters exec_delete, so the mutex stays acquirable.
    let _constraint_guard = super::dml_insert::acquire_constraint_insert_lock(db, table)?;

    let table_dir = engine.data_dir().join(db).join(table);
    let mgr = engine.segment_mgr();
    let mut total_deleted: u64 = 0;

    engine.batch_writer().checkpoint_before_rewrite(
        db,
        table,
        crate::storage::core::batch_writer::RewriteEstimate::SidecarMutation,
    )?;

    // From here the statement rewrites memtables and segment tails; the work
    // is no longer safely abortable, so cancellation checks stop firing.
    crate::common::query_cancel::enter_committing_phase();

    let mut index_maintenance = DeleteIndexMaintenance::plan(table_meta, table_schema);

    let mut delete_body = || -> Result<bool> {
        // In-lock re-check: the fn-top gate races a transaction registering
        // its pin under this lock; deleting rows under a fresh pin would
        // corrupt that transaction's COMMIT.
        super::txn_dml::refuse_auto_commit_dml_while_pinned(engine, db, table)?;
        // Deleted-row batches for the change feed (segments + memtables).
        let mut deleted_events = super::helpers::ChangeEventBuffer::new("delete", db, table);
        // Memtable-resident rows are removed in place (no forced flush),
        // mirroring the REPLACE conflict path; durable tails are rewritten
        // so crash recovery cannot resurrect deleted rows.
        let memtable_plans = plan_delete_memtable_rows(
            engine,
            db,
            table,
            resolved_where_clause,
            table_schema,
            target_partition_key.filter(|key| !key.is_empty()),
            reader_txn_id,
        )?;
        if !memtable_plans.is_empty() {
            index_maintenance.record_memtable_rows(&memtable_plans);
            // Collect memtable-resident deleted rows for the change feed
            // before the plans are consumed.
            if engine.pubsub().has_subscribers() {
                for plan in &memtable_plans {
                    deleted_events.push(&plan.original, &plan.removed_positions);
                }
            }
        }

        let mut segment_files = if table_dir.exists() {
            prune_segments_by_partition(
                mgr.discover_visible_segments(&table_dir)?,
                resolved_where_clause,
                table_schema,
                table_meta,
            )
        } else {
            Vec::new()
        };
        if let Some(pred) = predicate {
            segment_files =
                prune_segments_by_cluster_key(segment_files, mgr, table_schema, table_meta, pred)?;
        }
        // Point-DELETE fast path: a WHERE that is exactly a full PK/unique
        // equality resolves the affected segments through the location
        // index instead of zone-map pruning across every candidate segment.
        // The located rows are still re-verified by the predicate
        // evaluation below; memtable-resident matches are left to the
        // memtable leg above, which always runs.
        if let Some(located) = point_delete_segments(
            engine,
            db,
            table,
            resolved_where_clause,
            table_schema,
            table_meta,
        )? {
            segment_files = located;
        }
        // When change subscribers exist the deleted rows themselves must
        // be published, so row groups are read with every column instead of
        // the key-only projection; index key positions then map to the full
        // schema directly.
        let publish_deletes = engine.pubsub().has_subscribers();
        let key_projection = if publish_deletes {
            Vec::new()
        } else {
            index_maintenance.projection(predicate_projection)
        };
        let projected_key_positions =
            index_maintenance.projected_key_positions(&if key_projection.is_empty() {
                (0..table_schema.columns.len()).collect::<Vec<_>>()
            } else {
                key_projection.clone()
            });
        // Key positions of the FULL catalog-order batch: the fallback read
        // for a segment whose footer predates a projected (WHERE/key) column.
        let full_schema_key_positions = index_maintenance
            .projected_key_positions(&(0..table_schema.columns.len()).collect::<Vec<_>>());
        let mut planned_footers = Vec::new();
        let mut budget = super::dml_staging::MutationBudget::new();
        for plan in &memtable_plans {
            budget.charge(plan.removed_positions.len() * 4)?;
        }
        for seg_path in segment_files {
            let (new_bitmap, new_deleted_count, prev_deleted) = {
                let reader = mgr.open_reader_cached(&seg_path)?;
                let total_rows = reader.row_count();
                if total_rows == 0 {
                    continue;
                }
                if let Some(pred) = predicate {
                    if !super::helpers::segment_may_match(&reader, table_schema, Some(pred)) {
                        continue;
                    }
                }
                // A footer predating a projected column cannot serve the
                // narrow read: degrade this segment to the full aligned read
                // (defaults filled) and map index keys to their catalog
                // positions.
                let segment_drifts = !key_projection.is_empty()
                    && crate::storage::segment::reader::any_column_absent_in_schema(
                        table_schema,
                        reader.schema(),
                        &key_projection,
                    );
                let key_positions = if segment_drifts {
                    &full_schema_key_positions
                } else {
                    &projected_key_positions
                };
                let segment_id = index_maintenance
                    .still_maintaining()
                    .then(|| index_maintenance.intern_segment(&seg_path.to_string_lossy()));
                let prev_deleted = reader.deleted_row_count();
                let maintaining = index_maintenance.still_maintaining();
                let outcome = match_segment_for_delete(
                    &reader,
                    table_schema,
                    predicate,
                    resolved_where_clause.as_ref(),
                    &[],
                    publish_deletes || maintaining,
                    |reader, rg_idx| {
                        // Name-based read: the batch carries catalog defs in
                        // request order, so key positions and WHERE evaluation
                        // stay correct on pre-DDL footers.
                        if key_projection.is_empty() || segment_drifts {
                            reader.read_row_group_columns_aligned(rg_idx, table_schema)
                        } else {
                            reader.read_row_group_columns(rg_idx, table_schema, &key_projection)
                        }
                    },
                    |batch, matched| {
                        if publish_deletes {
                            let deleted_rows: Vec<u32> =
                                matched.iter().map(|(idx, _)| *idx).collect();
                            deleted_events.push(batch, &deleted_rows);
                        }
                        if let Some(segment_id) = segment_id {
                            for (idx, absolute) in matched {
                                index_maintenance.record_segment_row(
                                    segment_id,
                                    *absolute,
                                    batch,
                                    *idx as usize,
                                    key_positions,
                                );
                            }
                        }
                        Ok(())
                    },
                )?;
                let new_deleted_count = prev_deleted + outcome.matched_ids.len() as u64;

                (outcome.new_bitmap, new_deleted_count, prev_deleted)
            };

            if new_deleted_count == prev_deleted {
                continue;
            }

            budget.charge(new_bitmap.len())?;
            planned_footers.push((seg_path, new_bitmap, new_deleted_count, prev_deleted));
        }

        // Plan every fallible read/evaluation before publishing any delete.
        // A broken later segment cannot strand earlier memtable deletions.
        if !memtable_plans.is_empty() {
            // Auto-commit DELETE is a single-leg statement: no replacement
            // images exist, so the memtable sidecar needs no guard (an empty
            // watermark writes none).
            let undo = apply_replace_memtable_conflicts(engine, db, table, memtable_plans, &[])?;
            total_deleted += undo.deleted_rows();
        }
        // 一条语句的删除一起发布：删除向量日志只写一条记录、落盘一次，之后所有段
        // 一起生效，不会留下删了一半的表。
        let targets: Vec<DeleteTarget> = planned_footers
            .iter()
            .map(|(path, bitmap, ..)| DeleteTarget {
                path: path.clone(),
                bitmap: bitmap.clone(),
            })
            .collect();
        let publication = match mgr.publish_deletes(&targets, &StatementKind::Final) {
            Ok(publication) => publication,
            Err(error) => {
                // 部分生效：上面的 memtable 删除已经落盘，段上的删除一条都没发出去。
                // 索引快照按保守处理整体作废；catalog 必须反映已生效的删除，否则
                // row_count 永远漂高（成功路径的递减在 Err 时被跳过）。
                engine
                    .index_manager()
                    .invalidate_primary_key_index(db, table);
                let unique_index_names = table_meta
                    .unique_indexes
                    .iter()
                    .map(|index| index.name.clone())
                    .collect::<Vec<_>>();
                engine
                    .index_manager()
                    .invalidate_table_unique_index_snapshots(db, table, &unique_index_names);
                if total_deleted > 0 {
                    engine.invalidate_hot_store(db, table);
                    if let Err(error) = engine.retract_deleted_rows(db, table, total_deleted, true) {
                        tracing::warn!(
                            db,
                            table,
                            error = %error,
                            "catalog row_count save after DELETE deferred (best-effort)"
                        );
                    }
                }
                return Err(error);
            }
        };
        for (outcome, (_, _, _, prev_deleted)) in publication.outcomes.iter().zip(&planned_footers) {
            total_deleted += outcome.deleted_count.saturating_sub(*prev_deleted);
        }

        if total_deleted > 0 {
            engine.invalidate_hot_store(db, table);
        }

        // Publish the deleted rows as change events only after every footer
        // rewrite succeeded (errors return above), so subscribers never see
        // deletions that did not physically happen. Each batch is a separate
        // event: batches from different sources may carry different schemas
        // (ALTER TABLE ADD COLUMN is metadata-only), and merging them by
        // column index would panic or mix columns.
        if publish_deletes && total_deleted > 0 {
            for batch in deleted_events.batches {
                engine
                    .pubsub()
                    .publish_change(crate::pubsub::ChangeKind::Delete, db, table, batch);
            }
        }

        // C22: the catalog row_count decrement runs INSIDE the table
        // mutation lock (same order as the partial-error path above: table
        // lock → catalog write lock), after every segment/memtable operation
        // of the statement. Doing it after releasing the lock raced DDL's
        // catalog save — a lost update let row_count drift upward forever.
        // The save itself shares the INSERT path's debounce gate: a burst of
        // DELETEs serializes the catalog JSON once per window, and every
        // later save (flush checkpoint, DDL, next due DML) is a full
        // snapshot of current memory, so deferral cannot lose the decrement.
        if total_deleted > 0 {
            engine.retract_deleted_rows(db, table, total_deleted, true)?;
        }

        Ok(index_maintenance.apply(engine, db, table))
    };

    let indexes_maintained = match target_partition_key.filter(|key| !key.is_empty()) {
        Some(partition) => {
            mgr.with_partition_set_mutation_lock(db, table, &[partition], &mut delete_body)?
        }
        None => mgr.with_table_mutation_lock(db, table, &mut delete_body)?,
    };

    if total_deleted > 0 {
        // Footer rewrites bump the content epoch inside the
        // `rewrite_delete_footer` primitive itself, so the transactional
        // COMMIT path (which rewrites the same footers) gets identical
        // freshness without remembering to call anything.
        if !indexes_maintained {
            tracing::warn!(
                db,
                table,
                deleted_rows = total_deleted,
                "DELETE fell back to unique-index snapshot invalidation"
            );
            engine
                .index_manager()
                .invalidate_primary_key_index(db, table);
            let unique_index_names = table_meta
                .unique_indexes
                .iter()
                .map(|index| index.name.clone())
                .collect::<Vec<_>>();
            engine
                .index_manager()
                .invalidate_table_unique_index_snapshots(db, table, &unique_index_names);
        } else {
            engine
                .index_manager()
                .invalidate_primary_key_cache(db, table);
        }
        // The row_count decrement + catalog save itself moved INTO the
        // mutation-lock window (C22, above in delete_body); only the index
        // cache work remains here.
    }

    Ok(ExecResult::Ok {
        rows_affected: total_deleted,
    })
}

pub(crate) fn prune_segments_by_partition(
    segment_files: Vec<PathBuf>,
    where_clause: &Option<Expr>,
    schema: &Schema,
    table_meta: &TableMeta,
) -> Vec<PathBuf> {
    if !table_meta.is_partitioned() {
        return segment_files;
    }
    let Some(target_key) = delete_partition_eq_key(where_clause, schema, table_meta) else {
        return segment_files;
    };
    if target_key.is_empty() {
        return segment_files;
    }

    segment_files
        .into_iter()
        .filter(|path| {
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                return true;
            };
            match parse_partition_key(name) {
                Some(key) => key == target_key,
                None => true,
            }
        })
        .collect()
}

pub(crate) fn prune_segments_by_cluster_key(
    segment_files: Vec<PathBuf>,
    mgr: &SegmentManager,
    schema: &Schema,
    table_meta: &TableMeta,
    predicate: &crate::storage::segment::RowGroupPredicate,
) -> Result<Vec<PathBuf>> {
    if segment_files.len() <= 1 {
        return Ok(segment_files);
    }
    let Some(bounds) = cluster_key_bounds(schema, table_meta, predicate) else {
        return Ok(segment_files);
    };
    let Some((start, end)) =
        cluster_prune::cluster_segment_range(&segment_files, mgr, schema, &bounds)
    else {
        return Ok(segment_files);
    };
    if start > end {
        return Ok(Vec::new());
    }
    Ok(segment_files[start..=end].to_vec())
}

fn cluster_key_bounds(
    schema: &Schema,
    table_meta: &TableMeta,
    predicate: &crate::storage::segment::RowGroupPredicate,
) -> Option<ClusterKeyBounds> {
    let key_col = table_meta.cluster_key.first()?;
    let key_col_idx = schema.index_of(key_col)?;

    let mut lower: Option<(ScalarValue, bool)> = None;
    let mut upper: Option<(ScalarValue, bool)> = None;
    for clause in &predicate.clauses {
        if clause.column_index != key_col_idx {
            continue;
        }
        match clause.op {
            RangeOp::Eq => {
                return Some(ClusterKeyBounds::single(
                    key_col_idx,
                    Some((clause.value.clone(), true)),
                    Some((clause.value.clone(), true)),
                ));
            }
            RangeOp::Gt => set_tighter_lower(&mut lower, clause.value.clone(), false),
            RangeOp::Ge => set_tighter_lower(&mut lower, clause.value.clone(), true),
            RangeOp::Lt => set_tighter_upper(&mut upper, clause.value.clone(), false),
            RangeOp::Le => set_tighter_upper(&mut upper, clause.value.clone(), true),
        }
    }

    if lower.is_some() || upper.is_some() {
        Some(ClusterKeyBounds::single(key_col_idx, lower, upper))
    } else {
        None
    }
}

fn set_tighter_lower(
    current: &mut Option<(ScalarValue, bool)>,
    candidate: ScalarValue,
    inclusive: bool,
) {
    let replace = match current {
        Some((value, current_inclusive)) => match compare_scalars_for_sort(&candidate, value) {
            std::cmp::Ordering::Greater => true,
            std::cmp::Ordering::Equal => !inclusive && *current_inclusive,
            std::cmp::Ordering::Less => false,
        },
        None => true,
    };
    if replace {
        *current = Some((candidate, inclusive));
    }
}

fn set_tighter_upper(
    current: &mut Option<(ScalarValue, bool)>,
    candidate: ScalarValue,
    inclusive: bool,
) {
    let replace = match current {
        Some((value, current_inclusive)) => match compare_scalars_for_sort(&candidate, value) {
            std::cmp::Ordering::Less => true,
            std::cmp::Ordering::Equal => !inclusive && *current_inclusive,
            std::cmp::Ordering::Greater => false,
        },
        None => true,
    };
    if replace {
        *current = Some((candidate, inclusive));
    }
}

pub(crate) fn delete_partition_eq_key(
    where_clause: &Option<Expr>,
    schema: &Schema,
    table_meta: &TableMeta,
) -> Option<String> {
    let expr = where_clause.as_ref()?;
    let pk_idx = table_meta.get_partition_column_index()?;
    let pk_col = &schema.columns.get(pk_idx)?.name;
    let literal_expr = find_eq_literal_for_column(expr, pk_col)?;
    let scalar = eval_expr_to_scalar(literal_expr, &schema.columns[pk_idx].data_type).ok()?;

    match table_meta.partition_type {
        PartitionType::Day
        | PartitionType::Month
        | PartitionType::Year
        | PartitionType::Hash
        | PartitionType::Mod => Some(compute_partition_key_from_scalar(
            &table_meta.partition_strategy(),
            &scalar,
        )),
        PartitionType::Value => scalar.to_text(),
        PartitionType::None => None,
    }
}

/// A pure point predicate: the WHERE clause is EXACTLY a conjunction of
/// `column = literal` equalities covering one full primary key or unique
/// index — nothing else. Returns the probe-able key with the owning index's
/// name, so a DELETE can resolve the affected segments through the
/// maintained location index instead of scanning every candidate segment.
/// Anything richer (ranges, OR, extra conditions) returns `None` and the
/// caller keeps its pruned scan.
pub(crate) fn point_delete_key(
    where_clause: &Option<Expr>,
    schema: &Schema,
    table_meta: &TableMeta,
) -> Option<(String, Vec<ScalarValue>)> {
    let expr = where_clause.as_ref()?;

    // Split the conjunction; every leaf must be a `column = literal`.
    let mut leaves = Vec::new();
    collect_conjunction_leaves(expr, &mut leaves);
    let mut equalities: Vec<(&str, &Expr)> = Vec::with_capacity(leaves.len());
    for leaf in leaves {
        let Expr::BinaryOp { left, op, right } = leaf else {
            return None;
        };
        if *op != BinOp::Eq {
            return None;
        }
        let (name, literal) = if matches!(right.as_ref(), Expr::Literal(_))
            && column_ref_name(left).is_some()
        {
            (column_ref_name(left)?, right.as_ref())
        } else if matches!(left.as_ref(), Expr::Literal(_)) && column_ref_name(right).is_some() {
            (column_ref_name(right)?, left.as_ref())
        } else {
            return None;
        };
        equalities.push((name, literal));
    }
    if equalities.is_empty() {
        return None;
    }

    // Candidate key layouts: the primary key, then every unique index.
    let mut candidates: Vec<(String, Vec<usize>)> = Vec::new();
    let primary: Vec<usize> = table_meta
        .columns
        .iter()
        .enumerate()
        .filter_map(|(index, column)| column.primary_key.then_some(index))
        .collect();
    if !primary.is_empty() {
        candidates.push((
            crate::storage::index::index_manager::PRIMARY_LOCATION_INDEX_NAME.to_string(),
            primary,
        ));
    }
    for index in &table_meta.unique_indexes {
        let indices = index
            .columns
            .iter()
            .map(|column| schema.index_of(column))
            .collect::<Option<Vec<_>>>()?;
        candidates.push((index.name.clone(), indices));
    }

    for (index_name, indices) in candidates {
        if indices.len() != equalities.len() {
            continue;
        }
        let mut key = Vec::with_capacity(indices.len());
        let mut matched_all = true;
        for &idx in &indices {
            let column = &schema.columns[idx];
            let Some((_, literal)) = equalities
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(&column.name))
            else {
                matched_all = false;
                break;
            };
            match eval_expr_to_scalar(literal, &column.data_type) {
                Ok(value) => key.push(value),
                Err(_) => {
                    matched_all = false;
                    break;
                }
            }
        }
        if matched_all {
            return Some((index_name, key));
        }
    }
    None
}

fn collect_conjunction_leaves<'a>(expr: &'a Expr, leaves: &mut Vec<&'a Expr>) {
    match expr {
        Expr::BinaryOp { left, op, right } if *op == BinOp::And => {
            collect_conjunction_leaves(left, leaves);
            collect_conjunction_leaves(right, leaves);
        }
        _ => leaves.push(expr),
    }
}

fn column_ref_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Column(name) => Some(name.as_str()),
        Expr::QualifiedColumn { column, .. } => Some(column.as_str()),
        _ => None,
    }
}

/// Point-DELETE segment narrowing: probe the location index named by
/// [`point_delete_key`] and return exactly the segments holding the key.
/// `Ok(None)` (not a point predicate, or no index snapshot) keeps the
/// caller's pruned scan; `Ok(Some(vec![]))` means the key lives nowhere in
/// the segments — memtable-resident markers carry an empty segment path and
/// are left to the memtable leg, which always runs.
///
/// The located rows are NOT trusted for deletion: the caller's predicate
/// evaluation re-verifies them, so a stale location can never delete an
/// unrelated live row.
pub(crate) fn point_delete_segments(
    engine: &Engine,
    db: &str,
    table: &str,
    where_clause: &Option<Expr>,
    schema: &Schema,
    table_meta: &TableMeta,
) -> Result<Option<Vec<std::path::PathBuf>>> {
    let Some((index_name, key)) = point_delete_key(where_clause, schema, table_meta) else {
        return Ok(None);
    };
    match engine.index_manager().unique_key_locations(
        db,
        table,
        &index_name,
        std::iter::once(&key),
    )? {
        Some(locations) => {
            let mut segments = locations
                .into_iter()
                .filter(|location| !location.segment_path.is_empty())
                .map(|location| std::path::PathBuf::from(location.segment_path))
                .filter(|path| path.is_file())
                .collect::<Vec<_>>();
            segments.sort();
            segments.dedup();
            Ok(Some(segments))
        }
        // No maintained snapshot for the index: keep the pruned scan.
        None => Ok(None),
    }
}

fn find_eq_literal_for_column<'a>(expr: &'a Expr, column: &str) -> Option<&'a Expr> {
    match expr {
        Expr::BinaryOp { left, op, right } if *op == BinOp::And => {
            find_eq_literal_for_column(left, column)
                .or_else(|| find_eq_literal_for_column(right, column))
        }
        Expr::BinaryOp { left, op, right } if *op == BinOp::Eq => {
            if expr_matches_column(left, column) && matches!(right.as_ref(), Expr::Literal(_)) {
                return Some(right);
            }
            if expr_matches_column(right, column) && matches!(left.as_ref(), Expr::Literal(_)) {
                return Some(left);
            }
            None
        }
        _ => None,
    }
}

fn expr_matches_column(expr: &Expr, column: &str) -> bool {
    match expr {
        Expr::Column(name) => name.eq_ignore_ascii_case(column),
        Expr::QualifiedColumn { column: name, .. } => name.eq_ignore_ascii_case(column),
        _ => false,
    }
}

#[cfg(test)]
#[path = "dml_delete_test.rs"]
mod tests;
