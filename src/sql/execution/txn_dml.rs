//! DELETE and UPDATE inside an explicit transaction.
//!
//! Statement time only *plans*: matched segment rows are recorded as
//! tombstone row ids and matched rows of committed memtables as batch
//! positions in the `TxnMutationRegistry`; UPDATE additionally appends the
//! new row images to the transaction's own memtable (visible to this
//! transaction only). ROLLBACK drops the registry entry — no durable state
//! was touched, which also makes a crash equivalent to ROLLBACK. COMMIT
//! materializes everything under the table mutation locks right before the
//! memtable visibility flip, publishing to the same deletion vectors as
//! auto-commit DML.
//!
//! Scope: tables with primary keys, unique or secondary indexes, HOT
//! acceleration or TTL are rejected — index tombstones and hot-mirror
//! accounting have no deferred path yet.

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::common::error::{Result, TaibaiError};
use crate::storage::catalog::schema::TableMeta;
use crate::storage::deletion_vector::StatementKind;
use crate::storage::segment_manager::{DeleteTarget, ProvisionalDeletes};
use crate::storage::core::memtable::MemTable;
use crate::storage::core::txn_mutations::{filter_batch_excluding_positions, TxnMutations};
use crate::storage::segment::delete_bitmap;
use crate::types::batch::{RecordBatch, Schema};

use super::dml_delete::{
    delete_partition_eq_key, plan_delete_memtable_rows, prune_segments_by_cluster_key,
    prune_segments_by_partition,
};
use super::engine::{Engine, ExecResult};
use super::helpers::{build_row_group_predicate, collect_expr_column_indices};
use crate::sql::parser::ast::{Assignment, Expr};

/// Reject tables whose indexes or acceleration paths have no deferred-DML
/// story yet (see module docs).
pub(crate) fn ensure_txn_dml_supported(table_meta: &TableMeta) -> Result<()> {
    let reject = |what: &str| -> Result<()> {
        Err(TaibaiError::Sql(format!(
            "DML on table '{}.{}' inside an explicit transaction is not supported \
             ({}); commit or roll back first",
            table_meta.database, table_meta.name, what
        )))
    };
    if table_meta.columns.iter().any(|column| column.primary_key) {
        return reject("PRIMARY KEY");
    }
    if !table_meta.unique_indexes.is_empty() {
        return reject("UNIQUE index");
    }
    if !table_meta.secondary_indexes.is_empty() {
        return reject("secondary index");
    }
    if table_meta.hot_time_column.is_some() {
        return reject("HOT table");
    }
    if table_meta.ttl.is_some() {
        return reject("TTL table");
    }
    Ok(())
}

/// C8: charge one newly materialized UPDATE row image against the
/// transaction's in-memory mutation budget, checking INCREMENTALLY per row
/// group instead of first materializing everything and only failing at
/// write-back. The estimate doubles `estimated_size_bytes` to approximate
/// the gather/clone/append overhead around the raw column bytes. This is an
/// early checkpoint only — the write path keeps its authoritative charge
/// against the same budget, unchanged.
fn charge_updated_image_bytes(total: &mut u64, image: &RecordBatch) -> Result<()> {
    *total = total.saturating_add((image.estimated_size_bytes() as u64).saturating_mul(2));
    let budget = crate::storage::core::txn_mutations::txn_mutation_budget_bytes();
    if *total > budget {
        return Err(TaibaiError::ResourceBusy(format!(
            "transaction UPDATE materialized {} bytes of updated row images, exceeding the {} byte in-memory mutation budget before write-back; commit or roll back and split the work",
            *total, budget
        )));
    }
    Ok(())
}

/// Apply the staged tombstone registrations for one in-transaction DELETE or
/// UPDATE, unwinding what already applied if a registration fails so COMMIT
/// cannot materialize a half-statement (a statement that failed midway used
/// to leave registered tombstones behind, silently deleting rows whose
/// replacement images never appeared). Registrations are corruption-class
/// failures only — the budget pre-check made their charges non-failing —
/// but the unwind keeps even that path reversible.
fn apply_staged_tombstones(
    engine: &Engine,
    reader_txn_id: u64,
    db: &str,
    table: &str,
    partitions: &Option<Vec<String>>,
    staged_segment_tombstones: &[(std::path::PathBuf, Vec<u8>, Vec<u64>)],
    staged_memtable_tombstones: &[(Arc<crate::storage::core::memtable::MemTable>, Vec<u32>)],
) -> Result<()> {
    let mut applied_segments: Vec<(std::path::PathBuf, Vec<u64>)> = Vec::new();
    for (seg_path, footer_bitmap, ids) in staged_segment_tombstones {
        if let Err(error) = engine.txn_mutations().register_segment_tombstones(
            reader_txn_id,
            db,
            table,
            partitions.as_deref(),
            seg_path,
            footer_bitmap,
            ids.iter().copied(),
        ) {
            for (path, applied_ids) in &applied_segments {
                engine.txn_mutations().unregister_segment_tombstones(
                    reader_txn_id,
                    db,
                    table,
                    path,
                    applied_ids,
                );
            }
            return Err(error);
        }
        applied_segments.push((seg_path.clone(), ids.clone()));
    }
    let mut applied_memtables: Vec<(uuid::Uuid, Vec<u32>)> = Vec::new();
    for (memtable, positions) in staged_memtable_tombstones {
        if let Err(error) = engine.txn_mutations().register_memtable_tombstones(
            reader_txn_id,
            db,
            table,
            partitions.as_deref(),
            Arc::clone(memtable),
            positions.iter().copied(),
        ) {
            for (path, applied_ids) in &applied_segments {
                engine.txn_mutations().unregister_segment_tombstones(
                    reader_txn_id,
                    db,
                    table,
                    path,
                    applied_ids,
                );
            }
            for (applied_id, applied_positions) in &applied_memtables {
                engine.txn_mutations().unregister_memtable_tombstones(
                    reader_txn_id,
                    db,
                    table,
                    *applied_id,
                    applied_positions,
                );
            }
            return Err(error);
        }
        applied_memtables.push((memtable.id(), positions.clone()));
    }
    Ok(())
}

/// Shared UPDATE front matter: refuse partition-key assignment, then resolve
/// subqueries in the SET values (exactly like the WHERE clause inside
/// `DmlStatementContext::plan` — without it, a SET subquery would reach the
/// evaluator as an opaque expression). Both auto-commit UPDATE and
/// in-transaction UPDATE run this before touching any state.
pub(crate) fn plan_update_assignments(
    engine: &Engine,
    db: &str,
    assignments: &[Assignment],
    table_meta: &crate::storage::catalog::schema::TableMeta,
) -> Result<Vec<Assignment>> {
    if table_meta.is_partitioned()
        && assignments.iter().any(|assignment| {
            assignment
                .column
                .eq_ignore_ascii_case(&table_meta.partition_key)
        })
    {
        return Err(TaibaiError::Sql(format!(
            "updating partition key '{}' is not supported; use DELETE followed by INSERT",
            table_meta.partition_key
        )));
    }

    assignments
        .iter()
        .map(|assignment| {
            Ok(Assignment {
                column: assignment.column.clone(),
                value: super::query::resolve_expr_in_subqueries_clone(
                    engine,
                    db,
                    &assignment.value,
                )?,
            })
        })
        .collect()
}

/// Write-write conflict gate for auto-commit DML: an open transaction's
/// deferred mutations pin memtable row positions and segment row ids.
/// Auto-commit DELETE/UPDATE physically remove memtable rows and rewrite
/// segment footers, so a transaction's COMMIT would delete/update the wrong
/// rows underneath the pin — refuse instead of racing it.
pub(crate) fn refuse_auto_commit_dml_while_pinned(
    engine: &Engine,
    db: &str,
    table: &str,
) -> Result<()> {
    if engine.txn_mutations().table_has_pins(db, table) {
        return Err(TaibaiError::ResourceBusy(format!(
            "table '{}.{}' is pinned by an open transaction; retry after it commits or rolls back",
            db, table
        )));
    }
    Ok(())
}

/// Write-write conflict gate for deferred DML: the first open transaction to
/// mutate a table pins it, and another transaction's DML on the same table
/// must wait until the pin is released. Called inside the mutation-lock
/// critical section so the check and the tombstone registration are atomic
/// against a competing transaction's own registration.
pub(crate) fn refuse_txn_dml_on_pinned_table(
    engine: &Engine,
    reader_txn_id: u64,
    db: &str,
    table: &str,
) -> Result<()> {
    if engine
        .txn_mutations()
        .table_pinned_by_other(reader_txn_id, db, table)
    {
        return Err(TaibaiError::ResourceBusy(format!(
            "table '{}.{}' is being modified by another open transaction; \
             retry after it commits or rolls back",
            db, table
        )));
    }
    Ok(())
}

/// Everything the four DML statement paths (auto-commit/transaction ×
/// DELETE/UPDATE) derive identically from the statement before touching any
/// data: the table metadata snapshot, the subquery-resolved WHERE clause,
/// the compiled row-group predicate, and the narrowed partition. Planning
/// phases consume this context; the materialization strategy (immediate for
/// auto-commit, deferred to COMMIT for transactions) is the caller's choice.
/// Constructed once per statement via [`DmlStatementContext::plan`], so the
/// next preamble step is added here — not re-copied into four paths.
pub(crate) struct DmlStatementContext {
    pub table_schema: Schema,
    pub table_meta: TableMeta,
    pub resolved_where: Option<Expr>,
    ///  when the WHERE clause compiles to no row-group predicate
    /// (statement matches everything).
    pub predicate: Option<crate::storage::segment::RowGroupPredicate>,
    /// Column indices the WHERE clause references (for projected reads).
    pub predicate_projection: Vec<usize>,
    /// The `partition = const` key the WHERE clause narrows to, if any.
    pub target_partition_key: Option<String>,
}

impl DmlStatementContext {
    pub(crate) fn plan(
        engine: &Engine,
        db: &str,
        table: &str,
        where_clause: &Option<Expr>,
    ) -> Result<Self> {
        let (table_schema, table_meta) = load_table(engine, db, table)?;
        // Subquery table permissions are enforced statement-wide by the
        // engine's permission gate before dispatch; resolution here turns
        // the subqueries into literals so the predicate evaluator (whose
        // legacy fallback treated them as "match every row") never sees one.
        let resolved_where = super::query::resolve_where_in_subqueries(engine, db, where_clause)?;
        let predicate = build_row_group_predicate(&resolved_where, &table_schema);
        let predicate_projection = resolved_where
            .as_ref()
            .map(|expr| collect_expr_column_indices(expr, &table_schema))
            .unwrap_or_default();
        let target_partition_key =
            delete_partition_eq_key(&resolved_where, &table_schema, &table_meta);
        Ok(Self {
            table_schema,
            table_meta,
            resolved_where,
            predicate,
            predicate_projection,
            target_partition_key,
        })
    }

    /// Mutation-lock scope derived from the narrowed partition: the single
    /// partition, or `None` for a table-wide lock.
    pub(crate) fn partition_scope(&self) -> Option<Vec<String>> {
        self.target_partition_key
            .as_deref()
            .filter(|key| !key.is_empty())
            .map(|key| vec![key.to_string()])
    }

    /// The narrowed partition as a `&str` filter argument (`None` when the
    /// statement spans the whole table).
    pub(crate) fn narrowed_partition(&self) -> Option<&str> {
        self.target_partition_key
            .as_deref()
            .filter(|key| !key.is_empty())
    }
}

fn run_under_mutation_locks<T>(
    engine: &Engine,
    db: &str,
    table: &str,
    partitions: &Option<Vec<String>>,
    body: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let mgr = engine.segment_mgr();
    match partitions.as_deref() {
        Some([partition]) => {
            mgr.with_partition_set_mutation_lock(db, table, &[partition.as_str()], body)
        }
        Some(many) => {
            let owned: Vec<&str> = many.iter().map(String::as_str).collect();
            mgr.with_partition_set_mutation_lock(db, table, &owned, body)
        }
        None => mgr.with_table_mutation_lock(db, table, body),
    }
}

// ---------------------------------------------------------------------------
// DELETE
// ---------------------------------------------------------------------------

pub(crate) fn exec_delete_in_txn(
    engine: &Engine,
    db: &str,
    table: &str,
    where_clause: &Option<Expr>,
    reader_txn_id: u64,
) -> Result<ExecResult> {
    let ctx = DmlStatementContext::plan(engine, db, table, where_clause)?;
    ensure_txn_dml_supported(&ctx.table_meta)?;
    let partitions = ctx.partition_scope();
    let resolved_where_clause = &ctx.resolved_where;
    let table_schema = &ctx.table_schema;
    let table_meta = &ctx.table_meta;
    let target_partition_key = ctx
        .target_partition_key
        .as_deref()
        .filter(|key| !key.is_empty());
    let predicate = ctx.predicate.as_ref();

    let table_dir = engine.data_dir().join(db).join(table);
    let mgr = engine.segment_mgr();

    let delete_body = || -> Result<u64> {
        // Write-write conflict control: the check runs inside the mutation
        // lock — the same critical section the tombstone registration below
        // uses — so two transactions cannot interleave check and register.
        refuse_txn_dml_on_pinned_table(engine, reader_txn_id, db, table)?;
        let mut statement_deleted: u64 = 0;

        // Transaction-owned rows use the same plan-before-publish protocol
        // as committed rows; a later read failure must preserve them too.
        let memtable_plans = plan_delete_memtable_rows(
            engine,
            db,
            table,
            resolved_where_clause,
            table_schema,
            target_partition_key,
            reader_txn_id,
        )?;
        let (own_plans, committed_plans): (Vec<_>, Vec<_>) = memtable_plans
            .into_iter()
            .partition(|plan| plan.memtable.is_transactional());
        statement_deleted += own_plans
            .iter()
            .map(|plan| plan.removed_positions.len() as u64)
            .sum::<u64>();
        // Committed memtable rows are deferred: hide the positions from this
        // transaction's readers and remove them physically at COMMIT.
        //
        // Statement staging (P0, the same protocol UPDATE uses): registrations
        // and deferred events are COLLECTED here and only applied after the
        // whole scan and a budget pre-check succeed. A statement that failed
        // midway used to leave already-registered tombstones behind; the
        // transaction's later COMMIT then deleted those rows as a
        // half-statement the client had seen fail.
        let mut staged_memtable_tombstones: Vec<(Arc<MemTable>, Vec<u32>)> = Vec::new();
        let mut staged_delete_events: Vec<RecordBatch> = Vec::new();
        for plan in committed_plans {
            statement_deleted += plan.removed_positions.len() as u64;
            staged_memtable_tombstones
                .push((Arc::clone(&plan.memtable), plan.removed_positions.to_vec()));
            if engine.pubsub().has_subscribers() {
                match plan.original.take_rows(&plan.removed_positions) {
                    Ok(deleted) => staged_delete_events.push(deleted),
                    Err(error) => tracing::warn!(
                        db,
                        table,
                        error = %error,
                        "failed to build deferred delete-event batch"
                    ),
                }
            }
        }

        // Segment rows: plan tombstones only — the footer is untouched until
        // COMMIT. Seed from ids already recorded by earlier statements of
        // this transaction so `mark_deleted` counts only new hits.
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
        // Point-DELETE fast path (same contract as the auto-commit path):
        // resolve the affected segments through the location index; the
        // predicate evaluation below still re-verifies the located rows.
        if let Some(located) = super::dml_delete::point_delete_segments(
            engine,
            db,
            table,
            resolved_where_clause,
            table_schema,
            table_meta,
        )? {
            segment_files = located;
        }

        let publish_deletes = engine.pubsub().has_subscribers();
        let mut staged_segment_tombstones: Vec<(std::path::PathBuf, Vec<u8>, Vec<u64>)> =
            Vec::new();
        for seg_path in segment_files {
            let reader = mgr.open_reader(&seg_path)?;
            let total_rows = reader.row_count();
            if total_rows == 0 {
                continue;
            }
            if let Some(pred) = predicate {
                if !super::helpers::segment_may_match(&reader, table_schema, Some(pred)) {
                    continue;
                }
            }
            let prior_ids = engine
                .txn_mutations()
                .segment_row_ids(reader_txn_id, &seg_path);
            // WHERE-less deletes publish no events here (nothing was read to
            // publish), so batches are only needed when a WHERE clause is
            // evaluated.
            let outcome = super::dml_delete::match_segment_for_delete(
                &reader,
                table_schema,
                predicate,
                resolved_where_clause.as_ref(),
                &prior_ids,
                resolved_where_clause.is_some(),
                |reader, rg_idx| reader.read_row_group_columns_aligned(rg_idx, table_schema),
                |batch, matched| {
                    if !publish_deletes {
                        return Ok(());
                    }
                    let deleted_in_rg: Vec<u32> = matched.iter().map(|(idx, _)| *idx).collect();
                    match batch.take_rows(&deleted_in_rg) {
                        Ok(deleted) => staged_delete_events.push(deleted),
                        Err(error) => tracing::warn!(
                            db,
                            table,
                            error = %error,
                            "failed to build deferred delete-event batch"
                        ),
                    }
                    Ok(())
                },
            )?;

            if outcome.matched_ids.is_empty() {
                continue;
            }
            statement_deleted += outcome.matched_ids.len() as u64;
            staged_segment_tombstones.push((seg_path, outcome.footer_bitmap, outcome.matched_ids));
        }

        if own_plans.iter().any(|plan| {
            plan.memtable.state() != crate::storage::core::memtable::MemTableState::Pending
        }) {
            return Err(TaibaiError::Internal(
                "transactional DELETE target left pending state".into(),
            ));
        }
        let own_view_bytes = own_plans
            .iter()
            .map(|plan| (plan.removed_positions.len() * 4) as u64)
            .sum::<u64>();
        // Apply the staged registrations. The budget pre-check makes the
        // charges non-failing; any other failure (corruption class)
        // unregisters what already applied so COMMIT cannot materialize a
        // half-statement — mirroring UPDATE's staged-apply block.
        let staged_charges = staged_memtable_tombstones
            .iter()
            .map(|(_, positions)| positions.len())
            .chain(
                staged_segment_tombstones
                    .iter()
                    .map(|(_, _, ids)| ids.len()),
            )
            .map(crate::storage::core::txn_mutations::estimate_position_charge)
            .sum::<u64>()
            .saturating_add(
                staged_delete_events
                    .iter()
                    .map(|batch| batch.estimated_size_bytes() as u64)
                    .sum::<u64>(),
            );
        engine.txn_mutations().precheck_statement_charge(
            reader_txn_id,
            staged_charges.saturating_add(own_view_bytes),
        )?;
        engine
            .txn_mutations()
            .charge_txn_insert_bytes(reader_txn_id, db, table, own_view_bytes)?;

        if let Err(error) = apply_staged_tombstones(
            engine,
            reader_txn_id,
            db,
            table,
            &partitions,
            &staged_segment_tombstones,
            &staged_memtable_tombstones,
        ) {
            engine
                .txn_mutations()
                .release_insert_bytes(reader_txn_id, own_view_bytes);
            return Err(error);
        }
        if let Err(error) = engine.txn_mutations().register_delete_effects(
            reader_txn_id,
            db,
            table,
            statement_deleted,
            staged_delete_events,
        ) {
            for (path, _, ids) in &staged_segment_tombstones {
                engine.txn_mutations().unregister_segment_tombstones(
                    reader_txn_id,
                    db,
                    table,
                    path,
                    ids,
                );
            }
            for (mt, positions) in &staged_memtable_tombstones {
                engine.txn_mutations().unregister_memtable_tombstones(
                    reader_txn_id,
                    db,
                    table,
                    mt.id(),
                    positions,
                );
            }
            engine
                .txn_mutations()
                .release_insert_bytes(reader_txn_id, own_view_bytes);
            return Err(error);
        }
        // No fallible operation follows these private, pending-only masks.
        for plan in own_plans {
            assert!(plan.memtable.mark_rows_deleted(&plan.removed_positions));
        }

        Ok(statement_deleted)
    };

    let deleted = run_under_mutation_locks(engine, db, table, &partitions, delete_body)?;

    Ok(ExecResult::Ok {
        rows_affected: deleted,
    })
}

// ---------------------------------------------------------------------------
// UPDATE: tombstone the old row, append the new row image to the txn memtable
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub(crate) fn exec_update_in_txn(
    engine: &Engine,
    db: &str,
    table: &str,
    assignments: &[Assignment],
    where_clause: &Option<Expr>,
    reader_txn_id: u64,
    timezone_offset_hours: i32,
) -> Result<ExecResult> {
    let ctx = DmlStatementContext::plan(engine, db, table, where_clause)?;
    ensure_txn_dml_supported(&ctx.table_meta)?;
    let resolved_assignments = plan_update_assignments(engine, db, assignments, &ctx.table_meta)?;
    let assigned = super::dml_update::precompute_assigned_values(
        &resolved_assignments,
        &ctx.table_schema,
        timezone_offset_hours,
    )?;

    let resolved_where_clause = &ctx.resolved_where;
    let table_schema = &ctx.table_schema;
    let table_meta = &ctx.table_meta;
    let predicate = ctx.predicate.as_ref();
    let predicate_projection = &ctx.predicate_projection;
    let partitions = ctx.partition_scope();
    let narrowed_partition = ctx.narrowed_partition();

    let table_dir = engine.data_dir().join(db).join(table);
    let mgr = engine.segment_mgr();

    let update_body = || -> Result<u64> {
        // Write-write conflict control, same gate as delete_body.
        refuse_txn_dml_on_pinned_table(engine, reader_txn_id, db, table)?;
        let publish_updates = engine.pubsub().has_subscribers();
        let mut statement_updated: u64 = 0;
        // New row images per target partition, appended to the transaction's
        // own memtable after the planning pass.
        let mut new_rows: Vec<(String, RecordBatch)> = Vec::new();
        // C8: running total of the updated-row-image bytes this statement has
        // materialized so far, checked after every row group (and memtable
        // image) against the transaction mutation budget.
        let mut updated_image_bytes: u64 = 0;

        // Transactional memtables (this transaction's own INSERTs) update in
        // place — no durable state, ROLLBACK-safe. Committed memtables defer
        // via tombstone positions + new rows, exactly like segments. The
        // shared walk applies the transaction-tombstone view (same contract
        // as the DELETE planner), so a second UPDATE of the same row cannot
        // append a second copy of its new image at COMMIT.
        // Statement staging (P0): registrations and deferred events are
        // COLLECTED here and only applied after the whole planning pass and
        // a budget pre-check succeed. A statement that failed midway used to
        // leave already-registered tombstones behind; the transaction's
        // later COMMIT then deleted those rows without inserting their
        // replacement images — silent data loss with no IO failure needed.
        let mut staged_memtable_tombstones: Vec<(
            Arc<crate::storage::core::memtable::MemTable>,
            Vec<u32>,
        )> = Vec::new();
        let mut staged_events: Vec<RecordBatch> = Vec::new();
        let mut own_swaps = Vec::new();
        super::dml_delete::for_each_visible_memtable(
            engine,
            db,
            table,
            table_schema,
            reader_txn_id,
            narrowed_partition,
            |memtable, original, batch, live_positions| {
                // C9: `batch` (the Arc) is consumed — untouched columns move
                // into the replacement when this closure is the sole owner.
                let (new_batch, affected, matched_rows, _assigned_pairs) =
                    super::dml_update::update_memtable_batch(
                        &assigned,
                        resolved_where_clause,
                        table_schema,
                        batch,
                    )?;
                let Some(new_batch) = new_batch else {
                    return Ok(());
                };
                statement_updated += affected;
                if memtable.is_transactional() {
                    updated_image_bytes = updated_image_bytes
                        .saturating_add(new_batch.mutation_allocation_bytes(&original) as u64);
                    if updated_image_bytes
                        > crate::storage::core::txn_mutations::txn_mutation_budget_bytes()
                    {
                        return Err(TaibaiError::ResourceBusy(
                            "transaction UPDATE view staging exceeded mutation budget".into(),
                        ));
                    }
                    // COMMIT publishes these transaction-owned rows as
                    // inserts with their final values.
                    own_swaps.push((memtable, original, Arc::new(new_batch)));
                    return Ok(());
                }
                // Map the filtered-batch positions back to absolute positions in
                // the committed memtable batch for the deferred removal.
                let absolute_rows: Vec<u32> = match &live_positions {
                    Some(map) => matched_rows.iter().map(|&pos| map[pos as usize]).collect(),
                    None => matched_rows.clone(),
                };
                staged_memtable_tombstones.push((Arc::clone(&memtable), absolute_rows));
                let updated_rows = new_batch.take_rows(&matched_rows)?;
                // C8: memtable-sourced images count toward the same
                // incremental budget as segment-sourced ones.
                charge_updated_image_bytes(&mut updated_image_bytes, &updated_rows)?;
                if publish_updates {
                    staged_events.push(updated_rows.clone());
                }
                new_rows.push((memtable.partition_key().to_string(), updated_rows));
                Ok(())
            },
        )?;

        // Segment rows: tombstone ids + new row images; no rewrite, no seal,
        // so everything here is reversible until COMMIT.

        let mut segment_files = if table_dir.exists() {
            super::dml_delete::prune_segments_by_partition(
                mgr.discover_visible_segments(&table_dir)?,
                resolved_where_clause,
                table_schema,
                table_meta,
            )
        } else {
            Vec::new()
        };
        if let Some(pred) = predicate {
            segment_files = super::dml_delete::prune_segments_by_cluster_key(
                segment_files,
                mgr,
                table_schema,
                table_meta,
                pred,
            )?;
        }

        let mut staged_segment_tombstones: Vec<(std::path::PathBuf, Vec<u8>, Vec<u64>)> =
            Vec::new();
        for seg_path in segment_files {
            let reader = mgr.open_reader(&seg_path)?;
            if !super::helpers::segment_may_match(&reader, table_schema, predicate) {
                continue;
            }
            let prior_ids = engine
                .txn_mutations()
                .segment_row_ids(reader_txn_id, &seg_path);
            let mut newly_deleted: Vec<u64> = Vec::new();
            let mut updated_images: Vec<RecordBatch> = Vec::new();

            // Footer zone maps follow the segment's own column order: re-anchor
            // the catalog-space predicate per segment. When a predicate column
            // is absent from this footer, alignment fails and row-group pruning
            // is disabled for the whole segment — the default-filled aligned
            // read below then decides row by row (the absent-column semantics
            // DELETE/SELECT/COUNT already use). The old code `break`ed out of
            // the loop here, silently skipping every remaining row group of the
            // segment and losing updates.
            let aligned_predicate = predicate
                .as_ref()
                .and_then(|pred| reader.align_row_group_predicate(table_schema, pred).ok());

            for rg_idx in 0..reader.num_row_groups() {
                if let Some(ref pred) = aligned_predicate {
                    if !pred.matches_row_group(&reader.zone_maps(rg_idx)) {
                        continue;
                    }
                }
                let mask = super::dml_update::build_update_mask(
                    &reader,
                    rg_idx,
                    resolved_where_clause,
                    predicate_projection,
                    table_schema,
                )?;
                if !mask.iter().any(|m| *m) {
                    continue;
                }
                // Catalog-ordered read: `assigned` maps catalog indices.
                let batch = reader.read_row_group_columns_aligned(rg_idx, table_schema)?;
                let start_row = reader.row_group_start_row(rg_idx);
                let footer_bitmap = reader.delete_bitmap();
                let mut matched: Vec<u32> = Vec::new();
                for (row_idx, matches) in mask.iter().enumerate() {
                    let absolute_row = start_row + row_idx as u64;
                    if !matches
                        || delete_bitmap::is_deleted(footer_bitmap, absolute_row)
                        || prior_ids.binary_search(&absolute_row).is_ok()
                    {
                        continue;
                    }
                    matched.push(row_idx as u32);
                    newly_deleted.push(absolute_row);
                }
                if matched.is_empty() {
                    continue;
                }
                // The updated image of exactly the matched rows.
                let kept_matched = vec![true; matched.len()];
                let image = super::dml_update::rebuild_update_batch(
                    &batch,
                    &assigned,
                    &matched,
                    &kept_matched,
                )?;
                // C8: fail as soon as THIS row group pushes the statement
                // over the budget, instead of accumulating every remaining
                // row group first.
                charge_updated_image_bytes(&mut updated_image_bytes, &image)?;
                updated_images.push(image);
            }

            if newly_deleted.is_empty() {
                continue;
            }
            let footer_bitmap = reader.delete_bitmap().to_vec();
            staged_segment_tombstones.push((seg_path.clone(), footer_bitmap, newly_deleted));
            let partition_key = seg_path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(crate::storage::partition::parse_partition_key)
                .unwrap_or_default();
            for image in updated_images {
                statement_updated += image.num_rows() as u64;
                if publish_updates {
                    staged_events.push(image.clone());
                }
                new_rows.push((partition_key.clone(), image));
            }
        }

        let own_view_bytes = own_swaps
            .iter()
            .map(|(_, original, replacement)| {
                replacement.mutation_allocation_bytes(original) as u64
            })
            .sum::<u64>();
        // Budget pre-check: every charge this statement is about to make —
        // the write path's authoritative per-batch image charges plus the
        // position charges of the staged tombstones — must fit the remaining
        // budget BEFORE the first side effect. Failing mid-append or
        // mid-registration is what used to strand half a statement.
        {
            let image_append_bytes: u64 = new_rows
                .iter()
                .map(|(_, batch)| batch.estimated_size_bytes() as u64)
                .sum();
            let position_bytes: u64 = staged_segment_tombstones
                .iter()
                .map(|(_, _, ids)| (ids.len() as u64).saturating_mul(48))
                .chain(
                    staged_memtable_tombstones
                        .iter()
                        .map(|(_, positions)| (positions.len() as u64).saturating_mul(48)),
                )
                .sum();
            let budget = crate::storage::core::txn_mutations::txn_mutation_budget_bytes();
            let projected = engine
                .txn_mutations()
                .mutation_bytes_of(reader_txn_id)
                .saturating_add(image_append_bytes)
                .saturating_add(own_view_bytes)
                .saturating_add(position_bytes)
                .saturating_add(
                    staged_events
                        .iter()
                        .map(|b| b.estimated_size_bytes() as u64)
                        .sum::<u64>(),
                );
            if projected > budget {
                return Err(TaibaiError::ResourceBusy(format!(
                    "transaction UPDATE would charge {} bytes against the {} byte in-memory mutation budget; commit or roll back and split the work",
                    projected, budget
                )));
            }
        }

        // Images belong to a private statement transaction until ALL appends
        // and registrations succeed. A second append failure can therefore
        // discard only this statement, preserving earlier transaction work.
        let staged_id = engine.alloc_txn_id();
        let apply = (|| -> Result<()> {
            for (partition, batch) in new_rows {
                if batch.is_empty() {
                    continue;
                }
                engine
                    .batch_writer()
                    .write_columns_with_txn_under_table_lock(
                        db,
                        table,
                        &partition,
                        batch,
                        table_schema.clone(),
                        staged_id,
                        false,
                    )?;
                #[cfg(test)]
                if crate::common::fault_injection::should_fail(
                    crate::common::fault_injection::FaultPoint::TxnImageAppend,
                ) {
                    return Err(TaibaiError::Internal(
                        "forced transactional UPDATE image append failure".into(),
                    ));
                }
            }
            // Check pending state before the first statement effect.
            if own_swaps.iter().any(|(mt, _, _)| {
                mt.state() != crate::storage::core::memtable::MemTableState::Pending
            }) {
                return Err(TaibaiError::Internal(
                    "transactional UPDATE target left pending state".into(),
                ));
            }
            let image_charge = engine.txn_mutations().adopt_staged_insert_bytes(
                staged_id,
                reader_txn_id,
                db,
                table,
                own_view_bytes,
            )?;
            if let Err(error) = apply_staged_tombstones(
                engine,
                reader_txn_id,
                db,
                table,
                &partitions,
                &staged_segment_tombstones,
                &staged_memtable_tombstones,
            ) {
                engine
                    .txn_mutations()
                    .release_insert_bytes(reader_txn_id, image_charge);
                return Err(error);
            }
            if let Err(error) =
                engine
                    .txn_mutations()
                    .defer_update_events(reader_txn_id, db, table, staged_events)
            {
                for (path, _, ids) in &staged_segment_tombstones {
                    engine.txn_mutations().unregister_segment_tombstones(
                        reader_txn_id,
                        db,
                        table,
                        path,
                        ids,
                    );
                }
                for (mt, positions) in &staged_memtable_tombstones {
                    engine.txn_mutations().unregister_memtable_tombstones(
                        reader_txn_id,
                        db,
                        table,
                        mt.id(),
                        positions,
                    );
                }
                engine
                    .txn_mutations()
                    .release_insert_bytes(reader_txn_id, image_charge);
                return Err(error);
            }
            // These swaps are infallible under the locks after the pending
            // state check; they occur only after the last fallible operation.
            for (mt, _, batch) in own_swaps {
                assert!(mt.replace_pending_batch(batch));
            }
            engine
                .memtable_manager()
                .adopt_staged_transaction(staged_id, reader_txn_id);
            Ok(())
        })();
        if let Err(error) = apply {
            engine.batch_writer().rollback_txn(staged_id)?;
            engine.txn_mutations().remove(staged_id);
            return Err(error);
        }

        Ok(statement_updated)
    };

    let updated = run_under_mutation_locks(engine, db, table, &partitions, update_body)?;
    Ok(ExecResult::Ok {
        rows_affected: updated,
    })
}

// ---------------------------------------------------------------------------
// COMMIT / ROLLBACK
// ---------------------------------------------------------------------------

/// Durable state written by [`materialize_txn_mutations_at_commit`] that must
/// be finalized — provisional deletes settled, memtable guards cleared — once
/// COMMIT's tail fsync (or its segment-flush rescue) makes the transaction's
/// images durable. Kept opaque to the caller; consumed by
/// [`finish_materialization`].
#[derive(Default)]
pub(crate) struct TxnMaterialization {
    lease: Option<crate::storage::core::txn_mutations::CommitLease>,
    /// 每张表最多一条：那条语句在该表所有段上的删除腿。
    deletes: Vec<ProvisionalDeletes>,
    memtables: Vec<(String, String, uuid::Uuid)>,
}

/// Materialize the transaction's deferred mutations: physically remove the
/// memtable rows, publish the union tombstones to the segments' deletion
/// vectors and fix the catalog counters. Change events wait for durable COMMIT.
/// Runs under the same table/partition mutation locks as auto-commit DML.
/// Called by the engine right before the memtable visibility flip, so
/// concurrent readers never observe old and new rows at the same time.
///
/// Every table's tombstone leg is one provisional statement carrying the
/// transaction's own memtables as the image watermark, mirroring auto-commit
/// UPDATE: a crash between this materialization and COMMIT's tail fsync rolls
/// the tombstones back at startup instead of deleting rows whose replacement
/// images were lost.
pub(crate) fn materialize_txn_mutations_at_commit(
    engine: &Engine,
    txn_id: u64,
) -> Result<TxnMaterialization> {
    let Some(mut lease) = engine.txn_mutations().begin_commit(txn_id)
        .map_err(|reason| {
            let cause = TaibaiError::Storage(format!("COMMIT {txn_id}: {reason}"));
            if reason.contains("outcome unknown") {
                TaibaiError::CommitOutcomeUnknown(Box::new(cause))
            } else {
                cause
            }
        })?
    else {
        return Ok(TxnMaterialization::default());
    };
    // The plan remains pinned in the registry throughout physical application.
    // An error after this transition must never restore stale row positions.
    lease.begin_apply()
        .map_err(|reason| TaibaiError::CommitOutcomeUnknown(Box::new(TaibaiError::Storage(format!(
            "COMMIT {txn_id}: {reason}"
        )))))?;
    let mut done = materialize_tables(engine, txn_id, lease.plan())
        .map_err(|error| TaibaiError::CommitOutcomeUnknown(Box::new(TaibaiError::Storage(format!(
            "COMMIT {txn_id}: materialization failed; recovery required: {error}"
        )))))?;
    done.lease = Some(lease);
    Ok(done)
}

/// After COMMIT made the transaction's images durable (tail fsync or the
/// segment-flush redrive), the provisional deletes and memtable guards written
/// by materialization are unconditionally correct: settle and clear them.
/// Settling is keyed by the statement's own number, so it cannot touch a
/// later statement's deletes. Best-effort — a leftover is confirmed by
/// startup recovery, which finds the watermark satisfied.
pub(crate) fn finish_materialization(engine: &Engine, done: TxnMaterialization) {
    let mgr = engine.segment_mgr();
    for provisional in &done.deletes {
        mgr.settle_deletes(provisional);
    }
    for (db, table, memtable_id) in &done.memtables {
        let table_dir = engine.data_dir().join(db).join(table);
        crate::storage::core::durable_tail::clear_statement_guards(&table_dir, *memtable_id);
    }
    if let Some(lease) = done.lease {
        // Deliver committed changes only after durability and guard settlement.
        // Retain the original plan until all table notifications are dispatched.
        for table_mutations in lease.plan().tables() {
            let db = table_mutations.db.as_str();
            let table = table_mutations.table.as_str();
            // Match the auto-commit order:
            //    deletions first, then the post-update images.
            for batch in &table_mutations.deferred_delete_batches {
                engine.pubsub().publish_change(
                    crate::pubsub::ChangeKind::Delete,
                    db,
                    table,
                    batch.clone(),
                );
            }
            for batch in &table_mutations.deferred_update_batches {
                engine.pubsub().publish_change(
                    crate::pubsub::ChangeKind::Update,
                    db,
                    table,
                    batch.clone(),
                );
            }
        }
        lease.finish();
    }
}

fn materialize_tables(
    engine: &Engine,
    txn_id: u64,
    mutations: &TxnMutations,
) -> Result<TxnMaterialization> {
    let mgr = engine.segment_mgr();
    let mut done = TxnMaterialization::default();
    for table_mutations in mutations.tables() {
        let db = table_mutations.db.as_str();
        let table = table_mutations.table.as_str();
        // The transaction's own writes for this table ARE the images the
        // tombstones below must wait for: their memtables' tails become
        // durable in the COMMIT that follows this materialization. Journaling
        // them as the watermark lets recovery roll the tombstones back when a
        // crash lands before that durability — the same arbitration
        // auto-commit UPDATE applies to its staged images.
        let watermark = super::dml_staging::collect_txn_watermark(engine, db, table, txn_id);
        let materialize = || -> Result<()> {
            // 1. Committed memtable rows: swap the current batch for a
            //    filtered one and record the delete durably (guarded sidecar
            //    first), so crash recovery cannot resurrect removed rows —
            //    nor keep a delete whose images were lost.
            for entry in &table_mutations.memtables {
                materialize_memtable(
                    engine,
                    &entry.memtable,
                    &entry.positions,
                    watermark.as_slice(),
                )?;
                done.memtables.push((
                    table_mutations.db.clone(),
                    table_mutations.table.clone(),
                    entry.memtable.id(),
                ));
            }
            // 2. Segment tombstones: union the recorded ids into the fresh
            //    delete state (the segment may have grown since planning) and
            //    publish every segment of this table as ONE statement —
            //    provisional, carrying the watermark, so a crash before
            //    COMMIT's tail fsync restores the pre-statement state.
            let mut targets = Vec::with_capacity(table_mutations.segments.len());
            for entry in &table_mutations.segments {
                let reader = mgr.open_reader(&entry.path)?;
                let total_rows = reader.row_count();
                let mut bitmap = vec![0u8; total_rows.div_ceil(8) as usize];
                let visible = reader.delete_bitmap();
                let copy_len = visible.len().min(bitmap.len());
                bitmap[..copy_len].copy_from_slice(&visible[..copy_len]);
                for &row_id in &entry.row_ids {
                    if (row_id as usize) < total_rows as usize {
                        delete_bitmap::mark_deleted(&mut bitmap, row_id);
                    }
                }
                targets.push(DeleteTarget {
                    path: entry.path.clone(),
                    bitmap,
                });
            }
            let publication = mgr.publish_deletes(
                &targets,
                &StatementKind::Provisional(watermark.as_slice().to_vec()),
            )?;
            done.deletes
                .extend(publication.provisional.iter().cloned());
            // 4. Counters and caches, as auto-commit DML would. Invalidate
            // the hot mirror for every mutated table, exactly like
            // auto-commit DELETE/UPDATE which invalidate unconditionally:
            // the mirror is append-only, so tombstoned rows (delete or
            // update) leave it stale. Deferred update images are not a
            // reliable trigger — they are only buffered when pubsub has
            // subscribers. The two paths share this invariant by code, not
            // by table eligibility — `ensure_txn_dml_supported` currently
            // rejects HOT tables, but relying on that gate here would
            // silently reintroduce stale point queries the day deferred DML
            // supports them.
            engine.invalidate_hot_store(db, table);
            if table_mutations.deleted_rows > 0 {
                // Same C22 ordering as auto-commit DELETE: the in-memory
                // decrement runs under the catalog write lock inside the
                // transaction's table mutation lock, and the save shares the
                // debounced stats gate instead of serializing the whole
                // catalog per table per COMMIT.
                engine.retract_deleted_rows(db, table, table_mutations.deleted_rows, true)?;
            }
            Ok(())
        };

        match table_mutations.partitions.as_deref() {
            None => {
                mgr.with_table_mutation_lock(db, table, materialize)?;
            }
            Some(parts) => {
                let owned: Vec<&str> = parts.iter().map(String::as_str).collect();
                mgr.with_partition_set_mutation_lock(db, table, &owned, materialize)?;
            }
        }
    }
    Ok(done)
}

fn materialize_memtable(
    engine: &Engine,
    memtable: &Arc<MemTable>,
    positions: &BTreeSet<u32>,
    watermark: &[crate::storage::deletion_vector::ImageDurabilityCheck],
) -> Result<()> {
    let position_slice: Vec<u32> = positions.iter().copied().collect();
    // COMMIT retries re-run materialization over the same plans; positions
    // masked by an earlier attempt are already durable and in-memory.
    let pending: Vec<u32> = if memtable.has_deleted_rows() {
        let deleted = memtable.deleted_rows_snapshot();
        position_slice
            .iter()
            .copied()
            .filter(|position| !deleted.is_deleted(*position))
            .collect()
    } else {
        position_slice
    };
    if pending.is_empty() {
        return Ok(());
    }
    let position_slice = pending;
    if memtable.state() != crate::storage::core::memtable::MemTableState::Pending {
        return Err(TaibaiError::Internal(
            "deferred-DELETE memtable left pending state before COMMIT (a flush raced the transaction)"
                .to_string(),
        ));
    }
    let table_dir = engine.data_dir().join(memtable.db()).join(memtable.table());
    if !memtable.is_transactional() {
        // Registry positions are PHYSICAL; the durable tail (and its
        // sidecars) speak the mask-filtered view, so the sidecar must name
        // view coordinates.
        let visible = memtable.visible_positions(&position_slice);
        // Durable delete BEFORE the in-memory mask (this runs under the
        // table's mutation lock). A GUARDED sidecar, not a whole-tail
        // persist: recovery can drop a guarded sidecar while the
        // transaction's images are not yet durable — restoring the
        // pre-statement rows — while a persist rewrite would keep the
        // delete even when the crash lost the images, silently deleting
        // committed-then-rolled-back rows.
        match crate::storage::core::durable_tail::delete_rows_guarded(
            &table_dir,
            memtable.id(),
            &visible,
            watermark,
        ) {
            Ok(true) => {}
            Ok(false) => {
                // No live tail generation: persist the post-delete view as
                // the memtable's first durable state. Rows masked by
                // earlier statements stay excluded so their deletes remain
                // effective.
                let Some(view) = memtable.read_snapshot_arc() else {
                    return Err(TaibaiError::Internal(
                        "deferred-DELETE memtable lost its batch before COMMIT".to_string(),
                    ));
                };
                let visible: BTreeSet<u32> = visible.into_iter().collect();
                let filtered = filter_batch_excluding_positions(&view, &visible)?;
                if filtered.num_rows() == 0 {
                    crate::storage::core::durable_tail::clear(&table_dir, memtable.id())?;
                } else {
                    crate::storage::core::durable_tail::persist(
                        &table_dir,
                        memtable.id(),
                        memtable.partition_key(),
                        &filtered,
                    )?;
                }
                if !memtable.replace_pending_batch(Arc::new(filtered)) {
                    return Err(TaibaiError::Internal(
                        "deferred-DELETE memtable left pending state before COMMIT (a flush raced the transaction)"
                            .to_string(),
                    ));
                }
                return Ok(());
            }
            Err(error) => return Err(error),
        }
    }
    if !memtable.mark_rows_deleted(&position_slice) {
        return Err(TaibaiError::Internal(
            "deferred-DELETE memtable left pending state before COMMIT (a flush raced the transaction)"
                .to_string(),
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// shared helpers
// ---------------------------------------------------------------------------

fn load_table(engine: &Engine, db: &str, table: &str) -> Result<(Schema, TableMeta)> {
    let catalogs = engine.catalogs().read().unwrap();
    let catalog = catalogs
        .get(db)
        .ok_or_else(|| TaibaiError::Sql(format!("database '{}' does not exist", db)))?;
    let meta = catalog
        .get_table(table)
        .ok_or_else(|| TaibaiError::Sql(format!("table '{}.{}' does not exist", db, table)))?
        .clone();
    Ok((Schema::new(meta.columns.clone()), meta))
}
