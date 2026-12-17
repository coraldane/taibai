use super::*;
use crate::protocol::types::DataType;
use crate::types::batch::ColumnDef;
use crate::types::scalar::ScalarValue;
use std::sync::Arc;

fn batch(schema: &Schema, values: &[i64]) -> RecordBatch {
    let mut batch = RecordBatch::new(schema.clone());
    for value in values {
        batch
            .column_mut(0)
            .unwrap()
            .push(&ScalarValue::Int64(Some(*value)))
            .unwrap();
    }
    batch
}

fn key_set(keys: &[i64]) -> Vec<(Vec<usize>, std::collections::HashSet<Vec<ScalarValue>>)> {
    vec![(
        vec![0],
        keys.iter()
            .map(|value| vec![ScalarValue::Int64(Some(*value))])
            .collect(),
    )]
}

#[test]
fn replace_key_conflicts_indexes_incrementally_across_appends() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 60, 2, 3600);
    let memtable = manager.get_or_create("main", "t", "", &schema);
    memtable.append(&batch(&schema, &[1, 2, 3, 4])).unwrap();

    assert_eq!(
        manager.replace_key_conflicts(
            &memtable,
            &key_set(&[3, 99]),
            memtable.read().as_ref().unwrap()
        ),
        vec![2]
    );

    memtable.append(&batch(&schema, &[5, 6])).unwrap();
    assert_eq!(
        manager.replace_key_conflicts(
            &memtable,
            &key_set(&[6, 1]),
            memtable.read().as_ref().unwrap()
        ),
        vec![0, 5]
    );
}

#[test]
fn replace_key_conflicts_rebuilds_after_batch_replacement() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 60, 2, 3600);
    let memtable = manager.get_or_create("main", "t", "", &schema);
    memtable.append(&batch(&schema, &[1, 2, 3])).unwrap();
    let version_before = memtable.content_version();

    assert!(memtable.replace_pending_batch(Arc::new(batch(&schema, &[7, 8]))));
    assert!(memtable.content_version() > version_before);
    assert_eq!(
        manager.replace_key_conflicts(
            &memtable,
            &key_set(&[2, 8]),
            memtable.read().as_ref().unwrap()
        ),
        vec![1]
    );
}

#[test]
fn rollback_txn_prunes_replace_key_indexes() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 60, 2, 3600);
    let memtable = manager.get_or_create_with_txn("main", "t", "", &schema, 77);
    memtable.append(&batch(&schema, &[1, 2])).unwrap();
    assert_eq!(
        manager.replace_key_conflicts(&memtable, &key_set(&[1]), memtable.read().as_ref().unwrap()),
        vec![0]
    );
    assert_eq!(manager.replace_key_indexes.read().unwrap().len(), 1);

    assert_eq!(manager.rollback_txn(77), 2);
    assert_eq!(
        manager.replace_key_indexes.read().unwrap().len(),
        0,
        "rolled-back memtables must not keep replace-key index entries"
    );
}

#[test]
fn get_flushable_by_table_excludes_transactional_and_pinned_memtables() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 0, 2, 3600);
    let registry = Arc::new(crate::storage::core::txn_mutations::TxnMutationRegistry::new());
    manager.set_txn_mutations(Arc::clone(&registry));

    // Three candidates on one table: a plain committed memtable, an
    // uncommitted transaction's memtable, and a committed memtable pinned by
    // a live deferred-DML transaction.
    let plain = manager.get_or_create("main", "t", "", &schema);
    plain.append(&batch(&schema, &[1])).unwrap();
    let txn = manager.get_or_create_with_txn("main", "t", "", &schema, 7);
    txn.append(&batch(&schema, &[2])).unwrap();
    let pinned = manager.get_or_create("main", "t", "p1", &schema);
    pinned.append(&batch(&schema, &[3])).unwrap();
    registry
        .register_memtable_tombstones(9, "main", "t", None, Arc::clone(&pinned), [0u32])
        .unwrap();

    // The shared flush choke point must keep only the plain memtable:
    // flushing the transactional one would publish uncommitted rows as plain
    // segment rows (ROLLBACK cannot retract them), and flushing the pinned
    // one would break that transaction's COMMIT.
    let flushable = manager.get_flushable_by_table("main", "t");
    assert_eq!(flushable.len(), 1);
    assert_eq!(flushable[0].id(), plain.id());
    assert!(manager.get_flushable_by_table("main", "other").is_empty());

    // FLUSH ALL / shutdown / pressure passes collect through get_all_pending
    // and must carry the same exclusions.
    let all = manager.get_all_pending();
    assert!(all.iter().all(|mt| mt.id() != txn.id()));
    assert!(all.iter().all(|mt| mt.id() != pinned.id()));
    assert!(all.iter().any(|mt| mt.id() == plain.id()));
}

#[test]
fn low_rate_memtable_uses_extended_age_before_becoming_flushable() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 0, 2, 3600);
    let memtable = manager.get_or_create("main", "t", "", &schema);
    memtable.append(&batch(&schema, &[1])).unwrap();
    assert!(manager.get_flushable().is_empty());

    memtable.append(&batch(&schema, &[2, 3])).unwrap();
    assert_eq!(manager.get_flushable().len(), 1);
}

#[test]
fn spilled_memtable_flushes_at_regular_age() {
    let temp = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 0, 2, 3600);
    let memtable = manager.get_or_create("main", "t", "2026", &schema);
    let rows = batch(&schema, &[1]);
    memtable.append(&rows).unwrap();
    assert!(manager.get_flushable().is_empty());

    crate::storage::core::durable_tail::persist(temp.path(), memtable.id(), "2026", &rows).unwrap();
    let tail_path = crate::storage::core::durable_tail::live_tail_path(temp.path(), memtable.id())
        .unwrap()
        .expect("tail should exist");
    assert!(memtable.spill_to_tail(tail_path));

    // The extended low-rate age exists to batch resident rows; a spilled
    // memtable holds no memory, so it must flush at the regular age.
    assert_eq!(manager.get_flushable().len(), 1);
}

#[test]
fn pending_memory_uses_column_capacity_and_excludes_flushed_tables() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 60, 2, 3600);
    let memtable = manager.get_or_create("main", "t", "", &schema);
    memtable.append(&batch(&schema, &[1, 2, 3])).unwrap();

    assert!(manager.total_estimated_memory_bytes() >= 3 * std::mem::size_of::<i64>() as u64);
    memtable.set_state(MemTableState::Flushed);
    assert_eq!(manager.total_estimated_memory_bytes(), 0);
}

#[test]
fn writable_index_replaces_full_memtable_without_reusing_history() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(2, 60, 2, 3600);

    let first = manager.get_or_create("main", "t", "2026", &schema);
    first.append_owned(batch(&schema, &[1, 2])).unwrap();
    let second = manager.get_or_create("main", "t", "2026", &schema);
    assert_ne!(first.id(), second.id());
    assert_eq!(
        manager.get_or_create("main", "t", "2026", &schema).id(),
        second.id()
    );

    second.append_owned(batch(&schema, &[3, 4])).unwrap();
    let third = manager.get_or_create("main", "t", "2026", &schema);
    assert_ne!(second.id(), third.id());
    assert_eq!(manager.get_by_table("main", "t").len(), 3);
}

#[test]
fn spilled_memtable_materializes_lazily() {
    let temp = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let memtable = MemTable::new("main".into(), "t".into(), "2026".into(), schema.clone());
    let rows = batch(&schema, &[1, 2, 3]);
    memtable.append(&rows).unwrap();
    assert!(memtable.estimated_memory_bytes() > 0);

    crate::storage::core::durable_tail::persist(temp.path(), memtable.id(), "2026", &rows).unwrap();
    let tail_path = crate::storage::core::durable_tail::live_tail_path(temp.path(), memtable.id())
        .unwrap()
        .expect("tail should exist");

    assert!(memtable.spill_to_tail(tail_path));
    assert!(memtable.is_spilled());
    assert_eq!(memtable.estimated_memory_bytes(), 0);
    assert_eq!(memtable.row_count(), 3);
    // A second spill is a no-op.
    assert!(!memtable.spill_to_tail(std::path::PathBuf::from("unused")));

    let snapshot = memtable.read_snapshot().expect("spilled rows materialize");
    assert_eq!(snapshot.num_rows(), 3);
    assert_eq!(snapshot.scalar(2, 0), Some(ScalarValue::Int64(Some(3))));
    assert!(!memtable.is_spilled());

    // Appending after materialization keeps all rows visible.
    memtable.append(&batch(&schema, &[4])).unwrap();
    let snapshot = memtable.read_snapshot().unwrap();
    assert_eq!(snapshot.num_rows(), 4);
}

#[test]
fn spill_rejects_empty_or_flushed_memtables() {
    let temp = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let memtable = MemTable::new("main".into(), "t".into(), "".into(), schema.clone());
    assert!(!memtable.spill_to_tail(temp.path().join("none.tail")));

    memtable.append(&batch(&schema, &[1])).unwrap();
    memtable.set_state(MemTableState::Flushing);
    assert!(!memtable.spill_to_tail(temp.path().join("none.tail")));
}

/// After a hot-store prefix reclamation the table's mirror coverage must be
/// retracted table-wide: both claim paths stand down until the store is
/// invalidated. (The previous encoding flipped accounted counters from 0 to
/// 1, but counters only ever hold values >= 1, so the retraction never
/// fired.)
#[test]
fn retract_hot_mirror_coverage_stands_down_both_claims() {
    let manager = MemTableManager::new(10_000, 60, 2, 3600);
    assert!(manager.hot_partition_mirrored("main", "t", ""));
    assert!(manager.hot_table_fully_mirrored("main", "t"));

    manager.retract_hot_mirror_coverage("main", "t");
    assert!(
        !manager.hot_partition_mirrored("main", "t", ""),
        "retraction must disable the partition claim"
    );
    assert!(
        !manager.hot_table_fully_mirrored("main", "t"),
        "retraction must disable the watermark shortcut claim"
    );
    // Unrelated tables are untouched.
    assert!(manager.hot_partition_mirrored("main", "other", ""));

    // Invalidation (table rebuild / UPDATE / DELETE) clears the marker and
    // the fast path can be re-established.
    manager.clear_hot_unfed("main", "t");
    assert!(manager.hot_partition_mirrored("main", "t", ""));
    assert!(manager.hot_table_fully_mirrored("main", "t"));
}

fn ids(batch: &RecordBatch) -> Vec<i64> {
    (0..batch.num_rows())
        .map(|row| match batch.column(0).unwrap().scalar(row) {
            ScalarValue::Int64(Some(value)) => value,
            other => panic!("unexpected scalar {other:?}"),
        })
        .collect()
}

#[test]
fn logical_mask_hides_rows_from_reads_and_keeps_physical_positions() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 60, 2, 3600);
    let memtable = manager.get_or_create("main", "t", "", &schema);
    memtable.append(&batch(&schema, &[1, 2, 3, 4])).unwrap();

    assert!(memtable.mark_rows_deleted(&[1, 3]));
    assert_eq!(memtable.row_count(), 4);
    assert_eq!(memtable.live_row_count(), 2);
    assert!(memtable.has_deleted_rows());

    let view = memtable.read_snapshot_arc().unwrap();
    assert_eq!(ids(&view), vec![1, 3]);
    // The mutation snapshot stays physical for position-based planners.
    let physical = memtable.read_mutation_snapshot().unwrap().unwrap();
    assert_eq!(ids(&physical), vec![1, 2, 3, 4]);
    // Positions of surviving rows map into the view.
    assert_eq!(memtable.visible_positions(&[0, 2]), vec![0, 1]);
    assert_eq!(memtable.visible_positions(&[3]), vec![2]);
}

#[test]
fn masked_rows_disappear_from_replace_conflict_probes() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 60, 2, 3600);
    let memtable = manager.get_or_create("main", "t", "", &schema);
    memtable.append(&batch(&schema, &[1, 2, 3, 4])).unwrap();
    assert!(memtable.mark_rows_deleted(&[2]));

    let physical = memtable.read_mutation_snapshot().unwrap().unwrap();
    assert_eq!(
        manager.replace_key_conflicts(&memtable, &key_set(&[3]), &physical),
        Vec::<u32>::new()
    );
    assert_eq!(
        manager.replace_key_conflicts(&memtable, &key_set(&[1]), &physical),
        vec![0]
    );
}

#[test]
fn unmark_restores_rows_and_refreshes_the_cached_view() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 60, 2, 3600);
    let memtable = manager.get_or_create("main", "t", "", &schema);
    memtable.append(&batch(&schema, &[1, 2, 3])).unwrap();

    assert!(memtable.mark_rows_deleted(&[0]));
    assert_eq!(ids(&memtable.read_snapshot_arc().unwrap()), vec![2, 3]);
    memtable.unmark_rows_deleted(&[0]);
    assert!(!memtable.has_deleted_rows());
    assert_eq!(ids(&memtable.read_snapshot_arc().unwrap()), vec![1, 2, 3]);
}

#[test]
fn taking_or_replacing_a_batch_clears_the_mask() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 60, 2, 3600);
    let memtable = manager.get_or_create("main", "t", "", &schema);
    memtable.append(&batch(&schema, &[1, 2, 3])).unwrap();
    assert!(memtable.mark_rows_deleted(&[1]));

    let taken = memtable.take_batch().unwrap();
    assert_eq!(ids(&taken), vec![1, 3]);
    assert!(!memtable.has_deleted_rows());

    memtable.append(&batch(&schema, &[1, 2, 3, 4])).unwrap();
    assert!(memtable.mark_rows_deleted(&[0]));
    assert!(memtable.replace_pending_batch(Arc::new(batch(&schema, &[7, 8]))));
    assert!(!memtable.has_deleted_rows());
    assert_eq!(ids(&memtable.read_snapshot_arc().unwrap()), vec![7, 8]);
}

#[test]
fn masking_is_idempotent_and_spill_refuses_masked_memtables() {
    let temp = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 0, 2, 3600);
    let memtable = manager.get_or_create("main", "t", "2026", &schema);
    let rows = batch(&schema, &[1, 2]);
    memtable.append(&rows).unwrap();

    crate::storage::core::durable_tail::persist(temp.path(), memtable.id(), "2026", &rows).unwrap();
    let tail_path = crate::storage::core::durable_tail::live_tail_path(temp.path(), memtable.id())
        .unwrap()
        .expect("tail should exist");

    assert!(memtable.mark_rows_deleted(&[0]));
    assert!(memtable.mark_rows_deleted(&[0]));
    assert_eq!(memtable.live_row_count(), 1);

    // The raw tail still carries the deleted row: spilling it again would
    // strand the mask, so the spill must refuse.
    assert!(!memtable.spill_to_tail(tail_path));
}

#[test]
fn commit_keeps_memtable_pinned_until_finalization() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 0, 2, 3600);
    let registry = Arc::new(crate::storage::core::txn_mutations::TxnMutationRegistry::new());
    manager.set_txn_mutations(Arc::clone(&registry));
    let mt = manager.get_or_create("main", "t", "p1", &schema);
    mt.append(&batch(&schema, &[10, 20, 30])).unwrap();
    registry
        .register_memtable_tombstones(9, "main", "t", None, Arc::clone(&mt), [1u32])
        .unwrap();
    let assert_protected = || {
        assert!(registry.is_memtable_pinned(mt.id()));
        assert!(registry.table_pinned_by_other(10, "main", "t"));
        assert!(!registry.table_pinned_by_other(9, "main", "t"));
        assert!(manager.get_flushable_by_table("main", "t").is_empty());
        assert!(manager.get_all_pending().iter().all(|m| m.id() != mt.id()));
    };
    assert_protected();
    // Abandoning read-only preparation restores the plan without a pin gap.
    let lease = registry.begin_commit(9).unwrap().unwrap();
    assert_protected();
    assert!(registry.begin_commit(9).is_err());
    drop(lease);
    assert_protected();

    // Applying keeps the same pins until durable finalization.
    let mut lease = registry.begin_commit(9).unwrap().unwrap();
    lease.begin_apply().unwrap();
    assert_protected();
    assert!(registry.begin_commit(9).is_err());
    lease.finish();
    assert!(!registry.is_memtable_pinned(mt.id()));
    assert!(manager.get_flushable_by_table("main", "t").iter().any(|m| m.id() == mt.id()));
}

#[test]
fn transaction_targets_are_private_until_group_publish() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 60, 2, 3600);
    let a = manager.get_or_create_with_txn("main", "a", "", &schema, 77);
    let b = manager.get_or_create_with_txn("main", "b", "", &schema, 77);
    let other = manager.get_or_create_with_txn("main", "c", "", &schema, 88);
    a.append(&batch(&schema, &[1])).unwrap();
    b.append(&batch(&schema, &[2])).unwrap();
    other.append(&batch(&schema, &[3])).unwrap();

    let targets = manager.transaction_targets(77);
    assert_eq!(targets.len(), 2);
    assert!(targets.iter().any(|mt| Arc::ptr_eq(mt, &a)));
    assert!(targets.iter().any(|mt| Arc::ptr_eq(mt, &b)));
    assert!(manager.transaction_targets(0).is_empty());
    for mt in [&a, &b] {
        assert_eq!(mt.visibility(), TxnVisibility::Uncommitted(77));
        assert_eq!(mt.txn_id(), 77);
    }
    assert!(manager.committed_pending_memtables().is_empty());

    manager.publish_transaction_targets(&targets);
    for mt in [&a, &b] {
        assert_eq!(mt.visibility(), TxnVisibility::Committed);
        assert_eq!(mt.txn_id(), 0);
    }
    assert!(manager.transaction_targets(77).is_empty());
    assert_eq!(manager.committed_pending_memtables().len(), 2);
    assert_eq!(other.visibility(), TxnVisibility::Uncommitted(88));
    assert_eq!(other.txn_id(), 88);
}

#[test]
fn discarded_transaction_preparation_preserves_rollback() {
    let schema = Schema::new(vec![ColumnDef::new("id", DataType::Int64)]);
    let manager = MemTableManager::new(10_000, 60, 2, 3600);
    let a = manager.get_or_create_with_txn("main", "a", "", &schema, 99);
    let b = manager.get_or_create_with_txn("main", "b", "", &schema, 99);
    a.append(&batch(&schema, &[1, 2])).unwrap();
    b.append(&batch(&schema, &[3])).unwrap();
    let targets = manager.transaction_targets(99);
    assert_eq!(targets.len(), 2);
    drop(targets);
    assert_eq!(manager.transaction_targets(99).len(), 2);
    assert!(manager.committed_pending_memtables().is_empty());
    assert_eq!(manager.rollback_txn(99), 3);
    assert!(manager.transaction_targets(99).is_empty());
    assert!(manager.committed_pending_memtables().is_empty());
}