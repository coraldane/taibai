//! Per-transaction registry of deferred segment/memtable mutations.
//!
//! DELETE and UPDATE inside an explicit transaction must not touch durable
//! state at statement time (ROLLBACK would be unable to undo them, and
//! uncommitted tombstones would leak to other sessions). Instead the
//! statement plans its hits and records them here; the transaction's own
//! readers consult the registry to hide the doomed rows, other sessions see
//! the pre-statement state, and COMMIT materializes everything under the
//! table mutation locks right before the visibility flip. A crash discards
//! the registry, which is exactly ROLLBACK semantics.
//!
//! The registry also acts as a pin set: segments and memtables referenced by
//! a live entry are off limits to compaction and background flush (row ids
//! and batch positions must stay stable until COMMIT).

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use uuid::Uuid;

use crate::storage::core::memtable::MemTable;
use crate::types::batch::RecordBatch;

/// Tombstoned rows of one segment, deferred to COMMIT.
pub struct SegmentTombstones {
    pub path: PathBuf,
    /// Absolute row ids this transaction deleted (union across statements).
    pub row_ids: BTreeSet<u64>,
    /// Footer bitmap ∪ `row_ids`, snapshot for scan readers. Short bitmaps
    /// are fine: `is_deleted` treats out-of-range rows as alive, so segments
    /// that grew after composition stay correct.
    pub composed: Arc<Vec<u8>>,
}

/// Rows of one committed memtable hidden from this transaction's readers and
/// physically removed at COMMIT. Batch positions are prefix-stable: appends
/// only extend the batch, so planned indices stay valid across the
/// transaction's lifetime (the memtable is pinned against flush).
pub struct MemtableTombstones {
    pub memtable: Arc<MemTable>,
    pub positions: Arc<BTreeSet<u32>>,
}

/// Deferred mutations of one (db, table).
pub struct TableTxnMutations {
    pub db: String,
    pub table: String,
    /// Partition keys the statements were narrowed to (`None` = table-wide).
    /// Reused as the mutation-lock scope at COMMIT.
    pub partitions: Option<Vec<String>>,
    pub segments: Vec<SegmentTombstones>,
    pub memtables: Vec<MemtableTombstones>,
    /// Rows this transaction deleted or replaced; the catalog `row_count`
    /// decrement is deferred to COMMIT with this value.
    pub deleted_rows: u64,
    /// Rows this transaction's INSERT statements already added to the
    /// catalog `row_count` at statement time; ROLLBACK retracts exactly this
    /// much (COMMIT does nothing here — the statement-time increment is
    /// already final).
    pub inserted_rows: u64,
    /// Change-feed Delete events (pre-delete row images), published at COMMIT.
    pub deferred_delete_batches: Vec<RecordBatch>,
    /// Change-feed Update events (post-update row images), published at COMMIT.
    pub deferred_update_batches: Vec<RecordBatch>,
}

impl TableTxnMutations {
    fn new(db: &str, table: &str, partitions: Option<Vec<String>>) -> Self {
        Self {
            db: db.to_string(),
            table: table.to_string(),
            partitions,
            segments: Vec::new(),
            memtables: Vec::new(),
            deleted_rows: 0,
            inserted_rows: 0,
            deferred_delete_batches: Vec::new(),
            deferred_update_batches: Vec::new(),
        }
    }

    fn segment_entry_mut(&mut self, path: &Path) -> Option<&mut SegmentTombstones> {
        self.segments.iter_mut().find(|entry| entry.path == path)
    }

    fn memtable_entry_mut(&mut self, memtable_id: Uuid) -> Option<&mut MemtableTombstones> {
        self.memtables
            .iter_mut()
            .find(|entry| entry.memtable.id() == memtable_id)
    }

    fn is_pinned(&self) -> bool {
        !self.segments.is_empty() || !self.memtables.is_empty()
    }
}

/// All deferred mutations of one explicit transaction, across tables.
#[derive(Default)]
pub struct TxnMutations {
    frozen: Option<commit_lease::FrozenPlan>,
    tables: Vec<TableTxnMutations>,
    /// Approximate resident size of the deferred mutations (row ids,
    /// tombstone positions, deferred change-event batches). Charged against
    /// [`txn_mutation_budget_bytes`] so a runaway transaction fails at
    /// statement time instead of growing without bound until OOM.
    mutation_bytes: u64,
}

// Shared with set_txn_mutation_budget_for_tests; see that function.
#[cfg(test)]
thread_local! {
    static TEST_BUDGET_OVERRIDE: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// Deferred-mutation budget per transaction (row ids, tombstone positions,
/// deferred change-event batches). Overridable for large-import workloads.
pub fn txn_mutation_budget_bytes() -> u64 {
    // Tests drive the budget down without env vars (the OnceLock below is
    // process-global and `cargo test --lib` runs threads in parallel). Every
    // charge site runs on the session thread, so a thread-local override
    // cannot leak into other tests.
    #[cfg(test)]
    {
        if let Some(bytes) = TEST_BUDGET_OVERRIDE.with(|override_| override_.get()) {
            return bytes;
        }
    }
    static BUDGET: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *BUDGET.get_or_init(|| {
        std::env::var("TAIBAI_TXN_MUTATION_BUDGET_BYTES")
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .filter(|&bytes| bytes > 0)
            .unwrap_or(512 * 1024 * 1024)
    })
}

/// Test-only budget override for the current thread; `None` restores the
/// configured/env value. Tests must reset to `None` before returning.
#[cfg(test)]
pub fn set_txn_mutation_budget_for_tests(bytes: Option<u64>) {
    TEST_BUDGET_OVERRIDE.with(|override_| override_.set(bytes));
}

/// Rough per-entry cost of a BTreeSet row id / tombstone position (key bytes
/// plus tree-node overhead).
const POSITION_CHARGE_BYTES: u64 = 48;

/// Statement-staging charge estimate: one tombstone position or row id per
/// entry, mirroring what `register_memtable_tombstones` and
/// `register_segment_tombstones` will charge when the staged effects are
/// applied.
pub fn estimate_position_charge(entries: usize) -> u64 {
    (entries as u64).saturating_mul(POSITION_CHARGE_BYTES)
}

/// Shared registry hanging off the engine, segment manager (scan lookup) and
/// memtable manager (flush pin). All methods take the single lock; entries
/// are created by rare DML statements and probed per scan only by readers of
/// transactions that actually ran DML.
#[derive(Default)]
pub struct TxnMutationRegistry {
    inner: Mutex<HashMap<u64, TxnMutations>>,
}

impl TxnMutationRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Must be checked under the registry lock, before touching the live
    /// entry. A frozen entry is a lease holder, not an empty write plan.
    fn ensure_writable(
        inner: &HashMap<u64, TxnMutations>,
        txn_id: u64,
    ) -> crate::common::error::Result<()> {
        if inner.get(&txn_id).is_some_and(|txn| txn.frozen.is_some()) {
            return Err(crate::common::error::TaibaiError::Storage(format!(
                "transaction {txn_id} is frozen; no further writes are allowed"
            )));
        }
        Ok(())
    }

    fn table_entry<'a>(
        inner: &'a mut HashMap<u64, TxnMutations>,
        txn_id: u64,
        db: &str,
        table: &str,
        partitions: Option<&[String]>,
    ) -> crate::common::error::Result<&'a mut TableTxnMutations> {
        Self::ensure_writable(inner, txn_id)?;
        let txn = inner.entry(txn_id).or_default();
        if let Some(index) = txn
            .tables
            .iter()
            .position(|entry| entry.db == db && entry.table == table)
        {
            let entry = &mut txn.tables[index];
            // The recorded scope drives the COMMIT mutation-lock breadth, so a
            // later statement must widen it to cover its own tombstones: a
            // table-wide statement (`None`) makes the COMMIT take the whole
            // table lock, and two different narrow partitions union their
            // keys. Keeping the first statement's narrow scope would let
            // COMMIT rewrite another partition's segments while that
            // partition's flush runs concurrently.
            match (&mut entry.partitions, partitions) {
                (_, None) => entry.partitions = None,
                (None, Some(_)) => {}
                (Some(existing), Some(new_parts)) => {
                    for part in new_parts {
                        if !existing.iter().any(|key| key == part) {
                            existing.push(part.clone());
                        }
                    }
                }
            }
            return Ok(entry);
        }
        let mut entry = TableTxnMutations::new(db, table, None);
        if let Some(parts) = partitions {
            entry.partitions = Some(parts.to_vec());
        }
        txn.tables.push(entry);
        Ok(txn.tables.last_mut().expect("just pushed"))
    }

    #[allow(clippy::too_many_arguments)]
    /// Record newly deleted segment rows for `txn_id`. `footer_bitmap` is the
    /// segment's current footer bitmap; the composed reader bitmap is
    /// recomputed as footer ∪ existing entry ∪ `newly_deleted`.
    pub fn register_segment_tombstones(
        &self,
        txn_id: u64,
        db: &str,
        table: &str,
        partitions: Option<&[String]>,
        path: &Path,
        footer_bitmap: &[u8],
        newly_deleted: impl IntoIterator<Item = u64>,
    ) -> crate::common::error::Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let entry = Self::table_entry(&mut inner, txn_id, db, table, partitions)?;
        let entry = if let Some(existing) = entry.segment_entry_mut(path) {
            existing
        } else {
            entry.segments.push(SegmentTombstones {
                path: path.to_path_buf(),
                row_ids: BTreeSet::new(),
                composed: Arc::new(Vec::new()),
            });
            entry.segments.last_mut().expect("just pushed")
        };
        let mut new_row_ids: u64 = 0;
        // Incremental composition instead of replaying the whole history:
        // row ids are recorded once and never removed, so folding the current
        // footer once per statement (O(footer bytes)) plus the new ids
        // (O(new ids)) reproduces the replay's footer ∪ all-ids recomputation
        // without its O(all recorded ids) term — the quadratic cost of
        // repeated small DELETEs inside one transaction. Folding the footer
        // EVERY statement (not just at composition start) keeps the result
        // byte-identical to the replay even if the segment's footer gained
        // bits in the already-composed range; bits are never cleared here.
        let composed = Arc::make_mut(&mut entry.composed);
        if composed.len() < footer_bitmap.len() {
            composed.resize(footer_bitmap.len(), 0);
        }
        for (dst, src) in composed.iter_mut().zip(footer_bitmap.iter()) {
            *dst |= src;
        }
        for row_id in newly_deleted {
            if entry.row_ids.insert(row_id) {
                new_row_ids += 1;
                let byte = (row_id / 8) as usize;
                let bit = (row_id % 8) as u8;
                if byte >= composed.len() {
                    composed.resize(byte + 1, 0);
                }
                composed[byte] |= 1u8 << bit;
            }
        }
        // `Arc::make_mut` mutated the existing allocation in place when the
        // Arc was unique (the common case); when a reader still held the old
        // snapshot it cloned once — the same cost the full replay always paid.
        // Charge after the `entry` borrow ends; `charge` re-borrows `inner`.
        let txn = inner.get_mut(&txn_id).expect("entry just created");
        txn.charge(new_row_ids.saturating_mul(POSITION_CHARGE_BYTES))?;
        Ok(())
    }

    /// Record matched rows of a committed memtable for deferred removal.
    pub fn register_memtable_tombstones(
        &self,
        txn_id: u64,
        db: &str,
        table: &str,
        partitions: Option<&[String]>,
        memtable: Arc<MemTable>,
        positions: impl IntoIterator<Item = u32>,
    ) -> crate::common::error::Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let entry = Self::table_entry(&mut inner, txn_id, db, table, partitions)?;
        let memtable_id = memtable.id();
        let entry = if let Some(existing) = entry.memtable_entry_mut(memtable_id) {
            existing
        } else {
            entry.memtables.push(MemtableTombstones {
                memtable,
                positions: Arc::new(BTreeSet::new()),
            });
            entry.memtables.last_mut().expect("just pushed")
        };
        // Differential merge instead of clone-then-extend: insert each
        // incoming position straight into the set (O(log n) per position,
        // duplicate positions are the no-op they already were), cloning the
        // stored set only when a reader still holds the old `Arc` snapshot.
        let positions_set = Arc::make_mut(&mut entry.positions);
        let mut new_positions = 0u64;
        for position in positions {
            if positions_set.insert(position) {
                new_positions += 1;
            }
        }
        let txn = inner.get_mut(&txn_id).expect("entry just created");
        txn.charge(new_positions.saturating_mul(POSITION_CHARGE_BYTES))?;
        Ok(())
    }

    /// Charge a transactional INSERT's buffered memtable bytes against the
    /// transaction's in-memory budget. Transactional memtables are invisible
    /// to every background relief valve (spill, pressure flush, close-of-day
    /// flush) until COMMIT, so an uncharged transaction could grow memory
    /// without bound; an over-budget statement fails like oversized deferred
    /// DML does, and the entry created here is dropped by the usual
    /// COMMIT/ROLLBACK registry cleanup.
    pub fn charge_txn_insert_bytes(
        &self,
        txn_id: u64,
        db: &str,
        table: &str,
        bytes: u64,
    ) -> crate::common::error::Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let _table = Self::table_entry(&mut inner, txn_id, db, table, None)?;
        let txn = inner.get_mut(&txn_id).expect("table_entry just ensured it");
        txn.charge_insert(bytes)
    }

    /// Transfer only buffered image charges from a private statement staging
    /// transaction. Validate before mutation so a failed transfer is inert.
    pub(crate) fn adopt_staged_insert_bytes(
        &self,
        staged: u64,
        owner: u64,
        db: &str,
        table: &str,
        view_bytes: u64,
    ) -> crate::common::error::Result<u64> {
        let mut inner = self.inner.lock().unwrap();
        if staged == owner {
            return Err(crate::common::error::TaibaiError::Internal(
                "staged and owner transaction IDs must differ".into(),
            ));
        }
        Self::ensure_writable(&inner, staged)?;
        Self::ensure_writable(&inner, owner)?;
        let bytes = inner
            .get(&staged)
            .map_or(0, |txn| txn.mutation_bytes)
            .saturating_add(view_bytes);
        Self::table_entry(&mut inner, owner, db, table, None)?;
        inner.get_mut(&owner).unwrap().charge(bytes)?;
        inner.remove(&staged);
        Ok(bytes)
    }

    pub(crate) fn release_insert_bytes(&self, txn_id: u64, bytes: u64) {
        if let Some(txn) = self.inner.lock().unwrap().get_mut(&txn_id) {
            txn.mutation_bytes = txn.mutation_bytes.saturating_sub(bytes);
        }
    }

    /// Charge and install a statement's events together. No partial append
    /// survives a budget failure.
    pub(crate) fn defer_update_events(
        &self,
        txn_id: u64,
        db: &str,
        table: &str,
        batches: Vec<RecordBatch>,
    ) -> crate::common::error::Result<()> {
        let bytes = batches
            .iter()
            .map(|b| b.estimated_size_bytes() as u64)
            .sum();
        let mut inner = self.inner.lock().unwrap();
        Self::table_entry(&mut inner, txn_id, db, table, None)?;
        inner.get_mut(&txn_id).unwrap().charge(bytes)?;
        Self::table_entry(&mut inner, txn_id, db, table, None)?
            .deferred_update_batches
            .extend(batches);
        Ok(())
    }

    pub(crate) fn register_delete_effects(
        &self,
        txn_id: u64,
        db: &str,
        table: &str,
        deleted: u64,
        batches: Vec<RecordBatch>,
    ) -> crate::common::error::Result<()> {
        use crate::common::error::TaibaiError;
        let bytes = batches.iter().try_fold(0u64, |total, batch| {
            total.checked_add(batch.estimated_size_bytes() as u64)
                .ok_or_else(|| TaibaiError::Internal("delete event byte count overflow".into()))
        })?;
        let mut inner = self.inner.lock().unwrap();
        let entry = Self::table_entry(&mut inner, txn_id, db, table, None)?;
        let next_count = entry.deleted_rows.checked_add(deleted)
            .ok_or_else(|| TaibaiError::Internal("deleted row count overflow".into()))?;
        let txn = inner.get_mut(&txn_id).expect("table_entry ensured transaction");
        let index = txn.tables.iter().position(|e| e.db == db && e.table == table)
            .expect("table_entry ensured table");
        txn.charge(bytes)?;
        // No fallible operation between charging and recording both effects.
        let entry = &mut txn.tables[index];
        entry.deferred_delete_batches.extend(batches);
        entry.deleted_rows = next_count;
        Ok(())
    }

    /// Bytes this transaction has already charged. Statement planners use it
    /// to pre-check that ALL of a statement's upcoming charges fit the
    /// budget before the first side effect — a mid-statement budget failure
    /// after registrations used to leave tombstones that COMMIT materialized
    /// without their replacement images.
    pub fn mutation_bytes_of(&self, txn_id: u64) -> u64 {
        self.inner
            .lock()
            .unwrap()
            .get(&txn_id)
            .map(|txn| txn.active_plan().mutation_bytes)
            .unwrap_or(0)
    }

    /// Pre-check that a statement's staged charges fit the transaction's
    /// remaining mutation budget BEFORE the first staged effect is applied,
    /// so the apply phase cannot fail midway on a budget charge (the same
    /// class of half-statement gap `mutation_bytes_of` exists to close).
    pub fn precheck_statement_charge(
        &self,
        txn_id: u64,
        staged_bytes: u64,
    ) -> crate::common::error::Result<()> {
        let inner = self.inner.lock().unwrap();
        Self::ensure_writable(&inner, txn_id)?;
        let total = inner.get(&txn_id).map_or(0, |txn| txn.mutation_bytes)
            .saturating_add(staged_bytes);
        drop(inner);
        let budget = txn_mutation_budget_bytes();
        if total > budget {
            return Err(crate::common::error::TaibaiError::ResourceBusy(format!(
                "transaction deferred mutations would charge {total} bytes against the {budget} byte in-memory mutation budget; commit or roll back and split the work"
            )));
        }
        Ok(())
    }

    /// Statement-scope undo of [`Self::register_segment_tombstones`]: a
    /// failed statement must not leave tombstones behind that a later COMMIT
    /// would materialize. Registered row ids never coincide with
    /// footer-deleted rows (the DML scan skips them), so clearing their bits
    /// from the composed bitmap leaves exactly footer ∪ other-statements'
    /// ids. Charges are refunded; an emptied segment entry is dropped.
    pub fn unregister_segment_tombstones(
        &self,
        txn_id: u64,
        db: &str,
        table: &str,
        path: &Path,
        row_ids: &[u64],
    ) {
        let mut inner = self.inner.lock().unwrap();
        let Some(txn) = inner.get_mut(&txn_id) else {
            return;
        };
        let Some(entry) = txn
            .tables
            .iter_mut()
            .find(|entry| entry.db == db && entry.table == table)
        else {
            return;
        };
        let Some(index) = entry.segments.iter().position(|seg| seg.path == path) else {
            return;
        };
        let mut removed = 0u64;
        {
            let segment = &mut entry.segments[index];
            let composed = std::sync::Arc::make_mut(&mut segment.composed);
            for &row_id in row_ids {
                if segment.row_ids.remove(&row_id) {
                    removed += 1;
                    let byte = (row_id / 8) as usize;
                    if byte < composed.len() {
                        composed[byte] &= !(1u8 << (row_id % 8));
                    }
                }
            }
        }
        if entry.segments[index].row_ids.is_empty() {
            entry.segments.swap_remove(index);
        }
        if removed > 0 {
            let txn = inner.get_mut(&txn_id).expect("entry borrowed above");
            txn.mutation_bytes = txn
                .mutation_bytes
                .saturating_sub(removed.saturating_mul(POSITION_CHARGE_BYTES));
        }
    }

    /// Statement-scope undo of [`Self::register_memtable_tombstones`],
    /// mirroring [`Self::unregister_segment_tombstones`].
    pub fn unregister_memtable_tombstones(
        &self,
        txn_id: u64,
        db: &str,
        table: &str,
        memtable_id: Uuid,
        positions: &[u32],
    ) {
        let mut inner = self.inner.lock().unwrap();
        let Some(txn) = inner.get_mut(&txn_id) else {
            return;
        };
        let Some(entry) = txn
            .tables
            .iter_mut()
            .find(|entry| entry.db == db && entry.table == table)
        else {
            return;
        };
        let Some(index) = entry
            .memtables
            .iter()
            .position(|entry| entry.memtable.id() == memtable_id)
        else {
            return;
        };
        let mut removed = 0u64;
        {
            let set = std::sync::Arc::make_mut(&mut entry.memtables[index].positions);
            for &position in positions {
                if set.remove(&position) {
                    removed += 1;
                }
            }
        }
        if entry.memtables[index].positions.is_empty() {
            entry.memtables.swap_remove(index);
        }
        if removed > 0 {
            let txn = inner.get_mut(&txn_id).expect("entry borrowed above");
            txn.mutation_bytes = txn
                .mutation_bytes
                .saturating_sub(removed.saturating_mul(POSITION_CHARGE_BYTES));
        }
    }

    /// Account one INSERT statement's catalog `row_count` increment so
    /// ROLLBACK can retract it. The entry already exists: every
    /// transactional INSERT goes through [`Self::charge_txn_insert_bytes`].
    pub fn note_inserted_rows(&self, txn_id: u64, db: &str, table: &str, rows: u64) -> crate::common::error::Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let entry = Self::table_entry(&mut inner, txn_id, db, table, None)?;
        entry.inserted_rows = entry.inserted_rows.saturating_add(rows);
        Ok(())
    }

    /// Drain the transaction's per-table inserted-row deltas for ROLLBACK
    /// retraction (zeroes the counters, so a double rollback is a no-op).
    pub fn take_inserted_rows_by_table(&self, txn_id: u64) -> Vec<(String, String, u64)> {
        let mut inner = self.inner.lock().unwrap();
        let Some(txn) = inner.get_mut(&txn_id) else {
            return Vec::new();
        };
        txn.tables
            .iter_mut()
            .filter(|entry| entry.inserted_rows > 0)
            .map(|entry| {
                let rows = entry.inserted_rows;
                entry.inserted_rows = 0;
                (entry.db.clone(), entry.table.clone(), rows)
            })
            .collect()
    }

    pub fn defer_delete_event(
        &self,
        txn_id: u64,
        db: &str,
        table: &str,
        batch: RecordBatch,
    ) -> crate::common::error::Result<()> {
        let bytes = batch.estimated_size_bytes() as u64;
        let mut inner = self.inner.lock().unwrap();
        Self::table_entry(&mut inner, txn_id, db, table, None)?;
        inner
            .get_mut(&txn_id)
            .expect("entry just created")
            .charge(bytes)?;
        Self::table_entry(&mut inner, txn_id, db, table, None)?
            .deferred_delete_batches
            .push(batch);
        Ok(())
    }

    pub fn defer_update_event(
        &self,
        txn_id: u64,
        db: &str,
        table: &str,
        batch: RecordBatch,
    ) -> crate::common::error::Result<()> {
        let bytes = batch.estimated_size_bytes() as u64;
        let mut inner = self.inner.lock().unwrap();
        Self::table_entry(&mut inner, txn_id, db, table, None)?;
        inner
            .get_mut(&txn_id)
            .expect("entry just created")
            .charge(bytes)?;
        Self::table_entry(&mut inner, txn_id, db, table, None)?
            .deferred_update_batches
            .push(batch);
        Ok(())
    }

    /// Composed delete bitmap for one of the transaction's pinned segments.
    pub fn segment_overlay(&self, txn_id: u64, path: &Path) -> Option<Arc<Vec<u8>>> {
        let inner = self.inner.lock().unwrap();
        let txn = inner.get(&txn_id)?;
        txn.active_plan()
            .tables
            .iter()
            .flat_map(|entry| entry.segments.iter())
            .find(|segment| segment.path == path)
            .map(|segment| Arc::clone(&segment.composed))
    }

    /// Existing tombstone row ids recorded for a segment by earlier
    /// statements of this transaction, so a later statement can seed its
    /// match bitmap and not double-count rows it already deleted.
    pub fn segment_row_ids(&self, txn_id: u64, path: &Path) -> Vec<u64> {
        let inner = self.inner.lock().unwrap();
        let Some(txn) = inner.get(&txn_id) else {
            return Vec::new();
        };
        txn.active_plan()
            .tables
            .iter()
            .flat_map(|entry| entry.segments.iter())
            .find(|segment| segment.path == path)
            .map(|segment| segment.row_ids.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Positions to hide in one of the transaction's pinned memtables.
    pub fn memtable_positions(&self, txn_id: u64, memtable_id: Uuid) -> Option<Arc<BTreeSet<u32>>> {
        let inner = self.inner.lock().unwrap();
        let txn = inner.get(&txn_id)?;
        txn.active_plan()
            .tables
            .iter()
            .flat_map(|entry| entry.memtables.iter())
            .find(|entry| entry.memtable.id() == memtable_id)
            .map(|entry| Arc::clone(&entry.positions))
    }

    /// The memtable batch as this transaction sees it: earlier statements'
    /// tombstoned rows are filtered out, and the returned position map
    /// translates filtered-batch coordinates back to absolute positions in
    /// the memtable's batch. The committed batch is never mutated between
    /// statements (only tombstone positions are recorded), so every
    /// deferred-DML consumer — DELETE planning, UPDATE planning, change
    /// events — must read through this view or a re-match would
    /// double-count the already-doomed rows.
    pub fn memtable_batch_visible_to_txn(
        &self,
        txn_id: u64,
        memtable: &MemTable,
        original: &Arc<RecordBatch>,
    ) -> crate::common::error::Result<(Arc<RecordBatch>, Option<Vec<u32>>)> {
        match self.memtable_positions(txn_id, memtable.id()) {
            Some(positions) if !positions.is_empty() => {
                let keep: Vec<u32> = (0..original.num_rows() as u32)
                    .filter(|row| !positions.contains(row))
                    .collect();
                let filtered = original.take_rows_shared(keep.clone().into())?;
                Ok((Arc::new(filtered), Some(keep)))
            }
            _ => Ok((Arc::clone(original), None)),
        }
    }

    /// True when any live transaction holds deferred mutations (pins) on the
    /// table: compaction and TTL must leave its segments alone.
    pub fn table_has_pins(&self, db: &str, table: &str) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.values().any(|txn| {
            txn.active_plan().tables
                .iter()
                .any(|entry| entry.db == db && entry.table == table && entry.is_pinned())
        })
    }

    pub fn segment_pin_conflicts(&self, db: &str, table: &str, path: &Path) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.values().any(|txn| {
            txn.active_plan().tables.iter().any(|entry| {
                entry.db == db
                    && entry.table == table
                    && entry.segments.iter().any(|segment| segment.path == path)
            })
        })
    }

    /// True when a transaction *other* than `txn_id` pins the table. DML
    /// outside the pinning transaction (auto-commit statements, other open
    /// transactions) must not run while pins exist: an auto-commit DELETE
    /// physically removes memtable rows and shifts positions, so a later
    /// COMMIT of the pinned transaction would delete the wrong rows.
    pub fn table_pinned_by_other(&self, txn_id: u64, db: &str, table: &str) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.iter().any(|(&holder, txn)| {
            holder != txn_id
                && txn.active_plan().tables
                    .iter()
                    .any(|entry| entry.db == db && entry.table == table && entry.is_pinned())
        })
    }

    /// True when a background flush must skip this memtable: a transaction
    /// still needs its batch positions stable for the deferred removal.
    pub fn is_memtable_pinned(&self, memtable_id: Uuid) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.values().any(|txn| {
            txn.active_plan().tables.iter().any(|entry| {
                entry
                    .memtables
                    .iter()
                    .any(|pinned| pinned.memtable.id() == memtable_id)
            })
        })
    }

    /// Only tests may detach a plan. Production commits use CommitLease.
    #[cfg(test)]
    pub fn take(&self, txn_id: u64) -> Option<TxnMutations> {
        let mut inner = self.inner.lock().unwrap();
        if inner.get(&txn_id)?.frozen.is_some() {
            return None;
        }
        inner.remove(&txn_id)
    }

    #[cfg(test)]
    pub fn put_back(&self, txn_id: u64, mutations: TxnMutations) {
        let mut inner = self.inner.lock().unwrap();
        assert!(!inner.contains_key(&txn_id));
        assert!(mutations.frozen.is_none());
        inner.insert(txn_id, mutations);
    }

    /// Cleanup cannot revoke a commit lease or release recovery pins.
    pub fn remove(&self, txn_id: u64) -> u64 {
        let mut inner = self.inner.lock().unwrap();
        if inner.get(&txn_id).is_some_and(|txn| txn.frozen.is_some()) {
            tracing::warn!(txn_id, "refusing to discard frozen transaction");
            return 0;
        }
        inner.remove(&txn_id)
            .map(|txn| txn.tables.iter().map(|entry| entry.deleted_rows).sum())
            .unwrap_or(0)
    }
}

impl TxnMutations {
    fn active_plan(&self) -> &Self {
        self.frozen.as_ref().map_or(self, |state| state.plan.as_ref())
    }

    pub fn tables(&self) -> &[TableTxnMutations] {
        &self.active_plan().tables
    }

    /// Charge bytes a transactional INSERT buffered into its transactional
    /// memtables. Same budget as deferred DML: both are memory the transaction
    /// holds that no background relief valve may reclaim before COMMIT.
    pub fn charge_insert(&mut self, bytes: u64) -> crate::common::error::Result<()> {
        self.charge(bytes)
    }

    fn charge(&mut self, bytes: u64) -> crate::common::error::Result<()> {
        let next_bytes = self.mutation_bytes.saturating_add(bytes);
        let budget = txn_mutation_budget_bytes();
        if next_bytes > budget {
            return Err(crate::common::error::TaibaiError::ResourceBusy(format!(
                "transaction in-memory mutation budget exceeded: {} bytes charged against a {} byte limit (deferred DML plans plus buffered transactional inserts); the transaction is too large to keep in memory - commit or roll back and split the work",
                next_bytes, budget
            )));
        }
        self.mutation_bytes = next_bytes;
        Ok(())
    }
}

/// Remove the given batch positions (deferred memtable tombstones) from a
/// snapshot. Positions are prefix-stable indices recorded at statement time;
/// appends only grow a memtable batch, so they stay valid until COMMIT.
pub fn filter_batch_excluding_positions(
    batch: &RecordBatch,
    positions: &BTreeSet<u32>,
) -> crate::common::error::Result<RecordBatch> {
    if positions.is_empty() {
        return Ok(batch.clone());
    }
    let keep: Vec<u32> = (0..batch.num_rows() as u32)
        .filter(|row| !positions.contains(row))
        .collect();
    if keep.len() == batch.num_rows() {
        return Ok(batch.clone());
    }
    let columns = batch
        .columns
        .iter()
        .map(|column| column.take(&keep))
        .collect();
    RecordBatch::try_new(batch.schema.clone(), columns)
}

#[cfg(test)]
#[path = "txn_mutations_test.rs"]
mod tests;

mod commit_lease;
pub(crate) use commit_lease::CommitLease;
