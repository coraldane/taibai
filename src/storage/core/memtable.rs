use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Instant;
use uuid::Uuid;

use crate::common::error::Result;
use crate::types::batch::{RecordBatch, Schema};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum MemTableState {
    Pending,
    Flushing,
    Flushed,
    /// Persisted to a segment but kept resident for same-day queries. Unlike
    /// `Flushed`, an `Archived` memtable is NOT removed by `remove_flushed()`;
    /// it stays readable until an explicit close-of-day clears it. This realises
    /// the design's "checkpoint flush copies (does not move) and keeps the data
    /// resident" semantics for tables that are NOT accelerated by a hot store.
    ///
    /// RESERVED VALUE: no production path writes this state today (grep for
    /// `MemTableState::Archived` — the only writers are `rename_table`, which
    /// merely propagates an already-Archived state to its replacement, and
    /// the `state()` byte mapping below). Do NOT remove the variant: the
    /// u8 encoding is part of the state byte surface (`state()`/`set_state`)
    /// and preserved for serialization compatibility; a future close-of-day
    /// checkpoint flush is expected to take this value up again.
    Archived,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnVisibility {
    Uncommitted(u64),
    Committed,
    Aborted,
}

/// Where a pending memtable's rows live. Committed rows are always durable in
/// the memtable's tail file, so the resident batch is only a query
/// acceleration copy: spilling drops it and re-points the memtable at its
/// tail, from which the rows are lazily re-materialized on first access.
enum MemTableBacking {
    Resident,
    Spilled { tail_path: PathBuf, rows: u64 },
}

pub struct MemTable {
    id: Uuid,
    db: String,
    table: String,
    partition_key: String,
    schema: Schema,
    batch: RwLock<Option<Arc<RecordBatch>>>,
    backing: RwLock<MemTableBacking>,
    /// Tail file backing a spilled memtable (set by `MemTable::spilled`).
    /// Kept outside `backing` so a resident memtable can be demoted back to
    /// spilled when replication appends more frames to its tail.
    tail_path: Mutex<Option<PathBuf>>,
    state: AtomicU8,
    row_count: AtomicU64,
    created_at: Instant,
    txn_id: AtomicU64,
    visibility: RwLock<TxnVisibility>,
    /// Bumped whenever the resident batch is wholesale replaced (REPLACE
    /// conflict filtering, rollback restores). Appends only extend the batch
    /// tail, so REPLACE conflict key indexes can refresh incrementally on a
    /// stable version and rebuild on a bump.
    content_version: AtomicU64,
    /// Set when this memtable's durable-tail commit failed: the tail file
    /// (if any was created) may be torn, so the next flush must take the
    /// segment protocol instead of trusting the tail's presence on disk.
    needs_segment_flush: AtomicBool,
    /// Logically deleted rows as absolute positions in the never-compacted
    /// resident batch. DELETE/REPLACE no longer copy the batch: they set
    /// bits here, and every read returns the mask-filtered view. Positions
    /// stay stable for the lifetime of the batch, so the durable-tail
    /// sidecars and the REPLACE key index keep their coordinates.
    deleted: RwLock<DeletedRows>,
    /// Cached mask-filtered view, keyed by the (content version, physical
    /// rows, mask version) it was built from. Appends and new deletes make
    /// the key stale and the next read rebuilds.
    filtered_view: RwLock<Option<FilteredView>>,
}

/// Immutable snapshot of a memtable's deleted-row positions, for probes that
/// run outside the memtable's lock (REPLACE conflict matching, live-position
/// mapping).
#[derive(Clone, Default)]
pub struct DeletedRows {
    bits: Vec<u64>,
    count: u64,
    version: u64,
}

impl DeletedRows {
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn is_deleted(&self, position: u32) -> bool {
        let word = position as usize / 64;
        self.bits
            .get(word)
            .is_some_and(|bits| bits & (1u64 << (position % 64)) != 0)
    }

    /// Number of deleted rows strictly below `position`.
    pub fn deleted_before(&self, position: u32) -> u32 {
        let word = position as usize / 64;
        let mut count: u32 = 0;
        for bits in self.bits.iter().take(word) {
            count += bits.count_ones();
        }
        if word < self.bits.len() {
            let remainder = position % 64;
            if remainder > 0 {
                count += (self.bits[word] & ((1u64 << remainder) - 1)).count_ones();
            }
        }
        count
    }

    fn set(&mut self, position: u32) -> bool {
        let word = position as usize / 64;
        if self.bits.len() <= word {
            self.bits.resize(word + 1, 0);
        }
        let mask = 1u64 << (position % 64);
        if self.bits[word] & mask != 0 {
            return false;
        }
        self.bits[word] |= mask;
        self.count += 1;
        true
    }

    fn clear(&mut self, position: u32) -> bool {
        let word = position as usize / 64;
        let Some(bits) = self.bits.get_mut(word) else {
            return false;
        };
        let mask = 1u64 << (position % 64);
        if *bits & mask == 0 {
            return false;
        }
        *bits &= !mask;
        self.count -= 1;
        true
    }

    /// Map an absolute (batch) position to its index in the mask-filtered
    /// view. Callers only map positions of rows they know are not deleted.
    pub fn visible_position(&self, position: u32) -> u32 {
        position - self.deleted_before(position)
    }
}

struct FilteredView {
    content_version: u64,
    physical_rows: u64,
    mask_version: u64,
    batch: Arc<RecordBatch>,
}

impl MemTable {
    pub fn new(db: String, table: String, partition_key: String, schema: Schema) -> Self {
        Self {
            id: Uuid::new_v4(),
            db,
            table,
            partition_key,
            batch: RwLock::new(Some(Arc::new(RecordBatch::new(schema.clone())))),
            schema,
            backing: RwLock::new(MemTableBacking::Resident),
            tail_path: Mutex::new(None),
            state: AtomicU8::new(MemTableState::Pending as u8),
            row_count: AtomicU64::new(0),
            created_at: Instant::now(),
            txn_id: AtomicU64::new(0),
            visibility: RwLock::new(TxnVisibility::Committed),
            content_version: AtomicU64::new(0),
            needs_segment_flush: AtomicBool::new(false),
            deleted: RwLock::new(DeletedRows::default()),
            filtered_view: RwLock::new(None),
        }
    }

    pub fn with_txn(
        db: String,
        table: String,
        partition_key: String,
        schema: Schema,
        txn_id: u64,
    ) -> Self {
        Self {
            id: Uuid::new_v4(),
            db,
            table,
            partition_key,
            batch: RwLock::new(Some(Arc::new(RecordBatch::new(schema.clone())))),
            schema,
            backing: RwLock::new(MemTableBacking::Resident),
            tail_path: Mutex::new(None),
            state: AtomicU8::new(MemTableState::Pending as u8),
            row_count: AtomicU64::new(0),
            created_at: Instant::now(),
            txn_id: AtomicU64::new(txn_id),
            visibility: RwLock::new(TxnVisibility::Uncommitted(txn_id)),
            content_version: AtomicU64::new(0),
            needs_segment_flush: AtomicBool::new(false),
            deleted: RwLock::new(DeletedRows::default()),
            filtered_view: RwLock::new(None),
        }
    }

    pub fn db(&self) -> &str {
        &self.db
    }

    pub fn table(&self) -> &str {
        &self.table
    }

    pub fn partition_key(&self) -> &str {
        &self.partition_key
    }

    pub fn state(&self) -> MemTableState {
        match self.state.load(Ordering::Acquire) {
            0 => MemTableState::Pending,
            1 => MemTableState::Flushing,
            2 => MemTableState::Flushed,
            3 => MemTableState::Archived,
            _ => MemTableState::Pending,
        }
    }

    pub fn set_state(&self, new_state: MemTableState) {
        self.state.store(new_state as u8, Ordering::Release);
    }

    pub fn row_count(&self) -> u64 {
        self.row_count.load(Ordering::Acquire)
    }

    /// Standby replication apply: the tail now holds `total_rows` rows.
    /// A spilled memtable just updates its count; a RESIDENT one (already
    /// materialized before the append) is demoted back to spilled so the
    /// next access re-materializes the whole tail - otherwise the newer
    /// frames would stay invisible.
    pub fn set_tail_rows(&self, total_rows: u64) {
        // Lock order is always `batch` then `backing` (same as
        // ensure_resident); taking the batch first lets the resident copy be
        // dropped atomically with the backing switch.
        let mut batch_guard = self.batch.write().unwrap();
        let mut backing_guard = self.backing.write().unwrap();
        match &mut *backing_guard {
            MemTableBacking::Spilled { rows, .. } => {
                *rows = total_rows;
                drop(backing_guard);
                drop(batch_guard);
                self.row_count.store(total_rows, Ordering::Release);
            }
            MemTableBacking::Resident => {
                let tail_path = self.tail_path.lock().unwrap().clone();
                if let Some(tail_path) = tail_path {
                    *batch_guard = None;
                    *backing_guard = MemTableBacking::Spilled {
                        tail_path,
                        rows: total_rows,
                    };
                    drop(backing_guard);
                    drop(batch_guard);
                    *self.deleted.write().unwrap() = DeletedRows::default();
                    *self.filtered_view.write().unwrap() = None;
                    self.content_version.fetch_add(1, Ordering::Release);
                    self.row_count.store(total_rows, Ordering::Release);
                }
            }
        }
    }

    /// Standby replication: a tail sidecar (`.del`/`.upd`) changed the
    /// durable content of this memtable. A resident copy is stale, so drop
    /// it and demote to spilled; the next access re-decodes the tail plus
    /// the full sidecar chain. Already-spilled memtables need no work (their
    /// batch was materialized before the sidecar landed).
    pub fn demote_replicated_tail(&self) -> bool {
        let mut batch_guard = self.batch.write().unwrap();
        let mut backing_guard = self.backing.write().unwrap();
        if matches!(*backing_guard, MemTableBacking::Spilled { .. }) {
            return true;
        }
        let Some(tail_path) = self.tail_path.lock().unwrap().clone() else {
            return false;
        };
        let rows = self.row_count.load(Ordering::Acquire);
        *batch_guard = None;
        *backing_guard = MemTableBacking::Spilled { tail_path, rows };
        drop(backing_guard);
        drop(batch_guard);
        *self.deleted.write().unwrap() = DeletedRows::default();
        *self.filtered_view.write().unwrap() = None;
        self.content_version.fetch_add(1, Ordering::Release);
        true
    }

    /// Standby replication: install a complete tail snapshot under
    /// `tail_path` (TailReplace), or re-arm a memtable previously retired
    /// by a manifest commit. Any resident batch / logical delete mask from
    /// the superseded generation is discarded.
    pub fn reset_replicated_tail(&self, tail_path: PathBuf, rows: u64) {
        let mut batch_guard = self.batch.write().unwrap();
        let mut backing_guard = self.backing.write().unwrap();
        *batch_guard = None;
        *backing_guard = MemTableBacking::Spilled {
            tail_path: tail_path.clone(),
            rows,
        };
        drop(backing_guard);
        drop(batch_guard);
        *self.tail_path.lock().unwrap() = Some(tail_path);
        self.set_state(MemTableState::Pending);
        *self.visibility.write().unwrap() = TxnVisibility::Committed;
        self.row_count.store(rows, Ordering::Release);
        self.content_version.fetch_add(1, Ordering::Release);
        *self.deleted.write().unwrap() = DeletedRows::default();
        *self.filtered_view.write().unwrap() = None;
        self.needs_segment_flush.store(false, Ordering::Release);
    }

    /// Whether this memtable's tail commit failed and its next flush must
    /// take the segment protocol (see `needs_segment_flush`).
    pub fn needs_segment_flush(&self) -> bool {
        self.needs_segment_flush.load(Ordering::Acquire)
    }

    pub fn set_needs_segment_flush(&self, value: bool) {
        self.needs_segment_flush.store(value, Ordering::Release);
    }

    pub fn txn_id(&self) -> u64 {
        self.txn_id.load(Ordering::Acquire)
    }

    pub fn is_transactional(&self) -> bool {
        self.txn_id() != 0
    }

    pub fn visibility(&self) -> TxnVisibility {
        let guard = self.visibility.read().unwrap();
        *guard
    }

    pub fn mark_committed(&self) {
        let mut guard = self.visibility.write().unwrap();
        *guard = TxnVisibility::Committed;
        self.txn_id.store(0, Ordering::Release);
    }

    pub fn mark_aborted(&self) {
        let mut guard = self.visibility.write().unwrap();
        *guard = TxnVisibility::Aborted;
    }

    pub fn is_visible_to(&self, reader_txn_id: u64) -> bool {
        match self.visibility() {
            TxnVisibility::Committed => true,
            TxnVisibility::Aborted => false,
            TxnVisibility::Uncommitted(writer_txn_id) => writer_txn_id == reader_txn_id,
        }
    }

    pub fn append(&self, batch: &RecordBatch) -> Result<u64> {
        let added = batch.num_rows() as u64;
        if added == 0 {
            return Ok(0);
        }
        self.ensure_resident()?;
        let mut guard = self.batch.write().unwrap();
        match guard.as_mut() {
            Some(existing) => {
                let existing = Arc::make_mut(existing);
                for col_idx in 0..batch.num_columns() {
                    if let Some(src) = batch.column(col_idx) {
                        if let Some(dst) = existing.column_mut(col_idx) {
                            dst.extend(src)?;
                        }
                    }
                }
            }
            None => {
                *guard = Some(Arc::new(batch.clone()));
            }
        }
        self.row_count.fetch_add(added, Ordering::Release);
        Ok(added)
    }

    pub fn append_owned(&self, batch: RecordBatch) -> Result<u64> {
        let added = batch.num_rows() as u64;
        if added == 0 {
            return Ok(0);
        }
        self.ensure_resident()?;
        let mut guard = self.batch.write().unwrap();
        match guard.as_mut() {
            Some(existing) if existing.num_rows() > 0 => {
                let existing = Arc::make_mut(existing);
                if existing.num_columns() != batch.num_columns() {
                    return Err(crate::common::error::TaibaiError::Internal(format!(
                        "memtable append column count mismatch: {} != {}",
                        existing.num_columns(),
                        batch.num_columns()
                    )));
                }
                if existing
                    .columns
                    .iter()
                    .zip(&batch.columns)
                    .any(|(dst, src)| dst.data_type() != src.data_type())
                {
                    return Err(crate::common::error::TaibaiError::Internal(
                        "memtable append column type mismatch".into(),
                    ));
                }
                for (dst, src) in existing.columns.iter_mut().zip(batch.columns) {
                    // Consume the incoming buffers. Variable-width payloads use
                    // Vec::append instead of cloning one value at a time; fixed
                    // width columns remain one contiguous bulk copy.
                    dst.append_owned(src)?;
                }
            }
            _ => {
                *guard = Some(Arc::new(batch));
            }
        }
        self.row_count.fetch_add(added, Ordering::Release);
        Ok(added)
    }

    /// Freeze columns individually for mutation planning. Move the resident
    /// payload into immutable leaves once; subsequent plans share those
    /// leaves, including across row selections and constant assignments.
    pub fn read_mutation_snapshot(&self) -> Result<Option<Arc<RecordBatch>>> {
        self.ensure_resident()?;
        let mut guard = self.batch.write().unwrap();
        let Some(batch) = guard.as_mut() else {
            return Ok(None);
        };
        if batch.columns.iter().all(|c| c.is_selected()) {
            return Ok(Some(batch.clone()));
        }
        let owned = Arc::make_mut(batch);
        let rows: Arc<[u32]> = (0..owned.num_rows() as u32).collect::<Vec<_>>().into();
        for column in &mut owned.columns {
            if column.is_selected() {
                continue;
            }
            let data_type = column.data_type();
            let leaf =
                std::mem::replace(column, crate::types::array::ColumnArray::empty(data_type));
            *column = crate::types::array::ColumnArray::selected(
                vec![(Arc::new(leaf), rows.clone())].into(),
                data_type,
                rows.len(),
            );
        }
        Ok(Some(batch.clone()))
    }

    pub fn read(&self) -> Option<RecordBatch> {
        self.visible_snapshot_arc()
            .map(|batch| batch.as_ref().clone())
    }

    /// Owned-batch view without the deep copy: the same snapshot as `read()`
    /// shared through its `Arc`. The memtable's mutators go through
    /// `Arc::make_mut`, so the returned snapshot is frozen even if the
    /// memtable appends or is replaced afterwards. Prefer this over `read()`
    /// in new call sites that only read the batch — the deep clone of
    /// `read()` is only worth paying when the caller needs to mutate the
    /// batch.
    pub fn read_arc(&self) -> Option<Arc<RecordBatch>> {
        self.read_snapshot_arc()
    }

    /// Run `f` on a shared snapshot of the batch. The read lock is held
    /// only for the `Arc` clone; the transform itself runs lock-free, and
    /// the untouched-source fast paths of the scanner can take the
    /// snapshot's ownership (zero copy) when this memtable is the sole
    /// holder.
    pub fn read_with<R>(&self, f: impl FnOnce(Arc<RecordBatch>) -> R) -> Option<R> {
        self.visible_snapshot_arc().map(f)
    }

    pub fn take_batch(&self) -> Option<RecordBatch> {
        if !self.has_deleted_rows() {
            if self.ensure_resident().is_err() {
                return None;
            }
            let mut guard = self.batch.write().unwrap();
            return guard
                .take()
                .map(|batch| Arc::try_unwrap(batch).unwrap_or_else(|shared| shared.as_ref().clone()));
        }
        let view = self.visible_snapshot_arc();
        self.batch.write().unwrap().take();
        self.clear_deleted_rows();
        view.map(|batch| Arc::try_unwrap(batch).unwrap_or_else(|shared| shared.as_ref().clone()))
    }

    /// Empty the memtable without materializing the batch. Unlike
    /// `take_batch()`, this drops the shared `Arc` instead of deep-copying
    /// the data when another holder (e.g. an in-flight pubsub event) still
    /// references it. Use at every discard-only call site.
    pub fn clear_batch(&self) {
        let mut guard = self.batch.write().unwrap();
        guard.take();
        drop(guard);
        self.clear_deleted_rows();
    }

    /// Copy the current batch without moving it out. Used by the checkpoint
    /// flush path so the data stays resident (then the memtable is marked
    /// `Archived`), in contrast to `take_batch()` which empties the memtable.
    pub fn read_snapshot(&self) -> Option<RecordBatch> {
        self.visible_snapshot_arc()
            .map(|batch| batch.as_ref().clone())
    }

    /// Share the current batch without copying it. The pubsub commit hook
    /// uses this so change notifications cost an `Arc` clone instead of a
    /// full column copy on the transaction-commit path.
    pub fn read_snapshot_arc(&self) -> Option<Arc<RecordBatch>> {
        self.visible_snapshot_arc()
    }

    /// Mask-filtered view of the resident batch, shared through its `Arc`.
    /// Returns `None` when the memtable holds no visible rows (empty or
    /// entirely deleted). The filtered form is built once per generation
    /// and cached.
    fn visible_snapshot_arc(&self) -> Option<Arc<RecordBatch>> {
        self.try_visible_snapshot_arc().ok().flatten()
    }

    /// Durability callers must propagate residency and filtering failures.
    /// Only an empty or fully masked batch may be omitted.
    pub(crate) fn try_visible_snapshot_arc(&self) -> Result<Option<Arc<RecordBatch>>> {
        if self.row_count() == 0 {
            return Ok(None);
        }
        self.ensure_resident()?;
        // Capture the batch, content generation and deletion mask under
        // the same batch read lock. Replacement holds the corresponding
        // write lock until its old mask has been retired. Never combine
        // a batch from one generation with another generation's mask.
        let (batch, physical_rows, content_version, mask) = {
            let guard = self.batch.read().unwrap();
            let batch = match guard.as_ref() {
                Some(batch) => Arc::clone(batch),
                None if self.row_count() == 0 => return Ok(None),
                None => return Err(crate::common::error::TaibaiError::Storage(
                    format!("nonempty memtable {} has no resident batch", self.id()),
                )),
            };
            let physical_rows = batch.num_rows() as u64;
            let content_version = self.content_version();
            let mask = self.deleted.read().unwrap().clone();
            (batch, physical_rows, content_version, mask)
        };
        if physical_rows == 0 {
            return Ok(None);
        }
        if mask.is_empty() {
            return Ok(Some(batch));
        }
        let mask_version = mask.version();
        if let Some(cached) = self.filtered_view.read().unwrap().as_ref() {
            if cached.content_version == content_version
                && cached.physical_rows == physical_rows
                && cached.mask_version == mask_version
            {
                return Ok(Some(Arc::clone(&cached.batch)));
            }
        }
        let mut keep = Vec::with_capacity(physical_rows as usize - mask.count() as usize);
        for row in 0..physical_rows as u32 {
            if !mask.is_deleted(row) {
                keep.push(row);
            }
        }
        if keep.is_empty() {
            return Ok(None);
        }
        let filtered = Arc::new(batch.take_rows_shared(keep.into())?);
        *self.filtered_view.write().unwrap() = Some(FilteredView {
            content_version,
            physical_rows,
            mask_version,
            batch: Arc::clone(&filtered),
        });
        Ok(Some(filtered))
    }

    /// Logically delete rows at absolute positions in the resident batch.
    /// Positions stay stable for the lifetime of the batch; reads return the
    /// mask-filtered view. Returns `false` when the memtable is no longer
    /// pending (a flush raced the caller).
    pub fn mark_rows_deleted(&self, positions: &[u32]) -> bool {
        if self.state() != MemTableState::Pending {
            return false;
        }
        if positions.is_empty() {
            return true;
        }
        if self.ensure_resident().is_err() {
            return false;
        }
        let physical_rows = self.row_count();
        let mut deleted = self.deleted.write().unwrap();
        let mut changed = false;
        for &position in positions {
            if position as u64 >= physical_rows {
                continue;
            }
            changed |= deleted.set(position);
        }
        if changed {
            deleted.version += 1;
            drop(deleted);
            *self.filtered_view.write().unwrap() = None;
        }
        true
    }

    /// Undo a [`Self::mark_rows_deleted`] (statement rollback). Best effort:
    /// positions of an already-compacted batch are simply absent.
    pub fn unmark_rows_deleted(&self, positions: &[u32]) {
        if positions.is_empty() {
            return;
        }
        let mut deleted = self.deleted.write().unwrap();
        let mut changed = false;
        for &position in positions {
            changed |= deleted.clear(position);
        }
        if changed {
            deleted.version += 1;
            drop(deleted);
            *self.filtered_view.write().unwrap() = None;
        }
    }

    pub fn deleted_rows_snapshot(&self) -> DeletedRows {
        self.deleted.read().unwrap().clone()
    }

    pub fn has_deleted_rows(&self) -> bool {
        self.deleted.read().unwrap().count > 0
    }

    /// Rows visible to readers: physical rows minus logically deleted rows.
    pub fn live_row_count(&self) -> u64 {
        self.row_count()
            .saturating_sub(self.deleted.read().unwrap().count)
    }

    /// Map absolute batch positions to their indices in the mask-filtered
    /// view. Callers only map rows they matched through the view, so every
    /// position names a live row.
    pub fn visible_positions(&self, positions: &[u32]) -> Vec<u32> {
        let deleted = self.deleted.read().unwrap();
        if deleted.is_empty() {
            return positions.to_vec();
        }
        positions
            .iter()
            .map(|&position| deleted.visible_position(position))
            .collect()
    }

    fn clear_deleted_rows(&self) {
        let mut deleted = self.deleted.write().unwrap();
        if deleted.count == 0 {
            return;
        }
        *deleted = DeletedRows::default();
        *self.filtered_view.write().unwrap() = None;
    }

    pub fn is_spilled(&self) -> bool {
        matches!(
            *self.backing.read().unwrap(),
            MemTableBacking::Spilled { .. }
        )
    }

    /// Resident bytes owned by this memtable; a spilled memtable keeps only
    /// metadata in memory.
    pub fn estimated_memory_bytes(&self) -> u64 {
        if self.is_spilled() {
            return 0;
        }
        self.batch
            .read()
            .unwrap()
            .as_ref()
            .map(|batch| batch.estimated_size_bytes() as u64)
            .unwrap_or(0)
    }

    /// Drop the resident batch and re-point this memtable at its durable
    /// tail. The caller must have verified (under the table mutation lock,
    /// after a tail barrier) that `tail_path` holds exactly `row_count()`
    /// committed rows. Returns `false` without changing anything when the
    /// memtable is no longer pending or has no resident rows.
    pub fn spill_to_tail(&self, tail_path: PathBuf) -> bool {
        if self.state() != MemTableState::Pending {
            return false;
        }
        // A logically deleted row only lives in the resident batch; the raw
        // tail still holds it. Spilling would strand the mask against a
        // re-materialized (unmasked) batch.
        if self.has_deleted_rows() {
            return false;
        }
        let mut batch_guard = self.batch.write().unwrap();
        let mut backing_guard = self.backing.write().unwrap();
        if self.state() != MemTableState::Pending {
            return false;
        }
        if matches!(*backing_guard, MemTableBacking::Spilled { .. }) {
            return false;
        }
        let Some(batch) = batch_guard.as_ref() else {
            return false;
        };
        let rows = batch.num_rows() as u64;
        if rows == 0 {
            return false;
        }
        *batch_guard = None;
        *backing_guard = MemTableBacking::Spilled { tail_path, rows };
        self.row_count.store(rows, Ordering::Release);
        true
    }

    /// Materialize a spilled memtable from its durable tail. Lock order is
    /// always `batch` then `backing`; the decode happens outside both locks.
    fn ensure_resident(&self) -> Result<()> {
        let tail_path = {
            let guard = self.backing.read().unwrap();
            match &*guard {
                MemTableBacking::Resident => return Ok(()),
                MemTableBacking::Spilled { tail_path, .. } => tail_path.clone(),
            }
        };
        // Sidecar-aware materialization: delete/update sidecars above the
        // tail replay exactly as recovery would. The primary's spill path
        // is gated to plain tails, so this matters for standby-registered
        // memtables (sidecars arrived by replication) — without it their
        // reads resurrected replicated deletes.
        let table_dir = tail_path
            .parent()
            .and_then(|dir| dir.parent())
            .map(|dir| dir.to_path_buf())
            .unwrap_or_else(|| tail_path.clone());
        let decoded = crate::storage::core::durable_tail::decode_tail_with_sidecars(
            &table_dir,
            self.id,
            &self.schema,
        )
        .and_then(|decoded| {
            decoded.map_or_else(
                || {
                    Err(crate::common::error::TaibaiError::Storage(format!(
                        "tail vanished during materialization: {}",
                        tail_path.display()
                    )))
                },
                |(partition_key, batch)| Ok((partition_key, batch)),
            )
        });
        let mut batch_guard = self.batch.write().unwrap();
        let mut backing_guard = self.backing.write().unwrap();
        let expected_rows = match &*backing_guard {
            MemTableBacking::Resident => return Ok(()),
            MemTableBacking::Spilled { rows, .. } => *rows,
        };
        let (_, batch) = decoded.map_err(|error| {
            // A tail whose layout predates an ALTER COLUMN (legacy data from
            // an older version) can never materialize against the current
            // catalog: count it and say so loudly — the rows stay on disk
            // but this memtable reads as empty until the table is reloaded.
            if crate::storage::core::durable_tail::is_schema_drift_error(&error) {
                crate::storage::core::durable_tail::note_tail_schema_drift(&tail_path, &error);
            }
            tracing::error!(
                error = %error,
                path = %tail_path.display(),
                db = %self.db,
                table = %self.table,
                "failed to materialize spilled memtable tail"
            );
            error
        })?;
        let decoded_rows = batch.num_rows() as u64;
        if decoded_rows != expected_rows {
            // The decoded content is authoritative and kept; the recorded
            // count is rewritten to match. Counted so the aggregate is
            // observable via `tail_damage_snapshot()`.
            crate::storage::core::durable_tail::note_rowcount_mismatch();
            tracing::error!(
                expected_rows,
                decoded_rows,
                path = %tail_path.display(),
                db = %self.db,
                table = %self.table,
                "spilled memtable tail row count mismatch; trusting the tail"
            );
            self.row_count.store(decoded_rows, Ordering::Release);
        }
        *batch_guard = Some(Arc::new(batch));
        *backing_guard = MemTableBacking::Resident;
        Ok(())
    }

    pub fn restore_batch(&self, batch: RecordBatch) {
        let rows = batch.num_rows() as u64;
        let mut guard = self.batch.write().unwrap();
        let mut backing_guard = self.backing.write().unwrap();
        *guard = Some(Arc::new(batch));
        *backing_guard = MemTableBacking::Resident;
        self.row_count.store(rows, Ordering::Release);
        self.content_version.fetch_add(1, Ordering::Release);
        *self.deleted.write().unwrap() = DeletedRows::default();
        *self.filtered_view.write().unwrap() = None;
    }

    pub fn id(&self) -> Uuid {
        self.id
    }

    pub fn recovered(
        id: Uuid,
        db: String,
        table: String,
        partition_key: String,
        batch: RecordBatch,
    ) -> Self {
        let rows = batch.num_rows() as u64;
        Self {
            id,
            db,
            table,
            partition_key,
            schema: batch.schema.clone(),
            batch: RwLock::new(Some(Arc::new(batch))),
            backing: RwLock::new(MemTableBacking::Resident),
            tail_path: Mutex::new(None),
            state: AtomicU8::new(MemTableState::Pending as u8),
            row_count: AtomicU64::new(rows),
            created_at: Instant::now(),
            txn_id: AtomicU64::new(0),
            visibility: RwLock::new(TxnVisibility::Committed),
            content_version: AtomicU64::new(0),
            needs_segment_flush: AtomicBool::new(false),
            deleted: RwLock::new(DeletedRows::default()),
            filtered_view: RwLock::new(None),
        }
    }

    /// A recovered or spilled memtable whose rows live only in its durable
    /// tail; the batch is materialized lazily on first access.
    pub fn spilled(
        id: Uuid,
        db: String,
        table: String,
        partition_key: String,
        schema: Schema,
        rows: u64,
        tail_path: PathBuf,
    ) -> Self {
        Self {
            id,
            db,
            table,
            partition_key,
            schema,
            batch: RwLock::new(None),
            backing: RwLock::new(MemTableBacking::Spilled {
                tail_path: tail_path.clone(),
                rows,
            }),
            tail_path: Mutex::new(Some(tail_path)),
            state: AtomicU8::new(MemTableState::Pending as u8),
            row_count: AtomicU64::new(rows),
            created_at: Instant::now(),
            txn_id: AtomicU64::new(0),
            visibility: RwLock::new(TxnVisibility::Committed),
            content_version: AtomicU64::new(0),
            needs_segment_flush: AtomicBool::new(false),
            deleted: RwLock::new(DeletedRows::default()),
            filtered_view: RwLock::new(None),
        }
    }

    /// Prepare a committed UPDATE target before the durable decision. The
    /// caller must hold its table/partition mutation gate continuously through
    /// publication. In particular, loading a spilled tail is fallible and must
    /// never be deferred to the publish callback.
    pub(crate) fn prepare_update_replacement(
        self: &Arc<Self>,
        batch: Arc<RecordBatch>,
    ) -> Result<impl FnOnce() + 'static> {
        if self.state() != MemTableState::Pending
            || self.is_transactional()
            || self.visibility() != TxnVisibility::Committed
        {
            return Err(crate::common::error::TaibaiError::Storage(format!(
                "UPDATE target {} is no longer committed and pending",
                self.id
            )));
        }
        self.ensure_resident()?;
        let target = Arc::clone(self);
        Ok(move || {
            let mut guard = target.batch.write().unwrap_or_else(|e| e.into_inner());
            target.install_replacement_locked(&mut guard, batch);
        })
    }

    /// Install an already materialized batch without I/O or fallible work.
    /// Preserve the batch -> deleted -> filtered_view lock order.
    fn install_replacement_locked(
        &self,
        slot: &mut Option<Arc<RecordBatch>>,
        batch: Arc<RecordBatch>,
    ) {
        let rows = batch.num_rows() as u64;
        *slot = Some(batch);
        self.row_count.store(rows, Ordering::Release);
        self.content_version.fetch_add(1, Ordering::Release);
        // The replacement is built from a mask-filtered snapshot.
        *self.deleted.write().unwrap_or_else(|e| e.into_inner()) = DeletedRows::default();
        *self.filtered_view.write().unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// Replace a live memtable while the caller holds the table mutation lock.
    /// Retain the checked interface for existing restore and rollback callers.
    pub fn replace_pending_batch(&self, batch: Arc<RecordBatch>) -> bool {
        if self.state() != MemTableState::Pending || self.ensure_resident().is_err() {
            return false;
        }
        let mut guard = self.batch.write().unwrap();
        if self.state() != MemTableState::Pending {
            return false;
        }
        self.install_replacement_locked(&mut guard, batch);
        true
    }

    /// Monotonic content version. Stable across tail-only appends; bumped when
    /// the batch is wholesale replaced.
    pub fn content_version(&self) -> u64 {
        self.content_version.load(Ordering::Acquire)
    }

    pub fn schema(&self) -> Schema {
        self.schema.clone()
    }

    /// Borrowed schema for the write path's per-statement layout checks —
    /// `schema()` deep-copies every ColumnDef on each call, which sat inside
    /// the partition mutation lock of every INSERT.
    pub fn schema_ref(&self) -> &Schema {
        &self.schema
    }

    pub fn age_secs(&self) -> u64 {
        self.created_at.elapsed().as_secs()
    }
}

/// Lazily built per-memtable key index for REPLACE conflict matching: maps
/// each constraint key to the resident row positions holding it. Refreshed
/// incrementally while the memtable only appends; rebuilt when the batch is
/// wholesale replaced (content version bump); compacted in place when REPLACE
/// conflict filtering removes rows. Probing with this index replaces the
/// per-statement full scan of every committed memtable.
pub struct ReplaceKeyIndex {
    signature: Vec<Vec<usize>>,
    content_version: u64,
    rows_indexed: u64,
    per_constraint:
        Vec<std::collections::HashMap<Vec<crate::types::scalar::ScalarValue>, Vec<u32>>>,
}

fn replace_key_positions_for_rows(
    batch: &RecordBatch,
    constraints: &[Vec<usize>],
    start_row: usize,
    maps: &mut [std::collections::HashMap<Vec<crate::types::scalar::ScalarValue>, Vec<u32>>],
) {
    for row_idx in start_row..batch.num_rows() {
        for (constraint_idx, indices) in constraints.iter().enumerate() {
            let mut key = Vec::with_capacity(indices.len());
            let mut valid = true;
            for &col_idx in indices {
                match batch.scalar(row_idx, col_idx) {
                    Some(value) if !value.is_null() => key.push(value),
                    _ => {
                        valid = false;
                        break;
                    }
                }
            }
            if valid {
                maps[constraint_idx]
                    .entry(key)
                    .or_default()
                    .push(row_idx as u32);
            }
        }
    }
}

type WritableTableKey = (String, String, String, u64);

/// Whether a batch diverges from the target schema and needs
/// [`align_batch_to_schema`]: widths differ, or same-width names sit at
/// different positions (DROP + ADD keeps the width). An empty target schema
/// (hand-built specs in tests) never aligns.
pub(crate) fn batch_matches_schema(batch: &RecordBatch, schema: &Schema) -> bool {
    if schema.num_columns() == 0 {
        return true;
    }
    batch.num_columns() == schema.num_columns()
        && batch
            .schema
            .columns
            .iter()
            .zip(schema.columns.iter())
            .all(|(batch_col, target_col)| batch_col.name.eq_ignore_ascii_case(&target_col.name))
}

/// Align a batch to the target schema: map every target column into the
/// batch by name (current name, then previous names — the batch keeps its
/// insert-time layout across RENAME/DROP), and fill columns the batch
/// predates (ALTER ADD COLUMN is catalog-only metadata) with the column's
/// DEFAULT, through the same `default_value_column` the segment-side aligned
/// read uses. Row count and row order are unchanged, so transactional
/// position maps stay valid. This is the ONE reconciliation for in-memory
/// batches; segment batches are reconciled at read time by
/// `SegmentReader::read_row_group_columns_aligned`.
pub(crate) fn align_batch_to_schema(batch: &RecordBatch, schema: &Schema) -> Result<RecordBatch> {
    let mut columns = Vec::with_capacity(schema.num_columns());
    for col_def in &schema.columns {
        let mapped = std::iter::once(&col_def.name)
            .chain(col_def.previous_names.iter())
            .find_map(|name| batch.schema.index_of(name));
        match mapped {
            Some(batch_idx) => columns.push(batch.columns[batch_idx].clone()),
            None => columns.push(crate::storage::segment::reader::default_value_column(
                col_def,
                batch.num_rows(),
            )?),
        }
    }
    RecordBatch::try_new(schema.clone(), columns)
}

pub struct MemTableManager {
    memtables: RwLock<Vec<Arc<MemTable>>>,
    writable: RwLock<HashMap<WritableTableKey, Weak<MemTable>>>,
    max_rows_per_memtable: u64,
    max_age_secs: u64,
    low_rate_max_rows: u64,
    low_rate_max_age_secs: u64,
    replace_key_indexes: RwLock<HashMap<Uuid, ReplaceKeyIndex>>,
    /// Rows per `(db, table, partition)` that reached segments (or will)
    /// without being mirrored into the hot store: non-fed auto-commit
    /// appends, committed transaction deltas, bulk/relaxed bypass writes.
    /// Zero/absent means every segment row of the partition is provably
    /// mirrored, which is what lets a resident-partition scan answer from
    /// the hot store alone even after the memtable has been flushed.
    hot_unfed_rows: Mutex<HashMap<(String, String, HotUnfedScope), u64>>,
    /// Deferred-DML registry (see `txn_mutations`). Set once by the engine
    /// after construction; flush selection consults it to skip memtables
    /// pinned by live transactions.
    txn_mutations: RwLock<Option<Arc<crate::storage::core::txn_mutations::TxnMutationRegistry>>>,
    /// Per-table authoritative write layout, set by width-changing DDL after
    /// the catalog flip (see `exec_alter_table`). New memtables are created
    /// with it, so hot state always matches the catalog even when an
    /// in-flight statement planned against the pre-ALTER schema.
    table_schemas: Mutex<HashMap<(String, String), std::sync::Arc<Schema>>>,
}

/// What one hot-unfed accounting entry scopes to. `Table` marks bypasses
/// whose partitions could not be derived (e.g. raw bulk payloads) and
/// disables the resident fast path for the whole table; `Partition`
/// disables it for one partition only. (The previous encoding used a
/// NUL-prefixed partition string as the table marker, which made the file
/// read as binary to tooling.)
#[derive(Clone, PartialEq, Eq, Hash)]
enum HotUnfedScope {
    Table,
    Partition(String),
}

impl MemTableManager {
    pub fn new(
        max_rows_per_memtable: u64,
        max_age_secs: u64,
        low_rate_max_rows: u64,
        low_rate_max_age_secs: u64,
    ) -> Self {
        Self {
            memtables: RwLock::new(Vec::new()),
            writable: RwLock::new(HashMap::new()),
            max_rows_per_memtable,
            max_age_secs,
            low_rate_max_rows,
            low_rate_max_age_secs: low_rate_max_age_secs.max(max_age_secs),
            replace_key_indexes: RwLock::new(HashMap::new()),
            hot_unfed_rows: Mutex::new(HashMap::new()),
            txn_mutations: RwLock::new(None),
            table_schemas: Mutex::new(HashMap::new()),
        }
    }

    /// Publish the layout new memtables of this table must use. Called by
    /// width-changing DDL under the table mutation lock, after the catalog
    /// flip: statements queued on the lock read it before their first
    /// append, so no memtable can outlive the ALTER with a stale layout.
    pub fn set_table_schema(&self, db: &str, table: &str, schema: Schema) {
        self.table_schemas.lock().unwrap().insert(
            (db.to_string(), table.to_string()),
            std::sync::Arc::new(schema),
        );
    }

    /// The layout new memtables of this table must use, if a width-changing
    /// DDL published one. Absent = the incoming statement schema governs.
    /// Returns a shared handle: this sits on the per-statement INSERT path,
    /// where the previous owned clone deep-copied every ColumnDef (name
    /// strings, previous_names, defaults) on every write.
    pub fn table_schema(&self, db: &str, table: &str) -> Option<std::sync::Arc<Schema>> {
        self.table_schemas
            .lock()
            .unwrap()
            .get(&(db.to_string(), table.to_string()))
            .cloned()
    }

    pub fn set_txn_mutations(
        &self,
        registry: Arc<crate::storage::core::txn_mutations::TxnMutationRegistry>,
    ) {
        *self.txn_mutations.write().unwrap() = Some(registry);
    }

    pub fn txn_mutations(
        &self,
    ) -> Option<Arc<crate::storage::core::txn_mutations::TxnMutationRegistry>> {
        self.txn_mutations.read().unwrap().clone()
    }

    /// Standby replication: refresh a tail-backed memtable's total row count
    /// after tail frames were appended (demotes a resident copy if needed).
    pub fn set_tail_rows(&self, id: Uuid, rows: u64) {
        let memtables = self.memtables.read().unwrap();
        if let Some(mt) = memtables.iter().find(|mt| mt.id() == id) {
            mt.set_tail_rows(rows);
        }
    }

    /// Standby replication: invalidate a materialized copy after a
    /// replicated sidecar changed the memtable's durable content.
    pub fn invalidate_replicated_tail(&self, id: Uuid) {
        let memtables = self.memtables.read().unwrap();
        if let Some(mt) = memtables.iter().find(|mt| mt.id() == id) {
            mt.demote_replicated_tail();
        }
    }

    /// Standby replication: register a full tail replacement snapshot,
    /// replacing any existing registration's materialized state (and
    /// re-arming a memtable retired by an earlier manifest commit).
    #[allow(clippy::too_many_arguments)]
    pub fn reset_replicated_tail(
        &self,
        id: Uuid,
        db: &str,
        table: &str,
        partition_key: &str,
        schema: Schema,
        rows: u64,
        tail_path: std::path::PathBuf,
    ) {
        let mut memtables = self.memtables.write().unwrap();
        if let Some(existing) = memtables.iter().find(|memtable| memtable.id() == id) {
            existing.reset_replicated_tail(tail_path, rows);
            return;
        }
        let memtable = Arc::new(MemTable::spilled(
            id,
            db.to_string(),
            table.to_string(),
            partition_key.to_string(),
            schema,
            rows,
            tail_path,
        ));
        memtables.push(Arc::clone(&memtable));
    }

    /// Standby replication: the primary's segment now durably holds these
    /// memtables' rows; retire the local spilled copies.
    pub fn retire_replicated_memtables(&self, ids: &[Uuid]) {
        let memtables = self.memtables.read().unwrap();
        for mt in memtables.iter() {
            if ids.contains(&mt.id()) {
                mt.set_state(MemTableState::Flushed);
                mt.clear_batch();
            }
        }
    }

    /// Record rows appended through a path that skipped the hot-store mirror.
    pub fn note_hot_unfed_rows(&self, db: &str, table: &str, partition: &str, rows: u64) {
        if rows == 0 {
            return;
        }
        let mut unfed = self.hot_unfed_rows.lock().unwrap();
        *unfed
            .entry((
                db.to_string(),
                table.to_string(),
                HotUnfedScope::Partition(partition.to_string()),
            ))
            .or_insert(0) += rows;
    }

    /// Unmirrored-row count for one partition. Test/introspection view of
    /// the accounting; the production claim paths go through
    /// [`Self::hot_partition_mirrored`] / [`Self::hot_table_fully_mirrored`].
    pub fn hot_unfed_rows(&self, db: &str, table: &str, partition: &str) -> u64 {
        let unfed = self.hot_unfed_rows.lock().unwrap();
        unfed
            .get(&(
                db.to_string(),
                table.to_string(),
                HotUnfedScope::Partition(partition.to_string()),
            ))
            .copied()
            .unwrap_or(0)
    }

    /// Table-level bypass marker: partitions cannot be derived for the rows
    /// (e.g. raw bulk payloads), so the whole table loses the resident fast
    /// path. Sticky until the table's hot store is invalidated.
    pub fn note_hot_unfed_table(&self, db: &str, table: &str, rows: u64) {
        if rows == 0 {
            return;
        }
        let mut unfed = self.hot_unfed_rows.lock().unwrap();
        *unfed
            .entry((db.to_string(), table.to_string(), HotUnfedScope::Table))
            .or_insert(0) += rows;
    }

    /// True when a resident-partition scan may answer from the hot store
    /// alone: neither the table-level sentinel nor the partition carries
    /// unmirrored rows.
    pub fn hot_partition_mirrored(&self, db: &str, table: &str, partition: &str) -> bool {
        let unfed = self.hot_unfed_rows.lock().unwrap();
        if unfed
            .get(&(db.to_string(), table.to_string(), HotUnfedScope::Table))
            .copied()
            .unwrap_or(0)
            > 0
        {
            return false;
        }
        unfed
            .get(&(
                db.to_string(),
                table.to_string(),
                HotUnfedScope::Partition(partition.to_string()),
            ))
            .copied()
            .unwrap_or(0)
            == 0
    }

    /// True when no write of the table has ever bypassed the hot-store
    /// mirror, so the hot-store watermark shortcut over live memtables is
    /// exact (every live row is also a hot row above the watermark).
    pub fn hot_table_fully_mirrored(&self, db: &str, table: &str) -> bool {
        let unfed = self.hot_unfed_rows.lock().unwrap();
        !unfed
            .keys()
            .any(|(k_db, k_table, _)| k_db == db && k_table == table)
    }

    /// Retract the table's mirror coverage after a hot-store prefix
    /// reclamation: rows below the new front are gone from the store, so no
    /// partition's residency is provable anymore. Raised as the sticky
    /// table-level marker — the same encoding a bulk bypass uses — so both
    /// claim paths (`hot_partition_mirrored`, `hot_table_fully_mirrored`)
    /// stand down until the store is invalidated and rebuilt. (The previous
    /// encoding tried to flip accounted partition counters from 0 to 1, but
    /// counters only ever hold values >= 1, so the flip never fired and the
    /// retraction was a no-op.)
    pub fn retract_hot_mirror_coverage(&self, db: &str, table: &str) {
        let mut unfed = self.hot_unfed_rows.lock().unwrap();
        *unfed
            .entry((db.to_string(), table.to_string(), HotUnfedScope::Table))
            .or_insert(0) += 1;
    }

    pub fn clear_hot_unfed(&self, db: &str, table: &str) {
        let mut unfed = self.hot_unfed_rows.lock().unwrap();
        unfed.retain(|(k_db, k_table, _), _| k_db != db || k_table != table);
    }

    pub fn restore_committed_tail(
        &self,
        id: Uuid,
        db: &str,
        table: &str,
        partition_key: &str,
        batch: RecordBatch,
    ) -> Arc<MemTable> {
        let mut memtables = self.memtables.write().unwrap();
        if let Some(existing) = memtables.iter().find(|memtable| memtable.id() == id) {
            return Arc::clone(existing);
        }
        let memtable = Arc::new(MemTable::recovered(
            id,
            db.to_string(),
            table.to_string(),
            partition_key.to_string(),
            batch,
        ));
        memtables.push(Arc::clone(&memtable));
        memtable
    }

    /// Register a recovered tail without decoding it: the memtable starts
    /// spilled and materializes from `tail_path` on first access.
    #[allow(clippy::too_many_arguments)]
    pub fn restore_spilled_tail(
        &self,
        id: Uuid,
        db: &str,
        table: &str,
        partition_key: &str,
        schema: Schema,
        rows: u64,
        tail_path: std::path::PathBuf,
    ) -> Arc<MemTable> {
        let mut memtables = self.memtables.write().unwrap();
        if let Some(existing) = memtables.iter().find(|memtable| memtable.id() == id) {
            if existing.state() != MemTableState::Pending {
                // A tail append for a memtable the standby retired earlier
                // must make it readable again, not stay filtered out of
                // get_by_table as Flushed forever.
                existing.reset_replicated_tail(tail_path, rows);
            }
            return Arc::clone(existing);
        }
        let memtable = Arc::new(MemTable::spilled(
            id,
            db.to_string(),
            table.to_string(),
            partition_key.to_string(),
            schema,
            rows,
            tail_path,
        ));
        memtables.push(Arc::clone(&memtable));
        memtable
    }

    /// Pending, committed, resident memtables old enough to spill. The caller
    /// still verifies the durable tail row count before spilling each one.
    pub fn spill_candidates(&self, min_age_secs: u64) -> Vec<Arc<MemTable>> {
        let memtables = self.memtables.read().unwrap();
        memtables
            .iter()
            .filter(|mt| {
                mt.state() == MemTableState::Pending
                    && !mt.is_transactional()
                    && mt.visibility() == TxnVisibility::Committed
                    && !mt.is_spilled()
                    && mt.row_count() > 0
                    && mt.age_secs() >= min_age_secs
            })
            .cloned()
            .collect()
    }

    pub fn get_or_create(
        &self,
        db: &str,
        table: &str,
        partition_key: &str,
        schema: &Schema,
    ) -> Arc<MemTable> {
        self.get_or_create_with_txn(db, table, partition_key, schema, 0)
    }

    pub fn get_or_create_with_txn(
        &self,
        db: &str,
        table: &str,
        partition_key: &str,
        schema: &Schema,
        txn_id: u64,
    ) -> Arc<MemTable> {
        // A width-changing DDL publishes the authoritative layout for new
        // memtables; an in-flight statement that planned against the
        // pre-ALTER schema must not create a stale-width memtable with it
        // (its batch is aligned to this schema by the append site).
        // Borrowed, not cloned: the deep copy happens only if a memtable is
        // actually created below — the common existing-memtable path pays an
        // Arc bump instead of a full schema clone per statement.
        let authoritative = self.table_schema(db, table);
        let schema: &Schema = authoritative.as_deref().unwrap_or(schema);
        let key = (
            db.to_string(),
            table.to_string(),
            partition_key.to_string(),
            txn_id,
        );
        if let Some(memtable) = self
            .writable
            .read()
            .unwrap()
            .get(&key)
            .and_then(Weak::upgrade)
        {
            if memtable.state() == MemTableState::Pending
                && memtable.txn_id() == txn_id
                && memtable.row_count() < self.max_rows_per_memtable
            {
                return memtable;
            }
        }

        let mut writable = self.writable.write().unwrap();
        // Dead entries for this key cannot linger: every retirement point
        // (`remove_flushed`, `clear_table`, `clear_partition`,
        // `rename_table`, `rollback_txn`) removes the writable entries of
        // the memtables it retires, and a retired key's entry is only ever
        // re-created by the insert below.
        if let Some(memtable) = writable.get(&key).and_then(Weak::upgrade) {
            if memtable.state() == MemTableState::Pending
                && memtable.txn_id() == txn_id
                && memtable.row_count() < self.max_rows_per_memtable
            {
                return memtable;
            }
        }
        let memtable = if txn_id > 0 {
            Arc::new(MemTable::with_txn(
                db.to_string(),
                table.to_string(),
                partition_key.to_string(),
                schema.clone(),
                txn_id,
            ))
        } else {
            Arc::new(MemTable::new(
                db.to_string(),
                table.to_string(),
                partition_key.to_string(),
                schema.clone(),
            ))
        };
        self.memtables.write().unwrap().push(Arc::clone(&memtable));
        writable.insert(key, Arc::downgrade(&memtable));
        memtable
    }

    pub fn get_by_table(&self, db: &str, table: &str) -> Vec<Arc<MemTable>> {
        let memtables = self.memtables.read().unwrap();
        memtables
            .iter()
            .filter(|mt| {
                mt.db() == db && mt.table() == table && mt.state() == MemTableState::Pending
            })
            .cloned()
            .collect()
    }

    /// Refresh the per-memtable REPLACE key index against `batch` and return
    /// the ascending positions of rows conflicting with any key set. Combined
    /// under one lock so a probe can never observe a partially refreshed
    /// index. The caller holds the table mutation lock and the batch read
    /// lock, so appends cannot interleave.
    pub fn replace_key_conflicts(
        &self,
        memtable: &MemTable,
        key_sets: &[(
            Vec<usize>,
            std::collections::HashSet<Vec<crate::types::scalar::ScalarValue>>,
        )],
        batch: &RecordBatch,
    ) -> Vec<u32> {
        let signature: Vec<Vec<usize>> = key_sets
            .iter()
            .map(|(indices, _)| indices.clone())
            .collect();
        let version = memtable.content_version();
        let rows = batch.num_rows() as u64;
        let mut indexes = self.replace_key_indexes.write().unwrap();
        let entry = indexes
            .entry(memtable.id())
            .or_insert_with(|| ReplaceKeyIndex {
                signature: signature.clone(),
                content_version: version,
                rows_indexed: 0,
                per_constraint: signature.iter().map(|_| HashMap::new()).collect(),
            });
        if entry.signature != signature
            || entry.content_version != version
            || entry.rows_indexed > rows
        {
            entry.signature = signature.clone();
            entry.content_version = version;
            entry.per_constraint = signature.iter().map(|_| HashMap::new()).collect();
            entry.rows_indexed = 0;
        }
        if entry.rows_indexed < rows {
            replace_key_positions_for_rows(
                batch,
                &signature,
                entry.rows_indexed as usize,
                &mut entry.per_constraint,
            );
            entry.rows_indexed = rows;
        }
        let mut matched: Vec<u32> = Vec::new();
        for (indices, keys) in key_sets {
            let Some(constraint_idx) = entry.signature.iter().position(|sig| sig == indices) else {
                continue;
            };
            let Some(map) = entry.per_constraint.get(constraint_idx) else {
                continue;
            };
            for key in keys {
                if let Some(positions) = map.get(key) {
                    matched.extend_from_slice(positions);
                }
            }
        }
        matched.sort_unstable();
        matched.dedup();
        // Rows already logically deleted are not live conflicts; the callers
        // plan physical removal from the returned positions.
        if memtable.has_deleted_rows() {
            let deleted = memtable.deleted_rows_snapshot();
            matched.retain(|position| !deleted.is_deleted(*position));
        }
        matched
    }


    /// Drop REPLACE key indexes whose memtables are no longer registered.
    fn prune_replace_key_indexes(&self) {
        let memtables = self.memtables.read().unwrap();
        let live_ids: std::collections::HashSet<Uuid> =
            memtables.iter().map(|mt| mt.id()).collect();
        let mut indexes = self.replace_key_indexes.write().unwrap();
        indexes.retain(|id, _| live_ids.contains(id));
    }

    pub fn get_readable_by_table(&self, db: &str, table: &str) -> Vec<Arc<MemTable>> {
        let memtables = self.memtables.read().unwrap();
        memtables
            .iter()
            .filter(|mt| {
                mt.db() == db
                    && mt.table() == table
                    && matches!(mt.state(), MemTableState::Pending | MemTableState::Flushing)
            })
            .cloned()
            .collect()
    }

    pub fn partition_keys(&self, db: &str, table: &str) -> Vec<String> {
        let memtables = self.memtables.read().unwrap();
        memtables
            .iter()
            .filter(|mt| mt.db() == db && mt.table() == table)
            .map(|mt| mt.partition_key().to_string())
            .collect()
    }

    /// Per-partition row counts pending in this table's flushable memtables,
    /// for SHOW PARTITIONS. Mirrors `get_flushable_by_table`'s exclusions so
    /// another session's uncommitted transactional rows are never listed.
    pub fn flushable_partition_rows(&self, db: &str, table: &str) -> Vec<(String, u64)> {
        let memtables = self.memtables.read().unwrap();
        let pinned = self.txn_mutations.read().unwrap();
        let mut rows_by_key: std::collections::BTreeMap<String, u64> = Default::default();
        for mt in memtables.iter() {
            if mt.db() != db
                || mt.table() != table
                || mt.state() != MemTableState::Pending
                || mt.is_transactional()
                || pinned
                    .as_ref()
                    .is_some_and(|registry| registry.is_memtable_pinned(mt.id()))
            {
                continue;
            }
            *rows_by_key
                .entry(mt.partition_key().to_string())
                .or_insert(0) += mt.live_row_count();
        }
        rows_by_key.into_iter().collect()
    }

    /// Drop memtables that have reached the `Archived` state for a table. Called
    /// at close-of-day after the data is safely archived to history segments.
    pub fn remove_archived(&self, db: &str, table: &str) {
        let mut memtables = self.memtables.write().unwrap();
        memtables.retain(|mt| {
            !(mt.db() == db && mt.table() == table && mt.state() == MemTableState::Archived)
        });
        drop(memtables);
        self.prune_replace_key_indexes();
    }

    pub fn get_visible_to(&self, db: &str, table: &str, reader_txn_id: u64) -> Vec<Arc<MemTable>> {
        let memtables = self.memtables.read().unwrap();
        memtables
            .iter()
            .filter(|mt| {
                mt.db() == db
                    && mt.table() == table
                    && mt.state() == MemTableState::Pending
                    && mt.is_visible_to(reader_txn_id)
            })
            .cloned()
            .collect()
    }

    pub fn get_flushable(&self) -> Vec<Arc<MemTable>> {
        let memtables = self.memtables.read().unwrap();
        memtables
            .iter()
            .filter(|mt| {
                if mt.state() != MemTableState::Pending || mt.is_transactional() {
                    return false;
                }
                // A transaction with deferred DELETE/UPDATE plans still needs
                // this memtable's batch positions stable until COMMIT.
                if self
                    .txn_mutations
                    .read()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|registry| registry.is_memtable_pinned(mt.id()))
                {
                    return false;
                }
                let rows = mt.row_count();
                // A spilled memtable holds no resident rows, so the extended
                // low-rate age brings no memory benefit — it only keeps tail
                // files on disk. Convert spilled memtables at the regular age.
                let age_limit = if !mt.is_spilled() && rows <= self.low_rate_max_rows {
                    self.low_rate_max_age_secs
                } else {
                    self.max_age_secs
                };
                rows >= self.max_rows_per_memtable || mt.age_secs() >= age_limit
            })
            .cloned()
            .collect()
    }

    pub fn get_all_pending(&self) -> Vec<Arc<MemTable>> {
        let memtables = self.memtables.read().unwrap();
        let pinned = self.txn_mutations.read().unwrap();
        memtables
            .iter()
            .filter(|mt| {
                // FLUSH ALL (and shutdown) must never materialize another
                // session's uncommitted rows into segments, nor flush a
                // memtable a live deferred-DML transaction still pins:
                // transactional memtables only reach segments through COMMIT,
                // and pinned ones must keep their batch positions stable.
                mt.state() == MemTableState::Pending
                    && !mt.is_transactional()
                    && !pinned
                        .as_ref()
                        .is_some_and(|registry| registry.is_memtable_pinned(mt.id()))
            })
            .cloned()
            .collect()
    }

    /// The single choke point every flush entry point (background flusher,
    /// FLUSH TABLE, pressure passes, full-memtable checkpoints, DDL
    /// convergence) must collect through. Centralizes the two exclusions
    /// that keep flushes from breaking other sessions:
    ///
    /// * transactional memtables reach segments only at COMMIT — flushing
    ///   one publishes another session's uncommitted rows as plain segment
    ///   rows that a later ROLLBACK cannot retract;
    /// * a deferred-DML pin means a live transaction still needs this
    ///   memtable's batch positions stable until COMMIT — flushing it makes
    ///   that transaction's COMMIT unrecoverably fail.
    ///
    /// Callers that need further narrowing (partition key, row-count
    /// thresholds) filter on top of this snapshot; they must not widen it.
    pub fn get_flushable_by_table(&self, db: &str, table: &str) -> Vec<Arc<MemTable>> {
        let memtables = self.memtables.read().unwrap();
        let pinned = self.txn_mutations.read().unwrap();
        memtables
            .iter()
            .filter(|mt| {
                mt.db() == db
                    && mt.table() == table
                    && mt.state() == MemTableState::Pending
                    && !mt.is_transactional()
                    && !pinned
                        .as_ref()
                        .is_some_and(|registry| registry.is_memtable_pinned(mt.id()))
            })
            .cloned()
            .collect()
    }

    /// Drop the writable entries of retired memtables. Retirement points
    /// call this with the keys of the memtables they removed, so the map
    /// never accumulates dead entries and the insertion path never needs a
    /// full-map sweep.
    fn remove_writable_keys(&self, keys: &[WritableTableKey]) {
        if keys.is_empty() {
            return;
        }
        let mut writable = self.writable.write().unwrap();
        for key in keys {
            // Only drop the entry if it still points at a dead memtable: a
            // live replacement for the same key (re-created after retirement)
            // must survive.
            if writable.get(key).and_then(Weak::upgrade).is_none() {
                writable.remove(key);
            }
        }
    }

    pub fn remove_flushed(&self) {
        let mut memtables = self.memtables.write().unwrap();
        let mut retired_keys: Vec<WritableTableKey> = Vec::new();
        memtables.retain(|mt| {
            if mt.state() != MemTableState::Flushed {
                return true;
            }
            retired_keys.push((
                mt.db().to_string(),
                mt.table().to_string(),
                mt.partition_key().to_string(),
                mt.txn_id(),
            ));
            false
        });
        drop(memtables);
        self.remove_writable_keys(&retired_keys);
        self.prune_replace_key_indexes();
    }

    pub fn clear_table(&self, db: &str, table: &str) -> u64 {
        let mut memtables = self.memtables.write().unwrap();
        let mut cleared = 0u64;
        let mut retired_keys: Vec<WritableTableKey> = Vec::new();
        memtables.retain(|mt| {
            if mt.db() == db && mt.table() == table {
                cleared += mt.live_row_count();
                retired_keys.push((
                    mt.db().to_string(),
                    mt.table().to_string(),
                    mt.partition_key().to_string(),
                    mt.txn_id(),
                ));
                mt.set_state(MemTableState::Flushed);
                mt.clear_batch();
                false
            } else {
                true
            }
        });
        drop(memtables);
        self.remove_writable_keys(&retired_keys);
        self.prune_replace_key_indexes();
        self.table_schemas
            .lock()
            .unwrap()
            .remove(&(db.to_string(), table.to_string()));
        cleared
    }

    pub fn clear_partition(&self, db: &str, table: &str, partition_key: &str) -> u64 {
        let mut memtables = self.memtables.write().unwrap();
        let mut cleared = 0u64;
        let mut retired_keys: Vec<WritableTableKey> = Vec::new();
        memtables.retain(|mt| {
            if mt.db() == db && mt.table() == table && mt.partition_key() == partition_key {
                cleared += mt.live_row_count();
                retired_keys.push((
                    mt.db().to_string(),
                    mt.table().to_string(),
                    mt.partition_key().to_string(),
                    mt.txn_id(),
                ));
                mt.set_state(MemTableState::Flushed);
                mt.clear_batch();
                false
            } else {
                true
            }
        });
        drop(memtables);
        self.remove_writable_keys(&retired_keys);
        self.prune_replace_key_indexes();
        cleared
    }

    pub fn rename_table(&self, db: &str, old_table: &str, new_table: &str) -> u64 {
        let mut memtables = self.memtables.write().unwrap();
        let mut retired_keys: Vec<WritableTableKey> = Vec::new();
        let mut replacements = Vec::new();
        let mut renamed_rows = 0u64;
        memtables.retain(|mt| {
            if mt.db() != db || mt.table() != old_table {
                return true;
            }

            retired_keys.push((
                mt.db().to_string(),
                mt.table().to_string(),
                mt.partition_key().to_string(),
                mt.txn_id(),
            ));
            let old_state = mt.state();
            mt.set_state(MemTableState::Flushed);
            let Some(batch) = mt.take_batch() else {
                return false;
            };
            if batch.num_rows() == 0 || mt.visibility() == TxnVisibility::Aborted {
                return false;
            }

            let replacement = match mt.visibility() {
                TxnVisibility::Uncommitted(txn_id) => Arc::new(MemTable::with_txn(
                    db.to_string(),
                    new_table.to_string(),
                    mt.partition_key().to_string(),
                    batch.schema.clone(),
                    txn_id,
                )),
                TxnVisibility::Committed => Arc::new(MemTable::new(
                    db.to_string(),
                    new_table.to_string(),
                    mt.partition_key().to_string(),
                    batch.schema.clone(),
                )),
                TxnVisibility::Aborted => unreachable!("aborted memtable handled above"),
            };
            renamed_rows += batch.num_rows() as u64;
            replacement.restore_batch(batch);
            replacement.set_state(if old_state == MemTableState::Archived {
                MemTableState::Archived
            } else {
                MemTableState::Pending
            });
            replacements.push(replacement);
            false
        });
        memtables.extend(replacements);
        drop(memtables);
        self.remove_writable_keys(&retired_keys);
        self.prune_replace_key_indexes();
        renamed_rows
    }

    pub fn rollback_txn(&self, txn_id: u64) -> u64 {
        let mut memtables = self.memtables.write().unwrap();
        let mut rolled_back = 0u64;
        let mut removed_any = false;
        let mut retired_keys: Vec<WritableTableKey> = Vec::new();
        memtables.retain(|mt| {
            if mt.txn_id() == txn_id {
                retired_keys.push((
                    mt.db().to_string(),
                    mt.table().to_string(),
                    mt.partition_key().to_string(),
                    mt.txn_id(),
                ));
                mt.mark_aborted();
                rolled_back += mt.live_row_count();
                removed_any = true;
                false
            } else {
                true
            }
        });
        drop(memtables);
        if removed_any {
            self.remove_writable_keys(&retired_keys);
            self.prune_replace_key_indexes();
        }
        rolled_back
    }

    /// Publish privately staged statement images into an open transaction.
    /// Caller holds the table mutation locks; no durable visibility changes.
    pub(crate) fn adopt_staged_transaction(&self, staged: u64, owner: u64) {
        let mut writable = self.writable.write().unwrap();
        let memtables = self.memtables.read().unwrap();
        for mt in memtables.iter().filter(|mt| mt.txn_id() == staged) {
            let old = (
                mt.db().to_string(),
                mt.table().to_string(),
                mt.partition_key().to_string(),
                staged,
            );
            writable.remove(&old);
            mt.txn_id.store(owner, Ordering::Release);
            *mt.visibility.write().unwrap() = TxnVisibility::Uncommitted(owner);
            writable.insert((old.0, old.1, old.2, owner), Arc::downgrade(mt));
        }
    }

    /// Collect private targets without changing visibility or hot-store accounting.
    /// The caller must freeze participating tables before preparing durable frames.
    pub(crate) fn transaction_targets(&self, txn_id: u64) -> Vec<Arc<MemTable>> {
        if txn_id == 0 {
            return Vec::new();
        }
        let memtables = self.memtables.read().unwrap();
        memtables
            .iter()
            .filter(|mt| {
                mt.txn_id() == txn_id
                    && mt.state() == MemTableState::Pending
                    && mt.visibility() == TxnVisibility::Uncommitted(txn_id)
            })
            .cloned()
            .collect()
    }

    /// Publish exactly the frozen targets, never a fresh scan after durability.
    /// Caller owns all participating mutation locks and the transaction lease.
    pub(crate) fn publish_transaction_targets(&self, targets: &[Arc<MemTable>]) {
        if targets.is_empty() {
            return;
        }
        // Invalidate hot-store claims before exposing previously private rows.
        for mt in targets {
            self.note_hot_unfed_rows(mt.db(), mt.table(), mt.partition_key(), mt.live_row_count());
        }
        // Exclude registry readers while changing the entire target set.
        let _registry = self.memtables.write().unwrap();
        let mut visibility: Vec<_> = targets.iter()
            .map(|mt| mt.visibility.write().unwrap())
            .collect();
        for (mt, state) in targets.iter().zip(visibility.iter_mut()) {
            **state = TxnVisibility::Committed;
            mt.txn_id.store(0, Ordering::Release);
        }
    }

    pub fn commit_txn(&self, txn_id: u64) -> Vec<Arc<MemTable>> {
        let targets = self.transaction_targets(txn_id);
        self.publish_transaction_targets(&targets);
        targets
    }

    /// Maintenance only: this global scan cannot establish the outcome
    /// of a particular transaction or authorize a COMMIT retry.
    pub fn committed_pending_memtables(&self) -> Vec<Arc<MemTable>> {
        let memtables = self.memtables.read().unwrap();
        memtables
            .iter()
            .filter(|mt| {
                mt.txn_id() == 0
                    && mt.state() == MemTableState::Pending
                    && mt.visibility() == TxnVisibility::Committed
            })
            .cloned()
            .collect()
    }

    /// Approximate resident bytes owned by pending memtables. Spilled
    /// memtables contribute only metadata (counted as zero), since their rows
    /// live in the durable tail.
    pub fn total_estimated_memory_bytes(&self) -> u64 {
        let memtables = self.memtables.read().unwrap();
        memtables
            .iter()
            .filter(|mt| mt.state() == MemTableState::Pending)
            .map(|mt| mt.estimated_memory_bytes())
            .sum()
    }
}

#[cfg(test)]
#[path = "memtable_test.rs"]
mod tests;
