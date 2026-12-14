use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;

use crossbeam_channel::Receiver;
use rayon::prelude::*;

use crate::common::error::{Result, TaibaiError};
use crate::storage::catalog::schema::TableMeta;
use crate::storage::segment::SegmentReader;
use crate::types::batch::{RecordBatch, Schema};

use super::memtable;
use super::partition;
use super::runtime::ScanRuntime;

/// Dedicated pool for the background decoder: its multi-millisecond chunk
/// tasks must not queue the query thread's per-batch lane work (aggregate
/// lanes, parallel scans) behind them on the global pool. Half the global
/// threads, clamped so tiny deployments still get overlap.
fn background_decode_pool() -> &'static rayon::ThreadPool {
    static POOL: std::sync::OnceLock<rayon::ThreadPool> = std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        let threads = (rayon::current_num_threads() / 2).clamp(2, 8);
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .thread_name(|idx| format!("taibai-bg-decode-{idx}"))
            .build()
            .expect("background decode thread pool")
    })
}
use super::spec::{InPredicate, ScanSpec};
use super::strategy::{self, ScanPlan};

pub struct ScanCursor {
    spec: ScanSpec,
    runtime: ScanRuntime,
    table_schema: Schema,
    table_meta: TableMeta,
    db: String,
    plan: ScanPlan,
    segments: Vec<PathBuf>,
    segment_snapshot: Option<Arc<crate::storage::segment::snapshot::SegmentSnapshot>>,
    /// Row-group ceiling per segment, pinned under the same flush read lock
    /// that produced the snapshot. Active segments republish their footer on
    /// every append, so the set read when the segment is actually opened can
    /// include row groups whose memtable rows are already in this snapshot.
    segment_row_group_bounds: std::collections::HashMap<PathBuf, usize>,
    initialized: bool,
    segment_pos: usize,
    current_reader: Option<Arc<SegmentReader>>,
    current_candidates: Vec<usize>,
    candidate_pos: usize,
    remaining_limit: Option<usize>,
    memtable_batches: std::collections::VecDeque<RecordBatch>,
    memtable_pos: usize,
    /// Decoded row groups awaiting emission, in candidate order. Filled a
    /// window at a time by a parallel decode fan-out so cursor-served scans
    /// (streaming reads, aggregates feeding HashAggregateExec) are not bound
    /// to one serial fetch/decode lane.
    prefetch: VecDeque<RecordBatch>,
    /// Background decoder: streams the segment work list through a bounded
    /// channel so row-group decode overlaps with downstream consumption
    /// (aggregate/limit/encode) instead of alternating in window barriers.
    decode_rx: Option<Receiver<Result<RecordBatch>>>,
    /// Decoded bytes sent through `decode_rx` but not yet received by the
    /// consumer, shared with the decoder thread. The producer refuses to
    /// decode another chunk while this exceeds the byte cap — see
    /// [`DECODE_CHANNEL_CAPACITY`] for why the batch count alone is not
    /// enough.
    decode_inflight: Option<std::sync::Arc<std::sync::atomic::AtomicUsize>>,
    /// Flipped by this cursor's Drop so a parked decode producer stops
    /// instead of spinning forever when the consumer leaves without a
    /// cancellation (LIMIT early exit, query error, drop).
    decode_consumer_done: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
}

/// Minimum decoded row groups before the background decoder is worth a
/// thread; smaller scans decode inline.
const BACKGROUND_DECODE_MIN_GROUPS: usize = 4;
/// Bounded channel capacity: caps decoded-batch memory held ahead of the
/// consumer (batches are ~10^4 rows, so 64 is a few hundred MB worst case
/// for wide projections and far less for typical scans).
const DECODE_CHANNEL_CAPACITY: usize = 64;

/// Byte-dimension cap on the same channel: half the configured query memory
/// limit (0 = unlimited). The batch-count cap above only bounds the number
/// of batches, so a wide projection could still buffer hundreds of MB ahead
/// of a slow consumer; this keeps the decoder's buffered footprint
/// proportional to the memory budget instead.
fn decode_channel_byte_cap() -> usize {
    let limit_mb = crate::common::config::query_limits().query_memory_limit_mb;
    if limit_mb == 0 {
        usize::MAX
    } else {
        usize::try_from(limit_mb.saturating_mul(1024 * 1024) / 2).unwrap_or(usize::MAX)
    }
}

/// Producer-side wait while the in-flight decoded bytes are over the cap.
/// Deliberately a tiny sleep-poll instead of a condvar: the accounting only
/// moves on consumer `recv`s, and an empty channel always means zero
/// in-flight bytes, so the wait cannot deadlock — the consumer either keeps
/// receiving (bytes drop, wait ends) or goes away entirely (the next send
/// errors out and the thread exits). Cancellation must not be lost while
/// parked here, so the captured query-cancel flag is checked each round (a
/// spawned thread has no ambient cancel context).
fn wait_for_byte_budget(
    inflight: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
    byte_cap: usize,
    cancel_flag: &Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    consumer_done: &Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
) -> bool {
    use std::sync::atomic::Ordering;
    while inflight.load(Ordering::Acquire) > byte_cap {
        // A consumer that finishes early (LIMIT) or drops the cursor does
        // NOT set the cancel flag — without this probe the producer would
        // park here forever holding the channel's buffered batches. The
        // cursor's Drop flips the shared flag (crossbeam senders expose no
        // disconnected probe).
        if consumer_done
            .as_ref()
            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
        {
            return false;
        }
        if cancel_flag
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    true
}

impl ScanCursor {
    pub fn try_new(
        spec: ScanSpec,
        runtime: ScanRuntime,
        table_schema: Schema,
        table_meta: TableMeta,
        db: String,
    ) -> Result<Option<Self>> {
        if !is_streamable(&spec) {
            return Ok(None);
        }

        let plan = strategy::ScanPlanner::new(&spec, &table_schema, &table_meta).build();
        let remaining_limit = plan.scan_limit;

        Ok(Some(Self {
            spec,
            runtime,
            table_schema,
            table_meta,
            db,
            plan,
            segments: Vec::new(),
            segment_snapshot: None,
            segment_row_group_bounds: std::collections::HashMap::new(),
            initialized: false,
            segment_pos: 0,
            current_reader: None,
            current_candidates: Vec::new(),
            candidate_pos: 0,
            remaining_limit,
            memtable_batches: std::collections::VecDeque::new(),
            memtable_pos: 0,
            prefetch: VecDeque::new(),
            decode_rx: None,
            decode_inflight: None,
            decode_consumer_done: None,
        }))
    }

    pub fn add_in_filter(
        &mut self,
        column_index: usize,
        values: Vec<crate::types::scalar::ScalarValue>,
    ) -> bool {
        if self.initialized || values.is_empty() {
            return false;
        }
        self.spec.in_predicates.push(InPredicate {
            column_index,
            values,
        });
        self.plan =
            strategy::ScanPlanner::new(&self.spec, &self.table_schema, &self.table_meta).build();
        self.remaining_limit = self.plan.scan_limit;
        true
    }

    pub fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if !self.initialized {
            self.initialize()?;
        }

        if matches!(self.remaining_limit, Some(0)) {
            return Ok(None);
        }

        // Background decoder mode: batches arrive through the bounded
        // channel in work-list order; when the channel closes the memtable
        // leg follows.
        if self.decode_rx.is_some() {
            loop {
                if let Some(batch) = self.prefetch.pop_front() {
                    if let Some(batch) = self.limit_batch(batch) {
                        return Ok(Some(batch));
                    }
                    continue;
                }
                let received = match self.decode_rx.as_ref().and_then(|rx| rx.recv().ok()) {
                    Some(batch) => batch,
                    None => {
                        self.decode_rx = None;
                        self.decode_inflight = None;
                        if self.prefetch.is_empty() {
                            break;
                        }
                        continue;
                    }
                };
                // The batch left the channel: release its bytes from the
                // decoder's in-flight budget so a parked producer resumes.
                // The same pre-projection estimate the producer added is
                // subtracted, so the counter can never drift.
                if let Ok(released) = &received {
                    if let Some(inflight) = self.decode_inflight.as_ref() {
                        inflight.fetch_sub(
                            released.estimated_size_bytes(),
                            std::sync::atomic::Ordering::AcqRel,
                        );
                    }
                }
                let batch = strategy::apply_ttl_filter_and_projection(
                    received?,
                    &self.table_meta,
                    &self.plan.projection_cols,
                    self.plan.strip_ttl_column,
                )?;
                if batch.num_rows() == 0 {
                    continue;
                }
                self.prefetch.push_back(batch);
            }
            return self.drain_memtable_leg();
        }

        while self.segment_pos < self.segments.len() {
            crate::common::query_cancel::check()?;
            if self.current_reader.is_none() {
                self.open_current_segment()?;
                if self.current_reader.is_none() {
                    self.segment_pos += 1;
                    continue;
                }
            }

            let reader = self.current_reader.as_ref().unwrap().clone();
            while self.candidate_pos < self.current_candidates.len() || !self.prefetch.is_empty() {
                crate::common::query_cancel::check()?;
                if self.prefetch.is_empty() {
                    self.fill_prefetch(&reader)?;
                }
                let Some(batch) = self.prefetch.pop_front() else {
                    continue;
                };
                if let Some(batch) = self.limit_batch(batch) {
                    return Ok(Some(batch));
                }
            }

            self.current_reader = None;
            self.current_candidates.clear();
            self.candidate_pos = 0;
            self.segment_pos += 1;
        }

        // Consume the memtable leg by value: the old index+clone walk
        // deep-copied every already-materialized batch a second time.
        while let Some(batch) = self.memtable_batches.pop_front() {
            self.memtable_pos += 1;
            crate::common::query_cancel::check()?;
            let batch = strategy::apply_ttl_filter_and_projection(
                batch,
                &self.table_meta,
                &self.plan.projection_cols,
                self.plan.strip_ttl_column,
            )?;
            if let Some(batch) = self.limit_batch(batch) {
                return Ok(Some(batch));
            }
        }

        Ok(None)
    }

    /// Decode the next `window` candidate row groups of the current segment
    /// in parallel. `rayon` collect keeps candidate order, so ordered scans
    /// and LIMIT trimming behave exactly like the serial walk. Decode
    /// concurrency is bounded by the global cpu/io work permits.
    fn fill_prefetch(&mut self, reader: &Arc<SegmentReader>) -> crate::common::error::Result<()> {
        use rayon::prelude::*;
        let start = self.candidate_pos;
        let window = self.prefetch_window();
        let end = (start + window).min(self.current_candidates.len());
        self.candidate_pos = end;
        let rgs = self.current_candidates[start..end].to_vec();
        let spec = self.spec.clone();
        let plan = self.plan.clone();
        let table_schema = self.table_schema.clone();
        let reader = Arc::clone(reader);
        // Rayon lanes do not inherit the ambient cancellation context, so
        // capture the flag and stop starting new decodes once it is set.
        let cancel_flag = crate::common::query_cancel::current_flag();
        // Collect Results: a decode failure must fail the query instead of
        // silently shortening the stream.
        let batches: Vec<crate::common::error::Result<RecordBatch>> = rgs
            .into_par_iter()
            .filter_map(|rg_idx| {
                if cancel_flag
                    .as_ref()
                    .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
                {
                    return None;
                }
                // No admission waits inside rayon lanes: concurrency is
                // bounded by pool size (see
                // docs/design/resource-admission-and-backpressure.md).
                Some(strategy::read_row_group_with_strategy(
                    &spec,
                    &plan,
                    &table_schema,
                    &reader,
                    rg_idx,
                ))
            })
            .collect();
        for batch in batches {
            let filtered = strategy::apply_ttl_filter_and_projection(
                batch?,
                &self.table_meta,
                &self.plan.projection_cols,
                self.plan.strip_ttl_column,
            )?;
            if filtered.num_rows() > 0 {
                self.prefetch.push_back(filtered);
            }
        }
        Ok(())
    }

    fn prefetch_window(&self) -> usize {
        let base = crate::common::config::query_limits()
            .max_parallel_row_groups
            .clamp(4, 16);
        // Bounded overshoot for LIMIT queries: decoding a small window keeps
        // early termination cheap.
        if self.remaining_limit.is_some() {
            base.min(4)
        } else {
            base
        }
    }

    /// Build the segment work list; when it is large enough, hand it to a
    /// background decode thread fed through a bounded channel and report
    /// that the channel serves the scan. Returns false when the scan should
    /// stay on the inline sequential walk.
    fn try_spawn_background_decoder(&mut self) -> Result<bool> {
        // Operational escape hatch: force inline decoding to isolate
        // background-decode contention from consumer-side costs.
        if std::env::var("TAIBAI_INLINE_DECODE").as_deref() == Ok("1") {
            return Ok(false);
        }
        // Prune once here and hand the candidate lists to the decode thread,
        // which would otherwise repeat the same metadata pruning per segment.
        // `None` entries (metadata unavailable — or unalignable — at spawn
        // time) fall back to reader-based pruning inside the thread. The
        // gateway aligns the catalog-space spec onto each footer's own
        // column order before consulting its metadata.
        let per_segment_candidates: Vec<Option<Vec<usize>>> = self
            .segments
            .iter()
            .map(|segment| {
                let meta = self
                    .runtime
                    .segment_mgr()
                    .segment_meta(segment)
                    .ok()
                    .flatten()?;
                match super::row_filter::meta_prune_row_groups(&meta, &self.spec) {
                    Ok(super::row_filter::MetaPrune::Candidates(indices)) => Some(indices),
                    Ok(super::row_filter::MetaPrune::Unaligned) | Err(_) => None,
                }
            })
            .collect();
        let total_candidates: usize = per_segment_candidates
            .iter()
            .flatten()
            .map(|candidates| candidates.len())
            .sum();
        if total_candidates < BACKGROUND_DECODE_MIN_GROUPS {
            return Ok(false);
        }

        let (tx, rx) = crossbeam_channel::bounded(DECODE_CHANNEL_CAPACITY);
        let spec = self.spec.clone();
        // Byte-dimension backpressure state, shared with the consumer: the
        // producer adds each sent batch's estimated bytes and refuses to
        // decode another chunk while the total exceeds the cap; the consumer
        // subtracts on recv. Captured before the spawn below because a fresh
        // thread has no ambient cancellation context (same contract as
        // fill_prefetch's rayon lanes).
        let inflight = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0usize));
        let producer_inflight = std::sync::Arc::clone(&inflight);
        let byte_cap = decode_channel_byte_cap();
        let cancel_flag = crate::common::query_cancel::current_flag();
        // Shared with the producer thread; flipped by this cursor's Drop so
        // a parked producer stops instead of spinning forever when the
        // consumer leaves without a cancellation (LIMIT early exit, error).
        let consumer_done = {
            let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            self.decode_consumer_done = Some(std::sync::Arc::clone(&flag));
            Some(flag)
        };
        // Small LIMIT queries waste decode work on 32-group chunks (the
        // channel buffers batches far past the consumer's early exit);
        // shrink the decode chunk for known-small limits.
        let decode_chunk_size = match self.spec.limit {
            Some(limit) => (limit / 4096).clamp(4, 32),
            None => 32,
        };
        let plan = self.plan.clone();
        let table_schema = self.table_schema.clone();
        let runtime = self.runtime.clone();
        let segments = self.segments.clone();
        let segment_snapshot = self.segment_snapshot.clone();
        std::thread::Builder::new()
            .name("taibai-cursor-decode".into())
            .spawn(move || {
                let _segment_snapshot = segment_snapshot;
                // A panic in this thread would close the channel and look like
                // a normal end-of-stream: catch it and fail the query instead.
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    for (segment, precomputed) in segments.iter().zip(per_segment_candidates) {
                        let reader = match runtime
                            .segment_mgr()
                            .open_scan_reader(segment, spec.reader_txn_id)
                        {
                            Ok(r) => r,
                            Err(e) => {
                                if segment.exists() {
                                    // The file is still there but cannot be
                                    // opened: a real error, not a compaction
                                    // race — fail the query like the inline
                                    // walk would.
                                    let _ = tx.send(Err(e));
                                    return;
                                }
                                // Segment removed under us by a concurrent
                                // compaction: skip it the way the inline
                                // pruning would.
                                tracing::warn!(
                                    segment = %segment.display(),
                                    "cursor background decode: segment vanished mid-scan; skipping"
                                );
                                continue;
                            }
                        };
                        let candidates = match precomputed {
                            Some(candidates) => candidates,
                            None => match strategy::prune_segment(&spec, &reader) {
                                Some(pruned) => pruned.candidate_indices,
                                None => continue,
                            },
                        };
                        // Decode in parallel chunks (bounded by the global
                        // cpu/io permits); send in candidate order so the
                        // consumer sees the same sequence as the inline walk.
                        // The dedicated pool keeps these chunk tasks from
                        // queueing the consumer's per-batch lane work behind
                        // multi-millisecond decode tasks on the global pool.
                        for chunk in candidates.chunks(decode_chunk_size) {
                            // Byte backpressure: prefer decoding less over
                            // buffering hundreds of MB ahead of a slow
                            // consumer. See wait_for_byte_budget for the
                            // deadlock-freedom argument; on cancellation the
                            // thread simply stops producing (the consumer's
                            // own cancel checks abort the query).
                            if !wait_for_byte_budget(
                                &producer_inflight,
                                byte_cap,
                                &cancel_flag,
                                &consumer_done,
                            ) {
                                return;
                            }
                            let decoded: Vec<_> = background_decode_pool().install(|| {
                                chunk
                                    .par_iter()
                                    .filter_map(|row_group| {
                                        // Same cancellation contract as
                                        // fill_prefetch's lanes: stop starting
                                        // new decodes once the query is killed.
                                        if cancel_flag.as_ref().is_some_and(|flag| {
                                            flag.load(std::sync::atomic::Ordering::Acquire)
                                        }) {
                                            return None;
                                        }
                                        Some(strategy::read_row_group_with_strategy(
                                            &spec,
                                            &plan,
                                            &table_schema,
                                            &reader,
                                            *row_group,
                                        ))
                                    })
                                    .collect()
                            });
                            for batch in decoded {
                                // Decode failures propagate: a silently dropped
                                // row group would make the query return partial
                                // results.
                                if let Ok(sent) = &batch {
                                    producer_inflight.fetch_add(
                                        sent.estimated_size_bytes(),
                                        std::sync::atomic::Ordering::AcqRel,
                                    );
                                }
                                if tx.send(batch).is_err() {
                                    // Consumer went away (LIMIT early exit / drop).
                                    return;
                                }
                            }
                        }
                    }
                }));
                if result.is_err() {
                    let _ = tx.send(Err(TaibaiError::Internal(
                        "cursor background decoder panicked".into(),
                    )));
                }
            })
            .map_err(|e| TaibaiError::Internal(format!("spawn cursor decoder failed: {e}")))?;
        self.decode_rx = Some(rx);
        self.decode_inflight = Some(inflight);
        Ok(true)
    }

    fn drain_memtable_leg(&mut self) -> Result<Option<RecordBatch>> {
        // Consume by value (see next_batch); batches were materialized once
        // during initialize.
        while let Some(batch) = self.memtable_batches.pop_front() {
            self.memtable_pos += 1;
            crate::common::query_cancel::check()?;
            let batch = strategy::apply_ttl_filter_and_projection(
                batch,
                &self.table_meta,
                &self.plan.projection_cols,
                self.plan.strip_ttl_column,
            )?;
            if let Some(batch) = self.limit_batch(batch) {
                return Ok(Some(batch));
            }
        }
        Ok(None)
    }

    fn open_current_segment(&mut self) -> Result<()> {
        let segment = &self.segments[self.segment_pos];
        // Shared candidate enumeration: sidecar meta prune first (skips the
        // segment without opening it when nothing survives), reader prune on
        // fallback. A concurrent compaction may legitimately remove a
        // segment mid-scan, but anything else (IO error, corrupt footer)
        // must fail the query instead of silently dropping its rows.
        let opened = match super::candidates::open_segment_with_candidates(
            self.runtime.segment_mgr(),
            segment,
            &self.spec,
            self.segment_row_group_bounds
                .get(segment)
                .copied()
                .unwrap_or(0),
        ) {
            Ok(opened) => opened,
            Err(error) => {
                self.current_reader = None;
                if segment.exists() {
                    return Err(error);
                }
                tracing::warn!(
                    segment = %segment.display(),
                    "cursor scan: segment vanished mid-scan; skipping"
                );
                return Ok(());
            }
        };
        let Some(opened) = opened else {
            self.current_reader = None;
            return Ok(());
        };
        self.current_candidates = super::candidates::clamp_to_snapshot_bound(
            opened.indices,
            self.segment_row_group_bounds.get(segment).copied(),
        );
        self.candidate_pos = 0;
        self.current_reader = Some(opened.reader);
        Ok(())
    }

    fn initialize(&mut self) -> Result<()> {
        // The segment discovery and the memtable scan below must observe the
        // table atomically: a memtable flush running between the two steps
        // would move rows into a segment that is not in the discovered list
        // while retiring the memtable that still held them — the rows would
        // vanish from this scan. Same contract as ScanExecutor::execute.
        let segment_mgr = self.runtime.segment_mgr().clone();
        let db = self.db.clone();
        let table = self.spec.table_name.clone();
        segment_mgr.with_table_flush_read_lock(&db, &table, || self.initialize_unlocked())?;
        // Test hook: the flush-visibility protocol covers the interval between
        // this snapshot and the first segment open below.
        super::executor::sleep_snapshot_pause();
        Ok(())
    }

    fn initialize_unlocked(&mut self) -> Result<()> {
        let mut hot_spec = self.spec.clone();
        hot_spec.projection = Some(self.plan.projection_cols.clone());
        if let Some(batch) = memtable::scan_resident_hot_store(
            self.runtime.hot_store_manager(),
            self.runtime.memtable_manager(),
            &self.db,
            &self.table_meta,
            &hot_spec,
        ) {
            self.segments.clear();
            self.memtable_batches = std::collections::VecDeque::from(vec![batch]);
            self.initialized = true;
            return Ok(());
        }

        // Hybrid partial-residency leg: the mirror answers the rows above its
        // coverage bound; the segment and memtable legs below run with the
        // complementary `<= covers` range clause so the two sides never
        // overlap.
        let mut hybrid_mirror_batch = None;
        if self.spec.hot_mirror_bound.is_none() {
            let mut hybrid_spec = self.spec.clone();
            hybrid_spec.projection = Some(self.plan.projection_cols.clone());
            if let Some((batch, pk_idx, covers)) = memtable::hybrid_hot_mirror_scan(
                self.runtime.hot_store_manager(),
                self.runtime.memtable_manager(),
                &self.db,
                &self.table_meta,
                &hybrid_spec,
            ) {
                self.spec
                    .range_predicates
                    .push(crate::storage::partition::pruning::RangeClause {
                        column_index: pk_idx,
                        op: crate::storage::partition::pruning::RangeOp::Le,
                        value: covers.clone(),
                    });
                self.spec.hot_mirror_bound = Some((pk_idx, covers));
                self.plan =
                    strategy::ScanPlanner::new(&self.spec, &self.table_schema, &self.table_meta)
                        .build();
                self.remaining_limit = self.plan.scan_limit;
                hybrid_mirror_batch = Some(batch);
            }
        }

        let table_dir = self
            .runtime
            .data_dir()
            .join(&self.db)
            .join(&self.spec.table_name);
        self.segments = if table_dir.exists() {
            let snapshot = self
                .runtime
                .segment_mgr()
                .snapshot_visible_segments(&table_dir)?;
            let all_segments = snapshot.paths.clone();
            self.segment_row_group_bounds = all_segments
                .iter()
                .filter_map(|path| {
                    self.runtime
                        .segment_mgr()
                        .snapshot_row_group_bound(path)
                        .map(|bound| (path.clone(), bound))
                })
                .collect();
            self.segment_snapshot = Some(snapshot);
            partition::prune_segments_by_partition(all_segments, &self.spec, Some(&self.table_meta))
        } else {
            Vec::new()
        };

        // Memtable rows are never covered by the background segment decoder,
        // so scan them up front and let both the inline and background modes
        // drain the same leg.
        let mut memtable_spec = self.spec.clone();
        memtable_spec.projection = Some(self.plan.projection_cols.clone());
        self.memtable_batches = memtable::scan_memtables(
            self.runtime.memtable_manager(),
            self.runtime.hot_store_manager(),
            &self.db,
            &self.spec.table_name,
            &memtable_spec,
        )?
        .into();
        // The mirror batch rides the memtable drain path, which applies the
        // TTL filter, projection and limit identically.
        if let Some(batch) = hybrid_mirror_batch {
            self.memtable_batches.push_back(batch);
        }

        if self.try_spawn_background_decoder()? {
            self.initialized = true;
            return Ok(());
        }

        self.initialized = true;
        Ok(())
    }

    fn limit_batch(&mut self, batch: RecordBatch) -> Option<RecordBatch> {
        if batch.num_rows() == 0 {
            return None;
        }

        let Some(remaining) = self.remaining_limit else {
            return Some(batch);
        };

        if remaining == 0 {
            return None;
        }

        if batch.num_rows() > remaining {
            self.remaining_limit = Some(0);
            let trimmed = crate::sql::execution::operators::limit::trim_batch(&batch, 0, remaining);
            return (trimmed.num_rows() > 0).then_some(trimmed);
        }

        self.remaining_limit = Some(remaining - batch.num_rows());
        Some(batch)
    }
}

fn is_streamable(spec: &ScanSpec) -> bool {
    // ORDER BY keeps the executor's ordered-cluster early termination (the
    // cursor's ordered path diverges on multi-column cluster orders);
    // aggregates (metadata-folded or not), GROUP BY and JOINs consume
    // batches incrementally (the aggregate operators fold per batch, the
    // join sides are budgeted), so feeding them from the streaming cursor
    // removes the whole-input materialization without changing the batch
    // sequence (both sides share the same ScanPlanner, hence the same limit
    // pushdown). COUNT(*) no longer needs an exception: its metadata folding
    // now happens in the Aggregate branch's FoldedAggregateExec, above the
    // scan, not inside the cursor.
    !spec.has_order_by
}

impl Drop for ScanCursor {
    fn drop(&mut self) {
        // Release a decode producer parked on the byte budget: the consumer
        // is gone for good (query end, error, or cursor drop) even though no
        // cancellation flag was ever set.
        if let Some(flag) = self.decode_consumer_done.take() {
            flag.store(true, std::sync::atomic::Ordering::Release);
        }
    }
}
