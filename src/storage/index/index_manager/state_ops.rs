use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use super::codec::{
    decode_unique_index_delta, encode_unique_key, UniqueIndexBaseWriter, UniqueIndexDeltaRecord,
    UNIQUE_INDEX_BLOCK_SIZE,
};
use super::types::{
    UniqueIndexBase, UniqueIndexBlock, UniqueIndexBlockEntries, UniqueIndexData, UniqueIndexRun,
    UniqueIndexState, UniqueRowLocation,
};
use crate::common::error::Result;
use crate::storage::segment_manager::SegmentManager;
use crate::types::batch::RecordBatch;
use crate::types::scalar::ScalarValue;

/// Delta records replayed to their final per-key state before a streaming
/// merge. Replay preserves record order semantics: a removed key erases
/// additions recorded before the removal, so a later re-insert of the same
/// key in the same delta file survives (mirrors the in-memory mutation
/// order).
pub(super) struct ReplayedDelta {
    /// Surviving additions keyed by encoded key, in replay order.
    pub(super) additions: HashMap<Vec<u8>, Vec<UniqueRowLocation>>,
    /// Keys whose base rows die. Includes the snapshot's in-memory removals
    /// plus every removed-key record seen during replay.
    pub(super) removed_keys: HashSet<Vec<u8>>,
    pub(super) tombstones: HashSet<UniqueRowLocation>,
    /// Normalized segment paths retired by compaction/TTL, snapshot plus
    /// records.
    pub(super) retired_paths: HashSet<String>,
    /// Keys whose empty-path placeholder was superseded by a materialized
    /// segment location (snapshot set plus retirement records).
    pub(super) placeholder_retired: HashSet<Vec<u8>>,
}

#[cfg(test)]
pub(super) fn replay_unique_index_delta(
    delta_bytes: &[u8],
    removed_keys: HashSet<Vec<u8>>,
    tombstones: HashSet<UniqueRowLocation>,
    retired_paths: HashSet<String>,
    placeholder_retired: HashSet<Vec<u8>>,
) -> Result<ReplayedDelta> {
    replay_unique_index_delta_with_generations(
        delta_bytes,
        removed_keys,
        HashMap::new(),
        tombstones,
        retired_paths,
        placeholder_retired,
    )
    .map(|(replayed, _)| replayed)
}

pub(super) fn replay_unique_index_delta_with_generations(
    delta_bytes: &[u8],
    removed_keys: HashSet<Vec<u8>>,
    mut removed_generations: HashMap<Vec<u8>, u64>,
    tombstones: HashSet<UniqueRowLocation>,
    retired_paths: HashSet<String>,
    placeholder_retired: HashSet<Vec<u8>>,
) -> Result<(ReplayedDelta, HashMap<Vec<u8>, u64>)> {
    let mut additions: HashMap<Vec<u8>, Vec<UniqueRowLocation>> = HashMap::new();
    let mut removed_keys = removed_keys;
    let mut tombstones = tombstones;
    let mut retired_paths = retired_paths;
    let mut placeholder_retired = placeholder_retired;
    if !delta_bytes.is_empty() {
        for record in decode_unique_index_delta(delta_bytes)?.records {
            match record {
                UniqueIndexDeltaRecord::Entry(addition) => {
                    // A placeholder added after its retirement supersedes the
                    // mark, mirroring the in-memory mutation order.
                    if addition.entry.location.segment_path.is_empty() {
                        placeholder_retired.remove(&addition.encoded_key);
                    }
                    additions
                        .entry(addition.encoded_key)
                        .or_default()
                        .push(addition.entry.location);
                }
                UniqueIndexDeltaRecord::Tombstone(location) => {
                    tombstones.insert(location);
                }
                UniqueIndexDeltaRecord::RemovedKey(encoded) => {
                    additions.remove(&encoded);
                    removed_keys.insert(encoded);
                }
                UniqueIndexDeltaRecord::RemovedKeyAt(encoded, generation) => {
                    additions.remove(&encoded);
                    removed_keys.insert(encoded.clone());
                    let entry = removed_generations.entry(encoded).or_insert(0);
                    *entry = (*entry).max(generation);
                }
                UniqueIndexDeltaRecord::RetiredPath(path) => {
                    retired_paths.insert(normalize_unique_segment_path(&path));
                }
                UniqueIndexDeltaRecord::PlaceholderRetire(encoded) => {
                    // Only the key's empty-path placeholder dies; real
                    // locations (duplicate rows, older flushes) survive.
                    if let Some(locations) = additions.get_mut(&encoded) {
                        locations.retain(|location| !location.segment_path.is_empty());
                        if locations.is_empty() {
                            additions.remove(&encoded);
                        }
                    }
                    placeholder_retired.insert(encoded);
                }
                UniqueIndexDeltaRecord::PlaceholderDrop(encoded) => {
                    if let Some(locations) = additions.get_mut(&encoded) {
                        locations.retain(|location| !location.segment_path.is_empty());
                        if locations.is_empty() {
                            additions.remove(&encoded);
                        }
                    }
                }
            }
        }
    }
    Ok((
        ReplayedDelta {
            additions,
            removed_keys,
            tombstones,
            retired_paths,
            placeholder_retired,
        },
        removed_generations,
    ))
}

/// Merge the (sorted, file-backed) base with the replayed delta into `writer`
/// in one streaming pass. Base blocks are decoded one at a time; the only
/// unbounded-memory structures are the delta additions themselves, which the
/// compaction threshold already caps. Output order matches the old in-memory
/// materialization: ascending encoded key, base locations before delta
/// additions within a key, one memtable placeholder per key, tombstoned
/// locations dropped.
#[cfg(test)]
pub(super) fn stream_merge_unique_index_base<W: Write>(
    base: &UniqueIndexBase,
    replayed: ReplayedDelta,
    writer: &mut UniqueIndexBaseWriter<W>,
) -> Result<()> {
    let removed_generations = HashMap::new();
    stream_merge_unique_index_layers(base, &[], replayed, &removed_generations, writer)
}

struct LayerCursor<'a> {
    generation: u64,
    base: &'a UniqueIndexBase,
    block_idx: usize,
    block: Option<Arc<UniqueIndexBlockEntries>>,
    entry_idx: usize,
    pending: Option<(Vec<u8>, UniqueRowLocation)>,
}

impl<'a> LayerCursor<'a> {
    fn new(generation: u64, base: &'a UniqueIndexBase) -> Self {
        Self {
            generation,
            base,
            block_idx: 0,
            block: None,
            entry_idx: 0,
            pending: None,
        }
    }

    fn pull(&mut self) -> Result<()> {
        if self.pending.is_some() {
            return Ok(());
        }
        loop {
            if self.block_idx >= self.base.blocks.len() {
                return Ok(());
            }
            if self.block.is_none() {
                self.block = Some(self.base.block(self.block_idx)?);
                self.entry_idx = 0;
            }
            let has_entry = {
                let block = self.block.as_ref().unwrap();
                if self.entry_idx < block.keys.len() {
                    let key = block.keys[self.entry_idx].clone();
                    let location = block.locations[self.entry_idx].clone();
                    self.entry_idx += 1;
                    self.pending = Some((key, location));
                    true
                } else {
                    false
                }
            };
            if has_entry {
                return Ok(());
            }
            self.block_idx += 1;
            self.block = None;
        }
    }

    fn peek_key(&mut self) -> Result<Option<&[u8]>> {
        self.pull()?;
        Ok(self.pending.as_ref().map(|(key, _)| key.as_slice()))
    }

    fn take(&mut self) -> Option<(Vec<u8>, UniqueRowLocation)> {
        self.pending.take()
    }
}

fn layer_entry_hidden(
    removed_keys: &HashSet<Vec<u8>>,
    removed_generations: &HashMap<Vec<u8>, u64>,
    key: &[u8],
    generation: u64,
) -> bool {
    if let Some(removed_generation) = removed_generations.get(key) {
        return generation <= *removed_generation;
    }
    generation == 0 && removed_keys.contains(key)
}

#[allow(clippy::too_many_arguments)]
fn emit_unique_location<W: Write>(
    writer: &mut UniqueIndexBaseWriter<W>,
    key: &[u8],
    location: &UniqueRowLocation,
    tombstones: &UniqueTombstoneIndex,
    retired_paths: &HashSet<String>,
    placeholder_retired: &HashSet<Vec<u8>>,
    placeholder_seen: &mut bool,
) -> Result<()> {
    if tombstones.contains(location) {
        return Ok(());
    }
    if is_retired_path(retired_paths, &location.segment_path) {
        return Ok(());
    }
    if location.segment_path.is_empty() {
        if placeholder_retired.contains(key) || *placeholder_seen {
            return Ok(());
        }
        *placeholder_seen = true;
    }
    writer.push_entry(key, location)
}

/// Merge the base (generation 0), immutable run layers, and the replayed
/// delta into `writer` in ascending key order. Each layer is decoded one
/// block at a time so merge memory stays bounded by the delta plus one block
/// per layer.
pub(super) fn stream_merge_unique_index_layers<W: Write>(
    base: &UniqueIndexBase,
    runs: &[UniqueIndexRun],
    replayed: ReplayedDelta,
    removed_generations: &HashMap<Vec<u8>, u64>,
    writer: &mut UniqueIndexBaseWriter<W>,
) -> Result<()> {
    let ReplayedDelta {
        additions,
        removed_keys,
        tombstones,
        retired_paths,
        placeholder_retired,
    } = replayed;
    let tombstone_index = UniqueTombstoneIndex::build(&tombstones);
    let mut cursors: Vec<LayerCursor> = Vec::with_capacity(1 + runs.len());
    cursors.push(LayerCursor::new(0, base));
    for run in runs {
        cursors.push(LayerCursor::new(run.generation, run.base.as_ref()));
    }
    let mut delta_keys: Vec<(Vec<u8>, Vec<UniqueRowLocation>)> = additions.into_iter().collect();
    delta_keys.sort_by(|left, right| left.0.cmp(&right.0));
    let mut delta_pos = 0usize;

    loop {
        let mut next_key: Option<Vec<u8>> = None;
        for cursor in &mut cursors {
            if let Some(key) = cursor.peek_key()? {
                if next_key.as_deref().is_none_or(|current| key < current) {
                    next_key = Some(key.to_vec());
                }
            }
        }
        if delta_pos < delta_keys.len() {
            let key = delta_keys[delta_pos].0.as_slice();
            if next_key.as_deref().is_none_or(|current| key < current) {
                next_key = Some(key.to_vec());
            }
        }
        let Some(key) = next_key else {
            break;
        };
        let mut placeholder_seen = false;
        for cursor in &mut cursors {
            let generation = cursor.generation;
            loop {
                let matches = cursor
                    .peek_key()?
                    .is_some_and(|entry_key| entry_key == key.as_slice());
                if !matches {
                    break;
                }
                let (_, location) = cursor.take().unwrap();
                if layer_entry_hidden(&removed_keys, removed_generations, &key, generation) {
                    continue;
                }
                emit_unique_location(
                    writer,
                    &key,
                    &location,
                    &tombstone_index,
                    &retired_paths,
                    &placeholder_retired,
                    &mut placeholder_seen,
                )?;
            }
        }
        if delta_pos < delta_keys.len() && delta_keys[delta_pos].0.as_slice() == key.as_slice() {
            for location in &delta_keys[delta_pos].1 {
                emit_unique_location(
                    writer,
                    &key,
                    location,
                    &tombstone_index,
                    &retired_paths,
                    &placeholder_retired,
                    &mut placeholder_seen,
                )?;
            }
            delta_pos += 1;
        }
    }
    Ok(())
}

/// Merge only the selected immutable run layers into a new sorted run,
/// filtering entries hidden by the snapshot's removals, tombstones and
/// retired paths. The pending delta is left untouched in its append-only
/// file, so this pass never rewrites the growing base snapshot.
#[allow(clippy::too_many_arguments)]
pub(super) fn stream_merge_unique_index_runs<W: Write>(
    runs: &[UniqueIndexRun],
    removed_keys: &HashSet<Vec<u8>>,
    removed_generations: &HashMap<Vec<u8>, u64>,
    tombstones: &HashSet<UniqueRowLocation>,
    retired_paths: &HashSet<String>,
    placeholder_retired: &HashSet<Vec<u8>>,
    writer: &mut UniqueIndexBaseWriter<W>,
) -> Result<()> {
    if runs.is_empty() {
        return Ok(());
    }
    let tombstone_index = UniqueTombstoneIndex::build(tombstones);
    let mut cursors: Vec<LayerCursor> = Vec::with_capacity(runs.len());
    for run in runs {
        cursors.push(LayerCursor::new(run.generation, run.base.as_ref()));
    }
    loop {
        let mut next_key: Option<Vec<u8>> = None;
        for cursor in &mut cursors {
            if let Some(key) = cursor.peek_key()? {
                if next_key.as_deref().is_none_or(|current| key < current) {
                    next_key = Some(key.to_vec());
                }
            }
        }
        let Some(key) = next_key else {
            break;
        };
        let mut placeholder_seen = false;
        for cursor in &mut cursors {
            let generation = cursor.generation;
            loop {
                let matches = cursor
                    .peek_key()?
                    .is_some_and(|entry_key| entry_key == key.as_slice());
                if !matches {
                    break;
                }
                let (_, location) = cursor.take().unwrap();
                if layer_entry_hidden(removed_keys, removed_generations, &key, generation) {
                    continue;
                }
                emit_unique_location(
                    writer,
                    &key,
                    &location,
                    &tombstone_index,
                    retired_paths,
                    placeholder_retired,
                    &mut placeholder_seen,
                )?;
            }
        }
    }
    Ok(())
}

pub(super) fn unique_index_key(db: &str, table: &str, index_name: &str) -> String {
    format!("{}\0{}\0{}", db, table, index_name.to_ascii_lowercase())
}

pub(super) fn projected_unique_key_for_row(
    batch: &RecordBatch,
    row_idx: usize,
) -> Option<Vec<ScalarValue>> {
    let mut key = Vec::with_capacity(batch.num_columns());
    for col_idx in 0..batch.num_columns() {
        let value = batch
            .scalar(row_idx, col_idx)
            .unwrap_or_else(|| ScalarValue::null_for_type(batch.schema.columns[col_idx].data_type));
        if value.is_null() {
            return None;
        }
        key.push(value);
    }
    Some(key)
}

pub(super) fn unique_index_state_contains_any_key(
    segment_mgr: &SegmentManager,
    state: &UniqueIndexState,
    sorted_encoded_keys: &[Vec<u8>],
) -> Result<bool> {
    if sorted_encoded_keys.is_empty() {
        return Ok(false);
    }
    let t0 = std::time::Instant::now();
    let runs = state.runs_snapshot();
    let delta = state.delta.read().unwrap();
    // One O(tombstones) index build answers every probe below in O(1); the
    // previous per-location linear scan made large tombstone sets quadratic
    // across the probed keys.
    let tombstone_index = UniqueTombstoneIndex::build(&delta.tombstones);
    let delta_entries = delta.key_locations.len();
    for encoded in sorted_encoded_keys {
        if let Some(locations) = delta.key_locations.get(encoded.as_slice()) {
            for location in locations {
                if location.segment_path.is_empty()
                    && delta.placeholder_retired.contains(encoded.as_slice())
                {
                    continue;
                }
                if !tombstone_index.contains(location)
                    && !is_retired_path(&delta.retired_paths, &location.segment_path)
                    && unique_index_entry_location_is_live(segment_mgr, location)?
                {
                    return Ok(true);
                }
            }
        }
    }
    let t1 = std::time::Instant::now();
    let placeholder_retired = &delta.placeholder_retired;
    let location_is_visible = |encoded: &[u8], location: &UniqueRowLocation| -> Result<bool> {
        if location.segment_path.is_empty() && placeholder_retired.contains(encoded) {
            return Ok(false);
        }
        if tombstone_index.contains(location)
            || is_retired_path(&delta.retired_paths, &location.segment_path)
        {
            return Ok(false);
        }
        unique_index_entry_location_is_live(segment_mgr, location)
    };
    if state
        .base
        .visit_matches_sorted(sorted_encoded_keys, |encoded, location| {
            if unique_index_layer_hidden(&delta, encoded, 0) {
                return Ok(false);
            }
            location_is_visible(encoded, location)
        })?
    {
        return Ok(true);
    }
    let t2 = std::time::Instant::now();
    for run in &runs {
        let generation = run.generation;
        if run
            .base
            .visit_matches_sorted(sorted_encoded_keys, |encoded, location| {
                if unique_index_layer_hidden(&delta, encoded, generation) {
                    return Ok(false);
                }
                location_is_visible(encoded, location)
            })?
        {
            return Ok(true);
        }
    }
    let t3 = std::time::Instant::now();
    super::log_index_profile("contains_delta", delta_entries, t1 - t0);
    super::log_index_profile("contains_base", state.base.blocks.len(), t2 - t1);
    super::log_index_profile("contains_runs", runs.len(), t3 - t2);
    Ok(false)
}

pub(super) fn unique_index_state_contains_key(
    segment_mgr: &SegmentManager,
    state: &UniqueIndexState,
    encoded_key: &[u8],
) -> Result<bool> {
    let runs = state.runs_snapshot();
    let delta = state.delta.read().unwrap();
    let tombstone_index = UniqueTombstoneIndex::build(&delta.tombstones);
    let placeholder_retired = delta.placeholder_retired.contains(encoded_key);
    if let Some(locations) = delta.key_locations.get(encoded_key) {
        for location in locations {
            if location.segment_path.is_empty() && placeholder_retired {
                continue;
            }
            if !tombstone_index.contains(location)
                && !is_retired_path(&delta.retired_paths, &location.segment_path)
                && unique_index_entry_location_is_live(segment_mgr, location)?
            {
                return Ok(true);
            }
        }
    }
    if !unique_index_layer_hidden(&delta, encoded_key, 0) {
        for location in state.base.find_locations(encoded_key)? {
            if location.segment_path.is_empty() && placeholder_retired {
                continue;
            }
            if !tombstone_index.contains(&location)
                && !is_retired_path(&delta.retired_paths, &location.segment_path)
                && unique_index_entry_location_is_live(segment_mgr, &location)?
            {
                return Ok(true);
            }
        }
    }
    for run in &runs {
        if unique_index_layer_hidden(&delta, encoded_key, run.generation) {
            continue;
        }
        for location in run.base.find_locations(encoded_key)? {
            if location.segment_path.is_empty() && placeholder_retired {
                continue;
            }
            if !tombstone_index.contains(&location)
                && !is_retired_path(&delta.retired_paths, &location.segment_path)
                && unique_index_entry_location_is_live(segment_mgr, &location)?
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

pub(super) fn prepare_unique_index_data(data: &mut UniqueIndexData) -> Result<()> {
    let mut encoded = data
        .entries
        .iter()
        .map(|entry| Ok((encode_unique_key(&entry.key)?, entry.clone())))
        .collect::<Result<Vec<_>>>()?;
    encoded.sort_by(|left, right| left.0.cmp(&right.0));
    data.entries.clear();
    data.encoded_keys.clear();
    data.entries.reserve(encoded.len());
    data.encoded_keys.reserve(encoded.len());
    for (key, entry) in encoded {
        data.encoded_keys.push(key);
        data.entries.push(entry);
    }
    data.blocks = build_unique_index_blocks(&data.encoded_keys);
    Ok(())
}

pub(super) fn build_unique_index_blocks(encoded_keys: &[Vec<u8>]) -> Vec<UniqueIndexBlock> {
    let mut blocks = Vec::new();
    let mut start = 0usize;
    while start < encoded_keys.len() {
        let len = UNIQUE_INDEX_BLOCK_SIZE.min(encoded_keys.len() - start);
        blocks.push(UniqueIndexBlock {
            first_key: encoded_keys[start].clone(),
            start,
            len,
        });
        start += len;
    }
    blocks
}

/// O(1) probe index over a tombstone set, keyed exactly the way the previous
/// linear tombstone scan (`tombstones.contains(loc) || tombstones.iter().any`)
/// matched: (normalized segment path, row id) plus (file name, row id) — a
/// location is tombstoned when a tombstone recorded the same row id under
/// either identity. Built once per operation instead of paying a linear
/// `.any()` scan per probed location.
pub(super) struct UniqueTombstoneIndex {
    by_path: HashMap<String, HashSet<u64>>,
    by_name: HashMap<String, HashSet<u64>>,
}

impl UniqueTombstoneIndex {
    pub(super) fn build(tombstones: &HashSet<UniqueRowLocation>) -> Self {
        let mut by_path: HashMap<String, HashSet<u64>> = HashMap::new();
        let mut by_name: HashMap<String, HashSet<u64>> = HashMap::new();
        for tombstone in tombstones {
            by_path
                .entry(normalize_unique_segment_path(&tombstone.segment_path))
                .or_default()
                .insert(tombstone.row_id);
            if let Some(name) = unique_segment_file_name(&tombstone.segment_path) {
                by_name.entry(name).or_default().insert(tombstone.row_id);
            }
        }
        Self { by_path, by_name }
    }

    pub(super) fn contains(&self, location: &UniqueRowLocation) -> bool {
        if self.by_path.is_empty() {
            return false;
        }
        let path = location.segment_path.as_str();
        let path_hit = if path.contains('\\') {
            let normalized = normalize_unique_segment_path(path);
            self.by_path
                .get(normalized.as_str())
                .is_some_and(|rows| rows.contains(&location.row_id))
        } else {
            self.by_path
                .get(path)
                .is_some_and(|rows| rows.contains(&location.row_id))
        };
        if path_hit {
            return true;
        }
        Path::new(path)
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| self.by_name.get(name))
            .is_some_and(|rows| rows.contains(&location.row_id))
    }
}

/// Whether a layer at `generation` is hidden for `encoded` by a key removal.
/// Base is generation 0, immutable delta runs carry their ascending sequence.
pub(super) fn unique_index_layer_hidden(
    delta: &super::types::UniqueIndexDeltaState,
    encoded: &[u8],
    generation: u64,
) -> bool {
    if let Some(removed_generation) = delta.removed_generations.get(encoded) {
        return generation <= *removed_generation;
    }
    generation == 0 && delta.removed_keys.contains(encoded)
}

pub(super) fn normalize_unique_segment_path(path: &str) -> String {
    path.replace('\\', "/")
}

/// True when `path` names a segment retired by compaction/TTL. `retired` is
/// stored normalized; the fast path avoids allocating for already-normalized
/// location paths.
pub(super) fn is_retired_path(retired: &HashSet<String>, path: &str) -> bool {
    if retired.is_empty() || path.is_empty() {
        return false;
    }
    if retired.contains(path) {
        return true;
    }
    path.contains('\\') && retired.contains(&normalize_unique_segment_path(path))
}

pub(super) fn unique_segment_file_name(path: &str) -> Option<String> {
    Path::new(path)
        .file_name()
        .map(|name| name.to_string_lossy().to_string())
}

pub(super) fn unique_index_entry_location_is_live(
    segment_mgr: &SegmentManager,
    location: &UniqueRowLocation,
) -> Result<bool> {
    if location.segment_path.is_empty() {
        return Ok(true);
    }
    let path = Path::new(&location.segment_path);
    if !path.exists() {
        return Ok(false);
    }
    // The cached reader (same infrastructure `unique_key_locations` uses)
    // avoids a full footer re-parse per probed location; every visibility
    // change invalidates the cache, so liveness answers stay current.
    let reader = segment_mgr.open_reader_cached(path)?;
    if location.row_id >= reader.row_count() {
        return Ok(false);
    }
    Ok(!crate::storage::segment::delete_bitmap::is_deleted(
        reader.delete_bitmap(),
        location.row_id,
    ))
}

pub(super) fn sanitize_file_component(name: &str) -> String {
    name.chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}
