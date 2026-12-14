use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex, RwLock};

use serde::{Deserialize, Serialize};

use super::codec::{
    decode_unique_index_block_run, read_file_bytes, read_file_string, read_file_u32, read_file_u64,
    read_file_u8, UNIQUE_INDEX_MAGIC_V6,
};
use crate::common::error::{Result, TaibaiError};
use crate::types::scalar::ScalarValue;
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UniqueIndexSnapshot {
    pub db: String,
    pub table: String,
    pub index_name: String,
    pub columns: Vec<String>,
    pub key_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct UniqueRowLocation {
    pub segment_path: String,
    pub row_id: u64,
}

const UNIQUE_INDEX_BLOOM_BITS_PER_ENTRY: usize = 10;
const UNIQUE_INDEX_BLOOM_HASHES: u32 = 7;

/// Per-layer Bloom filter answering "is this encoded key possibly present?"
/// without touching a single index block. Encoded numeric keys are stored
/// little-endian, so their byte order is unrelated to insertion order; without
/// a filter a 5000-key INSERT probes blocks scattered across the entire base
/// and every run layer. False positives only cost an exact block lookup;
/// false negatives are impossible because every pushed entry is inserted.
pub(super) struct UniqueIndexBloom {
    bits: Vec<u8>,
    bit_count: usize,
}

fn bloom_mix(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e3779b97f4a7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
    value ^ (value >> 31)
}

fn bloom_hashes(key: &[u8]) -> (u64, u64) {
    let mut raw = 0xcbf29ce484222325u64;
    for &byte in key {
        raw ^= byte as u64;
        raw = raw.wrapping_mul(0x100000001b3);
    }
    let h1 = bloom_mix(raw) | 1;
    let h2 = bloom_mix(raw ^ 0xa0761d6478bd642f) | 1;
    (h1, h2)
}

impl UniqueIndexBloom {
    pub(super) fn with_expected_entries(expected_entries: usize) -> Option<Self> {
        if expected_entries == 0 {
            return None;
        }
        let bit_count = expected_entries
            .saturating_mul(UNIQUE_INDEX_BLOOM_BITS_PER_ENTRY)
            .max(64);
        let bytes = bit_count.div_ceil(8);
        Some(Self {
            bits: vec![0u8; bytes],
            bit_count,
        })
    }

    pub(super) fn from_parts(bit_count: usize, bits: Vec<u8>) -> Result<Option<Self>> {
        if bit_count == 0 {
            if !bits.is_empty() {
                return Err(TaibaiError::Storage(
                    "corrupt unique index bloom filter".to_string(),
                ));
            }
            return Ok(None);
        }
        if bits.len() != bit_count.div_ceil(8) {
            return Err(TaibaiError::Storage(
                "corrupt unique index bloom filter".to_string(),
            ));
        }
        Ok(Some(Self { bits, bit_count }))
    }

    pub(super) fn bit_count(&self) -> usize {
        self.bit_count
    }

    pub(super) fn bytes(&self) -> &[u8] {
        &self.bits
    }

    fn bit_index(hash: u64, bit_count: usize) -> usize {
        ((hash as u128 * bit_count as u128) >> 64) as usize
    }

    pub(super) fn insert(&mut self, key: &[u8]) {
        let (h1, h2) = bloom_hashes(key);
        for i in 0..UNIQUE_INDEX_BLOOM_HASHES {
            let combined = h1.wrapping_add((i as u64).wrapping_mul(h2));
            let bit = Self::bit_index(combined, self.bit_count);
            self.bits[bit >> 3] |= 1 << (bit & 7);
        }
    }

    pub(super) fn may_contain(&self, key: &[u8]) -> bool {
        let (h1, h2) = bloom_hashes(key);
        for i in 0..UNIQUE_INDEX_BLOOM_HASHES {
            let combined = h1.wrapping_add((i as u64).wrapping_mul(h2));
            let bit = Self::bit_index(combined, self.bit_count);
            if self.bits[bit >> 3] & (1 << (bit & 7)) == 0 {
                return false;
            }
        }
        true
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UniqueIndexEntry {
    pub key: Vec<ScalarValue>,
    pub location: UniqueRowLocation,
}

#[derive(Clone)]
pub struct PreparedUniqueIndexEntry {
    pub encoded_key: Vec<u8>,
    pub entry: UniqueIndexEntry,
}

pub(super) struct UniqueIndexState {
    pub(super) base: Arc<UniqueIndexBase>,
    /// Immutable sorted delta runs layered above `base`, in ascending
    /// sequence order. Each run is an ordinary V6 file, so opening one only
    /// parses its header and block directory instead of decoding entries.
    pub(super) runs: RwLock<Vec<UniqueIndexRun>>,
    pub(super) delta: RwLock<UniqueIndexDeltaState>,
    pub(super) progress: RwLock<UniqueIndexProgress>,
    pub(super) mutation_lock: Mutex<()>,
    pub(super) compaction_in_flight: AtomicBool,
    /// True between a compaction snapshot and publish: the delta file must
    /// stay append-only so publish can slice the post-snapshot suffix by
    /// byte offset; concurrent run flushes spill entries to run layers
    /// without rewriting the delta file.
    pub(super) compaction_snapshot_active: AtomicBool,
    /// Locations spilled into concurrent run layers while a compaction
    /// snapshot is active; publish uses this to drop the matching duplicate
    /// entries from the post-snapshot delta suffix.
    pub(super) compaction_flushed: Mutex<HashSet<UniqueRowLocation>>,
    pub(super) next_run_id: AtomicU64,
}

#[derive(Clone)]
pub(super) struct UniqueIndexRun {
    pub(super) seq: u64,
    pub(super) generation: u64,
    pub(super) base: Arc<UniqueIndexBase>,
    pub(super) path: PathBuf,
}

#[derive(Default, Clone)]
pub(super) struct UniqueIndexProgress {
    pub(super) flush_epoch: Option<u64>,
    pub(super) segment_watermarks: HashMap<String, u64>,
}

#[derive(Default)]
pub(super) struct UniqueIndexDeltaState {
    pub(super) entry_count: u64,
    /// Number of empty-path memtable placeholders among `key_locations`.
    /// Tracked incrementally so run spills can bypass scanning the whole
    /// pending map when no placeholder is pending.
    pub(super) placeholder_count: u64,
    pub(super) key_locations: HashMap<Vec<u8>, Vec<UniqueRowLocation>>,
    pub(super) tombstones: HashSet<UniqueRowLocation>,
    /// Encoded keys whose entries were removed by deletes. Replays in record
    /// order during materialization so a later re-insert of the same key
    /// survives; also blocks placeholder resurrection on reload.
    pub(super) removed_keys: HashSet<Vec<u8>>,
    /// Per-key removal generation: entries in layers with `generation <=
    /// removed_generation` are dead. Base is generation 0; run layers carry
    /// their ascending sequence. Pending delta additions are always newer
    /// than every materialized layer.
    pub(super) removed_generations: HashMap<Vec<u8>, u64>,
    /// Normalized segment paths dead at commit time (compaction/TTL inputs).
    /// Their locations are filtered out of every probe immediately, even
    /// while the files themselves still exist during a removal lease.
    pub(super) retired_paths: HashSet<String>,
    /// Encoded keys whose empty-path placeholder was superseded by a
    /// materialized segment location. The incremental refresh retires the
    /// placeholder so a later retirement of that segment frees the key;
    /// base placeholder entries for these keys are dropped on merge.
    pub(super) placeholder_retired: HashSet<Vec<u8>>,
}

impl UniqueIndexDeltaState {
    pub(super) fn insert_location(&mut self, encoded_key: Vec<u8>, location: UniqueRowLocation) {
        if location.segment_path.is_empty() {
            self.placeholder_count += 1;
        }
        self.key_locations
            .entry(encoded_key)
            .or_default()
            .push(location);
        self.entry_count += 1;
    }

    pub(super) fn remove_key_locations(
        &mut self,
        encoded_key: &[u8],
    ) -> Option<Vec<UniqueRowLocation>> {
        let locations = self.key_locations.remove(encoded_key)?;
        self.entry_count = self.entry_count.saturating_sub(locations.len() as u64);
        let placeholders = locations
            .iter()
            .filter(|location| location.segment_path.is_empty())
            .count() as u64;
        self.placeholder_count = self.placeholder_count.saturating_sub(placeholders);
        Some(locations)
    }
}

impl UniqueIndexState {
    pub(super) fn new(base: UniqueIndexBase, delta: UniqueIndexDeltaState) -> Self {
        let progress = UniqueIndexProgress {
            flush_epoch: base.flush_epoch,
            segment_watermarks: base.segment_watermarks.clone(),
        };
        Self::with_progress(base, delta, progress)
    }

    pub(super) fn with_progress(
        base: UniqueIndexBase,
        delta: UniqueIndexDeltaState,
        progress: UniqueIndexProgress,
    ) -> Self {
        Self {
            base: Arc::new(base),
            runs: RwLock::new(Vec::new()),
            delta: RwLock::new(delta),
            progress: RwLock::new(progress),
            mutation_lock: Mutex::new(()),
            compaction_in_flight: AtomicBool::new(false),
            compaction_snapshot_active: AtomicBool::new(false),
            compaction_flushed: Mutex::new(HashSet::new()),
            next_run_id: AtomicU64::new(1),
        }
    }

    pub(super) fn with_runs(mut self, runs: Vec<UniqueIndexRun>) -> Self {
        let max_seq = runs.iter().map(|run| run.seq).max().unwrap_or(0);
        self.ensure_next_run_id_at_least(max_seq.saturating_add(1));
        self.runs = RwLock::new(runs);
        self
    }

    pub(super) fn ensure_next_run_id_at_least(&self, id: u64) {
        let mut current = self.next_run_id.load(std::sync::atomic::Ordering::Acquire);
        while current < id {
            match self.next_run_id.compare_exchange(
                current,
                id,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    pub(super) fn allocate_run_id(&self) -> u64 {
        self.next_run_id
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
    }

    pub(super) fn max_generation(&self) -> u64 {
        let runs_max = self
            .runs
            .read()
            .unwrap()
            .iter()
            .map(|run| run.generation)
            .max()
            .unwrap_or(0);
        let removed_max = self
            .delta
            .read()
            .unwrap()
            .removed_generations
            .values()
            .copied()
            .max()
            .unwrap_or(0);
        runs_max.max(removed_max)
    }

    pub(super) fn runs_snapshot(&self) -> Vec<UniqueIndexRun> {
        self.runs.read().unwrap().clone()
    }

    pub(super) fn progress_epoch(&self) -> Option<u64> {
        self.progress.read().unwrap().flush_epoch
    }

    pub(super) fn progress_watermarks(&self) -> HashMap<String, u64> {
        self.progress.read().unwrap().segment_watermarks.clone()
    }

    pub(super) fn set_progress(
        &self,
        flush_epoch: Option<u64>,
        segment_watermarks: HashMap<String, u64>,
    ) {
        let mut progress = self.progress.write().unwrap();
        progress.flush_epoch = flush_epoch;
        progress.segment_watermarks = segment_watermarks;
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UniqueIndexData {
    pub db: String,
    pub table: String,
    pub index_name: String,
    pub columns: Vec<String>,
    pub entries: Vec<UniqueIndexEntry>,
    /// Memtable-flush epoch stamped when this snapshot was built. A missing
    /// epoch is treated as stale and causes the first probe to rebuild it.
    #[serde(default)]
    pub flush_epoch: Option<u64>,
    /// Per-segment row-count watermark captured when this snapshot's entries
    /// were collected. Enables bounded incremental refresh after memtable
    /// flushes instead of a full segment rescan.
    #[serde(default)]
    pub segment_watermarks: HashMap<String, u64>,
    #[serde(skip)]
    pub tombstones: HashSet<UniqueRowLocation>,
    #[serde(skip)]
    pub encoded_keys: Vec<Vec<u8>>,
    #[serde(skip)]
    pub blocks: Vec<UniqueIndexBlock>,
}

/// Legacy in-memory block layout kept for decoding files written before the
/// on-demand V6 format; new snapshots stream through `UniqueIndexBaseWriter`.
#[derive(Debug, Clone)]
pub struct UniqueIndexBlock {
    pub first_key: Vec<u8>,
    pub start: usize,
    pub len: usize,
}

/// Directory entry of one base block in the on-demand format. `start`/`len`
/// index the global sorted entry sequence; `data_offset`/`data_len` locate
/// the block's serialized entry run inside the file so a lookup reads only
/// the bytes of blocks it touches.
pub(super) struct UniqueIndexBlockRef {
    pub(super) first_key: Vec<u8>,
    pub(super) start: usize,
    pub(super) len: usize,
    pub(super) data_offset: u64,
    pub(super) data_len: u32,
}

/// One decoded block: full encoded keys aligned with their row locations.
#[derive(Default)]
pub(super) struct UniqueIndexBlockEntries {
    pub(super) keys: Vec<Vec<u8>>,
    pub(super) locations: Vec<UniqueRowLocation>,
}

enum BlockBacking {
    /// Entry runs live in the base file, read on demand through the handle
    /// pinned at [`UniqueIndexBase::open`] time. Pinning the HANDLE — not
    /// the path — is what makes an in-flight state immune to the compaction
    /// publish's tmp+rename over the path: the old state keeps reading its
    /// own snapshot's bytes while fresh states open the renamed file.
    /// Reading by path instead paired an old block directory (offsets,
    /// first keys, path table) with a NEW file's bytes and surfaced
    /// "corrupt unique index block key prefix / path reference" and
    /// UnexpectedEof errors on concurrent INSERT probes.
    File { file: Mutex<std::fs::File> },
    /// Every block is already resident in the cache (legacy V5 files are
    /// fully decoded on load until the next compaction rewrites them V6).
    Memory,
}

/// LRU over decoded blocks, bounded by block count so a scan-heavy burst
/// cannot pin the whole index in memory.
struct BlockCache {
    capacity: usize,
    map: HashMap<usize, Arc<UniqueIndexBlockEntries>>,
    order: VecDeque<usize>,
}

impl BlockCache {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn get(&mut self, idx: usize) -> Option<Arc<UniqueIndexBlockEntries>> {
        let block = self.map.get(&idx).cloned()?;
        self.touch(idx);
        Some(block)
    }

    fn put(&mut self, idx: usize, block: Arc<UniqueIndexBlockEntries>) {
        if self.map.insert(idx, block).is_none() {
            self.order.push_back(idx);
        }
        while self.map.len() > self.capacity {
            match self.order.pop_front() {
                Some(oldest) => {
                    self.map.remove(&oldest);
                }
                None => break,
            }
        }
    }

    fn touch(&mut self, idx: usize) {
        if let Some(pos) = self.order.iter().position(|candidate| *candidate == idx) {
            self.order.remove(pos);
        }
        self.order.push_back(idx);
    }
}

/// Read-only base snapshot of a unique index: sorted encoded keys with one
/// row location each, held in fixed-size blocks. The block directory (the
/// sparse index) stays resident while entry bytes load from disk on demand,
/// so resident memory is O(distinct lookups) instead of O(total keys).
pub(super) struct UniqueIndexBase {
    pub(super) db: String,
    pub(super) table: String,
    pub(super) index_name: String,
    pub(super) columns: Vec<String>,
    pub(super) entry_count: usize,
    pub(super) blocks: Vec<UniqueIndexBlockRef>,
    pub(super) flush_epoch: Option<u64>,
    pub(super) segment_watermarks: HashMap<String, u64>,
    /// Segment-path table shared by every block's location entries.
    paths: Vec<String>,
    bloom: Option<UniqueIndexBloom>,
    backing: BlockBacking,
    cache: Mutex<BlockCache>,
}

const UNIQUE_INDEX_BLOCK_CACHE_BLOCKS: usize = 1024;

impl UniqueIndexBase {
    /// Open an on-demand (V6) base file: parse the header and footer block
    /// directory only; entry bytes load lazily through [`Self::block`].
    pub(super) fn open(path: &Path) -> Result<Self> {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = std::fs::File::open(path)?;
        let file_len = file.metadata()?.len();
        if file_len < 16 {
            return Err(TaibaiError::Storage(
                "unique index base file too short".to_string(),
            ));
        }
        let mut magic = [0u8; 8];
        file.read_exact(&mut magic)?;
        if magic != *UNIQUE_INDEX_MAGIC_V6 {
            return Err(TaibaiError::Storage(
                "unsupported unique index version".to_string(),
            ));
        }
        let db = read_file_string(&mut file)?;
        let table = read_file_string(&mut file)?;
        let index_name = read_file_string(&mut file)?;
        let column_count = read_file_u32(&mut file)? as usize;
        let mut columns = Vec::with_capacity(column_count);
        for _ in 0..column_count {
            columns.push(read_file_string(&mut file)?);
        }
        let entries_start = file.stream_position()?;

        // The footer pointer sits in the last 8 bytes of the file.
        file.seek(SeekFrom::Start(file_len - 8))?;
        let footer_offset = read_file_u64(&mut file)?;
        if footer_offset < entries_start || footer_offset >= file_len - 8 {
            return Err(TaibaiError::Storage(
                "corrupt unique index footer offset".to_string(),
            ));
        }
        file.seek(SeekFrom::Start(footer_offset))?;
        let entry_count = read_file_u64(&mut file)? as usize;
        let block_size = read_file_u32(&mut file)? as usize;
        let block_count = read_file_u32(&mut file)? as usize;
        if block_size == 0 {
            return Err(TaibaiError::Storage(
                "corrupt unique index block size".to_string(),
            ));
        }
        // Each directory entry is at least 4+8+4+8+4 bytes plus a length-
        // prefixed first key (>= 4 bytes), so a count beyond the footer
        // region's capacity is corruption — without this bound a flipped
        // byte pre-allocates billions of entries (and later up to 4GB per
        // block) before any validation fails.
        let footer_span = (file_len - 8).saturating_sub(footer_offset);
        if block_count.saturating_mul(32) > footer_span as usize {
            return Err(TaibaiError::Storage(
                "corrupt unique index block count".to_string(),
            ));
        }
        let mut blocks = Vec::with_capacity(block_count);
        let mut expected_start = 0usize;
        for _ in 0..block_count {
            let first_key = read_file_bytes(&mut file)?;
            let start = read_file_u64(&mut file)? as usize;
            let len = read_file_u32(&mut file)? as usize;
            let data_offset = read_file_u64(&mut file)?;
            let data_len = read_file_u32(&mut file)?;
            if start != expected_start || len == 0 {
                return Err(TaibaiError::Storage(
                    "corrupt unique index block directory".to_string(),
                ));
            }
            expected_start = start + len;
            if data_offset >= file_len || data_len as u64 > file_len - data_offset {
                return Err(TaibaiError::Storage(
                    "corrupt unique index block data window".to_string(),
                ));
            }
            blocks.push(UniqueIndexBlockRef {
                first_key,
                start,
                len,
                data_offset,
                data_len,
            });
        }
        let path_count = read_file_u32(&mut file)? as usize;
        let mut paths = Vec::with_capacity(path_count);
        for _ in 0..path_count {
            paths.push(read_file_string(&mut file)?);
        }
        let epoch_flag = read_file_u8(&mut file)?;
        let epoch_value = read_file_u64(&mut file)?;
        let flush_epoch = (epoch_flag == 1).then_some(epoch_value);
        let watermark_count = read_file_u32(&mut file)? as usize;
        let mut segment_watermarks = HashMap::with_capacity(watermark_count);
        for _ in 0..watermark_count {
            let segment_path = read_file_string(&mut file)?;
            let row_count = read_file_u64(&mut file)?;
            segment_watermarks.insert(segment_path, row_count);
        }
        let total_entries: usize = blocks.iter().map(|block| block.len).sum();
        if total_entries != entry_count {
            return Err(TaibaiError::Storage(
                "corrupt unique index entry count".to_string(),
            ));
        }
        let footer_end = file_len - 8;
        let mut bloom = None;
        if file.stream_position()? < footer_end {
            let remaining = footer_end - file.stream_position()?;
            if remaining < 12 {
                return Err(TaibaiError::Storage(
                    "corrupt unique index bloom footer".to_string(),
                ));
            }
            let bit_count = read_file_u64(&mut file)? as usize;
            let byte_len = read_file_u32(&mut file)? as usize;
            let bytes_start = file.stream_position()?;
            if byte_len as u64 > footer_end - bytes_start {
                return Err(TaibaiError::Storage(
                    "corrupt unique index bloom filter".to_string(),
                ));
            }
            let mut bits = vec![0u8; byte_len];
            file.read_exact(&mut bits)?;
            if file.stream_position()? != footer_end {
                return Err(TaibaiError::Storage(
                    "corrupt unique index bloom footer".to_string(),
                ));
            }
            bloom = UniqueIndexBloom::from_parts(bit_count, bits)?;
        }
        Ok(Self {
            db,
            table,
            index_name,
            columns,
            entry_count,
            blocks,
            flush_epoch,
            segment_watermarks,
            paths,
            bloom,
            backing: BlockBacking::File {
                file: Mutex::new(file),
            },
            cache: Mutex::new(BlockCache::new(UNIQUE_INDEX_BLOCK_CACHE_BLOCKS)),
        })
    }

    #[cfg(test)]
    pub(super) fn has_bloom(&self) -> bool {
        self.bloom.is_some()
    }

    /// Wrap an already-decoded legacy snapshot: blocks are pre-built in the
    /// cache so lookups never touch disk. The memory cost matches the old
    /// fully-resident design and goes away once a compaction rewrites the
    /// file in the on-demand format.
    pub(super) fn from_decoded(data: UniqueIndexData) -> Self {
        let mut cache = BlockCache::new(UNIQUE_INDEX_BLOCK_CACHE_BLOCKS.max(data.blocks.len()));
        for (block_idx, block) in data.blocks.iter().enumerate() {
            let end = (block.start + block.len).min(data.encoded_keys.len());
            let entries = UniqueIndexBlockEntries {
                keys: data.encoded_keys[block.start..end].to_vec(),
                locations: data.entries[block.start..end]
                    .iter()
                    .map(|entry| entry.location.clone())
                    .collect(),
            };
            cache.put(block_idx, Arc::new(entries));
        }
        Self {
            db: data.db,
            table: data.table,
            index_name: data.index_name,
            columns: data.columns,
            entry_count: data.encoded_keys.len(),
            blocks: data
                .blocks
                .iter()
                .map(|block| UniqueIndexBlockRef {
                    first_key: block.first_key.clone(),
                    start: block.start,
                    len: block.len,
                    data_offset: 0,
                    data_len: 0,
                })
                .collect(),
            flush_epoch: data.flush_epoch,
            segment_watermarks: data.segment_watermarks,
            paths: Vec::new(),
            bloom: None,
            backing: BlockBacking::Memory,
            cache: Mutex::new(cache),
        }
    }

    /// Decoded entries of one block, loading it from disk on a cache miss.
    pub(super) fn block(&self, idx: usize) -> Result<Arc<UniqueIndexBlockEntries>> {
        if let Some(block) = self.cache.lock().unwrap().get(idx) {
            return Ok(block);
        }
        let block = self.load_block(idx)?;
        let mut cache = self.cache.lock().unwrap();
        // A concurrent load may have filled the slot; prefer the winner.
        if let Some(existing) = cache.get(idx) {
            return Ok(existing);
        }
        cache.put(idx, Arc::clone(&block));
        Ok(block)
    }

    fn load_block(&self, idx: usize) -> Result<Arc<UniqueIndexBlockEntries>> {
        let block_ref = self
            .blocks
            .get(idx)
            .ok_or_else(|| TaibaiError::Storage("unique index block out of range".to_string()))?;
        let BlockBacking::File { file } = &self.backing else {
            return Err(TaibaiError::Storage(
                "unique index memory-backed block missing from cache".to_string(),
            ));
        };
        use std::io::{Read, Seek, SeekFrom};
        // Short seek+read under the handle lock; loads are cache misses on a
        // 1024-block LRU, so contention is bounded and reads stay sequential.
        let mut file = file.lock().unwrap();
        file.seek(SeekFrom::Start(block_ref.data_offset))?;
        let mut bytes = vec![0u8; block_ref.data_len as usize];
        file.read_exact(&mut bytes)?;
        drop(file);
        Ok(Arc::new(decode_unique_index_block_run(
            &bytes,
            &block_ref.first_key,
            &self.paths,
        )?))
    }

    /// Row locations of every base entry whose encoded key equals `encoded`,
    /// walking forward across block boundaries while the run continues.
    /// Blocks are cut at fixed entry counts, so a run starts inside the last
    /// block whose first key is strictly below `encoded` (or at the head of
    /// the first block equal to it); one leading binary search plus the
    /// trailing equal-key blocks are all a lookup ever touches.
    pub(super) fn find_locations(&self, encoded: &[u8]) -> Result<Vec<UniqueRowLocation>> {
        let mut out = Vec::new();
        if self.blocks.is_empty() {
            return Ok(out);
        }
        if let Some(bloom) = &self.bloom {
            if !bloom.may_contain(encoded) {
                return Ok(out);
            }
        }
        // First block whose first key is >= encoded; the previous one may
        // still hold the run's head, so start there.
        let mut block_idx = self
            .blocks
            .partition_point(|block| block.first_key.as_slice() < encoded);
        if block_idx > 0 {
            block_idx -= 1;
        } else if self.blocks[0].first_key.as_slice() > encoded {
            // Every block starts strictly above the key.
            return Ok(out);
        }
        loop {
            let block = self.block(block_idx)?;
            let mut pos = block.keys.partition_point(|key| key.as_slice() < encoded);
            while pos < block.keys.len() && block.keys[pos].as_slice() == encoded {
                out.push(block.locations[pos].clone());
                pos += 1;
            }
            let next = block_idx + 1;
            if next < self.blocks.len() && self.blocks[next].first_key.as_slice() == encoded {
                block_idx = next;
            } else {
                return Ok(out);
            }
        }
    }

    /// Call `visit` for every location matching any key in `sorted_encoded_keys`
    /// (ascending, deduplicated). Keys beyond the layer's last key short-circuit
    /// the whole tail, and keys inside one block share a single block load, so
    /// multi-key probes do not pay a directory binary search and cache touch per
    /// key across every immutable layer. Stops and returns `Ok(true)` as soon as
    /// `visit` returns `Ok(true)`.
    pub(super) fn visit_matches_sorted<F>(
        &self,
        sorted_encoded_keys: &[Vec<u8>],
        mut visit: F,
    ) -> Result<bool>
    where
        F: FnMut(&[u8], &UniqueRowLocation) -> Result<bool>,
    {
        if self.blocks.is_empty() || sorted_encoded_keys.is_empty() {
            return Ok(false);
        }
        let candidates: Vec<&[u8]> = sorted_encoded_keys
            .iter()
            .map(Vec::as_slice)
            .filter(|key| {
                self.bloom
                    .as_ref()
                    .map_or(true, |bloom| bloom.may_contain(key))
            })
            .collect();
        if candidates.is_empty() {
            return Ok(false);
        }
        let last_block = self.block(self.blocks.len() - 1)?;
        let Some(last_key) = last_block.keys.last() else {
            return Ok(false);
        };
        let end = candidates.partition_point(|key| *key <= last_key.as_slice());
        if end == 0 {
            return Ok(false);
        }
        let first_key = self.blocks[0].first_key.as_slice();
        let start = candidates[..end].partition_point(|key| *key < first_key);
        if start >= end {
            return Ok(false);
        }
        let mut search_index = 0usize;
        let mut loaded_index = usize::MAX;
        let mut loaded_block: Option<Arc<UniqueIndexBlockEntries>> = None;
        for encoded in &candidates[start..end] {
            let encoded = *encoded;
            while search_index < self.blocks.len()
                && self.blocks[search_index].first_key.as_slice() < encoded
            {
                search_index += 1;
            }
            let mut block_idx = if search_index > 0 {
                search_index - 1
            } else if self.blocks[0].first_key.as_slice() > encoded {
                continue;
            } else {
                0
            };
            loop {
                if block_idx != loaded_index {
                    loaded_block = Some(self.block(block_idx)?);
                    loaded_index = block_idx;
                }
                let block = loaded_block.as_ref().unwrap();
                let mut pos = block.keys.partition_point(|key| key.as_slice() < encoded);
                while pos < block.keys.len() && block.keys[pos].as_slice() == encoded {
                    if visit(encoded, &block.locations[pos])? {
                        return Ok(true);
                    }
                    pos += 1;
                }
                let next = block_idx + 1;
                if next < self.blocks.len() && self.blocks[next].first_key.as_slice() == encoded {
                    block_idx = next;
                } else {
                    break;
                }
            }
        }
        Ok(false)
    }

    #[cfg(test)]
    pub(super) fn cached_block_count(&self) -> usize {
        self.cache.lock().unwrap().map.len()
    }
}
