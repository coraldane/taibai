use std::path::{Path, PathBuf};

use crate::common::error::Result;
use crate::storage::partition::partition::parse_partition_key;

pub fn discover_segments(table_dir: &Path) -> Result<Vec<PathBuf>> {
    super::snapshot::with_directory(table_dir, |_| discover_segments_unlocked(table_dir))
}

pub(crate) fn discover_segments_unlocked(table_dir: &Path) -> Result<Vec<PathBuf>> {
    if !table_dir.exists() {
        return Ok(Vec::new());
    }

    let mut files = Vec::new();
    let mut retired = std::collections::HashSet::new();
    for entry in std::fs::read_dir(table_dir)? {
        let entry = entry?;
        let path = entry.path();
        if let Some(name) = path.file_name().and_then(|name| name.to_str()) {
            if name.ends_with(".retire.corrupt") || name.ends_with(".replace.corrupt") {
                return Err(crate::common::error::TaibaiError::Storage(format!(
                    "unresolved corrupt segment retirement journal: {}",
                    path.display()
                )));
            }
            let committed = name.ends_with(".retire")
                || name
                    .strip_suffix(".replace")
                    .is_some_and(|final_name| table_dir.join(final_name).exists());
            if committed {
                let old = crate::storage::segment_manager::read_replace_journal(&path).ok_or_else(
                    || {
                        crate::common::error::TaibaiError::Storage(format!(
                            "unreadable segment retirement journal: {}",
                            path.display()
                        ))
                    },
                )?;
                retired.extend(
                    old.into_iter()
                        .filter_map(|p| p.file_name().map(|n| n.to_os_string())),
                );
            }
            if is_segment_filename(name) {
                files.push(path);
            }
        }
    }
    files.retain(|path| !path.file_name().is_some_and(|name| retired.contains(name)));
    files.sort();
    Ok(files)
}

pub fn is_segment_filename(name: &str) -> bool {
    is_regular_segment_filename(name) || parse_partition_key(name).is_some()
}

pub fn is_regular_segment_filename(name: &str) -> bool {
    parse_regular_seq(name).is_some()
}

pub fn regular_segment_filename(seq: u32) -> String {
    format!("seg_{:05}.dat", seq)
}

pub fn partition_segment_filename(partition_key: &str, seq: u32) -> String {
    format!("p{}_{:04}.dat", partition_key, seq)
}

pub fn next_segment_path_by_scan(table_dir: &Path, partition_key: Option<&str>) -> Result<PathBuf> {
    let next_seq = max_segment_seq_by_scan(table_dir, partition_key)?
        .max(segment_seq_hwm(table_dir, partition_key))
        + 1;
    bump_segment_seq_hwm(table_dir, partition_key, next_seq)?;
    Ok(match partition_key {
        Some(key) => table_dir.join(partition_segment_filename(key, next_seq)),
        None => table_dir.join(regular_segment_filename(next_seq)),
    })
}

/// Highest segment sequence ever allocated in `table_dir`, kept across the
/// deletion of the files that used it. A segment path is the identity of
/// every unique-index location that names it, so a sequence freed by
/// compaction (an all-dropped cleanup, a rewrite that retires its inputs)
/// must never be handed out again: reusing `seg_00007.dat` would make stale
/// index entries pass liveness checks against an unrelated incarnation.
/// The directory scan only sees live names; this marker also remembers the
/// ones whose files are gone. Each namespace (regular segments and every
/// partition) keeps its own marker so partition sequences stay independent.
const SEQ_HWM_FILE: &str = ".segment-seq.hwm";

static SEQ_HWM_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Marker path for one namespace. Partition keys are user strings; encode
/// them byte-wise (percent-style) so the marker name is always a safe,
/// stable file name. Very long keys are truncated with an FNV-1a suffix;
/// even a theoretical collision only makes an allocator skip sequences,
/// which is safe.
fn segment_seq_hwm_path(table_dir: &Path, partition_key: Option<&str>) -> PathBuf {
    let Some(key) = partition_key else {
        return table_dir.join(SEQ_HWM_FILE);
    };
    let mut encoded = String::new();
    for byte in key.as_bytes() {
        if byte.is_ascii_alphanumeric() || *byte == b'_' || *byte == b'-' {
            encoded.push(*byte as char);
        } else {
            encoded.push_str(&format!("%{:02X}", byte));
        }
    }
    if encoded.len() > 96 {
        encoded.truncate(96);
        let mut hash = 0xcbf2_9ce4_8422_2325u64;
        for byte in key.as_bytes() {
            hash ^= *byte as u64;
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        encoded.push_str(&format!("-{:016x}", hash));
    }
    table_dir.join(format!("{}.{}", SEQ_HWM_FILE, encoded))
}

pub(crate) fn segment_seq_hwm(table_dir: &Path, partition_key: Option<&str>) -> u32 {
    std::fs::read_to_string(segment_seq_hwm_path(table_dir, partition_key))
        .ok()
        .and_then(|text| text.trim().parse::<u32>().ok())
        .unwrap_or(0)
}

/// Raise the high-water mark to `seq`. The marker is only ever raised: two
/// allocators can race, and a stale read must not lower it. Losing the write
/// to a crash is harmless — any segment that outlives the crash is still on
/// disk and covered by the directory scan.
pub(crate) fn bump_segment_seq_hwm(
    table_dir: &Path,
    partition_key: Option<&str>,
    seq: u32,
) -> Result<()> {
    let _guard = SEQ_HWM_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if seq <= segment_seq_hwm(table_dir, partition_key) {
        return Ok(());
    }
    std::fs::create_dir_all(table_dir)?;
    let path = segment_seq_hwm_path(table_dir, partition_key);
    let tmp = table_dir.join(format!(
        "{}.{}.tmp",
        SEQ_HWM_FILE,
        uuid::Uuid::new_v4()
    ));
    std::fs::write(&tmp, seq.to_string())?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Highest segment sequence currently present in `table_dir` for the given
/// namespace (regular or one partition). 0 when none exist. This is the
/// on-disk source of truth that the in-process counters must never fall
/// behind — a counter below this value hands out a path that already holds a
/// compaction replacement segment.
pub fn max_segment_seq_by_scan(table_dir: &Path, partition_key: Option<&str>) -> Result<u32> {
    let mut max_seq = 0u32;
    for name in allocated_segment_names(table_dir)? {
        let seq = match partition_key {
            Some(key) => parse_partition_seq(&name, key),
            None => parse_regular_seq(&name),
        };
        if let Some(seq) = seq {
            max_seq = max_seq.max(seq);
        }
    }
    Ok(max_seq)
}

/// Retirement journals reserve every old sequence until cleanup finishes.
/// Otherwise restart could reuse a deleted old name still present in a
/// partially completed journal and later hide/delete the new incarnation.
pub(crate) fn allocated_segment_names(table_dir: &Path) -> Result<Vec<String>> {
    let mut names = Vec::new();
    if table_dir.exists() {
        for entry in std::fs::read_dir(table_dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.ends_with(".retire") || name.ends_with(".replace") {
                if let Some(paths) =
                    crate::storage::segment_manager::read_replace_journal(&entry.path())
                {
                    names.extend(paths.iter().filter_map(|path| {
                        path.file_name()
                            .map(|name| name.to_string_lossy().into_owned())
                    }));
                }
            }
            names.push(name);
        }
    }
    Ok(names)
}

pub fn replacement_tmp_path(final_path: &Path, suffix: &str) -> PathBuf {
    let file_name = final_path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "segment.dat".to_string());
    final_path.with_file_name(format!("{}.{}.{}", file_name, uuid::Uuid::new_v4(), suffix))
}

pub fn parse_regular_seq(name: &str) -> Option<u32> {
    let seq = name.strip_prefix("seg_")?.strip_suffix(".dat")?;
    seq.parse().ok()
}

pub fn parse_segment_seq(name: &str) -> Option<u32> {
    parse_regular_seq(name).or_else(|| {
        let partition_key = parse_partition_key(name)?;
        parse_partition_seq(name, &partition_key)
    })
}

pub fn parse_partition_seq(name: &str, partition_key: &str) -> Option<u32> {
    let prefix = format!("p{}_", partition_key);
    let seq = name.strip_prefix(&prefix)?.strip_suffix(".dat")?;
    seq.parse().ok()
}

#[cfg(test)]
#[path = "store_test.rs"]
mod tests;
