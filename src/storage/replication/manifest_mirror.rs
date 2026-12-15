//! Standby-side manifest-version mirror (step 6 migration, shadow phase).
//!
//! The primary mirrors every manifest commit as a
//! [`crate::storage::replication::ReplicationEvent::ManifestCommit`]. The
//! standby validates the stream against its own per-table copy: versions must
//! advance by exactly one per table, a stale version is an idempotent replay,
//! and the same version carrying different contents means the two sides have
//! diverged. Structural data still flows through the R1 events in this phase;
//! the mirror exists so both sides can prove they applied the same commit
//! sequence (acceptance: primary and standby agree on every table's
//! manifest version).
//!
//! Versions persist under `<data>/wal/replication_manifest_versions.d/`, one
//! small `version<TAB>db<TAB>table` file per table (fsync + rename per
//! commit), so a commit only pays I/O for the table it touched instead of
//! rewriting one aggregate file for every table. The legacy aggregate file
//! `<data>/wal/replication_manifest_versions` is still read on load for
//! migration and removed by the next full persist.
//! Losing them would make a restarting standby flag every in-flight commit as
//! a gap, so they are persisted exactly like the applied-seq watermark.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use crate::common::error::{Result, TaibaiError};
use crate::storage::manifest::{ManifestRecord, SegmentEntry, TableManifest};

struct MirrorEntry {
    manifest: TableManifest,
    /// Last applied record, kept only to detect equal-version divergence.
    last: Option<ManifestRecord>,
}

/// 一条删除数提交在本机对应的物理事实：段 ID、目标删除数、以及镜像清单里
/// 该段的相对路径（镜像不知道这个段时为空）。
#[derive(Debug)]
pub(crate) struct DeleteEffect {
    pub id: uuid::Uuid,
    pub deleted: u64,
    pub path: Option<PathBuf>,
}

/// 一次新应用的提交向备机断言的事实。备机把它们与本机文件对账：这正是
/// 「清单提交驱动复制」的验证面——提交序列一致不够，物理状态也必须一致。
#[derive(Debug)]
pub(crate) struct CommitEffects {
    /// 这条记录是否真的被应用（旧版本幂等重放不产生效果）。
    pub applied: bool,
    pub added: Vec<SegmentEntry>,
    /// 退役段在镜像清单里的相对路径（镜像不认识的段跳过：bootstrap 播种或
    /// 从未送达，本地本来也没有文件可删）。
    pub retired: Vec<PathBuf>,
    pub deleted: Vec<DeleteEffect>,
}

struct MirrorState {
    /// Legacy aggregate version file: read on load, deleted by the next full
    /// persist once the per-table files own the data.
    path: PathBuf,
    /// Per-table version directory, one small file per table.
    dir: PathBuf,
    loaded: bool,
    entries: HashMap<(String, String), MirrorEntry>,
}

/// 每个数据目录一份镜像状态：同进程托管多个备机（测试场景/嵌入式）时互不
/// 串台，与主库清单出口按数据目录登记的做法一致。
type MirrorStates = HashMap<PathBuf, MirrorState>;

fn state() -> &'static Mutex<MirrorStates> {
    static STATE: OnceLock<Mutex<MirrorStates>> = OnceLock::new();
    STATE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn mirror_for<'a>(states: &'a mut MirrorStates, data_dir: &Path) -> &'a mut MirrorState {
    states.entry(data_dir.to_path_buf()).or_insert_with(|| MirrorState {
        path: versions_path(data_dir),
        dir: versions_dir(data_dir),
        loaded: false,
        entries: HashMap::new(),
    })
}

fn versions_path(data_dir: &Path) -> PathBuf {
    data_dir.join("wal").join("replication_manifest_versions")
}

fn versions_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("wal").join("replication_manifest_versions.d")
}

fn sanitize_component(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    out
}

/// Sanitized names can collide (`a/b` and `a b` both map to `a_b`), so the
/// file name carries a checksum of the exact pair; the body carries the pair
/// itself and load only accepts an exact match.
fn entry_file_name(db: &str, table: &str) -> String {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(db.as_bytes());
    hasher.update(&[0]);
    hasher.update(table.as_bytes());
    format!(
        "{}-{}-{:08x}",
        sanitize_component(db),
        sanitize_component(table),
        hasher.finalize()
    )
}

fn parse_version_line(line: &str) -> Option<(u64, String, String)> {
    let mut fields = line.split('\t');
    let (version, db, table) = (fields.next()?, fields.next()?, fields.next()?);
    Some((version.parse().ok()?, db.to_string(), table.to_string()))
}

fn load_entry(state: &mut MirrorState, version: u64, db: &str, table: &str) {
    let mut manifest = TableManifest::new();
    manifest.apply(&ManifestRecord::Snapshot {
        version,
        segments: Vec::new(),
    });
    state.entries.insert(
        (db.to_string(), table.to_string()),
        MirrorEntry {
            manifest,
            last: None,
        },
    );
}

fn ensure_loaded(state: &mut MirrorState) {
    if state.loaded {
        return;
    }
    state.loaded = true;
    // Migration: the legacy aggregate file seeds versions; the per-table
    // files written by this version override it below.
    if let Ok(raw) = std::fs::read_to_string(&state.path) {
        for line in raw.lines() {
            if let Some((version, db, table)) = parse_version_line(line) {
                load_entry(state, version, &db, &table);
            }
        }
    }
    let Ok(files) = std::fs::read_dir(&state.dir) else {
        return;
    };
    for file in files.flatten() {
        let Ok(raw) = std::fs::read_to_string(file.path()) else {
            continue;
        };
        let Some(line) = raw.lines().next() else {
            continue;
        };
        if let Some((version, db, table)) = parse_version_line(line) {
            load_entry(state, version, &db, &table);
        }
    }
}

fn write_version_file(dir: &Path, db: &str, table: &str, version: u64) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    let path = dir.join(entry_file_name(db, table));
    let tmp = path.with_extension("tmp");
    let body = format!("{version}\t{db}\t{table}\n");
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(body.as_bytes())?;
        file.sync_all()?;
    }
    crate::storage::segment::meta::atomic_replace(&tmp, &path)?;
    Ok(())
}

/// Full rewrite: one file per mirrored table, stale files and the legacy
/// aggregate removed so a restart loads exactly these versions. Used by
/// bootstrap seeding, which replaces the whole mirror.
fn persist(state: &MirrorState) -> Result<()> {
    let mut keep = std::collections::HashSet::new();
    for ((db, table), entry) in &state.entries {
        write_version_file(&state.dir, db, table, entry.manifest.version())?;
        keep.insert(state.dir.join(entry_file_name(db, table)));
    }
    if let Ok(files) = std::fs::read_dir(&state.dir) {
        for file in files.flatten() {
            if !keep.contains(&file.path()) {
                let _ = std::fs::remove_file(file.path());
            }
        }
    }
    if state.path.exists() {
        let _ = std::fs::remove_file(&state.path);
    }
    Ok(())
}

/// Persist only the table a commit touched: the standby's commit hot path
/// pays one small fsync instead of rewriting every table's line.
fn persist_entry(state: &MirrorState, key: &(String, String)) -> Result<()> {
    let (db, table) = key;
    let version = state
        .entries
        .get(key)
        .map(|entry| entry.manifest.version())
        .ok_or_else(|| TaibaiError::Internal("mirror entry missing at persist".into()))?;
    write_version_file(&state.dir, db, table, version)
}

/// Apply one mirrored manifest record for `(db, table)`.
///
/// A stale version is an idempotent replay (`applied: false`, no effects).
/// A newly applied commit reports its added segments with their mirror paths,
/// the paths the mirror held for retired segment ids, and each delete-count
/// change with the path the mirror already had for that segment id (absent
/// when this mirror never saw the segment, e.g. it was seeded by bootstrap
/// before the mirror started).
pub(crate) fn apply_record(
    data_dir: &Path,
    db: &str,
    table: &str,
    record: &ManifestRecord,
) -> Result<CommitEffects> {
    let version = record.version();
    let mut guard = state().lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let state = mirror_for(&mut guard, data_dir);
    ensure_loaded(state);
    let key = (db.to_string(), table.to_string());
    let entry = state
        .entries
        .entry((db.to_string(), table.to_string()))
        .or_insert_with(|| MirrorEntry {
        manifest: TableManifest::new(),
        last: None,
    });
    let current = entry.manifest.version();
    if version <= current {
        // Replay after a standby crash: the same version is idempotent, but
        // different contents under one version mean the streams diverged.
        if version == current {
            if let Some(last) = entry.last.as_ref() {
                if last.version() == version && last != record {
                    return Err(TaibaiError::Storage(format!(
                        "replication manifest conflict for {db}.{table}: \
                         version {version} applied twice with different contents"
                    )));
                }
            }
        }
        return Ok(CommitEffects {
            applied: false,
            added: Vec::new(),
            retired: Vec::new(),
            deleted: Vec::new(),
        });
    }
    if version != current + 1 {
        return Err(TaibaiError::Storage(format!(
            "replication manifest gap for {db}.{table}: have version {current}, \
             received {version}; the standby must be re-bootstrapped"
        )));
    }
    let effects = match record {
        ManifestRecord::Commit {
            added,
            retired,
            deleted,
            ..
        } => CommitEffects {
            applied: true,
            added: added.iter().map(|addition| addition.entry.clone()).collect(),
            retired: retired
                .iter()
                .filter_map(|id| entry.manifest.get(id).map(|known| known.path.clone()))
                .collect(),
            deleted: deleted
                .iter()
                .map(|change| DeleteEffect {
                    id: change.id,
                    deleted: change.deleted,
                    path: entry
                        .manifest
                        .get(&change.id)
                        .map(|known| known.path.clone()),
                })
                .collect(),
        },
        ManifestRecord::Snapshot { .. } => CommitEffects {
            applied: true,
            added: Vec::new(),
            retired: Vec::new(),
            deleted: Vec::new(),
        },
    };
    entry.manifest.apply(record);
    entry.last = Some(record.clone());
    persist_entry(state, &key)?;
    Ok(effects)
}

/// Reset the mirror to a bootstrap cut: drop every entry, then seed one
/// per-table version so the first post-cut commit (version + 1) continues
/// instead of failing as a gap. Segment lists are not part of the seed —
/// after a restart they are empty anyway (only versions persist), which the
/// retire/delete effect lookups already tolerate.
pub(crate) fn seed(data_dir: &Path, entries: &[(String, String, u64)]) -> Result<()> {
    let mut fresh = MirrorState {
        path: versions_path(data_dir),
        dir: versions_dir(data_dir),
        loaded: true,
        entries: HashMap::new(),
    };
    for (db, table, version) in entries {
        let mut manifest = TableManifest::new();
        manifest.apply(&ManifestRecord::Snapshot {
            version: *version,
            segments: Vec::new(),
        });
        fresh.entries.insert(
            (db.clone(), table.clone()),
            MirrorEntry {
                manifest,
                last: None,
            },
        );
    }
    persist(&fresh)?;
    let mut guard = state().lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.insert(data_dir.to_path_buf(), fresh);
    Ok(())
}

#[doc(hidden)]
pub fn version(db: &str, table: &str) -> Option<u64> {
    let guard = state().lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    for state in guard.values() {
        if let Some(entry) = state
            .entries
            .get(&(db.to_string(), table.to_string()))
        {
            return Some(entry.manifest.version());
        }
    }
    None
}

#[doc(hidden)]
pub fn reset() {
    let mut guard = state().lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.clear();
}

/// The persisted mirror version for `(db, table)`: the per-table file wins
/// over the legacy aggregate line. Standalone readers (tests, tooling) use
/// this instead of parsing the version files themselves.
#[doc(hidden)]
pub fn persisted_version(data_dir: &Path, db: &str, table: &str) -> Option<u64> {
    let mut found = None;
    if let Ok(raw) = std::fs::read_to_string(versions_path(data_dir)) {
        for line in raw.lines() {
            if let Some((version, line_db, line_table)) = parse_version_line(line) {
                if line_db == db && line_table == table {
                    found = Some(version);
                }
            }
        }
    }
    let path = versions_dir(data_dir).join(entry_file_name(db, table));
    if let Ok(raw) = std::fs::read_to_string(path) {
        if let Some(line) = raw.lines().next() {
            if let Some((version, line_db, line_table)) = parse_version_line(line) {
                if line_db == db && line_table == table {
                    found = Some(version);
                }
            }
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    fn commit(version: u64) -> ManifestRecord {
        ManifestRecord::Commit {
            version,
            added: Vec::new(),
            retired: Vec::new(),
            deleted: Vec::new(),
        }
    }

    /// One test covers the whole lifecycle: the mirror state is
    /// process-global, so parallel tests would clear each other.
    #[test]
    fn mirror_enforces_continuity_idempotence_conflicts_and_persistence() {
        let dir = tempfile::tempdir().unwrap();
        reset();

        apply_record(dir.path(), "main", "mirror_t", &commit(1)).unwrap();
        assert_eq!(version("main", "mirror_t"), Some(1));

        // Effects: an added segment is reported with its mirror path; a delete
        // change reports the path the mirror already holds for that id.
        let id = uuid::Uuid::new_v4();
        let added_commit = ManifestRecord::Commit {
            version: 2,
            added: vec![crate::storage::manifest::SegmentAddition {
                entry: SegmentEntry {
                    id,
                    path: PathBuf::from("seg_00002.dat"),
                    partition: String::new(),
                    rows: 10,
                    deleted: 0,
                },
            }],
            retired: Vec::new(),
            deleted: Vec::new(),
        };
        let effects = apply_record(dir.path(), "main", "mirror_t", &added_commit).unwrap();
        assert!(effects.applied);
        assert_eq!(effects.added.len(), 1);
        assert_eq!(effects.added[0].id, id);

        let effects = apply_record(
            dir.path(),
            "main",
            "mirror_t",
            &ManifestRecord::Commit {
                version: 3,
                added: Vec::new(),
                retired: Vec::new(),
                deleted: vec![crate::storage::manifest::SegmentDeletion { id, deleted: 4 }],
            },
        )
        .unwrap();
        assert!(effects.applied);
        assert_eq!(effects.deleted.len(), 1);
        assert_eq!(effects.deleted[0].deleted, 4);
        assert_eq!(
            effects.deleted[0].path.as_deref(),
            Some(Path::new("seg_00002.dat"))
        );

        // Replaying an already-applied version yields no effects.
        let replay = apply_record(dir.path(), "main", "mirror_t", &added_commit).unwrap();
        assert!(!replay.applied);
        assert!(replay.added.is_empty());
        assert!(replay.retired.is_empty());
        assert!(replay.deleted.is_empty());
        assert_eq!(version("main", "mirror_t"), Some(3));

        // A retirement reports the path the mirror held for that id.
        let effects = apply_record(
            dir.path(),
            "main",
            "mirror_t",
            &ManifestRecord::Commit {
                version: 4,
                added: Vec::new(),
                retired: vec![id],
                deleted: Vec::new(),
            },
        )
        .unwrap();
        assert!(effects.applied);
        assert_eq!(effects.retired, vec![PathBuf::from("seg_00002.dat")]);

        // Gap -> hard error (re-bootstrap required).
        let gap = apply_record(dir.path(), "main", "mirror_t", &commit(6)).unwrap_err();
        assert!(gap.to_string().contains("gap"), "unexpected error: {gap}");

        // Same version, different contents -> divergence.
        let conflicting = ManifestRecord::Commit {
            version: 4,
            added: Vec::new(),
            retired: vec![uuid::Uuid::new_v4()],
            deleted: Vec::new(),
        };
        let conflict = apply_record(dir.path(), "main", "mirror_t", &conflicting).unwrap_err();
        assert!(
            conflict.to_string().contains("conflict"),
            "unexpected error: {conflict}"
        );

        // Simulated restart: memory cleared, versions reload from disk, so a
        // post-restart event continues at 5 instead of failing as a gap.
        reset();
        assert_eq!(version("main", "mirror_t"), None);
        let continue_from = apply_record(dir.path(), "main", "mirror_t", &commit(5)).unwrap();
        assert!(continue_from.applied);
        assert_eq!(version("main", "mirror_t"), Some(5));

        // Tables are independent: another table starts at zero.
        let other_gap = apply_record(dir.path(), "main", "other_t", &commit(5)).unwrap_err();
        assert!(other_gap.to_string().contains("gap"));
        reset();
    }
}
