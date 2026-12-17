//! Caller serializes prepare -> physical effects -> commit, including recovery.
//! Flat per-table files overlay the legacy aggregate until the first seed.
//! Thereafter CURRENT selects exactly one complete generation.
use crate::common::error::{Result, TaibaiError};
use crate::storage::manifest::{ManifestRecord, SegmentEntry, TableManifest};
use crate::storage::segment::meta::{atomic_replace, sync_parent_dir};
use std::collections::HashMap;
use std::fs;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

#[derive(Default)]
struct MirrorEntry {
    manifest: TableManifest,
    digest: Option<u32>,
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
    /// 是否需要校验（含同版本恢复）。
    pub applied: bool,
    pub added: Vec<SegmentEntry>,
    /// 退役段在镜像清单里的相对路径（镜像不认识的段跳过：bootstrap 播种或
    /// 从未送达，本地本来也没有文件可删）。
    pub retired: Vec<PathBuf>,
    pub deleted: Vec<DeleteEffect>,
}

type Key = (String, String);
struct MirrorState {
    dir: PathBuf,
    entries: HashMap<Key, MirrorEntry>,
}

#[derive(Default)]
struct Mirror {
    loaded: Option<MirrorState>,
    // A rename cannot be rolled back on a directory sync error. Retry the
    // barrier before trusting the newly visible disk image.
    pending_sync: Option<PathBuf>,
}
impl Mirror {
    fn finish_sync(&mut self) -> Result<()> {
        if let Some(path) = &self.pending_sync {
            sync_parent_dir(path)?;
            self.pending_sync = None;
        }
        Ok(())
    }
    fn load(&mut self, data_dir: &Path) -> Result<&mut MirrorState> {
        self.finish_sync()?;
        if self.loaded.is_none() {
            self.loaded = Some(load_state(data_dir)?);
        }
        Ok(self.loaded.as_mut().unwrap())
    }
    fn publish(&mut self, path: PathBuf, body: &str) -> Result<()> {
        replace_file(&path, body)?;
        self.pending_sync = Some(path);
        if let Err(err) = self.finish_sync() {
            self.loaded = None;
            return Err(err);
        }
        Ok(())
    }
}
type MirrorStates = HashMap<PathBuf, Arc<Mutex<Mirror>>>;
fn state() -> &'static Mutex<MirrorStates> {
    static STATE: OnceLock<Mutex<MirrorStates>> = OnceLock::new();
    STATE.get_or_init(Default::default)
}
fn mirror_for(data_dir: &Path) -> Arc<Mutex<Mirror>> {
    state()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry(data_dir.to_owned())
        .or_default()
        .clone()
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

fn corrupt(path: &Path) -> TaibaiError {
    TaibaiError::Storage(format!(
        "invalid replication manifest mirror: {}",
        path.display()
    ))
}
fn check_key(db: &str, table: &str) -> Result<()> {
    if [db, table]
        .iter()
        .any(|s| s.is_empty() || s.contains(['\t', '\n', '\r', '\0']))
    {
        return Err(TaibaiError::Storage(
            "invalid replication manifest table name".into(),
        ));
    }
    Ok(())
}
fn watermark(version: u64, digest: Option<u32>) -> MirrorEntry {
    let mut manifest = TableManifest::new();
    manifest.apply(&ManifestRecord::Snapshot {
        version,
        segments: Vec::new(),
    });
    MirrorEntry {
        manifest,
        digest,
        last: None,
    }
}

// The prefix prevents truncation from turning a checksummed entry into a
// legacy three-field watermark. A bootstrap has no record digest yet.
fn body(db: &str, table: &str, version: u64, digest: Option<u32>) -> String {
    let digest = digest.map_or_else(|| "-".to_owned(), |d| format!("{d:08x}"));
    let payload = format!("v2\t{version}\t{db}\t{table}\t{digest}");
    format!("{payload}\t{:08x}\n", crc32fast::hash(payload.as_bytes()))
}
fn parse_line(path: &Path, line: &str, legacy: bool) -> Result<(Key, MirrorEntry)> {
    let fields: Vec<_> = line.split('\t').collect();
    let (version, db, table, digest) = match fields.as_slice() {
        [v, db, table] if legacy => (*v, *db, *table, None),
        ["v2", v, db, table, d, _] => {
            let digest = match *d {
                "-" => None,
                s => Some(u32::from_str_radix(s, 16).map_err(|_| corrupt(path))?),
            };
            (*v, *db, *table, digest)
        }
        _ => return Err(corrupt(path)),
    };
    check_key(db, table)?;
    let v = version.parse::<u64>().map_err(|_| corrupt(path))?;
    if version != v.to_string()
        || (fields.len() == 6 && body(db, table, v, digest) != format!("{line}\n"))
    {
        return Err(corrupt(path));
    }
    Ok(((db.to_owned(), table.to_owned()), watermark(v, digest)))
}

// Only absence is optional. A dangling link or a directory in place of
// CURRENT must not silently resurrect the flat layout.
fn exists_as(path: &Path, directory: bool) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(m) if (directory && m.is_dir()) || (!directory && m.is_file()) => Ok(true),
        Ok(_) => Err(corrupt(path)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}
fn official_name(name: &str) -> bool {
    let Some((stem, crc)) = name.rsplit_once('-') else {
        return false;
    };
    stem.contains('-')
        && stem
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        && crc.len() == 8
        && crc.bytes().all(|b| b.is_ascii_hexdigit())
}
fn load_state(data_dir: &Path) -> Result<MirrorState> {
    let root = versions_dir(data_dir);
    let current = root.join("CURRENT");
    let mut entries = HashMap::new();
    let has_root = exists_as(&root, true)?;
    let flat = !has_root || !exists_as(&current, false)?;
    let dir = if flat {
        let path = versions_path(data_dir);
        if exists_as(&path, false)? {
            let raw = fs::read_to_string(&path)?;
            for line in raw.lines() {
                let (key, entry) = parse_line(&path, line, true)?;
                if line.starts_with("v2\t") || entries.insert(key, entry).is_some() {
                    return Err(corrupt(&path));
                }
            }
        }
        if !has_root {
            return Ok(MirrorState { dir: root, entries });
        }
        root
    } else {
        let raw = fs::read_to_string(&current)?;
        let name = raw.strip_suffix('\n').ok_or_else(|| corrupt(&current))?;
        let id = name
            .strip_prefix("gen-")
            .and_then(|s| uuid::Uuid::parse_str(s).ok())
            .ok_or_else(|| corrupt(&current))?;
        if name != format!("gen-{id}") {
            return Err(corrupt(&current));
        }
        let dir = root.join(name);
        if !exists_as(&dir, true)? {
            return Err(corrupt(&current));
        }
        dir
    };
    for item in fs::read_dir(&dir)? {
        let item = item?;
        let name = item.file_name();
        let Some(name) = name.to_str().filter(|n| official_name(n)) else {
            continue;
        };
        let path = item.path();
        if !item.file_type()?.is_file() {
            return Err(corrupt(&path));
        }
        let raw = fs::read_to_string(&path)?;
        let line = raw.strip_suffix('\n').ok_or_else(|| corrupt(&path))?;
        let (key, entry) = parse_line(&path, line, flat)?;
        if name != entry_file_name(&key.0, &key.1)
            || entries
                .get(&key)
                .is_some_and(|old| old.manifest.version() > entry.manifest.version())
        {
            return Err(corrupt(&path));
        }
        entries.insert(key, entry);
    }
    Ok(MirrorState { dir, entries })
}
fn ensure_root(root: &Path) -> Result<()> {
    fs::create_dir_all(root)?;
    sync_parent_dir(root.parent().unwrap())?;
    sync_parent_dir(root)
}

// Caller syncs the directory once all staged files have been renamed.
fn replace_file(path: &Path, body: &str) -> Result<()> {
    let tmp = path.with_extension("tmp");
    match fs::remove_file(&tmp) {
        Ok(()) => (),
        Err(e) if e.kind() == ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    {
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp)?;
        file.write_all(body.as_bytes())?;
        file.sync_all()?;
    }
    atomic_replace(&tmp, path)
}

impl MirrorState {
    fn validate(
        &self,
        key: &Key,
        record: &ManifestRecord,
        digest: u32,
    ) -> Result<std::cmp::Ordering> {
        use std::cmp::Ordering::*;
        let (db, table) = key;
        check_key(db, table)?;
        let current = self.entries.get(key).map_or(0, |e| e.manifest.version());
        let order = record.version().cmp(&current);
        match order {
            Equal
                if self.entries.get(key).is_some_and(|e| {
                    e.digest.is_some_and(|d| d != digest)
                        || e.last.as_ref().is_some_and(|r| r != record)
                }) =>
            {
                Err(TaibaiError::Storage(format!(
                    "replication manifest conflict for {db}.{table}: version {} applied twice with different contents",
                    record.version()
                )))
            }
            Greater if record.version() != current + 1 => Err(TaibaiError::Storage(format!(
                "replication manifest gap for {db}.{table}: have version {current}, received {}; the standby must be re-bootstrapped",
                record.version()
            ))),
            _ => Ok(order),
        }
    }
}

/// Equal-version recovery rebuilds additions and deletions for physical checks.
pub(crate) fn prepare(
    data_dir: &Path,
    db: &str,
    table: &str,
    record: &ManifestRecord,
    digest: u32,
) -> Result<CommitEffects> {
    let mirror = mirror_for(data_dir);
    let mut guard = mirror.lock().unwrap_or_else(|e| e.into_inner());
    let state = guard.load(data_dir)?;
    let key = (db.to_owned(), table.to_owned());
    let order = state.validate(&key, record, digest)?;
    let mut effects = CommitEffects {
        applied: !order.is_lt(),
        added: Vec::new(),
        retired: Vec::new(),
        deleted: Vec::new(),
    };
    if order.is_lt() {
        return Ok(effects);
    }
    if let ManifestRecord::Commit {
        added,
        retired,
        deleted,
        ..
    } = record
    {
        let entry = state.entries.get(&key);
        let path = |id: &uuid::Uuid| {
            entry
                .and_then(|e| e.manifest.get(id))
                .map(|s| s.path.clone())
        };
        effects.added = added.iter().map(|a| a.entry.clone()).collect();
        if order.is_gt() {
            effects.retired = retired.iter().filter_map(path).collect()
        }
        effects.deleted = deleted
            .iter()
            .map(|d| DeleteEffect {
                id: d.id,
                deleted: d.deleted,
                path: path(&d.id),
            })
            .collect();
    }
    Ok(effects)
}

pub(crate) fn commit(
    data_dir: &Path,
    db: &str,
    table: &str,
    record: &ManifestRecord,
    digest: u32,
) -> Result<()> {
    let mirror = mirror_for(data_dir);
    let mut guard = mirror.lock().unwrap_or_else(|e| e.into_inner());
    {
        let state = guard.load(data_dir)?;
        let key = (db.to_owned(), table.to_owned());
        let order = state.validate(&key, record, digest)?;
        if order.is_lt() {
            return Ok(());
        }
        let needs_write = order.is_gt() || state.entries.get(&key).and_then(|e| e.digest).is_none();
        if needs_write {
            let path = state.dir.join(entry_file_name(db, table));
            if !state.entries.contains_key(&key) && exists_as(&path, false)? {
                return Err(corrupt(&path));
            }
            let flat_dir = state.dir == versions_dir(data_dir);
            if flat_dir { ensure_root(&state.dir)?; }
            guard.publish(path, &body(db, table, record.version(), Some(digest)))?;
        }
    }
    let entry = guard.loaded.as_mut().unwrap().entries.entry((db.to_owned(), table.to_owned())).or_default();
    if entry.manifest.version() < record.version() || entry.last.is_none() {
        entry.manifest.apply(record);
        entry.digest = Some(digest);
        entry.last = Some(record.clone());
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn apply_record(
    data_dir: &Path,
    db: &str,
    table: &str,
    record: &ManifestRecord,
) -> Result<CommitEffects> {
    let digest = crc32fast::hash(&crate::storage::manifest::log::encode(record));
    let effects = prepare(data_dir, db, table, record, digest)?;
    commit(data_dir, db, table, record, digest)?;
    Ok(effects)
}

/// Bootstrap writes an immutable generation, then atomically switches CURRENT.
pub(crate) fn seed(data_dir: &Path, entries: &[(String, String, u64)]) -> Result<()> {
    let mirror = mirror_for(data_dir);
    let mut guard = mirror.lock().unwrap_or_else(|e| e.into_inner());
    guard.finish_sync()?;
    let root = versions_dir(data_dir);
    ensure_root(&root)?;
    let name = format!("gen-{}", uuid::Uuid::new_v4());
    let dir = root.join(&name);
    fs::create_dir(&dir)?;
    let mut fresh = MirrorState {
        dir: dir.clone(),
        entries: HashMap::new(),
    };
    for (db, table, version) in entries {
        check_key(db, table)?;
        let path = dir.join(entry_file_name(db, table));
        replace_file(&path, &body(db, table, *version, None))?;
        fresh
            .entries
            .insert((db.clone(), table.clone()), watermark(*version, None));
    }
    sync_parent_dir(&dir.join("entry"))?;
    sync_parent_dir(&dir)?;
    guard.publish(root.join("CURRENT"), &format!("{name}\n"))?;
    guard.loaded = Some(fresh);
    Ok(())
}

#[doc(hidden)]
pub fn version(db: &str, table: &str) -> Option<u64> {
    let mirrors: Vec<_> = state()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .values()
        .cloned()
        .collect();
    let key = (db.to_owned(), table.to_owned());
    mirrors.into_iter().find_map(|m| {
        m.lock()
            .unwrap_or_else(|e| e.into_inner())
            .loaded
            .as_ref()?
            .entries
            .get(&key)
            .map(|e| e.manifest.version())
    })
}
#[doc(hidden)]
pub fn reset() {
    state().lock().unwrap_or_else(|e| e.into_inner()).clear();
}
#[doc(hidden)]
pub fn persisted_version(data_dir: &Path, db: &str, table: &str) -> Option<u64> {
    load_state(data_dir)
        .ok()?
        .entries
        .get(&(db.to_owned(), table.to_owned()))
        .map(|e| e.manifest.version())
}

#[cfg(test)]
mod tests {
    use super::*;

    // `reset` clears the process-global mirror state, so tests that simulate
    // restart must not run concurrently with each other.
    static MIRROR_TEST_LOCK: Mutex<()> = Mutex::new(());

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
        let _lock = MIRROR_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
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

    #[test]
    fn strict_load_rejects_corrupt_official_files_and_current() {
        let _lock = MIRROR_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        reset();
        let versions = versions_dir(dir.path());
        fs::create_dir_all(&versions).unwrap();
        fs::write(versions.join("db-table-00000000"), b"torn\n").unwrap();
        assert!(prepare(dir.path(), "db", "table", &commit(1), 7).is_err());
        reset();
        fs::remove_file(versions.join("db-table-00000000")).unwrap();
        fs::write(versions.join("CURRENT"), b"gen-not-a-uuid\n").unwrap();
        assert!(prepare(dir.path(), "db", "table", &commit(1), 7).is_err());
        reset();
    }

    #[test]
    fn prepare_recovers_effects_and_commit_rejects_digest_conflicts() {
        let _lock = MIRROR_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        reset();
        let id = uuid::Uuid::new_v4();
        let record = ManifestRecord::Commit {
            version: 1,
            added: vec![crate::storage::manifest::SegmentAddition {
                entry: SegmentEntry {
                    id,
                    path: PathBuf::from("seg.dat"),
                    partition: String::new(),
                    rows: 3,
                    deleted: 0,
                },
            }],
            retired: Vec::new(),
            deleted: Vec::new(),
        };
        prepare(dir.path(), "db", "table", &record, 11).unwrap();
        // Physical work was performed; restart before commit and recovery
        // prepare must request it again without advancing the watermark.
        reset();
        let recovered = prepare(dir.path(), "db", "table", &record, 11).unwrap();
        assert!(recovered.applied);
        assert_eq!(recovered.added.len(), 1);
        super::commit(dir.path(), "db", "table", &record, 11).unwrap();
        assert!(super::commit(dir.path(), "db", "table", &record, 12).is_err());
        reset();
    }

    #[test]
    fn seed_switches_generation_without_mutating_previous_generation() {
        let _lock = MIRROR_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        reset();
        seed(dir.path(), &[("db".into(), "t".into(), 4)]).unwrap();
        let first = fs::read_to_string(versions_dir(dir.path()).join("CURRENT")).unwrap();
        seed(dir.path(), &[("db".into(), "t".into(), 9)]).unwrap();
        let second = fs::read_to_string(versions_dir(dir.path()).join("CURRENT")).unwrap();
        assert_ne!(first, second);
        assert_eq!(persisted_version(dir.path(), "db", "t"), Some(9));
        reset();
    }
}
