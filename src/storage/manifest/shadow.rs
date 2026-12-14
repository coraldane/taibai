//! 影子清单记录器：把「已封存段集合」与「删除数」的变化记进提交日志。
//!
//! 这一段还是旁路：目录发现仍是一切读写的依据，清单只是跟着求差、记一笔。
//!
//! 两个入口：
//! - [`sync`]：每次结构变化（封存、压缩替换、退役、尾段落盘）后调用，比对
//!   「当前已封存段身份」与清单：目录有、清单没有的记 `added`（连同该段此刻的
//!   物理行数与删除数），清单有、目录没有的记 `retired`。
//! - [`record_deleted`]：每条删除语句发布删除向量后调用，把变化段的删除数目标值
//!   记进 `deleted`，与段集合无关，只有落在清单里（已封存）的段才记。
//!
//! 删除数为什么单独记、而不跟 `added` 一起在结构变化时补：删除是语句级的，
//! 结构变化（多数只有封存/压缩）之间可能夹着成百上千条 DELETE，等下次封存
//! 才记会让清单上的删除数长期落后。活动段上的删除不进清单（活动段不属清单），
//! 但活动段封存时 `sync` 用其 footer 的当前删除数做种子，累积的删除不会丢。
//!
//! 清单的行数只作参考、不参与对账：这个引擎会把低于阈值的已封存段重新打开
//! 继续追加，行数不是不变量；删除数则是可对账的不变量（删除只经向量发布变化）。
//!
//! 因为差异由目录反推，漏掉某个发布点的通知也不会永久丢段：下一次任意结构变化
//! 的对账会把它补上。这正是影子阶段该有的自愈性；等清单转为权威（步 3），再翻转
//! 成「先写清单、目录跟随」。
//!
//! 默认关闭（`TAIBAI_MANIFEST_SHADOW=1` 打开）。影子阶段提交不 fsync，崩溃丢尾
//! 没关系，重启后下一次对账会按目录补齐；清单驱动读路径（`TAIBAI_MANIFEST_READS=1`）
//! 下提交改为 fsync 并写持久标记，重启后直接重放日志、不再先扫目录。

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use uuid::Uuid;

use crate::common::error::Result;
use crate::storage::segment::{SegmentReader, SEGMENT_HEADER_SIZE};

use super::log::{append_record, read_all};
use super::types::{ManifestRecord, SegmentAddition, SegmentDeletion, SegmentEntry, TableManifest};

/// 打开影子清单的环境变量。
pub const ENABLE_ENV: &str = "TAIBAI_MANIFEST_SHADOW";

/// 打开「清单驱动读路径」的环境变量：扫描的已封存段来自清单，活动/封存中
/// 段来自内存状态；启动后首次读先与目录 bootstrap 对账，对不上或提交失败时
/// 自动退回目录发现。
pub const READS_ENV: &str = "TAIBAI_MANIFEST_READS";

static ENABLED: OnceLock<bool> = OnceLock::new();
static READS: OnceLock<bool> = OnceLock::new();
/// 复制主库的清单提交出口（步 6 影子阶段）。按数据目录登记：同一进程可以
/// 托管多个主库（测试里就是这样），每条提交镜像到它自己所属的那个出口。
/// 设置后清单一律开启并以持久模式提交——备机按版本号对账的前提是主库不能
/// 丢掉已经发出去的提交。
static REP_SINKS: OnceLock<Mutex<HashMap<PathBuf, Arc<crate::storage::replication::RepLog>>>> =
    OnceLock::new();

fn rep_sinks() -> &'static Mutex<HashMap<PathBuf, Arc<crate::storage::replication::RepLog>>> {
    REP_SINKS.get_or_init(Default::default)
}

/// 引擎以复制主库身份启动时调用；此后的清单提交都会镜像成
/// [`crate::storage::replication::ReplicationEvent::ManifestCommit`]。
pub fn set_replication_sink(data_dir: &Path, log: Arc<crate::storage::replication::RepLog>) {
    let key = std::fs::canonicalize(data_dir).unwrap_or_else(|_| data_dir.to_path_buf());
    rep_sinks().lock().unwrap().insert(key, log);
}

fn replication_sink(table_dir: &Path) -> Option<Arc<crate::storage::replication::RepLog>> {
    let canonical = std::fs::canonicalize(table_dir).ok()?;
    let sinks = rep_sinks().lock().unwrap();
    canonical
        .ancestors()
        .find_map(|ancestor| sinks.get(ancestor).cloned())
}

fn any_replication_sink() -> bool {
    !rep_sinks().lock().unwrap().is_empty()
}

/// 读路径是否由清单驱动。
pub fn reads_enabled() -> bool {
    *READS.get_or_init(|| {
        std::env::var(READS_ENV)
            .map(|value| value == "1")
            .unwrap_or(false)
    })
}

/// 清单驱动读路径下提交必须持久：可见性直接取自日志，崩溃丢掉一条就少一段。
/// 复制主库同理：已经镜像给备机的版本不能再从本机日志里消失。
fn commits_durable() -> bool {
    reads_enabled() || any_replication_sink()
}

/// 重启时有多少次「放弃重放、改走目录发现并 bootstrap」。读路径信任持久日志
/// 后这个计数不再增长；集成测试用它证明重启没有退回去扫目录。
static DIRECTORY_BOOTSTRAPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn directory_bootstrap_count() -> u64 {
    DIRECTORY_BOOTSTRAPS.load(std::sync::atomic::Ordering::Relaxed)
}

pub(crate) fn note_directory_bootstrap() {
    DIRECTORY_BOOTSTRAPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// 影子清单是否启用（进程内缓存一次环境变量）。读路径打开时也必须记录。
pub fn enabled() -> bool {
    if any_replication_sink() {
        return true;
    }
    *ENABLED.get_or_init(|| {
        reads_enabled()
            || std::env::var(ENABLE_ENV)
                .map(|value| value == "1")
                .unwrap_or(false)
    })
}

/// 一个已封存段的身份：稳定段 ID + 当前物理路径。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    pub id: Uuid,
    pub path: PathBuf,
}

/// 一条删除数变化：某段发布删除向量之后的绝对删除行数。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeleteChange {
    pub id: Uuid,
    pub deleted: u64,
}

/// 从段头读取稳定段 ID（只读前 32 字节，不解析 footer）。
pub fn read_segment_id(path: &Path) -> Result<Uuid> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut header = [0u8; SEGMENT_HEADER_SIZE];
    file.read_exact(&mut header)?;
    Ok(crate::storage::deletion_vector::decode_segment_id(&header))
}

#[derive(Default)]
struct State {
    manifest: TableManifest,
    version: u64,
    loaded: bool,
    /// 本进程是否已做过一次全量删除数校正。重启后第一次 `sync` 用它把崩溃
    /// 窗口里丢失的非持久删除提交按目录补齐。
    reconciled: bool,
    /// 清单是否已完整到可以决定「哪些已封存段可见」。由一次成功的全量
    /// `sync` 置位；读路径只看它。
    reads_ready: bool,
    /// 提交失败或 bootstrap 发现旧段后置位：读路径退回目录发现，直到一次
    /// 成功的全量 `sync` 重新对齐。
    reads_disabled: bool,
}

fn registry() -> &'static Mutex<HashMap<PathBuf, Arc<Mutex<State>>>> {
    static REGISTRY: OnceLock<Mutex<HashMap<PathBuf, Arc<Mutex<State>>>>> = OnceLock::new();
    REGISTRY.get_or_init(Default::default)
}

fn registry_key(table_dir: &Path) -> PathBuf {
    std::fs::canonicalize(table_dir).unwrap_or_else(|_| table_dir.to_path_buf())
}

fn state_cell(table_dir: &Path) -> Arc<Mutex<State>> {
    let mut registry = registry().lock().unwrap();
    registry
        .entry(registry_key(table_dir))
        .or_insert_with(|| Arc::new(Mutex::new(State::default())))
        .clone()
}

fn ensure_loaded(state: &mut State, table_dir: &Path) -> Result<()> {
    if state.loaded {
        return Ok(());
    }
    let records = read_all(table_dir)?;
    state.manifest = TableManifest::replay(&records);
    state.version = state.manifest.version();
    state.loaded = true;
    Ok(())
}

/// 读一个段的当前物理行数与删除数。删除数含 footer 位图与删除向量（reader
/// 打开时已合成）。读不出来时退回 0/0 但仍记录身份——身份比统计重要，统计
/// 偏差留给 [`super::reconcile`] 报出来。
fn load_stats(path: &Path) -> (u64, u64) {
    match SegmentReader::open(path) {
        Ok(reader) => (reader.row_count(), reader.deleted_row_count()),
        Err(error) => {
            tracing::debug!(
                path = %path.display(),
                %error,
                "manifest shadow: segment stats read skipped"
            );
            (0, 0)
        }
    }
}

/// 只读一个已登记段的当前删除数；读不出来返回 `None`（跳过本次校正）。
fn reader_deleted(path: &Path) -> Option<u64> {
    match SegmentReader::open(path) {
        Ok(reader) => Some(reader.deleted_row_count()),
        Err(error) => {
            tracing::debug!(
                path = %path.display(),
                %error,
                "manifest shadow: segment delete count read skipped"
            );
            None
        }
    }
}

/// 测试钩子：丢掉某张表的进程内缓存，模拟进程重启后的首次访问。
#[doc(hidden)]
pub fn forget_registry_entry(table_dir: &Path) {
    registry().lock().unwrap().remove(&registry_key(table_dir));
}

/// 把一条刚落盘的提交镜像给备机。路径换成相对表目录的名称，两端的数据目录
/// 布局不必逐字相同；退役段只带 ID——备机的镜像清单里有同样的条目。
fn publish_commit(
    table_dir: &Path,
    record: &ManifestRecord,
    bitmaps: &[(PathBuf, Vec<u8>, u64)],
    retirements: &[(Uuid, String)],
    retired_segments: &[String],
) {
    let Some(log) = replication_sink(table_dir) else {
        return;
    };
    let ManifestRecord::Commit {
        version,
        added,
        retired,
        deleted,
    } = record
    else {
        return;
    };
    let Some(table) = table_dir.file_name().and_then(|name| name.to_str()) else {
        return;
    };
    let Some(db) = table_dir
        .parent()
        .and_then(|parent| parent.file_name())
        .and_then(|name| name.to_str())
    else {
        return;
    };
    let added: Vec<crate::storage::replication::ManifestCommitSegment> = added
        .iter()
        .map(|addition| {
            let entry = &addition.entry;
            let relative = entry
                .path
                .strip_prefix(table_dir)
                .unwrap_or(entry.path.as_path());
            let path = relative
                .components()
                .map(|component| component.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            crate::storage::replication::ManifestCommitSegment {
                id: entry.id,
                path,
                partition: entry.partition.clone(),
                rows: entry.rows,
                deleted: entry.deleted,
            }
        })
        .collect();
    let bitmaps = bitmaps
        .iter()
        .map(
            |(path, bitmap, deleted)| crate::storage::replication::ManifestCommitBitmap {
                segment: relative_name(table_dir, path),
                bitmap: bitmap.clone(),
                deleted: *deleted,
            },
        )
        .collect();
    let retired_memtables = retirements
        .iter()
        .map(
            |(memtable_id, segment)| crate::storage::replication::ManifestCommitRetirement {
                memtable_id: *memtable_id,
                segment: segment.clone(),
            },
        )
        .collect();
    log.enqueue(
        crate::storage::replication::ReplicationEvent::ManifestCommit {
            db: db.to_string(),
            table: table.to_string(),
            record: ManifestRecord::Commit {
                version: *version,
                added: added
                    .into_iter()
                    .map(|segment| SegmentAddition {
                        entry: SegmentEntry {
                            id: segment.id,
                            path: PathBuf::from(segment.path),
                            partition: segment.partition,
                            rows: segment.rows,
                            deleted: segment.deleted,
                        },
                    })
                    .collect(),
                retired: retired.clone(),
                deleted: deleted.clone(),
            },
            bitmaps,
            retired_memtables,
            retired_segments: retired_segments.to_vec(),
        },
    );
}

/// 段路径换成相对表目录的 `/` 分隔名称，两端数据目录布局不必逐字相同。
fn relative_name(table_dir: &Path, path: &Path) -> String {
    let relative = path.strip_prefix(table_dir).unwrap_or(path);
    relative
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

/// 用观察到的已封存段身份集合与清单求差，并在有差异时追加一条提交。
///
/// 新增段连同此刻的行数/删除数一起记；已存在的段只比身份。例外是本进程
/// 第一次 `sync`：会把全部已封存段的删除数与清单校正一次，补上重启前非持久
/// 提交可能丢掉的尾。因此常态下每次结构变化最多打开新封存的那几个段；重启后
/// 第一次对账会打开当时全部已封存段，这是影子阶段可接受的一次性代价。
pub fn sync(table_dir: &Path, observed: &[Identity]) -> Result<()> {
    let state_cell = state_cell(table_dir);
    let mut state = state_cell.lock().unwrap();
    ensure_loaded(&mut state, table_dir)?;

    let bootstrap = !state.reconciled;
    let present: BTreeSet<Uuid> = observed.iter().map(|identity| identity.id).collect();
    let mut added = Vec::new();
    let mut deleted = Vec::new();
    for identity in observed {
        match state.manifest.get(&identity.id) {
            None => {
                let (rows, deleted_rows) = load_stats(&identity.path);
                added.push(SegmentAddition {
                    entry: SegmentEntry {
                        id: identity.id,
                        path: identity.path.clone(),
                        partition: String::new(),
                        rows,
                        deleted: deleted_rows,
                    },
                });
            }
            Some(entry) if bootstrap => {
                let known = entry.deleted;
                // 读不出来就跳过本次校正，留给下一次对账，绝不写 0。
                if let Some(current) = reader_deleted(&identity.path) {
                    if known != current {
                        deleted.push(SegmentDeletion {
                            id: identity.id,
                            deleted: current,
                        });
                    }
                }
            }
            Some(_) => {}
        }
    }
    let retired: Vec<Uuid> = state
        .manifest
        .segments()
        .filter(|entry| !present.contains(&entry.id))
        .map(|entry| entry.id)
        .collect();
    let retired_segments: Vec<String> = retired
        .iter()
        .filter_map(|id| state.manifest.get(id))
        .map(|entry| relative_name(table_dir, &entry.path))
        .collect();
    if added.is_empty() && retired.is_empty() && deleted.is_empty() {
        if commits_durable() {
            // 这次对齐没有要写的记录，但重放信任需要持久标记：补上，之后
            // 重启可以只重放日志。
            super::log::mark_durable(table_dir)?;
        }
        state.reconciled = true;
        state.reads_ready = true;
        state.reads_disabled = false;
        return Ok(());
    }

    let version = state.version + 1;
    let record = ManifestRecord::Commit {
        version,
        added,
        retired,
        deleted,
    };
    append_record(table_dir, &record, commits_durable())?;
    state.manifest.apply(&record);
    state.version = version;
    publish_commit(table_dir, &record, &[], &[], &retired_segments);
    state.reconciled = true;
    state.reads_ready = true;
    state.reads_disabled = false;
    Ok(())
}

/// 把一批段的最新删除数并入提交。只记已落在清单里的段（已封存）；活动段、
/// 以及尚未被 `sync` 纳入的段直接跳过——它们封存时 `sync` 会用 footer 里的
/// 当前删除数做种子。多条变化合成一条提交，版本只加一。
pub fn record_deleted(
    table_dir: &Path,
    changes: &[DeleteChange],
    bitmaps: &[(PathBuf, Vec<u8>, u64)],
) -> Result<()> {
    if changes.is_empty() && bitmaps.is_empty() {
        return Ok(());
    }
    let state_cell = state_cell(table_dir);
    let mut state = state_cell.lock().unwrap();
    ensure_loaded(&mut state, table_dir)?;

    let mut deleted = Vec::new();
    for change in changes {
        if change.id.is_nil() {
            continue;
        }
        match state.manifest.get(&change.id) {
            // 同一段一次语句只应出现一次；即便重复，目标值写入也幂等。
            Some(entry) if entry.deleted != change.deleted => {
                deleted.push(SegmentDeletion {
                    id: change.id,
                    deleted: change.deleted,
                });
            }
            _ => {}
        }
    }
    if deleted.is_empty() && bitmaps.is_empty() {
        return Ok(());
    }

    let version = state.version + 1;
    let record = ManifestRecord::Commit {
        version,
        added: Vec::new(),
        retired: Vec::new(),
        deleted,
    };
    append_record(table_dir, &record, commits_durable())?;
    state.manifest.apply(&record);
    state.version = version;
    publish_commit(table_dir, &record, bitmaps, &[], &[]);
    Ok(())
}

/// 把只随复制事件走的旁挂信息（段删除位图、memento 退役）搭在一条空提交上
/// 发布。本地清单本来就不落这两样，提交只用来给旁挂信息一个确定的版本号，
/// 备机按版本顺序重放。没有旁挂信息且清单未开时什么都不做。
pub fn carry_sidecars(
    table_dir: &Path,
    bitmaps: &[(PathBuf, Vec<u8>, u64)],
    retirements: &[(Uuid, String)],
) -> Result<()> {
    if !enabled() || (bitmaps.is_empty() && retirements.is_empty()) {
        return Ok(());
    }
    let state_cell = state_cell(table_dir);
    let mut state = state_cell.lock().unwrap();
    ensure_loaded(&mut state, table_dir)?;
    let version = state.version + 1;
    let record = ManifestRecord::Commit {
        version,
        added: Vec::new(),
        retired: Vec::new(),
        deleted: Vec::new(),
    };
    append_record(table_dir, &record, commits_durable())?;
    state.manifest.apply(&record);
    state.version = version;
    publish_commit(table_dir, &record, bitmaps, retirements, &[]);
    Ok(())
}

/// 读路径入口：清单里的已封存段路径（磁盘上仍存在的）。
///
/// 返回 `None` 表示读路径此刻不能用清单（未启用、尚未 bootstrap、或已因
/// bootstrap/提交失败退回目录发现），调用方应直接走目录发现。
pub fn sealed_paths(table_dir: &Path) -> Result<Option<Vec<PathBuf>>> {
    if !reads_enabled() {
        return Ok(None);
    }
    let state_cell = state_cell(table_dir);
    let state = state_cell.lock().unwrap();
    if !state.reads_ready || state.reads_disabled {
        return Ok(None);
    }
    let mut paths: Vec<PathBuf> = state
        .manifest
        .segments()
        .map(|entry| entry.path.clone())
        .filter(|path| path.exists())
        .collect();
    paths.sort();
    paths.dedup();
    Ok(Some(paths))
}

/// 重启时能否直接信任持久日志：日志已重放成功（撕裂尾已截掉），且这份日志
/// 整体处于持久模式。任一条件不满足都要走一次目录 bootstrap。
pub fn replay_ready(table_dir: &Path) -> Result<bool> {
    if !reads_enabled() {
        return Ok(false);
    }
    let state_cell = state_cell(table_dir);
    let mut state = state_cell.lock().unwrap();
    ensure_loaded(&mut state, table_dir)?;
    Ok(super::log::durable_marker_exists(table_dir))
}

/// 信任持久日志重放出的清单：读路径立即可用，不再等目录对账。
///
/// 删除数的首次校正仍留给下一次结构变化（`reconciled` 保持为假），那只是一次
/// 后台对账，不影响可见段集合的正确性。目录发现随后只在诊断/对账里用。
pub fn trust_replayed(table_dir: &Path) {
    let state_cell = state_cell(table_dir);
    let mut state = state_cell.lock().unwrap();
    if !state.loaded {
        return;
    }
    state.reads_ready = true;
    state.reads_disabled = false;
}

/// 读路径退回目录发现（bootstrap 失败、发现旧段、提交失败时调用）。
pub fn disable_reads(table_dir: &Path) {
    if !reads_enabled() {
        return;
    }
    let state_cell = state_cell(table_dir);
    let mut state = state_cell.lock().unwrap();
    state.reads_disabled = true;
}

/// 显式把刚发布的已封存段记入清单。
///
/// 调用点在段离开「活动段 / 封存中」集合之前：直接写清单补上这一段，读路径
/// 就不会出现「内存状态已经放手、清单还没记」的窗口。已登记的段跳过。
pub fn add_sealed(table_dir: &Path, identities: &[Identity]) -> Result<()> {
    if identities.is_empty() {
        return Ok(());
    }
    let state_cell = state_cell(table_dir);
    let mut state = state_cell.lock().unwrap();
    ensure_loaded(&mut state, table_dir)?;

    let mut added = Vec::new();
    for identity in identities {
        if identity.id.is_nil() || state.manifest.get(&identity.id).is_some() {
            continue;
        }
        let (rows, deleted) = load_stats(&identity.path);
        added.push(SegmentAddition {
            entry: SegmentEntry {
                id: identity.id,
                path: identity.path.clone(),
                partition: String::new(),
                rows,
                deleted,
            },
        });
    }
    if added.is_empty() {
        return Ok(());
    }

    let version = state.version + 1;
    let record = ManifestRecord::Commit {
        version,
        added,
        retired: Vec::new(),
        deleted: Vec::new(),
    };
    append_record(table_dir, &record, commits_durable())?;
    state.manifest.apply(&record);
    state.version = version;
    publish_commit(table_dir, &record, &[], &[], &[]);
    Ok(())
}

/// 压缩替换的原子提交：一条记录同时「加新段、退旧段」。
///
/// 调用点在旧段物理删除之前、且新段已改名为最终名之后。合成一条提交后，
/// 清单驱动的读路径只会看到替换前或替换后的完整状态，不会出现「旧段已消失、
/// 新段尚未可见」的中间态。
pub fn replace_sealed(table_dir: &Path, added: &[Identity], retired: &[Uuid]) -> Result<()> {
    let state_cell = state_cell(table_dir);
    let mut state = state_cell.lock().unwrap();
    ensure_loaded(&mut state, table_dir)?;

    let mut additions = Vec::new();
    for identity in added {
        if identity.id.is_nil() || state.manifest.get(&identity.id).is_some() {
            continue;
        }
        let (rows, deleted) = load_stats(&identity.path);
        additions.push(SegmentAddition {
            entry: SegmentEntry {
                id: identity.id,
                path: identity.path.clone(),
                partition: String::new(),
                rows,
                deleted,
            },
        });
    }
    let retired: Vec<Uuid> = retired
        .iter()
        .copied()
        .filter(|id| !id.is_nil() && state.manifest.get(id).is_some())
        .collect();
    let retired_segments: Vec<String> = retired
        .iter()
        .filter_map(|id| state.manifest.get(id))
        .map(|entry| relative_name(table_dir, &entry.path))
        .collect();
    if additions.is_empty() && retired.is_empty() {
        return Ok(());
    }

    let version = state.version + 1;
    let record = ManifestRecord::Commit {
        version,
        added: additions,
        retired,
        deleted: Vec::new(),
    };
    append_record(table_dir, &record, commits_durable())?;
    state.manifest.apply(&record);
    state.version = version;
    publish_commit(table_dir, &record, &[], &[], &retired_segments);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity(id: Uuid, name: &str) -> Identity {
        Identity {
            id,
            path: Path::new(name).to_path_buf(),
        }
    }

    fn bump(table_dir: &Path, observed: &[Identity]) -> Result<()> {
        sync(table_dir, observed)
    }

    #[test]
    fn first_sync_adds_everything_then_records_only_the_delta() {
        let dir = tempfile::tempdir().unwrap();
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        bump(
            dir.path(),
            &[identity(a, "seg_00001.dat"), identity(b, "seg_00002.dat")],
        )
        .unwrap();
        let records = read_all(dir.path()).unwrap();
        assert_eq!(records.len(), 1);
        let manifest = TableManifest::replay(&records);
        assert_eq!(manifest.len(), 2);

        // 集合不变：不再追加。
        bump(
            dir.path(),
            &[identity(a, "seg_00001.dat"), identity(b, "seg_00002.dat")],
        )
        .unwrap();
        assert_eq!(read_all(dir.path()).unwrap().len(), 1);

        // b 消失：追加一条退役；版本递增。
        bump(dir.path(), &[identity(a, "seg_00001.dat")]).unwrap();
        let records = read_all(dir.path()).unwrap();
        assert_eq!(records.len(), 2);
        let manifest = TableManifest::replay(&records);
        assert!(manifest.get(&a).is_some());
        assert!(manifest.get(&b).is_none());
        assert_eq!(manifest.version(), 2);
    }

    #[test]
    fn replacement_shows_as_one_add_and_one_retire() {
        let dir = tempfile::tempdir().unwrap();
        let old = Uuid::new_v4();
        bump(dir.path(), &[identity(old, "seg_00001.dat")]).unwrap();

        let new = Uuid::new_v4();
        bump(dir.path(), &[identity(new, "seg_00002.dat")]).unwrap();
        let manifest = TableManifest::replay(&read_all(dir.path()).unwrap());
        assert!(manifest.get(&old).is_none());
        assert!(manifest.get(&new).is_some());
        assert_eq!(manifest.version(), 2);
    }

    #[test]
    fn state_survives_a_fresh_replay() {
        let dir = tempfile::tempdir().unwrap();
        let a = Uuid::new_v4();
        bump(dir.path(), &[identity(a, "seg_00001.dat")]).unwrap();

        // 模拟重启：丢掉进程内状态，重新按日志构造清单。
        let replayed = TableManifest::replay(&read_all(dir.path()).unwrap());
        assert_eq!(replayed.len(), 1);
        assert!(replayed.get(&a).is_some());
        assert_eq!(replayed.version(), 1);
    }

    #[test]
    fn record_deleted_updates_known_segments_and_skips_unknown() {
        let dir = tempfile::tempdir().unwrap();
        let a = Uuid::new_v4();
        let unknown = Uuid::new_v4();
        bump(dir.path(), &[identity(a, "seg_00001.dat")]).unwrap();

        record_deleted(
            dir.path(),
            &[
                DeleteChange { id: a, deleted: 4 },
                DeleteChange {
                    id: unknown,
                    deleted: 9,
                },
            ],
            &[],
        )
        .unwrap();

        let manifest = TableManifest::replay(&read_all(dir.path()).unwrap());
        assert_eq!(manifest.get(&a).unwrap().deleted, 4);
        assert!(manifest.get(&unknown).is_none());
        assert_eq!(manifest.version(), 2);

        // 删除数没变就不再追加。
        record_deleted(dir.path(), &[DeleteChange { id: a, deleted: 4 }], &[]).unwrap();
        assert_eq!(read_all(dir.path()).unwrap().len(), 2);
    }

    #[test]
    fn multiple_delete_changes_land_in_one_commit() {
        let dir = tempfile::tempdir().unwrap();
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        bump(
            dir.path(),
            &[identity(a, "seg_00001.dat"), identity(b, "seg_00002.dat")],
        )
        .unwrap();

        record_deleted(
            dir.path(),
            &[
                DeleteChange { id: a, deleted: 2 },
                DeleteChange { id: b, deleted: 3 },
            ],
            &[],
        )
        .unwrap();

        let records = read_all(dir.path()).unwrap();
        assert_eq!(records.len(), 2);
        let manifest = TableManifest::replay(&records);
        assert_eq!(manifest.get(&a).unwrap().deleted, 2);
        assert_eq!(manifest.get(&b).unwrap().deleted, 3);
        assert_eq!(manifest.version(), 2);
    }
}
