//! 段级删除向量：行级删除的唯一落点。
//!
//! 段文件写完后不再因为删行而改动——不重写 footer、不 truncate。一条语句要删的行记在
//! 段外的删除向量里：内存里是每个段一份写时复制的行号集合，磁盘上是每表一个只追加的
//! 日志（`<表目录>/deletions/dv.log`）。[`crate::storage::segment::SegmentReader`] 打开
//! 段时把「footer 位图 ∪ 删除向量」合成唯一一份可见性视图，所以扫描、折叠聚合、压缩器、
//! 唯一索引的存活判断都只认 reader 这一个入口，不需要各自知道删除记在哪里。
//!
//! # 段 ID
//!
//! 向量按（表目录, 段 ID）寻址，不按文件路径。段 ID 是段头里紧跟创建时间戳的 16 字节：
//! 新段创建时写入随机值；升级前落盘的旧段那里是零，第一次要对它发布删除时原地补写一个。
//! 带上表目录，是因为同一个段文件可能在同进程里被复制到别的表（备份还原、测试夹具），
//! 两份拷贝各有各的删除。压缩换出来的是新段、新 ID，旧段的向量随旧段一起退役。
//!
//! # 日志与恢复
//!
//! 记录三类：[`Record::Statement`]（一条语句在一批段上的净变化）、[`Record::Commit`]
//! （多腿语句的其它腿已落盘，该语句成为最终态）、[`Record::Snapshot`]（某段当前状态的
//! 检查点，取代它之前的全部记录）。一条语句只写一条记录、fsync 一次，之后才切换内存，
//! 所以它在所有段上要么全部生效、要么全不生效。
//!
//! 多腿语句（UPDATE / REPLACE 换行、事务提交）的删除腿先于新行落盘：记录带上新行的
//! 持久化水位，新行落盘后由调用方定稿。进程在两者之间被杀，启动重放按水位裁决：满足
//! 则保留，不满足则整条撤销（回到语句之前的状态）。重放完立刻写一次全量检查点，所以
//! 裁决只发生一次，不会在事务日志被清理之后的下一次启动里重复。
//!
//! 日志文件在两次写入之间不持有句柄：表目录会被 TRUNCATE、改表名整体搬动，Windows 下
//! 目录里有打开的句柄就搬不动。

pub(crate) mod log;
mod vector;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock, RwLockWriteGuard};
use uuid::Uuid;

use crate::common::error::{Result, TaibaiError};

use log::{Record, SegmentChange};
pub(crate) use log::{DIR_NAME, LOG_FILE};
pub use vector::DeletionVector;
pub(crate) use vector::Run;

/// 段 ID 在段头里的位置（见 `segment::constants::SEGMENT_ID_OFFSET`）：紧跟创建时间戳的
/// 16 字节。格式 v1/v2 里这一段一直是保留零，旧二进制不读它，所以新旧段可以并存。
pub use crate::storage::segment::SEGMENT_ID_OFFSET;
const SEGMENT_HEADER_BYTES: usize = 32;

/// 检查点的触发线：追加量超过 `max(64 KiB, 2 × 当前有效状态大小)`。
const CHECKPOINT_MIN_BYTES: u64 = 64 * 1024;

/// 强制线：追加量超过 `max(64 MiB, 当前有效状态大小)` 时不再干等未定稿的语句
/// （见 [`maybe_checkpoint`]）。没有这道阀，一条调用方没来得及定稿的多腿语句会让
/// 日志在进程有生之年永不折叠。
const CHECKPOINT_FORCE_BYTES: u64 = 64 * 1024 * 1024;

/// 测试钩子：调低检查点触发线，单测不必真写上千条带 fsync 的记录。强制线跟着按
/// 同样的比例缩小。
#[cfg(test)]
static CHECKPOINT_MIN_OVERRIDE: AtomicU64 = AtomicU64::new(0);

/// `(触发线, 强制线)`。
fn checkpoint_limits() -> (u64, u64) {
    #[cfg(test)]
    {
        let override_value = CHECKPOINT_MIN_OVERRIDE.load(Ordering::Relaxed);
        if override_value > 0 {
            return (override_value, override_value.saturating_mul(32));
        }
    }
    (CHECKPOINT_MIN_BYTES, CHECKPOINT_FORCE_BYTES)
}

/// 见 [`CHECKPOINT_MIN_OVERRIDE`]；返回之前的值。
#[cfg(test)]
pub(super) fn set_checkpoint_min_bytes_for_tests(bytes: u64) -> u64 {
    CHECKPOINT_MIN_OVERRIDE.swap(bytes, Ordering::Relaxed)
}

/// 这张表到目前为止补写过多少次段 ID（还没有登记在册的存储就返回 0）。
///
/// 只为升级前落盘的旧段服务：旧段的段头 ID 是全零，第一次对它删行时才补写（见
/// [`ensure_segment_id`]）。读视图在读段头之前记下这个序号，之后拿 [`view_is_current`]
/// 判断自己旧没旧。
pub(crate) fn stamp_tick(table_dir: &Path) -> u64 {
    table_store(table_dir).map_or(0, |table| {
        table.stamp_tick.load(Ordering::Acquire)
    })
}

/// 一个读视图的删除状态是不是就是此刻登记的。`stamp_tick` 是视图读段头之前记下的补写序号。
///
/// 段 ID 是全零的视图（升级前落盘、还没被删过行的旧段）只认序号：序号没变，说明它的
/// 段头从打开到现在没被补写过。只比对向量在这里不管用——补写之后向量按新 ID 登记，
/// 这个视图查全零 ID 永远查不到，查到的空和它手里的空正好相等，它却会一直按「没有
/// 删除」读下去。
///
/// 有段 ID 的视图只认向量：已发布的向量不会被改动，只会被换成另一个对象，指针相同
/// 就是同一个状态（见 [`same_vector`]）。
pub(crate) fn view_is_current(
    segment_path: &Path,
    segment_id: Uuid,
    stamp_tick: u64,
    vector: Option<&Arc<DeletionVector>>,
) -> bool {
    let Some(table) = table_dir_of(segment_path).ok().and_then(|dir| table_store(&dir)) else {
        return stamp_tick == 0 && vector.is_none();
    };
    if segment_id.is_nil() {
        return table.stamp_tick.load(Ordering::Acquire) == stamp_tick;
    }
    let registered = table
        .vectors
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .get(&segment_id)
        .cloned();
    same_vector(registered.as_ref(), vector)
}

/// 两份引用指向的是不是同一个登记在册的向量（都是空也算相同）。读缓存拿它判断手里的
/// 删除视图是不是旧的：向量发布后只会被换成另一个对象，已发布的向量本身不再改动。
pub(crate) fn same_vector(
    left: Option<&Arc<DeletionVector>>,
    right: Option<&Arc<DeletionVector>>,
) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => Arc::ptr_eq(left, right),
        (None, None) => true,
        _ => false,
    }
}

/// 多腿语句里其它腿的持久化水位：UPDATE 换出来的新行在 COMMIT 时落进这个 memtable 的
/// tail；恢复时数 tail 里的行，够 `expected_rows` 才算那一腿已经落盘。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageDurabilityCheck {
    pub memtable_id: Uuid,
    pub partition: String,
    pub expected_rows: u64,
}

/// 一条删除语句怎么定稿。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum StatementKind {
    /// 单腿语句（DELETE）：日志落盘即为最终态。
    #[default]
    Final,
    /// 多腿语句（UPDATE / REPLACE / 事务提交里的删除腿）：其它腿——替换出来的新行——
    /// 落盘之前，这条删除随时可能整条撤销。`checks` 是其它腿的持久化水位；为空表示
    /// 没有什么可证明的，没等到定稿就崩溃一律撤销。
    Provisional(Vec<ImageDurabilityCheck>),
}

impl StatementKind {
    fn checks(&self) -> Option<Vec<ImageDurabilityCheck>> {
        match self {
            Self::Final => None,
            Self::Provisional(checks) => Some(checks.clone()),
        }
    }
}

// ---------------------------------------------------------------------------
// 段 ID
// ---------------------------------------------------------------------------

/// 读段头，读的是这张表段头门的读锁：有人正在给这个段补写 ID（持写锁）时就等它写完，
/// 读到的 ID 不会是写到一半的。`file` 是调用方已经打开的这个段文件：不按路径再开一次，
/// 免得两次打开之间文件正被替换。
pub(crate) fn read_header(
    file: &mut std::fs::File,
    path: &Path,
) -> Result<[u8; SEGMENT_HEADER_BYTES]> {
    let table = table_store_create(&table_dir_of(path)?);
    let _gate = table
        .header_gate
        .read()
        .unwrap_or_else(|error| error.into_inner());
    read_header_unlocked(file, path)
}

/// 同 [`read_header`]，但不带门：调用方自己持着这张表的段头门。
fn read_header_unlocked(
    file: &mut std::fs::File,
    path: &Path,
) -> Result<[u8; SEGMENT_HEADER_BYTES]> {
    use std::io::{Read, Seek, SeekFrom};
    let mut header = [0u8; SEGMENT_HEADER_BYTES];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut header)?;
    let magic = u32::from_le_bytes(header[0..4].try_into().unwrap());
    if magic != crate::storage::segment::SEGMENT_MAGIC {
        return Err(TaibaiError::Storage(format!(
            "not a segment file: {}",
            path.display()
        )));
    }
    Ok(header)
}

/// 从段头字节里取出段 ID。
pub fn decode_segment_id(header: &[u8]) -> Uuid {
    let mut id = [0u8; 16];
    id.copy_from_slice(&header[SEGMENT_ID_OFFSET..SEGMENT_ID_OFFSET + 16]);
    Uuid::from_bytes(id)
}

/// 段的 ID；从未被删过行的旧段返回 nil。
pub(crate) fn segment_id(path: &Path) -> Result<Uuid> {
    let mut file = std::fs::File::open(path)?;
    Ok(decode_segment_id(&read_header(&mut file, path)?))
}

/// 段的 ID；升级前落盘的旧段（段头 ID 全零）在这里就地补写一个。
///
/// 补写持这张表段头门的写锁。读段头的要么排在它前面（读到的还是全零：补写序号在放锁
/// 之前已经加过一，这个视图从此算旧的，见 [`view_is_current`]），要么排在后面（读到的是
/// 完整的新 ID）。
pub(crate) fn ensure_segment_id(path: &Path) -> Result<Uuid> {
    let table = table_store_create(&table_dir_of(path)?);
    let _gate = table
        .header_gate
        .write()
        .unwrap_or_else(|error| error.into_inner());
    let mut file = std::fs::File::open(path)?;
    let existing = decode_segment_id(&read_header_unlocked(&mut file, path)?);
    if !existing.is_nil() {
        return Ok(existing);
    }
    let fresh = Uuid::new_v4();
    let mut file = std::fs::OpenOptions::new().write(true).open(path)?;
    use std::io::{Seek, SeekFrom, Write};
    file.seek(SeekFrom::Start(SEGMENT_ID_OFFSET as u64))?;
    file.write_all(fresh.as_bytes())?;
    file.sync_data()?;
    table.stamp_tick.fetch_add(1, Ordering::Release);
    tracing::info!(segment = %path.display(), "stamped a segment id on a legacy segment");
    Ok(fresh)
}

// ---------------------------------------------------------------------------
// 注册表
// ---------------------------------------------------------------------------

/// 一个段当前的删除向量，连同它的文件位置。
struct SegmentEntry {
    path: PathBuf,
    vector: Arc<DeletionVector>,
}

/// 每张表的删除向量。`vectors` 是读侧热路径，`state` 是写侧；锁序固定为先 `state`
/// 后 `vectors`，读侧只碰 `vectors`。
struct TableDeletions {
    table_dir: PathBuf,
    /// `<表目录>/deletions`，日志所在。
    dir: PathBuf,
    log_path: PathBuf,
    vectors: Arc<RwLock<HashMap<Uuid, Arc<DeletionVector>>>>,
    state: Arc<RwLock<TableState>>,
    /// 这张表补写过多少次段 ID：每给一个旧段补写一次加一。段头 ID 还是全零的读视图
    /// 拿它判断自己旧没旧，见 [`view_is_current`]。
    stamp_tick: Arc<AtomicU64>,
    /// 段头的读写门：补写段 ID 在写锁里做，读段头在读锁里做。
    header_gate: Arc<RwLock<()>>,
}

#[derive(Default)]
struct TableState {
    next_stmt: u64,
    /// 还有未回收删除的段。
    segments: HashMap<Uuid, SegmentEntry>,
    /// 尚未定稿的多腿语句，按语句号有序。
    statements: BTreeMap<u64, PendingStatement>,
    appended_since_checkpoint: u64,
}

struct PendingStatement {
    checks: Vec<ImageDurabilityCheck>,
    /// 还能被这条语句撤销的段：被更晚的发布或段退役盖住的段会从这里摘掉。
    segments: Vec<Uuid>,
}

struct Registry {
    /// 每表一份，键是 [`registry_key`]。
    tables: HashMap<PathBuf, Arc<TableDeletions>>,
}

fn registry() -> &'static RwLock<Registry> {
    static REGISTRY: OnceLock<RwLock<Registry>> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        RwLock::new(Registry {
            tables: HashMap::new(),
        })
    })
}

fn lock_registry() -> RwLockWriteGuard<'static, Registry> {
    registry()
        .write()
        .unwrap_or_else(|error| error.into_inner())
}

/// 一个表的删除向量日志所在的子目录：`<表目录>/deletions`。
pub fn deletions_dir(table_dir: &Path) -> PathBuf {
    table_dir.join(DIR_NAME)
}

/// 表目录的注册键。不做文件系统规范化：目录被改名或删除之后还要能按原路径算出同一个
/// 键，才能把它的状态清掉。只统一分隔符、去掉 Windows 的 `\\?\` 前缀，并在不区分
/// 大小写的文件系统上统一小写。
fn registry_key(table_dir: &Path) -> PathBuf {
    let normalized = table_dir.to_string_lossy().replace('\\', "/");
    #[cfg(windows)]
    let normalized = {
        let lowered = normalized.to_lowercase();
        match lowered.strip_prefix("//?/unc/") {
            Some(rest) => format!("//{rest}"),
            None => lowered.trim_start_matches("//?/").to_string(),
        }
    };
    PathBuf::from(normalized)
}

fn table_store(table_dir: &Path) -> Option<Arc<TableDeletions>> {
    registry()
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .tables
        .get(&registry_key(table_dir))
        .cloned()
}

fn table_store_create(table_dir: &Path) -> Arc<TableDeletions> {
    if let Some(table) = table_store(table_dir) {
        return table;
    }
    let dir = table_dir.join(DIR_NAME);
    let created = Arc::new(TableDeletions {
        table_dir: table_dir.to_path_buf(),
        log_path: dir.join(LOG_FILE),
        dir,
        vectors: Arc::new(RwLock::new(HashMap::new())),
        state: Arc::new(RwLock::new(TableState::default())),
        stamp_tick: Arc::new(AtomicU64::new(0)),
        header_gate: Arc::new(RwLock::new(())),
    });
    let mut registry = lock_registry();
    Arc::clone(
        registry
            .tables
            .entry(registry_key(table_dir))
            .or_insert(created),
    )
}

fn lock_vectors(
    table: &TableDeletions,
) -> RwLockWriteGuard<'_, HashMap<Uuid, Arc<DeletionVector>>> {
    table
        .vectors
        .write()
        .unwrap_or_else(|error| error.into_inner())
}

fn lock_state(table: &TableDeletions) -> RwLockWriteGuard<'_, TableState> {
    table
        .state
        .write()
        .unwrap_or_else(|error| error.into_inner())
}

/// 段所在的表目录；段文件都是表目录的直接子项。
fn table_dir_of(segment_path: &Path) -> Result<PathBuf> {
    segment_path.parent().map(Path::to_path_buf).ok_or_else(|| {
        TaibaiError::Storage(format!(
            "segment has no parent directory: {}",
            segment_path.display()
        ))
    })
}

/// 读侧：某段当前的删除向量快照；这个段没有未回收的删除时返回 `None`。
pub(crate) fn lookup(segment_path: &Path, segment_id: Uuid) -> Option<Arc<DeletionVector>> {
    if segment_id.is_nil() {
        return None;
    }
    let table = table_store(&table_dir_of(segment_path).ok()?)?;
    let vector = table
        .vectors
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .get(&segment_id)
        .cloned();
    vector
}

/// 一个段此刻报给读者的删除行数：footer 自己记的，加上删除向量里 footer 还没有的行。
/// 段头读不出来（文件已经不在）时只有 footer 的部分。
pub(crate) fn visible_deleted_rows(
    segment_path: &Path,
    footer_bitmap: &[u8],
    footer_deleted: u64,
    row_count: u64,
) -> u64 {
    visible_deletion(segment_path, footer_bitmap, footer_deleted, row_count).deleted
}

/// 一个段此刻报给读者的删除状态。
pub(crate) struct VisibleDeletion {
    /// footer 自己记的删除行数，加上删除向量里 footer 还没有的行。
    pub deleted: u64,
    /// 段头里的段 ID；段头读不出来（文件已经不在）时是全零。
    pub segment_id: Uuid,
    /// 算 `deleted` 时登记在册的那个向量，没有向量时是 `None`。缓存快照时记下它，
    /// 之后拿它判断快照是否还新鲜。
    pub vector: Option<Arc<DeletionVector>>,
}

/// [`visible_deleted_rows`] 的明细。
pub(crate) fn visible_deletion(
    segment_path: &Path,
    footer_bitmap: &[u8],
    footer_deleted: u64,
    row_count: u64,
) -> VisibleDeletion {
    let Ok(id) = segment_id(segment_path) else {
        return VisibleDeletion {
            deleted: footer_deleted,
            segment_id: Uuid::nil(),
            vector: None,
        };
    };
    match lookup(segment_path, id) {
        Some(vector) => VisibleDeletion {
            deleted: footer_deleted + vector.count_beyond(footer_bitmap, row_count),
            segment_id: id,
            vector: Some(vector),
        },
        None => VisibleDeletion {
            deleted: footer_deleted,
            segment_id: id,
            vector: None,
        },
    }
}

// ---------------------------------------------------------------------------
// 每表日志
// ---------------------------------------------------------------------------

/// 往表日志追加一条记录，返回写入的字节数。句柄用完即关；在自动提交语句的
/// 提交作用域内改为把整帧暂存进语句提交日志，由语句结束的一次 fsync 负责落盘。
fn append_record(table: &TableDeletions, record: &Record, durable: bool) -> Result<u64> {
    let frame = log::encode_frame(record);
    crate::storage::statement_commit::append_file_bytes(
        &table.log_path,
        Some(log::LOG_MAGIC),
        &frame,
        durable,
    )?;
    Ok(frame.len() as u64)
}

/// 空水位证明不了任何事：没有可查的腿，就不算满足。
fn checks_satisfied(table_dir: &Path, checks: &[ImageDurabilityCheck]) -> bool {
    !checks.is_empty()
        && checks.iter().all(|check| {
            crate::storage::core::durable_tail::durable_tail_rows_for_memtable(
                table_dir,
                check.memtable_id,
            ) >= check.expected_rows
        })
}

fn write_checkpoint_locked(state: &mut TableState, table: &TableDeletions) -> Result<()> {
    // 语句提交日志里引用的 dv.log 字节必须先落到目标文件并同步，再整体重写。
    crate::storage::statement_commit::barrier_table(&table.table_dir)?;
    // 段文件已经不在了（分区删除、TTL 清理）的向量顺手丢掉。
    state.segments.retain(|_, entry| entry.path.exists());
    let records: Vec<Record> = state
        .segments
        .iter()
        .map(|(id, entry)| Record::Snapshot {
            id: *id,
            runs: entry.vector.runs(),
        })
        .collect();
    log::write_checkpoint(&table.log_path, &records)?;
    state.appended_since_checkpoint = 0;
    Ok(())
}

fn maybe_checkpoint(table: &TableDeletions) {
    if crate::storage::statement_commit::scope_active_for_path(&table.dir) {
        return;
    }
    let mut state = lock_state(table);
    let state_bytes: u64 = state
        .segments
        .values()
        .map(|entry| entry.vector.encoded_bytes())
        .sum();
    let (min_bytes, force_bytes) = checkpoint_limits();
    if state.appended_since_checkpoint <= min_bytes.max(state_bytes.saturating_mul(2)) {
        return;
    }
    if !state.statements.is_empty() {
        // 检查点会把日志折叠成当前状态，未定稿语句就再也撤不回来了，所以等它定稿。
        if state.appended_since_checkpoint <= force_bytes.max(state_bytes) {
            return;
        }
        // 日志已经被拖到上限：水位其实早已满足的语句（调用方只是没来得及确认）
        // 现在补上定稿，其余的继续等。
        let settled: Vec<u64> = state
            .statements
            .iter()
            .filter(|(_, pending)| checks_satisfied(&table.table_dir, &pending.checks))
            .map(|(stmt, _)| *stmt)
            .collect();
        if settled.is_empty() {
            return;
        }
        for stmt in &settled {
            state.statements.remove(stmt);
        }
        commit_records(&mut state, table, &settled);
        if !state.statements.is_empty() {
            return;
        }
    }
    let dropped: Vec<Uuid> = state
        .segments
        .iter()
        .filter(|(_, entry)| !entry.path.exists())
        .map(|(id, _)| *id)
        .collect();
    if let Err(error) = write_checkpoint_locked(&mut state, table) {
        // 检查点只是压缩日志；失败时日志保持有效，只是更长。不吞掉，留下证据。
        tracing::error!(table = %table.dir.display(), error = %error, "deletion vector checkpoint failed");
        return;
    }
    drop(state);
    if !dropped.is_empty() {
        let mut vectors = lock_vectors(table);
        for id in dropped {
            vectors.remove(&id);
        }
    }
}

/// `target` 相对「footer ∪ 当前向量」的净变化：(要新删的区间, 要复活的区间)。全程是
/// 整字位运算：目标位图里 footer 还没有的位减去向量里已有的位就是要新删的行，向量里
/// 有而目标里活着的位就是要复活的行。
fn diff(
    current: &DeletionVector,
    footer: &[u8],
    row_count: u64,
    target: &[u8],
) -> (Vec<Run>, Vec<Run>) {
    let needed = row_count.div_ceil(8) as usize;
    let compared = target.len().min(needed);
    let mut wanted = target[..compared].to_vec();
    for (index, byte) in wanted.iter_mut().enumerate() {
        *byte &= !footer.get(index).copied().unwrap_or(0);
    }
    (
        current.absent_runs(&wanted, row_count),
        current.revivable_runs(target, row_count),
    )
}

// ---------------------------------------------------------------------------
// 写侧入口（调用方持有表的 mutation 锁）
// ---------------------------------------------------------------------------

/// 一个段在发布时的底与目标。
pub(crate) struct SegmentTarget<'a> {
    pub path: &'a Path,
    /// footer 里那份不变的物理删除位图，和它自己记的删除行数。
    pub footer_bitmap: &'a [u8],
    pub footer_deleted: u64,
    pub row_count: u64,
    /// 这个段发布后应有的完整删除状态（footer ∪ 向量）的绝对位图。位图没有覆盖到的
    /// 行按活着算：段里一个删除都没有时 reader 报的就是空位图，回滚时把它发出去的
    /// 含义是这个段上的删除全部撤销。
    pub target: &'a [u8],
}

/// 一个段发布之后的完整删除状态；备库按它幂等应用。
#[derive(Debug)]
pub(crate) struct PublishOutcome {
    /// 发布之后这个段的绝对删除位图（footer ∪ 向量）。只有带 `replicate` 的发布、并且
    /// 这个段真的变了才合成——合成要分配整段的内存，不复制的时候不付这笔钱。
    pub bitmap: Vec<u8>,
    pub deleted_count: u64,
    /// 这次发布是否真的改了这个段。
    pub changed: bool,
}

/// 一次发布的回执。
#[derive(Debug)]
pub(crate) struct Publication {
    /// 与 `targets` 同序。
    pub outcomes: Vec<PublishOutcome>,
    /// 多腿语句的语句号：其它腿落盘之后拿它定稿。没有产生任何变化、或是单腿语句时
    /// 为 `None`，不需要定稿。
    pub provisional: Option<u64>,
}

/// Install an already prepared vector set. The caller owns the write-side
/// state guard. Never append records or enter a checkpoint here: transaction
/// publication may already own the non-reentrant finalize lock.
fn install_vectors_locked(
    table: &TableDeletions,
    state: &mut TableState,
    switched: &[(Uuid, PathBuf, Option<Arc<DeletionVector>>)],
    stmt: u64,
    checks: Option<Vec<ImageDurabilityCheck>>,
    publication: &mut Publication,
) {
    for (id, path, vector) in switched {
        match vector {
            Some(vector) => {
                state.segments.insert(
                    *id,
                    SegmentEntry {
                        path: path.clone(),
                        vector: Arc::clone(vector),
                    },
                );
            }
            None => {
                state.segments.remove(id);
            }
        }
    }
    // 这次发布盖住了别的未定稿语句在这些段上的记录：那些记录的结果已经成了这次
    // 发布的底，所以它们从此不能再在这些段上撤销。
    let touched: Vec<Uuid> = switched.iter().map(|(id, _, _)| *id).collect();
    for pending in state.statements.values_mut() {
        pending.segments.retain(|id| !touched.contains(id));
    }
    if let Some(checks) = checks {
        state.statements.insert(
            stmt,
            PendingStatement {
                checks,
                segments: touched,
            },
        );
        publication.provisional = Some(stmt);
    }
    {
        let mut vectors = lock_vectors(table);
        for (id, _, vector) in switched {
            match vector {
                Some(vector) => {
                    vectors.insert(*id, Arc::clone(vector));
                }
                None => {
                    vectors.remove(id);
                }
            }
        }
    }
}

struct PreparedVectors {
    changes: Vec<SegmentChange>,
    switched: Vec<(Uuid, PathBuf, Option<Arc<DeletionVector>>)>,
}

/// Compute changes without appending the deletion log or switching the read view.
/// Keep the state guard until installation or abort. Segment ID lookup may perform I/O.
fn prepare_vectors_locked(
    state: &TableState,
    targets: &[SegmentTarget<'_>],
    replicate: bool,
    publication: &mut Publication,
) -> Result<PreparedVectors> {
    let mut changes = Vec::new();
    // (段 ID, 段文件, 发布后的向量)：整条记录落盘之后才一起切换。
    let mut switched: Vec<(Uuid, PathBuf, Option<Arc<DeletionVector>>)> = Vec::new();
    let mut seen = HashSet::new();
    for target in targets {
        let id = ensure_segment_id(target.path)?;
        if !seen.insert(id) {
            return Err(TaibaiError::Internal(
                "a delete statement targeted one segment twice".into(),
            ));
        }
        let registered = state.segments.get(&id);
        let base: Arc<DeletionVector> = match registered {
            Some(entry) => Arc::clone(&entry.vector),
            None => Arc::new(DeletionVector::default()),
        };
        let (delete, revive) = diff(&base, target.footer_bitmap, target.row_count, target.target);
        if delete.is_empty() && revive.is_empty() {
            publication.outcomes.push(PublishOutcome {
                bitmap: Vec::new(),
                deleted_count: target.footer_deleted
                    + base.count_beyond(target.footer_bitmap, target.row_count),
                changed: false,
            });
            continue;
        }
        let mut next = (*base).clone();
        next.apply(&delete, &revive);
        // 合成位图放在日志落盘之前：那之后不能再有失败路径。
        let bitmap = match replicate {
            true => {
                next.compose_full(
                    target.footer_bitmap,
                    target.footer_deleted,
                    target.row_count,
                )
                .0
            }
            false => Vec::new(),
        };
        let deleted_count =
            target.footer_deleted + next.count_beyond(target.footer_bitmap, target.row_count);
        changes.push(SegmentChange { id, delete, revive });
        switched.push((
            id,
            target.path.to_path_buf(),
            (!next.is_empty()).then(|| Arc::new(next)),
        ));
        publication.outcomes.push(PublishOutcome {
            bitmap,
            deleted_count,
            changed: true,
        });
    }
    Ok(PreparedVectors { changes, switched })
}

/// 把一批段的可见删除状态设置成各自的目标——「footer 位图 ∪ 删除向量」的绝对位图。
/// 它们同属一条语句：净变化写成一条日志记录、fsync 一次，之后才一起切换内存快照，
/// 所以要么全部生效、要么全不生效。`replicate` 为真（主库带复制日志）时回执才带上
/// 各段的绝对位图，供复制事件带走；不复制的主库和备库不为它分配整段的内存。
pub(crate) fn publish(
    targets: &[SegmentTarget<'_>],
    kind: &StatementKind,
    replicate: bool,
) -> Result<Publication> {
    let mut publication = Publication {
        outcomes: Vec::with_capacity(targets.len()),
        provisional: None,
    };
    let Some(first) = targets.first() else {
        return Ok(publication);
    };
    let table_dir = table_dir_of(first.path)?;
    let key = registry_key(&table_dir);
    if targets.iter().any(|target| {
        target
            .path
            .parent()
            .is_none_or(|dir| registry_key(dir) != key)
    }) {
        return Err(TaibaiError::Internal(
            "a delete statement must target segments of a single table".into(),
        ));
    }
    let table = table_store_create(&table_dir);
    let mut state = lock_state(&table);
    let PreparedVectors { changes, switched } =
        prepare_vectors_locked(&state, targets, replicate, &mut publication)?;
    if switched.is_empty() {
        return Ok(publication);
    }

    let checks = kind.checks();
    let stmt = state.next_stmt;
    state.next_stmt += 1;
    state.appended_since_checkpoint += append_record(
        &table,
        &Record::Statement {
            stmt,
            checks: checks.clone(),
            changes,
        },
        true,
    )?;
    install_vectors_locked(&table, &mut state, &switched, stmt, checks, &mut publication);
    drain_superseded(&mut state, &table);
    drop(state);
    maybe_checkpoint(&table);
    Ok(publication)
}

/// 给一批语句补上定稿记录。不 fsync：重放时它们要么已经不可撤销（被更晚的发布或段
/// 退役盖住），要么按水位也能确认。
fn commit_records(state: &mut TableState, table: &TableDeletions, stmts: &[u64]) {
    if stmts.is_empty() {
        return;
    }
    for stmt in stmts {
        match append_record(table, &Record::Commit { stmt: *stmt }, false) {
            Ok(bytes) => state.appended_since_checkpoint += bytes,
            Err(error) => tracing::warn!(
                table = %table.dir.display(),
                error = %error,
                "deletion vector commit records not persisted; replay confirms them on its own"
            ),
        }
    }
}

/// 再无段可撤的未定稿语句出清：它们的记录从此不可撤销，日志里补上定稿。
fn drain_superseded(state: &mut TableState, table: &TableDeletions) {
    let drained: Vec<u64> = state
        .statements
        .iter()
        .filter(|(_, pending)| pending.segments.is_empty())
        .map(|(stmt, _)| *stmt)
        .collect();
    for stmt in &drained {
        state.statements.remove(stmt);
    }
    commit_records(state, table, &drained);
}

/// 多腿语句的其它腿已落盘：它的删除从此是最终态。定稿记录写不进去也不改变这个
/// 事实——重放时按水位裁决，得到的同样是保留，所以只告警。
pub(crate) fn settle(table_dir: &Path, stmt: u64) {
    let Some(table) = table_store(table_dir) else {
        return;
    };
    let mut state = lock_state(&table);
    if state.statements.remove(&stmt).is_none() {
        return;
    }
    match append_record(&table, &Record::Commit { stmt }, false) {
        Ok(bytes) => state.appended_since_checkpoint += bytes,
        Err(error) => tracing::warn!(
            table = %table.dir.display(),
            stmt,
            error = %error,
            "deletion vector commit record not persisted; replay will confirm it by watermark"
        ),
    }
    drop(state);
    maybe_checkpoint(&table);
}

/// 段被压缩换掉或删除：它的删除向量随段退役，日志里留一条空检查点。
pub(crate) fn retire(table_dir: &Path, segment_id: Uuid) {
    if segment_id.is_nil() {
        return;
    }
    let Some(table) = table_store(table_dir) else {
        return;
    };
    let mut state = lock_state(&table);
    let known = state.segments.contains_key(&segment_id);
    let pending_here = state
        .statements
        .values()
        .any(|pending| pending.segments.contains(&segment_id));
    if !known && !pending_here {
        return;
    }
    if known {
        state.segments.remove(&segment_id);
        lock_vectors(&table).remove(&segment_id);
        if let Err(error) = append_record(
            &table,
            &Record::Snapshot {
                id: segment_id,
                runs: Vec::new(),
            },
            false,
        ) {
            tracing::error!(
                segment_id = %segment_id,
                error = %error,
                "deletion vector retire record failed"
            );
        }
    }
    // 段都不在了，就没有什么可在它上面撤销。
    for pending in state.statements.values_mut() {
        pending.segments.retain(|id| *id != segment_id);
    }
    drain_superseded(&mut state, &table);
    drop(state);
    maybe_checkpoint(&table);
}

/// 整张表的数据目录被清空或删除：丢掉它的全部删除向量。日志随目录走，不用管。
pub(crate) fn forget_table(table_dir: &Path) {
    lock_registry().tables.remove(&registry_key(table_dir));
}

/// 表目录被整体改名：删除向量跟着目录走，只需换掉登记的目录。日志与内存状态都不变。
pub(crate) fn rename_table(old_dir: &Path, new_dir: &Path) {
    let mut registry = lock_registry();
    let Some(table) = registry.tables.remove(&registry_key(old_dir)) else {
        return;
    };
    let moved = TableDeletions {
        table_dir: new_dir.to_path_buf(),
        dir: new_dir.join(DIR_NAME),
        log_path: new_dir.join(DIR_NAME).join(LOG_FILE),
        vectors: Arc::clone(&table.vectors),
        state: Arc::clone(&table.state),
        stamp_tick: Arc::clone(&table.stamp_tick),
        header_gate: Arc::clone(&table.header_gate),
    };
    {
        let mut state = lock_state(&moved);
        for entry in state.segments.values_mut() {
            entry.path = new_dir.join(entry.path.file_name().unwrap_or_default());
        }
    }
    registry
        .tables
        .insert(registry_key(new_dir), Arc::new(moved));
}

// ---------------------------------------------------------------------------
// 启动重放
// ---------------------------------------------------------------------------

/// 一条多腿语句在重放里的样子。
struct ReplayedStatement {
    stmt: u64,
    /// 它的记录在日志里的序号。
    seq: usize,
    checks: Vec<ImageDurabilityCheck>,
    changes: Vec<SegmentChange>,
}

/// 按日志顺序重放出的状态，外加裁决未定稿语句要用的索引。
struct Replayed {
    next_stmt: u64,
    segments: HashMap<Uuid, DeletionVector>,
    /// 段 ID → 碰过它的记录在日志里的序号；检查点只留它自己那一条。晚于某条未定稿
    /// 语句、并且自己站得住的记录，是以那条语句的结果为底写下的，所以那条语句在这个
    /// 段上不能再撤销。
    touched: HashMap<Uuid, Vec<usize>>,
    /// 还没等到定稿记录的多腿语句，按日志顺序。
    undecided: Vec<ReplayedStatement>,
}

fn replay(records: Vec<Record>) -> Replayed {
    let mut replayed = Replayed {
        next_stmt: 1,
        segments: HashMap::new(),
        touched: HashMap::new(),
        undecided: Vec::new(),
    };
    for (seq, record) in records.into_iter().enumerate() {
        match record {
            Record::Snapshot { id, runs } => {
                let vector = DeletionVector::from_runs(&runs);
                if vector.is_empty() {
                    replayed.segments.remove(&id);
                } else {
                    replayed.segments.insert(id, vector);
                }
                replayed.touched.insert(id, vec![seq]);
            }
            Record::Statement {
                stmt,
                checks,
                changes,
            } => {
                replayed.next_stmt = replayed.next_stmt.max(stmt + 1);
                for change in &changes {
                    replayed
                        .segments
                        .entry(change.id)
                        .or_default()
                        .apply(&change.delete, &change.revive);
                    replayed.touched.entry(change.id).or_default().push(seq);
                }
                if let Some(checks) = checks {
                    replayed.undecided.push(ReplayedStatement {
                        stmt,
                        seq,
                        checks,
                        changes,
                    });
                }
            }
            Record::Commit { stmt } => {
                replayed
                    .undecided
                    .retain(|statement| statement.stmt != stmt);
            }
        }
    }
    replayed
}

/// 这条未定稿语句之后，有没有站得住的记录又动了这个段。
fn superseded(
    touched: &HashMap<Uuid, Vec<usize>>,
    rolled_back: &HashSet<usize>,
    seq: usize,
    id: Uuid,
) -> bool {
    touched.get(&id).is_some_and(|seqs| {
        seqs.iter()
            .any(|&other| other > seq && !rolled_back.contains(&other))
    })
}

/// 表目录里哪些段文件对应这批段 ID；磁盘上已经没有的 ID 不在返回值里。
fn segment_paths(
    table_dir: &Path,
    ids: impl IntoIterator<Item = Uuid>,
) -> Result<HashMap<Uuid, PathBuf>> {
    let wanted: HashSet<Uuid> = ids.into_iter().collect();
    let mut paths = HashMap::new();
    if wanted.is_empty() {
        return Ok(paths);
    }
    for path in crate::storage::segment_manager::SegmentManager::discover_segments(table_dir)? {
        match segment_id(&path) {
            Ok(id) if wanted.contains(&id) => {
                paths.insert(id, path);
            }
            Ok(_) => {}
            Err(error) => tracing::warn!(
                segment = %path.display(),
                error = %error,
                "deletion vector replay: segment header unreadable"
            ),
        }
    }
    Ok(paths)
}

/// 按表目录的日志重建删除向量状态，并在重放后写一次全量检查点。没有日志的表目录
/// （新建、清空过）只清掉内存里的旧状态。裁决要读磁盘上的事务日志，所以启动流程里
/// 它必须排在 DDL 恢复之后、durable tail 恢复之前。
pub(crate) fn load_table(table_dir: &Path) -> Result<()> {
    let dir = table_dir.join(DIR_NAME);
    let log_path = dir.join(LOG_FILE);
    if !log_path.exists() {
        forget_table(table_dir);
        return Ok(());
    }
    let replayed = replay(log::read_all(&log_path)?);
    let Replayed {
        next_stmt,
        mut segments,
        touched,
        undecided,
    } = replayed;

    // 倒序裁决：后一条语句的记录建立在前一条的结果之上，撤销也要从后往前。
    let mut rolled_back = HashSet::new();
    let mut rolled_back_segments: Vec<Uuid> = Vec::new();
    for statement in undecided.iter().rev() {
        if checks_satisfied(table_dir, &statement.checks) {
            tracing::info!(
                table = %table_dir.display(),
                stmt = statement.stmt,
                segments = statement.changes.len(),
                "deletion vector: statement confirmed by durable images; keeping it"
            );
            continue;
        }
        tracing::warn!(
            table = %table_dir.display(),
            stmt = statement.stmt,
            segments = statement.changes.len(),
            "deletion vector: images not durable; rolling the statement back"
        );
        for change in statement.changes.iter().rev() {
            if superseded(&touched, &rolled_back, statement.seq, change.id) {
                continue;
            }
            if let Some(vector) = segments.get_mut(&change.id) {
                vector.apply(&change.revive, &change.delete);
                if vector.is_empty() {
                    segments.remove(&change.id);
                }
            }
            rolled_back_segments.push(change.id);
        }
        rolled_back.insert(statement.seq);
    }

    // 段文件已经不在的向量（分区删除、TTL 清理）在这里出清。
    let paths = segment_paths(
        table_dir,
        segments
            .keys()
            .copied()
            .chain(rolled_back_segments.iter().copied()),
    )?;
    let entries: Vec<(Uuid, PathBuf, Arc<DeletionVector>)> = segments
        .iter()
        .filter_map(|(id, vector)| {
            paths
                .get(id)
                .map(|path| (*id, path.clone(), Arc::new(vector.clone())))
        })
        .collect();
    let table = Arc::new(TableDeletions {
        table_dir: table_dir.to_path_buf(),
        dir,
        log_path: log_path.clone(),
        vectors: Arc::new(RwLock::new(
            entries
                .iter()
                .map(|(id, _, vector)| (*id, Arc::clone(vector)))
                .collect(),
        )),
        state: Arc::new(RwLock::new(TableState {
            next_stmt,
            segments: entries
                .iter()
                .map(|(id, path, vector)| {
                    (
                        *id,
                        SegmentEntry {
                            path: path.clone(),
                            vector: Arc::clone(vector),
                        },
                    )
                })
                .collect(),
            statements: BTreeMap::new(),
            appended_since_checkpoint: 0,
        })),
        stamp_tick: Arc::new(AtomicU64::new(0)),
        header_gate: Arc::new(RwLock::new(())),
    });
    lock_registry()
        .tables
        .insert(registry_key(table_dir), Arc::clone(&table));
    // 裁决只发生一次：被撤销的语句从此不在日志里，下次启动不会再判。
    let snapshots: Vec<Record> = entries
        .iter()
        .map(|(id, _, vector)| Record::Snapshot {
            id: *id,
            runs: vector.runs(),
        })
        .collect();
    log::write_checkpoint(&log_path, &snapshots)?;

    if !rolled_back_segments.is_empty() {
        compensate_standbys(&rolled_back_segments, &paths);
    }
    Ok(())
}

/// 被撤销的语句可能已经把删除发给了备库：记下涉及的段，引擎启动后按当前状态重发
/// 一份绝对位图（见 `reader::drain_footer_rollback_compensations`）。
fn compensate_standbys(rolled_back: &[Uuid], paths: &HashMap<Uuid, PathBuf>) {
    for path in rolled_back.iter().filter_map(|id| paths.get(id)) {
        crate::storage::segment::reader::record_footer_rollback(path);
    }
}

/// 离线检查工具看到的删除日志摘要。
#[derive(Debug)]
pub struct DeletionLogReport {
    pub statements: usize,
    pub commits: usize,
    pub snapshots: usize,
    /// 文件末尾残缺的尾巴（没落盘完就被打断的那一帧）的字节数；正常停机后是 0。
    pub torn_tail_bytes: u64,
    /// 段 ID → 删除向量里的行数，按段 ID 排序。按日志原样重放，不含启动时按水位
    /// 要撤销的那部分。
    pub segments: Vec<(Uuid, u64)>,
}

/// 把表目录的删除日志读一遍：每条记录校验 CRC，按日志顺序重放出各段当前的删除行数。
/// 只读不写——残缺的尾巴只在报告里给出，留给下一次启动重放去截。表没有日志时返回
/// `None`。
pub fn inspect_log(table_dir: &Path) -> Result<Option<DeletionLogReport>> {
    let log_path = table_dir.join(DIR_NAME).join(LOG_FILE);
    if !log_path.exists() {
        return Ok(None);
    }
    let (records, torn_tail_bytes) = log::read(&log_path, false)?;
    let mut report = DeletionLogReport {
        statements: 0,
        commits: 0,
        snapshots: 0,
        torn_tail_bytes,
        segments: Vec::new(),
    };
    for record in &records {
        match record {
            Record::Statement { .. } => report.statements += 1,
            Record::Commit { .. } => report.commits += 1,
            Record::Snapshot { .. } => report.snapshots += 1,
        }
    }
    let replayed = replay(records);
    report.segments = replayed
        .segments
        .iter()
        .map(|(id, vector)| (*id, vector.len()))
        .collect();
    report.segments.sort_unstable();
    Ok(Some(report))
}

/// 测试用：磁盘日志里还没定稿的多腿语句数。语句做完之后它必须是 0。
#[cfg(test)]
pub(crate) fn unsettled_statements(table_dir: &Path) -> usize {
    let Some(log_path) = table_store(table_dir).map(|table| table.log_path.clone()) else {
        return 0;
    };
    if !log_path.exists() {
        return 0;
    }
    let mut unsettled = std::collections::BTreeSet::new();
    for record in log::read_all(&log_path).expect("deletion vector log is readable") {
        match record {
            Record::Statement {
                stmt,
                checks: Some(_),
                ..
            } => {
                unsettled.insert(stmt);
            }
            Record::Commit { stmt } => {
                unsettled.remove(&stmt);
            }
            _ => {}
        }
    }
    unsettled.len()
}

#[cfg(test)]
mod tests;

/// The caller owns the table mutation gate. The coordinator must consume
/// the installation callback exactly once, after materialization and before
/// making image rows visible. A transaction decision, not a provisional
/// image watermark, is the durability proof for these records.
pub(crate) fn publish_transactional(
    targets: &[SegmentTarget<'_>],
    replicate: bool,
    commit: impl for<'a> FnOnce(Box<dyn FnOnce() + 'a>) -> Result<()>,
) -> Result<Publication> {
    let mut publication = Publication {
        outcomes: Vec::with_capacity(targets.len()),
        provisional: None,
    };
    let Some(first) = targets.first() else {
        commit(Box::new(|| {}))?;
        return Ok(publication);
    };
    let table_dir = table_dir_of(first.path)?;
    let key = registry_key(&table_dir);
    if targets.iter().any(|target| {
        target.path.parent().is_none_or(|dir| registry_key(dir) != key)
    }) {
        return Err(TaibaiError::Internal(
            "transactional deletes must target a single table".into(),
        ));
    }
    let table = table_store_create(&table_dir);
    let mut state = lock_state(&table);
    let PreparedVectors { changes, switched } =
        prepare_vectors_locked(&state, targets, replicate, &mut publication)?;
    if switched.is_empty() {
        drop(state);
        commit(Box::new(|| {}))?;
        return Ok(publication);
    }
    let stmt = state.next_stmt;
    let next_stmt = stmt.checked_add(1).ok_or_else(|| {
        TaibaiError::Internal("deletion vector statement ID exhausted".into())
    })?;
    let frame = log::encode_frame(&Record::Statement {
        stmt,
        checks: None,
        changes,
    });
    crate::storage::statement_commit::stage_required_append(
        &table.log_path,
        Some(log::LOG_MAGIC),
        &frame,
    )?;
    let bytes = frame.len() as u64;
    drop(frame);
    // Reserve the ID even if the decision later becomes ambiguous. A gap
    // is safe; reusing an ID that might already be durable is not.
    state.next_stmt = next_stmt;
    commit(Box::new(|| {
        state.appended_since_checkpoint = state.appended_since_checkpoint.saturating_add(bytes);
        install_vectors_locked(&table, &mut state, &switched, stmt, None, &mut publication);
    }))?;
    // Never enter checkpoint or append another record in the callback:
    // the transaction coordinator may still hold the finalize lock there.
    drain_superseded(&mut state, &table);
    drop(state);
    maybe_checkpoint(&table);
    Ok(publication)
}
