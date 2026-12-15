# 主备流复制（R1）

taibai 支持单主多备的物理操作流复制：主库把每一次持久化变更作为带序号的
事件发布，备机按序重放，收敛到与主库一致的物理状态。备机只读、可承载查询。

## 配置

```yaml
# 主库
replication:
  role: primary
  ring_capacity: 65536

# 备机
replication:
  role: standby
  primary_addr: 127.0.0.1:5151
  user: root
  password: taibai
```

- `role = none`（默认）：不参与复制。
- `role = primary`：引擎创建事件日志（`RepLog`）。**bulk/RELAXED 直写会被拒绝**——
  它们绕过 durable tail，复制流无法覆盖；复制主库只接受 DURABLE INSERT。
- `role = standby`：引擎只读（写入返回明确错误）；本地 close-of-day 调度、
  TTL 清理与自动 compaction 全部关闭（数据布局由主库的事件流决定）；
  后台 applier 连接主库持续重放。

## 事件流与序

唯一的全局串行点是 durable tail 提交线程（`TailCommitter`）。所有复制事件
都经过它或它的通道，`rep_seq` 在出队时分配，因此 **rep_seq 序 = 主库持久化
变更序**：

- `TailAppend`：durable tail V3 帧（全部 INSERT 与已提交事务增量）。提交线程
  组写盘后内联发布——帧落盘序即事件序。备机把同样的帧 fsync 进本地 tail
  文件并注册 spilled memtable（惰性解码，读路径零改动）。
- `SegmentUpdate`（`Prefix`/`Final`）：flush 后活动段的可见前缀推进、seal 后
  段定稿。事件只带元数据；备机按需用 `REPL_SEGMENT_FETCH` 拉取段字节，
  tmp+rename 原子落盘。段所接替的 tail 与 memtable 不在这里退——退休信息
  随 `ManifestCommit` 的侧车送达（见下），备机要等提交证明「段已持有这些行」
  才清 tail，避免崩溃窗口里同一批行被重放两遍。
- `CatalogSnapshot`：DDL 后整库 catalog JSON 快照（空载荷 = DROP DATABASE）。
  备机原子替换并重载内存 catalog——**主库建表后备机立即可查询**。
- `AuthSnapshot`：用户/角色/授权语句后的 auth.json 快照。
- `ManifestCommit`：主库每次清单提交（封存、压缩替换/退役、TTL 清理、删除数
  变化）镜像一条，载荷是整条 `ManifestRecord` 加 `db`/`table`，再挂三组侧车：
  `bitmaps`（DELETE/REPLACE/UPDATE 之后的段级绝对删除位图，非增量）、
  `retired_memtables`（一次 flush 组接替掉的 tail/memtable 及它们落入的段）与
  `retired_segments`（`record.retired` 里段 ID 对应的相对路径名，备机据此直
  接清删本地文件）。没有自然提交可搭时（例如只删了活动段、或只是 flush 退休），
  主库追加一条**空变更的载体提交**（版本 +1）专门运这些侧车，把位图钉在产生
  它的那个 seq 上。备机按表维护清单版本：只接受连号，旧版本幂等忽略，同版本
  不同内容报分叉错误，跳号要求重新 bootstrap。版本持久化在
  `<data>/wal/replication_manifest_versions.d/`（每表一个小文件，每次提交只
  重写涉及表的那一个；旧版聚合文件 `<data>/wal/replication_manifest_versions`
  启动时仍读取迁移，并在下一次 bootstrap 全量重写时移除）。
- **侧车的落地**：位图是对应段的完整删除状态，备机幂等地并入本地删除向量
  （段文件不动）：段已在本地就当场发布，尚未送达就先排队，等 `SegmentUpdate`
  拉取落盘后补应用——拉到的字节本身至少同样新，排队的旧位图只在其删除数
  仍高于本地视图时才发布。memtable 退休同理：段已在本地就清 tail 并退役
  复制的 memtable，否则排队到段落地；段被替换/清理时也顺带退役。
- **结构收敛由提交驱动**：备机应用一条新提交时，提交里新增的段若本地不存在
  就当场拉取字节落盘（`REPL_SEGMENT_FETCH`；段名不复用，已存在即最新），重放
  时也补拉缺失段以修复「镜像已持久版本、字节尚未落盘」的崩溃窗口；退役的段按
  `retired_segments` 侧车（以及与镜像清单路径的并集）删除本地文件与元数据侧
  车，并退役挂在该段上的 memtable。compaction/UPDATE 替换、TTL 分区清理与
  维护退役都经清单提交（主库 TTL 删完段文件后触发影子清单对账）收敛，不再
  有独立的结构事件。
- **提交与本机对账**：每条新应用的提交断言的事实都与本机文件核对——已存在段
  的段头 ID 必须与提交一致，删除数提交的目标值必须与本地删除向量（footer ∪
  向量）一致；不一致打 ERROR 并拒绝推进 applied seq
  （`standby::divergence_count()` 供测试观测）。

seq 高水位持久化在 `<data>/wal/replication_seq`（主）与
`<data>/wal/replication_applied`（备），崩溃/重启后从持久化位点续传。
主库 `publish` 每 256 个事件才刷一次 `replication_seq`，硬杀时磁盘上可能
丢最后一个窗口；因此主库启动时（`RepLog::new_primary`）会预留并立即持久化
一个持久化窗口的 seq 间隙（`persisted + 256`），让重启后的 `next_seq` 从
间隙之上开始。这样任何前代主库下备机可能到达的 applied 水位都必然落在
`events_after` 的环下界之外，触发在线 bootstrap，而不是误以为无缺口直接
续传导致状态分叉。

> **线格式是整体升级**：步 6 收官删除了 `DeleteFooterRewrite`、
> `SegmentsReplaced`、`SegmentsRemoved` 三个事件，把 `SegmentUpdate` 的
> memtable 清单与退役段路径移进 `ManifestCommit` 侧车，事件编码随之变化。
> 主备必须在同一个版本上运行；旧备机接入新主库会在解码时显式报错（未知 tag
> / 载荷截断），不会静默错位。

## 引导与续传

日常无需冷引导：落后于环的备机由在线 bootstrap 自动重建（见下）。仅当希望
从既有备份冷启动时：

1. 停主库（优雅关闭会 seal 全部 active writer）；
2. `backup` 工具备份（manifest 之后版本会记录 replication_seq）；
3. 备库以备份目录为 `data_dir` 启动，`role: standby` 指向主库；
4. applier 从持久化 applied seq 续传。

断线重连：主库在内存环形缓冲（`ring_capacity` 个事件）内自动补齐；落后
超出环形窗口（主库自身崩溃后事件环为空也算）时，主库不再报错，而是回
REPL_BOOTSTRAP_BEGIN 提供一个一致切点快照：

1. 取该数据库的宽变更闸（与 DROP DATABASE 同一组锁），冻结该库全部写入、
   TTL 清理、压缩与后台 flush；
2. 逐表 flush memtable/持久 tail 并 seal active writer，等待提交通道水位
   （`TailCommitter::sync_watermark`），记下当前 `rep_seq` 为切点；
3. 读各表清单版本与段列表；段文件已封存不可变，删除位图取读视图的完整
   可见位图（footer ∪ 删除向量）；
4. 释放闸后读 catalog/auth 字节（它们的快照事件先于保存发布，切点后的
   拷贝要么已包含、要么事件在切点之后重放，均幂等）。

备机按表清空本地存储（关句柄、清索引/内存表/清单/删除向量注册）后写入
catalog/auth，逐段 `REPL_SEGMENT_FETCH` 拉取并校验行数，把切点位图按
绝对位图发布到本机删除向量，播种清单镜像版本，最后持久化 applied =
切点 seq 并回 REPL_BOOTSTRAP_DONE；主库随后在切点处启动实时桥。备机指数
退避（1s→30s）重连。

引导期间主库对该库的写入会短暂等待；备机在清空+重拉窗口内的查询可能短暂
报错或读到旧状态。多数据库主库仍不在范围内（只镜像配置的库）。持续极端
写入压力下切点可能再次滑出环外，主备会重试一次新的快照。

备机进程被硬杀（`kill -9`）后从持久化 applied 水位续传，重放幂等（tail
按 LSN 去重、侧车按代次覆盖、段 tmp+rename、清单提交按版本幂等），
`tests/standby_hard_kill_test.rs` 用两个真实进程验收。落后于环（含主库
硬杀后环为空）的备机由在线 bootstrap 自动重建，
`tests/standby_bootstrap_test.rs` 用两个真实进程验收：备机硬杀期间主库
写好足以淘汰环的若干代，重启后备机自动收敛并在切点后继续实时复制。
同一套件还验收主库硬杀：硬杀飞行中的 `INSERT OVERWRITE` 主库并重启（环
为空），备机必须自动走在线 bootstrap 收敛到主库恢复出的那一代，且主库与
备机的表清单版本经镜像持久化文件对齐，后续实时写入继续保持对齐。

## 网络协议

复用 taibai 二进制协议（帧头 7 字节）新增消息：

| 类型 | 值 | 方向 | 载荷 |
|---|---|---|---|
| REPL_HELLO | 0x70 | 备→主 | `[user][password][last_applied_seq u64]` |
| REPL_EVENT | 0x71 | 主→备 | `[rep_seq u64][len u32][事件字节]`（不再压缩） |
| REPL_SEGMENT_FETCH | 0x72 | 备→主 | `[db][table][segment][offset u64][max_chunk u32]` |
| REPL_SEGMENT_CHUNK | 0x73 | 主→备 | `[total_len u64][offset u64][chunk]` |
| REPL_ACK | 0x74 | 备→主 | `[applied_seq u64]` |
| REPL_SEGMENT_GONE | 0x75 | 主→备 | 空。请求的段已被之后的 `ManifestCommit` 退役（事件环里的 `retired_segments` 可证明）；备机跳过触发它的 `SegmentUpdate`，行数据由流中稍后的清单提交交付。无退休记录的缺失文件仍返回 ERROR |
| REPL_BOOTSTRAP_BEGIN | 0x76 | 主→备 | `BootstrapCut::encode`：切点 seq、db、catalog/auth 字节、逐表清单版本 + 段（名字、行数、完整删除位图）；段体不内联，备机走 REPL_SEGMENT_FETCH |
| REPL_BOOTSTRAP_DONE | 0x77 | 备→主 | 空。备机安装完切点；主库在切点 seq 启动实时桥 |

REPL_HELLO 要求登录会话与 hello 用户一致，且用户持有 `REPLICATION` 权限。
`REPLICATION` 是全局权限：`GRANT REPLICATION TO repl_user;`（省略 ON，或用
`*.*` 通配对象；带 `ON TABLE`/`ON DATABASE` 会报错）。root 的 `ALL` 覆盖该检查。

## 已知边界

- **hot 表**：备机仅在启动时 warmup，无实时镜像。
- **故障转移为手动**：停备机 applier、去掉 `replication.role` 配置、以普通
  引擎重启即可提升；主库侧无 fencing（假设单写者纪律）。
- **TLS**：复制通道当前为明文 TCP，跨不可信网络部署请使用隧道。
- **DROP TABLE 的段文件清理**：catalog 快照使表在备机立即不可见，遗留的
  段文件待未来 GC 事件清理。
- **在线引导会短暂停顿该库写入**：切点采集在宽变更闸内 flush + seal，
  大库采集期间该库的写请求等待；跨库主库仍未支持。

## 代码索引

| 行为 | 位置 |
|---|---|
| 事件编解码 / RepLog（seq、环形缓冲、fan-out） | `src/storage/replication/mod.rs` |
| 提交线程内联发布 + 结构事件入队 | `src/storage/core/durable_tail/committer.rs`（`TailCommitter::submit_event`、`write_append_group`） |
| flush/seal 发射点 | `src/storage/core/batch_writer.rs`、`src/storage/segment_manager/lifecycle.rs`、`buffered_write.rs` |
| 主库会话（鉴权、历史续传、段拉取） | `src/net/handler.rs`（`handle_repl_*`） |
| 备机 applier | `src/storage/replication/standby.rs` |
| 备机清单版本镜像 | `src/storage/replication/manifest_mirror.rs`（按数据目录登记，同进程多备机互不串台） |
| 备机清单对账（段 ID、删除数） | `src/storage/replication/standby.rs`（`verify_manifest_effects`） |
| 备机提交驱动的段搬运/退役 | `src/storage/replication/standby.rs`（`materialize_added_segments`） |
| 在线 bootstrap 切点采集 / 载荷编解码 | `src/storage/replication/bootstrap.rs`（`capture`、`BootstrapCut`） |
| 在线 bootstrap 安装 | `src/storage/replication/standby.rs`（`apply_bootstrap`） |
| 端到端测试 | `tests/replication_test.rs`、`tests/standby_bootstrap_test.rs` |
