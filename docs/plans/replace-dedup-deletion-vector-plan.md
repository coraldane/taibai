# REPLACE / 写入去重 / 大批量查询：目标架构方案

> 状态：已立项实施（2026-12-13 确认：按本方案实现，待定项取推荐做法，分区不改）。进度与实测数字见第 8 节。本文件是提案 v2，取代同文件的 v1；v1 是在现有结构上求"改动小"，不是最优解，本版按行业最优实践定目标架构，不以改动量为约束。

## 1. 行业结论

### 1.1 列存里做行级修改只有四条路，业界已经替我们试完了

| 机制 | 做法 | 写成本 | 读成本 | 谁在用 | 结论 |
|------|------|--------|--------|--------|------|
| 写时复制 | 改到的文件整体重写成新文件 | 文件大小级 | 零 | Iceberg CoW 表、Snowflake 微分区、ClickHouse mutation | 只适合低频批量修正，高频小改写放大不可接受 |
| 读时合并 | 旧版本留着，查询时按版本取最新 | 最低 | 所有扫描背一个合并算子，谓词和索引下推受阻 | Doris / StarRocks 的旧 Unique 模型、Hudi MoR、ClickHouse `ReplacingMergeTree` + `FINAL` | StarRocks 和 Doris 都已放弃，改走删除向量 |
| 等值删除文件 | 单独存"这些键已删"，读时反连接 | 低 | 数据文件数 × 删除文件数 | Iceberg v2 / v3 | 读侧最贵的一条路，只在定位不到旧行位置时使用 |
| 位置删除向量 | 文件内按行号的位图，读时按位图过滤 | 改到的行数级 | 只落在被改过的行组 | StarRocks 主键表、Doris MoW、Delta / Iceberg v3、ClickHouse 轻量删除、SingleStore | **大范围扫描加行级 upsert 的当前最优** |

证据：

- StarRocks 主键表采用 Delete + Insert，旧行标进每个段文件的 DelVector，读时查最新 DelVector；官方给的说法是比读时合并的 Unique 表查询快 3 到 10 倍。
- Doris 的 merge-on-write 在发布阶段对全部键做批量点查，把旧行标进每个段的多版本删除位图；查询钉在旧版本就看不到新版本的删除。团队文章给的数字是 SSB 100G 从 126 秒降到 4.5 秒。同一篇文章也说了代价：导入略慢，低频批量更新场景收益很小（压缩本来就会去重）。
- Delta 和 Iceberg v3 都转向删除向量。Iceberg v3 规格写明位置删除文件只可在 v2 表创建，每个数据文件至多一个向量。
- Iceberg 社区有一个反面案例：高翻转的流式 upsert 下删除向量合并会吃光内存。说明删除向量必须配合"按键排序的批量提交 + 自动压缩"，不能逐行提交。

### 1.2 没有一种机制对所有写入形态都最优，成熟系统按形态分机制

| 写入形态 | taibai 里的场景 | 行业做法 |
|----------|-----------------|----------|
| 行级修正、维表同步 | `t_stock_profile` 逐股替换、`t_sector_daily`、`stock_factor_limit_daily` | 主键索引 + 删除向量 |
| 整块重算 | 因子表每日重算、某日行情重导 | 原子覆盖：新文件写好后一条提交换掉旧文件，没有逐键探测，读侧零残留（Doris / StarRocks 的 `INSERT OVERWRITE`） |
| 任务重跑重放 | caravan 同步、补数任务 | 写入令牌或块哈希幂等（ClickHouse 插入去重、Doris / StarRocks 的 load label） |
| 高吞吐流里的迟到和乱序 | tick、分钟线 | 摄入期按时间戳加键去重（QuestDB `DEDUP UPSERT KEYS`），或排序键归并（ClickHouse `ReplacingMergeTree`）；不建主键索引 |

## 2. taibai 目标架构

一句话：**不可变的有序列存段 + 权威主键索引 + 段级删除向量 + 单一原子提交 + 分层压缩**。

### 2.1 八条原则

1. 数据文件写完后永不改动。修改 = 追加新数据、逻辑标记旧数据、原子切换元数据。
2. 行级修改的标记用位置删除向量。
3. 主键索引是"键 → 最新行位置"的唯一权威，只在写路径使用，持久化、增量维护，永不靠全表扫描重建。
4. 一次写入的全部影响（新数据、删除向量、索引更新）在**一个原子提交**里生效，读者按版本取一致快照。
5. 回收靠后台分层压缩，一次压缩只处理有界的一组段，不是整表或整分区。
6. 每个段落盘时按排序键排好序，裁剪从第一批数据起就生效，合并是线性归并。
7. 行的位置用稳定 ID 表示，不用文件路径。
8. 查询规划从内存里的清单出发，不去扫目录。

### 2.2 落到部件

**A. 段身份与格式**

- 段头写入不可变的段 ID。索引、删除向量、复制事件统一引用 `(段 ID, 行号)`，不再引用路径字符串。
- 落盘时按排序键排序：主键表按键，明细表按 `CLUSTER BY`。天然有序的流做一次 O(n) 校验后跳过排序。
- 段文件的 footer 不再承载删除位图，段文件不再被截断重写。Windows 下"写入要等长扫描放开 mmap"的问题随之消失。

**B. 删除向量**

- 每段一串带版本的位图，稀疏期用有序行号，超过阈值转稠密。读者在语句开始时钉住版本。
- 一次修改涉及的旧位置按段聚合、排序后存进提交记录；超过阈值的超大删除写旁路文件，提交记录只留引用。

**C. 提交日志与表清单**（taibai 现在缺的脊柱）

- 每表一个只追加的提交日志，每次成功写入一条记录：`{版本, 新增数据, 删除向量更新, 索引更新}`。
- 内存里由它物化出**表清单**：当前版本可见的段列表，带行数、删除数、排序键范围、大小。
- 恢复 = 重放提交日志到最后一条完整记录。数据仍走 durable tail"从不回放"的设计，只重放极小的元数据。
- 现有的六本账都变成清单的派生物：footer 重写日志 V01/V02、索引墓碑与 `removed_keys`、`.invalid` 标记、`.progress.tbi`、tail 行删除 guard、catalog 行数。

**D. 主键索引**

- 热层是分片内存哈希，冷层复用现有的按需读块排序文件。写路径是批量 get-and-set：返回旧位置，写入新位置；键先排序以获得局部性。
- 每个改动来源都更新它：写入、删除、更新、memtable 落盘（位置从内存行批改指段内行号）、压缩（旧段位置改指新段位置）。不再有"快照过期就全表重建"。
- 唯一性只有一本账："索引里有没有这个键"。
- 内存参考：StarRocks 官方公式是每行约 9 字节固定开销加键本身再乘哈希表系数，千万行三列主键约 945 MB。亿级以上的表走持久索引，内存只放热分片。

**E. 写路径**

- `REPLACE INTO`：物化 → 键编码并排序 → 批内同键保留最后一条 → 写新行 → 索引批量 get-and-set 取旧位置 → 一条提交原子发布。
- `INSERT`：同一流程，get 到已存在的键就报重复，不写提交记录即回滚。
- `DELETE`：索引移除 → 旧位置进删除向量。`UPDATE`：删除加插入，同一个提交。
- memtable 的冲突行改为逻辑掩码，不再物理裁剪、不再重写 tail。行位置从此稳定，"REPLACE 会移动 memtable 行位置所以要拒绝有事务钉住的表"这个限制消失。
- 锁粒度：主键包含分区列的表按分区加锁，不同分区的 REPLACE 并行。主键不含分区列的表才退回表级锁。
- 大批量按固定大小切片（例如每片 65536 行）各自成一个行批，同一语句一条提交，内存有界。
- 新增 `INSERT OVERWRITE`：新数据写成新段，一条提交里退役被覆盖的旧段。
- 新增写入令牌：协议层批量请求带令牌，同一令牌重放直接返回上次结果。

**F. 读路径**

- 规划：清单里按排序键范围和分区裁剪段；整段已死的段直接不打开。
- 扫描：行组级摘要给出该组死行数。干净行组完全不看删除向量，整组已死直接跳过，脏行组解码后按位图 gather。字典和游程直通这类快路径按行组判定，不按段。
- 元数据聚合（`COUNT / SUM / MIN / MAX / GROUP BY` 折叠）用清单里的行数和删除数直接算，脏行组才定向解码。
- 结果：压缩过的数据读起来和纯追加的明细表没有区别，删除向量的开销只存在于"刚被改过、还没压缩"的那部分行组上。

**G. 压缩**

- 有界分层：小段彼此合并，按大小分层晋升；一次合并的输入是排序键范围重叠的一组相邻段，总字节有上限。聚簇表不再做整分区归并。
- 删除向量 100% 的段直接退役，只改清单、不重写数据。
- 合并输出新段、空删除向量、重新排序，一条提交里原子替换。
- 触发条件：段数、死行占比、总量。全自动后台运行，不依赖人工 `OPTIMIZE`。

**H. 复制与变更流**

- 提交日志就是 binlog：备库重放同一份日志得到相同版本，按版本号对齐校验。`DeleteFooterRewrite`（整份位图）退役。
- 行级变更流顺带获得：删除向量更新是删除事件，新增行批是插入事件。

## 3. 现状与目标的差距

| 部件 | 现在 | 目标 | 现在的后果 |
|------|------|------|-----------|
| 段身份 | 路径字符串。段头只有 magic、版本、时间戳、保留位（`segment/writer.rs:463`） | 段头带不可变段 ID | 压缩换文件后引用全部悬空 |
| 段内顺序 | 刷盘路径没有按聚簇键排序的步骤，靠 `OPTIMIZE` 重排 | 落盘即有序 | 没优化过的段裁剪效果差，压缩必须整分区归并 |
| 删除 | footer 位图，发布靠原地截断重写（`segment/reader.rs:639`） | 段外删除向量 | 每段至少 2 次 fsync，读缓存失效，与 mmap 冲突时重试到 10 秒 |
| 提交点 | 六本账各自有协议，没有单一原子点（`dml_insert/write.rs:139` 起的 REPLACE 全流程） | 一条提交记录 | 任何一本账失败都要靠 undo 逐本回滚，恢复逻辑分散 |
| 段清单 | 靠目录发现，`discover_segments` 有 39 处调用 | 内存清单 + 提交日志 | 每次查询都读目录；整段已死也无法在规划期跳过 |
| 主键索引 | 派生结构：基座 + 增量 + 墓碑 + `removed_keys`，过期即全表重建（`index_manager.rs:483`） | 权威、增量、永不全表重建 | 压缩或 DDL 之后下一次写入退化为 O(表) |
| memtable 冲突 | 物理裁剪 + 重写 tail（`dml_delete.rs:491`） | 逻辑掩码 | 整批拷贝；有事务钉住的表拒绝 REPLACE |
| 锁 | REPLACE 一律表级宽锁 | 分区级（主键含分区列时） | 一个分区的修正阻塞全表写入 |
| 整块重算 | 先范围 DELETE 再 INSERT，两步不原子；只有 `TRUNCATE / DROP PARTITION` | `INSERT OVERWRITE` | 重算期间读到中间状态；范围删除要改很多段的 footer |
| 幂等重放 | 无 | 写入令牌 | 任务重跑产生重复数据，只能靠逐键 REPLACE 兜底 |
| 压缩 | 聚簇表整分区归并（`compactor/rewrite.rs:229`） | 有界分层 | 年分区上一次 OPTIMIZE 是全量重写，只能人工触发 |

分区粒度是零代码就能改善的一项：按天或按月重算的表用 `DAY` / `MONTH` 分区，覆盖和锁的范围才小得下来；`YEAR` 只适合纯追加的归档表。

## 4. 工作区草稿的定位

草稿（`storage/core/tombstone.rs`）只覆盖了原则 2，而且实现有阻断级问题，v1 里已逐条列过，这里只留结论：

- 压缩器不认墓碑日志（`compactor/rewrite.rs:102`、`runs.rs:79`、`clustered.rs:58`），被替换的旧行在压缩后复活成重复数据。
- 墓碑发布没接事务水位仲裁（`dml_insert/write.rs:229`），进程在提交前被杀会丢行。
- 探测结果为空被标成 fallback（`write.rs:1647`），无冲突的 REPLACE 走全表扫描。
- 追加即整文件重写（`tombstone.rs:134`），逐行组重建全表墓碑集（`segment/reader.rs:455`），折叠聚合被整表关闭（`physical/planner.rs:1055`）。

即使把这四点都修掉，原则 1、3、4、5、6、7 仍然缺失。建议不并入主干，按第 5 节重做。

## 5. 建造顺序与验收

按依赖排，每步独立可上线、可与旧路径对账。

| 步 | 内容 | 验收 |
|----|------|------|
| 1 | 段 ID + 提交日志 + 表清单。清单先与目录发现并存，影子对账，一致后切换 | 两者清单逐段一致；`kill -9` 后清单版本正确 |
| 2 | 删除向量 + 可见性统一入口。REPLACE / DELETE / UPDATE 的段腿切换，footer 位图退出写路径 | 写入路径不再打开段文件做修改；现有删除相关测试全绿 |
| 3 | 主键索引权威化：get-and-set、落盘与压缩时同步改指、多层有序段 | 任意压缩或 DDL 之后不再出现全表重建日志 |
| 4 | 写路径：memtable 逻辑掩码、分区级锁、批量切片、`INSERT OVERWRITE`、写入令牌 | 见下方 1–3 |
| 5 | 落盘排序 + 分层压缩 | 见下方 4–6 |
| 6 | 复制改走提交日志 | 见下方 7 |

验收项，按真实表结构在临时实例上造数（`t_stock_profile` 宽文本逐股替换、`t_sector_daily` 三列唯一键、无唯一键的因子表、分钟线形状的大表）：

1. REPLACE 1 行、1 万行、100 万行的耗时只随批大小线性增长。
2. 主键表与同形状无键明细表的全表扫描耗时差异给出实测数字，目标是不超过 5%。
3. 表上留有 100 万条未回收删除时，干净行组的扫描与回收后无差异；脏行组的额外开销给出实测数字。
4. 一次有界压缩的字节量有上限，年分区上不再出现整分区重写。
5. 死行占比 100% 的段在不重写数据的情况下退役。
6. `INSERT OVERWRITE` 执行期间查询只能看到旧数据或新数据。
7. `kill -9` 注入在提交落盘前后两个窗口：恢复结果分别是全旧、全新；主备两库按版本号一致。

## 6. 代价与风险

- 这是存储层重构，不是补丁。周期以周计，需要按步灰度。
- 段格式有变化：段头加 ID，footer 删除段退役。可以新旧并存读、压缩时自然升级，也可以复用现有 `migrate` 工具做离线迁移，需要定一个。
- 主键索引占内存。亿级行表要么用持久索引，要么不建主键、走覆盖写或排序键去重。
- 分层压缩有固有写放大，靠阈值控制；高频更新又长期不压缩的表，删除向量会在读侧积累，必须有自动压缩兜底。
- 提交日志成为新的关键路径。它极小且只追加，但要有 torn-write 检测和定期检查点。

## 7. 需要确认

1. 是否认可第 2 节的目标架构，并按第 5 节的顺序立项。
2. 段格式迁移方式：新旧并存自动升级，还是离线迁移工具。
3. 现有按 `YEAR` 分区且需要重算的表，是否改造成 `DAY` / `MONTH`。
4. 幂等重放和迟到数据去重两种场景是否真实存在，决定写入令牌与摄入期去重做不做、排在哪一步。

### 确认结果（2026-12-13）

1. 认可，按第 5 节的顺序做。
2. 新旧并存、自动升级：段头的 ID 位旧版本不读，新旧段可以并存；旧段第一次被删行时补写 ID，旧的 `<段>.del` 日志在启动时收尾一次。不需要离线迁移工具。
3. 分区不改。
4. 没有单独确认，按推荐做法执行：写入令牌随步 4 实现；摄入期按时间戳和键去重先不做，等有真实场景再排。

## 8. 实施进度

> 2026-12-13 开工。每步合并主干后更新本节。数字都是同一台开发机（Windows，NVMe，release 构建）上主干与改动版各跑一遍的实测，程序是 `examples/delete_vector_bench.rs`（`cargo run --release --example delete_vector_bench [行数]`）：单段表，主键 `id INT64`，每类 300 条单行语句。运行之间的抖动有一两成，看量级不看个位。

### 已完成：步 2 删除向量 + 可见性统一入口

- **段 ID**：段头 16 字节随机 ID。删除向量按（表目录，段 ID）寻址；升级前落盘的旧段第一次被删行时原地补写。
- **删除向量**：每段一份「已删行号」集合，稀疏时是有序行号，超过 1024 行或密度超过 1/32 转成位图；修改和合成都按连续行号区间做整字运算，整段删除也只是一个区间。
- **日志**：每表一个只追加文件 `<表目录>/deletions/dv.log`。一条语句涉及的所有段写一条记录、fsync 一次，之后才一起切换内存，所以要么全部生效、要么全不生效。多腿语句（UPDATE / REPLACE / 事务提交）带新行的持久化水位，启动重放按水位裁决。
- **footer 位图退出写路径**：段文件不再因为删行被重写，也不再有为放开 mmap 而做的等待。
- **读缓存**：发布删除向量不丢读缓存。缓存里的 reader 原地换成共享同一份数据、只换了删除视图的兄弟，段元数据快照只把删除行数改新，都不重读文件。
- **读视图新不新的判定**（合并后补的修复）：升级前落盘的旧段，第一次被删行时才补写段 ID。补写之前打开的读视图攥着全零 ID，补写之后登记的删除它永远对不上，却会被一直当成「没有删除」的新鲜视图。现在读段头之前先记下这张表的补写序号，补写一次加一，全零 ID 的视图只认序号；读段头和补写段 ID 之间加了读写门，不会读到写了一半的 ID。
- **索引文件的加载与发布互斥**（合并后补的修复）：主键索引重建或压缩发布时，先换基座文件，再按路径撤掉增量和进度文件；缓存未命中的加载原先「先查在不在、再读」，撞上就报找不到文件。并发查询和并发索引重建同时跑时偶发（新加的并发测试在全量里跑三次撞上一次）。现在加载和发布走同一把锁，也读不到「旧基座 + 已撤掉的增量」这种缺条目的状态。
- **I/O 错误不再触发段隔离**（顺带加固）：打开段文件时的 I/O 错误只说明文件此刻被占着或正被替换，不说明它坏了。原先一律按损坏处理、把文件改名隔离，一个健康的段会从此从查询里消失；现在隔离只留给解析错误。
- **配套**：备份工具带上 `deletions/`；旧版本的 `<段>.del` 日志只在启动时收尾一次；段检查工具显示段 ID 和删除向量里的行数。
- **测试**：库单测 961 个、集成测试 59 个二进制 392 个，全部通过。

| 指标 | 200 万行·主干 | 200 万行·本步 | 1000 万行·主干 | 1000 万行·本步 |
|------|------|------|------|------|
| 单行 DELETE | 32.9 ms | 13 ms | 58.3 ms | 17.9 ms |
| 单行 UPDATE | 31.9 ms | 31 ms | 48.0 ms | 47.3 ms |
| 单行 REPLACE INTO | 56.3 ms | 35–40 ms | 88.6 ms | 41.7 ms |
| 900 条单行变更后的全表扫描 | 39.5 ms | 15–32 ms | 308.8 ms | 73.7 ms |
| 批量 DELETE 10% | 249 ms | 92–265 ms（抖动大） | 未跑到 | 74.8 ms |
| 变更后与逐行推算对账 | 一致 | 一致 | **多 1 行**（5 次里 2 次） | 一致（5 次） |
| 重启后核对 | 未跑到 | 全部还在 | 未跑到 | 全部还在 |

### 已完成：步 1 提交日志 + 表清单（影子 → 读/写/压缩决策 → 重启只重放）

清单已覆盖读路径、写校验、压缩与查询规划的段枚举；打开 `TAIBAI_MANIFEST_READS=1` 后提交持久化，重启只重放不再 bootstrap 目录。默认关闭，`TAIBAI_MANIFEST_SHADOW=1` 只记影子、读仍走目录。

- **模块**：新增 `src/storage/manifest/`（`types` / `log` / `reconcile` / `shadow`），并在 `storage/mod.rs` 注册。
- **身份**：清单按段 ID 定址，不按路径。段头从创建那刻就写随机 ID（`encode_segment_header`），压缩换名、DDL 搬迁不改它，路径只是此刻的物理位置。
- **记录**：`Commit { version, added, retired, deleted }` 一次提交的段变化原子可见；`Snapshot` 全量取代之前的记录。版本单调、更旧的 `Commit` 忽略（不复活已退役段）、`Snapshot` 无条件覆盖。
- **日志**：`<表目录>/manifest/commit.log`，沿用删除向量日志的帧格式（`长度 u32 | CRC32 u32 | 载荷`）；撕裂尾截断，已发布记录坏 CRC 直接报错，检查点用临时文件 + fsync + 原子改名。
- **影子记录（`shadow`）**：两个入口，都追加到同一条提交日志。
  - `sync`：结构变化后按「当前已封存段身份」与清单求差，目录有清单无的记 `added`（连同该段此刻的物理行数与删除数）、清单有目录无的记 `retired`，一条提交覆盖一次变化。差异由目录反推，漏掉某个发布点的通知也能在下一次对账补齐。已接入四类发布点：运行时封存、压缩替换/退役、直接段写入、持久化尾段落盘。
  - `record_deleted`：每条删除语句发布删除向量后，把变化段的最新删除数并入一条提交（只记已在清单里的已封存段，活动段跳过）。
- **行数作参考、删除数可对账**：这个引擎会把低于阈值的已封存段重新打开继续追加（实测同段从 5 行涨到 9 行），行数不是不变量。新增段时打开段读一次真实行数/删除数为种子（常态只打开新封存的那几个，首次对账是重启后的一次性代价）；此后清单不再比行数。删除数只经删除向量发布变化，是可对齐的不变量，因此对账口径为「身份 + 路径 + 删除数」。
- **删除数为什么不跟封存一起补**：删除是语句级的，两次封存之间可能夹着成百上千条 `DELETE`；等下次封存才记会让删除数长期落后。活动段上的删除不进清单，但活动段封存时 `sync` 用 footer 的当前删除数为种子，累积删除不丢。重启后本进程第一次 `sync` 会把全部已封存段的删除数校正一遍，补上崩溃窗口里非持久提交可能丢掉的尾。
- **对账**：`reconcile_deleted` 比段集合、路径与删除数（不比行数），是 `manifest_reconcile` 的现用口径。被重新打开追加的活动段、正处封存中的段会短暂离开「已封存集合」但磁盘上仍在，对账把它们算作存在、不比删除数，只把磁盘上彻底没有的段报为丢失。
- **长跑零漂移**：`tests/manifest_drift_test.rs` 关掉后台自动压缩，混跑 8 轮「插入→落盘→删除→更新→替换」并在每个检查点对账，再重启后继续删除/替换，全部零漂移（连跑多次稳定）。全流程 3 秒。
- **测试**：22 个单测覆盖编解码往返、重放语义、撕裂尾、坏 CRC、检查点覆盖、影子求差与重启重放、删除数合并提交、对账忽略行数漂移但报删除数漂移、临时活动段不算丢失；`tests/manifest_shadow_test.rs` 用真实段验证封存、压缩替换、以及一次 `publish_deletes` 后删除数并入提交且对账一致。全库 985 个单测通过（4 个 ignored）。
- **读路径翻转（`TAIBAI_MANIFEST_READS=1`，隐含影子记录）**：扫描快照的段列表改为「清单里的已封存段 ∪ 内存里的活动/封存中段」，存在性过滤、排序、去重后交给目录租约，读到一半的替换/删除仍靠租约保证文件不被删。目录发现仍保留为 bootstrap 来源：
  - 每表首次扫描做一次全目录发现，有任一旧段（无段 ID）或段头读失败就为该表退回目录发现；此后任何提交失败、段头读失败也自动退回，读路径不会因清单不可用而报错或缺段。
  - 两次封存/替换之间的两个发布窗口用显式提交关掉：封存线程在段离开活动集合前、持久化尾段改名后都在落盘前把该段记入清单（`add_sealed`），读路径不会看到「内存已放手、清单还没记」的缝。
  - 压缩替换在旧段可被物理删除之前，用一条提交原子完成「加新段、退旧段」（`replace_sealed`），并发扫描只会看到替换前或替换后的完整状态。清单读路径下若遇到无法定址的旧段，`sync` 直接报错并退回目录，绝不把它当退役段漏掉。
  - 回归：`tests/manifest_reads_test.rs` 跑插入→落盘→删除→更新→替换→再落盘→重启→继续删除，全表扫描与目录发现一致，并断言替换后清单读路径只剩新段。
- **写入与压缩决策也走清单**：`SegmentManager::visible_segment_paths` 统一给出「清单已封存段 ∪ 内存活动/封存中段」，`discover_visible_segments` 在其可用时直接返回该集合、不可用时退回目录发现。接入三类决策：
  - 写入校验：唯一约束/主键冲突回退扫描（`dml_insert/constraints`、`replace` 的冲突腿）、索引增量构建、DELETE/UPDATE/事务 DML 的段枚举，不再每语句扫一遍目录。
  - 压缩与维护：维护快照的周期性对账源改为可见段集合，压缩规划消费的段列表因此与读路径同源。
  - 查询规划/统计：点读资格判断、聚合元数据折叠、ANALYZE 统计用的段快照，同样按清单枚举。
  - 段名分配仍扫目录：`max_segment_seq_by_scan` 必须看到所有已占用文件名（含已退役未删）才不会重名，这是分配语义不是可见性决策。
  - 回归：`manifest_reads_test` 增加压缩（多段 + 删除向量后 `OPTIMIZE` 仍零漂移）与唯一约束（封存段、压缩后、重启后的重复键都被拒）两条用例。
- **清单持久化，重启只重放**（步 1 收尾）：打开清单读路径后，每次提交在追加记录前落 `<表目录>/manifest/durable` 标记并 fsync，记录本身也 fsync；重启时 `replay_ready` 见到标记就直接信任重放结果（`trust_replayed`），不再扫描目录做 bootstrap。没有标记、日志损坏或读失败时退回目录 bootstrap，并用 `DIRECTORY_BOOTSTRAPS` 计数器可观测。回归：`tests/manifest_replay_test.rs` 断言重启后可见段完全来自重放，且 bootstrap 计数器在扫描前后都不增加。
- **主键索引权威化，压缩/DDL 后不再全表重建**（步 1 收尾）：
  - 段路径即索引位置的身份。新增持久化序号高水位 `<表目录>/.segment-seq.hwm[.<分区键>]`（按命名空间，分区键字节转义；超长加 FNV-1a 后缀），已删除段的序号永不再分配——否则陈旧索引条目会对着同名的另一世段通过活性检查。`next_segment_path` / `next_partition_segment_path` / `next_segment_path_by_scan` 先抬高水位再交出路径。
  - 压缩退役输入段并递增内容纪元后，探测端的 `refresh_stale_unique_index_state` 只扫新段补条目；指向退役路径的旧条目由活性检查判死。自动压缩、日终压缩、`OPTIMIZE TABLE`（全表）与 `REPLACE` 冲突定位改走这条增量路径，不再调 `rebuild_table_location_indexes_two_phase`。
  - TTL 物理删行同样不再重建：压缩/DDL 触发前先把位置索引追平到段尾，再追加 `RetiredPath`（记录 4）退役被删段的每个位置，探到即判死。追平时每行先写 `PlaceholderRetire`（记录 5）再写真实位置条目——写入时落下的"空路径占位条目"没有段可退役，必须由落盘后的真实位置取代，同键的其它真实位置（历史重复行）保持不变。
  - 唯一索引位置查询遇到已退役段时过滤该组条目，而不是退回全表重建（段路径不复用后，「文件不存在」就是死条目）。
  - 占位退役的次序语义：`PlaceholderRetire` 只抹掉此前写入的空路径占位；若同键在退役记录之后又追加了新占位（DELETE 后重插进 memtable），新占位必须让该键的退役标记失效，否则增量合并会把这个新占位一并吞掉，键短暂失去存在标记、允许重复。重放与内存两路都按「新占位覆盖旧退役」处理；单测 `placeholder_reinsert_after_retirement_survives_decode_and_replay` 钉住解码与流式合并两条路径。
  - 回归：`tests/index_maintenance_test.rs` 用删除向量逼出真实重写，断言 `OPTIMIZE`、`REPLACE`、删除后重插、重启后校验全过程的全表重建计数不变，同时约束与扫描结果正确；TTL 用例（整段过期 + 存活段）断言整段物理删除后键立即可重插、存活键仍被拒、重启后同样成立且零重建；`seq_allocation_test` 断言删除段文件后重启也不会重发同一序号。
  - 收尾验证：`cargo test` 全量 1389 通过、0 失败。

### 已完成：步 4 之一 `INSERT OVERWRITE`（写路径）

- **语义**：`INSERT OVERWRITE INTO t [列] VALUES ...` 与 `INSERT OVERWRITE INTO t [列] SELECT ...`（`Hive`/`Hive`-SQL 形状）。按源数据所覆盖的分区整体替换：被覆盖分区里的旧行全删、新行全插，未覆盖分区原样保留。整表无分区的表就是整表替换。空源数据是空操作。
- **复用 REPLACE 的原子影像协议**：`src/sql/execution/dml_insert/overwrite.rs` 与 REPLACE 同一条流水线——取约束条带锁 → 先在不显形的内部事务里把新行写进 memtable（收集持久化水位）→ 被覆盖段的全删按**一条** `Provisional(watermark)` 语句发布（位图是「footer 现态 ∪ 删除向量」的完整终态）→ 新行落到 memtable 的逻辑掩码按视图坐标遮蔽 → 提交内部事务 → 释放锁后才能结算删除。读者在整条语句执行中要么看到全旧、要么看到全新。
- **分区判定与 writer 同源**：被覆盖分区由 `partition_row_indices(table_meta, batch)` 按行算出，段侧用 `parse_partition_key(文件名)` 得分区键（普通段回退为 `""`，与写入端的分区桶一致）；分区的活跃 writer 缓冲行在读 `open_reader_cached` 时先落盘，不会漏行。
- **删除位图**：每段构造全 1 位图，尾部多余位按 `row_count` 掩掉。读比较与计数都按 `row_count` 截断，带掩尾的全 1 位图是正确的。
- **作用域限制**：分区表要求主键/唯一键**都包含分区列**，否则一个键可能跨分区冲突、覆盖无法保持分区语义，直接拒绝并给出列名。无键明细表不在此列。
- **索引维护**：被整段删掉的段按路径退役（`retire_segment_paths`，O(#段)）；被覆盖到的 memtable 键按索引逐个 `remove_unique_index_keys`（空路径占位条目没有段可退役，只能按键删）；主键缓存失效；新键的存在条目**最后**发布，避免同键标记被自己刚发的新条目挤掉。任一步失败降级为整表索引快照失效，宁慢不错。
- **事务限制**：显式事务内执行直接拒绝（该语句本身要原子替换一整个分区，不适合再包一层）。表被事务 pin 住时也拒绝，与自动提交 DML 的既有规则一致。
- **入口**：`engine/core.rs` 新增 `exec_insert_overwrite_stmt`（VALUES）与 `exec_insert_overwrite_select_stmt`（SELECT 批转字面量行后走同一条路径）；权限沿用 DELETE 权限（覆盖含删除语义）。
- **测试**：`tests/insert_overwrite_test.rs` 7 条——非分区整表替换、二次覆盖无残留、分区覆盖保留其它分区且旧主键可复用、`INSERT OVERWRITE ... SELECT`、主键不含分区列被拒且表为空、唯一键旧值解禁而新值仍被占、显式事务内被拒、空源为空操作。全绿；库单测 989 通过，约束/删除/可见性/索引/事务/更新各套件全绿。

### 已完成：步 5 落盘排序 + 有界分层压缩

- **落盘按排序键写**：每张表的 `CLUSTER BY` 列在 `TableSegmentState` 上登记（与 `COMPRESSION_LEVEL` 覆盖同生命周期：建表、改表、改名、启动播种、各写入入口都经 `set_table_write_hints` 一次设好）。memtable 冻结落盘时，把合并后的批按排序键做一次稳定排序再写段（`batch_writer::sort_flush_batch_for_cluster_key`）；已有序的批不动，键在批 schema 里解析不到时安全跳过。稳定排序保留「后写入的行遮蔽先写入的重复键」这一既有顺序语义。排序后每个 row group 的 zone map 收紧，`COUNT/MIN/MAX` 折叠和行组跳过都受益。
- **有界压缩（验收 4）**：后台压缩不再整分区重写。`rewrite.rs::select_compaction_inputs` 给每个段分类：`MustRewrite`（带墓碑或整段 TTL 过期）、`Fragmented`（碎片多）、`MergeSmall`（偏小，且要有伴：同组有 `MustRewrite`/`Fragmented` 或至少两个小段）、`FullyDead`（只退役）、`Keep`。按（类别、删除行数降序、文件大小升序）取脏的先处理，单次上限 `BOUNDED_COMPACTION_MAX_SEGMENTS = 64` / `BOUNDED_COMPACTION_MAX_BYTES = 2 GiB`，选完再按路径序还原给输出。年分区上删几行只重写脏段。`OPTIMIZE TABLE` 仍按契约做整分区合并（排序输出），不走有界选择。
- **整段死亡零解码退役（验收 5）**：两条路径都把 `deleted_row_count >= row_count` 的段从解码输入里剔除，只随替换提交原子退役（`replace_segments_with_tmp` 一条提交加新段、退全部输入）；只剩死段时走 `AllDropped` 直接退役。排序路径原先「单干净段跳过」与 `table_is_clustered` 门槛一并去掉，冷表 `OPTIMIZE` 也能退役死段。
- **测试**：`compactor_test` 41 条全绿，其中改写/新增——`delete_cleanup_on_clustered_table_rewrites_dirty_segment_only`（只读 1 段、写 1 段、干净段原样保留）、`delete_cleanup_retires_fully_dead_segment_without_reading_it`、`delete_cleanup_with_only_fully_dead_segments_writes_nothing`、`optimize_retires_fully_dead_segment_without_decoding_it`；`batch_writer_test` 新增 `flush_sorts_unsorted_memtable_by_cluster_key` 与 `flush_without_cluster_key_preserves_insert_order`（14 条全绿）。原 `delete_cleanup_on_clustered_table_still_merges_full_partition` 钉住的是本轮特意去掉的整分区重写不变量，按验收 4 改写为「只重写脏段」。

### 已完成：步 4 之二 REPLACE 分区级锁

- **适用条件**：表是分区表，且主键和每条唯一约束的列集合都包含分区列，且批次每行都能算出分区键。此时冲突键只可能落在新行所在的分区里，加锁范围收窄到这些分区（`with_partition_set_mutation_lock`）；否则退回表级宽锁。
- **要点**：memtable 冲突计划、段腿墓碑改写、提交发布涉及的对象都只在本批行所在分区内，分区集锁恰好覆盖它们的并发写入；checkpoint 候选 memtable 的抽取按同一分区集过滤，不在未持锁的分区上做 flush 选型。锁外路径（`prepare_replace_location_indexes`）原本就容忍并发失效，命中时返回可重试的 stale 错误。锁序用例 `lock_order_test` 的源码切片锚点随重构成 `replace_body` 闭包。
- **测试**：`replace_partitioned_table_with_partition_column_in_primary_key`（`PRIMARY KEY (d, id) PARTITION BY DAY(d)`：memtable 冲突、FLUSH 后段上冲突、重启后计数与值与预期一致）；`replace_scoped_to_target_partition_does_not_take_table_wide_lock`（持有无关分区锁时 REPLACE 照常完成；把判定改成恒退表锁后该用例 10 秒超时失败，判别力已验证）。

### 已完成：步 4 写入令牌（幂等重放）

- **协议**：新增 `MSG_TYPE_BULK_INSERT_COLUMNAR_TOKEN = 0x2C`，载荷 `[u64 token LE][内层 0x23 载荷]`。编解码器把它和普通列式批量同列为 bulk：解码不做 zlib 嗅探（帧首字节是令牌，低字节撞 0x78 也不会被误当压缩头），编码不二次压缩，消息大小走 `max_bulk_message_size` 上限。短于 8 字节的帧直接回错误帧。
- **服务端**：`handler::run_bulk_insert` 抽出公共尾巴（日志、慢请求 WARN、OK/ERROR 封装），普通与令牌两条入口共用；令牌路径解出 token 后调 `Engine::exec_bulk_insert_payload_token`。
- **引擎**：`bulk_tokens::BulkTokenCache` 记 `(库, token) -> (载荷指纹, 行数)`，TTL 600 秒、上限 4096 条（超限逐出最旧）。相同令牌 + 相同载荷 → 直接返回上次行数，不重复写；相同令牌 + 不同载荷 → 显式协议错误（「already used with a different payload」），不会被静默当成重放。令牌请求由 `bulk_token_gate` 串行化，两个并发重试不会都观察到「新令牌」而各写一遍。
- **客户端**：`Client::bulk_insert_columnar_token(token, payload)`；`pipeline_bulk_insert_columnar` 保持无令牌、不自动重试写入。
- **测试**：缓存单测 4 条（重放、冲突、按库隔离、容量逐出）；编解码 3 条（令牌首字节 0x78 不被嗅探、不二次压缩、走 bulk 大小上限）；handler 1 条（重放同回行数、换载荷报错、短帧报错）；`tests/direct_bulk_multi_session_test.rs` 2 条（重试后 `COUNT(*)` 仍为首次行数；同令牌换载荷报错且表里只有首次数据）。全库单测 1002 通过（4 ignored）。

### 已完成：步 6 之一 清单提交镜像（主备版本对账，影子阶段）

- **事件**：新增 `ManifestCommit`（tag 9），载荷直接复用清单日志的记录编码（`manifest::log::encode_into` / `decode_from`），带 `db`、`table` 与整条 `ManifestRecord`。「版本 + 记录」一起走线：备机已经持有该版本时视为幂等重放，同版本不同内容按分叉硬错误处理。
- **主库出口**：清单的四个提交点（`sync`、`record_deleted`、`add_sealed`、`replace_sealed`）在落盘并应用后各镜像一条事件。复制主库启动时注册清单出口（`manifest::shadow::set_replication_sink`），此后影子清单强制开启，且提交一律 fsync——备机按版本号对账的前提是主库不能丢掉已发出的提交。
- **备机镜像**：`replication::manifest_mirror` 按 `(db, table)` 维护一份 `TableManifest`：只接受连号（收到 = 当前 + 1），更旧版本幂等忽略，同版本不同内容报「manifest conflict」，跳号报「manifest gap，需重新 bootstrap」。版本持久化在 `<data>/wal/replication_manifest_versions`（每提交 fsync + `atomic_replace`），备机重启后从已持久水位续号，不会把在途提交误判成断档。
- **测试**：事件编解码往返并入 `event_codec_round_trips`；镜像单测覆盖连号、幂等重放、同版本冲突、重启后从磁盘续号、按表隔离；`tests/replication_test.rs::standby_manifest_versions_align_with_primary` 端到端断言「备机镜像版本 == 主库清单日志重放出的版本」。全库单测 1003 通过（4 ignored），复制相关集成测试全绿。
- **这一片仍是影子**：结构数据当时继续走 R1 事件（`SegmentUpdate` / `SegmentsReplaced` / `SegmentsRemoved`），镜像只证明两端的提交序列一致。（步 6 之四已把删除位图与 memtable 退休并入提交侧车；步 6 之五把结构替换/退役也并入提交并删掉了 `SegmentsReplaced` / `SegmentsRemoved`。）

### 已完成：验收 1–3 实测（`examples/stage2_acceptance_bench.rs`，release）

单机、临时数据目录、`cargo run --release --example stage2_acceptance_bench`，每项独立建表造数。

- **验收 1：REPLACE 线性**。20 万行主键表逐股替换：1 行 63.1 ms（几乎全是单语句固定成本：锁 + 清单提交 fsync），1 万行 94.1 ms（9.3 µs/行），10 万行 799.6 ms（7.9 µs/行）。增量成本随批大小线性、约 8 µs/行；小批从不回退到整表重建。
- **验收 2：主键表 vs 无键表全扫**。各 100 万行、同形状、`WHERE v % 7 = 0`（不可折叠，必须真解码）：主键表 32.979 ms，无键表 31.819 ms，比值 **1.036**，目标 ≤5% 达标。主键索引只作用于写入定位，扫描路径零额外开销。
- **验收 3：100 万条未回收删除**。年分区表 `t_del` 两个分区各 100 万行，删掉 `day=20270101` 隔行 100 万条（118.0 ms），表上保留未回收删除：干净行组扫描 21.842 ms、脏分区扫描 21.527 ms（持平，删除向量按行组过滤，不放大读放大）；对照表 24.323 ms。`OPTIMIZE` 回收 100 万删除向量耗 231.6 ms，回收后同分区扫描降到 4.585 ms——删除成本只在回收时按量结算，不在每次读时支付。

### 已完成：步 6 之二 清单提交对账（备机物理状态校验）

- **提交断言 → 本机对账**：`manifest_mirror::apply_record` 在应用新提交时返回它断言的事实——新增段的稳定 ID 与镜像里的相对路径、每条删除数变化的目标值与镜像已知的段路径；旧版本幂等重放返回 `applied: false`、不带效果。备机 applier 在每条新提交后调 `standby::verify_manifest_effects`：本地已存在的段，段头 ID 必须等于提交里的 ID；删除数提交的目标值必须等于本地删除向量报出的删除行数（`open_reader_cached().deleted_row_count()`，即 footer ∪ 向量）。文件尚未送达（R1 段事件在流中居后）或镜像从未登记该段（bootstrap 播种）时跳过，不算失败。
- **分歧的处理**：累计到 `standby::divergence_count()`、打 ERROR，并拒绝推进 applied seq——applier 按既有策略断开重连，不会把一次已证明不一致的提交带进崩溃恢复水位。
- **为什么现在做**：影子阶段只证明「两端提交序列一致」；这一步把提交日志变成删除计数的权威来源，备机每收到一条提交都必须用本机物理状态认账，后续结构事件切换才有可依赖的对照面。
- **测试**：镜像单测扩展为断言 effects（新增段 ID/路径、删除数变化携带镜像路径、重放无效果）；新增 `standby::tests::manifest_cross_check_flags_id_and_delete_count_divergence`（错 ID、错删除数报错；缺失文件与未知镜像路径跳过）；`tests/replication_test.rs` 两条端到端（DELETE / UPDATE / OPTIMIZE / DDL 全流程 + 版本对齐）全绿，证明正常流不产生误报。

### 已完成：步 6 之三 提交驱动的段搬运与退役

- **新增段由提交搬运**：备机应用一条新提交时，`CommitEffects.added` 里的段若本地不存在，立即走 `REPL_SEGMENT_FETCH` 拉字节、tmp+rename 原子落盘；已存在则跳过（段名复用被写入端的 `.segment-seq.hwm` 禁掉，文件存在即最新）。拉取遇 `REPL_SEGMENT_GONE` 说明主库已把它退役，流里稍后的退休事件负责行数据，跳过不算失败。
- **退役段由提交清删**：`CommitEffects.retired` 携带镜像清单里该段 ID 对应的相对路径（镜像不认识的段跳过），备机据此删除本地段文件、元数据侧车和挂起的删除位图重放；当时与后续 `SegmentsReplaced`/`SegmentsRemoved` 的删除幂等重叠（这两类事件已在步 6 之五退场，退役段路径改由 `ManifestCommit.retired_segments` 侧车直接携带）。
- **对账更紧**：搬运发生在 `verify_manifest_effects` 之前，正常路径下提交新增的段已经落盘，段头 ID 必须与提交一致；此前「文件尚未送达就跳过」的分支只剩 bootstrap 播种等边缘情况。
- **R1 事件不退场**（当时状态；步 6 之四已把这两类信息并入 `ManifestCommit` 侧车，`DeleteFooterRewrite` 退场；步 6 之五退场 `SegmentsReplaced`/`SegmentsRemoved`）。
- **测试**：镜像单测补退役路径断言（版本 4 退役已知段 → `retired == ["seg_00002.dat"]`，冲突用例改到同版本不同内容）；`tests/replication_test.rs` 两条端到端（DELETE / UPDATE / OPTIMIZE / DDL 全流程 + 版本对齐）全绿。

### 已完成：验收 7 之一 硬杀窗口（`INSERT OVERWRITE`）

- 新增 `tests/kill9_acceptance_test.rs`：用真实子进程起服务，30k 行 `INSERT OVERWRITE` 在飞行中 `kill -9`（Windows TerminateProcess / unix SIGKILL，不走优雅关闭），8 轮、杀点 10–250 ms 随机分布在解析/暂存/段墓碑/提交/回执窗口。重启后断言表状态只能是旧一代或新一代（行数、`MIN/MAX/SUM` 精确匹配），从未出现半新半旧或空表。
- 实测 8 轮两种结果都出现过（4 轮保留旧代、4 轮推进到新代），证明杀点确实落在提交点两侧。
- 主库自身被硬杀后事件环为空：落后的备机由步 6 之四的在线 bootstrap 自动重建（见下文「已完成：步 6 之四」）。

### 已完成：验收 7 之二 备机硬杀恢复（`tests/standby_hard_kill_test.rs`）

- 两个真实子进程：主库 `role: primary`、备机 `role: standby` 指向主库，配置文件驱动。主库连续执行 5 轮 1 万行 `INSERT OVERWRITE`，备机在应用途中被 `kill -9`（杀点 10–190 ms，覆盖 tail 追加、侧车变更、段拉取与清单提交窗口），随即重启。
- 每轮断言：主库自己的语句已完成；备机重启后从持久化 `replication_applied` 水位续传，在不做任何 bootstrap 的情况下收敛到新一代（行数、`MIN/MAX/SUM` 精确匹配），且与主库当前状态逐项相等。5/5 轮通过。
- 这条覆盖的是 applier 的崩溃安全：重放 TailAppend 的 LSN 去重、侧车按代次覆盖、段拉取的 tmp+rename、清单提交镜像的版本幂等，全部在硬杀下成立。

### 已完成：验收 7 之三 主库硬杀后主备版本对齐（`tests/standby_bootstrap_test.rs`）

- **漏洞**：`RepLog` 每 256 个事件才持久化一次 `replication_seq`，同时主库硬杀后事件环为空。旧备机的 applied 水位若不超过磁盘上滞后的 `replication_seq`，重启后的主库会在修复前的实现里误判为「无缺口」直接续传，丢掉硬杀窗口内已落盘的事件，后续清单版本跳号时主备分叉，且不触发在线 bootstrap。
- **修复**：主库启动改用 `RepLog::new_primary`，在 `persisted + 256` 预留一个持久化窗口的 seq 间隙并立即落盘，`next_seq` 从间隙之上开始。任何前代主库下备机可能应用的 seq 都必然小于重启后的环下界，经 `events_after` 触发在线 bootstrap，强制从一致切点重建。
- **测试**：主库配置 `ring_capacity: 16`，先建表 `t`（主键列）并写入第 0 代后起备机收敛。主库发起第 1 代 `INSERT OVERWRITE` 的异步语句，随机延迟 10–249 ms 后 `kill -9` 主库并中止客户端任务；重启主库断言恢复状态只可能是第 0 代或第 1 代。等待主库日志的在线 bootstrap 计数 +1，断言备机收敛到与主库重启后状态精确相等，且主库清单版本（`main/t/manifest/commit.log` 重放）与备机 `wal/replication_manifest_versions` 镜像版本相等。随后再写下一代，再次断言备机状态与主库精确相等、主备清单版本对齐。
- **并行隔离**：备机清单镜像状态改为按数据目录登记（与主库出口一致），同进程并行运行多条复制端到端用例时互不串台。

### 已完成：验收 6 并发读原子性（`tests/insert_overwrite_visibility_race_test.rs`）

- 进程内单引擎 + 独立读线程：2 万行主键表 `FLUSH` 成单段作为第 0 代，读线程用自己的 `Session` 连续跑 `SELECT COUNT(*), MIN(v), MAX(v), SUM(v)`，只接受「恰好一整代」的快照——行数等于固定值、`MIN(v)` 是代数基址的倍数、`MAX(v) = MIN(v) + ROWS - 1`、`SUM` 与连续 id 的和一致。行数不对、两代值混在一起、空表，任何一样都立即失败并打印观察到的四个值。
- 主线程连续 8 轮 `INSERT OVERWRITE`（每轮 2 万行，代数基址相隔 100 万，值域不重叠），每轮前清段读缓存，逼并发读在语句窗口里重开段而不是钉住旧视图。第 1 轮删的是段内行（删除向量腿），之后每轮删的是上一代 memtable 行（逻辑掩码腿），两条删除路径都在并发扫描下跑。
- 每轮语句返回后同会话核对状态恰好是新一代；停读线程前断言扫描次数超过轮数、且读线程确实观察到最终代——保证它不是全程只看到第 0 代空转。
- 实测通过（约 3 秒），8 轮里并发读从未观察到半新半旧、丢行或空表，查询零报错。

### 已完成：步 6 之四 在线 bootstrap / 断档自动重建（`tests/standby_bootstrap_test.rs`）

- **切点采集**（`replication::bootstrap::capture`）：在数据库级宽变更闸内逐表 flush memtable/持久 tail、seal active writer，再等提交通道水位（新增 `CommitCommand::Watermark` / `TailCommitter::sync_watermark` / `BatchWriter::sync_commit_watermark`），记 `rep_seq` 为切点。闸内读各表清单版本（`manifest::log::read` + replay）与已封存段（读者行数 + 完整可见删除位图，footer ∪ 删除向量）；catalog/auth 在闸外读——它们的快照事件先于保存发布，切点后的拷贝幂等。
- **载荷**：新增消息 `REPL_BOOTSTRAP_BEGIN`（0x76，`BootstrapCut::encode`：seq、db、catalog/auth 字节、逐表版本 + 段名/行数/位图）与 `REPL_BOOTSTRAP_DONE`（0x77，空载荷）。
- **主库会话**：`handle_repl_hello` 的 `events_after` 落后分支不再报错，改为采集切点并回 BEGIN（记住切点 seq，不启桥）；`handle_repl_bootstrap_done` 校验并持久化（`note_standby_applied(seq)`）切点，在切点 seq 启动实时桥。备机安装期间环又滑过切点时重采一次快照。
- **备机安装**（`standby::apply_bootstrap`）：清空该库本地表（热段缓存、tail drain、状态句柄、读视图、索引状态、内存表、表状态、删除向量/影子注册，再删目录），写 catalog/auth 并重载；逐表重置后按段 `REPL_SEGMENT_FETCH`、原子落盘并校验行数，切点位图按绝对位图 `publish_deletes(Final)`，播种清单镜像版本，持久化 applied = 切点 seq，回 DONE。`SEGMENT_GONE` 的段跳过（退休事件在切点之后流过，替换/删除自会收敛）。
- **测试**：主库 `ring_capacity: 16`，备机初始收敛后硬杀，主库再写 10 代 `INSERT OVERWRITE`（各带 FLUSH）把备机水位挤出环；重启备机后自动 bootstrap 收敛到最新代（断言主库日志出现「serving an online bootstrap」），随后再写一代验证实时桥从切点续上。实测约 8 秒。
- 这一步同时解锁验收 7 的主库侧：主库硬杀后事件环为空，重启的备机会自动走在线 bootstrap，不再需要冷备份。

### 已完成：步 6 之四 复制旁挂信息并入清单提交（删除位图 / memtable 退休）

- **事件收敛**：`DeleteFooterRewrite` 事件退场。删除位图与 memtable 退休清单改为 `ManifestCommit` 的两个可选侧车：`bitmaps: Vec<ManifestCommitBitmap>`（段名、绝对位图、删除数）与 `retired_memtables: Vec<ManifestCommitRetirement>`（memtable ID → 它落入的段）。编码在清单记录之前加一段长度前缀的侧车区，事件仍自描述。`SegmentUpdate` 只剩 `db/table/segment/kind`。
- **载体提交**：没有自然提交可搭时（只删活动段、只 flush 退休），主库追加一条空变更的清单提交（版本 +1），把侧车钉在产生它们的那个 seq 上。空提交在清单里是合法的版本推进（`TableManifest::apply` 对版本更高的空 `Commit` 只加版本）。旁挂信息只走事件，不进本地清单日志——清单对账仍然只认段集合与删除数。
- **主库出口**：`publish_deletes` 把 changed 段的位图与删除数一起交给 `shadow::record_deleted`，一条提交同时落删除数与侧车；`batch_writer` 两条 flush 落段路径在发出 `SegmentUpdate` 之前调 `shadow_carry_flushed_memtables` 发退休侧车；启动恢复回滚 footer 的补偿改为位图载体提交（原 `DeleteFooterRewrite` 发送点）。清单出口改为**按数据目录登记**：同一进程托管多个主库（测试场景）时，各自的事件只进自己的 ring。
- **备机落地**：`ManifestCommit` 的位图在 `verify_manifest_effects` 之前并入本地删除向量（段已在本地就按「本地删除数仍落后」发布 `publish_deletes(Final)`，否则排队）；退休侧车在段已落地时清 tail + `retire_replicated_memtables`，否则排队。`SegmentUpdate` 拉段落盘后统一 drain 排队侧车：旧位图只在其删除数仍高于本地视图时才发布（拉到的字节本身至少同样新，倒退会复活已删行）；排队退休总是执行。替换/清理事件会顺带退役其段的排队 memtable。
- **对账顺序**：位图先于删除数对账落地，避免「提交说 5 行、本地向量还是 0」的假分歧；重放提交时本地视图已至少同样新，发布被守卫吃掉，幂等。
- **测试**：事件编解码往返补侧车（含纯载体提交）；`standby_converges_and_survives_restart`、`standby_follows_...` 与 `standby_hard_kill_test`、在线 bootstrap、清单读路径套件全绿；测试并行下两个主库出口互不串台（按目录登记）。
- **升级约束**：事件线格式整体变化（删一个 tag、改两个事件的载荷），主备必须同版本；旧备机接入会在解码时报未知 tag / 截断，不会静默错位。

### 已完成：步 6 之五 结构事件退场（提交单一驱动）

- **事件退场**：删除 `SegmentsReplaced`（tag 4）与 `SegmentsRemoved`（tag 5）两个 R1 结构事件，编解码、topic/内存估算与单测一并移除；`RepLog::segment_retired` 改为在事件环的 `ManifestCommit` 里查 `retired_segments`，继续为竞态中的 `REPL_SEGMENT_FETCH` 回答 `REPL_SEGMENT_GONE`。
- **退役路径随提交走**：`ManifestCommit` 新增第三组侧车 `retired_segments: Vec<String>`（与 `record.retired` 的段 ID 一一对应，主库影子清单在应用提交前按 ID 解析出相对路径名）。备机清删退役段不再依赖镜像清单跨重启或 bootstrap 记住段 ID→路径：提交事件自带文件名，镜像路径作为并集兜底；重放时也执行清删（幂等），并顺带退役挂在该段上的排队 memtable 与挂起位图。
- **重放补拉新增段**：备机处理 `ManifestCommit` 时，新增段按事件记录里的 `added` 拉取缺失字节，不再只在 `effects.applied` 时搬运——修复「镜像已持久提交版本、段字节尚未落盘」的崩溃窗口；`SEGMENT_GONE` 仍按事件环里的退役记录跳过。
- **主库覆盖**：compaction/UPDATE 替换、维护退役继续由 `shadow::sync` / `replace_sealed` 的提交携带退役段；TTL 分区清理（`ttl_purge::remove_partition_files`）在删除段文件后触发 `shadow_sync_sealed`，把清理结果记成退休提交。原 `emit_segments_replaced` / `emit_segments_removed` 与 `db_table_from_segment_path` 路径转换辅助函数删除。
- **测试**：`event_codec_round_trips` 覆盖 `retired_segments` 侧车；`storage::replication` 单测全绿，`tests/replication_test.rs` 两条端到端全绿（主备收敛、重启、版本对齐）；清单/清单读路径/TTL 清理套件全绿；全量 `cargo test --no-fail-fast` 75 个套件全绿（EXIT=0）。

### 已完成：0.2.9 后审查发现的三处缺陷修复与镜像持久化优化（2026-12-15）

0.2.9（`81bd4e2`）之后的变更审查确认三处新引入问题，全部修复：

- **语句作用域 magic 竞态（砖化级）**：`statement_commit::stage_append` 原先在 stage 时按「目标文件不存在/为空」决定写 magic，两个并发语句作用域（分区级锁放开了同表并发，且 `scope.commit()` 在语句锁外执行）各自 stage 一份 magic，finalize 串行追加后第二份落在文件中部，重启后 dv.log / `*.delta.tbi` 解析失败且提交日志重放幂等地重现损坏。现在 stage 只记录 `magic_hint`，是否落 magic 由 finalize 在全局锁内按当时的物理新鲜度决定（观察与落盘原子），并发作用域各自在各自的 finalize 解析，不可能双写。`append_direct` 的同类 check-then-write 也并入同一把锁。回归用例 `two_concurrent_scopes_staging_a_fresh_file_write_magic_once` 确定性复现原交错（两个作用域都在文件缺席时 stage，先后 commit）。
- **压缩发布重写 delta 缺 fsync**：`compaction.rs` 的 delta 后缀重写原先 `fs::write` + rename，未对 tmp `sync_all`（基座构建有 sync）；publish 已先 `barrier_table` 清空提交日志，断电丢后缀字节后无处重放，快照后索引条目永久丢失、重复键可插入。现在 tmp 落盘后 `sync_all` 再 rename，与基座构建对齐。
- **单语句暂存超 1GB 先丢后报**：`MAX_RECORD_BYTES` 超限检查原先发生在 `mem::take` 之后——语句报错但行已在内存可见、组件字节全部丢弃，重启后数据消失。现在 stage 期维护 `staged_bytes`（含 tail 帧的 `encoded_len` 估计），超过预算（1 GiB − 16 MiB）当场报错，走语句自身的回滚路径；finalize 的记录长度检查保留为兜底。回归用例 `staging_beyond_the_budget_fails_the_append_and_leaves_no_bytes` 断言报错且目标文件从未产生。
- **备机镜像版本持久化 O(表数) → O(1)**：`manifest_mirror::persist` 原先每条清单提交全量重写 `<data>/wal/replication_manifest_versions`（每表一行）并 fsync，表多时每次提交 O(表数) I/O。改为每表一个小文件（`replication_manifest_versions.d/<db>-<table>-<crc32>`，文件名带精确键校验和、正文带键原文防清洗碰撞），每次提交只写涉及表的那一个；旧聚合文件启动时仍读取迁移，bootstrap 全量重写时移除。`replication::persisted_manifest_version` 提供磁盘版本读取口，`standby_bootstrap_test` 的对齐断言改走它。
- **审查后保留不动的决定**：提交日志中部 CRC 损坏维持 fail-stop（自动跳帧可能丢已提交未落盘的变更，撕裂尾截断已覆盖唯一可自动修复的形态）。
- **测试**：`statement_commit` 单测 11 条全绿（含新并发回归与预算回归）；`manifest_mirror` 生命周期单测覆盖迁移与续号；`replication_test` / `standby_bootstrap_test` / `standby_hard_kill_test` / `kill9_acceptance_test` 端到端全绿（镜像持久化改造在两次硬杀与在线 bootstrap 下成立）；全量 `cargo test --workspace --no-fail-fast` 通过。

### 并发扫描下的逐行变更

上面的基准是单线程顺序跑的，测不到「别的线程正在扫表时删行」。另写了一个程序 `examples/delete_race_stress.rs`（`cargo run --release --example delete_race_stress [行数] [轮数] [forced]`）：一个线程不停地扫同一张表，主线程每轮删一行、改一行、替换一行，每条语句返回之后立刻查这一行。50 万行的单段表，300 轮共 900 条单行语句。

| | 主干（删除向量之前） | 本步 |
|------|------|------|
| 语句返回后仍能查到的已删行、已被替换的旧版本 | **896–898 条** | 0 条 |
| 并发扫描报错 | 0 | 0 |
| 运行次数 | 6 | 9（其中 3 次每轮先清读缓存，逼并发读在语句窗口里重开段） |

同样这段逻辑进了测试：`tests/delete_visibility_race_test.rs`。

主干在 1000 万行上对账多出 1 行、以及这里几乎条条中招，是同一个毛病，见下一节第 4 条。

### 顺带查到、还没有解决的问题

1. **一条单行语句落盘 3–5 次**。删除向量日志、索引增量文件、tail 提交、多腿语句的定稿各 fsync 一次，本机一次 fsync 约 2 ms。UPDATE 因此和主干持平。**已解决（2026-12-15，`ebf159c`）**：单语句落盘合并提交把删除向量、索引增量与 tail 的提交合成一次 fsync，REPLACE 与增量索引缺口一并补齐。
2. **重启后第一条写入语句卡 1.4–2.1 秒**（1000 万行的表）。主键索引是「排序基座 + 追加增量」的派生结构，导入 1000 万行后增量文件涨到 146 MB，第一次用到时整体解码。**已解决（2026-12-14）**：根因是普通 INSERT 写入的 memtable 占位条目（空段路径）长期留在 `.delta.tbi`，增量文件随导入无界增长；现在增量里已物化（非空段路径）的位置按阈值溢进不可变 V6 run 层（重启时 run 只开 header/footer，不整体解码），空路径占位仍留在小增量里、真实位置刷新时以 `PlaceholderDrop` 就地替换，因此不再累积 `placeholder_retired`。新增 `run_layer_spills_large_delta_and_reloads_without_merging_base`、`placeholder_entries_stay_in_delta_and_reload` 与 `generation_aware_removal_hides_run_layers_and_keeps_reinsert_visible` 覆盖溢出、重启、占位保留与删除代次重放。
3. **导入时每条 INSERT 随表变大而变慢**：每 5000 行一条的 INSERT，表在 50 万行时 5 ms，到 1000 万行时 180–200 ms。另有周期性 1.3 秒左右的卡顿（落在 REPLACE / UPDATE / DELETE 的最大值上）。**已解决（2026-12-15）**：
   - 主键索引每次增量刷新会为扫段尾打开活动段，旧路径 `open_mutable_reader_owned` 每次把整段文件拷贝进堆，段越大每条语句越慢；增量扫尾改用活动段的只读 mmap 快照（`open_reader_for_incremental_scan`），并修正 sidecar footer 读取里多分配一份记录的写法。
   - V6 基座与每个 run 层写入/解析按层 Bloom 过滤器（10 bit/entry，7 哈希；无 Bloom 的老文件和空层仍兼容），探测缺失键直接跳过全部数据块，不再随基座/层数增长做散落块读。
   - 周期性 1.3 秒卡顿来自全量基座压缩：每 8 个溢出 run 就把不断变大的基座和全部增量重写一遍，O(N²)。改为**分层 run-only 合并**：选出 fanout（测试 4 / 线上 8）个大小相近且总条目不超上限的不可变 run 合并成一个新 run，基座与 delta 不动；合并产物的 generation 取输入最大值，合并快照之后的删除代次仍能隐藏它，并发新流出的 run 保留；只有 delta 达到 ratio/count 阈值才触发全量基座压缩。另外流式合并的墓碑判断改为按路径/文件名建索引（`UniqueTombstoneIndex`），避免逐条规范化路径和多次分配。
   - 同一 release 探针对比（1000 万行、2000 条 5000 行 INSERT、临时探针已删）：改动前 avg 43.6 ms / p95 116.7 ms / p99 452.9 ms / max 2432 ms，首轮改动后 avg 39.2 ms / p95 114.4 ms / p99 212.9 ms / max 249.0 ms；导入期间不再出现全量基座压缩日志。
   - 剩余每约 14 万行一次的 run 溢出写入进一步收短：溢出收集改为持增量读锁借用键与位置、跳过逐条键/路径克隆，V6 写入复用段路径表与路径 ID（gather 从 31–50 ms 降到约 7–11 ms）；增量状态新增 `placeholder_count` 精确计数，无待处理占位时直接跳过旧 map 扫描并把大旧 map 交给后台线程释放（尾段从 35–44 ms 降到约 3 ms）。500 万行探针单次 flush 从约 93–141 ms 降到约 36–45 ms；每 5000 行一条 INSERT 的 50 万行探针 avg 27.7 ms / p95 97.1 ms / p99 178.8 ms，降到 avg 21–23 ms / p95 39–49 ms / p99 94–104 ms。

前三条的根因都在主键索引：它靠「落盘纪元 + 行数水位」判断自己旧没旧，旧了就在下一条写入语句里扫段尾补齐。压缩/DDL/TTL 触发的整表重建已在本轮的步 1 收尾里全部去掉；第 2 条里 146 MB 增量文件首次整体解码的问题已随增量 run 层溢出解决，第 3 条已由增量扫尾 mmap、按层 Bloom 与分层 run-only 合并解决。

### 顺带查到、本步已经解决的两个问题

**一、主干上，删行之后被删的行还读得到。** 基准在 1000 万行上跑完 900 条单行语句后 `SELECT COUNT(*) FROM t WHERE v > 0` 比逐行推算多 1 行（5 次里 2 次）；并发扫描时几乎每条 `DELETE` / `UPDATE` / `REPLACE INTO` 返回之后，紧接着查都还能查到被删的行或被替换的旧版本（上一节）。

原因在主干的删行路径：它先让读缓存失效，再重写段 footer。重写的那几毫秒里别的线程一打开段，读到的是旧位图，又被当成新鲜视图放回缓存；读缓存命中时不再校验，于是一直按旧位图读，直到下一次失效。表上有并发扫描时，每条语句都正好撞上。顺序跑时窗口很小，所以只是偶尔多 1 行。

本步删行不再改段文件：读缓存命中时每次都和此刻登记的删除向量比对，对不上就换视图，发布窗口里打开的视图最多被用一次就会被换掉。两个程序在新旧代码上的结果见上面两张表。**已装机的正式版还是旧行为**，表上有并发扫描时要留意。

**二、索引重建或压缩发布时，并发查询偶发「找不到文件」。** 主键索引是派生结构，重建和压缩要换基座文件、撤掉旧的增量与进度文件；缓存未命中时的加载是「先查文件在不在、再读」，两边撞上就报 `I/O error`。这是上面那个并发测试带出来的：单跑 150 次不出，放进全量里跑三次出一次。现在加载和发布互斥；拿掉加载方的锁再跑并发的「加载 + 重建」压力，第一次就报 `I/O error`（拒绝访问，os error 5），加上锁 12 次全过。这套派生索引的协议步 3 整体换掉，这里只把会出错的口子堵上。

### 没开始

- 建造顺序里的步 1–6 均已落地（步 3 的验收口径由步 1 收尾的「主键索引权威化，压缩/DDL 后不再全表重建」覆盖；步 4 写路径的索引增量文件全量解码遗留已由已物化位置 run 层溢出与按层 Bloom 解决）。本节暂无未开始的计划步骤。

## 参考

- [StarRocks Primary Key table](https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/)、[The Answer to the Data Upsert Challenge in Real-Time Analytics](https://www.starrocks.io/blog/the-answer-to-the-data-upsert-challenge-in-real-time-analytics/index.html)
- [Apache Doris Merge-on-Write](https://doris.apache.org/docs/dev/table-design/data-model/merge-on-write)、[The Design and Implementation of the New Unique Key](https://dev.to/apachedoris/10x-query-performance-improvement-the-design-and-implementation-of-the-new-unique-key-157l)
- [Apache Iceberg Format Specification](https://iceberg.apache.org/spec)、[Dremio: Iceberg v3 deletion vectors](https://www.dremio.com/blog/dremio-iceberg-v3-deletion-vectors)、[apache/iceberg #17209](https://github.com/apache/iceberg/issues/17209)
- [Databricks Deletion vectors](https://docs.databricks.com/aws/en/tables/features/deletion-vectors)、[Row tracking](https://docs.databricks.com/aws/en/tables/features/row-tracking)、[Delta Lake Deletion Vectors](https://delta.io/blog/2023-07-05-deletion-vectors)
- [ClickHouse Lightweight delete](https://clickhouse.com/docs/concepts/features/operations/delete/lightweight-delete)、[ReplacingMergeTree](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replacingmergetree)、[Deduplicating inserts on retries](https://clickhouse.com/docs/concepts/features/operations/insert/deduplicating-inserts-on-retries)
- [SingleStore: How the Columnstore Works](https://docs.singlestore.com/db/v9.0/create-a-database/columnstore/how-the-columnstore-works)
- [QuestDB Deduplication](https://questdb.com/docs/concepts/deduplication)
