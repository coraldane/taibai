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
- **配套**：备份工具带上 `deletions/`；旧版本的 `<段>.del` 日志只在启动时收尾一次；段检查工具显示段 ID 和删除向量里的行数。
- **测试**：库单测 955 个、集成测试 58 个二进制 389 个，全部通过。

| 指标 | 200 万行·主干 | 200 万行·本步 | 1000 万行·主干 | 1000 万行·本步 |
|------|------|------|------|------|
| 单行 DELETE | 32.9 ms | 13 ms | 58.3 ms | 17.9 ms |
| 单行 UPDATE | 31.9 ms | 31 ms | 48.0 ms | 47.3 ms |
| 单行 REPLACE INTO | 56.3 ms | 35–40 ms | 88.6 ms | 41.7 ms |
| 900 条单行变更后的全表扫描 | 39.5 ms | 15–32 ms | 308.8 ms | 73.7 ms |
| 批量 DELETE 10% | 249 ms | 92–265 ms（抖动大） | 未跑到 | 74.8 ms |
| 变更后与逐行推算对账 | 一致 | 一致 | **多 1 行** | 一致 |
| 重启后核对 | 未跑到 | 全部还在 | 未跑到 | 全部还在 |

主干在 1000 万行上对账多出 1 行这件事见下一节第 4 条。

### 顺带查到、还没有解决的问题

1. **一条单行语句落盘 3–5 次**。删除向量日志、索引增量文件、tail 提交、多腿语句的定稿各 fsync 一次，本机一次 fsync 约 2 ms。UPDATE 因此和主干持平。步 1 的提交记录把它们合成一次。
2. **重启后第一条写入语句卡 1.4–2.1 秒**（1000 万行的表）。主键索引是「排序基座 + 追加增量」的派生结构，导入 1000 万行后增量文件涨到 146 MB，第一次用到时整体解码。
3. **导入时每条 INSERT 随表变大而变慢**：每 5000 行一条的 INSERT，表在 50 万行时 5 ms，到 1000 万行时 180–200 ms。另有周期性 1.3 秒左右的卡顿（落在 REPLACE / UPDATE / DELETE 的最大值上）。
4. **主干在 1000 万行上跑完 300 条 DELETE + 300 条 UPDATE + 300 条 REPLACE 后，`SELECT COUNT(*) FROM t WHERE v > 0` 比逐行推算多 1 行**。200 万行时不出现。本步的版本在两个规模上都与推算一致，但原因还没定位，不能当作已经修好。

前三条的根因都在主键索引：它靠「落盘纪元 + 行数水位」判断自己旧没旧，旧了就在下一条写入语句里扫段尾补齐，压缩或 DDL 之后直接整表重建。这是步 3 的内容。

### 没开始

- 步 1 里除段 ID、删除日志之外的部分：表清单（先与目录发现并存、影子对账、一致后切换）。
- 步 3–6。

## 参考

- [StarRocks Primary Key table](https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/)、[The Answer to the Data Upsert Challenge in Real-Time Analytics](https://www.starrocks.io/blog/the-answer-to-the-data-upsert-challenge-in-real-time-analytics/index.html)
- [Apache Doris Merge-on-Write](https://doris.apache.org/docs/dev/table-design/data-model/merge-on-write)、[The Design and Implementation of the New Unique Key](https://dev.to/apachedoris/10x-query-performance-improvement-the-design-and-implementation-of-the-new-unique-key-157l)
- [Apache Iceberg Format Specification](https://iceberg.apache.org/spec)、[Dremio: Iceberg v3 deletion vectors](https://www.dremio.com/blog/dremio-iceberg-v3-deletion-vectors)、[apache/iceberg #17209](https://github.com/apache/iceberg/issues/17209)
- [Databricks Deletion vectors](https://docs.databricks.com/aws/en/tables/features/deletion-vectors)、[Row tracking](https://docs.databricks.com/aws/en/tables/features/row-tracking)、[Delta Lake Deletion Vectors](https://delta.io/blog/2023-07-05-deletion-vectors)
- [ClickHouse Lightweight delete](https://clickhouse.com/docs/concepts/features/operations/delete/lightweight-delete)、[ReplacingMergeTree](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replacingmergetree)、[Deduplicating inserts on retries](https://clickhouse.com/docs/concepts/features/operations/insert/deduplicating-inserts-on-retries)
- [SingleStore: How the Columnstore Works](https://docs.singlestore.com/db/v9.0/create-a-database/columnstore/how-the-columnstore-works)
- [QuestDB Deduplication](https://questdb.com/docs/concepts/deduplication)
