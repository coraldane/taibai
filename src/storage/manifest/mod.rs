//! 表清单 + 提交日志：一次写入的段变化在磁盘上只有一个权威版本。
//!
//! 现在处于「影子」阶段：清单旁路重放、与目录发现逐段对账，写入与读路径仍以
//! 目录为准。等对账稳定一致后再切到清单驱动，届时索引改按稳定段 ID 定址、压缩
//! 只需追加一条提交而不是让下游整体重建。
//!
//! 四个子模块：
//! - [`types`]：记录与内存模型（按段 ID 定址、版本单调、幂等重放）。
//! - [`log`]：日志帧编解码、撕裂尾巴截断、检查点重写。
//! - [`reconcile`]：从目录读快照并与清单做纯函数对账。
//! - [`shadow`]：影子记录器——结构变化后按「已封存段集合」求差并追加提交。

pub mod log;
pub mod reconcile;
pub mod shadow;
pub mod types;

pub use log::{append_record, log_path, read_all, write_checkpoint};
pub use reconcile::{
    observe_directory, reconcile, reconcile_deleted, reconcile_directory, reconcile_identity,
    reconcile_structure, ManifestDiff, Observation,
};
pub use shadow::{
    enabled as shadow_enabled, record_deleted as shadow_record_deleted, sync as shadow_sync,
    DeleteChange, Identity as ShadowIdentity,
};
pub use types::{
    ManifestRecord, SegmentAddition, SegmentDeletion, SegmentEntry, TableManifest,
};
