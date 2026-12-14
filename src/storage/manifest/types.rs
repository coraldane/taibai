//! 表清单的记录类型与内存模型。
//!
//! 清单用「段 ID」而不是文件路径做条目主键：段 ID 在段头里从创建那一刻就
//! 写死（见 `segment::writer::encode_segment_header`），压缩换名、DDL 搬迁
//! 都不改它。因此清单里的身份是稳定的，路径只是该段此刻的物理位置。

use std::collections::BTreeMap;
use std::path::PathBuf;

use uuid::Uuid;

/// 一个可见段在清单里的条目。`rows` 是段的物理行数（不随删除变化），
/// `deleted` 是删除向量累计的删除行数。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentEntry {
    pub id: Uuid,
    pub path: PathBuf,
    pub partition: String,
    pub rows: u64,
    pub deleted: u64,
}

impl SegmentEntry {
    pub fn live_rows(&self) -> u64 {
        self.rows.saturating_sub(self.deleted)
    }
}

/// 一次提交里新增的段。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentAddition {
    pub entry: SegmentEntry,
}

/// 一次提交里某段删除行数变化。存目标值而不是增量：重放幂等，乱序重放也
/// 不会把删除数叠成两倍；区间明细仍归删除向量日志管。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentDeletion {
    pub id: Uuid,
    pub deleted: u64,
}

/// 清单文件里的一条记录。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ManifestRecord {
    /// 版本化原子变化：新段、退役段、删除数变化，一起可见。
    Commit {
        version: u64,
        added: Vec<SegmentAddition>,
        retired: Vec<Uuid>,
        deleted: Vec<SegmentDeletion>,
    },
    /// 全量检查点，取代它之前的全部记录。
    Snapshot {
        version: u64,
        segments: Vec<SegmentEntry>,
    },
}

impl ManifestRecord {
    pub fn version(&self) -> u64 {
        match self {
            ManifestRecord::Commit { version, .. } | ManifestRecord::Snapshot { version, .. } => {
                *version
            }
        }
    }
}

/// 重放提交日志得到的表清单。所有查询按段 ID 定址。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableManifest {
    version: u64,
    segments: BTreeMap<Uuid, SegmentEntry>,
}

impl TableManifest {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn len(&self) -> usize {
        self.segments.len()
    }

    pub fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    pub fn get(&self, id: &Uuid) -> Option<&SegmentEntry> {
        self.segments.get(id)
    }

    pub fn segments(&self) -> impl Iterator<Item = &SegmentEntry> {
        self.segments.values()
    }

    /// 应用一条记录。`Commit` 的版本单调递增；比当前更旧的 `Commit`
    /// （例如检查点之前残留的乱序重放）直接忽略，避免把已退役的段重新
    /// 塞回来。`Snapshot` 无条件整体覆盖。
    pub fn apply(&mut self, record: &ManifestRecord) {
        match record {
            ManifestRecord::Snapshot { version, segments } => {
                self.version = *version;
                self.segments = segments
                    .iter()
                    .map(|entry| (entry.id, entry.clone()))
                    .collect();
            }
            ManifestRecord::Commit {
                version,
                added,
                retired,
                deleted,
            } => {
                if *version <= self.version {
                    return;
                }
                self.version = *version;
                for addition in added {
                    self.segments
                        .insert(addition.entry.id, addition.entry.clone());
                }
                for id in retired {
                    self.segments.remove(id);
                }
                for change in deleted {
                    if let Some(entry) = self.segments.get_mut(&change.id) {
                        // 删除数是发布方（删除向量）算好的绝对值，直接记，不按
                        // rows 夹取：已封存段会被重新打开继续追加，清单里的 rows
                        // 只是记录时刻的下界，夹取会把后来新增的删除错误地削掉。
                        entry.deleted = change.deleted;
                    }
                }
            }
        }
    }

    pub fn replay(records: &[ManifestRecord]) -> Self {
        let mut manifest = Self::new();
        for record in records {
            manifest.apply(record);
        }
        manifest
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn entry(id: Uuid, name: &str, rows: u64) -> SegmentEntry {
        SegmentEntry {
            id,
            path: Path::new(name).to_path_buf(),
            partition: String::new(),
            rows,
            deleted: 0,
        }
    }

    #[test]
    fn commit_adds_retires_and_deletes_apply_in_order() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let mut manifest = TableManifest::new();
        manifest.apply(&ManifestRecord::Commit {
            version: 1,
            added: vec![
                SegmentAddition { entry: entry(a, "seg_00001.dat", 100) },
                SegmentAddition { entry: entry(b, "seg_00002.dat", 50) },
            ],
            retired: vec![],
            deleted: vec![SegmentDeletion { id: a, deleted: 10 }],
        });
        assert_eq!(manifest.version(), 1);
        assert_eq!(manifest.len(), 2);
        assert_eq!(manifest.get(&a).unwrap().deleted, 10);
        assert_eq!(manifest.get(&a).unwrap().live_rows(), 90);

        manifest.apply(&ManifestRecord::Commit {
            version: 2,
            added: vec![],
            retired: vec![b],
            deleted: vec![SegmentDeletion { id: a, deleted: 25 }],
        });
        assert!(manifest.get(&b).is_none());
        assert_eq!(manifest.get(&a).unwrap().deleted, 25);
    }

    #[test]
    fn stale_commit_is_ignored_but_snapshot_overrides() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let mut manifest = TableManifest::replay(&[ManifestRecord::Commit {
            version: 5,
            added: vec![SegmentAddition { entry: entry(a, "seg_00005.dat", 10) }],
            retired: vec![],
            deleted: vec![],
        }]);
        // 更旧版本的提交不会复活已退役段，也不会回退版本。
        manifest.apply(&ManifestRecord::Commit {
            version: 4,
            added: vec![SegmentAddition { entry: entry(b, "seg_00004.dat", 10) }],
            retired: vec![],
            deleted: vec![],
        });
        assert_eq!(manifest.version(), 5);
        assert!(manifest.get(&b).is_none());

        manifest.apply(&ManifestRecord::Snapshot {
            version: 9,
            segments: vec![entry(b, "seg_00009.dat", 7)],
        });
        assert_eq!(manifest.version(), 9);
        assert!(manifest.get(&a).is_none());
        assert_eq!(manifest.get(&b).unwrap().rows, 7);
    }

    #[test]
    fn deleted_count_is_recorded_verbatim_not_clamped_to_stale_rows() {
        let a = Uuid::new_v4();
        // 段加入清单时物理行数是 3，之后被重新打开追加；此时发布方报来的删除数
        // 是 7（真实物理行已到 9）。清单里的 rows 仍是下界 3，但删除数不能用它夹取。
        let manifest = TableManifest::replay(&[ManifestRecord::Commit {
            version: 1,
            added: vec![SegmentAddition { entry: entry(a, "seg_00001.dat", 3) }],
            retired: vec![],
            deleted: vec![SegmentDeletion { id: a, deleted: 7 }],
        }]);
        assert_eq!(manifest.get(&a).unwrap().deleted, 7);
        assert_eq!(manifest.get(&a).unwrap().live_rows(), 0);
    }
}
