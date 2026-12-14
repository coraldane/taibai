//! 清单与磁盘目录的影子对账。
//!
//! 清单刚上线时还不能替代目录发现：写入路径依旧以目录为准，清单在旁路里逐
//! 段核对。两边一致说明清单的构造与提交语义对得上，才可以谈切换读路径。这段
//! 对账是纯函数，方便单测覆盖各种分叉；`observe_directory` 只负责把目录里的
//! 段读成一份事实快照。

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use uuid::Uuid;

use crate::common::error::Result;
use crate::storage::segment::reader::SegmentReader;
use crate::storage::segment::store::discover_segments;

use super::types::TableManifest;
use super::shadow::Identity;

/// 从磁盘观察到的单个段事实。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Observation {
    pub id: Uuid,
    pub path: PathBuf,
    pub rows: u64,
    pub deleted: u64,
}

/// 清单与目录快照之间的差异。全部为空即一致。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ManifestDiff {
    /// 清单里有、磁盘上没有（段被压缩/搬迁替换但清单未更新，或清单写多了）。
    pub missing_on_disk: Vec<Uuid>,
    /// 磁盘上有、清单里没有（新段未入清单）。
    pub not_in_manifest: Vec<Uuid>,
    /// 同一段行数不一致：(id, 清单行数, 磁盘行数)。
    pub row_mismatch: Vec<(Uuid, u64, u64)>,
    /// 同一段删除数不一致：(id, 清单删除数, 磁盘删除数)。
    pub deleted_mismatch: Vec<(Uuid, u64, u64)>,
    /// 同一段物理路径不一致：(id, 清单路径, 磁盘路径)。压缩换名会落在这里，
    /// 但两个快照取自不同时刻时它并不一定是错误。
    pub path_mismatch: Vec<(Uuid, PathBuf, PathBuf)>,
    /// 段头里没有 id 的旧段（升级前写入、从未碰过删除向量）。这些段暂不纳入
    /// 对账，需要时由删除向量的 `ensure_segment_id` 在首次使用时就地补打。
    pub legacy_unidentified: Vec<PathBuf>,
}

impl ManifestDiff {
    pub fn is_consistent(&self) -> bool {
        self.missing_on_disk.is_empty()
            && self.not_in_manifest.is_empty()
            && self.row_mismatch.is_empty()
            && self.deleted_mismatch.is_empty()
            && self.path_mismatch.is_empty()
    }
}

/// 完整对账：段集合、路径、行数、删除数都比。
pub fn reconcile(manifest: &TableManifest, observed: &[Observation]) -> ManifestDiff {
    reconcile_inner(manifest, observed, true)
}

/// 只对账段集合、路径与行数，不比较删除数。
///
/// 影子清单目前只记录封存段的加入/退役，删除向量造成的删除数变化不走清单；
/// 在步 3 把删除也纳入提交之前，用它做对账才不会把每条删除都报成差异。
pub fn reconcile_structure(manifest: &TableManifest, observed: &[Observation]) -> ManifestDiff {
    reconcile_inner(manifest, observed, false)
}

/// 只对账段身份与路径，不看行数/删除数。
///
/// 这是影子清单阶段的对账口径：引擎会把低于阈值的已封存段重新打开追加，行数
/// 不是不变量，清单只承诺「哪些段存在、现在在哪」。
pub fn reconcile_identity(manifest: &TableManifest, observed: &[Identity]) -> ManifestDiff {
    let mut seen: BTreeMap<Uuid, &std::path::PathBuf> = observed
        .iter()
        .map(|identity| (identity.id, &identity.path))
        .collect();

    let mut diff = ManifestDiff::default();
    for entry in manifest.segments() {
        match seen.remove(&entry.id) {
            None => diff.missing_on_disk.push(entry.id),
            Some(path) => {
                if entry.path != *path {
                    diff.path_mismatch
                        .push((entry.id, entry.path.clone(), path.clone()));
                }
            }
        }
    }
    diff.not_in_manifest.extend(seen.into_keys());
    diff
}

/// 对账身份与删除数，但**不比行数**：已封存段可被重新打开追加，行数会变；
/// 删除数只经删除向量发布变化，是和清单可对齐的不变量。
///
/// `other_present` 是磁盘上仍存在、但此刻不在已封存集合里的段 ID（被重新打开
/// 追加的活动段、正处封存中的段）。它们只是暂时离开「已封存」，不算丢失，也不
/// 比删除数（活动段 footer 正在追加，读数不稳）。
pub fn reconcile_deleted(
    manifest: &TableManifest,
    observed: &[Observation],
    other_present: &BTreeSet<Uuid>,
) -> ManifestDiff {
    let mut seen = BTreeMap::new();
    for observation in observed {
        seen.insert(observation.id, observation);
    }

    let mut diff = ManifestDiff::default();
    for entry in manifest.segments() {
        match seen.remove(&entry.id) {
            None => {
                if !other_present.contains(&entry.id) {
                    diff.missing_on_disk.push(entry.id);
                }
            }
            Some(observation) => {
                if entry.path != observation.path {
                    diff.path_mismatch.push((
                        entry.id,
                        entry.path.clone(),
                        observation.path.clone(),
                    ));
                }
                if entry.deleted != observation.deleted {
                    diff.deleted_mismatch
                        .push((entry.id, entry.deleted, observation.deleted));
                }
            }
        }
    }
    diff.not_in_manifest.extend(seen.into_keys());
    diff
}

fn reconcile_inner(
    manifest: &TableManifest,
    observed: &[Observation],
    compare_deleted: bool,
) -> ManifestDiff {
    let mut seen = BTreeMap::new();
    for observation in observed {
        seen.insert(observation.id, observation);
    }

    let mut diff = ManifestDiff::default();
    for entry in manifest.segments() {
        let Some(observation) = seen.remove(&entry.id) else {
            diff.missing_on_disk.push(entry.id);
            continue;
        };
        if entry.rows != observation.rows {
            diff.row_mismatch
                .push((entry.id, entry.rows, observation.rows));
        }
        if compare_deleted && entry.deleted != observation.deleted {
            diff.deleted_mismatch
                .push((entry.id, entry.deleted, observation.deleted));
        }
        if entry.path != observation.path {
            diff.path_mismatch.push((
                entry.id,
                entry.path.clone(),
                observation.path.clone(),
            ));
        }
    }
    diff.not_in_manifest.extend(seen.into_keys());
    diff
}

/// 把表目录里的段读成观察快照。
pub fn observe_directory(table_dir: &Path) -> Result<(Vec<Observation>, Vec<PathBuf>)> {
    let mut observed = Vec::new();
    let mut legacy = Vec::new();
    for path in discover_segments(table_dir)? {
        let reader = SegmentReader::open(&path)?;
        let id = reader.segment_id();
        if id.is_nil() {
            legacy.push(path);
            continue;
        }
        observed.push(Observation {
            id,
            path,
            rows: reader.row_count(),
            deleted: reader.deleted_row_count(),
        });
    }
    Ok((observed, legacy))
}

/// 读目录并直接给出对账结果。
pub fn reconcile_directory(manifest: &TableManifest, table_dir: &Path) -> Result<ManifestDiff> {
    let (observed, legacy) = observe_directory(table_dir)?;
    let mut diff = reconcile(manifest, &observed);
    diff.legacy_unidentified = legacy;
    Ok(diff)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn observation(id: Uuid, name: &str, rows: u64, deleted: u64) -> Observation {
        Observation {
            id,
            path: Path::new(name).to_path_buf(),
            rows,
            deleted,
        }
    }

    fn manifest_with(entries: &[(&Uuid, &str, u64, u64)]) -> TableManifest {
        use super::super::types::{ManifestRecord, SegmentEntry};
        let segments = entries
            .iter()
            .map(|(id, name, rows, deleted)| SegmentEntry {
                id: **id,
                path: Path::new(name).to_path_buf(),
                partition: String::new(),
                rows: *rows,
                deleted: *deleted,
            })
            .collect();
        TableManifest::replay(&[ManifestRecord::Snapshot {
            version: 1,
            segments,
        }])
    }

    #[test]
    fn identical_snapshots_reconcile_clean() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let manifest = manifest_with(&[(&a, "seg_00001.dat", 100, 5), (&b, "seg_00002.dat", 10, 0)]);
        let observed = vec![
            observation(a, "seg_00001.dat", 100, 5),
            observation(b, "seg_00002.dat", 10, 0),
        ];
        let diff = reconcile(&manifest, &observed);
        assert!(diff.is_consistent(), "{diff:?}");
    }

    #[test]
    fn reconcile_deleted_ignores_row_drift_but_flags_delete_drift() {
        let a = Uuid::new_v4();
        let manifest = manifest_with(&[(&a, "seg_00001.dat", 10, 3)]);
        // 行数变了（已封存段被重新打开追加），删除数一致：视为一致。
        let grown =
            reconcile_deleted(&manifest, &[observation(a, "seg_00001.dat", 12, 3)], &BTreeSet::new());
        assert!(grown.is_consistent(), "{grown:?}");
        // 删除数不一致：报出来。
        let drift =
            reconcile_deleted(&manifest, &[observation(a, "seg_00001.dat", 10, 4)], &BTreeSet::new());
        assert_eq!(drift.deleted_mismatch, vec![(a, 3, 4)]);
    }

    #[test]
    fn reconcile_deleted_accepts_a_segment_temporarily_outside_the_sealed_set() {
        let a = Uuid::new_v4();
        let manifest = manifest_with(&[(&a, "seg_00001.dat", 10, 3)]);
        // 段被重新打开追加：已封存观测里没有它，但磁盘上仍在。
        let mut still_present = BTreeSet::new();
        still_present.insert(a);
        let diff = reconcile_deleted(&manifest, &[], &still_present);
        assert!(diff.is_consistent(), "{diff:?}");
        // 磁盘上彻底没有：才算丢失。
        let gone = reconcile_deleted(&manifest, &[], &BTreeSet::new());
        assert_eq!(gone.missing_on_disk, vec![a]);
    }

    #[test]
    fn reports_missing_extra_and_value_mismatches() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let c = Uuid::new_v4();
        let manifest = manifest_with(&[
            (&a, "seg_00001.dat", 100, 5),
            (&b, "seg_00002.dat", 10, 0),
        ]);
        let observed = vec![
            // a: 删除数不同、路径不同；b: 行数不同；c: 清单里没有。
            observation(a, "seg_00009.dat", 100, 8),
            observation(b, "seg_00002.dat", 11, 0),
            observation(c, "seg_00003.dat", 4, 0),
        ];
        let diff = reconcile(&manifest, &observed);
        assert_eq!(diff.missing_on_disk, Vec::<Uuid>::new());
        assert_eq!(diff.not_in_manifest, vec![c]);
        assert_eq!(diff.row_mismatch, vec![(b, 10, 11)]);
        assert_eq!(diff.deleted_mismatch, vec![(a, 5, 8)]);
        assert_eq!(
            diff.path_mismatch,
            vec![(
                a,
                Path::new("seg_00001.dat").to_path_buf(),
                Path::new("seg_00009.dat").to_path_buf()
            )]
        );
        assert!(!diff.is_consistent());
    }

    #[test]
    fn segment_gone_from_disk_is_missing() {
        let a = Uuid::new_v4();
        let manifest = manifest_with(&[(&a, "seg_00001.dat", 100, 5)]);
        let diff = reconcile(&manifest, &[]);
        assert_eq!(diff.missing_on_disk, vec![a]);
    }

    #[test]
    fn identity_reconcile_ignores_row_growth() {
        let a = Uuid::new_v4();
        let manifest = manifest_with(&[(&a, "seg_00001.dat", 5, 0)]);
        // 同一段被重新打开追加到更多行：身份与路径不变即一致。
        let observed = vec![Identity {
            id: a,
            path: Path::new("seg_00001.dat").to_path_buf(),
        }];
        assert!(reconcile_identity(&manifest, &observed).is_consistent());
        assert_eq!(reconcile_identity(&manifest, &[]).missing_on_disk, vec![a]);
    }

    #[test]
    fn structure_only_ignores_delete_count_drift() {
        let a = Uuid::new_v4();
        let manifest = manifest_with(&[(&a, "seg_00001.dat", 100, 0)]);
        // 删除向量让磁盘上的删除数变大，影子清单不追这个。
        let observed = vec![observation(a, "seg_00001.dat", 100, 9)];
        assert!(reconcile_structure(&manifest, &observed).is_consistent());
        // 完整对账仍然报删除差异。
        assert_eq!(reconcile(&manifest, &observed).deleted_mismatch, vec![(a, 0, 9)]);
    }

    #[test]
    fn observe_directory_matches_manifest_for_written_segments() {
        use crate::protocol::types::DataType;
        use crate::storage::segment::SegmentWriter;
        use crate::types::batch::{ColumnDef, RecordBatch, Schema};
        use crate::types::scalar::ScalarValue;

        use super::super::types::{ManifestRecord, SegmentEntry};

        let dir = tempfile::tempdir().unwrap();
        let table_dir = dir.path();
        let schema = Schema::new(vec![
            ColumnDef::new("id", DataType::Int64),
            ColumnDef::new("name", DataType::VarChar),
        ]);

        let write = |name: &str, start: i64, count: i64| {
            let path = table_dir.join(name);
            let mut batch = RecordBatch::new(schema.clone());
            for value in start..start + count {
                batch
                    .column_mut(0)
                    .unwrap()
                    .push(&ScalarValue::Int64(Some(value)))
                    .unwrap();
                batch
                    .column_mut(1)
                    .unwrap()
                    .push(&ScalarValue::VarChar(Some(format!("v{value}"))))
                    .unwrap();
            }
            let mut writer = SegmentWriter::create(&path, schema.clone(), 8192, 3).unwrap();
            writer.write_batch(&batch).unwrap();
            writer.seal().unwrap();
            path
        };
        write("seg_00001.dat", 0, 5);
        write("seg_00002.dat", 5, 3);

        let (observed, legacy) = observe_directory(table_dir).unwrap();
        assert!(legacy.is_empty());
        assert_eq!(observed.len(), 2);
        assert!(observed.iter().all(|o| !o.id.is_nil() && o.deleted == 0));

        let entries: Vec<SegmentEntry> = observed
            .iter()
            .map(|o| SegmentEntry {
                id: o.id,
                path: o.path.clone(),
                partition: String::new(),
                rows: o.rows,
                deleted: o.deleted,
            })
            .collect();
        let full = TableManifest::replay(&[ManifestRecord::Snapshot {
            version: 1,
            segments: entries.clone(),
        }]);
        let diff = reconcile_directory(&full, table_dir).unwrap();
        assert!(diff.is_consistent(), "{diff:?}");
        assert!(diff.legacy_unidentified.is_empty());

        // 清单只记一段、目录里却有两段：多出来的段应被标为 not_in_manifest。
        let partial = TableManifest::replay(&[ManifestRecord::Snapshot {
            version: 2,
            segments: vec![entries[0].clone()],
        }]);
        let diff = reconcile_directory(&partial, table_dir).unwrap();
        assert_eq!(diff.not_in_manifest.len(), 1);
        assert!(diff.missing_on_disk.is_empty());
        assert!(diff.row_mismatch.is_empty());
    }
}
