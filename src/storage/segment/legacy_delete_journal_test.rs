//! 升级兼容：旧版删除日志（`<段>.del`）的启动收尾，以及撤销后备库补偿日志的排空。
//!
//! 新版本用段外的删除向量，不再写这种日志。这里验证的是升级那一刻留在磁盘上的日志
//! 被正确收尾——V01（单腿语句）只能向前补完，V02（多腿语句）按水位保留或撤销。

use super::encode_segment_footer;
use super::footer::parse_segment_footer;
use super::reader::{
    drain_footer_rollback_compensations, footer_rollback_log_path, legacy_journal_writers,
    recover_legacy_delete_journals, SegmentReader,
};
use crate::protocol::types::DataType;
use crate::storage::deletion_vector::ImageDurabilityCheck;
use crate::storage::partition::pruning::compute_segment_zone_maps_from_row_groups;
use crate::types::batch::{RecordBatch, Schema};
use crate::types::scalar::ScalarValue;
use std::path::{Path, PathBuf};

fn journal_path(segment: &Path) -> PathBuf {
    let mut name = segment.as_os_str().to_os_string();
    name.push(".del");
    PathBuf::from(name)
}

fn seeded_table_dir(dir: &Path) -> PathBuf {
    let table_dir = dir.join("main").join("t");
    std::fs::create_dir_all(&table_dir).unwrap();
    table_dir
}

fn seed_sealed_segment(segment: &Path) {
    let schema = Schema::new(vec![crate::types::batch::ColumnDef::new(
        "id",
        DataType::Int64,
    )]);
    let mut batch = RecordBatch::with_capacity(schema.clone(), 4);
    for id in 1..=4i64 {
        batch
            .column_mut(0)
            .unwrap()
            .push(&ScalarValue::Int64(Some(id)))
            .unwrap();
    }
    let mut writer = super::SegmentWriter::create(segment, schema, 8192, 3).unwrap();
    writer.write_batch(&batch).unwrap();
    writer.seal().unwrap();
}

fn rows_visible(segment: &Path) -> u64 {
    let reader = SegmentReader::open(segment).unwrap();
    reader.row_count() - reader.deleted_row_count()
}

fn random_check(expected_rows: u64) -> ImageDurabilityCheck {
    ImageDurabilityCheck {
        memtable_id: uuid::Uuid::new_v4(),
        partition: String::new(),
        expected_rows,
    }
}

/// 段此刻的 footer：截断点与完整字节。
fn current_footer(segment: &Path) -> (u64, Vec<u8>) {
    let source = super::meta::read_embedded_footer(segment).unwrap();
    (source.data_end, source.footer)
}

/// 旧版本「重写 footer 标删」的样子：数据区原样不动，只换掉 footer 里的删除段。
fn apply_footer_with_tombstones(segment: &Path, bitmap: &[u8], deleted: u64) {
    let (data_end, footer) = current_footer(segment);
    let parsed = parse_segment_footer(&footer).unwrap();
    let zone_maps =
        compute_segment_zone_maps_from_row_groups(&parsed.row_groups, parsed.schema.num_columns());
    let footer = encode_segment_footer(
        &parsed.schema,
        parsed.row_count,
        &parsed.row_groups,
        bitmap,
        deleted,
        "",
        &zone_maps,
    );
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(segment)
        .unwrap();
    file.set_len(data_end).unwrap();
    std::io::Seek::seek(&mut file, std::io::SeekFrom::Start(data_end)).unwrap();
    std::io::Write::write_all(&mut file, &footer).unwrap();
    std::io::Write::write_all(&mut file, &data_end.to_le_bytes()).unwrap();
}

/// V01：旧版本重写 footer 的中途崩溃，段没有可读的 footer。日志里记着这次重写的
/// 目标，恢复只能向前把它补完——这次删除已经对外发出去了。
#[test]
fn legacy_immediate_journal_completes_an_interrupted_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = seeded_table_dir(dir.path());
    let segment = table_dir.join("seg_00001.dat");
    seed_sealed_segment(&segment);
    apply_footer_with_tombstones(&segment, &[0b0000_1111], 4);
    let (data_end, footer) = current_footer(&segment);
    legacy_journal_writers::write_immediate(&journal_path(&segment), data_end, &footer);
    // 像崩溃在 set_len 和写 footer 之间那样：footer 整个没了。
    torn_at(&segment, 20);
    assert!(SegmentReader::open(&segment).is_err());

    recover_legacy_delete_journals(&table_dir);

    assert_eq!(
        rows_visible(&segment),
        0,
        "the rewrite is completed forward"
    );
    assert!(!journal_path(&segment).exists(), "journal consumed");
}

/// V01：重写其实已经做完，只是没来得及删日志。段是完好的，日志直接丢弃。
#[test]
fn legacy_immediate_journal_of_a_completed_rewrite_is_discarded() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = seeded_table_dir(dir.path());
    let segment = table_dir.join("seg_00001.dat");
    seed_sealed_segment(&segment);
    let (data_end, footer) = current_footer(&segment);
    legacy_journal_writers::write_immediate(&journal_path(&segment), data_end, &footer);

    recover_legacy_delete_journals(&table_dir);

    assert!(!journal_path(&segment).exists());
    assert_eq!(rows_visible(&segment), 4);
}

/// V02：删除腿落盘了，替换出来的新行没有（崩溃窗口）。恢复回到语句之前的 footer，
/// 备库补偿日志记下这次撤销。
#[test]
fn legacy_deferred_journal_rolls_back_when_images_are_not_durable() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = seeded_table_dir(dir.path());
    let segment = table_dir.join("seg_00001.dat");
    seed_sealed_segment(&segment);
    let (old_data_end, old_footer) = current_footer(&segment);
    apply_footer_with_tombstones(&segment, &[0b0000_1111], 4);
    assert_eq!(rows_visible(&segment), 0);
    let journal = journal_path(&segment);
    legacy_journal_writers::write_deferred(
        &journal,
        0,
        &[],
        old_data_end,
        &old_footer,
        &[random_check(4)],
    );

    recover_legacy_delete_journals(&table_dir);

    assert_eq!(rows_visible(&segment), 4, "footer rolled back");
    assert!(!journal.exists(), "journal consumed");
    // 幂等：再跑一遍没有东西可收尾。
    recover_legacy_delete_journals(&table_dir);
    assert_eq!(rows_visible(&segment), 4);
    let recorded = std::fs::read_to_string(footer_rollback_log_path(dir.path())).unwrap();
    assert_eq!(recorded, format!("main\tt\t{}\n", segment.display()));
}

/// V02：新行已经落盘，语句其实完成了——footer 保留，撤销不发生，也不记补偿。
#[test]
fn legacy_deferred_journal_keeps_the_footer_when_images_are_durable() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = seeded_table_dir(dir.path());
    let segment = table_dir.join("seg_00001.dat");
    seed_sealed_segment(&segment);
    let (old_data_end, old_footer) = current_footer(&segment);
    apply_footer_with_tombstones(&segment, &[0b0000_0111], 3);
    legacy_journal_writers::write_deferred(
        &journal_path(&segment),
        0,
        &[],
        old_data_end,
        &old_footer,
        &[random_check(0)],
    );

    recover_legacy_delete_journals(&table_dir);

    assert_eq!(rows_visible(&segment), 1, "tombstones kept");
    assert!(!journal_path(&segment).exists());
    assert!(!footer_rollback_log_path(dir.path()).exists());
}

/// Memtable 的 tombstone sidecar 也叫 `.del`，归 durable tail 管，这里不能碰。
#[test]
fn memtable_sidecars_named_del_are_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = seeded_table_dir(dir.path());
    let sidecar = table_dir.join(format!("{}.del", uuid::Uuid::new_v4().simple()));
    std::fs::write(&sidecar, b"not a segment journal").unwrap();

    recover_legacy_delete_journals(&table_dir);

    assert_eq!(std::fs::read(&sidecar).unwrap(), b"not a segment journal");
}

/// 把文件截到 `data_end`，模拟 footer 写入之前就崩溃。
fn torn_at(segment: &Path, data_end: u64) {
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(segment)
        .unwrap();
    file.set_len(data_end).unwrap();
}

/// 备库补偿：恢复做过的撤销被记成 `db<TAB>table<TAB>segment`；排空时按段此刻的
/// 完整可见状态重发一遍（幂等的绝对位图），然后清空日志。
#[test]
fn rollback_recorded_then_drained_with_restored_footer_state() {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = seeded_table_dir(dir.path());
    let segment = table_dir.join("seg_00001.dat");
    seed_sealed_segment(&segment);
    let rollback_log = footer_rollback_log_path(dir.path());
    std::fs::write(&rollback_log, format!("main\tt\t{}\n", segment.display())).unwrap();

    let mut emitted: Vec<(PathBuf, Vec<u8>, u64)> = Vec::new();
    drain_footer_rollback_compensations(dir.path(), |path, bitmap, deleted_count| {
        emitted.push((path.to_path_buf(), bitmap.to_vec(), deleted_count));
    });
    assert_eq!(emitted, vec![(segment.clone(), Vec::new(), 0)]);
    assert!(
        std::fs::read_to_string(&rollback_log)
            .unwrap()
            .trim()
            .is_empty(),
        "drain truncates the rollback log"
    );

    // Draining again finds nothing.
    drain_footer_rollback_compensations(dir.path(), |_, _, _| panic!("log is empty"));
}

/// 没有补偿日志是空操作（备库和单机从不写它）；段已经不在的记录跳过，日志照样清空，
/// 不会无限增长。
#[test]
fn drain_handles_missing_log_and_missing_segments() {
    let dir = tempfile::tempdir().unwrap();
    drain_footer_rollback_compensations(dir.path(), |_, _, _| panic!("no records"));
    assert!(!footer_rollback_log_path(dir.path()).exists());

    let rollback_log = footer_rollback_log_path(dir.path());
    std::fs::write(
        &rollback_log,
        format!(
            "main\tt\t{}\n",
            dir.path().join("main").join("t").join("gone.dat").display()
        ),
    )
    .unwrap();
    drain_footer_rollback_compensations(dir.path(), |_, _, _| panic!("segment is gone"));
    assert!(std::fs::read_to_string(&rollback_log).unwrap().is_empty());
}
