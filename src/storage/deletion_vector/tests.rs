use std::path::{Path, PathBuf};

use uuid::Uuid;

use super::{
    decode_segment_id, diff, ensure_segment_id, forget_table, inspect_log, load_table, lookup,
    publish, stamp_tick, read_header, rename_table, retire, segment_id,
    set_checkpoint_min_bytes_for_tests, settle, table_store, table_store_create, view_is_current,
    Publication, StatementKind, SEGMENT_HEADER_BYTES, SEGMENT_ID_OFFSET,
};
use crate::storage::deletion_vector::vector::runs_of;
use crate::storage::deletion_vector::{
    log, DeletionVector, ImageDurabilityCheck, Record, SegmentTarget,
};

/// 造一个只有段头的最小段文件，返回它的路径。
fn segment(table_dir: &Path, name: &str, id: Uuid) -> PathBuf {
    std::fs::create_dir_all(table_dir).unwrap();
    let path = table_dir.join(name);
    let mut header = [0u8; SEGMENT_HEADER_BYTES];
    header[0..4].copy_from_slice(&crate::storage::segment::SEGMENT_MAGIC.to_le_bytes());
    header[4..8].copy_from_slice(&2u32.to_le_bytes());
    header[8..16].copy_from_slice(&1_700_000_000u64.to_le_bytes());
    header[SEGMENT_ID_OFFSET..SEGMENT_ID_OFFSET + 16].copy_from_slice(id.as_bytes());
    std::fs::write(&path, header).unwrap();
    path
}

/// 此刻段头里的 ID。
fn header_id(path: &Path) -> Uuid {
    let mut file = std::fs::File::open(path).unwrap();
    decode_segment_id(&read_header(&mut file, path).unwrap())
}

/// `rows` 行、其中 `deleted` 已在 footer 里标删的位图。
fn footer(deleted: &[u64], rows: u64) -> Vec<u8> {
    let mut bitmap = vec![0u8; rows.div_ceil(8) as usize];
    for &row in deleted {
        bitmap[(row / 8) as usize] |= 1u8 << (row % 8);
    }
    bitmap
}

fn check(expected_rows: u64) -> ImageDurabilityCheck {
    ImageDurabilityCheck {
        memtable_id: Uuid::new_v4(),
        partition: String::new(),
        expected_rows,
    }
}

/// 以 `base` 为底、再标删 `deleted` 的绝对位图。
fn target(base: &[u8], deleted: &[u64], rows: u64) -> Vec<u8> {
    let mut target = vec![0u8; rows.div_ceil(8) as usize];
    let copied = base.len().min(target.len());
    target[..copied].copy_from_slice(&base[..copied]);
    for &row in deleted {
        target[(row / 8) as usize] |= 1u8 << (row % 8);
    }
    target
}

/// 以「footer 没有任何删除」为底，对一批 `(段文件, 行数, 目标位图)` 发布一条语句。
fn publish_rows(targets: &[(PathBuf, u64, Vec<u8>)], kind: &StatementKind) -> Publication {
    let states: Vec<SegmentTarget<'_>> = targets
        .iter()
        .map(|(path, rows, bitmap)| SegmentTarget {
            path,
            footer_bitmap: &[],
            footer_deleted: 0,
            row_count: *rows,
            target: bitmap,
        })
        .collect();
    publish(&states, kind, false).unwrap()
}

fn rows_of(path: &Path, id: Uuid) -> Vec<u64> {
    lookup(path, id)
        .map(|vector| vector.rows())
        .unwrap_or_default()
}

fn records(dir: &Path) -> Vec<Record> {
    log::read_all(&dir.join(super::DIR_NAME).join(super::LOG_FILE)).unwrap()
}

fn pending_statements(dir: &Path) -> usize {
    table_store(dir)
        .map(|table| table.state.read().unwrap().statements.len())
        .unwrap_or(0)
}

/// 模拟进程被杀：内存里的登记整体丢弃，只剩磁盘上的日志。
fn crash(dir: &Path) {
    forget_table(dir);
    load_table(dir).unwrap();
}

#[test]
fn publish_persists_deletions_and_lookup_sees_them() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let path = segment(dir.path(), "seg_00001.dat", id);

    let publication = publish_rows(
        &[(path.clone(), 16, target(&[], &[4, 5], 16))],
        &StatementKind::Final,
    );
    assert_eq!(publication.outcomes[0].deleted_count, 2);
    assert!(publication.outcomes[0].changed);
    // 不带复制：回执不合成整段的位图。
    assert!(publication.outcomes[0].bitmap.is_empty());
    assert!(
        publication.provisional.is_none(),
        "a single-leg statement needs no settling"
    );
    assert_eq!(rows_of(&path, id), vec![4, 5]);

    // 同一个绝对位图再发一次：没有净变化，不产生新记录。
    let publication = publish_rows(
        &[(path.clone(), 16, target(&[], &[4, 5], 16))],
        &StatementKind::Final,
    );
    assert!(!publication.outcomes[0].changed);
    assert_eq!(records(dir.path()).len(), 1);

    // 在已有基础上继续删。
    publish_rows(
        &[(path.clone(), 16, target(&[], &[4, 5, 14], 16))],
        &StatementKind::Final,
    );
    assert_eq!(rows_of(&path, id), vec![4, 5, 14]);
}

#[test]
fn one_statement_switches_every_segment_together() {
    let dir = tempfile::tempdir().unwrap();
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let first_path = segment(dir.path(), "seg_00001.dat", first);
    let second_path = segment(dir.path(), "seg_00002.dat", second);

    let publication = publish_rows(
        &[
            (first_path.clone(), 16, target(&[], &[1], 16)),
            (second_path.clone(), 16, target(&[], &[2], 16)),
        ],
        &StatementKind::Final,
    );

    // 两个段、一条记录：它在日志里是一个整体，重放时同进同退。
    assert_eq!(publication.outcomes.len(), 2);
    let records = records(dir.path());
    assert_eq!(records.len(), 1);
    assert!(matches!(
        &records[0],
        Record::Statement {
            stmt: _,
            checks: None,
            changes,
        } if changes.len() == 2
    ));
    assert_eq!(rows_of(&first_path, first), vec![1]);
    assert_eq!(rows_of(&second_path, second), vec![2]);
}

#[test]
fn a_statement_must_target_segments_of_one_table() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let here = segment(&dir.path().join("db").join("t"), "seg_00001.dat", id);
    let elsewhere = segment(&dir.path().join("db").join("other"), "seg_00001.dat", id);
    let wanted = target(&[], &[1], 16);
    let states = [
        SegmentTarget {
            path: &here,
            footer_bitmap: &[],
            footer_deleted: 0,
            row_count: 16,
            target: &wanted,
        },
        SegmentTarget {
            path: &elsewhere,
            footer_bitmap: &[],
            footer_deleted: 0,
            row_count: 16,
            target: &wanted,
        },
    ];
    let error = publish(&states, &StatementKind::Final, false).unwrap_err();
    assert!(error.to_string().contains("a single table"), "{error}");
    // 一个段都没动。
    assert_eq!(rows_of(&here, id), Vec::<u64>::new());
    assert_eq!(rows_of(&elsewhere, id), Vec::<u64>::new());
}

#[test]
fn publishing_an_older_bitmap_revives_only_vector_rows() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let path = segment(dir.path(), "seg_00001.dat", id);
    let footer = footer(&[2], 16);
    let publish_with_footer = |bitmap: &[u8]| {
        let states = [SegmentTarget {
            path: &path,
            footer_bitmap: &footer,
            footer_deleted: 1,
            row_count: 16,
            target: bitmap,
        }];
        // 带复制：回执里要有这个段发布后的绝对位图。
        publish(&states, &StatementKind::Final, true).unwrap()
    };

    publish_with_footer(&target(&footer, &[7], 16));
    publish_with_footer(&target(&footer, &[7, 9], 16));
    assert_eq!(rows_of(&path, id), vec![7, 9]);

    // 回滚到语句之前的绝对位图：只复活向量里的行，footer 里的第 2 行动不了。
    let publication = publish_with_footer(&footer);
    assert_eq!(publication.outcomes[0].deleted_count, 1);
    assert_eq!(publication.outcomes[0].bitmap, footer);
    assert_eq!(lookup(&path, id), None);
}

#[test]
fn rows_past_the_segment_end_are_neither_deleted_nor_revived() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let path = segment(dir.path(), "seg_00001.dat", id);
    let mut wanted = vec![0u8; 4];
    wanted[3] = 0b1000_0000; // 第 31 行，超出 20 行的段
    wanted[0] = 0b0000_0010; // 第 1 行
    publish_rows(&[(path.clone(), 20, wanted)], &StatementKind::Final);
    assert_eq!(rows_of(&path, id), vec![1]);
    publish_rows(&[(path.clone(), 20, vec![0u8; 4])], &StatementKind::Final);
    assert_eq!(lookup(&path, id), None);
}

#[test]
fn an_empty_target_bitmap_undoes_every_delete() {
    // 段里没有删除时 reader 报的是空位图：语句回滚时把这样一份位图发出去，含义是这个段
    // 里的删除全部撤销。
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let path = segment(dir.path(), "seg_00001.dat", id);
    publish_rows(
        &[(path.clone(), 16, target(&[], &[2, 12], 16))],
        &StatementKind::Final,
    );
    publish_rows(&[(path.clone(), 16, Vec::new())], &StatementKind::Final);
    assert_eq!(lookup(&path, id), None);
}

#[test]
fn inspecting_the_log_replays_it_without_touching_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let path = segment(dir.path(), "seg_00001.dat", id);
    publish_rows(
        &[(path.clone(), 16, target(&[], &[4, 5], 16))],
        &StatementKind::Final,
    );
    publish_rows(
        &[(path.clone(), 16, target(&[], &[4, 5, 14], 16))],
        &StatementKind::Final,
    );
    let log_path = dir.path().join(super::DIR_NAME).join(super::LOG_FILE);
    let complete = std::fs::read(&log_path).unwrap().len();
    // 没写完的一帧：离线检查只报告它，不替启动重放去截。
    {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&log_path)
            .unwrap();
        file.write_all(&[40u8, 0, 0, 0, 1, 2, 3]).unwrap();
    }

    let report = inspect_log(dir.path()).unwrap().unwrap();
    assert_eq!(
        (report.statements, report.commits, report.snapshots),
        (2, 0, 0)
    );
    assert_eq!(report.torn_tail_bytes, 7);
    assert_eq!(report.segments, vec![(id, 3)]);
    assert_eq!(std::fs::read(&log_path).unwrap().len(), complete + 7);
    // 没有日志的表目录。
    assert!(inspect_log(&dir.path().join("nowhere")).unwrap().is_none());
}

#[test]
fn settle_commits_exactly_the_statement_it_names() {
    let dir = tempfile::tempdir().unwrap();
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let first_path = segment(dir.path(), "seg_00001.dat", first);
    let second_path = segment(dir.path(), "seg_00002.dat", second);
    let publication = publish_rows(
        &[
            (first_path.clone(), 16, target(&[], &[3], 16)),
            (second_path.clone(), 16, target(&[], &[4], 16)),
        ],
        &StatementKind::Provisional(vec![check(5)]),
    );
    let stmt = publication
        .provisional
        .expect("a multi-leg statement must be settled");
    assert_eq!(records(dir.path()).len(), 1);
    assert_eq!(pending_statements(dir.path()), 1);

    // 别的语句号认不了：它还挂着。
    settle(dir.path(), stmt + 1);
    assert_eq!(pending_statements(dir.path()), 1);

    settle(dir.path(), stmt);
    assert_eq!(pending_statements(dir.path()), 0);
    assert_eq!(records(dir.path())[1], Record::Commit { stmt });
    // 定稿只动登记；删除本身不变。
    assert_eq!(rows_of(&first_path, first), vec![3]);
    assert_eq!(rows_of(&second_path, second), vec![4]);
}

#[test]
fn a_later_publish_supersedes_earlier_provisional_statements_on_the_same_segments() {
    let dir = tempfile::tempdir().unwrap();
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let first_path = segment(dir.path(), "seg_00001.dat", first);
    let second_path = segment(dir.path(), "seg_00002.dat", second);
    publish_rows(
        &[
            (first_path.clone(), 16, target(&[], &[1], 16)),
            (second_path.clone(), 16, target(&[], &[2], 16)),
        ],
        &StatementKind::Provisional(vec![check(5)]),
    );
    assert_eq!(pending_statements(dir.path()), 1);

    // 语句回滚：把第一个段发回原状。这个段上它已经无可撤销。
    publish_rows(
        &[(first_path.clone(), 16, vec![0u8; 2])],
        &StatementKind::Final,
    );
    assert_eq!(rows_of(&first_path, first), Vec::<u64>::new());
    assert_eq!(
        pending_statements(dir.path()),
        1,
        "the second segment still holds it"
    );

    publish_rows(
        &[(second_path.clone(), 16, vec![0u8; 2])],
        &StatementKind::Final,
    );
    assert_eq!(pending_statements(dir.path()), 0, "nothing left to revoke");
}

#[test]
fn copies_of_a_segment_in_another_table_have_their_own_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let origin = segment(&dir.path().join("db").join("t"), "seg_00001.dat", id);
    let copy_dir = dir.path().join("db").join("copy");
    std::fs::create_dir_all(&copy_dir).unwrap();
    let copy = copy_dir.join("seg_00001.dat");
    std::fs::copy(&origin, &copy).unwrap();

    publish_rows(
        &[(origin.clone(), 16, target(&[], &[1, 2], 16))],
        &StatementKind::Final,
    );

    assert_eq!(rows_of(&origin, id), vec![1, 2]);
    // 同一个段 ID、同一份字节，但在另一张表里：那边没有删过任何行。
    assert_eq!(rows_of(&copy, id), Vec::<u64>::new());
    publish_rows(
        &[(copy.clone(), 16, target(&[], &[9], 16))],
        &StatementKind::Final,
    );
    assert_eq!(rows_of(&copy, id), vec![9]);
    assert_eq!(rows_of(&origin, id), vec![1, 2]);
}

#[test]
fn rename_table_carries_the_registry_and_the_log_with_the_directory() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let old_dir = dir.path().join("db").join("t");
    let old_path = segment(&old_dir, "seg_00001.dat", id);
    publish_rows(
        &[(old_path.clone(), 16, target(&[], &[1], 16))],
        &StatementKind::Final,
    );

    let new_dir = dir.path().join("db").join("renamed");
    std::fs::rename(&old_dir, &new_dir).unwrap();
    rename_table(&old_dir, &new_dir);
    let new_path = new_dir.join("seg_00001.dat");

    assert_eq!(rows_of(&new_path, id), vec![1]);
    assert_eq!(
        lookup(&old_path, id),
        None,
        "the old directory no longer exists"
    );
    // 之后往新目录发布的删除接在同一份日志后面。
    publish_rows(
        &[(new_path.clone(), 16, target(&[], &[1, 7], 16))],
        &StatementKind::Final,
    );
    assert_eq!(rows_of(&new_path, id), vec![1, 7]);
    crash(&new_dir);
    assert_eq!(rows_of(&new_path, id), vec![1, 7]);
}

#[test]
fn retire_drops_the_vector_and_leaves_an_empty_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let path = segment(dir.path(), "seg_00001.dat", id);
    publish_rows(
        &[(path.clone(), 16, target(&[], &[1, 2], 16))],
        &StatementKind::Final,
    );

    retire(dir.path(), id);

    assert_eq!(lookup(&path, id), None);
    assert_eq!(
        records(dir.path()).last(),
        Some(&Record::Snapshot {
            id,
            runs: Vec::new()
        })
    );
    // 段退役之后它上面的删除不会因为重放而回来。
    crash(dir.path());
    assert_eq!(lookup(&path, id), None);
    // 从未登记过的 nil ID 什么也不做。
    retire(dir.path(), Uuid::nil());
}

#[test]
fn forget_table_drops_every_vector_of_that_table() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let path = segment(dir.path(), "seg_00001.dat", id);
    publish_rows(
        &[(path.clone(), 16, target(&[], &[1], 16))],
        &StatementKind::Final,
    );

    forget_table(dir.path());

    assert_eq!(lookup(&path, id), None);
    assert!(table_store(dir.path()).is_none());
}

#[test]
fn load_table_drops_statements_whose_images_never_became_durable() {
    // 标准 data_dir/<db>/<table> 布局：备库补偿日志要写到 data_dir 下。
    let data_dir = tempfile::tempdir().unwrap();
    let dir = data_dir.path().join("db").join("t");
    let id = Uuid::new_v4();
    let path = segment(&dir, "seg_00001.dat", id);
    // 段上原有的删除来自一条已定稿的语句（已折成检查点），之后一条带水位的新语句
    // 又删了第 6 行。
    publish_rows(
        &[(path.clone(), 16, target(&[], &[2], 16))],
        &StatementKind::Final,
    );
    publish_rows(
        &[(path.clone(), 16, target(&[], &[2, 6], 16))],
        &StatementKind::Provisional(vec![check(5)]),
    );

    crash(&dir);

    assert_eq!(rows_of(&path, id), vec![2]);
    // 重放后写过了检查点：日志里只剩有效状态，下次启动不会再判。
    assert_eq!(
        records(&dir),
        vec![Record::Snapshot {
            id,
            runs: runs_of([2])
        }]
    );
    // 被撤销的语句涉及的那个段记进了备库补偿日志。
    assert!(
        crate::storage::segment::reader::footer_rollback_log_path(data_dir.path()).exists(),
        "standby compensation log was not written"
    );
}

#[test]
fn load_table_keeps_a_statement_whose_watermark_is_met() {
    let data_dir = tempfile::tempdir().unwrap();
    let dir = data_dir.path().join("db").join("t");
    let id = Uuid::new_v4();
    let path = segment(&dir, "seg_00001.dat", id);
    // 水位为 0 行：磁盘上没有事务日志也算满足。
    publish_rows(
        &[(path.clone(), 16, target(&[], &[3], 16))],
        &StatementKind::Provisional(vec![check(0)]),
    );

    crash(&dir);

    assert_eq!(rows_of(&path, id), vec![3]);
    assert!(!crate::storage::segment::reader::footer_rollback_log_path(data_dir.path()).exists());
}

#[test]
fn replay_does_not_undo_a_statement_that_a_surviving_later_one_built_upon() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let path = segment(dir.path(), "seg_00001.dat", id);
    // 多腿语句删了第 3 行，新行没落盘；之后一条单腿语句——建立在它的结果之上——
    // 又删了第 5 行。
    publish_rows(
        &[(path.clone(), 16, target(&[], &[3], 16))],
        &StatementKind::Provisional(vec![check(5)]),
    );
    publish_rows(
        &[(path.clone(), 16, target(&[], &[3, 5], 16))],
        &StatementKind::Final,
    );

    crash(dir.path());

    // 后一条站得住，前一条在这个段上就不能撤销：两行都还是删掉的。
    assert_eq!(rows_of(&path, id), vec![3, 5]);
}

#[test]
fn replay_rolls_nested_statements_back_from_the_newest() {
    let dir = tempfile::tempdir().unwrap();
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let first_path = segment(dir.path(), "seg_00001.dat", first);
    let second_path = segment(dir.path(), "seg_00002.dat", second);
    // A：两个段各删一行，新行没落盘。
    publish_rows(
        &[
            (first_path.clone(), 16, target(&[], &[1], 16)),
            (second_path.clone(), 16, target(&[], &[2], 16)),
        ],
        &StatementKind::Provisional(vec![check(5)]),
    );
    // B：叠在 A 之上，在第一个段又删了第 3 行，新行同样没落盘。
    publish_rows(
        &[(first_path.clone(), 16, target(&[], &[1, 3], 16))],
        &StatementKind::Provisional(vec![check(5)]),
    );

    crash(dir.path());

    // 从最新的往前撤：B 撤掉之后 A 在第一个段上就不再被挡着，两条都回到语句之前。
    assert_eq!(lookup(&first_path, first), None);
    assert_eq!(lookup(&second_path, second), None);
}

#[test]
fn load_table_keeps_single_leg_statements_and_drops_vectors_of_vanished_segments() {
    let dir = tempfile::tempdir().unwrap();
    let kept = Uuid::new_v4();
    let vanished = Uuid::new_v4();
    let kept_path = segment(dir.path(), "seg_00001.dat", kept);
    let other_path = segment(dir.path(), "seg_00002.dat", vanished);
    publish_rows(
        &[(kept_path.clone(), 16, target(&[], &[9], 16))],
        &StatementKind::Final,
    );
    publish_rows(
        &[(other_path.clone(), 16, target(&[], &[1], 16))],
        &StatementKind::Final,
    );
    std::fs::remove_file(&other_path).unwrap();

    crash(dir.path());

    assert_eq!(rows_of(&kept_path, kept), vec![9]);
    assert_eq!(lookup(&other_path, vanished), None);

    // 没有日志的表目录只清内存，不报错。
    let fresh = tempfile::tempdir().unwrap();
    load_table(fresh.path()).unwrap();

    // 已发布记录的 CRC 不对：那是数据损坏，必须报错而不是当它没发生。
    let log_path = dir.path().join(super::DIR_NAME).join(super::LOG_FILE);
    let mut bytes = std::fs::read(&log_path).unwrap();
    *bytes.last_mut().unwrap() ^= 0xff;
    std::fs::write(&log_path, bytes).unwrap();
    let error = load_table(dir.path()).unwrap_err();
    assert!(
        error.to_string().contains("deletion vector log corrupt"),
        "{error}"
    );
}

#[test]
fn append_log_collapses_once_it_outgrows_the_live_state() {
    let previous = set_checkpoint_min_bytes_for_tests(2 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4();
    let path = segment(dir.path(), "seg_00001.dat", id);
    let total = 300u64;
    // 每次发布的都是「footer ∪ 向量」的绝对位图，所以要带上之前删过的行。
    let mut deleted = Vec::new();
    for row in 0..total {
        deleted.push(row);
        publish_rows(
            &[(path.clone(), 7000, target(&[], &deleted, 7000))],
            &StatementKind::Final,
        );
    }
    let records = records(dir.path());
    assert!(
        records.len() < total as usize,
        "checkpoint did not collapse the log: {}",
        records.len()
    );
    assert!(matches!(records[0], Record::Snapshot { .. }));
    assert_eq!(rows_of(&path, id).len(), total as usize);
    set_checkpoint_min_bytes_for_tests(previous);
}

#[test]
fn a_stranded_provisional_statement_cannot_block_checkpoints_forever() {
    // 触发线 2 KiB，强制线跟着缩到 64 KiB。
    let previous = set_checkpoint_min_bytes_for_tests(2 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let stranded = Uuid::new_v4();
    let stranded_path = segment(dir.path(), "seg_00001.dat", stranded);
    // 调用方没来得及定稿的多腿语句。它的水位其实早已满足（期望 0 行）。
    publish_rows(
        &[(stranded_path.clone(), 16, target(&[], &[1], 16))],
        &StatementKind::Provisional(vec![check(0)]),
    );
    assert_eq!(pending_statements(dir.path()), 1);

    // 之后在另一个段上来回删、复活：碰不到它，盖不住它；状态大小不变而日志一直在涨。
    let scattered: Vec<u64> = (0..150u64).map(|index| index * 3).collect();
    let churn = segment(dir.path(), "seg_00002.dat", Uuid::new_v4());
    for round in 0..40 {
        let bitmap = if round % 2 == 0 {
            target(&[], &scattered, 451)
        } else {
            vec![0u8; 451usize.div_ceil(8)]
        };
        publish_rows(&[(churn.clone(), 451, bitmap)], &StatementKind::Final);
    }
    // 强制线（64 KiB）到了：先给水位已满足的语句补定稿，再把日志折成检查点。
    assert_eq!(pending_statements(dir.path()), 0);
    let records = records(dir.path());
    assert!(
        records.len() < 41,
        "checkpoint stayed blocked: {} records",
        records.len()
    );
    assert!(matches!(records[0], Record::Snapshot { .. }));
    assert_eq!(rows_of(&stranded_path, stranded), vec![1]);
    assert_eq!(
        rows_of(&churn, segment_id(&churn).unwrap()),
        Vec::<u64>::new()
    );
    set_checkpoint_min_bytes_for_tests(previous);
}

#[test]
fn legacy_segment_gets_an_id_stamped_only_on_demand() {
    let dir = tempfile::tempdir().unwrap();
    let path = segment(dir.path(), "seg_00001.dat", Uuid::nil());
    assert!(segment_id(&path).unwrap().is_nil());
    let id = ensure_segment_id(&path).unwrap();
    assert!(!id.is_nil());
    assert_eq!(segment_id(&path).unwrap(), id);
    // 已有的 ID 不会被改写。
    assert_eq!(ensure_segment_id(&path).unwrap(), id);
    assert!(lookup(&path, id).is_none());
}

#[test]
fn a_view_of_a_legacy_segment_goes_stale_the_moment_the_segment_is_stamped() {
    let dir = tempfile::tempdir().unwrap();
    let path = segment(dir.path(), "seg_00001.dat", Uuid::nil());
    // 打开一个旧段的读视图：先记序号，再读段头。
    let tick = stamp_tick(dir.path());
    assert!(header_id(&path).is_nil());
    assert!(view_is_current(&path, Uuid::nil(), tick, None));

    let id = ensure_segment_id(&path).unwrap();
    // 补写之后，补写之前打开的视图不能再当新鲜的：之后登记的向量它永远对不上。
    assert!(!view_is_current(&path, Uuid::nil(), tick, None));
    // 补写之后打开的读到的是补写的 ID，从一开始就不是旧段视图。
    assert!(!header_id(&path).is_nil());
    // 有真 ID 的视图按向量比对，和序号无关。
    assert!(view_is_current(&path, id, tick, None));
    publish_rows(&[(path.clone(), 8, footer(&[3], 8))], &StatementKind::Final);
    assert!(!view_is_current(&path, id, tick, None));
    let vector = lookup(&path, id).unwrap();
    assert!(view_is_current(&path, id, tick, Some(&vector)));
    forget_table(dir.path());
}

#[test]
fn reading_a_header_waits_for_a_stamp_that_is_under_way() {
    let dir = tempfile::tempdir().unwrap();
    let path = segment(dir.path(), "seg_00001.dat", Uuid::nil());
    let table = table_store_create(dir.path());
    let stamp = table
        .header_gate
        .write()
        .unwrap_or_else(|error| error.into_inner());
    let (done, result) = std::sync::mpsc::channel();
    let reader_path = path.clone();
    std::thread::spawn(move || {
        let read = (|| {
            let mut file = std::fs::File::open(&reader_path)?;
            read_header(&mut file, &reader_path).map(|header| decode_segment_id(&header))
        })();
        let _ = done.send(read);
    });
    // 补写还没放锁：读段头的不能读到，读到就可能是写到一半的 ID。
    assert!(result
        .recv_timeout(std::time::Duration::from_millis(50))
        .is_err());
    drop(stamp);
    assert_eq!(
        result
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap()
            .unwrap(),
        Uuid::nil()
    );
    forget_table(dir.path());
}

#[test]
fn diff_reports_only_what_the_target_adds_or_takes_back() {
    let footer_bitmap = footer(&[0], 64);
    let current = DeletionVector::from_rows([3, 4]);
    // 新删第 1 行；第 3、4 行在目标里是活的，要复活。
    let wanted = target(&footer_bitmap, &[1], 64);
    let (delete, revive) = diff(&current, &footer_bitmap, 64, &wanted);
    assert_eq!(
        delete,
        vec![crate::storage::deletion_vector::Run { start: 1, len: 1 }]
    );
    assert_eq!(
        revive,
        vec![crate::storage::deletion_vector::Run { start: 3, len: 2 },]
    );
}
