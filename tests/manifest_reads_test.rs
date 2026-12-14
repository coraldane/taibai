//! 清单驱动的读路径：`TAIBAI_MANIFEST_READS=1` 时扫描的已封存段来自清单，
//! 活动/封存中段来自内存状态；DML 与重启后全表扫描必须与目录发现一致。

use taibai::common::config::PubSubSettings;
use taibai::net::session::Session;
use taibai::sql::execution::engine::{Engine, ExecResult};
use taibai::sql::execution::AutoCompactConfig;
use taibai::storage::segment_manager::SegmentConfig;
use taibai::types::scalar::ScalarValue;
use tempfile::TempDir;

fn new_engine(dir: &TempDir) -> Engine {
    Engine::new_with_storage_config_and_auto_compact(
        dir.path(),
        "main",
        SegmentConfig::default(),
        AutoCompactConfig {
            enabled: false,
            fragmentation_enabled: false,
            ..AutoCompactConfig::default()
        },
        64 * 1024 * 1024,
        false,
        PubSubSettings::default(),
        false,
    )
    .expect("create engine")
}

fn session() -> Session {
    Session::new("root".to_string(), "main".to_string())
}

/// 全表扫出的 id 集合（走段扫描，不触发元数据聚合快路径）。
fn scan_ids(engine: &Engine, session: &mut Session) -> Vec<i64> {
    let result = engine
        .execute(session, "SELECT id FROM t")
        .expect("scan rows");
    let ExecResult::Query { batches, .. } = result else {
        panic!("expected query");
    };
    let mut ids = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            match batch.scalar(row, 0) {
                Some(ScalarValue::Int64(Some(value))) => ids.push(value),
                other => panic!("unexpected id value: {other:?}"),
            }
        }
    }
    ids.sort_unstable();
    ids
}

fn expected(range: std::ops::RangeInclusive<i64>) -> Vec<i64> {
    range.collect()
}

fn insert_range(engine: &Engine, session: &mut Session, start: i64, rows: i64) {
    let values = (start..start + rows)
        .map(|id| format!("({id}, {}, 'w{id}')", id * 2))
        .collect::<Vec<_>>()
        .join(", ");
    engine
        .execute(session, &format!("INSERT INTO t VALUES {values}"))
        .expect("insert");
}

#[test]
fn scans_follow_the_manifest_across_dml_and_restart() {
    std::env::set_var(taibai::storage::manifest::shadow::READS_ENV, "1");

    let dir = TempDir::new().unwrap();
    let table_dir = dir.path().join("main").join("t");
    {
        let engine = new_engine(&dir);
        let mut session = session();
        engine
            .execute(
                &mut session,
                "CREATE TABLE t (id INT64, v INT64, s VARCHAR, PRIMARY KEY (id))",
            )
            .expect("create table");

        // 首扫触发 bootstrap（与目录对账），之后读路径由清单驱动。
        assert!(scan_ids(&engine, &mut session).is_empty());
        let sealed = taibai::storage::manifest::shadow::sealed_paths(&table_dir)
            .expect("read sealed paths")
            .expect("manifest reads should be ready after bootstrap");

        insert_range(&engine, &mut session, 1, 30);
        engine
            .execute(&mut session, "FLUSH TABLE t")
            .expect("flush");
        assert_eq!(scan_ids(&engine, &mut session), expected(1..=30));

        // 删除已在清单里的行：清单提交删除数、读路径同时生效。
        engine
            .execute(&mut session, "DELETE FROM t WHERE id < 10")
            .expect("delete");
        assert_eq!(scan_ids(&engine, &mut session), expected(10..=30));

        // 多腿 UPDATE / REPLACE 走临时删除腿。
        engine
            .execute(&mut session, "UPDATE t SET v = 9 WHERE id >= 25")
            .expect("update");
        assert_eq!(scan_ids(&engine, &mut session), expected(10..=30));
        engine
            .execute(
                &mut session,
                "REPLACE INTO t VALUES (20, 1, 'r20'), (200, 2, 'r200')",
            )
            .expect("replace");
        let mut after_replace = expected(10..=30);
        after_replace.push(200);
        let mut scanned = scan_ids(&engine, &mut session);
        scanned.sort_unstable();
        assert_eq!(scanned, after_replace);

        // 新增一坡并落盘：清单增量 + 目录已封存段仍在读集合里。
        insert_range(&engine, &mut session, 1000, 10);
        engine
            .execute(&mut session, "FLUSH TABLE t")
            .expect("flush tail");
        let mut with_tail = after_replace.clone();
        with_tail.extend(1000..1010);
        with_tail.sort_unstable();
        assert_eq!(scan_ids(&engine, &mut session), with_tail);

        // 读路径确实还在用清单（没有被退回目录发现）。
        assert!(taibai::storage::manifest::shadow::sealed_paths(&table_dir)
            .expect("read sealed paths")
            .is_some());
        let _ = sealed;
    }

    // 重启：首次读重新 bootstrap，扫描结果不变；继续删除仍正确。
    {
        let engine = new_engine(&dir);
        let mut session = session();
        let mut expected_rows: Vec<i64> = expected(10..=30);
        expected_rows.push(200);
        expected_rows.extend(1000..1010);
        expected_rows.sort_unstable();
        assert_eq!(scan_ids(&engine, &mut session), expected_rows);

        engine
            .execute(&mut session, "DELETE FROM t WHERE id >= 1000")
            .expect("delete after restart");
        let mut remaining = expected(10..=30);
        remaining.push(200);
        remaining.sort_unstable();
        assert_eq!(scan_ids(&engine, &mut session), remaining);
    }
}

/// 压缩替换在清单读路径下是原子的：旧段退役、新段加入只由一条提交完成，
/// 替换后扫描只看到新段。
#[test]
fn replacement_flips_manifest_reads_atomically() {
    use taibai::protocol::types::DataType;
    use taibai::storage::segment::SegmentWriter;
    use taibai::storage::segment_manager::SegmentManager;
    use taibai::types::batch::{ColumnDef, RecordBatch, Schema};

    std::env::set_var(taibai::storage::manifest::shadow::READS_ENV, "1");

    fn schema() -> Schema {
        Schema::new(vec![ColumnDef::new("id", DataType::Int64)])
    }
    fn batch(start: i64, rows: i64) -> RecordBatch {
        let mut batch = RecordBatch::new(schema());
        for value in start..start + rows {
            batch
                .column_mut(0)
                .unwrap()
                .push(&ScalarValue::Int64(Some(value)))
                .unwrap();
        }
        batch
    }

    let dir = TempDir::new().unwrap();
    let mgr = SegmentManager::new(dir.path()).unwrap();
    let table_dir = dir.path().join("main").join("t");
    std::fs::create_dir_all(&table_dir).unwrap();

    let old = table_dir.join("seg_00001.dat");
    mgr.write_new_segment(&old, schema(), 8192, &batch(1, 5), 3)
        .unwrap();

    // 首扫 bootstrap：读路径从此由清单驱动。
    let snap = mgr.snapshot_visible_segments(&table_dir).unwrap();
    assert_eq!(snap.paths, vec![old.clone()]);

    let tmp = table_dir.join(".compact_out.tmp");
    let mut writer = SegmentWriter::create(&tmp, schema(), 8192, 3).unwrap();
    writer.write_batch(&batch(1, 8)).unwrap();
    writer.seal().unwrap();
    let new_path = table_dir.join("seg_00002.dat");
    mgr.replace_segments_with_tmp(&tmp, &new_path, std::slice::from_ref(&old))
        .unwrap();

    let sealed = taibai::storage::manifest::shadow::sealed_paths(&table_dir)
        .expect("read sealed paths")
        .expect("manifest reads should still be ready");
    assert_eq!(sealed, vec![new_path.clone()], "旧段应退役、新段应已可见");
    let snap = mgr.snapshot_visible_segments(&table_dir).unwrap();
    assert_eq!(snap.paths, vec![new_path], "替换后的扫描只应看到新段");

    let diff = mgr.manifest_reconcile("main", "t").unwrap();
    assert!(diff.is_consistent(), "{diff:?}");

    mgr.shutdown();
}

/// 压缩决策也走清单：多段 + 删除向量后 OPTIMIZE，扫描结果与零漂移对账不变，
/// 读路径始终没有被退回目录发现。
#[test]
fn compaction_decisions_follow_the_manifest() {
    std::env::set_var(taibai::storage::manifest::shadow::READS_ENV, "1");

    let dir = TempDir::new().unwrap();
    let table_dir = dir.path().join("main").join("t");
    let engine = new_engine(&dir);
    let mut session = session();
    engine
        .execute(
            &mut session,
            "CREATE TABLE t (id INT64, v INT64, s VARCHAR, PRIMARY KEY (id))",
        )
        .expect("create table");
    assert!(scan_ids(&engine, &mut session).is_empty());

    insert_range(&engine, &mut session, 1, 20);
    engine
        .execute(&mut session, "FLUSH TABLE t")
        .expect("flush 1");
    insert_range(&engine, &mut session, 21, 20);
    engine
        .execute(&mut session, "FLUSH TABLE t")
        .expect("flush 2");
    engine
        .execute(&mut session, "DELETE FROM t WHERE id BETWEEN 5 AND 9")
        .expect("delete");

    engine
        .execute(&mut session, "OPTIMIZE TABLE t")
        .expect("optimize");
    engine
        .execute(&mut session, "FLUSH TABLE t")
        .expect("flush after optimize");

    let expected_rows = expected(1..=20)
        .into_iter()
        .chain(expected(21..=40))
        .filter(|id| !(5..=9).contains(id))
        .collect::<Vec<_>>();
    assert_eq!(scan_ids(&engine, &mut session), expected_rows);

    assert!(
        taibai::storage::manifest::shadow::sealed_paths(&table_dir)
            .expect("read sealed paths")
            .is_some(),
        "压缩后的读路径仍应由清单驱动"
    );
    let diff = engine
        .segment_mgr()
        .manifest_reconcile("main", "t")
        .expect("reconcile");
    assert!(diff.is_consistent(), "{diff:?}");
}

/// 唯一约束的写入校验也走清单：已封存段上的重复键在清单读路径下仍被拒绝，
/// 压缩替换与重启后同样生效。
#[test]
fn unique_constraint_checks_follow_the_manifest() {
    std::env::set_var(taibai::storage::manifest::shadow::READS_ENV, "1");

    let dir = TempDir::new().unwrap();
    let table_dir = dir.path().join("main").join("u");
    {
        let engine = new_engine(&dir);
        let mut session = session();
        engine
            .execute(
                &mut session,
                "CREATE TABLE u (id INT64 PRIMARY KEY, code INT64, UNIQUE KEY uk_code (code))",
            )
            .expect("create table");
        engine
            .execute(&mut session, "INSERT INTO u VALUES (1, 100), (2, 101), (3, 102)")
            .expect("insert");
        engine
            .execute(&mut session, "FLUSH TABLE u")
            .expect("flush");
        assert!(
            taibai::storage::manifest::shadow::sealed_paths(&table_dir)
                .expect("read sealed paths")
                .is_some()
        );

        // 已封存段上的重复 code 必须被拒（走清单枚举段做回退校验）。
        engine
            .execute(&mut session, "INSERT INTO u VALUES (4, 101)")
            .expect_err("duplicate code across sealed segments must fail");
        // 不重复的写入正常。
        engine
            .execute(&mut session, "INSERT INTO u VALUES (5, 105)")
            .expect("insert new code");

        engine
            .execute(&mut session, "OPTIMIZE TABLE u")
            .expect("optimize");
        engine
            .execute(&mut session, "FLUSH TABLE u")
            .expect("flush after optimize");
        engine
            .execute(&mut session, "INSERT INTO u VALUES (6, 102)")
            .expect_err("duplicate code after compaction must fail");
    }

    // 重启后重新 bootstrap，约束仍生效。
    let engine = new_engine(&dir);
    let mut session = session();
    engine
        .execute(&mut session, "INSERT INTO u VALUES (7, 100)")
        .expect_err("duplicate code after restart must fail");
    let diff = engine
        .segment_mgr()
        .manifest_reconcile("main", "u")
        .expect("reconcile");
    assert!(diff.is_consistent(), "{diff:?}");
}
