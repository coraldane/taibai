//! 主键/唯一索引的增量维护：压缩与 OPTIMIZE 之后不再做全表重建。压缩退役输入
//! 段、递增内容纪元，下一次探测只扫新段补条目；陈旧条目的段路径已永久退役，
//! 活性检查直接判死。唯一性校验、REPLACE 冲突定位、删除后重插都必须仍然正确。

use taibai::common::config::PubSubSettings;
use taibai::net::session::Session;
use taibai::sql::execution::dml_insert::location_rebuild_count;
use taibai::sql::execution::engine::{Engine, ExecResult};
use taibai::sql::execution::AutoCompactConfig;
use taibai::storage::segment_manager::SegmentConfig;
use taibai::types::scalar::ScalarValue;
use tempfile::TempDir;

fn new_engine(dir: &TempDir) -> Engine {
    new_engine_with_segment_config(dir, SegmentConfig::default())
}

fn new_engine_with_segment_config(dir: &TempDir, segment_config: SegmentConfig) -> Engine {
    Engine::new_with_storage_config_and_auto_compact(
        dir.path(),
        "main",
        segment_config,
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

fn scan_ids(engine: &Engine, session: &mut Session) -> Vec<i64> {
    scan_ids_from(engine, session, "t")
}

fn scan_ids_from(engine: &Engine, session: &mut Session, table: &str) -> Vec<i64> {
    let result = engine
        .execute(session, &format!("SELECT id FROM {table}"))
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

fn insert_range(engine: &Engine, session: &mut Session, start: i64, rows: i64) {
    let values = (start..start + rows)
        .map(|id| format!("({id}, {})", id * 2))
        .collect::<Vec<_>>()
        .join(", ");
    engine
        .execute(session, &format!("INSERT INTO t VALUES {values}"))
        .expect("insert");
}

/// Bulk import materializes the rows into a sealed segment (a plain INSERT
/// can stay resident in a durable-tail memtable, leaving nothing for the
/// compactor to see).
fn bulk_insert(engine: &Engine, session: &mut Session, sql: &str, table: &str) {
    engine.begin_bulk_import();
    session.bulk_import_mode = true;
    let result = engine.execute(session, sql);
    session.bulk_import_mode = false;
    engine.end_bulk_import();
    result.expect("bulk insert");
    engine.flush_all_buffers().expect("flush bulk buffers");
    engine
        .segment_mgr()
        .seal_table_active("main", table)
        .expect("seal bulk segment");
}

/// `location_rebuild_count` is a process-global counter, so the tests in this
/// file must not interleave their rebuild windows.
static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn exclusive() -> std::sync::MutexGuard<'static, ()> {
    TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[test]
fn optimize_and_compaction_keep_the_location_index_incremental() {
    let _guard = exclusive();
    let dir = TempDir::new().unwrap();
    let table_dir = dir.path().join("main").join("t");
    {
        let engine = new_engine(&dir);
        let mut session = session();
        engine
            .execute(
                &mut session,
                "CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id))",
            )
            .expect("create table");
        insert_range(&engine, &mut session, 1, 20);
        engine
            .execute(&mut session, "FLUSH TABLE t")
            .expect("flush");
        // 删除向量让 OPTIMIZE 必须重写段（只清位图，不涉及 TTL 物理删行）。
        engine
            .execute(&mut session, "DELETE FROM t WHERE id BETWEEN 11 AND 15")
            .expect("delete");

        let baseline = location_rebuild_count();
        let before_paths = engine
            .segment_mgr()
            .discover_visible_segments(&table_dir)
            .expect("visible segments");
        assert_eq!(before_paths.len(), 1, "expected one active segment");

        engine
            .execute(&mut session, "OPTIMIZE TABLE t")
            .expect("optimize");
        engine
            .execute(&mut session, "FLUSH TABLE t")
            .expect("flush after optimize");
        assert_eq!(
            location_rebuild_count(),
            baseline,
            "OPTIMIZE must maintain the location index incrementally"
        );
        let after_paths = engine
            .segment_mgr()
            .discover_visible_segments(&table_dir)
            .expect("visible segments");
        assert_eq!(after_paths.len(), 1);
        assert_ne!(
            after_paths, before_paths,
            "optimize should have rewritten the segment into a new (never reused) path"
        );

        // 删除过的键可以重新写入；仍存活的键必须被拒绝。
        engine
            .execute(&mut session, "INSERT INTO t VALUES (12, 0)")
            .expect("deleted key can be reinserted after compaction");
        engine
            .execute(&mut session, "INSERT INTO t VALUES (16, 0)")
            .expect_err("duplicate key after optimize must fail");

        // REPLACE 的冲突定位走增量位置查询，不触发全表重建。
        engine
            .execute(&mut session, "REPLACE INTO t VALUES (16, 99)")
            .expect("replace after optimize");
        assert_eq!(
            location_rebuild_count(),
            baseline,
            "REPLACE must locate conflicts through the incremental index"
        );
        assert_eq!(scan_ids(&engine, &mut session), surviving_ids_with_twelve());

        // 删除后重插同键：墓碑与增量补条目按顺序裁决。
        engine
            .execute(&mut session, "DELETE FROM t WHERE id = 5")
            .expect("delete");
        engine
            .execute(&mut session, "INSERT INTO t VALUES (5, 5)")
            .expect("reinsert deleted key");
        assert_eq!(
            location_rebuild_count(),
            baseline,
            "delete/reinsert must not rebuild the index"
        );
        assert_eq!(scan_ids(&engine, &mut session), surviving_ids_with_twelve());
    }

    // 重启后从快照继续增量刷新，约束立即生效且同样不重建。
    {
        let engine = new_engine(&dir);
        let mut session = session();
        let before = location_rebuild_count();
        engine
            .execute(&mut session, "INSERT INTO t VALUES (1, 0)")
            .expect_err("duplicate key after restart must fail");
        engine
            .execute(&mut session, "INSERT INTO t VALUES (21, 0)")
            .expect("insert after restart");
        assert_eq!(
            location_rebuild_count(),
            before,
            "restart must resume the incremental index, not rebuild it"
        );
        let mut expected = surviving_ids_with_twelve();
        expected.push(21);
        expected.sort_unstable();
        assert_eq!(scan_ids(&engine, &mut session), expected);
    }
}

/// 1..=20 删除 11..=15 后重新插入 12 的存活集合。
fn surviving_ids_with_twelve() -> Vec<i64> {
    let mut ids = (1..=10).collect::<Vec<_>>();
    ids.push(12);
    ids.extend(16..=20);
    ids.sort_unstable();
    ids
}

#[test]
fn ttl_drops_during_optimize_keep_the_location_index_incremental() {
    let _guard = exclusive();
    let dir = TempDir::new().unwrap();
    let table_dir = dir.path().join("main").join("tt");
    let now = chrono::Utc::now().timestamp_micros();
    let expired = now - 2 * 3_600 * 1_000_000;
    let live = now + 3_600 * 1_000_000;
    // 关闭小段合并写：否则「未封存/偏小即可追加」会把后一批行重新塞进前一段，
    // 两批数据就落在同一个文件里。
    let segment_config = || SegmentConfig {
        min_segment_size: 1,
        ..SegmentConfig::default()
    };
    {
        let engine = new_engine_with_segment_config(&dir, segment_config());
        let mut session = session();
        engine
            .execute(
                &mut session,
                "CREATE TABLE tt (id INT64, ts TIMESTAMP, v INT64, PRIMARY KEY (id)) TTL (ts, 3600)",
            )
            .expect("create table");
        // 过期行独占一段：段级 purge 只认得整段过期，OPTIMIZE 会整段物理
        // 丢掉——这正是以前触发全表重建的路径。存活行另起一段。
        bulk_insert(
            &engine,
            &mut session,
            &format!(
                "INSERT INTO tt VALUES \
                 (1, {expired}, 10), (2, {expired}, 20), (3, {expired}, 30)"
            ),
            "tt",
        );
        bulk_insert(
            &engine,
            &mut session,
            &format!(
                "INSERT INTO tt VALUES \
                 (4, {live}, 40), (5, {live}, 50), (6, {live}, 60)"
            ),
            "tt",
        );

        let baseline = location_rebuild_count();
        let before_paths = engine
            .segment_mgr()
            .discover_visible_segments(&table_dir)
            .expect("visible segments");
        assert_eq!(
            before_paths.len(),
            2,
            "expired and live segments: {before_paths:?} files={:?} rows={:?}",
            std::fs::read_dir(&table_dir)
                .unwrap()
                .flatten()
                .map(|entry| (entry.file_name(), entry.path().metadata().unwrap().len()))
                .collect::<Vec<_>>(),
            before_paths
                .iter()
                .map(|path| taibai::storage::segment::SegmentReader::open(path)
                    .map(|reader| reader.row_count()))
                .collect::<Vec<_>>()
        );

        engine
            .execute(&mut session, "OPTIMIZE TABLE tt")
            .expect("optimize");
        assert_eq!(
            location_rebuild_count(),
            baseline,
            "TTL drops during OPTIMIZE must retire their segments instead of rebuilding"
        );
        let after_paths = engine
            .segment_mgr()
            .discover_visible_segments(&table_dir)
            .expect("visible segments");
        assert!(
            !after_paths.iter().any(|path| path == &before_paths[0]),
            "the fully-expired segment must be dropped by optimize"
        );
        assert_eq!(scan_ids_from(&engine, &mut session, "tt"), vec![4, 5, 6]);

        // TTL 物理删掉的键在索引里已退役：可以重插；存活键仍然唯一。
        engine
            .execute(
                &mut session,
                &format!("INSERT INTO tt VALUES (1, {live}, 1)"),
            )
            .expect("TTL-dropped key must be free after optimize");
        engine
            .execute(
                &mut session,
                &format!("INSERT INTO tt VALUES (4, {live}, 4)"),
            )
            .expect_err("surviving key must stay unique after TTL drops");
        assert_eq!(
            location_rebuild_count(),
            baseline,
            "uniqueness probes after TTL drops must stay incremental"
        );
        assert_eq!(scan_ids_from(&engine, &mut session, "tt"), vec![1, 4, 5, 6]);

        // REPLACE 对已退役位置的键按插入处理，同样不重建。
        engine
            .execute(
                &mut session,
                &format!("REPLACE INTO tt VALUES (2, {live}, 2)"),
            )
            .expect("replace over a TTL-dropped key");
        assert_eq!(location_rebuild_count(), baseline);
        assert_eq!(
            scan_ids_from(&engine, &mut session, "tt"),
            vec![1, 2, 4, 5, 6]
        );
    }

    // 重启后退役路径从增量记录恢复；约束立即恢复且仍然不重建。
    {
        let engine = new_engine_with_segment_config(&dir, segment_config());
        let mut session = session();
        let before = location_rebuild_count();
        engine
            .execute(
                &mut session,
                &format!("INSERT INTO tt VALUES (4, {live}, 4)"),
            )
            .expect_err("duplicate key after restart must fail");
        engine
            .execute(
                &mut session,
                &format!("INSERT INTO tt VALUES (7, {live}, 7)"),
            )
            .expect("insert after restart");
        assert_eq!(
            location_rebuild_count(),
            before,
            "restart must resume the incremental index, not rebuild it"
        );
        assert_eq!(
            scan_ids_from(&engine, &mut session, "tt"),
            vec![1, 2, 4, 5, 6, 7]
        );
    }
}
