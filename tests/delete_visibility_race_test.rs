//! 并发读 + 逐行变更：另一个线程不停地扫同一张表，主线程一条条 DELETE / UPDATE /
//! REPLACE INTO，每条语句返回之后立刻核对被改的那一行。
//!
//! 抓的是「读视图在变更窗口里进了缓存、之后一直按旧状态读」。删行还要重写段文件的时候，
//! 写路径是先让读缓存失效、再重写：重写的那几毫秒里别的线程一打开段，读到的是旧位图，
//! 又被当成新鲜视图放回缓存。只要有并发扫描，几乎每条语句之后都还能查到被删的行。

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;

use taibai::net::session::Session;
use taibai::sql::execution::engine::{Engine, ExecResult};
use taibai::storage::segment_manager::SegmentManager;

fn count(engine: &Engine, session: &mut Session, sql: &str) -> i64 {
    let result = engine
        .execute(session, sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let ExecResult::Query { batches, .. } = result else {
        panic!("{sql}: expected a query result");
    };
    batches
        .iter()
        .map(|batch| match batch.scalar(0, 0) {
            Some(taibai::types::scalar::ScalarValue::Int64(Some(value))) => value,
            other => panic!("{sql}: expected one INT64, got {other:?}"),
        })
        .sum()
}

fn run(engine: &Engine, session: &mut Session, sql: &str) -> u64 {
    let result = engine
        .execute(session, sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let ExecResult::Ok { rows_affected } = result else {
        panic!("{sql}: expected a statement result");
    };
    rows_affected
}

#[test]
fn a_concurrent_reader_never_sees_a_deleted_or_replaced_row_again() {
    const ROWS: u64 = 50_000;
    const ROUNDS: u64 = 20;

    // 失败时把错误日志带出来：段被隔离时，这里留下的是最初那个错误，测试断言里
    // 看到的「找不到文件」只是隔离之后的后果。
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("error")),
        )
        .with_test_writer()
        .try_init();

    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::new(dir.path(), "main").unwrap());
    let mut session = Session::new("root".to_string(), "main".to_string());
    run(
        &engine,
        &mut session,
        "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64)",
    );
    let mut first = 0;
    while first < ROWS {
        let end = (first + 5_000).min(ROWS);
        let values: Vec<String> = (first..end)
            .map(|id| format!("({id}, {})", id * 7))
            .collect();
        run(
            &engine,
            &mut session,
            &format!("INSERT INTO t (id, v) VALUES {}", values.join(", ")),
        );
        first = end;
    }
    run(&engine, &mut session, "FLUSH TABLE t");
    let segments = SegmentManager::discover_segments(&engine.segment_mgr().table_dir("main", "t"))
        .unwrap();
    assert_eq!(segments.len(), 1, "this check wants a single segment");

    let stop = Arc::new(AtomicBool::new(false));
    let scans = Arc::new(AtomicU64::new(0));
    let reader = {
        let engine = Arc::clone(&engine);
        let stop = Arc::clone(&stop);
        let scans = Arc::clone(&scans);
        thread::spawn(move || {
            let mut session = Session::new("root".to_string(), "main".to_string());
            let mut next_low = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let low = next_low % ROWS;
                let high = (low + 5_000).min(ROWS);
                next_low += 997;
                let _ = count(
                    &engine,
                    &mut session,
                    &format!("SELECT COUNT(*) FROM t WHERE id >= {low} AND id < {high}"),
                );
                scans.fetch_add(1, Ordering::Relaxed);
            }
        })
    };

    // 每一轮删一行、改一行、替换一行，行号互不重复。
    let mut deleted = 0i64;
    let mut rewritten = 0i64;
    for round in 0..ROUNDS {
        // 先清掉段的读缓存：并发读于是会在下面每条语句的窗口里重开段。
        for segment in &segments {
            engine.segment_mgr().invalidate_reader(segment);
        }
        let deleted_row = round * 3;
        assert_eq!(
            run(
                &engine,
                &mut session,
                &format!("DELETE FROM t WHERE id = {deleted_row}")
            ),
            1
        );
        assert_eq!(
            count(
                &engine,
                &mut session,
                &format!("SELECT COUNT(*) FROM t WHERE id = {deleted_row}")
            ),
            0,
            "round {round}: DELETE id={deleted_row}: the row is still visible"
        );
        deleted += 1;

        // UPDATE 改 1 行；REPLACE INTO 删掉旧版本再插入新版本，报表按 2 行。
        for (offset, template, expected_affected) in [
            (1, "UPDATE t SET v = -2 WHERE id = {id}", 1),
            (2, "REPLACE INTO t (id, v) VALUES ({id}, -1)", 2),
        ] {
            let row = deleted_row + offset;
            let statement = template.replace("{id}", &row.to_string());
            assert_eq!(run(&engine, &mut session, &statement), expected_affected);
            assert_eq!(
                count(
                    &engine,
                    &mut session,
                    &format!("SELECT COUNT(*) FROM t WHERE id = {row}")
                ),
                1,
                "round {round}: {statement}: more than one version is visible"
            );
            assert_eq!(
                count(
                    &engine,
                    &mut session,
                    &format!("SELECT COUNT(*) FROM t WHERE id = {row} AND v > 0")
                ),
                0,
                "round {round}: {statement}: the old value is still visible"
            );
            rewritten += 1;
        }
    }

    stop.store(true, Ordering::Relaxed);
    // 并发读自己的查询一次都不能出错：出错的话 panic 在这里冒出来。
    reader.join().unwrap();
    assert!(scans.load(Ordering::Relaxed) > 0);
    let live = ROWS as i64 - deleted;
    assert_eq!(count(&engine, &mut session, "SELECT COUNT(*) FROM t"), live);
    // 活着的行里只有改过值的不为正：id 为 0 的那一行值本来就是 0，它在第一轮就被删了。
    assert_eq!(
        count(
            &engine,
            &mut session,
            "SELECT COUNT(*) FROM t WHERE v > 0"
        ),
        live - rewritten
    );
}
