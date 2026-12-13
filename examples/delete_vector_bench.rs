//! In-process benchmark for row-level changes on sealed segments: 300 point
//! `DELETE` / `UPDATE` / `REPLACE INTO` each, scans over the changed segment,
//! one bulk `DELETE`, then a restart that must find every change still in
//! place.
//!
//! Run: cargo run --release --example delete_vector_bench [rows]

use std::time::{Duration, Instant};

use taibai::net::session::Session;
use taibai::sql::execution::engine::{Engine, ExecResult};
use taibai::storage::segment_manager::SegmentManager;

/// 确定性的伪随机数：两次运行挑中同样的行，结果可以对比。
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % bound
    }
}

fn count(engine: &Engine, session: &mut Session, sql: &str) -> i64 {
    let result = engine.execute(session, sql).expect("query");
    let ExecResult::Query { batches, .. } = result else {
        panic!("expected a query result for {sql}");
    };
    batches
        .iter()
        .map(|batch| match batch.scalar(0, 0) {
            Some(taibai::types::scalar::ScalarValue::Int64(Some(value))) => value,
            other => panic!("expected one INT64, got {other:?}"),
        })
        .sum()
}

fn timed(label: &str, run: impl FnOnce() -> i64) -> i64 {
    let start = Instant::now();
    let value = run();
    println!(
        "  {label:<28} {value:>10} rows in {:>9.3} ms",
        start.elapsed().as_secs_f64() * 1000.0
    );
    value
}

/// 跑 `statements` 条单行语句，返回总耗时。
fn point_statements(
    engine: &Engine,
    session: &mut Session,
    label: &str,
    statements: impl Iterator<Item = String>,
) -> Duration {
    let mut total = Duration::ZERO;
    let mut slowest = Duration::ZERO;
    let mut run = 0;
    for sql in statements {
        let start = Instant::now();
        let result = engine
            .execute(session, &sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let elapsed = start.elapsed();
        if !matches!(result, ExecResult::Ok { .. }) {
            panic!("{sql}: expected a statement result");
        }
        total += elapsed;
        slowest = slowest.max(elapsed);
        run += 1;
    }
    println!(
        "  {label:<28} x{run:<3} total {:>9.1} ms   avg {:>8.3} ms   max {:>8.3} ms",
        total.as_secs_f64() * 1000.0,
        total.as_secs_f64() * 1000.0 / run as f64,
        slowest.as_secs_f64() * 1000.0
    );
    total
}

fn main() {
    let rows: u64 = std::env::args()
        .nth(1)
        .and_then(|raw| raw.parse().ok())
        .unwrap_or(2_000_000);
    let points = 300;
    println!("rows={rows}, point statements per kind={points}");

    let dir = tempfile::tempdir().expect("temp dir");
    let engine = Engine::new(dir.path(), "main").expect("engine");
    let mut session = Session::new("root".to_string(), "main".to_string());
    engine
        .execute(
            &mut session,
            "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64)",
        )
        .expect("create table");

    let start = Instant::now();
    let batch = 5_000u64;
    let mut first = 0;
    while first < rows {
        let end = (first + batch).min(rows);
        let values: Vec<String> = (first..end)
            .map(|id| format!("({id}, {})", id * 7))
            .collect();
        let sql = format!("INSERT INTO t (id, v) VALUES {}", values.join(", "));
        engine.execute(&mut session, &sql).expect("insert");
        first = end;
    }
    engine
        .execute(&mut session, "FLUSH TABLE t")
        .expect("flush");
    let segments = SegmentManager::discover_segments(&engine.segment_mgr().table_dir("main", "t"))
        .expect("segments");
    println!(
        "  {:<28} {} segments in {:.1} ms",
        "load + flush",
        segments.len(),
        start.elapsed().as_secs_f64() * 1000.0
    );

    // 每行的期望值和是否还活着：`v > 0` 的行数用来和扫描结果对账。
    let mut values: Vec<i64> = (0..rows).map(|id| id as i64 * 7).collect();
    let mut live = vec![true; rows as usize];

    scan(&engine, &mut session, "scan clean (first)", &values, &live);
    scan(&engine, &mut session, "scan clean (warm)", &values, &live);

    // 每一轮挑互不重复的行；UPDATE 和 REPLACE 只挑还活着的行。
    let mut random = Lcg(0x5eed);
    let deleted: Vec<u64> = (0..points)
        .map(|_| {
            let id = random.next(rows);
            live[id as usize] = false;
            id
        })
        .collect();
    let pick_live = |random: &mut Lcg| loop {
        let id = random.next(rows);
        if live[id as usize] {
            break id;
        }
    };
    let updated: Vec<u64> = (0..points).map(|_| pick_live(&mut random)).collect();
    let replaced: Vec<u64> = (0..points).map(|_| pick_live(&mut random)).collect();

    println!("point statements on sealed segments:");
    point_statements(
        &engine,
        &mut session,
        "DELETE",
        deleted
            .iter()
            .map(|id| format!("DELETE FROM t WHERE id = {id}")),
    );
    for &id in &updated {
        values[id as usize] = -2;
    }
    point_statements(
        &engine,
        &mut session,
        "UPDATE",
        updated
            .iter()
            .map(|id| format!("UPDATE t SET v = -2 WHERE id = {id}")),
    );
    for &id in &replaced {
        values[id as usize] = -1;
    }
    point_statements(
        &engine,
        &mut session,
        "REPLACE INTO",
        replaced
            .iter()
            .map(|id| format!("REPLACE INTO t (id, v) VALUES ({id}, -1)")),
    );

    scan(
        &engine,
        &mut session,
        "scan after point changes",
        &values,
        &live,
    );

    let bulk_end = rows / 10;
    live[..bulk_end as usize].fill(false);
    let start = Instant::now();
    let result = engine
        .execute(
            &mut session,
            &format!("DELETE FROM t WHERE id < {bulk_end}"),
        )
        .expect("bulk delete");
    let ExecResult::Ok { rows_affected } = result else {
        panic!("expected a statement result");
    };
    println!(
        "  {:<28} {} rows in {:.1} ms (statement reports {rows_affected})",
        "bulk DELETE (10%)",
        rows / 10 - deleted.iter().filter(|&&id| id < bulk_end).count() as u64,
        start.elapsed().as_secs_f64() * 1000.0
    );

    scan(
        &engine,
        &mut session,
        "scan after bulk delete",
        &values,
        &live,
    );
    let expected: i64 = live.iter().filter(|&&alive| alive).count() as i64;
    let counted = timed("COUNT(*)", || {
        count(&engine, &mut session, "SELECT COUNT(*) FROM t")
    });
    assert_eq!(counted, expected, "live row count before restart");

    drop(engine);
    let engine = Engine::new(dir.path(), "main").expect("engine after restart");
    let mut session = Session::new("root".to_string(), "main".to_string());
    let restarted = timed("COUNT(*) after restart", || {
        count(&engine, &mut session, "SELECT COUNT(*) FROM t")
    });
    assert_eq!(restarted, expected, "live row count after restart");
    scan(&engine, &mut session, "scan after restart", &values, &live);
    println!("  deletes / updates / replaces all intact after the restart");
}

/// 带谓词的全表扫描，结果必须等于按期望值算出来的行数。
fn scan(engine: &Engine, session: &mut Session, label: &str, values: &[i64], live: &[bool]) {
    let expected: i64 = values
        .iter()
        .zip(live)
        .filter(|(&value, &alive)| alive && value > 0)
        .count() as i64;
    let counted = timed(label, || {
        count(engine, session, "SELECT COUNT(*) FROM t WHERE v > 0")
    });
    assert_eq!(counted, expected, "scan disagrees with the expected value");
}
