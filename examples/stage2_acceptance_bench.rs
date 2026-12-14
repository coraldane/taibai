//! Stage-2 acceptance measurements (plan §5, items 1–3), in-process and
//! release-only. Run:
//!   cargo run --release --example stage2_acceptance_bench
//!
//! 1. REPLACE cost for 1 / 10k / 100k rows on a 200k-row keyed table.
//! 2. Full scan of an identical-shape table with vs. without a primary key.
//! 3. A 1M-row DELETE left pending: scan cost of dirty row groups before
//!    and after `OPTIMIZE` cleanup, against a zero-delete control table.

use std::time::{Duration, Instant};

use taibai::net::session::Session;
use taibai::sql::execution::engine::Engine;

fn exec(engine: &Engine, session: &mut Session, sql: &str) {
    engine.execute(session, sql).expect(sql);
}

fn timed<T>(label: &str, run: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let value = run();
    println!("  {label:<46} {:>10.3} ms", start.elapsed().as_secs_f64() * 1000.0);
    value
}

fn insert_rows(engine: &Engine, session: &mut Session, table: &str, first: u64, end: u64) {
    let batch = 5_000u64;
    let mut start = first;
    while start < end {
        let stop = (start + batch).min(end);
        let values: Vec<String> = (start..stop)
            .map(|id| format!("({id}, {})", id * 7))
            .collect();
        exec(
            engine,
            session,
            &format!("INSERT INTO {table} (id, v) VALUES {}", values.join(", ")),
        );
        start = stop;
    }
}

fn replace_rows(engine: &Engine, session: &mut Session, first: u64, end: u64) -> Duration {
    let values: Vec<String> = (first..end)
        .map(|id| format!("({id}, -1)"))
        .collect();
    let sql = format!("REPLACE INTO t_replace (id, v) VALUES {}", values.join(", "));
    let start = Instant::now();
    exec(engine, session, &sql);
    start.elapsed()
}

fn replace_scaling(engine: &Engine, session: &mut Session) {
    println!("1) REPLACE linear cost");
    exec(
        engine,
        session,
        "CREATE TABLE t_replace (id INT64 PRIMARY KEY, v INT64)",
    );
    timed("seed insert 200k rows", || {
        insert_rows(engine, session, "t_replace", 0, 200_000)
    });
    for rows in [1u64, 10_000, 100_000] {
        let elapsed = timed(&format!("REPLACE {rows} rows"), || {
            replace_rows(engine, session, 0, rows)
        });
        println!(
            "     -> {:.1} us/row",
            elapsed.as_secs_f64() * 1e6 / rows as f64
        );
    }
}

fn keyed_vs_unkeyed_scan(engine: &Engine, session: &mut Session) {
    println!("2) full scan: primary key vs no key");
    exec(
        engine,
        session,
        "CREATE TABLE t_keyed (id INT64 PRIMARY KEY, v INT64)",
    );
    exec(engine, session, "CREATE TABLE t_plain (id INT64, v INT64)");
    for table in ["t_keyed", "t_plain"] {
        timed(&format!("insert 1M rows into {table}"), || {
            insert_rows(engine, session, table, 0, 1_000_000)
        });
    }
    timed("FLUSH", || exec(engine, session, "FLUSH"));
    // A non-foldable predicate for the scan: SUM(v) is answered from footer
    // col_sums without decoding rows, and a plain range folds from zone maps.
    // `v % 7 = 0` forces every row through the row decoder on both tables.
    const SCAN_KEYED: &str = "SELECT COUNT(*) FROM t_keyed WHERE v % 7 = 0";
    const SCAN_PLAIN: &str = "SELECT COUNT(*) FROM t_plain WHERE v % 7 = 0";
    exec(engine, session, SCAN_KEYED);
    exec(engine, session, SCAN_PLAIN);
    let keyed = {
        let start = Instant::now();
        exec(engine, session, SCAN_KEYED);
        let elapsed = start.elapsed();
        println!(
            "  {:<46} {:>10.3} ms",
            "scan t_keyed (PK, %7 predicate)",
            elapsed.as_secs_f64() * 1000.0
        );
        elapsed
    };
    let plain = {
        let start = Instant::now();
        exec(engine, session, SCAN_PLAIN);
        let elapsed = start.elapsed();
        println!(
            "  {:<46} {:>10.3} ms",
            "scan t_plain (no key, %7 predicate)",
            elapsed.as_secs_f64() * 1000.0
        );
        elapsed
    };
    println!(
        "     -> PK/no-key scan ratio: {:.3}",
        keyed.as_secs_f64() / plain.as_secs_f64()
    );
}

fn pending_deletes_scan(engine: &Engine, session: &mut Session) {
    println!("3) 1M pending deletes: dirty vs clean row-group scan");
    exec(
        engine,
        session,
        "CREATE TABLE t_del (day INT32 NOT NULL, id INT64 NOT NULL, v INT64 NOT NULL) \
         PARTITION BY YEAR(day)",
    );
    exec(
        engine,
        session,
        "CREATE TABLE t_control (day INT32 NOT NULL, id INT64 NOT NULL, v INT64 NOT NULL) \
         PARTITION BY YEAR(day)",
    );
    let mut insert_partition = |table: &str, day: i32| {
        let batch = 5_000u64;
        let mut start = 0u64;
        while start < 1_000_000 {
            let stop = (start + batch).min(1_000_000);
            let values: Vec<String> = (start..stop)
                .map(|id| format!("({day}, {id}, {})", id * 3))
                .collect();
            exec(
                engine,
                session,
                &format!("INSERT INTO {table} (day, id, v) VALUES {}", values.join(", ")),
            );
            start = stop;
        }
    };
    timed("load t_del day=20260101 (1M rows)", || {
        insert_partition("t_del", 20260101)
    });
    timed("load t_del day=20270101 (1M rows)", || {
        insert_partition("t_del", 20270101)
    });
    timed("load t_control day=20260101 (1M rows)", || {
        insert_partition("t_control", 20260101)
    });
    timed("FLUSH", || exec(engine, session, "FLUSH"));

    {
        let start = Instant::now();
        exec(
            engine,
            session,
            "DELETE FROM t_del WHERE day = 20270101 AND id % 2 = 0",
        );
        println!(
            "  {:<46} {:>10.3} ms",
            "DELETE 1M rows (day=2, every other id)",
            start.elapsed().as_secs_f64() * 1000.0
        );
    }

    // Warm, then measure: clean control, untouched partition, dirty partition.
    exec(engine, session, "SELECT SUM(v) FROM t_control");
    // Row-decoding scans: SUM over a partition folds from col_sums, so the
    // pending-delete overhead only shows with a per-row predicate.
    exec(engine, session, "SELECT COUNT(*) FROM t_control WHERE v % 7 = 0");
    exec(
        engine,
        session,
        "SELECT COUNT(*) FROM t_del WHERE day = 20260101 AND v % 7 = 0",
    );
    exec(
        engine,
        session,
        "SELECT COUNT(*) FROM t_del WHERE day = 20270101 AND v % 7 = 0",
    );
    timed("scan t_control (no deletes)", || {
        exec(engine, session, "SELECT COUNT(*) FROM t_control WHERE v % 7 = 0")
    });
    timed("scan t_del day=20260101 (clean sibling)", || {
        exec(
            engine,
            session,
            "SELECT COUNT(*) FROM t_del WHERE day = 20260101 AND v % 7 = 0",
        )
    });
    timed("scan t_del day=20270101 (1M pending deletes)", || {
        exec(
            engine,
            session,
            "SELECT COUNT(*) FROM t_del WHERE day = 20270101 AND v % 7 = 0",
        )
    });
    timed("OPTIMIZE t_del (delete cleanup)", || {
        exec(engine, session, "OPTIMIZE TABLE t_del")
    });
    timed("scan t_del day=20270101 (after cleanup)", || {
        exec(
            engine,
            session,
            "SELECT COUNT(*) FROM t_del WHERE day = 20270101 AND v % 7 = 0",
        )
    });
}

fn main() {
    let dir = tempfile::tempdir().expect("temp dir");
    let engine = Engine::new(dir.path(), "main").expect("engine");
    let mut session = Session::new("root".to_string(), "main".to_string());

    replace_scaling(&engine, &mut session);
    println!();
    keyed_vs_unkeyed_scan(&engine, &mut session);
    println!();
    pending_deletes_scan(&engine, &mut session);
}
