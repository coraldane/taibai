//! Acceptance 6: `INSERT OVERWRITE` must be atomic for concurrent readers —
//! a query running while the statement is in flight sees either the complete
//! old generation or the complete new generation, never a mix.
//!
//! The reader scans `COUNT/MIN/MAX/SUM` in a tight loop and checks the only
//! states that can be legal: `ROWS` rows whose values form one contiguous
//! range `[gen*BASE, gen*BASE+ROWS)`. A partially-applied overwrite shows up
//! as a wrong row count, two ranges mixed together, or an empty table.
//!
//! Generations never overlap (BASE > ROWS), and the first round deletes rows
//! that live in a sealed segment (deletion-vector path) while later rounds
//! delete rows still in the memtable (logical-mask path), so both delete legs
//! run under concurrent scanning.

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;

use taibai::net::session::Session;
use taibai::sql::execution::engine::{Engine, ExecResult};
use taibai::storage::segment_manager::SegmentManager;

const ROWS: i64 = 20_000;
const BASE: i64 = 1_000_000;
const ROUNDS: i64 = 8;

fn run(engine: &Engine, session: &mut Session, sql: &str) {
    match engine.execute(session, sql) {
        Ok(ExecResult::Ok { .. }) => {}
        Ok(other) => panic!("{sql}: expected a statement result, got {other:?}"),
        Err(error) => panic!("{sql}: {error}"),
    }
}

fn insert_overwrite_sql(gen: i64) -> String {
    let base = gen * BASE;
    let mut sql = String::with_capacity(ROWS as usize * 24 + 64);
    sql.push_str("INSERT OVERWRITE INTO t VALUES ");
    for id in 0..ROWS {
        if id > 0 {
            sql.push(',');
        }
        sql.push_str(&format!("({id},{})", base + id));
    }
    sql
}

fn int_at(batch: &taibai::types::batch::RecordBatch, col: usize) -> i64 {
    match batch.scalar(0, col) {
        Some(taibai::types::scalar::ScalarValue::Int64(Some(value))) => value,
        other => panic!("unexpected scalar at column {col}: {other:?}"),
    }
}

/// One scan as `(rows, min, max, sum)`.
fn scan(engine: &Engine, session: &mut Session) -> (i64, i64, i64, i64) {
    let result = engine
        .execute(session, "SELECT COUNT(*), MIN(v), MAX(v), SUM(v) FROM t")
        .unwrap_or_else(|error| panic!("scan failed: {error}"));
    let ExecResult::Query { batches, .. } = result else {
        panic!("scan: expected a query result");
    };
    let batch = batches.first().expect("scan returned no batch");
    assert!(batch.num_rows() > 0, "scan returned no rows");
    (
        int_at(batch, 0),
        int_at(batch, 1),
        int_at(batch, 2),
        int_at(batch, 3),
    )
}

/// `Some(gen)` when the observed state is exactly generation `gen`.
fn generation_of(state: (i64, i64, i64, i64)) -> Option<i64> {
    let (rows, min, max, sum) = state;
    if rows != ROWS || min % BASE != 0 || max != min + ROWS - 1 {
        return None;
    }
    let expected_sum = ROWS * min + ROWS * (ROWS - 1) / 2;
    (sum == expected_sum).then_some(min / BASE)
}

#[test]
fn insert_overwrite_is_atomic_for_concurrent_readers() {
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
        let values: Vec<String> = (first..end).map(|id| format!("({id}, {id})")).collect();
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
    assert!(!segments.is_empty(), "generation 0 must be segment-resident");

    let stop = Arc::new(AtomicBool::new(false));
    let scans = Arc::new(AtomicU64::new(0));
    let max_gen = Arc::new(AtomicI64::new(-1));
    let reader = {
        let engine = Arc::clone(&engine);
        let stop = Arc::clone(&stop);
        let scans = Arc::clone(&scans);
        let max_gen = Arc::clone(&max_gen);
        thread::spawn(move || {
            let mut session = Session::new("root".to_string(), "main".to_string());
            while !stop.load(Ordering::Relaxed) {
                let state = scan(&engine, &mut session);
                let Some(gen) = generation_of(state) else {
                    panic!(
                        "concurrent scan observed a partial overwrite state: \
                         rows={} min={} max={} sum={} (old/new generation only)",
                        state.0, state.1, state.2, state.3
                    );
                };
                max_gen.fetch_max(gen, Ordering::Relaxed);
                scans.fetch_add(1, Ordering::Relaxed);
            }
        })
    };

    for gen in 1..=ROUNDS {
        // Clear the reader cache so concurrent scans reopen the segment inside
        // the statement window instead of pinning a pre-statement view.
        for segment in &segments {
            engine.segment_mgr().invalidate_reader(segment);
        }
        run(&engine, &mut session, &insert_overwrite_sql(gen));
        assert_eq!(
            generation_of(scan(&engine, &mut session)),
            Some(gen),
            "after round {gen}: the statement's own effect must be exactly generation {gen}"
        );
    }

    // Let the reader observe the final generation before stopping it.
    thread::sleep(std::time::Duration::from_millis(200));
    stop.store(true, Ordering::Relaxed);
    // A reader panic (partial state or query error) propagates here.
    reader.join().unwrap();

    assert!(
        scans.load(Ordering::Relaxed) > ROUNDS as u64,
        "the reader must actually run through the statement windows"
    );
    assert_eq!(
        max_gen.load(Ordering::Relaxed),
        ROUNDS,
        "the reader must have observed the final generation"
    );
}
