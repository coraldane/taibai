//! 并发读 + 逐行变更：另一个线程不停地扫同一张表，主线程一条条 DELETE / UPDATE /
//! REPLACE INTO，每条语句返回之后立刻核对被改的那一行。用来抓「读视图在变更窗口里
//! 进了缓存、之后一直按旧状态读」这一类错误——已删的行、已被替换的旧版本又冒出来。
//!
//! 第三个参数给 `forced` 时，每轮变更之前先清掉段的读缓存，逼着并发读在变更窗口里
//! 重开段；不给则只靠真实的并发撞窗口。
//!
//! Run: cargo run --release --example delete_race_stress [rows] [rounds] [forced]

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use taibai::net::session::Session;
use taibai::sql::execution::engine::{Engine, ExecResult};
use taibai::storage::segment_manager::SegmentManager;

/// 确定性的伪随机数：每次运行挑中同样的行，结果可以对比。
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

fn new_session() -> Session {
    Session::new("root".to_string(), "main".to_string())
}

/// 跑一条查询，返回第一列的总和（这里都是 `COUNT(*)`）。出错不中断，交给调用方记账。
fn count(engine: &Engine, session: &mut Session, sql: &str) -> Result<i64, String> {
    let result = engine
        .execute(session, sql)
        .map_err(|error| format!("{sql}: {error}"))?;
    let ExecResult::Query { batches, .. } = result else {
        return Err(format!("{sql}: expected a query result"));
    };
    let mut total = 0i64;
    for batch in &batches {
        match batch.scalar(0, 0) {
            Some(taibai::types::scalar::ScalarValue::Int64(Some(value))) => total += value,
            other => return Err(format!("{sql}: expected one INT64, got {other:?}")),
        }
    }
    Ok(total)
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

fn main() {
    let mut args = std::env::args().skip(1);
    let rows: u64 = args
        .next()
        .and_then(|raw| raw.parse().ok())
        .unwrap_or(500_000);
    let rounds: u64 = args
        .next()
        .and_then(|raw| raw.parse().ok())
        .unwrap_or(300);
    let forced = args.next().as_deref() == Some("forced");
    println!("rows={rows}, rounds={rounds}, forced cache misses={forced}");

    let dir = tempfile::tempdir().expect("temp dir");
    let engine = Arc::new(Engine::new(dir.path(), "main").expect("engine"));
    let mut session = new_session();
    run(
        &engine,
        &mut session,
        "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64)",
    );

    let mut first = 0;
    while first < rows {
        let end = (first + 5_000).min(rows);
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
        .expect("segments");
    assert_eq!(segments.len(), 1, "this check wants a single segment");

    // 每行还活着没有、值是不是正数：最后拿全表对账。
    let mut live = vec![true; rows as usize];
    // `v = id * 7`：id 为 0 的那一行值是 0，从一开始就不为正。
    let mut positive: Vec<bool> = (0..rows).map(|id| id > 0).collect();
    let mut random = Lcg(0x5eed);
    let pick = |random: &mut Lcg, live: &[bool]| loop {
        let id = random.next(rows);
        if live[id as usize] {
            break id;
        }
    };

    let stop = Arc::new(AtomicBool::new(false));
    let scans = Arc::new(AtomicU64::new(0));
    let scan_errors = Arc::new(AtomicU64::new(0));
    let mut ghosts: Vec<String> = Vec::new();
    let started = Instant::now();
    let reader = {
        let engine = Arc::clone(&engine);
        let stop = Arc::clone(&stop);
        let scans = Arc::clone(&scans);
        let scan_errors = Arc::clone(&scan_errors);
        thread::spawn(move || {
            let mut session = new_session();
            let mut random = Lcg(0x1234);
            while !stop.load(Ordering::Relaxed) {
                let low = random.next(rows);
                let high = (low + 50_000).min(rows);
                match count(
                    &engine,
                    &mut session,
                    &format!("SELECT COUNT(*) FROM t WHERE id >= {low} AND id < {high}"),
                ) {
                    Ok(_) => scans.fetch_add(1, Ordering::Relaxed),
                    Err(_) => scan_errors.fetch_add(1, Ordering::Relaxed),
                };
            }
        })
    };

    for round in 0..rounds {
        if forced {
            for segment in &segments {
                engine.segment_mgr().invalidate_reader(segment);
            }
        }
        // DELETE：这一行之后必须查不到。
        let id = pick(&mut random, &live);
        live[id as usize] = false;
        positive[id as usize] = false;
        let affected = run(
            &engine,
            &mut session,
            &format!("DELETE FROM t WHERE id = {id}"),
        );
        if affected != 1
            || count(
                &engine,
                &mut session,
                &format!("SELECT COUNT(*) FROM t WHERE id = {id}"),
            ) != Ok(0)
        {
            ghosts.push(format!("round {round}: DELETE id={id} is still visible"));
        }
        // UPDATE / REPLACE INTO：只能剩一个版本，而且不再是旧值。
        // UPDATE 改 1 行；REPLACE INTO 删掉旧版本再插入新版本，报表按 2 行。
        for (template, expected_affected) in [
            ("UPDATE t SET v = -2 WHERE id = {id}", 1),
            ("REPLACE INTO t (id, v) VALUES ({id}, -1)", 2),
        ] {
            let id = pick(&mut random, &live);
            let statement = template.replace("{id}", &id.to_string());
            let affected = run(&engine, &mut session, &statement);
            let versions = count(
                &engine,
                &mut session,
                &format!("SELECT COUNT(*) FROM t WHERE id = {id}"),
            );
            let stale = count(
                &engine,
                &mut session,
                &format!("SELECT COUNT(*) FROM t WHERE id = {id} AND v > 0"),
            );
            if affected != expected_affected || versions != Ok(1) || stale != Ok(0) {
                ghosts.push(format!(
                    "round {round}: {statement} id={id}: affected={affected}, versions={versions:?}, still positive={stale:?}"
                ));
            }
            positive[id as usize] = false;
        }
    }

    stop.store(true, Ordering::Relaxed);
    reader.join().unwrap();
    let elapsed = started.elapsed().as_secs_f64();

    let expected: i64 = live.iter().filter(|&alive| *alive).count() as i64;
    let expected_positive: i64 = positive.iter().filter(|&yes| *yes).count() as i64;
    let total = count(&engine, &mut session, "SELECT COUNT(*) FROM t");
    let positive_total = count(
        &engine,
        &mut session,
        "SELECT COUNT(*) FROM t WHERE v > 0",
    );
    if total != Ok(expected) || positive_total != Ok(expected_positive) {
        ghosts.push(format!(
            "final count: total={total:?} (expected {expected}), positive={positive_total:?} (expected {expected_positive})"
        ));
    }

    println!(
        "  {:<28} {} scans, {} errors, {:.1} s",
        "concurrent reader",
        scans.load(Ordering::Relaxed),
        scan_errors.load(Ordering::Relaxed),
        elapsed
    );
    for ghost in ghosts.iter().take(10) {
        println!("  GHOST  {ghost}");
    }
    if ghosts.is_empty() {
        println!("  OK: every deleted or replaced row disappeared right away");
    } else {
        println!("  FAILED: {} ghost sightings", ghosts.len());
    }
    std::process::exit(if ghosts.is_empty() { 0 } else { 1 });
}
