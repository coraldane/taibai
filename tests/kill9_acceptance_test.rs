//! Acceptance 7 (first half): hard-kill (`kill -9`) a running server while an
//! `INSERT OVERWRITE` is in flight, at random points around its commit
//! windows. Recovery must expose exactly the pre-statement table or the
//! post-statement table — the crash window may not leave a partial state
//! (half the generations, old rows plus new rows, or an empty table).
//!
//! The server is a real child process: `Child::kill` is TerminateProcess on
//! Windows and SIGKILL on unix, so no graceful flush/seal path runs.

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use taibai::net::client::{Client, QueryResult};
use taibai::types::batch::RecordBatch;
use taibai::types::scalar::ScalarValue;
use tempfile::TempDir;

const ROWS: i64 = 30_000;
const ITERATIONS: usize = 8;
const GEN_BASE: i64 = 1_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TableState {
    rows: i64,
    min: i64,
    max: i64,
    sum: i64,
}

fn expected(gen: i64) -> TableState {
    let base = gen * GEN_BASE;
    TableState {
        rows: ROWS,
        min: base,
        max: base + ROWS - 1,
        sum: ROWS * base + ROWS * (ROWS - 1) / 2,
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .expect("local addr")
        .port()
}

struct ServerProc {
    child: Child,
}

impl Drop for ServerProc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn start_server(data_dir: &Path) -> (ServerProc, u16) {
    let port = free_port();
    let child = Command::new(env!("CARGO_BIN_EXE_taibai"))
        .arg("--addr")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--data-dir")
        .arg(data_dir)
        .arg("--database")
        .arg("main")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn taibai server");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "taibai server did not start listening on {port}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    (ServerProc { child }, port)
}

async fn connect(port: u16) -> Client {
    let mut client = Client::connect(format!("127.0.0.1:{port}"))
        .await
        .expect("connect");
    client
        .login("root", "taibai", "main")
        .await
        .expect("login");
    client
}

fn insert_sql(gen: i64) -> String {
    let base = gen * GEN_BASE;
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

fn int_at(batch: &RecordBatch, row: usize, col: usize) -> i64 {
    match batch.scalar(row, col) {
        Some(ScalarValue::Int64(Some(value))) => value,
        Some(ScalarValue::Int32(Some(value))) => value as i64,
        other => panic!("unexpected scalar at ({row},{col}): {other:?}"),
    }
}

async fn read_state(port: u16) -> TableState {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(mut client) = Client::connect(format!("127.0.0.1:{port}")).await {
            if client.login("root", "taibai", "main").await.is_ok() {
                if let Ok(QueryResult::Rows { batches, .. }) = client
                    .query("SELECT COUNT(*), MIN(v), MAX(v), SUM(v) FROM t")
                    .await
                {
                    for batch in &batches {
                        if batch.num_rows() > 0 {
                            return TableState {
                                rows: int_at(batch, 0, 0),
                                min: int_at(batch, 0, 1),
                                max: int_at(batch, 0, 2),
                                sum: int_at(batch, 0, 3),
                            };
                        }
                    }
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "table state unreadable after hard kill"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn kill_delay_ms() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.subsec_nanos() as u64)
        .unwrap_or(0);
    // Spread kills across the statement: parse/stage, segment tombstones,
    // commit, and the ack window.
    10 + nanos % 240
}

#[tokio::test(flavor = "multi_thread")]
async fn insert_overwrite_survives_hard_kill_in_any_window() {
    let data_dir = TempDir::new().expect("data dir");

    // Baseline: one durable generation, then a clean restart.
    {
        let (server, port) = start_server(data_dir.path()).await;
        let mut client = connect(port).await;
        client
            .execute("CREATE TABLE t (id INT64, v INT64)")
            .await
            .expect("create table");
        let sql = insert_sql(0);
        client.execute(&sql).await.expect("baseline insert");
        client.execute("FLUSH").await.expect("baseline flush");
        drop(client);
        drop(server);
    }
    {
        let (server, port) = start_server(data_dir.path()).await;
        assert_eq!(
            read_state(port).await,
            expected(0),
            "baseline state after clean restart"
        );
        drop(server);
    }

    let mut current_gen = 0i64;
    for iteration in 0..ITERATIONS {
        let next_gen = current_gen + 1;
        let (mut server, port) = start_server(data_dir.path()).await;
        let mut client = connect(port).await;
        let sql = insert_sql(next_gen);
        // Fire the statement and hard-kill the server without waiting for the
        // response: the client task is aborted with the process.
        let statement = tokio::spawn(async move {
            let _ = client.execute(&sql).await;
        });
        let delay_ms = kill_delay_ms();
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        let _ = server.child.kill();
        let _ = server.child.wait();
        statement.abort();
        drop(server);

        let (verify_server, verify_port) = start_server(data_dir.path()).await;
        let state = read_state(verify_port).await;
        drop(verify_server);

        let old = expected(current_gen);
        let new = expected(next_gen);
        assert!(
            state == old || state == new,
            "iteration {iteration}: hard kill left a partial state {state:?} \
             (old {old:?}, new {new:?})"
        );
        if state == new {
            current_gen = next_gen;
        }
        println!(
            "iteration {iteration}: recovered generation {current_gen} \
             (delay {delay_ms} ms)"
        );
    }
}
