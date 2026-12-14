//! Acceptance 7 (standby side): hard-kill (`kill -9`) a running standby
//! server while it is applying the primary's replication stream, restart it,
//! and require it to converge to the primary's state. The standby resumes
//! from its persisted applied-seq watermark; the primary keeps running (no
//! bootstrap involved), so this pins the applier's crash safety: replayed
//! tail appends, sidecar mutations, segment fetches and manifest commits all
//! have to be idempotent across an abrupt process death.
//!
//! Both roles are real child processes driven through config files:
//! - primary: `replication.role = primary` (event stream + commit mirroring)
//! - standby: `replication.role = standby` pointing at the primary.

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use tempfile::TempDir;

use taibai::net::client::{Client, QueryResult};
use taibai::types::batch::RecordBatch;
use taibai::types::scalar::ScalarValue;

const ROWS: i64 = 10_000;
const ITERATIONS: usize = 5;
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

fn yaml_path(path: &Path) -> String {
    // Single-quoted YAML scalar: backslashes stay literal on Windows.
    format!("'{}'", path.display())
}

fn write_primary_config(path: &Path, data_dir: &Path, port: u16) {
    let body = format!(
        "server:\n  host: 127.0.0.1\n  port: {port}\n\
         storage:\n  data_dir: {dir}\n  default_database: main\n\
         replication:\n  role: primary\n",
        dir = yaml_path(data_dir)
    );
    std::fs::write(path, body).expect("write primary config");
}

fn write_standby_config(path: &Path, data_dir: &Path, port: u16, primary_port: u16) {
    let body = format!(
        "server:\n  host: 127.0.0.1\n  port: {port}\n\
         storage:\n  data_dir: {dir}\n  default_database: main\n\
         replication:\n  role: standby\n  primary_addr: 127.0.0.1:{primary_port}\n  \
         user: root\n  password: taibai\n",
        dir = yaml_path(data_dir)
    );
    std::fs::write(path, body).expect("write standby config");
}

fn spawn_server(config: &Path) -> ServerProc {
    let child = Command::new(env!("CARGO_BIN_EXE_taibai"))
        .arg("--config")
        .arg(config)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn taibai server");
    ServerProc { child }
}

async fn try_connect(port: u16) -> Option<Client> {
    let mut client = Client::connect(format!("127.0.0.1:{port}")).await.ok()?;
    client.login("root", "taibai", "main").await.ok()?;
    Some(client)
}

async fn wait_ready(port: u16, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if try_connect(port).await.is_some() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what} server did not accept a login on port {port}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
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

async fn read_state(port: u16) -> Option<TableState> {
    let mut client = try_connect(port).await?;
    let QueryResult::Rows { batches, .. } = client
        .query("SELECT COUNT(*), MIN(v), MAX(v), SUM(v) FROM t")
        .await
        .ok()?
    else {
        return None;
    };
    for batch in &batches {
        if batch.num_rows() > 0 {
            return Some(TableState {
                rows: int_at(batch, 0, 0),
                min: int_at(batch, 0, 1),
                max: int_at(batch, 0, 2),
                sum: int_at(batch, 0, 3),
            });
        }
    }
    None
}

async fn wait_state(port: u16, want: TableState, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        if read_state(port).await == Some(want) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: standby did not converge to {want:?} on port {port}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn kill_delay_ms() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.subsec_nanos() as u64)
        .unwrap_or(0);
    // Spread kills across the applier's apply windows: tail append, sidecar
    // mutation, segment fetch and manifest-commit handling.
    10 + nanos % 190
}

#[tokio::test(flavor = "multi_thread")]
async fn standby_survives_hard_kill_and_converges() {
    let root = TempDir::new().expect("root dir");
    let primary_dir = root.path().join("primary");
    let standby_dir = root.path().join("standby");
    std::fs::create_dir_all(&primary_dir).expect("primary dir");
    std::fs::create_dir_all(&standby_dir).expect("standby dir");
    let primary_port = free_port();
    let standby_port = free_port();
    let primary_config = root.path().join("primary.yaml");
    let standby_config = root.path().join("standby.yaml");
    write_primary_config(&primary_config, &primary_dir, primary_port);
    write_standby_config(&standby_config, &standby_dir, standby_port, primary_port);

    let primary = spawn_server(&primary_config);
    wait_ready(primary_port, "primary").await;
    {
        let mut client = try_connect(primary_port).await.expect("primary login");
        client
            .execute("CREATE TABLE t (id INT64 PRIMARY KEY, v INT64)")
            .await
            .expect("create table");
        client
            .execute(&insert_sql(0))
            .await
            .expect("baseline insert");
        client.execute("FLUSH").await.expect("baseline flush");
    }

    let mut standby = spawn_server(&standby_config);
    wait_ready(standby_port, "standby").await;
    wait_state(standby_port, expected(0), "initial convergence").await;
    println!("baseline generation 0 converged on the standby");

    for iteration in 0..ITERATIONS {
        let next_gen = (iteration as i64) + 1;
        let sql = insert_sql(next_gen);
        let statement = tokio::spawn(async move {
            let mut client = try_connect(primary_port)
                .await
                .expect("primary login for statement");
            client.execute(&sql).await
        });
        let delay_ms = kill_delay_ms();
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        let _ = standby.child.kill();
        let _ = standby.child.wait();
        statement
            .await
            .expect("statement task panicked")
            .expect("primary statement must complete");
        assert_eq!(
            read_state(primary_port).await,
            Some(expected(next_gen)),
            "primary state after its own statement"
        );

        standby = spawn_server(&standby_config);
        wait_ready(standby_port, "standby restart").await;
        wait_state(
            standby_port,
            expected(next_gen),
            &format!("iteration {iteration} convergence after hard kill"),
        )
        .await;
        assert_eq!(
            read_state(primary_port).await,
            read_state(standby_port).await,
            "iteration {iteration}: standby must match the primary exactly"
        );
        println!(
            "iteration {iteration}: standby recovered to generation {next_gen} \
             (killed {delay_ms} ms into the stream)"
        );
    }
    drop(primary);
}
