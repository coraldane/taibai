//! Online bootstrap: a standby whose applied seq fell behind the primary's
//! replication ring is rebuilt from a consistent cut instead of being told
//! to restore from a backup. Both roles are real child processes.
//!
//! Flow: converge a standby, hard-kill it, drive enough primary mutations to
//! evict its applied seq from the primary's (deliberately tiny) event ring,
//! restart the standby, and require:
//! - the primary served an online bootstrap (its log says so),
//! - the standby converges to the latest generation,
//! - replication keeps flowing afterwards (a new overwrite lands live).

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use tempfile::TempDir;

use taibai::net::client::{Client, QueryResult};
use taibai::types::batch::RecordBatch;
use taibai::types::scalar::ScalarValue;

const ROWS: i64 = 4_000;
const GEN_BASE: i64 = 1_000_000;
/// Each round pushes several events (tail append, segment update, manifest
/// commit, delete vector). The ring keeps at most 16 entries, so evicting the
/// dead standby's watermark takes only a handful of rounds.
const OFFLINE_ROUNDS: i64 = 10;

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
         log:\n  level: info\n\
         storage:\n  data_dir: {dir}\n  default_database: main\n\
         replication:\n  role: primary\n  ring_capacity: 16\n",
        dir = yaml_path(data_dir)
    );
    std::fs::write(path, body).expect("write primary config");
}

fn write_standby_config(path: &Path, data_dir: &Path, port: u16, primary_port: u16) {
    let body = format!(
        "server:\n  host: 127.0.0.1\n  port: {port}\n\
         log:\n  level: info\n\
         storage:\n  data_dir: {dir}\n  default_database: main\n\
         replication:\n  role: standby\n  primary_addr: 127.0.0.1:{primary_port}\n  \
         user: root\n  password: taibai\n",
        dir = yaml_path(data_dir)
    );
    std::fs::write(path, body).expect("write standby config");
}

fn spawn_server(config: &Path, stdout: &Path) -> ServerProc {
    let out = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(stdout)
        .expect("open server log");
    let child = Command::new(env!("CARGO_BIN_EXE_taibai"))
        .arg("--config")
        .arg(config)
        .stdout(Stdio::from(out))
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
    let deadline = Instant::now() + Duration::from_secs(120);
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

fn wait_log_contains(path: &Path, needle: &str, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let text = std::fs::read_to_string(path).unwrap_or_default();
        if text.contains(needle) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: log {} does not contain '{needle}'",
            path.display()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn log_occurrences(path: &Path, needle: &str) -> usize {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .matches(needle)
        .count()
}

async fn wait_log_occurrences(path: &Path, needle: &str, count: usize, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if log_occurrences(path, needle) >= count {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: log {} has {} occurrences of '{needle}', expected {count}",
            path.display(),
            log_occurrences(path, needle)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn manifest_version(primary_dir: &Path) -> u64 {
    let table_dir = primary_dir.join("main").join("t");
    let records =
        taibai::storage::manifest::log::read_all(&table_dir).unwrap_or_default();
    taibai::storage::manifest::TableManifest::replay(&records).version()
}

fn standby_mirror_version(standby_dir: &Path, table: &str) -> Option<u64> {
    let raw =
        std::fs::read_to_string(standby_dir.join("wal").join("replication_manifest_versions"))
            .ok()?;
    for line in raw.lines() {
        let mut fields = line.split('\t');
        let (Some(version), Some(db), Some(name)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if db == "main" && name == table {
            return version.parse().ok();
        }
    }
    None
}

async fn wait_manifest_versions_align(primary_dir: &Path, standby_dir: &Path, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let primary_version = manifest_version(primary_dir);
        let standby_version = standby_mirror_version(standby_dir, "t");
        if primary_version > 0 && standby_version == Some(primary_version) {
            println!("manifest versions aligned at {primary_version} ({what})");
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: manifest versions did not align: primary {primary_version}, standby {standby_version:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn kill_delay_ms() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.subsec_nanos() as u64)
        .unwrap_or(0);
    10 + nanos % 240
}

#[tokio::test(flavor = "multi_thread")]
async fn standby_behind_the_ring_is_rebuilt_by_online_bootstrap() {
    let root = TempDir::new().expect("root dir");
    let primary_dir = root.path().join("primary");
    let standby_dir = root.path().join("standby");
    std::fs::create_dir_all(&primary_dir).expect("primary dir");
    std::fs::create_dir_all(&standby_dir).expect("standby dir");
    let primary_port = free_port();
    let standby_port = free_port();
    let primary_config = root.path().join("primary.yaml");
    let standby_config = root.path().join("standby.yaml");
    let primary_log = root.path().join("primary.log");
    let standby_log = root.path().join("standby.log");
    write_primary_config(&primary_config, &primary_dir, primary_port);
    write_standby_config(&standby_config, &standby_dir, standby_port, primary_port);

    let primary = spawn_server(&primary_config, &primary_log);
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

    let mut standby = spawn_server(&standby_config, &standby_log);
    wait_ready(standby_port, "standby").await;
    wait_state(standby_port, expected(0), "initial convergence").await;
    println!("baseline generation 0 converged on the standby");

    // Kill the standby and write past the tiny event ring so its persisted
    // applied seq can no longer be resumed from history.
    let _ = standby.child.kill();
    let _ = standby.child.wait();
    for gen in 1..=OFFLINE_ROUNDS {
        let mut client = try_connect(primary_port).await.expect("primary login");
        client.execute(&insert_sql(gen)).await.expect("offline insert");
        client.execute("FLUSH").await.expect("offline flush");
    }
    assert_eq!(
        read_state(primary_port).await,
        Some(expected(OFFLINE_ROUNDS)),
        "primary state while the standby was offline"
    );

    let restarted_standby = spawn_server(&standby_config, &standby_log);
    wait_ready(standby_port, "standby restart").await;
    wait_state(
        standby_port,
        expected(OFFLINE_ROUNDS),
        "convergence after online bootstrap",
    )
    .await;
    wait_log_contains(
        &primary_log,
        "serving an online bootstrap",
        "primary bootstrap",
    );
    println!("standby rebuilt from an online bootstrap cut");

    // The live bridge must resume at the cut: a new overwrite lands without
    // another bootstrap.
    let next_gen = OFFLINE_ROUNDS + 1;
    {
        let mut client = try_connect(primary_port).await.expect("primary login");
        client
            .execute(&insert_sql(next_gen))
            .await
            .expect("post-bootstrap insert");
    }
    wait_state(
        standby_port,
        expected(next_gen),
        "live stream after bootstrap",
    )
    .await;
    assert_eq!(
        read_state(primary_port).await,
        read_state(standby_port).await,
        "standby must match the primary exactly"
    );
    drop(restarted_standby);
    drop(primary);
}

/// Acceptance 7 final piece: hard-kill the PRIMARY while an overwrite is in
/// flight, restart it (its event ring is empty and the durable seq can lag
/// the on-disk state), and require the standby to detect the broken resume
/// line, rebuild from an online bootstrap cut, converge to whatever state
/// the primary recovered to, and agree on every table's manifest version.
#[tokio::test(flavor = "multi_thread")]
async fn primary_hard_kill_bootstraps_standby_and_aligns_manifest_versions() {
    let root = TempDir::new().expect("root dir");
    let primary_dir = root.path().join("primary");
    let standby_dir = root.path().join("standby");
    std::fs::create_dir_all(&primary_dir).expect("primary dir");
    std::fs::create_dir_all(&standby_dir).expect("standby dir");
    let primary_port = free_port();
    let standby_port = free_port();
    let primary_config = root.path().join("primary.yaml");
    let standby_config = root.path().join("standby.yaml");
    let primary_log = root.path().join("primary.log");
    let standby_log = root.path().join("standby.log");
    write_primary_config(&primary_config, &primary_dir, primary_port);
    write_standby_config(&standby_config, &standby_dir, standby_port, primary_port);

    let mut primary = spawn_server(&primary_config, &primary_log);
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

    let _standby = spawn_server(&standby_config, &standby_log);
    wait_ready(standby_port, "standby").await;
    wait_state(standby_port, expected(0), "initial convergence").await;
    println!("baseline generation 0 converged on the standby");

    // Drive an overwrite on the primary and hard-kill it mid-statement (the
    // kill point lands anywhere between parse and acknowledgement).
    let sql = insert_sql(1);
    let statement = tokio::spawn(async move {
        if let Some(mut client) = try_connect(primary_port).await {
            let _ = client.execute(&sql).await;
        }
    });
    let delay_ms = kill_delay_ms();
    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    let _ = primary.child.kill();
    let _ = primary.child.wait();
    statement.abort();
    println!("primary hard-killed {delay_ms} ms into generation 1");
    let bootstraps_before = log_occurrences(&primary_log, "serving an online bootstrap");

    // Restart the primary: its ring is empty and the seq file may lag the
    // recovered disk state. The standby reconnects on its own and must be
    // rebuilt from a fresh cut.
    let restarted_primary = spawn_server(&primary_config, &primary_log);
    wait_ready(primary_port, "primary restart").await;
    let primary_state = read_state(primary_port).await.expect("primary state after restart");
    assert!(
        primary_state == expected(0) || primary_state == expected(1),
        "primary hard kill left a partial state {primary_state:?}"
    );
    wait_log_occurrences(
        &primary_log,
        "serving an online bootstrap",
        bootstraps_before + 1,
        "bootstrap after primary hard kill",
    )
    .await;
    wait_state(
        standby_port,
        primary_state,
        "standby convergence after primary hard kill",
    )
    .await;
    assert_eq!(
        read_state(standby_port).await,
        Some(primary_state),
        "standby must match the recovered primary exactly"
    );
    wait_manifest_versions_align(&primary_dir, &standby_dir, "after primary hard kill").await;

    // The live bridge resumes at the cut: a new overwrite lands without
    // another bootstrap and manifest versions advance together.
    let next_gen = if primary_state == expected(1) { 2 } else { 1 };
    {
        let mut client = try_connect(primary_port).await.expect("primary login");
        client
            .execute(&insert_sql(next_gen))
            .await
            .expect("post-bootstrap insert");
    }
    wait_state(
        standby_port,
        expected(next_gen),
        "live stream after primary-hard-kill bootstrap",
    )
    .await;
    wait_manifest_versions_align(&primary_dir, &standby_dir, "after live write").await;
    assert_eq!(
        read_state(primary_port).await,
        read_state(standby_port).await,
        "standby must match the primary exactly"
    );
    drop(restarted_primary);
    drop(_standby);
}
