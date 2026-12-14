//! 持久清单重放：`TAIBAI_MANIFEST_READS=1` 下提交在发布前 fsync 并留下持久
//! 标记，进程重启后的首次访问只重放日志，不再退回目录 bootstrap。
//!
//! 本文件只有一个测试且独占进程：目录 bootstrap 计数是进程级全局量，和别的
//! 测试并行跑会相互干扰。

use taibai::common::config::PubSubSettings;
use taibai::net::session::Session;
use taibai::sql::execution::engine::{Engine, ExecResult};
use taibai::sql::execution::AutoCompactConfig;
use taibai::storage::manifest::shadow;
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

#[test]
fn durable_manifest_replays_without_directory_bootstrap() {
    std::env::set_var(shadow::READS_ENV, "1");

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
        let values = (1..=10)
            .map(|id| format!("({id}, {id})"))
            .collect::<Vec<_>>()
            .join(", ");
        engine
            .execute(&mut session, &format!("INSERT INTO t VALUES {values}"))
            .expect("insert");
        engine
            .execute(&mut session, "FLUSH TABLE t")
            .expect("flush");
        assert_eq!(scan_ids(&engine, &mut session), (1..=10).collect::<Vec<_>>());
        assert!(
            shadow::replay_ready(&table_dir).expect("replay check"),
            "durable commits should leave the log replay-ready"
        );
    }

    let baseline = shadow::directory_bootstrap_count();

    // 模拟进程重启：丢掉这张表的进程内缓存，再建一个全新引擎。
    shadow::forget_registry_entry(&table_dir);
    let engine = new_engine(&dir);
    let paths = engine
        .segment_mgr()
        .visible_segment_paths(&table_dir)
        .expect("visible paths")
        .expect("restart must serve reads from the replayed durable log");
    assert!(!paths.is_empty(), "replayed manifest should list sealed segments");
    assert_eq!(
        shadow::directory_bootstrap_count(),
        baseline,
        "restart must not fall back to directory bootstrap"
    );

    let mut session = session();
    assert_eq!(scan_ids(&engine, &mut session), (1..=10).collect::<Vec<_>>());
    assert_eq!(
        shadow::directory_bootstrap_count(),
        baseline,
        "reads after restart stay on the replayed manifest"
    );
}
