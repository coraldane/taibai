//! 影子清单长时间对账：混跑 INSERT / FLUSH / DELETE / UPDATE / REPLACE 与重启，
//! 在每个检查点断言「清单 vs 磁盘」零漂移。
//!
//! 关掉后台自动压缩，保证段集合变化只来自语句本身，对账结果确定。

use taibai::common::config::PubSubSettings;
use taibai::net::session::Session;
use taibai::sql::execution::engine::Engine;
use taibai::sql::execution::AutoCompactConfig;
use taibai::storage::segment_manager::SegmentConfig;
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

fn insert_wave(engine: &Engine, session: &mut Session, start: i64, rows: i64) {
    let values = (start..start + rows)
        .map(|id| format!("({id}, {}, 'w{id}')", id * 2))
        .collect::<Vec<_>>()
        .join(", ");
    engine
        .execute(session, &format!("INSERT INTO t VALUES {values}"))
        .expect("insert wave");
}

fn assert_zero_drift(engine: &Engine, checkpoint: &str) {
    let diff = engine
        .segment_mgr()
        .manifest_reconcile("main", "t")
        .expect("reconcile");
    assert!(diff.is_consistent(), "drift at {checkpoint}: {diff:?}");
}

#[test]
fn mixed_dml_and_restart_keep_the_shadow_manifest_at_zero_drift() {
    std::env::set_var(taibai::storage::manifest::shadow::ENABLE_ENV, "1");

    let dir = TempDir::new().unwrap();
    {
        let engine = new_engine(&dir);
        let mut session = session();
        engine
            .execute(
                &mut session,
                "CREATE TABLE t (id INT64, v INT64, s VARCHAR, PRIMARY KEY (id))",
            )
            .expect("create table");

        // 多轮交错：每轮插入→落盘→删除→更新→替换，每个检查点都对账。
        // 段集合持续增长，删除数在已封存段上反复变化，覆盖长跑形态。
        for round in 0..8i64 {
            let base = round * 20;
            insert_wave(&engine, &mut session, base, 20);
            engine
                .execute(&mut session, "FLUSH TABLE t")
                .expect("flush round");
            assert_zero_drift(&engine, &format!("round {round} flush"));

            engine
                .execute(
                    &mut session,
                    &format!("DELETE FROM t WHERE id >= {base} AND id < {}", base + 5),
                )
                .expect("delete round");
            assert_zero_drift(&engine, &format!("round {round} delete"));

            engine
                .execute(
                    &mut session,
                    &format!("UPDATE t SET v = {} WHERE id >= {} AND id < {}", 7000 + round, base + 5, base + 10),
                )
                .expect("update round");
            assert_zero_drift(&engine, &format!("round {round} update"));

            // base+7 命中已更新行（冲突腿），base+500 是新行（纯插入腿）。
            engine
                .execute(
                    &mut session,
                    &format!(
                        "REPLACE INTO t VALUES ({}, 555, 'r{round}'), ({}, 1, 'n{round}')",
                        base + 7,
                        base + 500
                    ),
                )
                .expect("replace round");
            assert_zero_drift(&engine, &format!("round {round} replace"));
        }
    }

    // 重启：新进程内的第一次结构对账会校正全部已封存段的删除数。
    {
        let engine = new_engine(&dir);
        let mut session = session();
        engine
            .execute(&mut session, "FLUSH TABLE t")
            .expect("flush after restart");
        assert_zero_drift(&engine, "after restart flush");

        engine
            .execute(&mut session, "DELETE FROM t WHERE id >= 500")
            .expect("delete after restart");
        assert_zero_drift(&engine, "after restart delete");
        engine
            .execute(
                &mut session,
                "REPLACE INTO t VALUES (3, 333, 'post-restart')",
            )
            .expect("replace after restart");
        assert_zero_drift(&engine, "after restart replace");
    }
}
