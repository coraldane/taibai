//! SHOW USER 必须输出真实用户元数据：锁定状态与创建时间。
//! 回归背景：曾只返回一列用户名，导致 UI 用户页的 Created At 列
//! 永远为空、Status 列只能硬编码 Active（锁定账号也显示正常）。

use tempfile::TempDir;

use taibai::net::session::Session;
use taibai::sql::execution::engine::{Engine, ExecResult};
use taibai::types::scalar::ScalarValue;

#[test]
fn show_user_reports_lock_state_and_created_at() {
    let temp_dir = TempDir::new().expect("failed to create temp dir");
    let engine = Engine::new(temp_dir.path(), "main").expect("failed to create engine");
    let mut session = Session::new("root".to_string(), "main".to_string());

    engine
        .execute(&mut session, "CREATE USER alice IDENTIFIED BY 'password1'")
        .expect("create alice");
    engine
        .execute(&mut session, "CREATE USER bob IDENTIFIED BY 'password1'")
        .expect("create bob");
    engine
        .execute(&mut session, "ALTER USER bob LOCK")
        .expect("lock bob");

    let result = engine.execute(&mut session, "SHOW USER").expect("show user");
    match result {
        ExecResult::Query { schema, batches } => {
            let names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
            assert_eq!(names, vec!["User", "Locked", "CreatedAt"]);

            let mut rows: Vec<(String, bool, String)> = Vec::new();
            for batch in batches {
                for row in 0..batch.num_rows() {
                    let name = match batch.scalar(row, 0) {
                        Some(ScalarValue::VarChar(Some(name))) => name,
                        other => panic!("expected user name, got {:?}", other),
                    };
                    let locked = match batch.scalar(row, 1) {
                        Some(ScalarValue::Bool(Some(locked))) => locked,
                        other => panic!("expected locked flag, got {:?}", other),
                    };
                    let created = match batch.scalar(row, 2) {
                        Some(ScalarValue::VarChar(Some(created))) => created,
                        other => panic!("expected created time, got {:?}", other),
                    };
                    rows.push((name, locked, created));
                }
            }

            // 按用户名排序：alice、bob（已锁定）、引擎自动种子的 root
            assert_eq!(rows.len(), 3, "unexpected row count: {:?}", rows);
            assert_eq!(rows[0].0, "alice");
            assert!(!rows[0].1);
            assert_eq!(rows[1].0, "bob");
            assert!(rows[1].1, "bob was locked but SHOW USER says unlocked");
            assert_eq!(rows[2].0, "root");
            assert!(!rows[2].1);

            // 创建时间格式：YYYY-MM-DD HH:MM:SS（服务器本地时区）
            for (_, _, created) in &rows {
                assert_eq!(created.len(), 19, "unexpected time format: {}", created);
                assert!(
                    created.as_bytes()[4] == b'-'
                        && created.as_bytes()[7] == b'-'
                        && created.as_bytes()[10] == b' '
                        && created.as_bytes()[13] == b':'
                        && created.as_bytes()[16] == b':',
                    "unexpected time format: {}",
                    created
                );
            }
        }
        other => panic!("expected query result, got {:?}", other),
    }
}
