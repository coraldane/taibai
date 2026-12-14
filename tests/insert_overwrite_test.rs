//! `INSERT OVERWRITE` semantics: the incoming rows replace every row of the
//! partitions they belong to, atomically, with no residue of the old rows.

use tempfile::TempDir;

use taibai::net::session::Session;
use taibai::sql::execution::engine::{Engine, ExecResult};
use taibai::types::scalar::ScalarValue;

fn create_engine() -> (TempDir, Engine, Session) {
    let temp_dir = TempDir::new().expect("failed to create temp dir");
    let engine = Engine::new(temp_dir.path(), "main").expect("failed to create engine");
    let session = Session::new("root".to_string(), "main".to_string());
    (temp_dir, engine, session)
}

fn collect_rows(result: ExecResult) -> Vec<Vec<ScalarValue>> {
    let ExecResult::Query { batches, .. } = result else {
        panic!("expected query result");
    };
    let mut rows = Vec::new();
    for batch in batches {
        for row_idx in 0..batch.num_rows() {
            rows.push(
                (0..batch.num_columns())
                    .map(|col_idx| batch.scalar(row_idx, col_idx).expect("scalar"))
                    .collect(),
            );
        }
    }
    rows
}

fn int(v: Option<i32>) -> Option<i32> {
    v
}

fn i32_of(value: &ScalarValue) -> i64 {
    match value {
        ScalarValue::Int32(Some(v)) => i64::from(*v),
        ScalarValue::Int64(Some(v)) => *v,
        other => panic!("expected integer value, got {:?}", other),
    }
}

fn insert_rows_affected(result: ExecResult) -> u64 {
    match result {
        ExecResult::Ok { rows_affected } => rows_affected,
        other => panic!("expected ok result, got {:?}", other),
    }
}

#[test]
fn insert_overwrite_unpartitioned_replaces_every_row() {
    let (_dir, engine, mut session) = create_engine();
    engine
        .execute(&mut session, "CREATE TABLE t_all (id INT, v INT)")
        .expect("create table");
    engine
        .execute(&mut session, "INSERT INTO t_all VALUES (1, 10), (2, 20), (3, 30)")
        .expect("seed rows");

    let affected = insert_rows_affected(
        engine
            .execute(&mut session, "INSERT OVERWRITE t_all VALUES (2, 200), (4, 40)")
            .expect("overwrite"),
    );
    assert_eq!(affected, 5);

    let rows = collect_rows(
        engine
            .execute(&mut session, "SELECT id, v FROM t_all ORDER BY id")
            .expect("select"),
    );
    let values: Vec<(i64, i64)> = rows
        .iter()
        .map(|row| (i32_of(&row[0]), i32_of(&row[1])))
        .collect();
    assert_eq!(values, vec![(2, 200), (4, 40)]);

    // A second overwrite with a disjoint key set leaves no residue.
    engine
        .execute(&mut session, "INSERT OVERWRITE t_all VALUES (9, 90)")
        .expect("second overwrite");
    let rows = collect_rows(
        engine
            .execute(&mut session, "SELECT id, v FROM t_all")
            .expect("select after second overwrite"),
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(i32_of(&rows[0][0]), 9);
}

#[test]
fn insert_overwrite_partition_leaves_other_partitions() {
    let (_dir, engine, mut session) = create_engine();
    engine
        .execute(
            &mut session,
            "CREATE TABLE t_part (d INT, id INT, v INT, PRIMARY KEY (d, id)) PARTITION BY DAY(d)",
        )
        .expect("create table");
    engine
        .execute(
            &mut session,
            "INSERT INTO t_part VALUES (20260901, 1, 10), (20260901, 2, 20), (20260902, 3, 30)",
        )
        .expect("seed rows");

    let affected = insert_rows_affected(
        engine
            .execute(
                &mut session,
                "INSERT OVERWRITE t_part VALUES (20260901, 9, 90)",
            )
            .expect("overwrite"),
    );
    assert_eq!(affected, 3);

    let rows = collect_rows(
        engine
            .execute(&mut session, "SELECT d, id, v FROM t_part ORDER BY d, id")
            .expect("select"),
    );
    let values: Vec<(i64, i64, i64)> = rows
        .iter()
        .map(|row| {
            (
                i32_of(&row[0]),
                i32_of(&row[1]),
                i32_of(&row[2]),
            )
        })
        .collect();
    assert_eq!(values, vec![(20260901, 9, 90), (20260902, 3, 30)]);

    // The old primary key of the overwritten partition is free again.
    let result = engine.execute(
        &mut session,
        "INSERT INTO t_part VALUES (20260901, 1, 11)",
    );
    assert!(result.is_ok(), "old key must be reusable: {:?}", result.err());
}

#[test]
fn insert_overwrite_select_replaces_covered_partitions() {
    let (_dir, engine, mut session) = create_engine();
    engine
        .execute(
            &mut session,
            "CREATE TABLE t_part (d INT, id INT, v INT, PRIMARY KEY (d, id)) PARTITION BY DAY(d)",
        )
        .expect("create table");
    engine
        .execute(
            &mut session,
            "INSERT INTO t_part VALUES (20260901, 1, 10), (20260902, 3, 30)",
        )
        .expect("seed rows");
    engine
        .execute(&mut session, "CREATE TABLE src (d INT, id INT, v INT)")
        .expect("create source");
    engine
        .execute(&mut session, "INSERT INTO src VALUES (20260901, 7, 70)")
        .expect("seed source");

    engine
        .execute(
            &mut session,
            "INSERT OVERWRITE t_part SELECT d, id, v FROM src",
        )
        .expect("overwrite from select");

    let rows = collect_rows(
        engine
            .execute(&mut session, "SELECT d, id, v FROM t_part ORDER BY d, id")
            .expect("select"),
    );
    let values: Vec<(i64, i64, i64)> = rows
        .iter()
        .map(|row| (i32_of(&row[0]), i32_of(&row[1]), i32_of(&row[2])))
        .collect();
    assert_eq!(values, vec![(20260901, 7, 70), (20260902, 3, 30)]);
}

#[test]
fn insert_overwrite_rejects_key_without_partition_column() {
    let (_dir, engine, mut session) = create_engine();
    engine
        .execute(
            &mut session,
            "CREATE TABLE t_key (d INT, id INT, v INT, PRIMARY KEY (id)) PARTITION BY DAY(d)",
        )
        .expect("create table");

    let error = engine
        .execute(
            &mut session,
            "INSERT OVERWRITE t_key VALUES (20260901, 1, 10)",
        )
        .expect_err("overwrite must be refused");
    let message = error.to_string();
    assert!(
        message.contains("partition column"),
        "unexpected error: {}",
        message
    );
    // Nothing was written or deleted.
    let rows = collect_rows(
        engine
            .execute(&mut session, "SELECT COUNT(*) FROM t_key")
            .expect("select"),
    );
    assert_eq!(i32_of(&rows[0][0]), 0);
}

#[test]
fn insert_overwrite_unpartitioned_unique_key_frees_old_keys() {
    let (_dir, engine, mut session) = create_engine();
    engine
        .execute(
            &mut session,
            "CREATE TABLE t_uniq (id INT, code INT, UNIQUE KEY uk_code (code))",
        )
        .expect("create table");
    engine
        .execute(&mut session, "INSERT INTO t_uniq VALUES (1, 100), (2, 200)")
        .expect("seed rows");

    engine
        .execute(&mut session, "INSERT OVERWRITE t_uniq VALUES (3, 300)")
        .expect("overwrite");

    let rows = collect_rows(
        engine
            .execute(&mut session, "SELECT id, code FROM t_uniq")
            .expect("select"),
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(i32_of(&rows[0][0]), 3);
    assert_eq!(i32_of(&rows[0][1]), 300);

    // The overwritten unique values are reusable, and the overwritten row's
    // own value is still tracked as taken.
    engine
        .execute(&mut session, "INSERT INTO t_uniq VALUES (4, 100)")
        .expect("old unique value must be reusable");
    let duplicate = engine.execute(&mut session, "INSERT INTO t_uniq VALUES (5, 300)");
    assert!(
        duplicate.is_err(),
        "the replacement row's unique value must still be reserved"
    );
}

#[test]
fn insert_overwrite_refused_inside_explicit_transaction() {
    let (_dir, engine, mut session) = create_engine();
    engine
        .execute(&mut session, "CREATE TABLE t_txn (id INT, v INT)")
        .expect("create table");
    engine.execute(&mut session, "BEGIN").expect("begin");

    let error = engine
        .execute(&mut session, "INSERT OVERWRITE t_txn VALUES (1, 10)")
        .expect_err("overwrite inside a transaction must be refused");
    assert!(
        error.to_string().contains("explicit transaction"),
        "unexpected error: {}",
        error
    );
    let _ = engine.execute(&mut session, "ROLLBACK");
}

#[test]
fn insert_overwrite_empty_source_is_a_noop() {
    let (_dir, engine, mut session) = create_engine();
    engine
        .execute(&mut session, "CREATE TABLE t_empty (id INT, v INT)")
        .expect("create table");
    engine
        .execute(&mut session, "INSERT INTO t_empty VALUES (1, 10)")
        .expect("seed rows");
    engine
        .execute(&mut session, "CREATE TABLE empty_src (id INT, v INT)")
        .expect("create source");

    let affected = insert_rows_affected(
        engine
            .execute(
                &mut session,
                "INSERT OVERWRITE t_empty SELECT id, v FROM empty_src",
            )
            .expect("overwrite from empty source"),
    );
    assert_eq!(affected, 0);
    let rows = collect_rows(
        engine
            .execute(&mut session, "SELECT id FROM t_empty")
            .expect("select"),
    );
    assert_eq!(rows.len(), 1, "an empty source overwrites nothing");
}

// Silence an unused-helper warning when the integer cast helper is not needed
// on every target assertion shape.
#[allow(dead_code)]
fn optional_int(value: Option<i32>) -> Option<i32> {
    int(value)
}
