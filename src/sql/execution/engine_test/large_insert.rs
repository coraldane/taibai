use super::*;

fn values_sql(table: &str, start: i64, end: i64) -> String {
    let mut sql = format!("INSERT INTO {} VALUES ", table);
    for value in start..end {
        if value != start {
            sql.push_str(", ");
        }
        sql.push('(');
        sql.push_str(&value.to_string());
        sql.push(')');
    }
    sql
}

fn count_rows(engine: &Engine, session: &mut Session, table: &str) -> i64 {
    first_i64(
        engine
            .execute(session, &format!("SELECT COUNT(*) FROM {table}"))
            .unwrap(),
        0,
        0,
    )
}

#[test]
fn fast_values_insert_slices_above_boundary_and_survives_restart() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let rows = crate::sql::execution::dml_insert::INSERT_BATCH_SLICE_ROWS as i64 + 1;
    let sql = values_sql("t", 0, rows);
    {
        let engine = Engine::new(dir.path(), "main")?;
        let mut session = session();
        engine.execute(&mut session, "CREATE TABLE t (id INT64)")?;
        let result = engine.execute(&mut session, &sql)?;
        let ExecResult::Ok { rows_affected } = result else {
            panic!("expected Ok, got {result:?}");
        };
        assert_eq!(rows_affected as i64, rows);
        assert_eq!(count_rows(&engine, &mut session, "t"), rows);
        assert_eq!(
            first_i64(
                engine.execute(&mut session, "SELECT MAX(id) FROM t")?,
                0,
                0
            ),
            rows - 1
        );
        engine.segment_mgr().shutdown();
    }
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();
    assert_eq!(count_rows(&engine, &mut session, "t"), rows);
    engine.segment_mgr().shutdown();
    Ok(())
}

#[test]
fn duplicate_in_second_slice_rolls_back_whole_statement() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();
    engine.execute(&mut session, "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64)")?;
    let slice = crate::sql::execution::dml_insert::INSERT_BATCH_SLICE_ROWS as i64;
    let mut sql = String::from("INSERT INTO t VALUES ");
    for value in 0..slice {
        if value > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&format!("({value}, {value})"));
    }
    // The first row of the second slice conflicts with row 0 from the first.
    sql.push_str(", (0, 0)");
    let error = engine
        .execute(&mut session, &sql)
        .expect_err("duplicate in second slice must fail the statement");
    assert!(
        error.to_string().to_lowercase().contains("duplicate")
            || error.to_string().to_lowercase().contains("primary"),
        "unexpected error: {error}"
    );
    assert_eq!(count_rows(&engine, &mut session, "t"), 0);
    engine.execute(&mut session, "INSERT INTO t VALUES (1, 10)")?;
    assert_eq!(count_rows(&engine, &mut session, "t"), 1);
    assert_eq!(
        first_i64(
            engine.execute(&mut session, "SELECT v FROM t WHERE id = 1")?,
            0,
            0
        ),
        10
    );
    engine.segment_mgr().shutdown();
    Ok(())
}

#[test]
fn ast_values_insert_slices_above_boundary() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();
    engine.execute(&mut session, "CREATE TABLE \"t\" (id INT64)")?;
    let rows = crate::sql::execution::dml_insert::INSERT_BATCH_SLICE_ROWS as i64 + 2;
    // Quoting the table name forces the standard parser/AST path.
    let sql = values_sql("\"t\"", 0, rows);
    let result = engine.execute(&mut session, &sql)?;
    let ExecResult::Ok { rows_affected } = result else {
        panic!("expected Ok, got {result:?}");
    };
    assert_eq!(rows_affected as i64, rows);
    assert_eq!(count_rows(&engine, &mut session, "\"t\""), rows);
    engine.segment_mgr().shutdown();
    Ok(())
}

#[test]
fn insert_select_slices_and_fails_atomically_in_later_slice() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();
    let rows = crate::sql::execution::dml_insert::INSERT_BATCH_SLICE_ROWS as i64 + 1;
    engine.execute(&mut session, "CREATE TABLE src (id INT64)")?;
    engine.execute(&mut session, &values_sql("src", 0, rows))?;

    engine.execute(&mut session, "CREATE TABLE dst (id INT64)")?;
    let result = engine.execute(&mut session, "INSERT INTO dst SELECT id FROM src")?;
    let ExecResult::Ok { rows_affected } = result else {
        panic!("expected Ok, got {result:?}");
    };
    assert_eq!(rows_affected as i64, rows);
    assert_eq!(count_rows(&engine, &mut session, "dst"), rows);

    engine.execute(&mut session, "CREATE TABLE dst_pk (id INT64 PRIMARY KEY)")?;
    engine.execute(&mut session, "INSERT INTO dst_pk VALUES (65536)")?;
    let error = engine
        .execute(&mut session, "INSERT INTO dst_pk SELECT id FROM src")
        .expect_err("duplicate in second slice must fail INSERT SELECT");
    assert!(
        error.to_string().to_lowercase().contains("duplicate")
            || error.to_string().to_lowercase().contains("primary"),
        "unexpected error: {error}"
    );
    assert_eq!(count_rows(&engine, &mut session, "dst_pk"), 1);
    engine.segment_mgr().shutdown();
    Ok(())
}

#[test]
fn explicit_transaction_rolls_back_sliced_insert() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();
    let rows = crate::sql::execution::dml_insert::INSERT_BATCH_SLICE_ROWS as i64 + 1;
    engine.execute(&mut session, "CREATE TABLE t (id INT64)")?;
    engine.execute(&mut session, "BEGIN")?;
    engine.execute(&mut session, &values_sql("t", 0, rows))?;
    assert_eq!(count_rows(&engine, &mut session, "t"), rows);
    engine.execute(&mut session, "ROLLBACK")?;
    assert_eq!(count_rows(&engine, &mut session, "t"), 0);
    engine.segment_mgr().shutdown();
    Ok(())
}
