use super::*;

#[test]
fn delete_then_insert_same_unique_key_after_rebuild() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();

    engine.execute(
        &mut session,
        "CREATE TABLE t (id INT64, name VARCHAR, UNIQUE KEY uk_id (id))",
    )?;
    engine.execute(&mut session, "INSERT INTO t (id, name) VALUES (1, 'a')")?;
    engine.execute(&mut session, "REBUILD UNIQUE INDEX uk_id ON t")?;
    let index_dir = dir
        .path()
        .join("main")
        .join("t")
        .join("indexes")
        .join("unique");
    let base_file = index_dir.join("uk_id.keys.tbi");
    let invalid_file = index_dir.join("uk_id.invalid");
    engine.execute(&mut session, "DELETE FROM t WHERE id = 1")?;
    assert!(base_file.exists());
    assert!(!invalid_file.exists());
    assert!(index_dir.join("uk_id.delta.tbi").exists());
    assert_eq!(
        engine.index_manager().unique_key_exists(
            "main",
            "t",
            "uk_id",
            &[ScalarValue::Int64(Some(1))]
        )?,
        Some(false)
    );
    engine.execute(&mut session, "INSERT INTO t (id, name) VALUES (1, 'b')")?;

    let name = first_text(
        engine.execute(&mut session, "SELECT name FROM t WHERE id = 1")?,
        0,
        0,
    );
    assert_eq!(name, "b");

    // Flush moves rows into segments; DELETE must maintain the index
    // incrementally for physical rows too (no invalidation marker) and the
    // removal must survive an engine restart via the persisted delta.
    engine.execute(&mut session, "INSERT INTO t (id, name) VALUES (2, 'c')")?;
    engine.execute(&mut session, "FLUSH TABLE t")?;
    engine.execute(&mut session, "DELETE FROM t WHERE id = 1")?;
    assert!(!invalid_file.exists());
    assert_eq!(
        engine.index_manager().unique_key_exists(
            "main",
            "t",
            "uk_id",
            &[ScalarValue::Int64(Some(1))]
        )?,
        Some(false)
    );
    assert_eq!(
        engine.index_manager().unique_key_exists(
            "main",
            "t",
            "uk_id",
            &[ScalarValue::Int64(Some(2))]
        )?,
        Some(true)
    );

    drop(engine);
    let engine = Engine::new(dir.path(), "main")?;
    assert_eq!(
        engine.index_manager().unique_key_exists(
            "main",
            "t",
            "uk_id",
            &[ScalarValue::Int64(Some(1))]
        )?,
        Some(false)
    );
    let duplicate = engine.execute(&mut session, "INSERT INTO t (id, name) VALUES (2, 'dup')");
    assert!(duplicate.is_err());
    engine.execute(
        &mut session,
        "REPLACE INTO t (id, name) VALUES (1, 'again')",
    )?;
    let name = first_text(
        engine.execute(&mut session, "SELECT name FROM t WHERE id = 1")?,
        0,
        0,
    );
    assert_eq!(name, "again");
    let count = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(count, 2);
    Ok(())
}

#[test]
fn replace_into_works_after_rebuild_unique_index() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();

    engine.execute(
        &mut session,
        "CREATE TABLE t (id INT64, name VARCHAR, UNIQUE KEY uk_id (id))",
    )?;
    engine.execute(&mut session, "INSERT INTO t (id, name) VALUES (1, 'old')")?;
    engine.execute(&mut session, "REBUILD UNIQUE INDEX uk_id ON t")?;
    let index_dir = dir
        .path()
        .join("main")
        .join("t")
        .join("indexes")
        .join("unique");
    let base_file = index_dir.join("uk_id.keys.tbi");
    let invalid_file = index_dir.join("uk_id.invalid");
    engine.execute(&mut session, "REPLACE INTO t (id, name) VALUES (1, 'new')")?;
    assert!(base_file.exists());
    assert!(!invalid_file.exists());
    // Replacement rows stay memtable-resident; their pseudo index entries mark
    // existence but carry no segment location, so the probe comes back empty
    // until a flush plus rebuild materializes physical locations.
    let locations = engine
        .index_manager()
        .unique_key_locations("main", "t", "uk_id", &[vec![ScalarValue::Int64(Some(1))]])?
        .unwrap();
    assert!(locations.is_empty());

    engine.execute(
        &mut session,
        "REPLACE INTO t (id, name) VALUES (1, 'newer')",
    )?;
    let locations = engine
        .index_manager()
        .unique_key_locations("main", "t", "uk_id", &[vec![ScalarValue::Int64(Some(1))]])?
        .unwrap();
    assert!(locations.is_empty());

    let name = first_text(
        engine.execute(&mut session, "SELECT name FROM t WHERE id = 1")?,
        0,
        0,
    );
    let count = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(name, "newer");
    assert_eq!(count, 1);
    Ok(())
}

#[test]
fn replace_deletes_conflicting_memtable_rows_in_place() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();

    engine.execute(
        &mut session,
        "CREATE TABLE t (id INT64, name VARCHAR, UNIQUE KEY uk_id (id))",
    )?;
    // The conflicting row never leaves the memtable before the REPLACE.
    engine.execute(&mut session, "INSERT INTO t VALUES (1, 'old')")?;
    assert_eq!(
        engine.index_manager().unique_key_locations(
            "main",
            "t",
            "uk_id",
            &[vec![ScalarValue::Int64(Some(1))]],
        )?,
        Some(Vec::new())
    );

    // REPLACE must delete the memtable-resident row in place: no flush
    // happens, so the probe still has no segment location for the key.
    engine.execute(&mut session, "REPLACE INTO t VALUES (1, 'new')")?;
    assert_eq!(
        engine.index_manager().unique_key_locations(
            "main",
            "t",
            "uk_id",
            &[vec![ScalarValue::Int64(Some(1))]],
        )?,
        Some(Vec::new())
    );
    let name = first_text(
        engine.execute(&mut session, "SELECT name FROM t WHERE id = 1")?,
        0,
        0,
    );
    assert_eq!(name, "new");
    let count = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(count, 1);

    // A second REPLACE conflicts with the row the first REPLACE left resident
    // in the memtable.
    engine.execute(&mut session, "REPLACE INTO t VALUES (1, 'newer')")?;
    let name = first_text(
        engine.execute(&mut session, "SELECT name FROM t WHERE id = 1")?,
        0,
        0,
    );
    let count = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(name, "newer");
    assert_eq!(count, 1);

    // After a flush the row lives in a segment; the next REPLACE rebuilds the
    // index (flush-epoch mismatch) and deletes the segment row directly.
    engine.execute(&mut session, "FLUSH TABLE t")?;
    engine.execute(&mut session, "REPLACE INTO t VALUES (1, 'final')")?;
    let name = first_text(
        engine.execute(&mut session, "SELECT name FROM t WHERE id = 1")?,
        0,
        0,
    );
    let count = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(name, "final");
    assert_eq!(count, 1);
    Ok(())
}

#[test]
fn primary_key_replace_rebuilds_and_maintains_physical_locations() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();
    let index_name = crate::storage::index::index_manager::PRIMARY_LOCATION_INDEX_NAME;

    engine.execute(
        &mut session,
        "CREATE TABLE t (id INT64 PRIMARY KEY, name VARCHAR)",
    )?;
    assert!(engine
        .index_manager()
        .load_unique_index_snapshot("main", "t", index_name)?
        .is_some());
    engine.execute(&mut session, "INSERT INTO t VALUES (1, 'old')")?;
    // INSERT appends a placeholder delta entry instead of invalidating the
    // primary-key location snapshot.
    assert!(engine
        .index_manager()
        .load_unique_index_snapshot("main", "t", index_name)?
        .is_some());

    engine.execute(&mut session, "REPLACE INTO t VALUES (1, 'new')")?;
    // Replacement rows stay memtable-resident, so location probes skip their
    // pseudo entries until a flush plus rebuild derives physical locations.
    let locations = engine
        .index_manager()
        .unique_key_locations(
            "main",
            "t",
            index_name,
            &[vec![ScalarValue::Int64(Some(1))]],
        )?
        .unwrap();
    assert!(locations.is_empty());

    engine.execute(&mut session, "REPLACE INTO t VALUES (1, 'newer')")?;
    let locations = engine
        .index_manager()
        .unique_key_locations(
            "main",
            "t",
            index_name,
            &[vec![ScalarValue::Int64(Some(1))]],
        )?
        .unwrap();
    assert!(locations.is_empty());

    engine.execute(&mut session, "OPTIMIZE TABLE t")?;
    // OPTIMIZE flushes memtables and rewrites segments, so the location index
    // is rebuilt eagerly and the key now has a physical location again.
    let locations = engine
        .index_manager()
        .unique_key_locations(
            "main",
            "t",
            index_name,
            &[vec![ScalarValue::Int64(Some(1))]],
        )?
        .unwrap();
    assert_eq!(locations.len(), 1);
    assert!(!locations[0].segment_path.is_empty());
    engine.execute(&mut session, "REPLACE INTO t VALUES (1, 'optimized')")?;
    let locations = engine
        .index_manager()
        .unique_key_locations(
            "main",
            "t",
            index_name,
            &[vec![ScalarValue::Int64(Some(1))]],
        )?
        .unwrap();
    assert!(locations.is_empty());
    drop(engine);

    // Restart: shutdown no longer flushes tailed memtables, so the rows are
    // recovered from durable tails, the flush epoch is unchanged, and the
    // probe still reports no physical locations.
    let engine = Engine::new(dir.path(), "main")?;
    let locations = engine
        .index_manager()
        .unique_key_locations(
            "main",
            "t",
            index_name,
            &[vec![ScalarValue::Int64(Some(1))]],
        )?
        .unwrap();
    assert!(locations.is_empty());

    // An explicit flush moves the rows into a segment and advances the flush
    // epoch; the next REPLACE observes the mismatch, rebuilds the index, and
    // keys that were not replaced away then have physical locations again.
    engine.execute(&mut session, "FLUSH TABLE t")?;
    engine.execute(&mut session, "REPLACE INTO t VALUES (2, 'other')")?;
    let locations = engine
        .index_manager()
        .unique_key_locations(
            "main",
            "t",
            index_name,
            &[vec![ScalarValue::Int64(Some(1))]],
        )?
        .unwrap();
    assert_eq!(locations.len(), 1);
    assert!(!locations[0].segment_path.is_empty());
    engine.execute(&mut session, "DELETE FROM t WHERE id = 2")?;
    let name = first_text(
        engine.execute(&mut session, "SELECT name FROM t WHERE id = 1")?,
        0,
        0,
    );
    assert_eq!(name, "optimized");
    Ok(())
}

#[test]
fn replace_memtable_conflict_removes_old_row_without_flushing() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();

    engine.execute(
        &mut session,
        "CREATE TABLE t (id INT64, name VARCHAR, PRIMARY KEY (id))",
    )?;
    engine.execute(
        &mut session,
        "INSERT INTO t VALUES (1, 'one'), (2, 'two'), (3, 'three')",
    )?;
    let epoch_before = engine.segment_mgr().memtable_flush_epoch("main", "t");

    engine.execute(&mut session, "REPLACE INTO t VALUES (1, 'uno')")?;

    // The old memtable-resident version is gone and the replacement is visible.
    let name = first_text(
        engine.execute(&mut session, "SELECT name FROM t WHERE id = 1")?,
        0,
        0,
    );
    assert_eq!(name, "uno");
    let count = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(count, 3);

    // REPLACE handled the conflict in place: no memtable flush happened...
    assert_eq!(
        engine.segment_mgr().memtable_flush_epoch("main", "t"),
        epoch_before
    );
    // ...so the unique index only tracks the resident row via a pseudo
    // location that the probe filters out.
    let locations = engine
        .index_manager()
        .unique_key_locations(
            "main",
            "t",
            crate::storage::index::index_manager::PRIMARY_LOCATION_INDEX_NAME,
            &[vec![ScalarValue::Int64(Some(1))]],
        )?
        .unwrap();
    assert!(locations.is_empty());
    Ok(())
}

#[test]
fn replace_into_deletes_conflicting_unique_row_before_insert() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();

    engine.execute(
        &mut session,
        "CREATE TABLE t (id INT64, name VARCHAR, UNIQUE KEY uk_id (id))",
    )?;
    engine.execute(&mut session, "INSERT INTO t (id, name) VALUES (1, 'old')")?;
    engine.execute(&mut session, "REPLACE INTO t (id, name) VALUES (1, 'new')")?;

    let name = first_text(
        engine.execute(&mut session, "SELECT name FROM t WHERE id = 1")?,
        0,
        0,
    );
    let count = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(name, "new");
    assert_eq!(count, 1);
    Ok(())
}

#[test]
fn replace_insert_failure_restores_deleted_rows_and_unique_state() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();

    engine.execute(
            &mut session,
            "CREATE TABLE t (id INT64 PRIMARY KEY, code INT64, name VARCHAR, UNIQUE KEY uk_code (code))",
        )?;
    engine.execute(
        &mut session,
        "INSERT INTO t (id, code, name) VALUES (1, 10, 'old')",
    )?;
    engine.execute(&mut session, "REBUILD UNIQUE INDEX uk_code ON t")?;

    crate::sql::execution::dml_insert::force_next_replace_insert_failure();
    let failed = engine.execute(
        &mut session,
        "REPLACE INTO t (id, code, name) VALUES (1, 10, 'new')",
    );
    assert!(failed.is_err());

    let name = first_text(
        engine.execute(&mut session, "SELECT name FROM t WHERE id = 1")?,
        0,
        0,
    );
    let count = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(name, "old");
    assert_eq!(count, 1);
    assert!(engine
        .execute(
            &mut session,
            "INSERT INTO t (id, code, name) VALUES (2, 10, 'duplicate')",
        )
        .is_err());
    // The failed statement must also leave no delete statement waiting to be
    // settled.
    assert_eq!(
        unsettled_delete_statements(&engine, "main", "t"),
        0,
        "failed REPLACE must not leave its delete statement unsettled"
    );

    engine.execute(
        &mut session,
        "REPLACE INTO t (id, code, name) VALUES (1, 10, 'new')",
    )?;
    let name = first_text(
        engine.execute(&mut session, "SELECT name FROM t WHERE id = 1")?,
        0,
        0,
    );
    assert_eq!(name, "new");
    Ok(())
}

#[test]
fn replace_replaces_all_preexisting_duplicate_primary_key_rows() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();

    engine.execute(
        &mut session,
        "CREATE TABLE t (id INT64 PRIMARY KEY, val INT64)",
    )?;
    // Simulate an unvalidated writer that bypassed primary-key validation and left
    // two live rows sharing one key.
    inject_unvalidated_bulk_row(
        &engine,
        "main",
        "t",
        vec![
            ("id", DataType::Int64, int64_col(&[1])),
            ("val", DataType::Int64, int64_col(&[10])),
        ],
    )?;
    inject_unvalidated_bulk_row(
        &engine,
        "main",
        "t",
        vec![
            ("id", DataType::Int64, int64_col(&[1])),
            ("val", DataType::Int64, int64_col(&[20])),
        ],
    )?;

    // REPLACE must never fail on pre-existing duplicates; it replaces every
    // conflicting row.
    engine.execute(&mut session, "REPLACE INTO t VALUES (1, 30)")?;
    let count = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(count, 1);
    let val = first_i64(
        engine.execute(&mut session, "SELECT val FROM t WHERE id = 1")?,
        0,
        0,
    );
    assert_eq!(val, 30);

    // Same-batch duplicates keep only the last row, across a flush boundary.
    engine.execute(&mut session, "FLUSH TABLE t")?;
    engine.execute(&mut session, "REPLACE INTO t VALUES (1, 40), (1, 50)")?;
    let count = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(count, 1);
    let val = first_i64(
        engine.execute(&mut session, "SELECT val FROM t WHERE id = 1")?,
        0,
        0,
    );
    assert_eq!(val, 50);
    Ok(())
}

#[test]
fn insert_rejects_duplicate_primary_key_after_unvalidated_bulk_write() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();

    engine.execute(
        &mut session,
        "CREATE TABLE t (id INT64 PRIMARY KEY, val INT64)",
    )?;
    inject_unvalidated_bulk_row(
        &engine,
        "main",
        "t",
        vec![
            ("id", DataType::Int64, int64_col(&[1])),
            ("val", DataType::Int64, int64_col(&[10])),
        ],
    )?;

    let error = engine
        .execute(&mut session, "INSERT INTO t VALUES (1, 99)")
        .unwrap_err();
    assert!(
        error.to_string().contains("duplicate"),
        "INSERT must reject a primary key written by an unvalidated bulk write: {error}"
    );
    Ok(())
}
#[test]
fn replace_replaces_all_preexisting_duplicate_unique_index_rows() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();

    engine.execute(
        &mut session,
        "CREATE TABLE t (id INT64, code INT64, UNIQUE KEY uk_code (code))",
    )?;
    inject_unvalidated_bulk_row(
        &engine,
        "main",
        "t",
        vec![
            ("id", DataType::Int64, int64_col(&[1])),
            ("code", DataType::Int64, int64_col(&[100])),
        ],
    )?;
    inject_unvalidated_bulk_row(
        &engine,
        "main",
        "t",
        vec![
            ("id", DataType::Int64, int64_col(&[2])),
            ("code", DataType::Int64, int64_col(&[100])),
        ],
    )?;

    engine.execute(&mut session, "REPLACE INTO t (id, code) VALUES (3, 100)")?;
    let count = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(count, 1);
    let id = first_i64(
        engine.execute(&mut session, "SELECT id FROM t WHERE code = 100")?,
        0,
        0,
    );
    assert_eq!(id, 3);
    Ok(())
}

#[test]

fn bulk_import_refreshes_primary_key_snapshot_for_replace() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();

    engine.execute(
        &mut session,
        "CREATE TABLE t (id INT64 PRIMARY KEY, val INT64)",
    )?;
    engine.execute(&mut session, "REPLACE INTO t VALUES (1, 10)")?;

    let payload = bulk_payload(
        "t",
        1,
        vec![
            ("id", DataType::Int64, int64_col(&[2])),
            ("val", DataType::Int64, int64_col(&[20])),
        ],
    );
    engine.exec_bulk_insert_payload_with_options("main", &payload, false)?;

    engine.execute(&mut session, "REPLACE INTO t VALUES (2, 99)")?;
    let total = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(total, 2);
    let with_key = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t WHERE id = 2")?,
        0,
        0,
    );
    assert_eq!(with_key, 1);
    let val = first_i64(
        engine.execute(&mut session, "SELECT val FROM t WHERE id = 2")?,
        0,
        0,
    );
    assert_eq!(val, 99);
    Ok(())
}

// ---------------------------------------------------------------------------
// P3 (REPLACE crash window): the segment conflict leg is one provisional
// delete statement, watermarked by the staged replacement rows.
// ---------------------------------------------------------------------------

/// Multi-leg delete statements of the table still waiting to be settled.
fn unsettled_delete_statements(engine: &Engine, db: &str, table: &str) -> usize {
    crate::storage::deletion_vector::unsettled_statements(
        &engine.segment_mgr().table_dir(db, table),
    )
}

/// Seed segment-resident rows via the direct bulk path (the same seam the
/// duplicate-key tests use): REPLACE's conflict-delete leg only fires for
/// rows that live in segments, and the bulk write lands them there
/// immediately. Returns the segment holding the rows.
fn seed_segment_rows(engine: &Engine, ids: &[i64]) -> Result<std::path::PathBuf> {
    let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
    let payload = bulk_payload(
        "t",
        ids.len() as u32,
        vec![
            ("id", DataType::Int64, int64_col(ids)),
            ("v", DataType::Int64, int64_col(&values)),
        ],
    );
    engine.exec_bulk_insert_payload_with_options("main", &payload, false)?;
    let table_dir = engine.data_dir().join("main").join("t");
    let segments = SegmentManager::discover_segments(&table_dir)?;
    segments.into_iter().next().ok_or_else(|| {
        crate::common::error::TaibaiError::Internal("no segment after bulk seed".into())
    })
}

/// A REPLACE statement whose insert leg fails AFTER the segment footer legs
/// tombstoned the conflicting rows must restore the rows AND leave no
/// statement journal behind.
#[test]
fn replace_insert_failure_after_segment_rewrite_restores_rows_and_clears_journals() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();

    engine.execute(
        &mut session,
        "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64)",
    )?;
    seed_segment_rows(&engine, &[1, 2, 3, 4])?;

    crate::sql::execution::dml_insert::force_next_replace_insert_failure();
    let failed = engine.execute(&mut session, "REPLACE INTO t (id, v) VALUES (1, 99)");
    assert!(failed.is_err());

    let value = first_i64(
        engine.execute(&mut session, "SELECT v FROM t WHERE id = 1")?,
        0,
        0,
    );
    assert_eq!(value, 10, "conflicting row restored after failed REPLACE");
    let count = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(count, 4);
    assert_eq!(
        unsettled_delete_statements(&engine, "main", "t"),
        0,
        "rollback must supersede every delete statement it published"
    );

    // The table stays usable: a retry succeeds.
    engine.execute(&mut session, "REPLACE INTO t (id, v) VALUES (1, 99)")?;
    let value = first_i64(
        engine.execute(&mut session, "SELECT v FROM t WHERE id = 1")?,
        0,
        0,
    );
    assert_eq!(value, 99);
    Ok(())
}

/// P3 (REPLACE crash window), roll-BACK: a crash after the conflict deletes
/// were published but before the staged replacement rows became durable used
/// to delete the old rows and lose the new ones. Simulated by publishing the
/// delete leg as a provisional statement whose watermark points at a
/// never-durable memtable, then restarting the engine.
#[test]
fn replace_crash_between_footer_rewrite_and_commit_rolls_back_on_restart() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session1 = session();

    engine.execute(
        &mut session1,
        "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64)",
    )?;
    let segment_path = seed_segment_rows(&engine, &[1, 2, 3, 4])?;

    // The crash window: the statement published all four conflicting rows as
    // a provisional delete statement, but its replacement rows never became
    // durable.
    let reader = engine.segment_mgr().open_reader(&segment_path)?;
    let mut full_bitmap = vec![0u8; (reader.row_count().div_ceil(8)) as usize];
    for row in 0..reader.row_count() {
        full_bitmap[(row / 8) as usize] |= 1u8 << (row % 8);
    }
    drop(reader);
    engine.segment_mgr().publish_deletes(
        &[crate::storage::segment_manager::DeleteTarget {
            path: segment_path.clone(),
            bitmap: full_bitmap,
        }],
        &crate::storage::deletion_vector::StatementKind::Provisional(vec![
            crate::storage::deletion_vector::ImageDurabilityCheck {
                memtable_id: uuid::Uuid::new_v4(),
                partition: String::new(),
                expected_rows: 1,
            },
        ]),
    )?;
    drop(engine);

    // Restart: replay must roll the statement back.
    let engine = Engine::new(dir.path(), "main")?;
    let mut session2 = session();
    let count = first_i64(
        engine.execute(&mut session2, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(
        count, 4,
        "conflict rows restored by the rolled-back statement"
    );
    for id in 1..=4i64 {
        let value = first_i64(
            engine.execute(&mut session2, &format!("SELECT v FROM t WHERE id = {id}"))?,
            0,
            0,
        );
        assert_eq!(value, id * 10, "row {id} keeps its pre-statement value");
    }
    // The rollback was compensated (standby log drained) and neither the
    // rolled-back statement nor a rollback record survives the restart.
    assert_eq!(
        unsettled_delete_statements(&engine, "main", "t"),
        0,
        "restart consumes the rolled-back statement"
    );
    let rollback_log = crate::storage::segment::reader::footer_rollback_log_path(dir.path());
    let drained = match std::fs::read_to_string(&rollback_log) {
        Ok(content) => content.trim().is_empty(),
        Err(_) => true,
    };
    assert!(
        drained,
        "rollback compensation log must be drained on startup"
    );
    Ok(())
}

/// P3 (REPLACE crash window): a successful REPLACE over segment-resident
/// conflicts settles its delete statement once the staged rows' tail commit
/// is durable.
#[test]
fn replace_clears_statement_journals_after_durable_commit() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();

    engine.execute(
        &mut session,
        "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64)",
    )?;
    seed_segment_rows(&engine, &[1, 2, 3, 4])?;

    engine.execute(&mut session, "REPLACE INTO t (id, v) VALUES (1, 99)")?;
    let value = first_i64(
        engine.execute(&mut session, "SELECT v FROM t WHERE id = 1")?,
        0,
        0,
    );
    assert_eq!(value, 99);
    let count = first_i64(
        engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
        0,
        0,
    );
    assert_eq!(count, 4);
    assert_eq!(
        unsettled_delete_statements(&engine, "main", "t"),
        0,
        "no delete statement may outlive the REPLACE"
    );
    Ok(())
}

fn replace_checkpoint_fixture() -> Result<(tempfile::TempDir, Engine, Session)> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();
    engine.execute(&mut session,
        "CREATE TABLE checkpoint_t (id INT64, d INT64, code INT64, v INT64, PRIMARY KEY (id, d), UNIQUE KEY uk (code)) PARTITION BY DAY(d)")?;
    for (d, base) in [(20261012, 0), (20261013, 4096)] {
        let values = (0..4096)
            .map(|i| format!("({i}, {d}, {}, 1)", base + i))
            .collect::<Vec<_>>()
            .join(",");
        engine.execute(
            &mut session,
            &format!("INSERT INTO checkpoint_t VALUES {values}"),
        )?;
    }
    let mts = engine
        .memtable_manager()
        .get_flushable_by_table("main", "checkpoint_t");
    assert_eq!(mts.len(), 2);
    assert!(mts.iter().all(|mt| mt.row_count() == 4096));
    assert!(SegmentManager::discover_segments(&dir.path().join("main/checkpoint_t"))?.is_empty());
    Ok((dir, engine, session))
}

#[test]
fn replace_checkpoint_skips_large_tails_without_conflicts() -> Result<()> {
    let (dir, engine, mut session) = replace_checkpoint_fixture()?;
    let originals = engine
        .memtable_manager()
        .get_flushable_by_table("main", "checkpoint_t");
    engine.execute(
        &mut session,
        "REPLACE INTO checkpoint_t VALUES (90000, 20261013, 90000, 9)",
    )?;
    assert!(SegmentManager::discover_segments(&dir.path().join("main/checkpoint_t"))?.is_empty());
    assert!(originals.iter().all(|mt| mt.state()
        == crate::storage::core::memtable::MemTableState::Pending
        && mt.row_count() == 4096));
    assert_eq!(
        first_i64(
            engine.execute(&mut session, "SELECT COUNT(*) FROM checkpoint_t")?,
            0,
            0
        ),
        8193
    );
    Ok(())
}

#[test]
fn replace_checkpoint_flushes_only_conflicting_memtable_across_partitions() -> Result<()> {
    let (_dir, engine, mut session) = replace_checkpoint_fixture()?;
    let originals = engine
        .memtable_manager()
        .get_flushable_by_table("main", "checkpoint_t");
    // Input belongs to the second day, but its unique key conflicts on the first.
    engine.execute(
        &mut session,
        "REPLACE INTO checkpoint_t VALUES (90000, 20261013, 0, 9)",
    )?;
    for mt in originals {
        let expected = if mt.partition_key() == "20261012" {
            crate::storage::core::memtable::MemTableState::Flushed
        } else {
            crate::storage::core::memtable::MemTableState::Pending
        };
        assert_eq!(mt.state(), expected);
    }
    assert_eq!(
        first_i64(
            engine.execute(&mut session, "SELECT COUNT(*) FROM checkpoint_t")?,
            0,
            0
        ),
        8192
    );
    assert_eq!(
        first_i64(
            engine.execute(&mut session, "SELECT id FROM checkpoint_t WHERE code = 0")?,
            0,
            0
        ),
        90000
    );
    assert_eq!(
        first_i64(
            engine.execute(
                &mut session,
                "SELECT COUNT(*) FROM checkpoint_t WHERE id = 0 AND d = 20261012"
            )?,
            0,
            0
        ),
        0
    );
    Ok(())
}

#[test]
fn replace_checkpoint_keeps_dense_conflicts_in_memory() -> Result<()> {
    let (dir, engine, mut session) = replace_checkpoint_fixture()?;
    let values = (0..2048)
        .map(|i| format!("({i}, 20261012, {i}, 9)"))
        .collect::<Vec<_>>()
        .join(",");
    engine.execute(
        &mut session,
        &format!("REPLACE INTO checkpoint_t VALUES {values}"),
    )?;
    assert!(SegmentManager::discover_segments(&dir.path().join("main/checkpoint_t"))?.is_empty());
    assert_eq!(
        first_i64(
            engine.execute(
                &mut session,
                "SELECT COUNT(*) FROM checkpoint_t WHERE v = 9"
            )?,
            0,
            0
        ),
        2048
    );
    assert_eq!(
        first_i64(
            engine.execute(&mut session, "SELECT COUNT(*) FROM checkpoint_t")?,
            0,
            0
        ),
        8192
    );
    Ok(())
}

#[test]
fn replace_checkpoint_failure_restores_old_rows_after_restart() -> Result<()> {
    let (dir, mut engine, mut session) = replace_checkpoint_fixture()?;
    crate::sql::execution::dml_insert::force_next_replace_insert_failure();
    assert!(engine
        .execute(
            &mut session,
            "REPLACE INTO checkpoint_t VALUES (90000, 20261013, 0, 9)"
        )
        .is_err());
    assert_eq!(
        first_i64(
            engine.execute(&mut session, "SELECT id FROM checkpoint_t WHERE code = 0")?,
            0,
            0
        ),
        0
    );
    engine.shutdown()?;
    drop(engine);
    let mut engine = Engine::new(dir.path(), "main")?;
    assert_eq!(
        first_i64(
            engine.execute(&mut session, "SELECT COUNT(*) FROM checkpoint_t")?,
            0,
            0
        ),
        8192
    );
    assert_eq!(
        first_i64(
            engine.execute(&mut session, "SELECT id FROM checkpoint_t WHERE code = 0")?,
            0,
            0
        ),
        0
    );
    assert_eq!(
        first_i64(
            engine.execute(
                &mut session,
                "SELECT COUNT(*) FROM checkpoint_t WHERE v = 9"
            )?,
            0,
            0
        ),
        0
    );
    engine.shutdown()?;
    Ok(())
}

#[test]
fn replace_partitioned_table_with_partition_column_in_primary_key() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::new(dir.path(), "main")?;
    let mut session = session();
    engine.execute(
        &mut session,
        "CREATE TABLE t (d INT64, id INT64, v INT64, PRIMARY KEY (d, id)) PARTITION BY DAY(d)",
    )?;
    engine.execute(
        &mut session,
        "INSERT INTO t VALUES (20250102, 1, 10), (20250102, 2, 20), (20250103, 1, 30)",
    )?;

    engine.execute(
        &mut session,
        "REPLACE INTO t (d, id, v) VALUES (20250102, 1, 11), (20250103, 1, 31)",
    )?;
    assert_eq!(
        first_i64(
            engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
            0,
            0
        ),
        3
    );
    assert_eq!(
        first_i64(
            engine.execute(
                &mut session,
                "SELECT v FROM t WHERE d = 20250102 AND id = 1"
            )?,
            0,
            0
        ),
        11
    );
    assert_eq!(
        first_i64(
            engine.execute(
                &mut session,
                "SELECT v FROM t WHERE d = 20250103 AND id = 1"
            )?,
            0,
            0
        ),
        31
    );
    assert_eq!(
        first_i64(
            engine.execute(
                &mut session,
                "SELECT v FROM t WHERE d = 20250102 AND id = 2"
            )?,
            0,
            0
        ),
        20
    );

    // After a flush the conflicting rows live in sealed segments: the
    // partition-scoped lock must still resolve them through tombstones.
    engine.execute(&mut session, "FLUSH TABLE t")?;
    engine.execute(
        &mut session,
        "REPLACE INTO t (d, id, v) VALUES (20250102, 1, 12)",
    )?;
    assert_eq!(
        first_i64(
            engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
            0,
            0
        ),
        3
    );
    assert_eq!(
        first_i64(
            engine.execute(
                &mut session,
                "SELECT v FROM t WHERE d = 20250102 AND id = 1"
            )?,
            0,
            0
        ),
        12
    );

    drop(engine);
    let mut engine = Engine::new(dir.path(), "main")?;
    assert_eq!(
        first_i64(
            engine.execute(&mut session, "SELECT COUNT(*) FROM t")?,
            0,
            0
        ),
        3
    );
    assert_eq!(
        first_i64(
            engine.execute(
                &mut session,
                "SELECT v FROM t WHERE d = 20250102 AND id = 1"
            )?,
            0,
            0
        ),
        12
    );
    engine.shutdown()?;
    Ok(())
}

#[test]
fn replace_scoped_to_target_partition_does_not_take_table_wide_lock() -> Result<()> {
    use std::sync::mpsc;
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::new(dir.path(), "main")?);
    let mut session = session();
    engine.execute(
        &mut session,
        "CREATE TABLE t (d INT64, id INT64, v INT64, PRIMARY KEY (d, id)) PARTITION BY DAY(d)",
    )?;
    engine.execute(&mut session, "INSERT INTO t VALUES (20250102, 1, 10)")?;

    // Discover the partition the row landed in, then hold an unrelated
    // partition's lock. The table-wide gate waits for every partition lock;
    // a REPLACE that only resolves conflicts inside its own partition must
    // not.
    let target_partition = engine
        .memtable_manager()
        .get_flushable_by_table("main", "t")
        .into_iter()
        .find(|mt| mt.row_count() > 0)
        .expect("insert must leave a memtable")
        .partition_key()
        .to_string();
    let unrelated_partition = format!("{target_partition}-unrelated");
    let held = engine
        .segment_mgr()
        .partition_lock_arc_for_tests("main", "t", &unrelated_partition);
    let held_guard = held.lock_for_test();

    let (done_tx, done_rx) = mpsc::channel::<Result<()>>();
    let replace_engine = Arc::clone(&engine);
    let worker_session = super::session();
    std::thread::spawn(move || {
        let mut session = worker_session;
        let result = replace_engine.execute(
            &mut session,
            "REPLACE INTO t (d, id, v) VALUES (20250102, 1, 11)",
        );
        done_tx.send(result.map(|_| ())).unwrap();
    });

    done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("REPLACE into the target partition must not wait on an unrelated partition")?;
    assert_eq!(
        first_i64(
            engine.execute(
                &mut session,
                "SELECT v FROM t WHERE d = 20250102 AND id = 1"
            )?,
            0,
            0
        ),
        11
    );

    drop(held_guard);
    Ok(())
}
