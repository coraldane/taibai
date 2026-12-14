//! 影子清单端到端：真实段封存后，按目录反推的提交与对账应当一致。
//!
//! 本文件只有一个测试，先打开 `TAIBAI_MANIFEST_SHADOW` 再动存储，避免环境变量
//! 与同进程其它测试竞争。

use taibai::protocol::types::DataType;
use taibai::storage::manifest::{read_all, TableManifest};
use taibai::storage::segment::SegmentWriter;
use taibai::storage::segment_manager::SegmentManager;
use taibai::types::batch::{ColumnDef, RecordBatch, Schema};
use taibai::types::scalar::ScalarValue;
use tempfile::TempDir;

fn schema() -> Schema {
    Schema::new(vec![ColumnDef::new("id", DataType::Int64)])
}

fn batch(start: i64, rows: i64) -> RecordBatch {
    let schema = schema();
    let mut batch = RecordBatch::new(schema);
    for value in start..start + rows {
        batch
            .column_mut(0)
            .unwrap()
            .push(&ScalarValue::Int64(Some(value)))
            .unwrap();
    }
    batch
}

#[test]
fn sealed_segments_reconcile_against_shadow_manifest() {
    std::env::set_var(
        taibai::storage::manifest::shadow::ENABLE_ENV,
        "1",
    );

    let dir = TempDir::new().unwrap();
    let mgr = SegmentManager::new(dir.path()).unwrap();
    let table_dir = dir.path().join("main").join("t");

    // 第一个封存段。
    mgr.bulk_insert_batch_with_partition("main", "t", "2024", batch(1, 5))
        .unwrap();
    mgr.seal_table_active("main", "t").unwrap();
    let diff = mgr.manifest_reconcile("main", "t").unwrap();
    assert!(diff.is_consistent(), "{diff:?}");
    let manifest = TableManifest::replay(&read_all(&table_dir).unwrap());
    assert_eq!(manifest.len(), 1, "封存后清单应记下一段");

    // 另一个分区产生第二段：只追加增量，对账仍一致。
    mgr.bulk_insert_batch_with_partition("main", "t", "2025", batch(6, 4))
        .unwrap();
    mgr.seal_table_active("main", "t").unwrap();
    let diff = mgr.manifest_reconcile("main", "t").unwrap();
    assert!(diff.is_consistent(), "{diff:?}");
    let manifest = TableManifest::replay(&read_all(&table_dir).unwrap());
    assert_eq!(manifest.len(), 2, "两个封存段都应在清单里");
    assert_eq!(manifest.version(), 2, "第二次封存只应追加一条提交");

    mgr.shutdown();
}

#[test]
fn delete_counts_are_folded_into_the_commit() {
    std::env::set_var(taibai::storage::manifest::shadow::ENABLE_ENV, "1");

    let dir = TempDir::new().unwrap();
    let mgr = SegmentManager::new(dir.path()).unwrap();
    let table_dir = dir.path().join("main").join("t");

    // 封存一段，清单应连同行数一起记下。
    mgr.bulk_insert_batch_with_partition("main", "t", "2024", batch(1, 5))
        .unwrap();
    mgr.seal_table_active("main", "t").unwrap();
    let manifest = TableManifest::replay(&read_all(&table_dir).unwrap());
    let entry = manifest.segments().next().unwrap().clone();
    assert_eq!(entry.rows, 5, "封存后应记下真实物理行数");
    assert_eq!(entry.deleted, 0);

    // 发布一条删除（删物理行 2），清单里的删除数并进一次提交。
    let mut bitmap = vec![0u8; 1];
    bitmap[0] |= 1 << 2;
    let publication = mgr
        .publish_deletes(
            &[taibai::storage::segment_manager::DeleteTarget {
                path: entry.path.clone(),
                bitmap,
            }],
            &taibai::storage::segment_manager::StatementKind::Final,
        )
        .unwrap();
    assert!(publication.outcomes[0].changed);
    assert_eq!(publication.outcomes[0].deleted_count, 1);

    let diff = mgr.manifest_reconcile("main", "t").unwrap();
    assert!(diff.is_consistent(), "{diff:?}");
    let manifest = TableManifest::replay(&read_all(&table_dir).unwrap());
    assert_eq!(
        manifest.get(&entry.id).unwrap().deleted,
        1,
        "删除数应并入清单提交"
    );
    assert_eq!(manifest.version(), 2, "封存一次、删除一次各一条提交");

    mgr.shutdown();
}

#[test]
fn replacement_is_recorded_as_one_add_and_one_retire() {
    std::env::set_var(taibai::storage::manifest::shadow::ENABLE_ENV, "1");

    let dir = TempDir::new().unwrap();
    let mgr = SegmentManager::new(dir.path()).unwrap();
    let table_dir = dir.path().join("main").join("t");
    std::fs::create_dir_all(&table_dir).unwrap();

    // 直接写一个封存段并登记进影子清单。
    let old = table_dir.join("seg_00001.dat");
    mgr.write_new_segment(&old, schema(), 8192, &batch(1, 5), 3)
        .unwrap();

    // 压缩产物先写到不可发现的临时名，再原子替换旧段。
    let tmp = table_dir.join(".compact_out.tmp");
    let mut writer = SegmentWriter::create(&tmp, schema(), 8192, 3).unwrap();
    writer.write_batch(&batch(1, 8)).unwrap();
    writer.seal().unwrap();
    let final_path = table_dir.join("seg_00002.dat");
    mgr.replace_segments_with_tmp(&tmp, &final_path, std::slice::from_ref(&old))
        .unwrap();

    let diff = mgr.manifest_reconcile("main", "t").unwrap();
    assert!(diff.is_consistent(), "{diff:?}");
    let manifest = TableManifest::replay(&read_all(&table_dir).unwrap());
    assert_eq!(manifest.len(), 1, "旧段退役、新段加入后只剩一段");
    assert_eq!(manifest.version(), 2, "替换应追加一条提交");
    assert!(manifest
        .segments()
        .all(|entry| entry.path.file_name().unwrap() == "seg_00002.dat"));

    mgr.shutdown();
}
