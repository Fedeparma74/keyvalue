//! Integration tests for every backend, covering all trait combinations:
//!
//! - `KeyValueDB` (sync) + edge cases
//! - `AsyncKeyValueDB`
//! - `VersionedKeyValueDB` (sync) + soft-delete
//! - `AsyncVersionedKeyValueDB`
//! - `TransactionalKVDB` (sync) + RYOW semantics
//! - `AsyncTransactionalKVDB`
//! - `VersionedTransactionalKVDB` (sync)
//! - `AsyncVersionedTransactionalKVDB`
//! - Persistence (close + reopen)

#[cfg(all(feature = "test", not(target_arch = "wasm32")))]
mod common;

#[cfg(all(feature = "test", not(target_arch = "wasm32")))]
mod tests {
    use super::common;

    // =======================================================================
    // InMemoryDB
    // =======================================================================

    #[cfg(feature = "in-memory")]
    #[test]
    fn test_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_db(&db);
        common::persist_test_data(Box::new(db));
        let db = keyvalue::in_memory::InMemoryDB::new();
        assert!(keyvalue::KeyValueDB::table_names(&db).unwrap().is_empty());
    }

    #[cfg(feature = "in-memory")]
    #[test]
    fn test_in_memory_edge_cases() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_db_edge_cases(&db);
    }

    #[cfg(all(feature = "async", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_db(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::in_memory::InMemoryDB::new();
        assert!(
            keyvalue::AsyncKeyValueDB::table_names(&db)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(feature = "async", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_in_memory_edge_cases() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_db_edge_cases(&db).await;
    }

    #[cfg(all(feature = "versioned", feature = "in-memory"))]
    #[test]
    fn test_versioned_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_versioned_db(&db);
    }

    #[cfg(all(feature = "versioned", feature = "in-memory"))]
    #[test]
    fn test_versioned_in_memory_soft_delete() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_versioned_soft_delete(&db);
    }

    #[cfg(all(feature = "async", feature = "versioned", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_versioned_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_versioned_db(&db).await;
    }

    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    #[test]
    fn test_transactional_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_transactional_db(&db);
        common::persist_test_data(Box::new(db.clone()));
        common::check_test_data(&db);
        {
            let read = keyvalue::TransactionalKVDB::begin_read(&db).unwrap();
            assert!(
                !keyvalue::KVReadTransaction::table_names(&read)
                    .unwrap()
                    .is_empty()
            );
        }
        let mut write = keyvalue::TransactionalKVDB::begin_write(&db).unwrap();
        keyvalue::KVWriteTransaction::clear(&mut write).unwrap();
        assert!(
            keyvalue::KVReadTransaction::table_names(&write)
                .unwrap()
                .is_empty()
        );
        keyvalue::KVWriteTransaction::commit(write).unwrap();
        let read = keyvalue::TransactionalKVDB::begin_read(&db).unwrap();
        assert!(
            keyvalue::KVReadTransaction::table_names(&read)
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    #[test]
    fn test_transactional_in_memory_ryow() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_transactional_ryow(&db);
    }

    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    #[test]
    fn test_transactional_in_memory_ryow_iter_from_prefix() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_transactional_ryow_iter_from_prefix(&db);
    }

    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    #[test]
    fn test_transactional_in_memory_ryow_all_methods() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_transactional_ryow_all_methods(&db);
    }

    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    #[test]
    fn test_transactional_in_memory_keys_range() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_transactional_keys_range(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_transactional_in_memory_keys_range() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_transactional_keys_range(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_transactional_in_memory_ryow_iter_from_prefix() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_transactional_ryow_iter_from_prefix(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_transactional_in_memory_ryow_all_methods() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_transactional_ryow_all_methods(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_transactional_in_memory_reads_after_a_write_to_a_new_table() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_transactional_reads_after_a_write_to_a_new_table(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_transactional_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_transactional_db(&db).await;
        common::persist_test_data_async(Box::new(db.clone())).await;
        common::check_test_data_async(&db).await;
        {
            let read = keyvalue::AsyncTransactionalKVDB::begin_read(&db)
                .await
                .unwrap();
            assert!(
                !keyvalue::AsyncKVReadTransaction::table_names(&read)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        let mut write = keyvalue::AsyncTransactionalKVDB::begin_write(&db)
            .await
            .unwrap();
        keyvalue::AsyncKVWriteTransaction::clear(&mut write)
            .await
            .unwrap();
        assert!(
            keyvalue::AsyncKVReadTransaction::table_names(&write)
                .await
                .unwrap()
                .is_empty()
        );
        keyvalue::AsyncKVWriteTransaction::commit(write)
            .await
            .unwrap();
        let read = keyvalue::AsyncTransactionalKVDB::begin_read(&db)
            .await
            .unwrap();
        assert!(
            keyvalue::AsyncKVReadTransaction::table_names(&read)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(
        feature = "versioned",
        feature = "transactional",
        feature = "in-memory"
    ))]
    #[test]
    fn test_versioned_transactional_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_versioned_transactional_db(&db);
    }

    #[cfg(all(
        feature = "async",
        feature = "versioned",
        feature = "transactional",
        feature = "in-memory"
    ))]
    #[tokio::test]
    async fn test_async_versioned_transactional_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_versioned_transactional_db(&db).await;
    }

    // =======================================================================
    // RedbDB
    // =======================================================================

    #[cfg(feature = "redb")]
    #[test]
    fn test_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_redb_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_db(&db);
        common::persist_test_data(Box::new(db));
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::check_test_data(&db);
        assert!(!keyvalue::KeyValueDB::table_names(&db).unwrap().is_empty());
        keyvalue::KeyValueDB::clear(&db).unwrap();
        assert!(keyvalue::KeyValueDB::table_names(&db).unwrap().is_empty());
    }

    #[cfg(feature = "redb")]
    #[test]
    fn test_redb_edge_cases() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_redb_edge_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_db_edge_cases(&db);
    }

    #[cfg(all(feature = "async", feature = "redb"))]
    #[tokio::test]
    async fn test_async_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_redb_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_async_db(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::check_test_data_async(&db).await;
        assert!(
            !keyvalue::AsyncKeyValueDB::table_names(&db)
                .await
                .unwrap()
                .is_empty()
        );
        keyvalue::AsyncKeyValueDB::clear(&db).await.unwrap();
        assert!(
            keyvalue::AsyncKeyValueDB::table_names(&db)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(feature = "versioned", feature = "redb"))]
    #[test]
    fn test_versioned_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_versioned_redb_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_versioned_db(&db);
    }

    #[cfg(all(feature = "versioned", feature = "redb"))]
    #[test]
    fn test_versioned_redb_soft_delete() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_versioned_redb_soft_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_versioned_soft_delete(&db);
    }

    #[cfg(all(feature = "async", feature = "versioned", feature = "redb"))]
    #[tokio::test]
    async fn test_async_versioned_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_versioned_redb_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_async_versioned_db(&db).await;
    }

    #[cfg(all(feature = "transactional", feature = "redb"))]
    #[test]
    fn test_transactional_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_transactional_redb_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_transactional_db(&db);
        common::persist_test_data(Box::new(db));
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::check_test_data(&db);
        {
            let read = keyvalue::TransactionalKVDB::begin_read(&db).unwrap();
            assert!(
                !keyvalue::KVReadTransaction::table_names(&read)
                    .unwrap()
                    .is_empty()
            );
        }
        let mut write = keyvalue::TransactionalKVDB::begin_write(&db).unwrap();
        keyvalue::KVWriteTransaction::clear(&mut write).unwrap();
        assert!(
            keyvalue::KVReadTransaction::table_names(&write)
                .unwrap()
                .is_empty()
        );
        keyvalue::KVWriteTransaction::commit(write).unwrap();
        let read = keyvalue::TransactionalKVDB::begin_read(&db).unwrap();
        assert!(
            keyvalue::KVReadTransaction::table_names(&read)
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(feature = "transactional", feature = "redb"))]
    #[test]
    fn test_transactional_redb_ryow() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_transactional_redb_ryow_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_transactional_ryow(&db);
    }

    #[cfg(all(feature = "transactional", feature = "redb"))]
    #[test]
    fn test_transactional_redb_ryow_iter_from_prefix() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_transactional_redb_ryow_iter_from_prefix_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_transactional_ryow_iter_from_prefix(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "redb"))]
    #[tokio::test]
    async fn test_async_transactional_redb_ryow_iter_from_prefix() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_redb_ryow_iter_from_prefix_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_async_transactional_ryow_iter_from_prefix(&db).await;
    }

    #[cfg(all(feature = "transactional", feature = "redb"))]
    #[test]
    fn test_transactional_redb_ryow_all_methods() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_transactional_redb_ryow_all_methods_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_transactional_ryow_all_methods(&db);
    }

    #[cfg(all(feature = "transactional", feature = "redb"))]
    #[test]
    fn test_transactional_redb_keys_range() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_transactional_redb_keys_range_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_transactional_keys_range(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "redb"))]
    #[tokio::test]
    async fn test_async_transactional_redb_keys_range() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_redb_keys_range_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_async_transactional_keys_range(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "redb"))]
    #[tokio::test]
    async fn test_async_transactional_redb_ryow_all_methods() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_redb_ryow_all_methods_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_async_transactional_ryow_all_methods(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "redb"))]
    #[tokio::test]
    async fn test_async_transactional_redb_reads_after_a_write_to_a_new_table() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_redb_reads_after_a_write_to_a_new_table_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_async_transactional_reads_after_a_write_to_a_new_table(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "redb"))]
    #[tokio::test]
    async fn test_async_transactional_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_transactional_redb_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_async_transactional_db(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::check_test_data_async(&db).await;
        {
            let read = keyvalue::AsyncTransactionalKVDB::begin_read(&db)
                .await
                .unwrap();
            assert!(
                !keyvalue::AsyncKVReadTransaction::table_names(&read)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        let mut write = keyvalue::AsyncTransactionalKVDB::begin_write(&db)
            .await
            .unwrap();
        keyvalue::AsyncKVWriteTransaction::clear(&mut write)
            .await
            .unwrap();
        assert!(
            keyvalue::AsyncKVReadTransaction::table_names(&write)
                .await
                .unwrap()
                .is_empty()
        );
        keyvalue::AsyncKVWriteTransaction::commit(write)
            .await
            .unwrap();
        let read = keyvalue::AsyncTransactionalKVDB::begin_read(&db)
            .await
            .unwrap();
        assert!(
            keyvalue::AsyncKVReadTransaction::table_names(&read)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(feature = "versioned", feature = "transactional", feature = "redb"))]
    #[test]
    fn test_versioned_transactional_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_vtx_redb_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_versioned_transactional_db(&db);
    }

    #[cfg(all(
        feature = "async",
        feature = "versioned",
        feature = "transactional",
        feature = "redb"
    ))]
    #[tokio::test]
    async fn test_async_versioned_transactional_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_vtx_redb_db");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_async_versioned_transactional_db(&db).await;
    }

    // =======================================================================
    // FjallDB
    // =======================================================================

    #[cfg(feature = "fjall")]
    #[test]
    fn test_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_fjall_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_db(&db);
        common::persist_test_data(Box::new(db));
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::check_test_data(&db);
        assert!(!keyvalue::KeyValueDB::table_names(&db).unwrap().is_empty());
        keyvalue::KeyValueDB::clear(&db).unwrap();
        assert!(keyvalue::KeyValueDB::table_names(&db).unwrap().is_empty());
    }

    #[cfg(feature = "fjall")]
    #[test]
    fn test_fjall_edge_cases() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_fjall_edge_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_db_edge_cases(&db);
    }

    #[cfg(all(feature = "async", feature = "fjall"))]
    #[tokio::test]
    async fn test_async_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_fjall_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_db(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::check_test_data_async(&db).await;
        assert!(
            !keyvalue::AsyncKeyValueDB::table_names(&db)
                .await
                .unwrap()
                .is_empty()
        );
        keyvalue::AsyncKeyValueDB::clear(&db).await.unwrap();
        assert!(
            keyvalue::AsyncKeyValueDB::table_names(&db)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(feature = "versioned", feature = "fjall"))]
    #[test]
    fn test_versioned_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_versioned_fjall_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_versioned_db(&db);
    }

    #[cfg(all(feature = "versioned", feature = "fjall"))]
    #[test]
    fn test_versioned_fjall_soft_delete() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_versioned_fjall_soft_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_versioned_soft_delete(&db);
    }

    #[cfg(all(feature = "async", feature = "versioned", feature = "fjall"))]
    #[tokio::test]
    async fn test_async_versioned_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_versioned_fjall_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_versioned_db(&db).await;
    }

    #[cfg(all(feature = "transactional", feature = "fjall"))]
    #[test]
    fn test_transactional_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_transactional_fjall_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_transactional_db(&db);
        common::persist_test_data(Box::new(db));
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::check_test_data(&db);
        {
            let read = keyvalue::TransactionalKVDB::begin_read(&db).unwrap();
            assert!(
                !keyvalue::KVReadTransaction::table_names(&read)
                    .unwrap()
                    .is_empty()
            );
        }
        let mut write = keyvalue::TransactionalKVDB::begin_write(&db).unwrap();
        keyvalue::KVWriteTransaction::clear(&mut write).unwrap();
        assert!(
            keyvalue::KVReadTransaction::table_names(&write)
                .unwrap()
                .is_empty()
        );
        keyvalue::KVWriteTransaction::commit(write).unwrap();
        let read = keyvalue::TransactionalKVDB::begin_read(&db).unwrap();
        assert!(
            keyvalue::KVReadTransaction::table_names(&read)
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(feature = "transactional", feature = "fjall"))]
    #[test]
    fn test_transactional_fjall_ryow() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_transactional_fjall_ryow_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_transactional_ryow(&db);
    }

    #[cfg(all(feature = "transactional", feature = "fjall"))]
    #[test]
    fn test_transactional_fjall_ryow_iter_from_prefix() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_transactional_fjall_ryow_iter_from_prefix_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_transactional_ryow_iter_from_prefix(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "fjall"))]
    #[tokio::test]
    async fn test_async_transactional_fjall_ryow_iter_from_prefix() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_fjall_ryow_iter_from_prefix_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_transactional_ryow_iter_from_prefix(&db).await;
    }

    #[cfg(all(feature = "transactional", feature = "fjall"))]
    #[test]
    fn test_transactional_fjall_ryow_all_methods() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_transactional_fjall_ryow_all_methods_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_transactional_ryow_all_methods(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "fjall"))]
    #[tokio::test]
    async fn test_async_transactional_fjall_ryow_all_methods() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_fjall_ryow_all_methods_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_transactional_ryow_all_methods(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "fjall"))]
    #[tokio::test]
    async fn test_async_transactional_fjall_reads_after_a_write_to_a_new_table() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_fjall_reads_after_a_write_to_a_new_table_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_transactional_reads_after_a_write_to_a_new_table(&db).await;
    }

    #[cfg(all(feature = "transactional", feature = "fjall"))]
    #[test]
    fn test_transactional_fjall_keys_range() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_transactional_fjall_keys_range_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_transactional_keys_range(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "fjall"))]
    #[tokio::test]
    async fn test_async_transactional_fjall_keys_range() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_fjall_keys_range_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_transactional_keys_range(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "fjall"))]
    #[tokio::test]
    async fn test_async_transactional_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_transactional_fjall_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_transactional_db(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::check_test_data_async(&db).await;
        {
            let read = keyvalue::AsyncTransactionalKVDB::begin_read(&db)
                .await
                .unwrap();
            assert!(
                !keyvalue::AsyncKVReadTransaction::table_names(&read)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        let mut write = keyvalue::AsyncTransactionalKVDB::begin_write(&db)
            .await
            .unwrap();
        keyvalue::AsyncKVWriteTransaction::clear(&mut write)
            .await
            .unwrap();
        assert!(
            keyvalue::AsyncKVReadTransaction::table_names(&write)
                .await
                .unwrap()
                .is_empty()
        );
        keyvalue::AsyncKVWriteTransaction::commit(write)
            .await
            .unwrap();
        let read = keyvalue::AsyncTransactionalKVDB::begin_read(&db)
            .await
            .unwrap();
        assert!(
            keyvalue::AsyncKVReadTransaction::table_names(&read)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(feature = "versioned", feature = "transactional", feature = "fjall"))]
    #[test]
    fn test_versioned_transactional_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_vtx_fjall_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_versioned_transactional_db(&db);
    }

    #[cfg(all(
        feature = "async",
        feature = "versioned",
        feature = "transactional",
        feature = "fjall"
    ))]
    #[tokio::test]
    async fn test_async_versioned_transactional_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_vtx_fjall_db");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_versioned_transactional_db(&db).await;
    }

    // =======================================================================
    // RocksDB
    // =======================================================================

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_rocksdb");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_db(&db);
        common::persist_test_data(Box::new(db));
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::check_test_data(&db);
        assert!(!keyvalue::KeyValueDB::table_names(&db).unwrap().is_empty());
        keyvalue::KeyValueDB::clear(&db).unwrap();
        assert!(keyvalue::KeyValueDB::table_names(&db).unwrap().is_empty());
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_rocksdb_edge_cases() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_rocksdb_edge");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_db_edge_cases(&db);
    }

    #[cfg(all(feature = "async", feature = "rocksdb"))]
    #[tokio::test]
    async fn test_async_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_rocksdb");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_db(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::check_test_data_async(&db).await;
        assert!(
            !keyvalue::AsyncKeyValueDB::table_names(&db)
                .await
                .unwrap()
                .is_empty()
        );
        keyvalue::AsyncKeyValueDB::clear(&db).await.unwrap();
        assert!(
            keyvalue::AsyncKeyValueDB::table_names(&db)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(feature = "versioned", feature = "rocksdb"))]
    #[test]
    fn test_versioned_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_versioned_rocksdb");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_versioned_db(&db);
    }

    #[cfg(all(feature = "versioned", feature = "rocksdb"))]
    #[test]
    fn test_versioned_rocksdb_soft_delete() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_versioned_rocksdb_soft");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_versioned_soft_delete(&db);
    }

    #[cfg(all(feature = "async", feature = "versioned", feature = "rocksdb"))]
    #[tokio::test]
    async fn test_async_versioned_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_versioned_rocksdb");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_versioned_db(&db).await;
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_transactional_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_transactional_rocksdb_db");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_transactional_db(&db);
        common::persist_test_data(Box::new(db));
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::check_test_data(&db);
        {
            let read = keyvalue::TransactionalKVDB::begin_read(&db).unwrap();
            assert!(
                !keyvalue::KVReadTransaction::table_names(&read)
                    .unwrap()
                    .is_empty()
            );
        }
        let mut write = keyvalue::TransactionalKVDB::begin_write(&db).unwrap();
        keyvalue::KVWriteTransaction::clear(&mut write).unwrap();
        assert!(
            keyvalue::KVReadTransaction::table_names(&write)
                .unwrap()
                .is_empty()
        );
        keyvalue::KVWriteTransaction::commit(write).unwrap();
        let read = keyvalue::TransactionalKVDB::begin_read(&db).unwrap();
        assert!(
            keyvalue::KVReadTransaction::table_names(&read)
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_transactional_rocksdb_ryow() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_transactional_rocksdb_ryow_db");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_transactional_ryow(&db);
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_transactional_rocksdb_ryow_iter_from_prefix() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_transactional_rocksdb_ryow_iter_from_prefix_db");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_transactional_ryow_iter_from_prefix(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "rocksdb"))]
    #[tokio::test]
    async fn test_async_transactional_rocksdb_ryow_iter_from_prefix() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_rocksdb_ryow_iter_from_prefix_db");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_transactional_ryow_iter_from_prefix(&db).await;
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_transactional_rocksdb_ryow_all_methods() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_transactional_rocksdb_ryow_all_methods_db");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_transactional_ryow_all_methods(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "rocksdb"))]
    #[tokio::test]
    async fn test_async_transactional_rocksdb_ryow_all_methods() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_rocksdb_ryow_all_methods_db");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_transactional_ryow_all_methods(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "rocksdb"))]
    #[tokio::test]
    async fn test_async_transactional_rocksdb_reads_after_a_write_to_a_new_table() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_rocksdb_reads_after_a_write_to_a_new_table_db");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_transactional_reads_after_a_write_to_a_new_table(&db).await;
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_transactional_rocksdb_keys_range() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_transactional_rocksdb_keys_range_db");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_transactional_keys_range(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "rocksdb"))]
    #[tokio::test]
    async fn test_async_transactional_rocksdb_keys_range() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_rocksdb_keys_range_db");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_transactional_keys_range(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "rocksdb"))]
    #[tokio::test]
    async fn test_async_transactional_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_transactional_rocksdb_db");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_transactional_db(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::check_test_data_async(&db).await;
        {
            let read = keyvalue::AsyncTransactionalKVDB::begin_read(&db)
                .await
                .unwrap();
            assert!(
                !keyvalue::AsyncKVReadTransaction::table_names(&read)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        let mut write = keyvalue::AsyncTransactionalKVDB::begin_write(&db)
            .await
            .unwrap();
        keyvalue::AsyncKVWriteTransaction::clear(&mut write)
            .await
            .unwrap();
        assert!(
            keyvalue::AsyncKVReadTransaction::table_names(&write)
                .await
                .unwrap()
                .is_empty()
        );
        keyvalue::AsyncKVWriteTransaction::commit(write)
            .await
            .unwrap();
        let read = keyvalue::AsyncTransactionalKVDB::begin_read(&db)
            .await
            .unwrap();
        assert!(
            keyvalue::AsyncKVReadTransaction::table_names(&read)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(feature = "versioned", feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_versioned_transactional_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_vtx_rocksdb_db");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_versioned_transactional_db(&db);
    }

    #[cfg(all(
        feature = "async",
        feature = "versioned",
        feature = "transactional",
        feature = "rocksdb"
    ))]
    #[tokio::test]
    async fn test_async_versioned_transactional_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_vtx_rocksdb_db");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_versioned_transactional_db(&db).await;
    }

    // =======================================================================
    // SqliteDB (async-only)
    // =======================================================================

    #[cfg(all(feature = "async", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_sqlite() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_sqlite_db");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_db(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::check_test_data_async(&db).await;
        assert!(
            !keyvalue::AsyncKeyValueDB::table_names(&db)
                .await
                .unwrap()
                .is_empty()
        );
        keyvalue::AsyncKeyValueDB::clear(&db).await.unwrap();
        assert!(
            keyvalue::AsyncKeyValueDB::table_names(&db)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(feature = "async", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_sqlite_edge_cases() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_sqlite_edge_db");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_db_edge_cases(&db).await;
    }

    /// The database's own `iter_from_prefix` answers the rows whose keys
    /// start with the prefix, byte for byte, and no other: not those of
    /// another case, nor those around the prefix's range.
    #[cfg(all(feature = "async", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_sqlite_iter_from_prefix_answers_exactly_its_rows() {
        use keyvalue::AsyncKeyValueDB;

        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_sqlite_iter_from_prefix_db");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        for key in [
            "p",
            "q",
            "q:",
            "q:1",
            "q:2",
            "Q:1",
            "Q:3",
            "q;",
            "q:\u{10FFFF}",
            "r:1",
        ] {
            AsyncKeyValueDB::insert(&db, "prefixed", key, key.as_bytes())
                .await
                .unwrap();
        }

        for (prefix, want) in [
            ("q:", vec!["q:", "q:1", "q:2", "q:\u{10FFFF}"]),
            ("Q:", vec!["Q:1", "Q:3"]),
            ("q", vec!["q", "q:", "q:1", "q:2", "q:\u{10FFFF}", "q;"]),
            ("q:%", vec![]),
            (
                "",
                vec![
                    "Q:1",
                    "Q:3",
                    "p",
                    "q",
                    "q:",
                    "q:1",
                    "q:2",
                    "q:\u{10FFFF}",
                    "q;",
                    "r:1",
                ],
            ),
        ] {
            let mut keys: Vec<String> = AsyncKeyValueDB::iter_from_prefix(&db, "prefixed", prefix)
                .await
                .unwrap()
                .into_iter()
                .map(|(key, value)| {
                    assert_eq!(value, key.as_bytes());
                    key
                })
                .collect();
            keys.sort();
            assert_eq!(keys, want, "prefix {prefix:?}");
        }
    }

    #[cfg(all(feature = "async", feature = "versioned", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_versioned_sqlite() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_versioned_sqlite_db");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_versioned_db(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_transactional_sqlite_ryow_iter_from_prefix() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_sqlite_ryow_iter_from_prefix_db");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_transactional_ryow_iter_from_prefix(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_transactional_sqlite_ryow_all_methods() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_sqlite_ryow_all_methods_db");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_transactional_ryow_all_methods(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_transactional_sqlite_reads_after_a_write_to_a_new_table() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_sqlite_reads_after_a_write_to_a_new_table_db");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_transactional_reads_after_a_write_to_a_new_table(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_transactional_sqlite_keys_range() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir
            .path()
            .join("test_async_transactional_sqlite_keys_range_db");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_transactional_keys_range(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_transactional_sqlite() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_transactional_sqlite_db");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_transactional_db(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::check_test_data_async(&db).await;
        {
            let read = keyvalue::AsyncTransactionalKVDB::begin_read(&db)
                .await
                .unwrap();
            assert!(
                !keyvalue::AsyncKVReadTransaction::table_names(&read)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        let mut write = keyvalue::AsyncTransactionalKVDB::begin_write(&db)
            .await
            .unwrap();
        keyvalue::AsyncKVWriteTransaction::clear(&mut write)
            .await
            .unwrap();
        assert!(
            keyvalue::AsyncKVReadTransaction::table_names(&write)
                .await
                .unwrap()
                .is_empty()
        );
        keyvalue::AsyncKVWriteTransaction::commit(write)
            .await
            .unwrap();
        let read = keyvalue::AsyncTransactionalKVDB::begin_read(&db)
            .await
            .unwrap();
        assert!(
            keyvalue::AsyncKVReadTransaction::table_names(&read)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(all(
        feature = "async",
        feature = "versioned",
        feature = "transactional",
        feature = "sqlite"
    ))]
    #[tokio::test]
    async fn test_async_versioned_transactional_sqlite() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("test_async_vtx_sqlite_db");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_versioned_transactional_db(&db).await;
    }

    // =======================================================================
    // AwsS3DB (async-only, requires env vars)
    // =======================================================================

    #[cfg(all(feature = "async", feature = "aws-s3"))]
    #[tokio::test]
    async fn test_async_aws_s3() {
        let endpoint_url = std::env::var("AWS_S3_ENDPOINT_URL").expect("AWS_S3_ENDPOINT_URL");
        let region = std::env::var("AWS_S3_REGION").expect("AWS_S3_REGION");
        let credentials = aws_credential_types::Credentials::from_keys(
            std::env::var("AWS_S3_ACCESS_KEY_ID").expect("AWS_S3_ACCESS_KEY_ID"),
            std::env::var("AWS_S3_SECRET").expect("AWS_S3_SECRET"),
            None,
        );
        let bucket_name = "test-aws-s3-db";
        let db = keyvalue::aws_s3::AwsS3DB::open(
            &endpoint_url,
            &region,
            credentials.clone(),
            bucket_name,
        )
        .await
        .unwrap();
        common::test_async_db(&db).await;
        common::test_async_compact(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::aws_s3::AwsS3DB::open(&endpoint_url, &region, credentials, bucket_name)
            .await
            .unwrap();
        common::check_test_data_async(&db).await;
        assert!(
            !keyvalue::AsyncKeyValueDB::table_names(&db)
                .await
                .unwrap()
                .is_empty()
        );
        keyvalue::AsyncKeyValueDB::clear(&db).await.unwrap();
        assert!(
            keyvalue::AsyncKeyValueDB::table_names(&db)
                .await
                .unwrap()
                .is_empty()
        );
    }

    // =======================================================================
    // iter_range / pagination — InMemoryDB
    // =======================================================================

    #[cfg(feature = "in-memory")]
    #[test]
    fn test_iter_range_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_iter_range(&db);
    }

    #[cfg(all(feature = "async", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_iter_range_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_iter_range(&db).await;
    }

    // --- RedbDB

    #[cfg(feature = "redb")]
    #[test]
    fn test_iter_range_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("ir_redb");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_iter_range(&db);
    }

    #[cfg(all(feature = "async", feature = "redb"))]
    #[tokio::test]
    async fn test_async_iter_range_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("ir_async_redb");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_async_iter_range(&db).await;
    }

    // --- FjallDB

    #[cfg(feature = "fjall")]
    #[test]
    fn test_iter_range_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("ir_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_iter_range(&db);
    }

    #[cfg(all(feature = "async", feature = "fjall"))]
    #[tokio::test]
    async fn test_async_iter_range_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("ir_async_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_iter_range(&db).await;
    }

    // --- RocksDB

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_iter_range_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("ir_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_iter_range(&db);
    }

    #[cfg(all(feature = "async", feature = "rocksdb"))]
    #[tokio::test]
    async fn test_async_iter_range_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("ir_async_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_iter_range(&db).await;
    }

    // --- SqliteDB (async only)

    #[cfg(all(feature = "async", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_iter_range_sqlite() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("ir_sqlite");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_iter_range(&db).await;
    }

    // =======================================================================
    // batch_commit — InMemoryDB
    // =======================================================================

    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    #[test]
    fn test_batch_commit_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_batch_commit(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_batch_commit_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_batch_commit(&db).await;
    }

    // --- RedbDB

    #[cfg(all(feature = "transactional", feature = "redb"))]
    #[test]
    fn test_batch_commit_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("bc_redb");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_batch_commit(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "redb"))]
    #[tokio::test]
    async fn test_async_batch_commit_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("bc_async_redb");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_async_batch_commit(&db).await;
    }

    // --- FjallDB

    #[cfg(all(feature = "transactional", feature = "fjall"))]
    #[test]
    fn test_batch_commit_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("bc_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_batch_commit(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "fjall"))]
    #[tokio::test]
    async fn test_async_batch_commit_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("bc_async_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_batch_commit(&db).await;
    }

    // --- RocksDB

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_batch_commit_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("bc_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_batch_commit(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "rocksdb"))]
    #[tokio::test]
    async fn test_async_batch_commit_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("bc_async_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_batch_commit(&db).await;
    }

    // --- SqliteDB (async only)

    #[cfg(all(feature = "async", feature = "transactional", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_batch_commit_sqlite() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("bc_sqlite");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_batch_commit(&db).await;
    }

    // =======================================================================
    // batch_commit with requirements
    // =======================================================================

    // --- InMemoryDB

    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    #[test]
    fn test_batch_commit_require_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_batch_commit_require(&db);
    }

    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    #[test]
    fn test_batch_commit_require_reads_at_commit_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_batch_commit_require_reads_at_commit(&db);
    }

    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    #[test]
    fn test_batch_commit_require_under_contention_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_batch_commit_require_under_contention(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_batch_commit_require_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_batch_commit_require(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_batch_commit_require_reads_at_commit_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_batch_commit_require_reads_at_commit(&db).await;
    }

    // --- RedbDB: a write transaction excludes every other from its start, so
    // no write can come between its start and its commit.

    #[cfg(all(feature = "transactional", feature = "redb"))]
    #[test]
    fn test_batch_commit_require_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_redb");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_batch_commit_require(&db);
    }

    #[cfg(all(feature = "transactional", feature = "redb"))]
    #[test]
    fn test_batch_commit_require_under_contention_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_contention_redb");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_batch_commit_require_under_contention(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "redb"))]
    #[tokio::test]
    async fn test_async_batch_commit_require_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_async_redb");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_async_batch_commit_require(&db).await;
    }

    // --- FjallDB

    #[cfg(all(feature = "transactional", feature = "fjall"))]
    #[test]
    fn test_batch_commit_require_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_batch_commit_require(&db);
    }

    #[cfg(all(feature = "transactional", feature = "fjall"))]
    #[test]
    fn test_batch_commit_require_reads_at_commit_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_at_commit_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_batch_commit_require_reads_at_commit(&db);
    }

    #[cfg(all(feature = "transactional", feature = "fjall"))]
    #[test]
    fn test_batch_commit_require_under_contention_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_contention_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_batch_commit_require_under_contention(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "fjall"))]
    #[tokio::test]
    async fn test_async_batch_commit_require_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_async_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_batch_commit_require(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "fjall"))]
    #[tokio::test]
    async fn test_async_batch_commit_require_reads_at_commit_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_async_at_commit_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_batch_commit_require_reads_at_commit(&db).await;
    }

    // --- RocksDB

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_batch_commit_require_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_batch_commit_require(&db);
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_batch_commit_require_reads_at_commit_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_at_commit_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_batch_commit_require_reads_at_commit(&db);
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_batch_commit_require_under_contention_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_contention_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_batch_commit_require_under_contention(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "rocksdb"))]
    #[tokio::test]
    async fn test_async_batch_commit_require_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_async_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_batch_commit_require(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "rocksdb"))]
    #[tokio::test]
    async fn test_async_batch_commit_require_reads_at_commit_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_async_at_commit_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_batch_commit_require_reads_at_commit(&db).await;
    }

    /// How the other writer of [`batch_commit_require_rocksdb_against`]
    /// writes the key.
    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum OtherWrite {
        /// A plain insert.
        Insert,
        /// A plain remove, then a plain insert.
        RemoveThenInsert,
        /// A write transaction's insert, then its commit.
        Commit,
        /// A batch without a requirement.
        Batch,
    }

    /// A requirement on RocksDB holds against every other way of writing.
    /// One thread writes the key a value of its own, as `write` says, each
    /// time a batch has replaced its last one; the others replace the key
    /// with batches held to the value they read. A write that landed between
    /// a batch's requirement and its write would be replaced by a batch held
    /// to another value: so each value of the thread's must be one a batch
    /// that replaced it was held to. A remove that landed there would leave
    /// the batch's value after it, where no batch held to a value can write.
    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    fn batch_commit_require_rocksdb_against(write: OtherWrite) {
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        use keyvalue::{KVWriteTransaction, KeyValueDB, TransactionalKVDB};

        const BATCH_THREADS: usize = 4;

        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_rocks_other_writes");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        let get = || KeyValueDB::get(&db, "flags", "k").unwrap();
        KeyValueDB::insert(&db, "flags", "k", b"start").unwrap();

        let held_by_applied_batches = Mutex::new(Vec::new());
        let other_values = Mutex::new(Vec::new());
        let batch_threads_done = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for thread in 0..BATCH_THREADS {
                let (db, get) = (&db, &get);
                let (held_by_applied_batches, batch_threads_done) =
                    (&held_by_applied_batches, &batch_threads_done);
                scope.spawn(move || {
                    for i in 0..100 {
                        // The key is absent only between a remove and the
                        // insert after it.
                        let Some(held) = get() else {
                            std::thread::yield_now();
                            continue;
                        };
                        let value = format!("batch {thread} {i}").into_bytes();
                        let result = db.begin_write().unwrap().batch_commit(vec![
                            common::require_op("flags", "k", Some(&held)),
                            common::insert_op("flags", "k", &value),
                        ]);
                        match result {
                            Ok(()) => held_by_applied_batches.lock().unwrap().push(held),
                            Err(error) if common::failed_requirement(&error).is_some() => {}
                            Err(error) => panic!("{error:?}"),
                        }
                    }
                    batch_threads_done.fetch_add(1, Ordering::SeqCst);
                });
            }
            scope.spawn(|| {
                let mut last = None;
                let mut i = 0;
                while batch_threads_done.load(Ordering::SeqCst) < BATCH_THREADS {
                    let current = get();
                    if current.is_none() || current == last {
                        std::thread::yield_now();
                        continue;
                    }
                    let value = format!("{write:?} {i}").into_bytes();
                    i += 1;
                    match write {
                        OtherWrite::Insert => {
                            KeyValueDB::insert(&db, "flags", "k", &value).unwrap();
                        }
                        OtherWrite::RemoveThenInsert => {
                            KeyValueDB::remove(&db, "flags", "k").unwrap();
                            // Time for a batch the remove overtook to write.
                            std::thread::sleep(Duration::from_millis(1));
                            assert_eq!(
                                get().map(|value| String::from_utf8_lossy(&value).into_owned()),
                                None,
                                "a batch wrote the key after it was removed"
                            );
                            KeyValueDB::insert(&db, "flags", "k", &value).unwrap();
                        }
                        OtherWrite::Commit => {
                            let mut transaction = db.begin_write().unwrap();
                            transaction.insert("flags", "k", &value).unwrap();
                            transaction.commit().unwrap();
                        }
                        OtherWrite::Batch => {
                            db.begin_write()
                                .unwrap()
                                .batch_commit(vec![common::insert_op("flags", "k", &value)])
                                .unwrap();
                        }
                    }
                    other_values.lock().unwrap().push(value.clone());
                    last = Some(value);
                }
            });
        });

        let held_by_applied_batches = held_by_applied_batches.into_inner().unwrap();
        let last = get();
        for value in other_values.into_inner().unwrap() {
            if Some(&value) != last.as_ref() {
                assert!(
                    held_by_applied_batches.contains(&value),
                    "a batch replaced {:?} held to another value",
                    String::from_utf8_lossy(&value)
                );
            }
        }
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_batch_commit_require_rocksdb_against_plain_writes() {
        batch_commit_require_rocksdb_against(OtherWrite::Insert);
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_batch_commit_require_rocksdb_against_plain_removes() {
        batch_commit_require_rocksdb_against(OtherWrite::RemoveThenInsert);
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_batch_commit_require_rocksdb_against_commits() {
        batch_commit_require_rocksdb_against(OtherWrite::Commit);
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_batch_commit_require_rocksdb_against_batches_without_requirements() {
        batch_commit_require_rocksdb_against(OtherWrite::Batch);
    }

    // --- SqliteDB (async only): `BEGIN IMMEDIATE` excludes every other
    // write transaction from its start.

    #[cfg(all(feature = "async", feature = "transactional", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_batch_commit_require_sqlite() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("require_sqlite");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_batch_commit_require(&db).await;
    }

    // --- The traits' own batch_commit, for a transaction that does not
    // provide one: it cannot read a requirement in the step that commits.

    /// A write transaction that leaves `batch_commit` to the trait.
    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    struct TraitBatch(keyvalue::in_memory::WriteTransaction);

    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    impl<'a> keyvalue::KVReadTransaction<'a> for TraitBatch {
        fn get(&self, table_name: &str, key: &str) -> std::io::Result<Option<Vec<u8>>> {
            keyvalue::KVReadTransaction::get(&self.0, table_name, key)
        }
        fn iter(&self, table_name: &str) -> std::io::Result<Vec<(String, Vec<u8>)>> {
            keyvalue::KVReadTransaction::iter(&self.0, table_name)
        }
        fn table_names(&self) -> std::io::Result<Vec<String>> {
            keyvalue::KVReadTransaction::table_names(&self.0)
        }
        fn iter_range(
            &self,
            table_name: &str,
            range: keyvalue::KeyRange,
        ) -> std::io::Result<Vec<(String, Vec<u8>)>> {
            keyvalue::KVReadTransaction::iter_range(&self.0, table_name, range)
        }
    }

    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    impl<'a> keyvalue::KVWriteTransaction<'a> for TraitBatch {
        fn insert(
            &mut self,
            table_name: &str,
            key: &str,
            value: &[u8],
        ) -> std::io::Result<Option<Vec<u8>>> {
            keyvalue::KVWriteTransaction::insert(&mut self.0, table_name, key, value)
        }
        fn remove(&mut self, table_name: &str, key: &str) -> std::io::Result<Option<Vec<u8>>> {
            keyvalue::KVWriteTransaction::remove(&mut self.0, table_name, key)
        }
        fn commit(self) -> std::io::Result<()> {
            keyvalue::KVWriteTransaction::commit(self.0)
        }
        fn abort(self) -> std::io::Result<()> {
            keyvalue::KVWriteTransaction::abort(self.0)
        }
    }

    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    #[test]
    fn test_batch_commit_require_refused_by_the_trait() {
        use keyvalue::{KVReadTransaction, KVWriteTransaction, TransactionalKVDB};

        let db = keyvalue::in_memory::InMemoryDB::new();
        let error = TraitBatch(db.begin_write().unwrap())
            .batch_commit(vec![
                common::insert_op("data", "a", b"a"),
                common::require_op("data", "a", Some(b"a")),
            ])
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
        assert_eq!(db.begin_read().unwrap().get("data", "a").unwrap(), None);

        // A batch without a requirement is applied as before.
        TraitBatch(db.begin_write().unwrap())
            .batch_commit(vec![common::insert_op("data", "a", b"a")])
            .unwrap();
        assert_eq!(
            db.begin_read().unwrap().get("data", "a").unwrap(),
            Some(b"a".to_vec())
        );
    }

    /// An async write transaction that leaves `batch_commit` to the trait.
    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    struct AsyncTraitBatch(keyvalue::in_memory::WriteTransaction);

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[async_trait::async_trait]
    impl<'a> keyvalue::AsyncKVReadTransaction<'a> for AsyncTraitBatch {
        async fn get(&self, table_name: &str, key: &str) -> std::io::Result<Option<Vec<u8>>> {
            keyvalue::KVReadTransaction::get(&self.0, table_name, key)
        }
        async fn iter(&self, table_name: &str) -> std::io::Result<Vec<(String, Vec<u8>)>> {
            keyvalue::KVReadTransaction::iter(&self.0, table_name)
        }
        async fn table_names(&self) -> std::io::Result<Vec<String>> {
            keyvalue::KVReadTransaction::table_names(&self.0)
        }
        async fn iter_range(
            &self,
            table_name: &str,
            range: keyvalue::KeyRange,
        ) -> std::io::Result<Vec<(String, Vec<u8>)>> {
            keyvalue::KVReadTransaction::iter_range(&self.0, table_name, range)
        }
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[async_trait::async_trait]
    impl<'a> keyvalue::AsyncKVWriteTransaction<'a> for AsyncTraitBatch {
        async fn insert(
            &mut self,
            table_name: &str,
            key: &str,
            value: &[u8],
        ) -> std::io::Result<Option<Vec<u8>>> {
            keyvalue::KVWriteTransaction::insert(&mut self.0, table_name, key, value)
        }
        async fn remove(
            &mut self,
            table_name: &str,
            key: &str,
        ) -> std::io::Result<Option<Vec<u8>>> {
            keyvalue::KVWriteTransaction::remove(&mut self.0, table_name, key)
        }
        async fn commit(self) -> std::io::Result<()> {
            keyvalue::KVWriteTransaction::commit(self.0)
        }
        async fn abort(self) -> std::io::Result<()> {
            keyvalue::KVWriteTransaction::abort(self.0)
        }
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_batch_commit_require_refused_by_the_trait() {
        use keyvalue::{AsyncKVWriteTransaction, KVReadTransaction, TransactionalKVDB};

        let db = keyvalue::in_memory::InMemoryDB::new();
        let error = AsyncTraitBatch(db.begin_write().unwrap())
            .batch_commit(vec![
                common::insert_op("data", "a", b"a"),
                common::require_op("data", "a", Some(b"a")),
            ])
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
        assert_eq!(db.begin_read().unwrap().get("data", "a").unwrap(), None);

        // A batch without a requirement is applied as before.
        AsyncTraitBatch(db.begin_write().unwrap())
            .batch_commit(vec![common::insert_op("data", "a", b"a")])
            .await
            .unwrap();
        assert_eq!(
            db.begin_read().unwrap().get("data", "a").unwrap(),
            Some(b"a".to_vec())
        );
    }

    // =======================================================================
    // try_recover
    // =======================================================================

    #[cfg(all(feature = "transactional", feature = "in-memory"))]
    #[test]
    fn test_try_recover_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_try_recover(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_try_recover_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_try_recover(&db).await;
    }

    #[cfg(all(feature = "transactional", feature = "redb"))]
    #[test]
    fn test_try_recover_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("tr_redb");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_try_recover(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "redb"))]
    #[tokio::test]
    async fn test_async_try_recover_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("tr_async_redb");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_async_try_recover(&db).await;
    }

    #[cfg(all(feature = "transactional", feature = "fjall"))]
    #[test]
    fn test_try_recover_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("tr_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_try_recover(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "fjall"))]
    #[tokio::test]
    async fn test_async_try_recover_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("tr_async_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_try_recover(&db).await;
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_try_recover_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("tr_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_try_recover(&db);
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "rocksdb"))]
    #[tokio::test]
    async fn test_async_try_recover_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("tr_async_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_try_recover(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_try_recover_sqlite() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("tr_sqlite");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_try_recover(&db).await;
    }

    // =======================================================================
    // compact
    // =======================================================================

    #[cfg(feature = "in-memory")]
    #[test]
    fn test_compact_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_compact(&db);
    }

    #[cfg(all(feature = "async", feature = "in-memory"))]
    #[tokio::test]
    async fn test_async_compact_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_compact(&db).await;
    }

    // --- RedbDB

    #[cfg(feature = "redb")]
    #[test]
    fn test_compact_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_redb");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_compact(&db);
    }

    #[cfg(all(feature = "async", feature = "redb"))]
    #[tokio::test]
    async fn test_async_compact_redb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_async_redb");
        let db = keyvalue::redb::RedbDB::open(&path).unwrap();
        common::test_async_compact(&db).await;
    }

    // --- FjallDB

    #[cfg(feature = "fjall")]
    #[test]
    fn test_compact_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_compact(&db);
    }

    #[cfg(all(feature = "async", feature = "fjall"))]
    #[tokio::test]
    async fn test_async_compact_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_async_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_async_compact(&db).await;
    }

    #[cfg(feature = "fjall")]
    #[test]
    fn test_compact_gives_space_back_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_space_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        // fjall keeps a keyspace's table files in its `tables` directory.
        let in_tables = |file: &std::path::Path| {
            file.parent()
                .is_some_and(|directory| directory.ends_with("tables"))
        };
        common::test_compact_gives_space_back(&db, &|| common::file_bytes(&path, &in_tables));
    }

    #[cfg(feature = "fjall")]
    #[test]
    fn test_compact_does_not_pile_up_copies_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_copies_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        let in_tables = |file: &std::path::Path| {
            file.parent()
                .is_some_and(|directory| directory.ends_with("tables"))
        };
        common::test_compact_does_not_pile_up_copies(&db, &|| {
            common::file_bytes(&path, &in_tables)
        });
    }

    #[cfg(feature = "fjall")]
    #[test]
    fn test_compact_keeps_at_most_one_replaced_copy_of_a_lone_table_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_lone_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        let in_tables = |file: &std::path::Path| {
            file.parent()
                .is_some_and(|directory| directory.ends_with("tables"))
        };
        common::test_compact_keeps_at_most_one_replaced_copy_of_a_lone_table(&db, &|| {
            common::file_bytes(&path, &in_tables)
        });
    }

    #[cfg(feature = "fjall")]
    #[test]
    fn test_compact_keeps_concurrent_writes_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_writes_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_compact_keeps_concurrent_writes(&db);
    }

    #[cfg(all(feature = "transactional", feature = "fjall"))]
    #[test]
    fn test_compact_keeps_what_a_read_transaction_reads_fjall() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_read_fjall");
        let db = keyvalue::fjall::FjallDB::open(&path).unwrap();
        common::test_compact_keeps_what_a_read_transaction_reads(&db);
    }

    // --- RocksDB

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_compact_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_compact(&db);
    }

    #[cfg(all(feature = "async", feature = "rocksdb"))]
    #[tokio::test]
    async fn test_async_compact_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_async_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_async_compact(&db).await;
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_compact_gives_space_back_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_space_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        // RocksDB keeps its entries in `.sst` files.
        let is_table =
            |file: &std::path::Path| file.extension().is_some_and(|extension| extension == "sst");
        common::test_compact_gives_space_back(&db, &|| common::file_bytes(&path, &is_table));
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_compact_does_not_pile_up_copies_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_copies_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        let is_table =
            |file: &std::path::Path| file.extension().is_some_and(|extension| extension == "sst");
        common::test_compact_does_not_pile_up_copies(&db, &|| common::file_bytes(&path, &is_table));
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_compact_keeps_at_most_one_replaced_copy_of_a_lone_table_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_lone_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        let is_table =
            |file: &std::path::Path| file.extension().is_some_and(|extension| extension == "sst");
        common::test_compact_keeps_at_most_one_replaced_copy_of_a_lone_table(&db, &|| {
            common::file_bytes(&path, &is_table)
        });
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn test_compact_keeps_concurrent_writes_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_writes_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_compact_keeps_concurrent_writes(&db);
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_compact_keeps_what_a_read_transaction_reads_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_read_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        common::test_compact_keeps_what_a_read_transaction_reads(&db);
    }

    #[cfg(all(feature = "transactional", feature = "rocksdb"))]
    #[test]
    fn test_compact_rewrites_the_last_level_a_closed_read_transaction_kept_rocksdb() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_last_level_rocks");
        let db = keyvalue::rocksdb::RocksDB::open(&path).unwrap();
        let is_table =
            |file: &std::path::Path| file.extension().is_some_and(|extension| extension == "sst");
        common::test_compact_rewrites_the_last_level_a_closed_read_transaction_kept(&db, &|| {
            common::file_bytes(&path, &is_table)
        });
    }

    // --- SqliteDB (async only)

    #[cfg(all(feature = "async", feature = "sqlite"))]
    #[tokio::test]
    async fn test_async_compact_sqlite() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("cp_sqlite");
        let db = keyvalue::sqlite::SqliteDB::open(&path).await.unwrap();
        common::test_async_compact(&db).await;
    }

    // =======================================================================
    // InMemoryConfig
    // =======================================================================

    #[cfg(feature = "in-memory")]
    #[test]
    fn test_in_memory_config_default() {
        use keyvalue::KeyValueDB;
        let db = keyvalue::in_memory::InMemoryDB::new_with_config(
            keyvalue::in_memory::InMemoryConfig::default(),
        );
        // Verify the DB is functional with a default config
        db.insert("t", "k", b"v").unwrap();
        assert_eq!(db.get("t", "k").unwrap(), Some(b"v".to_vec()));
    }

    #[cfg(feature = "in-memory")]
    #[test]
    fn test_in_memory_config_with_capacity() {
        let config = keyvalue::in_memory::InMemoryConfig::default().initial_capacity(64);
        let db = keyvalue::in_memory::InMemoryDB::new_with_config(config);
        common::test_db(&db);
    }
}
