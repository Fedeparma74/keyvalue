#[cfg(all(feature = "test-wasm", target_arch = "wasm32"))]
mod common;

#[cfg(all(feature = "test-wasm", target_arch = "wasm32"))]
mod tests {
    use super::common;

    #[cfg(feature = "async")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);

    #[cfg(feature = "in-memory")]
    #[wasm_bindgen_test::wasm_bindgen_test]
    fn test_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_db(&db);
        common::persist_test_data(Box::new(db));
        let db = keyvalue::in_memory::InMemoryDB::new();
        assert!(keyvalue::KeyValueDB::table_names(&db).unwrap().is_empty());
    }

    #[cfg(all(feature = "async", feature = "in-memory"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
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

    #[cfg(all(feature = "versioned", feature = "in-memory"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    fn test_versioned_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_versioned_db(&db);
        common::persist_test_data(Box::new(db));
        let db = keyvalue::in_memory::InMemoryDB::new();
        assert!(keyvalue::KeyValueDB::table_names(&db).unwrap().is_empty());
    }

    #[cfg(all(feature = "async", feature = "versioned", feature = "in-memory"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_versioned_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_versioned_db(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::in_memory::InMemoryDB::new();
        assert!(
            keyvalue::AsyncKeyValueDB::table_names(&db)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(feature = "local-storage")]
    #[wasm_bindgen_test::wasm_bindgen_test]
    fn test_local_storage() {
        let name = "test_local_storage_db";
        let db = keyvalue::local_storage::LocalStorageDB::open(name).unwrap();
        common::test_db(&db);
        common::persist_test_data(Box::new(db));
        let db = keyvalue::local_storage::LocalStorageDB::open(name).unwrap();
        common::check_test_data(&db);
        assert!(!keyvalue::KeyValueDB::table_names(&db).unwrap().is_empty());
        keyvalue::KeyValueDB::clear(&db).unwrap();
        assert!(keyvalue::KeyValueDB::table_names(&db).unwrap().is_empty());
    }

    #[cfg(all(feature = "async", feature = "local-storage"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_local_storage() {
        let name = "test_async_local_storage_db";
        let db = keyvalue::local_storage::LocalStorageDB::open(name).unwrap();
        common::test_async_db(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::local_storage::LocalStorageDB::open(name).unwrap();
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

    #[cfg(all(feature = "async", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db() {
        let name = "test_async_indexed_db_db";
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        common::test_async_db(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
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

    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_transactional_indexed_db() {
        let name = "test_async_transactional_indexed_db_db";
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        common::test_async_transactional_db(&db).await;
        common::persist_test_data_async(Box::new(db)).await;
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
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

    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_transactional_indexed_db_reads_after_a_write_to_a_new_table() {
        use keyvalue::{
            AsyncKVReadTransaction, AsyncKVWriteTransaction, AsyncKeyValueDB,
            AsyncTransactionalKVDB,
        };

        let name = "test_async_transactional_indexed_db_reads_after_a_write_to_a_new_table_db";
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        common::test_async_transactional_reads_after_a_write_to_a_new_table(&db).await;

        // The stores made for the reads of a write transaction are not kept,
        // so one that never commits leaves no table behind.
        AsyncKeyValueDB::insert(&db, "stored", "a", b"1")
            .await
            .unwrap();
        let mut write = db.begin_write().await.unwrap();
        write.insert("uncommitted", "a", b"2").await.unwrap();
        assert_eq!(
            write.iter("stored").await.unwrap(),
            vec![("a".to_string(), b"1".to_vec())]
        );
        assert_eq!(
            write.iter("uncommitted").await.unwrap(),
            vec![("a".to_string(), b"2".to_vec())]
        );
        write.abort().await.unwrap();
        let read = db.begin_read().await.unwrap();
        assert_eq!(
            read.table_names().await.unwrap(),
            vec!["stored".to_string()]
        );
        assert!(read.iter("uncommitted").await.unwrap().is_empty());
        drop(read);
        AsyncKeyValueDB::clear(&db).await.unwrap();
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_transactional_indexed_db_ryow_all_methods() {
        let name = "test_async_transactional_indexed_db_ryow_all_methods_db";
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        common::test_async_transactional_ryow_all_methods(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_transactional_indexed_db_ryow_iter_from_prefix() {
        let name = "test_async_transactional_indexed_db_ryow_iter_from_prefix_db";
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        common::test_async_transactional_ryow_iter_from_prefix(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_transactional_indexed_db_keys_range() {
        let name = "test_async_transactional_indexed_db_keys_range_db";
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        common::test_async_transactional_keys_range(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_batch_commit_indexed_db() {
        let name = "test_async_batch_commit_indexed_db_db";
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        common::test_async_batch_commit(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db_reopens_a_lost_connection() {
        use futures::future::join;
        use keyvalue::{AsyncKVWriteTransaction, AsyncKeyValueDB, AsyncTransactionalKVDB};

        let name = "test_async_indexed_db_reopens_a_lost_connection_db";
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        AsyncKeyValueDB::insert(&db, "table", "a", b"1")
            .await
            .unwrap();
        AsyncKeyValueDB::insert(&db, "table", "b", b"2")
            .await
            .unwrap();

        db.close_connection().await.unwrap();
        assert_eq!(
            AsyncKeyValueDB::get(&db, "table", "a").await.unwrap(),
            Some(b"1".to_vec())
        );

        // `insert` and `remove` read the old value before they write, and the
        // connection is closed between that read and the write.
        let (old_value, closed) = join(
            AsyncKeyValueDB::insert(&db, "table", "c", b"3"),
            db.close_connection(),
        )
        .await;
        closed.unwrap();
        assert_eq!(old_value.unwrap(), None);

        let (old_value, closed) = join(
            AsyncKeyValueDB::remove(&db, "table", "b"),
            db.close_connection(),
        )
        .await;
        closed.unwrap();
        assert_eq!(old_value.unwrap(), Some(b"2".to_vec()));

        db.close_connection().await.unwrap();
        assert_eq!(
            AsyncKeyValueDB::iter(&db, "table").await.unwrap(),
            vec![
                ("a".to_string(), b"1".to_vec()),
                ("c".to_string(), b"3".to_vec())
            ]
        );

        let mut write = AsyncTransactionalKVDB::begin_write(&db).await.unwrap();
        AsyncKVWriteTransaction::insert(&mut write, "table", "d", b"4")
            .await
            .unwrap();
        AsyncKVWriteTransaction::remove(&mut write, "table", "a")
            .await
            .unwrap();
        db.close_connection().await.unwrap();
        AsyncKVWriteTransaction::commit(write).await.unwrap();

        drop(db);
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        assert_eq!(
            AsyncKeyValueDB::iter(&db, "table").await.unwrap(),
            vec![
                ("c".to_string(), b"3".to_vec()),
                ("d".to_string(), b"4".to_vec())
            ]
        );
        AsyncKeyValueDB::clear(&db).await.unwrap();
    }

    #[cfg(all(
        feature = "async",
        feature = "indexed-db",
        target_feature = "atomics",
        target_feature = "bulk-memory",
        target_feature = "mutable-globals"
    ))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db_in_worker() {
        wasmt::task::spawn(async move {
            let name = "test_async_indexed_db_in_worker_db";
            let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
            futures::executor::block_on(common::test_async_db(&db));
            common::persist_test_data_async(Box::new(db)).await;
            let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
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
        })
        .join()
        .await
        .unwrap();
    }

    #[cfg(feature = "in-memory")]
    #[wasm_bindgen_test::wasm_bindgen_test]
    fn test_compact_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_compact(&db);
    }

    #[cfg(all(feature = "async", feature = "in-memory"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_compact_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_compact(&db).await;
    }

    #[cfg(feature = "local-storage")]
    #[wasm_bindgen_test::wasm_bindgen_test]
    fn test_compact_local_storage() {
        let db =
            keyvalue::local_storage::LocalStorageDB::open("test_compact_local_storage_db").unwrap();
        common::test_compact(&db);
    }

    #[cfg(all(feature = "async", feature = "local-storage"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_compact_local_storage() {
        let db =
            keyvalue::local_storage::LocalStorageDB::open("test_async_compact_local_storage_db")
                .unwrap();
        common::test_async_compact(&db).await;
    }

    #[cfg(all(feature = "async", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_compact_indexed_db() {
        let db = keyvalue::indexed_db::IndexedDB::open("test_async_compact_indexed_db_db")
            .await
            .unwrap();
        common::test_async_compact(&db).await;
    }

    #[cfg(all(feature = "async", feature = "aws-s3"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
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
}
