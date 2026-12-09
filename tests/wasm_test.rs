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

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_batch_commit_require_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_batch_commit_require(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "in-memory"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_batch_commit_require_reads_at_commit_in_memory() {
        let db = keyvalue::in_memory::InMemoryDB::new();
        common::test_async_batch_commit_require_reads_at_commit(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_batch_commit_require_indexed_db() {
        let name = "test_async_batch_commit_require_indexed_db_db";
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        common::test_async_batch_commit_require(&db).await;
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_batch_commit_require_reads_at_commit_indexed_db() {
        let name = "test_async_batch_commit_require_reads_at_commit_indexed_db_db";
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        common::test_async_batch_commit_require_reads_at_commit(&db).await;
    }

    /// Two connections to one database: the second changes a key the first
    /// has read, and the first's next batch, held to the value it read,
    /// applies nothing, not even the table it would have created.
    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db_requirement_after_another_connection_wrote() {
        use keyvalue::{AsyncKVReadTransaction, AsyncKVWriteTransaction, AsyncKeyValueDB};

        let name = "test_async_indexed_db_requirement_after_another_connection_wrote_db";
        let first = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        let second = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        AsyncKeyValueDB::insert(&first, "flags", "k", b"1")
            .await
            .unwrap();

        let read = AsyncKeyValueDB::get(&first, "flags", "k").await.unwrap();
        AsyncKeyValueDB::insert(&second, "flags", "k", b"2")
            .await
            .unwrap();
        let write = keyvalue::AsyncTransactionalKVDB::begin_write(&first)
            .await
            .unwrap();
        let error = within(write.batch_commit(vec![
            common::require_op("flags", "k", read.as_deref()),
            common::insert_op("flags", "k", b"3"),
            common::insert_op("data", "a", b"a"),
        ]))
        .await
        .expect("the batch waited")
        .unwrap_err();
        common::assert_requirement_failed(&error, "flags", "k");

        assert_eq!(
            AsyncKeyValueDB::get(&second, "flags", "k").await.unwrap(),
            Some(b"2".to_vec())
        );
        assert_eq!(
            AsyncKeyValueDB::get(&first, "flags", "k").await.unwrap(),
            Some(b"2".to_vec())
        );
        let read = keyvalue::AsyncTransactionalKVDB::begin_read(&second)
            .await
            .unwrap();
        assert_eq!(read.table_names().await.unwrap(), vec!["flags".to_string()]);
        drop(read);

        // Held to the value the second connection wrote, it applies.
        let write = keyvalue::AsyncTransactionalKVDB::begin_write(&first)
            .await
            .unwrap();
        within(write.batch_commit(vec![
            common::require_op("flags", "k", Some(b"2")),
            common::insert_op("flags", "k", b"3"),
            common::insert_op("data", "a", b"a"),
        ]))
        .await
        .expect("the batch waited")
        .unwrap();
        assert_eq!(
            AsyncKeyValueDB::get(&second, "data", "a").await.unwrap(),
            Some(b"a".to_vec())
        );
        AsyncKeyValueDB::clear(&second).await.unwrap();
    }

    /// [`requirements_racing_on_two_connections`] with both connections up to
    /// date: both batches start their read-write transactions at once.
    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db_requirements_racing_on_two_connections_up_to_date() {
        requirements_racing_on_two_connections(
            "test_async_indexed_db_requirements_racing_on_two_connections_up_to_date_db",
            true,
        )
        .await;
    }

    /// [`requirements_racing_on_two_connections`] with the second connection
    /// behind the tables the first one created: its batch reopens it first.
    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db_requirements_racing_with_a_connection_behind() {
        requirements_racing_on_two_connections(
            "test_async_indexed_db_requirements_racing_with_a_connection_behind_db",
            false,
        )
        .await;
    }

    /// Two connections to one database send a batch each at once, both held
    /// to the same value of a key that each replaces: one applies, and the
    /// other, finding the value the first wrote, applies nothing. The second
    /// connection is opened before the first creates the tables; with
    /// `second_up_to_date`, it reads the key before the batches, which brings
    /// it up to the tables.
    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    async fn requirements_racing_on_two_connections(name: &str, second_up_to_date: bool) {
        use keyvalue::{AsyncKVWriteTransaction, AsyncKeyValueDB, AsyncTransactionalKVDB};

        let first = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        let second = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        AsyncKeyValueDB::insert(&first, "flags", "k", b"0")
            .await
            .unwrap();
        AsyncKeyValueDB::insert(&first, "data", "start", b"")
            .await
            .unwrap();
        if second_up_to_date {
            assert_eq!(
                AsyncKeyValueDB::get(&second, "flags", "k").await.unwrap(),
                Some(b"0".to_vec())
            );
        }

        let batch = |value: &'static [u8]| {
            vec![
                common::require_op("flags", "k", Some(b"0")),
                common::insert_op("flags", "k", value),
                common::insert_op("data", core::str::from_utf8(value).unwrap(), value),
            ]
        };
        let first_write = AsyncTransactionalKVDB::begin_write(&first).await.unwrap();
        let second_write = AsyncTransactionalKVDB::begin_write(&second).await.unwrap();
        let (first_result, second_result) = within(futures::future::join(
            first_write.batch_commit(batch(b"1")),
            second_write.batch_commit(batch(b"2")),
        ))
        .await
        .expect("the batches waited");

        let (applied, refused, error) = match (first_result, second_result) {
            (Ok(()), Err(error)) => (b"1", b"2", error),
            (Err(error), Ok(())) => (b"2", b"1", error),
            results => panic!("not one batch applied and one refused: {results:?}"),
        };
        common::assert_requirement_failed(&error, "flags", "k");
        assert_eq!(
            AsyncKeyValueDB::get(&first, "flags", "k").await.unwrap(),
            Some(applied.to_vec())
        );
        let refused_key = core::str::from_utf8(refused).unwrap();
        let applied_key = core::str::from_utf8(applied).unwrap();
        assert_eq!(
            AsyncKeyValueDB::get(&second, "data", applied_key)
                .await
                .unwrap(),
            Some(applied.to_vec())
        );
        assert_eq!(
            AsyncKeyValueDB::get(&second, "data", refused_key)
                .await
                .unwrap(),
            None
        );
        AsyncKeyValueDB::clear(&first).await.unwrap();
    }

    /// A connection behind the database, which another connection has since
    /// changed: its batch, held to a requirement and creating a table, is
    /// applied, one version change behind and two.
    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db_requirement_on_a_connection_behind() {
        use keyvalue::{AsyncKVWriteTransaction, AsyncKeyValueDB, AsyncTransactionalKVDB};

        let name = "test_async_indexed_db_requirement_on_a_connection_behind_db";
        let first = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        let second = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();

        // One version change behind: the table the first connection creates.
        AsyncKeyValueDB::insert(&first, "flags", "k", b"1")
            .await
            .unwrap();
        let write = AsyncTransactionalKVDB::begin_write(&second).await.unwrap();
        within(write.batch_commit(vec![
            common::require_op("flags", "k", Some(b"1")),
            common::insert_op("data", "a", b"a"),
        ]))
        .await
        .expect("the batch waited")
        .unwrap();
        assert_eq!(
            AsyncKeyValueDB::get(&first, "data", "a").await.unwrap(),
            Some(b"a".to_vec())
        );

        // Two version changes behind.
        AsyncKeyValueDB::insert(&first, "one", "x", b"1")
            .await
            .unwrap();
        AsyncKeyValueDB::insert(&first, "two", "x", b"2")
            .await
            .unwrap();
        let write = AsyncTransactionalKVDB::begin_write(&second).await.unwrap();
        within(write.batch_commit(vec![
            common::require_op("flags", "k", Some(b"1")),
            common::insert_op("three", "x", b"3"),
        ]))
        .await
        .expect("the batch waited")
        .unwrap();
        assert_eq!(
            AsyncKeyValueDB::get(&first, "three", "x").await.unwrap(),
            Some(b"3".to_vec())
        );
        AsyncKeyValueDB::clear(&first).await.unwrap();
    }

    /// An open dropped part-way, once it has handed the database to its
    /// task: the task ends without a panic, and the database opens again on
    /// the same thread and takes a batch.
    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db_open_dropped_part_way() {
        use keyvalue::{AsyncKVWriteTransaction, AsyncKeyValueDB, AsyncTransactionalKVDB};

        let name = "test_async_indexed_db_open_dropped_part_way_db";
        let panics_before = panics();

        // Dropped before its task has opened the database.
        let mut open = Box::pin(keyvalue::indexed_db::IndexedDB::open(name));
        assert!(futures::poll!(&mut open).is_pending());
        drop(open);

        let db = within(keyvalue::indexed_db::IndexedDB::open(name))
            .await
            .expect("the open waited")
            .unwrap();
        let write = AsyncTransactionalKVDB::begin_write(&db).await.unwrap();
        within(write.batch_commit(vec![common::insert_op("table", "a", b"1")]))
            .await
            .expect("the batch waited")
            .unwrap();
        assert_eq!(
            AsyncKeyValueDB::get(&db, "table", "a").await.unwrap(),
            Some(b"1".to_vec())
        );

        // Dropped after its task has opened the database and answered, before
        // the answer was taken: a later open of the database ends after it.
        let mut open = Box::pin(keyvalue::indexed_db::IndexedDB::open(name));
        assert!(futures::poll!(&mut open).is_pending());
        let other = within(keyvalue::indexed_db::IndexedDB::open(name))
            .await
            .expect("the open waited")
            .unwrap();
        drop(open);

        let write = AsyncTransactionalKVDB::begin_write(&other).await.unwrap();
        within(write.batch_commit(vec![common::insert_op("other", "b", b"2")]))
            .await
            .expect("the batch waited")
            .unwrap();
        assert_eq!(
            AsyncKeyValueDB::get(&db, "other", "b").await.unwrap(),
            Some(b"2".to_vec())
        );
        assert_eq!(
            AsyncKeyValueDB::get(&other, "table", "a").await.unwrap(),
            Some(b"1".to_vec())
        );
        AsyncKeyValueDB::clear(&db).await.unwrap();
        assert_eq!(panics(), panics_before, "a dropped open's task panicked");
    }

    /// An open dropped part-way on a worker: the worker goes on, and opens
    /// the database again and takes a batch.
    #[cfg(all(
        feature = "async",
        feature = "transactional",
        feature = "indexed-db",
        target_feature = "atomics",
        target_feature = "bulk-memory",
        target_feature = "mutable-globals"
    ))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db_open_dropped_part_way_in_worker() {
        let worker = wasmt::task::spawn_pinned(|| async move {
            use keyvalue::{AsyncKVWriteTransaction, AsyncKeyValueDB, AsyncTransactionalKVDB};

            let name = "test_async_indexed_db_open_dropped_part_way_in_worker_db";
            let mut open = Box::pin(keyvalue::indexed_db::IndexedDB::open(name));
            assert!(futures::poll!(&mut open).is_pending());
            drop(open);

            let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
            let write = AsyncTransactionalKVDB::begin_write(&db).await.unwrap();
            write
                .batch_commit(vec![common::insert_op("table", "a", b"1")])
                .await
                .unwrap();
            assert_eq!(
                AsyncKeyValueDB::get(&db, "table", "a").await.unwrap(),
                Some(b"1".to_vec())
            );
            AsyncKeyValueDB::clear(&db).await.unwrap();
            db.closer().close().await;
        });
        within(worker.join())
            .await
            .expect("the worker went on")
            .unwrap();
    }

    /// A batch commit dropped once it has handed its batch to the database's
    /// task: the task applies the whole batch, and goes on.
    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db_batch_commit_dropped_part_way() {
        use keyvalue::{AsyncKVWriteTransaction, AsyncKeyValueDB, AsyncTransactionalKVDB};

        let name = "test_async_indexed_db_batch_commit_dropped_part_way_db";
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        AsyncKeyValueDB::insert(&db, "table", "a", b"1")
            .await
            .unwrap();

        let write = AsyncTransactionalKVDB::begin_write(&db).await.unwrap();
        let mut commit = write.batch_commit(vec![
            common::insert_op("table", "a", b"2"),
            common::insert_op("new", "b", b"3"),
        ]);
        assert!(futures::poll!(&mut commit).is_pending());
        drop(commit);

        assert_eq!(
            within(AsyncKeyValueDB::get(&db, "table", "a"))
                .await
                .expect("the read waited")
                .unwrap(),
            Some(b"2".to_vec())
        );
        assert_eq!(
            AsyncKeyValueDB::get(&db, "new", "b").await.unwrap(),
            Some(b"3".to_vec())
        );
        AsyncKeyValueDB::clear(&db).await.unwrap();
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

    /// `operation`, or `None` if it has not ended within five seconds. A local
    /// IndexedDB operation ends within milliseconds: the bound only turns a
    /// wait that would never end into a failure.
    #[cfg(all(feature = "async", feature = "indexed-db"))]
    async fn within<T>(operation: impl core::future::Future<Output = T>) -> Option<T> {
        use futures::FutureExt;

        futures::select! {
            output = operation.fuse() => Some(output),
            _ = wasmt::time::sleep(core::time::Duration::from_secs(5)).fuse() => None,
        }
    }

    /// The panics on any thread so far, counted from the first call on, and
    /// handled as before besides.
    ///
    /// A panic aborts on wasm, so a thread that has panicked, as one another
    /// test failed on, stays panicking and cannot set the hook: called first
    /// from such a thread, nothing is counted.
    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    fn panics() -> usize {
        use std::sync::atomic::{AtomicUsize, Ordering};

        static PANICS: AtomicUsize = AtomicUsize::new(0);
        static COUNTING: std::sync::Once = std::sync::Once::new();
        COUNTING.call_once(|| {
            if std::thread::panicking() {
                return;
            }
            let previous = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |info| {
                PANICS.fetch_add(1, Ordering::SeqCst);
                previous(info);
            }));
        });
        PANICS.load(Ordering::SeqCst)
    }

    #[cfg(all(feature = "async", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db_upgrade_does_not_wait_for_another_connection() {
        use keyvalue::AsyncKeyValueDB;

        let name = "test_async_indexed_db_upgrade_does_not_wait_for_another_connection_db";
        let first = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        AsyncKeyValueDB::insert(&first, "first", "a", b"1")
            .await
            .unwrap();

        // A table is a version of the database: creating one on a second
        // connection asks the first one to let the database change.
        let second = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        let created = within(AsyncKeyValueDB::insert(&second, "second", "b", b"2"))
            .await
            .expect("the table waited for the other connection");
        assert_eq!(created.unwrap(), None);

        // The first connection goes on, on the changed database.
        assert_eq!(
            AsyncKeyValueDB::get(&first, "second", "b").await.unwrap(),
            Some(b"2".to_vec())
        );
        assert_eq!(
            AsyncKeyValueDB::get(&first, "first", "a").await.unwrap(),
            Some(b"1".to_vec())
        );
        AsyncKeyValueDB::clear(&second).await.unwrap();
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_transactional_indexed_db_upgrade_does_not_wait_for_another_connection() {
        use keyvalue::{AsyncKVWriteTransaction, AsyncKeyValueDB, AsyncTransactionalKVDB};

        let name =
            "test_async_transactional_indexed_db_upgrade_does_not_wait_for_another_connection_db";
        let first = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        AsyncKeyValueDB::insert(&first, "first", "a", b"1")
            .await
            .unwrap();

        let second = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        let committed = within(async {
            let mut write = AsyncTransactionalKVDB::begin_write(&second).await?;
            AsyncKVWriteTransaction::insert(&mut write, "second", "b", b"2").await?;
            AsyncKVWriteTransaction::commit(write).await
        })
        .await
        .expect("the table waited for the other connection");
        committed.unwrap();

        assert_eq!(
            AsyncKeyValueDB::get(&first, "second", "b").await.unwrap(),
            Some(b"2".to_vec())
        );
        AsyncKeyValueDB::clear(&second).await.unwrap();
    }

    #[cfg(all(feature = "async", feature = "transactional", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_transactional_indexed_db_upgrade_does_not_wait_for_a_read_connection() {
        use keyvalue::{
            AsyncKVReadTransaction, AsyncKVWriteTransaction, AsyncKeyValueDB,
            AsyncTransactionalKVDB,
        };

        let name =
            "test_async_transactional_indexed_db_upgrade_does_not_wait_for_a_read_connection_db";
        let first = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        AsyncKeyValueDB::insert(&first, "first", "a", b"1")
            .await
            .unwrap();

        // A write transaction's read of a table the database lacks opens the
        // first connection again twice: to create the table for the read, then
        // to delete it.
        let mut write = AsyncTransactionalKVDB::begin_write(&first).await.unwrap();
        AsyncKVWriteTransaction::insert(&mut write, "staged", "s", b"3")
            .await
            .unwrap();
        assert_eq!(
            AsyncKVReadTransaction::get(&write, "staged", "s")
                .await
                .unwrap(),
            Some(b"3".to_vec())
        );
        AsyncKVWriteTransaction::abort(write).await.unwrap();

        let second = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        let created = within(AsyncKeyValueDB::insert(&second, "second", "b", b"2"))
            .await
            .expect("the table waited for the connection the read opened");
        assert_eq!(created.unwrap(), None);

        assert_eq!(
            AsyncKeyValueDB::get(&first, "second", "b").await.unwrap(),
            Some(b"2".to_vec())
        );
        AsyncKeyValueDB::clear(&second).await.unwrap();
    }

    #[cfg(all(feature = "async", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db_closed_from_elsewhere() {
        use keyvalue::AsyncKeyValueDB;

        let name = "test_async_indexed_db_closed_from_elsewhere_db";
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        AsyncKeyValueDB::insert(&db, "table", "a", b"1")
            .await
            .unwrap();
        let closer = db.closer();

        // A command sent before the close runs.
        let mut sent = Box::pin(AsyncKeyValueDB::get(&db, "table", "a"));
        assert!(futures::poll!(&mut sent).is_pending());
        closer.close().await;
        assert_eq!(sent.await.unwrap(), Some(b"1".to_vec()));

        // Then the task has ended: a later command fails at once.
        assert!(
            within(AsyncKeyValueDB::get(&db, "table", "a"))
                .await
                .expect("a command after the close waited")
                .is_err()
        );
        // Closing again changes nothing.
        closer.close().await;

        // And the connection is closed: the database opens and changes again,
        // though the handle is never dropped.
        std::mem::forget(db);
        let other = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        assert_eq!(
            AsyncKeyValueDB::get(&other, "table", "a").await.unwrap(),
            Some(b"1".to_vec())
        );
        within(AsyncKeyValueDB::insert(&other, "other", "b", b"2"))
            .await
            .expect("the table waited for the closed connection")
            .unwrap();
        AsyncKeyValueDB::clear(&other).await.unwrap();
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
        wasmt::task::spawn_pinned(|| async move {
            let name = "test_async_indexed_db_in_worker_db";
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
            db.closer().close().await;
        })
        .join()
        .await
        .unwrap();
    }

    #[cfg(all(feature = "async", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db_opens_without_a_worker() {
        use keyvalue::AsyncKeyValueDB;

        let spawned = wasmt::stats::workers().spawned;
        let name = "test_async_indexed_db_opens_without_a_worker_db";
        let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
        AsyncKeyValueDB::insert(&db, "table", "a", b"1")
            .await
            .unwrap();
        assert_eq!(wasmt::stats::workers().spawned, spawned);
        AsyncKeyValueDB::clear(&db).await.unwrap();
        db.closer().close().await;
    }

    #[cfg(all(
        feature = "async",
        feature = "indexed-db",
        target_feature = "atomics",
        target_feature = "bulk-memory",
        target_feature = "mutable-globals"
    ))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    async fn test_async_indexed_db_opened_in_a_worker_serves_other_threads() {
        use keyvalue::AsyncKeyValueDB;

        let (db_sender, db_receiver) = futures::channel::oneshot::channel();
        let (done_sender, done_receiver) = futures::channel::oneshot::channel::<()>();
        let worker = wasmt::task::spawn_pinned(move || async move {
            let name = "test_async_indexed_db_opened_in_a_worker_serves_other_threads_db";
            let db = keyvalue::indexed_db::IndexedDB::open(name).await.unwrap();
            db_sender.send(db).ok();
            // The worker, and the database's task with it, runs until told.
            done_receiver.await.ok();
        });
        let spawned = wasmt::stats::workers().spawned;
        let db = db_receiver.await.unwrap();
        // Opening the database spawned no worker.
        assert_eq!(wasmt::stats::workers().spawned, spawned);

        // This thread uses the database and closes it.
        common::test_async_db(&db).await;
        db.closer().close().await;
        assert!(AsyncKeyValueDB::get(&db, "table", "a").await.is_err());

        done_sender.send(()).unwrap();
        worker.join().await.unwrap();
    }

    #[cfg(all(feature = "async", feature = "indexed-db"))]
    #[wasm_bindgen_test::wasm_bindgen_test]
    fn test_indexed_db_handles_go_to_other_threads() {
        fn send_and_sync<T: Send + Sync>() {}

        send_and_sync::<keyvalue::indexed_db::IndexedDB>();
        send_and_sync::<keyvalue::indexed_db::IndexedDBCloser>();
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
