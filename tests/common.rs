//! Shared test helpers used by all backend integration tests.
//!
//! Each helper exercises the full contract of the corresponding trait
//! (`KeyValueDB`, `AsyncKeyValueDB`, `TransactionalKVDB`, etc.) including
//! edge cases, empty-value handling, multi-table operations, and cleanup.

use const_format::formatcp;

// ---------------------------------------------------------------------------
// Test fixtures
// ---------------------------------------------------------------------------

const TEST_PREFIX: &str = "prefix";
const TEST_DATA: [(&str, &str, &[u8]); 4] = [
    ("table1", "key", "value".as_bytes()),
    ("table1", formatcp!("{}1", TEST_PREFIX), "value1".as_bytes()),
    ("table1", formatcp!("{}2", TEST_PREFIX), "value2".as_bytes()),
    ("table2", "key", "value".as_bytes()),
];

// ---------------------------------------------------------------------------
// KeyValueDB (sync)
// ---------------------------------------------------------------------------

/// Exhaustive test of the [`keyvalue::KeyValueDB`] contract.
///
/// Covers: empty-state queries, insert, get, overwrite, empty-value insert,
/// remove, prefix iteration, full iteration, keys/values helpers,
/// contains_key, contains_table, table_names, delete_table, clear,
/// and multi-table operations.
pub fn test_db<D: keyvalue::KeyValueDB>(db: &D) {
    let (table1, key, value) = TEST_DATA[0];

    // --- initial empty state -----------------------------------------------
    assert!(db.get(table1, key).unwrap().is_none());
    assert!(db.iter_from_prefix(table1, key).unwrap().is_empty());
    assert!(db.iter(table1).unwrap().is_empty());
    assert!(db.remove(table1, key).unwrap().is_none());
    assert!(!db.contains_key(table1, key).unwrap());
    assert!(db.table_names().unwrap().is_empty());
    assert!(db.keys(table1).unwrap().is_empty());
    assert!(db.values(table1).unwrap().is_empty());
    assert!(db.delete_table(table1).is_ok());
    assert!(db.clear().is_ok());
    assert!(!db.contains_table(table1).unwrap());

    // --- basic insert / get / overwrite / remove ---------------------------
    assert!(db.insert(table1, key, value).unwrap().is_none());
    assert_eq!(db.get(table1, key).unwrap(), Some(value.to_vec()));
    assert!(db.contains_table(table1).unwrap());

    assert_eq!(db.insert(table1, key, value).unwrap(), Some(value.to_vec()));
    assert_eq!(db.get(table1, key).unwrap(), Some(value.to_vec()));

    // overwrite with empty value
    assert!(db.insert(table1, key, &[]).unwrap().is_some());
    assert_eq!(db.get(table1, key).unwrap(), Some(vec![]));

    assert!(db.remove(table1, key).unwrap().is_some());
    assert!(db.get(table1, key).unwrap().is_none());

    // --- prefix iteration & multi-key --------------------------------------
    let prefix = TEST_PREFIX;
    let (_, key1, value1) = TEST_DATA[1];
    let (table1, key2, value2) = TEST_DATA[2];

    assert_eq!(db.get(table1, key1).unwrap(), None);
    assert_eq!(db.get(table1, key2).unwrap(), None);

    assert!(db.insert(table1, key1, value1).unwrap().is_none());
    assert!(db.insert(table1, key2, value2).unwrap().is_none());

    let iter = db.iter_from_prefix(table1, prefix).unwrap();
    assert_eq!(iter.len(), 2);
    assert!(iter.contains(&(key1.to_string(), value1.to_vec())));
    assert!(iter.contains(&(key2.to_string(), value2.to_vec())));

    let iter = db.iter(table1).unwrap();
    assert_eq!(iter.len(), 2);
    assert!(iter.contains(&(key1.to_string(), value1.to_vec())));
    assert!(iter.contains(&(key2.to_string(), value2.to_vec())));

    let keys = db.keys(table1).unwrap();
    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&key1.to_string()));
    assert!(keys.contains(&key2.to_string()));

    let values = db.values(table1).unwrap();
    assert_eq!(values.len(), 2);
    assert!(values.contains(&value1.to_vec()));
    assert!(values.contains(&value2.to_vec()));

    assert!(db.contains_key(table1, key1).unwrap());
    assert!(db.contains_key(table1, key2).unwrap());
    assert!(!db.contains_key(table1, "non-existent").unwrap());
    assert_eq!(db.table_names().unwrap(), vec![table1.to_string()]);

    // --- second table ------------------------------------------------------
    let (table2, key, value) = TEST_DATA[3];

    assert!(db.insert(table2, key, value).unwrap().is_none());
    assert_eq!(db.get(table2, key).unwrap(), Some(value.to_vec()));
    assert_eq!(db.insert(table2, key, value).unwrap(), Some(value.to_vec()));

    // --- delete_table ------------------------------------------------------
    assert!(db.delete_table(table1).is_ok());
    assert!(db.get(table1, key1).unwrap().is_none());
    assert!(db.get(table1, key2).unwrap().is_none());
    assert!(db.iter_from_prefix(table1, prefix).unwrap().is_empty());
    assert!(db.iter(table1).unwrap().is_empty());
    assert!(db.keys(table1).unwrap().is_empty());
    assert!(db.values(table1).unwrap().is_empty());
    assert!(!db.contains_key(table1, key1).unwrap());
    assert!(!db.contains_key(table1, key2).unwrap());
    assert!(!db.contains_key(table1, "non-existent").unwrap());
    assert_eq!(db.get(table2, key).unwrap(), Some(value.to_vec()));
    assert_eq!(db.table_names().unwrap(), vec![table2.to_string()]);

    // --- clear -------------------------------------------------------------
    assert!(db.clear().is_ok());
    assert!(db.get(table2, key).unwrap().is_none());
    assert!(db.iter_from_prefix(table1, prefix).unwrap().is_empty());
    assert!(db.iter(table2).unwrap().is_empty());
    assert!(db.keys(table1).unwrap().is_empty());
    assert!(db.values(table1).unwrap().is_empty());
    assert!(!db.contains_key(table1, key1).unwrap());
    assert!(!db.contains_key(table1, key2).unwrap());
    assert!(!db.contains_key(table1, "non-existent").unwrap());
    assert!(db.table_names().unwrap().is_empty());
}

/// Edge-case tests for [`keyvalue::KeyValueDB`].
///
/// Covers: empty-string keys, large values, special characters in keys,
/// non-existent table operations, idempotent clear/delete, and re-insert
/// after delete.
pub fn test_db_edge_cases<D: keyvalue::KeyValueDB>(db: &D) {
    // --- large value -------------------------------------------------------
    let large = vec![0xAB_u8; 64 * 1024]; // 64 KiB
    assert!(db.insert("edge", "big", &large).unwrap().is_none());
    assert_eq!(db.get("edge", "big").unwrap(), Some(large.clone()));

    // --- special characters in keys ----------------------------------------
    let specials = [
        "key with spaces",
        "key\twith\ttabs",
        "ключ_utf8",
        "emoji_🔑",
    ];
    for s in &specials {
        assert!(db.insert("edge", s, b"v").unwrap().is_none());
        assert_eq!(db.get("edge", s).unwrap(), Some(b"v".to_vec()));
    }

    // --- operations on non-existent table ----------------------------------
    assert!(db.get("no_such_table", "k").unwrap().is_none());
    assert!(db.remove("no_such_table", "k").unwrap().is_none());
    assert!(db.iter("no_such_table").unwrap().is_empty());
    assert!(db.keys("no_such_table").unwrap().is_empty());
    assert!(db.values("no_such_table").unwrap().is_empty());
    assert!(!db.contains_table("no_such_table").unwrap());

    // --- idempotent clear/delete -------------------------------------------
    assert!(db.clear().is_ok());
    assert!(db.clear().is_ok()); // second clear on empty DB
    assert!(db.delete_table("no_such_table").is_ok()); // delete non-existent table

    // --- re-insert after delete_table --------------------------------------
    db.insert("table_x", "k1", b"a").unwrap();
    db.delete_table("table_x").unwrap();
    assert!(db.get("table_x", "k1").unwrap().is_none());
    db.insert("table_x", "k1", b"b").unwrap();
    assert_eq!(db.get("table_x", "k1").unwrap(), Some(b"b".to_vec()));

    // clean up
    db.clear().unwrap();
}

// ---------------------------------------------------------------------------
// AsyncKeyValueDB
// ---------------------------------------------------------------------------

#[cfg(feature = "async")]
pub async fn test_async_db<D: keyvalue::AsyncKeyValueDB>(db: &D) {
    let (table1, key, value) = TEST_DATA[0];

    // empty state
    assert!(db.get(table1, key).await.unwrap().is_none());
    assert!(db.iter_from_prefix(table1, key).await.unwrap().is_empty());
    assert!(db.iter(table1).await.unwrap().is_empty());
    assert!(db.remove(table1, key).await.unwrap().is_none());
    assert!(!db.contains_key(table1, key).await.unwrap());
    assert!(db.table_names().await.unwrap().is_empty());
    assert!(db.keys(table1).await.unwrap().is_empty());
    assert!(db.values(table1).await.unwrap().is_empty());
    assert!(db.delete_table(table1).await.is_ok());
    assert!(db.clear().await.is_ok());
    assert!(!db.contains_table(table1).await.unwrap());

    // insert / get / overwrite
    assert!(db.insert(table1, key, value).await.unwrap().is_none());
    assert_eq!(db.get(table1, key).await.unwrap(), Some(value.to_vec()));
    assert!(db.contains_table(table1).await.unwrap());

    assert_eq!(
        db.insert(table1, key, value).await.unwrap(),
        Some(value.to_vec())
    );
    assert_eq!(db.get(table1, key).await.unwrap(), Some(value.to_vec()));

    // empty value
    assert!(db.insert(table1, key, &[]).await.unwrap().is_some());
    assert_eq!(db.get(table1, key).await.unwrap(), Some(vec![]));

    assert!(db.remove(table1, key).await.unwrap().is_some());
    assert!(db.get(table1, key).await.unwrap().is_none());

    // prefix / multi-key
    let prefix = TEST_PREFIX;
    let (_, key1, value1) = TEST_DATA[1];
    let (table1, key2, value2) = TEST_DATA[2];

    assert_eq!(db.get(table1, key1).await.unwrap(), None);
    assert_eq!(db.get(table1, key2).await.unwrap(), None);

    assert!(db.insert(table1, key1, value1).await.unwrap().is_none());
    assert!(db.insert(table1, key2, value2).await.unwrap().is_none());

    let iter = db.iter_from_prefix(table1, prefix).await.unwrap();
    assert_eq!(iter.len(), 2);
    assert!(iter.contains(&(key1.to_string(), value1.to_vec())));
    assert!(iter.contains(&(key2.to_string(), value2.to_vec())));

    let iter = db.iter(table1).await.unwrap();
    assert_eq!(iter.len(), 2);
    assert!(iter.contains(&(key1.to_string(), value1.to_vec())));
    assert!(iter.contains(&(key2.to_string(), value2.to_vec())));

    let keys = db.keys(table1).await.unwrap();
    assert_eq!(keys.len(), 2);
    assert!(keys.contains(&key1.to_string()));
    assert!(keys.contains(&key2.to_string()));

    let values = db.values(table1).await.unwrap();
    assert_eq!(values.len(), 2);
    assert!(values.contains(&value1.to_vec()));
    assert!(values.contains(&value2.to_vec()));

    assert!(db.contains_key(table1, key1).await.unwrap());
    assert!(db.contains_key(table1, key2).await.unwrap());
    assert!(!db.contains_key(table1, "non-existent").await.unwrap());
    assert_eq!(db.table_names().await.unwrap(), vec![table1.to_string()]);

    // second table
    let (table2, key, value) = TEST_DATA[3];

    assert!(db.insert(table2, key, value).await.unwrap().is_none());
    assert_eq!(db.get(table2, key).await.unwrap(), Some(value.to_vec()));
    assert_eq!(
        db.insert(table2, key, value).await.unwrap(),
        Some(value.to_vec())
    );

    // delete_table
    assert!(db.delete_table(table1).await.is_ok());
    assert!(db.get(table1, key1).await.unwrap().is_none());
    assert!(db.get(table1, key2).await.unwrap().is_none());
    assert!(
        db.iter_from_prefix(table1, prefix)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(db.iter(table1).await.unwrap().is_empty());
    assert!(db.keys(table1).await.unwrap().is_empty());
    assert!(db.values(table1).await.unwrap().is_empty());
    assert!(!db.contains_key(table1, key1).await.unwrap());
    assert!(!db.contains_key(table1, key2).await.unwrap());
    assert!(!db.contains_key(table1, "non-existent").await.unwrap());
    assert_eq!(db.get(table2, key).await.unwrap(), Some(value.to_vec()));
    assert_eq!(db.table_names().await.unwrap(), vec![table2.to_string()]);

    // clear
    assert!(db.clear().await.is_ok());
    assert!(db.get(table2, key).await.unwrap().is_none());
    assert!(
        db.iter_from_prefix(table1, prefix)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(db.iter(table2).await.unwrap().is_empty());
    assert!(db.keys(table1).await.unwrap().is_empty());
    assert!(db.values(table1).await.unwrap().is_empty());
    assert!(!db.contains_key(table1, key1).await.unwrap());
    assert!(!db.contains_key(table1, key2).await.unwrap());
    assert!(!db.contains_key(table1, "non-existent").await.unwrap());
    assert!(db.table_names().await.unwrap().is_empty());
}

/// Async edge-case tests.
#[cfg(feature = "async")]
pub async fn test_async_db_edge_cases<D: keyvalue::AsyncKeyValueDB>(db: &D) {
    // large value
    let large = vec![0xCD_u8; 64 * 1024];
    assert!(db.insert("edge", "big", &large).await.unwrap().is_none());
    assert_eq!(db.get("edge", "big").await.unwrap(), Some(large));

    // special chars
    for s in &["spaced key", "tab\there", "utf8_ü", "emoji_🔐"] {
        assert!(db.insert("edge", s, b"v").await.unwrap().is_none());
        assert_eq!(db.get("edge", s).await.unwrap(), Some(b"v".to_vec()));
    }

    // non-existent table
    assert!(db.get("nope", "k").await.unwrap().is_none());
    assert!(db.remove("nope", "k").await.unwrap().is_none());
    assert!(db.iter("nope").await.unwrap().is_empty());
    assert!(!db.contains_table("nope").await.unwrap());

    // idempotent clear
    db.clear().await.unwrap();
    db.clear().await.unwrap();

    // re-insert after delete
    db.insert("tbl", "k", b"a").await.unwrap();
    db.delete_table("tbl").await.unwrap();
    assert!(db.get("tbl", "k").await.unwrap().is_none());
    db.insert("tbl", "k", b"b").await.unwrap();
    assert_eq!(db.get("tbl", "k").await.unwrap(), Some(b"b".to_vec()));

    db.clear().await.unwrap();
}

// ---------------------------------------------------------------------------
// VersionedKeyValueDB (sync)
// ---------------------------------------------------------------------------

#[cfg(feature = "versioned")]
pub fn test_versioned_db<D: keyvalue::VersionedKeyValueDB>(db: &D) {
    use keyvalue::VersionedObject;

    let (table1, key, value) = TEST_DATA[0];

    // empty state
    assert!(db.get(table1, key).unwrap().is_none());
    assert!(db.iter_from_prefix(table1, key).unwrap().is_empty());
    assert!(db.iter(table1).unwrap().is_empty());
    assert!(db.remove(table1, key).unwrap().is_none());
    assert!(!db.contains_key(table1, key).unwrap());
    assert!(db.table_names().unwrap().is_empty());
    assert!(db.keys(table1).unwrap().is_empty());
    assert!(db.values(table1).unwrap().is_empty());

    // insert with explicit version
    assert!(db.insert(table1, key, Some(value), 1).unwrap().is_none());
    assert_eq!(
        db.get(table1, key).unwrap(),
        Some(VersionedObject {
            value: Some(value.to_vec()),
            version: 1,
        })
    );

    // overwrite bumps version
    assert_eq!(
        db.insert(table1, key, Some(value), 2).unwrap(),
        Some(VersionedObject {
            value: Some(value.to_vec()),
            version: 1,
        })
    );
    assert_eq!(
        db.get(table1, key).unwrap(),
        Some(VersionedObject {
            value: Some(value.to_vec()),
            version: 2,
        })
    );

    // update (auto-increment) to tombstone
    assert!(db.update(table1, key, None).unwrap().is_some());
    assert_eq!(
        db.get(table1, key).unwrap(),
        Some(VersionedObject {
            value: None,
            version: 3,
        })
    );

    // prefix/multi-key
    let prefix = TEST_PREFIX;
    let (_, key1, value1) = TEST_DATA[1];
    let (table1, key2, value2) = TEST_DATA[2];
    assert_eq!(db.get(table1, key1).unwrap(), None);
    assert_eq!(db.get(table1, key2).unwrap(), None);
    assert!(db.update(table1, key1, Some(value1)).unwrap().is_none());
    assert!(
        db.insert(table1, key2, Some(value2), 100)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        db.get(table1, key1).unwrap(),
        Some(VersionedObject {
            value: Some(value1.to_vec()),
            version: 1,
        })
    );
    assert_eq!(
        db.get(table1, key2).unwrap(),
        Some(VersionedObject {
            value: Some(value2.to_vec()),
            version: 100,
        })
    );

    // update existing: version goes from 100 → 101
    assert!(db.update(table1, key2, Some(value2)).unwrap().is_some());
    let iter = db.iter_from_prefix(table1, prefix).unwrap();
    assert_eq!(iter.len(), 2);
    assert!(iter.contains(&(
        key1.to_string(),
        VersionedObject {
            value: Some(value1.to_vec()),
            version: 1,
        }
    )));
    assert!(iter.contains(&(
        key2.to_string(),
        VersionedObject {
            value: Some(value2.to_vec()),
            version: 101,
        }
    )));

    // full iter includes the tombstone
    let iter = db.iter(table1).unwrap();
    assert_eq!(iter.len(), 3);
    assert!(iter.contains(&(
        key.to_string(),
        VersionedObject {
            value: None,
            version: 3,
        }
    )));

    let keys = db.keys(table1).unwrap();
    assert_eq!(keys.len(), 3);
    let values = db.values(table1).unwrap();
    assert_eq!(values.len(), 3);

    assert!(db.contains_key(table1, key).unwrap());
    assert!(db.contains_key(table1, key1).unwrap());
    assert!(db.contains_key(table1, key2).unwrap());
    assert!(!db.contains_key(table1, "non-existent").unwrap());
    assert_eq!(db.table_names().unwrap(), vec![table1.to_string()]);

    // second table
    let (table2, key, value) = TEST_DATA[3];
    assert!(db.insert(table2, key, Some(value), 1).unwrap().is_none());
    assert_eq!(
        db.insert(table2, key, Some(value), 2).unwrap(),
        Some(VersionedObject {
            value: Some(value.to_vec()),
            version: 1,
        })
    );

    // prune delete
    assert!(db.delete_table(table1, true).is_ok());
    assert!(db.get(table1, key1).unwrap().is_none());
    assert!(db.get(table1, key2).unwrap().is_none());
    assert!(db.iter(table1).unwrap().is_empty());
    assert_eq!(db.table_names().unwrap(), vec![table2.to_string()]);

    assert!(db.clear(true).is_ok());
    assert!(db.table_names().unwrap().is_empty());
}

/// Tests versioned soft-delete (prune=false) where entries become tombstones.
#[cfg(feature = "versioned")]
pub fn test_versioned_soft_delete<D: keyvalue::VersionedKeyValueDB>(db: &D) {
    db.insert("t", "a", Some(b"hello"), 1).unwrap();
    db.insert("t", "b", Some(b"world"), 1).unwrap();

    // soft-delete the table (prune=false): entries become tombstones
    db.delete_table("t", false).unwrap();

    // entries still exist but with None value and version incremented
    let a = db.get("t", "a").unwrap().unwrap();
    assert_eq!(a.value, None);
    assert_eq!(a.version, 2);

    let b = db.get("t", "b").unwrap().unwrap();
    assert_eq!(b.value, None);
    assert_eq!(b.version, 2);

    // table still shows up
    assert!(db.contains_table("t").unwrap());

    // soft-clear: sets all entries to tombstones, version incremented again
    db.clear(false).unwrap();
    let a = db.get("t", "a").unwrap().unwrap();
    assert_eq!(a.value, None);
    assert_eq!(a.version, 3);

    // prune clear
    db.clear(true).unwrap();
    assert!(db.get("t", "a").unwrap().is_none());
    assert!(db.table_names().unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// AsyncVersionedKeyValueDB
// ---------------------------------------------------------------------------

#[cfg(all(feature = "async", feature = "versioned"))]
pub async fn test_async_versioned_db<D: keyvalue::AsyncVersionedKeyValueDB>(db: &D) {
    use keyvalue::VersionedObject;

    let (table1, key, value) = TEST_DATA[0];

    assert!(db.get(table1, key).await.unwrap().is_none());
    assert!(db.iter_from_prefix(table1, key).await.unwrap().is_empty());
    assert!(db.iter(table1).await.unwrap().is_empty());
    assert!(db.remove(table1, key).await.unwrap().is_none());
    assert!(!db.contains_key(table1, key).await.unwrap());
    assert!(db.table_names().await.unwrap().is_empty());
    assert!(db.keys(table1).await.unwrap().is_empty());
    assert!(db.values(table1).await.unwrap().is_empty());

    assert!(
        db.insert(table1, key, Some(value), 1)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        db.get(table1, key).await.unwrap(),
        Some(VersionedObject {
            value: Some(value.to_vec()),
            version: 1,
        })
    );
    assert_eq!(
        db.insert(table1, key, Some(value), 2).await.unwrap(),
        Some(VersionedObject {
            value: Some(value.to_vec()),
            version: 1,
        })
    );
    assert_eq!(
        db.get(table1, key).await.unwrap(),
        Some(VersionedObject {
            value: Some(value.to_vec()),
            version: 2,
        })
    );
    assert!(db.update(table1, key, None).await.unwrap().is_some());
    assert_eq!(
        db.get(table1, key).await.unwrap(),
        Some(VersionedObject {
            value: None,
            version: 3,
        })
    );

    let prefix = TEST_PREFIX;
    let (_, key1, value1) = TEST_DATA[1];
    let (table1, key2, value2) = TEST_DATA[2];
    assert_eq!(db.get(table1, key1).await.unwrap(), None);
    assert_eq!(db.get(table1, key2).await.unwrap(), None);
    assert!(
        db.update(table1, key1, Some(value1))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        db.insert(table1, key2, Some(value2), 100)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        db.update(table1, key2, Some(value2))
            .await
            .unwrap()
            .is_some()
    );
    let iter = db.iter_from_prefix(table1, prefix).await.unwrap();
    assert_eq!(iter.len(), 2);
    assert!(iter.contains(&(
        key1.to_string(),
        VersionedObject {
            value: Some(value1.to_vec()),
            version: 1,
        }
    )));
    assert!(iter.contains(&(
        key2.to_string(),
        VersionedObject {
            value: Some(value2.to_vec()),
            version: 101,
        }
    )));
    let iter = db.iter(table1).await.unwrap();
    assert_eq!(iter.len(), 3);

    let keys = db.keys(table1).await.unwrap();
    assert_eq!(keys.len(), 3);
    let values = db.values(table1).await.unwrap();
    assert_eq!(values.len(), 3);

    assert!(db.contains_key(table1, key).await.unwrap());
    assert!(db.contains_key(table1, key1).await.unwrap());
    assert!(db.contains_key(table1, key2).await.unwrap());
    assert!(!db.contains_key(table1, "non-existent").await.unwrap());
    assert_eq!(db.table_names().await.unwrap(), vec![table1.to_string()]);

    let (table2, key, value) = TEST_DATA[3];
    assert!(
        db.insert(table2, key, Some(value), 1)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        db.insert(table2, key, Some(value), 2).await.unwrap(),
        Some(VersionedObject {
            value: Some(value.to_vec()),
            version: 1,
        })
    );

    assert!(db.delete_table(table1, true).await.is_ok());
    assert!(db.get(table1, key1).await.unwrap().is_none());
    assert!(db.iter(table1).await.unwrap().is_empty());
    assert_eq!(db.table_names().await.unwrap(), vec![table2.to_string()]);

    assert!(db.clear(true).await.is_ok());
    assert!(db.table_names().await.unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// TransactionalKVDB (sync)
// ---------------------------------------------------------------------------

#[cfg(feature = "transactional")]
pub fn test_transactional_db<D: keyvalue::TransactionalKVDB>(db: &D) {
    use keyvalue::{KVReadTransaction, KVWriteTransaction};

    let (table1, key, value) = TEST_DATA[0];

    // empty read
    {
        let read = db.begin_read().unwrap();
        assert!(read.get(table1, key).unwrap().is_none());
        assert!(read.iter_from_prefix(table1, key).unwrap().is_empty());
        assert!(read.iter(table1).unwrap().is_empty());
        assert!(!read.contains_key(table1, key).unwrap());
        assert!(read.table_names().unwrap().is_empty());
        assert!(read.keys(table1).unwrap().is_empty());
        assert!(read.values(table1).unwrap().is_empty());
    }

    // empty write + commit
    let mut write = db.begin_write().unwrap();
    assert!(write.get(table1, key).unwrap().is_none());
    assert!(write.iter_from_prefix(table1, key).unwrap().is_empty());
    assert!(write.iter(table1).unwrap().is_empty());
    assert!(write.remove(table1, key).unwrap().is_none());
    assert!(!write.contains_key(table1, key).unwrap());
    assert!(write.table_names().unwrap().is_empty());
    assert!(write.keys(table1).unwrap().is_empty());
    assert!(write.values(table1).unwrap().is_empty());
    assert!(write.delete_table(table1).is_ok());
    assert!(write.clear().is_ok());
    assert!(write.commit().is_ok());

    // still empty
    {
        let read = db.begin_read().unwrap();
        assert!(read.get(table1, key).unwrap().is_none());
        assert!(read.table_names().unwrap().is_empty());
    }

    // insert and commit
    let mut write = db.begin_write().unwrap();
    assert!(write.insert(table1, key, value).unwrap().is_none());
    assert_eq!(write.get(table1, key).unwrap(), Some(value.to_vec()));
    assert_eq!(
        write.insert(table1, key, value).unwrap(),
        Some(value.to_vec())
    );
    assert_eq!(write.get(table1, key).unwrap(), Some(value.to_vec()));
    write.commit().unwrap();

    {
        let read = db.begin_read().unwrap();
        assert_eq!(read.get(table1, key).unwrap(), Some(value.to_vec()));
    }

    // overwrite with empty value
    let mut write = db.begin_write().unwrap();
    assert!(write.insert(table1, key, &[]).unwrap().is_some());
    assert_eq!(write.get(table1, key).unwrap(), Some(vec![]));
    write.commit().unwrap();

    {
        let read = db.begin_read().unwrap();
        assert_eq!(read.get(table1, key).unwrap(), Some(vec![]));
    }

    // remove
    let mut write = db.begin_write().unwrap();
    assert!(write.remove(table1, key).unwrap().is_some());
    assert!(write.get(table1, key).unwrap().is_none());
    write.commit().unwrap();

    {
        let read = db.begin_read().unwrap();
        assert!(read.get(table1, key).unwrap().is_none());
    }

    // multi-key + prefix iteration
    let prefix = TEST_PREFIX;
    let (_, key1, value1) = TEST_DATA[1];
    let (table1, key2, value2) = TEST_DATA[2];

    let mut write = db.begin_write().unwrap();
    assert_eq!(write.get(table1, key1).unwrap(), None);
    assert_eq!(write.get(table1, key2).unwrap(), None);
    assert!(write.insert(table1, key1, value1).unwrap().is_none());
    assert!(write.insert(table1, key2, value2).unwrap().is_none());
    write.commit().unwrap();

    {
        let read = db.begin_read().unwrap();
        let iter = read.iter_from_prefix(table1, prefix).unwrap();
        assert_eq!(iter.len(), 2);
        assert!(iter.contains(&(key1.to_string(), value1.to_vec())));
        assert!(iter.contains(&(key2.to_string(), value2.to_vec())));

        let iter = read.iter(table1).unwrap();
        assert_eq!(iter.len(), 2);

        let keys = read.keys(table1).unwrap();
        assert_eq!(keys.len(), 2);

        let values = read.values(table1).unwrap();
        assert_eq!(values.len(), 2);

        assert!(read.contains_key(table1, key1).unwrap());
        assert!(read.contains_key(table1, key2).unwrap());
        assert!(!read.contains_key(table1, "non-existent").unwrap());
        assert_eq!(read.table_names().unwrap(), vec![table1.to_string()]);
    }

    // second table
    let (table2, key, value) = TEST_DATA[3];

    let mut write = db.begin_write().unwrap();
    assert!(write.insert(table2, key, value).unwrap().is_none());
    assert_eq!(write.get(table2, key).unwrap(), Some(value.to_vec()));
    assert_eq!(
        write.insert(table2, key, value).unwrap(),
        Some(value.to_vec())
    );
    write.commit().unwrap();

    // delete_table within write tx
    let mut write = db.begin_write().unwrap();
    assert!(write.delete_table(table1).is_ok());
    assert!(write.get(table1, key1).unwrap().is_none());
    assert!(write.get(table1, key2).unwrap().is_none());
    assert!(write.iter_from_prefix(table1, prefix).unwrap().is_empty());
    assert!(write.iter(table1).unwrap().is_empty());
    assert!(write.keys(table1).unwrap().is_empty());
    assert!(write.values(table1).unwrap().is_empty());
    assert!(!write.contains_key(table1, key1).unwrap());
    assert_eq!(write.get(table2, key).unwrap(), Some(value.to_vec()));
    assert_eq!(write.table_names().unwrap(), vec![table2.to_string()]);
    write.commit().unwrap();

    {
        let read = db.begin_read().unwrap();
        assert!(read.get(table1, key1).unwrap().is_none());
        assert_eq!(read.get(table2, key).unwrap(), Some(value.to_vec()));
        assert_eq!(read.table_names().unwrap(), vec![table2.to_string()]);
    }

    // clear within write tx
    let mut write = db.begin_write().unwrap();
    assert!(write.clear().is_ok());
    assert!(write.get(table2, key).unwrap().is_none());
    assert!(write.table_names().unwrap().is_empty());
    write.commit().unwrap();

    {
        let read = db.begin_read().unwrap();
        assert!(read.table_names().unwrap().is_empty());
    }

    // abort discards changes
    let mut write = db.begin_write().unwrap();
    assert!(write.insert(table1, key1, value1).unwrap().is_none());
    assert!(write.insert(table1, key2, value2).unwrap().is_none());
    assert!(write.insert(table2, key, value).unwrap().is_none());
    write.abort().unwrap();

    let read = db.begin_read().unwrap();
    assert!(read.get(table1, key1).unwrap().is_none());
    assert!(read.get(table1, key2).unwrap().is_none());
    assert!(read.get(table2, key).unwrap().is_none());
    assert!(read.iter_from_prefix(table1, prefix).unwrap().is_empty());
}

/// Tests RYOW (read-your-own-writes) within a write transaction.
#[cfg(feature = "transactional")]
pub fn test_transactional_ryow<D: keyvalue::TransactionalKVDB>(db: &D) {
    use keyvalue::{KVReadTransaction, KVWriteTransaction};

    // Write, read back before commit, then commit and verify via read tx
    let mut write = db.begin_write().unwrap();
    write.insert("ryow", "k1", b"v1").unwrap();
    write.insert("ryow", "k2", b"v2").unwrap();

    // within the same write tx we should see the data
    assert_eq!(write.get("ryow", "k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(write.get("ryow", "k2").unwrap(), Some(b"v2".to_vec()));
    assert!(write.contains_key("ryow", "k1").unwrap());
    assert!(write.contains_table("ryow").unwrap());

    let keys = write.keys("ryow").unwrap();
    assert_eq!(keys.len(), 2);

    // remove within tx
    write.remove("ryow", "k2").unwrap();
    assert!(write.get("ryow", "k2").unwrap().is_none());
    assert_eq!(write.keys("ryow").unwrap().len(), 1);

    write.commit().unwrap();

    // verify
    let read = db.begin_read().unwrap();
    assert_eq!(read.get("ryow", "k1").unwrap(), Some(b"v1".to_vec()));
    assert!(read.get("ryow", "k2").unwrap().is_none());

    // clean up
    let mut w = db.begin_write().unwrap();
    w.clear().unwrap();
    w.commit().unwrap();
}

/// Read-your-own-writes (RYOW) for prefix scans within a write tx.
///
/// Exercises the pattern:
///   1. seed a base key under a shared prefix and commit;
///   2. open a new write tx and overwrite the seeded key;
///   3. `iter_from_prefix` must return the freshly-overwritten value, not
///      the pre-tx snapshot value;
///   4. inserting a fresh key under the same prefix must show up in the
///      next prefix scan;
///   5. removing a key inserted on disk must hide it from the prefix scan;
///   6. keys outside the prefix must not leak into the result.
///
/// Some backends do not override `iter_from_prefix` on their write tx and
/// rely on the trait default, which routes through `iter` — this test
/// catches accidental regressions where pending writes are skipped on
/// that path.
#[cfg(feature = "transactional")]
pub fn test_transactional_ryow_iter_from_prefix<D: keyvalue::TransactionalKVDB>(db: &D) {
    use keyvalue::{KVReadTransaction, KVWriteTransaction};

    // Seed a base entry so the prefix scan has something pre-existing.
    {
        let mut w = db.begin_write().unwrap();
        w.insert("ryow_prefix", "grp_a/k1", b"v0_k1").unwrap();
        w.commit().unwrap();
    }

    let mut write = db.begin_write().unwrap();

    // ── Case 1: overwrite an existing key, then scan by prefix ──
    write.insert("ryow_prefix", "grp_a/k1", b"v1_k1").unwrap();
    let entries = write
        .iter_from_prefix("ryow_prefix", "grp_a/")
        .unwrap()
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    assert_eq!(
        entries.get("grp_a/k1").map(|v| v.as_slice()),
        Some(b"v1_k1".as_slice()),
        "RYOW: prefix scan must return the freshly-overwritten value, \
         not the snapshot value from before the write"
    );
    assert_eq!(
        entries.len(),
        1,
        "RYOW: prefix scan must NOT also return the stale snapshot value"
    );

    // ── Case 2: insert a fresh key under the same prefix, then scan ──
    write.insert("ryow_prefix", "grp_a/k2", b"v1_k2").unwrap();
    let entries = write
        .iter_from_prefix("ryow_prefix", "grp_a/")
        .unwrap()
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    assert_eq!(
        entries.len(),
        2,
        "RYOW: prefix scan must include the freshly-inserted key"
    );
    assert_eq!(
        entries.get("grp_a/k1").map(|v| v.as_slice()),
        Some(b"v1_k1".as_slice())
    );
    assert_eq!(
        entries.get("grp_a/k2").map(|v| v.as_slice()),
        Some(b"v1_k2".as_slice())
    );

    // ── Case 3: remove an entry that was already on disk, then scan ──
    write.remove("ryow_prefix", "grp_a/k1").unwrap();
    let entries = write
        .iter_from_prefix("ryow_prefix", "grp_a/")
        .unwrap()
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    assert!(
        !entries.contains_key("grp_a/k1"),
        "RYOW: prefix scan must hide a key removed in the same tx"
    );
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries.get("grp_a/k2").map(|v| v.as_slice()),
        Some(b"v1_k2".as_slice())
    );

    // ── Case 4: keys outside the prefix must not leak in ──
    write.insert("ryow_prefix", "grp_b/k1", b"v1_b_k1").unwrap();
    let only_a = write.iter_from_prefix("ryow_prefix", "grp_a/").unwrap();
    assert!(only_a.iter().all(|(k, _)| k.starts_with("grp_a/")));

    write.commit().unwrap();

    // Cleanup
    let mut w = db.begin_write().unwrap();
    w.clear().unwrap();
    w.commit().unwrap();
}

/// Exhaustive RYOW audit: every read method on `KVReadTransaction` must
/// reflect uncommitted writes/removes/deletes from the same write tx.
///
/// Covers the full read surface — `get`, `iter`, `iter_from_prefix`,
/// `iter_range` (full + prefix-restricted), `iter_paginated`,
/// `iter_from_prefix_paginated`, `keys`, `values`, `contains_key`,
/// `contains_table`, `table_names` — under three independent scenarios:
///   (a) overwrite of a pre-existing key — read must return the new value;
///   (b) fresh insert (new key, possibly new table) — read must include it;
///   (c) remove of a pre-existing key — read must hide it.
///
/// Also exercises `delete_table` followed by re-insertion within the same
/// tx to catch backends that treat tables as physical entities and may
/// fail to recreate them transactionally.
#[cfg(feature = "transactional")]
pub fn test_transactional_ryow_all_methods<D: keyvalue::TransactionalKVDB>(db: &D) {
    use keyvalue::{Direction, KVReadTransaction, KVWriteTransaction, KeyRange};

    {
        let mut w = db.begin_write().unwrap();
        w.insert("ryow_all", "k_overwrite", b"v0_overwrite")
            .unwrap();
        w.insert("ryow_all", "k_remove", b"v0_remove").unwrap();
        w.commit().unwrap();
    }

    let mut write = db.begin_write().unwrap();
    write
        .insert("ryow_all", "k_overwrite", b"v1_overwrite")
        .unwrap();
    write.insert("ryow_all", "k_fresh", b"v1_fresh").unwrap();
    write.remove("ryow_all", "k_remove").unwrap();
    write.insert("ryow_new_table", "k_a", b"v_a").unwrap();
    write.insert("ryow_new_table", "k_b", b"v_b").unwrap();

    // get + contains_key
    assert_eq!(
        write.get("ryow_all", "k_overwrite").unwrap(),
        Some(b"v1_overwrite".to_vec())
    );
    assert_eq!(write.get("ryow_all", "k_remove").unwrap(), None);
    assert_eq!(
        write.get("ryow_new_table", "k_a").unwrap(),
        Some(b"v_a".to_vec())
    );
    assert!(write.contains_key("ryow_all", "k_overwrite").unwrap());
    assert!(!write.contains_key("ryow_all", "k_remove").unwrap());

    // iter
    let entries: std::collections::HashMap<_, _> =
        write.iter("ryow_all").unwrap().into_iter().collect();
    assert_eq!(
        entries.get("k_overwrite").map(|v| v.as_slice()),
        Some(b"v1_overwrite".as_slice())
    );
    assert!(!entries.contains_key("k_remove"));

    // iter_from_prefix (multi-hit + repeated overwrite)
    write.insert("ryow_all", "px/a", b"px_a_v1").unwrap();
    write.insert("ryow_all", "px/b", b"px_b_v1").unwrap();
    write.insert("ryow_all", "px/a", b"px_a_v2").unwrap();
    let prefix_entries: std::collections::HashMap<_, _> = write
        .iter_from_prefix("ryow_all", "px/")
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(prefix_entries.len(), 2);
    assert_eq!(
        prefix_entries.get("px/a").map(|v| v.as_slice()),
        Some(b"px_a_v2".as_slice())
    );

    // iter_range with prefix
    let range_prefix: std::collections::HashMap<_, _> = write
        .iter_range("ryow_all", KeyRange::prefix("px/"))
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(range_prefix.len(), 2);

    // iter_paginated and iter_from_prefix_paginated default into iter_range
    let pref_paginated: std::collections::HashMap<_, _> = write
        .iter_from_prefix_paginated("ryow_all", "px/", None, 100, Direction::Forward)
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(pref_paginated.len(), 2);

    // keys / table_names / contains_table
    let keys: std::collections::HashSet<_> = write.keys("ryow_all").unwrap().into_iter().collect();
    assert!(!keys.contains("k_remove"));
    assert!(keys.contains("k_overwrite"));

    let names: std::collections::HashSet<_> = write.table_names().unwrap().into_iter().collect();
    assert!(names.contains("ryow_new_table"));
    assert!(write.contains_table("ryow_new_table").unwrap());

    // delete_table within tx, then re-read + recreate
    write.delete_table("ryow_new_table").unwrap();
    assert!(!write.contains_table("ryow_new_table").unwrap());
    assert!(write.iter("ryow_new_table").unwrap().is_empty());
    assert!(write.get("ryow_new_table", "k_a").unwrap().is_none());
    assert!(
        !write
            .table_names()
            .unwrap()
            .contains(&"ryow_new_table".to_string())
    );
    write.insert("ryow_new_table", "fresh", b"fresh_v").unwrap();
    assert_eq!(
        write.get("ryow_new_table", "fresh").unwrap(),
        Some(b"fresh_v".to_vec())
    );
    assert!(write.contains_table("ryow_new_table").unwrap());

    write.commit().unwrap();

    // Cleanup
    let mut w = db.begin_write().unwrap();
    w.clear().unwrap();
    w.commit().unwrap();
}

/// Async counterpart of `test_transactional_ryow_all_methods`.
#[cfg(all(feature = "async", feature = "transactional"))]
pub async fn test_async_transactional_ryow_all_methods<D: keyvalue::AsyncTransactionalKVDB>(
    db: &D,
) {
    use keyvalue::{AsyncKVReadTransaction, AsyncKVWriteTransaction, Direction, KeyRange};

    {
        let mut w = db.begin_write().await.unwrap();
        w.insert("ryow_all", "k_overwrite", b"v0_overwrite")
            .await
            .unwrap();
        w.insert("ryow_all", "k_remove", b"v0_remove")
            .await
            .unwrap();
        w.commit().await.unwrap();
    }

    let mut write = db.begin_write().await.unwrap();
    write
        .insert("ryow_all", "k_overwrite", b"v1_overwrite")
        .await
        .unwrap();
    write
        .insert("ryow_all", "k_fresh", b"v1_fresh")
        .await
        .unwrap();
    write.remove("ryow_all", "k_remove").await.unwrap();
    write.insert("ryow_new_table", "k_a", b"v_a").await.unwrap();

    assert_eq!(
        write.get("ryow_all", "k_overwrite").await.unwrap(),
        Some(b"v1_overwrite".to_vec())
    );
    assert_eq!(write.get("ryow_all", "k_remove").await.unwrap(), None);
    assert!(write.contains_key("ryow_all", "k_overwrite").await.unwrap());

    let entries: std::collections::HashMap<_, _> =
        write.iter("ryow_all").await.unwrap().into_iter().collect();
    assert!(!entries.contains_key("k_remove"));
    assert_eq!(
        entries.get("k_overwrite").map(|v| v.as_slice()),
        Some(b"v1_overwrite".as_slice())
    );

    write.insert("ryow_all", "px/a", b"px_a_v1").await.unwrap();
    write.insert("ryow_all", "px/b", b"px_b_v1").await.unwrap();
    write.insert("ryow_all", "px/a", b"px_a_v2").await.unwrap();
    let prefix_entries: std::collections::HashMap<_, _> = write
        .iter_from_prefix("ryow_all", "px/")
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(prefix_entries.len(), 2);
    assert_eq!(
        prefix_entries.get("px/a").map(|v| v.as_slice()),
        Some(b"px_a_v2".as_slice())
    );

    let range_prefix: std::collections::HashMap<_, _> = write
        .iter_range("ryow_all", KeyRange::prefix("px/"))
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(range_prefix.len(), 2);

    let pref_paginated: std::collections::HashMap<_, _> = write
        .iter_from_prefix_paginated("ryow_all", "px/", None, 100, Direction::Forward)
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(pref_paginated.len(), 2);

    let names: std::collections::HashSet<_> =
        write.table_names().await.unwrap().into_iter().collect();
    assert!(names.contains("ryow_new_table"));
    assert!(write.contains_table("ryow_new_table").await.unwrap());

    write.delete_table("ryow_new_table").await.unwrap();
    assert!(!write.contains_table("ryow_new_table").await.unwrap());
    assert!(write.iter("ryow_new_table").await.unwrap().is_empty());

    write
        .insert("ryow_new_table", "fresh", b"fresh_v")
        .await
        .unwrap();
    assert_eq!(
        write.get("ryow_new_table", "fresh").await.unwrap(),
        Some(b"fresh_v".to_vec())
    );

    write.commit().await.unwrap();

    let mut w = db.begin_write().await.unwrap();
    w.clear().await.unwrap();
    w.commit().await.unwrap();
}

/// Async counterpart of [`test_transactional_ryow_iter_from_prefix`].
///
/// Same scenario but exercised through the async trait — important because
/// the async write tx for sync-backed backends typically wraps the inner
/// sync write tx and routes `iter_from_prefix` back through the sync trait.
/// If a backend overrides `iter_from_prefix` for its sync write tx but
/// forgets to merge pending writes, the bug surfaces here even though the
/// basic `get`/`iter`-based RYOW test above passes.
#[cfg(all(feature = "async", feature = "transactional"))]
pub async fn test_async_transactional_ryow_iter_from_prefix<D: keyvalue::AsyncTransactionalKVDB>(
    db: &D,
) {
    use keyvalue::{AsyncKVReadTransaction, AsyncKVWriteTransaction};

    {
        let mut w = db.begin_write().await.unwrap();
        w.insert("ryow_prefix", "grp_a/k1", b"v0_k1").await.unwrap();
        w.commit().await.unwrap();
    }

    let mut write = db.begin_write().await.unwrap();

    // overwrite then prefix-scan
    write
        .insert("ryow_prefix", "grp_a/k1", b"v1_k1")
        .await
        .unwrap();
    let entries = write
        .iter_from_prefix("ryow_prefix", "grp_a/")
        .await
        .unwrap()
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    assert_eq!(
        entries.get("grp_a/k1").map(|v| v.as_slice()),
        Some(b"v1_k1".as_slice()),
        "async RYOW: prefix scan must return the freshly-overwritten value"
    );
    assert_eq!(entries.len(), 1);

    // fresh insert visible
    write
        .insert("ryow_prefix", "grp_a/k2", b"v1_k2")
        .await
        .unwrap();
    let entries = write
        .iter_from_prefix("ryow_prefix", "grp_a/")
        .await
        .unwrap()
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    assert_eq!(entries.len(), 2);
    assert_eq!(
        entries.get("grp_a/k2").map(|v| v.as_slice()),
        Some(b"v1_k2".as_slice())
    );

    // removal visible
    write.remove("ryow_prefix", "grp_a/k1").await.unwrap();
    let entries = write
        .iter_from_prefix("ryow_prefix", "grp_a/")
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, "grp_a/k2");

    // out-of-prefix isolation
    write
        .insert("ryow_prefix", "grp_b/k1", b"v1_b_k1")
        .await
        .unwrap();
    let only_a = write
        .iter_from_prefix("ryow_prefix", "grp_a/")
        .await
        .unwrap();
    assert!(only_a.iter().all(|(k, _)| k.starts_with("grp_a/")));

    write.commit().await.unwrap();

    let mut w = db.begin_write().await.unwrap();
    w.clear().await.unwrap();
    w.commit().await.unwrap();
}

/// A write transaction that has staged a write to a table the store does not
/// have yet reads every table as stored plus staged: scans, ranges, pages,
/// keys, values, counts, gets and table names, both of the table the store
/// already had and of the new one.
#[cfg(all(feature = "async", feature = "transactional"))]
pub async fn test_async_transactional_reads_after_a_write_to_a_new_table<
    D: keyvalue::AsyncTransactionalKVDB,
>(
    db: &D,
) {
    use keyvalue::{AsyncKVReadTransaction, AsyncKVWriteTransaction, Direction, KeyRange};

    fn rows(rows: &[(&str, &str)]) -> Vec<(String, Vec<u8>)> {
        rows.iter()
            .map(|(k, v)| (k.to_string(), v.as_bytes().to_vec()))
            .collect()
    }
    fn keys(keys: &[&str]) -> Vec<String> {
        keys.iter().map(|k| k.to_string()).collect()
    }
    fn values(values: &[&str]) -> Vec<Vec<u8>> {
        values.iter().map(|v| v.as_bytes().to_vec()).collect()
    }
    fn sorted<T: Ord>(mut items: Vec<T>) -> Vec<T> {
        items.sort();
        items
    }

    {
        let mut w = db.begin_write().await.unwrap();
        w.insert("stored", "a/1", b"1").await.unwrap();
        w.insert("stored", "a/2", b"2").await.unwrap();
        w.insert("stored", "b/1", b"3").await.unwrap();
        w.commit().await.unwrap();
    }

    let mut write = db.begin_write().await.unwrap();
    assert_eq!(write.insert("created", "a/1", b"n1").await.unwrap(), None);

    // The table the store had.
    assert_eq!(
        sorted(write.iter("stored").await.unwrap()),
        rows(&[("a/1", "1"), ("a/2", "2"), ("b/1", "3")])
    );
    assert_eq!(
        sorted(write.iter_from_prefix("stored", "a/").await.unwrap()),
        rows(&[("a/1", "1"), ("a/2", "2")])
    );
    assert_eq!(
        write
            .iter_range("stored", KeyRange::prefix("a/"))
            .await
            .unwrap(),
        rows(&[("a/1", "1"), ("a/2", "2")])
    );
    assert_eq!(
        write
            .iter_range("stored", KeyRange::all().reverse().with_limit(1))
            .await
            .unwrap(),
        rows(&[("b/1", "3")])
    );
    assert_eq!(
        write
            .iter_paginated("stored", None, 2, Direction::Forward)
            .await
            .unwrap(),
        rows(&[("a/1", "1"), ("a/2", "2")])
    );
    assert_eq!(
        write
            .iter_paginated("stored", Some("a/2"), 2, Direction::Forward)
            .await
            .unwrap(),
        rows(&[("b/1", "3")])
    );
    assert_eq!(
        write
            .iter_from_prefix_paginated("stored", "a/", None, 10, Direction::Reverse)
            .await
            .unwrap(),
        rows(&[("a/2", "2"), ("a/1", "1")])
    );
    assert_eq!(
        sorted(write.keys("stored").await.unwrap()),
        keys(&["a/1", "a/2", "b/1"])
    );
    assert_eq!(
        sorted(write.values("stored").await.unwrap()),
        values(&["1", "2", "3"])
    );
    assert_eq!(
        write
            .keys_range("stored", KeyRange::prefix("a/"))
            .await
            .unwrap(),
        keys(&["a/1", "a/2"])
    );
    assert_eq!(
        write
            .keys_paginated("stored", None, 10, Direction::Forward)
            .await
            .unwrap(),
        keys(&["a/1", "a/2", "b/1"])
    );
    assert_eq!(
        write
            .values_paginated("stored", Some("a/1"), 10, Direction::Forward)
            .await
            .unwrap(),
        values(&["2", "3"])
    );
    assert_eq!(
        write.get("stored", "b/1").await.unwrap(),
        Some(b"3".to_vec())
    );
    assert!(write.contains_key("stored", "a/2").await.unwrap());

    // The table only this transaction has written to.
    assert_eq!(write.iter("created").await.unwrap(), rows(&[("a/1", "n1")]));
    assert_eq!(
        write.iter_from_prefix("created", "a/").await.unwrap(),
        rows(&[("a/1", "n1")])
    );
    assert_eq!(
        write
            .iter_range("created", KeyRange::prefix("a/"))
            .await
            .unwrap(),
        rows(&[("a/1", "n1")])
    );
    assert_eq!(
        write
            .keys_range("created", KeyRange::prefix("a/"))
            .await
            .unwrap(),
        keys(&["a/1"])
    );
    assert_eq!(write.keys("created").await.unwrap().len(), 1);
    assert_eq!(
        write.get("created", "a/1").await.unwrap(),
        Some(b"n1".to_vec())
    );

    assert_eq!(
        sorted(write.table_names().await.unwrap()),
        keys(&["created", "stored"])
    );
    assert!(write.contains_table("created").await.unwrap());

    // Further writes to both tables read back the same way.
    assert_eq!(write.insert("created", "a/2", b"n2").await.unwrap(), None);
    assert_eq!(write.insert("stored", "a/3", b"4").await.unwrap(), None);
    assert_eq!(
        write.remove("stored", "a/1").await.unwrap(),
        Some(b"1".to_vec())
    );
    assert_eq!(
        write
            .iter_range("stored", KeyRange::prefix("a/"))
            .await
            .unwrap(),
        rows(&[("a/2", "2"), ("a/3", "4")])
    );
    assert_eq!(write.keys("stored").await.unwrap().len(), 3);
    assert_eq!(
        write.iter_range("created", KeyRange::all()).await.unwrap(),
        rows(&[("a/1", "n1"), ("a/2", "n2")])
    );
    write.commit().await.unwrap();

    {
        let read = db.begin_read().await.unwrap();
        assert_eq!(
            read.iter_range("stored", KeyRange::all()).await.unwrap(),
            rows(&[("a/2", "2"), ("a/3", "4"), ("b/1", "3")])
        );
        assert_eq!(
            read.iter_range("created", KeyRange::all()).await.unwrap(),
            rows(&[("a/1", "n1"), ("a/2", "n2")])
        );
        assert_eq!(
            sorted(read.table_names().await.unwrap()),
            keys(&["created", "stored"])
        );
    }

    let mut w = db.begin_write().await.unwrap();
    w.clear().await.unwrap();
    w.commit().await.unwrap();
}

// ---------------------------------------------------------------------------
// AsyncTransactionalKVDB
// ---------------------------------------------------------------------------

#[cfg(all(feature = "async", feature = "transactional"))]
pub async fn test_async_transactional_db<D: keyvalue::AsyncTransactionalKVDB>(db: &D) {
    use keyvalue::{AsyncKVReadTransaction, AsyncKVWriteTransaction};

    let (table1, key, value) = TEST_DATA[0];

    // empty read
    {
        let read = db.begin_read().await.unwrap();
        assert!(read.get(table1, key).await.unwrap().is_none());
        assert!(read.iter_from_prefix(table1, key).await.unwrap().is_empty());
        assert!(read.iter(table1).await.unwrap().is_empty());
        assert!(!read.contains_key(table1, key).await.unwrap());
        assert!(read.table_names().await.unwrap().is_empty());
        assert!(read.keys(table1).await.unwrap().is_empty());
        assert!(read.values(table1).await.unwrap().is_empty());
    }

    // empty write
    let mut write = db.begin_write().await.unwrap();
    assert!(write.get(table1, key).await.unwrap().is_none());
    assert!(
        write
            .iter_from_prefix(table1, key)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(write.iter(table1).await.unwrap().is_empty());
    assert!(write.remove(table1, key).await.unwrap().is_none());
    assert!(!write.contains_key(table1, key).await.unwrap());
    assert!(write.table_names().await.unwrap().is_empty());
    assert!(write.keys(table1).await.unwrap().is_empty());
    assert!(write.values(table1).await.unwrap().is_empty());
    assert!(write.delete_table(table1).await.is_ok());
    assert!(write.clear().await.is_ok());
    write.commit().await.unwrap();

    // still empty
    {
        let read = db.begin_read().await.unwrap();
        assert!(read.get(table1, key).await.unwrap().is_none());
        assert!(read.table_names().await.unwrap().is_empty());
    }

    // insert and commit
    let mut write = db.begin_write().await.unwrap();
    assert!(write.insert(table1, key, value).await.unwrap().is_none());
    assert_eq!(write.get(table1, key).await.unwrap(), Some(value.to_vec()));
    assert_eq!(
        write.insert(table1, key, value).await.unwrap(),
        Some(value.to_vec())
    );
    assert_eq!(write.get(table1, key).await.unwrap(), Some(value.to_vec()));
    write.commit().await.unwrap();

    {
        let read = db.begin_read().await.unwrap();
        assert_eq!(read.get(table1, key).await.unwrap(), Some(value.to_vec()));
    }

    // empty value
    let mut write = db.begin_write().await.unwrap();
    assert!(write.insert(table1, key, &[]).await.unwrap().is_some());
    assert_eq!(write.get(table1, key).await.unwrap(), Some(vec![]));
    write.commit().await.unwrap();

    {
        let read = db.begin_read().await.unwrap();
        assert_eq!(read.get(table1, key).await.unwrap(), Some(vec![]));
    }

    // remove
    let mut write = db.begin_write().await.unwrap();
    assert!(write.remove(table1, key).await.unwrap().is_some());
    assert!(write.get(table1, key).await.unwrap().is_none());
    write.commit().await.unwrap();

    {
        let read = db.begin_read().await.unwrap();
        assert!(read.get(table1, key).await.unwrap().is_none());
    }

    // multi-key
    let prefix = TEST_PREFIX;
    let (_, key1, value1) = TEST_DATA[1];
    let (table1, key2, value2) = TEST_DATA[2];

    let mut write = db.begin_write().await.unwrap();
    assert!(write.insert(table1, key1, value1).await.unwrap().is_none());
    assert!(write.insert(table1, key2, value2).await.unwrap().is_none());
    assert!(write.insert(table1, key1, value1).await.unwrap().is_some());
    write.commit().await.unwrap();

    {
        let read = db.begin_read().await.unwrap();
        let iter = read.iter_from_prefix(table1, prefix).await.unwrap();
        assert_eq!(iter.len(), 2);
        assert!(iter.contains(&(key1.to_string(), value1.to_vec())));
        assert!(iter.contains(&(key2.to_string(), value2.to_vec())));

        let iter = read.iter(table1).await.unwrap();
        assert_eq!(iter.len(), 2);

        assert!(read.contains_key(table1, key1).await.unwrap());
        assert!(read.contains_key(table1, key2).await.unwrap());
        assert!(!read.contains_key(table1, "non-existent").await.unwrap());
        assert_eq!(read.table_names().await.unwrap(), vec![table1.to_string()]);
    }

    // second table
    let (table2, key, value) = TEST_DATA[3];

    let mut write = db.begin_write().await.unwrap();
    assert!(write.insert(table2, key, value).await.unwrap().is_none());
    assert_eq!(write.get(table2, key).await.unwrap(), Some(value.to_vec()));
    assert_eq!(
        write.insert(table2, key, value).await.unwrap(),
        Some(value.to_vec())
    );
    write.commit().await.unwrap();

    // delete_table
    let mut write = db.begin_write().await.unwrap();
    write.delete_table(table1).await.unwrap();
    assert!(write.get(table1, key1).await.unwrap().is_none());
    assert!(write.get(table1, key2).await.unwrap().is_none());
    assert!(
        write
            .iter_from_prefix(table1, prefix)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(write.iter(table1).await.unwrap().is_empty());
    assert_eq!(write.get(table2, key).await.unwrap(), Some(value.to_vec()));
    assert_eq!(write.table_names().await.unwrap(), vec![table2.to_string()]);
    write.commit().await.unwrap();

    {
        let read = db.begin_read().await.unwrap();
        assert!(read.get(table1, key1).await.unwrap().is_none());
        assert_eq!(read.get(table2, key).await.unwrap(), Some(value.to_vec()));
        assert_eq!(read.table_names().await.unwrap(), vec![table2.to_string()]);
    }

    // clear
    let mut write = db.begin_write().await.unwrap();
    write.clear().await.unwrap();
    assert!(write.get(table2, key).await.unwrap().is_none());
    assert!(write.table_names().await.unwrap().is_empty());
    write.commit().await.unwrap();

    {
        let read = db.begin_read().await.unwrap();
        assert!(read.table_names().await.unwrap().is_empty());
    }

    // abort
    let mut write = db.begin_write().await.unwrap();
    assert!(write.insert(table1, key1, value1).await.unwrap().is_none());
    assert!(write.insert(table1, key2, value2).await.unwrap().is_none());
    assert!(write.insert(table2, key, value).await.unwrap().is_none());
    write.abort().await.unwrap();

    let read = db.begin_read().await.unwrap();
    assert!(read.get(table1, key1).await.unwrap().is_none());
    assert!(read.get(table1, key2).await.unwrap().is_none());
    assert!(read.get(table2, key).await.unwrap().is_none());
    assert!(
        read.iter_from_prefix(table1, prefix)
            .await
            .unwrap()
            .is_empty()
    );
}

// ---------------------------------------------------------------------------
// Versioned Transactional (sync)
// ---------------------------------------------------------------------------

#[cfg(all(feature = "versioned", feature = "transactional"))]
pub fn test_versioned_transactional_db<D: keyvalue::VersionedTransactionalKVDB>(db: &D) {
    use keyvalue::{KVReadVersionedTransaction, KVWriteVersionedTransaction, VersionedObject};

    // empty
    {
        let read = db.begin_read().unwrap();
        assert!(read.get("t", "k").unwrap().is_none());
        assert!(read.iter("t").unwrap().is_empty());
        assert!(read.table_names().unwrap().is_empty());
    }

    // insert with version, commit, verify via read
    let mut write = db.begin_write().unwrap();
    write.insert("t", "k1", Some(b"hello"), 1).unwrap();
    assert_eq!(
        write.get("t", "k1").unwrap(),
        Some(VersionedObject {
            value: Some(b"hello".to_vec()),
            version: 1,
        })
    );
    write.commit().unwrap();

    {
        let read = db.begin_read().unwrap();
        assert_eq!(
            read.get("t", "k1").unwrap(),
            Some(VersionedObject {
                value: Some(b"hello".to_vec()),
                version: 1,
            })
        );
    }

    // update auto-increments version
    let mut write = db.begin_write().unwrap();
    write.update("t", "k1", Some(b"world")).unwrap();
    assert_eq!(
        write.get("t", "k1").unwrap(),
        Some(VersionedObject {
            value: Some(b"world".to_vec()),
            version: 2,
        })
    );
    write.commit().unwrap();

    // tombstone via update
    let mut write = db.begin_write().unwrap();
    write.update("t", "k1", None).unwrap();
    assert_eq!(
        write.get("t", "k1").unwrap(),
        Some(VersionedObject {
            value: None,
            version: 3,
        })
    );
    write.commit().unwrap();

    // permanent remove
    let mut write = db.begin_write().unwrap();
    let old = write.remove("t", "k1").unwrap();
    assert!(old.is_some());
    assert!(write.get("t", "k1").unwrap().is_none());
    write.commit().unwrap();

    {
        let read = db.begin_read().unwrap();
        assert!(read.get("t", "k1").unwrap().is_none());
    }

    // soft-delete table (prune=false)
    let mut write = db.begin_write().unwrap();
    write.insert("t", "a", Some(b"1"), 10).unwrap();
    write.insert("t", "b", Some(b"2"), 10).unwrap();
    write.commit().unwrap();

    let mut write = db.begin_write().unwrap();
    write.delete_table("t", false).unwrap();
    // entries should be tombstones with incremented version
    let a = write.get("t", "a").unwrap().unwrap();
    assert_eq!(a.value, None);
    assert_eq!(a.version, 11);
    write.commit().unwrap();

    // prune clear
    let mut write = db.begin_write().unwrap();
    write.clear(true).unwrap();
    write.commit().unwrap();

    {
        let read = db.begin_read().unwrap();
        assert!(read.table_names().unwrap().is_empty());
    }

    // abort
    let mut write = db.begin_write().unwrap();
    write.insert("t", "x", Some(b"abc"), 1).unwrap();
    write.abort().unwrap();

    let read = db.begin_read().unwrap();
    assert!(read.get("t", "x").unwrap().is_none());
}

// ---------------------------------------------------------------------------
// Async Versioned Transactional
// ---------------------------------------------------------------------------

#[cfg(all(feature = "async", feature = "versioned", feature = "transactional"))]
pub async fn test_async_versioned_transactional_db<D: keyvalue::AsyncVersionedTransactionalKVDB>(
    db: &D,
) {
    use keyvalue::{
        AsyncKVReadVersionedTransaction, AsyncKVWriteVersionedTransaction, VersionedObject,
    };

    // empty
    {
        let read = db.begin_read().await.unwrap();
        assert!(read.get("t", "k").await.unwrap().is_none());
        assert!(read.iter("t").await.unwrap().is_empty());
        assert!(read.table_names().await.unwrap().is_empty());
    }

    // insert, commit, verify
    let mut write = db.begin_write().await.unwrap();
    write.insert("t", "k1", Some(b"hello"), 1).await.unwrap();
    assert_eq!(
        write.get("t", "k1").await.unwrap(),
        Some(VersionedObject {
            value: Some(b"hello".to_vec()),
            version: 1,
        })
    );
    write.commit().await.unwrap();

    {
        let read = db.begin_read().await.unwrap();
        assert_eq!(
            read.get("t", "k1").await.unwrap(),
            Some(VersionedObject {
                value: Some(b"hello".to_vec()),
                version: 1,
            })
        );
    }

    // update auto-increments version
    let mut write = db.begin_write().await.unwrap();
    write.update("t", "k1", Some(b"world")).await.unwrap();
    assert_eq!(
        write.get("t", "k1").await.unwrap(),
        Some(VersionedObject {
            value: Some(b"world".to_vec()),
            version: 2,
        })
    );
    write.commit().await.unwrap();

    // tombstone
    let mut write = db.begin_write().await.unwrap();
    write.update("t", "k1", None).await.unwrap();
    assert_eq!(
        write.get("t", "k1").await.unwrap(),
        Some(VersionedObject {
            value: None,
            version: 3,
        })
    );
    write.commit().await.unwrap();

    // remove permanently
    let mut write = db.begin_write().await.unwrap();
    let old = write.remove("t", "k1").await.unwrap();
    assert!(old.is_some());
    assert!(write.get("t", "k1").await.unwrap().is_none());
    write.commit().await.unwrap();

    {
        let read = db.begin_read().await.unwrap();
        assert!(read.get("t", "k1").await.unwrap().is_none());
    }

    // soft-delete
    let mut write = db.begin_write().await.unwrap();
    write.insert("t", "a", Some(b"1"), 10).await.unwrap();
    write.insert("t", "b", Some(b"2"), 10).await.unwrap();
    write.commit().await.unwrap();

    let mut write = db.begin_write().await.unwrap();
    write.delete_table("t", false).await.unwrap();
    let a = write.get("t", "a").await.unwrap().unwrap();
    assert_eq!(a.value, None);
    assert_eq!(a.version, 11);
    write.commit().await.unwrap();

    // prune clear
    let mut write = db.begin_write().await.unwrap();
    write.clear(true).await.unwrap();
    write.commit().await.unwrap();

    {
        let read = db.begin_read().await.unwrap();
        assert!(read.table_names().await.unwrap().is_empty());
    }

    // abort
    let mut write = db.begin_write().await.unwrap();
    write.insert("t", "x", Some(b"abc"), 1).await.unwrap();
    write.abort().await.unwrap();

    let read = db.begin_read().await.unwrap();
    assert!(read.get("t", "x").await.unwrap().is_none());
}

// ---------------------------------------------------------------------------
// Persistence helpers
// ---------------------------------------------------------------------------

pub fn persist_test_data(db: Box<dyn keyvalue::KeyValueDB>) {
    for (table_name, key, value) in TEST_DATA.iter() {
        db.insert(table_name, key, value).unwrap();
    }
}

pub fn check_test_data(db: &dyn keyvalue::KeyValueDB) {
    for (table_name, key, value) in TEST_DATA.iter() {
        assert_eq!(db.get(table_name, key).unwrap(), Some(value.to_vec()));
    }

    let (table1, key1, value1) = TEST_DATA[1];
    let (_, key2, value2) = TEST_DATA[2];
    let (_, key3, value3) = TEST_DATA[3];
    let iter = db.iter_from_prefix(table1, TEST_PREFIX).unwrap();
    assert_eq!(iter.len(), 2);
    assert!(iter.contains(&(key1.to_string(), value1.to_vec())));
    assert!(iter.contains(&(key2.to_string(), value2.to_vec())));

    let (table2, key, value) = TEST_DATA[3];
    let iter = db.iter_from_prefix(table2, "").unwrap();
    assert_eq!(iter.len(), 1);
    assert!(iter.contains(&(key.to_string(), value.to_vec())));

    let iter = db.iter(table1).unwrap();
    assert_eq!(iter.len(), 3);
    assert!(iter.contains(&(key1.to_string(), value1.to_vec())));
    assert!(iter.contains(&(key2.to_string(), value2.to_vec())));
    assert!(iter.contains(&(key3.to_string(), value3.to_vec())));

    let iter = db.iter(table2).unwrap();
    assert_eq!(iter.len(), 1);
    assert!(iter.contains(&(key.to_string(), value.to_vec())));

    let keys = db.keys(table1).unwrap();
    assert_eq!(keys.len(), 3);
    assert!(keys.contains(&key1.to_string()));
    assert!(keys.contains(&key2.to_string()));
    assert!(keys.contains(&key3.to_string()));

    let keys = db.keys(table2).unwrap();
    assert_eq!(keys.len(), 1);
    assert!(keys.contains(&key.to_string()));

    let values = db.values(table1).unwrap();
    assert_eq!(values.len(), 3);

    let values = db.values(table2).unwrap();
    assert_eq!(values.len(), 1);

    assert!(db.contains_key(table1, key1).unwrap());
    assert!(db.contains_key(table1, key2).unwrap());
    assert!(db.contains_key(table1, key3).unwrap());
    assert!(!db.contains_key(table1, "non-existent").unwrap());
    assert!(db.contains_key(table2, key).unwrap());
    assert!(!db.contains_key(table2, "non-existent").unwrap());

    let table_names = db.table_names().unwrap();
    assert_eq!(table_names.len(), 2);
    assert!(table_names.contains(&table1.to_string()));
    assert!(table_names.contains(&table2.to_string()));
}

#[cfg(feature = "async")]
pub async fn persist_test_data_async(db: Box<dyn keyvalue::AsyncKeyValueDB>) {
    for (table_name, key, value) in TEST_DATA.iter() {
        db.insert(table_name, key, value).await.unwrap();
    }
}

#[cfg(feature = "async")]
pub async fn check_test_data_async(db: &dyn keyvalue::AsyncKeyValueDB) {
    for (table_name, key, value) in TEST_DATA.iter() {
        assert_eq!(db.get(table_name, key).await.unwrap(), Some(value.to_vec()));
    }

    let (table1, key1, value1) = TEST_DATA[1];
    let (_, key2, value2) = TEST_DATA[2];
    let (_, key3, value3) = TEST_DATA[3];
    let iter = db.iter_from_prefix(table1, TEST_PREFIX).await.unwrap();
    assert_eq!(iter.len(), 2);
    assert!(iter.contains(&(key1.to_string(), value1.to_vec())));
    assert!(iter.contains(&(key2.to_string(), value2.to_vec())));

    let (table2, key, value) = TEST_DATA[3];
    let iter = db.iter_from_prefix(table2, "").await.unwrap();
    assert_eq!(iter.len(), 1);
    assert!(iter.contains(&(key.to_string(), value.to_vec())));

    let iter = db.iter(table1).await.unwrap();
    assert_eq!(iter.len(), 3);
    assert!(iter.contains(&(key1.to_string(), value1.to_vec())));
    assert!(iter.contains(&(key2.to_string(), value2.to_vec())));
    assert!(iter.contains(&(key3.to_string(), value3.to_vec())));

    let iter = db.iter(table2).await.unwrap();
    assert_eq!(iter.len(), 1);
    assert!(iter.contains(&(key.to_string(), value.to_vec())));

    let keys = db.keys(table1).await.unwrap();
    assert_eq!(keys.len(), 3);

    let keys = db.keys(table2).await.unwrap();
    assert_eq!(keys.len(), 1);

    assert!(db.contains_key(table1, key1).await.unwrap());
    assert!(db.contains_key(table1, key2).await.unwrap());
    assert!(db.contains_key(table1, key3).await.unwrap());
    assert!(!db.contains_key(table1, "non-existent").await.unwrap());
    assert!(db.contains_key(table2, key).await.unwrap());
    assert!(!db.contains_key(table2, "non-existent").await.unwrap());

    let table_names = db.table_names().await.unwrap();
    assert_eq!(table_names.len(), 2);
    assert!(table_names.contains(&table1.to_string()));
    assert!(table_names.contains(&table2.to_string()));
}

// ---------------------------------------------------------------------------
// iter_range / pagination — sync
// ---------------------------------------------------------------------------

/// Tests `iter_range`, `iter_paginated`, `iter_from_prefix_paginated`,
/// `keys_paginated`, `values_paginated` on any [`keyvalue::KeyValueDB`].
///
/// Assumes the database is **empty** on entry and cleans up after itself.
#[cfg(feature = "std")]
pub fn test_iter_range<D: keyvalue::KeyValueDB>(db: &D) {
    use keyvalue::{Bound, Direction, KeyRange};

    // Seed deterministic data in sorted key order:
    // table "r": k1..k5
    // table "p": prefix:a, prefix:b, prefix:c, other:x
    for i in 1u8..=5 {
        let key = format!("k{i}");
        let val = format!("v{i}");
        db.insert("r", &key, val.as_bytes()).unwrap();
    }
    db.insert("p", "prefix:a", b"a").unwrap();
    db.insert("p", "prefix:b", b"b").unwrap();
    db.insert("p", "prefix:c", b"c").unwrap();
    db.insert("p", "other:x", b"x").unwrap();

    // --- full forward range -----------------------------------------------
    let all = db.iter_range("r", KeyRange::all()).unwrap();
    let keys: Vec<_> = all.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["k1", "k2", "k3", "k4", "k5"]);

    // --- full reverse range -----------------------------------------------
    let rev = db.iter_range("r", KeyRange::all().reverse()).unwrap();
    let keys: Vec<_> = rev.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["k5", "k4", "k3", "k2", "k1"]);

    // --- limit forward ----------------------------------------------------
    let lim = db.iter_range("r", KeyRange::all().with_limit(3)).unwrap();
    let keys: Vec<_> = lim.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["k1", "k2", "k3"]);

    // --- limit reverse ----------------------------------------------------
    let lim_r = db
        .iter_range("r", KeyRange::all().reverse().with_limit(2))
        .unwrap();
    let keys: Vec<_> = lim_r.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["k5", "k4"]);

    // --- lower bound (inclusive) -----------------------------------------
    let lb = db
        .iter_range(
            "r",
            KeyRange::all().with_lower(Bound::Included("k3".to_string())),
        )
        .unwrap();
    let keys: Vec<_> = lb.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["k3", "k4", "k5"]);

    // --- lower bound (exclusive) -----------------------------------------
    let lb_ex = db
        .iter_range(
            "r",
            KeyRange::all().with_lower(Bound::Excluded("k3".to_string())),
        )
        .unwrap();
    let keys: Vec<_> = lb_ex.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["k4", "k5"]);

    // --- upper bound (exclusive) -----------------------------------------
    let ub = db
        .iter_range(
            "r",
            KeyRange::all().with_upper(Bound::Excluded("k4".to_string())),
        )
        .unwrap();
    let keys: Vec<_> = ub.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["k1", "k2", "k3"]);

    // --- prefix range ----------------------------------------------------
    let pfx = db.iter_range("p", KeyRange::prefix("prefix:")).unwrap();
    let keys: Vec<_> = pfx.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["prefix:a", "prefix:b", "prefix:c"]);

    // --- prefix range reverse + limit ------------------------------------
    let pfx_r = db
        .iter_range("p", KeyRange::prefix("prefix:").reverse().with_limit(2))
        .unwrap();
    let keys: Vec<_> = pfx_r.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["prefix:c", "prefix:b"]);

    // --- non-existent table returns empty --------------------------------
    assert!(
        db.iter_range("no_such_table", KeyRange::all())
            .unwrap()
            .is_empty()
    );

    // --- iter_paginated: cursor-based pagination -------------------------
    let page1 = db.iter_paginated("r", None, 2, Direction::Forward).unwrap();
    let p1_keys: Vec<_> = page1.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(p1_keys, vec!["k1", "k2"]);

    let cursor = page1.last().map(|(k, _)| k.as_str());
    let page2 = db
        .iter_paginated("r", cursor, 2, Direction::Forward)
        .unwrap();
    let p2_keys: Vec<_> = page2.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(p2_keys, vec!["k3", "k4"]);

    let cursor = page2.last().map(|(k, _)| k.as_str());
    let page3 = db
        .iter_paginated("r", cursor, 2, Direction::Forward)
        .unwrap();
    let p3_keys: Vec<_> = page3.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(p3_keys, vec!["k5"]);

    // --- iter_paginated reverse ------------------------------------------
    let rpage1 = db.iter_paginated("r", None, 2, Direction::Reverse).unwrap();
    let rp1_keys: Vec<_> = rpage1.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(rp1_keys, vec!["k5", "k4"]);

    let rcursor = rpage1.last().map(|(k, _)| k.as_str());
    let rpage2 = db
        .iter_paginated("r", rcursor, 2, Direction::Reverse)
        .unwrap();
    let rp2_keys: Vec<_> = rpage2.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(rp2_keys, vec!["k3", "k2"]);

    // --- iter_from_prefix_paginated --------------------------------------
    let pp1 = db
        .iter_from_prefix_paginated("p", "prefix:", None, 2, Direction::Forward)
        .unwrap();
    let pp1_keys: Vec<_> = pp1.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(pp1_keys, vec!["prefix:a", "prefix:b"]);

    let pp2 = db
        .iter_from_prefix_paginated(
            "p",
            "prefix:",
            pp1.last().map(|(k, _)| k.as_str()),
            2,
            Direction::Forward,
        )
        .unwrap();
    let pp2_keys: Vec<_> = pp2.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(pp2_keys, vec!["prefix:c"]);

    // --- keys_paginated / values_paginated --------------------------------
    let kp = db.keys_paginated("r", None, 3, Direction::Forward).unwrap();
    assert_eq!(kp, vec!["k1", "k2", "k3"]);

    let vp = db
        .values_paginated("r", None, 3, Direction::Forward)
        .unwrap();
    assert_eq!(vp, vec![b"v1", b"v2", b"v3"]);

    // cleanup
    db.clear().unwrap();
}

/// Async version of [`test_iter_range`].
#[cfg(all(feature = "async", feature = "std"))]
pub async fn test_async_iter_range<D: keyvalue::AsyncKeyValueDB>(db: &D) {
    use keyvalue::{Bound, Direction, KeyRange};

    for i in 1u8..=5 {
        let key = format!("k{i}");
        let val = format!("v{i}");
        db.insert("r", &key, val.as_bytes()).await.unwrap();
    }
    db.insert("p", "prefix:a", b"a").await.unwrap();
    db.insert("p", "prefix:b", b"b").await.unwrap();
    db.insert("p", "prefix:c", b"c").await.unwrap();
    db.insert("p", "other:x", b"x").await.unwrap();

    // full forward
    let all = db.iter_range("r", KeyRange::all()).await.unwrap();
    let keys: Vec<_> = all.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["k1", "k2", "k3", "k4", "k5"]);

    // full reverse
    let rev = db.iter_range("r", KeyRange::all().reverse()).await.unwrap();
    let keys: Vec<_> = rev.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["k5", "k4", "k3", "k2", "k1"]);

    // limit
    let lim = db
        .iter_range("r", KeyRange::all().with_limit(2))
        .await
        .unwrap();
    let keys: Vec<_> = lim.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["k1", "k2"]);

    // lower bound inclusive
    let lb = db
        .iter_range(
            "r",
            KeyRange::all().with_lower(Bound::Included("k3".to_string())),
        )
        .await
        .unwrap();
    let keys: Vec<_> = lb.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["k3", "k4", "k5"]);

    // upper bound exclusive
    let ub = db
        .iter_range(
            "r",
            KeyRange::all().with_upper(Bound::Excluded("k4".to_string())),
        )
        .await
        .unwrap();
    let keys: Vec<_> = ub.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["k1", "k2", "k3"]);

    // prefix
    let pfx = db
        .iter_range("p", KeyRange::prefix("prefix:"))
        .await
        .unwrap();
    let keys: Vec<_> = pfx.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, vec!["prefix:a", "prefix:b", "prefix:c"]);

    // non-existent table
    assert!(
        db.iter_range("no_such_table", KeyRange::all())
            .await
            .unwrap()
            .is_empty()
    );

    // cursor-based pagination
    let page1 = db
        .iter_paginated("r", None, 2, Direction::Forward)
        .await
        .unwrap();
    let p1_keys: Vec<_> = page1.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(p1_keys, vec!["k1", "k2"]);

    let cursor = page1.last().map(|(k, _)| k.as_str());
    let page2 = db
        .iter_paginated("r", cursor, 2, Direction::Forward)
        .await
        .unwrap();
    let p2_keys: Vec<_> = page2.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(p2_keys, vec!["k3", "k4"]);

    // keys_paginated / values_paginated
    let kp = db
        .keys_paginated("r", None, 3, Direction::Forward)
        .await
        .unwrap();
    assert_eq!(kp, vec!["k1", "k2", "k3"]);

    let vp = db
        .values_paginated("r", None, 3, Direction::Forward)
        .await
        .unwrap();
    assert_eq!(vp, vec![b"v1", b"v2", b"v3"]);

    db.clear().await.unwrap();
}

// ---------------------------------------------------------------------------
// batch_commit — sync
// ---------------------------------------------------------------------------

/// Tests [`keyvalue::KVWriteTransaction::batch_commit`] including:
/// * basic insert + read after commit
/// * remove via `WriteOp::Remove`
/// * delete table via `WriteOp::DeleteTable`
/// * global clear via `WriteOp::Clear`
/// * correctness of `DeleteTable` followed by `Insert` in the same batch
///   (old entries must not survive)
#[cfg(feature = "transactional")]
pub fn test_batch_commit<D: keyvalue::TransactionalKVDB>(db: &D) {
    use keyvalue::{KVReadTransaction, KVWriteTransaction, WriteOp};

    // --- basic insert batch -----------------------------------------------
    let tx = db.begin_write().unwrap();
    tx.batch_commit(vec![
        WriteOp::Insert {
            table_name: "t1".to_string(),
            key: "k1".to_string(),
            value: b"v1".to_vec(),
        },
        WriteOp::Insert {
            table_name: "t1".to_string(),
            key: "k2".to_string(),
            value: b"v2".to_vec(),
        },
        WriteOp::Insert {
            table_name: "t2".to_string(),
            key: "ka".to_string(),
            value: b"va".to_vec(),
        },
    ])
    .unwrap();

    let read = db.begin_read().unwrap();
    assert_eq!(read.get("t1", "k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(read.get("t1", "k2").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(read.get("t2", "ka").unwrap(), Some(b"va".to_vec()));
    drop(read);

    // --- remove via WriteOp::Remove --------------------------------------
    let tx = db.begin_write().unwrap();
    tx.batch_commit(vec![WriteOp::Remove {
        table_name: "t1".to_string(),
        key: "k1".to_string(),
    }])
    .unwrap();

    let read = db.begin_read().unwrap();
    assert!(read.get("t1", "k1").unwrap().is_none());
    assert_eq!(read.get("t1", "k2").unwrap(), Some(b"v2".to_vec()));
    drop(read);

    // --- delete table via WriteOp::DeleteTable ---------------------------
    let tx = db.begin_write().unwrap();
    tx.batch_commit(vec![WriteOp::DeleteTable {
        table_name: "t1".to_string(),
    }])
    .unwrap();

    let read = db.begin_read().unwrap();
    assert!(read.get("t1", "k2").unwrap().is_none());
    assert!(read.iter("t1").unwrap().is_empty());
    // t2 must be untouched
    assert_eq!(read.get("t2", "ka").unwrap(), Some(b"va".to_vec()));
    drop(read);

    // --- WriteOp::Clear clears everything --------------------------------
    let tx = db.begin_write().unwrap();
    tx.batch_commit(vec![WriteOp::Clear]).unwrap();

    let read = db.begin_read().unwrap();
    assert!(read.table_names().unwrap().is_empty());
    drop(read);

    // --- DeleteTable then Insert in same batch ---------------------------
    // Precondition: insert some data into "old_tbl"
    let tx = db.begin_write().unwrap();
    tx.batch_commit(vec![
        WriteOp::Insert {
            table_name: "old_tbl".to_string(),
            key: "stale_key".to_string(),
            value: b"stale".to_vec(),
        },
        WriteOp::Insert {
            table_name: "old_tbl".to_string(),
            key: "another".to_string(),
            value: b"also_stale".to_vec(),
        },
    ])
    .unwrap();

    // Now delete and re-insert fresh data in the same batch
    let tx = db.begin_write().unwrap();
    tx.batch_commit(vec![
        WriteOp::DeleteTable {
            table_name: "old_tbl".to_string(),
        },
        WriteOp::Insert {
            table_name: "old_tbl".to_string(),
            key: "new_key".to_string(),
            value: b"new_value".to_vec(),
        },
    ])
    .unwrap();

    let read = db.begin_read().unwrap();
    // Old keys must NOT survive the DeleteTable
    assert!(
        read.get("old_tbl", "stale_key").unwrap().is_none(),
        "stale_key should have been removed by DeleteTable in batch"
    );
    assert!(
        read.get("old_tbl", "another").unwrap().is_none(),
        "another should have been removed by DeleteTable in batch"
    );
    // New key must be present
    assert_eq!(
        read.get("old_tbl", "new_key").unwrap(),
        Some(b"new_value".to_vec())
    );
    drop(read);

    // --- Mixed ops in one batch -------------------------------------------
    let tx = db.begin_write().unwrap();
    tx.batch_commit(vec![
        WriteOp::Insert {
            table_name: "mix".to_string(),
            key: "a".to_string(),
            value: b"1".to_vec(),
        },
        WriteOp::Insert {
            table_name: "mix".to_string(),
            key: "b".to_string(),
            value: b"2".to_vec(),
        },
        WriteOp::Remove {
            table_name: "mix".to_string(),
            key: "a".to_string(),
        },
        WriteOp::Insert {
            table_name: "mix".to_string(),
            key: "c".to_string(),
            value: b"3".to_vec(),
        },
    ])
    .unwrap();

    let read = db.begin_read().unwrap();
    assert!(read.get("mix", "a").unwrap().is_none());
    assert_eq!(read.get("mix", "b").unwrap(), Some(b"2".to_vec()));
    assert_eq!(read.get("mix", "c").unwrap(), Some(b"3".to_vec()));
    drop(read);

    // cleanup
    let tx = db.begin_write().unwrap();
    tx.batch_commit(vec![WriteOp::Clear]).unwrap();
}

/// Async version of [`test_batch_commit`].
#[cfg(all(feature = "async", feature = "transactional"))]
pub async fn test_async_batch_commit<D: keyvalue::AsyncTransactionalKVDB>(db: &D) {
    use keyvalue::{AsyncKVReadTransaction, AsyncKVWriteTransaction, WriteOp};

    // basic insert
    let tx = db.begin_write().await.unwrap();
    tx.batch_commit(vec![
        WriteOp::Insert {
            table_name: "t1".to_string(),
            key: "k1".to_string(),
            value: b"v1".to_vec(),
        },
        WriteOp::Insert {
            table_name: "t2".to_string(),
            key: "ka".to_string(),
            value: b"va".to_vec(),
        },
    ])
    .await
    .unwrap();

    let read = db.begin_read().await.unwrap();
    assert_eq!(read.get("t1", "k1").await.unwrap(), Some(b"v1".to_vec()));
    assert_eq!(read.get("t2", "ka").await.unwrap(), Some(b"va".to_vec()));
    drop(read);

    // remove
    let tx = db.begin_write().await.unwrap();
    tx.batch_commit(vec![WriteOp::Remove {
        table_name: "t1".to_string(),
        key: "k1".to_string(),
    }])
    .await
    .unwrap();

    let read = db.begin_read().await.unwrap();
    assert!(read.get("t1", "k1").await.unwrap().is_none());
    drop(read);

    // delete table + re-insert (tests the DeleteTable+Insert bug fix)
    let tx = db.begin_write().await.unwrap();
    tx.batch_commit(vec![WriteOp::Insert {
        table_name: "old_tbl".to_string(),
        key: "stale".to_string(),
        value: b"old".to_vec(),
    }])
    .await
    .unwrap();

    let tx = db.begin_write().await.unwrap();
    tx.batch_commit(vec![
        WriteOp::DeleteTable {
            table_name: "old_tbl".to_string(),
        },
        WriteOp::Insert {
            table_name: "old_tbl".to_string(),
            key: "fresh".to_string(),
            value: b"new".to_vec(),
        },
    ])
    .await
    .unwrap();

    let read = db.begin_read().await.unwrap();
    assert!(
        read.get("old_tbl", "stale").await.unwrap().is_none(),
        "stale entry must be gone after DeleteTable+Insert batch"
    );
    assert_eq!(
        read.get("old_tbl", "fresh").await.unwrap(),
        Some(b"new".to_vec())
    );
    drop(read);

    // clear
    let tx = db.begin_write().await.unwrap();
    tx.batch_commit(vec![WriteOp::Clear]).await.unwrap();

    let read = db.begin_read().await.unwrap();
    assert!(read.table_names().await.unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// batch_commit with requirements
// ---------------------------------------------------------------------------

/// An insert of `value` under `key` of `table_name`, for a batch.
#[cfg(feature = "transactional")]
pub fn insert_op(table_name: &str, key: &str, value: &[u8]) -> keyvalue::WriteOp {
    keyvalue::WriteOp::Insert {
        table_name: table_name.to_string(),
        key: key.to_string(),
        value: value.to_vec(),
    }
}

/// A removal of `key` of `table_name`, for a batch.
#[cfg(feature = "transactional")]
pub fn remove_op(table_name: &str, key: &str) -> keyvalue::WriteOp {
    keyvalue::WriteOp::Remove {
        table_name: table_name.to_string(),
        key: key.to_string(),
    }
}

/// A requirement that `key` of `table_name` holds `value` (`None`: is
/// absent), for a batch.
#[cfg(feature = "transactional")]
pub fn require_op(table_name: &str, key: &str, value: Option<&[u8]>) -> keyvalue::WriteOp {
    keyvalue::WriteOp::Require {
        table_name: table_name.to_string(),
        key: key.to_string(),
        value: value.map(<[u8]>::to_vec),
    }
}

/// The requirement `error` says did not hold: its source, if that is one.
#[cfg(feature = "transactional")]
pub fn failed_requirement(error: &std::io::Error) -> Option<&keyvalue::RequirementFailed> {
    std::error::Error::source(error)?.downcast_ref()
}

/// Asserts that `error` is the failure of the requirement on `key` of
/// `table_name`.
#[cfg(feature = "transactional")]
pub fn assert_requirement_failed(error: &std::io::Error, table_name: &str, key: &str) {
    let expected = keyvalue::RequirementFailed {
        table_name: table_name.to_string(),
        key: key.to_string(),
    };
    assert_eq!(failed_requirement(error), Some(&expected), "{error:?}");
}

/// Tests [`keyvalue::WriteOp::Require`] in
/// [`keyvalue::KVWriteTransaction::batch_commit`]:
/// * a batch whose requirement holds is applied whole;
/// * a batch whose requirement does not hold applies nothing, creates no
///   table, and fails with that requirement's
///   [`keyvalue::RequirementFailed`] as the source of its error;
/// * a requirement of `None` holds while the key is absent, in a table that
///   does not exist too, which it does not create;
/// * a batch held to two requirements applies only if both hold, and fails
///   with the first in the batch that does not;
/// * a requirement reads its key as the transaction holds it at that point
///   of the batch: with the operations before it applied, and with the
///   writes the transaction made before the batch.
#[cfg(feature = "transactional")]
pub fn test_batch_commit_require<D: keyvalue::TransactionalKVDB>(db: &D) {
    use keyvalue::{KVReadTransaction, KVWriteTransaction, WriteOp};

    let get = |table_name: &str, key: &str| db.begin_read().unwrap().get(table_name, key).unwrap();
    let has_table = |table_name: &str| {
        db.begin_read()
            .unwrap()
            .table_names()
            .unwrap()
            .iter()
            .any(|name| name == table_name)
    };
    let batch = |ops: Vec<WriteOp>| db.begin_write().unwrap().batch_commit(ops);

    batch(vec![
        insert_op("flags", "k", b"1"),
        insert_op("flags", "j", b"2"),
        insert_op("data", "a", b"a"),
    ])
    .unwrap();

    // --- a requirement that holds: the batch is applied whole --------------
    batch(vec![
        require_op("flags", "k", Some(b"1")),
        insert_op("data", "b", b"b"),
        remove_op("data", "a"),
    ])
    .unwrap();
    assert_eq!(get("data", "a"), None);
    assert_eq!(get("data", "b"), Some(b"b".to_vec()));

    // --- a requirement that does not hold: nothing is applied --------------
    let error = batch(vec![
        insert_op("data", "c", b"c"),
        require_op("flags", "k", Some(b"0")),
        remove_op("data", "b"),
        insert_op("other", "x", b"x"),
    ])
    .unwrap_err();
    assert_requirement_failed(&error, "flags", "k");
    assert_eq!(get("data", "c"), None);
    assert_eq!(get("data", "b"), Some(b"b".to_vec()));
    assert!(!has_table("other"));

    // --- `None`: the key must be absent -------------------------------------
    batch(vec![
        require_op("flags", "absent", None),
        insert_op("data", "d", b"d"),
    ])
    .unwrap();
    assert_eq!(get("data", "d"), Some(b"d".to_vec()));
    let error = batch(vec![
        require_op("flags", "k", None),
        insert_op("data", "e", b"e"),
    ])
    .unwrap_err();
    assert_requirement_failed(&error, "flags", "k");
    assert_eq!(get("data", "e"), None);
    // In a table that does not exist, which the requirement does not create.
    batch(vec![
        require_op("missing", "k", None),
        insert_op("data", "f", b"f"),
    ])
    .unwrap();
    assert_eq!(get("data", "f"), Some(b"f".to_vec()));
    let error = batch(vec![require_op("missing", "k", Some(b"1"))]).unwrap_err();
    assert_requirement_failed(&error, "missing", "k");
    assert!(!has_table("missing"));

    // --- two requirements ----------------------------------------------------
    batch(vec![
        require_op("flags", "k", Some(b"1")),
        require_op("flags", "j", Some(b"2")),
        insert_op("data", "g", b"g"),
    ])
    .unwrap();
    assert_eq!(get("data", "g"), Some(b"g".to_vec()));
    // The second does not hold.
    let error = batch(vec![
        require_op("flags", "k", Some(b"1")),
        insert_op("data", "h", b"h"),
        require_op("flags", "j", Some(b"0")),
    ])
    .unwrap_err();
    assert_requirement_failed(&error, "flags", "j");
    assert_eq!(get("data", "h"), None);
    // Neither holds: the error names the first.
    let error = batch(vec![
        require_op("flags", "k", Some(b"0")),
        require_op("flags", "j", Some(b"0")),
        insert_op("data", "h", b"h"),
    ])
    .unwrap_err();
    assert_requirement_failed(&error, "flags", "k");
    assert_eq!(get("data", "h"), None);

    // --- a requirement reads the operations before it in the batch ---------
    // A write before it.
    batch(vec![
        insert_op("flags", "k", b"2"),
        require_op("flags", "k", Some(b"2")),
        insert_op("data", "i", b"i"),
    ])
    .unwrap();
    assert_eq!(get("flags", "k"), Some(b"2".to_vec()));
    assert_eq!(get("data", "i"), Some(b"i".to_vec()));
    // A removal before it.
    batch(vec![
        remove_op("flags", "k"),
        require_op("flags", "k", None),
    ])
    .unwrap();
    assert_eq!(get("flags", "k"), None);
    // Not a write after it: it reads the value from before that write.
    batch(vec![
        require_op("flags", "j", Some(b"2")),
        insert_op("flags", "j", b"3"),
        require_op("flags", "j", Some(b"3")),
    ])
    .unwrap();
    assert_eq!(get("flags", "j"), Some(b"3".to_vec()));
    // A value an operation before it replaced no longer holds.
    let error = batch(vec![
        insert_op("flags", "j", b"4"),
        require_op("flags", "j", Some(b"3")),
        insert_op("data", "l", b"l"),
    ])
    .unwrap_err();
    assert_requirement_failed(&error, "flags", "j");
    assert_eq!(get("flags", "j"), Some(b"3".to_vec()));
    assert_eq!(get("data", "l"), None);
    // A table deleted before it holds nothing, until written again, and
    // then only what was written.
    batch(vec![
        WriteOp::DeleteTable {
            table_name: "flags".to_string(),
        },
        require_op("flags", "j", None),
        insert_op("flags", "n", b"1"),
        require_op("flags", "n", Some(b"1")),
        require_op("flags", "j", None),
    ])
    .unwrap();
    assert_eq!(get("flags", "j"), None);
    assert_eq!(get("flags", "n"), Some(b"1".to_vec()));

    // --- a requirement reads the transaction's writes before the batch -----
    let mut tx = db.begin_write().unwrap();
    tx.insert("flags", "own", b"o").unwrap();
    tx.batch_commit(vec![
        require_op("flags", "own", Some(b"o")),
        insert_op("data", "m", b"m"),
    ])
    .unwrap();
    assert_eq!(get("data", "m"), Some(b"m".to_vec()));

    // One that does not hold commits none of them, a table they create
    // included.
    let mut tx = db.begin_write().unwrap();
    tx.insert("data", "mine", b"m").unwrap();
    tx.insert("mine", "m", b"m").unwrap();
    let error = tx
        .batch_commit(vec![require_op("flags", "own", Some(b"x"))])
        .unwrap_err();
    assert_requirement_failed(&error, "flags", "own");
    assert_eq!(get("data", "mine"), None);
    assert!(!has_table("mine"));

    // --- a failed batch leaves the tables it deletes or clears --------------
    let error = batch(vec![
        WriteOp::DeleteTable {
            table_name: "data".to_string(),
        },
        WriteOp::Clear,
        insert_op("data", "fresh", b"f"),
        require_op("flags", "own", Some(b"x")),
    ])
    .unwrap_err();
    assert_requirement_failed(&error, "flags", "own");
    assert_eq!(get("data", "m"), Some(b"m".to_vec()));
    assert_eq!(get("data", "fresh"), None);
    assert_eq!(get("flags", "own"), Some(b"o".to_vec()));

    batch(vec![WriteOp::Clear]).unwrap();
}

/// Async version of [`test_batch_commit_require`].
#[cfg(all(feature = "async", feature = "transactional"))]
pub async fn test_async_batch_commit_require<D: keyvalue::AsyncTransactionalKVDB>(db: &D) {
    use keyvalue::{AsyncKVReadTransaction, AsyncKVWriteTransaction, WriteOp};

    async fn get<D: keyvalue::AsyncTransactionalKVDB>(
        db: &D,
        table_name: &str,
        key: &str,
    ) -> Option<Vec<u8>> {
        let read = db.begin_read().await.unwrap();
        read.get(table_name, key).await.unwrap()
    }
    async fn has_table<D: keyvalue::AsyncTransactionalKVDB>(db: &D, table_name: &str) -> bool {
        let read = db.begin_read().await.unwrap();
        read.table_names()
            .await
            .unwrap()
            .iter()
            .any(|name| name == table_name)
    }
    async fn batch<D: keyvalue::AsyncTransactionalKVDB>(
        db: &D,
        ops: Vec<WriteOp>,
    ) -> std::io::Result<()> {
        db.begin_write().await.unwrap().batch_commit(ops).await
    }

    batch(
        db,
        vec![
            insert_op("flags", "k", b"1"),
            insert_op("flags", "j", b"2"),
            insert_op("data", "a", b"a"),
        ],
    )
    .await
    .unwrap();

    // --- a requirement that holds: the batch is applied whole --------------
    batch(
        db,
        vec![
            require_op("flags", "k", Some(b"1")),
            insert_op("data", "b", b"b"),
            remove_op("data", "a"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(get(db, "data", "a").await, None);
    assert_eq!(get(db, "data", "b").await, Some(b"b".to_vec()));

    // --- a requirement that does not hold: nothing is applied --------------
    let error = batch(
        db,
        vec![
            insert_op("data", "c", b"c"),
            require_op("flags", "k", Some(b"0")),
            remove_op("data", "b"),
            insert_op("other", "x", b"x"),
        ],
    )
    .await
    .unwrap_err();
    assert_requirement_failed(&error, "flags", "k");
    assert_eq!(get(db, "data", "c").await, None);
    assert_eq!(get(db, "data", "b").await, Some(b"b".to_vec()));
    assert!(!has_table(db, "other").await);

    // --- `None`: the key must be absent -------------------------------------
    batch(
        db,
        vec![
            require_op("flags", "absent", None),
            insert_op("data", "d", b"d"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(get(db, "data", "d").await, Some(b"d".to_vec()));
    let error = batch(
        db,
        vec![require_op("flags", "k", None), insert_op("data", "e", b"e")],
    )
    .await
    .unwrap_err();
    assert_requirement_failed(&error, "flags", "k");
    assert_eq!(get(db, "data", "e").await, None);
    // In a table that does not exist, which the requirement does not create.
    batch(
        db,
        vec![
            require_op("missing", "k", None),
            insert_op("data", "f", b"f"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(get(db, "data", "f").await, Some(b"f".to_vec()));
    let error = batch(db, vec![require_op("missing", "k", Some(b"1"))])
        .await
        .unwrap_err();
    assert_requirement_failed(&error, "missing", "k");
    assert!(!has_table(db, "missing").await);

    // --- two requirements ----------------------------------------------------
    batch(
        db,
        vec![
            require_op("flags", "k", Some(b"1")),
            require_op("flags", "j", Some(b"2")),
            insert_op("data", "g", b"g"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(get(db, "data", "g").await, Some(b"g".to_vec()));
    // The second does not hold.
    let error = batch(
        db,
        vec![
            require_op("flags", "k", Some(b"1")),
            insert_op("data", "h", b"h"),
            require_op("flags", "j", Some(b"0")),
        ],
    )
    .await
    .unwrap_err();
    assert_requirement_failed(&error, "flags", "j");
    assert_eq!(get(db, "data", "h").await, None);
    // Neither holds: the error names the first.
    let error = batch(
        db,
        vec![
            require_op("flags", "k", Some(b"0")),
            require_op("flags", "j", Some(b"0")),
            insert_op("data", "h", b"h"),
        ],
    )
    .await
    .unwrap_err();
    assert_requirement_failed(&error, "flags", "k");
    assert_eq!(get(db, "data", "h").await, None);

    // --- a requirement reads the operations before it in the batch ---------
    // A write before it.
    batch(
        db,
        vec![
            insert_op("flags", "k", b"2"),
            require_op("flags", "k", Some(b"2")),
            insert_op("data", "i", b"i"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(get(db, "flags", "k").await, Some(b"2".to_vec()));
    assert_eq!(get(db, "data", "i").await, Some(b"i".to_vec()));
    // A removal before it.
    batch(
        db,
        vec![remove_op("flags", "k"), require_op("flags", "k", None)],
    )
    .await
    .unwrap();
    assert_eq!(get(db, "flags", "k").await, None);
    // Not a write after it: it reads the value from before that write.
    batch(
        db,
        vec![
            require_op("flags", "j", Some(b"2")),
            insert_op("flags", "j", b"3"),
            require_op("flags", "j", Some(b"3")),
        ],
    )
    .await
    .unwrap();
    assert_eq!(get(db, "flags", "j").await, Some(b"3".to_vec()));
    // A value an operation before it replaced no longer holds.
    let error = batch(
        db,
        vec![
            insert_op("flags", "j", b"4"),
            require_op("flags", "j", Some(b"3")),
            insert_op("data", "l", b"l"),
        ],
    )
    .await
    .unwrap_err();
    assert_requirement_failed(&error, "flags", "j");
    assert_eq!(get(db, "flags", "j").await, Some(b"3".to_vec()));
    assert_eq!(get(db, "data", "l").await, None);
    // A table deleted before it holds nothing, until written again, and
    // then only what was written.
    batch(
        db,
        vec![
            WriteOp::DeleteTable {
                table_name: "flags".to_string(),
            },
            require_op("flags", "j", None),
            insert_op("flags", "n", b"1"),
            require_op("flags", "n", Some(b"1")),
            require_op("flags", "j", None),
        ],
    )
    .await
    .unwrap();
    assert_eq!(get(db, "flags", "j").await, None);
    assert_eq!(get(db, "flags", "n").await, Some(b"1".to_vec()));

    // --- a requirement reads the transaction's writes before the batch -----
    let mut tx = db.begin_write().await.unwrap();
    tx.insert("flags", "own", b"o").await.unwrap();
    tx.batch_commit(vec![
        require_op("flags", "own", Some(b"o")),
        insert_op("data", "m", b"m"),
    ])
    .await
    .unwrap();
    assert_eq!(get(db, "data", "m").await, Some(b"m".to_vec()));

    // One that does not hold commits none of them, a table they create
    // included.
    let mut tx = db.begin_write().await.unwrap();
    tx.insert("data", "mine", b"m").await.unwrap();
    tx.insert("mine", "m", b"m").await.unwrap();
    let error = tx
        .batch_commit(vec![require_op("flags", "own", Some(b"x"))])
        .await
        .unwrap_err();
    assert_requirement_failed(&error, "flags", "own");
    assert_eq!(get(db, "data", "mine").await, None);
    assert!(!has_table(db, "mine").await);

    // --- a failed batch leaves the tables it deletes or clears --------------
    let error = batch(
        db,
        vec![
            WriteOp::DeleteTable {
                table_name: "data".to_string(),
            },
            WriteOp::Clear,
            insert_op("data", "fresh", b"f"),
            require_op("flags", "own", Some(b"x")),
        ],
    )
    .await
    .unwrap_err();
    assert_requirement_failed(&error, "flags", "own");
    assert_eq!(get(db, "data", "m").await, Some(b"m".to_vec()));
    assert_eq!(get(db, "data", "fresh").await, None);
    assert_eq!(get(db, "flags", "own").await, Some(b"o".to_vec()));

    batch(db, vec![WriteOp::Clear]).await.unwrap();
}

/// Tests that a [`keyvalue::WriteOp::Require`] is read when its batch
/// commits: a write committed after the batch's transaction began decides
/// it. For backends whose write transactions do not wait for one another.
#[cfg(feature = "transactional")]
pub fn test_batch_commit_require_reads_at_commit<D: keyvalue::TransactionalKVDB>(db: &D) {
    use keyvalue::{KVReadTransaction, KVWriteTransaction, WriteOp};

    let get = |table_name: &str, key: &str| db.begin_read().unwrap().get(table_name, key).unwrap();
    let batch = |ops: Vec<WriteOp>| db.begin_write().unwrap().batch_commit(ops);

    batch(vec![insert_op("flags", "k", b"1")]).unwrap();

    // The key changed after the transaction began: the batch, held to the
    // value from before, applies nothing.
    let tx = db.begin_write().unwrap();
    batch(vec![insert_op("flags", "k", b"2")]).unwrap();
    let error = tx
        .batch_commit(vec![
            require_op("flags", "k", Some(b"1")),
            insert_op("data", "a", b"a"),
        ])
        .unwrap_err();
    assert_requirement_failed(&error, "flags", "k");
    assert_eq!(get("data", "a"), None);
    assert_eq!(get("flags", "k"), Some(b"2".to_vec()));

    // Held to the value the other write left, it applies.
    let tx = db.begin_write().unwrap();
    batch(vec![insert_op("flags", "k", b"3")]).unwrap();
    tx.batch_commit(vec![
        require_op("flags", "k", Some(b"3")),
        insert_op("data", "a", b"a"),
    ])
    .unwrap();
    assert_eq!(get("data", "a"), Some(b"a".to_vec()));

    // A key another write removed is absent.
    let tx = db.begin_write().unwrap();
    batch(vec![remove_op("flags", "k")]).unwrap();
    tx.batch_commit(vec![
        require_op("flags", "k", None),
        insert_op("data", "b", b"b"),
    ])
    .unwrap();
    assert_eq!(get("data", "b"), Some(b"b".to_vec()));

    // A table another write deleted holds nothing.
    batch(vec![insert_op("flags", "k", b"4")]).unwrap();
    let tx = db.begin_write().unwrap();
    batch(vec![WriteOp::DeleteTable {
        table_name: "flags".to_string(),
    }])
    .unwrap();
    let error = tx
        .batch_commit(vec![
            require_op("flags", "k", Some(b"4")),
            insert_op("data", "c", b"c"),
        ])
        .unwrap_err();
    assert_requirement_failed(&error, "flags", "k");
    assert_eq!(get("data", "c"), None);

    batch(vec![WriteOp::Clear]).unwrap();
}

/// Async version of [`test_batch_commit_require_reads_at_commit`].
#[cfg(all(feature = "async", feature = "transactional"))]
pub async fn test_async_batch_commit_require_reads_at_commit<
    D: keyvalue::AsyncTransactionalKVDB,
>(
    db: &D,
) {
    use keyvalue::{AsyncKVReadTransaction, AsyncKVWriteTransaction, WriteOp};

    async fn get<D: keyvalue::AsyncTransactionalKVDB>(
        db: &D,
        table_name: &str,
        key: &str,
    ) -> Option<Vec<u8>> {
        let read = db.begin_read().await.unwrap();
        read.get(table_name, key).await.unwrap()
    }
    async fn batch<D: keyvalue::AsyncTransactionalKVDB>(
        db: &D,
        ops: Vec<WriteOp>,
    ) -> std::io::Result<()> {
        db.begin_write().await.unwrap().batch_commit(ops).await
    }

    batch(db, vec![insert_op("flags", "k", b"1")])
        .await
        .unwrap();

    // The key changed after the transaction began: the batch, held to the
    // value from before, applies nothing.
    let tx = db.begin_write().await.unwrap();
    batch(db, vec![insert_op("flags", "k", b"2")])
        .await
        .unwrap();
    let error = tx
        .batch_commit(vec![
            require_op("flags", "k", Some(b"1")),
            insert_op("data", "a", b"a"),
        ])
        .await
        .unwrap_err();
    assert_requirement_failed(&error, "flags", "k");
    assert_eq!(get(db, "data", "a").await, None);
    assert_eq!(get(db, "flags", "k").await, Some(b"2".to_vec()));

    // Held to the value the other write left, it applies.
    let tx = db.begin_write().await.unwrap();
    batch(db, vec![insert_op("flags", "k", b"3")])
        .await
        .unwrap();
    tx.batch_commit(vec![
        require_op("flags", "k", Some(b"3")),
        insert_op("data", "a", b"a"),
    ])
    .await
    .unwrap();
    assert_eq!(get(db, "data", "a").await, Some(b"a".to_vec()));

    // A key another write removed is absent.
    let tx = db.begin_write().await.unwrap();
    batch(db, vec![remove_op("flags", "k")]).await.unwrap();
    tx.batch_commit(vec![
        require_op("flags", "k", None),
        insert_op("data", "b", b"b"),
    ])
    .await
    .unwrap();
    assert_eq!(get(db, "data", "b").await, Some(b"b".to_vec()));

    // A table another write deleted holds nothing.
    batch(db, vec![insert_op("flags", "k", b"4")])
        .await
        .unwrap();
    let tx = db.begin_write().await.unwrap();
    batch(
        db,
        vec![WriteOp::DeleteTable {
            table_name: "flags".to_string(),
        }],
    )
    .await
    .unwrap();
    let error = tx
        .batch_commit(vec![
            require_op("flags", "k", Some(b"4")),
            insert_op("data", "c", b"c"),
        ])
        .await
        .unwrap_err();
    assert_requirement_failed(&error, "flags", "k");
    assert_eq!(get(db, "data", "c").await, None);

    batch(db, vec![WriteOp::Clear]).await.unwrap();
}

/// Tests that a requirement is read and its batch written in one step, with
/// batches from several threads at once: each adds one to a counter, held
/// to the value it read, and reads again when that value has changed. The
/// counter ends at the number of batches applied only if no two of them
/// were applied on the same value.
#[cfg(all(feature = "transactional", not(target_arch = "wasm32")))]
pub fn test_batch_commit_require_under_contention<D: keyvalue::TransactionalKVDB>(db: &D) {
    use keyvalue::{KVReadTransaction, KVWriteTransaction, WriteOp};

    const THREADS: u64 = 8;
    const ADDS: u64 = 50;

    let read = |db: &D| -> (Vec<u8>, u64) {
        let value = db
            .begin_read()
            .unwrap()
            .get("counter", "n")
            .unwrap()
            .unwrap();
        let n = u64::from_be_bytes(value.as_slice().try_into().unwrap());
        (value, n)
    };

    db.begin_write()
        .unwrap()
        .batch_commit(vec![insert_op("counter", "n", &0u64.to_be_bytes())])
        .unwrap();

    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| {
                let mut added = 0;
                while added < ADDS {
                    let (value, n) = read(db);
                    let result = db.begin_write().unwrap().batch_commit(vec![
                        require_op("counter", "n", Some(&value)),
                        insert_op("counter", "n", &(n + 1).to_be_bytes()),
                    ]);
                    match result {
                        Ok(()) => added += 1,
                        Err(error) if failed_requirement(&error).is_some() => {}
                        Err(error) => panic!("{error:?}"),
                    }
                }
            });
        }
    });

    assert_eq!(read(db).1, THREADS * ADDS);
    db.begin_write()
        .unwrap()
        .batch_commit(vec![WriteOp::Clear])
        .unwrap();
}

// ---------------------------------------------------------------------------
// try_recover — sync
// ---------------------------------------------------------------------------

/// Verifies that [`keyvalue::TransactionalKVDB::try_recover`] at minimum
/// does not return an error (the default is a no-op).
#[cfg(feature = "transactional")]
pub fn test_try_recover<D: keyvalue::TransactionalKVDB>(db: &D) {
    // The default implementation is a no-op; we only check it does not err.
    assert!(db.try_recover().is_ok());

    // Data must still be accessible after a no-op recovery.
    use keyvalue::{KVReadTransaction, KVWriteTransaction};
    let mut write = db.begin_write().unwrap();
    write.insert("recover_tbl", "k", b"v").unwrap();
    write.commit().unwrap();

    assert!(db.try_recover().is_ok());

    let read = db.begin_read().unwrap();
    assert_eq!(read.get("recover_tbl", "k").unwrap(), Some(b"v".to_vec()));
    drop(read);

    // Cleanup
    let mut write = db.begin_write().unwrap();
    write.clear().unwrap();
    write.commit().unwrap();
}

/// Async version of [`test_try_recover`].
#[cfg(all(feature = "async", feature = "transactional"))]
pub async fn test_async_try_recover<D: keyvalue::AsyncTransactionalKVDB>(db: &D) {
    use keyvalue::{AsyncKVReadTransaction, AsyncKVWriteTransaction};

    assert!(db.try_recover().await.is_ok());

    let mut write = db.begin_write().await.unwrap();
    write.insert("recover_tbl", "k", b"v").await.unwrap();
    write.commit().await.unwrap();

    assert!(db.try_recover().await.is_ok());

    let read = db.begin_read().await.unwrap();
    assert_eq!(
        read.get("recover_tbl", "k").await.unwrap(),
        Some(b"v".to_vec())
    );
    drop(read);

    let mut write = db.begin_write().await.unwrap();
    write.clear().await.unwrap();
    write.commit().await.unwrap();
}

/// Exercises [`keyvalue::KVReadTransaction::keys_range`] on read and
/// write transactions:
///
/// * Read tx: range + prefix + reverse + limit.
/// * Write tx: snapshot + pending inserts + pending tombstones + RYOW
///   (read-your-own-writes) under all four range knobs.
/// * `keys_paginated` routes through `keys_range`.
#[cfg(feature = "transactional")]
pub fn test_transactional_keys_range<D: keyvalue::TransactionalKVDB>(db: &D) {
    use keyvalue::{Bound, Direction, KVReadTransaction, KVWriteTransaction, KeyRange};

    // Seed: k1..k5 in "r".
    {
        let mut w = db.begin_write().unwrap();
        for i in 1u8..=5 {
            w.insert("r", &format!("k{i}"), &[i]).unwrap();
        }
        w.commit().unwrap();
    }

    // -- ReadTransaction ----------------------------------------------------
    {
        let r = db.begin_read().unwrap();
        let all = r.keys_range("r", KeyRange::all()).unwrap();
        assert_eq!(all, vec!["k1", "k2", "k3", "k4", "k5"]);

        let rev = r.keys_range("r", KeyRange::all().reverse()).unwrap();
        assert_eq!(rev, vec!["k5", "k4", "k3", "k2", "k1"]);

        let lim = r.keys_range("r", KeyRange::all().with_limit(3)).unwrap();
        assert_eq!(lim, vec!["k1", "k2", "k3"]);

        let bounded = r
            .keys_range(
                "r",
                KeyRange::all()
                    .with_lower(Bound::Included("k2".into()))
                    .with_upper(Bound::Excluded("k5".into())),
            )
            .unwrap();
        assert_eq!(bounded, vec!["k2", "k3", "k4"]);

        let paginated = r.keys_paginated("r", None, 2, Direction::Forward).unwrap();
        assert_eq!(paginated, vec!["k1", "k2"]);
    }

    // -- WriteTransaction with RYOW ----------------------------------------
    {
        let mut w = db.begin_write().unwrap();
        // tombstone k2 and k4, insert k0 (before everything) and k6 (after).
        w.remove("r", "k2").unwrap();
        w.remove("r", "k4").unwrap();
        w.insert("r", "k0", b"new").unwrap();
        w.insert("r", "k6", b"new").unwrap();

        let all = w.keys_range("r", KeyRange::all()).unwrap();
        assert_eq!(all, vec!["k0", "k1", "k3", "k5", "k6"]);

        let rev_lim = w
            .keys_range("r", KeyRange::all().reverse().with_limit(2))
            .unwrap();
        assert_eq!(rev_lim, vec!["k6", "k5"]);

        let bounded = w
            .keys_range(
                "r",
                KeyRange::all()
                    .with_lower(Bound::Included("k1".into()))
                    .with_upper(Bound::Excluded("k6".into())),
            )
            .unwrap();
        assert_eq!(bounded, vec!["k1", "k3", "k5"]);

        let paginated = w.keys_paginated("r", None, 3, Direction::Forward).unwrap();
        assert_eq!(paginated, vec!["k0", "k1", "k3"]);
        w.abort().unwrap();
    }

    // -- Cleanup -----------------------------------------------------------
    let mut w = db.begin_write().unwrap();
    w.clear().unwrap();
    w.commit().unwrap();
}

/// Async counterpart of [`test_transactional_keys_range`].
#[cfg(all(feature = "async", feature = "transactional"))]
pub async fn test_async_transactional_keys_range<D: keyvalue::AsyncTransactionalKVDB>(db: &D) {
    use keyvalue::{AsyncKVReadTransaction, AsyncKVWriteTransaction, Bound, Direction, KeyRange};

    {
        let mut w = db.begin_write().await.unwrap();
        for i in 1u8..=5 {
            w.insert("r", &format!("k{i}"), &[i]).await.unwrap();
        }
        w.commit().await.unwrap();
    }

    {
        let r = db.begin_read().await.unwrap();
        let all = r.keys_range("r", KeyRange::all()).await.unwrap();
        assert_eq!(all, vec!["k1", "k2", "k3", "k4", "k5"]);

        let rev = r.keys_range("r", KeyRange::all().reverse()).await.unwrap();
        assert_eq!(rev, vec!["k5", "k4", "k3", "k2", "k1"]);

        let bounded = r
            .keys_range(
                "r",
                KeyRange::all()
                    .with_lower(Bound::Included("k2".into()))
                    .with_upper(Bound::Excluded("k5".into())),
            )
            .await
            .unwrap();
        assert_eq!(bounded, vec!["k2", "k3", "k4"]);

        let paginated = r
            .keys_paginated("r", None, 2, Direction::Forward)
            .await
            .unwrap();
        assert_eq!(paginated, vec!["k1", "k2"]);
    }

    {
        let mut w = db.begin_write().await.unwrap();
        w.remove("r", "k2").await.unwrap();
        w.remove("r", "k4").await.unwrap();
        w.insert("r", "k0", b"new").await.unwrap();
        w.insert("r", "k6", b"new").await.unwrap();

        let all = w.keys_range("r", KeyRange::all()).await.unwrap();
        assert_eq!(all, vec!["k0", "k1", "k3", "k5", "k6"]);

        let rev_lim = w
            .keys_range("r", KeyRange::all().reverse().with_limit(2))
            .await
            .unwrap();
        assert_eq!(rev_lim, vec!["k6", "k5"]);

        let bounded = w
            .keys_range(
                "r",
                KeyRange::all()
                    .with_lower(Bound::Included("k1".into()))
                    .with_upper(Bound::Excluded("k6".into())),
            )
            .await
            .unwrap();
        assert_eq!(bounded, vec!["k1", "k3", "k5"]);

        let paginated = w
            .keys_paginated("r", None, 3, Direction::Forward)
            .await
            .unwrap();
        assert_eq!(paginated, vec!["k0", "k1", "k3"]);
        w.abort().await.unwrap();
    }

    let mut w = db.begin_write().await.unwrap();
    w.clear().await.unwrap();
    w.commit().await.unwrap();
}

// ---------------------------------------------------------------------------
// compact — sync
// ---------------------------------------------------------------------------

const COMPACT_TABLES: [&str; 2] = ["compact_a", "compact_b"];
const COMPACT_ROWS: usize = 60;

fn compact_key(i: usize) -> String {
    format!("key-{i:05}")
}

fn compact_first(i: usize) -> Vec<u8> {
    format!("first-{i}").into_bytes()
}

fn compact_second(i: usize) -> Vec<u8> {
    format!("second-{i}").into_bytes()
}

/// What the row `i` of the table at `table_index` holds once the compact
/// tests have written every row, then removed every third row of the first
/// table and replaced every third.
fn compact_expected(table_index: usize, i: usize) -> Option<Vec<u8>> {
    match (table_index, i % 3) {
        (0, 0) => None,
        (0, 1) => Some(compact_second(i)),
        _ => Some(compact_first(i)),
    }
}

/// The rows of the table at `table_index` after those writes, in key order.
fn compact_expected_rows(table_index: usize) -> Vec<(String, Vec<u8>)> {
    (0..COMPACT_ROWS)
        .filter_map(|i| compact_expected(table_index, i).map(|value| (compact_key(i), value)))
        .collect()
}

fn check_compact_rows<D: keyvalue::KeyValueDB>(db: &D) {
    for (table_index, table) in COMPACT_TABLES.iter().enumerate() {
        let mut stored = db.iter(table).unwrap();
        stored.sort();
        assert_eq!(stored, compact_expected_rows(table_index));
        for i in 0..COMPACT_ROWS {
            assert_eq!(
                db.get(table, &compact_key(i)).unwrap(),
                compact_expected(table_index, i)
            );
        }
    }
}

/// Tests `compact` on any [`keyvalue::KeyValueDB`]: an empty database
/// takes it, every entry reads back the same after it, removed entries stay
/// removed, a second call changes nothing, and writes go on afterwards.
///
/// Assumes the database is **empty** on entry and cleans up after itself.
pub fn test_compact<D: keyvalue::KeyValueDB>(db: &D) {
    db.compact().unwrap();
    assert!(db.table_names().unwrap().is_empty());

    for table in COMPACT_TABLES {
        for i in 0..COMPACT_ROWS {
            db.insert(table, &compact_key(i), &compact_first(i))
                .unwrap();
        }
    }
    for i in 0..COMPACT_ROWS {
        match i % 3 {
            0 => {
                db.remove(COMPACT_TABLES[0], &compact_key(i)).unwrap();
            }
            1 => {
                db.insert(COMPACT_TABLES[0], &compact_key(i), &compact_second(i))
                    .unwrap();
            }
            _ => {}
        }
    }
    check_compact_rows(db);

    db.compact().unwrap();
    check_compact_rows(db);

    db.compact().unwrap();
    check_compact_rows(db);

    assert!(
        db.insert(COMPACT_TABLES[0], &compact_key(0), &compact_second(0))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        db.remove(COMPACT_TABLES[0], &compact_key(0)).unwrap(),
        Some(compact_second(0))
    );
    check_compact_rows(db);

    db.clear().unwrap();
    db.compact().unwrap();
    assert!(db.table_names().unwrap().is_empty());
}

/// Bytes that no compressor shrinks, different for every `i`.
#[cfg(not(target_arch = "wasm32"))]
fn incompressible(i: usize) -> Vec<u8> {
    let mut state = (i as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut out = Vec::with_capacity(1024);
    while out.len() < 1024 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.extend_from_slice(&state.to_le_bytes());
    }
    out
}

/// The bytes of the files under `dir` that `counts` accepts.
#[cfg(not(target_arch = "wasm32"))]
pub fn file_bytes(dir: &std::path::Path, counts: &dyn Fn(&std::path::Path) -> bool) -> u64 {
    let mut bytes = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            bytes += file_bytes(&path, counts);
        } else if counts(&path) {
            bytes += std::fs::metadata(&path).unwrap().len();
        }
    }
    bytes
}

/// Rows of the big table the space tests write.
#[cfg(not(target_arch = "wasm32"))]
const BIG_ROWS: usize = 2_000;

/// Writes the big table and a small one of one row, flushes both, and
/// returns what `stored` then measures: the files that hold the entries.
#[cfg(not(target_arch = "wasm32"))]
fn store_a_big_and_a_small_table<D: keyvalue::KeyValueDB>(db: &D, stored: &dyn Fn() -> u64) -> u64 {
    for i in 0..BIG_ROWS {
        db.insert("big", &compact_key(i), &incompressible(i))
            .unwrap();
    }
    db.insert("small", "key", b"value").unwrap();
    db.flush().unwrap();
    stored()
}

/// Tests that `compact` gives disk space back over two calls, with nine
/// rows in ten of a table removed while they are still in memory. The
/// first call writes the removals out and leaves no second copy of the
/// table on disk. The second, made with one more entry in memory, leaves
/// less than half of what the full table took.
///
/// Assumes the database is **empty** on entry.
#[cfg(not(target_arch = "wasm32"))]
pub fn test_compact_gives_space_back<D: keyvalue::KeyValueDB>(db: &D, stored: &dyn Fn() -> u64) {
    let kept = |i: usize| i.is_multiple_of(10);
    let full = store_a_big_and_a_small_table(db, stored);

    for i in (0..BIG_ROWS).filter(|i| !kept(*i)) {
        db.remove("big", &compact_key(i)).unwrap();
    }
    db.compact().unwrap();
    db.flush().unwrap();
    let after_one = stored();
    assert!(
        after_one <= full + full / 10,
        "{after_one} bytes on disk after one call, {full} before the removals"
    );

    db.insert("small", "another key", b"value").unwrap();
    db.compact().unwrap();
    let after_two = stored();
    assert!(
        after_two < full / 2,
        "{after_two} bytes on disk after two calls, {full} before the removals"
    );
    for i in 0..BIG_ROWS {
        assert_eq!(
            db.get("big", &compact_key(i)).unwrap(),
            kept(i).then(|| incompressible(i))
        );
    }
}

/// Tests that calls of `compact` do not pile up copies of what is stored.
/// Over rounds of removals, each followed by a call, the files measured by
/// `stored` never take more than the full tables did; and calls made with
/// nothing in memory leave them as they are.
///
/// Assumes the database is **empty** on entry.
#[cfg(not(target_arch = "wasm32"))]
pub fn test_compact_does_not_pile_up_copies<D: keyvalue::KeyValueDB>(
    db: &D,
    stored: &dyn Fn() -> u64,
) {
    const ROUNDS: usize = 6;
    const REMOVED_A_ROUND: usize = 100;
    let full = store_a_big_and_a_small_table(db, stored);
    let ceiling = full + full / 10;

    for round in 0..ROUNDS {
        for i in round * REMOVED_A_ROUND..(round + 1) * REMOVED_A_ROUND {
            db.remove("big", &compact_key(i)).unwrap();
        }
        db.compact().unwrap();
        let at_return = stored();
        assert!(
            at_return <= ceiling,
            "round {round}: {at_return} bytes on disk, {full} with every row"
        );
        db.flush().unwrap();
    }

    let settled = stored();
    for call in 0..3 {
        db.compact().unwrap();
        let after = stored();
        assert!(
            after <= settled + full / 100,
            "call {call} with nothing in memory: {after} bytes on disk, {settled} before it"
        );
    }
    for i in 0..BIG_ROWS {
        assert_eq!(
            db.get("big", &compact_key(i)).unwrap(),
            (i >= ROUNDS * REMOVED_A_ROUND).then(|| incompressible(i))
        );
    }
}

/// Tests the same on a database of one table, where the files a call
/// replaced may wait for the next call: over rounds of removals, each
/// followed by a call, the files measured by `stored` never take more than
/// twice what the full table did.
///
/// Assumes the database is **empty** on entry.
#[cfg(not(target_arch = "wasm32"))]
pub fn test_compact_keeps_at_most_one_replaced_copy_of_a_lone_table<D: keyvalue::KeyValueDB>(
    db: &D,
    stored: &dyn Fn() -> u64,
) {
    const ROUNDS: usize = 6;
    const REMOVED_A_ROUND: usize = 100;
    for i in 0..BIG_ROWS {
        db.insert("big", &compact_key(i), &incompressible(i))
            .unwrap();
    }
    db.flush().unwrap();
    let full = stored();
    let ceiling = 2 * full + full / 10;

    for round in 0..ROUNDS {
        for i in round * REMOVED_A_ROUND..(round + 1) * REMOVED_A_ROUND {
            db.remove("big", &compact_key(i)).unwrap();
        }
        db.compact().unwrap();
        let at_return = stored();
        assert!(
            at_return <= ceiling,
            "round {round}: {at_return} bytes on disk, {full} with every row"
        );
        db.flush().unwrap();
    }

    let settled = stored();
    for call in 0..3 {
        db.compact().unwrap();
        let after = stored();
        assert!(
            after <= settled + full / 100,
            "call {call} with nothing in memory: {after} bytes on disk, {settled} before it"
        );
    }
}

/// Tests that entries committed while `compact` runs are all kept: a
/// second thread writes rows from before the call until after it returns.
///
/// Assumes the database is **empty** on entry.
#[cfg(not(target_arch = "wasm32"))]
pub fn test_compact_keeps_concurrent_writes<D: keyvalue::KeyValueDB>(db: &D) {
    use std::sync::atomic::{AtomicBool, Ordering};

    for i in 0..BIG_ROWS {
        db.insert("big", &compact_key(i), &incompressible(i))
            .unwrap();
    }
    for i in (0..BIG_ROWS).step_by(2) {
        db.remove("big", &compact_key(i)).unwrap();
    }

    let stop = AtomicBool::new(false);
    let (under_way, writer_under_way) = std::sync::mpsc::channel();
    let written = std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut written = 0;
            while !stop.load(Ordering::Relaxed) {
                db.insert("late", &compact_key(written), &compact_first(written))
                    .unwrap();
                written += 1;
                if written == 1 {
                    under_way.send(()).unwrap();
                }
            }
            written
        });
        writer_under_way.recv().unwrap();
        db.compact().unwrap();
        stop.store(true, Ordering::Relaxed);
        writer.join().unwrap()
    });

    assert_eq!(db.keys("late").unwrap().len(), written);
    for i in 0..written {
        assert_eq!(
            db.get("late", &compact_key(i)).unwrap(),
            Some(compact_first(i))
        );
    }
    for i in 0..BIG_ROWS {
        assert_eq!(
            db.get("big", &compact_key(i)).unwrap(),
            (i % 2 == 1).then(|| incompressible(i))
        );
    }
}

/// Tests that a read transaction opened before entries are removed still
/// reads them after two calls of `compact`, the second made once the
/// removals are on disk and one more entry is in memory, while the
/// database itself no longer reads them.
///
/// Assumes the database is **empty** on entry.
#[cfg(all(feature = "transactional", not(target_arch = "wasm32")))]
pub fn test_compact_keeps_what_a_read_transaction_reads<D>(db: &D)
where
    D: keyvalue::KeyValueDB + keyvalue::TransactionalKVDB,
{
    use keyvalue::KVReadTransaction;

    for i in 0..COMPACT_ROWS {
        db.insert("held", &compact_key(i), &compact_first(i))
            .unwrap();
    }
    db.flush().unwrap();

    let read = db.begin_read().unwrap();
    for i in 0..COMPACT_ROWS {
        db.remove("held", &compact_key(i)).unwrap();
    }
    db.compact().unwrap();
    db.flush().unwrap();
    db.insert("other", "key", b"value").unwrap();
    db.compact().unwrap();

    for i in 0..COMPACT_ROWS {
        assert_eq!(
            read.get("held", &compact_key(i)).unwrap(),
            Some(compact_first(i))
        );
    }
    assert_eq!(read.iter("held").unwrap().len(), COMPACT_ROWS);
    drop(read);

    for i in 0..COMPACT_ROWS {
        assert!(db.get("held", &compact_key(i)).unwrap().is_none());
    }
}

/// Tests that one call of `compact`, made once a read transaction that kept
/// removed rows has closed, gives their space back. The rows and their
/// removals reach the last level of the store together while the
/// transaction keeps them, so the call has to rewrite that level. RocksDB
/// does; other backends give that space back over later calls.
///
/// Assumes the database is **empty** on entry.
#[cfg(all(
    feature = "transactional",
    feature = "rocksdb",
    not(target_arch = "wasm32")
))]
pub fn test_compact_rewrites_the_last_level_a_closed_read_transaction_kept<D>(
    db: &D,
    stored: &dyn Fn() -> u64,
) where
    D: keyvalue::KeyValueDB + keyvalue::TransactionalKVDB,
{
    let kept = |i: usize| i.is_multiple_of(10);
    for i in 0..BIG_ROWS {
        db.insert("big", &compact_key(i), &incompressible(i))
            .unwrap();
    }
    db.flush().unwrap();
    db.compact().unwrap();
    let full = stored();

    let read = db.begin_read().unwrap();
    for i in (0..BIG_ROWS).filter(|i| !kept(*i)) {
        db.remove("big", &compact_key(i)).unwrap();
    }
    db.compact().unwrap();
    drop(read);

    db.compact().unwrap();
    let after = stored();
    assert!(
        after < full / 2,
        "{after} bytes on disk after the call, {full} before the removals"
    );
    for i in 0..BIG_ROWS {
        assert_eq!(
            db.get("big", &compact_key(i)).unwrap(),
            kept(i).then(|| incompressible(i))
        );
    }
}

// ---------------------------------------------------------------------------
// compact — async
// ---------------------------------------------------------------------------

#[cfg(feature = "async")]
async fn check_async_compact_rows<D: keyvalue::AsyncKeyValueDB>(db: &D) {
    for (table_index, table) in COMPACT_TABLES.iter().enumerate() {
        let mut stored = db.iter(table).await.unwrap();
        stored.sort();
        assert_eq!(stored, compact_expected_rows(table_index));
        for i in 0..COMPACT_ROWS {
            assert_eq!(
                db.get(table, &compact_key(i)).await.unwrap(),
                compact_expected(table_index, i)
            );
        }
    }
}

/// Async version of [`test_compact`].
#[cfg(feature = "async")]
pub async fn test_async_compact<D: keyvalue::AsyncKeyValueDB>(db: &D) {
    db.compact().await.unwrap();
    assert!(db.table_names().await.unwrap().is_empty());

    for table in COMPACT_TABLES {
        for i in 0..COMPACT_ROWS {
            db.insert(table, &compact_key(i), &compact_first(i))
                .await
                .unwrap();
        }
    }
    for i in 0..COMPACT_ROWS {
        match i % 3 {
            0 => {
                db.remove(COMPACT_TABLES[0], &compact_key(i)).await.unwrap();
            }
            1 => {
                db.insert(COMPACT_TABLES[0], &compact_key(i), &compact_second(i))
                    .await
                    .unwrap();
            }
            _ => {}
        }
    }
    check_async_compact_rows(db).await;

    db.compact().await.unwrap();
    check_async_compact_rows(db).await;

    db.compact().await.unwrap();
    check_async_compact_rows(db).await;

    assert!(
        db.insert(COMPACT_TABLES[0], &compact_key(0), &compact_second(0))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        db.remove(COMPACT_TABLES[0], &compact_key(0)).await.unwrap(),
        Some(compact_second(0))
    );
    check_async_compact_rows(db).await;

    db.clear().await.unwrap();
    db.compact().await.unwrap();
    assert!(db.table_names().await.unwrap().is_empty());
}
