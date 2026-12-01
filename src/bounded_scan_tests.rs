//! A read of the keys under a prefix, or of any key range, visits the keys
//! of the range alone, however many keys the table holds before and after
//! it: in a backend's own reads, in its read transactions, and in its write
//! transactions, their own writes included.
//!
//! [`visits`] counts the keys each read takes from storage or from a
//! transaction's own writes. A read visits the keys of its range, and a
//! backend whose scans have no bounds of their own may read past the range
//! one key at each end, to find where it ends.

use core::fmt::Debug;

use crate::{
    Direction, KVReadTransaction, KVWriteTransaction, KeyRange, KeyValueDB, TransactionalKVDB,
    range::visits,
};

const TABLE: &str = "by_prefix";
const PREFIX: &str = "b:";
/// The keys under [`PREFIX`] the table holds.
const UNDER: [&str; 3] = ["b:1", "b:2", "b:3"];
/// Keys on each side of the prefix's.
const AROUND: usize = 300;

/// `UNDER`, and `AROUND` keys on each side of them, the nearest included:
/// the prefix without its last character, and the first key past every key
/// under the prefix.
fn seed<D: TransactionalKVDB>(db: &D) {
    let mut tx = db.begin_write().unwrap();
    for i in 0..AROUND {
        tx.insert(TABLE, &format!("a{i:04}"), b"before").unwrap();
        tx.insert(TABLE, &format!("c{i:04}"), b"after").unwrap();
    }
    tx.insert(TABLE, "b", b"before").unwrap();
    tx.insert(TABLE, "b;", b"after").unwrap();
    for key in UNDER {
        tx.insert(TABLE, key, b"under").unwrap();
    }
    tx.commit().unwrap();
    visits::take();
}

fn strings(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|key| key.to_string()).collect()
}

fn rows(keys: &[&str]) -> Vec<(String, Vec<u8>)> {
    keys.iter()
        .map(|key| (key.to_string(), b"under".to_vec()))
        .collect()
}

/// Runs `read`, which must answer `want`, and checks it visited from
/// `least` to `most` keys, those of its range, and at most `slack` more.
#[track_caller]
fn assert_reads_its_range<T: PartialEq + Debug>(
    what: &str,
    (least, most, slack): (u64, u64, u64),
    want: T,
    read: impl FnOnce() -> T,
) {
    visits::take();
    let got = read();
    let visited = visits::take();
    assert_eq!(got, want, "{what}");
    assert!(
        (least..=most + slack).contains(&visited),
        "{what}: visited {visited} keys, {least} to {most} of them in its range"
    );
}

/// The reads of the keys under [`PREFIX`] each reader offers, a backend and
/// its transactions alike, over a table [`seed`] filled.
macro_rules! check_prefix_reads {
    ($label:expr, $reader:expr, $slack:expr) => {{
        let r = $reader;
        let label = $label;
        let n = |keys: u64| (keys, keys, $slack);
        assert_reads_its_range(
            &format!("{label}: keys_range"),
            n(3),
            strings(&UNDER),
            || r.keys_range(TABLE, KeyRange::prefix(PREFIX)).unwrap(),
        );
        assert_reads_its_range(&format!("{label}: iter_range"), n(3), rows(&UNDER), || {
            r.iter_range(TABLE, KeyRange::prefix(PREFIX)).unwrap()
        });
        assert_reads_its_range(
            &format!("{label}: iter_range, reverse"),
            n(3),
            rows(&["b:3", "b:2", "b:1"]),
            || {
                r.iter_range(TABLE, KeyRange::prefix(PREFIX).reverse())
                    .unwrap()
            },
        );
        assert_reads_its_range(
            &format!("{label}: keys_range, limited"),
            n(2),
            strings(&["b:1", "b:2"]),
            || {
                r.keys_range(TABLE, KeyRange::prefix(PREFIX).with_limit(2))
                    .unwrap()
            },
        );
        assert_reads_its_range(
            &format!("{label}: keys_range, from a cursor before the prefix"),
            n(3),
            strings(&UNDER),
            || {
                r.keys_range(TABLE, KeyRange::prefix(PREFIX).start_after("a0001"))
                    .unwrap()
            },
        );
        assert_reads_its_range(
            &format!("{label}: keys_range, a prefix set with no bound"),
            n(3),
            strings(&UNDER),
            || {
                r.keys_range(TABLE, KeyRange::all().with_prefix(PREFIX))
                    .unwrap()
            },
        );
        assert_reads_its_range(
            &format!("{label}: keys_range, a reverse prefix set with no bound"),
            n(3),
            strings(&["b:3", "b:2", "b:1"]),
            || {
                r.keys_range(TABLE, KeyRange::all().with_prefix(PREFIX).reverse())
                    .unwrap()
            },
        );
        assert_reads_its_range(
            &format!("{label}: iter_from_prefix"),
            n(3),
            rows(&UNDER),
            || r.iter_from_prefix(TABLE, PREFIX).unwrap(),
        );
        assert_reads_its_range(
            &format!("{label}: iter_from_prefix_paginated, reverse"),
            n(2),
            rows(&["b:3", "b:2"]),
            || {
                r.iter_from_prefix_paginated(TABLE, PREFIX, None, 2, Direction::Reverse)
                    .unwrap()
            },
        );
        assert_reads_its_range(
            &format!("{label}: keys_range past the prefix"),
            n(0),
            Vec::<String>::new(),
            || {
                r.keys_range(TABLE, KeyRange::prefix(PREFIX).start_after("b;"))
                    .unwrap()
            },
        );
    }};
}

/// The prefix reads of `db` itself, of a read transaction, and of a write
/// transaction, before and after it writes under the prefix and around it.
///
/// `slack` is how many keys past its range a read of `db` may visit.
fn check_backend<D: KeyValueDB + TransactionalKVDB>(label: &str, db: &D, slack: u64) {
    seed(db);
    check_prefix_reads!(label.to_string(), db, slack);
    let read = db.begin_read().unwrap();
    check_prefix_reads!(format!("{label} read transaction"), &read, slack);
    drop(read);

    let mut write = db.begin_write().unwrap();
    check_prefix_reads!(format!("{label} write transaction"), &write, slack);

    // Own writes on each side of the prefix and under it: a read under the
    // prefix visits the keys under it as the transaction sees them, and at
    // most the stored ones and the own writes under it, a removal included.
    for i in 0..AROUND {
        write
            .insert(TABLE, &format!("a9{i:04}"), b"before")
            .unwrap();
        write.insert(TABLE, &format!("c9{i:04}"), b"after").unwrap();
    }
    write.insert(TABLE, "b;0", b"after").unwrap();
    write.insert(TABLE, "b:4", b"under").unwrap();
    write.remove(TABLE, "b:1").unwrap();
    visits::take();
    assert_reads_its_range(
        &format!("{label} write transaction, own writes: keys_range"),
        (3, 5, slack),
        strings(&["b:2", "b:3", "b:4"]),
        || write.keys_range(TABLE, KeyRange::prefix(PREFIX)).unwrap(),
    );
    assert_reads_its_range(
        &format!("{label} write transaction, own writes: iter_range, reverse"),
        (3, 5, slack),
        rows(&["b:4", "b:3", "b:2"]),
        || {
            write
                .iter_range(TABLE, KeyRange::prefix(PREFIX).reverse())
                .unwrap()
        },
    );
    assert_reads_its_range(
        &format!("{label} write transaction, own writes: iter_from_prefix"),
        (3, 5, slack),
        rows(&["b:2", "b:3", "b:4"]),
        || write.iter_from_prefix(TABLE, PREFIX).unwrap(),
    );
    write.abort().unwrap();
}

#[cfg(feature = "in-memory")]
#[test]
fn in_memory_prefix_reads_visit_the_prefix_alone() {
    check_backend("in-memory", &crate::in_memory::InMemoryDB::new(), 0);
}

#[cfg(feature = "fjall")]
#[test]
fn fjall_prefix_reads_visit_the_prefix_alone() {
    let dir = tempfile::tempdir().unwrap();
    check_backend(
        "fjall",
        &crate::fjall::FjallDB::open(dir.path()).unwrap(),
        0,
    );
}

#[cfg(feature = "redb")]
#[test]
fn redb_prefix_reads_visit_the_prefix_alone() {
    let dir = tempfile::tempdir().unwrap();
    let db = crate::redb::RedbDB::open(&dir.path().join("db.redb")).unwrap();
    check_backend("redb", &db, 0);
}

/// RocksDB's iterators are opened at a seek with no bounds, so a scan reads
/// the key at each end of its range that ends it.
#[cfg(feature = "rocksdb")]
#[test]
fn rocksdb_prefix_reads_visit_the_prefix_alone() {
    let dir = tempfile::tempdir().unwrap();
    check_backend(
        "rocksdb",
        &crate::rocksdb::RocksDB::open(dir.path()).unwrap(),
        2,
    );
}
