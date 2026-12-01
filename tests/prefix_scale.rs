//! A read of the keys under one hash's prefix, in a fjall table of millions
//! of other hashes' rows, takes as long as it does in a small table: the read
//! seeks to the prefix and stops at its end, in a read transaction, in a
//! write transaction that has written under the prefix, and on the database
//! itself.
//!
//! The table is keyed by hashes: a row keyed by each hash (`0x` and 64 hex
//! digits, spread evenly), and the rows of one hash's entries under
//! `{hash}:`. `KEYVALUE_SCALE_ROWS` sets how many hashes the large table
//! holds (21,157,296 by default), and
//! `KEYVALUE_SCALE_DIR` where it is written: a directory on disk, as the
//! table takes gigabytes. Run in a release build:
//!
//! ```text
//! KEYVALUE_SCALE_DIR=<dir> cargo test --release --features fjall,transactional \
//!     --test prefix_scale -- --ignored --nocapture
//! ```
#![cfg(all(
    feature = "fjall",
    feature = "transactional",
    not(target_arch = "wasm32")
))]

use std::time::{Duration, Instant};

use keyvalue::{
    KVReadTransaction, KVWriteTransaction, KeyRange, KeyValueDB, TransactionalKVDB, WriteOp,
    fjall::FjallDB,
};

const TABLE: &str = "by_hash";
/// The hash whose entries are read: it sorts past 56% of the others.
const HASH: &str = "0x904755c4d1d9c4bd3eb5e8b7f1a6d0c2b9e8f7a6d5c4b3a2918f7e6d5c4bffe0";
const BATCH: usize = 250_000;

/// The `n`th hash of a table: evenly spread over the key space.
fn hash(n: u64) -> String {
    let mut state = n.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x5851_f42d_4c95_7f2d;
    let mut next = || {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    };
    format!(
        "0x{:016x}{:016x}{:016x}{:016x}",
        next(),
        next(),
        next(),
        next()
    )
}

/// A database whose table holds a row for each of `rows` hashes and
/// [`HASH`]'s rows; how many of the other hashes sort before [`HASH`].
fn table_of(dir: &std::path::Path, rows: u64) -> (FjallDB, u64) {
    let db = FjallDB::open(dir).unwrap();
    let mut before = 0;
    let mut n = 0;
    while n < rows {
        // Written as a batch: an insert would read each key's old value first.
        let mut batch = Vec::with_capacity(BATCH);
        for _ in 0..BATCH.min((rows - n) as usize) {
            let key = hash(n);
            before += u64::from(key.as_str() < HASH);
            batch.push(WriteOp::Insert {
                table_name: TABLE.to_string(),
                key,
                value: vec![0xa1, 0x64, 0x6e, 0x6f, 0x64, 0x65, 0xf6],
            });
            n += 1;
        }
        db.begin_write().unwrap().batch_commit(batch).unwrap();
    }
    let mut tx = db.begin_write().unwrap();
    tx.insert(TABLE, HASH, &[0xa1]).unwrap();
    tx.insert(TABLE, &format!("{HASH}:node"), &[0xf6]).unwrap();
    tx.commit().unwrap();
    (db, before)
}

/// The fastest of `read`'s runs, run until 20 have run or a second has
/// passed; and its answer.
fn fastest<T>(mut read: impl FnMut() -> T) -> (Duration, T) {
    let started = Instant::now();
    let mut best = Duration::MAX;
    let mut answer;
    let mut runs = 0;
    loop {
        let at = Instant::now();
        answer = read();
        best = best.min(at.elapsed());
        runs += 1;
        if runs >= 20 || started.elapsed() > Duration::from_secs(1) {
            return (best, answer);
        }
    }
}

/// The fastest read of [`HASH`]'s entries in `db`: on the database, in
/// a read transaction, and in a write transaction that wrote one more of
/// them.
fn read_times(db: &FjallDB) -> [Duration; 3] {
    let prefix = format!("{HASH}:");
    let want = vec![format!("{HASH}:node")];

    let (on_db, keys) = fastest(|| {
        db.keys_range(TABLE, KeyRange::prefix(prefix.as_str()))
            .unwrap()
    });
    assert_eq!(keys, want);

    let read = db.begin_read().unwrap();
    let (in_read, keys) = fastest(|| {
        read.keys_range(TABLE, KeyRange::prefix(prefix.as_str()))
            .unwrap()
    });
    assert_eq!(keys, want);
    drop(read);

    let mut write = db.begin_write().unwrap();
    write
        .insert(TABLE, &format!("{HASH}:secret"), &[0xf6])
        .unwrap();
    let (in_write, keys) = fastest(|| {
        write
            .keys_range(TABLE, KeyRange::prefix(prefix.as_str()))
            .unwrap()
    });
    assert_eq!(keys, [format!("{HASH}:node"), format!("{HASH}:secret")]);
    write.abort().unwrap();

    [on_db, in_read, in_write]
}

#[test]
#[ignore = "writes a table of millions of rows: run in a release build, see the module"]
fn a_prefix_read_takes_as_long_in_millions_of_rows_as_in_a_thousand() {
    let rows: u64 = std::env::var("KEYVALUE_SCALE_ROWS")
        .ok()
        .and_then(|rows| rows.parse().ok())
        .unwrap_or(21_157_296);
    let base = std::env::var_os("KEYVALUE_SCALE_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);

    let small_dir = tempfile::tempdir_in(&base).unwrap();
    let (small, _) = table_of(small_dir.path(), 1_000);
    let small_times = read_times(&small);

    let large_dir = tempfile::tempdir_in(&base).unwrap();
    let written = Instant::now();
    let (large, before) = table_of(large_dir.path(), rows);
    println!(
        "{rows} rows besides the hash's, {before} of them before it, written in {:?}",
        written.elapsed()
    );
    let large_times = read_times(&large);

    let mut slower = Vec::new();
    for (what, small, large) in [
        ("on the database", small_times[0], large_times[0]),
        ("in a read transaction", small_times[1], large_times[1]),
        ("in a write transaction", small_times[2], large_times[2]),
    ] {
        println!("{what}: 1,000 rows {small:?}, {rows} rows {large:?}");
        if large > (small * 10).max(small + Duration::from_millis(5)) {
            slower.push(what);
        }
    }
    assert!(slower.is_empty(), "slower in {rows} rows: {slower:?}");
}
