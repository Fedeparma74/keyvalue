//! The heap a fjall database keeps while rows are removed as an archive prune
//! removes them stays within its write buffer, however many rows go.
//!
//! Each keyspace's own memtable size is set far above what the test writes,
//! as a store's keyspaces keep the size they were created with, so only the
//! database's write buffer can seal their memtables. The heap is counted by
//! the global allocator of this test binary.

#![cfg(all(feature = "fjall", feature = "transactional", feature = "stats"))]

use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

use keyvalue::{
    KVReadTransaction, KVWriteTransaction, KeyRange, TransactionalKVDB,
    fjall::{FjallConfig, FjallDB},
};

/// Counts the bytes allocated and not yet freed.
struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            LIVE.fetch_add(layout.size(), Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            LIVE.fetch_add(new_size, Ordering::Relaxed);
            LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        }
        new
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const MIB: u64 = 1024 * 1024;
const WRITE_BUFFER: u64 = MIB;
/// The rows of each half of the removal.
const ROWS: u64 = 20_000;
/// The rows a chunk removes, as the prune's chunks do.
const CHUNK: usize = 15;
const PAYMENTS: &str = "payments";
const INDEXES: [&str; 4] = ["by_id", "by_hash", "preimages", "secrets"];

fn composite(i: u64) -> String {
    format!("{:016x}:{:064x}", u64::MAX - i, i)
}

fn index_key(i: u64, table: &str) -> String {
    format!("{table}:{i:064x}")
}

/// Waits until fjall has written out every sealed memtable and finished its
/// compactions.
fn settle(db: &FjallDB) {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut quiet = 0;
    while quiet < 5 && Instant::now() < deadline {
        let stats = db.stats().expect("stats");
        let busy = stats.outstanding_flushes > 0
            || stats.active_compactions > 0
            || stats.keyspaces.iter().any(|k| k.sealed_memtables > 0);
        quiet = if busy { 0 } else { quiet + 1 };
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Removes `rows` rows from the start of the payments table, with their
/// index rows: chunks that read the keys after the last one removed, read
/// each row, and remove it and its index rows in one transaction.
fn remove_rows(db: &FjallDB, rows: u64, cursor: &mut Option<String>) {
    let mut removed = 0;
    while removed < rows {
        let read = TransactionalKVDB::begin_read(db).expect("begin_read");
        let mut range = KeyRange::all().with_limit(CHUNK);
        if let Some(after) = cursor.clone() {
            range = range.start_after(after);
        }
        let keys = read.keys_range(PAYMENTS, range).expect("keys_range");
        assert!(!keys.is_empty(), "the table holds the rows to remove");
        for key in &keys {
            assert!(read.get(PAYMENTS, key).expect("get").is_some());
        }
        drop(read);
        let mut write = TransactionalKVDB::begin_write(db).expect("begin_write");
        for key in &keys {
            let i =
                u64::from_str_radix(key.split_once(':').expect("composite").1, 16).expect("index");
            write.remove(PAYMENTS, key).expect("remove");
            for table in INDEXES {
                write.remove(table, &index_key(i, table)).expect("remove");
            }
        }
        write.commit().expect("commit");
        removed += keys.len() as u64;
        *cursor = keys.last().cloned();
    }
}

#[test]
fn removing_twice_the_rows_keeps_no_more_heap() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = FjallDB::open_with_config(
        dir.path(),
        FjallConfig::default()
            .max_memtable_size(512 * MIB)
            .max_write_buffer_size(Some(WRITE_BUFFER))
            .cache_size(MIB)
            .worker_threads(2),
    )
    .expect("open");

    let payment = [0x5a_u8; 420];
    let index = [0x07_u8; 40];
    let mut i = 0;
    while i < 3 * ROWS {
        let end = (i + 500).min(3 * ROWS);
        let mut write = TransactionalKVDB::begin_write(&db).expect("begin_write");
        for n in i..end {
            write
                .insert(PAYMENTS, &composite(n), &payment)
                .expect("insert");
            for table in INDEXES {
                write
                    .insert(table, &index_key(n, table), &index)
                    .expect("insert");
            }
        }
        write.commit().expect("commit");
        i = end;
    }
    settle(&db);

    let mut cursor = None;
    remove_rows(&db, ROWS, &mut cursor);
    settle(&db);
    let after_one = LIVE.load(Ordering::Relaxed) as i64;
    remove_rows(&db, ROWS, &mut cursor);
    settle(&db);
    let after_two = LIVE.load(Ordering::Relaxed) as i64;

    let grown = after_two - after_one;
    assert!(
        grown < 8 * WRITE_BUFFER as i64,
        "removing {ROWS} more rows kept {grown} more bytes of heap ({} per row); the write \
         buffer is {WRITE_BUFFER} bytes",
        grown / ROWS as i64
    );
}
