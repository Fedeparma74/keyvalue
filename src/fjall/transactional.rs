use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use fjall::{KeyspaceCreateOptions, Readable, SingleWriterTxDatabase, Snapshot};

use crate::{KVReadTransaction, KVWriteTransaction, RequirementFailed, TransactionalKVDB, WriteOp};

use super::{FjallDB, GroupCommit, META_DELETED_KEYSPACE, WriteBuffer, byte_bound};

fn lock_poisoned() -> io::Error {
    io::Error::other("RwLock poisoned")
}

/// The set of soft-deleted tables, held by a write transaction's commit
/// from before fjall's write lock, the order in which every write takes the
/// two, until the set agrees with what the commit wrote.
enum DeletedTables<'a> {
    /// Held by a commit that deletes no table and writes into none that is
    /// deleted, so that none of its tables is deleted under it.
    Read(RwLockReadGuard<'a, HashSet<String>>),
    /// Held by a commit that deletes a table or writes into a deleted one.
    Write(RwLockWriteGuard<'a, HashSet<String>>),
}

impl std::ops::Deref for DeletedTables<'_> {
    type Target = HashSet<String>;

    fn deref(&self) -> &HashSet<String> {
        match self {
            Self::Read(guard) => guard,
            Self::Write(guard) => guard,
        }
    }
}

/// A [`WriteOp::Require`] of a batch, with what the transaction's writes
/// before it say of its key.
struct Requirement {
    table: String,
    key: String,
    value: Option<Vec<u8>>,
    /// Whether it holds, when the transaction's writes before it settle its
    /// key; `None` when the key is read in the database as the batch
    /// commits.
    settled: Option<bool>,
}

/// Read-only snapshot of a Fjall database.
///
/// Uses [`fjall::Snapshot`] to provide a consistent point-in-time view.
/// Tables that were soft-deleted *before* the snapshot was taken are
/// excluded from all reads.
pub struct ReadTransaction {
    snapshot: Snapshot,
    db: Arc<SingleWriterTxDatabase>,
    /// Snapshot of deleted tables taken at begin_read() time for isolation.
    deleted_tables: HashSet<String>,
    max_memtable_size: u64,
    /// Keeps this transaction counted in [`FjallDB::stats`] while it lives.
    /// Declared last, so it is dropped after the snapshot.
    #[cfg(feature = "stats")]
    _ticket: super::stats::TransactionTicket,
}

/// Read-write transaction for Fjall.
///
/// Mutations are buffered in `pending` and only flushed to the underlying
/// LSM keyspaces on [`commit`](KVWriteTransaction::commit).
/// A `snapshot` is kept for read-your-own-write (RYOW) semantics:
/// reads first check the pending buffer, then fall through to the snapshot.
pub struct WriteTransaction {
    db: Arc<SingleWriterTxDatabase>,
    snapshot: Snapshot,
    pending: HashMap<String, BTreeMap<String, Option<Vec<u8>>>>, // For RYOW, by key
    tx_deleted_tables: HashSet<String>,                          // Local to this transaction
    /// Tables that were deleted *and then re-populated* within the same
    /// transaction (i.e. `delete_table` followed by `insert` for the same
    /// table name).  Their keyspace must be wiped during `commit()` *before*
    /// applying the new pending inserts so that stale keys do not survive.
    tx_recreated_tables: HashSet<String>,
    global_deleted_tables: Arc<RwLock<HashSet<String>>>, // Shared global state
    max_memtable_size: u64,
    /// The database's cap on its active memtables, kept once this commits.
    write_buffer: WriteBuffer,
    /// The syncs of the database's journal this commit waits for.
    group_commit: Arc<GroupCommit>,
    /// Keeps this transaction counted in [`FjallDB::stats`] while it lives.
    /// Declared last, so it is dropped after the snapshot.
    #[cfg(feature = "stats")]
    _ticket: super::stats::TransactionTicket,
}

impl ReadTransaction {
    fn ks_options(&self) -> KeyspaceCreateOptions {
        KeyspaceCreateOptions::default().max_memtable_size(self.max_memtable_size)
    }
}

impl WriteTransaction {
    fn ks_options(&self) -> KeyspaceCreateOptions {
        KeyspaceCreateOptions::default().max_memtable_size(self.max_memtable_size)
    }
}

impl<'a> KVReadTransaction<'a> for ReadTransaction {
    fn get(&self, table: &str, key: &str) -> Result<Option<Vec<u8>>, io::Error> {
        if table == META_DELETED_KEYSPACE {
            return Ok(None);
        }

        if self.deleted_tables.contains(table) {
            return Ok(None);
        }

        if !self.db.keyspace_exists(table) {
            return Ok(None);
        }

        let ks = self
            .db
            .keyspace(table, || self.ks_options())
            .map_err(io::Error::other)?;

        Ok(self
            .snapshot
            .get(&ks, key.as_bytes())
            .map_err(io::Error::other)?
            .map(|b| b.to_vec()))
    }

    fn iter(&self, table: &str) -> Result<Vec<(String, Vec<u8>)>, io::Error> {
        if table == META_DELETED_KEYSPACE {
            return Ok(Vec::new());
        }

        if self.deleted_tables.contains(table) {
            return Ok(Vec::new());
        }

        if !self.db.keyspace_exists(table) {
            return Ok(Vec::new());
        }

        let ks = self
            .db
            .keyspace(table, || self.ks_options())
            .map_err(io::Error::other)?;

        let mut result = Vec::new();
        for item in self.snapshot.iter(&ks) {
            let (k, v) = item.into_inner().map_err(io::Error::other)?;
            let k_str = String::from_utf8(k.to_vec()).map_err(io::Error::other)?;
            result.push((k_str, v.to_vec()));
        }
        Ok(result)
    }

    fn table_names(&self) -> Result<Vec<String>, io::Error> {
        let mut names = self
            .db
            .list_keyspace_names()
            .into_iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>();

        names.retain(|n| n != META_DELETED_KEYSPACE && !self.deleted_tables.contains(n));

        Ok(names)
    }

    fn iter_from_prefix(
        &self,
        table: &str,
        prefix: &str,
    ) -> Result<Vec<(String, Vec<u8>)>, io::Error> {
        if table == META_DELETED_KEYSPACE {
            return Ok(Vec::new());
        }

        if self.deleted_tables.contains(table) {
            return Ok(Vec::new());
        }

        if !self.db.keyspace_exists(table) {
            return Ok(Vec::new());
        }

        let ks = self
            .db
            .keyspace(table, || self.ks_options())
            .map_err(io::Error::other)?;

        let mut result = Vec::new();
        for item in self.snapshot.prefix(&ks, prefix.as_bytes()) {
            crate::range::visited();
            let (k, v) = item.into_inner().map_err(io::Error::other)?;
            let k_str = String::from_utf8(k.to_vec()).map_err(io::Error::other)?;
            result.push((k_str, v.to_vec()));
        }
        Ok(result)
    }

    fn iter_range(
        &self,
        table: &str,
        range: crate::KeyRange,
    ) -> Result<Vec<(String, Vec<u8>)>, io::Error> {
        if table == META_DELETED_KEYSPACE || self.deleted_tables.contains(table) {
            return Ok(Vec::new());
        }
        if !self.db.keyspace_exists(table) {
            return Ok(Vec::new());
        }
        let ks = self
            .db
            .keyspace(table, || self.ks_options())
            .map_err(io::Error::other)?;

        let Some((lower, upper)) = range.scan_bounds() else {
            return Ok(Vec::new());
        };
        let iter = self
            .snapshot
            .range(&ks, (byte_bound(&lower), byte_bound(&upper)));
        let limit = range.limit.unwrap_or(usize::MAX);
        let mut result = Vec::new();

        macro_rules! process {
            ($it:expr) => {
                for item in $it {
                    crate::range::visited();
                    let (k, v) = item.into_inner().map_err(io::Error::other)?;
                    let k_str = String::from_utf8(k.to_vec()).map_err(io::Error::other)?;
                    if range.is_beyond_far_end(&k_str) {
                        break;
                    }
                    if !range.matches_prefix(&k_str) {
                        continue;
                    }
                    result.push((k_str, v.to_vec()));
                    if result.len() >= limit {
                        break;
                    }
                }
            };
        }

        match range.direction {
            crate::Direction::Forward => process!(iter),
            crate::Direction::Reverse => process!(iter.rev()),
        }

        Ok(result)
    }

    fn keys_range(&self, table: &str, range: crate::KeyRange) -> Result<Vec<String>, io::Error> {
        if table == META_DELETED_KEYSPACE || self.deleted_tables.contains(table) {
            return Ok(Vec::new());
        }
        if !self.db.keyspace_exists(table) {
            return Ok(Vec::new());
        }
        let ks = self
            .db
            .keyspace(table, || self.ks_options())
            .map_err(io::Error::other)?;

        let Some((lower, upper)) = range.scan_bounds() else {
            return Ok(Vec::new());
        };
        let iter = self
            .snapshot
            .range(&ks, (byte_bound(&lower), byte_bound(&upper)));
        let lim = range.limit.unwrap_or(usize::MAX);
        let mut result: Vec<String> = Vec::new();

        macro_rules! process {
            ($it:expr) => {
                for item in $it {
                    crate::range::visited();
                    // `Guard::key` resolves only the key; under fjall
                    // key-value separation the value blob is never read,
                    // so this scan stays O(keys) regardless of value size.
                    let k = item.key().map_err(io::Error::other)?;
                    let k_str = String::from_utf8(k.to_vec()).map_err(io::Error::other)?;
                    if range.is_beyond_far_end(&k_str) {
                        break;
                    }
                    if !range.matches_prefix(&k_str) {
                        continue;
                    }
                    result.push(k_str);
                    if result.len() >= lim {
                        break;
                    }
                }
            };
        }

        match range.direction {
            crate::Direction::Forward => process!(iter),
            crate::Direction::Reverse => process!(iter.rev()),
        }

        Ok(result)
    }
}

impl<'a> KVReadTransaction<'a> for WriteTransaction {
    fn get(&self, table: &str, key: &str) -> Result<Option<Vec<u8>>, io::Error> {
        if table == META_DELETED_KEYSPACE {
            return Ok(None);
        }

        // Check local transaction deletion
        if self.tx_deleted_tables.contains(table) {
            return Ok(None);
        }

        // Check pending changes (RYOW)
        if let Some(map) = self.pending.get(table)
            && let Some(v) = map.get(key)
        {
            return Ok(v.clone());
        }

        // Check global persistent deletion
        {
            let guard = self
                .global_deleted_tables
                .read()
                .map_err(|_| lock_poisoned())?;
            if guard.contains(table) {
                return Ok(None);
            }
        }

        if !self.db.keyspace_exists(table) {
            return Ok(None);
        }

        let ks = self
            .db
            .keyspace(table, || self.ks_options())
            .map_err(io::Error::other)?;

        Ok(self
            .snapshot
            .get(&ks, key.as_bytes())
            .map_err(io::Error::other)?
            .map(|b| b.to_vec()))
    }

    fn iter(&self, table: &str) -> Result<Vec<(String, Vec<u8>)>, io::Error> {
        if table == META_DELETED_KEYSPACE {
            return Ok(Vec::new());
        }

        let table_s = table.to_string();

        // Local deletion
        if self.tx_deleted_tables.contains(&table_s) {
            return Ok(Vec::new());
        }

        // Global persistent deletion
        {
            let guard = self
                .global_deleted_tables
                .read()
                .map_err(|_| lock_poisoned())?;
            if guard.contains(table) {
                return Ok(Vec::new());
            }
        }

        let mut map = self.pending.get(&table_s).cloned().unwrap_or_default();

        if self.db.keyspace_exists(table) {
            let ks = self
                .db
                .keyspace(table, || self.ks_options())
                .map_err(io::Error::other)?;

            for item in self.snapshot.iter(&ks) {
                let (k, v) = item.into_inner().map_err(io::Error::other)?;
                let k_str = String::from_utf8(k.to_vec()).map_err(io::Error::other)?;
                map.entry(k_str).or_insert(Some(v.to_vec()));
            }
        }

        let mut result = map
            .into_iter()
            .filter_map(|(k, v)| v.map(|v| (k, v)))
            .collect::<Vec<_>>();
        result.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(result)
    }

    fn table_names(&self) -> Result<Vec<String>, io::Error> {
        let mut names = self
            .db
            .list_keyspace_names()
            .into_iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>();

        // Exclude global persistent deletions
        {
            let guard = self
                .global_deleted_tables
                .read()
                .map_err(|_| lock_poisoned())?;
            names.retain(|n| n != META_DELETED_KEYSPACE && !guard.contains(n));
        }

        // Exclude local transaction deletions
        names.retain(|n| n != META_DELETED_KEYSPACE && !self.tx_deleted_tables.contains(n));

        // Add pending new tables (not yet committed), but only if they have at least one insert
        for (table, map) in &self.pending {
            if !names.contains(table) && map.values().any(|v| v.is_some()) {
                names.push(table.clone());
            }
        }

        names.sort();
        Ok(names)
    }

    fn iter_range(
        &self,
        table: &str,
        range: crate::KeyRange,
    ) -> Result<Vec<(String, Vec<u8>)>, io::Error> {
        if !self.reads_table(table)? {
            return Ok(Vec::new());
        }
        let Some((lower, upper)) = range.scan_bounds() else {
            return Ok(Vec::new());
        };

        // This transaction's own writes in the range: they shadow the
        // snapshot's rows.
        let mut merged = self.own_writes_between(table, &lower, &upper, Clone::clone);

        // The snapshot's rows in the range. With a `limit`, only the first
        // `limit` plus as many as there are own writes, in the result's
        // direction, can make the result: an own write displaces at most one
        // of them. So a limited read materialises O(limit) values, not
        // O(range).
        let scan_cap = range.limit.map(|l| l.saturating_add(merged.len()));
        if self.db.keyspace_exists(table) {
            let ks = self
                .db
                .keyspace(table, || self.ks_options())
                .map_err(io::Error::other)?;

            let iter = self
                .snapshot
                .range(&ks, (byte_bound(&lower), byte_bound(&upper)));
            let mut scanned: usize = 0;
            macro_rules! scan {
                ($it:expr) => {
                    for item in $it {
                        crate::range::visited();
                        let (k, v) = item.into_inner().map_err(io::Error::other)?;
                        let k_str = String::from_utf8(k.to_vec()).map_err(io::Error::other)?;
                        if !range.matches_prefix(&k_str) {
                            continue;
                        }
                        merged.entry(k_str).or_insert_with(|| Some(v.to_vec()));
                        scanned += 1;
                        if let Some(cap) = scan_cap
                            && scanned >= cap
                        {
                            break;
                        }
                    }
                };
            }
            match range.direction {
                crate::Direction::Forward => scan!(iter),
                crate::Direction::Reverse => scan!(iter.rev()),
            }
        }

        let present = merged
            .into_iter()
            .filter_map(|(k, v)| v.map(|v| (k, v)))
            .filter(|(k, _)| range.contains(k));
        let limit = range.limit.unwrap_or(usize::MAX);
        Ok(match range.direction {
            crate::Direction::Forward => present.take(limit).collect(),
            crate::Direction::Reverse => present.rev().take(limit).collect(),
        })
    }

    fn keys_range(&self, table: &str, range: crate::KeyRange) -> Result<Vec<String>, io::Error> {
        if !self.reads_table(table)? {
            return Ok(Vec::new());
        }
        let Some((lower, upper)) = range.scan_bounds() else {
            return Ok(Vec::new());
        };

        // The own writes in the range as a presence map (a removal is
        // `false`). Reading only the key from the snapshot keeps value blobs
        // untouched under key-value separation. The scan is capped as
        // `iter_range`'s is.
        let mut present = self.own_writes_between(table, &lower, &upper, Option::is_some);
        let scan_cap = range.limit.map(|l| l.saturating_add(present.len()));
        if self.db.keyspace_exists(table) {
            let ks = self
                .db
                .keyspace(table, || self.ks_options())
                .map_err(io::Error::other)?;

            let iter = self
                .snapshot
                .range(&ks, (byte_bound(&lower), byte_bound(&upper)));
            let mut scanned: usize = 0;
            macro_rules! scan {
                ($it:expr) => {
                    for item in $it {
                        crate::range::visited();
                        let k = item.key().map_err(io::Error::other)?;
                        let k_str = String::from_utf8(k.to_vec()).map_err(io::Error::other)?;
                        if !range.matches_prefix(&k_str) {
                            continue;
                        }
                        present.entry(k_str).or_insert(true);
                        scanned += 1;
                        if let Some(cap) = scan_cap
                            && scanned >= cap
                        {
                            break;
                        }
                    }
                };
            }
            match range.direction {
                crate::Direction::Forward => scan!(iter),
                crate::Direction::Reverse => scan!(iter.rev()),
            }
        }

        let keys = present
            .into_iter()
            .filter_map(|(k, p)| p.then_some(k))
            .filter(|k| range.contains(k));
        let limit = range.limit.unwrap_or(usize::MAX);
        Ok(match range.direction {
            crate::Direction::Forward => keys.take(limit).collect(),
            crate::Direction::Reverse => keys.rev().take(limit).collect(),
        })
    }

    // Native prefix scan with explicit pending+snapshot merge.  We
    // override the default trait impl (which would route through
    // `iter()` and filter in-memory) for two reasons:
    //   1. RYOW for the prefix scan is provably correct here regardless
    //      of how `iter()` evolves — pending entries that match the
    //      prefix shadow the snapshot directly in this method.
    //   2. I/O is O(prefix) via fjall's native `Snapshot::prefix`,
    //      instead of O(table) for the default — important when the
    //      table holds many entries but the per-prefix slice is small.
    //      The own writes are read over the prefix's range alone too.
    fn iter_from_prefix(
        &self,
        table: &str,
        prefix: &str,
    ) -> Result<Vec<(String, Vec<u8>)>, io::Error> {
        if !self.reads_table(table)? {
            return Ok(Vec::new());
        }
        let Some((lower, upper)) = crate::KeyRange::prefix(prefix).scan_bounds() else {
            return Ok(Vec::new());
        };

        // Own writes under the prefix; they shadow the snapshot.
        let mut merged = self.own_writes_between(table, &lower, &upper, Clone::clone);

        if self.db.keyspace_exists(table) {
            let ks = self
                .db
                .keyspace(table, || self.ks_options())
                .map_err(io::Error::other)?;
            for item in self.snapshot.prefix(&ks, prefix.as_bytes()) {
                crate::range::visited();
                let (k, v) = item.into_inner().map_err(io::Error::other)?;
                let k_str = String::from_utf8(k.to_vec()).map_err(io::Error::other)?;
                merged.entry(k_str).or_insert_with(|| Some(v.to_vec()));
            }
        }

        Ok(merged
            .into_iter()
            .filter_map(|(k, v)| v.map(|v| (k, v)))
            .collect())
    }
}

impl WriteTransaction {
    /// `key` of `table` as this transaction's own writes leave it, when they
    /// settle it: written or removed by them, in a table they delete, or in
    /// the meta keyspace, which holds no rows.
    fn own_value(&self, table: &str, key: &str) -> Option<Option<&Vec<u8>>> {
        if table == META_DELETED_KEYSPACE {
            return Some(None);
        }
        if let Some(value) = self.pending.get(table).and_then(|map| map.get(key)) {
            return Some(value.as_ref());
        }
        (self.tx_deleted_tables.contains(table) || self.tx_recreated_tables.contains(table))
            .then_some(None)
    }

    /// Whether `table` can hold rows for this transaction: not the meta
    /// keyspace, and not deleted, here or before the transaction began.
    fn reads_table(&self, table: &str) -> Result<bool, io::Error> {
        if table == META_DELETED_KEYSPACE || self.tx_deleted_tables.contains(table) {
            return Ok(false);
        }
        let guard = self
            .global_deleted_tables
            .read()
            .map_err(|_| lock_poisoned())?;
        Ok(!guard.contains(table))
    }

    /// This transaction's own writes to `table` between `lower` and `upper`,
    /// by key, each as `read` takes it from its value (`None` for a removal).
    /// Only the writes in that range are read.
    fn own_writes_between<T>(
        &self,
        table: &str,
        lower: &crate::Bound,
        upper: &crate::Bound,
        read: impl Fn(&Option<Vec<u8>>) -> T,
    ) -> BTreeMap<String, T> {
        let Some(own) = self.pending.get(table) else {
            return BTreeMap::new();
        };
        own.range::<str, _>((str_bound(lower), str_bound(upper)))
            .map(|(k, v)| {
                crate::range::visited();
                (k.clone(), read(v))
            })
            .collect()
    }

    /// Takes the set of soft-deleted tables for [`KVWriteTransaction::commit`]:
    /// for writing if the commit deletes a table or writes into a deleted
    /// one, for reading otherwise. Taken before fjall's write lock, as
    /// `delete_table`, `clear` and an insert into a deleted table take it: a
    /// commit that took the two in the other order would wait for good on
    /// any of them waiting for its write lock.
    fn lock_deleted_tables(&self) -> io::Result<DeletedTables<'_>> {
        let deleted = self
            .global_deleted_tables
            .read()
            .map_err(|_| lock_poisoned())?;
        if self.tx_deleted_tables.is_empty()
            && !self.pending.keys().any(|table| deleted.contains(table))
        {
            return Ok(DeletedTables::Read(deleted));
        }
        drop(deleted);
        self.global_deleted_tables
            .write()
            .map(DeletedTables::Write)
            .map_err(|_| lock_poisoned())
    }
}

/// `bound` as a bound of a map keyed by `String`.
fn str_bound(bound: &crate::Bound) -> core::ops::Bound<&str> {
    match bound {
        crate::Bound::Unbounded => core::ops::Bound::Unbounded,
        crate::Bound::Included(k) => core::ops::Bound::Included(k.as_str()),
        crate::Bound::Excluded(k) => core::ops::Bound::Excluded(k.as_str()),
    }
}

impl<'a> KVWriteTransaction<'a> for WriteTransaction {
    fn insert(
        &mut self,
        table: &str,
        key: &str,
        value: &[u8],
    ) -> Result<Option<Vec<u8>>, io::Error> {
        if table == META_DELETED_KEYSPACE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Cannot insert into meta deleted keyspace",
            ));
        }

        // If this table was previously deleted in this transaction, recreate it:
        // move from deleted→recreated so commit() clears old data before inserting.
        if self.tx_deleted_tables.remove(table) {
            self.tx_recreated_tables.insert(table.to_string());
        }

        let old = self.get(table, key)?;

        let map = self.pending.entry(table.to_string()).or_default();
        map.insert(key.to_string(), Some(value.to_vec()));

        Ok(old)
    }

    fn remove(&mut self, table: &str, key: &str) -> Result<Option<Vec<u8>>, io::Error> {
        if table == META_DELETED_KEYSPACE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Cannot remove from meta deleted keyspace",
            ));
        }

        let table_s = table.to_string();
        if self.tx_deleted_tables.contains(&table_s) {
            return Ok(None);
        }

        let old = self.get(table, key)?;

        if old.is_none() {
            return Ok(None);
        }

        let map = self.pending.entry(table_s).or_default();
        map.insert(key.to_string(), None);

        Ok(old)
    }

    fn delete_table(&mut self, table: &str) -> Result<(), io::Error> {
        if table == META_DELETED_KEYSPACE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Cannot delete meta deleted keyspace",
            ));
        }

        let table_s = table.to_string();

        // Remove any pending changes
        self.pending.remove(&table_s);

        // Mark for deletion in this transaction
        self.tx_deleted_tables.insert(table_s);

        Ok(())
    }

    fn clear(&mut self) -> Result<(), io::Error> {
        let tables = self.table_names()?;
        for table in tables {
            self.delete_table(&table)?;
        }
        Ok(())
    }

    fn commit(self) -> Result<(), io::Error> {
        self.commit_held_to(Vec::new())
    }

    fn abort(self) -> Result<(), io::Error> {
        Ok(())
    }

    fn batch_commit(mut self, ops: Vec<WriteOp>) -> Result<(), io::Error> {
        let mut requirements = Vec::new();
        for op in ops {
            match op {
                WriteOp::Insert {
                    table_name,
                    key,
                    value,
                } => {
                    if self.tx_deleted_tables.remove(&table_name) {
                        self.tx_recreated_tables.insert(table_name.clone());
                    }
                    self.pending
                        .entry(table_name)
                        .or_default()
                        .insert(key, Some(value));
                }
                WriteOp::Remove { table_name, key } => {
                    if !self.tx_deleted_tables.contains(&table_name) {
                        self.pending
                            .entry(table_name)
                            .or_default()
                            .insert(key, None);
                    }
                }
                WriteOp::DeleteTable { table_name } => {
                    self.tx_recreated_tables.remove(&table_name);
                    self.delete_table(&table_name)?;
                }
                WriteOp::Clear => {
                    self.tx_recreated_tables.clear();
                    self.clear()?;
                }
                WriteOp::Require {
                    table_name,
                    key,
                    value,
                } => {
                    let settled = self
                        .own_value(&table_name, &key)
                        .map(|own| own == value.as_ref());
                    requirements.push(Requirement {
                        table: table_name,
                        key,
                        value,
                        settled,
                    });
                }
            }
        }
        self.commit_held_to(requirements)
    }
}

impl WriteTransaction {
    /// Commits this transaction if each of `requirements` holds, read in
    /// order once fjall's write lock is held and before anything is written;
    /// otherwise writes nothing and fails with the first that does not.
    fn commit_held_to(self, requirements: Vec<Requirement>) -> Result<(), io::Error> {
        let meta_deleted_keyspace = self
            .db
            .keyspace(META_DELETED_KEYSPACE, KeyspaceCreateOptions::default)
            .map_err(io::Error::other)?;

        let deleted_tables = self.lock_deleted_tables()?;
        let under_way = self.group_commit.begin();
        let mut tx = self.db.write_tx();

        // Nothing is written yet, and nothing else can write: a key read
        // here is the one the commit writes over. A failed requirement drops
        // the write transaction, which writes nothing.
        for requirement in requirements {
            let holds = match requirement.settled {
                Some(holds) => holds,
                None => {
                    let table = &requirement.table;
                    let found = if deleted_tables.contains(table) || !self.db.keyspace_exists(table)
                    {
                        None
                    } else {
                        let ks = self
                            .db
                            .keyspace(table, || self.ks_options())
                            .map_err(io::Error::other)?;
                        tx.get(&ks, requirement.key.as_bytes())
                            .map_err(io::Error::other)?
                    };
                    found.as_deref() == requirement.value.as_deref()
                }
            };
            if !holds {
                let failed = RequirementFailed {
                    table_name: requirement.table,
                    key: requirement.key,
                };
                return Err(failed.into_error());
            }
        }

        // Collect state changes to apply after successful commit
        let mut tables_to_undelete = Vec::new();
        let mut tables_to_delete = Vec::new();

        // Wipe keyspaces for tables that were deleted-then-recreated in this tx.
        // This must happen BEFORE applying the new pending inserts so that stale
        // keys from before the transaction do not survive.
        for table in &self.tx_recreated_tables {
            if self.db.keyspace_exists(table) {
                let ks = self
                    .db
                    .keyspace(table, || self.ks_options())
                    .map_err(io::Error::other)?;
                for item in tx.iter(&ks) {
                    let (key_bytes, _) = item.into_inner().map_err(io::Error::other)?;
                    tx.remove(&ks, key_bytes);
                }
            }
        }

        // Apply pending inserts/removes
        for (table, map) in &self.pending {
            let ks = self
                .db
                .keyspace(table, || self.ks_options())
                .map_err(io::Error::other)?;

            for (key_str, v_opt) in map {
                let key_bytes = key_str.as_bytes();
                match v_opt {
                    Some(v) => tx.insert(&ks, key_bytes, v.as_slice()),
                    None => tx.remove(&ks, key_bytes),
                }
            }

            // remove table from deleted meta if it was previously deleted (undelete)
            if deleted_tables.contains(table) {
                tx.remove(&meta_deleted_keyspace, table.as_bytes());
                tables_to_undelete.push(table.clone());
            }
        }

        // Apply deletions (clear keyspaces marked deleted in this tx)
        for table in &self.tx_deleted_tables {
            let ks = self
                .db
                .keyspace(table, || self.ks_options())
                .map_err(io::Error::other)?;

            for item in tx.iter(&ks) {
                let (key_bytes, _) = item.into_inner().map_err(io::Error::other)?;
                tx.remove(&ks, key_bytes);
            }

            // Mark as deleted in persistent meta
            tx.insert(&meta_deleted_keyspace, table.as_bytes(), []);
            tables_to_delete.push(table.clone());
        }

        tx.commit().map_err(io::Error::other)?;
        let landed = under_way.landed();
        self.write_buffer.keep(&self.db);

        // Apply in-memory state changes AFTER successful commit, and release
        // the set before the wait: a commit under way may need it to land.
        match deleted_tables {
            DeletedTables::Write(mut guard) => {
                for table in tables_to_undelete {
                    guard.remove(&table);
                }
                for table in tables_to_delete {
                    guard.insert(table);
                }
            }
            // Held only by a commit that has no change to make to the set.
            DeletedTables::Read(guard) => drop(guard),
        }

        landed.on_disk(&self.db)
    }
}

/// Where a transaction is being opened, as [`FjallDB::stats`] reports it.
#[cfg(feature = "stats")]
type Origin = super::stats::Origin;
/// Where a transaction is being opened: nothing is recorded without `stats`.
#[cfg(not(feature = "stats"))]
#[derive(Clone, Copy)]
struct Origin;

/// The origin of a transaction the caller is opening now.
#[cfg(feature = "stats")]
fn capture_origin() -> Origin {
    super::stats::capture_origin()
}
/// The origin of a transaction the caller is opening now.
#[cfg(not(feature = "stats"))]
fn capture_origin() -> Origin {
    Origin
}

impl FjallDB {
    /// [`TransactionalKVDB::begin_read`], opened from `origin`.
    #[cfg_attr(not(feature = "stats"), allow(unused_variables))]
    fn begin_read_from(&self, origin: Origin) -> Result<ReadTransaction, io::Error> {
        let inner = self.inner()?;
        // Clone the deleted_tables set to provide snapshot isolation.
        // This ensures concurrent writes don't affect this read transaction.
        let deleted_snapshot = self
            .deleted_tables
            .read()
            .map_err(|_| lock_poisoned())?
            .clone();
        let snapshot = inner.read_tx();
        #[cfg(feature = "stats")]
        let ticket = self.transactions.register(snapshot.seqno(), origin);
        Ok(ReadTransaction {
            snapshot,
            db: inner.handle(),
            deleted_tables: deleted_snapshot,
            max_memtable_size: self.max_memtable_size,
            #[cfg(feature = "stats")]
            _ticket: ticket,
        })
    }

    /// [`TransactionalKVDB::begin_write`], opened from `origin`.
    #[cfg_attr(not(feature = "stats"), allow(unused_variables))]
    fn begin_write_from(&self, origin: Origin) -> Result<WriteTransaction, io::Error> {
        let inner = self.inner()?;
        let db = inner.handle();
        let snapshot = inner.read_tx();
        #[cfg(feature = "stats")]
        let ticket = self.transactions.register(snapshot.seqno(), origin);
        Ok(WriteTransaction {
            db,
            snapshot,
            pending: HashMap::new(),
            tx_deleted_tables: HashSet::new(),
            tx_recreated_tables: HashSet::new(),
            global_deleted_tables: self.deleted_tables.clone(),
            max_memtable_size: self.max_memtable_size,
            write_buffer: self.write_buffer.clone(),
            group_commit: Arc::clone(&self.group_commit),
            #[cfg(feature = "stats")]
            _ticket: ticket,
        })
    }
}

impl TransactionalKVDB for FjallDB {
    type ReadTransaction<'a> = ReadTransaction;
    type WriteTransaction<'a> = WriteTransaction;

    fn begin_read(&self) -> Result<Self::ReadTransaction<'_>, io::Error> {
        self.begin_read_from(capture_origin())
    }

    fn begin_write(&self) -> Result<Self::WriteTransaction<'_>, io::Error> {
        self.begin_write_from(capture_origin())
    }

    fn try_recover(&self) -> Result<(), io::Error> {
        self.try_recover_from_poison()
    }
}

#[cfg(all(feature = "async", feature = "tokio"))]
mod async_impl {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;

    use crate::{
        AsyncTransactionalKVDB,
        transactional::async_kvdb::{SpawnBlockingReadTx, SpawnBlockingWriteTx},
    };

    use super::super::FjallDB;
    use super::{ReadTransaction, WriteTransaction};

    #[async_trait]
    impl AsyncTransactionalKVDB for FjallDB {
        type ReadTransaction<'a> = SpawnBlockingReadTx<ReadTransaction>;
        type WriteTransaction<'a> = SpawnBlockingWriteTx<WriteTransaction>;

        async fn begin_read(&self) -> Result<Self::ReadTransaction<'_>, std::io::Error> {
            let db = self.clone();
            let origin = super::capture_origin();
            tokio::task::spawn_blocking(move || {
                let tx = db.begin_read_from(origin)?;
                Ok(SpawnBlockingReadTx {
                    inner: Arc::new(Mutex::new(Some(tx))),
                })
            })
            .await
            .map_err(std::io::Error::other)?
        }

        async fn begin_write(&self) -> Result<Self::WriteTransaction<'_>, std::io::Error> {
            let db = self.clone();
            let origin = super::capture_origin();
            tokio::task::spawn_blocking(move || {
                let tx = db.begin_write_from(origin)?;
                Ok(SpawnBlockingWriteTx {
                    inner: Arc::new(Mutex::new(Some(tx))),
                })
            })
            .await
            .map_err(std::io::Error::other)?
        }

        async fn try_recover(&self) -> Result<(), std::io::Error> {
            let db = self.clone();
            tokio::task::spawn_blocking(move || crate::TransactionalKVDB::try_recover(&db))
                .await
                .map_err(std::io::Error::other)?
        }
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;

    /// Recovery must never trade a working database for a permanently absent
    /// one: while a transaction is live the re-open cannot succeed (fjall's
    /// directory lock is still held by that transaction's handle), so the
    /// attempt has to be refused with the store left intact.
    #[test]
    fn recovery_refuses_while_a_transaction_still_holds_the_database() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = FjallDB::open(dir.path()).expect("open");

        let tx = TransactionalKVDB::begin_read(&db).expect("begin_read");

        let err = db
            .try_recover_from_poison()
            .expect_err("recovery must refuse while a transaction is live");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        // The refusal is non-destructive: the store still serves traffic.
        drop(tx);
        TransactionalKVDB::begin_read(&db).expect("database still usable after a refused recovery");

        // And once the transaction has drained, recovery goes through.
        db.try_recover_from_poison()
            .expect("recovery succeeds once no transaction holds the database");
        TransactionalKVDB::begin_read(&db).expect("database usable after recovery");
    }
}

#[cfg(test)]
mod lock_order_tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use crate::KeyValueDB;

    use super::super::{FjallConfig, FjallDurability};
    use super::*;

    const TABLE: &str = "payments";
    /// The threads committing write transactions to [`TABLE`] at once.
    const COMMITTERS: usize = 6;
    /// The rounds in which [`TABLE`] is deleted and written again.
    const ROUNDS: usize = 200;
    /// How long the threads may go with no commit and no round before the
    /// test calls them stopped.
    const PATIENCE: Duration = Duration::from_secs(10);

    fn open(dir: &std::path::Path, durability: FjallDurability) -> FjallDB {
        FjallDB::open_with_config(dir, FjallConfig::default().durability(durability)).expect("open")
    }

    /// Runs [`ROUNDS`] rounds of `delete` and an insert into the deleted
    /// [`TABLE`] on one thread, against [`COMMITTERS`] threads that commit
    /// write transactions to it, and fails once nothing has moved for
    /// [`PATIENCE`]. The last round's insert is read back, before and after
    /// a reopen.
    fn delete_beside_transaction_commits(durability: FjallDurability, delete: fn(&FjallDB)) {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = open(dir.path(), durability);
        let done = Arc::new(AtomicBool::new(false));
        let commits = Arc::new(AtomicUsize::new(0));
        let rounds = Arc::new(AtomicUsize::new(0));

        let committers: Vec<_> = (0..COMMITTERS)
            .map(|thread| {
                let (db, done, commits) = (db.clone(), done.clone(), commits.clone());
                std::thread::spawn(move || {
                    let mut i = 0usize;
                    while !done.load(Ordering::Acquire) {
                        let mut tx = TransactionalKVDB::begin_write(&db).expect("begin_write");
                        tx.insert(TABLE, &format!("{thread}-{i}"), b"value")
                            .expect("insert");
                        tx.commit().expect("commit");
                        commits.fetch_add(1, Ordering::Relaxed);
                        i += 1;
                    }
                })
            })
            .collect();
        let deleter = {
            let (db, commits, rounds) = (db.clone(), commits.clone(), rounds.clone());
            std::thread::spawn(move || {
                // Starts once the transactions are committing.
                while commits.load(Ordering::Relaxed) < COMMITTERS {
                    std::thread::yield_now();
                }
                for round in 0..ROUNDS {
                    delete(&db);
                    KeyValueDB::insert(&db, TABLE, &format!("again-{round}"), b"value")
                        .expect("insert into a deleted table");
                    rounds.fetch_add(1, Ordering::Relaxed);
                }
            })
        };

        let mut moved = (0, 0);
        let mut since = Instant::now();
        while !deleter.is_finished() {
            std::thread::sleep(Duration::from_millis(10));
            let now = (
                rounds.load(Ordering::Relaxed),
                commits.load(Ordering::Relaxed),
            );
            if now != moved {
                moved = now;
                since = Instant::now();
            }
            // Threads that stopped for good never end: the test leaves them.
            assert!(
                since.elapsed() < PATIENCE,
                "{durability:?}: stopped for good after {} rounds of {ROUNDS} and {} \
                 transaction commits",
                now.0,
                now.1
            );
        }
        done.store(true, Ordering::Release);
        deleter.join().expect("the deleting thread");
        for committer in committers {
            committer.join().expect("a committing thread");
        }

        let last = format!("again-{}", ROUNDS - 1);
        assert_eq!(
            KeyValueDB::get(&db, TABLE, &last).expect("get"),
            Some(b"value".to_vec())
        );
        drop(db);
        let db = open(dir.path(), durability);
        assert_eq!(
            KeyValueDB::get(&db, TABLE, &last).expect("get after a reopen"),
            Some(b"value".to_vec())
        );
    }

    fn delete_table(db: &FjallDB) {
        KeyValueDB::delete_table(db, TABLE).expect("delete_table");
    }

    fn clear(db: &FjallDB) {
        KeyValueDB::clear(db).expect("clear");
    }

    /// `delete_table` and an insert into the deleted table take
    /// `deleted_tables` and fjall's write lock in the order the write
    /// transactions' commits take them, so neither waits for good.
    #[test]
    fn a_table_deleted_and_written_again_beside_transaction_commits_stops_nothing() {
        delete_beside_transaction_commits(FjallDurability::Buffer, delete_table);
    }

    /// The same where every commit waits for a sync of the journal.
    #[test]
    fn a_table_deleted_and_written_again_beside_synced_transaction_commits_stops_nothing() {
        delete_beside_transaction_commits(FjallDurability::SyncData, delete_table);
    }

    /// The same for `clear`.
    #[test]
    fn a_cleared_database_written_again_beside_transaction_commits_stops_nothing() {
        delete_beside_transaction_commits(FjallDurability::Buffer, clear);
    }

    /// The same for `clear`, where every commit waits for a sync of the
    /// journal.
    #[test]
    fn a_cleared_database_written_again_beside_synced_transaction_commits_stops_nothing() {
        delete_beside_transaction_commits(FjallDurability::SyncData, clear);
    }
}
