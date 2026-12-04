use std::{
    cell::{Cell, RefCell},
    collections::{BTreeSet, HashMap, HashSet},
    convert::Infallible,
    io,
    pin::Pin,
    rc::Rc,
    sync::{Arc, atomic::AtomicU32},
};

use async_trait::async_trait;

use futures::{
    FutureExt,
    channel::{mpsc::UnboundedSender, oneshot},
};
use indexed_db::{Database, Factory, ObjectStore, Transaction, VersionChangeEvent};
use js_sys::{Uint8Array, wasm_bindgen::JsValue};
use tokio::sync::RwLock;

use crate::{
    AsyncKVReadTransaction, AsyncKVWriteTransaction, AsyncTransactionalKVDB, RequirementFailed,
    indexed_db::{
        CommandRequestClosure, CommandResponse, ConnectionLost, IdbBounds, idb_bounds, idb_limit,
        indexed_db_error_to_io_error, keys_between, read_between, rows_between,
    },
};

use super::IndexedDB;

/// A staged write. It is given the store of its own table, and reaches no
/// other.
type WriteOperation = dyn Fn(
        Rc<ObjectStore<Infallible>>,
    )
        -> Pin<Box<dyn Future<Output = Result<Option<TableUpdate>, indexed_db::Error<Infallible>>>>>
    + Send
    + Sync;

enum TableUpdate {
    Created(String), // table name
    Deleted(String), // table name
}

/// Read-only IndexedDB transaction.
///
/// Reads are dispatched through the shared command channel and executed
/// inside a read-only IDB transaction.
pub struct ReadTransaction {
    command_request_sender:
        UnboundedSender<(CommandRequestClosure, oneshot::Sender<CommandResponse>)>,
}

/// Read-write IndexedDB transaction.
///
/// Write operations are collected in `operations` and replayed inside a
/// single read-write IDB transaction on [`commit`](AsyncKVWriteTransaction::commit).
/// Reads replay pending writes first (inside an aborted rw-transaction) to
/// provide read-your-own-write semantics, on a table whose store does not
/// exist yet too: the store is created for the read and deleted after it.
///
/// A batch held to a [`WriteOp::Require`](crate::WriteOp::Require) that
/// creates or deletes a table is replayed in a single version change instead,
/// which reads its requirements too: if one does not hold, no part of the
/// batch is applied, its tables included.
pub struct WriteTransaction {
    name: String,
    version: Arc<AtomicU32>,
    command_request_sender:
        UnboundedSender<(CommandRequestClosure, oneshot::Sender<CommandResponse>)>,
    operations: Vec<(
        String, // table name
        Arc<WriteOperation>,
    )>,
    /// Whether one of `operations` deletes a table.
    deletes_tables: bool,
}

#[cfg_attr(all(not(target_arch = "wasm32"), feature = "std"), async_trait)]
#[cfg_attr(any(target_arch = "wasm32", not(feature = "std")), async_trait(?Send))]
impl<'a> AsyncKVReadTransaction<'a> for ReadTransaction {
    async fn get(&self, table_name: &str, key: &str) -> io::Result<Option<Vec<u8>>> {
        let table_name = table_name.to_string();
        let key = key.to_string();
        let get_closure = move |db: Rc<RwLock<Database>>| {
            let table_name = table_name.clone();
            let key = key.clone();
            async move {
                let db = db.read().await;
                let table_name = table_name.to_string();
                let key = key.to_string();
                let value = match db
                    .transaction(&[&table_name])
                    .run::<_, Infallible>(move |tx: Transaction<Infallible>| async move {
                        let table = tx.object_store(&table_name)?;
                        let value = table.get(&JsValue::from(key)).await?;
                        Ok(value)
                    })
                    .await
                    .map_err(indexed_db_error_to_io_error)
                {
                    Ok(value) => value,
                    Err(e) => {
                        if e.kind() == io::ErrorKind::NotFound {
                            return Ok(CommandResponse::Get(None));
                        } else {
                            return Err(e);
                        }
                    }
                };

                Ok::<_, std::io::Error>(CommandResponse::Get(
                    value.map(|v| Uint8Array::from(v).to_vec()),
                ))
            }
            .boxed_local()
        };

        let (response_sender, response_receiver) = oneshot::channel();
        self.command_request_sender
            .unbounded_send((Box::new(get_closure), response_sender))
            .map_err(|_| io::Error::other("Failed to send command request"))?;

        let response = response_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive command response"))?;

        if let CommandResponse::Get(value) = response {
            return Ok(value);
        }
        if let CommandResponse::Error(e) = response {
            return Err(e);
        }

        Err(io::Error::other("Unexpected response type"))
    }

    async fn iter(&self, table_name: &str) -> io::Result<Vec<(String, Vec<u8>)>> {
        let table_name = table_name.to_string();
        let iter_closure = move |db: Rc<RwLock<Database>>| {
            let table_name = table_name.clone();
            async move {
                let db = db.read().await;
                let table_name = table_name.to_string();
                let values = match db
                    .transaction(&[&table_name])
                    .run::<_, Infallible>(move |tx: Transaction<Infallible>| async move {
                        let table = tx.object_store(&table_name)?;
                        let mut key_values = Vec::new();
                        for key in table.get_all_keys(None).await? {
                            if let Some(value) = table.get(&key).await? {
                                let key = key.as_string().unwrap_or_default();
                                let value = Uint8Array::from(value).to_vec();
                                key_values.push((key, value));
                            }
                        }

                        Ok(key_values)
                    })
                    .await
                    .map_err(indexed_db_error_to_io_error)
                {
                    Ok(values) => values,
                    Err(e) => {
                        if e.kind() == io::ErrorKind::NotFound {
                            return Ok(CommandResponse::Iter(Vec::new()));
                        } else {
                            return Err(e);
                        }
                    }
                };

                Ok::<_, std::io::Error>(CommandResponse::Iter(values))
            }
            .boxed_local()
        };

        let (response_sender, response_receiver) = oneshot::channel();
        self.command_request_sender
            .unbounded_send((Box::new(iter_closure), response_sender))
            .map_err(|_| io::Error::other("Failed to send command request"))?;

        let response = response_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive command response"))?;

        if let CommandResponse::Iter(values) = response {
            return Ok(values);
        }
        if let CommandResponse::Error(e) = response {
            return Err(e);
        }
        Err(io::Error::other("Unexpected response type"))
    }

    async fn table_names(&self) -> io::Result<Vec<String>> {
        let table_names_closure = |db: Rc<RwLock<Database>>| {
            async move {
                let db = db.read().await;
                let table_names = db.object_store_names();
                Ok::<_, std::io::Error>(CommandResponse::TableNames(table_names))
            }
            .boxed_local()
        };

        let (response_sender, response_receiver) = oneshot::channel();
        self.command_request_sender
            .unbounded_send((Box::new(table_names_closure), response_sender))
            .map_err(|_| io::Error::other("Failed to send command request"))?;
        let response = response_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive command response"))?;

        if let CommandResponse::TableNames(table_names) = response {
            return Ok(table_names);
        }
        if let CommandResponse::Error(e) = response {
            return Err(e);
        }

        Err(io::Error::other("Unexpected response type"))
    }

    async fn iter_range(
        &self,
        table_name: &str,
        range: crate::KeyRange,
    ) -> io::Result<Vec<(String, Vec<u8>)>> {
        // IndexedDB reads the range's bounds (see `idb_bounds`); the range is
        // then applied to what it returns.
        let Some(bounds) = idb_bounds(&range) else {
            return Ok(Vec::new());
        };
        let limit = idb_limit(&range);
        let items = read_between(
            &self.command_request_sender,
            table_name,
            bounds,
            limit,
            true,
        )
        .await?;
        Ok(crate::apply_range_in_memory(items, &range))
    }

    // The trait's default reads the whole store; a prefix read is the
    // prefix's key range.
    async fn iter_from_prefix(
        &self,
        table_name: &str,
        prefix: &str,
    ) -> io::Result<Vec<(String, Vec<u8>)>> {
        AsyncKVReadTransaction::iter_range(self, table_name, crate::KeyRange::prefix(prefix)).await
    }

    async fn keys_range(
        &self,
        table_name: &str,
        range: crate::KeyRange,
    ) -> io::Result<Vec<String>> {
        // The keys between the range's bounds (IDB `getAllKeys`), then the
        // range applied to them.  No value blobs are touched.
        let Some(bounds) = idb_bounds(&range) else {
            return Ok(Vec::new());
        };
        let limit = idb_limit(&range);
        let keys = read_between(
            &self.command_request_sender,
            table_name,
            bounds,
            limit,
            false,
        )
        .await?
        .into_iter()
        .map(|(key, _)| key)
        .collect();
        Ok(keys_apply_range(keys, &range))
    }
}

/// Apply a [`crate::KeyRange`] to a raw key list — sort, filter, direction,
/// limit.  Does not touch any values.
fn keys_apply_range(keys: Vec<String>, range: &crate::KeyRange) -> Vec<String> {
    let mut filtered: Vec<String> = keys.into_iter().filter(|k| range.contains(k)).collect();
    filtered.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    if range.direction == crate::Direction::Reverse {
        filtered.reverse();
    }
    if let Some(limit) = range.limit {
        filtered.truncate(limit);
    }
    filtered
}

/// A read made inside a [`WriteTransaction`].
#[derive(Clone)]
enum StagedRead {
    /// A read of one table.
    Table(String, TableRead),
    /// The names of the tables.
    TableNames,
}

/// What a [`StagedRead::Table`] reads of its table.
#[derive(Clone)]
enum TableRead {
    /// The value under a key.
    Get(String),
    /// Every key and its value.
    Iter,
    /// The keys and their values between the bounds.
    Rows(IdbBounds),
    /// The keys between the bounds.
    Keys(IdbBounds),
}

impl TableRead {
    /// The answer for a table that holds nothing.
    fn empty(&self) -> CommandResponse {
        match self {
            TableRead::Get(_) => CommandResponse::Get(None),
            TableRead::Iter | TableRead::Rows(_) => CommandResponse::Iter(Vec::new()),
            TableRead::Keys(_) => CommandResponse::Keys(Vec::new()),
        }
    }

    async fn run(
        self,
        store: &ObjectStore<Infallible>,
    ) -> Result<CommandResponse, indexed_db::Error<Infallible>> {
        Ok(match self {
            TableRead::Get(key) => CommandResponse::Get(
                store
                    .get(&JsValue::from(key))
                    .await?
                    .map(|value| Uint8Array::from(value).to_vec()),
            ),
            TableRead::Iter => {
                let mut key_values = Vec::new();
                for key in store.get_all_keys(None).await? {
                    if let Some(value) = store.get(&key).await? {
                        key_values.push((
                            key.as_string().unwrap_or_default(),
                            Uint8Array::from(value).to_vec(),
                        ));
                    }
                }
                CommandResponse::Iter(key_values)
            }
            // A write transaction's scan answers its staged writes beside the
            // store's rows, so it reads every key between the bounds.
            TableRead::Rows(bounds) => {
                CommandResponse::Iter(rows_between(store, bounds, None).await?)
            }
            TableRead::Keys(bounds) => {
                CommandResponse::Keys(keys_between(store, bounds, None).await?)
            }
        })
    }
}

impl WriteTransaction {
    /// Answers `read` as this transaction sees the database: what the stores
    /// hold, with every operation staged so far applied.
    async fn staged_read(&self, read: StagedRead) -> io::Result<CommandResponse> {
        let name = self.name.clone();
        let version = self.version.clone();
        let operations = self.operations.clone();
        let read_closure = move |db: Rc<RwLock<Database>>| {
            let name = name.clone();
            let version = version.clone();
            let operations = operations.clone();
            let read = read.clone();
            async move { run_staged_read(&db, &name, &version, operations, read).await }
                .boxed_local()
        };

        let (response_sender, response_receiver) = oneshot::channel();
        self.command_request_sender
            .unbounded_send((Box::new(read_closure), response_sender))
            .map_err(|_| io::Error::other("Failed to send command request"))?;

        match response_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive command response"))?
        {
            CommandResponse::Error(e) => Err(e),
            response => Ok(response),
        }
    }

    /// Commits the staged operations held to `requirements`: each is read in
    /// the transaction that commits them, after the operations it follows,
    /// and the first that does not hold aborts that transaction.
    ///
    /// Without requirements, the stores the operations write that the
    /// database lacks are created in a version change first, and the stores
    /// of the tables they delete are deleted in one after. With requirements,
    /// a batch that creates or deletes a store, or that reads no store the
    /// connection has, is applied in one version change instead: see
    /// [`commit_in_version_change`].
    async fn commit_held_to(self, requirements: Vec<Requirement>) -> io::Result<()> {
        let operations = self.operations;
        let deletes_tables = self.deletes_tables;
        let name = self.name.clone();
        let version = self.version.clone();
        let commit_closure = move |db: Rc<RwLock<Database>>| {
            let operations = operations.clone();
            let requirements = requirements.clone();
            let name = name.clone();
            let version = version.clone();
            async move {
                let mut table_names = HashSet::new();
                for (op_table_name, _) in &operations {
                    table_names.insert(op_table_name.clone());
                }

                if table_names.is_empty() && requirements.is_empty() {
                    return Ok(CommandResponse::Commit);
                }

                let mut db = db.write().await;
                let stored: HashSet<String> = db.object_store_names().into_iter().collect();

                // create object stores if they do not exist
                let new_table_names: Vec<String> =
                    table_names.difference(&stored).cloned().collect();

                let reads_a_store = !table_names.is_empty()
                    || requirements
                        .iter()
                        .any(|requirement| stored.contains(&requirement.table_name));
                if !requirements.is_empty()
                    && (!new_table_names.is_empty() || deletes_tables || !reads_a_store)
                {
                    return commit_in_version_change(
                        &mut db,
                        &name,
                        &version,
                        operations,
                        requirements,
                        table_names,
                    )
                    .await;
                }

                if !new_table_names.is_empty() {
                    db.close();

                    let current = version.load(std::sync::atomic::Ordering::SeqCst);
                    let new_version = current
                        .checked_add(1)
                        .ok_or_else(|| io::Error::other("IndexedDB version overflow"))?;
                    version.store(new_version, std::sync::atomic::Ordering::SeqCst);

                    *db = Factory::get()
                        .map_err(indexed_db_error_to_io_error)?
                        .open::<Infallible>(
                            &name,
                            new_version,
                            move |evt: VersionChangeEvent<Infallible>| async move {
                                for table_name in new_table_names {
                                    evt.build_object_store(&table_name).create()?;
                                }
                                Ok(())
                            },
                        )
                        .await
                        .map_err(indexed_db_error_to_io_error)?
                        .into_manual_close();
                    db.close_on_version_change();
                }

                // A requirement reads its table in the transaction if the
                // table exists. One that does not, and that the batch does
                // not write, holds no key: it is not created for the read.
                let mut scope = table_names;
                scope.extend(
                    requirements
                        .iter()
                        .filter(|requirement| stored.contains(&requirement.table_name))
                        .map(|requirement| requirement.table_name.clone()),
                );

                let deleted_tables = Rc::new(RefCell::new(HashSet::new()));
                let deleted_tables_clone = Rc::clone(&deleted_tables);
                let failed = Rc::new(RefCell::new(None));
                let failed_clone = Rc::clone(&failed);
                let readable = scope.clone();
                let res = match db
                    .transaction(&scope.iter().map(|s| s.as_str()).collect::<Vec<&str>>())
                    .rw()
                    .run::<_, Infallible>(move |tx: Transaction<Infallible>| async move {
                        replay_held_to(
                            &tx,
                            operations,
                            &requirements,
                            &readable,
                            &deleted_tables_clone,
                            &failed_clone,
                        )
                        .await
                    })
                    .await
                {
                    Ok(()) => Ok(CommandResponse::Commit),
                    Err(e) => Err(match failed.take() {
                        Some(failed) => failed.into_error(),
                        None => indexed_db_error_to_io_error(e),
                    }),
                };

                // The tables were emptied in the transaction above, so their
                // stores go only if it succeeded.
                if res.is_ok() && !deleted_tables.borrow().is_empty() {
                    db.close();

                    let current = version.load(std::sync::atomic::Ordering::SeqCst);
                    let new_version = current
                        .checked_add(1)
                        .ok_or_else(|| io::Error::other("IndexedDB version overflow"))?;
                    version.store(new_version, std::sync::atomic::Ordering::SeqCst);

                    *db = Factory::get()
                        .map_err(indexed_db_error_to_io_error)?
                        .open::<Infallible>(
                            &name,
                            new_version,
                            move |evt: VersionChangeEvent<Infallible>| async move {
                                for table_name in deleted_tables.borrow().iter() {
                                    evt.delete_object_store(table_name)?;
                                }
                                Ok(())
                            },
                        )
                        .await
                        .map_err(indexed_db_error_to_io_error)?
                        .into_manual_close();
                    db.close_on_version_change();
                }

                res
            }
            .boxed_local()
        };

        let (response_sender, response_receiver) = oneshot::channel();
        self.command_request_sender
            .unbounded_send((Box::new(commit_closure), response_sender))
            .map_err(|_| io::Error::other("Failed to send command request"))?;

        let response = response_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive command response"))?;

        if let CommandResponse::Commit = response {
            return Ok(());
        }
        if let CommandResponse::Error(e) = response {
            return Err(e);
        }

        Err(io::Error::other("Unexpected response type"))
    }
}

/// A requirement of a batch, read in its transaction after the first `at`
/// of the transaction's operations.
#[derive(Clone)]
struct Requirement {
    at: usize,
    table_name: String,
    key: String,
    value: Option<Vec<u8>>,
}

impl Requirement {
    /// What the batch fails with when this requirement does not hold.
    fn failed(&self) -> RequirementFailed {
        RequirementFailed {
            table_name: self.table_name.clone(),
            key: self.key.clone(),
        }
    }
}

/// Commits `operations`, which write the tables `table_names`, held to
/// `requirements`, in one version change: it creates the stores of those
/// tables that the database lacks, replays the operations, reads each
/// requirement after the operations it follows, and deletes the stores of the
/// tables the operations leave deleted. A requirement that does not hold
/// aborts it, and none of it is applied.
///
/// The version change opens the database one version above the connection's.
/// A connection that missed a version change made by another one asks for a
/// version the database has already reached, or passed: nothing is applied,
/// and the command fails as on a lost connection, to run again on a new one.
async fn commit_in_version_change(
    db: &mut Database,
    name: &str,
    version: &AtomicU32,
    operations: Vec<(String, Arc<WriteOperation>)>,
    requirements: Vec<Requirement>,
    table_names: HashSet<String>,
) -> io::Result<CommandResponse> {
    db.close();

    let current = version.load(std::sync::atomic::Ordering::SeqCst);
    let new_version = current
        .checked_add(1)
        .ok_or_else(|| io::Error::other("IndexedDB version overflow"))?;
    version.store(new_version, std::sync::atomic::Ordering::SeqCst);

    let upgraded = Rc::new(Cell::new(false));
    let upgraded_in_version_change = Rc::clone(&upgraded);
    let failed = Rc::new(RefCell::new(None));
    let failed_in_version_change = Rc::clone(&failed);
    let opened = Factory::get()
        .map_err(indexed_db_error_to_io_error)?
        .open::<Infallible>(
            name,
            new_version,
            move |evt: VersionChangeEvent<Infallible>| async move {
                upgraded_in_version_change.set(true);
                let stored: HashSet<String> =
                    evt.database().object_store_names().into_iter().collect();
                for table_name in table_names.difference(&stored) {
                    evt.build_object_store(table_name).create()?;
                }
                let readable: HashSet<String> = stored.union(&table_names).cloned().collect();
                let deleted_tables = RefCell::new(HashSet::new());
                replay_held_to(
                    evt.transaction(),
                    operations,
                    &requirements,
                    &readable,
                    &deleted_tables,
                    &failed_in_version_change,
                )
                .await?;
                for table_name in deleted_tables.into_inner() {
                    evt.delete_object_store(&table_name)?;
                }
                Ok(())
            },
        )
        .await;

    // A connection behind the database: the command runs again on a new one.
    let behind = || {
        io::Error::other(ConnectionLost(format!(
            "{:?}",
            indexed_db::Error::<Infallible>::VersionTooOld
        )))
    };
    match opened {
        Ok(opened) => {
            *db = opened.into_manual_close();
            db.close_on_version_change();
            // Not upgraded: the database was at that version already.
            if upgraded.get() {
                Ok(CommandResponse::Commit)
            } else {
                Err(behind())
            }
        }
        Err(e) => match failed.take() {
            Some(failed) => Err(failed.into_error()),
            None => Err(match e {
                indexed_db::Error::VersionTooOld => behind(),
                e => indexed_db_error_to_io_error(e),
            }),
        },
    }
}

/// Replays `operations` in `tx`, and reads each of `requirements` after the
/// operations it follows. The first requirement that does not hold is put in
/// `failed`, and ends the replay with an error that aborts `tx`.
///
/// `readable` names the stores `tx` reaches: a requirement on a table that
/// has none holds no key. The tables the operations leave deleted are put in
/// `deleted_tables`.
async fn replay_held_to(
    tx: &Transaction<Infallible>,
    operations: Vec<(String, Arc<WriteOperation>)>,
    requirements: &[Requirement],
    readable: &HashSet<String>,
    deleted_tables: &RefCell<HashSet<String>>,
    failed: &RefCell<Option<RequirementFailed>>,
) -> Result<(), indexed_db::Error<Infallible>> {
    let mut stores = HashMap::<String, Rc<ObjectStore<Infallible>>>::new();
    let mut requirements = requirements.iter().peekable();
    for (done, (op_table_name, op)) in operations.into_iter().enumerate() {
        while let Some(requirement) = requirements.next_if(|r| r.at <= done) {
            hold_to(tx, &mut stores, requirement, readable, failed).await?;
        }
        match op(open_store(tx, &mut stores, &op_table_name)?).await? {
            Some(TableUpdate::Created(table_name)) => {
                deleted_tables.borrow_mut().remove(&table_name);
            }
            Some(TableUpdate::Deleted(table_name)) => {
                deleted_tables.borrow_mut().insert(table_name);
            }
            None => {}
        }
    }
    for requirement in requirements {
        hold_to(tx, &mut stores, requirement, readable, failed).await?;
    }
    Ok(())
}

/// Reads `requirement` in `tx`. If it does not hold, puts it in `failed` and
/// returns an error that aborts `tx`.
async fn hold_to(
    tx: &Transaction<Infallible>,
    stores: &mut HashMap<String, Rc<ObjectStore<Infallible>>>,
    requirement: &Requirement,
    readable: &HashSet<String>,
    failed: &RefCell<Option<RequirementFailed>>,
) -> Result<(), indexed_db::Error<Infallible>> {
    let value = if readable.contains(&requirement.table_name) {
        open_store(tx, stores, &requirement.table_name)?
            .get(&JsValue::from(requirement.key.as_str()))
            .await?
            .map(|value| Uint8Array::from(value).to_vec())
    } else {
        None
    };
    if value == requirement.value {
        return Ok(());
    }
    failed.replace(Some(requirement.failed()));
    // Aborts the transaction, which undoes the operations replayed so far.
    Err(indexed_db::Error::ReadOnly)
}

/// Answers `read` on the database as a write transaction has staged it.
///
/// The read runs in a read-write transaction that replays the staged
/// operations first and is then aborted, so it sees what the stores hold
/// plus what was staged, and keeps none of it. An operation reaches only the
/// store of its own table, so a read of one table replays that table's
/// operations and opens that store alone; the table names replay them all.
///
/// IndexedDB opens a transaction only over stores that exist, and creates
/// stores only in a version change. A store the transaction needs that the
/// database does not have yet is therefore created first, in one version
/// change, and deleted after the read, as the write transaction has not
/// committed it.
async fn run_staged_read(
    db: &RwLock<Database>,
    name: &str,
    version: &AtomicU32,
    operations: Vec<(String, Arc<WriteOperation>)>,
    read: StagedRead,
) -> io::Result<CommandResponse> {
    let mut db = db.write().await;
    let stored: BTreeSet<String> = db.object_store_names().into_iter().collect();

    let (operations, scope) = match &read {
        StagedRead::Table(table_name, table_read) => {
            let operations: Vec<_> = operations
                .into_iter()
                .filter(|(op_table_name, _)| op_table_name == table_name)
                .collect();
            if operations.is_empty() && !stored.contains(table_name) {
                return Ok(table_read.empty());
            }
            (operations, BTreeSet::from([table_name.clone()]))
        }
        StagedRead::TableNames => {
            let scope: BTreeSet<String> = operations
                .iter()
                .map(|(op_table_name, _)| op_table_name.clone())
                .collect();
            if scope.is_empty() {
                return Ok(CommandResponse::TableNames(stored.into_iter().collect()));
            }
            (operations, scope)
        }
    };

    let missing: Vec<String> = scope.difference(&stored).cloned().collect();
    if !missing.is_empty() {
        change_stores(&mut db, name, version, missing.clone(), Vec::new()).await?;
    }

    let response = replay_and_read(&db, &scope, operations, read, stored).await;

    if !missing.is_empty() {
        let deleted = change_stores(&mut db, name, version, Vec::new(), missing).await;
        if response.is_ok() {
            deleted?;
        }
    }

    response
}

/// Runs `read` in a read-write transaction over `scope` that replays
/// `operations` first, and then aborts that transaction, so that none of
/// them is kept.
///
/// `stored` names the stores the database had before any was created for the
/// read. [`StagedRead::TableNames`] answers those, with the tables the
/// operations create added and the ones they delete removed.
async fn replay_and_read(
    db: &Database,
    scope: &BTreeSet<String>,
    operations: Vec<(String, Arc<WriteOperation>)>,
    read: StagedRead,
    stored: BTreeSet<String>,
) -> io::Result<CommandResponse> {
    let answer = Rc::new(RefCell::new(None));
    let answer_in_transaction = Rc::clone(&answer);
    let scope: Vec<&str> = scope.iter().map(String::as_str).collect();
    let result = db
        .transaction(&scope)
        .rw()
        .run::<(), Infallible>(move |tx: Transaction<Infallible>| async move {
            let mut stores = HashMap::<String, Rc<ObjectStore<Infallible>>>::new();
            let mut table_names = stored;
            for (op_table_name, op) in operations {
                match op(open_store(&tx, &mut stores, &op_table_name)?).await? {
                    Some(TableUpdate::Created(table_name)) => {
                        table_names.insert(table_name);
                    }
                    Some(TableUpdate::Deleted(table_name)) => {
                        table_names.remove(&table_name);
                    }
                    None => {}
                }
            }

            let response = match read {
                StagedRead::Table(table_name, table_read) => {
                    let store = open_store(&tx, &mut stores, &table_name)?;
                    table_read.run(&store).await?
                }
                StagedRead::TableNames => {
                    CommandResponse::TableNames(table_names.into_iter().collect())
                }
            };
            answer_in_transaction.replace(Some(response));

            // Aborts the transaction, which undoes the replayed operations.
            Err(indexed_db::Error::ReadOnly)
        })
        .await;

    match result {
        Ok(()) | Err(indexed_db::Error::ReadOnly) => answer
            .take()
            .ok_or_else(|| io::Error::other("The read gave no answer")),
        Err(e) => Err(indexed_db_error_to_io_error(e)),
    }
}

/// The store of `table_name` in `tx`, opened once per transaction.
fn open_store(
    tx: &Transaction<Infallible>,
    stores: &mut HashMap<String, Rc<ObjectStore<Infallible>>>,
    table_name: &str,
) -> Result<Rc<ObjectStore<Infallible>>, indexed_db::Error<Infallible>> {
    if let Some(store) = stores.get(table_name) {
        return Ok(Rc::clone(store));
    }
    let store = Rc::new(tx.object_store(table_name)?);
    stores.insert(table_name.to_string(), Rc::clone(&store));
    Ok(store)
}

/// Closes the connection and opens the database one version up, creating
/// the stores in `create` and deleting those in `delete` in that version
/// change.
async fn change_stores(
    db: &mut Database,
    name: &str,
    version: &AtomicU32,
    create: Vec<String>,
    delete: Vec<String>,
) -> io::Result<()> {
    db.close();

    let current = version.load(std::sync::atomic::Ordering::SeqCst);
    let new_version = current
        .checked_add(1)
        .ok_or_else(|| io::Error::other("IndexedDB version overflow"))?;
    version.store(new_version, std::sync::atomic::Ordering::SeqCst);

    *db = Factory::get()
        .map_err(indexed_db_error_to_io_error)?
        .open::<Infallible>(
            name,
            new_version,
            move |evt: VersionChangeEvent<Infallible>| async move {
                for table_name in create {
                    evt.build_object_store(&table_name).create()?;
                }
                for table_name in delete {
                    evt.delete_object_store(&table_name)?;
                }
                Ok(())
            },
        )
        .await
        .map_err(indexed_db_error_to_io_error)?
        .into_manual_close();
    db.close_on_version_change();

    Ok(())
}

#[cfg_attr(all(not(target_arch = "wasm32"), feature = "std"), async_trait)]
#[cfg_attr(any(target_arch = "wasm32", not(feature = "std")), async_trait(?Send))]
impl<'a> AsyncKVReadTransaction<'a> for WriteTransaction {
    async fn get(&self, table_name: &str, key: &str) -> io::Result<Option<Vec<u8>>> {
        let read = StagedRead::Table(table_name.to_string(), TableRead::Get(key.to_string()));
        match self.staged_read(read).await? {
            CommandResponse::Get(value) => Ok(value),
            _ => Err(io::Error::other("Unexpected response type")),
        }
    }

    async fn iter(&self, table_name: &str) -> io::Result<Vec<(String, Vec<u8>)>> {
        let read = StagedRead::Table(table_name.to_string(), TableRead::Iter);
        match self.staged_read(read).await? {
            CommandResponse::Iter(key_values) => Ok(key_values),
            _ => Err(io::Error::other("Unexpected response type")),
        }
    }

    async fn table_names(&self) -> io::Result<Vec<String>> {
        match self.staged_read(StagedRead::TableNames).await? {
            CommandResponse::TableNames(table_names) => Ok(table_names),
            _ => Err(io::Error::other("Unexpected response type")),
        }
    }

    async fn iter_range(
        &self,
        table_name: &str,
        range: crate::KeyRange,
    ) -> io::Result<Vec<(String, Vec<u8>)>> {
        // The staged writes are replayed and IndexedDB reads the range's
        // bounds (see `idb_bounds`); the range is then applied to what it
        // returns.  `keys_range` below fetches keys only and is cheaper
        // whenever values are not needed.
        let Some(bounds) = idb_bounds(&range) else {
            return Ok(Vec::new());
        };
        let read = StagedRead::Table(table_name.to_string(), TableRead::Rows(bounds));
        match self.staged_read(read).await? {
            CommandResponse::Iter(items) => Ok(crate::apply_range_in_memory(items, &range)),
            _ => Err(io::Error::other("Unexpected response type")),
        }
    }

    // The trait's default reads the whole store; a prefix read is the
    // prefix's key range.
    async fn iter_from_prefix(
        &self,
        table_name: &str,
        prefix: &str,
    ) -> io::Result<Vec<(String, Vec<u8>)>> {
        AsyncKVReadTransaction::iter_range(self, table_name, crate::KeyRange::prefix(prefix)).await
    }

    async fn keys_range(
        &self,
        table_name: &str,
        range: crate::KeyRange,
    ) -> io::Result<Vec<String>> {
        // Reads the keys between the range's bounds only (`getAllKeys`), then
        // applies the range client-side.
        let Some(bounds) = idb_bounds(&range) else {
            return Ok(Vec::new());
        };
        let read = StagedRead::Table(table_name.to_string(), TableRead::Keys(bounds));
        match self.staged_read(read).await? {
            CommandResponse::Keys(keys) => Ok(keys_apply_range(keys, &range)),
            _ => Err(io::Error::other("Unexpected response type")),
        }
    }
}

#[cfg_attr(all(not(target_arch = "wasm32"), feature = "std"), async_trait)]
#[cfg_attr(any(target_arch = "wasm32", not(feature = "std")), async_trait(?Send))]
impl<'a> AsyncKVWriteTransaction<'a> for WriteTransaction {
    async fn insert(
        &mut self,
        table_name: &str,
        key: &str,
        value: &[u8],
    ) -> io::Result<Option<Vec<u8>>> {
        let old_value = self.get(table_name, key).await?;

        let table_name_clone = table_name.to_string();
        let key = key.to_string();
        let value = value.to_vec();
        let op = move |table: Rc<ObjectStore<Infallible>>| -> Pin<
            Box<dyn Future<Output = Result<Option<TableUpdate>, indexed_db::Error<Infallible>>>>,
        > {
            let table_name = table_name_clone.to_string();
            let key = key.to_string();
            let value = value.clone();
            Box::pin(async move {
                table
                    .put_kv(&JsValue::from(key), &Uint8Array::from(value.as_ref()))
                    .await?;
                // If the table did not exist before, it will be created
                Ok(Some(TableUpdate::Created(table_name)))
            })
        };

        self.operations.push((table_name.to_string(), Arc::new(op)));

        Ok(old_value)
    }

    async fn remove(&mut self, table_name: &str, key: &str) -> io::Result<Option<Vec<u8>>> {
        let old_value = self.get(table_name, key).await?;

        let table_name = table_name.to_string();
        let key = key.to_string();
        let op = move |table: Rc<ObjectStore<Infallible>>| -> Pin<
            Box<dyn Future<Output = Result<Option<TableUpdate>, indexed_db::Error<Infallible>>>>,
        > {
            let key = key.to_string();
            Box::pin(async move {
                match table.delete(&JsValue::from(key)).await {
                    Ok(()) => {}
                    Err(indexed_db::Error::DoesNotExist) => {
                        // If the key does not exist, do nothing
                    }
                    Err(e) => {
                        return Err(e);
                    }
                }
                Ok(None)
            })
        };

        self.operations.push((table_name, Arc::new(op)));

        Ok(old_value)
    }

    async fn delete_table(&mut self, table_name: &str) -> io::Result<()> {
        self.deletes_tables = true;
        let table_name_clone = table_name.to_string();
        let op = move |db_table: Rc<ObjectStore<Infallible>>| -> Pin<
            Box<dyn Future<Output = Result<Option<TableUpdate>, indexed_db::Error<Infallible>>>>,
        > {
            let table_name = table_name_clone.to_string();
            Box::pin(async move {
                for key in db_table.get_all_keys(None).await? {
                    db_table.delete(&key).await?;
                }

                Ok(Some(TableUpdate::Deleted(table_name)))
            })
        };

        self.operations.push((table_name.to_string(), Arc::new(op)));

        Ok(())
    }

    async fn clear(&mut self) -> io::Result<()> {
        let table_names = self.table_names().await?;
        for table_name in table_names {
            self.delete_table(&table_name).await?;
        }
        Ok(())
    }

    async fn commit(self) -> io::Result<()> {
        self.commit_held_to(Vec::new()).await
    }

    async fn abort(self) -> io::Result<()> {
        // Simply drop the transaction without committing
        Ok(())
    }

    async fn batch_commit(mut self, ops: Vec<crate::transactional::WriteOp>) -> io::Result<()> {
        use crate::transactional::WriteOp;
        let mut requirements = Vec::new();
        for op in ops {
            match op {
                WriteOp::Insert {
                    table_name,
                    key,
                    value,
                } => {
                    let table_name_clone = table_name.clone();
                    let op = move |table: Rc<ObjectStore<Infallible>>| -> Pin<
                        Box<
                            dyn Future<
                                Output = Result<Option<TableUpdate>, indexed_db::Error<Infallible>>,
                            >,
                        >,
                    > {
                        let table_name = table_name_clone.clone();
                        let key = key.clone();
                        let value = value.clone();
                        Box::pin(async move {
                            table
                                .put_kv(&JsValue::from(key), &Uint8Array::from(value.as_ref()))
                                .await?;
                            Ok(Some(TableUpdate::Created(table_name)))
                        })
                    };
                    self.operations.push((table_name, Arc::new(op)));
                }
                WriteOp::Remove { table_name, key } => {
                    let op = move |table: Rc<ObjectStore<Infallible>>| -> Pin<
                        Box<
                            dyn Future<
                                Output = Result<Option<TableUpdate>, indexed_db::Error<Infallible>>,
                            >,
                        >,
                    > {
                        let key = key.clone();
                        Box::pin(async move {
                            match table.delete(&JsValue::from(key)).await {
                                Ok(()) => {}
                                Err(indexed_db::Error::DoesNotExist) => {}
                                Err(e) => return Err(e),
                            }
                            Ok(None)
                        })
                    };
                    self.operations.push((table_name, Arc::new(op)));
                }
                WriteOp::DeleteTable { table_name } => {
                    self.delete_table(&table_name).await?;
                }
                WriteOp::Clear => {
                    self.clear().await?;
                }
                WriteOp::Require {
                    table_name,
                    key,
                    value,
                } => requirements.push(Requirement {
                    at: self.operations.len(),
                    table_name,
                    key,
                    value,
                }),
            }
        }
        self.commit_held_to(requirements).await
    }
}

#[cfg_attr(all(not(target_arch = "wasm32"), feature = "std"), async_trait)]
#[cfg_attr(any(target_arch = "wasm32", not(feature = "std")), async_trait(?Send))]
impl AsyncTransactionalKVDB for IndexedDB {
    type ReadTransaction<'a> = ReadTransaction;
    type WriteTransaction<'a> = WriteTransaction;

    async fn begin_read(&self) -> io::Result<Self::ReadTransaction<'_>> {
        Ok(ReadTransaction {
            command_request_sender: self.command_request_sender.clone(),
        })
    }

    async fn begin_write(&self) -> io::Result<Self::WriteTransaction<'_>> {
        Ok(WriteTransaction {
            name: self.name.clone(),
            version: self.version.clone(),
            command_request_sender: self.command_request_sender.clone(),
            operations: Vec::new(),
            deletes_tables: false,
        })
    }

    async fn try_recover(&self) -> io::Result<()> {
        self.try_recover_from_error().await
    }
}
