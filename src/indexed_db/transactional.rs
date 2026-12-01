use std::{
    cell::RefCell,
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
    AsyncKVReadTransaction, AsyncKVWriteTransaction, AsyncTransactionalKVDB,
    indexed_db::{CommandRequestClosure, CommandResponse, indexed_db_error_to_io_error},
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
pub struct WriteTransaction {
    name: String,
    version: Arc<AtomicU32>,
    command_request_sender:
        UnboundedSender<(CommandRequestClosure, oneshot::Sender<CommandResponse>)>,
    operations: Vec<(
        String, // table name
        Arc<WriteOperation>,
    )>,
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
        // IndexedDB is read through `getAll` over the actor protocol, which
        // exposes no server-side range scan, so the store is fetched and the
        // range applied client-side.  Spelled out here rather than inherited
        // from a trait default so the cost is visible at the implementation
        // that pays it; `keys_range` below fetches keys only and is cheaper
        // whenever values are not needed.
        let items = match &range.prefix {
            Some(p) => self.iter_from_prefix(table_name, p.as_str()).await?,
            None => self.iter(table_name).await?,
        };
        Ok(crate::apply_range_in_memory(items, &range))
    }

    async fn keys_range(
        &self,
        table_name: &str,
        range: crate::KeyRange,
    ) -> io::Result<Vec<String>> {
        // Native key-only fetch via IDB `getAllKeys`, then apply the range
        // client-side.  No value blobs are touched.
        let keys = read_all_keys(&self.command_request_sender, table_name).await?;
        Ok(keys_apply_range(keys, &range))
    }
}

/// Dispatches a read-only `getAllKeys` command via the actor channel and
/// returns the raw key list.  Shared by read and write transactional
/// `keys_range` implementations.
async fn read_all_keys(
    sender: &UnboundedSender<(CommandRequestClosure, oneshot::Sender<CommandResponse>)>,
    table_name: &str,
) -> io::Result<Vec<String>> {
    let table_name = table_name.to_string();
    let keys_closure = move |db: Rc<RwLock<Database>>| {
        let table_name = table_name.clone();
        async move {
            let db = db.read().await;
            let table_name = table_name.to_string();
            let keys = match db
                .transaction(&[&table_name])
                .run::<_, Infallible>(move |tx: Transaction<Infallible>| async move {
                    let table = tx.object_store(&table_name)?;
                    let raw = table.get_all_keys(None).await?;
                    Ok(raw
                        .into_iter()
                        .map(|k| k.as_string().unwrap_or_default())
                        .collect::<Vec<_>>())
                })
                .await
                .map_err(indexed_db_error_to_io_error)
            {
                Ok(keys) => keys,
                Err(e) => {
                    if e.kind() == io::ErrorKind::NotFound {
                        return Ok(CommandResponse::Keys(Vec::new()));
                    } else {
                        return Err(e);
                    }
                }
            };
            Ok::<_, io::Error>(CommandResponse::Keys(keys))
        }
        .boxed_local()
    };

    let (response_sender, response_receiver) = oneshot::channel();
    sender
        .unbounded_send((Box::new(keys_closure), response_sender))
        .map_err(|_| io::Error::other("Failed to send command request"))?;
    let response = response_receiver
        .await
        .map_err(|_| io::Error::other("Failed to receive command response"))?;
    match response {
        CommandResponse::Keys(keys) => Ok(keys),
        CommandResponse::Error(e) => Err(e),
        _ => Err(io::Error::other("Unexpected response type")),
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
    /// Every key.
    Keys,
}

impl TableRead {
    /// The answer for a table that holds nothing.
    fn empty(&self) -> CommandResponse {
        match self {
            TableRead::Get(_) => CommandResponse::Get(None),
            TableRead::Iter => CommandResponse::Iter(Vec::new()),
            TableRead::Keys => CommandResponse::Keys(Vec::new()),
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
            TableRead::Keys => CommandResponse::Keys(
                store
                    .get_all_keys(None)
                    .await?
                    .into_iter()
                    .map(|key| key.as_string().unwrap_or_default())
                    .collect(),
            ),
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
        // IndexedDB is read through `getAll` over the actor protocol, which
        // exposes no server-side range scan, so the store is fetched and the
        // range applied client-side.  Spelled out here rather than inherited
        // from a trait default so the cost is visible at the implementation
        // that pays it; `keys_range` below fetches keys only and is cheaper
        // whenever values are not needed.
        let items = match &range.prefix {
            Some(p) => self.iter_from_prefix(table_name, p.as_str()).await?,
            None => self.iter(table_name).await?,
        };
        Ok(crate::apply_range_in_memory(items, &range))
    }

    async fn keys_range(
        &self,
        table_name: &str,
        range: crate::KeyRange,
    ) -> io::Result<Vec<String>> {
        // Reads keys only (`getAllKeys`), then applies the range client-side.
        let read = StagedRead::Table(table_name.to_string(), TableRead::Keys);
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
        let operations = self.operations;
        let name = self.name.clone();
        let version = self.version.clone();
        let commit_closure = move |db: Rc<RwLock<Database>>| {
            let operations = operations.clone();
            let name = name.clone();
            let version = version.clone();
            async move {
                let mut table_names = HashSet::new();
                for (op_table_name, _) in &operations {
                    table_names.insert(op_table_name.clone());
                }

                if table_names.is_empty() {
                    return Ok(CommandResponse::Commit);
                }

                let mut db = db.write().await;

                // create object stores if they do not exist
                let new_table_names: Vec<String> = table_names
                    .difference(&db.object_store_names().into_iter().collect())
                    .cloned()
                    .collect();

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
                }

                let deleted_tables = Rc::new(RefCell::new(HashSet::new()));
                let deleted_tables_clone = Rc::clone(&deleted_tables);
                let res = match db
                    .transaction(
                        &table_names
                            .iter()
                            .map(|s| s.as_str())
                            .collect::<Vec<&str>>(),
                    )
                    .rw()
                    .run::<_, Infallible>(move |tx: Transaction<Infallible>| async move {
                        // cache opened tables
                        let mut tables = HashMap::<String, Rc<ObjectStore<Infallible>>>::new();

                        // perform all queued operations
                        for (op_table_name, op) in operations {
                            let table = if let Some(t) = tables.get(&op_table_name) {
                                t.clone()
                            } else {
                                let t = Rc::new(tx.object_store(&op_table_name)?);
                                tables.insert(op_table_name.clone(), Rc::clone(&t));
                                t
                            };

                            if let Some(table_update) = op(table).await? {
                                match table_update {
                                    TableUpdate::Created(name) => {
                                        deleted_tables_clone.borrow_mut().remove(&name);
                                    }
                                    TableUpdate::Deleted(name) => {
                                        deleted_tables_clone.borrow_mut().insert(name);
                                    }
                                }
                            }
                        }

                        Ok::<_, indexed_db::Error<Infallible>>(())
                    })
                    .await
                    .map_err(indexed_db_error_to_io_error)
                {
                    Ok(()) => Ok(CommandResponse::Commit),
                    Err(e) => Err(e),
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

    async fn abort(self) -> io::Result<()> {
        // Simply drop the transaction without committing
        Ok(())
    }

    async fn batch_commit(mut self, ops: Vec<crate::transactional::WriteOp>) -> io::Result<()> {
        use crate::transactional::WriteOp;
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
            }
        }
        self.commit().await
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
        })
    }

    async fn try_recover(&self) -> io::Result<()> {
        self.try_recover_from_error().await
    }
}
