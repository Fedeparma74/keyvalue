//! Browser [IndexedDB](https://developer.mozilla.org/en-US/docs/Web/API/IndexedDB_API)-backed
//! key-value store (**WASM-only**, async-only).
//!
//! IndexedDB is a transactional, object-oriented database built into every
//! modern browser.  This module wraps it behind a command-channel pattern:
//! a background task (spawned via [`wasmt`]) owns the database connection and
//! processes requests sequentially, making the API safe to use from any async
//! context.
//!
//! Tables are mapped to IndexedDB *object stores*.  Because object stores
//! can only be created/deleted during a *version change* event, table
//! creation and deletion bump the database version and re-open the
//! connection.  This makes structural changes (create/drop table) heavier
//! than data operations.
//!
//! ## Feature flags
//!
//! * `indexed-db` — Enables this module and pulls in the `indexed-db`,
//!   `js-sys` and `wasmt` crates.
//! * `transactional` — Adds [`AsyncTransactionalKVDB`](crate::AsyncTransactionalKVDB)
//!   support with read/write transaction types.
//!
//! ## Threading
//!
//! When the WASM binary is compiled with `target-feature = +atomics,
//! +bulk-memory, +mutable-globals`, the background task is spawned on a
//! Web Worker via [`wasmt::task::spawn`]; otherwise [`wasmt::task::spawn_local`]
//! is used.

use core::{convert::Infallible, pin::Pin};
use std::{
    io,
    rc::Rc,
    sync::{Arc, atomic::AtomicU32},
};

use async_trait::async_trait;
use futures::{
    FutureExt, StreamExt,
    channel::{mpsc::UnboundedSender, oneshot},
};
use indexed_db::{Database, Factory, Transaction, VersionChangeEvent};
use js_sys::{Uint8Array, wasm_bindgen::JsValue};
use tokio::sync::RwLock;

use crate::AsyncKeyValueDB;

#[cfg(feature = "transactional")]
mod transactional;

#[cfg(feature = "transactional")]
pub use self::transactional::{ReadTransaction, WriteTransaction};

/// A command run against the connection. It may run a second time, on a new
/// connection, when the first run finds its connection gone, so each run works
/// on its own copy of what it captured.
type CommandRequestClosure = Box<
    dyn Fn(
            Rc<RwLock<Database>>,
        ) -> Pin<Box<dyn Future<Output = Result<CommandResponse, std::io::Error>>>>
        + Send,
>;

enum CommandResponse {
    Insert,
    Get(Option<Vec<u8>>),
    Remove(Option<Vec<u8>>),
    Iter(Vec<(String, Vec<u8>)>),
    TableNames(Vec<String>),
    DeleteTable,
    ContainsKey(bool),
    Keys(Vec<String>),
    Values(Vec<Vec<u8>>),
    Clear,
    Commit,
    Recover,
    #[cfg(feature = "test-wasm")]
    CloseConnection,
    Error(std::io::Error),
}

/// Configuration for an [`IndexedDB`] instance.
///
/// Use [`Default`] is not provided because `db_name` is always required.
#[derive(Debug, Clone)]
pub struct IndexedDBConfig {
    /// Database name passed to the browser IndexedDB API.
    pub db_name: String,
}

impl IndexedDBConfig {
    /// Creates a new config with the given database name.
    pub fn new(db_name: impl Into<String>) -> Self {
        Self {
            db_name: db_name.into(),
        }
    }
}

/// Async key-value database backed by the browser's IndexedDB API (**WASM-only**).
///
/// Internally runs a single-threaded event loop that serialises all
/// IndexedDB operations through a command channel.  This ensures that
/// version-change transactions (needed to create/delete object stores) are
/// never interleaved with data transactions.
///
/// Created via [`IndexedDB::open`].  The database connection is closed
/// automatically when the struct is dropped, or by its [`closer`](Self::closer).
///
/// Every connection the task opens closes as soon as another connection asks
/// to upgrade or delete the database, so a connection is never what that
/// request waits for. The task's next command then opens the database again.
pub struct IndexedDB {
    name: String,
    version: Arc<AtomicU32>,
    closer: IndexedDBCloser,
    command_request_sender:
        UnboundedSender<(CommandRequestClosure, oneshot::Sender<CommandResponse>)>,
}

impl Drop for IndexedDB {
    fn drop(&mut self) {
        // The task closes the database connection and ends. A command it is
        // running finishes first, as a transaction must not be dropped while
        // one of its requests is in flight.
        self.closer.ask();
    }
}

/// Closes an [`IndexedDB`]'s connection and ends the task that holds it, from
/// wherever the handle is.
///
/// For the owner of a handle that is not dropped where it lives: a handle held
/// by a Web Worker that ends without running destructors leaves its task and
/// its connection open until the page closes.
#[derive(Clone)]
pub struct IndexedDBCloser {
    /// A close asked for: with whom to tell once the task has ended, or no one.
    close_sender: UnboundedSender<Option<oneshot::Sender<()>>>,
}

impl IndexedDBCloser {
    /// Closes the database: the commands already sent to it run, then its
    /// connection closes and its task ends. Resolves once the task has ended,
    /// at once when it had already. A command sent afterwards fails.
    pub async fn close(&self) {
        let (ended_sender, ended) = oneshot::channel();
        if self.close_sender.unbounded_send(Some(ended_sender)).is_ok() {
            // The task drops the sender when it ends.
            let _ = ended.await;
        }
    }

    /// Asks the task to close the database, without waiting for it.
    fn ask(&self) {
        self.close_sender.unbounded_send(None).ok();
    }
}

impl IndexedDB {
    pub async fn open(db_name: &str) -> io::Result<Self> {
        let (init_res_sender, init_res_receiver) =
            futures::channel::oneshot::channel::<io::Result<u32>>();

        let (command_sender, mut command_receiver) = futures::channel::mpsc::unbounded::<(
            CommandRequestClosure,
            oneshot::Sender<CommandResponse>,
        )>();
        let (close_sender, mut close_receiver) =
            futures::channel::mpsc::unbounded::<Option<oneshot::Sender<()>>>();

        let version = Arc::new(AtomicU32::new(0));
        let task_version = version.clone();
        let db_name_clone = db_name.to_string();
        let idb_task = async move {
            let db_factory = match Factory::get() {
                Ok(factory) => factory,
                Err(e) => {
                    init_res_sender
                        .send(Err(indexed_db_error_to_io_error(e)))
                        .ok();
                    return;
                }
            };

            let (db_version, db) = match db_factory.open_latest_version(&db_name_clone).await {
                Ok(db) => (
                    db.version(),
                    Rc::new(RwLock::new(closing_on_version_change(db))),
                ),
                Err(e) => {
                    init_res_sender
                        .send(Err(indexed_db_error_to_io_error(e)))
                        .ok();
                    return;
                }
            };

            init_res_sender.send(Ok(db_version)).ok();

            loop {
                futures::select! {
                    (command, command_response_sender) = command_receiver.select_next_some() => {
                        let response = run_command(&command, &db, &db_name_clone, &task_version).await;
                        command_response_sender
                            .send(response.unwrap_or_else(CommandResponse::Error))
                            .ok();
                    }
                    _ended = close_receiver.select_next_some() => {
                        // The commands already sent run first: their senders
                        // handed them over, and a write handed over commits.
                        while let Ok((command, command_response_sender)) =
                            command_receiver.try_recv()
                        {
                            let response =
                                run_command(&command, &db, &db_name_clone, &task_version).await;
                            command_response_sender
                                .send(response.unwrap_or_else(CommandResponse::Error))
                                .ok();
                        }
                        db.read().await.close();
                        // Ending drops `_ended` and every close still asked
                        // for, which tells whoever waits that the task ended.
                        return;
                    }
                }
            }
        };

        #[cfg(all(
            target_feature = "atomics",
            target_feature = "bulk-memory",
            target_feature = "mutable-globals"
        ))]
        wasmt::task::spawn(idb_task);

        #[cfg(not(all(
            target_feature = "atomics",
            target_feature = "bulk-memory",
            target_feature = "mutable-globals"
        )))]
        wasmt::task::spawn_local(idb_task);

        let db_version = init_res_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive initialization response"))??;
        version.store(db_version, std::sync::atomic::Ordering::SeqCst);

        Ok(Self {
            name: db_name.to_string(),
            version,
            closer: IndexedDBCloser { close_sender },
            command_request_sender: command_sender,
        })
    }

    /// What closes this database from wherever this handle is; see
    /// [`IndexedDBCloser`].
    pub fn closer(&self) -> IndexedDBCloser {
        self.closer.clone()
    }

    /// Opens an IndexedDB database with custom [`IndexedDBConfig`].
    pub async fn open_with_config(config: IndexedDBConfig) -> io::Result<Self> {
        Self::open(&config.db_name).await
    }

    /// Attempt to recover from an unrecoverable database error by
    /// closing the current connection and re-opening from the browser.
    pub async fn try_recover_from_error(&self) -> io::Result<()> {
        let name = self.name.clone();
        let version = self.version.clone();

        let recover_closure = move |db: Rc<RwLock<Database>>| {
            let name = name.clone();
            let version = version.clone();
            async move {
                reopen(&db, &name, &version).await?;
                Ok::<_, std::io::Error>(CommandResponse::Recover)
            }
            .boxed_local()
        };

        let (response_sender, response_receiver) = oneshot::channel();
        self.command_request_sender
            .unbounded_send((Box::new(recover_closure), response_sender))
            .map_err(|_| io::Error::other("Failed to send recovery command"))?;

        let response = response_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive recovery response"))?;

        match response {
            CommandResponse::Recover => Ok(()),
            CommandResponse::Error(e) => Err(e),
            _ => Err(io::Error::other("Unexpected response type")),
        }
    }

    /// Closes the connection under this database and leaves the closed
    /// connection in place, so that the next command finds it gone.
    #[cfg(feature = "test-wasm")]
    #[doc(hidden)]
    pub async fn close_connection(&self) -> io::Result<()> {
        let close_closure = |db: Rc<RwLock<Database>>| {
            async move {
                db.read().await.close();
                Ok::<_, std::io::Error>(CommandResponse::CloseConnection)
            }
            .boxed_local()
        };

        let (response_sender, response_receiver) = oneshot::channel();
        self.command_request_sender
            .unbounded_send((Box::new(close_closure), response_sender))
            .map_err(|_| io::Error::other("Failed to send command request"))?;

        let response = response_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive command response"))?;

        match response {
            CommandResponse::CloseConnection => Ok(()),
            CommandResponse::Error(e) => Err(e),
            _ => Err(io::Error::other("Unexpected response type")),
        }
    }
}

/// Closes the connection and opens the database again at its latest version.
async fn reopen(db: &RwLock<Database>, name: &str, version: &AtomicU32) -> io::Result<()> {
    let mut db_guard = db.write().await;
    db_guard.close();

    let new_db = Factory::get()
        .map_err(indexed_db_error_to_io_error)?
        .open_latest_version(name)
        .await
        .map_err(indexed_db_error_to_io_error)?;

    let db_version = new_db.version();
    version.store(db_version, std::sync::atomic::Ordering::SeqCst);

    *db_guard = closing_on_version_change(new_db);

    Ok(())
}

/// Runs `command` on the task's connection.
///
/// A command that finds its connection or its transaction gone runs once more
/// on a new connection. Its failed transaction committed nothing and every
/// write it makes is absolute, so the second run ends where a single
/// successful run would have.
async fn run_command(
    command: &CommandRequestClosure,
    db: &Rc<RwLock<Database>>,
    name: &str,
    version: &AtomicU32,
) -> io::Result<CommandResponse> {
    match command(db.clone()).await {
        Err(e) if is_connection_lost(&e) => match reopen(db, name, version).await {
            Ok(()) => command(db.clone()).await,
            Err(e) => Err(e),
        },
        response => response,
    }
}

/// `db`, set to close as soon as another connection asks to upgrade or delete
/// the database, so that request never waits for it: the task's next command
/// then finds the connection gone and opens the database again.
fn closing_on_version_change(db: Database) -> Database {
    db.close_on_version_change();
    db
}

#[async_trait(?Send)]
impl AsyncKeyValueDB for IndexedDB {
    async fn insert(
        &self,
        table_name: &str,
        key: &str,
        value: &[u8],
    ) -> Result<Option<Vec<u8>>, io::Error> {
        let old_value = self.get(table_name, key).await?;

        let name = self.name.clone();
        let version = self.version.clone();
        let table_name = table_name.to_string();
        let key = key.to_string();
        let value = value.to_vec();
        let insert_closure = move |db: Rc<RwLock<Database>>| {
            let name = name.clone();
            let version = version.clone();
            let table_name = table_name.clone();
            let key = key.clone();
            let value = value.clone();
            async move {
                let mut db = db.write().await;
                if !db.object_store_names().into_iter().any(|n| n == table_name) {
                    db.close();

                    let table_name_str = table_name.to_string();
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
                                evt.build_object_store(&table_name_str).create()?;
                                Ok(())
                            },
                        )
                        .await
                        .map_err(indexed_db_error_to_io_error)?
                        .into_manual_close();
                    db.close_on_version_change();
                }

                let table_name = table_name.to_string();
                let key = key.to_string();
                let value = value.to_vec();
                db.transaction(&[&table_name])
                    .rw()
                    .run::<_, Infallible>(move |tx: Transaction<Infallible>| async move {
                        let table = tx.object_store(&table_name)?;
                        table
                            .put_kv(
                                &JsValue::from(key),
                                &Uint8Array::from(value.as_ref()).into(),
                            )
                            .await?;
                        Ok(())
                    })
                    .await
                    .map_err(indexed_db_error_to_io_error)?;

                Ok::<_, std::io::Error>(CommandResponse::Insert)
            }
            .boxed_local()
        };

        let (response_sender, response_receiver) = oneshot::channel();
        self.command_request_sender
            .unbounded_send((Box::new(insert_closure), response_sender))
            .map_err(|_| io::Error::other("Failed to send command request"))?;

        let response = response_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive command response"))?;

        if let CommandResponse::Insert = response {
            return Ok(old_value);
        }
        if let CommandResponse::Error(e) = response {
            return Err(e);
        }

        Err(io::Error::other("Unexpected response type"))
    }

    async fn get(&self, table_name: &str, key: &str) -> Result<Option<Vec<u8>>, io::Error> {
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

    async fn remove(&self, table_name: &str, key: &str) -> Result<Option<Vec<u8>>, io::Error> {
        if let Some(old_value) = self.get(table_name, key).await? {
            let name = self.name.clone();
            let version = self.version.clone();
            let table_name = table_name.to_string();
            let key = key.to_string();

            let remove_closure = move |db: Rc<RwLock<Database>>| {
                let name = name.clone();
                let version = version.clone();
                let table_name = table_name.clone();
                let key = key.clone();
                let old_value = old_value.clone();
                async move {
                    let mut db = db.write().await;
                    if !db.object_store_names().into_iter().any(|n| n == table_name) {
                        db.close();

                        let table_name_str = table_name.to_string();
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
                                    evt.build_object_store(&table_name_str).create()?;
                                    Ok(())
                                },
                            )
                            .await
                            .map_err(indexed_db_error_to_io_error)?
                            .into_manual_close();
                        db.close_on_version_change();
                    }

                    let table_name = table_name.to_string();
                    let key = key.to_string();
                    if let Err(e) = db
                        .transaction(&[&table_name])
                        .rw()
                        .run::<(), Infallible>(move |tx: Transaction<Infallible>| async move {
                            let table = tx.object_store(&table_name)?;
                            table.delete(&JsValue::from(key)).await?;
                            Ok(())
                        })
                        .await
                        .map_err(indexed_db_error_to_io_error)
                    {
                        if e.kind() == io::ErrorKind::NotFound {
                            return Ok(CommandResponse::Remove(None));
                        } else {
                            return Err(e);
                        }
                    };

                    Ok::<_, std::io::Error>(CommandResponse::Remove(Some(old_value)))
                }
                .boxed_local()
            };

            let (response_sender, response_receiver) = oneshot::channel();
            self.command_request_sender
                .unbounded_send((Box::new(remove_closure), response_sender))
                .map_err(|_| io::Error::other("Failed to send command request"))?;

            let response = response_receiver
                .await
                .map_err(|_| io::Error::other("Failed to receive command response"))?;

            if let CommandResponse::Remove(value) = response {
                return Ok(value);
            }
            if let CommandResponse::Error(e) = response {
                return Err(e);
            }

            Err(io::Error::other("Unexpected response type"))
        } else {
            Ok(None)
        }
    }

    async fn iter_range(
        &self,
        table_name: &str,
        range: crate::KeyRange,
    ) -> Result<Vec<(String, Vec<u8>)>, io::Error> {
        // IndexedDB is read here through `getAll`, which has no ranged form in
        // this actor protocol, so the store is fetched and the range applied
        // afterwards. Written out rather than inherited from a trait default,
        // so the cost is visible at the implementation that pays it.
        let items = match &range.prefix {
            Some(p) => AsyncKeyValueDB::iter_from_prefix(self, table_name, p.as_str()).await?,
            None => AsyncKeyValueDB::iter(self, table_name).await?,
        };
        Ok(crate::apply_range_in_memory(items, &range))
    }

    async fn iter(&self, table_name: &str) -> Result<Vec<(String, Vec<u8>)>, io::Error> {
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
                        // Fetch keys and values in two bulk calls instead of
                        // N+1 `get()` round-trips per key.
                        let keys = table.get_all_keys(None).await?;
                        let values = table.get_all(None).await?;
                        let mut key_values = Vec::with_capacity(keys.len().min(values.len()));
                        for (k, v) in keys.into_iter().zip(values) {
                            let key = k.as_string().unwrap_or_default();
                            let value = Uint8Array::from(v).to_vec();
                            key_values.push((key, value));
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

    async fn table_names(&self) -> Result<Vec<String>, io::Error> {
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

    async fn delete_table(&self, table_name: &str) -> Result<(), io::Error> {
        let name = self.name.clone();
        let version = self.version.clone();
        let table_name = table_name.to_string();
        let delete_table_closure = move |db: Rc<RwLock<Database>>| {
            let name = name.clone();
            let version = version.clone();
            let table_name = table_name.clone();
            async move {
                let mut db = db.write().await;
                if db.object_store_names().into_iter().any(|n| n == table_name) {
                    db.close();

                    let table_name_str = table_name.to_string();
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
                                evt.delete_object_store(&table_name_str)?;
                                Ok(())
                            },
                        )
                        .await
                        .map_err(indexed_db_error_to_io_error)?
                        .into_manual_close();
                    db.close_on_version_change();
                }

                Ok::<_, std::io::Error>(CommandResponse::DeleteTable)
            }
            .boxed_local()
        };

        let (response_sender, response_receiver) = oneshot::channel();
        self.command_request_sender
            .unbounded_send((Box::new(delete_table_closure), response_sender))
            .map_err(|_| io::Error::other("Failed to send command request"))?;

        let response = response_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive command response"))?;

        if let CommandResponse::DeleteTable = response {
            return Ok(());
        }
        if let CommandResponse::Error(e) = response {
            return Err(e);
        }

        Err(io::Error::other("Unexpected response type"))
    }

    async fn contains_key(&self, table_name: &str, key: &str) -> Result<bool, io::Error> {
        let table_name = table_name.to_string();
        let key = key.to_string();
        let contains_key_closure = move |db: Rc<RwLock<Database>>| {
            let table_name = table_name.clone();
            let key = key.clone();
            async move {
                let db = db.read().await;
                let table_name = table_name.to_string();
                let key = key.to_string();
                let contains_key = match db
                    .transaction(&[&table_name])
                    .run(move |tx: Transaction<Infallible>| async move {
                        let table = tx.object_store(&table_name)?;
                        let contains_key = table.contains(&JsValue::from(key)).await?;
                        Ok(contains_key)
                    })
                    .await
                    .map_err(indexed_db_error_to_io_error)
                {
                    Ok(contains_key) => contains_key,
                    Err(e) => {
                        if e.kind() == io::ErrorKind::NotFound {
                            return Ok(CommandResponse::ContainsKey(false));
                        } else {
                            return Err(e);
                        }
                    }
                };

                Ok::<_, std::io::Error>(CommandResponse::ContainsKey(contains_key))
            }
            .boxed_local()
        };

        let (response_sender, response_receiver) = oneshot::channel();
        self.command_request_sender
            .unbounded_send((Box::new(contains_key_closure), response_sender))
            .map_err(|_| io::Error::other("Failed to send command request"))?;

        let response = response_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive command response"))?;

        if let CommandResponse::ContainsKey(contains_key) = response {
            return Ok(contains_key);
        }
        if let CommandResponse::Error(e) = response {
            return Err(e);
        }

        Err(io::Error::other("Unexpected response type"))
    }

    async fn keys(&self, table_name: &str) -> Result<Vec<String>, io::Error> {
        let table_name = table_name.to_string();
        let keys_closure = move |db: Rc<RwLock<Database>>| {
            let table_name = table_name.clone();
            async move {
                let db = db.read().await;
                let table_name = table_name.to_string();
                let keys = match db
                    .transaction(&[&table_name])
                    .run(move |tx: Transaction<Infallible>| async move {
                        let table = tx.object_store(&table_name)?;
                        let mut keys = Vec::new();
                        for key in table.get_all_keys(None).await? {
                            keys.push(key.as_string().unwrap_or_default());
                        }

                        Ok(keys)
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

                Ok::<_, std::io::Error>(CommandResponse::Keys(keys))
            }
            .boxed_local()
        };

        let (response_sender, response_receiver) = oneshot::channel();
        self.command_request_sender
            .unbounded_send((Box::new(keys_closure), response_sender))
            .map_err(|_| io::Error::other("Failed to send command request"))?;

        let response = response_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive command response"))?;

        if let CommandResponse::Keys(keys) = response {
            return Ok(keys);
        }
        if let CommandResponse::Error(e) = response {
            return Err(e);
        }

        Err(io::Error::other("Unexpected response type"))
    }

    async fn keys_range(
        &self,
        table_name: &str,
        range: crate::KeyRange,
    ) -> Result<Vec<String>, io::Error> {
        // Reuse the value-free `keys` path (IndexedDB `getAllKeys`), then
        // apply the range client-side — no object values are fetched.
        let keys = crate::AsyncKeyValueDB::keys(self, table_name).await?;
        let items: Vec<(String, Vec<u8>)> = keys.into_iter().map(|k| (k, Vec::new())).collect();
        Ok(crate::apply_range_in_memory(items, &range)
            .into_iter()
            .map(|(k, _)| k)
            .collect())
    }

    async fn values(&self, table_name: &str) -> Result<Vec<Vec<u8>>, io::Error> {
        let table_name = table_name.to_string();
        let values_closure = move |db: Rc<RwLock<Database>>| {
            let table_name = table_name.clone();
            async move {
                let db = db.read().await;
                let table_name = table_name.to_string();
                let values = match db
                    .transaction(&[&table_name])
                    .run(move |tx: Transaction<Infallible>| async move {
                        let table = tx.object_store(&table_name)?;
                        let mut values = Vec::new();
                        for value in table.get_all(None).await? {
                            values.push(Uint8Array::from(value).to_vec());
                        }

                        Ok(values)
                    })
                    .await
                    .map_err(indexed_db_error_to_io_error)
                {
                    Ok(values) => values,
                    Err(e) => {
                        if e.kind() == io::ErrorKind::NotFound {
                            return Ok(CommandResponse::Values(Vec::new()));
                        } else {
                            return Err(e);
                        }
                    }
                };

                Ok::<_, std::io::Error>(CommandResponse::Values(values))
            }
            .boxed_local()
        };

        let (response_sender, response_receiver) = oneshot::channel();
        self.command_request_sender
            .unbounded_send((Box::new(values_closure), response_sender))
            .map_err(|_| io::Error::other("Failed to send command request"))?;

        let response = response_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive command response"))?;

        if let CommandResponse::Values(values) = response {
            return Ok(values);
        }
        if let CommandResponse::Error(e) = response {
            return Err(e);
        }

        Err(io::Error::other("Unexpected response type"))
    }

    async fn clear(&self) -> io::Result<()> {
        let name = self.name.clone();
        let version = self.version.clone();
        let clear_closure = move |db: Rc<RwLock<Database>>| {
            let name = name.clone();
            let version = version.clone();
            async move {
                let mut db = db.write().await;
                db.close();

                Factory::get()
                    .map_err(indexed_db_error_to_io_error)?
                    .delete_database(&name)
                    .await
                    .map_err(indexed_db_error_to_io_error)?;

                *db = Factory::get()
                    .map_err(indexed_db_error_to_io_error)?
                    .open_latest_version(&name)
                    .await
                    .map_err(indexed_db_error_to_io_error)?;
                db.close_on_version_change();

                version.store(db.version(), std::sync::atomic::Ordering::SeqCst);

                Ok::<_, std::io::Error>(CommandResponse::Clear)
            }
            .boxed_local()
        };

        let (response_sender, response_receiver) = oneshot::channel();
        self.command_request_sender
            .unbounded_send((Box::new(clear_closure), response_sender))
            .map_err(|_| io::Error::other("Failed to send command request"))?;

        let response = response_receiver
            .await
            .map_err(|_| io::Error::other("Failed to receive command response"))?;

        if let CommandResponse::Clear = response {
            return Ok(());
        }
        if let CommandResponse::Error(e) = response {
            return Err(e);
        }

        Err(io::Error::other("Unexpected response type"))
    }

    /// Does nothing: the browser reclaims removed and replaced records on
    /// its own, and offers a page no call for it.
    async fn compact(&self) -> io::Result<()> {
        Ok(())
    }
}

/// Marks an error after which neither the connection nor the transaction the
/// command ran in can be used again.
#[derive(Debug)]
struct ConnectionLost(String);

impl std::fmt::Display for ConnectionLost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConnectionLost {}

fn is_connection_lost(e: &io::Error) -> bool {
    e.get_ref().is_some_and(|e| e.is::<ConnectionLost>())
}

fn indexed_db_error_to_io_error<T>(e: indexed_db::Error<T>) -> io::Error
where
    T: std::fmt::Debug,
{
    match e {
        indexed_db::Error::DoesNotExist => {
            io::Error::new(io::ErrorKind::NotFound, format!("{:?}", e))
        }
        indexed_db::Error::AlreadyExists => {
            io::Error::new(io::ErrorKind::AlreadyExists, format!("{:?}", e))
        }
        indexed_db::Error::DatabaseIsClosed => io::Error::new(
            io::ErrorKind::NotConnected,
            ConnectionLost(format!("{:?}", e)),
        ),
        // `ObjectStoreWasRemoved` is what a store request's InvalidStateError
        // becomes. The commands' own aborts end with the error that made them
        // (`ReadOnly` on the read paths), so an abort reaching this point is one
        // the browser made.
        indexed_db::Error::Unknown
        | indexed_db::Error::InvalidState
        | indexed_db::Error::TransactionInactive
        | indexed_db::Error::TransactionAborted
        | indexed_db::Error::ObjectStoreWasRemoved => {
            io::Error::other(ConnectionLost(format!("{:?}", e)))
        }
        indexed_db::Error::QuotaExceeded => {
            io::Error::new(io::ErrorKind::QuotaExceeded, format!("{:?}", e))
        }
        indexed_db::Error::InvalidArgument
        | indexed_db::Error::InvalidKey
        | indexed_db::Error::InvalidRange
        | indexed_db::Error::VersionMustNotBeZero
        | indexed_db::Error::VersionTooOld => {
            io::Error::new(io::ErrorKind::InvalidInput, format!("{:?}", e))
        }
        indexed_db::Error::InvalidCall
        | indexed_db::Error::OperationNotAllowed
        | indexed_db::Error::ReadOnly => {
            io::Error::new(io::ErrorKind::PermissionDenied, format!("{:?}", e))
        }
        indexed_db::Error::FailedClone
        | indexed_db::Error::IndexedDbDisabled
        | indexed_db::Error::NotInBrowser
        | indexed_db::Error::OperationNotSupported
        | indexed_db::Error::Other { .. }
        | indexed_db::Error::User(_) => io::Error::other(format!("{:?}", e)),
        e => io::Error::other(format!("{:?}", e)),
    }
}
