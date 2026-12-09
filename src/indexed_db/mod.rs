//! Browser [IndexedDB](https://developer.mozilla.org/en-US/docs/Web/API/IndexedDB_API)-backed
//! key-value store (**WASM-only**, async-only).
//!
//! IndexedDB is a transactional, object-oriented database built into every
//! modern browser.  This module wraps it behind a command-channel pattern:
//! a background task, on the thread that opens the database, owns the
//! database connection and processes requests sequentially, making the API
//! safe to use from any async context.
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
//!   `js-sys` and `wasm-bindgen-futures` crates.
//! * `transactional` — Adds [`AsyncTransactionalKVDB`](crate::AsyncTransactionalKVDB)
//!   support with read/write transaction types.
//!
//! ## Threading
//!
//! The background task runs on the thread that opens the database, on that
//! thread's event loop: opening a database starts no thread. The handles are
//! `Send` and `Sync`, so other threads may use the database too, and their
//! commands run on the thread that opened it. That thread must keep its event
//! loop running while the database is open:
//!
//! * it must not block waiting on the database, for example in
//!   `futures::executor::block_on`, as the task could not run;
//! * the database must be closed, with [`IndexedDBCloser::close`], before the
//!   thread ends: a Web Worker that ends stops its pending tasks where they
//!   are, without dropping them, so the task would not close its connection
//!   or free what it holds;
//! * a command sent from another thread after that thread has ended is never
//!   answered: its future stays pending.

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
use indexed_db::{Database, Factory, ObjectStore, Transaction, VersionChangeEvent};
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

/// The channel commands reach the connection's task through.
type CommandSender = UnboundedSender<(CommandRequestClosure, oneshot::Sender<CommandResponse>)>;

/// The bounds IndexedDB reads a key range between: both open for a read of
/// the whole store.
type IdbBounds = (std::ops::Bound<String>, std::ops::Bound<String>);

/// The bounds IndexedDB reads `range` between (see
/// [`crate::KeyRange::scan_bounds`]); `None` when the range holds no key, or
/// takes none (a limit of 0), so that nothing is read.
///
/// IndexedDB orders string keys by their UTF-16 code units, this crate by
/// their UTF-8 bytes. The two orders agree on any two strings one of which
/// has every character below U+E000: compared with any other character, such
/// a character sorts by scalar value in both. A bound with a character from
/// U+E000 up is left open, so the read covers the range in either order; the
/// keys read are then filtered and ordered as this crate orders them.
fn idb_bounds(range: &crate::KeyRange) -> Option<IdbBounds> {
    fn idb_bound(bound: crate::Bound) -> std::ops::Bound<String> {
        match bound {
            crate::Bound::Included(key) if orders_alike(&key) => std::ops::Bound::Included(key),
            crate::Bound::Excluded(key) if orders_alike(&key) => std::ops::Bound::Excluded(key),
            _ => std::ops::Bound::Unbounded,
        }
    }
    // IndexedDB reads a count of 0 as no limit at all.
    if range.limit == Some(0) {
        return None;
    }
    let (lower, upper) = range.scan_bounds()?;
    Some((idb_bound(lower), idb_bound(upper)))
}

/// Whether IndexedDB's order and this crate's agree on `key` against any
/// other key: every character of it is below U+E000 (see [`idb_bounds`]).
fn orders_alike(key: &str) -> bool {
    key.chars().all(|c| c < '\u{E000}')
}

/// The most keys IndexedDB is asked for, to read `range` between its
/// bounds: the range's limit, where it reads forward and IndexedDB reads
/// both bounds as the range gives them; `None`, every key between them,
/// otherwise. The first keys IndexedDB answers are this crate's first while
/// every key it answers orders alike (see [`keys_between`]).
fn idb_limit(range: &crate::KeyRange) -> Option<u32> {
    if range.direction != crate::Direction::Forward {
        return None;
    }
    let limit = u32::try_from(range.limit?).ok()?;
    let (lower, upper) = range.scan_bounds()?;
    let as_given = |bound: &crate::Bound| match bound {
        crate::Bound::Unbounded => true,
        crate::Bound::Included(key) | crate::Bound::Excluded(key) => orders_alike(key),
    };
    (as_given(&lower) && as_given(&upper)).then_some(limit)
}

/// `bounds` as an IndexedDB key range; `None` for the whole store, which
/// IndexedDB reads with no range.
fn js_range(bounds: IdbBounds) -> Option<(std::ops::Bound<JsValue>, std::ops::Bound<JsValue>)> {
    use std::ops::Bound;
    let js = |bound: Bound<String>| match bound {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(key) => Bound::Included(JsValue::from(key)),
        Bound::Excluded(key) => Bound::Excluded(JsValue::from(key)),
    };
    match bounds {
        (Bound::Unbounded, Bound::Unbounded) => None,
        (lower, upper) => Some((js(lower), js(upper))),
    }
}

/// The keys of `store` between `bounds`, in IndexedDB's order, the first
/// `limit` of them where given (see [`idb_limit`]). No value is read.
///
/// IndexedDB's first keys between two bounds this crate orders alike are
/// this crate's first while each of them orders alike: compared with one of
/// them, any key sorts the same way in both orders. Where one of them does
/// not, the keys are read again, every one between the bounds.
async fn keys_between(
    store: &ObjectStore<Infallible>,
    bounds: IdbBounds,
    limit: Option<u32>,
) -> Result<Vec<String>, indexed_db::Error<Infallible>> {
    let mut keys = keys_up_to(store, bounds.clone(), limit).await?;
    if limit.is_some() && !all_order_alike(&keys) {
        keys = keys_up_to(store, bounds, None).await?;
    }
    Ok(keys
        .into_iter()
        .map(|key| {
            crate::range::visited();
            key.as_string().unwrap_or_default()
        })
        .collect())
}

/// The keys of `store` between `bounds`, at most `limit` of them, as
/// IndexedDB answers them.
async fn keys_up_to(
    store: &ObjectStore<Infallible>,
    bounds: IdbBounds,
    limit: Option<u32>,
) -> Result<Vec<JsValue>, indexed_db::Error<Infallible>> {
    match js_range(bounds) {
        None => store.get_all_keys(limit).await,
        Some(range) => store.get_all_keys_in(range, limit).await,
    }
}

/// Whether every key of `keys` orders alike (see [`orders_alike`]).
fn all_order_alike(keys: &[JsValue]) -> bool {
    keys.iter()
        .all(|key| key.as_string().is_some_and(|key| orders_alike(&key)))
}

/// The keys and values of `store` between `bounds`, in IndexedDB's order,
/// the first `limit` of them where given, read again in whole as
/// [`keys_between`] does: two bulk reads in the caller's transaction, which
/// see the same rows.
async fn rows_between(
    store: &ObjectStore<Infallible>,
    bounds: IdbBounds,
    limit: Option<u32>,
) -> Result<Vec<(String, Vec<u8>)>, indexed_db::Error<Infallible>> {
    let mut rows = rows_up_to(store, bounds.clone(), limit).await?;
    if limit.is_some() && !all_order_alike(&rows.0) {
        rows = rows_up_to(store, bounds, None).await?;
    }
    let (keys, values) = rows;
    Ok(keys
        .into_iter()
        .zip(values)
        .map(|(key, value)| {
            crate::range::visited();
            (
                key.as_string().unwrap_or_default(),
                Uint8Array::from(value).to_vec(),
            )
        })
        .collect())
}

/// The keys and values of `store` between `bounds`, at most `limit` of
/// them, as IndexedDB answers them.
async fn rows_up_to(
    store: &ObjectStore<Infallible>,
    bounds: IdbBounds,
    limit: Option<u32>,
) -> Result<(Vec<JsValue>, Vec<JsValue>), indexed_db::Error<Infallible>> {
    Ok(match js_range(bounds) {
        None => (
            store.get_all_keys(limit).await?,
            store.get_all(limit).await?,
        ),
        Some(range) => (
            store.get_all_keys_in(range.clone(), limit).await?,
            store.get_all_in(range, limit).await?,
        ),
    })
}

/// Reads the rows of `table_name` between `bounds`, the first `limit` of
/// them where given, in a read-only transaction run through the command
/// channel: with their values, or with empty ones when `values` is false. A
/// table with no store holds nothing.
async fn read_between(
    sender: &CommandSender,
    table_name: &str,
    bounds: IdbBounds,
    limit: Option<u32>,
    values: bool,
) -> io::Result<Vec<(String, Vec<u8>)>> {
    let table_name = table_name.to_string();
    let read_closure = move |db: Rc<RwLock<Database>>| {
        let table_name = table_name.clone();
        let bounds = bounds.clone();
        async move {
            let db = db.read().await;
            let table_name = table_name.to_string();
            let rows = match db
                .transaction(&[&table_name])
                .run::<_, Infallible>(move |tx: Transaction<Infallible>| async move {
                    let store = tx.object_store(&table_name)?;
                    if values {
                        rows_between(&store, bounds, limit).await
                    } else {
                        Ok(keys_between(&store, bounds, limit)
                            .await?
                            .into_iter()
                            .map(|key| (key, Vec::new()))
                            .collect())
                    }
                })
                .await
                .map_err(indexed_db_error_to_io_error)
            {
                Ok(rows) => rows,
                Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
                Err(e) => return Err(e),
            };
            Ok::<_, io::Error>(CommandResponse::Iter(rows))
        }
        .boxed_local()
    };

    let (response_sender, response_receiver) = oneshot::channel();
    sender
        .unbounded_send((Box::new(read_closure), response_sender))
        .map_err(|_| io::Error::other("Failed to send command request"))?;
    match response_receiver
        .await
        .map_err(|_| io::Error::other("Failed to receive command response"))?
    {
        CommandResponse::Iter(rows) => Ok(rows),
        CommandResponse::Error(e) => Err(e),
        _ => Err(io::Error::other("Unexpected response type")),
    }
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
/// For the thread that opened the database, which closes it before it ends
/// (see [Threading](crate::indexed_db#threading)), and for the owner of a
/// handle that is not dropped where it lives: a handle held by a Web Worker
/// that ends without running destructors leaves its task and its connection
/// open until the page closes.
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
    /// Opens the database `db_name` at its latest version. The task that holds
    /// its connection runs on the current thread: see
    /// [Threading](crate::indexed_db#threading).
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
                    // Every sender is gone and no close was asked for: the
                    // open was dropped before it took the database, and no
                    // handle to it was made.
                    complete => {
                        db.read().await.close();
                        return;
                    }
                }
            }
        };

        wasm_bindgen_futures::spawn_local(idb_task);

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
    ) -> Result<Vec<(String, Vec<u8>)>, io::Error> {
        AsyncKeyValueDB::iter_range(self, table_name, crate::KeyRange::prefix(prefix)).await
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
        // The keys between the range's bounds (IndexedDB `getAllKeys`), then
        // the range applied to them — no object values are fetched.
        let Some(bounds) = idb_bounds(&range) else {
            return Ok(Vec::new());
        };
        let limit = idb_limit(&range);
        let items = read_between(
            &self.command_request_sender,
            table_name,
            bounds,
            limit,
            false,
        )
        .await?;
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

#[cfg(all(test, feature = "transactional"))]
mod bounded_read_tests {
    //! A read of the keys under a prefix asks IndexedDB for the keys of its
    //! range alone, however many keys the store holds before and after it:
    //! the database's own reads, a read transaction's, and a write
    //! transaction's over the writes it has staged.

    use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};

    use super::IndexedDB;
    use crate::{
        AsyncKVReadTransaction, AsyncKVWriteTransaction, AsyncKeyValueDB, AsyncTransactionalKVDB,
        KeyRange, range::visits, transactional::WriteOp,
    };

    wasm_bindgen_test_configure!(run_in_browser);

    const TABLE: &str = "by_prefix";
    const PREFIX: &str = "b:";
    const UNDER: [&str; 3] = ["b:1", "b:2", "b:3"];

    fn keys(keys: &[&str]) -> Vec<String> {
        keys.iter().map(|key| key.to_string()).collect()
    }

    /// `read`'s answer, checked against `want`, and the keys IndexedDB
    /// returned to it.
    macro_rules! assert_visits {
        ($what:expr, $visited:expr, $want:expr, $read:expr) => {{
            visits::take();
            let got: Vec<String> = $read;
            assert_eq!(got, keys(&$want), "{}", $what);
            assert_eq!(visits::take(), $visited, "{}: keys read", $what);
        }};
    }

    #[wasm_bindgen_test]
    async fn prefix_reads_ask_indexed_db_for_the_prefix_alone() {
        let db = IndexedDB::open("keyvalue-bounded-reads").await.unwrap();
        AsyncKeyValueDB::clear(&db).await.unwrap();
        let mut seed = Vec::new();
        for i in 0..300 {
            for key in [format!("a{i:04}"), format!("c{i:04}")] {
                seed.push(WriteOp::Insert {
                    table_name: TABLE.to_string(),
                    key,
                    value: b"around".to_vec(),
                });
            }
        }
        for key in ["b", "b;"].into_iter().chain(UNDER) {
            seed.push(WriteOp::Insert {
                table_name: TABLE.to_string(),
                key: key.to_string(),
                value: b"near".to_vec(),
            });
        }
        db.begin_write()
            .await
            .unwrap()
            .batch_commit(seed)
            .await
            .unwrap();

        let rows = |rows: Vec<(String, Vec<u8>)>| -> Vec<String> {
            rows.into_iter().map(|(key, _)| key).collect()
        };

        assert_visits!(
            "keys_range",
            3,
            UNDER,
            AsyncKeyValueDB::keys_range(&db, TABLE, KeyRange::prefix(PREFIX))
                .await
                .unwrap()
        );
        assert_visits!(
            "iter_range, reverse",
            3,
            ["b:3", "b:2", "b:1"],
            rows(
                AsyncKeyValueDB::iter_range(&db, TABLE, KeyRange::prefix(PREFIX).reverse())
                    .await
                    .unwrap()
            )
        );
        assert_visits!(
            "iter_from_prefix",
            3,
            UNDER,
            rows(
                AsyncKeyValueDB::iter_from_prefix(&db, TABLE, PREFIX)
                    .await
                    .unwrap()
            )
        );
        assert_visits!(
            "keys_range, a prefix set with no bound",
            3,
            UNDER,
            AsyncKeyValueDB::keys_range(&db, TABLE, KeyRange::all().with_prefix(PREFIX))
                .await
                .unwrap()
        );

        let read = db.begin_read().await.unwrap();
        assert_visits!(
            "read transaction: keys_range",
            3,
            UNDER,
            read.keys_range(TABLE, KeyRange::prefix(PREFIX))
                .await
                .unwrap()
        );
        assert_visits!(
            "read transaction: iter_range, limited",
            2,
            ["b:1", "b:2"],
            rows(
                read.iter_range(TABLE, KeyRange::prefix(PREFIX).with_limit(2))
                    .await
                    .unwrap()
            )
        );
        assert_visits!(
            "read transaction: iter_from_prefix",
            3,
            UNDER,
            rows(read.iter_from_prefix(TABLE, PREFIX).await.unwrap())
        );
        drop(read);

        let mut write = db.begin_write().await.unwrap();
        for i in 0..10 {
            write
                .insert(TABLE, &format!("a9{i:04}"), b"around")
                .await
                .unwrap();
            write
                .insert(TABLE, &format!("c9{i:04}"), b"around")
                .await
                .unwrap();
        }
        write.insert(TABLE, "b:4", b"near").await.unwrap();
        write.remove(TABLE, "b:1").await.unwrap();
        assert_visits!(
            "write transaction: keys_range",
            3,
            ["b:2", "b:3", "b:4"],
            write
                .keys_range(TABLE, KeyRange::prefix(PREFIX))
                .await
                .unwrap()
        );
        assert_visits!(
            "write transaction: iter_range, reverse",
            3,
            ["b:4", "b:3", "b:2"],
            rows(
                write
                    .iter_range(TABLE, KeyRange::prefix(PREFIX).reverse())
                    .await
                    .unwrap()
            )
        );
        assert_visits!(
            "write transaction: iter_from_prefix",
            3,
            ["b:2", "b:3", "b:4"],
            rows(write.iter_from_prefix(TABLE, PREFIX).await.unwrap())
        );
        write.abort().await.unwrap();
    }

    /// A forward read with a limit asks IndexedDB for that many keys, from
    /// where it starts, however many keys the store holds after it: a page of
    /// a walk reads the page alone, the database's own read and a read
    /// transaction's. Where a key IndexedDB answers orders apart from this
    /// crate's order, the read is made again in whole, and answers this
    /// crate's first keys. A limit of none reads nothing.
    #[wasm_bindgen_test]
    async fn a_limited_read_asks_indexed_db_for_its_limit_alone() {
        const WALKED: &str = "walked";
        let db = IndexedDB::open("keyvalue-limited-reads").await.unwrap();
        AsyncKeyValueDB::clear(&db).await.unwrap();
        let mut seed = Vec::new();
        for i in 0..300 {
            seed.push(WriteOp::Insert {
                table_name: WALKED.to_string(),
                key: format!("a{i:04}"),
                value: b"walked".to_vec(),
            });
        }
        // IndexedDB orders "e\u{10000}" first, this crate "e\u{E000}".
        for key in ["e\u{E000}", "e\u{10000}"] {
            seed.push(WriteOp::Insert {
                table_name: WALKED.to_string(),
                key: key.to_string(),
                value: b"apart".to_vec(),
            });
        }
        db.begin_write()
            .await
            .unwrap()
            .batch_commit(seed)
            .await
            .unwrap();
        let page = || KeyRange::all().start_after("a0099").with_limit(5);
        let want = ["a0100", "a0101", "a0102", "a0103", "a0104"];
        let rows = |rows: Vec<(String, Vec<u8>)>| -> Vec<String> {
            rows.into_iter().map(|(key, _)| key).collect()
        };

        assert_visits!(
            "keys_range, a page",
            5,
            want,
            AsyncKeyValueDB::keys_range(&db, WALKED, page())
                .await
                .unwrap()
        );
        assert_visits!(
            "iter_range, a page",
            5,
            want,
            rows(
                AsyncKeyValueDB::iter_range(&db, WALKED, page())
                    .await
                    .unwrap()
            )
        );
        let read = db.begin_read().await.unwrap();
        assert_visits!(
            "read transaction: keys_range, a page",
            5,
            want,
            read.keys_range(WALKED, page()).await.unwrap()
        );
        drop(read);
        assert_visits!(
            "keys_range, a page of keys ordered apart",
            2,
            ["e\u{E000}"],
            AsyncKeyValueDB::keys_range(&db, WALKED, KeyRange::prefix("e").with_limit(1))
                .await
                .unwrap()
        );
        // IndexedDB reads a count of 0 as no limit at all.
        assert_visits!(
            "keys_range, a limit of none",
            0,
            [],
            AsyncKeyValueDB::keys_range(&db, WALKED, KeyRange::all().with_limit(0))
                .await
                .unwrap()
        );
        assert_visits!(
            "iter_range, a limit of none",
            0,
            [],
            rows(
                AsyncKeyValueDB::iter_range(&db, WALKED, KeyRange::all().with_limit(0))
                    .await
                    .unwrap()
            )
        );
    }
}
