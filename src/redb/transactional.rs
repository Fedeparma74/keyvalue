use std::io;

use redb::{
    ReadableDatabase, ReadableTable, StorageError, TableDefinition, TableError, TableHandle,
};

use crate::{KVReadTransaction, KVWriteTransaction, TransactionalKVDB};

use super::{
    RedbDB, commit_error_to_io_error, redb_collect_range, redb_collect_range_keys,
    storage_error_to_io_error, table_error_to_io_error, transaction_error_to_io_error,
};

/// Read-only snapshot backed by a [`redb::ReadTransaction`].
pub struct ReadTransaction {
    tx: redb::ReadTransaction,
}

/// Read-write transaction backed by a [`redb::WriteTransaction`].
///
/// Durability is set to [`Immediate`](redb::Durability::Immediate) so that
/// every committed transaction is guaranteed to be persisted.
pub struct WriteTransaction {
    tx: redb::WriteTransaction,
}

impl<'a> KVReadTransaction<'a> for ReadTransaction {
    fn get(&self, table_name: &str, key: &str) -> io::Result<Option<Vec<u8>>> {
        let table_res = self
            .tx
            .open_table(TableDefinition::<&str, &[u8]>::new(table_name));
        let table = match table_res {
            Ok(table) => table,
            Err(TableError::TableDoesNotExist(_)) => {
                return Ok(None);
            }
            Err(e) => return Err(table_error_to_io_error(e)),
        };
        let value = table
            .get(key)
            .map_err(storage_error_to_io_error)?
            .map(|v| v.value().to_vec());

        Ok(value)
    }

    fn iter(&self, table_name: &str) -> io::Result<Vec<(String, Vec<u8>)>> {
        let table_res = self
            .tx
            .open_table(TableDefinition::<&str, &[u8]>::new(table_name));
        let table = match table_res {
            Ok(table) => table,
            Err(TableError::TableDoesNotExist(_)) => {
                return Ok(Vec::new());
            }
            Err(e) => return Err(table_error_to_io_error(e)),
        };
        let mut result = Vec::new();
        for item in table.iter().map_err(storage_error_to_io_error)? {
            let (key, value) = item.map_err(storage_error_to_io_error)?;
            result.push((key.value().to_string(), value.value().to_vec()));
        }
        Ok(result)
    }

    // The trait's default reads the whole table; a prefix read is the
    // prefix's key range, read natively.
    fn iter_from_prefix(
        &self,
        table_name: &str,
        prefix: &str,
    ) -> io::Result<Vec<(String, Vec<u8>)>> {
        KVReadTransaction::iter_range(self, table_name, crate::KeyRange::prefix(prefix))
    }

    fn iter_range(
        &self,
        table_name: &str,
        range: crate::KeyRange,
    ) -> io::Result<Vec<(String, Vec<u8>)>> {
        let table_res = self
            .tx
            .open_table(TableDefinition::<&str, &[u8]>::new(table_name));
        let table = match table_res {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(table_error_to_io_error(e)),
        };
        redb_collect_range(&table, &range)
    }

    fn keys_range(&self, table_name: &str, range: crate::KeyRange) -> io::Result<Vec<String>> {
        let table_res = self
            .tx
            .open_table(TableDefinition::<&str, &[u8]>::new(table_name));
        let table = match table_res {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(table_error_to_io_error(e)),
        };
        redb_collect_range_keys(&table, &range)
    }

    fn table_names(&self) -> io::Result<Vec<String>> {
        let mut result = Vec::new();
        let tables_res = self.tx.list_tables();
        match tables_res {
            Ok(tables) => {
                for table_name in tables {
                    result.push(table_name.name().to_string());
                }
            }
            Err(StorageError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(storage_error_to_io_error(e));
            }
        }
        Ok(result)
    }
}

impl<'a> KVReadTransaction<'a> for WriteTransaction {
    fn get(&self, table_name: &str, key: &str) -> io::Result<Option<Vec<u8>>> {
        // WriteTransaction::open_table creates the table if it doesn't exist,
        // so we must check first to avoid side effects on read operations.
        if !self.contains_table(table_name)? {
            return Ok(None);
        }

        let table_res = self
            .tx
            .open_table(TableDefinition::<&str, &[u8]>::new(table_name));
        let table = match table_res {
            Ok(table) => table,
            Err(TableError::TableDoesNotExist(_)) => {
                return Ok(None);
            }
            Err(e) => return Err(table_error_to_io_error(e)),
        };
        let value = table
            .get(key)
            .map_err(storage_error_to_io_error)?
            .map(|v| v.value().to_vec());

        Ok(value)
    }

    fn iter(&self, table_name: &str) -> io::Result<Vec<(String, Vec<u8>)>> {
        // WriteTransaction::open_table creates the table if it doesn't exist,
        // so we must check first to avoid side effects on read operations.
        if !self.contains_table(table_name)? {
            return Ok(Vec::new());
        }

        let table_res = self
            .tx
            .open_table(TableDefinition::<&str, &[u8]>::new(table_name));
        let table = match table_res {
            Ok(table) => table,
            Err(TableError::TableDoesNotExist(_)) => {
                return Ok(Vec::new());
            }
            Err(e) => return Err(table_error_to_io_error(e)),
        };
        let mut result = Vec::new();
        for item in table.iter().map_err(storage_error_to_io_error)? {
            let (key, value) = item.map_err(storage_error_to_io_error)?;
            result.push((key.value().to_string(), value.value().to_vec()));
        }
        Ok(result)
    }

    // The trait's default reads the whole table; a prefix read is the
    // prefix's key range, read natively.
    fn iter_from_prefix(
        &self,
        table_name: &str,
        prefix: &str,
    ) -> io::Result<Vec<(String, Vec<u8>)>> {
        KVReadTransaction::iter_range(self, table_name, crate::KeyRange::prefix(prefix))
    }

    fn iter_range(
        &self,
        table_name: &str,
        range: crate::KeyRange,
    ) -> io::Result<Vec<(String, Vec<u8>)>> {
        if !self.contains_table(table_name)? {
            return Ok(Vec::new());
        }
        let table_res = self
            .tx
            .open_table(TableDefinition::<&str, &[u8]>::new(table_name));
        let table = match table_res {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(table_error_to_io_error(e)),
        };
        redb_collect_range(&table, &range)
    }

    fn keys_range(&self, table_name: &str, range: crate::KeyRange) -> io::Result<Vec<String>> {
        if !self.contains_table(table_name)? {
            return Ok(Vec::new());
        }
        let table_res = self
            .tx
            .open_table(TableDefinition::<&str, &[u8]>::new(table_name));
        let table = match table_res {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(table_error_to_io_error(e)),
        };
        redb_collect_range_keys(&table, &range)
    }

    fn table_names(&self) -> io::Result<Vec<String>> {
        let mut result = Vec::new();
        let tables_res = self.tx.list_tables();
        match tables_res {
            Ok(tables) => {
                for table_name in tables {
                    result.push(table_name.name().to_string());
                }
            }
            Err(StorageError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(storage_error_to_io_error(e));
            }
        }

        Ok(result)
    }
}

impl<'a> KVWriteTransaction<'a> for WriteTransaction {
    fn insert(
        &mut self,
        table_name: &str,
        key: &str,
        value: &[u8],
    ) -> Result<Option<Vec<u8>>, io::Error> {
        let mut table = self
            .tx
            .open_table(TableDefinition::<&str, &[u8]>::new(table_name))
            .map_err(table_error_to_io_error)?;
        let old = table
            .insert(key, value)
            .map_err(storage_error_to_io_error)?
            .map(|v| v.value().to_vec());
        Ok(old)
    }

    fn remove(&mut self, table_name: &str, key: &str) -> Result<Option<Vec<u8>>, io::Error> {
        if !self.contains_table(table_name)? {
            return Ok(None);
        }

        let old = match self
            .tx
            .open_table(TableDefinition::<&str, &[u8]>::new(table_name))
        {
            Ok(mut table) => table
                .remove(key)
                .map_err(storage_error_to_io_error)?
                .map(|v| v.value().to_vec()),
            Err(TableError::TableDoesNotExist(_)) => None,
            Err(e) => return Err(table_error_to_io_error(e)),
        };

        Ok(old)
    }

    fn commit(self) -> Result<(), io::Error> {
        redb::WriteTransaction::commit(self.tx).map_err(commit_error_to_io_error)
    }

    fn abort(self) -> Result<(), io::Error> {
        redb::WriteTransaction::abort(self.tx).map_err(storage_error_to_io_error)
    }

    fn delete_table(&mut self, table_name: &str) -> Result<(), io::Error> {
        match redb::WriteTransaction::delete_table(
            &self.tx,
            TableDefinition::<&str, &[u8]>::new(table_name),
        ) {
            Ok(_) => Ok(()),
            Err(TableError::TableDoesNotExist(_)) => Ok(()),
            Err(e) => Err(table_error_to_io_error(e)),
        }
    }

    fn batch_commit(
        mut self,
        ops: Vec<super::super::transactional::WriteOp>,
    ) -> Result<(), io::Error> {
        use super::super::transactional::WriteOp;
        for op in ops {
            match op {
                WriteOp::Insert {
                    table_name,
                    key,
                    value,
                } => {
                    let mut table = self
                        .tx
                        .open_table(TableDefinition::<&str, &[u8]>::new(&table_name))
                        .map_err(table_error_to_io_error)?;
                    let _ = table
                        .insert(key.as_str(), value.as_slice())
                        .map_err(storage_error_to_io_error)?;
                }
                WriteOp::Remove { table_name, key } => {
                    match self
                        .tx
                        .open_table(TableDefinition::<&str, &[u8]>::new(&table_name))
                    {
                        Ok(mut table) => {
                            let _ = table
                                .remove(key.as_str())
                                .map_err(storage_error_to_io_error)?;
                        }
                        Err(TableError::TableDoesNotExist(_)) => {}
                        Err(e) => return Err(table_error_to_io_error(e)),
                    }
                }
                WriteOp::DeleteTable { table_name } => {
                    self.delete_table(&table_name)?;
                }
                WriteOp::Clear => {
                    self.clear()?;
                }
                WriteOp::Require {
                    table_name,
                    key,
                    value,
                } => {
                    if KVReadTransaction::get(&self, &table_name, &key)? != value {
                        return Err(crate::RequirementFailed { table_name, key }.into_error());
                    }
                }
            }
        }
        self.commit()
    }
}

impl TransactionalKVDB for RedbDB {
    type ReadTransaction<'a> = ReadTransaction;
    type WriteTransaction<'a> = WriteTransaction;

    fn begin_read(&self) -> io::Result<Self::ReadTransaction<'_>> {
        let tx = self
            .inner()?
            .begin_read()
            .map_err(transaction_error_to_io_error)?;
        Ok(ReadTransaction { tx })
    }

    fn begin_write(&self) -> io::Result<Self::WriteTransaction<'_>> {
        let mut tx = self
            .inner()?
            .begin_write()
            .map_err(transaction_error_to_io_error)?;

        tx.set_durability(self.config.durability.into())
            .map_err(io::Error::other)?;
        tx.set_two_phase_commit(self.config.two_phase_commit);
        tx.set_quick_repair(self.config.quick_repair);

        Ok(WriteTransaction { tx })
    }

    fn try_recover(&self) -> io::Result<()> {
        self.try_recover_from_error()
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

    use super::super::RedbDB;
    use super::{ReadTransaction, WriteTransaction};

    #[async_trait]
    impl AsyncTransactionalKVDB for RedbDB {
        type ReadTransaction<'a> = SpawnBlockingReadTx<ReadTransaction>;
        type WriteTransaction<'a> = SpawnBlockingWriteTx<WriteTransaction>;

        async fn begin_read(&self) -> Result<Self::ReadTransaction<'_>, std::io::Error> {
            let db = self.clone();
            tokio::task::spawn_blocking(move || {
                let tx = crate::TransactionalKVDB::begin_read(&db)?;
                Ok(SpawnBlockingReadTx {
                    inner: Arc::new(Mutex::new(Some(tx))),
                })
            })
            .await
            .map_err(std::io::Error::other)?
        }

        async fn begin_write(&self) -> Result<Self::WriteTransaction<'_>, std::io::Error> {
            let db = self.clone();
            tokio::task::spawn_blocking(move || {
                let tx = crate::TransactionalKVDB::begin_write(&db)?;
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
