//! Transactional API for key-value databases.
//!
//! Provides [`TransactionalKVDB`](crate::TransactionalKVDB) /
//! [`AsyncTransactionalKVDB`](crate::AsyncTransactionalKVDB) traits that
//! allow grouping multiple reads and writes into atomic transactions with
//! explicit `commit()` / `abort()` control.

#[cfg(feature = "async")]
pub(crate) mod async_kvdb;
mod kvdb;

#[cfg(feature = "async")]
pub use async_kvdb::*;
pub use kvdb::*;

use crate::io;

/// A pre-encoded write operation for batch replay.
///
/// Used with [`AsyncKVWriteTransaction::batch_commit`] to batch multiple
/// operations into a single atomic unit, avoiding per-operation overhead (e.g.
/// individual `spawn_blocking` calls on tokio-backed backends).
///
/// A [`WriteOp::Require`] writes nothing: it holds the batch to the value of a
/// key.
#[derive(Debug, Clone)]
pub enum WriteOp {
    /// Insert a key-value pair into a table.
    Insert {
        table_name: String,
        key: String,
        value: Vec<u8>,
    },
    /// Remove a key from a table.
    Remove { table_name: String, key: String },
    /// Delete all entries in a table.
    DeleteTable { table_name: String },
    /// Clear all tables in the database.
    Clear,
    /// Holds the batch to a condition: it is applied only if `key` of
    /// `table_name` holds exactly `value` (`None`: is absent) when the batch
    /// commits, read in the batch's own transaction. Otherwise nothing of the
    /// batch is applied and the commit fails with a [`RequirementFailed`].
    Require {
        table_name: String,
        key: String,
        value: Option<Vec<u8>>,
    },
}

/// The source of the error of a batch whose [`WriteOp::Require`] did not hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequirementFailed {
    /// The table of the key the requirement read.
    pub table_name: String,
    /// The key the requirement read.
    pub key: String,
}

impl RequirementFailed {
    /// The error a batch fails with when this requirement does not hold,
    /// with `self` as its source.
    pub(crate) fn into_error(self) -> io::Error {
        io::Error::other(BatchNotApplied(self))
    }
}

impl core::fmt::Display for RequirementFailed {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "requirement on key {:?} of table {:?} did not hold",
            self.key, self.table_name
        )
    }
}

#[cfg(feature = "std")]
impl std::error::Error for RequirementFailed {}

/// The error of a batch that was not applied because one of its
/// requirements did not hold, which is its source.
#[derive(Debug)]
struct BatchNotApplied(RequirementFailed);

impl core::fmt::Display for BatchNotApplied {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("batch not applied: a requirement did not hold")
    }
}

#[cfg(feature = "std")]
impl std::error::Error for BatchNotApplied {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// The error of a batch holding a [`WriteOp::Require`], from a transaction
/// that cannot read a requirement in the step that commits.
pub(crate) fn requirement_unsupported() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "this transaction cannot hold a batch to a requirement",
    )
}
