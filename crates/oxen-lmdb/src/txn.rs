//! Transactions, which exist only inside `Env::read` and `Env::write`, so none can outlive its
//! closure or stay open across an `.await`. Both kinds are `!Send` and `!Sync`, and both abort
//! when dropped.

use std::ffi::c_uint;
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::ptr;

use lmdb_master_sys::{MDB_RDONLY, MDB_txn, mdb_txn_abort, mdb_txn_begin, mdb_txn_commit};

use crate::error::check;
use crate::{Env, Error};

/// A read-only transaction: a consistent snapshot of the env as of its start.
#[derive(Debug)]
pub struct RoTxn<'env> {
    _txn: RawTxn<'env>,
}

/// The env's write transaction. LMDB allows one per env at a time.
#[derive(Debug)]
pub struct RwTxn<'env>(RawTxn<'env>);

/// An open transaction on an env it borrows, aborted on drop.
#[derive(Debug)]
struct RawTxn<'env> {
    raw: *mut MDB_txn,
    _env: PhantomData<&'env Env>,
}

impl Env {
    /// Run `f` in a read transaction and return its result.
    pub fn read<R, E: From<Error>>(
        &self,
        f: impl FnOnce(&RoTxn<'_>) -> Result<R, E>,
    ) -> Result<R, E> {
        let txn = RoTxn {
            _txn: self.begin(MDB_RDONLY)?,
        };
        f(&txn)
    }

    /// Run `f` in a write transaction, committing if it returns `Ok` and rolling every write back
    /// if it returns `Err` or panics. Blocks while another write transaction on the env is open,
    /// so `f` must not call `write` on the same env.
    pub fn write<R, E: From<Error>>(
        &self,
        f: impl FnOnce(&mut RwTxn<'_>) -> Result<R, E>,
    ) -> Result<R, E> {
        let mut txn = RwTxn(self.begin(0)?);
        let value = f(&mut txn)?;
        let raw = ManuallyDrop::new(txn.0).raw;
        // SAFETY: `raw` is an open write transaction, and `ManuallyDrop` keeps its `Drop` from
        // aborting it after the commit, which frees it whether or not it succeeds.
        check(unsafe { mdb_txn_commit(raw) })?;
        Ok(value)
    }

    /// Begin a transaction on the env with `flags`.
    fn begin(&self, flags: c_uint) -> Result<RawTxn<'_>, Error> {
        let mut raw = ptr::null_mut();
        // SAFETY: `self.raw()` is an open env that outlives the transaction, which borrows the
        // `Env`. With no parent, LMDB allows any thread to begin a read transaction under
        // `MDB_NOTLS`, and the write transaction stays on this thread, since `RwTxn` is `!Send`.
        check(unsafe { mdb_txn_begin(self.raw(), ptr::null_mut(), flags, &mut raw) })?;
        Ok(RawTxn {
            raw,
            _env: PhantomData,
        })
    }
}

impl Drop for RawTxn<'_> {
    fn drop(&mut self) {
        // SAFETY: `raw` is an open transaction that was not committed, since a commit takes it
        // out of `Drop`, and this is its only abort.
        unsafe { mdb_txn_abort(self.raw) }
    }
}
