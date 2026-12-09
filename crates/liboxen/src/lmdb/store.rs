//! The `LmdbStore` lifecycle trait: the shared env lifecycle every LMDB-backed store gets for
//! free. An implementor names its env's map size and its database, and holds an `LmdbSlot`
//! recording where the env lives. The trait opens the env on first use and default-implements
//! `read`/`write`, the transaction brackets pre-bound to the store's database. The point is
//! correctness via shared code — the lifecycle is written once here, not re-derived per store
//! where it could drift. A store's own domain operations stay inherent methods written over
//! `self.read`/`self.write`.
//!
//! This is distinct from a future cross-engine store trait (e.g. File vs LMDB): that contract's
//! impls necessarily differ by engine and so can't be defaulted, whereas `LmdbStore` is
//! cross-LMDB-store and shares one impl.

use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use bytesize::ByteSize;
use heed::{RoTxn, RwTxn, WithoutTls};

use super::env_registry::{SharedEnv, open_shared_env};
use super::lmdb_db::LmdbDb;
use super::lmdb_error::LmdbLayerError;
use super::txn::{with_read_txn, with_write_txn};

/// Where a store's env lives, and its env and database once the first read or write has opened
/// them. Holding the opened handles keeps the env live.
pub(crate) struct LmdbSlot {
    env_dir: PathBuf,
    handles: OnceLock<LmdbHandles>,
}

struct LmdbHandles {
    shared: Arc<SharedEnv>,
    db: LmdbDb,
}

impl LmdbSlot {
    /// A slot for the env at `env_dir`. Nothing is opened or created on disk until first use.
    pub(crate) fn new(env_dir: PathBuf) -> Self {
        LmdbSlot {
            env_dir,
            handles: OnceLock::new(),
        }
    }
}

impl fmt::Debug for LmdbSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LmdbSlot")
            .field("env_dir", &self.env_dir)
            .finish_non_exhaustive()
    }
}

/// `store`'s env and database, opening the env (and creating it if absent) on the first call and
/// returning the cached handles after.
fn opened<S: LmdbStore + ?Sized>(store: &S) -> Result<&LmdbHandles, LmdbLayerError> {
    let slot = store.lmdb_slot();
    if let Some(handles) = slot.handles.get() {
        return Ok(handles);
    }
    let shared = open_shared_env(&slot.env_dir, S::LMDB_MAP_SIZE)?;
    let db = shared.db(S::LMDB_DB_NAME)?;
    // A racing caller may have filled the slot first. `get_or_init` keeps whichever handles landed
    // and drops ours, which reference the same shared env.
    Ok(slot.handles.get_or_init(|| LmdbHandles { shared, db }))
}

/// Shared lifecycle for an LMDB-backed store: one env opened on first use holding one database,
/// and the transaction brackets, supplied as defaults so every store behaves identically.
///
/// An implementor names its map size and database and hands over its slot, then calls
/// `self.read` / `self.write` from its own inherent domain methods. The env is not opened (or
/// created on disk) until the first `read` or `write`.
pub(crate) trait LmdbStore {
    /// The env's fixed map size (see `lmdb_env`).
    const LMDB_MAP_SIZE: ByteSize;

    /// The name of the env's one database.
    const LMDB_DB_NAME: &'static str;

    /// The slot recording where the store's env lives (one logical store per env).
    fn lmdb_slot(&self) -> &LmdbSlot;

    /// Run `f` inside a read transaction with the store's database pre-bound. The txn cannot escape
    /// the closure (see the txn-lifetime rule in `txn`); copy out what you need. `E` is generic so
    /// the closure can return a domain error (e.g. `OxenError`) directly.
    fn read<R, E>(
        &self,
        f: impl FnOnce(&LmdbDb, &RoTxn<'_, WithoutTls>) -> Result<R, E>,
    ) -> Result<R, E>
    where
        E: From<LmdbLayerError>,
    {
        let handles = opened(self)?;
        with_read_txn(&handles.shared.env, |txn| f(&handles.db, txn))
    }

    /// Run `f` inside a write transaction with the store's database pre-bound, committing iff `f`
    /// returns `Ok` (one logical unit of work = one closure = one atomic commit).
    fn write<R, E>(&self, f: impl FnOnce(&LmdbDb, &mut RwTxn<'_>) -> Result<R, E>) -> Result<R, E>
    where
        E: From<LmdbLayerError>,
    {
        let handles = opened(self)?;
        with_write_txn(&handles.shared.env, |txn| f(&handles.db, txn))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use tempfile::TempDir;

    use super::*;

    const TEST_MAP_SIZE: ByteSize = ByteSize::mib(16);

    /// A minimal `LmdbStore` to exercise the default methods.
    struct TestStore {
        lmdb: LmdbSlot,
    }

    impl LmdbStore for TestStore {
        const LMDB_MAP_SIZE: ByteSize = TEST_MAP_SIZE;
        const LMDB_DB_NAME: &'static str = "data";

        fn lmdb_slot(&self) -> &LmdbSlot {
            &self.lmdb
        }
    }

    fn test_store() -> (TempDir, TestStore) {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = TestStore {
            lmdb: LmdbSlot::new(dir.path().join("env")),
        };
        (dir, store)
    }

    /// `write` commits on `Ok` and `read` sees the committed value — both through the database
    /// the hook pre-binds, so the store never touches a raw txn. The first of them opens the env.
    #[test]
    fn read_and_write_go_through_the_brackets() {
        let (_dir, store) = test_store();
        assert!(
            !store.lmdb.env_dir.exists(),
            "a store that has not been read or written opens no env"
        );
        store
            .write(|db, txn| db.put(txn, b"key", b"value"))
            .expect("write");
        let value = store
            .read(|db, txn| db.get(txn, b"key"))
            .expect("read")
            .expect("value present");
        assert_eq!(value.as_ref(), b"value");

        // A second handle on the live env reuses the database the first one opened, so its first
        // read proceeds while another thread holds the env's one write txn.
        let second = TestStore {
            lmdb: LmdbSlot::new(store.lmdb.env_dir.clone()),
        };
        let (holding, held) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let (read_done, read_result) = mpsc::channel();
        let (first, second) = (&store, &second);
        thread::scope(|scope| {
            scope.spawn(move || {
                first.write(|_, _| {
                    let _ = holding.send(());
                    let _ = released.recv();
                    Ok::<_, LmdbLayerError>(())
                })
            });
            held.recv().expect("the writer holds the write txn");
            scope.spawn(move || read_done.send(second.read(|db, txn| db.get(txn, b"key"))));
            let read = read_result.recv_timeout(Duration::from_secs(10));
            let _ = release.send(());
            let value = read
                .expect("a second handle's first read does not wait on the env's writer")
                .expect("read")
                .expect("value present");
            assert_eq!(value.as_ref(), b"value");
        });
    }
}
