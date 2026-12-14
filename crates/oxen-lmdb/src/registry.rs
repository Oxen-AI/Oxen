//! The process-wide registry of open envs, keyed by canonical path. A path's lock is taken across
//! both `mdb_env_open` and `mdb_env_close`, so the process never has two `MDB_env`s open on one
//! path, which LMDB forbids. Opens of different paths never touch each other's locks.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf, absolute};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Weak};

use parking_lot::{Condvar, Mutex};

use crate::Error;
use crate::env::EnvInner;

/// The lock and state of one path's env.
#[derive(Default)]
pub(crate) struct Slot {
    /// The path's lock, guarding the env some `Env` holds, if any.
    env: Mutex<Weak<EnvInner>>,
    /// Whether an `MDB_env` is open on the path, from the end of its `mdb_env_open` to the end of
    /// its `mdb_env_close`. Written only while `env` is locked.
    env_open: AtomicBool,
    /// Notified when the path's env finishes closing.
    closed: Condvar,
}

#[derive(Default)]
struct Entry {
    slot: Arc<Slot>,
    /// Calls to `open_or_share` for this path that have not returned yet.
    openers: usize,
}

impl Entry {
    /// No env is open on the path and no open of it is in progress, so the entry can go.
    fn is_idle(&self) -> bool {
        self.openers == 0 && !self.slot.is_open()
    }
}

static ENTRIES: LazyLock<Mutex<HashMap<PathBuf, Entry>>> = LazyLock::new(Default::default);

/// The env open on canonical `path`, shared if some `Env` holds one, otherwise made by `open`
/// under the path's lock once any close in progress there has finished.
pub(crate) fn open_or_share(
    path: &Path,
    open: impl FnOnce(&Arc<Slot>) -> Result<Arc<EnvInner>, Error>,
) -> Result<Arc<EnvInner>, Error> {
    let slot = {
        let mut entries = ENTRIES.lock();
        let entry = entries.entry(path.to_path_buf()).or_default();
        entry.openers += 1;
        Arc::clone(&entry.slot)
    };

    let result = slot.share_or_open(open);

    let mut entries = ENTRIES.lock();
    if let Some(entry) = entries.get_mut(path) {
        entry.openers -= 1;
        if entry.is_idle() {
            entries.remove(path);
        }
    }
    result
}

impl Slot {
    /// Whether an `MDB_env` is open on the path.
    fn is_open(&self) -> bool {
        self.env_open.load(Ordering::Acquire)
    }

    /// The env some `Env` holds, or one `open` makes once no env is open on the path.
    fn share_or_open(
        self: &Arc<Self>,
        open: impl FnOnce(&Arc<Slot>) -> Result<Arc<EnvInner>, Error>,
    ) -> Result<Arc<EnvInner>, Error> {
        let mut env = self.env.lock();
        loop {
            if let Some(inner) = env.upgrade() {
                return Ok(inner);
            }
            if !self.is_open() {
                break;
            }
            self.closed.wait(&mut env);
        }
        let inner = open(self)?;
        *env = Arc::downgrade(&inner);
        self.env_open.store(true, Ordering::Release);
        Ok(inner)
    }
}

/// Run `close` on the env open on canonical `path` under the path's lock, then wake any open
/// waiting on it and forget the path if nothing else is opening it.
pub(crate) fn close(path: &Path, slot: &Slot, close: impl FnOnce()) {
    {
        let _env = slot.env.lock();
        close();
        slot.env_open.store(false, Ordering::Release);
    }
    slot.closed.notify_all();

    let mut entries = ENTRIES.lock();
    if entries.get(path).is_some_and(Entry::is_idle) {
        entries.remove(path);
    }
}

/// Whether an env is open on `path`, in use by some `Env` or still closing.
pub fn is_live(path: &Path) -> bool {
    let Ok(path) = canonicalize(path) else {
        return false;
    };
    ENTRIES
        .lock()
        .get(&path)
        .is_some_and(|entry| entry.slot.is_open())
}

/// Whether an env is open on `dir` or on any path under it, in use by some `Env` or still
/// closing.
pub fn is_live_under(dir: &Path) -> bool {
    let dir = canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    ENTRIES
        .lock()
        .iter()
        .any(|(path, entry)| path.starts_with(&dir) && entry.slot.is_open())
}

/// `path` with symlinks resolved and, on Windows, without the `\\?\` prefix, or made absolute on
/// a filesystem that cannot canonicalize (Windows imdisk ramdisks).
pub(crate) fn canonicalize(path: &Path) -> io::Result<PathBuf> {
    match dunce::canonicalize(path) {
        Ok(canonical) => Ok(canonical),
        // On Windows a ramdisk driver reports ERROR_INVALID_FUNCTION (1), which maps to no
        // `ErrorKind`, so the raw code is checked too.
        Err(err)
            if err.kind() == io::ErrorKind::Unsupported
                || (cfg!(windows) && err.raw_os_error() == Some(1)) =>
        {
            absolute(path)
        }
        Err(err) => Err(err),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::Duration;

    use super::*;

    /// How many opens of canonical `path` are in progress. Panics if the registry stays locked for
    /// 10 seconds.
    pub(crate) fn openers(path: &Path) -> usize {
        ENTRIES
            .try_lock_for(Duration::from_secs(10))
            .expect("the registry is never locked for long")
            .get(path)
            .map_or(0, |entry| entry.openers)
    }

    /// Whether the registry has an entry for canonical `path`.
    pub(crate) fn has_entry(path: &Path) -> bool {
        ENTRIES.lock().contains_key(path)
    }

    /// Lock `slot`'s path for as long as the returned guard lives, as an open or a close does.
    pub(crate) fn lock_path(slot: &Slot) -> impl Drop + '_ {
        slot.env.lock()
    }
}
