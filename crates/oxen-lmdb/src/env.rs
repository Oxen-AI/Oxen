use std::ffi::CString;
use std::fmt;
use std::fs::create_dir_all;
use std::io::ErrorKind;
use std::mem::ManuallyDrop;
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::Arc;

use lmdb_master_sys::{
    MDB_NOTLS, MDB_env, mdb_env_close, mdb_env_create, mdb_env_open, mdb_env_set_mapsize,
    mdb_env_set_maxdbs, mdb_env_set_maxreaders,
};

use crate::Error;
use crate::error::check;
use crate::registry::{self, Slot, canonicalize};
#[cfg(target_os = "macos")]
use crate::semaphores::unlink_names;

/// How an env is sized. Every open of one path passes the same `Config`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    /// Bytes of address space the env reserves, rounded up to the page size, or the size of the
    /// data already in its file if that is larger. A write past it fails with `Error::MapFull`,
    /// since the map never grows.
    pub map_size: usize,
    /// How many named databases the env can hold.
    pub max_dbs: u32,
    /// How many read transactions can be open on the env at once.
    pub max_readers: u32,
}

/// An LMDB environment: a directory holding a data file and its lock file. Clones share one open
/// env, which closes when the last clone drops.
#[derive(Clone)]
pub struct Env {
    inner: Arc<EnvInner>,
}

pub(crate) struct EnvInner {
    raw: *mut MDB_env,
    path: PathBuf,
    config: Config,
    /// The device and inode of the data file the env opened, which no other file can take while
    /// the env keeps it open.
    #[cfg(unix)]
    data_file: (u64, u64),
    slot: Arc<Slot>,
}

// SAFETY: LMDB lets any thread use an `MDB_env` and begin transactions on it, and every env here
// is opened with `MDB_NOTLS`, so no reader slot is tied to the thread that opened it. The
// transactions, which LMDB does restrict to one thread, are `!Send` and `!Sync`.
unsafe impl Send for EnvInner {}
// SAFETY: as for `Send`. Nothing in `EnvInner` is mutated after the open except by LMDB itself,
// which locks internally.
unsafe impl Sync for EnvInner {}

impl Env {
    /// Open the env in `path`, creating the directory if missing, or share the env already open
    /// there. Fails with `ConfigMismatch` if that env was opened with a different `config`, and
    /// on Unix with `Replaced` if its directory was deleted or replaced since it opened.
    ///
    /// Envs are shared by canonical path, which resolves symlinks but not bind mounts. A process
    /// must not reach one directory through two paths, whether two bind mounts or a rename while
    /// its env is open: each path gets its own env on the same files, which LMDB forbids, since
    /// closing one releases the file locks the other still relies on, and writes through both can
    /// corrupt the store.
    pub fn open(path: &Path, config: Config) -> Result<Env, Error> {
        // LMDB fails an unaligned map size with a bare EINVAL.
        let config = Config {
            map_size: config
                .map_size
                .checked_next_multiple_of(page_size::get())
                .ok_or(Error::MapSizeOverflow(config.map_size))?,
            ..config
        };
        let io_error = |action| {
            move |source| Error::Io {
                action,
                path: path.to_path_buf(),
                source,
            }
        };
        let path = match canonicalize(path) {
            Ok(canonical) => canonical,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                create_dir_all(path).map_err(io_error("create the directory"))?;
                canonicalize(path).map_err(io_error("canonicalize the path"))?
            }
            Err(err) => return Err(io_error("canonicalize the path")(err)),
        };
        let inner = registry::open_or_share(&path, |slot| {
            #[cfg(test)]
            tests::open_started(&path);
            let inner = open_raw(&path, config).and_then(|env| {
                // Read from LMDB's descriptor, since another process could replace the file at the
                // path between the open and a `stat`.
                #[cfg(unix)]
                let data_file = {
                    use std::fs::File;
                    use std::os::fd::BorrowedFd;
                    use std::os::unix::fs::MetadataExt;

                    use lmdb_master_sys::mdb_env_get_fd;

                    let mut fd = -1;
                    // SAFETY: `env.0` is an open env, and `fd` is a valid place for LMDB to store
                    // its descriptor.
                    check(unsafe { mdb_env_get_fd(env.0, &mut fd) })?;
                    let read_failed = io_error("read the metadata of the data file");
                    // SAFETY: `fd` is the env's open data file, which the env keeps open past the
                    // borrow, since `env` closes only when dropped.
                    let borrowed = unsafe { BorrowedFd::borrow_raw(fd) };
                    let metadata = File::from(borrowed.try_clone_to_owned().map_err(read_failed)?)
                        .metadata()
                        .map_err(read_failed)?;
                    (metadata.dev(), metadata.ino())
                };
                Ok(EnvInner {
                    raw: env.into_raw(),
                    path: path.clone(),
                    config,
                    #[cfg(unix)]
                    data_file,
                    slot: Arc::clone(slot),
                })
            });
            #[cfg(test)]
            if inner.is_err() {
                tests::close_finished(&path);
            }
            Ok(Arc::new(inner?))
        })?;
        // A directory deleted or replaced under a live env still has that env in the registry, and
        // sharing it would send writes to the old, unlinked files. Windows refuses to delete a
        // file LMDB has open, so only Unix checks.
        #[cfg(unix)]
        {
            use std::fs::metadata;
            use std::os::unix::fs::MetadataExt;

            match metadata(path.join("data.mdb")) {
                Ok(data_file) if (data_file.dev(), data_file.ino()) == inner.data_file => {}
                Err(err) if err.kind() != ErrorKind::NotFound => {
                    return Err(io_error("read the metadata of the data file")(err));
                }
                _ => return Err(Error::Replaced(path)),
            }
        }
        if inner.config != config {
            return Err(Error::ConfigMismatch {
                path,
                live: inner.config,
                requested: config,
            });
        }
        Ok(Env { inner })
    }

    /// The env's directory, canonicalized.
    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    pub(crate) fn raw(&self) -> *mut MDB_env {
        self.inner.raw
    }
}

impl fmt::Debug for Env {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Env")
            .field("path", &self.inner.path)
            .field("config", &self.inner.config)
            .finish()
    }
}

impl Drop for EnvInner {
    fn drop(&mut self) {
        let raw = self.raw;
        registry::close(&self.path, &self.slot, || {
            // SAFETY: `raw` came from a successful `mdb_env_open`, and this is its only close,
            // since `EnvInner` is dropped once. Every transaction borrows an `Env` that holds this
            // `EnvInner`, so none is still open. The close runs under the path's lock, so no open
            // of the same path overlaps it.
            unsafe { mdb_env_close(raw) };
            #[cfg(test)]
            tests::close_finished(&self.path);
        });
    }
}

/// An `MDB_env` from `mdb_env_create`, closed on drop unless `into_raw` takes it.
struct CreatedEnv(*mut MDB_env);

impl CreatedEnv {
    fn into_raw(self) -> *mut MDB_env {
        ManuallyDrop::new(self).0
    }
}

impl Drop for CreatedEnv {
    fn drop(&mut self) {
        // SAFETY: the handle came from a successful `mdb_env_create` and is closed only here.
        // LMDB requires this close after a failed `mdb_env_open` too.
        unsafe { mdb_env_close(self.0) }
    }
}

/// Create and open an `MDB_env` on canonical `path`, with `config.map_size` already a multiple of
/// the page size. The caller holds the path's lock, so no other env is open there. `MDB_NOTLS` is
/// the only flag, so every commit is durable once it returns.
fn open_raw(path: &Path, config: Config) -> Result<CreatedEnv, Error> {
    let c_path = c_path(path)?;

    let mut raw = ptr::null_mut();
    // SAFETY: `raw` is a valid place for LMDB to store the new handle.
    check(unsafe { mdb_env_create(&mut raw) })?;
    let env = CreatedEnv(raw);
    // SAFETY: `env.0` is a created env that has not been opened, which is when LMDB allows the
    // three setters, and `c_path` is NUL-terminated and outlives the call.
    unsafe {
        check(mdb_env_set_mapsize(env.0, config.map_size))?;
        check(mdb_env_set_maxdbs(env.0, config.max_dbs))?;
        check(mdb_env_set_maxreaders(env.0, config.max_readers))?;
        check(mdb_env_open(env.0, c_path.as_ptr(), MDB_NOTLS, 0o600))?;
    }
    #[cfg(target_os = "macos")]
    unlink_names(path)?;
    Ok(env)
}

/// `path` as LMDB takes it: the path's bytes on Unix, UTF-8 on Windows.
fn c_path(path: &Path) -> Result<CString, Error> {
    let unsupported = || Error::UnsupportedPath(path.to_path_buf());
    #[cfg(unix)]
    let bytes = {
        use std::os::unix::ffi::OsStrExt;
        path.as_os_str().as_bytes()
    };
    #[cfg(not(unix))]
    let bytes = path.to_str().ok_or_else(unsupported)?.as_bytes();
    CString::new(bytes).map_err(|_| unsupported())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;
    use std::sync::{Barrier, LazyLock, mpsc};
    use std::thread;
    use std::time::{Duration, Instant};

    use lmdb_master_sys::MDB_INVALID;
    use parking_lot::Mutex;

    use super::*;
    use crate::registry::tests::{has_entry, lock_path, openers};
    use crate::{is_live, is_live_under};

    const CONFIG: Config = Config {
        map_size: 1 << 20,
        max_dbs: 1,
        max_readers: 126,
    };

    /// Per path, how many envs are between the start of their open and the end of their close
    /// now, and the most there have ever been at once.
    static WINDOWS: LazyLock<Mutex<HashMap<PathBuf, (usize, usize)>>> =
        LazyLock::new(Default::default);

    pub(super) fn open_started(path: &Path) {
        let mut windows = WINDOWS.lock();
        let (now, peak) = windows.entry(path.to_path_buf()).or_default();
        *now += 1;
        *peak = (*peak).max(*now);
    }

    pub(super) fn close_finished(path: &Path) {
        if let Some((now, _)) = WINDOWS.lock().get_mut(path) {
            *now -= 1;
        }
    }

    /// An error a caller's closure returns, which converts from the crate's.
    #[derive(Debug)]
    struct Rollback;

    impl From<Error> for Rollback {
        fn from(_: Error) -> Self {
            Rollback
        }
    }

    #[test]
    fn opens_share_one_env_until_its_last_handle_drops() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let alias = dir.path().join(".").join("store");
        // 100 kB is a multiple of no page size, so the open succeeds only if the size is rounded.
        let config = Config {
            map_size: 100_000,
            ..CONFIG
        };

        let first = Env::open(&alias, config).expect("open a new path by a non-canonical spelling");
        let store = canonicalize(&dir.path().join("store")).expect("canonicalize the env path");
        assert_eq!(first.path(), store, "the env reports its canonical path");
        let second = Env::open(&store, config).expect("open the live path again");
        assert!(
            Arc::ptr_eq(&first.inner, &second.inner),
            "a second open of a live path shares its env"
        );
        assert!(
            matches!(Env::open(&store, CONFIG), Err(Error::ConfigMismatch { .. })),
            "an open of a live path with another config fails"
        );

        assert_eq!(first.write(|_| Ok::<_, Error>(7)).expect("write"), 7);
        assert_eq!(second.read(|_| Ok::<_, Error>(8)).expect("read"), 8);
        let failed: Result<(), Rollback> = first.write(|_| Err(Rollback));
        assert!(failed.is_err(), "a write returns its closure's error");

        assert!(
            is_live(&alias),
            "liveness resolves a non-canonical spelling"
        );
        assert!(
            is_live_under(dir.path()),
            "an open env is live under its parent"
        );
        drop(first);
        assert!(is_live(&store), "the env stays open while a handle remains");
        drop(second);
        assert!(!is_live(&store), "the env closes with its last handle");
        assert!(
            !is_live_under(dir.path()),
            "a closed env is not live under its parent"
        );
        assert!(!has_entry(&store), "a closed env leaves no registry entry");
    }

    #[test]
    fn a_failed_open_leaves_the_path_free() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = dir.path().join("store");
        fs::create_dir(&store).expect("create env dir");
        let store = canonicalize(&store).expect("canonicalize the env path");
        // Not an LMDB data file, so the open fails after LMDB has set up the env's locks.
        fs::write(store.join("data.mdb"), vec![0xab_u8; 64 * 1024]).expect("write a bad data file");

        match Env::open(&store, CONFIG) {
            Err(Error::Lmdb { code, .. }) => assert_eq!(code, MDB_INVALID, "a bad data file"),
            Err(err) => panic!("expected MDB_INVALID, got: {err}"),
            Ok(_) => panic!("opened an env with a bad data file"),
        }
        assert!(!is_live(&store), "a failed open leaves no live env");
        assert!(!has_entry(&store), "a failed open leaves no registry entry");

        fs::remove_file(store.join("data.mdb")).expect("remove the bad data file");
        Env::open(&store, CONFIG).expect("open after a failed open");
    }

    /// Windows refuses to delete a file LMDB has open, so only Unix can replace a live env's
    /// directory.
    #[cfg(unix)]
    #[test]
    fn opens_of_a_directory_replaced_under_a_live_env_fail_until_it_closes() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let old = Env::open(&dir.path().join("store"), CONFIG).expect("open env");
        let store = old.path().to_path_buf();
        let other = Env::open(&dir.path().join("other"), CONFIG).expect("open another env");
        let other_path = other.path().to_path_buf();
        drop(other);
        let replaced = |result| matches!(result, Err(Error::Replaced(path)) if path == store);

        fs::remove_dir_all(&store).expect("delete the live env's directory");
        assert!(
            replaced(Env::open(&store, CONFIG)),
            "an open of a deleted directory fails"
        );
        // The failed open recreated the directory, empty.
        fs::remove_dir(&store).expect("delete the recreated directory");
        fs::rename(&other_path, &store).expect("move another env's directory into its place");
        assert!(
            replaced(Env::open(&store, CONFIG)),
            "an open of a directory holding another env's files fails"
        );

        drop(old);
        Env::open(&store, CONFIG)
            .expect("open once the old env closes")
            .read(|_| Ok::<_, Error>(()))
            .expect("read the moved env");
    }

    /// Threads open and drop one path in a loop, so opens find the env live, closing, or closed.
    #[test]
    fn opens_racing_closes_never_overlap() {
        const THREADS: usize = 8;
        const ROUNDS: usize = 50;
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = dir.path().join("store");
        let start = Barrier::new(THREADS);

        thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..ROUNDS {
                        let env = Env::open(&store, CONFIG).expect("open racing opens and closes");
                        env.read(|_| Ok::<_, Error>(())).expect("read");
                    }
                });
            }
        });

        let store = canonicalize(&store).expect("canonicalize the env path");
        let peak = WINDOWS.lock().get(&store).map_or(0, |(_, peak)| *peak);
        assert_eq!(peak, 1, "at most one env is ever open on a path");
        assert!(
            !has_entry(&store),
            "the last close leaves no registry entry"
        );
    }

    /// An open waits on a locked path without holding up an open of another path.
    #[test]
    fn a_waiting_open_does_not_block_another_path() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let locked = Env::open(&dir.path().join("locked"), CONFIG).expect("open env");
        let other = dir.path().join("other");
        let (sender, receiver) = mpsc::channel();
        thread::scope(|scope| {
            let lock = lock_path(&locked.inner.slot);
            let waiting = scope.spawn(|| Env::open(locked.path(), CONFIG).map(drop));
            let deadline = Instant::now() + Duration::from_secs(10);
            while openers(locked.path()) == 0 {
                assert!(Instant::now() < deadline, "the waiting open starts");
                thread::sleep(Duration::from_millis(2));
            }

            scope.spawn(move || sender.send(Env::open(&other, CONFIG).map(drop)));
            // A blocked open would never finish, so the deadline fails the test instead of
            // hanging it.
            receiver
                .recv_timeout(Duration::from_secs(10))
                .expect("an open of another path finishes while one waits on a locked path")
                .expect("open another path");

            drop(lock);
            waiting
                .join()
                .expect("join the waiting open")
                .expect("the waiting open shares the env once its path unlocks");
        });
    }

    #[cfg(target_os = "macos")]
    const CHILD_OPEN_PATH: &str = "OXEN_LMDB_TEST_CHILD_OPEN_PATH";

    #[cfg(target_os = "macos")]
    #[test]
    fn a_live_env_has_no_semaphore_names_and_refuses_another_process() {
        use std::env::current_exe;
        use std::io;
        use std::process::Command;

        use crate::semaphores::names;

        let dir = tempfile::tempdir().expect("create temp dir");
        let env = Env::open(&dir.path().join("store"), CONFIG).expect("open env");
        for name in names(env.path()).expect("derive the semaphore names") {
            // SAFETY: `name` is NUL-terminated and outlives the call.
            let semaphore = unsafe { libc::sem_open(name.as_ptr(), 0) };
            assert_eq!(
                semaphore,
                libc::SEM_FAILED,
                "{name:?} is gone once the open returns"
            );
            assert_eq!(
                io::Error::last_os_error().raw_os_error(),
                Some(libc::ENOENT)
            );
        }

        let child = Command::new(current_exe().expect("find the test binary"))
            .args([
                "--exact",
                "env::tests::open_in_child_process",
                "--nocapture",
            ])
            .env(CHILD_OPEN_PATH, env.path())
            .output()
            .expect("run the child process");
        let stdout = String::from_utf8_lossy(&child.stdout);
        assert!(
            stdout.contains(&format!("child open failed with code {}", libc::ENOENT)),
            "another process's open of a live env fails with ENOENT: {stdout}"
        );
        env.write(|_| Ok::<_, Error>(()))
            .expect("the env writes after another process failed to open it");
    }

    /// The child half of the test above, which opens the env it is given and does nothing in an
    /// ordinary run.
    #[cfg(target_os = "macos")]
    #[test]
    fn open_in_child_process() {
        let Some(path) = std::env::var_os(CHILD_OPEN_PATH) else {
            return;
        };
        match Env::open(Path::new(&path), CONFIG) {
            Ok(_) => println!("child open succeeded"),
            Err(Error::Lmdb { code, .. }) => println!("child open failed with code {code}"),
            Err(err) => println!("child open failed: {err}"),
        }
    }
}
