use std::ffi::{CStr, c_int};
use std::io;
use std::path::PathBuf;

use lmdb_master_sys::{MDB_KEYEXIST, MDB_LAST_ERRCODE, MDB_MAP_FULL, mdb_strerror};
use thiserror::Error;

use crate::Config;

#[derive(Debug, Error)]
pub enum Error {
    /// The env's fixed map has no room left for a write.
    #[error("LMDB map is full")]
    MapFull,

    /// Any other failure LMDB reported: one of its own negative codes, or an errno.
    #[error("LMDB error {code}: {message}")]
    Lmdb { code: c_int, message: String },

    /// A filesystem call on the env's directory failed: creating or canonicalizing it, or on
    /// macOS, removing the names of its semaphores.
    #[error("Could not {action} of LMDB environment {path}: {source}")]
    Io {
        action: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    /// The path has an interior NUL, or on Windows is not valid UTF-8, so LMDB cannot open it.
    #[error("LMDB cannot open the path {0}")]
    UnsupportedPath(PathBuf),

    #[error("LMDB map size {0} bytes, rounded up to the page size, does not fit in memory")]
    MapSizeOverflow(usize),

    /// The directory at `path` was deleted or replaced while an env opened there was still in
    /// use, so it cannot be shared and no other can open there until it closes.
    #[error("LMDB environment {0} was deleted or replaced while an `Env` for it was still open")]
    Replaced(PathBuf),

    /// The env at `path` is open with a different `Config` than the one requested.
    #[error("LMDB environment {path} is open with {live:?}, not the requested {requested:?}")]
    ConfigMismatch {
        path: PathBuf,
        live: Config,
        requested: Config,
    },
}

/// `Ok` for an LMDB call's success code, otherwise the error its return code stands for.
pub(crate) fn check(code: c_int) -> Result<(), Error> {
    if code == 0 {
        return Ok(());
    }
    if code == MDB_MAP_FULL {
        return Err(Error::MapFull);
    }
    let message = if (MDB_KEYEXIST..=MDB_LAST_ERRCODE).contains(&code) {
        // SAFETY: for a code in LMDB's own range, `mdb_strerror` returns an entry of its static,
        // NUL-terminated message table, which lives for the whole program. Other codes take the
        // branch below, since on Windows `mdb_strerror` formats a system message into a buffer on
        // its own stack and returns a pointer to it.
        unsafe { CStr::from_ptr(mdb_strerror(code)) }
            .to_string_lossy()
            .into_owned()
    } else {
        io::Error::from_raw_os_error(code).to_string()
    };
    Err(Error::Lmdb { code, message })
}
