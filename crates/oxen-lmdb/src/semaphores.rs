//! The names LMDB gives an env's two POSIX semaphores, and their removal at open.
//!
//! LMDB removes the names only when the last process closes the env, so a process that exits or
//! crashes with envs open leaves them behind until reboot, and once `kern.posix.sem.max` names
//! exist every LMDB open on the machine fails. Removing them right after `mdb_env_open` leaves
//! the semaphores working in this process and nothing to leak. A second process's open of a live
//! env then fails with `ENOENT`, since LMDB opens the semaphores of an env another process has
//! open by name.

use std::ffi::CString;
use std::fs;
use std::io;
use std::mem::{offset_of, size_of};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use crate::Error;

/// What `mdb.c` hashes to name the semaphores: `lock.mdb`'s device and inode, padding zeroed.
#[repr(C)]
struct LockFileId {
    dev: libc::dev_t,
    ino: libc::ino_t,
}

const _: () = assert!(size_of::<libc::ino_t>() == size_of::<u64>());

/// The digits of `mdb.c`'s Ascii85 encoding.
const ASCII85: &[u8; 85] =
    b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz!#$%&()*+-;<=>?@^_`{|}~";

/// Remove the names of the reader and writer semaphores of the env LMDB just opened in `dir`.
pub(crate) fn unlink_names(dir: &Path) -> Result<(), Error> {
    let unlink_failed = |source| Error::Io {
        action: "remove the semaphore names",
        path: dir.to_path_buf(),
        source,
    };
    for name in names(dir).map_err(unlink_failed)? {
        // SAFETY: `name` is NUL-terminated and outlives the call.
        if unsafe { libc::sem_unlink(name.as_ptr()) } != 0 {
            return Err(unlink_failed(io::Error::last_os_error()));
        }
    }
    Ok(())
}

/// The names of the reader and writer semaphores of the env in `dir`, as `mdb_env_setup_locks`
/// in `mdb.c` derives them.
pub(crate) fn names(dir: &Path) -> io::Result<[CString; 2]> {
    let lock_file = fs::metadata(dir.join("lock.mdb"))?;
    let mut id = [0_u8; size_of::<LockFileId>()];
    // `MetadataExt::dev` widens `st_dev`, so narrowing it restores the original bits.
    let dev = (lock_file.dev() as libc::dev_t).to_ne_bytes();
    let dev_at = offset_of!(LockFileId, dev);
    id[dev_at..dev_at + dev.len()].copy_from_slice(&dev);
    let ino = lock_file.ino().to_ne_bytes();
    let ino_at = offset_of!(LockFileId, ino);
    id[ino_at..ino_at + ino.len()].copy_from_slice(&ino);

    // 64-bit FNV-1a.
    let hash = id.iter().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    });

    // Least significant digit first, and at most 10 digits, since 85^10 > 2^64.
    let mut encoded = String::new();
    let mut rest = hash;
    while rest != 0 {
        encoded.push(char::from(ASCII85[(rest % 85) as usize]));
        rest /= 85;
    }

    Ok([
        CString::new(format!("/MDBr{encoded}"))?,
        CString::new(format!("/MDBw{encoded}"))?,
    ])
}
