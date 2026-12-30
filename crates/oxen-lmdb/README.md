# oxen-lmdb

LMDB bindings for [Oxen](https://github.com/Oxen-AI/Oxen), built on [`lmdb-master-sys`](https://crates.io/crates/lmdb-master-sys), which compiles LMDB itself.

- **One env per path.** A process never has two LMDB environments open on one canonical path, and must not reach one directory through two paths, whether two bind mounts or a rename while its env is open. `Env::open` shares the env already open on a path, and an open that races the close of the last handle waits for the close to finish. Opens and closes of different paths never wait on each other. An open of a directory deleted or replaced while its env is still in use fails with `Error::Replaced` until that env closes, rather than sharing an env whose files are gone.
- **Transactions live inside closures.** `Env::read` and `Env::write` are the only way to get a transaction, and both transaction types are `!Send`, so a transaction cannot outlive its closure or move to another thread. A write commits when its closure returns `Ok` and rolls back otherwise.
- **The map never grows.** An env holds at most `Config::map_size`, rounded up to the page size, or the data already in its file if that is larger, and a write past that fails with `Error::MapFull`.
- **On macOS, an open env leaves no semaphore names behind.** LMDB locks each env with two named POSIX semaphores there and removes the names only when the last process closes the env, so a crash leaks them until reboot. `Env::open` removes the names as soon as the env is open. The semaphores keep working in the process that opened it, and another process's open of the same env fails with `ENOENT` while it stays open.

## License

This crate is Apache-2.0, like the rest of Oxen. It was written from LMDB's `lmdb.h`, not adapted from another binding's source. LMDB itself, which `lmdb-master-sys` compiles into the binary, is under the OpenLDAP Public License 2.8.
