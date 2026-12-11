# `crates/liboxen/src/util/` — leaf utilities, sync-first

Utilities in this directory are **leaf utilities**, not server- or client-operations. Follow the sync/async policy in [`../../../../docs/async_policy.md`](../../../../docs/async_policy.md):

- **Stay sync.** Use `std::fs` (not `tokio::fs::*`), sync DB bindings, and sync CPU work. The `spawn_blocking` that bridges to the async world lives at the **operation boundary** — `repositories::*`, HTTP handlers, CLI handlers — not inside utilities here. One `spawn_blocking` per coherent operation amortizes the dispatch tax across real work; spawning per-syscall inside a utility pays it many times over.
- **Public API stays non-`async`** by default. Make exceptions only when a function genuinely bridges a sync local side with an async network source (e.g. an `AsyncRead` feeding a sync writer) — in that case use the **Channel hand-off** pattern from the policy doc, not `tokio::fs::*` per call.
- **Streamed IO through `AsyncRead` / `AsyncWrite`** still gets the 10 MB `BufWriter` treatment from the project AGENTS.md, and an explicit `flush().await?` before any downstream `sync_all` / rename / checksum.

Read the policy doc end-to-end before adding new IO. The patterns (Bracket, Sandwich, Channel hand-off) and the anti-patterns ("`tokio::fs::*` in a hot loop", "DB transactions spanning `.await`", "`FuturesUnordered<spawn_blocking>` over CPU work") are the load-bearing parts.

## `AtomicFile` — the only way production code writes to disk

Every production filesystem write in this crate goes through `AtomicFile` in `fs/atomic_file.rs`:

```rust
AtomicFile::new(target).<builders>.<terminal>()
```

The builders are `.with_hash(expected)`, `.with_mtime(t)`, and `.with_private_mode()`, each off by default. Add each one whenever its condition below holds:

- **`.with_hash(expected)`** when the bytes are content-addressed (the canonical filename embeds the hash) or arrive from an untrusted / network source. On mismatch the publish aborts without touching the canonical path. `write` hashes the in-memory bytes before opening any temp file (verify-before-publish); the streaming and copy variants hash in-passing and drop the temp on mismatch. `move_from` compares the expected hash with the one its caller computed while writing the temp file.
- **`.with_mtime(t)`** when publishing into the working tree so the `oxen status` size+mtime fast path stays effective on the next pass. The mtime is stamped on the temp file atomically with the rename, so a kill can never leave a complete-but-wrong-mtime file behind.
- **`.with_private_mode()`** when the file holds credentials (`AuthConfig`'s tokens). On Unix it publishes a file only its owner can read or write (0600). Without it a published file gets the mode `File::create` gives a new one (0666 narrowed by the umask), so files in a working tree or a download stay readable as they would be written any other way.

Terminal methods are `.write(bytes)` (in-memory) / `.write_with(|w| ...)` (an encoder that takes ownership of a `Write` — Polars' `ParquetWriter`/`CsvWriter`/`IpcWriter`/`JsonWriter`, `tar`, `zip`) / `.stream(reader)` (sync `Read`) / `.stream_async(reader).await` (async `AsyncRead`, via the Channel hand-off pattern) / `.copy_from(src)` (file → file) / `.move_from(tmp, hash)` (a `NamedTempFile` renamed into place, copied when it is on another filesystem) / `.stream_from_paths(&[path])` (many files → file). Pick by the source-kind you have in hand.

To publish many files with a few filesystem-wide syncs rather than one or two per file, pass each `AtomicFile` to the crate-private `AtomicFileBatch::copy_from` (from a file) or `AtomicFileBatch::write` (from memory), then call `publish` once. `oxen add` stores its version files this way, through `VersionStore::store_versions_from_paths`.

`AtomicFile` is `#[must_use]` — forgetting a terminal method is a compile-time warning, not a silent no-op. The full contract (including atime behavior, cancel-safety, and the verify-before-publish guarantee) lives on the struct rustdoc. Read it before adding a new caller.

The non-atomic writers `util::fs::write` and `util::fs::write_to_path` are `#[cfg(any(test, feature = "test-utils"))]`-gated for fixture setup only; production code cannot reach them.
