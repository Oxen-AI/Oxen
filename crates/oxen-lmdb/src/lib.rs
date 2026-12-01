//! LMDB environments and transactions for Oxen, on `lmdb-master-sys`.
//!
//! A process has at most one env open on a path: [`Env::open`] shares the one already open there,
//! and an open racing the last handle's close waits for the close. Transactions exist only inside
//! [`Env::read`] and [`Env::write`].

mod env;
mod error;
mod registry;
#[cfg(target_os = "macos")]
mod semaphores;
mod txn;

pub use env::{Config, Env};
pub use error::Error;
pub use registry::{is_live, is_live_under};
pub use txn::{RoTxn, RwTxn};
