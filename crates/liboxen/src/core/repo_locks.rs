//! Process-global whole-repo exclusive lock — lets a maintenance operation (migration, prune,
//! fsck, …) run with no other write touching the repository.
//!
//! # The model
//!
//! Each repo has one gate with two sides:
//!
//! - **Writers** register with [`begin_write`], which excludes no other writer. Any number of
//!   [`WriteInFlight`] guards can be held at once, and they exist only so an exclusive operation
//!   has something to wait for.
//! - **One exclusive operation at a time** runs inside [`with_repo_exclusive`], or while it holds
//!   the [`ExclusiveAccess`] from [`begin_exclusive`]. It blocks new writers, waits for the
//!   in-flight ones to finish, then runs with the repo to itself.
//!
//! While an exclusive operation holds a repo, [`begin_write`] returns [`OxenError::LockTimeout`]
//! (oxen-server maps it to HTTP 429 + `Retry-After`, so clients back off and retry). If in-flight
//! writes don't drain within the timeout, the exclusive acquire itself fails with `LockTimeout`
//! rather than blocking forever.
//!
//! # Wiring a write entry point
//!
//! Begin the write at the start of the handler and hold the guard until the write finishes.
//! Dropping the guard is what signals the write is done:
//!
//! ```
//! use liboxen::core::repo_locks;
//! use liboxen::{repositories, test};
//!
//! test::run_empty_dir_test(|dir| {
//!     let repo = repositories::init(dir)?;
//!     let _write = repo_locks::begin_write(&repo)?; // 429 if a maintenance op holds the repo
//!     // ... perform the write. `_write` drops at end of scope, ending it ...
//!     Ok(())
//! })?;
//! # Ok::<(), liboxen::error::OxenError>(())
//! ```
//!
//! # Running an exclusive operation
//!
//! Wrap the work in a future; new writers are rejected and in-flight ones drained before it runs:
//!
//! ```
//! # #[tokio::main]
//! # async fn main() -> Result<(), liboxen::error::OxenError> {
//! use liboxen::core::repo_locks;
//! use liboxen::{repositories, test};
//!
//! test::run_empty_dir_test_async(|dir| async move {
//!     let repo = repositories::init(&dir)?;
//!     repo_locks::with_repo_exclusive(&repo, async {
//!         // ... migration / prune sweep / fsck; no other write can land while this runs ...
//!         Ok(())
//!     })
//!     .await?;
//!     Ok(())
//! })
//! .await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Invariant (deadlock avoidance)
//!
//! Never call [`with_repo_exclusive`] or [`begin_exclusive`] while holding a [`WriteInFlight`], and
//! never take a guard from inside the exclusive section: the exclusive side waits for guards to
//! drop, so a guard held across it can never drain (and a guard taken inside it self-rejects with
//! `LockTimeout`). Today the exclusive consumers call no write ops, so the invariant holds; keep it
//! that way.
//!
//! Gates are keyed by repo path and the registry never evicts (one small gate per repo the process
//! has touched).
//!
//! # Workspace locks
//!
//! Every edit to a workspace's staged state (its staged db, data frame indexes, and config) holds
//! that workspace's lock, from [`lock_workspace`], for as long as it reads and writes that state,
//! so an edit that reads staged state and writes on what it read never discards a concurrent edit
//! to the same workspace. Edits to different workspaces never wait on each other. The lock is not
//! reentrant: take it once, at the outermost call, and pass the [`WorkspaceGuard`] to the
//! functions under it. An edit waits for the lock without holding a thread, so edits queued behind
//! a commit never take the blocking threads the commit needs to finish.
//!
//! Taking the lock loads the workspace again, and the edit works on that copy rather than the one
//! its caller loaded: a commit that had the lock may have moved the workspace to the commit it
//! wrote, or deleted it, in which case taking the lock fails with `WorkspaceNotFound`.
//!
//! # Branch locks
//!
//! Every server write that moves a branch's head holds that branch's lock while it moves the branch
//! and, except a forced update, moves it only from the head it was built on, with
//! `compare_and_swap_branch_commit_id`. A workspace commit holds the lock for the whole commit and
//! an empty commit from reading the head on, so another write waits for either rather than moving
//! the branch under it, and fails if the branch is no longer where it was built. Writes to different
//! branches never wait on each other. A workspace commit takes its workspace's lock before the
//! branch lock, and nothing takes a workspace lock while it holds a branch lock.
//!
//! # First-commit lock
//!
//! Every server write that makes a repository's first commit holds that repository's first-commit
//! lock, from [`lock_if_no_commit`], from its check that the repository has no commit through the
//! commit and the branch it targets, so two such writes take turns and the later one finds both.
//! Every upload checks under the lock, so one never sees the commit before its branch. It is taken
//! while a [`WriteInFlight`] is held, and never together with a branch or workspace lock.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard};
use tokio::time::timeout;

use crate::error::OxenError;
use crate::model::{LocalRepository, Workspace};
use crate::repositories;
use crate::tasks;

/// Longest [`begin_exclusive`] waits for in-flight writes to drain before returning
/// `LockTimeout`. Bounds only the wait to acquire the lock (writes are short); the exclusive
/// operation itself then runs unbounded. Tune once op-latency logging exists.
const DEFAULT_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

struct GateState {
    exclusive: bool,
    active_writes: usize,
}

struct RepoGate {
    state: Mutex<GateState>,
    drained: Notify,
    exclusive_slot: Arc<AsyncMutex<()>>,
}

static REGISTRY: LazyLock<Mutex<HashMap<PathBuf, Arc<RepoGate>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn gate_for(repo_dir: &Path) -> Arc<RepoGate> {
    REGISTRY
        .lock()
        .entry(repo_dir.to_path_buf())
        .or_insert_with(|| {
            Arc::new(RepoGate {
                state: Mutex::new(GateState {
                    exclusive: false,
                    active_writes: 0,
                }),
                drained: Notify::new(),
                exclusive_slot: Arc::new(AsyncMutex::new(())),
            })
        })
        .clone()
}

fn lock_timeout() -> OxenError {
    OxenError::LockTimeout("The repository is locked for maintenance. Try again later.".into())
}

/// One write in progress on a repo, holding off any exclusive operation on it until this drops.
/// Other writes on the same repo are unaffected.
#[must_use = "the write ends the moment this drops; bind it \
              (e.g. `let _write = begin_write(repo)?;`) so it lives for the whole write"]
pub struct WriteInFlight {
    gate: Arc<RepoGate>,
}

impl Drop for WriteInFlight {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock();
        state.active_writes -= 1;
        if state.active_writes == 0 {
            self.gate.drained.notify_waiters();
        }
    }
}

/// Record a write in progress on `repo`, or `LockTimeout` if an exclusive operation holds it.
/// Never waits, and never excludes another writer.
pub fn begin_write(repo: &LocalRepository) -> Result<WriteInFlight, OxenError> {
    begin_write_at(&repo.path)
}

/// [`begin_write`] for the repository at `repo_dir`, which need not open. Also `LockTimeout` when
/// nothing is at `repo_dir` any more, as for a repository an exclusive operation moved, so the
/// caller looks it up again.
pub fn begin_write_at(repo_dir: &Path) -> Result<WriteInFlight, OxenError> {
    let gate = gate_for(repo_dir);
    let mut state = gate.state.lock();
    if state.exclusive {
        return Err(lock_timeout());
    }
    state.active_writes += 1;
    drop(state);
    let write = WriteInFlight { gate };
    // Checked once the write is registered, so an exclusive operation that moves the directory
    // either waits for this write or has already moved it.
    if !repo_dir.is_dir() {
        return Err(lock_timeout());
    }
    Ok(write)
}

/// Sets the exclusive marker on construction and clears it on drop, so an early return or panic in
/// the exclusive section can never leave a repo wedged.
struct ExclusiveMarker {
    gate: Arc<RepoGate>,
}

impl ExclusiveMarker {
    fn set(gate: Arc<RepoGate>) -> Self {
        gate.state.lock().exclusive = true;
        Self { gate }
    }
}

impl Drop for ExclusiveMarker {
    fn drop(&mut self) {
        self.gate.state.lock().exclusive = false;
    }
}

/// Exclusive access to a repo, from [`begin_exclusive`]: until this drops, no write can begin on
/// it and none is in flight.
#[must_use = "exclusive access ends the moment this drops; bind it \
              (e.g. `let _exclusive = begin_exclusive(repo).await?;`) for the whole operation"]
pub struct ExclusiveAccess {
    // Declared first, so it clears before the slot frees and never clears the next holder's marker.
    _marker: ExclusiveMarker,
    _slot: OwnedMutexGuard<()>,
}

/// Take exclusive access to `repo`: wait for any other exclusive holder, block new writers, and
/// drain in-flight ones (up to `DEFAULT_DRAIN_TIMEOUT`). Returns `LockTimeout` if the drain
/// deadline passes. Dropping the future before it resolves gives the repo back to writers.
pub async fn begin_exclusive(repo: &LocalRepository) -> Result<ExclusiveAccess, OxenError> {
    begin_exclusive_with_timeout(repo, DEFAULT_DRAIN_TIMEOUT).await
}

/// `begin_exclusive` with an explicit drain deadline.
pub(crate) async fn begin_exclusive_with_timeout(
    repo: &LocalRepository,
    drain_timeout: Duration,
) -> Result<ExclusiveAccess, OxenError> {
    let gate = gate_for(&repo.path);
    // At most one exclusive holder per repo at a time.
    let slot = gate.exclusive_slot.clone().lock_owned().await;
    // Block new writers, then wait for in-flight ones to finish.
    let marker = ExclusiveMarker::set(gate.clone());
    timeout(drain_timeout, drain(&gate))
        .await
        .map_err(|_| lock_timeout())?;
    Ok(ExclusiveAccess {
        _marker: marker,
        _slot: slot,
    })
}

/// Run `work` with exclusive access to `repo`, as from [`begin_exclusive`].
pub async fn with_repo_exclusive<T>(
    repo: &LocalRepository,
    work: impl Future<Output = Result<T, OxenError>>,
) -> Result<T, OxenError> {
    let _exclusive = begin_exclusive(repo).await?;
    work.await
}

/// The workspaces whose lock is taken, and how many callers wait for each, by workspace directory.
#[derive(Default)]
struct WorkspaceLocks {
    taken: HashSet<PathBuf>,
    waiting: HashMap<PathBuf, usize>,
}

/// The workspace locks, and what a waiter waits on until one is released, which holds no thread.
#[derive(Default)]
struct WorkspaceLockTable {
    locks: Mutex<WorkspaceLocks>,
    released: Notify,
}

static WORKSPACE_LOCKS: LazyLock<WorkspaceLockTable> = LazyLock::new(WorkspaceLockTable::default);

/// One workspace's lock, which this keeps until it drops.
#[must_use = "the workspace lock is released the moment this drops; bind it \
              (e.g. `let (guard, workspace) = lock_workspace(workspace).await?;`) for the whole \
              edit"]
#[derive(Debug)]
pub struct WorkspaceGuard {
    workspace_dir: PathBuf,
}

impl Drop for WorkspaceGuard {
    fn drop(&mut self) {
        let table = &*WORKSPACE_LOCKS;
        table.locks.lock().taken.remove(&self.workspace_dir);
        table.released.notify_waiters();
    }
}

/// `workspace` as it is on disk now, or `WorkspaceNotFound` when it is gone.
fn reload(workspace: &Workspace) -> Result<Workspace, OxenError> {
    repositories::workspaces::get_by_dir(&workspace.base_repo, workspace.dir())?
        .ok_or_else(|| OxenError::WorkspaceNotFound(workspace.id.clone().into()))
}

/// Fails with `WorkspaceNotEditable` for a workspace that holds a read-only index of its commit,
/// whose indexes answer queries on the files they were built from, so nothing may stage a change in
/// it or move it to another commit.
fn ensure_editable(workspace: &Workspace) -> Result<(), OxenError> {
    if workspace.is_editable {
        Ok(())
    } else {
        Err(OxenError::WorkspaceNotEditable(workspace.id.clone()))
    }
}

/// Wait for `workspace`'s lock and take it, without holding a thread while it waits, and without
/// loading the workspace again, for a delete that must not depend on its config. Dropping the
/// future before it resolves leaves the lock to the next waiter.
pub(crate) async fn take_workspace_lock(workspace: &Workspace) -> WorkspaceGuard {
    let workspace_dir = workspace.workspace_repo.path.clone();
    let table = &*WORKSPACE_LOCKS;
    let mut waiter = None;
    loop {
        // Registered before the check, so a release between the check and the await is not missed.
        let released = table.released.notified();
        tokio::pin!(released);
        released.as_mut().enable();
        {
            let mut locks = table.locks.lock();
            if locks.taken.insert(workspace_dir.clone()) {
                // `waiter` drops after `locks`, since its `Drop` takes this mutex.
                return WorkspaceGuard { workspace_dir };
            }
            if waiter.is_none() {
                locks.add_waiter(&workspace_dir);
                waiter = Some(AsyncWaiter(workspace_dir.clone()));
            }
        }
        released.await;
    }
}

/// A task counted as waiting for a workspace's lock, until this drops.
struct AsyncWaiter(PathBuf);

impl Drop for AsyncWaiter {
    fn drop(&mut self) {
        WORKSPACE_LOCKS.locks.lock().remove_waiter(&self.0);
    }
}

impl WorkspaceLocks {
    fn add_waiter(&mut self, workspace_dir: &Path) {
        *self.waiting.entry(workspace_dir.to_path_buf()).or_default() += 1;
    }

    fn remove_waiter(&mut self, workspace_dir: &Path) {
        if let Some(waiting) = self.waiting.get_mut(workspace_dir) {
            *waiting -= 1;
            if *waiting == 0 {
                self.waiting.remove(workspace_dir);
            }
        }
    }
}

/// Take `workspace`'s lock if nothing holds it, without waiting.
pub(crate) fn try_lock_workspace(workspace: &Workspace) -> Option<WorkspaceGuard> {
    let workspace_dir = workspace.workspace_repo.path.clone();
    // `then`, not `then_some`: a guard built when the lock is taken would drop here, and its `Drop`
    // takes this mutex, which parking_lot does not let a thread take twice.
    WORKSPACE_LOCKS
        .locks
        .lock()
        .taken
        .insert(workspace_dir.clone())
        .then(|| WorkspaceGuard { workspace_dir })
}

/// Resolve once a caller waits for `workspace`'s lock, for tests that hold the lock and need to
/// know an edit reached it. Panics when none does within 10 seconds.
#[cfg(test)]
pub(crate) async fn wait_for_lock_waiter(workspace: &Workspace) {
    wait_until("an edit should wait on the workspace's lock", || {
        WORKSPACE_LOCKS
            .locks
            .lock()
            .waiting
            .contains_key(&workspace.workspace_repo.path)
    })
    .await;
}

/// Wait for `workspace`'s lock and take it, holding no thread while it waits, and load the
/// workspace as it is once it has the lock, for the edit to work on. Fails with
/// `WorkspaceNotFound` when the workspace is gone by then, and with `WorkspaceNotEditable` for a
/// workspace that holds a read-only index of its commit. Dropping the future before it resolves
/// leaves the lock to the next waiter.
pub async fn lock_workspace(
    workspace: &Workspace,
) -> Result<(WorkspaceGuard, Workspace), OxenError> {
    let (guard, current) = lock_and_reload(workspace).await?;
    ensure_editable(&current)?;
    Ok((guard, current))
}

/// [`lock_workspace`] for an edit to a data frame's index alone, which also takes a workspace that
/// holds a read-only index of its commit.
async fn lock_and_reload(workspace: &Workspace) -> Result<(WorkspaceGuard, Workspace), OxenError> {
    let guard = take_workspace_lock(workspace).await;
    let workspace = workspace.clone();
    let current = tasks::spawn_blocking(move || reload(&workspace)).await??;
    Ok((guard, current))
}

/// Run `edit` while it has `workspace`'s lock. The edit runs as a task of its own, so it finishes, and
/// keeps the lock until it does, even when the caller stops waiting for it.
/// `edit` gets the workspace as loaded once the lock is taken, and the guard to pass to the
/// `_locked` functions it calls. Fails with `WorkspaceNotEditable`, running nothing, for a
/// workspace that holds a read-only index of its commit.
pub(crate) async fn with_workspace_lock<T, Fut>(
    workspace: &Workspace,
    edit: impl FnOnce(Workspace, Arc<WorkspaceGuard>) -> Fut + Send + 'static,
) -> Result<T, OxenError>
where
    Fut: Future<Output = Result<T, OxenError>> + Send + 'static,
    T: Send + 'static,
{
    let workspace = workspace.clone();
    tasks::spawn(async move {
        let (guard, workspace) = lock_workspace(&workspace).await?;
        let guard = Arc::new(guard);
        edit(workspace, Arc::clone(&guard)).await
    })
    .await?
}

/// [`with_workspace_lock`] for an edit to a data frame's index alone, which also runs on a
/// workspace that holds a read-only index of its commit.
pub(crate) async fn with_index_lock<T, Fut>(
    workspace: &Workspace,
    edit: impl FnOnce(Workspace, Arc<WorkspaceGuard>) -> Fut + Send + 'static,
) -> Result<T, OxenError>
where
    Fut: Future<Output = Result<T, OxenError>> + Send + 'static,
    T: Send + 'static,
{
    let workspace = workspace.clone();
    tasks::spawn(async move {
        let (guard, workspace) = lock_and_reload(&workspace).await?;
        let guard = Arc::new(guard);
        edit(workspace, Arc::clone(&guard)).await
    })
    .await?
}

/// What one of the keyed locks guards.
#[derive(Clone, PartialEq, Eq, Hash)]
enum LockKey {
    /// A branch, as its repository's path and its name.
    Branch(PathBuf, String),
    /// A repository's first commit, as the repository's path.
    FirstCommit(PathBuf),
    /// Finding or creating a commit's read-only workspace, as its repository's path and its id.
    ReadOnlyWorkspace(PathBuf, String),
}

/// The keyed locks. An entry stays while a holder or a waiter has its mutex.
static KEYED_LOCKS: LazyLock<Mutex<HashMap<LockKey, Arc<AsyncMutex<()>>>>> =
    LazyLock::new(Default::default);

/// Removes a key's entry from [`KEYED_LOCKS`] when it drops, if no holder or waiter has the
/// entry's mutex by then.
struct RemoveIfUnused(LockKey);

impl Drop for RemoveIfUnused {
    fn drop(&mut self) {
        let mut locks = KEYED_LOCKS.lock();
        if locks
            .get(&self.0)
            .is_some_and(|lock| Arc::strong_count(lock) == 1)
        {
            locks.remove(&self.0);
        }
    }
}

/// Wait for `key`'s lock and take it.
async fn lock_key(key: LockKey) -> KeyedLockGuard {
    // Declared before the wait, so a canceled wait releases the mutex before the entry is checked.
    let entry = RemoveIfUnused(key.clone());
    let lock = Arc::clone(KEYED_LOCKS.lock().entry(key).or_default());
    KeyedLockGuard {
        _lock: lock.lock_owned().await,
        _entry: entry,
    }
}

/// One of the keyed locks, which this keeps until it drops.
#[must_use = "the lock is released the moment this drops"]
pub struct KeyedLockGuard {
    // Dropped first, so the entry is checked once the lock is released.
    _lock: OwnedMutexGuard<()>,
    _entry: RemoveIfUnused,
}

/// Wait for `branch`'s lock in `repo` and take it, without holding a thread while it waits.
/// Dropping the future before it resolves leaves the lock to the next waiter.
pub(crate) async fn lock_branch(repo: &LocalRepository, branch: &str) -> KeyedLockGuard {
    lock_key(LockKey::Branch(repo.path.clone(), branch.to_string())).await
}

/// Wait for `repo`'s first-commit lock and take it, without holding a thread while it waits.
/// Dropping the future before it resolves leaves the lock to the next waiter.
pub(crate) async fn lock_first_commit(repo: &LocalRepository) -> KeyedLockGuard {
    lock_key(LockKey::FirstCommit(repo.path.clone())).await
}

/// Wait for the lock on finding or creating the read-only workspace of the commit `commit_id` in
/// `repo`, and take it, so a commit gets one however many callers ask for it at once.
pub(crate) async fn lock_read_only_workspace(
    repo: &LocalRepository,
    commit_id: &str,
) -> KeyedLockGuard {
    lock_key(LockKey::ReadOnlyWorkspace(
        repo.path.clone(),
        commit_id.to_string(),
    ))
    .await
}

/// `repo`'s first-commit lock while `repo` has no commit, or `None` once it has one. The caller
/// makes the first commit while it holds the guard. The check waits for the lock even when `repo`
/// has a commit, since a first upload publishes its commit before it creates the branch it
/// targets, and a caller that saw the commit early would not find that branch.
pub async fn lock_if_no_commit(
    repo: &LocalRepository,
) -> Result<Option<KeyedLockGuard>, OxenError> {
    let guard = lock_first_commit(repo).await;
    Ok(repositories::commits::head_commit_maybe_async(repo)
        .await?
        .is_none()
        .then_some(guard))
}

/// Run `write` on a blocking thread, with `repo` and `branch`, while it has `branch`'s lock in
/// `repo`. A write that has started finishes, and keeps the lock until it does, even when the
/// caller stops waiting for it, and one whose caller stops waiting before it has the lock never
/// runs.
pub(crate) async fn with_branch_lock<T: Send + 'static>(
    repo: &LocalRepository,
    branch: &str,
    write: impl FnOnce(&LocalRepository, &str) -> Result<T, OxenError> + Send + 'static,
) -> Result<T, OxenError> {
    let guard = lock_branch(repo, branch).await;
    let (repo, branch) = (repo.clone(), branch.to_string());
    tasks::spawn_blocking(move || {
        let _guard = guard;
        write(&repo, &branch)
    })
    .await?
}

/// [`with_workspace_lock`] for an edit that blocks, which runs on a blocking thread once the lock
/// is taken, with the workspace loaded on that thread. No thread is tied up while the edit waits
/// for the lock.
pub(crate) async fn with_workspace_lock_blocking<T>(
    workspace: &Workspace,
    edit: impl FnOnce(&Workspace, &Arc<WorkspaceGuard>) -> Result<T, OxenError> + Send + 'static,
) -> Result<T, OxenError>
where
    T: Send + 'static,
{
    with_index_lock_blocking(workspace, move |workspace, guard| {
        ensure_editable(workspace)?;
        edit(workspace, guard)
    })
    .await
}

/// [`with_index_lock`] for an edit that blocks, as [`with_workspace_lock_blocking`] runs one.
pub(crate) async fn with_index_lock_blocking<T>(
    workspace: &Workspace,
    edit: impl FnOnce(&Workspace, &Arc<WorkspaceGuard>) -> Result<T, OxenError> + Send + 'static,
) -> Result<T, OxenError>
where
    T: Send + 'static,
{
    let workspace = workspace.clone();
    tasks::spawn(async move {
        let guard = Arc::new(take_workspace_lock(&workspace).await);
        tasks::spawn_blocking(move || edit(&reload(&workspace)?, &guard)).await?
    })
    .await?
}

/// Resolve once `waiters` callers wait for `branch`'s lock in `repo`, for tests that hold the lock
/// and need to know their writes reached it. Panics when they do not within 10 seconds.
#[cfg(test)]
pub(crate) async fn wait_for_branch_lock_waiters(
    repo: &LocalRepository,
    branch: &str,
    waiters: usize,
) {
    let key = LockKey::Branch(repo.path.clone(), branch.to_string());
    // The registry's handle, the holder's, and one per waiter.
    wait_until("writes should wait on the branch's lock", || {
        KEYED_LOCKS.lock().get(&key).map_or(0, Arc::strong_count) >= 2 + waiters
    })
    .await;
}

/// Resolve once `waiters` callers wait for the lock on the read-only workspace of the commit
/// `commit_id` in `repo`, for tests that hold the lock. Panics when they do not within 10 seconds.
#[cfg(test)]
pub(crate) async fn wait_for_read_only_workspace_lock_waiters(
    repo: &LocalRepository,
    commit_id: &str,
    waiters: usize,
) {
    let key = LockKey::ReadOnlyWorkspace(repo.path.clone(), commit_id.to_string());
    // The registry's handle, the holder's, and one per waiter.
    wait_until(
        "callers should wait on the commit's read-only workspace lock",
        || KEYED_LOCKS.lock().get(&key).map_or(0, Arc::strong_count) >= 2 + waiters,
    )
    .await;
}

/// Resolve once `done` holds, checking every 2 ms. Panics with `what` when it does not within 10
/// seconds.
#[cfg(test)]
async fn wait_until(what: &str, done: impl Fn() -> bool) {
    use std::time::Instant;

    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// Resolve once `gate` has no in-flight writes. Registers for the drain wake before checking the
/// count so a guard drop between the check and the await isn't missed.
async fn drain(gate: &RepoGate) {
    loop {
        let notified = gate.drained.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if gate.state.lock().active_writes == 0 {
            return;
        }
        notified.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repositories::size::{self, SizeStatus};
    use crate::tasks;
    use crate::test;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn test_exclusive_access_and_branch_locks() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // A write is rejected with LockTimeout while an exclusive op holds the repo, and
            // allowed again once it releases.
            let (held_tx, held_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();

            let repo_excl = repo.clone();
            let handle = tasks::spawn(async move {
                with_repo_exclusive(&repo_excl, async move {
                    held_tx.send(()).expect("signal exclusive held");
                    release_rx.await.expect("await release");
                    Ok::<(), OxenError>(())
                })
                .await
            });

            held_rx.await.expect("exclusive should be held");
            assert!(
                matches!(begin_write(&repo), Err(OxenError::LockTimeout(_))),
                "a write must be rejected while the exclusive lock is held"
            );
            assert!(
                matches!(size::update_size(&repo), Err(OxenError::LockTimeout(_))),
                "a size recalculation must be rejected while the exclusive lock is held"
            );
            assert!(
                !size::repo_size_path(&repo).exists(),
                "a rejected size recalculation records nothing at all"
            );
            assert!(
                !matches!(size::get_size(&repo).status, SizeStatus::Done),
                "a repository whose recalculation was refused is not reported as sized"
            );

            release_tx.send(()).expect("release the exclusive op");
            handle.await.expect("join exclusive task")?;

            // The drain wait is bounded: a write that never drains yields LockTimeout.
            let guard = begin_write(&repo)?;
            let result = begin_exclusive_with_timeout(&repo, Duration::from_millis(5)).await;
            assert!(
                matches!(result, Err(OxenError::LockTimeout(_))),
                "an undrained write must time out the exclusive acquire"
            );
            // The timed-out acquire must clear the exclusive marker on its way out (via
            // ExclusiveMarker's Drop), leaving the repo writable again rather than wedged.
            drop(
                begin_write(&repo)
                    .expect("a drain timeout must leave the repo unwedged (marker cleared)"),
            );

            // An exclusive acquire waits for the in-flight write to drain, then proceeds.
            let repo_excl = repo.clone();
            let handle = tasks::spawn(async move {
                with_repo_exclusive(&repo_excl, async { Ok::<(), OxenError>(()) }).await
            });
            wait_until(
                "the exclusive acquire should be blocking new writers while it drains",
                || begin_write(&repo).is_err(),
            )
            .await;
            assert!(
                !handle.is_finished(),
                "exclusive proceeded before the write drained"
            );
            drop(guard);
            handle.await.expect("join exclusive task")?;

            // A write to a branch waits for that branch's lock, and not for another branch's.
            let main_guard = lock_branch(&repo, "main").await;
            drop(lock_branch(&repo, "other").await);
            let write = tasks::spawn({
                let repo = repo.clone();
                async move { with_branch_lock(&repo, "main", |_, _| Ok(())).await }
            });
            wait_for_branch_lock_waiters(&repo, "main", 1).await;
            assert!(
                !write.is_finished(),
                "a write to main waits for main's lock"
            );
            // A waiter that gives up leaves the lock to the others.
            let abandoned = tasks::spawn({
                let repo = repo.clone();
                async move { drop(lock_branch(&repo, "main").await) }
            });
            wait_for_branch_lock_waiters(&repo, "main", 2).await;
            abandoned.abort();
            assert!(
                abandoned.await.is_err_and(|err| err.is_cancelled()),
                "the second waiter should give up while main is locked"
            );
            drop(main_guard);
            write.await??;
            assert!(
                !KEYED_LOCKS
                    .lock()
                    .contains_key(&LockKey::Branch(repo.path.clone(), "main".to_string())),
                "the last user of a branch's lock, a canceled waiter included, leaves no entry"
            );
            Ok(())
        })
        .await
    }
}
