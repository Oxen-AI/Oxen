//! Keeps a rebase of a workspace and the operations that stage changes in it from interleaving.
//!
//! A rebase moves the workspace's base commit after checking the staged entries against the
//! branch. An operation that stages a change reads the base commit and then writes the staged db,
//! so one that lands inside the rebase would stage a path the check never saw, or stage content it
//! read from the base the rebase moved off. Each workspace has a gate that the rebase holds alone
//! from its read of the staged entries until the base has moved:
//!
//! - An operation that is synchronous end to end runs in [`with_base_held`], sharing the gate for
//!   its whole length, so it lands wholly before the rebase's read or wholly after the move.
//! - An operation that waits on IO between reading the base and staging takes a [`StagingBase`]
//!   when it reads the base and writes the staged db in [`StagingBase::stage`]. It holds the gate
//!   only for those two steps, so an upload never holds up a rebase, and its write is refused
//!   with `WorkspaceBaseMoved` when a rebase moved the base in between.
//!
//! Lock order: a rebase takes the workspace's commit lock, then the branch's, then this gate. An
//! operation that shares the gate takes the staged db's and a data frame index's locks inside it,
//! and never a commit lock. Nothing that holds the gate takes it again: it is taken only by the
//! functions that say so in their doc comments, none of which calls another, and a debug build
//! panics on a second acquisition by the same thread, since a waiting rebase would make the
//! second one wait on the first forever.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Mutex as StdMutex, PoisonError};

use parking_lot::RwLock;

use crate::error::OxenError;
use crate::model::Workspace;
use crate::repositories;

/// A workspace's gate. The lock holds the number of rebases that have moved the base commit while
/// the gate has been in the registry.
type Gate = RwLock<u64>;

// Keyed by the workspace repo path. In-process, and an entry is dropped once no operation holds a
// handle on it.
static GATES: LazyLock<StdMutex<HashMap<PathBuf, Arc<Gate>>>> = LazyLock::new(Default::default);

/// A handle on a workspace's gate, which keeps the gate in the registry.
struct GateHandle {
    /// `None` only once dropping the handle has given it up.
    gate: Option<Arc<Gate>>,
    key: PathBuf,
}

impl GateHandle {
    fn of(workspace: &Workspace) -> Self {
        let key = workspace.workspace_repo.path.clone();
        // Poisoning only means a holder panicked; the map of Arc handles is still sound.
        let mut gates = GATES.lock().unwrap_or_else(PoisonError::into_inner);
        let gate = Arc::clone(gates.entry(key.clone()).or_default());
        Self {
            gate: Some(gate),
            key,
        }
    }

    fn gate(&self) -> &Gate {
        self.gate
            .as_deref()
            .expect("a handle's gate is given up only when the handle is dropped")
    }
}

impl Drop for GateHandle {
    fn drop(&mut self) {
        let own = self.gate.take();
        let mut gates = GATES.lock().unwrap_or_else(PoisonError::into_inner);
        // Given up under the registry's lock, so of two handles dropped together the later one
        // finds only the registry's left.
        drop(own);
        // Only the registry's handle is left, so no operation holds or waits on the gate, and
        // none is between reading the base and staging.
        if gates
            .get(&self.key)
            .is_some_and(|gate| Arc::strong_count(gate) == 1)
        {
            gates.remove(&self.key);
        }
    }
}

/// Marks this thread as holding a gate until dropped. A debug build panics when a thread that
/// holds one takes another.
struct Held;

#[cfg(debug_assertions)]
thread_local! {
    static HOLDS_GATE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl Held {
    fn mark() -> Self {
        #[cfg(debug_assertions)]
        assert!(
            !HOLDS_GATE.replace(true),
            "a thread holding a workspace's base gate must not take one again"
        );
        Self
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        #[cfg(debug_assertions)]
        HOLDS_GATE.set(false);
    }
}

/// `workspace` on the base commit its config names now, which a commit or a rebase may have moved
/// since `workspace` was loaded. Call it holding the gate.
fn on_current_base(workspace: &Workspace) -> Result<Workspace, OxenError> {
    let commit_id = repositories::workspaces::read_config(&workspace.dir())?
        .ok_or_else(|| OxenError::WorkspaceNotFound(workspace.id.as_str().into()))?
        .workspace_commit_id;
    if commit_id == workspace.commit.id {
        return Ok(workspace.clone());
    }
    let commit = repositories::commits::get_by_id(&workspace.base_repo, &commit_id)?
        .ok_or_else(|| OxenError::commit_id_does_not_exist(&commit_id))?;
    Ok(Workspace {
        commit,
        ..workspace.clone()
    })
}

/// Runs `operation`, which stages a change in `workspace`, on the workspace as its base commit
/// stands now, with no rebase of the workspace under way. Shares the gate with other operations
/// for as long as `operation` runs, so `operation` must not wait on IO that can take long, and
/// must not call anything that takes the gate.
pub(crate) fn with_base_held<T>(
    workspace: &Workspace,
    operation: impl FnOnce(&Workspace) -> Result<T, OxenError>,
) -> Result<T, OxenError> {
    let handle = GateHandle::of(workspace);
    let _held = Held::mark();
    let _shared = handle.gate().read();
    let workspace = on_current_base(workspace)?;

    #[cfg(test)]
    super::commit::tests::pause_at(
        super::commit::tests::PausePoint::BaseHeld,
        &workspace.workspace_repo.path,
    );

    operation(&workspace)
}

/// Runs `rebase` with no operation staging a change in `workspace`: each one finished before
/// `rebase` starts, starts after it returns, or has its write refused. `rebase` sets its argument
/// before it moves the workspace's base commit. Takes the gate alone.
pub(crate) fn with_staging_held<T>(
    workspace: &Workspace,
    rebase: impl FnOnce(&mut bool) -> T,
) -> T {
    let handle = GateHandle::of(workspace);
    let _held = Held::mark();
    let mut rebases = handle.gate().write();
    let mut base_moves = false;
    let result = rebase(&mut base_moves);
    if base_moves {
        *rebases += 1;
    }
    result
}

/// The base commit an operation read to decide what to stage in a workspace, for an operation
/// that waits on IO between that read and its write to the staged db.
#[derive(Clone)]
pub struct StagingBase(Arc<StagingBaseInner>);

struct StagingBaseInner {
    workspace: Workspace,
    rebases: u64,
    handle: GateHandle,
}

impl StagingBase {
    /// The base commit of `workspace` as it stands now. Blocks while it reads the workspace's
    /// config. Takes the gate.
    pub(crate) fn read(workspace: &Workspace) -> Result<Self, OxenError> {
        let handle = GateHandle::of(workspace);
        let (workspace, rebases) = {
            let _held = Held::mark();
            let rebases = handle.gate().read();
            (on_current_base(workspace)?, *rebases)
        };

        #[cfg(test)]
        super::commit::tests::pause_at(
            super::commit::tests::PausePoint::AfterBaseRead,
            &workspace.workspace_repo.path,
        );

        Ok(Self(Arc::new(StagingBaseInner {
            workspace,
            rebases,
            handle,
        })))
    }

    /// The workspace on the base commit this was read at, which the operation reads from.
    pub(crate) fn workspace(&self) -> &Workspace {
        &self.0.workspace
    }

    /// Runs `write`, which writes what the operation decided to the staged db, unless a rebase
    /// has moved the workspace's base commit since this was read, which fails with
    /// `WorkspaceBaseMoved`. Shares the gate for as long as `write` runs, so `write` must not
    /// call anything that takes the gate.
    pub(crate) fn stage<T>(
        &self,
        write: impl FnOnce() -> Result<T, OxenError>,
    ) -> Result<T, OxenError> {
        let _held = Held::mark();
        let rebases = self.0.handle.gate().read();
        if *rebases != self.0.rebases {
            return Err(OxenError::WorkspaceBaseMoved(self.0.workspace.id.clone()));
        }
        write()
    }
}

/// Runs `operation`, which reads the base through a [`StagingBase`], again from the start when
/// a rebase moves the base under it, so it lands as an operation that started after the rebase.
/// Gives up with `WorkspaceBaseMoved` when a rebase overtakes its third attempt.
pub(crate) async fn retry_if_base_moved<T, F>(
    mut operation: impl FnMut() -> F,
) -> Result<T, OxenError>
where
    F: Future<Output = Result<T, OxenError>>,
{
    let mut attempts_left = 2;
    loop {
        match operation().await {
            Err(OxenError::WorkspaceBaseMoved(_)) if attempts_left > 0 => attempts_left -= 1,
            result => return result,
        }
    }
}

/// The number of handles on the gate of `workspace`: the registry's, and one for each operation
/// holding it, waiting on it, or between reading the base and staging.
#[cfg(test)]
pub(crate) fn gate_handles(workspace: &Workspace) -> usize {
    GATES
        .lock()
        .expect("no test should panic while holding the gate registry")
        .get(&workspace.workspace_repo.path)
        .map_or(0, Arc::strong_count)
}
