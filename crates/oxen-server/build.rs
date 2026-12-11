//! Sets `OXEN_GIT_COMMIT` to the git commit oxen-server is built from, for `GET /api/version` to
//! report, or to an empty string when the build cannot tell.

use std::fs;
use std::path::Path;
use std::process::Command;

fn main() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let commit = commit_from_package(manifest_dir)
        .or_else(|| commit_from_checkout(manifest_dir))
        .unwrap_or_default();
    if commit.is_empty() {
        println!("cargo:warning=no git commit found, so GET /api/version reports git_commit: null");
    }
    println!("cargo:rustc-env=OXEN_GIT_COMMIT={commit}");
}

/// The commit `cargo package` recorded, in a build of a packaged crate such as one from crates.io.
fn commit_from_package(manifest_dir: &Path) -> Option<String> {
    let path = manifest_dir.join(".cargo_vcs_info.json");
    let contents = fs::read_to_string(&path).ok()?;
    println!("cargo:rerun-if-changed={}", path.display());
    let info: serde_json::Value = serde_json::from_str(&contents).ok()?;
    info["git"]["sha1"].as_str().map(str::to_owned)
}

/// HEAD's commit, in a build from a checkout of the Oxen repository, including a worktree. Reruns
/// this script when HEAD switches branches or its branch gets a new commit.
fn commit_from_checkout(manifest_dir: &Path) -> Option<String> {
    // The crate sits at `crates/oxen-server` in the workspace.
    let root = manifest_dir.ancestors().nth(2)?;
    let output = git(
        root,
        &[
            "rev-parse",
            "--path-format=absolute",
            "--git-dir",
            "--git-common-dir",
            "HEAD",
            "--symbolic-full-name",
            "HEAD",
        ],
    )?;
    let mut lines = output.lines();
    let (git_dir, common_dir) = (Path::new(lines.next()?), Path::new(lines.next()?));
    let (commit, head_ref) = (lines.next()?, lines.next()?);
    // HEAD changes when it switches branches, and every ref lives in `reftable` in a reftable
    // repository.
    let mut watched = vec![git_dir.join("HEAD"), common_dir.join("reftable")];
    // A detached HEAD is `HEAD` here, with no branch to watch. A commit on the branch appends to
    // its reflog, which `git pack-refs` keeps, unlike the branch's own ref file. With reflogs
    // turned off the ref file is next, then `refs/heads` while the ref is packed, which also reruns
    // this script when any other branch moves.
    if head_ref != "HEAD" {
        let candidates = [
            common_dir.join("logs").join(head_ref),
            common_dir.join(head_ref),
            common_dir.join("refs/heads"),
        ];
        watched.extend(candidates.into_iter().find(|path| path.exists()));
    }
    // Cargo reruns this script on every build while a watched path is missing.
    for path in watched.iter().filter(|path| path.exists()) {
        println!("cargo:rerun-if-changed={}", path.display());
    }
    Some(commit.to_owned())
}

/// The trimmed output of git run in `root`, or `None` when git fails. Git looks for a repository
/// in `root` alone, so a crate vendored inside another repository reports no commit rather than
/// that repository's.
fn git(root: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .args(args)
        .current_dir(root)
        .env("GIT_CEILING_DIRECTORIES", root.parent()?)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8(output.stdout).ok()?.trim().to_owned())
}
