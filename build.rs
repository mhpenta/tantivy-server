//! Record build information for the server.
use std::{env, path::Path, process::Command};

fn main() {
    // Release builds made from a source archive can supply the commit explicitly.
    println!("cargo:rerun-if-env-changed=TANTIVY_SERVER_GIT_REVISION");
    let revision = env::var("TANTIVY_SERVER_GIT_REVISION")
        .ok()
        .or_else(git_revision)
        .filter(|sha| matches!(sha.len(), 40 | 64) && sha.bytes().all(|b| b.is_ascii_hexdigit()))
        .unwrap_or_else(|| "unknown".into());
    println!("cargo:rustc-env=TANTIVY_SERVER_GIT_REVISION={revision}");
}

fn git_revision() -> Option<String> {
    // Avoid picking up an unrelated parent repository when building a tarball.
    if !Path::new(".git").exists() {
        return None;
    }
    // A checkout changes HEAD. A commit on a branch changes its ref instead.
    // Let Git resolve the paths so linked worktrees work as well.
    watch_git_path("HEAD");
    if let Some(branch) = git(&["symbolic-ref", "-q", "HEAD"]) {
        watch_git_path(&branch);
        if let Some(packed) = git(&["rev-parse", "--git-path", "packed-refs"]) {
            if Path::new(&packed).exists() {
                println!("cargo:rerun-if-changed={packed}");
            }
        }
    }
    git(&["rev-parse", "--verify", "HEAD"])
}

fn watch_git_path(name: &str) {
    if let Some(path) = git(&["rev-parse", "--git-path", name]) {
        // A packed branch gets a new loose ref on its next commit.
        if let Some(existing) = Path::new(&path).ancestors().find(|p| p.exists()) {
            println!("cargo:rerun-if-changed={}", existing.display());
        }
    }
}

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}
