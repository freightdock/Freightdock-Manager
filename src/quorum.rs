//! Bringing a cluster back when a majority of its managers is lost for good (`freightdock-manager recover`), as
//! etcd's `--force-new-cluster`: on one manager that is left, stopped, the state its Raft folder holds becomes a new
//! one-manager Raft cluster with the same cluster id, CA and settings, so the workers keep trusting it. The old Raft
//! folder is kept beside it (`raft.lost-<time>`); the lost managers are recorded as removed, so they are never let
//! back in under their raft ids, and must be wiped and joined again. Run it on one manager only: two recovered
//! managers would be two clusters.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

#[derive(Debug)]
pub struct Recovered {
    pub cluster_id: Option<String>,
    /// The voters before, this manager among them.
    pub managers_before: Vec<u64>,
    /// The others, now recorded as removed.
    pub lost: Vec<u64>,
    /// The log index of the last entry recovered.
    pub applied: u64,
    /// Where the old Raft folder was moved.
    pub kept: PathBuf,
}

/// Stages the recovery in `data` (a stopped manager's data folder); the manager carries it out when it next starts.
pub fn recover(data: &Path) -> Result<Recovered> {
    if crate::backup::staged(data)?.is_some() {
        bail!("a restore or recovery is staged already in {}: start the manager to carry it out", data.display());
    }
    let id: u64 = std::fs::read_to_string(data.join("raft.id")).with_context(|| format!("{} holds no manager (no raft.id)", data.display()))?.trim().parse().context("raft.id")?;
    let raft = data.join("raft");
    let (mut state, before) = crate::raft::last_state(&raft).with_context(|| format!("reading {}", raft.display()))?;
    if state.cluster_id.is_none() {
        bail!("{} holds no cluster to recover", raft.display());
    }
    if !before.contains(&id) {
        bail!("this manager ({id}) was not a voter of the cluster (voters {before:?}): recover on one that was");
    }
    let lost: Vec<u64> = before.iter().copied().filter(|v| *v != id).collect();
    state.removed_managers.extend(&lost);
    let applied = state.applied;
    // The state first, then the folder moved: a crash in between leaves both, and the next start takes the state over
    // an empty folder; a second `recover` refuses, since one is staged.
    crate::ca::write_private(&data.join("restore.json"), &serde_json::to_vec(&state)?)?;
    let kept = data.join(format!("raft.lost-{}", crate::now_ms()));
    std::fs::rename(&raft, &kept).with_context(|| format!("moving {} aside", raft.display()))?;
    Ok(Recovered { cluster_id: state.cluster_id, managers_before: before, lost, applied, kept })
}
