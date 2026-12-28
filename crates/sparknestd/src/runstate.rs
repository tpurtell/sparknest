//! Did the previous run end cleanly, or did the host crash under it?
//! (ADR-026). A marker in the state directory records the kernel boot id
//! while the daemon runs and is set clean at orderly shutdown.
//!
//! - clean shutdown: nothing to worry about;
//! - daemon crashed but the host kept running: everything written reached
//!   the page cache, which survived; not dirty;
//! - the host went down while the daemon ran (boot id changed): anything
//!   not yet synced may be gone. This host is **dirty**.
//!
//! A host that is dirty, or sets its Raft state aside, stays so until its
//! recovery is done (ADR-111): the marker keeps [`Recovery`] and names no
//! boot, so a daemon that ends on the way recovers at its next start. An
//! older release takes such a marker for a host crash too.

use crate::recovery::Plan;
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Prior {
    /// No previous run in this state directory.
    Fresh,
    Clean,
    /// The daemon stopped abnormally but the host did not reboot.
    DaemonCrashed,
    /// The host rebooted while the daemon ran: unsynced writes may be lost.
    /// Also a recovery from that which ended before the Raft state was
    /// sound again.
    HostCrashed,
    /// A recovery ended after the Raft state was sound again, but before
    /// this host's objects were checked.
    Unchecked,
}

impl Prior {
    pub fn dirty(self) -> bool {
        self == Prior::HostCrashed
    }

    /// Whether the objects can be reconciled without the recovery's fsck.
    pub fn checked(self) -> bool {
        !matches!(self, Prior::HostCrashed | Prior::Unchecked)
    }
}

/// `boot_id` of the marker while a recovery is pending: no kernel's.
const PENDING: &str = "recovery pending";

/// Durable record that this host accepted a re-found proposal out of
/// `incarnation`. Wrapped in a struct so `serde_json` preserves `Some(None)`
/// (the original incarnation before any re-found) distinctly from `None`
/// (not fenced).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejoinFence {
    pub incarnation: Option<String>,
}

/// Parent-incarnation applied `(term, node_id, index)` bound strictly to one
/// active re-found `plan_id` so successive re-founds (`I0 -> I1 -> I2`) never
/// inherit a stale parent's seed position (#1433 / Review #5394).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanSeedApplied {
    pub plan_id: String,
    pub applied: (u64, u64, u64),
}

/// How far a recovery has come.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Recovery {
    /// Raft and metadata state may have been set aside: objects the
    /// metadata does not know are kept.
    set_aside: bool,
    /// The plan this host carries out: until its seed is installed here,
    /// and on the seed host until the group is founded.
    plan: Option<Plan>,
    /// The boot in which the Raft state was last known to be sound.
    raft_sound: Option<String>,
    /// Durable fence preventing rejoin back into `incarnation` without a
    /// confirmed live majority after accepting a re-found proposal (#1433).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fenced: Option<RejoinFence>,
    /// Parent-incarnation applied `(term, node_id, index)` bound to `plan_id`
    /// when known, used to reject stale `under_way` resumption (#1433).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seed_applied: Option<PlanSeedApplied>,
}

#[derive(Serialize, Deserialize)]
struct Marker {
    boot_id: String,
    clean: bool,
    /// The last re-found this host has reconciled its objects against.
    #[serde(default)]
    refound: Option<String>,
    #[serde(default)]
    recovery: Option<Recovery>,
}

pub struct RunState {
    path: PathBuf,
    boot_id: String,
    refound: Option<String>,
    recovery: Option<Recovery>,
}

fn read(state_dir: &Path) -> std::io::Result<Option<Marker>> {
    match std::fs::read(state_dir.join("run.json")) {
        Ok(b) => Ok(serde_json::from_slice(&b).ok()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Whether a pending recovery has set this host's metadata aside: having
/// none does not make this its first start.
pub fn metadata_set_aside(state_dir: &Path) -> std::io::Result<bool> {
    let pending = read(state_dir)?.and_then(|m| m.recovery);
    Ok(pending.is_some_and(|r| r.set_aside))
}

/// The kernel's id for this boot.
pub fn boot_id() -> String {
    std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

fn write_synced(path: &Path, m: &Marker) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(serde_json::to_string(m)?.as_bytes())?;
    f.sync_all()?;
    std::fs::rename(&tmp, path)?;
    if let Some(d) = path.parent() {
        std::fs::File::open(d)?.sync_all()?;
    }
    Ok(())
}

impl RunState {
    /// Read how the previous run ended and mark this one as running.
    pub fn begin(state_dir: &Path, boot_id: &str) -> std::io::Result<(RunState, Prior)> {
        let path = state_dir.join("run.json");
        let old = read(state_dir)?;
        let pending = old.as_ref().and_then(|m| m.recovery.as_ref());
        let prior = match &old {
            _ if pending.is_some_and(|r| r.raft_sound.as_deref() == Some(boot_id)) => {
                Prior::Unchecked
            }
            _ if pending.is_some() => Prior::HostCrashed,
            Some(m) if m.clean => Prior::Clean,
            Some(m) if m.boot_id == boot_id => Prior::DaemonCrashed,
            Some(_) => Prior::HostCrashed,
            // Builds before this marker synced every commit: not dirty.
            None if state_dir.join("raft.sqlite").exists() => Prior::DaemonCrashed,
            None => Prior::Fresh,
        };
        let (refound, recovery) = old.map_or((None, None), |m| (m.refound, m.recovery));
        let recovery = recovery.or_else(|| prior.dirty().then(Recovery::default));
        let rs = RunState {
            path,
            boot_id: boot_id.to_string(),
            refound,
            recovery,
        };
        rs.write(false)?;
        Ok((rs, prior))
    }

    fn write(&self, clean: bool) -> std::io::Result<()> {
        write_synced(
            &self.path,
            &Marker {
                boot_id: match self.recovery {
                    Some(_) => PENDING.into(),
                    None => self.boot_id.clone(),
                },
                clean: clean && self.recovery.is_none(),
                refound: self.refound.clone(),
                recovery: self.recovery.clone(),
            },
        )
    }

    /// The re-found this host last reconciled against.
    pub fn refound(&self) -> Option<&str> {
        self.refound.as_deref()
    }

    fn recovery(&mut self) -> &mut Recovery {
        self.recovery.get_or_insert_default()
    }

    /// This host is about to set its Raft state aside, to join a running
    /// cluster or to carry out `plan`.
    pub fn set_aside(&mut self, plan: Option<Plan>) -> std::io::Result<()> {
        let r = self.recovery();
        r.set_aside = true;
        r.plan = plan;
        r.raft_sound = None;
        self.write(false)
    }

    /// Durably record that this host accepted a re-found proposal out of
    /// `incarnation` BEFORE acknowledging `Propose`. Survives `ACCEPT_TTL`
    /// expiry and restarts until a confirmed live cluster or completed
    /// recovery clears it (#1433).
    pub fn fence_rejoin(&mut self, incarnation: Option<String>) -> std::io::Result<()> {
        self.recovery().fenced = Some(RejoinFence { incarnation });
        self.write(false)
    }

    /// The incarnation fenced against rejoin, if any.
    pub fn fenced_incarnation(&self) -> Option<&RejoinFence> {
        self.recovery.as_ref()?.fenced.as_ref()
    }

    /// Whether this host is durably fenced against rejoining `incarnation`
    /// without a confirmed live majority (#1433).
    pub fn is_rejoin_fenced(&self, incarnation: Option<&str>) -> bool {
        self.recovery
            .as_ref()
            .and_then(|r| r.fenced.as_ref())
            .is_some_and(|f| f.incarnation.as_deref() == incarnation)
    }

    /// Clear the durable rejoin fence once a confirmed live cluster (with a
    /// majority without this host) supersedes any aborted proposal.
    pub fn clear_rejoin_fence(&mut self) -> std::io::Result<()> {
        if let Some(r) = self.recovery.as_mut()
            && r.fenced.take().is_some()
        {
            self.write(false)?;
        }
        Ok(())
    }

    /// Record the parent-incarnation applied `(term, node_id, index)` bound to
    /// `plan_id` (#1433 / Review #5394).
    pub fn set_seed_applied(
        &mut self,
        plan_id: &str,
        applied: Option<(u64, u64, u64)>,
    ) -> std::io::Result<()> {
        self.recovery().seed_applied = applied.map(|applied| PlanSeedApplied {
            plan_id: plan_id.to_string(),
            applied,
        });
        self.write(false)
    }

    /// Parent-incarnation applied `(term, node_id, index)` recorded for exact
    /// `plan_id`, if any (#1433 / Review #5394).
    pub fn seed_applied_for(&self, plan_id: &str) -> Option<(u64, u64, u64)> {
        self.recovery
            .as_ref()?
            .seed_applied
            .as_ref()
            .filter(|s| s.plan_id == plan_id)
            .map(|s| s.applied)
    }

    pub fn was_set_aside(&self) -> bool {
        self.recovery.as_ref().is_some_and(|r| r.set_aside)
    }

    /// The plan this host still has something to do for.
    pub fn plan(&self) -> Option<&Plan> {
        self.recovery.as_ref()?.plan.as_ref()
    }

    /// This host's part of the plan is done.
    pub fn plan_done(&mut self) -> std::io::Result<()> {
        let r = self.recovery();
        r.plan = None;
        r.seed_applied = None;
        self.write(false)
    }

    /// The seed of the plan is installed; its host has yet to found the
    /// group (`founds`). There is no Raft state an earlier boot could have
    /// lost anything of.
    pub fn installed(&mut self, founds: bool) -> std::io::Result<()> {
        let sound = Some(self.boot_id.clone());
        let r = self.recovery();
        r.raft_sound = sound;
        r.plan.take_if(|_| !founds);
        self.write(false)
    }

    /// The Raft state on disk holds nothing an earlier boot may have lost:
    /// if only the daemon ends now, it can go on with it.
    pub fn raft_sound(&mut self) -> std::io::Result<()> {
        self.recovery().raft_sound = Some(self.boot_id.clone());
        self.write(false)
    }

    /// The recovery is done: the objects are reconciled with the metadata
    /// of re-found `id`.
    pub fn recovered(&mut self, id: Option<String>) -> std::io::Result<()> {
        self.refound = id;
        self.recovery = None;
        self.write(false)
    }

    /// Orderly shutdown: the next start is clean, unless a recovery is
    /// still pending.
    pub fn end_clean(&self) -> std::io::Result<()> {
        self.write(true)
    }

    /// Persist a pending dirty marker when shutdown fails to flush Raft state
    /// durably so the next start treats this host as dirty (`Prior::HostCrashed`)
    /// even on the same kernel boot (#1433 / Review #5394).
    pub fn mark_dirty(&mut self) -> std::io::Result<()> {
        self.recovery().raft_sound = None;
        self.write(false)
    }

    /// Wrap this `RunState` in a shared handle suitable for [`crate::recovery::Hello::register`].
    pub fn shared(self) -> std::sync::Arc<parking_lot::Mutex<Self>> {
        std::sync::Arc::new(parking_lot::Mutex::new(self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_previous_runs() {
        let d = tempfile::tempdir().unwrap();
        let (rs, p) = RunState::begin(d.path(), "boot-a").unwrap();
        assert_eq!(p, Prior::Fresh);
        drop(rs);
        // Killed, same boot.
        let (rs, p) = RunState::begin(d.path(), "boot-a").unwrap();
        assert_eq!(p, Prior::DaemonCrashed);
        rs.end_clean().unwrap();
        let (rs, p) = RunState::begin(d.path(), "boot-b").unwrap();
        assert_eq!(p, Prior::Clean, "a clean stop survives a reboot");
        drop(rs);
        // Running when the host went down.
        let (_, p) = RunState::begin(d.path(), "boot-c").unwrap();
        assert!(p.dirty());
    }

    /// What 0.10.3 reads: the first three fields of the marker.
    fn as_0_10_3(dir: &Path, boot: &str) -> Prior {
        let b = std::fs::read(dir.join("run.json")).unwrap();
        let m: serde_json::Value = serde_json::from_slice(&b).unwrap();
        match (m["clean"].as_bool().unwrap(), m["boot_id"].as_str()) {
            (true, _) => Prior::Clean,
            (false, Some(b)) if b == boot => Prior::DaemonCrashed,
            _ => Prior::HostCrashed,
        }
    }

    #[test]
    fn a_recovery_stays_pending_until_it_is_done() {
        let d = tempfile::tempdir().unwrap();
        let begin = |boot| RunState::begin(d.path(), boot).unwrap();
        begin("boot-a");
        for _ in 0..2 {
            assert_eq!(begin("boot-b").1, Prior::HostCrashed);
            assert_eq!(as_0_10_3(d.path(), "boot-b"), Prior::HostCrashed);
        }
        // A clean stop on the way does not end it.
        begin("boot-b").0.end_clean().unwrap();
        assert_eq!(as_0_10_3(d.path(), "boot-b"), Prior::HostCrashed);
        let (mut rs, p) = begin("boot-b");
        assert_eq!(p, Prior::HostCrashed);
        assert!(!metadata_set_aside(d.path()).unwrap());
        let plan = Plan {
            id: "p".into(),
            coordinator: 1,
            seed: 2,
            participants: vec![1, 2],
        };
        rs.set_aside(Some(plan.clone())).unwrap();
        assert!(metadata_set_aside(d.path()).unwrap());
        rs.installed(true).unwrap();
        let (mut rs, p) = begin("boot-b");
        assert_eq!(p, Prior::Unchecked);
        assert!(!p.checked() && rs.was_set_aside());
        assert_eq!(rs.plan(), Some(&plan));
        assert_eq!(as_0_10_3(d.path(), "boot-b"), Prior::HostCrashed);
        rs.plan_done().unwrap();
        // The power fails again: the Raft state may have lost its end.
        let (mut rs, p) = begin("boot-c");
        assert_eq!(p, Prior::HostCrashed);
        assert!(rs.was_set_aside() && rs.plan().is_none());
        rs.recovered(Some("p".into())).unwrap();
        assert_eq!(rs.refound(), Some("p"));
        assert_eq!(as_0_10_3(d.path(), "boot-c"), Prior::DaemonCrashed);
        assert_eq!(begin("boot-c").1, Prior::DaemonCrashed);
        begin("boot-c").0.end_clean().unwrap();
        assert_eq!(begin("boot-d").1, Prior::Clean);
    }

    #[test]
    fn rejoin_fence_persists_across_restarts_for_both_none_and_some_incarnation() {
        let d = tempfile::tempdir().unwrap();
        let (mut rs, _) = RunState::begin(d.path(), "boot-a").unwrap();
        assert!(!rs.is_rejoin_fenced(None));
        rs.fence_rejoin(None).unwrap();
        assert!(rs.is_rejoin_fenced(None));
        assert!(!rs.is_rejoin_fenced(Some("inc-1")));
        assert_eq!(as_0_10_3(d.path(), "boot-a"), Prior::HostCrashed);

        // Survives restart on same or new boot.
        let (mut rs, p) = RunState::begin(d.path(), "boot-b").unwrap();
        assert_eq!(p, Prior::HostCrashed);
        assert!(rs.is_rejoin_fenced(None));
        assert!(!rs.is_rejoin_fenced(Some("inc-1")));

        // Named incarnation also round-trips cleanly.
        rs.fence_rejoin(Some("inc-1".into())).unwrap();
        let (mut rs, _) = RunState::begin(d.path(), "boot-b").unwrap();
        assert!(rs.is_rejoin_fenced(Some("inc-1")));
        assert!(!rs.is_rejoin_fenced(None));

        rs.clear_rejoin_fence().unwrap();
        let (rs, _) = RunState::begin(d.path(), "boot-b").unwrap();
        assert!(!rs.is_rejoin_fenced(Some("inc-1")));
    }

    #[test]
    fn mark_dirty_retains_dirty_on_same_boot_and_seed_applied_binds_to_plan_id() {
        let d = tempfile::tempdir().unwrap();
        let (mut rs, _) = RunState::begin(d.path(), "boot-a").unwrap();
        rs.mark_dirty().unwrap();
        assert_eq!(as_0_10_3(d.path(), "boot-a"), Prior::HostCrashed);
        // Same boot AND reboot both report HostCrashed (dirty) until recovered.
        let (mut rs, p_same) = RunState::begin(d.path(), "boot-a").unwrap();
        assert_eq!(p_same, Prior::HostCrashed);
        let (_, p_reboot) = RunState::begin(d.path(), "boot-b").unwrap();
        assert_eq!(p_reboot, Prior::HostCrashed);

        // PlanSeedApplied only matches its exact plan_id and clears on plan_done.
        rs.set_seed_applied("plan-1-", Some((1, 1, 100))).unwrap();
        assert_eq!(rs.seed_applied_for("plan-1-"), Some((1, 1, 100)));
        assert_eq!(rs.seed_applied_for("plan-2-plan-1"), None);
        let (mut rs, _) = RunState::begin(d.path(), "boot-b").unwrap();
        assert_eq!(rs.seed_applied_for("plan-1-"), Some((1, 1, 100)));
        assert_eq!(rs.seed_applied_for("plan-2-plan-1"), None);
        rs.plan_done().unwrap();
        assert_eq!(rs.seed_applied_for("plan-1-"), None);
    }
}
