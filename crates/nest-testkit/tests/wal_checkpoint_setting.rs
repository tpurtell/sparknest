//! End-to-end cluster integration tests for ADR-123 / #1599:
//! - Default voter SQLite WAL checkpoint interval is 30 s (`wal-checkpoint-secs`),
//!   exposed over `/v1/settings` with inclusive bounds `1..=3600 s`.
//! - Live cluster setting updates and resets propagate with zero restart to
//!   BOTH `raft.sqlite` and `meta.sqlite` checkpointers on all voters while
//!   leaving non-voting learners untouched (`raft.sqlite` paused in `MemLog`,
//!   `meta.sqlite` on `LEARNER_WAL_THRESHOLD = 64 MiB`).
//! - Voter active-WAL size backstop still checkpoints promptly during a heavy
//!   metadata burst under a long (300 s) interval.
//! - Non-default `wal-checkpoint-secs` persists across voter restart, applies
//!   immediately upon learner -> voter promotion, and propagates across full
//!   snapshot catch-up.
//! - Durability under long intervals (`3600 s`, zero background checkpoints):
//!   - App `fsync` + `sync_metadata` survives an all-host dirty power cut.
//!   - `copy n1 -> n2` + `evict_generation` on `n1` survives an all-host power
//!     cut with zero data loss and clean fsck.
//!   - `import --move` survives an all-host power cut with zero data loss and
//!     clean fsck.
//!   - Voter orderly shutdown syncs `meta.sqlite` before `raft.sqlite` prior to
//!     writing the clean-shutdown marker and survives a post-stop reboot.

use nest_data::fsck::{FsckOptions, Orphans};
use nest_data::vfs::oflags;
use nest_meta::Command;
use nest_place::import::{ImportOptions, SealMode};
use nest_place::spec::Selector;
use nest_raft::storage_hook::{DbKind, EventKind, FsyncKind, HookEvent, HookGuard};
use nest_store::ObjectKey;
use nest_store::storage_hook::{StoreEventKind, StoreHookGuard, parse_object_name};
use nest_testkit::TestCluster;
use nest_types::{FileId, GenState, Generation, NestError, NodeId, Setting};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

async fn api_call(socket: &Path, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::UnixStream::connect(socket).await.unwrap();
    let payload = body
        .map(|b| serde_json::to_vec(b).unwrap())
        .unwrap_or_default();
    let req = if body.is_some() {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            payload.len()
        )
    } else {
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
    };
    let all = [req.as_bytes(), &payload].concat();
    s.write_all(&all).await.unwrap();
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8(raw).unwrap();
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    let status: u16 = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let json: Value = serde_json::from_str(body).unwrap();
    (status, json)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn wal_checkpoint_setting_api_live_propagation_backstop_and_learner_isolation() {
    let mut c = TestCluster::start(3).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;
    c.add_offgrid_at(4).await;
    c.eventually(
        "learner serving in learner mode",
        Duration::from_secs(10),
        |c| {
            c.node(4).data.caught_up()
                && c.node(4).data.lease_valid()
                && c.node(4).meta.is_learner_durability()
        },
    )
    .await;

    let sock = c.node_config(1).api_socket();

    // 1. Default is 30 s across API and all voters' raft + meta checkpointers.
    let (status, resp) = api_call(&sock, "GET", "/v1/settings", None).await;
    assert_eq!(status, 200, "{resp}");
    let row = resp["settings"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == Setting::WalCheckpointSecs.name())
        .expect("wal-checkpoint-secs listed in /v1/settings");
    assert_eq!(row["value"], 30);
    assert_eq!(row["default"], 30);
    assert_eq!(row["set"], false);
    assert_eq!(row["unit"], "s");
    assert_eq!(row["min"], 1);
    assert_eq!(row["max"], 3600);

    for id in 1..=3 {
        assert_eq!(
            c.node(id).meta.voter_checkpoint_interval(),
            Duration::from_secs(30)
        );
        assert_eq!(
            c.node(id).meta.checkpointer_intervals(),
            (Some(Duration::from_secs(30)), Some(Duration::from_secs(30)))
        );
    }

    // 2. Out-of-bounds and wrong-type values fail with HTTP 400.
    for bad in [
        json!({ "value": 0 }),
        json!({ "value": 3601 }),
        json!({ "value": "30s" }),
    ] {
        let (st, err) =
            api_call(&sock, "PUT", "/v1/settings/wal-checkpoint-secs", Some(&bad)).await;
        assert_eq!(st, 400, "expected 400 for {bad}, got {st}: {err}");
    }

    // 3. Setting wal-checkpoint-secs = 1 propagates live to all voters (both
    //    raft.sqlite and meta.sqlite) without restarting or disturbing learner 4.
    let learner_hook = HookGuard::register(c.state_dir(4));
    let (st, put_resp) = api_call(
        &sock,
        "PUT",
        "/v1/settings/wal-checkpoint-secs",
        Some(&json!({ "value": 1 })),
    )
    .await;
    assert_eq!(st, 200, "{put_resp}");
    assert_eq!(put_resp["value"], 1);

    c.eventually(
        "all voters updated to 1 s live",
        Duration::from_secs(5),
        |c| {
            (1..=3).all(|id| {
                c.node(id).meta.voter_checkpoint_interval() == Duration::from_secs(1)
                    && c.node(id).meta.checkpointer_intervals()
                        == (Some(Duration::from_secs(1)), Some(Duration::from_secs(1)))
            })
        },
    )
    .await;

    // Voter 2 actually checkpoints at the 1 s cadence on new writes, while
    // learner 4 stays in learner durability mode with 0 raft disk writes / 0 fsyncs.
    let voter_hook = HookGuard::register(c.state_dir(2));
    let leader = c.wait_leader().await;
    for i in 0..5u64 {
        c.node(leader)
            .meta
            .propose(Command::SetSetting {
                name: format!("live-1s-{i}"),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    c.converge().await;
    c.eventually(
        "voter 2 checkpoints both dbs under 1 s setting",
        Duration::from_secs(4),
        |_| {
            let st = voter_hook.stats();
            st.checkpoint_fsyncs >= 2 && st.raft_fsyncs >= 1 && st.meta_fsyncs >= 1
        },
    )
    .await;
    assert!(c.node(4).meta.is_learner_durability());
    assert_eq!(learner_hook.stats().raft_disk_writes, 0);
    assert_eq!(learner_hook.stats().total_fsyncs(), 0);

    // 4. Lengthening to 300 s live suppresses periodic checkpoints on voters,
    //    while the voter active-WAL size backstop still triggers on a burst.
    let (st, put_resp) = api_call(
        &sock,
        "PUT",
        "/v1/settings/wal-checkpoint-secs",
        Some(&json!({ "value": 300 })),
    )
    .await;
    assert_eq!(st, 200, "{put_resp}");
    c.eventually(
        "all voters updated to 300 s live",
        Duration::from_secs(5),
        |c| {
            (1..=3).all(|id| {
                c.node(id).meta.checkpointer_intervals()
                    == (
                        Some(Duration::from_secs(300)),
                        Some(Duration::from_secs(300)),
                    )
            })
        },
    )
    .await;
    voter_hook.reset_stats();
    c.node(leader)
        .meta
        .propose(Command::SetSetting {
            name: "quiet-under-300s".into(),
            value: Some(1),
        })
        .await
        .unwrap();
    c.converge().await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(
        voter_hook.stats().checkpoint_fsyncs,
        0,
        "300 s interval must defer periodic checkpoints on small writes: {:?}",
        voter_hook.stats()
    );

    // Lower voter 2's backstop to 64 KiB and burst metadata -> backstop fires
    // promptly despite the 300 s periodic interval!
    c.node(2).meta.set_voter_wal_backstop(64 << 10);
    for i in 0..80u64 {
        c.node(leader)
            .meta
            .propose(Command::SetSetting {
                name: format!("burst-{i}-{}", "x".repeat(512)),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    c.converge().await;
    c.eventually(
        "voter 2 active-WAL backstop fires under 300 s interval",
        Duration::from_secs(5),
        |_| voter_hook.stats().checkpoint_fsyncs >= 1,
    )
    .await;

    // 5. Reset via DELETE /v1/settings/wal-checkpoint-secs restores 30 s live.
    let (st, del_resp) = api_call(&sock, "DELETE", "/v1/settings/wal-checkpoint-secs", None).await;
    assert_eq!(st, 200, "{del_resp}");
    assert_eq!(del_resp["value"], 30);
    c.eventually(
        "all voters reset back to 30 s live",
        Duration::from_secs(5),
        |c| {
            (1..=3).all(|id| {
                c.node(id).meta.voter_checkpoint_interval() == Duration::from_secs(30)
                    && c.node(id).meta.checkpointer_intervals()
                        == (Some(Duration::from_secs(30)), Some(Duration::from_secs(30)))
            })
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn wal_checkpoint_setting_persists_across_restart_promotion_and_snapshot() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.snapshot_every = 20;
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;
    c.add_offgrid_at(4).await;
    c.eventually(
        "learner serving in learner mode",
        Duration::from_secs(10),
        |c| c.node(4).data.caught_up() && c.node(4).meta.is_learner_durability(),
    )
    .await;

    // 1. Set wal-checkpoint-secs = 180 via API while learner 4 is in learner mode.
    let sock = c.node_config(1).api_socket();
    let (st, resp) = api_call(
        &sock,
        "PUT",
        "/v1/settings/wal-checkpoint-secs",
        Some(&json!({ "value": 180 })),
    )
    .await;
    assert_eq!(st, 200, "{resp}");
    c.converge().await;

    // Learner 4 stays in learner mode, yet already records 180 s for promotion.
    assert!(c.node(4).meta.is_learner_durability());
    assert_eq!(
        c.node(4).meta.checkpointer_intervals(),
        (
            Some(Duration::from_secs(180)),
            Some(Duration::from_secs(180))
        )
    );

    // 2. Promote learner 4 to voter -> immediately runs with 180 s on both DBs.
    let leader = c.wait_leader().await;
    let addr4 = c.node_config(4).node.listen.to_string();
    c.node(leader)
        .meta
        .set_role(NodeId(4), addr4)
        .await
        .unwrap();
    c.eventually(
        "node 4 promoted with 180 s interval",
        Duration::from_secs(10),
        |c| {
            !c.node(4).meta.is_learner_durability()
                && c.node(4).meta.voter_checkpoint_interval() == Duration::from_secs(180)
                && c.node(4).meta.checkpointer_intervals()
                    == (
                        Some(Duration::from_secs(180)),
                        Some(Duration::from_secs(180)),
                    )
        },
    )
    .await;

    // 3. Restart a voter -> picks up persisted 180 s from meta.sqlite at startup.
    let restart_voter = (1..=3).find(|&id| id != leader).unwrap();
    c.stop(restart_voter).await;
    c.restart(restart_voter).await;
    c.eventually("restarted voter serving", Duration::from_secs(15), |c| {
        c.node(restart_voter).data.caught_up() && c.node(restart_voter).data.lease_valid()
    })
    .await;
    assert_eq!(
        c.node(restart_voter).meta.voter_checkpoint_interval(),
        Duration::from_secs(180)
    );
    assert_eq!(
        c.node(restart_voter).meta.checkpointer_intervals(),
        (
            Some(Duration::from_secs(180)),
            Some(Duration::from_secs(180))
        )
    );

    // 4. Snapshot catch-up: partition one voter, update setting to 240 s, compact
    //    past the partitioned voter's log, heal, and verify snapshot install
    //    propagates 240 s to BOTH raft.sqlite and meta.sqlite checkpointers.
    let leader = c.wait_leader().await;
    let lagging = (1..=4).find(|&id| id != leader).unwrap();
    let others: Vec<u64> = (1..=4).filter(|&id| id != lagging).collect();
    c.partition(&[lagging], &others);

    let leader_sock = c.node_config(leader).api_socket();
    // With 3 of 4 voters reachable, require_every_host_upgraded on HTTP PUT
    // would refuse (lagging host does not answer -> 409); propose directly
    // through Raft just as a live change committed before the peer fell behind.
    let (st, _) = api_call(
        &leader_sock,
        "PUT",
        "/v1/settings/wal-checkpoint-secs",
        Some(&json!({ "value": 240 })),
    )
    .await;
    assert_eq!(
        st, 409,
        "HTTP PUT must still enforce ADR-056 all-hosts-reachable upgrade check"
    );

    c.node(leader)
        .meta
        .propose(Command::SetSetting {
            name: Setting::WalCheckpointSecs.name().into(),
            value: Some(240),
        })
        .await
        .unwrap();
    for i in 0..30u64 {
        c.node(leader)
            .meta
            .propose(Command::SetSetting {
                name: format!("snap-pad-{i}"),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    c.node(leader).meta.compact_now().await.unwrap();
    assert_eq!(
        c.node(lagging).meta.voter_checkpoint_interval(),
        Duration::from_secs(180),
        "partitioned voter still has old 180 s before healing"
    );

    // Heal partition -> leader installs snapshot -> lagging voter updates to 240 s.
    c.heal();
    let target = c.node(leader).meta.applied_index();
    c.eventually(
        "lagging voter caught up via snapshot and adopted 240 s",
        Duration::from_secs(15),
        |c| {
            c.node(lagging).meta.applied_index() >= target
                && c.node(lagging).meta.voter_checkpoint_interval() == Duration::from_secs(240)
                && c.node(lagging).meta.checkpointer_intervals()
                    == (
                        Some(Duration::from_secs(240)),
                        Some(Duration::from_secs(240)),
                    )
        },
    )
    .await;
}

async fn write_stable_file(c: &TestCluster, node: u64, name: &str, data: &[u8]) -> FileId {
    let v = &c.node(node).vfs;
    let (a, fh, _) = v
        .create(
            FileId::ROOT,
            name.as_bytes(),
            0o644,
            oflags::WRONLY | oflags::EXCL,
        )
        .await
        .unwrap();
    v.write(fh, 0, data.to_vec()).await.unwrap();
    v.release(fh, None).await;
    c.eventually("file stable", Duration::from_secs(10), |c| {
        c.attr(node, a.id)
            .is_some_and(|x| x.gen_state == GenState::Stable)
    })
    .await;
    a.id
}

async fn read_all_file(c: &TestCluster, node: u64, file: FileId) -> Vec<u8> {
    let v = &c.node(node).vfs;
    let (fh, _) = v.open(file, 0).await.unwrap();
    let mut out = Vec::new();
    loop {
        let chunk = v.read(fh, out.len() as u64, 1 << 20).await.unwrap();
        if chunk.is_empty() {
            break;
        }
        out.extend_from_slice(&chunk);
    }
    v.release(fh, None).await;
    out
}

/// Copy a node's state directory mimicking a hard power cut: keeps `meta.sqlite-wal`
/// and `raft.sqlite-wal` ONLY when the corresponding database actually executed a
/// real fsync (`keep_meta_wal` / `keep_raft_wal`), drops volatile `-shm` files
/// (and `run.json`, which `power_loss` rewrites), and keeps synced `objects/`.
fn copy_durable_state_no_shm(from: &Path, to: &Path, keep_meta_wal: bool, keep_raft_wal: bool) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap().flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str.ends_with("-shm")
            || name_str == "run.json"
            || (!keep_meta_wal && name_str == "meta.sqlite-wal")
            || (!keep_raft_wal && name_str == "raft.sqlite-wal")
        {
            continue;
        }
        let dest = to.join(&name);
        if path.is_dir() {
            copy_durable_state_no_shm(&path, &dest, keep_meta_wal, keep_raft_wal);
        } else if path.is_file() {
            std::fs::copy(&path, &dest).unwrap();
        }
    }
}

fn wal_has_uncheckpointed_frames(db: &Path) -> bool {
    let c = rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .unwrap();
    let (log, ckpt): (i64, i64) = c
        .query_row("PRAGMA wal_checkpoint(NOOP)", [], |r| {
            Ok((r.get(1)?, r.get(2)?))
        })
        .unwrap();
    log > 0 && ckpt < log
}

fn assert_meta_sync_before_raft_sync(events: &[HookEvent], ctx: &str) {
    let first_meta = events
        .iter()
        .position(|e| e.db == DbKind::Meta && e.kind == EventKind::Fsync(FsyncKind::SyncWal))
        .unwrap_or_else(|| panic!("{ctx}: expected meta.sqlite SyncWal in {events:?}"));
    let first_raft = events
        .iter()
        .position(|e| e.db == DbKind::Raft && e.kind == EventKind::Fsync(FsyncKind::SyncWal))
        .unwrap_or_else(|| panic!("{ctx}: expected raft.sqlite SyncWal in {events:?}"));
    assert!(
        first_meta < first_raft,
        "{ctx}: expected meta.sqlite synced before raft.sqlite (meta={first_meta}, raft={first_raft}, events={events:?})"
    );
}

/// Regression test for #1599 R2 [BLOCKER] 1:
/// Create, write, `fsync`, and `sync_metadata` under `wal-checkpoint-secs = 3600`
/// (zero background checkpoints), cut power to all 3 hosts (dropping any
/// unsynced WAL state and `-shm`), recover, and verify the fsynced file and its
/// metadata survive while a subsequent unsynced file does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn fsync_and_sync_metadata_survive_all_host_power_cut_at_3600s_interval() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // Establish a durable baseline on all 3 hosts.
    let base = write_stable_file(&c, 1, "base.bin", b"baseline").await;
    c.converge().await;
    for id in 1..=3 {
        c.stop(id).await;
    }
    let d0: Vec<_> = (1..=3).map(|id| c.save_disk(id)).collect();
    c.restart_many(&[1, 2, 3]).await;
    c.eventually("voters back", Duration::from_secs(15), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // Partition voter 3 away so only a bare majority {1, 2} sees the fsynced
    // file (voter 3 stays at stale d0 with zero syncs). Add a small meta write
    // delay on voter 2 to prove `Sync` waits for `meta.sqlite` apply before
    // syncing `meta.sqlite-wal`.
    c.partition(&[3], &[1, 2]);
    let h1 = HookGuard::register(c.state_dir(1));
    let h2 = HookGuard::register(c.state_dir(2));
    h2.set_meta_write_delay(Duration::from_millis(60));
    h1.reset_stats();
    h2.reset_stats();

    let v1 = c.node(1).vfs.clone();
    let payload = b"durable-across-3600s-all-host-power-cut";
    let (a, fh, _) = v1
        .create(
            FileId::ROOT,
            b"fsynced.bin",
            0o644,
            oflags::WRONLY | oflags::EXCL,
        )
        .await
        .unwrap();
    v1.write(fh, 0, payload.to_vec()).await.unwrap();
    v1.fsync(fh, false).await.unwrap();
    v1.release(fh, None).await;
    c.eventually(
        "fsynced file stable on majority",
        Duration::from_secs(10),
        |c| {
            [1, 2].iter().all(|&id| {
                c.attr(id, a.id)
                    .is_some_and(|x| x.gen_state == GenState::Stable)
            })
        },
    )
    .await;
    v1.sync_metadata().await.unwrap();
    h2.set_meta_write_delay(Duration::ZERO);

    // Verify ZERO background checkpoints ran, BOTH voters synced meta.sqlite
    // before raft.sqlite, and meta.sqlite still relies on uncheckpointed WAL.
    for (id, h) in [(1u64, &h1), (2u64, &h2)] {
        let st = h.stats();
        assert_eq!(
            st.checkpoint_fsyncs, 0,
            "voter {id}: 3600 s interval must not checkpoint: {st:?}"
        );
        assert!(
            st.meta_fsyncs >= 1 && st.raft_fsyncs >= 1 && st.sync_wal_fsyncs >= 2,
            "voter {id}: Sync barrier must fsync both meta.sqlite and raft.sqlite WALs: {st:?}"
        );
        assert_meta_sync_before_raft_sync(&h.events(), &format!("voter {id} Sync barrier"));
        assert!(
            wal_has_uncheckpointed_frames(&c.state_dir(id).join("meta.sqlite")),
            "voter {id}: meta.sqlite must still have uncheckpointed WAL frames before cut"
        );
    }

    // Snapshot durable state dirs of {1, 2} right at the Sync barrier (keeping
    // each WAL strictly iff that DB was fsynced, dropping -shm, BEFORE any
    // orderly shutdown can flush further entries).
    let snaps_dir = tempfile::tempdir().unwrap();
    let snap1 = snaps_dir.path().join("n1");
    let snap2 = snaps_dir.path().join("n2");
    copy_durable_state_no_shm(
        &c.state_dir(1),
        &snap1,
        h1.stats().meta_fsyncs > 0,
        h1.stats().raft_fsyncs > 0,
    );
    copy_durable_state_no_shm(
        &c.state_dir(2),
        &snap2,
        h2.stats().meta_fsyncs > 0,
        h2.stats().raft_fsyncs > 0,
    );

    // Negative control: write an UNSYNCED file after the barrier (never
    // fsynced; its WAL frames are NOT in snap1/snap2 and vanish on power cut).
    let _unsynced = write_stable_file(&c, 1, "unsynced.bin", b"lost-name").await;
    drop(v1);

    // Simultaneous dirty power cut on ALL 3 hosts (voter 3 stays at stale d0).
    c.heal();
    c.power_loss(1, Some(&snap1)).await;
    c.power_loss(2, Some(&snap2)).await;
    c.power_loss(3, Some(&d0[2])).await;

    c.restart_many(&[1, 2, 3]).await;
    c.wait_leader().await;
    c.converge().await;

    let inc = c.node(1).meta.incarnation();
    assert!(inc.is_some(), "all-host dirty outage must re-found cluster");
    for id in 1..=3 {
        assert!(c.node(id).prior.dirty(), "voter {id} must see dirty prior");
        assert_eq!(c.node(id).meta.incarnation(), inc);
        let rep = c.node(id).recovery.as_ref().expect("recovery fsck ran");
        assert_eq!(rep.lost(), 0, "voter {id}: unexpected lost files: {rep:?}");
        assert!(c.lookup(id, FileId::ROOT, "base.bin").is_some());
        assert!(
            c.lookup(id, FileId::ROOT, "fsynced.bin").is_some(),
            "voter {id}: fsynced file must survive all-host power cut"
        );
        assert!(
            c.lookup(id, FileId::ROOT, "unsynced.bin").is_none(),
            "voter {id}: unsynced control file must be absent after WAL rollback"
        );
    }
    assert_eq!(read_all_file(&c, 3, base).await, b"baseline");
    assert_eq!(read_all_file(&c, 3, a.id).await, payload);
    assert_eq!(read_all_file(&c, 1, a.id).await, payload);
}

/// Regression test for #1599 R2 [IMPORTANT] 2 (eviction):
/// Reproduces `copy n1 -> n2, evict on n1, all-host power cut` under
/// `wal-checkpoint-secs = 3600` (zero background checkpoints) and asserts zero
/// data loss, clean fsck, and readable bytes with nothing stranded in lost+found.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn evict_generation_survives_all_host_power_cut_without_data_loss() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // Create a file solely on n1 and make that baseline durable across all 3.
    let payload = b"survives-copy-n1-to-n2-evict-n1-all-host-power-cut";
    let f = write_stable_file(&c, 1, "evict-me.bin", payload).await;
    let generation = c.attr(1, f).unwrap().generation;
    let key = ObjectKey::new(f, generation);
    c.converge().await;
    for id in 1..=3 {
        c.stop(id).await;
    }
    let d0: Vec<_> = (1..=3).map(|id| c.save_disk(id)).collect();
    c.restart_many(&[1, 2, 3]).await;
    c.eventually("voters back", Duration::from_secs(15), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;
    assert!(c.node(1).data.store().exists(key));
    assert!(!c.node(2).data.store().exists(key));

    // Partition voter 3 away so only bare majority {1, 2} sees copy + evict.
    c.partition(&[3], &[1, 2]);
    let h1 = HookGuard::register(c.state_dir(1));
    let h2 = HookGuard::register(c.state_dir(2));
    h1.reset_stats();
    h2.reset_stats();

    // 1. Copy n1 -> n2 without manual sync_metadata (PublishReplica stays in
    //    unsynced meta.sqlite-wal).
    assert!(c.node(2).vfs.replicate_here(f).await.unwrap() > 0);
    assert!(c.node(2).data.store().exists(key));
    assert_eq!(h1.stats().sync_wal_fsyncs, 0);
    assert_eq!(h2.stats().sync_wal_fsyncs, 0);

    // 2. Evict on n1 -> evict_generation MUST run the durable metadata barrier
    //    before proposing RetireReplica and unlinking n1's object.
    assert!(c.node(1).vfs.evict_here(f).await.unwrap());
    c.eventually(
        "n1 object unlinked after eviction",
        Duration::from_secs(10),
        |c| !c.node(1).data.store().exists(key),
    )
    .await;
    assert!(c.node(2).data.store().exists(key));

    for (id, h) in [(1u64, &h1), (2u64, &h2)] {
        let st = h.stats();
        assert_eq!(
            st.checkpoint_fsyncs, 0,
            "voter {id}: 3600 s interval must not checkpoint: {st:?}"
        );
        assert!(
            st.meta_fsyncs >= 1 && st.raft_fsyncs >= 1 && st.sync_wal_fsyncs >= 2,
            "voter {id}: evict_generation must run durable Sync barrier on meta+raft: {st:?}"
        );
        assert_meta_sync_before_raft_sync(&h.events(), &format!("voter {id} evict barrier"));
    }
    // Verify evict_generation synced meta.sqlite covering RetireReplica itself
    // (checkpoint-gated deletes hold n1's unlink until this Sync completes, so
    // both PublishReplica on n2 and RetireReplica on n1 are durable before n1
    // unlinks the object).
    let ev1 = h1.events();
    let last_meta_sync = ev1
        .iter()
        .rposition(|e| e.db == DbKind::Meta && e.kind == EventKind::Fsync(FsyncKind::SyncWal))
        .unwrap();
    let last_meta_write = ev1
        .iter()
        .rposition(|e| e.db == DbKind::Meta && e.kind == EventKind::DiskWrite)
        .unwrap();
    assert!(
        last_meta_sync > last_meta_write,
        "evict_generation must sync meta.sqlite covering RetireReplica before unlinking (sync={last_meta_sync}, last_write={last_meta_write})"
    );

    // 3. Cut power to ALL 3 hosts right after n1's object was deleted.
    let snaps_dir = tempfile::tempdir().unwrap();
    let snap1 = snaps_dir.path().join("n1");
    let snap2 = snaps_dir.path().join("n2");
    copy_durable_state_no_shm(
        &c.state_dir(1),
        &snap1,
        h1.stats().meta_fsyncs > 0,
        h1.stats().raft_fsyncs > 0,
    );
    copy_durable_state_no_shm(
        &c.state_dir(2),
        &snap2,
        h2.stats().meta_fsyncs > 0,
        h2.stats().raft_fsyncs > 0,
    );

    c.heal();
    c.power_loss(1, Some(&snap1)).await;
    c.power_loss(2, Some(&snap2)).await;
    c.power_loss(3, Some(&d0[2])).await;

    c.restart_many(&[1, 2, 3]).await;
    c.wait_leader().await;
    c.converge().await;

    // 4. Verify zero data loss, clean fsck, zero lost+found, and intact bytes.
    for id in 1..=3 {
        let rep = c.node(id).recovery.as_ref().expect("recovery fsck ran");
        assert_eq!(
            rep.lost(),
            0,
            "voter {id}: fsck reported data lost: {rep:?}"
        );
        assert!(
            c.lookup(id, FileId::ROOT, ".lost+found").is_none(),
            "voter {id}: n2's copy must NOT be quarantined to lost+found"
        );
        assert!(c.lookup(id, FileId::ROOT, "evict-me.bin").is_some());
        assert_eq!(read_all_file(&c, id, f).await, payload);
    }
}

/// Regression test for #1599 R2 [IMPORTANT] 2 (`import --move`):
/// Importing regular files and a symlink with `move = true` under
/// `wal-checkpoint-secs = 3600` (zero background checkpoints) runs the durable
/// metadata barrier before unlinking sources, so an all-host power cut
/// immediately after move leaves zero data loss and clean fsck.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn import_move_survives_all_host_power_cut_without_data_loss() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    for id in 1..=3 {
        c.stop(id).await;
    }
    let d0: Vec<_> = (1..=3).map(|id| c.save_disk(id)).collect();
    c.restart_many(&[1, 2, 3]).await;
    c.eventually("voters back", Duration::from_secs(15), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // External source directory outside SparkNest's state/object stores.
    let src_root = tempfile::tempdir().unwrap();
    let src_dir = src_root.path().join("incoming");
    std::fs::create_dir_all(&src_dir).unwrap();
    let payload = b"imported-with-move-durable-across-power-cut";
    std::fs::write(src_dir.join("weights.bin"), payload).unwrap();
    std::os::unix::fs::symlink("weights.bin", src_dir.join("current.bin")).unwrap();

    // Partition voter 3 away so only bare majority {1, 2} receives import + Sync.
    c.partition(&[3], &[1, 2]);
    let h1 = HookGuard::register(c.state_dir(1));
    let h2 = HookGuard::register(c.state_dir(2));
    h1.reset_stats();
    h2.reset_stats();

    let job = c.node(1).placer.import(ImportOptions {
        src: src_dir.clone(),
        dst: "/moved".into(),
        r#move: true,
        seal: SealMode::Auto,
        copy: true,
    });
    c.eventually("import --move finished", Duration::from_secs(15), |c| {
        c.node(1)
            .placer
            .import_progress(job)
            .is_some_and(|p| p.finished)
    })
    .await;
    let prog = c.node(1).placer.import_progress(job).unwrap();
    assert!(prog.errors.is_empty(), "import errors: {prog:?}");
    assert_eq!(prog.files, 1);
    assert_eq!(prog.symlinks, 1);
    assert!(
        !src_dir.exists(),
        "source tree must have been moved/unlinked"
    );

    for (id, h) in [(1u64, &h1), (2u64, &h2)] {
        let st = h.stats();
        assert_eq!(
            st.checkpoint_fsyncs, 0,
            "voter {id}: 3600 s interval must not checkpoint: {st:?}"
        );
        assert!(
            st.meta_fsyncs >= 1 && st.raft_fsyncs >= 1 && st.sync_wal_fsyncs >= 2,
            "voter {id}: import --move must sync meta+raft before unlinking sources: {st:?}"
        );
        assert_meta_sync_before_raft_sync(&h.events(), &format!("voter {id} import --move"));
    }

    // Immediate all-host power cut.
    let snaps_dir = tempfile::tempdir().unwrap();
    let snap1 = snaps_dir.path().join("n1");
    let snap2 = snaps_dir.path().join("n2");
    copy_durable_state_no_shm(
        &c.state_dir(1),
        &snap1,
        h1.stats().meta_fsyncs > 0,
        h1.stats().raft_fsyncs > 0,
    );
    copy_durable_state_no_shm(
        &c.state_dir(2),
        &snap2,
        h2.stats().meta_fsyncs > 0,
        h2.stats().raft_fsyncs > 0,
    );

    c.heal();
    c.power_loss(1, Some(&snap1)).await;
    c.power_loss(2, Some(&snap2)).await;
    c.power_loss(3, Some(&d0[2])).await;

    c.restart_many(&[1, 2, 3]).await;
    c.wait_leader().await;
    c.converge().await;

    for id in 1..=3 {
        let rep = c.node(id).recovery.as_ref().expect("recovery fsck ran");
        assert_eq!(
            rep.lost(),
            0,
            "voter {id}: fsck reported data lost: {rep:?}"
        );
        assert!(
            c.lookup(id, FileId::ROOT, ".lost+found").is_none(),
            "voter {id}: imported file must not land in lost+found"
        );
        let moved_dir = c
            .lookup(id, FileId::ROOT, "moved")
            .expect("moved dir survives");
        let wf = c
            .lookup(id, moved_dir, "weights.bin")
            .expect("weights.bin survives");
        assert_eq!(read_all_file(&c, id, wf).await, payload);
        let lf = c
            .lookup(id, moved_dir, "current.bin")
            .expect("current.bin symlink survives");
        assert_eq!(c.node(id).vfs.readlink(lf).unwrap(), b"weights.bin");
    }
}

/// Regression test for #1599 R2 [IMPORTANT] 3:
/// Orderly voter shutdown under `wal-checkpoint-secs = 3600` must sync BOTH
/// `meta.sqlite` (first) and `raft.sqlite` (second) before writing the clean
/// shutdown marker (`run.json`), so a host reboot / power cut right after stop
/// starts cleanly (`Prior::Clean`) without losing committed entries.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn voter_orderly_shutdown_syncs_both_wals_before_clean_marker_and_survives_reboot() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // Commit a file WITHOUT calling sync_metadata() and WITHOUT any periodic
    // checkpoint (3600 s interval).
    let payload = b"committed-before-orderly-voter-stop";
    let f = write_stable_file(&c, 1, "before-stop.bin", payload).await;
    c.converge().await;

    let hooks: Vec<_> = (1..=3)
        .map(|id| HookGuard::register(c.state_dir(id)))
        .collect();
    for h in &hooks {
        h.reset_stats();
    }

    // Orderly stop all 3 voters.
    for id in 1..=3 {
        c.stop(id).await;
    }

    // Verify every voter synced meta.sqlite BEFORE raft.sqlite and recorded a
    // clean shutdown marker (`clean: true`).
    for (idx, id) in (1..=3u64).enumerate() {
        let st = hooks[idx].stats();
        assert_eq!(
            st.checkpoint_fsyncs, 0,
            "voter {id}: unexpected periodic checkpoint under 3600 s interval: {st:?}"
        );
        assert!(
            st.meta_fsyncs >= 1 && st.raft_fsyncs >= 1 && st.sync_wal_fsyncs >= 2,
            "voter {id}: orderly shutdown must sync both meta.sqlite and raft.sqlite WALs: {st:?}"
        );
        assert_meta_sync_before_raft_sync(
            &hooks[idx].events(),
            &format!("voter {id} orderly shutdown"),
        );

        let marker_path = c.state_dir(id).join("run.json");
        let mut marker: Value =
            serde_json::from_slice(&std::fs::read(&marker_path).unwrap()).unwrap();
        assert_eq!(
            marker["clean"],
            json!(true),
            "voter {id}: clean shutdown marker must be true: {marker}"
        );
        // Simulate a host power cut / reboot immediately after orderly stop:
        // drop volatile `-shm` files and give the marker a prior kernel boot id
        // while keeping `"clean": true` and the synced `.sqlite` + `-wal` files.
        for shm in ["meta.sqlite-shm", "raft.sqlite-shm"] {
            let _ = std::fs::remove_file(c.state_dir(id).join(shm));
        }
        marker["boot_id"] = json!("prior-boot-before-post-stop-power-cut");
        std::fs::write(&marker_path, marker.to_string()).unwrap();
    }

    // Restart all 3 voters: every host boots as Prior::Clean (no re-found) and
    // preserves all committed entries across the post-stop reboot.
    c.restart_many(&[1, 2, 3]).await;
    c.wait_leader().await;
    c.converge().await;

    for id in 1..=3 {
        assert_eq!(
            c.node(id).prior,
            sparknestd::runstate::Prior::Clean,
            "voter {id}: orderly stop must boot clean across reboot"
        );
        assert!(
            c.node(id).meta.incarnation().is_none(),
            "voter {id}: clean reboot must not trigger re-found"
        );
        assert!(
            c.lookup(id, FileId::ROOT, "before-stop.bin").is_some(),
            "voter {id}: file committed before orderly stop must survive"
        );
        assert_eq!(read_all_file(&c, id, f).await, payload);
    }

    // Cluster continues accepting new writes normally after clean reboot.
    let f2 = write_stable_file(&c, 2, "after-reboot.bin", b"healthy").await;
    c.converge().await;
    assert_eq!(read_all_file(&c, 1, f2).await, b"healthy");
}

async fn write_stable_in(
    c: &TestCluster,
    node: u64,
    parent: FileId,
    name: &str,
    data: &[u8],
) -> FileId {
    let v = &c.node(node).vfs;
    let (a, fh, _) = v
        .create(
            parent,
            name.as_bytes(),
            0o644,
            oflags::WRONLY | oflags::EXCL,
        )
        .await
        .unwrap();
    v.write(fh, 0, data.to_vec()).await.unwrap();
    v.release(fh, None).await;
    c.eventually("file stable", Duration::from_secs(10), |c| {
        c.attr(node, a.id)
            .is_some_and(|x| x.gen_state == GenState::Stable)
    })
    .await;
    a.id
}

fn collect_object_keys(state_dir: &Path) -> HashSet<ObjectKey> {
    let mut keys = HashSet::new();
    let objects = state_dir.join("objects");
    let Ok(shards) = std::fs::read_dir(&objects) else {
        return keys;
    };
    for shard in shards.flatten() {
        let Ok(entries) = std::fs::read_dir(shard.path()) else {
            continue;
        };
        for entry in entries.flatten() {
            if let Some(k) = parse_object_name(&entry.file_name().to_string_lossy()) {
                keys.insert(k);
            }
        }
    }
    keys
}

/// Strict power-cut disk snapshot:
/// - Keeps `meta.sqlite-wal` / `raft.sqlite-wal` ONLY when that DB fsynced.
/// - Drops volatile `-shm` files and `run.json`.
/// - Under `objects/<xx>/<name>`, keeps an object ONLY if its `ObjectKey` is in
///   `durable_objects` (either pre-cut baseline or proven by `StoreHookGuard`
///   to have BOTH `SyncObject` AND post-link `SyncDir`). Any unsynced object
///   link is dropped, modeling a power cut before btrfs/ext4 transaction commit.
fn copy_durable_state_strict(
    from: &Path,
    to: &Path,
    keep_meta_wal: bool,
    keep_raft_wal: bool,
    durable_objects: &HashSet<ObjectKey>,
) {
    fn walk(
        root: &Path,
        from: &Path,
        to: &Path,
        keep_meta_wal: bool,
        keep_raft_wal: bool,
        durable_objects: &HashSet<ObjectKey>,
    ) {
        std::fs::create_dir_all(to).unwrap();
        let in_objects = from.strip_prefix(root).is_ok_and(|rel| {
            rel.components()
                .next()
                .is_some_and(|c| c.as_os_str() == "objects")
        });
        for entry in std::fs::read_dir(from).unwrap().flatten() {
            let path = entry.path();
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            if name_str.ends_with("-shm")
                || name_str == "run.json"
                || (!keep_meta_wal && name_str == "meta.sqlite-wal")
                || (!keep_raft_wal && name_str == "raft.sqlite-wal")
            {
                continue;
            }
            let dest = to.join(&name);
            if path.is_dir() {
                walk(
                    root,
                    &path,
                    &dest,
                    keep_meta_wal,
                    keep_raft_wal,
                    durable_objects,
                );
            } else if path.is_file() {
                if in_objects
                    && let Some(key) = parse_object_name(&name_str)
                    && !durable_objects.contains(&key)
                {
                    // Unsynced object link vanishes on power cut.
                    continue;
                }
                std::fs::copy(&path, &dest).unwrap();
            }
        }
    }
    walk(
        from,
        from,
        to,
        keep_meta_wal,
        keep_raft_wal,
        durable_objects,
    );
}

/// Regression test for #1599 R3 [IMPORTANT] 1:
/// Verifies `sync_metadata()` barrier counts scale as `O(N / 256)` — NOT `O(N)` —
/// across both:
/// 1. `import --move` with 300 regular files + 300 symlinks (+ 10 adopted blobs):
///    <= 4 barriers (3 batches for 610 entries), not 300 or 600+.
/// 2. Evicting 300 files via `placer.evict` (`admin.rs::evict` ->
///    `evict_from_batch` -> `evict_generations_batch`): 2 barriers (<= 4), not 300;
///    plus mixed valid/refused/stale items inside `evict_generations_batch`.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn batched_eviction_and_import_move_barriers_scale_o_n_over_256() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // Pre-create 10 blobs solely on voter 2 under `/bulk/blobs/` so voter 1
    // exercises batched adopted-blob source unlinks alongside files + symlinks.
    let bulk_dir = c
        .node(2)
        .vfs
        .mkdir(FileId::ROOT, b"bulk", 0o755)
        .await
        .unwrap()
        .id;
    let blobs_dir = c
        .node(2)
        .vfs
        .mkdir(bulk_dir, b"blobs", 0o755)
        .await
        .unwrap()
        .id;
    let mut adopted_ids = Vec::new();
    for i in 0..10usize {
        let name = format!("blob-{i:03}");
        let body = format!("adopted-blob-payload-{i:03}-{}", "b".repeat(40));
        let id = write_stable_in(&c, 2, blobs_dir, &name, body.as_bytes()).await;
        adopted_ids.push((id, name, body));
    }
    c.converge().await;

    // External source tree on same filesystem (`/tmp`) with:
    // - 300 regular files in `files/`
    // - 300 symlinks in `links/`
    // - 10 matching blobs in `blobs/` (adopted by voter 1)
    let src_root = tempfile::tempdir().unwrap();
    let src_dir = src_root.path().join("incoming");
    std::fs::create_dir_all(src_dir.join("files")).unwrap();
    std::fs::create_dir_all(src_dir.join("links")).unwrap();
    std::fs::create_dir_all(src_dir.join("blobs")).unwrap();
    for i in 0..300usize {
        let fname = format!("f-{i:03}.bin");
        let body = format!("regular-file-{i:03}-{}", "x".repeat(48));
        std::fs::write(src_dir.join("files").join(&fname), body.as_bytes()).unwrap();
        std::os::unix::fs::symlink(
            format!("../files/{fname}"),
            src_dir.join("links").join(format!("l-{i:03}.lnk")),
        )
        .unwrap();
    }
    for (_, name, body) in &adopted_ids {
        std::fs::write(src_dir.join("blobs").join(name), body.as_bytes()).unwrap();
    }

    let hooks: Vec<_> = (1..=3)
        .map(|id| HookGuard::register(c.state_dir(id)))
        .collect();
    for h in &hooks {
        h.reset_stats();
    }

    // 1. Run `import --move` (`copy: false` -> real hard links) for 300 files +
    //    300 symlinks + 10 adopted blobs = 610 entries (ceil(610 / 256) = 3).
    let job = c.node(1).placer.import(ImportOptions {
        src: src_dir.clone(),
        dst: "/bulk".into(),
        r#move: true,
        seal: SealMode::Auto,
        copy: false,
    });
    c.eventually(
        "bulk import --move finished",
        Duration::from_secs(30),
        |c| {
            c.node(1)
                .placer
                .import_progress(job)
                .is_some_and(|p| p.finished)
        },
    )
    .await;
    let prog = c.node(1).placer.import_progress(job).unwrap();
    assert!(prog.errors.is_empty(), "import errors: {prog:?}");
    assert_eq!(prog.files, 300);
    assert_eq!(prog.symlinks, 300);
    assert_eq!(prog.adopted, 10);
    assert!(!src_dir.exists(), "source tree must be completely moved");

    let import_meta_syncs: Vec<u64> = hooks.iter().map(|h| h.stats().meta_fsyncs).collect();
    let import_raft_syncs: Vec<u64> = hooks.iter().map(|h| h.stats().raft_fsyncs).collect();
    for (idx, h) in hooks.iter().enumerate() {
        let st = h.stats();
        assert_eq!(
            st.checkpoint_fsyncs,
            0,
            "voter {}: unexpected checkpoint under 3600 s interval: {st:?}",
            idx + 1
        );
        assert!(
            st.meta_fsyncs <= 4 && st.raft_fsyncs <= 4,
            "voter {}: 300 files + 300 symlinks + 10 adopted blobs must batch Sync barriers to <= 4 (O(N/256)), got {st:?}",
            idx + 1
        );
    }
    let max_import_barriers = *import_meta_syncs.iter().max().unwrap();
    assert!(
        (3..=4).contains(&max_import_barriers),
        "expected 3..=4 barriers for 610 moved entries, got meta={import_meta_syncs:?} raft={import_raft_syncs:?}"
    );
    eprintln!(
        "measured import --move (300 files + 300 symlinks + 10 adopted): meta_fsyncs={import_meta_syncs:?}, raft_fsyncs={import_raft_syncs:?}"
    );

    // Spot-check imported files, symlinks, and adopted blobs.
    c.converge().await;
    let files_dir = c.lookup(1, bulk_dir, "files").unwrap();
    let links_dir = c.lookup(1, bulk_dir, "links").unwrap();
    for i in [0usize, 127, 255, 299] {
        let f = c.lookup(1, files_dir, &format!("f-{i:03}.bin")).unwrap();
        let want = format!("regular-file-{i:03}-{}", "x".repeat(48));
        assert_eq!(read_all_file(&c, 2, f).await, want.as_bytes());
        let l = c.lookup(1, links_dir, &format!("l-{i:03}.lnk")).unwrap();
        assert_eq!(
            c.node(2).vfs.readlink(l).unwrap(),
            format!("../files/f-{i:03}.bin").as_bytes()
        );
    }

    // 2. Replicate all 300 regular files under `/bulk/files` from n1 -> n2,
    //    then evict all 300 from n1 via `placer.evict` (`admin.rs::evict` ->
    //    `evict_from_batch` -> `evict_generations_batch`).
    let rep_job = c
        .node(1)
        .placer
        .replicate(
            Selector::parse("/bulk/files", "/hub").unwrap(),
            vec!["n2".into()],
            8,
        )
        .await
        .unwrap();
    c.eventually("replicate 300 files to n2", Duration::from_secs(30), |c| {
        c.node(1).placer.job(rep_job).is_some_and(|j| j.finished)
    })
    .await;
    let rj = c.node(1).placer.job(rep_job).unwrap();
    assert!(rj.error.is_none(), "replicate failed: {rj:?}");
    c.converge().await;

    for h in &hooks {
        h.reset_stats();
    }

    let reports = c
        .node(1)
        .placer
        .evict(
            &Selector::parse("/bulk/files", "/hub").unwrap(),
            &["n1".into()],
        )
        .await
        .unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].removed, 300, "evict report: {:?}", reports[0]);
    assert!(
        reports[0].refused.is_empty(),
        "unexpected refused evictions: {:?}",
        reports[0].refused
    );

    let evict_meta_syncs: Vec<u64> = hooks.iter().map(|h| h.stats().meta_fsyncs).collect();
    let evict_raft_syncs: Vec<u64> = hooks.iter().map(|h| h.stats().raft_fsyncs).collect();
    for (idx, h) in hooks.iter().enumerate() {
        let st = h.stats();
        assert_eq!(
            st.checkpoint_fsyncs,
            0,
            "voter {}: unexpected checkpoint during eviction: {st:?}",
            idx + 1
        );
        assert!(
            st.meta_fsyncs <= 4 && st.raft_fsyncs <= 4,
            "voter {}: 300 evicted files must batch Sync barriers to <= 4 (O(N/256)), got {st:?}",
            idx + 1
        );
    }
    let max_evict_barriers = *evict_meta_syncs.iter().max().unwrap();
    assert_eq!(
        max_evict_barriers, 2,
        "expected exactly 2 barriers (ceil(300/256)) for 300 evicted files, got meta={evict_meta_syncs:?} raft={evict_raft_syncs:?}"
    );
    eprintln!(
        "measured placer.evict (300 files): meta_fsyncs={evict_meta_syncs:?}, raft_fsyncs={evict_raft_syncs:?}"
    );

    // Verify n1's copies are gone while n2 still serves all 300 files.
    let f0 = c.lookup(1, files_dir, "f-000.bin").unwrap();
    let f299 = c.lookup(1, files_dir, "f-299.bin").unwrap();
    let k0 = ObjectKey::new(f0, c.attr(1, f0).unwrap().generation);
    let k299 = ObjectKey::new(f299, c.attr(1, f299).unwrap().generation);
    c.eventually(
        "evicted objects deleted on n1",
        Duration::from_secs(10),
        |c| !c.node(1).data.store().exists(k0) && !c.node(1).data.store().exists(k299),
    )
    .await;
    assert!(c.node(2).data.store().exists(k0));
    assert!(c.node(2).data.store().exists(k299));

    // 3. Mixed batch in `evict_generations_batch`: valid copies succeed while
    //    last-copy and stale-generation entries return per-item errors, sharing
    //    ONE `sync_metadata()` barrier.
    let sole_on_n1 = write_stable_file(&c, 1, "sole-copy.bin", b"only-on-n1").await;
    let sole_gen = c.attr(1, sole_on_n1).unwrap().generation;
    let b0 = adopted_ids[0].0;
    let b1 = adopted_ids[1].0;
    let b2 = adopted_ids[2].0;
    let b0_gen = c.attr(1, b0).unwrap().generation;
    let b1_gen = c.attr(1, b1).unwrap().generation;
    let n1_store = NodeId(1).live_store();
    c.converge().await;

    for h in &hooks {
        h.reset_stats();
    }
    let mixed = c
        .node(1)
        .vfs
        .evict_generations_batch(&[
            (b0, b0_gen, n1_store),
            (sole_on_n1, sole_gen, n1_store),
            (b2, Generation(999), n1_store),
            (b1, b1_gen, n1_store),
        ])
        .await;
    assert_eq!(mixed.len(), 4);
    assert!(mixed[0].is_ok(), "b0 should evict: {:?}", mixed[0]);
    assert!(
        matches!(mixed[1], Err(NestError::Busy(_))),
        "sole copy must be refused with Busy: {:?}",
        mixed[1]
    );
    assert_eq!(
        mixed[2],
        Err(NestError::NotFound),
        "stale gen must return NotFound: {:?}",
        mixed[2]
    );
    assert!(mixed[3].is_ok(), "b1 should evict: {:?}", mixed[3]);
    let mixed_max_syncs = hooks.iter().map(|h| h.stats().meta_fsyncs).max().unwrap();
    assert_eq!(
        mixed_max_syncs, 1,
        "mixed batch of 2 valid + 2 refused items must share 1 Sync barrier"
    );
}

/// Regression test for #1599 R3 [IMPORTANT] 2:
/// Proves that for BOTH `import --move` hard-links (including read-only 0444
/// files) AND adopted blobs (`adopt_local_at` via `import --move` and direct
/// `adopt_local`):
/// 1. Strict ordering holds on one unified causal timeline:
///    `HardLink -> SyncObject & SyncDir -> Meta DiskWrite -> Meta SyncWal -> Raft SyncWal`
///    before any source unlink.
/// 2. Under a strict power-cut simulator that DROPS any object in `objects/`
///    whose file and parent shard dir were not both fsynced (verified with a
///    negative self-check), an immediate all-host power cut recovers 100%
///    intact with `rep.lost() == 0` and zero `.lost+found` entries — even when
///    voter 1's adopted hard-links are the sole surviving copies in the cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn hard_linked_import_move_and_adopted_blobs_fsync_objects_and_dirs_before_barrier_and_survive_power_cut()
 {
    use std::os::unix::fs::PermissionsExt;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum TimelineEvent {
        Store(StoreEventKind),
        Raft(HookEvent),
    }

    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // Baseline durable state: pre-create two blobs solely on voter 2 under
    // `/moved/blobs/` so voter 1 will adopt one via `import --move`
    // (`adopt_local_at`) and one via direct `adopt_local`.
    let base_payload = b"baseline-on-n1";
    let base_id = write_stable_file(&c, 1, "base.bin", base_payload).await;
    let moved_dir = c
        .node(2)
        .vfs
        .mkdir(FileId::ROOT, b"moved", 0o755)
        .await
        .unwrap()
        .id;
    let blobs_dir = c
        .node(2)
        .vfs
        .mkdir(moved_dir, b"blobs", 0o755)
        .await
        .unwrap()
        .id;
    let adopt_move_payload = b"adopted-via-import-move-hardlink-must-survive-power-cut";
    let adopt_direct_payload = b"adopted-via-direct-adopt-local-must-survive-power-cut";
    let adopt_move_id = write_stable_in(&c, 2, blobs_dir, "blob-move", adopt_move_payload).await;
    let adopt_direct_id =
        write_stable_in(&c, 2, blobs_dir, "blob-direct", adopt_direct_payload).await;
    let adopt_move_key =
        ObjectKey::new(adopt_move_id, c.attr(2, adopt_move_id).unwrap().generation);
    let adopt_direct_key = ObjectKey::new(
        adopt_direct_id,
        c.attr(2, adopt_direct_id).unwrap().generation,
    );
    c.converge().await;

    for id in 1..=3 {
        c.stop(id).await;
    }
    let d0: Vec<_> = (1..=3).map(|id| c.save_disk(id)).collect();
    let baseline_n1_objects = collect_object_keys(&d0[0]);
    let baseline_n2_objects = collect_object_keys(&d0[1]);
    c.restart_many(&[1, 2, 3]).await;
    c.eventually("voters back", Duration::from_secs(15), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;
    assert!(!c.node(1).data.store().exists(adopt_move_key));
    assert!(!c.node(1).data.store().exists(adopt_direct_key));

    // External source directory on same filesystem (`/tmp`) so `copy: false`
    // uses real hard links (never staging copies).
    let src_root = tempfile::tempdir().unwrap();
    let src_dir = src_root.path().join("incoming");
    std::fs::create_dir_all(src_dir.join("blobs")).unwrap();
    let rw_payload = b"hardlinked-regular-file-payload-survives-power-cut";
    let ro_payload = b"readonly-0444-hardlinked-file-payload-survives-power-cut";
    std::fs::write(src_dir.join("weights.bin"), rw_payload).unwrap();
    let ro_path = src_dir.join("readonly.bin");
    std::fs::write(&ro_path, ro_payload).unwrap();
    std::fs::set_permissions(&ro_path, std::fs::Permissions::from_mode(0o444)).unwrap();
    std::os::unix::fs::symlink("weights.bin", src_dir.join("current.bin")).unwrap();
    std::fs::write(src_dir.join("blobs").join("blob-move"), adopt_move_payload).unwrap();
    let direct_src = src_root.path().join("direct-blob.bin");
    std::fs::write(&direct_src, adopt_direct_payload).unwrap();

    // Partition voter 3 away so only bare majority {1, 2} sees the move/adopt.
    c.partition(&[3], &[1, 2]);
    let timeline: Arc<Mutex<Vec<TimelineEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let h1 = HookGuard::register(c.state_dir(1));
    let h2 = HookGuard::register(c.state_dir(2));
    let s1 = StoreHookGuard::register(c.state_dir(1));
    let s2 = StoreHookGuard::register(c.state_dir(2));
    {
        let tl = timeline.clone();
        s1.set_observer(Some(Arc::new(move |ev| {
            tl.lock().unwrap().push(TimelineEvent::Store(ev));
        })));
    }
    let sources_still_present_at_barrier = Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let tl = timeline.clone();
        let src_check = src_dir.clone();
        let seen_barrier = sources_still_present_at_barrier.clone();
        let first_barrier = Arc::new(std::sync::atomic::AtomicBool::new(true));
        h1.set_observer(Some(Arc::new(move |ev| {
            tl.lock().unwrap().push(TimelineEvent::Raft(ev));
            if ev.db == DbKind::Meta
                && ev.kind == EventKind::Fsync(FsyncKind::SyncWal)
                && first_barrier.swap(false, std::sync::atomic::Ordering::AcqRel)
            {
                let all_present = src_check.join("weights.bin").exists()
                    && src_check.join("readonly.bin").exists()
                    && src_check.join("current.bin").symlink_metadata().is_ok()
                    && src_check.join("blobs").join("blob-move").exists();
                seen_barrier.store(all_present, std::sync::atomic::Ordering::Release);
            }
        })));
    }
    h1.reset_stats();
    h2.reset_stats();
    s1.reset();
    s2.reset();
    timeline.lock().unwrap().clear();

    // 1. Run `import --move` with `copy: false` (must hard-link, never copy).
    let job = c.node(1).placer.import(ImportOptions {
        src: src_dir.clone(),
        dst: "/moved".into(),
        r#move: true,
        seal: SealMode::Auto,
        copy: false,
    });
    c.eventually(
        "hard-link import --move finished",
        Duration::from_secs(15),
        |c| {
            c.node(1)
                .placer
                .import_progress(job)
                .is_some_and(|p| p.finished)
        },
    )
    .await;
    let prog = c.node(1).placer.import_progress(job).unwrap();
    assert!(prog.errors.is_empty(), "import errors: {prog:?}");
    assert_eq!(prog.files, 2);
    assert_eq!(prog.symlinks, 1);
    assert_eq!(prog.adopted, 1);
    assert_eq!(prog.copied_bytes, 0, "must use hard links, not copies");
    assert!(!src_dir.exists(), "source tree must have been moved");
    assert!(
        sources_still_present_at_barrier.load(std::sync::atomic::Ordering::Acquire),
        "all source entries must still exist on disk when sync_metadata barrier fires (unlink must happen strictly after Sync)"
    );

    // 2. Also adopt `blob-direct` via direct `vfs.adopt_local` + `sync_metadata`
    //    + unlink source.
    assert!(
        c.node(1)
            .vfs
            .adopt_local(
                adopt_direct_id,
                &direct_src,
                adopt_direct_payload.len() as u64
            )
            .await
            .unwrap()
    );
    c.node(1).vfs.sync_metadata().await.unwrap();
    std::fs::remove_file(&direct_src).unwrap();

    // Lookup the keys of the two newly hard-linked regular files.
    let weights_id = c.lookup(1, moved_dir, "weights.bin").unwrap();
    let readonly_id = c.lookup(1, moved_dir, "readonly.bin").unwrap();
    let weights_key = ObjectKey::new(weights_id, c.attr(1, weights_id).unwrap().generation);
    let readonly_key = ObjectKey::new(readonly_id, c.attr(1, readonly_id).unwrap().generation);
    let all_keys = [
        ("weights.bin", weights_key),
        ("readonly.bin", readonly_key),
        ("blob-move (adopt_local_at)", adopt_move_key),
        ("blob-direct (adopt_local)", adopt_direct_key),
    ];

    // Assert ZERO staging copies occurred on voter 1 and strict causal order:
    // (1) HardLink(k) -> (2) SyncObject(k) & SyncDir(shard) ->
    // (3) Meta DiskWrite -> (4) Meta SyncWal -> (5) Raft SyncWal
    let tl = timeline.lock().unwrap().clone();
    assert!(
        !tl.iter().any(|e| matches!(
            e,
            TimelineEvent::Store(StoreEventKind::CommitStaging { .. })
        )),
        "expected pure hard links without staging copies: {tl:?}"
    );
    let durable_n1_new = s1.durable_objects();
    for (label, key) in all_keys {
        let shard = (key.file.0 & 0xff) as u8;
        assert!(
            durable_n1_new.contains(&key),
            "{label} ({key:?}) must be proven durable (SyncObject + SyncDir): {:?}",
            s1.events()
        );
        let p_link = tl
            .iter()
            .position(|&e| e == TimelineEvent::Store(StoreEventKind::HardLink { key }))
            .unwrap_or_else(|| panic!("{label}: missing HardLink({key:?}) in {tl:?}"));
        let p_obj_sync = tl[p_link + 1..]
            .iter()
            .position(|&e| e == TimelineEvent::Store(StoreEventKind::SyncObject { key }))
            .map(|o| p_link + 1 + o)
            .unwrap_or_else(|| panic!("{label}: missing SyncObject({key:?}) after HardLink"));
        let p_dir_sync = tl[p_link + 1..]
            .iter()
            .position(|&e| e == TimelineEvent::Store(StoreEventKind::SyncDir { shard }))
            .map(|o| p_link + 1 + o)
            .unwrap_or_else(|| panic!("{label}: missing SyncDir({shard:#04x}) after HardLink"));
        let after_store_sync = p_obj_sync.max(p_dir_sync);
        let p_meta_write = tl[after_store_sync + 1..]
            .iter()
            .position(|&e| {
                e == TimelineEvent::Raft(HookEvent {
                    db: DbKind::Meta,
                    kind: EventKind::DiskWrite,
                })
            })
            .map(|o| after_store_sync + 1 + o)
            .unwrap_or_else(|| {
                panic!("{label}: expected Meta DiskWrite after store SyncObject+SyncDir")
            });
        let p_meta_sync = tl[p_meta_write + 1..]
            .iter()
            .position(|&e| {
                e == TimelineEvent::Raft(HookEvent {
                    db: DbKind::Meta,
                    kind: EventKind::Fsync(FsyncKind::SyncWal),
                })
            })
            .map(|o| p_meta_write + 1 + o)
            .unwrap_or_else(|| panic!("{label}: expected Meta SyncWal after Meta DiskWrite"));
        let p_raft_sync = tl[p_meta_sync + 1..]
            .iter()
            .position(|&e| {
                e == TimelineEvent::Raft(HookEvent {
                    db: DbKind::Raft,
                    kind: EventKind::Fsync(FsyncKind::SyncWal),
                })
            })
            .map(|o| p_meta_sync + 1 + o)
            .unwrap_or_else(|| panic!("{label}: expected Raft SyncWal after Meta SyncWal"));
        assert!(
            p_link < p_obj_sync
                && p_link < p_dir_sync
                && after_store_sync < p_meta_write
                && p_meta_write < p_meta_sync
                && p_meta_sync < p_raft_sync,
            "{label}: invalid ordering"
        );
    }

    // 3. Evict voter 2's copies of BOTH adopted blobs so voter 1's hard-linked
    //    adopted objects are the SOLE surviving copies in the cluster!
    assert!(c.node(2).vfs.evict_here(adopt_move_id).await.unwrap());
    assert!(c.node(2).vfs.evict_here(adopt_direct_id).await.unwrap());
    c.eventually(
        "voter 2 copies of adopted blobs deleted",
        Duration::from_secs(10),
        |c| {
            !c.node(2).data.store().exists(adopt_move_key)
                && !c.node(2).data.store().exists(adopt_direct_key)
        },
    )
    .await;

    // 4. Negative self-check on the strict power-cut simulator: an un-fsynced
    //    raw hard link in `objects/` MUST be dropped by `copy_durable_state_strict`.
    {
        let probe_src = tempfile::tempdir().unwrap();
        let probe_dst = tempfile::tempdir().unwrap();
        let fake_key = ObjectKey::new(FileId(0xdead_beef), Generation(1));
        let shard_dir = probe_src.path().join("objects").join("ef");
        std::fs::create_dir_all(&shard_dir).unwrap();
        let unsynced_file = shard_dir.join("00000000deadbeef.1");
        std::fs::write(&unsynced_file, b"unsynced-hardlink").unwrap();
        copy_durable_state_strict(
            probe_src.path(),
            probe_dst.path(),
            true,
            true,
            &HashSet::new(),
        );
        assert!(
            !probe_dst
                .path()
                .join("objects/ef/00000000deadbeef.1")
                .exists(),
            "strict simulator must drop un-fsynced object links"
        );
        let mut with_key = HashSet::new();
        with_key.insert(fake_key);
        let probe_dst2 = tempfile::tempdir().unwrap();
        copy_durable_state_strict(probe_src.path(), probe_dst2.path(), true, true, &with_key);
        assert!(
            probe_dst2
                .path()
                .join("objects/ef/00000000deadbeef.1")
                .exists(),
            "strict simulator must retain fsynced object links"
        );
    }

    // 5. Simultaneous dirty power cut on ALL 3 hosts using the strict simulator
    //    (keeps only baseline objects + StoreHookGuard-verified durable objects).
    let mut keep_n1 = baseline_n1_objects;
    keep_n1.extend(s1.durable_objects());
    let mut keep_n2 = baseline_n2_objects;
    keep_n2.extend(s2.durable_objects());

    let snaps_dir = tempfile::tempdir().unwrap();
    let snap1 = snaps_dir.path().join("n1");
    let snap2 = snaps_dir.path().join("n2");
    copy_durable_state_strict(
        &c.state_dir(1),
        &snap1,
        h1.stats().meta_fsyncs > 0,
        h1.stats().raft_fsyncs > 0,
        &keep_n1,
    );
    copy_durable_state_strict(
        &c.state_dir(2),
        &snap2,
        h2.stats().meta_fsyncs > 0,
        h2.stats().raft_fsyncs > 0,
        &keep_n2,
    );

    s1.set_observer(None);
    h1.set_observer(None);
    c.heal();
    c.power_loss(1, Some(&snap1)).await;
    c.power_loss(2, Some(&snap2)).await;
    c.power_loss(3, Some(&d0[2])).await;

    c.restart_many(&[1, 2, 3]).await;
    c.wait_leader().await;
    c.converge().await;

    // 6. Verify 100% intact recovery: lost() == 0, zero lost+found, and exact
    //    byte-for-byte payloads for all hard-linked files, adopted blobs, and
    //    symlinks across every host!
    for id in 1..=3 {
        let rep = c.node(id).recovery.as_ref().expect("recovery fsck ran");
        assert_eq!(
            rep.lost(),
            0,
            "voter {id}: fsck reported data lost: {rep:?}"
        );
        assert!(
            c.lookup(id, FileId::ROOT, ".lost+found").is_none(),
            "voter {id}: hard-linked/adopted files must not land in lost+found"
        );
        assert_eq!(read_all_file(&c, id, base_id).await, base_payload);
        let md = c.lookup(id, FileId::ROOT, "moved").unwrap();
        let bd = c.lookup(id, md, "blobs").unwrap();
        let wf = c.lookup(id, md, "weights.bin").unwrap();
        let rf = c.lookup(id, md, "readonly.bin").unwrap();
        let lf = c.lookup(id, md, "current.bin").unwrap();
        let am = c.lookup(id, bd, "blob-move").unwrap();
        let ad = c.lookup(id, bd, "blob-direct").unwrap();
        assert_eq!(read_all_file(&c, id, wf).await, rw_payload);
        assert_eq!(read_all_file(&c, id, rf).await, ro_payload);
        assert_eq!(c.node(id).vfs.readlink(lf).unwrap(), b"weights.bin");
        assert_eq!(read_all_file(&c, id, am).await, adopt_move_payload);
        assert_eq!(read_all_file(&c, id, ad).await, adopt_direct_payload);
    }
}

/// Regression test for #1599 / #1606 R2:
/// Retrying `import --move` after an interrupted run uses ONLY the O(1)
/// `(st_dev, st_ino)` match against a live local Stable store object (plus
/// exact `readlink` target match for symlinks), strictly after a
/// `sync_metadata()` barrier. Cloned / different-inode (even byte-identical),
/// replaced, evicted, retargeted-symlink, and `.incomplete` sources stay
/// untouched and are counted in `job.notes` with accurate inode-rule wording.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn import_move_retry_cleans_verified_identical_sources_and_reports_leftovers() {
    use std::os::unix::fs::MetadataExt;

    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let src_root = tempfile::tempdir().unwrap();
    let src_dir = src_root.path().join("retry-src");
    std::fs::create_dir_all(src_dir.join("sealed")).unwrap();
    std::fs::create_dir_all(src_dir.join("evicted")).unwrap();
    std::fs::create_dir_all(src_dir.join("writable")).unwrap();
    std::fs::create_dir_all(src_dir.join("links")).unwrap();

    // 20 sealed files (same-inode hard-linked on pass 1), 1 evicted file
    // (hard-linked on pass 1 then replicated to n2 and evicted from n1),
    // 20 writable files (reflinked on btrfs -> distinct inode, identical bytes),
    // and 5 symlinks.
    for i in 0..20usize {
        std::fs::write(
            src_dir.join(format!("sealed/s-{i:02}.bin")),
            format!("sealed-payload-{i:02}-{}", "s".repeat(64)),
        )
        .unwrap();
        std::fs::write(
            src_dir.join(format!("writable/w-{i:02}.bin")),
            format!("writable-payload-{i:02}-{}", "w".repeat(64)),
        )
        .unwrap();
    }
    std::fs::write(src_dir.join("evicted/e.bin"), b"evicted-from-local-node").unwrap();
    for i in 0..5usize {
        std::os::unix::fs::symlink(
            format!("../sealed/s-{i:02}.bin"),
            src_dir.join(format!("links/l-{i:02}.lnk")),
        )
        .unwrap();
    }

    // Pass 1 (simulating an interrupted move before source unlinks):
    // import `sealed/` and `evicted/` with SealMode::All (`move: false` ->
    // hard-linked) and `writable/` + `links/` with SealMode::None.
    for (sub, seal) in [
        ("sealed", SealMode::All),
        ("evicted", SealMode::All),
        ("writable", SealMode::None),
        ("links", SealMode::None),
    ] {
        let j = c.node(1).placer.import(ImportOptions {
            src: src_dir.join(sub),
            dst: format!("/retry-dst/{sub}"),
            r#move: false,
            seal,
            copy: false,
        });
        c.eventually("pass 1 import finished", Duration::from_secs(15), |c| {
            c.node(1)
                .placer
                .import_progress(j)
                .is_some_and(|p| p.finished)
        })
        .await;
        assert!(
            c.node(1)
                .placer
                .import_progress(j)
                .unwrap()
                .errors
                .is_empty()
        );
    }
    c.converge().await;

    // Replicate `evicted/e.bin` to n2 and evict n1's local replica so retry on
    // n1 has NO live local store object matching the source inode.
    let dst_root = c.lookup(1, FileId::ROOT, "retry-dst").unwrap();
    let evicted_dir = c.lookup(1, dst_root, "evicted").unwrap();
    let evicted_id = c.lookup(1, evicted_dir, "e.bin").unwrap();
    assert!(c.node(2).vfs.replicate_here(evicted_id).await.unwrap() > 0);
    assert!(c.node(1).vfs.evict_here(evicted_id).await.unwrap());
    c.node(1).data.meta().barrier().await.unwrap();
    c.node(1).data.drain_ops().await;
    assert_eq!(
        std::fs::metadata(src_dir.join("evicted/e.bin"))
            .unwrap()
            .nlink(),
        1,
        "evicted local store link must be gone after drain_ops()"
    );

    // Check whether `writable/` was reflinked to distinct inodes (true on btrfs/XFS).
    let store1 = c.node(1).data.store().clone();
    let writable_dir = c.lookup(1, dst_root, "writable").unwrap();
    let mut writable_distinct_ino = 0u64;
    for i in 0..20usize {
        let f = c.lookup(1, writable_dir, &format!("w-{i:02}.bin")).unwrap();
        let k = ObjectKey::new(f, c.attr(1, f).unwrap().generation);
        let obj_md = std::fs::symlink_metadata(store1.path(k)).unwrap();
        let src_md =
            std::fs::symlink_metadata(src_dir.join(format!("writable/w-{i:02}.bin"))).unwrap();
        if (obj_md.dev(), obj_md.ino()) != (src_md.dev(), src_md.ino()) {
            writable_distinct_ino += 1;
        }
    }

    // Pre-populate:
    // - `same-bytes-diff-ino.bin`: identical bytes, guaranteed distinct inode on every FS
    // - `conflict.bin`: same size, different content, distinct inode
    // - `conflict.lnk`: retargeted symlink
    // Plus 10 brand-new files and a `.incomplete` file in `src_dir`.
    let same_bytes = b"identical-bytes-different-inode-must-stay-untouched";
    let _same_bytes_id =
        write_stable_in(&c, 1, dst_root, "same-bytes-diff-ino.bin", same_bytes).await;
    let conflict_id = write_stable_in(&c, 1, dst_root, "conflict.bin", b"cluster-version").await;
    c.node(1)
        .vfs
        .symlink(dst_root, b"conflict.lnk", b"target-cluster")
        .await
        .unwrap();
    c.converge().await;

    std::fs::write(src_dir.join("same-bytes-diff-ino.bin"), same_bytes).unwrap();
    std::fs::write(src_dir.join("conflict.bin"), b"local-different").unwrap();
    std::os::unix::fs::symlink("target-local", src_dir.join("conflict.lnk")).unwrap();
    std::fs::write(src_dir.join("partial.incomplete"), b"wip").unwrap();
    for i in 0..10usize {
        std::fs::write(
            src_dir.join(format!("new-{i:02}.bin")),
            format!("brand-new-file-{i:02}"),
        )
        .unwrap();
    }

    // Pass 2: retry `import --move` on the whole `src_dir` -> `/retry-dst`.
    let h1 = HookGuard::register(c.state_dir(1));
    h1.reset_stats();
    let retry_job = c.node(1).placer.import(ImportOptions {
        src: src_dir.clone(),
        dst: "/retry-dst".into(),
        r#move: true,
        seal: SealMode::None,
        copy: false,
    });
    c.eventually(
        "retry import --move finished",
        Duration::from_secs(20),
        |c| c.node(1).placer.job(retry_job).is_some_and(|j| j.finished),
    )
    .await;

    let prog = c.node(1).placer.import_progress(retry_job).unwrap();
    let job = c.node(1).placer.job(retry_job).unwrap();
    assert!(prog.errors.is_empty(), "retry errors: {prog:?}");
    assert_eq!(prog.files, 10, "10 brand-new files imported: {prog:?}");
    assert_eq!(
        prog.skipped, 50,
        "20 sealed + 1 evicted + 20 writable + 5 symlinks + same-bytes + conflict.bin + conflict.lnk + .incomplete: {prog:?}"
    );
    assert!(
        h1.stats().meta_fsyncs >= 1 && h1.stats().raft_fsyncs >= 1,
        "retry unlink must run Sync barrier before unlinking sources: {:?}",
        h1.stats()
    );

    // Same-inode sealed sources (20), matching symlinks (5), and brand-new files
    // (10) were unlinked and their empty directories removed.
    assert!(!src_dir.join("sealed").exists());
    assert!(!src_dir.join("links").exists());
    for i in 0..10usize {
        assert!(!src_dir.join(format!("new-{i:02}.bin")).exists());
    }

    // Cloned / different-inode (even byte-identical), evicted, replaced,
    // retargeted-symlink, and `.incomplete` sources stay completely untouched.
    if writable_distinct_ino == 20 {
        for i in 0..20usize {
            assert_eq!(
                std::fs::read(src_dir.join(format!("writable/w-{i:02}.bin"))).unwrap(),
                format!("writable-payload-{i:02}-{}", "w".repeat(64)).as_bytes()
            );
        }
    }
    assert_eq!(
        std::fs::read(src_dir.join("same-bytes-diff-ino.bin")).unwrap(),
        same_bytes
    );
    assert_eq!(
        std::fs::read(src_dir.join("evicted/e.bin")).unwrap(),
        b"evicted-from-local-node"
    );
    assert_eq!(
        std::fs::read(src_dir.join("conflict.bin")).unwrap(),
        b"local-different"
    );
    assert_eq!(
        std::fs::read_link(src_dir.join("conflict.lnk")).unwrap(),
        std::path::Path::new("target-local")
    );
    assert_eq!(
        std::fs::read(src_dir.join("partial.incomplete")).unwrap(),
        b"wip"
    );
    assert_eq!(read_all_file(&c, 1, conflict_id).await, b"cluster-version");

    // Job notes use exact inode-rule wording and accurate counts.
    let expected_removed = 25 + (20 - writable_distinct_ino);
    let expected_left = 5 + writable_distinct_ino;
    assert!(
        job.notes.iter().any(|n| n.contains(&format!(
            "removed {expected_removed} already-imported source entries (same file as the store object)"
        ))),
        "expected retry removal note with inode-rule wording, got {:?}",
        job.notes
    );
    assert!(
        job.notes.iter().any(|n| n
            .contains(&format!("left {expected_left} skipped source entries"))
            && n.contains("not provably the same file, content not compared")),
        "expected remaining skipped sources note with inode-rule wording, got {:?}",
        job.notes
    );
}

/// Probe whether `dir` is on a filesystem supporting `FICLONE` reflinks
/// (e.g. btrfs/XFS = true; ext4/tmpfs = false).
fn dir_supports_reflink(dir: &Path) -> bool {
    use std::os::fd::AsRawFd;
    let Ok(probe_dir) = tempfile::tempdir_in(dir) else {
        return false;
    };
    let src_path = probe_dir.path().join("src");
    let dst_path = probe_dir.path().join("dst");
    if std::fs::write(&src_path, [0u8; 4096]).is_err() {
        return false;
    }
    let Ok(src) = std::fs::File::open(&src_path) else {
        return false;
    };
    let Ok(dst) = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&dst_path)
    else {
        return false;
    };
    // SAFETY: valid file descriptors; `FICLONE` takes `src` fd as integer arg.
    unsafe { libc::ioctl(dst.as_raw_fd(), libc::FICLONE, src.as_raw_fd()) == 0 }
}

/// Regression test for #1606 (shared-inode aliasing on import) covering BOTH:
/// - Reflink-capable filesystem (btrfs `/tmp`):
///   - `a` + `b` hard-linked (`st_nlink == 2`) with `import --move` -> distinct
///     private store inodes (`ino_a != ino_b`, `nlink == 1`, `copied_bytes == 0`),
///     and writing to `a` via VFS never mutates `b`.
///   - Single-link `st_nlink == 1` with `import --move` -> takes fast zero-copy
///     hard-link path (`store_ino == orig_ino`, `nlink == 1`, `copied_bytes == 0`).
///   - Unsealed non-`--move` (`move: false, seal: None`) -> reflinks so store
///     object does not share an inode with the retained source.
/// - Real non-reflink filesystem (`/dev/shm` `tmpfs` via `add_disk`):
///   - 1 GiB sparse file with external `st_nlink == 2` -> keeps hard link with
///     `copied_bytes == 0` and emits warning (never silently full-copies!).
///   - Duplicate `a` + `b` in the same import -> copies the second file to a
///     distinct inode (`ino_a != ino_b`, `nlink == 1`, reports copied bytes)
///     and mutating `a` never mutates `b`.
///   - Free-space check BEFORE copying refuses duplicate copy cleanly with
///     `copied_bytes == 0` when `free < size`.
///   - Re-importing a file whose inode already belongs to a store object ->
///     detects existing store inode, checks free space, and copies to a distinct
///     store inode.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn shared_inode_import_isolates_store_objects_on_reflink_and_non_reflink_stores() {
    use std::io::{Seek, SeekFrom, Write};
    use std::os::unix::fs::MetadataExt;

    let c = TestCluster::start(3).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let store1 = c.node(1).data.store().clone();
    let run_imp = |opts: ImportOptions| {
        let placer = c.node(1).placer.clone();
        async move {
            let id = placer.import(opts);
            let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
            loop {
                if placer.job(id).is_some_and(|j| j.finished) {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "import job {id} timed out"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            (placer.import_progress(id).unwrap(), placer.job(id).unwrap())
        }
    };

    // --- Part A: Primary store (reflink CoW on btrfs/XFS; copy fallback on ext4) ---
    let tmp_reflink = dir_supports_reflink(store1.root());
    // A1: hard-linked `a.bin` and `b.bin` (`st_nlink == 2`) with `import --move`.
    let tmp = tempfile::tempdir().unwrap();
    let dup_dir = tmp.path().join("dup-move");
    std::fs::create_dir_all(&dup_dir).unwrap();
    let orig_bytes = b"shared-inode-original-payload-0123456789";
    std::fs::write(dup_dir.join("a.bin"), orig_bytes).unwrap();
    std::fs::hard_link(dup_dir.join("a.bin"), dup_dir.join("b.bin")).unwrap();
    assert_eq!(std::fs::metadata(dup_dir.join("a.bin")).unwrap().nlink(), 2);

    let (prog, _) = run_imp(ImportOptions {
        src: dup_dir.clone(),
        dst: "/iso-dup".into(),
        r#move: true,
        seal: SealMode::None,
        copy: false,
    })
    .await;
    assert!(prog.errors.is_empty(), "{prog:?}");
    assert_eq!(prog.files, 2);
    if tmp_reflink {
        assert_eq!(
            prog.copied_bytes, 0,
            "reflink FS must CoW-clone shared inodes without copying"
        );
    } else {
        assert_eq!(
            prog.copied_bytes,
            orig_bytes.len() as u64,
            "non-reflink FS must copy duplicate in-import inode"
        );
    }
    assert!(!dup_dir.exists());

    let iso_dir = c.lookup(1, FileId::ROOT, "iso-dup").unwrap();
    let fa = c.lookup(1, iso_dir, "a.bin").unwrap();
    let fb = c.lookup(1, iso_dir, "b.bin").unwrap();
    let ka = ObjectKey::new(fa, c.attr(1, fa).unwrap().generation);
    let kb = ObjectKey::new(fb, c.attr(1, fb).unwrap().generation);
    let ma = std::fs::symlink_metadata(store1.path(ka)).unwrap();
    let mb = std::fs::symlink_metadata(store1.path(kb)).unwrap();
    assert_ne!(
        ma.ino(),
        mb.ino(),
        "a.bin and b.bin must own distinct store inodes"
    );
    assert_eq!(ma.nlink(), 1);
    assert_eq!(mb.nlink(), 1);

    // Mutate `a.bin` in place via VFS (non-truncating WRONLY -> AcquireOwner -> rekey -> open_write).
    {
        let v = &c.node(1).vfs;
        let (fh, _) = v.open(fa, oflags::WRONLY).await.unwrap();
        v.write(fh, 0, b"MUTATED-A!!".to_vec()).await.unwrap();
        v.release(fh, None).await;
    }
    c.eventually("a.bin finalized", Duration::from_secs(10), |c| {
        c.attr(1, fa)
            .is_some_and(|a| a.gen_state == GenState::Stable)
    })
    .await;
    assert!(read_all_file(&c, 1, fa).await.starts_with(b"MUTATED-A!!"));
    assert_eq!(
        read_all_file(&c, 1, fb).await,
        orig_bytes,
        "writing to a.bin must NEVER mutate b.bin"
    );

    // A2: single-link (`st_nlink == 1`) with `import --move` stays zero-copy hard-link.
    let single_dir = tmp.path().join("single-move");
    std::fs::create_dir_all(&single_dir).unwrap();
    std::fs::write(single_dir.join("solo.bin"), b"fast-hardlink-path").unwrap();
    let solo_orig_ino = std::fs::metadata(single_dir.join("solo.bin"))
        .unwrap()
        .ino();
    let (prog, _) = run_imp(ImportOptions {
        src: single_dir.clone(),
        dst: "/iso-single".into(),
        r#move: true,
        seal: SealMode::None,
        copy: false,
    })
    .await;
    assert!(prog.errors.is_empty(), "{prog:?}");
    assert_eq!(prog.files, 1);
    assert_eq!(prog.copied_bytes, 0);
    let single_dst = c.lookup(1, FileId::ROOT, "iso-single").unwrap();
    let f_solo = c.lookup(1, single_dst, "solo.bin").unwrap();
    let k_solo = ObjectKey::new(f_solo, c.attr(1, f_solo).unwrap().generation);
    let m_solo = std::fs::symlink_metadata(store1.path(k_solo)).unwrap();
    assert_eq!(
        m_solo.ino(),
        solo_orig_ino,
        "single-link --move must keep fast hard-link path"
    );
    assert_eq!(m_solo.nlink(), 1);

    // A3: unsealed non-`--move` (`move: false, seal: None`) reflinks on btrfs/XFS
    // so the store object does not share an inode with the retained source.
    // On non-reflink filesystems (ext4), unsealed non-`--move` keeps a hard link
    // rather than silently full-copying, so skip this reflink-specific check.
    if tmp_reflink {
        let keep_dir = tmp.path().join("keep-src");
        std::fs::create_dir_all(&keep_dir).unwrap();
        let keep_src_file = keep_dir.join("writable.bin");
        std::fs::write(&keep_src_file, b"source-before-edit").unwrap();
        let keep_orig_ino = std::fs::metadata(&keep_src_file).unwrap().ino();
        let (prog, _) = run_imp(ImportOptions {
            src: keep_dir.clone(),
            dst: "/iso-keep".into(),
            r#move: false,
            seal: SealMode::None,
            copy: false,
        })
        .await;
        assert!(prog.errors.is_empty(), "{prog:?}");
        assert_eq!(prog.files, 1);
        assert_eq!(prog.copied_bytes, 0);
        let keep_dst = c.lookup(1, FileId::ROOT, "iso-keep").unwrap();
        let f_keep = c.lookup(1, keep_dst, "writable.bin").unwrap();
        let k_keep = ObjectKey::new(f_keep, c.attr(1, f_keep).unwrap().generation);
        let m_keep = std::fs::symlink_metadata(store1.path(k_keep)).unwrap();
        assert_ne!(
            m_keep.ino(),
            keep_orig_ino,
            "unsealed non---move on reflink FS must not share inode with retained source"
        );
        assert_eq!(m_keep.nlink(), 1);
        assert_eq!(std::fs::metadata(&keep_src_file).unwrap().nlink(), 1);
        // Editing the retained source on disk leaves SparkNest's copy intact.
        std::fs::write(&keep_src_file, b"source-MODIFIED!!").unwrap();
        assert_eq!(read_all_file(&c, 1, f_keep).await, b"source-before-edit");
    } else {
        eprintln!("skipped A3: TMPDIR filesystem does not support FICLONE reflinks");
    }

    // A4: sealed non-`--move` (`move: false, seal: All`):
    // - External hard link (`st_nlink == 2`) MUST hard-link (preserving ADR-096
    //   `user.sparknest.backing` == source inode with `nlink == 3`).
    // - Duplicate `dup-a.bin` + `dup-b.bin` in the same import keeps hard link
    //   for the first and reflinks (or copies on non-reflink FS) the second to
    //   a distinct store inode.
    // - Re-importing a file whose inode ALREADY belongs to a store object
    //   reflinks (or copies on non-reflink FS) the second store object so two
    //   store objects never alias.
    let sealed_dir = tmp.path().join("sealed-keep");
    let sealed_ext = tmp.path().join("sealed-external");
    std::fs::create_dir_all(&sealed_dir).unwrap();
    std::fs::create_dir_all(&sealed_ext).unwrap();
    let ext_file = sealed_dir.join("ext.bin");
    let ext_bytes = b"adr096-external-hardlink";
    std::fs::write(&ext_file, ext_bytes).unwrap();
    std::fs::hard_link(&ext_file, sealed_ext.join("ext-staging.bin")).unwrap();
    assert_eq!(std::fs::metadata(&ext_file).unwrap().nlink(), 2);

    let (prog, _) = run_imp(ImportOptions {
        src: sealed_dir.clone(),
        dst: "/iso-sealed-ext".into(),
        r#move: false,
        seal: SealMode::All,
        copy: false,
    })
    .await;
    assert!(prog.errors.is_empty(), "{prog:?}");
    assert_eq!(prog.copied_bytes, 0);
    let d_sext = c.lookup(1, FileId::ROOT, "iso-sealed-ext").unwrap();
    let f_sext = c.lookup(1, d_sext, "ext.bin").unwrap();
    let m_sext = std::fs::metadata(&ext_file).unwrap();
    let b_sext = c.node(1).vfs.backing(f_sext).unwrap();
    assert_eq!(
        (b_sext.st_dev, b_sext.st_ino, b_sext.st_nlink),
        (m_sext.dev(), m_sext.ino(), m_sext.nlink()),
        "sealed non---move external hard link must preserve ADR-096 backing inode"
    );
    assert_eq!(m_sext.nlink(), 3);

    // Re-importing `ext.bin` (already a store object) sealed non-`--move` MUST
    // isolate via reflink (or copy on non-reflink FS) rather than aliasing two
    // store objects together.
    let (prog_re, _) = run_imp(ImportOptions {
        src: sealed_dir.clone(),
        dst: "/iso-sealed-ext-reimport".into(),
        r#move: false,
        seal: SealMode::All,
        copy: false,
    })
    .await;
    assert!(prog_re.errors.is_empty(), "{prog_re:?}");
    if tmp_reflink {
        assert_eq!(prog_re.copied_bytes, 0);
    } else {
        assert_eq!(prog_re.copied_bytes, ext_bytes.len() as u64);
    }
    let d_sre = c
        .lookup(1, FileId::ROOT, "iso-sealed-ext-reimport")
        .unwrap();
    let f_sre = c.lookup(1, d_sre, "ext.bin").unwrap();
    let k_sext = ObjectKey::new(f_sext, c.attr(1, f_sext).unwrap().generation);
    let k_sre = ObjectKey::new(f_sre, c.attr(1, f_sre).unwrap().generation);
    assert_ne!(
        std::fs::symlink_metadata(store1.path(k_sext))
            .unwrap()
            .ino(),
        std::fs::symlink_metadata(store1.path(k_sre)).unwrap().ino(),
        "re-importing an already-stored sealed inode must isolate to a distinct store inode"
    );

    let sealed_dup = tmp.path().join("sealed-dup");
    std::fs::create_dir_all(&sealed_dup).unwrap();
    let dup_sealed_bytes = b"dup-sealed-bytes";
    std::fs::write(sealed_dup.join("dup-a.bin"), dup_sealed_bytes).unwrap();
    std::fs::hard_link(sealed_dup.join("dup-a.bin"), sealed_dup.join("dup-b.bin")).unwrap();
    let (prog_dup, _) = run_imp(ImportOptions {
        src: sealed_dup.clone(),
        dst: "/iso-sealed-dup".into(),
        r#move: false,
        seal: SealMode::All,
        copy: false,
    })
    .await;
    assert!(prog_dup.errors.is_empty(), "{prog_dup:?}");
    if tmp_reflink {
        assert_eq!(prog_dup.copied_bytes, 0);
    } else {
        assert_eq!(prog_dup.copied_bytes, dup_sealed_bytes.len() as u64);
    }
    let d_sdup = c.lookup(1, FileId::ROOT, "iso-sealed-dup").unwrap();
    let f_sda = c.lookup(1, d_sdup, "dup-a.bin").unwrap();
    let f_sdb = c.lookup(1, d_sdup, "dup-b.bin").unwrap();
    let k_sda = ObjectKey::new(f_sda, c.attr(1, f_sda).unwrap().generation);
    let k_sdb = ObjectKey::new(f_sdb, c.attr(1, f_sdb).unwrap().generation);
    assert_ne!(
        std::fs::symlink_metadata(store1.path(k_sda)).unwrap().ino(),
        std::fs::symlink_metadata(store1.path(k_sdb)).unwrap().ino(),
        "duplicate in-import sealed files must own distinct store inodes"
    );

    // --- Part B: Real non-reflink filesystem (`/dev/shm` tmpfs via `add_disk`) ---
    let Ok(shm_base) = tempfile::tempdir_in("/dev/shm") else {
        eprintln!("skipped Part B: /dev/shm not available");
        return;
    };
    let shm_disk_dir = shm_base.path().join("disk");
    std::fs::create_dir_all(&shm_disk_dir).unwrap();
    let shm_store_id = c
        .node(1)
        .placer
        .add_disk("n1", shm_disk_dir.to_str().unwrap(), None)
        .await
        .unwrap();
    let shm_store = c.node(1).data.store_for(shm_store_id).unwrap();

    // B1: 1 GiB sparse file with external `st_nlink == 2` on non-reflink tmpfs.
    // Must NOT silently full-copy 1 GiB: keeps hard link and emits a warning.
    let b1_src = shm_base.path().join("b1-src");
    let b1_ext = shm_base.path().join("b1-outside");
    std::fs::create_dir_all(&b1_src).unwrap();
    std::fs::create_dir_all(&b1_ext).unwrap();
    let big_path = b1_src.join("big-1gib.bin");
    {
        let mut f = std::fs::File::create(&big_path).unwrap();
        f.write_all(b"HEADER-1GIB").unwrap();
        f.seek(SeekFrom::Start((1u64 << 30) - 16)).unwrap();
        f.write_all(b"TRAILER-1GIB----").unwrap();
        f.set_len(1u64 << 30).unwrap();
    }
    let big_ext_path = b1_ext.join("big-1gib-ext.bin");
    std::fs::hard_link(&big_path, &big_ext_path).unwrap();
    let big_orig_ino = std::fs::metadata(&big_path).unwrap().ino();
    assert_eq!(std::fs::metadata(&big_path).unwrap().nlink(), 2);

    let (prog, job) = run_imp(ImportOptions {
        src: b1_src.clone(),
        dst: "/shm-b1".into(),
        r#move: true,
        seal: SealMode::None,
        copy: false,
    })
    .await;
    assert!(prog.errors.is_empty(), "{prog:?}");
    assert_eq!(prog.files, 1);
    assert_eq!(
        prog.copied_bytes, 0,
        "external nlink==2 on non-reflink FS must NOT silently copy 1 GiB"
    );
    assert!(
        job.notes
            .iter()
            .any(|n| n.contains("external hard links") && n.contains("non-reflink")),
        "expected external hard-link warning note, got {:?}",
        job.notes
    );
    let b1_dst = c.lookup(1, FileId::ROOT, "shm-b1").unwrap();
    let f_big = c.lookup(1, b1_dst, "big-1gib.bin").unwrap();
    let k_big = ObjectKey::new(f_big, c.attr(1, f_big).unwrap().generation);
    let m_big = std::fs::symlink_metadata(shm_store.path(k_big)).unwrap();
    assert_eq!(m_big.ino(), big_orig_ino);
    assert_eq!(m_big.len(), 1u64 << 30);
    assert_eq!(m_big.nlink(), 2);
    assert!(!b1_src.exists());
    assert!(big_ext_path.exists());

    // B2: duplicate `a.bin` + `b.bin` in the same import on non-reflink tmpfs.
    // Second link MUST copy to a distinct store inode and report copied bytes.
    let b2_src = shm_base.path().join("b2-src");
    std::fs::create_dir_all(&b2_src).unwrap();
    let payload_64k = vec![0x42u8; 64 << 10];
    std::fs::write(b2_src.join("a.bin"), &payload_64k).unwrap();
    std::fs::hard_link(b2_src.join("a.bin"), b2_src.join("b.bin")).unwrap();

    let (prog, job) = run_imp(ImportOptions {
        src: b2_src.clone(),
        dst: "/shm-b2".into(),
        r#move: true,
        seal: SealMode::None,
        copy: false,
    })
    .await;
    assert!(prog.errors.is_empty(), "{prog:?}");
    assert_eq!(prog.files, 2);
    assert_eq!(
        prog.copied_bytes,
        payload_64k.len() as u64,
        "duplicate in-import inode on non-reflink FS must copy second file"
    );
    assert!(
        job.notes
            .iter()
            .any(|n| n.contains("65536 bytes") && n.contains("shared-inode")),
        "expected copied bytes note, got {:?}",
        job.notes
    );
    assert!(
        !job.notes.iter().any(|n| n.contains("external hard links")),
        "same---move duplicate pair must NOT emit external hard-link warning: {:?}",
        job.notes
    );
    let b2_dst = c.lookup(1, FileId::ROOT, "shm-b2").unwrap();
    let fa2 = c.lookup(1, b2_dst, "a.bin").unwrap();
    let fb2 = c.lookup(1, b2_dst, "b.bin").unwrap();
    let ka2 = ObjectKey::new(fa2, c.attr(1, fa2).unwrap().generation);
    let kb2 = ObjectKey::new(fb2, c.attr(1, fb2).unwrap().generation);
    let ma2 = std::fs::symlink_metadata(shm_store.path(ka2)).unwrap();
    let mb2 = std::fs::symlink_metadata(shm_store.path(kb2)).unwrap();
    assert_ne!(
        ma2.ino(),
        mb2.ino(),
        "non-reflink duplicate import must assign distinct store inodes"
    );
    assert_eq!(ma2.nlink(), 1);
    assert_eq!(mb2.nlink(), 1);
    // Overwriting `a`'s store object on disk proves zero inode sharing with `b`.
    {
        let mut f = shm_store.open_write(ka2).unwrap();
        f.write_all(b"CORRUPT-A").unwrap();
    }
    assert_eq!(read_all_file(&c, 1, fb2).await, payload_64k);

    // B3: free-space check BEFORE copying refuses duplicate copy cleanly.
    let b3_src = shm_base.path().join("b3-src");
    std::fs::create_dir_all(&b3_src).unwrap();
    let payload_1m = vec![0x7au8; 1 << 20];
    std::fs::write(b3_src.join("x.bin"), &payload_1m).unwrap();
    std::fs::hard_link(b3_src.join("x.bin"), b3_src.join("y.bin")).unwrap();
    shm_store.set_free(Some(4096));
    let (prog, _) = run_imp(ImportOptions {
        src: b3_src.clone(),
        dst: "/shm-b3".into(),
        r#move: true,
        seal: SealMode::None,
        copy: false,
    })
    .await;
    shm_store.set_free(None);
    assert_eq!(prog.files, 1, "first link succeeds: {prog:?}");
    assert_eq!(
        prog.errors.len(),
        1,
        "second link must fail free-space check before copying: {prog:?}"
    );
    assert_eq!(
        prog.copied_bytes, 0,
        "must fail free-space check BEFORE writing any copied bytes"
    );
    assert!(
        b3_src.join("x.bin").exists() || b3_src.join("y.bin").exists(),
        "un-imported duplicate source must remain intact on disk"
    );

    // B4: re-importing a file whose inode ALREADY belongs to a store object on
    // non-reflink tmpfs copies it to a distinct inode instead of aliasing two
    // store objects together.
    let b4_src = shm_base.path().join("b4-src");
    std::fs::create_dir_all(&b4_src).unwrap();
    let payload_32k = vec![0x33u8; 32 << 10];
    std::fs::write(b4_src.join("model.bin"), &payload_32k).unwrap();
    let (p1, _) = run_imp(ImportOptions {
        src: b4_src.clone(),
        dst: "/shm-b4-first".into(),
        r#move: false,
        seal: SealMode::All,
        copy: false,
    })
    .await;
    assert!(p1.errors.is_empty(), "{p1:?}");
    assert_eq!(p1.copied_bytes, 0);
    assert_eq!(
        std::fs::metadata(b4_src.join("model.bin")).unwrap().nlink(),
        2
    );

    let (p2, job2) = run_imp(ImportOptions {
        src: b4_src.clone(),
        dst: "/shm-b4-second".into(),
        r#move: false,
        seal: SealMode::None,
        copy: false,
    })
    .await;
    assert!(p2.errors.is_empty(), "{p2:?}");
    assert_eq!(p2.files, 1);
    assert_eq!(
        p2.copied_bytes,
        payload_32k.len() as u64,
        "re-importing an inode already in the store must copy on non-reflink FS"
    );
    assert!(
        job2.notes
            .iter()
            .any(|n| n.contains("32768 bytes") && n.contains("shared-inode")),
        "expected copied bytes note, got {:?}",
        job2.notes
    );
    let d1 = c.lookup(1, FileId::ROOT, "shm-b4-first").unwrap();
    let d2 = c.lookup(1, FileId::ROOT, "shm-b4-second").unwrap();
    let f1 = c.lookup(1, d1, "model.bin").unwrap();
    let f2 = c.lookup(1, d2, "model.bin").unwrap();
    let k1 = ObjectKey::new(f1, c.attr(1, f1).unwrap().generation);
    let k2 = ObjectKey::new(f2, c.attr(1, f2).unwrap().generation);
    assert_ne!(
        std::fs::symlink_metadata(shm_store.path(k1)).unwrap().ino(),
        std::fs::symlink_metadata(shm_store.path(k2)).unwrap().ino(),
        "second store object must own a distinct inode from first store object"
    );

    // B5a (#1606 NIT 1): `hf import` (zero FUSE, `move: false, mount_hub: None`)
    // surfaces non-reflink shared-inode copy notes through `import_entries`
    // into `ClusterJob.notes`.
    let hf_root = shm_base.path().join("hf-dup");
    let hf_repo = hf_root.join("hub/models--org--dupblobs");
    std::fs::create_dir_all(hf_repo.join("blobs")).unwrap();
    std::fs::create_dir_all(hf_repo.join("snapshots/c1")).unwrap();
    std::fs::create_dir_all(hf_repo.join("refs")).unwrap();
    let blob_32k = vec![0x55u8; 32 << 10];
    std::fs::write(hf_repo.join("blobs/etag-a"), &blob_32k).unwrap();
    std::fs::hard_link(hf_repo.join("blobs/etag-a"), hf_repo.join("blobs/etag-b")).unwrap();
    std::os::unix::fs::symlink("../../blobs/etag-a", hf_repo.join("snapshots/c1/a.bin")).unwrap();
    std::os::unix::fs::symlink("../../blobs/etag-b", hf_repo.join("snapshots/c1/b.bin")).unwrap();
    std::fs::write(hf_repo.join("refs/main"), b"c1").unwrap();

    let hf_id = c
        .node(1)
        .placer
        .hf_import(nest_place::hfimport::HfImportOptions {
            src: hf_root.clone(),
            hub: "/hub".into(),
            mount_hub: None,
            hf: None,
            r#move: false,
            copy: false,
            spread: false,
            archive: None,
        });
    c.eventually("hf_import finished", Duration::from_secs(20), |c| {
        c.node(1).placer.job(hf_id).is_some_and(|j| j.finished)
    })
    .await;
    let hf_prog = c.node(1).placer.import_progress(hf_id).unwrap();
    let hf_job = c.node(1).placer.job(hf_id).unwrap();
    assert!(hf_job.error.is_none(), "hf_import error: {hf_job:?}");
    assert_eq!(hf_prog.copied_bytes, blob_32k.len() as u64);
    assert!(
        hf_job
            .notes
            .iter()
            .any(|n| n.contains("32768 bytes") && n.contains("shared-inode")),
        "hf import must surface shared-inode copy notes in ClusterJob.notes, got {:?}",
        hf_job.notes
    );

    // B5b (#1606 NIT 1): midway failure during `import --move` still emits
    // copy notes for copies completed before the error return.
    #[cfg(debug_assertions)]
    {
        let b5_src = shm_base.path().join("b5-err");
        std::fs::create_dir_all(&b5_src).unwrap();
        let p_a = b5_src.join("dup-a.bin");
        let p_b = b5_src.join("dup-b.bin");
        std::fs::write(&p_a, &blob_32k).unwrap();
        std::fs::hard_link(&p_a, &p_b).unwrap();
        let swap_a = p_a.clone();
        let swap_b = p_b.clone();
        let swap_dir = shm_base.path().join("b5-swap-tmp");
        std::fs::create_dir_all(&swap_dir).unwrap();
        *shm_store.after_rename.0.lock().unwrap() = Some(Box::new(move || {
            let tmp_a = swap_dir.join("new-a");
            let tmp_b = swap_dir.join("new-b");
            let _ = std::fs::write(&tmp_a, b"tampered-a");
            let _ = std::fs::write(&tmp_b, b"tampered-b");
            let _ = std::fs::rename(&tmp_a, &swap_a);
            let _ = std::fs::rename(&tmp_b, &swap_b);
        }));
        let (_prog_err, job_err) = run_imp(ImportOptions {
            src: b5_src.clone(),
            dst: "/shm-b5-err".into(),
            r#move: true,
            seal: SealMode::None,
            copy: false,
        })
        .await;
        assert!(
            job_err.error.is_some(),
            "source tamper before unlink must fail the import job: {job_err:?}"
        );
        assert!(
            job_err
                .notes
                .iter()
                .any(|n| n.contains("32768 bytes") && n.contains("shared-inode")),
            "midway-failed import must STILL emit shared-inode copy notes, got {:?}",
            job_err.notes
        );
    }
}

/// Regression test for #1606 NIT 3 (`hfimport --spread --move` `st_ctime` race):
/// `DataNode::drain_ops()` waits for queued asynchronous `ObjOp::Delete` unlinks
/// triggered by `evict_from_batch` / `RetireReplica` so a hard-linked source
/// file's `st_nlink` and `st_ctime` have completely settled before `drain_ops()`
/// returns.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn drain_ops_waits_for_eviction_unlink_of_hard_linked_source() {
    use std::os::unix::fs::MetadataExt;

    let c = TestCluster::start(3).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let tmp = tempfile::tempdir().unwrap();
    let src_dir = tmp.path().join("spread-src");
    std::fs::create_dir_all(&src_dir).unwrap();
    let src_file = src_dir.join("blob.bin");
    std::fs::write(&src_file, vec![0xabu8; 64 << 10]).unwrap();

    let j = c.node(1).placer.import(ImportOptions {
        src: src_dir.clone(),
        dst: "/drain-test".into(),
        r#move: false,
        seal: SealMode::All,
        copy: false,
    });
    c.eventually("import done", Duration::from_secs(15), |c| {
        c.node(1).placer.job(j).is_some_and(|j| j.finished)
    })
    .await;
    let dir_id = c.lookup(1, FileId::ROOT, "drain-test").unwrap();
    let fid = c.lookup(1, dir_id, "blob.bin").unwrap();
    let key = ObjectKey::new(fid, c.attr(1, fid).unwrap().generation);
    assert_eq!(std::fs::metadata(&src_file).unwrap().nlink(), 2);

    // Replicate to n2, inject a 60ms delay into n1's `before_delete` hook so
    // the background `ObjOp::Delete` unlink lags behind `evict_from_batch`, and
    // verify `drain_ops()` waits until the hard-linked store object is unlinked.
    c.converge().await;
    assert!(c.node(2).vfs.replicate_here(fid).await.unwrap() > 0);
    let store1 = c.node(1).data.store().clone();
    *store1.before_delete.0.lock().unwrap() = Some(Box::new(|| {
        std::thread::sleep(Duration::from_millis(60));
    }));
    let res = c
        .node(1)
        .vfs
        .evict_from_batch(&[fid], NodeId(1).live_store())
        .await;
    assert_eq!(res.len(), 1);
    assert!(res[0].as_ref().is_ok_and(|&ok| ok), "{res:?}");

    c.node(1).data.meta().barrier().await.unwrap();
    c.node(1).data.drain_ops().await;

    assert!(
        !store1.exists(key),
        "drain_ops() must wait for queued ObjOp::Delete to unlink store object"
    );
    assert_eq!(
        std::fs::metadata(&src_file).unwrap().nlink(),
        1,
        "source st_nlink/st_ctime must be settled before drain_ops() returns"
    );
}

/// Zero-FUSE local NVMe benchmark for 5,000 clean 4 KiB files (`--move` and
/// non-`--move`, comparing sealed hard-link and unsealed reflink):
/// `cargo test -p nest-testkit --test wal_checkpoint_setting bench_import_5000_clean_4k_files -- --ignored --nocapture`
/// Regression test for #1603 (Part 1, #52611):
/// Checkpoint-gated delete holding keeps old replicas on disk across
/// truncating rewrite, non-truncating rewrite, rename-over, unlink, and
/// `ReplicaInvalidated` (on both voters and non-voting learners) with ZERO
/// synchronous fsyncs while `meta.sqlite` has not yet checkpointed the
/// invalidating commit; then releases and unlinks every held replica promptly
/// once periodic checkpointing advances (zero leaked orphans).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn checkpoint_gated_deletes_hold_rewrite_rename_over_unlink_and_invalidation_until_checkpoint()
 {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;
    c.add_offgrid_at(4).await;
    c.eventually(
        "learner serving in learner mode",
        Duration::from_secs(10),
        |c| {
            c.node(4).data.caught_up()
                && c.node(4).data.lease_valid()
                && c.node(4).meta.is_learner_durability()
        },
    )
    .await;

    // Create baseline files and replicate `rw-trunc.bin` to voter 2 + learner 4.
    let f_trunc = write_stable_file(&c, 1, "rw-trunc.bin", b"old-trunc-bytes").await;
    let f_inplace = write_stable_file(&c, 1, "rw-inplace.bin", b"old-inplace-bytes").await;
    let f_target = write_stable_file(&c, 1, "rename-target.bin", b"old-target-bytes").await;
    let _f_src = write_stable_file(&c, 1, "rename-src.bin", b"new-src-bytes").await;
    let f_unlink = write_stable_file(&c, 1, "unlink-me.bin", b"old-unlink-bytes").await;
    c.converge().await;
    assert!(c.node(2).vfs.replicate_here(f_trunc).await.unwrap() > 0);
    assert!(c.node(4).vfs.replicate_here(f_trunc).await.unwrap() > 0);
    c.converge().await;

    let k_trunc = ObjectKey::new(f_trunc, c.attr(1, f_trunc).unwrap().generation);
    let k_inplace = ObjectKey::new(f_inplace, c.attr(1, f_inplace).unwrap().generation);
    let k_target = ObjectKey::new(f_target, c.attr(1, f_target).unwrap().generation);
    let k_unlink = ObjectKey::new(f_unlink, c.attr(1, f_unlink).unwrap().generation);

    // Sync baseline so all pre-mutation files are durable, then reset hooks.
    c.node(1).vfs.sync_metadata().await.unwrap();
    let hooks: Vec<_> = (1..=3)
        .map(|id| HookGuard::register(c.state_dir(id)))
        .collect();
    for h in &hooks {
        h.reset_stats();
    }

    // 1. Truncating rewrite of `rw-trunc.bin` from node 2 (invalidates n1, n2, learner n4).
    let (fh, _) = c
        .node(2)
        .vfs
        .open(f_trunc, oflags::WRONLY | oflags::TRUNC)
        .await
        .unwrap();
    c.node(2)
        .vfs
        .write(fh, 0, b"new-trunc".to_vec())
        .await
        .unwrap();
    c.node(2).vfs.release(fh, None).await;
    c.eventually("rw-trunc stable", Duration::from_secs(5), |c| {
        c.attr(1, f_trunc)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation > k_trunc.generation)
    })
    .await;

    // 2. Non-truncating partial rewrite of `rw-inplace.bin` on sole holder n1.
    let (fh, _) = c.node(1).vfs.open(f_inplace, oflags::WRONLY).await.unwrap();
    c.node(1).vfs.write(fh, 0, b"NEW".to_vec()).await.unwrap();
    c.node(1).vfs.release(fh, None).await;
    c.eventually("rw-inplace stable", Duration::from_secs(5), |c| {
        c.attr(1, f_inplace)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation > k_inplace.generation)
    })
    .await;

    // 3. Rename-over `rename-src.bin` -> `rename-target.bin`.
    c.node(1)
        .vfs
        .rename(
            FileId::ROOT,
            b"rename-src.bin",
            FileId::ROOT,
            b"rename-target.bin",
            nest_meta::RenameFlags::default(),
        )
        .await
        .unwrap();

    // 4. Unlink `unlink-me.bin`.
    c.node(1)
        .vfs
        .unlink(FileId::ROOT, b"unlink-me.bin")
        .await
        .unwrap();
    c.converge().await;

    // Wait until orphans finish releasing in metadata (`FileDeleted` applied).
    c.eventually(
        "unlinked and overwritten files deleted in metadata",
        Duration::from_secs(5),
        |c| c.attr(1, f_target).is_none() && c.attr(1, f_unlink).is_none(),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Steady-state throughput: ZERO synchronous fsyncs on any voter!
    for (idx, h) in hooks.iter().enumerate() {
        let st = h.stats();
        assert_eq!(
            st.total_fsyncs(),
            0,
            "voter {}: rewrite/rename-over/unlink must NOT synchronously fsync: {st:?}",
            idx + 1
        );
    }

    // Every invalidated old replica is IMMEDIATELY fenced (never servable) yet
    // STILL INTACT on disk across voters n1, n2 AND learner n4!
    assert!(!c.node(1).data.servable(k_trunc));
    assert!(!c.node(2).data.servable(k_trunc));
    assert!(!c.node(4).data.servable(k_trunc));
    assert!(!c.node(1).data.servable(k_inplace));
    assert!(!c.node(1).data.servable(k_target));
    assert!(!c.node(1).data.servable(k_unlink));

    assert!(c.node(1).data.store().exists(k_trunc));
    assert!(c.node(2).data.store().exists(k_trunc));
    assert!(c.node(4).data.store().exists(k_trunc));
    assert!(c.node(1).data.store().exists(k_inplace));
    assert!(c.node(1).data.store().exists(k_target));
    assert!(c.node(1).data.store().exists(k_unlink));
    assert_eq!(
        std::fs::read(c.node(1).data.store().path(k_inplace)).unwrap(),
        b"old-inplace-bytes",
        "non-truncating rewrite must keep old generation bytes unmodified before checkpoint"
    );
    assert!(c.node(1).data.held_delete_count() >= 4);
    assert!(c.node(2).data.held_delete_count() >= 1);
    assert!(c.node(4).data.held_delete_count() >= 1);

    // Trigger natural periodic checkpointing by setting `wal-checkpoint-secs = 1`
    // live (NO manual `sync_metadata()`!).
    c.node(1)
        .meta
        .propose(Command::SetSetting {
            name: Setting::WalCheckpointSecs.name().into(),
            value: Some(1),
        })
        .await
        .unwrap();

    // After voters' periodic checkpoints advance past the deleting commits,
    // EVERY held replica on voters AND learner n4 is promptly unlinked (zero orphans!).
    c.eventually(
        "all held replicas unlinked after periodic checkpoint",
        Duration::from_secs(10),
        |c| {
            !c.node(1).data.store().exists(k_trunc)
                && !c.node(2).data.store().exists(k_trunc)
                && !c.node(4).data.store().exists(k_trunc)
                && !c.node(1).data.store().exists(k_inplace)
                && !c.node(1).data.store().exists(k_target)
                && !c.node(1).data.store().exists(k_unlink)
                && c.node(1).data.held_delete_count() == 0
                && c.node(2).data.held_delete_count() == 0
                && c.node(4).data.held_delete_count() == 0
        },
    )
    .await;

    // Live files keep their new contents intact.
    assert_eq!(read_all_file(&c, 1, f_trunc).await, b"new-trunc");
    assert_eq!(read_all_file(&c, 1, f_inplace).await, b"NEW-inplace-bytes");
    let renamed = c.lookup(1, FileId::ROOT, "rename-target.bin").unwrap();
    assert_eq!(read_all_file(&c, 1, renamed).await, b"new-src-bytes");
}

/// Regression test for #1603 (Part 1, #52611):
/// Simultaneous all-host power cut BEFORE `meta.sqlite` checkpoints a
/// truncating rewrite, non-truncating partial rewrite, rename-over, unlink,
/// and raw `ReplicaInvalidated` (`RetireReplica` / `RetireListing`):
/// every live replica referenced by the recovered pre-checkpoint metadata stays
/// 100% intact on disk with `rep.lost() == 0` and exact original bytes!
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn all_host_power_cut_before_checkpoint_preserves_rewrite_rename_over_unlink_and_invalidation_replicas()
 {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // Build a durable baseline across all 3 hosts.
    let f_trunc = write_stable_file(&c, 1, "rw-trunc.bin", b"OLD-TRUNC-PAYLOAD").await;
    let f_inplace = write_stable_file(&c, 1, "rw-inplace.bin", b"OLD-INPLACE-PAYLOAD").await;
    let f_target = write_stable_file(&c, 1, "target.bin", b"OLD-TARGET-PAYLOAD").await;
    let _f_src = write_stable_file(&c, 1, "src.bin", b"NEW-SRC-PAYLOAD").await;
    let f_unlink = write_stable_file(&c, 1, "unlinked.bin", b"OLD-UNLINKED-PAYLOAD").await;
    let f_retire = write_stable_file(&c, 1, "retired.bin", b"OLD-RETIRED-PAYLOAD").await;
    c.converge().await;
    assert!(c.node(2).vfs.replicate_here(f_trunc).await.unwrap() > 0);
    assert!(c.node(2).vfs.replicate_here(f_retire).await.unwrap() > 0);
    c.converge().await;

    let k_trunc = ObjectKey::new(f_trunc, c.attr(1, f_trunc).unwrap().generation);
    let k_inplace = ObjectKey::new(f_inplace, c.attr(1, f_inplace).unwrap().generation);
    let k_target = ObjectKey::new(f_target, c.attr(1, f_target).unwrap().generation);
    let k_unlink = ObjectKey::new(f_unlink, c.attr(1, f_unlink).unwrap().generation);
    let k_retire = ObjectKey::new(f_retire, c.attr(1, f_retire).unwrap().generation);

    // Orderly stop + save + restart so baseline metadata is checkpointed/durable
    // in `meta.sqlite` on all 3 voters and subsequent WAL frames are cleanly unsynced.
    for id in 1..=3 {
        c.stop(id).await;
    }
    c.restart_many(&[1, 2, 3]).await;
    c.eventually("voters back", Duration::from_secs(15), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;
    // Checkpoint once at baseline so main `meta.sqlite` holds every baseline file,
    // then reset to 3600 s so no subsequent mutation is checkpointed.
    c.node(1)
        .meta
        .propose(Command::SetSetting {
            name: Setting::WalCheckpointSecs.name().into(),
            value: Some(1),
        })
        .await
        .unwrap();
    c.converge().await;
    let base_idx = c.node(1).meta.applied_index();
    c.eventually(
        "all voters checkpointed baseline",
        Duration::from_secs(5),
        |c| (1..=3).all(|id| c.node(id).meta.local_durable_meta_index() >= base_idx),
    )
    .await;
    c.node(1)
        .meta
        .propose(Command::SetSetting {
            name: Setting::WalCheckpointSecs.name().into(),
            value: Some(3600),
        })
        .await
        .unwrap();
    c.converge().await;

    let hooks: Vec<_> = (1..=3)
        .map(|id| HookGuard::register(c.state_dir(id)))
        .collect();
    for h in &hooks {
        h.reset_stats();
    }

    // Perform ALL 5 destructive metadata operations WITHOUT any fsync / sync_metadata:
    // 1. Truncating rewrite of `rw-trunc.bin` on n2.
    let (fh, _) = c
        .node(2)
        .vfs
        .open(f_trunc, oflags::WRONLY | oflags::TRUNC)
        .await
        .unwrap();
    c.node(2)
        .vfs
        .write(fh, 0, b"NEW-TRUNC".to_vec())
        .await
        .unwrap();
    c.node(2).vfs.release(fh, None).await;
    c.eventually("rw-trunc stable", Duration::from_secs(5), |c| {
        c.attr(1, f_trunc)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation > k_trunc.generation)
    })
    .await;

    // 2. Non-truncating partial rewrite of `rw-inplace.bin` on sole holder n1.
    let (fh, _) = c.node(1).vfs.open(f_inplace, oflags::WRONLY).await.unwrap();
    c.node(1).vfs.write(fh, 0, b"NEW".to_vec()).await.unwrap();
    c.node(1).vfs.release(fh, None).await;
    c.eventually("rw-inplace stable", Duration::from_secs(5), |c| {
        c.attr(1, f_inplace)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation > k_inplace.generation)
    })
    .await;

    // 3. Rename-over `src.bin` -> `target.bin`.
    c.node(1)
        .vfs
        .rename(
            FileId::ROOT,
            b"src.bin",
            FileId::ROOT,
            b"target.bin",
            nest_meta::RenameFlags::default(),
        )
        .await
        .unwrap();

    // 4. Unlink `unlinked.bin`.
    c.node(1)
        .vfs
        .unlink(FileId::ROOT, b"unlinked.bin")
        .await
        .unwrap();

    // 5. Raw `ReplicaInvalidated` via direct retirement command (no evict barrier).
    let retire_cmd = {
        let r = c.node(1).meta.open_reader().unwrap();
        nest_meta::query::retirement(
            &r,
            f_retire,
            k_retire.generation,
            NodeId(1).live_store(),
            false,
        )
        .unwrap()
    };
    c.node(1).meta.propose(retire_cmd).await.unwrap();
    c.converge().await;
    c.eventually("orphans released", Duration::from_secs(5), |c| {
        c.attr(1, f_target).is_none() && c.attr(1, f_unlink).is_none()
    })
    .await;

    // Confirm ZERO checkpoints/syncs ran and ALL old objects are still on disk.
    for (idx, h) in hooks.iter().enumerate() {
        let st = h.stats();
        assert_eq!(
            st.total_fsyncs(),
            0,
            "voter {}: unexpected fsync before power cut: {st:?}",
            idx + 1
        );
    }
    assert!(c.node(1).data.store().exists(k_trunc));
    assert!(c.node(2).data.store().exists(k_trunc));
    assert!(c.node(1).data.store().exists(k_inplace));
    assert!(c.node(1).data.store().exists(k_target));
    assert!(c.node(1).data.store().exists(k_unlink));
    assert!(c.node(1).data.store().exists(k_retire));

    // Simulate simultaneous all-host power cut BEFORE checkpoint: drop EVERY
    // unsynced `-wal` and `-shm` while preserving the live `objects/` on disk.
    let snaps_dir = tempfile::tempdir().unwrap();
    let mut snaps = Vec::new();
    for id in 1..=3u64 {
        let snap = snaps_dir.path().join(format!("n{id}"));
        copy_durable_state_no_shm(&c.state_dir(id), &snap, false, false);
        snaps.push(snap);
    }
    for id in 1..=3u64 {
        c.power_loss(id, Some(&snaps[(id - 1) as usize])).await;
    }

    c.restart_many(&[1, 2, 3]).await;
    c.wait_leader().await;
    c.converge().await;

    // Recovery MUST find every pre-checkpoint live replica intact on disk:
    // ZERO data loss (`rep.lost() == 0`) and exact original bytes on all 5 files!
    for id in 1..=3u64 {
        let rep = c.node(id).recovery.as_ref().expect("recovery fsck ran");
        assert_eq!(
            rep.lost(),
            0,
            "voter {id}: power cut before checkpoint lost data: {rep:?}"
        );
    }
    assert_eq!(read_all_file(&c, 1, f_trunc).await, b"OLD-TRUNC-PAYLOAD");
    assert_eq!(
        read_all_file(&c, 1, f_inplace).await,
        b"OLD-INPLACE-PAYLOAD"
    );
    assert_eq!(read_all_file(&c, 1, f_target).await, b"OLD-TARGET-PAYLOAD");
    assert_eq!(
        read_all_file(&c, 1, f_unlink).await,
        b"OLD-UNLINKED-PAYLOAD"
    );
    assert_eq!(read_all_file(&c, 1, f_retire).await, b"OLD-RETIRED-PAYLOAD");
    assert!(
        c.node(1).data.store().exists(k_retire),
        "n1's retired replica must still be intact after pre-checkpoint rollback"
    );
}

/// Regression test for #1603 (Part 1):
/// `DataNode::drain_ops()` cleanly syncs and drains held deletes without
/// deadlocking, and `reserve_room` ENOSPC pressure triggers held-delete
/// reclamation cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn drain_ops_flushes_held_deletes_without_deadlock_and_enospc_reclaims_held_space() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let f1 = write_stable_file(&c, 1, "drain-me.bin", b"drain-payload").await;
    let k1 = ObjectKey::new(f1, c.attr(1, f1).unwrap().generation);
    c.node(1)
        .vfs
        .unlink(FileId::ROOT, b"drain-me.bin")
        .await
        .unwrap();
    c.eventually("f1 deleted in metadata", Duration::from_secs(5), |c| {
        c.attr(1, f1).is_none()
    })
    .await;
    assert!(
        c.node(1).data.store().exists(k1) && c.node(1).data.has_held_deletes(),
        "f1 delete must be held under 3600 s interval before drain_ops()"
    );

    tokio::time::timeout(Duration::from_secs(5), c.node(1).data.drain_ops())
        .await
        .expect("drain_ops() must never deadlock");
    assert!(
        !c.node(1).data.store().exists(k1),
        "drain_ops() must durably release and unlink held delete"
    );
    assert_eq!(c.node(1).data.held_delete_count(), 0);

    // Space-pressure path: unlink f2 (held under 3600 s interval), set tight
    // reserve so `owner_mutate` sees ENOSPC on `reserve_room` -> flushes held
    // deletes cleanly before retrying (and still reports NoSpace when fixed
    // free remains below reserve).
    let f2 = write_stable_file(&c, 1, "reclaim-me.bin", &[0x7au8; 4096]).await;
    let k2 = ObjectKey::new(f2, c.attr(1, f2).unwrap().generation);
    let f3 = write_stable_file(&c, 1, "writer.bin", b"init").await;
    c.node(1)
        .vfs
        .unlink(FileId::ROOT, b"reclaim-me.bin")
        .await
        .unwrap();
    c.eventually("f2 deleted in metadata", Duration::from_secs(5), |c| {
        c.attr(1, f2).is_none()
    })
    .await;
    assert!(c.node(1).data.store().exists(k2) && c.node(1).data.has_held_deletes());

    let store1 = c.node(1).data.store().clone();
    store1.set_reserve(1024);
    store1.set_free(Some(512));
    let (fh, _) = c.node(1).vfs.open(f3, oflags::WRONLY).await.unwrap();
    let err = c
        .node(1)
        .vfs
        .write(fh, 0, vec![1u8; 1024])
        .await
        .unwrap_err();
    assert_eq!(err, NestError::NoSpace);
    c.node(1).vfs.release(fh, None).await;
    store1.set_free(None);
    store1.set_reserve(0);
    assert!(
        !store1.exists(k2),
        "ENOSPC on reserve_room must flush and unlink held deletes to reclaim space"
    );
}

/// Copy a live node's state directory mimicking an abrupt daemon `SIGKILL`
/// (OS stays up, so un-fsynced `-wal` files in page cache, `staging/`,
/// `objects/`, and `run.json` with `clean: false` + current `boot_id` survive;
/// only volatile `-shm` index files are omitted so SQLite replays `-wal`).
fn copy_daemon_kill_state(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap().flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str.ends_with("-shm") {
            continue;
        }
        let dest = to.join(&name);
        if path.is_dir() {
            copy_daemon_kill_state(&path, &dest);
        } else if path.is_file() {
            std::fs::copy(&path, &dest).unwrap();
        }
    }
}

/// Checkpoint baseline metadata durably across voters `1..=3`, then switch
/// `wal-checkpoint-secs` back to `3600` so subsequent commits stay unsynced.
async fn checkpoint_baseline_and_freeze(c: &TestCluster) {
    c.node(1)
        .meta
        .propose(Command::SetSetting {
            name: Setting::WalCheckpointSecs.name().into(),
            value: Some(1),
        })
        .await
        .unwrap();
    c.converge().await;
    let base_idx = c.node(1).meta.applied_index();
    c.eventually(
        "all voters checkpointed baseline",
        Duration::from_secs(10),
        |c| (1..=3).all(|id| c.node(id).meta.local_durable_meta_index() >= base_idx),
    )
    .await;
    c.node(1)
        .meta
        .propose(Command::SetSetting {
            name: Setting::WalCheckpointSecs.name().into(),
            value: Some(3600),
        })
        .await
        .unwrap();
    c.converge().await;
}

/// Regression test for #1603 R2 (#5 + shared-inode isolation via Prepare):
/// - Unsealing a file succeeds even while another holder is offline (unlike
///   the removed `isolate_before_unseal` RPC).
/// - Opening an unsealed hard-linked store object (`st_nlink > 1`) for
///   non-truncating rewrite isolates it in `Prepare` via staged CoW reflink
///   on btrfs or staged copy on `/dev/shm` tmpfs, leaving sealed twins and
///   external hard-linked sources 100% byte-intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn unseal_succeeds_with_offline_holder_and_rewrite_isolates_shared_inode() {
    use std::os::unix::fs::MetadataExt;

    let mut c = TestCluster::start(3).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // --- Part A: unseal succeeds with offline holder + btrfs reflink isolation ---
    let ext_dir = tempfile::tempdir().unwrap();
    let payload_a = vec![0x33u8; 512 << 10];
    let ext_a = ext_dir.path().join("model.safetensors");
    let ext_a_link = ext_dir.path().join("model-hardlink.safetensors");
    std::fs::write(&ext_a, &payload_a).unwrap();
    std::fs::hard_link(&ext_a, &ext_a_link).unwrap();
    let orig_ino_a = std::fs::symlink_metadata(&ext_a).unwrap().ino();

    let src_a_dir = ext_dir.path().join("import-a");
    std::fs::create_dir_all(&src_a_dir).unwrap();
    std::fs::hard_link(&ext_a, src_a_dir.join("twin-a.bin")).unwrap();

    let job_a = c.node(1).placer.import(ImportOptions {
        src: src_a_dir.clone(),
        dst: "/unseal-btrfs-a".into(),
        r#move: false,
        seal: SealMode::All,
        copy: false,
    });
    c.eventually("btrfs sealed import done", Duration::from_secs(15), |c| {
        c.node(1)
            .placer
            .import_progress(job_a)
            .is_some_and(|p| p.finished)
    })
    .await;
    let prog_a = c.node(1).placer.import_progress(job_a).unwrap();
    assert!(prog_a.errors.is_empty(), "{prog_a:?}");
    assert_eq!(prog_a.copied_bytes, 0);

    let dir_a = c.lookup(1, FileId::ROOT, "unseal-btrfs-a").unwrap();
    let twin_a = c.lookup(1, dir_a, "twin-a.bin").unwrap();
    let key_a = ObjectKey::new(twin_a, c.attr(1, twin_a).unwrap().generation);
    let store1 = c.node(1).data.store().clone();
    assert_eq!(
        std::fs::symlink_metadata(store1.path(key_a)).unwrap().ino(),
        orig_ino_a,
        "sealed no-copy import must preserve ADR-096 shared inode"
    );

    // Replicate `twin_a` to node 2, then stop node 2 so a holder is offline.
    c.converge().await;
    assert!(c.node(2).vfs.replicate_here(twin_a).await.unwrap() > 0);
    c.converge().await;
    c.stop(2).await;

    // Unsealing MUST succeed while holder node 2 is offline (#1603 R2 #5).
    let unsealed_a = c.node(1).vfs.seal(twin_a, false).await.unwrap();
    assert!(!unsealed_a.sealed);
    c.restart(2).await;
    c.eventually("node 2 back", Duration::from_secs(10), |c| {
        c.node(2).data.caught_up() && c.node(2).data.lease_valid()
    })
    .await;

    // Create a second sealed twin `twin_b_real` sharing the exact same inode.
    let reserved = match c
        .node(1)
        .meta
        .propose(Command::ReserveFileIds { count: 1 })
        .await
        .unwrap()
    {
        nest_meta::Reply::FileIds(id) => id,
        other => panic!("{other:?}"),
    };
    let key_b_real = ObjectKey::new(reserved, Generation(1));
    std::fs::hard_link(&ext_a, store1.path(key_b_real)).unwrap();
    store1.sync_object_and_dir(key_b_real).unwrap();
    c.node(1)
        .meta
        .propose(Command::Import {
            parent: FileId::ROOT,
            name: b"twin-b-real.bin".to_vec(),
            file: reserved,
            perm: 0o644,
            size: payload_a.len() as u64,
            mtime: nest_types::Timestamp::now(),
            node: NodeId(1),
            sealed: true,
            now: nest_types::Timestamp::now(),
        })
        .await
        .unwrap();
    let twin_b_real = reserved;
    c.converge().await;

    // Mutate `twin_a` via non-truncating write -> `Prepare` clones the shared
    // inode so twin B and external hard-links stay 100% byte-intact.
    let (fh, _) = c.node(1).vfs.open(twin_a, oflags::WRONLY).await.unwrap();
    c.node(1)
        .vfs
        .write(fh, 0, b"CORRUPTION-TEST-BTRFS".to_vec())
        .await
        .unwrap();
    c.node(1).vfs.release(fh, None).await;
    c.eventually("twin_a rewrite stable", Duration::from_secs(5), |c| {
        c.attr(1, twin_a)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation > key_a.generation)
    })
    .await;

    let new_key_a = ObjectKey::new(twin_a, c.attr(1, twin_a).unwrap().generation);
    assert_eq!(store1.nlink(new_key_a).unwrap(), 1);
    assert_ne!(
        std::fs::symlink_metadata(store1.path(new_key_a))
            .unwrap()
            .ino(),
        orig_ino_a
    );
    let got_a = read_all_file(&c, 1, twin_a).await;
    assert_eq!(&got_a[..21], b"CORRUPTION-TEST-BTRFS");
    assert_eq!(read_all_file(&c, 1, twin_b_real).await, payload_a);
    assert_eq!(std::fs::read(&ext_a).unwrap(), payload_a);
    assert_eq!(std::fs::read(&ext_a_link).unwrap(), payload_a);

    // --- Part B: `/dev/shm` tmpfs (non-reflink staged copy isolation in Prepare) ---
    let Ok(shm_base) = tempfile::tempdir_in("/dev/shm") else {
        eprintln!("skipped Part B: /dev/shm not available");
        return;
    };
    let shm_disk_dir = shm_base.path().join("disk");
    std::fs::create_dir_all(&shm_disk_dir).unwrap();
    let shm_store_id = c
        .node(1)
        .placer
        .add_disk("n1", shm_disk_dir.to_str().unwrap(), None)
        .await
        .unwrap();
    let shm_store = c.node(1).data.store_for(shm_store_id).unwrap();

    let payload_shm = vec![0x66u8; 256 << 10];
    let ext_shm = shm_base.path().join("ext-shm.bin");
    let ext_shm_link = shm_base.path().join("ext-shm-link.bin");
    std::fs::write(&ext_shm, &payload_shm).unwrap();
    std::fs::hard_link(&ext_shm, &ext_shm_link).unwrap();
    let orig_ino_shm = std::fs::symlink_metadata(&ext_shm).unwrap().ino();

    let src_shm_dir = shm_base.path().join("import-shm");
    std::fs::create_dir_all(&src_shm_dir).unwrap();
    std::fs::hard_link(&ext_shm, src_shm_dir.join("twin-a-shm.bin")).unwrap();

    let job_shm = c.node(1).placer.import(ImportOptions {
        src: src_shm_dir.clone(),
        dst: "/unseal-shm-a".into(),
        r#move: false,
        seal: SealMode::All,
        copy: false,
    });
    c.eventually("shm sealed import done", Duration::from_secs(15), |c| {
        c.node(1)
            .placer
            .import_progress(job_shm)
            .is_some_and(|p| p.finished)
    })
    .await;
    let prog_shm = c.node(1).placer.import_progress(job_shm).unwrap();
    assert!(prog_shm.errors.is_empty(), "{prog_shm:?}");
    assert_eq!(prog_shm.copied_bytes, 0);

    let dir_shm = c.lookup(1, FileId::ROOT, "unseal-shm-a").unwrap();
    let twin_a_shm = c.lookup(1, dir_shm, "twin-a-shm.bin").unwrap();
    let key_a_shm = ObjectKey::new(twin_a_shm, c.attr(1, twin_a_shm).unwrap().generation);
    assert_eq!(
        std::fs::symlink_metadata(shm_store.path(key_a_shm))
            .unwrap()
            .ino(),
        orig_ino_shm,
        "sealed no-copy import on tmpfs must keep hard-linked inode"
    );

    c.converge().await;
    let unsealed_shm = c.node(2).vfs.seal(twin_a_shm, false).await.unwrap();
    assert!(!unsealed_shm.sealed);

    let (fh, _) = c
        .node(2)
        .vfs
        .open(twin_a_shm, oflags::WRONLY)
        .await
        .unwrap();
    c.node(2)
        .vfs
        .write(fh, 0, b"CORRUPTION-TEST-TMPFS".to_vec())
        .await
        .unwrap();
    c.node(2).vfs.release(fh, None).await;
    c.eventually("twin_a_shm rewrite stable", Duration::from_secs(5), |c| {
        c.attr(1, twin_a_shm)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation > key_a_shm.generation)
    })
    .await;

    let got_shm = read_all_file(&c, 1, twin_a_shm).await;
    assert_eq!(&got_shm[..21], b"CORRUPTION-TEST-TMPFS");
    assert_eq!(std::fs::read(&ext_shm).unwrap(), payload_shm);
    assert_eq!(std::fs::read(&ext_shm_link).unwrap(), payload_shm);
}

/// Regression test for #1603 R2 [BLOCKER #1]:
/// A daemon killed mid-rewrite clone (`FICLONE` / staged copy) leaves only an
/// incomplete file in `staging/`, never a truncated object at the final object
/// path. On restart, `ObjectStore::open` removes the orphan staging file and
/// reconciliation recovers the full intact bytes from the old generation while
/// keeping the old generation intact on disk until metadata is durable.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn kill_during_rewrite_clone_leaves_staging_orphan_and_recovers_intact_old_generation() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // Create a 2 MiB durable file solely on node 1 (<= 4 MiB REWRITE_COPY_THRESHOLD
    // so both reflink and non-reflink stores enter the staged clone/copy path).
    let payload: Vec<u8> = (0..(2 << 20))
        .map(|i| ((i * 31 + 7) & 0xff) as u8)
        .collect();
    let f = write_stable_file(&c, 1, "big-rewrite.bin", &payload).await;
    let k1 = ObjectKey::new(f, c.attr(1, f).unwrap().generation);
    let k2 = ObjectKey::new(f, Generation(k1.generation.0 + 1));
    checkpoint_baseline_and_freeze(&c).await;

    // Pause `Prepare`'s rewrite clone right after staging and before the atomic
    // `rename_noreplace` into `objects/`.
    let store1 = c.node(1).data.store().clone();
    let (at_tx, at_rx) = tokio::sync::oneshot::channel();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    *store1.before_clone_commit.0.lock().unwrap() = Some(Box::new(move || {
        let _ = at_tx.send(());
        let _ = go_rx.recv();
    }));

    // Start non-truncating rewrite on node 1 (will pause inside `Prepare`).
    let v1 = c.node(1).vfs.clone();
    let writer = tokio::spawn(async move {
        let (fh, _) = v1.open(f, oflags::WRONLY).await.unwrap();
        let _ = v1.write(fh, 0, b"INTERRUPTED".to_vec()).await;
        v1.release(fh, None).await;
    });

    tokio::time::timeout(Duration::from_secs(10), at_rx)
        .await
        .expect("before_clone_commit fired")
        .unwrap();

    // While paused mid-clone:
    // 1. Final object `k2` MUST NOT exist yet in `objects/`.
    assert!(
        !store1.exists(k2),
        "staged clone must never appear at final object path before atomic rename"
    );
    assert_eq!(store1.size(k1).unwrap(), payload.len() as u64);

    // 2. Snapshot node 1's state dir right here (as if `SIGKILL` hit mid-clone
    //    before rename, preserving page-cache WAL and the staged `.clone.` file),
    //    then truncate the staged `.clone.` copy inside `killed_n1/staging/` to
    //    1 MiB (reproducing SIGKILL mid-clone leaving 1 of 2 MiB).
    let staging_dir = c.state_dir(1).join("staging");
    let staged_files: Vec<_> = std::fs::read_dir(&staging_dir)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().contains(".clone."))
        .map(|e| e.path())
        .collect();
    assert_eq!(
        staged_files.len(),
        1,
        "expected exactly one staged clone file: {staged_files:?}"
    );
    let snap_dir = tempfile::tempdir().unwrap();
    let killed_n1 = snap_dir.path().join("n1-killed");
    copy_daemon_kill_state(&c.state_dir(1), &killed_n1);
    let killed_staged = killed_n1
        .join("staging")
        .join(staged_files[0].file_name().unwrap());
    std::fs::OpenOptions::new()
        .write(true)
        .open(&killed_staged)
        .unwrap()
        .set_len(1 << 20)
        .unwrap();

    // 3. Abort the in-process writer task and remove the live staging file
    //    BEFORE releasing the hook so the unwinding shard worker fails
    //    `rename_noreplace` with ENOENT and NEVER promotes `k2` or finalizes
    //    a truncated file into the live Raft cluster before `c.stop(1)`.
    writer.abort();
    let _ = std::fs::remove_file(&staged_files[0]);
    let _ = go_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), writer).await;
    c.stop(1).await;
    assert_eq!(
        c.attr(2, f).unwrap().gen_state,
        GenState::Owned,
        "file must still be Owned in Raft before killed node 1 restarts"
    );
    std::fs::remove_dir_all(c.state_dir(1)).unwrap();
    copy_daemon_kill_state(&killed_n1, &c.state_dir(1));

    c.restart(1).await;
    c.eventually(
        "node 1 restarted and serving",
        Duration::from_secs(15),
        |c| c.node(1).data.caught_up() && c.node(1).data.lease_valid(),
    )
    .await;
    assert_eq!(
        c.node(1).prior,
        sparknestd::runstate::Prior::DaemonCrashed,
        "node 1 must boot as DaemonCrashed (trust_local = true)"
    );

    // Orphan truncated staging file must have been swept by `ObjectStore::open`.
    assert!(
        std::fs::read_dir(c.state_dir(1).join("staging"))
            .unwrap()
            .next()
            .is_none(),
        "orphan staging file must be discarded on restart"
    );

    // Startup duties finalize the recovered working object -> full 2 MiB intact!
    c.eventually("recovered file stable", Duration::from_secs(10), |c| {
        c.attr(1, f)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.size == payload.len() as u64)
    })
    .await;
    assert_eq!(
        read_all_file(&c, 1, f).await,
        payload,
        "all 2 MiB must survive mid-clone kill without truncation"
    );
    // And `k1` stays intact on disk while voters 2 & 3 have not synced yet!
    assert!(
        c.node(1).data.store().exists(k1),
        "old generation k1 must remain held on disk until voter majority is durable"
    );
}

/// Regression test for #1603 R2 [IMPORTANT #2]:
/// A daemon killed and restarted with pending deletes (on both primary store
/// and an extra disk) AND a node that installs a snapshot (`SmEvent::Resync`)
/// while voter metadata is not yet checkpointed MUST route unlisted objects
/// through `enqueue_delete` gated on the applied index (never unlinking at
/// once), so a subsequent all-host power cut recovers 100% intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn daemon_kill_restart_with_pending_deletes_and_snapshot_resync_survives_power_cut() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;
    c.add_offgrid_at(4).await;
    c.eventually("learner 4 serving", Duration::from_secs(10), |c| {
        c.node(4).data.caught_up() && c.node(4).data.lease_valid()
    })
    .await;

    // Create baseline files on n4's primary store BEFORE adding extra disk `d4`
    // so placement is 100% deterministic, then add `d4` and move `extra.bin`
    // solely onto `d4` to cover `reconcile_disk` as well as `reconcile_blocking`.
    let target_bytes = b"OLD-TARGET-ON-N4-PRIMARY";
    let extra_bytes = b"OLD-EXTRA-ON-N4-DISK";
    let snap_bytes = b"OLD-SNAP-DEL-ON-N4";
    let f_target = write_stable_file(&c, 4, "target.bin", target_bytes).await;
    let _f_src = write_stable_file(&c, 1, "src.bin", b"NEW-SRC-REPLACEMENT").await;
    let f_extra = write_stable_file(&c, 4, "extra.bin", extra_bytes).await;
    let f_snap = write_stable_file(&c, 4, "snap-del.bin", snap_bytes).await;
    c.converge().await;

    let d4_path = c.state_dir(4).parent().unwrap().join("extra-d4");
    std::fs::create_dir_all(&d4_path).unwrap();
    let d4 = c
        .node(1)
        .placer
        .add_disk("n4", d4_path.to_str().unwrap(), None)
        .await
        .unwrap();
    assert!(
        c.node(4)
            .vfs
            .move_between(f_extra, NodeId(4).live_store(), d4)
            .await
            .unwrap()
            > 0
    );
    c.converge().await;

    let k_target = ObjectKey::new(f_target, c.attr(4, f_target).unwrap().generation);
    let k_extra = ObjectKey::new(f_extra, c.attr(4, f_extra).unwrap().generation);
    let k_snap = ObjectKey::new(f_snap, c.attr(4, f_snap).unwrap().generation);
    assert!(c.node(4).data.store().exists(k_target));
    assert!(c.node(4).data.store_for(d4).unwrap().exists(k_extra));
    assert!(c.node(4).data.store().exists(k_snap));

    // Orderly stop + restart voters so baseline is cleanly checkpointed in main
    // `meta.sqlite` on voters 1..=3, then freeze checkpointing at 3600 s.
    checkpoint_baseline_and_freeze(&c).await;

    let voter_hooks: Vec<_> = (1..=3)
        .map(|id| HookGuard::register(c.state_dir(id)))
        .collect();
    for h in &voter_hooks {
        h.reset_stats();
    }

    // 1. Rename-over `src.bin -> target.bin` and unlink `extra.bin` WITHOUT any
    //    voter checkpoint or metadata sync.
    c.node(1)
        .vfs
        .rename(
            FileId::ROOT,
            b"src.bin",
            FileId::ROOT,
            b"target.bin",
            nest_meta::RenameFlags::default(),
        )
        .await
        .unwrap();
    c.node(1)
        .vfs
        .unlink(FileId::ROOT, b"extra.bin")
        .await
        .unwrap();
    c.converge().await;
    c.eventually("orphans released on n4", Duration::from_secs(5), |c| {
        c.attr(4, f_target).is_none() && c.attr(4, f_extra).is_none()
    })
    .await;
    assert!(c.node(4).data.store().exists(k_target));
    assert!(c.node(4).data.store_for(d4).unwrap().exists(k_extra));
    assert!(c.node(4).data.held_delete_count() >= 2);

    // 2. Kill and restart holder n4 (`Prior::DaemonCrashed`, `trust_local = true`):
    //    its in-memory `held_deletes` is gone, so startup `scan()` and
    //    `spawn_first_check()` MUST route both unlisted objects back through
    //    `enqueue_delete` instead of deleting them at once!
    let snaps = tempfile::tempdir().unwrap();
    let killed_n4 = snaps.path().join("n4-killed");
    copy_daemon_kill_state(&c.state_dir(4), &killed_n4);
    c.stop(4).await;
    std::fs::remove_dir_all(c.state_dir(4)).unwrap();
    copy_daemon_kill_state(&killed_n4, &c.state_dir(4));
    c.restart(4).await;
    c.eventually("n4 restarted and serving", Duration::from_secs(15), |c| {
        c.node(4).data.caught_up() && c.node(4).data.lease_valid()
    })
    .await;
    assert_eq!(c.node(4).prior, sparknestd::runstate::Prior::DaemonCrashed);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        c.node(4).data.store().exists(k_target),
        "startup scan must hold unlisted primary object until voter metadata is durable"
    );
    assert!(
        c.node(4).data.store_for(d4).unwrap().exists(k_extra),
        "startup scan must hold unlisted extra-disk object until voter metadata is durable"
    );
    assert!(
        c.node(4).data.held_delete_count() >= 2,
        "startup scan must re-populate held_deletes"
    );

    // 3. Also test post-snapshot-install `SmEvent::Resync` scan on n4:
    //    partition n4, truncating-rewrite `snap-del.bin` on leader (invalidating
    //    n4's `k_snap` generation immediately in metadata without waiting for
    //    n4's session to expire), push entries & compact on leader (still 0
    //    voter checkpoints/syncs!), then heal n4 so it installs a snapshot and
    //    triggers `SmEvent::Resync -> reconcile()`.
    c.partition(&[4], &[1, 2, 3]);
    let leader = c.wait_leader().await;
    let (wfh, _) = c
        .node(leader)
        .vfs
        .open(f_snap, oflags::WRONLY | oflags::TRUNC)
        .await
        .unwrap();
    c.node(leader)
        .vfs
        .write(wfh, 0, b"NEW-SNAP-ON-LEADER".to_vec())
        .await
        .unwrap();
    c.node(leader).vfs.release(wfh, None).await;
    c.eventually(
        "snap-del rewritten on leader",
        Duration::from_secs(5),
        |c| {
            c.attr(leader, f_snap).is_some_and(|a| {
                a.gen_state == GenState::Stable && a.generation > k_snap.generation
            })
        },
    )
    .await;
    for i in 0..30u64 {
        c.node(leader)
            .meta
            .propose(Command::SetSetting {
                name: format!("snap-pad-{i}"),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    c.node(leader).meta.compact_now().await.unwrap();
    let snap_target_idx = c.node(leader).meta.applied_index();
    c.heal();
    c.eventually("n4 caught up past snapshot", Duration::from_secs(15), |c| {
        c.node(4).meta.applied_index() >= snap_target_idx && c.node(4).data.lease_valid()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(400)).await;

    // Confirm ZERO voter fsyncs occurred and ALL THREE old objects on n4 are
    // STILL intact on disk!
    for (idx, h) in voter_hooks.iter().enumerate() {
        assert_eq!(
            h.stats().total_fsyncs(),
            0,
            "voter {}: unexpected fsync before power cut: {:?}",
            idx + 1,
            h.stats()
        );
    }
    assert!(c.node(4).data.store().exists(k_target));
    assert!(c.node(4).data.store_for(d4).unwrap().exists(k_extra));
    assert!(
        c.node(4).data.store().exists(k_snap),
        "post-snapshot Resync scan must hold unlisted objects until voter metadata is durable"
    );

    // 4. Cut power on ALL 4 hosts before checkpoint: voters 1..=3 lose their
    //    unsynced WALs (rolling back to baseline where all 3 files are listed
    //    on n4), while n4 keeps its post-restart / post-snapshot objects.
    let mut voter_snaps = Vec::new();
    for id in 1..=3u64 {
        let s = snaps.path().join(format!("voter-{id}"));
        copy_durable_state_no_shm(&c.state_dir(id), &s, false, false);
        voter_snaps.push(s);
    }
    let n4_cut = snaps.path().join("n4-cut");
    copy_durable_state_no_shm(&c.state_dir(4), &n4_cut, false, false);

    for id in 1..=3u64 {
        c.power_loss(id, Some(&voter_snaps[(id - 1) as usize]))
            .await;
    }
    c.power_loss(4, Some(&n4_cut)).await;

    c.restart_many(&[1, 2, 3, 4]).await;
    c.wait_leader().await;
    c.converge().await;

    // Every single file must recover with zero loss and exact original bytes!
    for id in 1..=4u64 {
        let rep = c.node(id).recovery.as_ref().expect("recovery fsck ran");
        assert_eq!(
            rep.lost(),
            0,
            "node {id}: power cut after restart/resync lost data: {rep:?}"
        );
    }
    assert_eq!(read_all_file(&c, 1, f_target).await, target_bytes);
    assert_eq!(read_all_file(&c, 1, f_extra).await, extra_bytes);
    assert_eq!(read_all_file(&c, 1, f_snap).await, snap_bytes);
}

/// Regression test for #1603 R2 [IMPORTANT #3]:
/// When two voters are killed and restarted with an un-fsynced `meta.sqlite-wal`
/// living only in page cache, `StateMachine::open_with_role` MUST call
/// `sync_db_and_wal` BEFORE `init_meta_indices` advertises `startup_applied` as
/// durable. Thus when the third voter observes both restarted voters' durable
/// index and releases its held delete, a subsequent all-host power cut cannot
/// roll metadata back to a state that still lists the deleted copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_voters_killed_and_restarted_sync_wal_before_advertising_durable() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // Durable baseline file solely on voter 3.
    let f = write_stable_file(&c, 3, "last-copy.bin", b"SOLE-COPY-ON-VOTER-3").await;
    let k3 = ObjectKey::new(f, c.attr(3, f).unwrap().generation);
    checkpoint_baseline_and_freeze(&c).await;

    let pre_hooks: Vec<_> = (1..=3)
        .map(|id| HookGuard::register(c.state_dir(id)))
        .collect();
    for h in &pre_hooks {
        h.reset_stats();
    }

    // Unlink `last-copy.bin` with ZERO fsyncs on any voter.
    c.node(1)
        .vfs
        .unlink(FileId::ROOT, b"last-copy.bin")
        .await
        .unwrap();
    c.converge().await;
    c.eventually(
        "unlink applied on all voters",
        Duration::from_secs(5),
        |c| (1..=3).all(|id| c.attr(id, f).is_none()),
    )
    .await;
    let unlink_idx = c.node(1).meta.applied_index();
    for (idx, h) in pre_hooks.iter().enumerate() {
        assert_eq!(
            h.stats().total_fsyncs(),
            0,
            "voter {}: unlink must not fsync before kill: {:?}",
            idx + 1,
            h.stats()
        );
    }
    assert!(
        c.node(3).data.store().exists(k3) && c.node(3).data.has_held_deletes(),
        "voter 3 must hold last-copy.bin on disk before durability advances"
    );
    drop(pre_hooks);

    // Kill voters 1 & 2 (capturing their un-fsynced page-cache WALs without
    // orderly `flush_on_shutdown`), then register fresh `HookGuard`s BEFORE
    // restarting them to prove startup runs `sync_db_and_wal` on both!
    let snaps = tempfile::tempdir().unwrap();
    let killed1 = snaps.path().join("n1-killed");
    let killed2 = snaps.path().join("n2-killed");
    copy_daemon_kill_state(&c.state_dir(1), &killed1);
    copy_daemon_kill_state(&c.state_dir(2), &killed2);
    c.stop(1).await;
    c.stop(2).await;
    std::fs::remove_dir_all(c.state_dir(1)).unwrap();
    std::fs::remove_dir_all(c.state_dir(2)).unwrap();
    copy_daemon_kill_state(&killed1, &c.state_dir(1));
    copy_daemon_kill_state(&killed2, &c.state_dir(2));

    let h1 = HookGuard::register(c.state_dir(1));
    let h2 = HookGuard::register(c.state_dir(2));
    h1.reset_stats();
    h2.reset_stats();

    c.restart_many(&[1, 2]).await;
    c.eventually("restarted voters serving", Duration::from_secs(15), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // Both restarted voters MUST have fsynced `meta.sqlite` + `-wal` on startup
    // BEFORE advertising `local_durable_meta_index >= unlink_idx`!
    for (id, h) in [(1u64, &h1), (2u64, &h2)] {
        let st = h.stats();
        assert!(
            st.meta_fsyncs >= 1 && st.sync_wal_fsyncs >= 1,
            "voter {id}: startup MUST call sync_db_and_wal before init_meta_indices: {st:?}"
        );
        assert!(
            c.node(id).meta.local_durable_meta_index() >= unlink_idx,
            "voter {id}: durable index should cover startup_applied after sync_db_and_wal"
        );
    }

    // Now voter 3 observes 2 of 3 durable voters and releases its held delete.
    c.eventually(
        "voter 3 releases held delete after two voters synced on startup",
        Duration::from_secs(10),
        |c| !c.node(3).data.store().exists(k3) && !c.node(3).data.has_held_deletes(),
    )
    .await;

    // Immediate all-host power cut: keep `meta.sqlite-wal` on voters 1 & 2 ONLY
    // because `h1`/`h2` proved real fsyncs ran on startup; voter 3 loses its
    // unsynced WAL!
    let cut1 = snaps.path().join("n1-cut");
    let cut2 = snaps.path().join("n2-cut");
    let cut3 = snaps.path().join("n3-cut");
    copy_durable_state_no_shm(
        &c.state_dir(1),
        &cut1,
        h1.stats().meta_fsyncs > 0,
        h1.stats().raft_fsyncs > 0,
    );
    copy_durable_state_no_shm(
        &c.state_dir(2),
        &cut2,
        h2.stats().meta_fsyncs > 0,
        h2.stats().raft_fsyncs > 0,
    );
    copy_durable_state_no_shm(&c.state_dir(3), &cut3, false, false);

    c.power_loss(1, Some(&cut1)).await;
    c.power_loss(2, Some(&cut2)).await;
    c.power_loss(3, Some(&cut3)).await;

    c.restart_many(&[1, 2, 3]).await;
    c.wait_leader().await;
    c.converge().await;

    // Metadata durably reflects the unlink across recovery -> ZERO lost files!
    for id in 1..=3u64 {
        let rep = c.node(id).recovery.as_ref().expect("recovery fsck ran");
        assert_eq!(rep.lost(), 0, "voter {id}: unexpected lost files: {rep:?}");
        assert!(
            c.lookup(id, FileId::ROOT, "last-copy.bin").is_none(),
            "voter {id}: synced unlink must survive power cut"
        );
    }
}

/// Regression test for #1603 R2:
/// Leadership change with held deletes keeps held objects safely on disk across
/// the election and releases them cleanly once a voter majority checkpoints
/// under the new leader (including on the old leader once healed).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn leadership_change_preserves_and_releases_held_deletes() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let f_a = write_stable_file(&c, 1, "lead-a.bin", b"LEAD-A-OLD").await;
    let f_b = write_stable_file(&c, 1, "lead-b.bin", b"LEAD-B-OLD").await;
    c.converge().await;
    for id in [2, 3] {
        assert!(c.node(id).vfs.replicate_here(f_a).await.unwrap() > 0);
        assert!(c.node(id).vfs.replicate_here(f_b).await.unwrap() > 0);
    }
    let k_a = ObjectKey::new(f_a, c.attr(1, f_a).unwrap().generation);
    let k_b = ObjectKey::new(f_b, c.attr(1, f_b).unwrap().generation);
    checkpoint_baseline_and_freeze(&c).await;

    let old_leader = c.wait_leader().await;
    let others: Vec<u64> = (1..=3).filter(|&id| id != old_leader).collect();

    // Unlink `lead-a.bin` and truncating-rewrite `lead-b.bin` under `old_leader`
    // without syncing metadata -> all 3 voters hold deletes.
    c.node(old_leader)
        .vfs
        .unlink(FileId::ROOT, b"lead-a.bin")
        .await
        .unwrap();
    let (fh, _) = c
        .node(others[0])
        .vfs
        .open(f_b, oflags::WRONLY | oflags::TRUNC)
        .await
        .unwrap();
    c.node(others[0])
        .vfs
        .write(fh, 0, b"LEAD-B-NEW".to_vec())
        .await
        .unwrap();
    c.node(others[0]).vfs.release(fh, None).await;
    c.converge().await;
    c.eventually("rewrites applied everywhere", Duration::from_secs(5), |c| {
        (1..=3).all(|id| {
            c.attr(id, f_a).is_none()
                && c.attr(id, f_b).is_some_and(|a| {
                    a.gen_state == GenState::Stable && a.generation > k_b.generation
                })
        })
    })
    .await;
    for id in 1..=3u64 {
        assert!(c.node(id).data.store().exists(k_a));
        assert!(c.node(id).data.store().exists(k_b));
        assert!(c.node(id).data.held_delete_count() >= 2);
    }

    // Partition `old_leader` away to force a leadership change to one of `others`.
    c.partition(&[old_leader], &others);
    c.eventually("new leader elected", Duration::from_secs(15), |c| {
        others
            .iter()
            .all(|&id| c.node(id).meta.leader().is_some_and(|l| l.0 != old_leader))
    })
    .await;
    let new_leader = c.node(others[0]).meta.leader().unwrap().0;
    assert_ne!(new_leader, old_leader);

    // Held deletes MUST stay on disk across leadership change (no premature unlink).
    tokio::time::sleep(Duration::from_millis(300)).await;
    for &id in &others {
        assert!(c.node(id).data.store().exists(k_a));
        assert!(c.node(id).data.store().exists(k_b));
        assert!(c.node(id).data.held_delete_count() >= 2);
    }

    // Also rewrite a newly created file under `new_leader` while still uncheckpointed.
    let f_c = write_stable_file(&c, new_leader, "lead-c.bin", b"LEAD-C-UNDER-NEW-LEADER").await;
    let k_c = ObjectKey::new(f_c, c.attr(new_leader, f_c).unwrap().generation);
    let (fh_c, _) = c
        .node(new_leader)
        .vfs
        .open(f_c, oflags::WRONLY | oflags::TRUNC)
        .await
        .unwrap();
    c.node(new_leader)
        .vfs
        .write(fh_c, 0, b"LEAD-C-REWRITTEN".to_vec())
        .await
        .unwrap();
    c.node(new_leader).vfs.release(fh_c, None).await;
    c.eventually(
        "lead-c rewritten in metadata",
        Duration::from_secs(5),
        |c| {
            others.iter().all(|&id| {
                c.attr(id, f_c).is_some_and(|a| {
                    a.gen_state == GenState::Stable && a.generation > k_c.generation
                })
            })
        },
    )
    .await;
    assert!(c.node(new_leader).data.store().exists(k_c));

    // Trigger natural periodic checkpointing under `new_leader` -> majority
    // (`others`, 2 of 3) checkpoints and releases ALL held deletes cleanly!
    c.node(new_leader)
        .meta
        .propose(Command::SetSetting {
            name: Setting::WalCheckpointSecs.name().into(),
            value: Some(1),
        })
        .await
        .unwrap();
    c.eventually(
        "majority releases all held deletes under new leader",
        Duration::from_secs(10),
        |c| {
            others.iter().all(|&id| {
                !c.node(id).data.store().exists(k_a)
                    && !c.node(id).data.store().exists(k_b)
                    && !c.node(id).data.store().exists(k_c)
                    && c.node(id).data.held_delete_count() == 0
            })
        },
    )
    .await;

    // Heal `old_leader` -> catches up and releases its held deletes cleanly too!
    c.heal();
    c.eventually(
        "old leader releases held deletes after healing",
        Duration::from_secs(10),
        |c| {
            !c.node(old_leader).data.store().exists(k_a)
                && !c.node(old_leader).data.store().exists(k_b)
                && c.node(old_leader).data.held_delete_count() == 0
        },
    )
    .await;
    assert_eq!(read_all_file(&c, old_leader, f_b).await, b"LEAD-B-NEW");
}

/// Regression test for #1603 R2 [IMPORTANT #4]:
/// `nest fsck --repair` (both `Quarantine` and `Delete` orphan modes) MUST skip
/// objects held for durable metadata (`is_delete_held`), never resurrecting
/// deleted files into `/.lost+found` or deleting them prematurely, while still
/// repairing genuine unlisted orphans.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn fsck_repair_skips_held_delete_objects_without_resurrecting_to_lost_and_found() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // Create 5 files on n1's primary store BEFORE adding extra disk `d1` so
    // placement is 100% deterministic, then move `held-disk.bin` onto `d1`.
    let mut primary_keys = Vec::new();
    for i in 0..4usize {
        let name = format!("held-{i}.bin");
        let f = write_stable_file(&c, 1, &name, format!("held-body-{i}").as_bytes()).await;
        let k = ObjectKey::new(f, c.attr(1, f).unwrap().generation);
        primary_keys.push((f, name, k));
    }
    let f_disk = write_stable_file(&c, 1, "held-disk.bin", b"held-extra-disk").await;

    let d1_path = c.state_dir(1).parent().unwrap().join("fsck-d1");
    std::fs::create_dir_all(&d1_path).unwrap();
    let d1 = c
        .node(1)
        .placer
        .add_disk("n1", d1_path.to_str().unwrap(), None)
        .await
        .unwrap();
    assert!(
        c.node(1)
            .vfs
            .move_between(f_disk, NodeId(1).live_store(), d1)
            .await
            .unwrap()
            > 0
    );
    let k_disk = ObjectKey::new(f_disk, c.attr(1, f_disk).unwrap().generation);
    checkpoint_baseline_and_freeze(&c).await;

    // Delete all 5 files WITHOUT syncing metadata -> all 5 sit in `held_deletes`.
    for (_, name, _) in &primary_keys {
        c.node(1)
            .vfs
            .unlink(FileId::ROOT, name.as_bytes())
            .await
            .unwrap();
    }
    c.node(1)
        .vfs
        .unlink(FileId::ROOT, b"held-disk.bin")
        .await
        .unwrap();
    c.eventually("all 5 deleted in metadata", Duration::from_secs(5), |c| {
        primary_keys.iter().all(|(f, _, _)| c.attr(1, *f).is_none()) && c.attr(1, f_disk).is_none()
    })
    .await;
    assert!(c.node(1).data.held_delete_count() >= 5);
    for (_, _, k) in &primary_keys {
        assert!(c.node(1).data.store().exists(*k));
    }
    assert!(c.node(1).data.store_for(d1).unwrap().exists(k_disk));

    // 1. `fsck --repair` with `Orphans::Quarantine` and `min_age = 0`: MUST
    //    produce ZERO findings, create NO `/.lost+found`, and keep all 5 held
    //    objects untouched on disk.
    let quarantine_opts = FsckOptions {
        repair: true,
        orphans: Orphans::Quarantine,
        deep: false,
        recheck: false,
        settle_owned: false,
        min_age: Duration::ZERO,
        host: "n1".into(),
        stamp: nest_data::fsck::stamp_now(),
    };
    let rep_q = c.node(1).vfs.fsck(&quarantine_opts).await.unwrap();
    assert!(
        rep_q.findings.is_empty(),
        "fsck --repair must skip all held-delete objects: {rep_q:?}"
    );
    assert!(
        c.lookup(1, FileId::ROOT, ".lost+found").is_none(),
        "held-delete objects must NOT be resurrected into /.lost+found"
    );
    for (_, _, k) in &primary_keys {
        assert!(c.node(1).data.store().exists(*k));
    }
    assert!(c.node(1).data.store_for(d1).unwrap().exists(k_disk));

    // 2. `fsck --repair` with `Orphans::Delete` and `min_age = 0`: MUST NOT
    //    prematurely delete any held-delete object either!
    let delete_opts = FsckOptions {
        repair: true,
        orphans: Orphans::Delete,
        deep: false,
        recheck: false,
        settle_owned: false,
        min_age: Duration::ZERO,
        host: "n1".into(),
        stamp: nest_data::fsck::stamp_now(),
    };
    let rep_d = c.node(1).vfs.fsck(&delete_opts).await.unwrap();
    assert!(
        rep_d.findings.is_empty(),
        "fsck --repair --orphans delete must skip held-delete objects: {rep_d:?}"
    );
    for (_, _, k) in &primary_keys {
        assert!(c.node(1).data.store().exists(*k));
    }
    assert!(c.node(1).data.store_for(d1).unwrap().exists(k_disk));

    // 3. Plant 1 genuine unlisted orphan (NOT in `held_deletes`): `fsck --repair`
    //    quarantines ONLY that genuine orphan while still skipping all 5 held
    //    objects.
    let real_orphan = ObjectKey::new(FileId(9_999_999), Generation(1));
    std::fs::write(c.node(1).data.store().path(real_orphan), b"genuine-orphan").unwrap();
    let rep_mixed = c.node(1).vfs.fsck(&quarantine_opts).await.unwrap();
    assert_eq!(
        rep_mixed.findings.len(),
        1,
        "only the 1 genuine orphan should be quarantined: {rep_mixed:?}"
    );
    for (_, _, k) in &primary_keys {
        assert!(c.node(1).data.store().exists(*k));
    }
    assert!(c.node(1).data.store_for(d1).unwrap().exists(k_disk));

    // 4. Advance durability -> all 5 held deletes cleanly unlink.
    c.node(1).vfs.sync_metadata().await.unwrap();
    c.eventually("all 5 held objects unlinked", Duration::from_secs(5), |c| {
        primary_keys
            .iter()
            .all(|(_, _, k)| !c.node(1).data.store().exists(*k))
            && !c.node(1).data.store_for(d1).unwrap().exists(k_disk)
            && c.node(1).data.held_delete_count() == 0
    })
    .await;
}

/// Regression test for #1603 R2 [IMPORTANT #6]:
/// 1. Normal non-truncating open + first 4 KiB write performs ZERO inline
///    `fsync`s on the new generation or its shard dir; instead, the new object
///    and shard dir are synced right BEFORE deleting the held old generation.
/// 2. `Vfs::try_write_now` hitting `ENOSPC` while held deletes exist falls back
///    to the async write path (`None`) so held deletes are flushed and unlinked
///    to reclaim space before returning `NoSpace`.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rewrite_first_write_skips_inline_fsync_and_try_write_now_reclaims_held_space() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // 1. Existing durable file -> non-truncating open + first 4 KiB write must
    //    NOT sync the new object or its shard dir inline on the write path!
    let f = write_stable_file(&c, 1, "fast-rewrite.bin", &[0x11u8; 64 << 10]).await;
    let k1 = ObjectKey::new(f, c.attr(1, f).unwrap().generation);
    let k2 = ObjectKey::new(f, Generation(k1.generation.0 + 1));
    checkpoint_baseline_and_freeze(&c).await;

    let store1 = c.node(1).data.store().clone();
    let s1 = StoreHookGuard::register(store1.root());
    s1.reset();

    let (fh, _) = c.node(1).vfs.open(f, oflags::WRONLY).await.unwrap();
    c.node(1)
        .vfs
        .write(fh, 0, vec![0x22u8; 4096])
        .await
        .unwrap();

    // While still open right after the first 4 KiB write: ZERO fsyncs on k2 or
    // its shard dir, and k1 stays intact on disk in `held_deletes`!
    let shard = (k2.file.0 & 0xff) as u8;
    assert!(
        !s1.events().iter().any(|e| matches!(
            e.kind,
            StoreEventKind::SyncObject { key } if key == k2
        )),
        "first-write path must NOT synchronously fsync new generation k2: {:?}",
        s1.events()
    );
    assert!(
        !s1.events().iter().any(|e| matches!(
            e.kind,
            StoreEventKind::SyncDir { shard: sh } if sh == shard
        )),
        "first-write path must NOT synchronously fsync k2's shard dir: {:?}",
        s1.events()
    );
    assert!(store1.exists(k1) && store1.exists(k2));

    // Even BEFORE closing/finalizing `fh`, advancing durability releases `k1`'s
    // delete — which MUST sync `k2` + its shard dir BEFORE unlinking `k1`!
    c.node(1).vfs.sync_metadata().await.unwrap();
    c.eventually("k1 unlinked after k2 synced", Duration::from_secs(5), |c| {
        !c.node(1).data.store().exists(k1)
    })
    .await;
    assert!(
        s1.durable_objects().contains(&k2),
        "k2 + shard dir must be synced before k1 is deleted: {:?}",
        s1.events()
    );

    // 2. `try_write_now` on this already-open owned handle:
    //    Unlink another file so `has_held_deletes() == true`, then trigger
    //    `ENOSPC` on `reserve_room` -> `try_write_now` MUST return `None`
    //    (delegating to async `write` which drains held deletes) instead of
    //    immediately returning `Some(Err(NoSpace))`!
    let f_dead = write_stable_file(&c, 1, "reclaim-fast-path.bin", &[0x99u8; 4096]).await;
    let k_dead = ObjectKey::new(f_dead, c.attr(1, f_dead).unwrap().generation);
    c.node(1)
        .vfs
        .unlink(FileId::ROOT, b"reclaim-fast-path.bin")
        .await
        .unwrap();
    c.eventually("f_dead removed in metadata", Duration::from_secs(5), |c| {
        c.attr(1, f_dead).is_none()
    })
    .await;
    assert!(store1.exists(k_dead) && c.node(1).data.has_held_deletes());

    store1.set_reserve(1024);
    store1.set_free(Some(512));
    assert!(
        c.node(1)
            .vfs
            .try_write_now(fh, 4096, &[0x33u8; 1024])
            .is_none(),
        "try_write_now must return None on ENOSPC when held deletes can be reclaimed"
    );
    // Async fallback (`vfs.write`, which FUSE calls when `try_write_now` returns
    // `None`) flushes and unlinks `k_dead` before reporting NoSpace.
    let err = c
        .node(1)
        .vfs
        .write(fh, 4096, vec![0x33u8; 1024])
        .await
        .unwrap_err();
    assert_eq!(err, NestError::NoSpace);
    assert!(
        !store1.exists(k_dead) && !c.node(1).data.has_held_deletes(),
        "fallback write must flush and unlink held deletes to reclaim space"
    );
    // With NO held deletes remaining, `try_write_now` returns `Some(Err(NoSpace))` directly.
    assert_eq!(
        c.node(1).vfs.try_write_now(fh, 4096, &[0x33u8; 1024]),
        Some(Err(NestError::NoSpace))
    );
    store1.set_free(None);
    store1.set_reserve(0);
    c.node(1).vfs.release(fh, None).await;
    c.eventually("fast-rewrite finalized", Duration::from_secs(10), |c| {
        c.attr(1, f)
            .is_some_and(|a| a.gen_state == GenState::Stable)
    })
    .await;

    // 3. Above `REWRITE_COPY_THRESHOLD` (4 MiB): a 5 MiB single-link rewrite
    //    on a non-reflink FS (ext4) takes the metadata-sync + in-place `rekey`
    //    path without duplicating 5 MiB into `held_deletes`, while a reflink FS
    //    (btrfs/XFS) still CoW-reflinks in O(1).
    {
        use std::os::unix::fs::MetadataExt;

        let big_payload = vec![0x44u8; 5 << 20];
        let f_big = write_stable_file(&c, 1, "above-4m-threshold.bin", &big_payload).await;
        let kb1 = ObjectKey::new(f_big, c.attr(1, f_big).unwrap().generation);
        let kb2 = ObjectKey::new(f_big, Generation(kb1.generation.0 + 1));
        let orig_ino = std::fs::symlink_metadata(store1.path(kb1)).unwrap().ino();
        checkpoint_baseline_and_freeze(&c).await;

        let (fh_big, _) = c.node(1).vfs.open(f_big, oflags::WRONLY).await.unwrap();
        c.node(1)
            .vfs
            .write(fh_big, 0, vec![0x55u8; 4096])
            .await
            .unwrap();

        if dir_supports_reflink(store1.root()) {
            assert!(store1.exists(kb1) && store1.exists(kb2));
            assert_ne!(
                std::fs::symlink_metadata(store1.path(kb2)).unwrap().ino(),
                orig_ino,
                "reflink FS should CoW-clone 5 MiB file to a distinct inode"
            );
        } else {
            assert!(
                !store1.exists(kb1),
                "non-reflink >4 MiB rewrite must rekey in place without leaving a held copy"
            );
            assert!(store1.exists(kb2));
            assert_eq!(
                std::fs::symlink_metadata(store1.path(kb2)).unwrap().ino(),
                orig_ino,
                "non-reflink >4 MiB rewrite must rename the existing inode in place"
            );
            assert!(
                !c.node(1).data.has_held_deletes(),
                "non-reflink >4 MiB in-place rekey must leave zero held deletes"
            );
        }

        c.node(1).vfs.release(fh_big, None).await;
        c.eventually("above-4m finalized", Duration::from_secs(10), |c| {
            c.attr(1, f_big)
                .is_some_and(|a| a.gen_state == GenState::Stable && a.generation == kb2.generation)
        })
        .await;
        let got = read_all_file(&c, 1, f_big).await;
        assert_eq!(got.len(), 5 << 20);
        assert!(got[..4096].iter().all(|&b| b == 0x55));
        assert!(got[4096..].iter().all(|&b| b == 0x44));
    }
}

/// Regression test for #1603 R2 review (#53329 [IMPORTANT #1]):
/// After a single-host power loss on a holder whose 5 rewritten files have not
/// yet been checkpointed, recovery fsck MUST run `meta.sync_barrier()` BEFORE
/// removing old generations so a subsequent all-host power cut preserves all 5
/// files with zero lost copies.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn single_host_power_cut_recovery_fsck_syncs_metadata_before_removing_old_generations() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let leader = c.wait_leader().await;
    let holder = (1..=3u64).find(|&id| id != leader).unwrap();

    // Create 5 baseline files solely on `holder`.
    let mut files = Vec::new();
    for i in 0..5usize {
        let name = format!("rec-fsck-{i}.bin");
        let old_body = format!("OLD-REC-FSK-PAYLOAD-{i:02}-LONG").into_bytes();
        let new_body = format!("NEW-REC-{i:02}").into_bytes();
        let f = write_stable_file(&c, holder, &name, &old_body).await;
        let old_k = ObjectKey::new(f, c.attr(holder, f).unwrap().generation);
        assert!(c.node(holder).data.store().exists(old_k));
        files.push((f, old_k, new_body, i >= 3));
    }
    checkpoint_baseline_and_freeze(&c).await;

    let hooks: Vec<_> = (1..=3)
        .map(|id| HookGuard::register(c.state_dir(id)))
        .collect();
    for h in &hooks {
        h.reset_stats();
    }

    // Rewrite all 5 files on `holder` (3 truncating + 2 non-truncating) with
    // zero voter checkpoints or metadata syncs.
    for (f, old_k, new_body, inplace) in &files {
        let flags = if *inplace {
            oflags::WRONLY
        } else {
            oflags::WRONLY | oflags::TRUNC
        };
        let (fh, _) = c.node(holder).vfs.open(*f, flags).await.unwrap();
        c.node(holder)
            .vfs
            .write(fh, 0, new_body.clone())
            .await
            .unwrap();
        c.node(holder).vfs.release(fh, None).await;
        let target_f = *f;
        let old_gen = old_k.generation;
        c.eventually("file rewritten and stable", Duration::from_secs(5), |c| {
            (1..=3).all(|id| {
                c.attr(id, target_f)
                    .is_some_and(|a| a.gen_state == GenState::Stable && a.generation > old_gen)
            })
        })
        .await;
    }
    c.converge().await;
    let rewrite_idx = c.node(leader).meta.applied_index();

    for (idx, h) in hooks.iter().enumerate() {
        assert_eq!(
            h.stats().total_fsyncs(),
            0,
            "voter {}: unexpected fsync before holder power cut: {:?}",
            idx + 1,
            h.stats()
        );
    }
    for (_, old_k, _, _) in &files {
        assert!(
            c.node(holder).data.store().exists(*old_k),
            "old generation {old_k:?} must remain on disk before holder power cut"
        );
    }

    // Power cut on `holder` ONLY (drops its unsynced WALs, keeps `objects/`).
    let snaps = tempfile::tempdir().unwrap();
    let holder_cut = snaps.path().join("holder-cut");
    copy_durable_state_no_shm(&c.state_dir(holder), &holder_cut, false, false);
    c.power_loss(holder, Some(&holder_cut)).await;

    let _ = c.wait_leader().await;
    for id in 1..=3u64 {
        if id != holder {
            assert_eq!(
                hooks[(id - 1) as usize].stats().total_fsyncs(),
                0,
                "survivor {id}: unexpected fsync before holder restarts"
            );
        }
    }

    // Restart `holder`: `Node::recover` must call `meta.sync_barrier()` BEFORE
    // `vfs.fsck(..., repair: true, ...)` deletes the 5 superseded generations.
    c.restart(holder).await;
    c.eventually(
        "holder recovered and serving",
        Duration::from_secs(15),
        |c| c.node(holder).data.caught_up() && c.node(holder).data.lease_valid(),
    )
    .await;
    let rep = c.node(holder).recovery.as_ref().expect("recovery fsck ran");
    assert_eq!(rep.lost(), 0, "holder recovery lost copies: {rep:?}");
    for (_, old_k, _, _) in &files {
        assert!(
            !c.node(holder).data.store().exists(*old_k),
            "recovery fsck should have removed superseded generation {old_k:?}"
        );
    }

    let mut synced_voters = 0usize;
    let mut final_snaps = Vec::new();
    for id in 1..=3u64 {
        let durable = c.node(id).meta.local_durable_meta_index() >= rewrite_idx;
        let st = hooks[(id - 1) as usize].stats();
        if durable {
            assert!(
                st.sync_wal_fsyncs >= 1,
                "voter {id}: durable index >= {rewrite_idx} without SyncWal fsync: {st:?}"
            );
            synced_voters += 1;
        }
        let s = snaps.path().join(format!("all-cut-{id}"));
        copy_durable_state_no_shm(&c.state_dir(id), &s, durable, durable);
        final_snaps.push((id, s));
    }
    assert!(
        synced_voters >= 2,
        "recovery fsck must sync metadata on a majority of voters before deleting old gens (synced={synced_voters})"
    );

    // Power cut on ALL 3 hosts; only voters whose WALs were durably synced by
    // recovery's `sync_barrier()` retain their WALs.
    for (id, s) in &final_snaps {
        c.power_loss(*id, Some(s)).await;
    }
    c.restart_many(&[1, 2, 3]).await;
    c.wait_leader().await;
    c.converge().await;

    for id in 1..=3u64 {
        let rep = c.node(id).recovery.as_ref().expect("recovery fsck ran");
        assert_eq!(
            rep.lost(),
            0,
            "voter {id}: all-host power cut after recovery fsck lost data: {rep:?}"
        );
    }
    for (f, _, new_body, inplace) in &files {
        let got = read_all_file(&c, 1, *f).await;
        if *inplace {
            assert_eq!(&got[..new_body.len()], new_body.as_slice());
        } else {
            assert_eq!(got, *new_body);
        }
    }
}

/// Regression test for #1603 R2 review (#53329 [NIT #3]):
/// When `sync_replacement_before_delete` fails temporarily (`Ok(false)` while
/// the replacement is missing during write, or `Err(e)` on a transient I/O
/// error), `ObjOp::Delete` retries via `submit_later` instead of returning
/// `Done` and leaking the superseded generation until restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn sync_replacement_failure_retries_and_deletes_old_generation_when_cleared() {
    use std::os::unix::fs::PermissionsExt;

    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let store1 = c.node(1).data.store().clone();

    // Case 1: `Ok(false)` — replacement missing while still being written.
    let f1 = write_stable_file(&c, 1, "retry-missing.bin", &[0x11u8; 8192]).await;
    let k1_old = ObjectKey::new(f1, c.attr(1, f1).unwrap().generation);
    let k1_new = ObjectKey::new(f1, Generation(k1_old.generation.0 + 1));
    checkpoint_baseline_and_freeze(&c).await;

    let (fh1, _) = c.node(1).vfs.open(f1, oflags::WRONLY).await.unwrap();
    c.node(1)
        .vfs
        .write(fh1, 0, vec![0x22u8; 4096])
        .await
        .unwrap();
    assert!(store1.exists(k1_old) && store1.exists(k1_new));

    let k1_new_path = store1.path(k1_new);
    let k1_aside = store1.root().join("staging").join("retry-k1-new.aside");
    std::fs::rename(&k1_new_path, &k1_aside).unwrap();

    c.node(1).vfs.sync_metadata().await.unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        store1.exists(k1_old),
        "old generation must be kept while replacement is missing"
    );

    std::fs::rename(&k1_aside, &k1_new_path).unwrap();
    c.eventually(
        "retried delete removes k1_old after replacement reappears",
        Duration::from_secs(5),
        |c| !c.node(1).data.store().exists(k1_old),
    )
    .await;
    c.node(1).vfs.release(fh1, None).await;

    // Case 2: `Err(e)` — transient error syncing replacement (non-root only).
    if unsafe { libc::geteuid() } != 0 {
        let f2 = write_stable_file(&c, 1, "retry-err.bin", &[0x33u8; 8192]).await;
        let k2_old = ObjectKey::new(f2, c.attr(1, f2).unwrap().generation);
        let k2_new = ObjectKey::new(f2, Generation(k2_old.generation.0 + 1));
        checkpoint_baseline_and_freeze(&c).await;

        let (fh2, _) = c.node(1).vfs.open(f2, oflags::WRONLY).await.unwrap();
        c.node(1)
            .vfs
            .write(fh2, 0, vec![0x44u8; 4096])
            .await
            .unwrap();
        assert!(store1.exists(k2_old) && store1.exists(k2_new));

        let k2_new_path = store1.path(k2_new);
        let orig_mode = std::fs::metadata(&k2_new_path)
            .unwrap()
            .permissions()
            .mode();
        struct RestoreMode(std::path::PathBuf, u32);
        impl Drop for RestoreMode {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(self.1));
            }
        }
        let restore = RestoreMode(k2_new_path.clone(), orig_mode);
        std::fs::set_permissions(&k2_new_path, std::fs::Permissions::from_mode(0o000)).unwrap();

        c.node(1).vfs.sync_metadata().await.unwrap();
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert!(
            store1.exists(k2_old),
            "old generation must be kept while syncing replacement fails"
        );

        drop(restore);
        c.eventually(
            "retried delete removes k2_old after sync error clears",
            Duration::from_secs(5),
            |c| !c.node(1).data.store().exists(k2_old),
        )
        .await;
        c.node(1).vfs.release(fh2, None).await;
    }
}

/// Regression test for #1626:
/// A stalled pre-delete replacement `fsync` runs off the 8 hot object-write
/// shard queues:
/// 1. New file writes (`ObjOp::Prepare`) and plain deletes (`sync_before: None`)
///    landing on the EXACT SAME object shard (`file.0 % 8`) complete immediately
///    without waiting for the stalled replacement sync.
/// 2. `reconcile()` runs without blocking and keeps the superseded generation
///    intact while its replacement sync is in flight.
/// 3. `drain_ops()` waits for the stalled pre-delete sync AND its follow-up
///    `ObjOp::Delete`, and the replacement object + shard dir are proven
///    durable strictly BEFORE the superseded generation is unlinked.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn pre_delete_replacement_sync_runs_off_object_shards_without_blocking_same_shard_writes() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let store1 = c.node(1).data.store().clone();
    let file_a = write_stable_file(&c, 1, "sync-stalled-a.bin", &[0x11u8; 64 << 10]).await;
    let k_a1 = ObjectKey::new(file_a, c.attr(1, file_a).unwrap().generation);
    let k_a2 = ObjectKey::new(file_a, Generation(k_a1.generation.0 + 1));
    let target_shard = file_a.0 % 8;

    // Also pre-create a separate file `file_c` on the EXACT same object shard
    // so we can test plain `ObjOp::Delete` (sync_before == None) on the same
    // shard while `file_a`'s replacement sync is stalled.
    let mut seq = 0u64;
    let file_c = loop {
        seq += 1;
        let name = format!("plain-del-probe-{seq}.bin");
        let f = write_stable_file(&c, 1, &name, b"plain-delete-same-shard").await;
        if f.0 % 8 == target_shard {
            break (f, name);
        }
    };
    let k_c = ObjectKey::new(file_c.0, c.attr(1, file_c.0).unwrap().generation);
    checkpoint_baseline_and_freeze(&c).await;

    let s1 = StoreHookGuard::register(store1.root());
    s1.reset();

    // Non-truncating rewrite of `file_a`: creates `k_a2` without inline fsync
    // and holds `k_a1` with `sync_before = Some(k_a2)`.
    let (fh_a, _) = c.node(1).vfs.open(file_a, oflags::WRONLY).await.unwrap();
    c.node(1)
        .vfs
        .write(fh_a, 0, vec![0x22u8; 4096])
        .await
        .unwrap();
    c.node(1).vfs.release(fh_a, None).await;
    c.eventually("file_a rewritten and stable", Duration::from_secs(5), |c| {
        c.attr(1, file_a)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation == k_a2.generation)
    })
    .await;
    assert!(store1.exists(k_a1) && store1.exists(k_a2));

    // Deterministically stall `file_a`'s off-shard pre-delete replacement sync.
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    *c.node(1).data.before_pre_delete_sync.0.lock().unwrap() = Some(Box::new(move || {
        let _ = entered_tx.send(());
        let _ = release_rx.recv();
    }));

    c.node(1).vfs.sync_metadata().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered_rx)
        .await
        .expect("pre-delete sync worker must enter before_pre_delete_sync hook")
        .unwrap();

    assert!(
        store1.exists(k_a1),
        "superseded generation k_a1 must remain intact while pre-delete sync is stalled"
    );
    assert_eq!(c.node(1).data.pending_sync_delete_count(), 1);
    assert!(c.node(1).data.has_held_deletes());

    // 1. `reconcile()` must not block behind the stalled sync and must NOT
    //    prematurely delete `k_a1`.
    tokio::time::timeout(Duration::from_secs(3), c.node(1).data.reconcile())
        .await
        .expect("reconcile must not block on stalled pre-delete sync")
        .unwrap();
    assert!(
        store1.exists(k_a1) && c.node(1).data.pending_sync_delete_count() == 1,
        "reconcile must keep k_a1 intact while its pre-delete sync is pending"
    );

    // 2. New file writes landing on the EXACT SAME object shard (`file_b.0 % 8 == file_a.0 % 8`)
    //    must complete immediately while `file_a`'s replacement sync is stalled!
    let file_b = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            seq += 1;
            let name = format!("same-shard-write-{seq}.bin");
            let payload = format!("fresh-write-on-shard-{target_shard}-{seq}").into_bytes();
            let f = write_stable_file(&c, 1, &name, &payload).await;
            if f.0 % 8 == target_shard {
                break (f, payload);
            }
        }
    })
    .await
    .expect("same-shard file creation/write must not wait for stalled pre-delete sync");
    assert_eq!(read_all_file(&c, 1, file_b.0).await, file_b.1);

    // 3. Plain delete (`sync_before == None`) on the EXACT SAME object shard
    //    also completes immediately without waiting for `file_a`'s stalled sync.
    c.node(1)
        .vfs
        .unlink(FileId::ROOT, file_c.1.as_bytes())
        .await
        .unwrap();
    c.eventually(
        "file_c removed in metadata after unlink orphan release",
        Duration::from_secs(5),
        |c| c.attr(1, file_c.0).is_none(),
    )
    .await;
    c.node(1).vfs.sync_metadata().await.unwrap();
    c.eventually(
        "same-shard plain delete completes while replacement sync is stalled",
        Duration::from_secs(5),
        |c| !c.node(1).data.store().exists(k_c),
    )
    .await;
    assert!(
        store1.exists(k_a1),
        "k_a1 must still be intact while its own pre-delete sync is stalled"
    );

    // 4. `drain_ops()` MUST wait until the in-flight pre-delete sync AND its
    //    resulting `ObjOp::Delete` finish, and `k_a2` + shard dir MUST already
    //    be durable at the moment `k_a1` is about to be unlinked.
    let delete_checked = Arc::new(AtomicBool::new(false));
    let k_a2_durable_before_unlink = Arc::new(AtomicBool::new(false));
    let delete_checked_cb = delete_checked.clone();
    let k_a2_durable_cb = k_a2_durable_before_unlink.clone();
    let s1_root = store1.root().to_path_buf();
    let s1_order = StoreHookGuard::register(&s1_root);
    *store1.before_delete.0.lock().unwrap() = Some(Box::new(move || {
        k_a2_durable_cb.store(s1_order.durable_objects().contains(&k_a2), Ordering::SeqCst);
        delete_checked_cb.store(true, Ordering::SeqCst);
    }));

    let data1 = c.node(1).data.clone();
    let drain_done = Arc::new(AtomicBool::new(false));
    let drain_done_task = drain_done.clone();
    let drain_task = tokio::spawn(async move {
        data1.drain_ops().await;
        drain_done_task.store(true, Ordering::SeqCst);
    });

    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !drain_done.load(Ordering::SeqCst),
        "drain_ops() must wait for in-flight pre-delete sync before returning"
    );

    let _ = release_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), drain_task)
        .await
        .expect("drain_ops() must finish promptly once pre-delete sync unblocks")
        .unwrap();

    assert!(
        !store1.exists(k_a1),
        "k_a1 must be unlinked once drain_ops() completes"
    );
    assert!(
        delete_checked.load(Ordering::SeqCst) && k_a2_durable_before_unlink.load(Ordering::SeqCst),
        "k_a2 + shard dir must be durably synced strictly BEFORE k_a1 is unlinked: {:?}",
        s1.events()
    );
    assert_eq!(c.node(1).data.held_delete_count(), 0);
    assert_eq!(c.node(1).data.pending_sync_delete_count(), 0);
    let got_a = read_all_file(&c, 1, file_a).await;
    assert_eq!(got_a.len(), 64 << 10);
    assert!(got_a[..4096].iter().all(|&b| b == 0x22));
    assert!(got_a[4096..].iter().all(|&b| b == 0x11));
}

/// Regression test for #1626:
/// 1. Saturating ALL 4 off-shard pre-delete sync workers simultaneously still
///    leaves all 8 object-write shard queues completely responsive.
/// 2. Same-file concurrent operations while `gen 1`'s pre-delete sync
///    (targeting `gen 2`) is stalled — non-truncating rewrite `gen 2 -> gen 3`
///    (both undurable clone and durable in-place rekey) and file unlink —
///    complete cleanly without data loss, premature deletion, or leaked orphans.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn pre_delete_sync_saturated_workers_do_not_stall_object_shards_and_preserve_same_file_ordering()
 {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let store1 = c.node(1).data.store().clone();
    let s1 = StoreHookGuard::register(store1.root());

    // Part A: Saturate all 4 pre-delete sync workers simultaneously.
    let mut sync_files: [Option<FileId>; 4] = [None; 4];
    let mut seq = 0u64;
    while sync_files.iter().any(Option::is_none) {
        seq += 1;
        let f = write_stable_file(&c, 1, &format!("sat-base-{seq}.bin"), &[0x10u8; 8192]).await;
        let slot = (f.0 as usize) % 4;
        if sync_files[slot].is_none() {
            sync_files[slot] = Some(f);
        }
    }
    let sync_files: Vec<FileId> = sync_files.into_iter().map(Option::unwrap).collect();
    checkpoint_baseline_and_freeze(&c).await;
    s1.reset();

    let mut releases = Vec::new();
    let mut old_keys = Vec::new();
    let mut new_keys = Vec::new();
    for (idx, &f) in sync_files.iter().enumerate() {
        let k_old = ObjectKey::new(f, c.attr(1, f).unwrap().generation);
        let k_new = ObjectKey::new(f, Generation(k_old.generation.0 + 1));
        let (fh, _) = c.node(1).vfs.open(f, oflags::WRONLY).await.unwrap();
        c.node(1)
            .vfs
            .write(fh, 0, vec![0x30 + idx as u8; 4096])
            .await
            .unwrap();
        c.node(1).vfs.release(fh, None).await;
        c.eventually("sat rewrite stable", Duration::from_secs(5), |c| {
            c.attr(1, f).is_some_and(|a| {
                a.gen_state == GenState::Stable && a.generation == k_new.generation
            })
        })
        .await;

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *c.node(1).data.before_pre_delete_sync.0.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        }));
        c.node(1).vfs.sync_metadata().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .expect("sync shard must enter barrier")
            .unwrap();
        releases.push(release_tx);
        old_keys.push(k_old);
        new_keys.push(k_new);
    }
    assert_eq!(c.node(1).data.pending_sync_delete_count(), 4);

    // While ALL 4 pre-delete sync workers are stalled, write & read fresh files
    // across ALL 8 object-write shards under a tight timeout.
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut seen_shards = [false; 8];
        while !seen_shards.iter().all(|&s| s) {
            seq += 1;
            let payload = format!("all-8-shards-{seq}").into_bytes();
            let f = write_stable_file(&c, 1, &format!("sat-new-{seq}.bin"), &payload).await;
            seen_shards[(f.0 as usize) % 8] = true;
            assert_eq!(read_all_file(&c, 1, f).await, payload);
        }
    })
    .await
    .expect("all 8 object shards must remain responsive while all 4 sync workers are stalled");

    for tx in releases {
        let _ = tx.send(());
    }
    tokio::time::timeout(Duration::from_secs(5), c.node(1).data.drain_ops())
        .await
        .expect("drain_ops after releasing saturated sync workers");
    for (&k_old, &k_new) in old_keys.iter().zip(&new_keys) {
        assert!(!store1.exists(k_old), "{k_old:?} must be deleted");
        assert!(
            s1.durable_objects().contains(&k_new),
            "{k_new:?} must be durable before {k_old:?} was deleted"
        );
    }
    assert_eq!(c.node(1).data.pending_sync_delete_count(), 0);

    // Part B1: Same-file concurrent non-truncating rewrite (`gen 2 -> gen 3`)
    // while `gen 1`'s pre-delete sync (targeting `gen 2`) is stalled in flight.
    let file_f = write_stable_file(&c, 1, "same-file-chain.bin", &[0x41u8; 16 << 10]).await;
    let k_f1 = ObjectKey::new(file_f, c.attr(1, file_f).unwrap().generation);
    let k_f2 = ObjectKey::new(file_f, Generation(k_f1.generation.0 + 1));
    let k_f3 = ObjectKey::new(file_f, Generation(k_f1.generation.0 + 2));
    checkpoint_baseline_and_freeze(&c).await;
    s1.reset();

    let (fh, _) = c.node(1).vfs.open(file_f, oflags::WRONLY).await.unwrap();
    c.node(1)
        .vfs
        .write(fh, 0, vec![0x42u8; 4096])
        .await
        .unwrap();
    c.node(1).vfs.release(fh, None).await;
    c.eventually("file_f gen 2 stable", Duration::from_secs(5), |c| {
        c.attr(1, file_f)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation == k_f2.generation)
    })
    .await;

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    *c.node(1).data.before_pre_delete_sync.0.lock().unwrap() = Some(Box::new(move || {
        let _ = entered_tx.send(());
        let _ = release_rx.recv();
    }));
    c.node(1).vfs.sync_metadata().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered_rx)
        .await
        .unwrap()
        .unwrap();

    // Rewrite `file_f` AGAIN (`gen 2 -> gen 3`) while `k_f1`'s sync of `k_f2` is stalled!
    let (fh, _) = c.node(1).vfs.open(file_f, oflags::WRONLY).await.unwrap();
    c.node(1)
        .vfs
        .write(fh, 0, vec![0x43u8; 4096])
        .await
        .unwrap();
    c.node(1).vfs.release(fh, None).await;
    c.eventually("file_f gen 3 stable", Duration::from_secs(5), |c| {
        c.attr(1, file_f)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation == k_f3.generation)
    })
    .await;
    assert_eq!(
        read_all_file(&c, 1, file_f).await[..4096],
        vec![0x43u8; 4096]
    );

    let _ = release_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), c.node(1).data.drain_ops())
        .await
        .expect("drain_ops after same-file concurrent rewrite");
    assert!(!store1.exists(k_f1) && !store1.exists(k_f2) && store1.exists(k_f3));
    assert!(
        s1.durable_objects().contains(&k_f3),
        "k_f3 must be durable before k_f2 is unlinked"
    );
    let got_f = read_all_file(&c, 1, file_f).await;
    assert_eq!(got_f.len(), 16 << 10);
    assert!(got_f[..4096].iter().all(|&b| b == 0x43));
    assert!(got_f[4096..].iter().all(|&b| b == 0x41));

    // Part B2: Same-file durable `unlink` removes `gen 2` on the object shard
    // WHILE `gen 1`'s pre-delete sync (targeting `gen 2`) is stalled in flight:
    // releasing the barrier must handle `NotFound` cleanly and delete `gen 1`.
    let file_g = write_stable_file(&c, 1, "same-file-unlink-race.bin", &[0x51u8; 8192]).await;
    let k_g1 = ObjectKey::new(file_g, c.attr(1, file_g).unwrap().generation);
    let k_g2 = ObjectKey::new(file_g, Generation(k_g1.generation.0 + 1));
    checkpoint_baseline_and_freeze(&c).await;

    let (fh, _) = c.node(1).vfs.open(file_g, oflags::WRONLY).await.unwrap();
    c.node(1)
        .vfs
        .write(fh, 0, vec![0x52u8; 4096])
        .await
        .unwrap();
    c.node(1).vfs.release(fh, None).await;
    c.eventually("file_g gen 2 stable", Duration::from_secs(5), |c| {
        c.attr(1, file_g)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation == k_g2.generation)
    })
    .await;

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    *c.node(1).data.before_pre_delete_sync.0.lock().unwrap() = Some(Box::new(move || {
        let _ = entered_tx.send(());
        let _ = release_rx.recv();
    }));
    c.node(1).vfs.sync_metadata().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered_rx)
        .await
        .unwrap()
        .unwrap();

    // Unlink `file_g`, wait for orphan release to commit `FileDeleted`, and
    // sync metadata so `k_g2` is actually unlinked while `k_g1`'s sync
    // targeting `k_g2` is still paused at the hook!
    c.node(1)
        .vfs
        .unlink(FileId::ROOT, b"same-file-unlink-race.bin")
        .await
        .unwrap();
    c.eventually(
        "file_g removed in metadata after unlink orphan release",
        Duration::from_secs(5),
        |c| c.attr(1, file_g).is_none(),
    )
    .await;
    c.node(1).vfs.sync_metadata().await.unwrap();
    c.eventually(
        "k_g2 unlinked while k_g1 pre-delete sync is stalled",
        Duration::from_secs(5),
        |c| !c.node(1).data.store().exists(k_g2),
    )
    .await;
    assert!(store1.exists(k_g1));

    let _ = release_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), c.node(1).data.drain_ops())
        .await
        .expect("drain_ops after unlink-during-pre-delete-sync");
    assert!(
        !store1.exists(k_g1) && !store1.exists(k_g2),
        "both k_g1 and k_g2 must be cleanly removed after unlink race"
    );
    assert_eq!(c.node(1).data.held_delete_count(), 0);
    assert_eq!(c.node(1).data.pending_sync_delete_count(), 0);
}

/// Regression test for #1626:
/// Orderly daemon shutdown (`Node::shutdown`) MUST wait for in-flight off-shard
/// pre-delete replacement syncs AND their follow-up `ObjOp::Delete` unlinks
/// before writing the clean-shutdown marker, while leaving uncheckpointed
/// `held_deletes` (waiting on voter quorum durability) intact on disk.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn orderly_shutdown_drains_in_flight_pre_delete_sync_and_keeps_uncheckpointed_held_deletes() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let store1 = c.node(1).data.store().clone();
    let file_x = write_stable_file(&c, 1, "shutdown-sync-x.bin", &[0x61u8; 16 << 10]).await;
    let file_y = write_stable_file(&c, 1, "shutdown-held-y.bin", b"keep-until-quorum").await;
    let k_x1 = ObjectKey::new(file_x, c.attr(1, file_x).unwrap().generation);
    let k_x2 = ObjectKey::new(file_x, Generation(k_x1.generation.0 + 1));
    let k_y = ObjectKey::new(file_y, c.attr(1, file_y).unwrap().generation);
    checkpoint_baseline_and_freeze(&c).await;

    let s1 = StoreHookGuard::register(store1.root());
    s1.reset();

    // Non-truncating rewrite of `file_x`, then release its pre-delete sync and
    // deterministically stall it in flight.
    let (fh_x, _) = c.node(1).vfs.open(file_x, oflags::WRONLY).await.unwrap();
    c.node(1)
        .vfs
        .write(fh_x, 0, vec![0x62u8; 4096])
        .await
        .unwrap();
    c.node(1).vfs.release(fh_x, None).await;
    c.eventually("file_x rewritten", Duration::from_secs(5), |c| {
        c.attr(1, file_x)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation == k_x2.generation)
    })
    .await;

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    *c.node(1).data.before_pre_delete_sync.0.lock().unwrap() = Some(Box::new(move || {
        let _ = entered_tx.send(());
        let _ = release_rx.recv();
    }));
    c.node(1).vfs.sync_metadata().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered_rx)
        .await
        .expect("pre-delete sync for file_x must start before shutdown")
        .unwrap();

    // Unlink `file_y` WITHOUT syncing metadata -> sits in `delete_gate.held`.
    c.node(1)
        .vfs
        .unlink(FileId::ROOT, b"shutdown-held-y.bin")
        .await
        .unwrap();
    c.eventually("file_y deleted in metadata", Duration::from_secs(5), |c| {
        c.attr(1, file_y).is_none()
    })
    .await;
    assert!(store1.exists(k_x1) && store1.exists(k_y));

    let shutdown_done = Arc::new(AtomicBool::new(false));
    let shutdown_done_check = shutdown_done.clone();
    let releaser = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !shutdown_done_check.load(Ordering::SeqCst),
            "Node::shutdown() must wait for in-flight pre-delete sync + unlink"
        );
        let _ = release_tx.send(());
    });

    tokio::time::timeout(Duration::from_secs(10), c.stop(1))
        .await
        .expect("orderly shutdown must complete promptly once pre-delete sync unblocks");
    shutdown_done.store(true, Ordering::SeqCst);
    releaser.await.unwrap();

    assert!(
        !store1.exists(k_x1),
        "in-flight pre-delete sync's follow-up unlink of k_x1 must finish before shutdown returns"
    );
    assert!(
        s1.durable_objects().contains(&k_x2),
        "k_x2 + shard dir must be synced before k_x1 is unlinked during shutdown: {:?}",
        s1.events()
    );
    assert!(
        store1.exists(k_y),
        "uncheckpointed held delete k_y must stay intact on disk across shutdown"
    );
    let marker = std::fs::read_to_string(c.state_dir(1).join("run.json")).unwrap();
    assert!(
        marker.contains("\"clean\": true") || marker.contains("\"clean\":true"),
        "clean shutdown marker must be true: {marker}"
    );

    // Restart node 1 and verify clean recovery + intact rewritten file_x.
    c.restart(1).await;
    c.eventually(
        "node 1 restarted and serving",
        Duration::from_secs(15),
        |c| c.node(1).data.caught_up() && c.node(1).data.lease_valid(),
    )
    .await;
    let got_x = read_all_file(&c, 1, file_x).await;
    assert_eq!(got_x.len(), 16 << 10);
    assert!(got_x[..4096].iter().all(|&b| b == 0x62));
    assert!(got_x[4096..].iter().all(|&b| b == 0x61));
}

/// Regression test for #1626 R2 (#5620):
/// A `spawn_delete_releaser` task that already passed its `stopping` check and
/// paused right before `release_ready_held_deletes()` MUST NOT be able to
/// enqueue a late pre-delete sync behind `drain_in_flight()`'s sync flush (or
/// after `end_clean()`), while an ALREADY-accepted in-flight pre-delete sync
/// MUST still finish its follow-up `ObjOp::Delete` unlink before clean
/// shutdown completes and deferred/unreleased held deletes stay intact on disk.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn orderly_shutdown_fences_paused_releaser_while_draining_accepted_sync() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let store1 = c.node(1).data.store().clone();
    let file_x = write_stable_file(&c, 1, "r2-accepted-x.bin", &[0x11u8; 16 << 10]).await;
    let file_z = write_stable_file(&c, 1, "r2-paused-rel-z.bin", &[0x22u8; 16 << 10]).await;
    let file_y = write_stable_file(&c, 1, "r2-deferred-y.bin", b"keep-uncheckpointed").await;
    let k_x1 = ObjectKey::new(file_x, c.attr(1, file_x).unwrap().generation);
    let k_x2 = ObjectKey::new(file_x, Generation(k_x1.generation.0 + 1));
    let k_z1 = ObjectKey::new(file_z, c.attr(1, file_z).unwrap().generation);
    let k_z2 = ObjectKey::new(file_z, Generation(k_z1.generation.0 + 1));
    let k_y = ObjectKey::new(file_y, c.attr(1, file_y).unwrap().generation);
    checkpoint_baseline_and_freeze(&c).await;

    let s1 = StoreHookGuard::register(store1.root());
    s1.reset();

    // 1. Dispatch an already-accepted pre-delete sync for `file_x` (`k_x1`)
    //    and deterministically stall it on `sync_worker`.
    let (fh_x, _) = c.node(1).vfs.open(file_x, oflags::WRONLY).await.unwrap();
    c.node(1)
        .vfs
        .write(fh_x, 0, vec![0x33u8; 4096])
        .await
        .unwrap();
    c.node(1).vfs.release(fh_x, None).await;
    c.eventually("file_x rewritten", Duration::from_secs(5), |c| {
        c.attr(1, file_x)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation == k_x2.generation)
    })
    .await;

    let (x_entered_tx, x_entered_rx) = tokio::sync::oneshot::channel();
    let (x_release_tx, x_release_rx) = std::sync::mpsc::channel::<()>();
    *c.node(1).data.before_pre_delete_sync.0.lock().unwrap() = Some(Box::new(move || {
        let _ = x_entered_tx.send(());
        let _ = x_release_rx.recv();
    }));
    c.node(1).vfs.sync_metadata().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), x_entered_rx)
        .await
        .expect("accepted pre-delete sync for file_x must start before shutdown")
        .unwrap();
    assert_eq!(c.node(1).data.pending_sync_delete_count(), 1);

    // 2. Rewrite `file_z` so `k_z1` sits in `delete_gate.held`, arm the
    //    releaser pause hook right after its stop check and BEFORE
    //    `release_ready_held_deletes()`, then advance durability so the
    //    releaser wakes, passes its stop check, and pauses right before enqueue.
    let (fh_z, _) = c.node(1).vfs.open(file_z, oflags::WRONLY).await.unwrap();
    c.node(1)
        .vfs
        .write(fh_z, 0, vec![0x44u8; 4096])
        .await
        .unwrap();
    c.node(1).vfs.release(fh_z, None).await;
    c.eventually("file_z rewritten", Duration::from_secs(5), |c| {
        c.attr(1, file_z)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation == k_z2.generation)
    })
    .await;

    let (rel_entered_tx, rel_entered_rx) = tokio::sync::oneshot::channel();
    let (rel_release_tx, rel_release_rx) = std::sync::mpsc::sync_channel::<()>(0);
    *c.node(1).data.before_releaser_release.0.lock().unwrap() = Some(Box::new(move || {
        let _ = rel_entered_tx.send(());
        let _ = tokio::task::block_in_place(|| rel_release_rx.recv());
    }));
    c.node(1).vfs.sync_metadata().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), rel_entered_rx)
        .await
        .expect("delete releaser must pass stop check and pause before release_ready_held_deletes")
        .unwrap();
    assert!(store1.exists(k_z1));
    assert_eq!(c.node(1).data.pending_sync_delete_count(), 1);

    // 3. Unlink `file_y` without syncing metadata -> deferred in `held`.
    c.node(1)
        .vfs
        .unlink(FileId::ROOT, b"r2-deferred-y.bin")
        .await
        .unwrap();
    c.eventually("file_y deleted in metadata", Duration::from_secs(5), |c| {
        c.attr(1, file_y).is_none()
    })
    .await;
    assert!(store1.exists(k_x1) && store1.exists(k_z1) && store1.exists(k_y));

    // Keep `data1` (and its shard/sync workers) alive past `c.stop(1)` so that
    // if the late releaser WERE allowed to enqueue behind the flush, workers
    // would actually execute the sync + delete and trip our assertions.
    let data1 = c.node(1).data.clone();

    let shutdown_done = Arc::new(AtomicBool::new(false));
    let shutdown_done_check = shutdown_done.clone();
    let unblocker = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !shutdown_done_check.load(Ordering::SeqCst),
            "shutdown must wait for already-accepted pre-delete sync k_x1"
        );
        let _ = x_release_tx.send(());
    });

    tokio::time::timeout(Duration::from_secs(10), c.stop(1))
        .await
        .expect("orderly shutdown must complete while releaser is paused");
    shutdown_done.store(true, Ordering::SeqCst);
    unblocker.await.unwrap();

    // Accepted sync + follow-up unlink finished before `end_clean()`.
    assert!(
        !store1.exists(k_x1),
        "accepted pre-delete sync's follow-up unlink of k_x1 must complete before shutdown returns"
    );
    assert!(
        s1.durable_objects().contains(&k_x2),
        "k_x2 + shard dir must be durable before k_x1 was unlinked: {:?}",
        s1.events()
    );
    assert!(store1.exists(k_z1) && store1.exists(k_y));
    let marker = std::fs::read_to_string(c.state_dir(1).join("run.json")).unwrap();
    assert!(
        marker.contains("\"clean\": true") || marker.contains("\"clean\":true"),
        "clean shutdown marker must be true: {marker}"
    );

    // 4. Release the paused releaser AFTER clean shutdown while workers are
    //    still alive: `delete_gate.shutdown_closed` MUST prevent it from
    //    enqueueing `k_z1` into `sync_shards` or `shards`.
    let deletions_at_shutdown = data1.deletions();
    s1.reset();
    rel_release_tx.send(()).unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    data1.drain_in_flight().await;

    assert!(
        store1.exists(k_z1),
        "late paused releaser must not enqueue or unlink k_z1 after shutdown"
    );
    assert!(
        store1.exists(k_y),
        "uncheckpointed deferred delete k_y must stay intact on disk"
    );
    assert_eq!(
        data1.deletions(),
        deletions_at_shutdown,
        "no post-shutdown object deletes may complete after releasing paused releaser"
    );
    assert!(
        s1.events().is_empty(),
        "no post-shutdown sync or delete I/O may occur after releasing paused releaser: {:?}",
        s1.events()
    );
    assert_eq!(data1.pending_sync_delete_count(), 0);
    assert_eq!(data1.held_delete_count(), 2);
    drop(data1);

    // Restart node 1 and verify clean recovery + intact rewritten files.
    c.restart(1).await;
    c.eventually(
        "node 1 restarted and serving",
        Duration::from_secs(15),
        |c| c.node(1).data.caught_up() && c.node(1).data.lease_valid(),
    )
    .await;
    let got_x = read_all_file(&c, 1, file_x).await;
    assert_eq!(got_x.len(), 16 << 10);
    assert!(got_x[..4096].iter().all(|&b| b == 0x33));
    assert!(got_x[4096..].iter().all(|&b| b == 0x11));
    let got_z = read_all_file(&c, 1, file_z).await;
    assert_eq!(got_z.len(), 16 << 10);
    assert!(got_z[..4096].iter().all(|&b| b == 0x44));
    assert!(got_z[4096..].iter().all(|&b| b == 0x22));
}

/// Regression test for #1626 R2 (#5620):
/// Orderly shutdown fences ALL other late/in-flight producers too:
/// 1. `submit_sync_later` paused after passing its stop check cannot re-enqueue
///    a delayed pre-delete sync behind the sync flush or after `end_clean()`.
/// 2. `submit_later` paused after passing its stop check cannot re-enqueue a
///    delayed `ObjOp::Delete` behind the object flush or after `end_clean()`.
/// 3. An in-flight `reconcile()` holding the exclusive `work` lock is fenced
///    by `drain_in_flight()` before `end_clean()`, and a late `reconcile()`
///    paused before acquiring `work` fails closed without touching disk.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn orderly_shutdown_fences_delayed_retries_and_reconcile() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let store1 = c.node(1).data.store().clone();
    let file_r = write_stable_file(&c, 1, "r2-sync-retry.bin", &[0x51u8; 8192]).await;
    let file_d = write_stable_file(&c, 1, "r2-op-retry.bin", &[0x61u8; 8192]).await;
    let k_r1 = ObjectKey::new(file_r, c.attr(1, file_r).unwrap().generation);
    let k_r2 = ObjectKey::new(file_r, Generation(k_r1.generation.0 + 1));
    let k_d = ObjectKey::new(file_d, c.attr(1, file_d).unwrap().generation);
    checkpoint_baseline_and_freeze(&c).await;

    // 1. Trigger `submit_sync_later` for `k_r1` by moving `k_r2` aside after
    //    rewrite finalizes, pause the delayed retry right after its stop check,
    //    then restore `k_r2` so an unfenced retry WOULD sync and delete `k_r1`.
    let (fh_r, _) = c.node(1).vfs.open(file_r, oflags::WRONLY).await.unwrap();
    c.node(1)
        .vfs
        .write(fh_r, 0, vec![0x52u8; 4096])
        .await
        .unwrap();
    c.node(1).vfs.release(fh_r, None).await;
    c.eventually("file_r rewritten", Duration::from_secs(5), |c| {
        c.attr(1, file_r)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation == k_r2.generation)
    })
    .await;
    let k_r2_path = store1.path(k_r2);
    let k_r2_aside = store1.root().join("staging").join("r2-sync-retry.aside");
    std::fs::rename(&k_r2_path, &k_r2_aside).unwrap();

    let (sync_retry_entered_tx, sync_retry_entered_rx) = tokio::sync::oneshot::channel();
    let (sync_retry_release_tx, sync_retry_release_rx) = std::sync::mpsc::sync_channel::<()>(0);
    *c.node(1).data.before_sync_retry_enqueue.0.lock().unwrap() = Some(Box::new(move || {
        let _ = sync_retry_entered_tx.send(());
        let _ = tokio::task::block_in_place(|| sync_retry_release_rx.recv());
    }));
    c.node(1).vfs.sync_metadata().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), sync_retry_entered_rx)
        .await
        .expect("submit_sync_later must wake, pass stop check, and pause before enqueue")
        .unwrap();
    std::fs::rename(&k_r2_aside, &k_r2_path).unwrap();
    assert!(store1.exists(k_r1) && store1.exists(k_r2));

    // 2. Trigger `submit_later` for `ObjOp::Delete { k_d }` by holding a local
    //    `Claim` on `k_d`, pause the delayed retry right after its stop check,
    //    then drop the claim so an unfenced retry (or reconcile) WOULD delete `k_d`.
    let claim_d = c
        .node(1)
        .data
        .claim(NodeId(1).live_store(), &store1, k_d)
        .await;
    c.node(1)
        .vfs
        .unlink(FileId::ROOT, b"r2-op-retry.bin")
        .await
        .unwrap();
    c.eventually("file_d removed in metadata", Duration::from_secs(5), |c| {
        c.attr(1, file_d).is_none()
    })
    .await;

    let (op_retry_entered_tx, op_retry_entered_rx) = tokio::sync::oneshot::channel();
    let (op_retry_release_tx, op_retry_release_rx) = std::sync::mpsc::sync_channel::<()>(0);
    *c.node(1).data.before_op_retry_enqueue.0.lock().unwrap() = Some(Box::new(move || {
        let _ = op_retry_entered_tx.send(());
        let _ = tokio::task::block_in_place(|| op_retry_release_rx.recv());
    }));
    c.node(1).vfs.sync_metadata().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), op_retry_entered_rx)
        .await
        .expect("submit_later must wake, pass stop check, and pause before enqueue")
        .unwrap();
    drop(claim_d);
    assert!(store1.exists(k_d));

    // 3. Start BOTH an ongoing `reconcile()` paused while holding the
    //    exclusive `work` lock (`before_reconcile`) AND a late `reconcile()`
    //    paused right before acquiring `work` (`before_reconcile_lock`).
    let data1 = c.node(1).data.clone();

    let (rec_in_entered_tx, rec_in_entered_rx) = tokio::sync::oneshot::channel();
    let (rec_in_release_tx, rec_in_release_rx) = std::sync::mpsc::channel::<()>();
    *data1.before_reconcile.0.lock().unwrap() = Some(Box::new(move || {
        let _ = rec_in_entered_tx.send(());
        let _ = rec_in_release_rx.recv();
    }));
    let rec_inflight = {
        let d = data1.clone();
        tokio::spawn(async move { d.reconcile().await })
    };
    tokio::time::timeout(Duration::from_secs(5), rec_in_entered_rx)
        .await
        .expect("in-flight reconcile must enter before_reconcile holding work")
        .unwrap();

    let (rec_late_entered_tx, rec_late_entered_rx) = tokio::sync::oneshot::channel();
    let (rec_late_release_tx, rec_late_release_rx) = std::sync::mpsc::sync_channel::<()>(0);
    *data1.before_reconcile_lock.0.lock().unwrap() = Some(Box::new(move || {
        let _ = rec_late_entered_tx.send(());
        let _ = tokio::task::block_in_place(|| rec_late_release_rx.recv());
    }));
    let rec_late = {
        let d = data1.clone();
        tokio::spawn(async move { d.reconcile().await })
    };
    tokio::time::timeout(Duration::from_secs(5), rec_late_entered_rx)
        .await
        .expect("late reconcile must pause right before acquiring work lock")
        .unwrap();

    let s1 = StoreHookGuard::register(store1.root());
    s1.reset();

    // 4. Orderly shutdown MUST wait for `rec_inflight` (holding `work`) before
    //    `end_clean()`, while NOT deadlocking on the paused late producers.
    let shutdown_done = Arc::new(AtomicBool::new(false));
    let shutdown_done_check = shutdown_done.clone();
    let unblocker = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !shutdown_done_check.load(Ordering::SeqCst),
            "shutdown must wait for ongoing reconcile holding work before end_clean()"
        );
        let _ = rec_in_release_tx.send(());
    });

    tokio::time::timeout(Duration::from_secs(10), c.stop(1))
        .await
        .expect("orderly shutdown must complete once ongoing reconcile releases work");
    shutdown_done.store(true, Ordering::SeqCst);
    unblocker.await.unwrap();

    assert!(
        rec_inflight.await.unwrap().is_err(),
        "ongoing reconcile must bail cleanly on shutdown_closed without mutating disk"
    );
    let marker = std::fs::read_to_string(c.state_dir(1).join("run.json")).unwrap();
    assert!(
        marker.contains("\"clean\": true") || marker.contains("\"clean\":true"),
        "clean shutdown marker must be true: {marker}"
    );
    assert!(store1.exists(k_r1) && store1.exists(k_d));

    // 5. Release ALL paused late producers AFTER `end_clean()` while `data1`
    //    and its worker tasks are still alive: none may enqueue or delete.
    let deletions_at_shutdown = data1.deletions();
    s1.reset();
    sync_retry_release_tx.send(()).unwrap();
    op_retry_release_tx.send(()).unwrap();
    rec_late_release_tx.send(()).unwrap();

    assert!(
        tokio::time::timeout(Duration::from_secs(5), rec_late)
            .await
            .expect("late reconcile must exit promptly")
            .unwrap()
            .is_err(),
        "late reconcile must fail closed after shutdown_closed"
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    data1.drain_in_flight().await;

    assert!(
        store1.exists(k_r1),
        "paused submit_sync_later must not enqueue or unlink k_r1 after shutdown"
    );
    assert!(
        store1.exists(k_d),
        "paused submit_later and late reconcile must not unlink k_d after shutdown"
    );
    assert_eq!(
        data1.deletions(),
        deletions_at_shutdown,
        "no post-shutdown object deletes may complete after releasing paused producers"
    );
    assert!(
        s1.events().is_empty(),
        "no post-shutdown sync or delete I/O may occur after releasing paused producers: {:?}",
        s1.events()
    );
    drop(data1);
}

/// Regression test for #1626:
/// When an off-shard pre-delete replacement sync fails and enters retry:
/// 1. Same-shard writes continue immediately without stalling.
/// 2. `reconcile()` keeps the superseded object intact and `drain_ops()`
///    completes without deadlocking.
/// 3. `DataNode::look(..., clear=true)` fails closed (`NestError::Io`) instead
///    of unlinking the superseded object ahead of its replacement sync.
/// 4. Once the fault clears, the off-shard retry deletes the superseded object.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn sync_replacement_failure_stays_off_shard_and_claim_look_fails_closed() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.checkpoint_interval = Duration::from_secs(3600);
    let c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let store1 = c.node(1).data.store().clone();
    let file_a = write_stable_file(&c, 1, "fault-off-shard-a.bin", &[0x71u8; 8192]).await;
    let k_a1 = ObjectKey::new(file_a, c.attr(1, file_a).unwrap().generation);
    let k_a2 = ObjectKey::new(file_a, Generation(k_a1.generation.0 + 1));
    let target_shard = file_a.0 % 8;
    checkpoint_baseline_and_freeze(&c).await;

    let (fh_a, _) = c.node(1).vfs.open(file_a, oflags::WRONLY).await.unwrap();
    c.node(1)
        .vfs
        .write(fh_a, 0, vec![0x72u8; 4096])
        .await
        .unwrap();
    assert!(store1.exists(k_a1) && store1.exists(k_a2));

    // Move `k_a2` aside while still open for write -> `Ok(false)` retry loop.
    let k_a2_path = store1.path(k_a2);
    let k_a2_aside = store1
        .root()
        .join("staging")
        .join("fault-off-shard-k2.aside");
    std::fs::rename(&k_a2_path, &k_a2_aside).unwrap();

    c.node(1).vfs.sync_metadata().await.unwrap();
    c.eventually(
        "k_a1 moved to off-shard pending_sync retry loop",
        Duration::from_secs(5),
        |c| c.node(1).data.pending_sync_delete_count() == 1,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(store1.exists(k_a1));

    // 1. Same-shard write succeeds immediately while `k_a1` is retrying.
    let mut seq = 0u64;
    let (file_b, payload_b) = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            seq += 1;
            let payload = format!("during-sync-retry-{seq}").into_bytes();
            let f =
                write_stable_file(&c, 1, &format!("retry-same-shard-{seq}.bin"), &payload).await;
            if f.0 % 8 == target_shard {
                break (f, payload);
            }
        }
    })
    .await
    .expect("same-shard writes must not block during off-shard sync retries");
    assert_eq!(read_all_file(&c, 1, file_b).await, payload_b);

    // 2. `drain_ops()` must not deadlock while an off-shard sync is awaiting retry.
    tokio::time::timeout(Duration::from_secs(5), c.node(1).data.drain_ops())
        .await
        .expect("drain_ops() must not deadlock when an off-shard sync is awaiting retry");
    assert!(store1.exists(k_a1));

    // 3. `Claim::look(..., clear=true)` fails closed while `k_a1`'s replacement
    //    sync has not succeeded, refusing to unlink `k_a1`.
    let claim = Arc::new(
        c.node(1)
            .data
            .claim(NodeId(1).live_store(), &store1, k_a1)
            .await,
    );
    let err = c.node(1).data.look(&claim, true).await.unwrap_err();
    assert!(
        matches!(err, NestError::Io(_)),
        "Claim::look must fail closed with NestError::Io while replacement sync fails, got: {err:?}"
    );
    drop(claim);
    assert!(
        store1.exists(k_a1),
        "Claim::look must leave k_a1 intact on disk when replacement sync fails"
    );

    // 4. Restore `k_a2` -> off-shard retry succeeds and unlinks `k_a1`.
    std::fs::rename(&k_a2_aside, &k_a2_path).unwrap();
    c.eventually(
        "k_a1 deleted after replacement reappears",
        Duration::from_secs(5),
        |c| {
            !c.node(1).data.store().exists(k_a1)
                && c.node(1).data.pending_sync_delete_count() == 0
                && c.node(1).data.held_delete_count() == 0
        },
    )
    .await;
    c.node(1).vfs.release(fh_a, None).await;

    // 5. Transient sync I/O error (`Err(PermissionDenied)` while `k_b2` still
    //    exists on disk): `reconcile()` MUST keep `k_b1` intact (protected by
    //    `pending_sync`) and same-shard writes + `drain_ops()` stay healthy.
    if unsafe { libc::geteuid() } != 0 {
        use std::os::unix::fs::PermissionsExt;

        let file_io = write_stable_file(&c, 1, "fault-off-shard-io.bin", &[0x81u8; 8192]).await;
        let k_io1 = ObjectKey::new(file_io, c.attr(1, file_io).unwrap().generation);
        let k_io2 = ObjectKey::new(file_io, Generation(k_io1.generation.0 + 1));
        checkpoint_baseline_and_freeze(&c).await;

        let (fh_io, _) = c.node(1).vfs.open(file_io, oflags::WRONLY).await.unwrap();
        c.node(1)
            .vfs
            .write(fh_io, 0, vec![0x82u8; 4096])
            .await
            .unwrap();
        c.node(1).vfs.release(fh_io, None).await;
        c.eventually(
            "file_io rewritten and stable",
            Duration::from_secs(5),
            |c| {
                c.attr(1, file_io).is_some_and(|a| {
                    a.gen_state == GenState::Stable && a.generation == k_io2.generation
                })
            },
        )
        .await;

        let k_io2_path = store1.path(k_io2);
        let orig_mode = std::fs::metadata(&k_io2_path).unwrap().permissions().mode();
        struct RestoreMode(std::path::PathBuf, u32);
        impl Drop for RestoreMode {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(self.1));
            }
        }
        let restore = RestoreMode(k_io2_path.clone(), orig_mode);
        std::fs::set_permissions(&k_io2_path, std::fs::Permissions::from_mode(0o000)).unwrap();

        c.node(1).vfs.sync_metadata().await.unwrap();
        c.eventually(
            "k_io1 moved to pending_sync retry on Io error",
            Duration::from_secs(5),
            |c| c.node(1).data.pending_sync_delete_count() == 1,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(store1.exists(k_io1));

        // With `k_io2` present on disk, `reconcile()` MUST keep `k_io1` intact
        // because `is_delete_held` covers `pending_sync`.
        c.node(1).data.reconcile().await.unwrap();
        assert!(
            store1.exists(k_io1) && c.node(1).data.pending_sync_delete_count() == 1,
            "reconcile must keep k_io1 intact while its replacement sync fails with EACCES"
        );
        tokio::time::timeout(Duration::from_secs(5), c.node(1).data.drain_ops())
            .await
            .expect("drain_ops must not deadlock on EACCES sync retry");
        assert!(store1.exists(k_io1));

        drop(restore);
        c.eventually(
            "k_io1 deleted after EACCES clears",
            Duration::from_secs(5),
            |c| {
                !c.node(1).data.store().exists(k_io1)
                    && c.node(1).data.pending_sync_delete_count() == 0
            },
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn bench_import_5000_clean_4k_files() {
    use std::io::Write;
    use std::os::fd::AsRawFd;

    let c = TestCluster::start(3).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let make_clean_5000 = |dir: &Path| {
        std::fs::create_dir_all(dir).unwrap();
        let data = vec![0x5au8; 4096];
        for i in 0..5_000usize {
            let p = dir.join(format!("f-{i:05}.bin"));
            let mut f = std::fs::File::create(&p).unwrap();
            f.write_all(&data).unwrap();
        }
        // Flush filesystem so all 5,000 source files are clean on disk before timing.
        let df = std::fs::File::open(dir).unwrap();
        unsafe {
            libc::syncfs(df.as_raw_fd());
        }
    };

    let tmp = tempfile::tempdir().unwrap();
    for (label, mv, seal) in [
        (
            "import --move (5,000 clean 4 KiB, hard-link)",
            true,
            SealMode::Auto,
        ),
        (
            "import non---move sealed (5,000 clean 4 KiB, hard-link)",
            false,
            SealMode::All,
        ),
        (
            "import non---move unsealed (5,000 clean 4 KiB, reflink)",
            false,
            SealMode::Auto,
        ),
    ] {
        let dir = tmp.path().join(format!(
            "src-{}-{:?}",
            if mv { "move" } else { "keep" },
            seal
        ));
        make_clean_5000(&dir);
        let t0 = std::time::Instant::now();
        let job = c.node(1).placer.import(ImportOptions {
            src: dir.clone(),
            dst: format!("/bench-{}-{:?}", if mv { "move" } else { "keep" }, seal),
            r#move: mv,
            seal,
            copy: false,
        });
        c.eventually("bench import done", Duration::from_secs(120), |c| {
            c.node(1).placer.job(job).is_some_and(|j| j.finished)
        })
        .await;
        let secs = t0.elapsed().as_secs_f64();
        let prog = c.node(1).placer.import_progress(job).unwrap();
        assert!(prog.errors.is_empty(), "{label}: {:?}", prog.errors);
        assert_eq!(prog.files, 5_000, "{label}: {prog:?}");
        eprintln!(
            "BENCH {label}: {secs:.3} s (files={}, copied_bytes={})",
            prog.files, prog.copied_bytes
        );
    }
}
