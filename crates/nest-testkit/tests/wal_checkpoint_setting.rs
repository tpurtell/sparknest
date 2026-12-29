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

    // --- Part A: Reflink-capable filesystem (btrfs `/tmp`) ---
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
    assert_eq!(
        prog.copied_bytes, 0,
        "reflink FS must CoW-clone shared inodes without copying"
    );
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

    // A3: unsealed non-`--move` (`move: false, seal: None`) reflinks on btrfs
    // so the store object does not share an inode with the retained source.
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

    // A4: sealed non-`--move` (`move: false, seal: All`) on btrfs:
    // - External hard link (`st_nlink == 2`) MUST hard-link (preserving ADR-096
    //   `user.sparknest.backing` == source inode with `nlink == 3`).
    // - Duplicate `dup-a.bin` + `dup-b.bin` in the same import keeps hard link
    //   for the first and reflinks the second to a distinct store inode.
    // - Re-importing a file whose inode ALREADY belongs to a store object
    //   reflinks the second store object so two store objects never alias.
    let sealed_dir = tmp.path().join("sealed-keep");
    let sealed_ext = tmp.path().join("sealed-external");
    std::fs::create_dir_all(&sealed_dir).unwrap();
    std::fs::create_dir_all(&sealed_ext).unwrap();
    let ext_file = sealed_dir.join("ext.bin");
    std::fs::write(&ext_file, b"adr096-external-hardlink").unwrap();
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
    // isolate via reflink rather than aliasing two store objects together.
    let (prog_re, _) = run_imp(ImportOptions {
        src: sealed_dir.clone(),
        dst: "/iso-sealed-ext-reimport".into(),
        r#move: false,
        seal: SealMode::All,
        copy: false,
    })
    .await;
    assert!(prog_re.errors.is_empty(), "{prog_re:?}");
    assert_eq!(prog_re.copied_bytes, 0);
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
        "re-importing an already-stored sealed inode must reflink to a distinct store inode"
    );

    let sealed_dup = tmp.path().join("sealed-dup");
    std::fs::create_dir_all(&sealed_dup).unwrap();
    std::fs::write(sealed_dup.join("dup-a.bin"), b"dup-sealed-bytes").unwrap();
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
    assert_eq!(prog_dup.copied_bytes, 0);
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

    let store1 = c.node(1).data.store();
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

/// Regression test for #1603 (Part 2, #52798):
/// Unsealing a hard-linked sealed store object (`st_nlink > 1`, such as a
/// sealed no-copy import preserving ADR-096 `user.sparknest.backing` or sealed
/// twins sharing an inode) atomically isolates it into a private inode BEFORE
/// clearing `sealed`:
/// - Part A (btrfs `/tmp`): O(1) CoW reflink (`0` copied bytes), invoked from
///   a REMOTE node via `DataReq::IsolateReplica`; mutating unsealed twin A
///   leaves twin B and external hard-linked sources 100% byte-intact.
/// - Part B (`/dev/shm` tmpfs via `add_disk`): free-space check refuses unseal
///   with `NoSpace` (leaving file sealed and inode untouched) when space is
///   insufficient, then performs full copy isolation + sync when space is
///   available; mutating unsealed twin A leaves twin B and external sources
///   100% byte-intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn unseal_isolates_shared_inode_via_reflink_on_btrfs_and_copy_on_tmpfs() {
    use std::os::unix::fs::MetadataExt;

    let c = TestCluster::start(3).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    // --- Part A: btrfs (`/tmp`) O(1) reflink isolation (0 copied bytes) ---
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
    let store1 = c.node(1).data.store();
    assert_eq!(
        std::fs::symlink_metadata(store1.path(key_a)).unwrap().ino(),
        orig_ino_a,
        "sealed no-copy import must preserve ADR-096 shared inode"
    );

    // Also create a second sealed twin `twin_b_real` sharing the exact same
    // inode in `store1` (reproducing sealed twins from separate/earlier imports).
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

    assert!(store1.nlink(key_a).unwrap() >= 4);
    assert_eq!(
        std::fs::symlink_metadata(store1.path(key_b_real))
            .unwrap()
            .ino(),
        orig_ino_a
    );

    // Unseal `twin_a` from REMOTE node 2 -> exercises `DataReq::IsolateReplica`!
    let hook1 = StoreHookGuard::register(store1.root());
    hook1.reset();
    let unsealed_a = c.node(2).vfs.seal(twin_a, false).await.unwrap();
    assert!(!unsealed_a.sealed);
    assert_eq!(
        store1.nlink(key_a).unwrap(),
        1,
        "unsealed store object must own a private inode (st_nlink == 1)"
    );
    assert_ne!(
        std::fs::symlink_metadata(store1.path(key_a)).unwrap().ino(),
        orig_ino_a,
        "unsealed store object must have a new inode distinct from twin B and external source"
    );
    assert!(
        hook1.durable_objects().contains(&key_a),
        "isolated inode + shard dir must be synced before unseal commits"
    );
    assert!(
        hook1.events().iter().any(|e| matches!(
            e.kind,
            StoreEventKind::IsolateReflink { key } if key == key_a
        )),
        "btrfs unseal must isolate via O(1) reflink: {:?}",
        hook1.events()
    );
    assert!(
        !hook1
            .events()
            .iter()
            .any(|e| matches!(e.kind, StoreEventKind::IsolateCopy { .. })),
        "btrfs unseal must copy 0 bytes: {:?}",
        hook1.events()
    );

    // Mutate `twin_a` via non-truncating write -> twin B and external sources
    // MUST remain 100% byte-intact!
    let (fh, _) = c.node(2).vfs.open(twin_a, oflags::WRONLY).await.unwrap();
    c.node(2)
        .vfs
        .write(fh, 0, b"CORRUPTION-TEST-BTRFS".to_vec())
        .await
        .unwrap();
    c.node(2).vfs.release(fh, None).await;
    c.eventually("twin_a rewrite stable", Duration::from_secs(5), |c| {
        c.attr(1, twin_a)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation > key_a.generation)
    })
    .await;

    let got_a = read_all_file(&c, 1, twin_a).await;
    assert_eq!(&got_a[..21], b"CORRUPTION-TEST-BTRFS");
    assert_eq!(read_all_file(&c, 1, twin_b_real).await, payload_a);
    assert_eq!(std::fs::read(&ext_a).unwrap(), payload_a);
    assert_eq!(std::fs::read(&ext_a_link).unwrap(), payload_a);

    // --- Part B: `/dev/shm` tmpfs (non-reflink copy isolation + free-space check) ---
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

    // Create a sealed twin `twin_b_shm` sharing the exact same inode on `shm_store`.
    let twin_b_shm = match c
        .node(1)
        .meta
        .propose(Command::ReserveFileIds { count: 1 })
        .await
        .unwrap()
    {
        nest_meta::Reply::FileIds(id) => id,
        other => panic!("{other:?}"),
    };
    let key_b_shm = ObjectKey::new(twin_b_shm, Generation(1));
    std::fs::hard_link(&ext_shm, shm_store.path(key_b_shm)).unwrap();
    shm_store.sync_object_and_dir(key_b_shm).unwrap();
    c.node(1)
        .meta
        .propose(Command::Batch(vec![
            Command::Import {
                parent: FileId::ROOT,
                name: b"twin-b-shm.bin".to_vec(),
                file: twin_b_shm,
                perm: 0o644,
                size: payload_shm.len() as u64,
                mtime: nest_types::Timestamp::now(),
                node: NodeId(1),
                sealed: true,
                now: nest_types::Timestamp::now(),
            },
            Command::PublishReplica {
                file: twin_b_shm,
                generation: Generation(1),
                store: shm_store_id,
            },
            Command::RetireReplica {
                file: twin_b_shm,
                generation: Generation(1),
                store: NodeId(1).live_store(),
                allow_last: true,
            },
        ]))
        .await
        .unwrap();
    c.converge().await;

    // 1. Free-space refusal check BEFORE copying on non-reflink tmpfs.
    shm_store.set_free(Some(64 << 10));
    let err = c
        .node(2)
        .vfs
        .seal(twin_a_shm, false)
        .await
        .expect_err("insufficient free space must refuse non-reflink unseal copy");
    assert_eq!(err, NestError::NoSpace);
    assert!(
        c.attr(1, twin_a_shm).unwrap().sealed,
        "failed unseal must leave file sealed"
    );
    assert_eq!(
        std::fs::symlink_metadata(shm_store.path(key_a_shm))
            .unwrap()
            .ino(),
        orig_ino_shm
    );

    // 2. Restore free space -> unseal from REMOTE node 2 copies & isolates on tmpfs.
    shm_store.set_free(None);
    let hook_shm = StoreHookGuard::register(shm_store.root());
    hook_shm.reset();
    let unsealed_shm = c.node(2).vfs.seal(twin_a_shm, false).await.unwrap();
    assert!(!unsealed_shm.sealed);
    assert_eq!(shm_store.nlink(key_a_shm).unwrap(), 1);
    assert_ne!(
        std::fs::symlink_metadata(shm_store.path(key_a_shm))
            .unwrap()
            .ino(),
        orig_ino_shm
    );
    assert!(hook_shm.durable_objects().contains(&key_a_shm));
    assert!(
        hook_shm.events().iter().any(|e| matches!(
            e.kind,
            StoreEventKind::IsolateCopy { key, bytes }
                if key == key_a_shm && bytes == payload_shm.len() as u64
        )),
        "tmpfs unseal must isolate via full copy: {:?}",
        hook_shm.events()
    );

    // Mutate `twin_a_shm` -> `twin_b_shm`, `ext_shm`, and `ext_shm_link` stay
    // 100% byte-intact!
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
    assert_eq!(read_all_file(&c, 1, twin_b_shm).await, payload_shm);
    assert_eq!(std::fs::read(&ext_shm).unwrap(), payload_shm);
    assert_eq!(std::fs::read(&ext_shm_link).unwrap(), payload_shm);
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
