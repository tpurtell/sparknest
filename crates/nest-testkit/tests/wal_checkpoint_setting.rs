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
use nest_raft::storage_hook::{DbKind, EventKind, FsyncKind, HookEvent, HookGuard};
use nest_store::ObjectKey;
use nest_testkit::TestCluster;
use nest_types::{FileId, GenState, NodeId, Setting};
use serde_json::{Value, json};
use std::path::Path;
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
    // Verify evict_generation ran the Sync barrier BEFORE proposing RetireReplica
    // (a meta SyncWal precedes the final RetireReplica disk write on voter 1).
    let ev1 = h1.events();
    let first_meta_sync = ev1
        .iter()
        .position(|e| e.db == DbKind::Meta && e.kind == EventKind::Fsync(FsyncKind::SyncWal))
        .unwrap();
    let last_meta_write = ev1
        .iter()
        .rposition(|e| e.db == DbKind::Meta && e.kind == EventKind::DiskWrite)
        .unwrap();
    assert!(
        first_meta_sync < last_meta_write,
        "evict_generation must sync meta.sqlite BEFORE applying RetireReplica (sync={first_meta_sync}, last_write={last_meta_write})"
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
