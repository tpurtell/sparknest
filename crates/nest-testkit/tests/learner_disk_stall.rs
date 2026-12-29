//! End-to-end regression suite for #1460:
//! - A non-voting learner whose local disk stalls on fsync (and raft.sqlite
//!   writes) keeps answering leader heartbeats and renewing its read lease
//!   without weakening ADR-015 freshness/fencing or lowering `meta.sqlite`'s
//!   `PRAGMA synchronous = NORMAL`.
//! - Voters still enforce strict durable fsync under the exact same stall hook
//!   (reproducing the pre-fix failure mode on strict storage).
//! - Learner crash recovery reconciles stale `raft.sqlite` against newer
//!   `meta.sqlite` cleanly (catching up via both log replay and snapshot
//!   reinstall after leader compaction).
//! - Learner -> voter promotion synchronously syncs `meta.sqlite` BEFORE
//!   flushing and fsyncing `raft.sqlite` and switching back to strict periodic
//!   checkpointing before committing; voter -> learner demotion cleanly
//!   re-enters learner mode after commit/apply.

use nest_data::vfs::oflags;
use nest_meta::Command;
use nest_raft::storage_hook::{DbKind, EventKind, HookGuard};
use nest_store::ObjectKey;
use nest_testkit::TestCluster;
use nest_types::{FileId, GenState, NodeId};
use std::time::{Duration, Instant};

fn leader_heartbeat_timeouts(c: &TestCluster, leader: u64, peer: u64) -> u64 {
    c.node(leader)
        .meta
        .raft_peers()
        .into_iter()
        .find(|p| p.peer == NodeId(peer))
        .map_or(0, |p| p.heartbeat.timeouts)
}

async fn write_file(c: &TestCluster, node: u64, name: &str, content: &[u8]) -> FileId {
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
    v.write(fh, 0, content.to_vec()).await.unwrap();
    v.release(fh, None).await;
    c.eventually("file stable", Duration::from_secs(5), |c| {
        c.attr(node, a.id)
            .is_some_and(|a| a.gen_state == GenState::Stable)
    })
    .await;
    c.converge().await;
    a.id
}

async fn read_all(c: &TestCluster, node: u64, file: FileId) -> Vec<u8> {
    let v = &c.node(node).vfs;
    let (fh, _) = v.open(file, 0).await.unwrap();
    let mut out = Vec::new();
    loop {
        let b = v.read(fh, out.len() as u64, 1 << 20).await.unwrap();
        if b.is_empty() {
            break;
        }
        out.extend_from_slice(&b);
    }
    v.release(fh, None).await;
    out
}

/// With the fix, a stalled-disk non-voting learner keeps answering leader
/// heartbeats and confirming its read lease (while keeping `meta.sqlite` at
/// `PRAGMA synchronous = NORMAL` and WAL < 64 MiB threshold), continues
/// serving local reads, sees fresh committed writes via `barrier()`, and still
/// honors ADR-015 fencing revocations immediately.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn stalled_disk_learner_keeps_lease_and_heartbeats_while_serving_fresh_reads() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.heartbeat_ms = 50;
    tuning.lease = Duration::from_millis(600);
    tuning.checkpoint_interval = Duration::from_millis(100);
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
    for v in 1..=3 {
        assert!(
            !c.node(v).meta.is_learner_durability(),
            "voter {v} must stay in strict durability mode"
        );
    }
    // Verify learner meta.sqlite stays at PRAGMA synchronous = NORMAL (1) and
    // journal_size_limit = WAL_LIMIT (8 MiB, strictly below 64 MiB threshold).
    assert_eq!(
        c.node(4).meta.meta_writer_pragmas(),
        Some((1, nest_raft::checkpoint::WAL_LIMIT)),
        "learner meta.sqlite must stay synchronous=NORMAL with journal_size_limit=WAL_LIMIT"
    );

    // Replicate a file onto learner 4 so we can test local reads + fencing
    // (also drains any pre-learner boot WAL-restart state before hooking).
    let f = write_file(&c, 1, "weights.bin", b"generation-one-data").await;
    c.node(4).vfs.replicate_here(f).await.unwrap();
    c.converge().await;
    let gen1 = c.attr(4, f).unwrap().generation;
    assert!(c.node(4).data.servable(ObjectKey::new(f, gen1)));

    let leader = c.wait_leader().await;
    let hb_before = leader_heartbeat_timeouts(&c, leader, 4);
    let lapses_before = c.node(4).data.lease_lapses();

    // Inject severe fsync AND raft.sqlite write stalls (> lease = 600 ms and
    // 18x heartbeat = 50 ms) on learner 4.
    let hook = HookGuard::register(c.state_dir(4));
    hook.set_fsync_delay(Duration::from_millis(900));
    hook.set_raft_write_delay(Duration::from_millis(900));

    let start = Instant::now();
    let mut seq = 0u64;
    while start.elapsed() < Duration::from_secs(4) {
        seq += 1;
        c.node(leader)
            .meta
            .propose(Command::SetSetting {
                name: format!("tick-{seq}"),
                value: Some(seq),
            })
            .await
            .unwrap();
        assert!(
            c.node(4).data.lease_valid(),
            "learner lost its lease at tick {seq}"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    // Freshness: learner sees the latest write after barrier() within one lease.
    tokio::time::timeout(Duration::from_millis(600), c.node(4).meta.barrier())
        .await
        .expect("learner barrier completed within lease")
        .unwrap();
    let settings = nest_meta::query::settings(&c.node(4).meta.open_reader().unwrap()).unwrap();
    assert!(
        settings
            .iter()
            .any(|(k, v)| k == &format!("tick-{seq}") && *v == seq),
        "learner missing latest committed setting tick-{seq}"
    );
    assert_eq!(read_all(&c, 4, f).await, b"generation-one-data");

    // ADR-015 fencing under stalled disk: voter 1 mutates the file; learner 4
    // must fence generation 1 promptly and observe the new generation's bytes.
    let v1 = &c.node(1).vfs;
    let (fh, _) = v1.open(f, oflags::RDWR | oflags::TRUNC).await.unwrap();
    v1.write(fh, 0, b"generation-two-data".to_vec())
        .await
        .unwrap();
    v1.release(fh, None).await;
    c.eventually("file rewritten", Duration::from_secs(5), |c| {
        c.attr(4, f)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.generation > gen1)
    })
    .await;
    assert!(
        !c.node(4).data.servable(ObjectKey::new(f, gen1)),
        "old generation must not remain servable after revocation"
    );
    assert_eq!(read_all(&c, 4, f).await, b"generation-two-data");

    let hb_after = leader_heartbeat_timeouts(&c, leader, 4);
    let stats = hook.stats();
    let lapses = c.node(4).data.lease_lapses().saturating_sub(lapses_before);
    eprintln!(
        "AFTER_FIX_LEARNER: hb_timeouts={} lease_lapses={} stats={stats:?}",
        hb_after.saturating_sub(hb_before),
        lapses,
    );
    assert_eq!(
        hb_after, hb_before,
        "learner must incur zero heartbeat timeouts under stalled fsync (stats={stats:?})"
    );
    assert_eq!(
        lapses, 0,
        "learner must not lose lease under stalled fsync (stats={stats:?})"
    );
    assert_eq!(
        stats.raft_fsyncs, 0,
        "learner must execute zero raft.sqlite fsyncs during steady state: {stats:?}"
    );
    assert_eq!(
        stats.meta_fsyncs, 0,
        "learner must execute zero meta.sqlite fsyncs while WAL < 64 MiB threshold: {stats:?}"
    );
    assert_eq!(
        stats.raft_disk_writes, 0,
        "learner must execute zero raft.sqlite disk writes during steady state: {stats:?}"
    );
}

/// Voters keep strict ADR-026 durability: under the exact same slow-fsync hook,
/// a follower voter still runs checkpoints, WAL-restart fsyncs, and
/// `sync_barrier` fsyncs (proving the hook reproduces the strict-mode stall and
/// voters are not weakened).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn voter_still_enforces_strict_fsync_under_same_stall_hook() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.heartbeat_ms = 50;
    tuning.lease = Duration::from_millis(600);
    tuning.checkpoint_interval = Duration::from_millis(100);
    let c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;

    let leader = c.wait_leader().await;
    let follower = (1..=3).find(|&id| id != leader).unwrap();
    assert!(!c.node(follower).meta.is_learner_durability());

    let hb_before = leader_heartbeat_timeouts(&c, leader, follower);
    let lapses_before = c.node(follower).data.lease_lapses();
    let hook = HookGuard::register(c.state_dir(follower));
    hook.set_fsync_delay(Duration::from_millis(900));

    let mut voter_lease_dropped = false;
    let start = Instant::now();
    let mut seq = 0u64;
    while start.elapsed() < Duration::from_secs(4) {
        seq += 1;
        let _ = c
            .node(leader)
            .meta
            .propose(Command::SetSetting {
                name: format!("voter-tick-{seq}"),
                value: Some(seq),
            })
            .await;
        if !c.node(follower).data.lease_valid() {
            voter_lease_dropped = true;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    let hb_after = leader_heartbeat_timeouts(&c, leader, follower);
    let lapses = c
        .node(follower)
        .data
        .lease_lapses()
        .saturating_sub(lapses_before);
    let stats = hook.stats();
    eprintln!(
        "VOTER_STRICT: hb_timeouts={} lease_dropped={} lease_lapses={} stats={stats:?}",
        hb_after.saturating_sub(hb_before),
        voter_lease_dropped,
        lapses,
    );
    assert!(
        stats.raft_fsyncs > 0 && stats.meta_fsyncs > 0 && stats.raft_disk_writes > 0,
        "voter must still perform strict raft/meta fsyncs and raft disk writes: {stats:?}"
    );
    assert!(
        hb_after > hb_before,
        "strict voter must still hit heartbeat timeouts when its fsync stalls > heartbeat_ms"
    );
    assert!(
        voter_lease_dropped && lapses >= 1,
        "strict voter must still lose its lease when its fsync stalls > lease (dropped={voter_lease_dropped}, lapses={lapses})"
    );

    // Explicit durability barrier (`sync_barrier`) must fsync voter WALs.
    hook.set_fsync_delay(Duration::from_millis(250));
    hook.reset_stats();
    let other_follower = (1..=3).find(|&id| id != leader && id != follower).unwrap();
    let hook_other = HookGuard::register(c.state_dir(other_follower));
    hook_other.set_fsync_delay(Duration::from_millis(250));
    let t0 = Instant::now();
    c.node(leader).meta.sync_barrier().await.unwrap();
    let took = t0.elapsed();
    let total_sync_wal = hook.stats().sync_wal_fsyncs + hook_other.stats().sync_wal_fsyncs;
    assert!(
        total_sync_wal >= 1 && took >= Duration::from_millis(200),
        "sync_barrier must fsync voter WALs (sync_wal={total_sync_wal}, took={took:?})"
    );
}

fn copy_raft_files(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for name in [
        "raft.sqlite",
        "raft.sqlite-wal",
        "raft.sqlite-shm",
        "raft.sqlite-journal",
    ] {
        let src = from.join(name);
        let dst = to.join(name);
        if src.exists() {
            std::fs::copy(src, dst).unwrap();
        } else {
            let _ = std::fs::remove_file(dst);
        }
    }
}

/// Learner crash recovery with un-flushed in-memory Raft log tail AND stale
/// on-disk snapshot: restarting reconciles stale `raft.sqlite` against
/// `meta.sqlite` cleanly without log-hole / inverted-log / snapshot-vs-purged
/// panics, catching up via log AND via full snapshot reinstall after leader
/// compaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn learner_crash_recovery_reconciles_unflushed_memlog_and_stale_snapshot() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.snapshot_every = 20;
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;
    c.add_offgrid_at(4).await;
    c.eventually("learner in learner mode", Duration::from_secs(10), |c| {
        c.node(4).data.caught_up() && c.node(4).meta.is_learner_durability()
    })
    .await;

    // 1. Capture the learner's on-disk raft.sqlite BEFORE advancing 80 entries
    //    in MemLog (simulating a hard crash where shutdown never flushes MemLog).
    let leader = c.wait_leader().await;
    let stale_raft_dir = tempfile::tempdir().unwrap();
    copy_raft_files(&c.state_dir(4), stale_raft_dir.path());

    // Advance 80 entries so meta.sqlite is far ahead of the saved raft.sqlite
    // AND snapshots are triggered on disk (snapshot_every = 20).
    for i in 0..80u64 {
        c.node(leader)
            .meta
            .propose(Command::SetSetting {
                name: format!("pre-crash-{i}"),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    c.converge().await;
    let applied_before_crash = c.node(4).meta.applied_index();
    assert!(applied_before_crash >= 80);

    // Keep an older snapshot on disk alongside the newer meta.sqlite to verify
    // `clear_stale_snapshot_below` protects OpenRaft's `purged <= snapshot` invariant.
    let stale_snap_dir = tempfile::tempdir().unwrap();
    let snap_dir = c.state_dir(4).join("snapshots");
    if let Ok(rd) = std::fs::read_dir(&snap_dir) {
        for entry in rd.flatten() {
            let p = entry.path();
            if p.is_file() {
                let _ = std::fs::copy(&p, stale_snap_dir.path().join(entry.file_name()));
            }
        }
    }

    // Write 10 more entries so meta.sqlite advances past any copied snapshot.
    for i in 80..90u64 {
        c.node(leader)
            .meta
            .propose(Command::SetSetting {
                name: format!("post-snap-{i}"),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    c.converge().await;

    // Simulate sudden power loss: stop node 4, restore the stale pre-shutdown
    // raft.sqlite (un-flushed MemLog!) and stale snapshot, mark dirty boot.
    c.power_loss(4, None).await;
    copy_raft_files(stale_raft_dir.path(), &c.state_dir(4));
    let _ = std::fs::remove_dir_all(&snap_dir);
    std::fs::create_dir_all(&snap_dir).unwrap();
    for entry in std::fs::read_dir(stale_snap_dir.path()).unwrap().flatten() {
        let _ = std::fs::copy(entry.path(), snap_dir.join(entry.file_name()));
    }

    // Commit more entries while learner 4 is down.
    let f1 = write_file(&c, leader, "while-down-log", b"catch-up-via-log").await;

    // Restart learner 4: must reconcile cleanly, catch up via log, and re-enter
    // learner durability mode.
    c.restart(4).await;
    c.eventually("learner recovered via log", Duration::from_secs(15), |c| {
        c.node(4).data.caught_up()
            && c.node(4).data.lease_valid()
            && c.node(4).meta.is_learner_durability()
    })
    .await;
    assert_eq!(read_all(&c, 4, f1).await, b"catch-up-via-log");

    // 2. Second crash where the leader compacts past the learner's position so
    //    rejoin MUST reinstall a full snapshot from voters.
    let stale_raft_dir2 = tempfile::tempdir().unwrap();
    copy_raft_files(&c.state_dir(4), stale_raft_dir2.path());
    c.power_loss(4, None).await;
    copy_raft_files(stale_raft_dir2.path(), &c.state_dir(4));

    let leader = c.wait_leader().await;
    for i in 0..40u64 {
        c.node(leader)
            .meta
            .propose(Command::SetSetting {
                name: format!("compact-{i}"),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    let f2 = write_file(&c, leader, "while-down-snap", b"catch-up-via-snapshot").await;
    c.node(leader).meta.compact_now().await.unwrap();

    c.restart(4).await;
    c.eventually(
        "learner recovered via snapshot",
        Duration::from_secs(15),
        |c| {
            c.node(4).data.caught_up()
                && c.node(4).data.lease_valid()
                && c.node(4).meta.is_learner_durability()
        },
    )
    .await;
    assert_eq!(read_all(&c, 4, f2).await, b"catch-up-via-snapshot");
}

/// Promoting a non-voting learner to a voter synchronously syncs `meta.sqlite`
/// BEFORE flushing and fsyncing all buffered Raft log state and switching back
/// to strict periodic checkpointing BEFORE the membership promotion commits. The
/// promoted voter then safely participates in quorum across a subsequent
/// restart, and demoting it back to learner re-enters learner mode cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn learner_promotion_flushes_and_fsyncs_before_committing_and_demotion_reenters_learner() {
    let mut c = TestCluster::start(3).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;
    c.add_offgrid_at(4).await;
    c.eventually("learner mode active", Duration::from_secs(10), |c| {
        c.node(4).data.caught_up() && c.node(4).meta.is_learner_durability()
    })
    .await;

    let leader = c.wait_leader().await;
    let hook = HookGuard::register(c.state_dir(4));
    for i in 0..25u64 {
        c.node(leader)
            .meta
            .propose(Command::SetSetting {
                name: format!("pre-promote-{i}"),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    c.converge().await;
    assert_eq!(hook.stats().raft_disk_writes, 0);
    assert_eq!(hook.stats().total_fsyncs(), 0);
    hook.reset_stats();

    // Promote learner 4 to voter while it is still running. Inject a 150 ms
    // fsync delay on node 4 so we prove its AppendEntries handling of the
    // membership entry synchronously blocks on syncing meta.sqlite BEFORE
    // flushing + fsyncing raft.sqlite and applying/acknowledging promotion.
    hook.set_fsync_delay(Duration::from_millis(150));
    let promote_t0 = Instant::now();
    let addr4 = c.node_config(4).node.listen.to_string();
    c.node(leader)
        .meta
        .set_role(NodeId(4), addr4.clone())
        .await
        .unwrap();
    c.node(4).meta.barrier().await.unwrap();
    let promote_elapsed = promote_t0.elapsed();
    hook.set_fsync_delay(Duration::ZERO);

    assert!(
        promote_elapsed >= Duration::from_millis(200),
        "promotion must synchronously wait for meta + raft fsyncs (elapsed={promote_elapsed:?})"
    );
    assert!(
        !c.node(4).meta.is_learner_durability(),
        "promoted voter must immediately leave learner mode"
    );
    let promo_stats = hook.stats();
    assert!(
        promo_stats.promotion_fsyncs >= 1
            && promo_stats.raft_fsyncs >= 1
            && promo_stats.meta_fsyncs >= 1,
        "promotion must sync meta.sqlite and flush/fsync raft.sqlite: {promo_stats:?}"
    );
    let events = hook.events();
    let first_meta_fsync = events
        .iter()
        .position(|e| e.db == DbKind::Meta && matches!(e.kind, EventKind::Fsync(_)))
        .expect("promotion must fsync meta.sqlite");
    let first_raft_op = events
        .iter()
        .position(|e| e.db == DbKind::Raft)
        .expect("promotion must write/fsync raft.sqlite");
    assert!(
        first_meta_fsync < first_raft_op,
        "promotion must sync meta.sqlite BEFORE writing/fsyncing raft.sqlite (meta={first_meta_fsync}, raft={first_raft_op}, events={events:?})"
    );

    // Subsequent commits must persist directly to node 4's raft.sqlite.
    hook.reset_stats();
    c.node(leader)
        .meta
        .propose(Command::SetSetting {
            name: "after-promote".into(),
            value: Some(42),
        })
        .await
        .unwrap();
    c.converge().await;
    assert!(
        hook.stats().raft_disk_writes >= 1,
        "promoted voter must write Raft entries to disk: {:?}",
        hook.stats()
    );

    // Prove promoted voter 4 participates in quorum across a restart: with 4
    // voters, quorum is 3. Stopping voter 1 forces {2, 3, 4} to include node 4.
    let stop_voter = (1..=3).find(|&id| id != leader).unwrap();
    c.stop(stop_voter).await;
    c.stop(4).await;
    c.set_offgrid(4, false);
    c.restart(4).await;
    c.eventually("promoted voter back", Duration::from_secs(15), |c| {
        c.node(4).data.caught_up()
            && c.node(4).data.lease_valid()
            && !c.node(4).meta.is_learner_durability()
    })
    .await;
    let cur_leader = c.wait_leader().await;
    c.node(cur_leader)
        .meta
        .propose(Command::SetSetting {
            name: "quorum-needs-4".into(),
            value: Some(99),
        })
        .await
        .unwrap();
    c.converge().await;

    // Bring back the stopped voter, then demote node 4 back to non-voting
    // learner and verify it re-enters learner mode cleanly.
    c.restart(stop_voter).await;
    c.eventually("all 4 serving", Duration::from_secs(15), |c| {
        (1..=4).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;
    let cur_leader = c.wait_leader().await;
    c.node(cur_leader)
        .meta
        .set_offgrid_addr(NodeId(4), addr4)
        .await
        .unwrap();
    c.eventually(
        "demoted node 4 re-entered learner mode",
        Duration::from_secs(10),
        |c| c.node(4).meta.is_learner_durability(),
    )
    .await;
    hook.reset_stats();
    for i in 0..10u64 {
        c.node(cur_leader)
            .meta
            .propose(Command::SetSetting {
                name: format!("after-demote-{i}"),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    c.converge().await;
    assert_eq!(
        hook.stats().raft_disk_writes,
        0,
        "demoted learner must stop writing raft.sqlite: {:?}",
        hook.stats()
    );
    assert_eq!(
        hook.stats().total_fsyncs(),
        0,
        "demoted learner must perform zero fsyncs: {:?}",
        hook.stats()
    );
}

/// Persistent non-busy WAL checkpoint errors (for example `EIO` while the
/// writer's open fd keeps applying) must stop BOTH a non-voting learner and a
/// follower voter cleanly through `Node::run` so the WAL cannot grow
/// unboundedly while the node keeps its session and lease.
///
/// Uses the test-only checkpoint EIO hook in `TestCluster` because SQLite's
/// in-process `unixClose` `pUnused` pool can retain an `O_RDWR` fd on an
/// already-checkpointed inode (so `chmod 0o444` alone is non-deterministic
/// inside a multi-connection process). Real `chmod 0o444` -> SQLite
/// `disk I/O error` is verified directly in `nest_raft::checkpoint::tests`.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn persistent_checkpoint_errors_stop_both_learner_and_voter_cleanly() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.heartbeat_ms = 50;
    tuning.lease = Duration::from_millis(600);
    tuning.checkpoint_interval = Duration::from_millis(50);
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("voters serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.lease_valid())
    })
    .await;
    c.add_offgrid_at(4).await;
    c.eventually("learner mode active", Duration::from_secs(10), |c| {
        c.node(4).data.caught_up()
            && c.node(4).data.lease_valid()
            && c.node(4).meta.is_learner_durability()
    })
    .await;

    let leader = c.wait_leader().await;
    // Lower only the test learner's active-WAL threshold and minimum fatal
    // streak duration so repeated threshold checkpoints trip cleanly without
    // writing 64 MiB of WAL rows or waiting 60 s.
    c.node(4).meta.set_learner_checkpoint_threshold(4096);
    c.node(4)
        .meta
        .set_checkpoint_min_fatal_duration(Duration::from_millis(100));

    // 1. Failing meta.sqlite checkpoint on non-voting learner 4 stops Node::run cleanly.
    let learner_hook = HookGuard::register(c.state_dir(4));
    learner_hook.set_checkpoint_fail(true);
    for i in 0..5u64 {
        c.node(leader)
            .meta
            .propose(Command::SetSetting {
                name: format!("learner-fail-{i}"),
                value: Some(i),
            })
            .await
            .unwrap();
    }
    c.converge().await;

    let learner_err = tokio::time::timeout(
        Duration::from_secs(10),
        c.node(4).run(std::future::pending()),
    )
    .await
    .expect("learner must stop after consecutive checkpoint errors")
    .expect_err("learner fatal checkpoint failure must return Err");
    let learner_msg = format!("{learner_err:#}");
    assert!(
        learner_msg.contains("fatal storage error")
            && learner_msg.contains("meta.sqlite")
            && learner_msg.contains("consecutive times")
            && learner_msg.contains("injected EIO"),
        "unexpected learner fatal error: {learner_msg}"
    );
    assert!(c.node(4).meta.fatal_error().is_some());

    // 2. Failing checkpoint on follower voter also stops Node::run cleanly
    //    while the remaining 2 voters keep quorum healthy.
    let follower = (1..=3).find(|&id| id != leader).unwrap();
    c.node(follower)
        .meta
        .set_checkpoint_min_fatal_duration(Duration::from_millis(100));
    let voter_hook = HookGuard::register(c.state_dir(follower));
    voter_hook.set_checkpoint_fail(true);
    for i in 0..50u64 {
        if c.node(follower).meta.fatal_error().is_some() {
            break;
        }
        c.node(leader)
            .meta
            .propose(Command::SetSetting {
                name: format!("voter-fail-{i}-{}", "k".repeat(1024)),
                value: Some(i),
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let voter_err = tokio::time::timeout(
        Duration::from_secs(10),
        c.node(follower).run(std::future::pending()),
    )
    .await
    .expect("voter must stop after consecutive checkpoint errors")
    .expect_err("voter fatal checkpoint failure must return Err");
    let voter_msg = format!("{voter_err:#}");
    assert!(
        voter_msg.contains("fatal storage error")
            && (voter_msg.contains("meta.sqlite") || voter_msg.contains("raft.sqlite"))
            && voter_msg.contains("consecutive times")
            && voter_msg.contains("injected EIO"),
        "unexpected voter fatal error: {voter_msg}"
    );
    assert!(c.node(follower).meta.fatal_error().is_some());
}
