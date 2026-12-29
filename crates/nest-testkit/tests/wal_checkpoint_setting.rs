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

use nest_meta::Command;
use nest_raft::storage_hook::HookGuard;
use nest_testkit::TestCluster;
use nest_types::{NodeId, Setting};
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
