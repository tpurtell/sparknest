//! Moving a host between off-grid and the fabric (ADR-097) with no other
//! host's node.toml touched: off-grid hosts, which cannot reach fabric
//! addresses, keep reaching it at its recorded LAN address; fabric hosts keep
//! a standby to it while it is on the fabric and none once it is off.
//!
//! 127.0.0.1 plays the fabric, 127.0.0.2 the LAN. Off-grid nodes refuse to
//! dial 127.0.0.1 at all, so a fabric address used where the LAN one belongs
//! fails instead of working by accident on loopback.

use nest_data::vfs::oflags;
use nest_meta::Command;
use nest_testkit::TestCluster;
use nest_types::*;
use std::net::SocketAddr;
use std::time::Duration;

const FABRIC: [u64; 3] = [1, 2, 3];
/// An off-grid host on the LAN that stays off-grid (maxq).
const WATCHER: u64 = 4;
/// The host that moves (kakapo).
const MOVER: u64 = 5;
/// An off-grid host behind NAT, with no address (aviary-style).
const NAT: u64 = 6;

async fn cluster() -> TestCluster {
    let mut c = TestCluster::start_with_standby(3, nest_testkit::fast_tuning()).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        FABRIC
            .iter()
            .all(|i| c.node(*i).data.caught_up() && c.node(*i).data.session().is_some())
    })
    .await;
    c.add_offgrid_lan(WATCHER, false).await;
    c.add_offgrid_lan(MOVER, false).await;
    c.add_offgrid_lan(NAT, true).await;
    c.eventually("off-grid hosts serving", Duration::from_secs(10), |c| {
        [WATCHER, MOVER, NAT]
            .iter()
            .all(|i| c.node(*i).data.caught_up() && c.node(*i).data.session().is_some())
    })
    .await;
    c
}

async fn file(c: &TestCluster, node: u64, name: &str) -> FileId {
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
    v.write(fh, 0, name.as_bytes().repeat(4096)).await.unwrap();
    v.release(fh, None).await;
    c.eventually("stable", Duration::from_secs(5), |c| {
        c.attr(node, a.id)
            .is_some_and(|a| a.gen_state == GenState::Stable)
    })
    .await;
    a.id
}

async fn read(c: &TestCluster, node: u64, f: FileId) -> Vec<u8> {
    let v = &c.node(node).vfs;
    let (fh, _) = tokio::time::timeout(Duration::from_secs(10), v.open(f, 0))
        .await
        .unwrap_or_else(|_| panic!("n{node}: open of {f:?} timed out"))
        .unwrap();
    let mut out = Vec::new();
    loop {
        let b = tokio::time::timeout(
            Duration::from_secs(10),
            v.read(fh, out.len() as u64, 1 << 20),
        )
        .await
        .unwrap_or_else(|_| panic!("n{node}: read of {f:?} timed out"))
        .unwrap_or_else(|e| panic!("n{node}: read of {f:?}: {e}"));
        if b.is_empty() {
            break;
        }
        out.extend(b);
    }
    v.release(fh, None).await;
    out
}

/// Every pair that matters reads a file held only by the other.
async fn everyone_reaches(c: &TestCluster, tag: &str) {
    let on_mover = file(c, MOVER, &format!("{tag}-on-mover")).await;
    for n in [1, WATCHER, NAT] {
        assert_eq!(
            read(c, n, on_mover).await,
            format!("{tag}-on-mover").repeat(4096).into_bytes(),
            "n{n} reads what only the mover holds ({tag})"
        );
    }
    for n in [1, WATCHER, NAT] {
        let f = file(c, n, &format!("{tag}-on-n{n}")).await;
        assert_eq!(
            read(c, MOVER, f).await,
            format!("{tag}-on-n{n}").repeat(4096).into_bytes(),
            "the mover reads what only n{n} holds ({tag})"
        );
    }
}

fn voters(c: &TestCluster) -> Vec<u64> {
    let mut v: Vec<u64> = c
        .node(1)
        .meta
        .metrics()
        .membership_config
        .membership()
        .voter_ids()
        .collect();
    v.sort();
    v
}

fn lanes_to(c: &TestCluster, node: u64, peer: u64) -> Option<(SocketAddr, usize)> {
    c.node(node).vfs.lanes().unwrap().dial_target(NodeId(peer))
}

fn plus2(a: SocketAddr) -> SocketAddr {
    SocketAddr::new(a.ip(), a.port() + 2)
}

async fn record_lan(c: &TestCluster, node: u64, lan: Option<SocketAddr>) {
    c.node(1)
        .meta
        .propose(Command::SetSetting {
            name: LanAddr::key(NodeId(node)),
            value: lan.map(|a| LanAddr::encode(a).unwrap()),
        })
        .await
        .unwrap();
}

/// Off-grid hosts reach the mover at its LAN address, never another.
fn offgrid_hosts_pin_its_lan(c: &TestCluster, lan: SocketAddr) -> bool {
    [WATCHER, NAT].iter().all(|n| {
        let rpc = &c.node(*n).rpc;
        rpc.pinned_addr(NodeId(MOVER)) == Some(lan) && rpc.peer_addr(NodeId(MOVER)) == Some(lan)
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_host_moves_onto_the_fabric_and_back_with_no_other_config_touched() {
    let mut c = cluster().await;
    let lan = c.lan_of(MOVER);
    let fabric = c.fabric_addr(MOVER);
    everyone_reaches(&c, "before").await;

    // 1. Its LAN address recorded, and pinned by every off-grid host before
    // anything else changes (the API waits for this).
    record_lan(&c, MOVER, Some(lan)).await;
    c.eventually(
        "off-grid hosts pinned its LAN",
        Duration::from_secs(6),
        |c| offgrid_hosts_pin_its_lan(c, lan),
    )
    .await;

    // 2. Half a role change: its fabric address in membership, not yet a
    // voter (AddVoterIds failed, or not run yet). Still reached.
    c.node(1)
        .meta
        .set_offgrid_addr(NodeId(MOVER), fabric.to_string())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(offgrid_hosts_pin_its_lan(&c, lan));
    everyone_reaches(&c, "half").await;

    // 3. A voter at its fabric address, still running its off-grid config,
    // held for a while (the restart waits for CuteAFD's lock).
    c.node(1)
        .meta
        .set_role(NodeId(MOVER), fabric.to_string())
        .await
        .unwrap();
    assert_eq!(voters(&c), [1, 2, 3, MOVER]);
    let until = std::time::Instant::now() + Duration::from_secs(10);
    let mut round = 0;
    while std::time::Instant::now() < until {
        assert!(offgrid_hosts_pin_its_lan(&c, lan));
        assert!(c.node(1).meta.leader().is_some());
        everyone_reaches(&c, &format!("window{round}")).await;
        round += 1;
    }

    // 4. Restarted with a fabric config (it can dial the fabric now).
    c.stop(MOVER).await;
    c.set_offgrid(MOVER, false);
    c.set_lan_only(MOVER, false);
    c.restart(MOVER).await;
    c.eventually(
        "mover a voter on the fabric",
        Duration::from_secs(15),
        |c| c.node(MOVER).data.caught_up() && c.node(MOVER).data.session().is_some(),
    )
    .await;
    assert_eq!(voters(&c), [1, 2, 3, MOVER]);
    c.eventually("lanes and standbys settled", Duration::from_secs(8), |c| {
        offgrid_hosts_pin_its_lan(c, lan)
            // Off-grid hosts dial the voter's lanes at its LAN address.
            && lanes_to(c, WATCHER, MOVER) == Some((plus2(lan), 2))
            && lanes_to(c, NAT, MOVER) == Some((plus2(lan), 2))
            // Fabric hosts keep a standby to it; the lower ids dial lanes.
            && FABRIC.iter().all(|n| c.node(*n).rpc.standby_addr(NodeId(MOVER)) == Some(lan))
            && lanes_to(c, 1, MOVER) == Some((plus2(lan), 1))
    })
    .await;
    // It does not dial lanes to off-grid hosts: they dial it.
    assert_eq!(lanes_to(&c, MOVER, WATCHER), None);
    assert_eq!(lanes_to(&c, MOVER, NAT), None);
    everyone_reaches(&c, "fabric").await;

    // 5. An off-grid host restarted afresh gets there from the record.
    c.stop(WATCHER).await;
    c.restart(WATCHER).await;
    c.eventually("watcher back, pinned", Duration::from_secs(15), |c| {
        c.node(WATCHER).data.caught_up()
            && c.node(WATCHER).rpc.pinned_addr(NodeId(MOVER)) == Some(lan)
            && lanes_to(c, WATCHER, MOVER) == Some((plus2(lan), 2))
    })
    .await;
    everyone_reaches(&c, "watcher-restarted").await;

    // 6. Back off the fabric (a power limit): it stops voting and is dialled
    // at its recorded LAN address. Still running its fabric config, held.
    c.node(1)
        .meta
        .set_offgrid_addr(NodeId(MOVER), lan.to_string())
        .await
        .unwrap();
    assert_eq!(voters(&c), [1, 2, 3]);
    c.eventually("fabric standbys withdrawn", Duration::from_secs(8), |c| {
        FABRIC.iter().all(|n| {
            c.node(*n).rpc.path(NodeId(MOVER)).is_none() && lanes_to(c, *n, MOVER).is_none()
        })
    })
    .await;
    let until = std::time::Instant::now() + Duration::from_secs(10);
    let mut round = 0;
    while std::time::Instant::now() < until {
        everyone_reaches(&c, &format!("back-window{round}")).await;
        round += 1;
    }

    // 7. Restarted with an off-grid config.
    c.stop(MOVER).await;
    c.set_lan_only(MOVER, true);
    c.set_offgrid(MOVER, true);
    c.restart(MOVER).await;
    c.eventually("mover off-grid again", Duration::from_secs(15), |c| {
        c.node(MOVER).data.caught_up() && c.node(MOVER).data.session().is_some()
    })
    .await;
    c.eventually("off-grid lanes settled", Duration::from_secs(8), |c| {
        // Between two off-grid hosts the lower id dials (ADR-071).
        lanes_to(c, WATCHER, MOVER) == Some((plus2(lan), 2))
            && lanes_to(c, MOVER, WATCHER).is_none()
            // The NAT host has no address: the mover cannot dial it, it
            // dials the mover.
            && lanes_to(c, NAT, MOVER) == Some((plus2(lan), 2))
            && FABRIC.iter().all(|n| c.node(*n).rpc.path(NodeId(MOVER)).is_none())
    })
    .await;
    everyone_reaches(&c, "offgrid-again").await;

    // 8. Removed: its record goes, and nothing pins or dials it.
    c.stop(MOVER).await;
    c.node(1).meta.remove_node(NodeId(MOVER)).await.unwrap();
    record_lan(&c, MOVER, None).await;
    c.eventually("let go", Duration::from_secs(8), |c| {
        [WATCHER, NAT].iter().all(|n| {
            c.node(*n).rpc.pinned_addr(NodeId(MOVER)).is_none() && lanes_to(c, *n, MOVER).is_none()
        })
    })
    .await;
}

/// Without a LAN record a voter not in an off-grid host's node.toml is
/// unreachable from it: what 0.9.x did after a move. Kept as the contrast
/// that shows the record is what makes the move work.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn without_the_record_an_offgrid_host_loses_a_host_moved_onto_the_fabric() {
    let mut c = cluster().await;
    let fabric = c.fabric_addr(MOVER);
    c.node(1)
        .meta
        .set_role(NodeId(MOVER), fabric.to_string())
        .await
        .unwrap();
    c.stop(MOVER).await;
    c.set_offgrid(MOVER, false);
    c.set_lan_only(MOVER, false);
    c.restart(MOVER).await;
    c.eventually("mover serving", Duration::from_secs(15), |c| {
        c.node(MOVER).data.caught_up()
    })
    .await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    // The watcher has only the fabric address, which it cannot dial.
    assert_eq!(c.node(WATCHER).rpc.pinned_addr(NodeId(MOVER)), None);
    assert_eq!(
        lanes_to(&c, WATCHER, MOVER).map(|(a, _)| a.ip()),
        Some(fabric.ip())
    );
}

/// Send an HTTP POST with JSON body over a node's local management Unix socket.
async fn post_api(
    socket: &std::path::Path,
    path: &str,
    body: &serde_json::Value,
) -> (u16, serde_json::Value) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::UnixStream::connect(socket).await.unwrap();
    let payload = serde_json::to_vec(body).unwrap();
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    // In one write: an endpoint that takes no body answers and closes without
    // reading it, and one that came later would reset the connection.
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
    let json: serde_json::Value = serde_json::from_str(body).unwrap();
    (status, json)
}

/// Wait until a host's `node.toml` startup drift check runs and inspect the
/// in-memory `RingLayer` for warnings logged since `after_seq` for `state_dir`.
fn drift_warnings(after_seq: u64, state_dir: &std::path::Path) -> Vec<String> {
    let needle = format!("state_dir={}", state_dir.display());
    nest_place::logs::recent(&nest_place::logs::LogQuery {
        level: Some("WARN".into()),
        contains: Some("node.toml cluster.members differs".into()),
        after: Some(after_seq),
        since_ms: None,
        limit: Some(100),
    })
    .into_iter()
    .map(|l| l.message)
    .filter(|m| m.contains(&needle))
    .collect()
}

fn latest_log_seq() -> u64 {
    nest_place::logs::recent(&nest_place::logs::LogQuery {
        level: Some("TRACE".into()),
        limit: Some(1),
        ..Default::default()
    })
    .last()
    .map_or(0, |l| l.seq)
}

/// On startup against a running cluster (outside recovery), a host whose
/// `node.toml` voters differ from committed Raft membership logs ONE clear
/// warning — covering hosts that were offline during a move or removal (#1429).
/// An off-grid host whose `node.toml` matches voter ids (at LAN addresses)
/// logs no false-positive warning.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn startup_warns_once_when_node_toml_voters_differ_from_cluster() {
    let before_init = latest_log_seq();
    let mut c = TestCluster::start_with_standby(4, nest_testkit::fast_tuning()).await;
    c.eventually("fabric serving", Duration::from_secs(10), |c| {
        (1..=4).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c.add_offgrid_lan(5, false).await;
    c.eventually("off-grid serving", Duration::from_secs(10), |c| {
        c.node(5).data.caught_up() && c.node(5).data.session().is_some()
    })
    .await;
    // Wait past one peer-loop tick: neither the fabric hosts nor off-grid 5
    // (which lists voters at LAN addresses) should warn when aligned.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    for id in 1..=5 {
        let dir = c.state_dir(id);
        assert!(
            drift_warnings(before_init, &dir).is_empty(),
            "aligned host n{id} must not warn: {:?}",
            drift_warnings(before_init, &dir)
        );
    }

    // Freeze node 2's config (lists voters {1, 2, 3, 4}), take 2 offline,
    // promote 5 onto the fabric ({1, 3, 4} = 3 of 4 quorum -> voters
    // {1, 2, 3, 4, 5}), then stop and remove voter 4 ({1, 3, 5} = 3 of 5
    // quorum -> voters {1, 2, 3, 5}), and restart 2 cleanly.
    c.freeze_members(2);
    c.stop(2).await;
    let lan5 = c.lan_of(5);
    let fabric5 = c.fabric_addr(5);
    record_lan(&c, 5, Some(lan5)).await;
    let leader = c.wait_leader().await;
    c.node(leader)
        .meta
        .set_role(NodeId(5), fabric5.to_string())
        .await
        .unwrap();
    c.stop(5).await;
    c.set_offgrid(5, false);
    c.set_lan_only(5, false);
    c.restart(5).await;
    c.eventually("n5 serving as voter", Duration::from_secs(15), |c| {
        c.node(5).data.caught_up() && c.node(5).data.session().is_some()
    })
    .await;
    c.stop(4).await;
    let leader = c.wait_leader().await;
    c.node(leader).meta.remove_node(NodeId(4)).await.unwrap();
    c.converge().await;

    let before = latest_log_seq();
    c.restart(2).await;
    c.eventually("n2 caught up", Duration::from_secs(15), |c| {
        c.node(2).data.caught_up() && c.node(2).data.session().is_some()
    })
    .await;
    let dir2 = c.state_dir(2);
    c.eventually("n2 startup drift warning", Duration::from_secs(6), |_| {
        !drift_warnings(before, &dir2).is_empty()
    })
    .await;
    // Wait past a second peer-loop tick (2 s) to verify the warning fires ONCE.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let warns = drift_warnings(before, &dir2);
    assert_eq!(
        warns.len(),
        1,
        "expected exactly one warning, got {warns:?}"
    );
    assert!(warns[0].contains("missing voters [5]"), "{warns:?}");
    assert!(warns[0].contains("stale voters [4]"), "{warns:?}");
}

/// `POST /v1/cluster/remove` (backing `nest cluster remove`) updates
/// `cluster.members` in `node.toml` on all reachable hosts and clearly names
/// any offline host it could not reach; when that offline host later starts
/// with its stale `node.toml`, it logs the startup drift warning (#1429).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn cluster_remove_updates_reachable_node_tomls_and_names_unreachable() {
    let mut c = TestCluster::start_with_standby(4, nest_testkit::fast_tuning()).await;
    c.eventually("fabric serving", Duration::from_secs(10), |c| {
        (1..=4).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c.add_offgrid_lan(5, false).await;
    c.eventually("off-grid serving", Duration::from_secs(10), |c| {
        c.node(5).data.caught_up() && c.node(5).data.session().is_some()
    })
    .await;
    // Ensure host names are registered in metadata before calling /v1/cluster/remove.
    c.eventually("host names registered", Duration::from_secs(10), |c| {
        c.node(1)
            .placer
            .nodes()
            .is_ok_and(|ns| ns.len() == 5 && ns.iter().all(|h| h.name.starts_with('n')))
    })
    .await;

    let cfg1 = c.bind_config_file(1);
    let cfg2 = c.bind_config_file(2);
    let cfg3 = c.bind_config_file(3);
    let cfg5 = c.bind_config_file(5);

    // Take voter 4 down (to be removed) and off-grid 5 down (offline during removal).
    c.freeze_members(5);
    c.stop(4).await;
    c.stop(5).await;

    let (status, resp) = post_api(
        &c.node_config(1).api_socket(),
        "/v1/cluster/remove",
        &serde_json::json!({ "host": "n4", "forget_copies": false }),
    )
    .await;
    assert_eq!(status, 200, "unexpected API response: {resp}");
    assert_eq!(resp["removed"].as_str(), Some("n4"));
    let updated: Vec<&str> = resp["node_toml_updated"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(updated, vec!["n1", "n2", "n3"], "{resp}");
    let unreachable = resp["node_toml_unreachable"].as_array().unwrap();
    assert_eq!(unreachable.len(), 1, "{resp}");
    assert_eq!(unreachable[0]["host"].as_str(), Some("n5"), "{resp}");

    // Reachable hosts' node.toml files were atomically rewritten without n4.
    for p in [&cfg1, &cfg2, &cfg3] {
        let loaded = nest_testkit::sparknestd::config::Config::load(p).unwrap();
        let ids: Vec<u64> = loaded.cluster.members.iter().map(|m| m.id.0).collect();
        assert_eq!(ids, [1, 2, 3], "{} still has stale members", p.display());
    }
    // Offline host 5's node.toml still has stale n4, and restarting 5 warns.
    let stale5 = nest_testkit::sparknestd::config::Config::load(&cfg5).unwrap();
    assert!(stale5.cluster.members.iter().any(|m| m.id == NodeId(4)));
    let before5 = latest_log_seq();
    c.restart(5).await;
    c.eventually("n5 caught up", Duration::from_secs(15), |c| {
        c.node(5).data.caught_up() && c.node(5).data.session().is_some()
    })
    .await;
    let dir5 = c.state_dir(5);
    c.eventually("n5 startup drift warning", Duration::from_secs(6), |_| {
        !drift_warnings(before5, &dir5).is_empty()
    })
    .await;
    assert!(
        drift_warnings(before5, &dir5)[0].contains("stale voters [4]"),
        "{:?}",
        drift_warnings(before5, &dir5)
    );
}

/// `POST /v1/cluster/sync-configs` (backing `nest cluster sync-configs` and
/// `scripts/move-host.sh`) updates `cluster.members` in `node.toml` on all
/// reachable fabric and off-grid hosts after a host move — preserving `lanes`
/// overrides and an off-grid host's own `voter = false` entry — and clearly
/// names any unreachable host (#1429).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn cluster_sync_configs_updates_reachable_fabric_and_offgrid_and_names_unreachable() {
    let mut c = TestCluster::start_with_standby(3, nest_testkit::fast_tuning()).await;
    c.eventually("fabric serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c.add_offgrid_lan(4, false).await;
    c.add_offgrid_lan(5, false).await;
    c.add_offgrid_lan(6, false).await;
    c.eventually("off-grid serving", Duration::from_secs(10), |c| {
        [4, 5, 6]
            .iter()
            .all(|&i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c.eventually("host names registered", Duration::from_secs(10), |c| {
        c.node(1)
            .placer
            .nodes()
            .is_ok_and(|ns| ns.len() == 6 && ns.iter().all(|h| h.name.starts_with('n')))
    })
    .await;

    let cfg1 = c.bind_config_file(1);
    let cfg2 = c.bind_config_file(2);
    let cfg3 = c.bind_config_file(3);
    let cfg4 = c.bind_config_file(4);
    let cfg6 = c.bind_config_file(6);

    // Promote 5 onto the fabric (`lan@5` recorded first, as `move-host.sh` does),
    // while off-grid 6 is offline during the sync.
    let lan5 = c.lan_of(5);
    let fabric5 = c.fabric_addr(5);
    record_lan(&c, 5, Some(lan5)).await;
    let leader = c.wait_leader().await;
    c.node(leader)
        .meta
        .set_role(NodeId(5), fabric5.to_string())
        .await
        .unwrap();
    c.stop(5).await;
    c.set_offgrid(5, false);
    c.set_lan_only(5, false);
    c.restart(5).await;
    c.eventually("n5 serving as voter", Duration::from_secs(15), |c| {
        c.node(5).data.caught_up() && c.node(5).data.session().is_some()
    })
    .await;
    let cfg5 = c.bind_config_file(5);
    c.stop(6).await;

    let (status, resp) = post_api(
        &c.node_config(1).api_socket(),
        "/v1/cluster/sync-configs",
        &serde_json::json!({}),
    )
    .await;
    assert_eq!(status, 200, "unexpected API response: {resp}");
    let updated: Vec<&str> = resp["node_toml_updated"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(updated, vec!["n1", "n2", "n3", "n4", "n5"], "{resp}");
    let unreachable = resp["node_toml_unreachable"].as_array().unwrap();
    assert_eq!(unreachable.len(), 1, "{resp}");
    assert_eq!(unreachable[0]["host"].as_str(), Some("n6"), "{resp}");

    // Reachable fabric hosts gained voter 5 with its fabric addr + LAN standby
    // and preserved existing `lanes` overrides.
    for p in [&cfg1, &cfg2, &cfg3, &cfg5] {
        let loaded = nest_testkit::sparknestd::config::Config::load(p).unwrap();
        let ids: Vec<u64> = loaded.cluster.members.iter().map(|m| m.id.0).collect();
        assert_eq!(ids, [1, 2, 3, 5], "{} members", p.display());
        let m5 = loaded
            .cluster
            .members
            .iter()
            .find(|m| m.id == NodeId(5))
            .unwrap();
        assert_eq!(m5.addr, fabric5);
        assert_eq!(m5.lan, Some(lan5));
        assert!(loaded.cluster.members[0].lanes.is_some());
    }
    // Reachable off-grid host 4 gained voter 5 at its LAN address and kept its
    // own `voter = false` entry + existing `lanes` overrides.
    let og4 = nest_testkit::sparknestd::config::Config::load(&cfg4).unwrap();
    let m5_og = og4
        .cluster
        .members
        .iter()
        .find(|m| m.id == NodeId(5))
        .unwrap();
    assert_eq!(m5_og.addr, lan5);
    assert!(m5_og.voter);
    let self4 = og4
        .cluster
        .members
        .iter()
        .find(|m| m.id == NodeId(4))
        .unwrap();
    assert!(!self4.voter);
    // Offline off-grid host 6 was untouched and still misses voter 5.
    let og6 = nest_testkit::sparknestd::config::Config::load(&cfg6).unwrap();
    assert!(!og6.cluster.members.iter().any(|m| m.id == NodeId(5)));
}

/// `scripts/move-host.sh sync-configs` delegates directly to
/// `nest cluster sync-configs` (single implementation, #1429).
#[test]
fn move_host_script_sync_configs_delegates_to_nest_cli() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let bin = tmp.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let nest_bin = bin.join("nest");
    std::fs::write(
        &nest_bin,
        "#!/usr/bin/env bash\n\
         echo \"called: $*\"\n\
         echo \"WARNING: could not update node.toml on 1 hosts: rhea (unreachable)\" >&2\n",
    )
    .unwrap();
    std::fs::set_permissions(&nest_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

    let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let out = std::process::Command::new(repo_root.join("scripts/move-host.sh"))
        .arg("sync-configs")
        .env("SPARKNEST_BIN", &bin)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stdout={stdout}\nstderr={stderr}");
    assert_eq!(stdout.trim(), "called: cluster sync-configs");
    assert!(stderr.contains("rhea"), "stderr={stderr}");
}

/// When `barrier().await` fails, `POST /v1/cluster/sync-configs` fails without
/// touching `node.toml`, and `POST /v1/cluster/remove` (after Raft membership
/// removal succeeds) reports that the host was removed, `node.toml` was not
/// updated, and `nest cluster sync-configs` is needed — without touching
/// `node.toml` (#1429).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn cluster_sync_configs_and_remove_fail_cleanly_when_barrier_fails() {
    let mut tuning = nest_testkit::fast_tuning();
    tuning.propose_deadline = Duration::from_secs(2);
    let mut c = TestCluster::start_with_standby(4, tuning).await;
    c.eventually("fabric serving", Duration::from_secs(10), |c| {
        (1..=4).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c.eventually("host names registered", Duration::from_secs(10), |c| {
        c.node(1)
            .placer
            .nodes()
            .is_ok_and(|ns| ns.len() == 4 && ns.iter().all(|h| h.name.starts_with('n')))
    })
    .await;

    let cfg1 = c.bind_config_file(1);
    let cfg2 = c.bind_config_file(2);
    let cfg3 = c.bind_config_file(3);

    // Stop n4 (to be removed) and pick a surviving follower to serve the API.
    c.stop(4).await;
    let leader = c.wait_leader().await;
    let follower = [1u64, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("surviving follower");

    let before: Vec<String> = [&cfg1, &cfg2, &cfg3]
        .iter()
        .map(|p| std::fs::read_to_string(p).unwrap())
        .collect();

    // Delay META RPCs from `follower` on every other surviving node so
    // `barrier()` (`MetaReq::ReadIndex`) fails deterministically while Raft
    // consensus (`service::RAFT`) and `change_membership` (`service::ADMIN`)
    // stay healthy.
    for id in [1u64, 2, 3] {
        if id != follower {
            c.node(id).rpc.filter().slow(
                NodeId(follower),
                nest_rpc::service::META,
                Duration::from_secs(30),
            );
        }
    }

    // 1. `POST /v1/cluster/sync-configs` must fail without touching node.toml.
    let (status, resp) = post_api(
        &c.node_config(follower).api_socket(),
        "/v1/cluster/sync-configs",
        &serde_json::json!({}),
    )
    .await;
    assert_eq!(status, 503, "expected 503 on barrier failure, got {resp}");
    for (p, want) in [&cfg1, &cfg2, &cfg3].iter().zip(&before) {
        assert_eq!(
            std::fs::read_to_string(p).unwrap(),
            *want,
            "{} must be untouched after sync-configs barrier failure",
            p.display()
        );
    }

    // 2. `POST /v1/cluster/remove` removes n4 from Raft, then hits the failing
    // barrier: it must report that n4 was removed, node.toml was not updated,
    // and `nest cluster sync-configs` is needed, leaving node.toml untouched.
    let (status, resp) = post_api(
        &c.node_config(follower).api_socket(),
        "/v1/cluster/remove",
        &serde_json::json!({ "host": "n4", "forget_copies": false }),
    )
    .await;
    assert_eq!(
        status, 503,
        "expected 503 on remove barrier failure, got {resp}"
    );
    let err = resp["error"].as_str().unwrap_or("");
    assert!(err.contains("removed n4 from the cluster"), "{resp}");
    assert!(err.contains("node.toml was not updated"), "{resp}");
    assert!(err.contains("nest cluster sync-configs"), "{resp}");
    assert_eq!(
        voters(&c),
        [1, 2, 3],
        "n4 must actually be removed from Raft"
    );
    for (p, want) in [&cfg1, &cfg2, &cfg3].iter().zip(&before) {
        assert_eq!(
            std::fs::read_to_string(p).unwrap(),
            *want,
            "{} must be untouched after remove barrier failure",
            p.display()
        );
    }

    // 3. Clearing the META delay allows `nest cluster sync-configs` to finish
    // updating every surviving node.toml cleanly.
    for id in [1u64, 2, 3] {
        c.node(id).rpc.filter().unblock_all();
    }
    let (status, resp) = post_api(
        &c.node_config(follower).api_socket(),
        "/v1/cluster/sync-configs",
        &serde_json::json!({}),
    )
    .await;
    assert_eq!(status, 200, "unexpected recovery response: {resp}");
    for p in [&cfg1, &cfg2, &cfg3] {
        let loaded = nest_testkit::sparknestd::config::Config::load(p).unwrap();
        let ids: Vec<u64> = loaded.cluster.members.iter().map(|m| m.id.0).collect();
        assert_eq!(
            ids,
            [1, 2, 3],
            "{} should now reflect [1, 2, 3]",
            p.display()
        );
    }
}

/// `Placer::voters()` and the sync path refuse both (a) a committed, applied
/// joint membership (`get_joint_config().len() > 1`) and (b) an uncommitted /
/// unapplied membership (`mem_log_id > last_applied`), leaving `node.toml`
/// untouched (#1429).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn voters_and_sync_configs_refuse_joint_and_uncommitted_membership() {
    use std::collections::{BTreeMap, BTreeSet};

    let mut tuning = nest_testkit::fast_tuning();
    tuning.propose_deadline = Duration::from_secs(2);
    // Keep the background leadership task from auto-flattening our intentional
    // joint membership before we assert on it.
    tuning.handoff.check_every = Duration::from_secs(60);
    let mut c = TestCluster::start_with_standby(3, tuning).await;
    c.eventually("fabric serving", Duration::from_secs(10), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c.eventually("host names registered", Duration::from_secs(10), |c| {
        c.node(1)
            .placer
            .nodes()
            .is_ok_and(|ns| ns.len() == 3 && ns.iter().all(|h| h.name.starts_with('n')))
    })
    .await;

    let cfg1 = c.bind_config_file(1);
    let cfg2 = c.bind_config_file(2);
    let cfg3 = c.bind_config_file(3);
    let before: Vec<String> = [&cfg1, &cfg2, &cfg3]
        .iter()
        .map(|p| std::fs::read_to_string(p).unwrap())
        .collect();

    let leader = c.wait_leader().await;
    let observed = c.node(leader).meta.metrics().membership_config;
    let existing_nodes: BTreeMap<u64, openraft::BasicNode> = observed
        .membership()
        .nodes()
        .map(|(id, n)| (*id, n.clone()))
        .collect();

    // (a) Committed, applied JOINT membership [{1, 2, 3}, {1, 2}]: quorum is
    // healthy so barrier() succeeds, yet voters() and sync-configs MUST refuse.
    let joint = openraft::Membership::new(
        vec![BTreeSet::from([1, 2, 3]), BTreeSet::from([1, 2])],
        existing_nodes.clone(),
    )
    .unwrap();
    let written = c
        .node(leader)
        .meta
        .raft()
        .append_membership(joint, openraft::EntryPayload::Blank, [])
        .await
        .unwrap();
    c.node(leader)
        .meta
        .wait_applied(written.log_id.index())
        .await
        .unwrap();
    let m = c.node(leader).meta.metrics();
    assert_eq!(m.membership_config, m.committed_membership_config);
    assert_eq!(m.membership_config.membership().get_joint_config().len(), 2);
    assert!(
        m.membership_config.log_id().unwrap().index() <= m.last_applied.unwrap().index(),
        "joint membership should be applied: {m:?}"
    );

    let err = c.node(leader).placer.voters().unwrap_err();
    assert!(matches!(err, NestError::Busy(_)), "got {err:?}");
    assert!(err.to_string().contains("joint"), "{err}");

    let (status, resp) = post_api(
        &c.node_config(leader).api_socket(),
        "/v1/cluster/sync-configs",
        &serde_json::json!({}),
    )
    .await;
    assert_eq!(status, 409, "expected 409 for joint membership, got {resp}");
    assert!(
        resp["error"].as_str().unwrap_or("").contains("joint"),
        "{resp}"
    );
    for (p, want) in [&cfg1, &cfg2, &cfg3].iter().zip(&before) {
        assert_eq!(
            std::fs::read_to_string(p).unwrap(),
            *want,
            "{} must be untouched under joint membership",
            p.display()
        );
    }

    // Return to uniform {1, 2, 3} before testing uncommitted uniform membership.
    let uniform =
        openraft::Membership::new(vec![BTreeSet::from([1, 2, 3])], existing_nodes.clone()).unwrap();
    c.node(leader)
        .meta
        .raft()
        .append_membership(uniform, openraft::EntryPayload::Blank, [])
        .await
        .unwrap();

    // (b) Uncommitted, unapplied UNIFORM membership {1, 2, 3, 4}: add an
    // unreachable learner 4, partition all nodes so no quorum exists and no
    // election can supersede `leader`, then append single-step uniform
    // {1, 2, 3, 4} to `leader`'s log.
    let ghost = openraft::BasicNode {
        addr: "127.0.0.1:1".into(),
    };
    c.node(leader)
        .meta
        .raft()
        .add_learner(4, ghost.clone(), false)
        .await
        .unwrap();
    let mut with_four = existing_nodes;
    with_four.insert(4, ghost);
    let uncommitted_uniform =
        openraft::Membership::new(vec![BTreeSet::from([1, 2, 3, 4])], with_four).unwrap();

    for a in 1..=3 {
        for b in 1..=3 {
            if a != b {
                c.node(a).rpc.filter().block(NodeId(b));
            }
        }
    }
    let raft = c.node(leader).meta.raft().clone();
    let pending = tokio::spawn(async move {
        raft.append_membership(uncommitted_uniform, openraft::EntryPayload::Blank, [])
            .await
    });
    c.eventually(
        "uncommitted membership appended",
        Duration::from_secs(5),
        |c| {
            let m = c.node(leader).meta.metrics();
            m.membership_config.membership().voter_ids().any(|v| v == 4)
        },
    )
    .await;

    let m = c.node(leader).meta.metrics();
    assert_eq!(m.membership_config.membership().get_joint_config().len(), 1);
    assert_ne!(m.membership_config, m.committed_membership_config);
    assert!(
        m.membership_config.log_id().unwrap().index() > m.last_applied.unwrap().index(),
        "expected mem_log_id > last_applied, got {m:?}"
    );

    let err = c.node(leader).placer.voters().unwrap_err();
    assert!(matches!(err, NestError::Busy(_)), "got {err:?}");
    let err = c.node(leader).placer.sync_voters().await.unwrap_err();
    assert!(matches!(err, NestError::Busy(_)), "got {err:?}");
    let (status, resp) = post_api(
        &c.node_config(leader).api_socket(),
        "/v1/cluster/sync-configs",
        &serde_json::json!({}),
    )
    .await;
    assert_ne!(
        status, 200,
        "sync-configs must refuse uncommitted membership: {resp}"
    );
    for (p, want) in [&cfg1, &cfg2, &cfg3].iter().zip(&before) {
        assert_eq!(
            std::fs::read_to_string(p).unwrap(),
            *want,
            "{} must be untouched under uncommitted membership",
            p.display()
        );
    }

    pending.abort();
    for id in 1..=3 {
        c.node(id).rpc.filter().unblock_all();
    }
}
