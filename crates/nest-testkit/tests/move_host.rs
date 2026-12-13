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
