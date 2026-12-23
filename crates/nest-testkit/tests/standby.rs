//! The LAN standby (ADR-057): when every fabric connection is cut the
//! cluster keeps its quorum over the standby connections, and goes back to
//! the fabric when it returns.

use nest_data::vfs::oflags;
use nest_testkit::TestCluster;
use nest_types::*;
use std::time::Duration;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quorum_survives_losing_the_fabric() {
    let c = TestCluster::start_with_standby(3, nest_testkit::fast_tuning()).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    // Let the default preference take effect before switching it off.
    // Otherwise the first LAN move races startup and only some peers see it.
    let pairs = peer_pairs();
    c.eventually(
        "every pair on the preferred LAN",
        Duration::from_secs(8),
        |c| pairs.iter().all(|&(a, b)| on_lan(c, a, b)),
    )
    .await;
    for &(a, b) in &pairs {
        let p = c.node(a).rpc.path(NodeId(b)).unwrap();
        assert_eq!((p.failovers, p.returns), (1, 0), "{a}->{b}: {p:?}");
        assert!(!p.degraded, "{a}->{b}: {p:?}");
    }
    // Fabric first (ADR-057). Wait for RPC to apply the setting too.
    set_control_on_lan(&c, 0).await;
    c.eventually("fabric active, standbys up", Duration::from_secs(5), |c| {
        pairs.iter().all(|&(a, b)| {
            let p = c.node(a).rpc.path(NodeId(b)).unwrap();
            !p.on_standby && !p.degraded && p.standby_up
        })
    })
    .await;
    for &(a, b) in &pairs {
        let p = c.node(a).rpc.path(NodeId(b)).unwrap();
        assert_eq!((p.failovers, p.returns), (1, 1), "{a}->{b}: {p:?}");
    }
    let before = write_file(&c, 1, "before", b"on the fabric").await;
    let leader = c.wait_leader().await;
    let term = c.node(leader).meta.metrics().current_term;

    // The switch goes away: every primary connection closes and none can
    // be dialled again.
    c.cut_fabric();
    // Requests move peer by peer as they are made: the leader's heartbeats
    // move its peers at once.
    c.eventually(
        "the leader's peers on the standby",
        Duration::from_secs(5),
        |c| {
            (1..=3u64)
                .filter(|b| *b != leader)
                .all(|b| c.node(leader).rpc.path(NodeId(b)).unwrap().on_standby)
        },
    )
    .await;
    // Metadata still commits, from every host, and reads of a remote copy
    // still work (one request at a time over the control connection: no
    // RDMA in these tests).
    for i in 1..=3 {
        let f = write_file(&c, i, &format!("during-{i}"), b"over the LAN").await;
        c.converge().await;
        for j in 1..=3 {
            assert_eq!(read_all(&c, j, f).await, b"over the LAN");
        }
    }
    assert_eq!(read_all(&c, 2, before).await, b"on the fabric");
    // `nest net` shows it: every host answers, the leader's peers on the
    // LAN with a reason, and Raft heartbeats measured.
    let net = c.node(1).placer.net().await.unwrap();
    assert_eq!(net.len(), 3);
    for h in &net {
        assert!(h.error.is_none(), "{}: {:?}", h.name, h.error);
    }
    let lr = net
        .iter()
        .find(|h| h.node == NodeId(leader))
        .and_then(|h| h.report.clone())
        .unwrap();
    assert_eq!(lr.leader, Some(NodeId(leader)));
    assert_eq!(lr.peers.len(), 2);
    for p in &lr.peers {
        assert!(p.control_on_standby, "{p:?}");
        assert!(p.standby_up, "{p:?}");
        assert_eq!((p.failovers, p.returns), (2, 1), "{p:?}");
        assert!(p.reason.is_some(), "{p:?}");
        assert!(p.raft.as_ref().is_some_and(|r| r.heartbeat.ok > 0), "{p:?}");
    }
    for &(a, b) in &pairs {
        let p = c.node(a).rpc.path(NodeId(b)).unwrap();
        if p.on_standby {
            assert!(p.degraded, "{a}->{b}: {p:?}");
            assert_eq!((p.failovers, p.returns), (2, 1), "{a}->{b}: {p:?}");
        }
    }
    // The leader rode it out: no election was needed (a failover takes
    // well under the election timeout).
    let leader2 = c.wait_leader().await;
    let term2 = c.node(leader2).meta.metrics().current_term;
    assert_eq!(
        (leader2, term2),
        (leader, term),
        "the cut forced an election"
    );

    // The fabric returns: every peer goes back to it after `return_after`.
    c.heal();
    c.eventually(
        "every peer back on the fabric",
        Duration::from_secs(8),
        |c| {
            pairs.iter().all(|&(a, b)| {
                let p = c.node(a).rpc.path(NodeId(b)).unwrap();
                !p.on_standby && !p.degraded && p.returns == p.failovers
            })
        },
    )
    .await;
    for b in (1..=3u64).filter(|b| *b != leader) {
        let p = c.node(leader).rpc.path(NodeId(b)).unwrap();
        assert_eq!((p.failovers, p.returns), (2, 2), "{leader}->{b}: {p:?}");
    }
    let f = write_file(&c, 3, "after", b"back on the fabric").await;
    c.converge().await;
    assert_eq!(read_all(&c, 1, f).await, b"back on the fabric");
}

/// ADR-057 item 3: with the RDMA link to a peer down (setup refused, the
/// old link gone), reads of its copy go over the standby TCP lane on the
/// LAN, not one request at a time over the control connection. (Pairing
/// again after the backoff is nest-fabric's failed_link_setups_back_off.)
/// Needs a RoCE rail here: skips without one.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn reads_use_the_standby_lane_while_rdma_is_down() {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    if nest_fabric::discover(&[]).is_empty() {
        return;
    }
    let mut t = nest_testkit::fast_tuning();
    t.fabric = Some(nest_fabric::FabricConfig {
        chunk: 4 << 20,
        client_slots: 32,
        server_slots: 16,
        window: 16,
        devices: vec![],
        link_retry: std::time::Duration::from_secs(5),
        ..nest_fabric::FabricConfig::default()
    });
    let c = TestCluster::start_with_standby(2, t).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        (1..=2).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    let (f2, l2) = (c.node(2).fabric().unwrap(), c.node(2).vfs.lanes().unwrap());
    c.eventually("standby lane up", Duration::from_secs(5), |c| {
        c.node(2).vfs.lanes().unwrap().connected(NodeId(1)) >= 1
    })
    .await;
    let data: Vec<u8> = (0..(24u32 << 20)).map(|i| (i % 251) as u8).collect();
    let file = write_file(&c, 1, "model", &data).await;
    c.eventually("stable", Duration::from_secs(5), |c| {
        c.attr(2, file)
            .is_some_and(|a| a.gen_state == GenState::Stable)
    })
    .await;

    assert!(read_all(&c, 2, file).await == data);
    let rdma = f2.stats.read_bytes.load(Ordering::Relaxed);
    assert!(rdma >= data.len() as u64, "first read over RDMA ({rdma})");
    assert_eq!(l2.stats.read_bytes.load(Ordering::Relaxed), 0);

    // Node 1 refuses RDMA links from now on, and node 2's link is gone.
    c.node(1).rpc.register(
        nest_rpc::service::FABRIC,
        Arc::new(|_p: NodeId, _b: bytes::Bytes| {
            Box::pin(async { Err::<bytes::Bytes, _>("RDMA is down".to_string()) })
                as futures::future::BoxFuture<'static, Result<bytes::Bytes, String>>
        }),
    );
    f2.drop_link(NodeId(1));
    assert!(read_all(&c, 2, file).await == data);
    assert!(f2.link_failed(NodeId(1)));
    assert_eq!(
        f2.stats.read_bytes.load(Ordering::Relaxed),
        rdma,
        "read over RDMA with the link down"
    );
    let lane = l2.stats.read_bytes.load(Ordering::Relaxed);
    assert!(
        lane >= data.len() as u64,
        "standby lane carried {lane} bytes"
    );
}

async fn set_control_on_lan(c: &TestCluster, v: u64) {
    c.node(1)
        .meta
        .propose(nest_meta::Command::SetSetting {
            name: Setting::ControlOnLan.name().into(),
            value: Some(v),
        })
        .await
        .unwrap();
    c.converge().await;
    c.eventually("every host on the setting", Duration::from_secs(5), |c| {
        (1..=3).all(|i| c.node(i).vfs.setting(Setting::ControlOnLan) == v)
    })
    .await;
}

fn peer_pairs() -> Vec<(u64, u64)> {
    (1..=3u64)
        .flat_map(|a| (1..=3u64).filter(move |b| *b != a).map(move |b| (a, b)))
        .collect()
}

fn on_lan(c: &TestCluster, a: u64, b: u64) -> bool {
    c.node(a).rpc.path(NodeId(b)).is_some_and(|p| p.on_standby)
}

/// ADR-068: control traffic goes on the LAN once it answers, falls back to
/// the fabric when the LAN goes silent (metadata still commits), returns
/// to the LAN once it answers again, and stays on the fabric with the
/// setting off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_prefers_the_lan_and_falls_back_to_the_fabric() {
    let c = TestCluster::start_with_standby(3, nest_testkit::fast_tuning()).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    let pairs = peer_pairs();
    // On by default: every pair moves to the LAN.
    c.eventually("every pair on the LAN", Duration::from_secs(8), |c| {
        pairs.iter().all(|(a, b)| on_lan(c, *a, *b))
    })
    .await;
    let leader = c.wait_leader().await;
    let term = c.node(leader).meta.metrics().current_term;
    write_file(&c, 1, "on-lan", b"control on the LAN").await;

    // The LAN switch drops everything: back to the fabric, no election.
    for (a, b) in &pairs {
        c.node(*a).rpc.filter().mute_lan(NodeId(*b));
    }
    c.eventually(
        "the leader's peers back on the fabric",
        Duration::from_secs(5),
        |c| {
            (1..=3u64)
                .filter(|b| *b != leader)
                .all(|b| !on_lan(c, leader, b))
        },
    )
    .await;
    for i in 1..=3 {
        write_file(&c, i, &format!("fabric-{i}"), b"on the fabric").await;
    }
    let leader2 = c.wait_leader().await;
    assert_eq!(
        (leader2, c.node(leader2).meta.metrics().current_term),
        (leader, term),
        "losing the LAN forced an election"
    );
    let p = c
        .node(leader)
        .rpc
        .path(NodeId(if leader == 1 { 2 } else { 1 }))
        .unwrap();
    // Silence on the LAN, or the LAN connection closing: either names it.
    assert!(
        p.reason
            .as_deref()
            .is_some_and(|r| r.contains("LAN") || r.contains("standby")),
        "{p:?}"
    );

    // The LAN is back: every pair returns to it.
    for (a, b) in &pairs {
        c.node(*a).rpc.filter().unmute_lan(NodeId(*b));
    }
    c.eventually(
        "every pair on the LAN again",
        Duration::from_secs(10),
        |c| pairs.iter().all(|(a, b)| on_lan(c, *a, *b)),
    )
    .await;

    // Off: every pair on the fabric.
    set_control_on_lan(&c, 0).await;
    c.eventually("every pair on the fabric", Duration::from_secs(5), |c| {
        pairs.iter().all(|(a, b)| !on_lan(c, *a, *b))
    })
    .await;
    write_file(&c, 2, "off", b"fabric again").await;
}
