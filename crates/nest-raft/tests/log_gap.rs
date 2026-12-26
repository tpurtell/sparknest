//! A purge overtakes an active replication stream (#1348). Run in release
//! too: openraft's own continuity assertions only run in debug builds.
use nest_meta::Command;
use nest_raft::{
    Entry, LogId, MetaNode, MetaNodeConfig, Request, SmEvent, Vote, log_store::LogStore,
    network::NetworkFactory, state_machine::StateMachine,
};
use nest_rpc::{Rpc, RpcConfig};
use nest_types::NodeId;
use openraft::{
    BasicNode, EntryPayload,
    network::{RPCOption, RaftNetworkFactory, v2::RaftNetworkV2},
    raft::AppendEntriesRequest,
    storage::{RaftLogStorage, RaftStateMachine},
};
use std::{sync::Arc, time::Duration};

fn id(i: u64) -> LogId {
    LogId::new(*Vote::new_committed(1, 2).leader_id(), i)
}
fn entry(i: u64) -> Entry {
    Entry {
        log_id: id(i),
        payload: EntryPayload::Normal(Request {
            client: 9,
            seq: i,
            cmd: Command::SetSetting {
                name: format!("e{i}"),
                value: Some(i),
            },
        }),
    }
}

async fn rpc(node: u64) -> Rpc {
    Rpc::bind(RpcConfig {
        node: NodeId(node),
        cluster: "test".into(),
        secret: b"s".to_vec(),
        listen: "127.0.0.1:0".parse().unwrap(),
        connect_timeout: Duration::from_secs(1),
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_rejects_gap_and_accepts_retry() {
    let dir = tempfile::tempdir().unwrap();
    let receiver = rpc(1).await;
    let sender = rpc(2).await;
    let mut factory = NetworkFactory {
        rpc: sender.clone(),
        incarnation: None,
        stats: Default::default(),
    };
    let mut client = factory
        .new_client(
            1,
            &BasicNode {
                addr: receiver.local_addr().to_string(),
            },
        )
        .await;
    let cfg = MetaNodeConfig::new(NodeId(1), dir.path().into(), "test");
    let node = MetaNode::start(cfg, receiver.clone(), Arc::new(|_: &SmEvent| {}))
        .await
        .unwrap();
    let request = |prev: Option<u64>, indices: &[u64]| AppendEntriesRequest {
        vote: Vote::new_committed(1, 2),
        prev_log_id: prev.map(id),
        entries: indices.iter().copied().map(entry).collect(),
        leader_commit: indices.last().copied().map(id),
    };
    let opt = || RPCOption::new(Duration::from_secs(2));
    client
        .append_entries(request(None, &[0, 1, 2]), opt())
        .await
        .unwrap();
    node.wait_applied(2).await.unwrap();
    for indices in [&[5, 6], &[3, 6]] {
        let err = client
            .append_entries(request(Some(2), indices), opt())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Raft log gap"), "{err}");
        // Bypass the sender guard as an older leader would. Postcard
        // Envelope { incarnation: None, req: RaftReq::Append(..) }.
        let wire = nest_rpc::encode(&(None::<String>, 0u8, request(Some(2), indices))).unwrap();
        let remote = sender
            .call(
                NodeId(1),
                nest_rpc::service::RAFT,
                wire.into(),
                Duration::from_secs(2),
            )
            .await
            .unwrap_err();
        assert!(remote.to_string().contains("Raft log gap"), "{remote}");
        assert_eq!(node.applied_index(), 2);
    }
    client
        .append_entries(request(Some(2), &[3, 4, 5, 6]), opt())
        .await
        .unwrap();
    node.wait_applied(6).await.unwrap();
    assert_eq!(
        nest_meta::query::settings(&node.open_reader().unwrap())
            .unwrap()
            .len(),
        7
    );
    node.shutdown().await;
    sender.shutdown();
    receiver.shutdown();
}

#[tokio::test]
async fn startup_distinguishes_purge_from_missing_entries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("raft.sqlite");
    let node = NodeId(9);
    let mut log = LogStore::open(&path, node).unwrap();
    log.purge(id(4)).await.unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    for i in [5, 6, 7] {
        db.execute(
            "INSERT INTO log(idx,entry) VALUES (?1,?2)",
            rusqlite::params![i as i64, postcard::to_stdvec(&entry(i)).unwrap()],
        )
        .unwrap();
    }
    LogStore::probe(&path, node).unwrap();
    for i in [6, 5] {
        db.execute("DELETE FROM log WHERE idx=?1", [i]).unwrap();
        let err = LogStore::probe(&path, node).unwrap_err().to_string();
        assert!(
            err.contains(&format!("node 9: Raft log gap: expected {i}, got 7")),
            "{err}"
        );
    }
}

#[tokio::test]
async fn replay_stops_before_a_gap() {
    let dir = tempfile::tempdir().unwrap();
    let mut sm = StateMachine::open(dir.path(), NodeId(7), Arc::new(|_: &SmEvent| {})).unwrap();
    let batch = |indices: Vec<u64>| {
        futures::stream::iter(indices.into_iter().map(|i| Ok((entry(i), None))))
    };
    sm.apply(batch(vec![0, 1, 2])).await.unwrap();
    for bad in [vec![5, 6], vec![3, 6]] {
        let err = sm.apply(batch(bad)).await.unwrap_err();
        assert!(
            err.to_string().contains("node 7: Raft log gap: expected")
                && err.to_string().contains("rejoin"),
            "{err}"
        );
        assert_eq!(sm.applied_state().await.unwrap().0, Some(id(2)));
    }
}
