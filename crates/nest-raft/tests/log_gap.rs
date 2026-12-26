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
    storage::{RaftLogReader, RaftStateMachine},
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
async fn stale_replication_read_never_sends_a_suffix() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("raft.sqlite");
    let mut log = LogStore::open(&path).unwrap();
    let db = rusqlite::Connection::open(path).unwrap();
    for i in [5, 6, 8] {
        db.execute(
            "INSERT INTO log(idx,entry) VALUES (?1,?2)",
            rusqlite::params![i as i64, postcard::to_stdvec(&entry(i)).unwrap()],
        )
        .unwrap();
    }
    assert!(log.limited_get_log_entries(3, 7).await.unwrap().is_empty());
    assert_eq!(log.limited_get_log_entries(5, 7).await.unwrap().len(), 2);
    assert!(log.limited_get_log_entries(5, 9).await.is_err());
}

#[tokio::test]
async fn replay_stops_before_a_gap() {
    let dir = tempfile::tempdir().unwrap();
    let mut sm = StateMachine::open(dir.path(), Arc::new(|_: &SmEvent| {})).unwrap();
    let batch = |indices: Vec<u64>| {
        futures::stream::iter(indices.into_iter().map(|i| Ok((entry(i), None))))
    };
    sm.apply(batch(vec![0, 1, 2])).await.unwrap();
    for bad in [vec![5, 6], vec![3, 6]] {
        let err = sm.apply(batch(bad)).await.unwrap_err();
        assert!(err.to_string().contains("Raft log gap"), "{err}");
        assert_eq!(sm.applied_state().await.unwrap().0, Some(id(2)));
    }
}
