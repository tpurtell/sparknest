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
    storage::{RaftLogReader, RaftLogStorage, RaftStateMachine},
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
        purged_next: Default::default(),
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
    assert!(log.limited_get_log_entries(3, 8).await.unwrap().is_empty());
    assert_eq!(log.limited_get_log_entries(5, 8).await.unwrap().len(), 3);
    drop(log);
    let mut log = LogStore::open(&path, node).unwrap();
    assert!(log.limited_get_log_entries(3, 8).await.unwrap().is_empty());
    for i in [6, 5] {
        db.execute("DELETE FROM log WHERE idx=?1", [i]).unwrap();
        assert!(log.limited_get_log_entries(5, 8).await.is_err());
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

#[tokio::test]
async fn sender_rejects_discontinuous_entries_without_contacting_receiver() {
    let mut factory = NetworkFactory {
        purged_next: Default::default(),
        rpc: rpc(2).await,
        incarnation: None,
        stats: Default::default(),
    };
    // No address and no receiver: the error must originate locally.
    let mut client = factory
        .new_client(
            1,
            &BasicNode {
                addr: String::new(),
            },
        )
        .await;
    let request = AppendEntriesRequest {
        vote: Vote::new_committed(1, 2),
        prev_log_id: Some(id(2)),
        entries: vec![entry(5)],
        leader_commit: Some(id(5)),
    };
    let err = client
        .append_entries(request, RPCOption::new(Duration::from_secs(1)))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("Raft log gap: expected 3, got 5"),
        "{err}"
    );
    factory.rpc.shutdown();
}

#[tokio::test]
async fn empty_purged_window_ends_only_the_stalled_stream() {
    use futures::StreamExt;
    let dir = tempfile::tempdir().unwrap();
    let mut store = LogStore::open(&dir.path().join("sender.sqlite"), NodeId(2)).unwrap();
    store.purge(id(1000)).await.unwrap();
    let window = store.limited_get_log_entries(0, 300).await.unwrap();
    assert!(window.is_empty());
    let receiver = rpc(1).await;
    let mut factory = NetworkFactory {
        purged_next: store.purged_next.clone(),
        rpc: rpc(2).await,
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
    // Alpha.35 turns the empty window into a heartbeat with the old prev.
    let empty = |commit| AppendEntriesRequest {
        vote: Vote::new_committed(1, 2),
        prev_log_id: None,
        entries: window.clone(),
        leader_commit: commit,
    };
    let opt = || RPCOption::new(Duration::from_secs(2));
    for commit in [None, Some(id(1000))] {
        let input = futures::stream::iter([empty(commit), empty(commit)]);
        let mut output = client.stream_append(input, opt()).await.unwrap();
        assert!(output.next().await.unwrap().unwrap().is_ok());
        let err = output.next().await.unwrap().unwrap_err();
        assert!(
            err.to_string().contains("stalled Raft replication"),
            "{err}"
        );
        assert!(output.next().await.is_none());
    }
    // Independent heartbeat streams can legitimately report the same
    // matching point, even before the first commit.
    for batch in [
        vec![empty(Some(id(1001)))],
        vec![empty(Some(id(1001)))],
        vec![empty(None)],
    ] {
        let count = batch.len();
        let mut output = client
            .stream_append(futures::stream::iter(batch), opt())
            .await
            .unwrap();
        for _ in 0..count {
            assert!(output.next().await.unwrap().unwrap().is_ok());
        }
    }
    node.shutdown().await;
    factory.rpc.shutdown();
    receiver.shutdown();
}

const LOG_GAP_DMS_ENV: &str = "NEST_TEST_LOG_GAP_DMS_PATH";

#[test]
#[ignore]
fn hold_raft_dms_lock_helper() {
    use std::io::Write;
    use std::os::unix::io::AsRawFd;

    let path = std::env::var_os(LOG_GAP_DMS_ENV).expect("LOG_GAP_DMS_ENV set");
    let file = std::fs::File::open(&path).unwrap();
    let mut fl: libc::flock = unsafe { std::mem::zeroed() };
    fl.l_type = libc::F_RDLCK as libc::c_short;
    fl.l_whence = libc::SEEK_SET as libc::c_short;
    fl.l_start = 128; // UNIX_SHM_DMS
    fl.l_len = 1;
    let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETLK, &fl) };
    assert_eq!(rc, 0, "F_SETLK on raft -shm DMS byte failed");
    println!("READY");
    std::io::stdout().flush().unwrap();
    let mut buf = String::new();
    let _ = std::io::stdin().read_line(&mut buf);
    drop(file);
}

fn spawn_dms_holder(
    shm: &std::path::Path,
) -> (
    std::process::Child,
    std::io::BufReader<std::process::ChildStdout>,
) {
    use std::io::BufRead;
    use std::process::{Command, Stdio};

    let exe = std::env::current_exe().unwrap();
    let mut child = Command::new(exe)
        .args([
            "--exact",
            "hold_raft_dms_lock_helper",
            "--ignored",
            "--nocapture",
        ])
        .env(LOG_GAP_DMS_ENV, shm)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut reader = std::io::BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).unwrap();
        assert!(n > 0, "hold_raft_dms_lock_helper exited early");
        if line.trim() == "READY" {
            break;
        }
    }
    (child, reader)
}

#[test]
fn probe_recovers_multi_region_wal_with_stale_32k_shm() {
    use std::os::unix::fs::MetadataExt;

    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src.sqlite");
    let cut = dir.path().join("raft.sqlite");
    let cut_wal = dir.path().join("raft.sqlite-wal");
    let cut_shm = dir.path().join("raft.sqlite-shm");
    let node = NodeId(7);

    let log = LogStore::open(&src, node).unwrap();
    let db = rusqlite::Connection::open(&src).unwrap();
    db.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    // Write > 4,062 frames (> 16.7 MiB, >= 64 KiB -shm) of contiguous entries.
    let mut seq = 0u64;
    let payload = "p".repeat(3600);
    loop {
        let tx = db.unchecked_transaction().unwrap();
        {
            let mut st = tx
                .prepare_cached("INSERT OR REPLACE INTO log(idx,entry) VALUES (?1,?2)")
                .unwrap();
            for _ in 0..64 {
                let e = Entry {
                    log_id: id(seq),
                    payload: EntryPayload::Normal(nest_raft::Request {
                        client: 1,
                        seq,
                        cmd: nest_meta::Command::SetRule {
                            name: format!("r-{seq:06}"),
                            spec: payload.clone(),
                            expect_revision: None,
                        },
                    }),
                };
                st.execute(rusqlite::params![
                    seq as i64,
                    postcard::to_stdvec(&e).unwrap()
                ])
                .unwrap();
                seq += 1;
            }
        }
        tx.commit().unwrap();
        let wal_len = std::fs::metadata(dir.path().join("src.sqlite-wal")).map_or(0, |m| m.len());
        let shm_len = std::fs::metadata(dir.path().join("src.sqlite-shm")).map_or(0, |m| m.len());
        if wal_len > 17 * 1024 * 1024 && shm_len >= 65_536 {
            break;
        }
    }

    // Snapshot with QNAP-ZFS-style truncated 32 KiB -shm and zeroed page ends.
    let mut shm = std::fs::read(dir.path().join("src.sqlite-shm")).unwrap();
    shm.truncate(32 * 1024);
    for pg in 0..8usize {
        shm[pg * 4096 + 4095] = 0;
    }
    let snapshot_qnap = |dst: &std::path::Path| {
        let mut dst_wal = dst.as_os_str().to_owned();
        dst_wal.push("-wal");
        let mut dst_shm = dst.as_os_str().to_owned();
        dst_shm.push("-shm");
        std::fs::copy(&src, dst).unwrap();
        std::fs::copy(dir.path().join("src.sqlite-wal"), &dst_wal).unwrap();
        std::fs::write(&dst_shm, &shm).unwrap();
    };
    let cut_dms = dir.path().join("raft_dms.sqlite");
    let cut_dms_wal = dir.path().join("raft_dms.sqlite-wal");
    let cut_dms_shm = dir.path().join("raft_dms.sqlite-shm");
    snapshot_qnap(&cut_dms);
    snapshot_qnap(&cut);
    drop(db);
    drop(log);

    // 1. With a cross-process DMS F_RDLCK holder: raw open_read reproduces exact
    //    SQLITE_ERROR, and LogStore::probe refuses to unlink `-shm` or modify `-wal`.
    let dms_shm_ino = std::fs::metadata(&cut_dms_shm).unwrap().ino();
    let dms_wal_len = std::fs::metadata(&cut_dms_wal).unwrap().len();
    {
        let (mut child, _reader) = spawn_dms_holder(&cut_dms_shm);
        let raw_err = nest_meta::open_read(&cut_dms)
            .and_then(|c| c.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(())))
            .unwrap_err();
        assert!(
            matches!(
                raw_err,
                rusqlite::Error::SqliteFailure(err, _)
                    if (err.extended_code & 0xff) == rusqlite::ffi::SQLITE_ERROR
            ),
            "expected raw open_read on raft.sqlite to reproduce SQLITE_ERROR, got {raw_err:?}"
        );
        assert!(LogStore::probe(&cut_dms, node).is_err());
        assert_eq!(
            std::fs::metadata(&cut_dms_shm).unwrap().ino(),
            dms_shm_ino,
            "DMS-locked raft.sqlite-shm must not be unlinked"
        );
        assert_eq!(
            std::fs::metadata(&cut_dms_wal).unwrap().len(),
            dms_wal_len,
            "DMS-locked raft.sqlite-wal must not be modified"
        );
        let _ = child.stdin.take();
        let _ = child.wait();
    }

    // 2. Unowned (no live DMS holder): keep a hard link to the stale -shm inode.
    //    Without our fix, SQLite calls ftruncate(3) and rewrites the same inode
    //    (mutating `shm_watch`) and leaves `-wal` > 17 MiB. With our fix,
    //    LogStore::probe bypasses `-shm` via WAL_HEAPMEMORY_MODE (leaving
    //    `shm_watch` byte-for-byte identical), unlinks stale `-shm`, and
    //    checkpoints `-wal` to 0 bytes.
    let stale_shm_ino = std::fs::metadata(&cut_shm).unwrap().ino();
    let shm_watch = dir.path().join("raft.sqlite-shm.watch");
    std::fs::hard_link(&cut_shm, &shm_watch).unwrap();

    assert_eq!(
        LogStore::probe(&cut, node).unwrap(),
        nest_raft::log_store::Found::Current
    );
    assert_eq!(
        std::fs::read(&shm_watch).unwrap(),
        shm,
        "LogStore::probe must bypass and unlink stale -shm without calling ftruncate(3) on it"
    );
    assert_eq!(
        std::fs::metadata(&cut_wal).map_or(0, |m| m.len()),
        0,
        "LogStore::probe recovery must checkpoint raft.sqlite-wal"
    );
    if let Ok(meta) = std::fs::metadata(&cut_shm) {
        assert_ne!(
            meta.ino(),
            stale_shm_ino,
            "stale raft.sqlite-shm inode must have been replaced"
        );
    }
    let reopened = LogStore::open(&cut, node).unwrap();
    assert_eq!(reopened.last_index().unwrap(), Some(seq - 1));
}
