//! Data-plane RPC between nodes (service DATA over `nest-rpc`).
//!
//! In M3 bulk bytes travel in these messages over TCP; M4 moves ranged
//! reads onto the RDMA fabric behind the same calls.

use crate::vfs::Vfs;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use nest_rpc::{Handler, RpcError, service};
use nest_types::{Epoch, FileId, Generation, NestError, NodeId, Timestamp};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

/// A writer handle anywhere in the cluster.
pub type Writer = (NodeId, u64);

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum DataReq {
    /// Bytes of exactly this generation, or `Stale`.
    Read {
        file: FileId,
        generation: Generation,
        offset: u64,
        len: u32,
    },
    /// Owner-routed write in the given ownership epoch.
    Write {
        file: FileId,
        epoch: Epoch,
        writer: Writer,
        offset: u64,
        append: bool,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
    Truncate {
        file: FileId,
        epoch: Epoch,
        writer: Option<Writer>,
        size: u64,
    },
    /// A remote writer handle closed.
    Leave {
        file: FileId,
        epoch: Epoch,
        writer: Writer,
    },
    Fsync {
        file: FileId,
        epoch: Epoch,
        /// `fdatasync` rather than `fsync`.
        data_only: bool,
    },
    /// Live size/mtime of a file this node owns.
    Stat {
        file: FileId,
    },
    /// Revocation: acknowledge once log `index` is applied here and no read
    /// of an older generation of `file` is still running.
    Fence {
        file: FileId,
        generation: Generation,
        index: u64,
    },
    Ping,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum DataResp {
    Data(#[serde(with = "serde_bytes")] Vec<u8>),
    Written(u32),
    Stat {
        generation: Generation,
        size: u64,
        mtime: Timestamp,
    },
    Done,
    Err(NestError),
}

pub(crate) struct DataService {
    pub(crate) vfs: Weak<Vfs>,
}

impl Handler for DataService {
    fn call(&self, peer: NodeId, body: Bytes) -> BoxFuture<'static, Result<Bytes, String>> {
        let vfs = self.vfs.clone();
        async move {
            let req: DataReq = nest_rpc::decode(&body).map_err(|e| e.to_string())?;
            let Some(vfs) = vfs.upgrade() else {
                return Err("shutting down".to_string());
            };
            let resp = vfs.serve(peer, req).await;
            nest_rpc::encode(&resp)
                .map(Bytes::from)
                .map_err(|e| e.to_string())
        }
        .boxed()
    }
}

/// Map transport failures onto filesystem errors.
pub(crate) fn rpc_err(e: RpcError) -> NestError {
    match e {
        RpcError::Unreachable(n, why) => {
            NestError::Unavailable(format!("node {n} unreachable: {why}"))
        }
        RpcError::Timeout(n) => NestError::Unavailable(format!("node {n} timed out")),
        RpcError::Lost(n, why) => NestError::Unavailable(format!("node {n}: {why}")),
        other => NestError::Io(other.to_string()),
    }
}

pub(crate) async fn call(
    rpc: &nest_rpc::Rpc,
    peer: NodeId,
    req: &DataReq,
    timeout: Duration,
) -> Result<DataResp, NestError> {
    let body = nest_rpc::encode(req).map_err(|e| NestError::Io(e.to_string()))?;
    let resp = rpc
        .call(peer, service::DATA, body.into(), timeout)
        .await
        .map_err(rpc_err)?;
    match nest_rpc::decode::<DataResp>(&resp).map_err(|e| NestError::Io(e.to_string()))? {
        DataResp::Err(e) => Err(e),
        ok => Ok(ok),
    }
}

/// Reachability for mount reads only. Keep failed hosts out of the cached
/// fabric route too, without changing the route or any replica state.
#[derive(Default)]
pub(crate) struct ReadPeers {
    peers: Mutex<HashMap<NodeId, ReadPeer>>,
}

#[derive(Default)]
struct ReadPeer {
    retry: Option<Instant>,
    probe: Arc<tokio::sync::Mutex<Option<bool>>>,
}

impl ReadPeers {
    pub(crate) fn down(&self, peer: NodeId) -> bool {
        self.peers
            .lock()
            .get(&peer)
            .is_some_and(|p| p.retry.is_some())
    }

    /// Verify a cold connection or a failed read. A slow disk or a peer
    /// refusing a generation can still answer Ping. Cold readers share the
    /// dial, but once down, only one reader per lease may wait on a probe.
    pub(crate) async fn probe(&self, rpc: &nest_rpc::Rpc, peer: NodeId, lease: Duration) -> bool {
        let (gate, retry) = {
            let mut peers = self.peers.lock();
            let p = peers.entry(peer).or_default();
            (p.probe.clone(), p.retry)
        };
        let mut result = match retry {
            Some(at) if Instant::now() < at => return false,
            Some(_) => match gate.try_lock() {
                Ok(g) => g,
                Err(_) => return false,
            },
            None => gate.lock().await,
        };
        if let Some(ok) = *result {
            return ok;
        }
        let ok = matches!(
            call(rpc, peer, &DataReq::Ping, lease).await,
            Ok(DataResp::Done)
        );
        *result = Some(ok);
        let mut peers = self.peers.lock();
        if ok {
            peers.remove(&peer);
        } else {
            // One immediate recheck on the next read (a path switch or
            // short partition may already have healed), then back off.
            let now = Instant::now();
            peers.insert(
                peer,
                ReadPeer {
                    retry: Some(if retry.is_none() { now } else { now + lease }),
                    ..Default::default()
                },
            );
        }
        ok
    }
}
