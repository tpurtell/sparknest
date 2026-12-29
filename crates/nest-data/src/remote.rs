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
    /// Promote this host's extra-disk copy before a remote writer
    /// proposes ownership. The grant still checks the primary replica.
    PrepareOwner {
        file: FileId,
        generation: Generation,
    },
    /// Read from this exact store, without gateway or disk fallback.
    ProbeReplica {
        file: FileId,
        generation: Generation,
        store: nest_types::StoreId,
        size: u64,
    },
    /// Before unsealing a file: if this store's local object shares its inode
    /// (`st_nlink > 1`), atomically isolate it into a private inode via
    /// reflink or free-space-checked copy and sync before returning.
    IsolateReplica {
        file: FileId,
        generation: Generation,
        store: nest_types::StoreId,
    },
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
        RpcError::NoService(_) | RpcError::Refused(..) => NestError::Unavailable(e.to_string()),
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
    peers: Arc<Mutex<HashMap<NodeId, ReadPeer>>>,
}

#[derive(Default)]
struct ReadPeer {
    retry: Option<Instant>,
    backoff: Duration,
    disconnected: bool,
    probe: Arc<tokio::sync::Mutex<Option<bool>>>,
    fresh: Weak<tokio::sync::OnceCell<bool>>,
    fresh_after: Option<Instant>,
}

impl ReadPeers {
    pub(crate) fn down(&self, rpc: &nest_rpc::Rpc, peer: NodeId) -> bool {
        let mut peers = self.peers.lock();
        let Some(p) = peers.get(&peer) else {
            return false;
        };
        // Reconnection during a quorum barrier is fresh evidence. A socket
        // that stayed open throughout a blackout is not.
        if p.disconnected && rpc.connected(peer) && p.probe.try_lock().is_ok() {
            peers.remove(&peer);
            return false;
        }
        p.retry.is_some()
    }

    /// Check all candidates in parallel with a single deadline, including
    /// time spent joining another reader's ping.
    pub(crate) async fn any_fresh(
        &self,
        rpc: &nest_rpc::Rpc,
        holders: &[NodeId],
        limit: Duration,
    ) -> bool {
        use futures::StreamExt;
        let mut checks = holders
            .iter()
            .map(|&peer| self.fresh(rpc, peer, limit))
            .collect::<futures::stream::FuturesUnordered<_>>();
        tokio::time::timeout(limit, async {
            while let Some(alive) = checks.next().await {
                if alive {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap_or(false)
    }

    /// A still-open connection may have healed since a lost ping. Readers
    /// about to fail share a short check, independent of that earlier ping.
    /// Charge one round per burst even if the initiating reader times
    /// out before the RPC returns. Success removes the entire entry.
    async fn fresh(&self, rpc: &nest_rpc::Rpc, peer: NodeId, limit: Duration) -> bool {
        if !rpc.connected(peer) {
            return false;
        }
        let gate = {
            let mut peers = self.peers.lock();
            let Some(p) = peers.get_mut(&peer) else {
                return true;
            };
            if let Some(gate) = p.fresh.upgrade() {
                gate
            } else {
                let now = Instant::now();
                if p.fresh_after.is_some_and(|at| now < at) {
                    return false;
                }
                // ADR-117: let a burst drain through the per-CPU slots
                // instead of paying another ping for each batch of 18.
                p.fresh_after = Some(now + limit + Duration::from_millis(500));
                let gate = Arc::new(tokio::sync::OnceCell::new());
                p.fresh = Arc::downgrade(&gate);
                gate
            }
        };
        *gate
            .get_or_init(|| async {
                if !matches!(
                    call(rpc, peer, &DataReq::Ping, limit).await,
                    Ok(DataResp::Done)
                ) {
                    return false;
                }
                // Retire the older probe too. Its late failure must not mark
                // this peer down again. Never clear a newer generation.
                let mut peers = self.peers.lock();
                if peers
                    .get(&peer)
                    .is_some_and(|p| p.fresh.ptr_eq(&Arc::downgrade(&gate)))
                {
                    peers.remove(&peer);
                }
                true
            })
            .await
    }

    /// A quorum outage can make every holder look down. When metadata
    /// recovers, share one fresh check even if the old socket stayed
    /// open or its retry timer has not expired. Ordinary reads must not
    /// queue for an offline peer.
    pub(crate) async fn confirm(
        &self,
        rpc: &nest_rpc::Rpc,
        peer: NodeId,
        lease: Duration,
        recovering: bool,
    ) -> bool {
        let gate = {
            let peers = self.peers.lock();
            let Some(p) = peers.get(&peer) else {
                return true;
            };
            if !recovering && (!p.disconnected || p.retry.is_some_and(|at| at > Instant::now())) {
                return false;
            }
            p.probe.clone()
        };
        let guard = if recovering {
            gate.lock_owned().await
        } else {
            let Ok(g) = gate.try_lock_owned() else {
                return false;
            };
            g
        };
        self.check(rpc, peer, lease, guard, false).await
    }

    /// `confirm` for a waiting read, in a task of its own: whoever stops
    /// waiting leaves the shared check to the others.
    pub(crate) fn reconfirm(
        &self,
        rpc: &nest_rpc::Rpc,
        peer: NodeId,
        lease: Duration,
    ) -> tokio::task::JoinHandle<bool> {
        let (peers, rpc) = (self.peers.clone(), rpc.clone());
        tokio::spawn(async move { ReadPeers { peers }.confirm(&rpc, peer, lease, true).await })
    }

    /// A healthy replica may keep answering every read. Give a skipped
    /// peer a chance to rejoin, without waiting or spawning per request.
    pub(crate) fn recover(
        &self,
        rt: &tokio::runtime::Handle,
        rpc: &nest_rpc::Rpc,
        peer: NodeId,
        lease: Duration,
    ) {
        let gate = {
            let peers = self.peers.lock();
            let Some(p) = peers.get(&peer) else { return };
            if !p.retry.is_some_and(|at| Instant::now() >= at) {
                return;
            }
            let Ok(g) = p.probe.clone().try_lock_owned() else {
                return;
            };
            g
        };
        let (peers, rpc) = (self.peers.clone(), rpc.clone());
        rt.spawn(async move {
            ReadPeers { peers }
                .check(&rpc, peer, lease, gate, true)
                .await;
        });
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
        let result = match retry {
            Some(at) if Instant::now() < at => return false,
            Some(_) => match gate.try_lock_owned() {
                Ok(g) => g,
                Err(_) => return false,
            },
            None => gate.lock_owned().await,
        };
        self.check(rpc, peer, lease, result, retry.is_some()).await
    }

    async fn check(
        &self,
        rpc: &nest_rpc::Rpc,
        peer: NodeId,
        lease: Duration,
        mut result: tokio::sync::OwnedMutexGuard<Option<bool>>,
        retry: bool,
    ) -> bool {
        if let Some(ok) = *result {
            return ok;
        }
        let ok = matches!(
            call(rpc, peer, &DataReq::Ping, lease).await,
            Ok(DataResp::Done)
        );
        *result = Some(ok);
        let mut peers = self.peers.lock();
        if !peers
            .get(&peer)
            .is_some_and(|p| Arc::ptr_eq(&p.probe, tokio::sync::OwnedMutexGuard::mutex(&result)))
        {
            return ok;
        }
        if ok {
            peers.remove(&peer);
        } else {
            // One immediate recheck on the next read (a path switch or
            // short partition may already have healed), then back off.
            let backoff = if retry {
                (2 * peers[&peer].backoff).clamp(lease, 4 * lease)
            } else {
                Duration::ZERO
            };
            // A failed ordinary probe does not end the burst.
            let fresh_after = peers[&peer].fresh_after;
            peers.insert(
                peer,
                ReadPeer {
                    fresh_after,
                    retry: Some(Instant::now() + backoff),
                    backoff,
                    disconnected: !rpc.connected(peer),
                    ..Default::default()
                },
            );
        }
        ok
    }
}
