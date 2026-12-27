use nest_types::NodeId;
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

type Turns = HashMap<(NodeId, u8), VecDeque<Duration>>;

/// Reachability control used by tests to simulate partitions. A blocked
/// peer is unreachable in both directions from this node's point of view:
/// outgoing calls fail immediately and incoming requests are dropped.
///
/// `cut` and `mute` act on the primary (fabric) connections only, leaving
/// a standby connection (ADR-057) working: a cut primary is closed and
/// refuses to be dialled (a pulled cable, a switch that is off), a muted
/// one stays open but nothing arrives on it (a switch dropping everything).
/// `mute_lan` does the latter to the standby connections. `refuse_ip`
/// makes an address unroutable from this node (another host's fabric
/// address, seen from an off-grid host): dialling it fails, any peer.
#[derive(Clone, Default)]
pub struct Filter {
    refused: Arc<RwLock<HashSet<IpAddr>>>,
    blocked: Arc<RwLock<HashSet<NodeId>>>,
    cut: Arc<RwLock<HashSet<NodeId>>>,
    muted: Arc<RwLock<HashSet<NodeId>>>,
    lan_muted: Arc<RwLock<HashSet<NodeId>>>,
    slow: Arc<RwLock<HashMap<(NodeId, u8), Duration>>>,
    turns: Arc<RwLock<Turns>>,
    accept_delay: Arc<RwLock<Option<Duration>>>,
}

impl Filter {
    pub fn block(&self, peer: NodeId) {
        self.blocked.write().insert(peer);
    }
    pub fn unblock(&self, peer: NodeId) {
        self.blocked.write().remove(&peer);
    }
    /// Clear every block, cut, mute and slowness.
    pub fn unblock_all(&self) {
        self.blocked.write().clear();
        self.refused.write().clear();
        self.cut.write().clear();
        self.muted.write().clear();
        self.lan_muted.write().clear();
        self.slow.write().clear();
        self.turns.write().clear();
        *self.accept_delay.write() = None;
    }
    /// Take `by` longer to answer each request of `peer` to `service`: a
    /// busy host.
    pub fn slow(&self, peer: NodeId, service: u8, by: Duration) {
        self.slow.write().insert((peer, service), by);
    }
    /// The same for the next requests, in the order they arrive: the first
    /// takes the first of `by` longer, and so on; those after as usual.
    pub fn slow_in_turn(&self, peer: NodeId, service: u8, by: impl IntoIterator<Item = Duration>) {
        let by = by.into_iter().collect();
        self.turns.write().insert((peer, service), by);
    }
    /// How much longer a request that has just arrived is to take.
    pub fn slowness(&self, peer: NodeId, service: u8) -> Option<Duration> {
        if !self.turns.read().is_empty()
            && let Some(turns) = self.turns.write().get_mut(&(peer, service))
            && let Some(by) = turns.pop_front()
        {
            return Some(by);
        }
        self.slow.read().get(&(peer, service)).copied()
    }
    /// Take `by` longer to begin the handshake on each connection accepted.
    pub fn delay_accept(&self, by: Option<Duration>) {
        *self.accept_delay.write() = by;
    }
    pub fn accept_delay(&self) -> Option<Duration> {
        *self.accept_delay.read()
    }
    pub fn is_blocked(&self, peer: NodeId) -> bool {
        self.blocked.read().contains(&peer)
    }
    /// Close the primary connections to `peer` and refuse to dial it there.
    pub fn cut(&self, peer: NodeId) {
        self.cut.write().insert(peer);
    }
    pub fn uncut(&self, peer: NodeId) {
        self.cut.write().remove(&peer);
    }
    pub fn is_cut(&self, peer: NodeId) -> bool {
        self.cut.read().contains(&peer)
    }
    /// Drop every frame `peer` sends on a primary connection.
    pub fn mute(&self, peer: NodeId) {
        self.muted.write().insert(peer);
    }
    pub fn unmute(&self, peer: NodeId) {
        self.muted.write().remove(&peer);
    }
    pub fn is_muted(&self, peer: NodeId) -> bool {
        self.muted.read().contains(&peer)
    }
    /// Drop every frame `peer` sends on a standby (LAN) connection.
    pub fn mute_lan(&self, peer: NodeId) {
        self.lan_muted.write().insert(peer);
    }
    pub fn unmute_lan(&self, peer: NodeId) {
        self.lan_muted.write().remove(&peer);
    }
    pub fn is_lan_muted(&self, peer: NodeId) -> bool {
        self.lan_muted.read().contains(&peer)
    }
    /// Refuse to dial `ip` (unroutable from here), for any peer.
    pub fn refuse_ip(&self, ip: IpAddr) {
        self.refused.write().insert(ip);
    }
    pub fn is_refused(&self, ip: IpAddr) -> bool {
        self.refused.read().contains(&ip)
    }
}
