//! How this host reaches each other member (ADR-047, 057, 071, 097),
//! decided again every couple of seconds from membership and the recorded
//! LAN addresses, so a host that moves between the fabric and off-grid is
//! reached at the right address without editing anyone else's node.toml.
//!
//! [`plan`] is pure; [`apply`] carries its actions out. Every action is
//! idempotent, so the plan is simply the desired state, re-asserted.

use nest_types::NodeId;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::net::SocketAddr;

/// One other member, as membership and the LAN records describe it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Peer {
    /// Its membership address: the fabric address for a voter, the LAN
    /// address (or none, behind NAT) for an off-grid learner.
    pub addr: Option<SocketAddr>,
    pub voter: bool,
    /// Its LAN control address: recorded cluster-wide (`lan@<id>`) or, for
    /// a fabric host, in this host's node.toml as `lan`.
    pub lan: Option<SocketAddr>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Fix the control address: membership's (fabric) address must not
    /// replace it.
    Pin(NodeId, SocketAddr),
    /// Stop fixing it (no-op when not pinned).
    Unpin(NodeId),
    /// Keep `n` TCP lanes open to it at the address; 0 stops dialling.
    Lanes(NodeId, SocketAddr, usize),
    /// A standby control connection on its LAN address (fabric hosts).
    Standby(NodeId, SocketAddr),
    ClearStandby(NodeId),
}

pub struct Me {
    pub id: NodeId,
    pub offgrid: bool,
    /// Whether membership gives this host an address others dial.
    pub has_addr: bool,
    /// Lanes per peer an off-grid host keeps (`node.lanes`).
    pub lanes: usize,
    /// Standby lanes between fabric hosts (`node.lanes_fabric`).
    pub lanes_fabric: usize,
}

fn lanes_at(a: SocketAddr) -> SocketAddr {
    crate::config::port_plus_2(a)
}

const NOWHERE: SocketAddr =
    SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 0);

/// The desired connections to every other member.
///
/// An off-grid host:
/// - members in its node.toml are left as configured (pinned there at
///   start, lanes dialled there);
/// - any other member with a recorded LAN address is pinned there whatever
///   its role, so the control path never uses an address this host cannot
///   reach, also between the two steps of a role change;
/// - lanes: to a voter it always dials (fabric hosts never dial lanes to
///   off-grid hosts); with another off-grid host the lower id dials, unless
///   only one end has an address (ADR-071).
///
/// A fabric host keeps a standby (and, as the lower id, standby lanes) to
/// every voter with a LAN address, and none to off-grid hosts: their LAN
/// address is their primary, and they dial their own lanes in.
///
/// Members that left (in `pinned` or `dialled` but not in membership nor
/// node.toml) are let go. Nothing is let go while membership is unknown.
pub fn plan(
    me: &Me,
    listed: &HashSet<NodeId>,
    members: &BTreeMap<NodeId, Peer>,
    dialled: &[NodeId],
    pinned: &[NodeId],
    standbys: &[NodeId],
) -> Vec<Action> {
    let mut out = Vec::new();
    for (&p, peer) in members.iter().filter(|(p, _)| **p != me.id) {
        if me.offgrid {
            if listed.contains(&p) {
                continue;
            }
            let target = match peer.lan {
                Some(l) => {
                    out.push(Action::Pin(p, l));
                    Some(l)
                }
                None => {
                    out.push(Action::Unpin(p));
                    peer.addr
                }
            };
            let lanes = match target {
                Some(a) if peer.voter || !me.has_addr || me.id < p => {
                    Action::Lanes(p, lanes_at(a), me.lanes)
                }
                _ => Action::Lanes(p, NOWHERE, 0),
            };
            out.push(lanes);
        } else {
            match peer.lan {
                Some(l) if peer.voter => {
                    out.push(Action::Standby(p, l));
                    out.push(if me.id < p && me.lanes_fabric > 0 {
                        Action::Lanes(p, lanes_at(l), me.lanes_fabric)
                    } else {
                        Action::Lanes(p, NOWHERE, 0)
                    });
                }
                _ => {
                    out.push(Action::ClearStandby(p));
                    out.push(Action::Lanes(p, NOWHERE, 0));
                }
            }
        }
    }
    if members.is_empty() {
        return out;
    }
    let gone = |p: &NodeId| !members.contains_key(p) && !listed.contains(p) && *p != me.id;
    let mut left: BTreeSet<NodeId> = BTreeSet::new();
    left.extend(dialled.iter().filter(|p| gone(p)));
    left.extend(pinned.iter().filter(|p| gone(p)));
    left.extend(standbys.iter().filter(|p| gone(p)));
    for p in left {
        out.push(Action::Lanes(p, NOWHERE, 0));
        out.push(Action::Unpin(p));
        out.push(Action::ClearStandby(p));
    }
    out
}

/// Carry out `actions`.
pub fn apply(actions: &[Action], rpc: &nest_rpc::Rpc, lanes: &nest_fabric::tcp::Lanes) {
    for a in actions {
        match *a {
            Action::Pin(p, addr) => {
                if rpc.pinned_addr(p) != Some(addr) {
                    tracing::info!(peer = %p, %addr, "reaching this host at its LAN address");
                    rpc.pin_peer(p, addr);
                }
            }
            Action::Unpin(p) => {
                if rpc.pinned_addr(p).is_some() {
                    tracing::info!(peer = %p, "its LAN address is no longer recorded: membership's address applies");
                    rpc.unpin_peer(p);
                }
            }
            Action::Lanes(p, addr, n) => {
                let now = lanes.dial_target(p);
                let want = (n > 0).then_some((addr, n));
                if now != want {
                    lanes.dial_n(p, addr, n);
                }
            }
            Action::Standby(p, addr) => {
                if rpc.standby_addr(p) != Some(addr) {
                    rpc.set_standby(p, addr);
                }
            }
            Action::ClearStandby(p) => {
                if rpc.path(p).is_some() {
                    tracing::info!(peer = %p, "standby withdrawn: not a fabric host now");
                    rpc.clear_standby(p);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a(s: &str) -> SocketAddr {
        s.parse().unwrap()
    }
    fn me(id: u64, offgrid: bool) -> Me {
        Me {
            id: NodeId(id),
            offgrid,
            has_addr: true,
            lanes: 4,
            lanes_fabric: 1,
        }
    }
    fn fabric(n: u64, lan: Option<&str>) -> Peer {
        Peer {
            addr: Some(a(&format!("10.55.0.{n}:7400"))),
            voter: true,
            lan: lan.map(a),
        }
    }
    fn offgrid(addr: Option<&str>, lan: Option<&str>) -> Peer {
        Peer {
            addr: addr.map(a),
            voter: false,
            lan: lan.map(a),
        }
    }
    /// raptor (1) and ostrich (2) on the fabric, listed in off-grid
    /// configs at their LAN addresses.
    fn listed() -> HashSet<NodeId> {
        [NodeId(1), NodeId(2)].into()
    }
    fn for_peer(v: &[Action], p: u64) -> Vec<Action> {
        v.iter()
            .filter(|x| {
                let id = match x {
                    Action::Pin(i, _)
                    | Action::Unpin(i)
                    | Action::Lanes(i, _, _)
                    | Action::Standby(i, _)
                    | Action::ClearStandby(i) => *i,
                };
                id == NodeId(p)
            })
            .cloned()
            .collect()
    }

    #[test]
    fn an_offgrid_host_reaches_a_host_moved_onto_the_fabric_at_its_lan_address() {
        // maxq (11) sees kakapo (8) as a voter at a fabric address it cannot
        // reach, with its LAN address recorded.
        let members: BTreeMap<_, _> = [
            (NodeId(1), fabric(22, None)),
            (NodeId(8), fabric(7, Some("172.22.2.7:7400"))),
            (NodeId(11), offgrid(Some("172.22.2.11:7400"), None)),
        ]
        .into();
        let v = plan(&me(11, true), &listed(), &members, &[], &[], &[]);
        assert_eq!(
            for_peer(&v, 8),
            vec![
                Action::Pin(NodeId(8), a("172.22.2.7:7400")),
                // A voter: maxq dials, though its id is higher.
                Action::Lanes(NodeId(8), a("172.22.2.7:7402"), 4),
            ]
        );
        // Listed members are left as configured.
        assert!(for_peer(&v, 1).is_empty());
    }

    #[test]
    fn between_the_two_steps_of_the_move_the_lan_address_still_wins() {
        // SetNodes gave kakapo its fabric address; AddVoterIds not yet.
        let members: BTreeMap<_, _> = [
            (
                NodeId(8),
                offgrid(Some("10.55.0.7:7400"), Some("172.22.2.7:7400")),
            ),
            (NodeId(11), offgrid(Some("172.22.2.11:7400"), None)),
        ]
        .into();
        let v = plan(&me(11, true), &listed(), &members, &[], &[], &[]);
        assert_eq!(
            for_peer(&v, 8),
            vec![
                Action::Pin(NodeId(8), a("172.22.2.7:7400")),
                // Still an off-grid learner: the lower id (8) dials.
                Action::Lanes(NodeId(8), NOWHERE, 0),
            ]
        );
        // From kakapo's side (8 < 11), it dials maxq's LAN address.
        let v = plan(&me(8, true), &listed(), &members, &[], &[], &[]);
        assert_eq!(
            for_peer(&v, 11),
            vec![
                Action::Unpin(NodeId(11)),
                Action::Lanes(NodeId(11), a("172.22.2.11:7402"), 4),
            ]
        );
    }

    #[test]
    fn a_nat_host_dials_everyone_it_can() {
        // aviary-style: no address of its own in membership.
        let members: BTreeMap<_, _> = [
            (NodeId(8), offgrid(Some("172.22.2.7:7400"), None)),
            (NodeId(12), offgrid(None, None)),
        ]
        .into();
        let mut m = me(12, true);
        m.has_addr = false;
        let v = plan(&m, &listed(), &members, &[], &[], &[]);
        assert_eq!(
            for_peer(&v, 8),
            vec![
                Action::Unpin(NodeId(8)),
                Action::Lanes(NodeId(8), a("172.22.2.7:7402"), 4),
            ]
        );
        // And kakapo does not dial a host with no address.
        let v = plan(&me(8, true), &listed(), &members, &[], &[], &[]);
        assert_eq!(for_peer(&v, 12)[1], Action::Lanes(NodeId(12), NOWHERE, 0));
    }

    #[test]
    fn fabric_hosts_keep_a_standby_to_fabric_hosts_only() {
        let members: BTreeMap<_, _> = [
            (NodeId(2), fabric(1, Some("172.22.2.1:7400"))),
            (NodeId(8), fabric(7, Some("172.22.2.7:7400"))),
            (
                NodeId(10),
                offgrid(Some("172.22.2.8:7400"), Some("172.22.2.8:7400")),
            ),
        ]
        .into();
        let v = plan(&me(2, false), &HashSet::new(), &members, &[], &[], &[]);
        assert_eq!(
            for_peer(&v, 8),
            vec![
                Action::Standby(NodeId(8), a("172.22.2.7:7400")),
                Action::Lanes(NodeId(8), a("172.22.2.7:7402"), 1),
            ]
        );
        // Off-grid (moved back, its record kept): no standby, no lanes.
        assert_eq!(
            for_peer(&v, 10),
            vec![
                Action::ClearStandby(NodeId(10)),
                Action::Lanes(NodeId(10), NOWHERE, 0),
            ]
        );
        // The higher id keeps the standby but leaves the dialling to the lower.
        let v = plan(&me(8, false), &HashSet::new(), &members, &[], &[], &[]);
        assert_eq!(
            for_peer(&v, 2),
            vec![
                Action::Standby(NodeId(2), a("172.22.2.1:7400")),
                Action::Lanes(NodeId(2), NOWHERE, 0),
            ]
        );
    }

    #[test]
    fn a_host_that_left_is_let_go_but_not_while_membership_is_unknown() {
        let members: BTreeMap<_, _> = [(NodeId(1), fabric(22, None))].into();
        // 9 left; 2 is in node.toml and stays.
        let v = plan(
            &me(11, true),
            &listed(),
            &members,
            &[NodeId(2), NodeId(9)],
            &[NodeId(1), NodeId(9)],
            &[],
        );
        assert_eq!(
            for_peer(&v, 9),
            vec![
                Action::Lanes(NodeId(9), NOWHERE, 0),
                Action::Unpin(NodeId(9)),
                Action::ClearStandby(NodeId(9)),
            ]
        );
        assert!(for_peer(&v, 2).is_empty());
        assert!(
            plan(
                &me(11, true),
                &listed(),
                &BTreeMap::new(),
                &[NodeId(9)],
                &[NodeId(9)],
                &[]
            )
            .is_empty()
        );
    }

    #[test]
    fn the_record_removed_unpins() {
        let members: BTreeMap<_, _> = [(NodeId(8), fabric(7, None))].into();
        let v = plan(&me(11, true), &listed(), &members, &[], &[NodeId(8)], &[]);
        assert_eq!(for_peer(&v, 8)[0], Action::Unpin(NodeId(8)));
    }
}
