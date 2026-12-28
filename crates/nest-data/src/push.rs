//! Push loads (ADR-063), the sparknestd side.
//!
//! Three roles, any of which a host may play in one group:
//! - **hub**: the coordinator's host. Takes the plan on the engine's
//!   socket, resolves and checks it, gives each file to one copy, tells
//!   every rank host which sources to expect and every source its files,
//!   then reports progress and the end.
//! - **source**: a host whose store holds assigned files. Reads each file
//!   once, in offset order, packs every run into the destination rank's
//!   open slot, and sends a slot whenever it fills and a credit allows,
//!   setting a few aside meanwhile so one rank without credit does not
//!   stop the others.
//! - **rank host**: where a rank's engine joined with its ring. Hands out a
//!   credit per free ring slot to the sources owing it, the budget's to
//!   those with data for it soon (ADR-085);
//!   writes each arriving slot into the ring slot its credit named, checks
//!   it, and tells the engine.
//!
//! Slots travel between hosts as `PushMsg::Slot` over the control RPC (a
//! direct call on the same host). RDMA writes straight into the ring
//! replace that where both ends have a fabric link.

use crate::push_buffers::{Buffers, SlotMem};
use crate::vfs::{PushRead, Vfs};
use futures::FutureExt;
use futures::future::BoxFuture;
use nest_fabric::push::PushWriteError;
use nest_push::client::Conn;
use nest_push::plan::{Entry, FileEntries, Pattern, Plan, RunWalk};
use nest_push::proto::{Event, Forecast, Missing, RankSpec, Request, StreamForecast};
use nest_push::slot;
use nest_types::{FileId, Generation, NestError, NestResult, NodeId, StoreId};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// Bytes read from a file at once.
const READ_CHUNK: u64 = 16 << 20;
/// Reads a source keeps in flight ahead of packing (`READ_CHUNK` each), so
/// also the read buffers it holds, at most (ADR-119).
const READ_AHEAD: usize = 8;
/// Gaps between a file's runs shorter than this are read through.
const GAP: u64 = 1 << 20;
/// A group, or a source waiting for a credit, with no progress this long
/// fails.
const STALL: Duration = Duration::from_secs(30);
/// A group quiet this long when its coordinator leaves gets the stall's
/// cause in its reason.
const STALL_NOTE: Duration = Duration::from_secs(5);
/// How often the hub logs a moving load's progress.
const PROGRESS_LOG: Duration = Duration::from_secs(30);
/// How long `Start` waits for every rank to join.
const JOIN_WAIT: Duration = Duration::from_secs(60);

/// How long planning may take: resolving the files and asking their holders
/// (`PING` and `PING_AGAIN` included), and again, once every rank joined,
/// ordering them. With `JOIN_WAIT` that bounds all there is before the
/// streaming, where `STALL` takes over (ADR-101).
const PLAN_WAIT: Duration = Duration::from_secs(60);

/// How often the coordinator hears that its `Start` is being worked on:
/// an engine gives up on a socket that stays silent (CuteAFD after 30 s).
const STARTING: Duration = Duration::from_secs(5);
/// RPC deadline between hosts.
const RPC: Duration = Duration::from_secs(30);
const DECODE_REFUSAL: &str = "remote error: encoding error: Serde Deserialization Error";
/// How long a holder has to answer the hub before it counts as off; and
/// again, when a file has no other (`Vfs::answering`, ADR-101). Generous:
/// a loaded host may take seconds, and a wait costs less than a load
/// refused, or read from a slower copy, for nothing.
const PING: Duration = Duration::from_secs(10);
const PING_AGAIN: Duration = Duration::from_secs(20);
/// Rank hosts report delivered bytes to the hub this often (bytes).
const REPORT_EVERY: u64 = 256 << 20;
/// Full slots a source sets aside while their rank has no credit, packing
/// on for its other ranks meanwhile: one rank slow to grant no longer
/// stops a source's every rank (ADR-085).
const PARK: usize = 32;
/// How far ahead of its packing (bytes of reads) a source tells rank
/// hosts whether it has data for their ranks: their grants are there by
/// the time its slots fill, and go to no source that has nothing to fill.
const WANT_AHEAD: u64 = 4 * READ_CHUNK;
/// Grants of a rank a source keeps while it has no data for it soon: its
/// next slot for that rank goes at once.
const KEEP: usize = 1;

/// Between sparknestds, on `service::PUSH`. Append-only.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum PushMsg {
    /// Hub → rank host: rank `rank` of `group` will join here.
    Expect {
        group: u64,
        token: u64,
        hub: NodeId,
        rank: u32,
        arena: u64,
    },
    /// Rank host → hub: the rank joined; its ring's slots are this big.
    Joined {
        group: u64,
        rank: u32,
        slot_bytes: u32,
    },
    /// Hub → rank host: the sources that will send this rank slots.
    Sources {
        group: u64,
        rank: u32,
        sources: Vec<Src>,
    },
    /// Hub → source host: stream these files from store `source.store`.
    Stream {
        group: u64,
        hub: NodeId,
        source: Src,
        patterns: Vec<Pattern>,
        files: Vec<SourceFile>,
        /// Per rank: its host and slot size.
        ranks: Vec<(NodeId, u32)>,
    },
    /// Rank host → source host: these ring slots of `rank` may be filled
    /// by the stream reading `store`, each by RDMA into its target when it
    /// has one, else by `Slot`.
    Credit {
        group: u64,
        store: StoreId,
        rank: u32,
        grants: Vec<Grant>,
    },
    /// Source → rank host: a packed slot (`slot_bytes` long) for ring slot
    /// `slot` of `rank`.
    Slot {
        group: u64,
        rank: u32,
        source: Src,
        slot: u32,
        /// The grant this fills (`Grant::seq`).
        seq: u64,
        #[serde(with = "serde_bytes")]
        bytes: Vec<u8>,
    },
    /// Source → hub: finished. `slots` sent per rank; files it could not
    /// read, by plan index.
    SourceDone {
        group: u64,
        source: Src,
        slots: Vec<u64>,
        failed: Vec<(u32, String)>,
    },
    /// Rank host → hub: payload bytes delivered so far (progress), and
    /// whether that rank has everything.
    Delivered {
        group: u64,
        rank: u32,
        bytes: u64,
        complete: bool,
    },
    /// Source → hub, every `push_record::TICK` and once at the end: payload
    /// bytes sent to each rank so far, and slots by RDMA and by RPC (for the
    /// load's record).
    Sent {
        group: u64,
        source: Src,
        bytes: Vec<u64>,
        rdma: u64,
        /// By a fallback: a TCP lane or the control connection.
        rpc: u64,
        /// To a rank on this host: no network.
        local: u64,
    },
    /// Hub → rank host: everything for `rank` is `slots` slots in all.
    RankDone { group: u64, rank: u32, slots: u64 },
    /// Any → any: the group ended (cancelled or failed).
    End { group: u64, reason: String },
    /// Rank host → hub, every few seconds while a rank is live: its ring
    /// (free slots, granted ones, slots filled and released) and when the
    /// engine last released a slot, so a stall names its cause.
    RankState {
        group: u64,
        rank: u32,
        ring: RingState,
    },
    /// Hub → rank host: `source` finished, having sent `rank` `slots` slots
    /// in all. Its grants come back once that many have landed: its last
    /// RDMA writes may land after this arrives.
    Owed {
        group: u64,
        rank: u32,
        source: Src,
        slots: u64,
    },
    /// Source → rank host: whether `source` has data for `rank` within its
    /// next `WANT_AHEAD` of reads (only sources that do get the budget's
    /// grants; one never heard from does), with grants it hands back
    /// unused, as (slot, seq). `seq` orders one source's messages.
    Want {
        group: u64,
        rank: u32,
        source: Src,
        seq: u64,
        want: bool,
        returned: Vec<(u32, u64)>,
    },
    /// Hub -> rank host: actual aggregate delivery advanced. Old hosts reject
    /// this appended variant without closing the RPC connection.
    GroupProgress { group: u64, done: u64, total: u64 },
    /// Source → hub, with every `Sent`: where the stream's one task has
    /// spent its time so far, in microseconds (for the load's record). An
    /// older hub refuses this appended variant; the source does not mind.
    Times {
        group: u64,
        source: Src,
        times: crate::push_record::SourceTimes,
    },
}

/// A rank's ring as its host sees it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RingState {
    pub slots: u32,
    pub free: u32,
    pub granted: u32,
    pub filled: u64,
    pub released: u64,
    /// Milliseconds after the rank joined that the engine last released a
    /// slot; `None` before its first.
    pub last_release_ms: Option<u64>,
    /// Milliseconds after the rank joined, as of this report.
    pub at_ms: u64,
}

/// A source stream (ADR-063: one per store): the store it reads, and the
/// host that reads it: the store's own host, or for an archive one of its
/// gateways, where it runs beside that host's own stream as another disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub(crate) struct Src {
    pub store: StoreId,
    pub host: NodeId,
}

impl Src {
    /// A host's own store.
    fn host(n: NodeId) -> Src {
        Src {
            store: n.live_store(),
            host: n,
        }
    }
}

/// One ring slot a source may fill.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Grant {
    slot: u32,
    /// Which grant of the rank this is: a ring slot is granted again once
    /// filled, so a late duplicate of an earlier fill is told apart.
    seq: u64,
    /// Where to RDMA-write it (the ring is registered with the rank
    /// host's fabric).
    target: Option<nest_fabric::push::PushTarget>,
}

/// A file a source streams, with the entries that read it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct SourceFile {
    pub index: u32,
    pub file: FileId,
    pub generation: Generation,
    pub entries: Vec<Entry>,
}

fn invalid(m: impl Into<String>) -> NestError {
    NestError::Invalid(m.into())
}

// ------------------------------------------------------------------ state

/// What an engine's socket is told; its writer thread sends these in order.
type EngineTx = tokio::sync::mpsc::UnboundedSender<Event>;

/// A group as the hub holds it.
struct HubGroup {
    ranks: Vec<RankSpec>,
    rank_hosts: Vec<NodeId>,
    files: Vec<String>,
    patterns: Vec<Pattern>,
    entries: Vec<Entry>,
    engine: EngineTx,
    /// Rank → its ring's slot size, once joined.
    joined: HashMap<u32, u32>,
    joined_notify: Arc<tokio::sync::Notify>,
    /// Sources still streaming, and every source used.
    streaming: Vec<Src>,
    sources: Vec<Src>,
    /// Slots per rank, summed over the sources that finished.
    slots: Vec<u64>,
    failed: Vec<(u32, String)>,
    total: u64,
    delivered: Vec<u64>,
    complete: Vec<bool>,
    progress_at: tokio::time::Instant,
    started: bool,
    /// Its sources are told to stream: from here on it can stall.
    streams: bool,
    /// When streaming started, and each source's last report (bytes per
    /// rank) for the record.
    t0: tokio::time::Instant,
    last_sent: HashMap<Src, Vec<u64>>,
    /// Each rank's ring as its host last reported it.
    rings: HashMap<u32, RingState>,
    /// The sources still owing each rank slots.
    owing: Vec<Vec<Src>>,
    /// Hosts whose pre-fanout decoder rejected GroupProgress for this load.
    no_progress: std::collections::HashSet<NodeId>,
    /// Hosts sent GroupProgress at least once (logged on the first).
    told_progress: std::collections::HashSet<NodeId>,
    /// When the hub last logged this load's progress.
    logged_at: tokio::time::Instant,
}

impl HubGroup {
    /// Why a started group has stopped moving, from its ranks' rings. With
    /// no slot free, a ring waits either on its engine (slots filled and
    /// not released) or on sources (slots granted and not filled).
    fn stall_reason(&self) -> Option<String> {
        let mut why: Vec<String> = Vec::new();
        for (rank, ring) in &self.rings {
            if ring.slots == 0 || ring.free > 0 {
                continue;
            }
            let host = self
                .ranks
                .get(*rank as usize)
                .map_or("?", |r| r.host.as_str());
            let held = ring.slots.saturating_sub(ring.granted);
            why.push(if held > 0 {
                let last = ring
                    .last_release_ms
                    .map_or("never released a slot".to_string(), |t| {
                        format!("last release {:.1} s after joining", t as f64 / 1000.0)
                    });
                format!(
                    "rank {rank} ({host}) stopped releasing ({held} of {} slots filled and held, {last}; {} filled, {} released)",
                    ring.slots, ring.filled, ring.released
                )
            } else {
                format!(
                    "rank {rank} ({host}) waits on sources (all {} slots granted, none filled; {} filled, {} released)",
                    ring.slots, ring.filled, ring.released
                )
            });
        }
        why.sort();
        (!why.is_empty()).then(|| why.join("; "))
    }
}

/// A rank this host receives for.
struct RankSlot {
    hub: NodeId,
    token: u64,
    arena: u64,
    ring: Option<Arc<Ring>>,
    engine: Option<EngineTx>,
    filled: u64,
    expected: Option<u64>,
    bytes: u64,
    reported: u64,
    /// Ring slots no credit names.
    free: Vec<u32>,
    /// Ring slots granted and not yet filled: to which source, which grant.
    granted: HashMap<u32, (Src, u64)>,
    /// Those of `granted` given as a source's floor, outside the host's
    /// budget (`push-grant-floor`).
    floor: std::collections::HashSet<u32>,
    /// The floor and the host's incast budget, read once at Join: fixed
    /// for the group (a setting changed mid-load applies to the next).
    floor_n: usize,
    budget: u64,
    /// The next grant's `seq`.
    next_seq: u64,
    /// The ring registered with this host's fabric (RDMA delivery).
    rdma: Option<Arc<nest_fabric::push::PushRing>>,
    /// Sources owing this rank slots.
    sources: Vec<Src>,
    /// What each source last said of its demand (`Want`), with its seq.
    wants: HashMap<Src, (u64, bool)>,
    /// Slots landed from each source.
    landed_from: HashMap<Src, u64>,
    /// Finished sources (no longer in `sources`): how many slots each sent
    /// this rank in all. Their grants come back as their count is reached.
    owed: HashMap<Src, u64>,
    next: usize,
    done_sent: bool,
    /// Highest aggregate byte count forwarded to this rank's engine.
    group_progress: u64,
    /// When the rank joined, its releases and when the last came.
    joined_at: Option<tokio::time::Instant>,
    released: u64,
    last_release: Option<tokio::time::Instant>,
}

impl RankSlot {
    /// Forward the group's progress to the engine; whether it was taken
    /// (from this rank's hub, newer, before Done).
    fn progress(&mut self, hub: NodeId, done: u64, total: u64) -> bool {
        if self.hub == hub && !self.done_sent && done > self.group_progress {
            self.group_progress = done;
            if let Some(engine) = &self.engine {
                let _ = engine.send(Event::Progress { done, total });
            }
            true
        } else {
            false
        }
    }

    /// Granted ring slots that may come back: those held by a finished
    /// source whose every slot for this rank has landed. Until then a
    /// slot stays granted, so it is neither re-granted nor taken for
    /// another source's fill while that source's landing is on its way
    /// (its bytes are in the ring already). A source dropped before the
    /// hub's count arrives (two finishing at once) keeps its grants.
    fn reclaimable(&self) -> Vec<u32> {
        self.granted
            .iter()
            .filter(|(_, (s, _))| {
                !self.sources.contains(s)
                    && self
                        .owed
                        .get(s)
                        .is_some_and(|n| self.landed_from.get(s).copied().unwrap_or(0) >= *n)
            })
            .map(|(slot, _)| *slot)
            .collect()
    }

    /// Sources owing this rank with data for it soon, or that never said:
    /// the budget's grants go to these only.
    fn wanting(&self) -> Vec<Src> {
        self.sources
            .iter()
            .copied()
            .filter(|s| self.wants.get(s).is_none_or(|w| w.1))
            .collect()
    }

    /// Grants `source` handed back unused (slot, seq): free again, those
    /// still its own. How many took from the budget.
    fn give_back(&mut self, source: Src, returned: &[(u32, u64)]) -> u64 {
        let mut budgeted = 0;
        for &(slot, seq) in returned {
            if self.granted.get(&slot) != Some(&(source, seq)) {
                continue;
            }
            self.granted.remove(&slot);
            if !self.floor.remove(&slot) {
                budgeted += 1;
            }
            self.free.push(slot);
        }
        budgeted
    }

    fn ring_state(&self) -> RingState {
        let since = |t: tokio::time::Instant| {
            self.joined_at
                .map_or(0, |j| t.saturating_duration_since(j).as_millis() as u64)
        };
        RingState {
            slots: self.ring.as_ref().map_or(0, |r| r.slots),
            free: self.free.len() as u32,
            granted: self.granted.len() as u32,
            filled: self.filled,
            released: self.released,
            last_release_ms: self.last_release.map(since),
            at_ms: since(tokio::time::Instant::now()),
        }
    }
}

/// A source stream's grants per rank, and its wake-up.
struct SourceState {
    credits: Vec<VecDeque<Grant>>,
    notify: Arc<tokio::sync::Notify>,
    cancelled: Option<String>,
    /// This stream, and each rank's host.
    src: Src,
    rank_hosts: Vec<NodeId>,
    /// Per rank: whether its host was last told this stream has data for it.
    wants: Vec<bool>,
    /// Per rank: its host refused `Want` (an older sparknestd): not told
    /// again; it grants as before.
    legacy: Vec<bool>,
    want_seq: u64,
}

fn refused_demand(error: &NestError) -> bool {
    matches!(error, NestError::Unavailable(msg) if msg == DECODE_REFUSAL)
}

/// A demand-only update is idempotent by sequence number. Retry once
/// within the original RPC deadline, never when handing slots back.
async fn deliver_want<F: Future<Output = NestResult<()>>>(
    msg: PushMsg,
    mut send: impl FnMut(PushMsg) -> F,
) -> NestResult<()> {
    let retry =
        matches!(&msg, PushMsg::Want { returned, .. } if returned.is_empty()).then(|| msg.clone());
    let deadline = tokio::time::Instant::now() + RPC;
    match send(msg).await {
        Err(e) if !refused_demand(&e) && tokio::time::Instant::now() < deadline => {
            let Some(msg) = retry else { return Err(e) };
            tokio::time::timeout_at(deadline, send(msg))
                .await
                .unwrap_or(Err(e))
        }
        result => result,
    }
}

impl SourceState {
    /// Only a decoder refusal proves the rank never applied the handback.
    /// Otherwise the slots may already belong to a different writer. Stop
    /// the stream and wake drain even if no further credit will arrive.
    fn want_failed(&mut self, rank: usize, back: Vec<Grant>, error: &NestError) {
        if refused_demand(error) {
            self.legacy[rank] = true;
            self.wants[rank] = true;
            for grant in back.into_iter().rev() {
                self.credits[rank].push_front(grant);
            }
        } else {
            self.cancelled.get_or_insert_with(|| {
                format!(
                    "push demand to node {} failed: {error}",
                    self.rank_hosts[rank].0
                )
            });
        }
        self.notify.notify_waiters();
    }

    /// A rank's grants beyond `KEEP`, taken to hand back.
    fn spare(&mut self, rank: usize) -> Vec<Grant> {
        let c = &mut self.credits[rank];
        c.drain(KEEP.min(c.len())..).collect()
    }
}

/// The engine's ring, mapped into this process: `slots` of `slot_bytes`.
struct Ring {
    map: Arc<nest_fabric::verbs::SharedMap>,
    slots: u32,
    slot_bytes: u32,
}

impl Ring {
    fn map(fd: std::os::fd::OwnedFd, slots: u32, slot_bytes: u32) -> NestResult<Ring> {
        let len = (slots as usize)
            .checked_mul(slot_bytes as usize)
            .filter(|l| *l > 0 && slot_bytes as usize > slot::FOOTER + slot::FRAG)
            .ok_or_else(|| invalid("bad ring geometry"))?;
        let map = nest_fabric::verbs::SharedMap::map(fd, len)
            .map_err(|e| invalid(format!("mapping the ring: {e}")))?;
        Ok(Ring {
            map: Arc::new(map),
            slots,
            slot_bytes,
        })
    }

    /// Copy a received slot into ring slot `i`, which this host owns: a
    /// credit named it and it is not handed to the engine until checked.
    fn write_slot(&self, i: u32, bytes: &[u8]) -> NestResult<()> {
        if i >= self.slots || bytes.len() != self.slot_bytes as usize {
            return Err(invalid("slot does not fit the ring"));
        }
        self.map
            .write_owned(i as usize * self.slot_bytes as usize, bytes);
        Ok(())
    }

    /// Ring slot `i`, owned as for `write_slot`.
    fn slot(&self, i: u32) -> &[u8] {
        self.map.read_owned(
            i as usize * self.slot_bytes as usize,
            self.slot_bytes as usize,
        )
    }
}

impl State {
    /// Start can deliver slots before the hub's Joined RPC returns. Queue
    /// the handshake first, then drain and switch senders under the same
    /// lock used by every rank event producer (including End).
    fn finish_join(
        state: &Mutex<Self>,
        key: (u64, u32),
        token: u64,
        mut pending: tokio::sync::mpsc::UnboundedReceiver<Event>,
        engine: EngineTx,
        reply: NestResult<()>,
    ) -> NestResult<()> {
        let mut st = state.lock();
        let rank = st.ranks.get_mut(&key).filter(|r| r.token == token);
        if let Err(e) = reply {
            if rank.is_some() {
                let removed = st.remove_rank(key.0, key.1);
                drop(st); // Unregister the ring outside the lock.
                drop(removed);
            }
            return Err(e);
        }
        let _ = engine.send(Event::Joined);
        while let Ok(event) = pending.try_recv() {
            let _ = engine.send(event);
        }
        if let Some(r) = rank {
            r.engine = Some(engine);
        }
        Ok(())
    }

    /// Return a departing rank's outstanding grants to the budget.
    fn release_grants(&mut self, r: &RankSlot) {
        let b = r.ring.as_ref().map_or(0, |x| x.slot_bytes as u64);
        let budgeted = r.granted.len() - r.floor.len();
        self.granted_bytes = self.granted_bytes.saturating_sub(b * budgeted as u64);
    }

    /// Take a rank out, with its grants and their tokens.
    fn remove_rank(&mut self, group: u64, rank: u32) -> Option<RankSlot> {
        let r = self.ranks.remove(&(group, rank))?;
        self.release_grants(&r);
        self.tokens
            .retain(|_, g| (g.group, g.rank) != (group, rank));
        Some(r)
    }
}

/// One grant of one rank here. A ring slot is granted again and again, so
/// the slot alone does not say whose bytes arrived.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct GrantId {
    group: u64,
    rank: u32,
    slot: u32,
    seq: u64,
}

fn not_planned() -> NestError {
    NestError::Unavailable("the load was not planned in time".into())
}

/// Stops `Push::keep_waiting` when dropped.
struct KeepWaiting(tokio::task::JoinHandle<()>);

impl Drop for KeepWaiting {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// How a filled slot reaches its rank host.
enum Arrival<'a> {
    /// The source's NIC wrote it; the landing brings the grant's token.
    Rdma(u32),
    /// Its bytes, still to be written into the ring.
    Rpc(GrantId, Src, &'a [u8]),
}

#[derive(Default)]
struct State {
    hub: HashMap<u64, HubGroup>,
    ranks: HashMap<(u64, u32), RankSlot>,
    /// Streams on this host, by group and the store each reads.
    sources: HashMap<(u64, StoreId), SourceState>,
    /// Credits that came before their stream's `Stream` (rank hosts start
    /// granting as soon as they learn their sources): (group, store, rank).
    early: HashMap<(u64, StoreId, u32), Vec<Grant>>,
    /// Loads this host was the hub of, for status (`push_record`).
    history: crate::push_record::History,
    /// Which grant each RDMA landing token names: every grant with a target
    /// has a token of its own (ADR-100). Kept until its write lands or its
    /// rank leaves, so a token whose grant is over names nothing current.
    tokens: HashMap<u32, GrantId>,
    next_token: u32,
    /// Bytes granted to sources and not yet landed, over every rank on this
    /// host: kept within the incast budget, as reads are (ADR-032). Six
    /// sources writing a whole ring at once overran the switch's buffers
    /// (RC retries exhausted, lanes dropped).
    granted_bytes: u64,
}

/// What this host's push service has done, for status and tests.
#[derive(Clone, Copy, Debug, Default)]
pub struct PushStats {
    /// Slots this host sent by RDMA and by RPC (as a source).
    pub rdma_slots: u64,
    pub rpc_slots: u64,
}

/// The push service of one host.
pub struct Push {
    vfs: std::sync::Weak<Vfs>,
    state: Mutex<State>,
    next_group: AtomicU64,
    /// The fabric's landing sink (it holds a Weak).
    landings: std::sync::OnceLock<Arc<dyn nest_fabric::push::PushSink>>,
    rdma_slots: AtomicU64,
    rpc_slots: AtomicU64,
    /// Tests: imitate old sources that resent landed writes by RPC.
    lose_acks: AtomicU64,
    fail_lane: AtomicBool,
    reject_posts: AtomicBool,
    /// Tests: hold each RDMA landing this many milliseconds before it is
    /// handed on, as when the completion thread falls behind.
    landing_delay_ms: AtomicU64,
    /// Tests: this hub takes a source's `Times` only after this long.
    times_delay_ms: AtomicU64,
    /// Tests: how long resolving and ordering a plan take longer, and what
    /// `PLAN_WAIT` is instead.
    slow_plans: Mutex<Option<SlowPlans>>,
    /// Bytes this host's sources hold in reused buffers now (ADR-119).
    buffered: Arc<AtomicU64>,
}

/// See `Push::slow_plans`.
#[derive(Clone, Copy, Debug)]
pub struct SlowPlans {
    pub resolve: Duration,
    pub reorder: Duration,
    pub limit: Duration,
}

/// A file resolved at start: its current sealed generation, pinned for the
/// group (a later write makes its source fail it as stale).
struct Resolved {
    file: FileId,
    generation: Generation,
    size: u64,
    /// Every live copy, and how far it is (`Vfs::push_holders`).
    copies: Vec<(Src, u8)>,
    /// The copies to read it from: of those whose host answers, the ones of
    /// the nearest kind (fabric hosts, else archives, else off-grid hosts;
    /// ADR-063, ADR-101). Empty until `reachable` ran.
    holders: Vec<Src>,
}

impl Resolved {
    /// Keep as sources the nearest copies among hosts in `up`; whether
    /// there is one.
    fn reachable(&mut self, up: &std::collections::HashSet<NodeId>) -> bool {
        let live = || self.copies.iter().filter(|(s, _)| up.contains(&s.host));
        let nearest = live().map(|c| c.1).min();
        // Count each archive disk once, at its first answering gateway.
        let mut stores = std::collections::HashSet::new();
        self.holders = live()
            .filter(|c| Some(c.1) == nearest && stores.insert(c.0.store))
            .map(|c| c.0)
            .collect();
        !self.holders.is_empty()
    }
}

/// Give each file to one holder so the holders finish together: largest
/// files first, each to the holder whose share would be done soonest at its
/// measured disk read rate (`rates`, bytes/s; a holder with no rate counts at
/// the median, and with no rates at all every holder counts the same, which
/// balances bytes). A host's rate is its own store's; an archive has none.
/// This host's own copies win ties (ADR-066).
fn assign(files: &[Resolved], me: NodeId, rates: &HashMap<StoreId, u64>) -> Vec<Src> {
    let mut known: Vec<u64> = rates.values().copied().filter(|b| *b > 0).collect();
    known.sort_unstable();
    let median = known.get(known.len() / 2).copied().unwrap_or(1);
    // Each of a host's disks streams at its own rate (ADR-073).
    let rate = |s: &Src| {
        rates
            .get(&s.store)
            .copied()
            .filter(|b| *b > 0)
            .unwrap_or(median) as f64
    };
    let mut order: Vec<usize> = (0..files.len()).collect();
    order.sort_by_key(|i| std::cmp::Reverse(files[*i].size));
    let mut load: HashMap<Src, u64> = HashMap::new();
    let mut out = vec![Src::host(me); files.len()];
    for i in order {
        let f = &files[i];
        let done = |s: &Src| (load.get(s).copied().unwrap_or(0) + f.size) as f64 / rate(s);
        let pick = *f
            .holders
            .iter()
            .min_by(|a, b| {
                done(a)
                    .total_cmp(&done(b))
                    .then((a.host != me).cmp(&(b.host != me)))
            })
            .expect("resolved files have holders");
        *load.entry(pick).or_default() += f.size;
        out[i] = pick;
    }
    out
}

/// The order each source streams its files in (ADR-083), given each
/// source's files in plan order (`by_source`, indices into the plan's
/// files), what each file sends each rank (`frb[file * ranks + rank]`),
/// each file's size, each source's disk read rate and the lookahead.
///
/// A simulation of the load at disk speed: the source whose clock is
/// earliest picks next. It looks for the rank furthest behind its planned
/// share (received / planned, smallest first) that one of its next
/// `lookahead` files feeds, and takes from those the file carrying the
/// most of its bytes to that rank; its clock moves on by the file's size
/// at its rate (a file sent to every rank is still read once). A
/// lookahead of 0 or 1 leaves plan order.
///
/// Cost: one pick per file, each `ranks · log ranks + lookahead · ranks`,
/// with no allocation per pick (a 3,000-file, 8-source, 8-rank plan at
/// the largest lookahead orders in 2 ms; the default 0 does nothing).
fn reorder(
    by_source: &mut [Vec<usize>],
    frb: &[u64],
    ranks: usize,
    sizes: &[u64],
    rates: &[f64],
    lookahead: usize,
) {
    if lookahead <= 1 || ranks == 0 {
        return;
    }
    let mut planned = vec![0u64; ranks];
    for fs in by_source.iter() {
        for &f in fs {
            for (r, p) in planned.iter_mut().enumerate() {
                *p += frb[f * ranks + r];
            }
        }
    }
    let mut got = vec![0u64; ranks];
    let mut clock = vec![0f64; by_source.len()];
    let mut left: Vec<VecDeque<usize>> = by_source
        .iter_mut()
        .map(|fs| std::mem::take(fs).into())
        .collect();
    let mut behind: Vec<usize> = (0..ranks).collect();
    // The earliest source with files left picks next.
    while let Some(s) = (0..left.len())
        .filter(|s| !left[*s].is_empty())
        .min_by(|a, b| clock[*a].total_cmp(&clock[*b]))
    {
        let window = left[s].len().min(lookahead);
        // Ranks furthest behind first (0/0 is never behind: done).
        let share = |r: usize| {
            if planned[r] == 0 {
                f64::INFINITY
            } else {
                got[r] as f64 / planned[r] as f64
            }
        };
        behind.sort_by(|a, b| share(*a).total_cmp(&share(*b)));
        let mut pick = 0;
        for &r in &behind {
            let best = (0..window)
                .map(|k| (k, frb[left[s][k] * ranks + r]))
                .max_by_key(|(k, b)| (*b, std::cmp::Reverse(*k)));
            if let Some((k, b)) = best
                && b > 0
            {
                pick = k;
                break;
            }
        }
        let f = left[s].remove(pick).expect("picked within the window");
        for (r, g) in got.iter_mut().enumerate() {
            *g += frb[f * ranks + r];
        }
        clock[s] += sizes[f] as f64 / rates[s].max(1.0);
        by_source[s].push(f);
    }
}

impl Push {
    pub fn new(vfs: &Arc<Vfs>) -> Arc<Push> {
        let p = Arc::new(Push {
            vfs: Arc::downgrade(vfs),
            state: Mutex::new(State::default()),
            // Below 2^53, so ids stay exact as JSON numbers in the web UI;
            // random high bits keep hubs' ids apart.
            next_group: AtomicU64::new((rand::random::<u64>() >> 28) << 16),
            landings: std::sync::OnceLock::new(),
            rdma_slots: AtomicU64::new(0),
            rpc_slots: AtomicU64::new(0),
            lose_acks: AtomicU64::new(0),
            fail_lane: AtomicBool::new(false),
            reject_posts: AtomicBool::new(false),
            landing_delay_ms: AtomicU64::new(0),
            times_delay_ms: AtomicU64::new(0),
            slow_plans: Default::default(),
            buffered: Default::default(),
        });
        vfs.rpc().register(
            nest_rpc::service::PUSH,
            Arc::new(PushService(Arc::downgrade(&p))),
        );
        // Slots that cannot go by RDMA travel on TCP lanes, off the control
        // connection (ADR-067).
        if let Some(l) = vfs.lanes() {
            let sink: Arc<dyn nest_fabric::tcp::MessageSink> =
                Arc::new(PushService(Arc::downgrade(&p)));
            l.set_message_sink(nest_rpc::service::PUSH, Arc::downgrade(&sink));
            // The lanes hold a Weak; this keeps the sink alive with the
            // process (one per host).
            std::mem::forget(sink);
        }
        let w = Arc::downgrade(&p);
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    let Some(p) = w.upgrade() else { return };
                    p.sweep();
                }
            });
        }
        p
    }

    /// Tests: treat the next `n` RDMA slot writes from this host as failed
    /// although they landed (each is then sent again by RPC).
    pub fn lose_rdma_acks(&self, n: u64) {
        self.lose_acks.store(n, Ordering::Relaxed);
    }

    /// Tests without hardware: outstanding writes flush with errors.
    pub fn fail_push_lane(&self) {
        self.fail_lane.store(true, Ordering::Relaxed);
    }

    /// Tests without hardware: the NIC rejected the post.
    pub fn reject_push_posts(&self) {
        self.reject_posts.store(true, Ordering::Relaxed);
    }

    /// Tests: plan slowly, under another limit.
    pub fn slow_plans(&self, s: Option<SlowPlans>) {
        *self.slow_plans.lock() = s;
    }

    /// Run a blocking step of planning, for at most until `by`. A step that
    /// is late goes on by itself and nobody waits for it: it only reads.
    async fn plan_step<T: Send + 'static>(
        &self,
        by: tokio::time::Instant,
        slower: Option<Duration>,
        step: impl FnOnce() -> T + Send + 'static,
    ) -> NestResult<T> {
        let task = tokio::task::spawn_blocking(move || {
            if let Some(d) = slower {
                std::thread::sleep(d);
            }
            step()
        });
        tokio::time::timeout_at(by, task)
            .await
            .map_err(|_| not_planned())?
            .map_err(|e| NestError::Io(e.to_string()))
    }

    /// Tests: hand each RDMA landing on only after `d`.
    pub fn delay_landings(&self, d: Duration) {
        self.landing_delay_ms
            .store(d.as_millis() as u64, Ordering::Relaxed);
    }

    /// Bytes this host's push sources hold in reused buffers now.
    pub fn buffer_bytes(&self) -> u64 {
        self.buffered.load(Ordering::Relaxed)
    }

    pub fn stats(&self) -> PushStats {
        PushStats {
            rdma_slots: self.rdma_slots.load(Ordering::Relaxed),
            rpc_slots: self.rpc_slots.load(Ordering::Relaxed),
        }
    }

    fn landings(self: &Arc<Self>) -> std::sync::Weak<dyn nest_fabric::push::PushSink> {
        let s = self.landings.get_or_init(|| {
            Arc::new(Landings(
                Arc::downgrade(self),
                tokio::runtime::Handle::current(),
            ))
        });
        Arc::downgrade(s)
    }

    fn vfs(&self) -> NestResult<Arc<Vfs>> {
        self.vfs
            .upgrade()
            .ok_or_else(|| NestError::Unavailable("shutting down".into()))
    }

    fn me(&self) -> NestResult<NodeId> {
        Ok(self.vfs()?.me())
    }

    /// Groups this host takes part in, for status: (group, role).
    pub fn groups(&self) -> Vec<(u64, &'static str)> {
        let st = self.state.lock();
        let mut v: Vec<(u64, &'static str)> = st.hub.keys().map(|g| (*g, "hub")).collect();
        v.extend(st.sources.keys().map(|(g, _)| (*g, "source")));
        v.extend(st.ranks.keys().map(|(g, _)| (*g, "rank")));
        v.sort_unstable();
        v.dedup();
        v
    }

    // ----------------------------------------------------------- transport

    /// Deliver `m` to `to`: a direct call when it is this host.
    fn send(self: &Arc<Self>, to: NodeId, m: PushMsg) -> BoxFuture<'static, NestResult<()>> {
        let me = self.clone();
        async move {
            let here = me.me()?;
            if to == here {
                return me.on_msg(here, m).await;
            }
            let v = me.vfs()?;
            let r: Result<Result<(), String>, _> =
                nest_rpc::typed::call(v.rpc(), to, nest_rpc::service::PUSH, &m, RPC).await;
            match r {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(NestError::Unavailable(e)),
                Err(e) => Err(NestError::Unavailable(e.to_string())),
            }
        }
        .boxed()
    }

    /// Deliver a slot (bulk): on a TCP lane that takes messages, else
    /// on the control connection. A lane send that fails before reaching
    /// the peer falls back; one with an unknown outcome is safe to send
    /// again (a duplicate fill is dropped by its grant's `seq`).
    async fn send_bulk(self: &Arc<Self>, to: NodeId, m: PushMsg) -> NestResult<()> {
        let here = self.me()?;
        if to != here
            && let Some(l) = self.vfs()?.lanes().filter(|l| l.takes_messages(to))
        {
            let body = nest_rpc::encode(&m).map_err(|e| NestError::Io(e.to_string()))?;
            match l.message(to, nest_rpc::service::PUSH, body.into()).await {
                Ok(()) => return Ok(()),
                Err(nest_fabric::WriteError::Failed(e)) if !is_lane_failure(&e) => {
                    return Err(e);
                }
                Err(e) => {
                    tracing::debug!(error = ?e, %to, "push slot over a TCP lane failed; using the control connection")
                }
            }
        }
        self.send(to, m).await
    }

    /// A message from another host, or this one.
    fn on_msg(self: &Arc<Self>, from: NodeId, m: PushMsg) -> BoxFuture<'static, NestResult<()>> {
        let me = self.clone();
        async move {
            match m {
                PushMsg::Expect {
                    group,
                    token,
                    hub,
                    rank,
                    arena,
                } => me.expect(group, token, hub, rank, arena),
                PushMsg::Joined {
                    group,
                    rank,
                    slot_bytes,
                } => me.joined(group, rank, slot_bytes),
                PushMsg::Sources {
                    group,
                    rank,
                    sources,
                } => {
                    me.rank_sources(group, rank, sources);
                    Ok(())
                }
                PushMsg::Owed {
                    group,
                    rank,
                    source,
                    slots,
                } => {
                    me.owed(group, rank, source, slots);
                    Ok(())
                }
                PushMsg::Stream {
                    group,
                    hub,
                    source,
                    patterns,
                    files,
                    ranks,
                } => {
                    me.stream(group, hub, source, patterns, files, ranks);
                    Ok(())
                }
                PushMsg::Credit {
                    group,
                    store,
                    rank,
                    grants,
                } => {
                    me.credit(group, store, rank, grants);
                    Ok(())
                }
                PushMsg::Slot {
                    group,
                    rank,
                    source,
                    slot,
                    seq,
                    bytes,
                } => {
                    let id = GrantId {
                        group,
                        rank,
                        slot,
                        seq,
                    };
                    me.arrive(Arrival::Rpc(id, source, &bytes))
                }
                PushMsg::SourceDone {
                    group,
                    source,
                    slots,
                    failed,
                } => {
                    me.source_done(group, source, slots, failed).await;
                    Ok(())
                }
                PushMsg::Delivered {
                    group,
                    rank,
                    bytes,
                    complete,
                } => {
                    me.delivered(group, rank, bytes, complete);
                    Ok(())
                }
                PushMsg::RankState { group, rank, ring } => {
                    me.rank_state(group, rank, ring);
                    Ok(())
                }
                PushMsg::Sent {
                    group,
                    source,
                    bytes,
                    rdma,
                    rpc,
                    local,
                } => {
                    me.sent(group, source, &bytes, rdma, rpc, local);
                    Ok(())
                }
                PushMsg::RankDone { group, rank, slots } => {
                    me.rank_done(group, rank, slots);
                    Ok(())
                }
                PushMsg::Want {
                    group,
                    rank,
                    source,
                    seq,
                    want,
                    returned,
                } => {
                    me.want(group, rank, source, seq, want, &returned);
                    Ok(())
                }
                PushMsg::GroupProgress { group, done, total } => {
                    me.group_progress(from, group, done, total);
                    Ok(())
                }
                PushMsg::Times {
                    group,
                    source,
                    times,
                } => {
                    let delay = me.times_delay_ms.load(Ordering::Relaxed);
                    if delay > 0 {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                    me.times(group, source, times);
                    Ok(())
                }
                PushMsg::End { group, reason } => {
                    // A rank or source can end the group: every host
                    // in it hears, so sources stop and other ranks are told.
                    if me.state.lock().hub.contains_key(&group) {
                        me.fail(group, reason, Vec::new()).await;
                    } else {
                        me.end_here(group, &reason);
                    }
                    Ok(())
                }
            }
        }
        .boxed()
    }

    // ---------------------------------------------------------------- hub

    /// Open a group, and tell every rank host to expect its ranks before
    /// answering: ranks may join as soon as the coordinator hands them the
    /// group and token, before or after `Start` (ADR-063).
    async fn create(
        self: &Arc<Self>,
        ranks: Vec<RankSpec>,
        files: Vec<String>,
        engine: EngineTx,
    ) -> NestResult<(u64, u64)> {
        if ranks.is_empty() {
            return Err(invalid("no ranks"));
        }
        if ranks.iter().enumerate().any(|(i, r)| r.rank as usize != i) {
            return Err(invalid("ranks must be numbered 0.. in order"));
        }
        let rank_hosts = {
            let c = self.vfs()?.cluster()?;
            ranks
                .iter()
                .map(|r| {
                    c["hosts"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|h| h["name"] == r.host.as_str())
                        .and_then(|h| h["node"].as_u64())
                        .map(NodeId)
                        .ok_or_else(|| invalid(format!("no host named {}", r.host)))
                })
                .collect::<NestResult<Vec<_>>>()?
        };
        let group = self.next_group.fetch_add(1, Ordering::Relaxed);
        let token = rand::random::<u64>();
        let n = ranks.len();
        self.state.lock().hub.insert(
            group,
            HubGroup {
                ranks,
                rank_hosts,
                files,
                patterns: Vec::new(),
                entries: Vec::new(),
                engine,
                joined: HashMap::new(),
                joined_notify: Arc::new(tokio::sync::Notify::new()),
                streaming: Vec::new(),
                sources: Vec::new(),
                slots: vec![0; n],
                failed: Vec::new(),
                total: 0,
                delivered: vec![0; n],
                complete: vec![false; n],
                progress_at: tokio::time::Instant::now(),
                started: false,
                streams: false,
                t0: tokio::time::Instant::now(),
                last_sent: HashMap::new(),
                rings: HashMap::new(),
                owing: Vec::new(),
                no_progress: Default::default(),
                told_progress: Default::default(),
                logged_at: tokio::time::Instant::now(),
            },
        );
        let (me, expect) = {
            let st = self.state.lock();
            let g = &st.hub[&group];
            (
                self.me()?,
                g.rank_hosts
                    .iter()
                    .zip(&g.ranks)
                    .map(|(h, r)| (*h, r.rank, r.arena_bytes))
                    .collect::<Vec<_>>(),
            )
        };
        for (host, rank, arena) in expect {
            let sent = self
                .send(
                    host,
                    PushMsg::Expect {
                        group,
                        token,
                        hub: me,
                        rank,
                        arena,
                    },
                )
                .await;
            if let Err(e) = sent {
                self.fail(group, format!("rank {rank}'s host: {e}"), Vec::new())
                    .await;
                return Err(e);
            }
        }
        Ok((group, token))
    }

    /// `Files`: more of the manifest, before `Start`.
    fn add_files(&self, group: u64, files: Vec<String>) -> NestResult<()> {
        let mut st = self.state.lock();
        let g = st
            .hub
            .get_mut(&group)
            .ok_or_else(|| invalid("no such group"))?;
        if g.started {
            return Err(invalid("already started"));
        }
        if g.files.len().saturating_add(files.len()) > u32::MAX as usize {
            return Err(invalid("too many files"));
        }
        g.files.extend(files);
        Ok(())
    }

    fn add_plan(&self, group: u64, patterns: Vec<Pattern>, entries: Vec<Entry>) -> NestResult<()> {
        let mut st = self.state.lock();
        let g = st
            .hub
            .get_mut(&group)
            .ok_or_else(|| invalid("no such group"))?;
        if g.started {
            return Err(invalid("already started"));
        }
        g.patterns.extend(patterns);
        g.entries.extend(entries);
        Ok(())
    }

    fn resolve(&self, files: &[String]) -> NestResult<Vec<Resolved>> {
        let v = self.vfs()?;
        files
            .iter()
            .map(|p| {
                let id = v
                    .resolve_path(p)?
                    .ok_or_else(|| invalid(format!("{p}: not found")))?;
                let (a, _) = v.copies(id)?;
                if a.kind != nest_types::FileKind::Regular {
                    return Err(invalid(format!("{p}: not a regular file")));
                }
                if !a.sealed || a.gen_state != nest_types::GenState::Stable {
                    return Err(invalid(format!("{p}: not sealed")));
                }
                let copies: Vec<(Src, u8)> = v
                    .push_holders(&a)?
                    .into_iter()
                    .map(|(store, host, far)| (Src { store, host }, far))
                    .collect();
                if copies.is_empty() {
                    return Err(invalid(format!("{p}: no live copy")));
                }
                Ok(Resolved {
                    file: id,
                    generation: a.generation,
                    size: a.size,
                    copies,
                    holders: Vec::new(),
                })
            })
            .collect()
    }

    /// Settle which copies the sources read: only those of hosts that
    /// answer (ADR-101). A replica stays recorded while its host is off, so
    /// the metadata alone would plan a stream from a host that cannot send
    /// it. The holders of a file none of which answered are asked again,
    /// for longer, before the load is refused.
    async fn reach(&self, files: &[String], resolved: &mut [Resolved]) -> NestResult<()> {
        let v = self.vfs()?;
        let hosts = |rs: &[Resolved]| -> std::collections::BTreeSet<NodeId> {
            rs.iter()
                .flat_map(|r| r.copies.iter().map(|c| c.0.host))
                .collect()
        };
        let all = hosts(resolved);
        let mut up = v.answering(all.iter().copied(), PING).await;
        let mut again = std::collections::BTreeSet::new();
        for r in resolved.iter_mut() {
            if !r.reachable(&up) {
                again.extend(r.copies.iter().map(|c| c.0.host));
            }
        }
        if !again.is_empty() {
            up.extend(v.answering(again, PING_AGAIN).await);
            // Every file: a host that answered only now may also hold a
            // nearer copy of one that had to make do without it.
            for (i, r) in resolved.iter_mut().enumerate() {
                if !r.reachable(&up) {
                    let mut names: Vec<String> =
                        r.copies.iter().map(|c| self.src_name(c.0)).collect();
                    names.sort();
                    return Err(NestError::Unavailable(format!(
                        "{}: no host with a copy answers ({})",
                        files[i],
                        names.join(", ")
                    )));
                }
            }
        }
        let down: Vec<String> = all
            .iter()
            .filter(|h| !up.contains(h))
            .map(|h| self.name_of(*h))
            .collect();
        if !down.is_empty() {
            tracing::warn!(hosts = ?down, "push plans around hosts that do not answer");
        }
        Ok(())
    }

    /// `Start`: check the plan, tell rank hosts what to expect, wait for
    /// every rank to join, then start the sources.
    /// Tell `group`'s coordinator every `STARTING` that its load is still
    /// being prepared, until the returned guard is dropped. Clients skip
    /// Progress before Planned, but it renews their wait.
    fn keep_waiting(self: &Arc<Self>, group: u64) -> KeepWaiting {
        let push = Arc::downgrade(self);
        KeepWaiting(tokio::spawn(async move {
            loop {
                tokio::time::sleep(STARTING).await;
                let Some(p) = push.upgrade() else { return };
                let st = p.state.lock();
                match st.hub.get(&group) {
                    Some(g) if !g.streams => {
                        let _ = g.engine.send(Event::Progress { done: 0, total: 0 });
                    }
                    _ => return,
                }
            }
        }))
    }

    async fn start(self: &Arc<Self>, group: u64) -> NestResult<()> {
        let me = self.me()?;
        let (plan, ranks, rank_hosts, notify) = {
            let mut st = self.state.lock();
            let g = st
                .hub
                .get_mut(&group)
                .ok_or_else(|| invalid("no such group"))?;
            if g.started {
                return Err(invalid("already started"));
            }
            g.started = true;
            let plan = Plan {
                files: g.files.clone(),
                patterns: std::mem::take(&mut g.patterns),
                entries: std::mem::take(&mut g.entries),
            };
            (
                plan,
                g.ranks.clone(),
                g.rank_hosts.clone(),
                g.joined_notify.clone(),
            )
        };
        let slow = *self.slow_plans.lock();
        let plan_wait = slow.map_or(PLAN_WAIT, |s| s.limit);
        let planned_by = tokio::time::Instant::now() + plan_wait;
        let starting = self.keep_waiting(group);
        let mut resolved = {
            let me2 = self.clone();
            let files = plan.files.clone();
            let slower = slow.map(|s| s.resolve);
            self.plan_step(planned_by, slower, move || me2.resolve(&files))
                .await??
        };
        let sizes: Vec<u64> = resolved.iter().map(|r| r.size).collect();
        let arenas: Vec<u64> = ranks.iter().map(|r| r.arena_bytes).collect();
        let totals = plan
            .check(&sizes, &arenas)
            .map_err(|e| invalid(format!("plan: {e}")))?;
        tokio::time::timeout_at(planned_by, self.reach(&plan.files, &mut resolved))
            .await
            .map_err(|_| not_planned())??;
        let rates = self
            .vfs()
            .map(|v| v.balancer().store_rates())
            .unwrap_or_default();
        let holder = assign(&resolved, me, &rates);

        // Rank hosts were told to expect their ranks at Create; wait for
        // every rank's Join (some may have joined already).
        let deadline = tokio::time::Instant::now() + JOIN_WAIT;
        let slot_bytes = loop {
            let n = notify.notified();
            {
                let st = self.state.lock();
                let g = st.hub.get(&group).ok_or_else(|| invalid("group ended"))?;
                if g.joined.len() == ranks.len() {
                    break (0..ranks.len() as u32)
                        .map(|r| g.joined[&r])
                        .collect::<Vec<u32>>();
                }
            }
            if tokio::time::timeout_at(deadline, n).await.is_err() {
                return Err(NestError::Unavailable(
                    "not every rank joined in time".into(),
                ));
            }
        };

        // Each source's files, with the entries that read them.
        let mut per_file: Vec<Vec<Entry>> = vec![Vec::new(); plan.files.len()];
        for e in plan.entries {
            per_file[e.file as usize].push(e);
        }
        let mut by_source: BTreeMap<Src, Vec<SourceFile>> = BTreeMap::new();
        for (i, entries) in per_file.into_iter().enumerate() {
            if entries.is_empty() {
                continue;
            }
            let r = &resolved[i];
            by_source.entry(holder[i]).or_default().push(SourceFile {
                index: i as u32,
                file: r.file,
                generation: r.generation,
                entries,
            });
        }
        let lookahead = self
            .vfs()
            .map_or(0, |v| v.setting(nest_types::Setting::PushReorderLookahead))
            as usize;
        let mut reorder_ms = None;
        if lookahead > 1 {
            let t0 = std::time::Instant::now();
            let mut known: Vec<u64> = rates.values().copied().filter(|b| *b > 0).collect();
            known.sort_unstable();
            let median = known.get(known.len() / 2).copied().unwrap_or(1);
            let srcs: Vec<Src> = by_source.keys().copied().collect();
            let src_rates: Vec<f64> = srcs
                .iter()
                .map(|s| {
                    rates
                        .get(&s.store)
                        .copied()
                        .filter(|b| *b > 0)
                        .unwrap_or(median) as f64
                })
                .collect();
            let mut order: Vec<Vec<usize>> = by_source
                .values()
                .map(|fs| fs.iter().map(|f| f.index as usize).collect())
                .collect();
            let (frb, n, sz) = (totals.file_rank_bytes.clone(), ranks.len(), sizes.clone());
            let ordered_by = tokio::time::Instant::now() + plan_wait;
            let order = self
                .plan_step(ordered_by, slow.map(|s| s.reorder), move || {
                    reorder(&mut order, &frb, n, &sz, &src_rates, lookahead);
                    order
                })
                .await?;
            for (s, ord) in srcs.iter().zip(order) {
                let fs = by_source.get_mut(s).expect("a source");
                let mut by_index: HashMap<u32, SourceFile> =
                    fs.drain(..).map(|f| (f.index, f)).collect();
                fs.extend(ord.into_iter().filter_map(|i| by_index.remove(&(i as u32))));
            }
            let ms = t0.elapsed().as_millis() as u64;
            reorder_ms = Some(ms);
            tracing::info!(group, lookahead, ms, "push files reordered");
        }
        // Which sources owe each rank anything.
        let mut owing: Vec<Vec<Src>> = vec![Vec::new(); ranks.len()];
        for (src, files) in &by_source {
            let mut rs: Vec<u32> = files
                .iter()
                .flat_map(|f| f.entries.iter().map(|e| e.rank))
                .collect();
            rs.sort_unstable();
            rs.dedup();
            for r in rs {
                owing[r as usize].push(*src);
            }
        }
        if let Some(g) = self.state.lock().hub.get_mut(&group) {
            g.owing = owing.clone();
        }
        let forecast = Forecast {
            streams: by_source
                .iter()
                .map(|(n, fs)| StreamForecast {
                    store: self.src_name(*n),
                    bytes: fs.iter().map(|f| totals.file_bytes[f.index as usize]).sum(),
                    files: fs.len() as u32,
                    transport: if n.host == me { "local" } else { "rpc" }.into(),
                    bytes_per_s: 0,
                })
                .collect(),
            rank_bytes: totals.rank_bytes.clone(),
            millis: 0,
        };
        {
            let mut st = self.state.lock();
            let g = st
                .hub
                .get_mut(&group)
                .ok_or_else(|| invalid("group ended"))?;
            g.total = totals.rank_bytes.iter().sum();
            g.streaming = by_source.keys().copied().collect();
            g.sources = g.streaming.clone();
            g.progress_at = tokio::time::Instant::now();
            g.streams = true;
            g.t0 = tokio::time::Instant::now();
            drop(starting);
            // Planned goes out before any source is told to stream: once
            // one is, Progress (or Done, for an empty plan) can follow.
            let _ = g.engine.send(Event::Planned(forecast));
        }
        {
            let names_s: Vec<String> = by_source.keys().map(|n| self.src_name(*n)).collect();
            let names_r: Vec<String> = rank_hosts.iter().map(|n| self.name_of(*n)).collect();
            let started = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as u64);
            let mut rec = crate::push_record::Record::new(
                group,
                self.name_of(me),
                started,
                names_s,
                names_r,
                totals.rank_bytes.iter().sum(),
            );
            rec.reorder_lookahead = lookahead as u64;
            rec.reorder_ms = reorder_ms;
            self.state.lock().history.push(rec);
        }
        for (r, host) in rank_hosts.iter().enumerate() {
            self.send(
                *host,
                PushMsg::Sources {
                    group,
                    rank: r as u32,
                    sources: owing[r].clone(),
                },
            )
            .await?;
        }
        let rank_info: Vec<(NodeId, u32)> = rank_hosts.iter().copied().zip(slot_bytes).collect();
        for (src, files) in by_source {
            // An earlier source can already have ended the group.
            if !self.state.lock().hub.contains_key(&group) {
                return Ok(());
            }
            self.send(
                src.host,
                PushMsg::Stream {
                    group,
                    hub: me,
                    source: src,
                    patterns: plan.patterns.clone(),
                    files,
                    ranks: rank_info.clone(),
                },
            )
            .await?;
        }
        // A plan with nothing to read is done at once.
        if self
            .state
            .lock()
            .hub
            .get(&group)
            .is_some_and(|g| g.streaming.is_empty())
        {
            self.finish(group).await;
        }
        Ok(())
    }

    fn name_of(&self, n: NodeId) -> String {
        self.vfs()
            .and_then(|v| v.cluster())
            .ok()
            .and_then(|c| {
                c["hosts"]
                    .as_array()?
                    .iter()
                    .find(|h| h["node"].as_u64() == Some(n.0))
                    .and_then(|h| h["name"].as_str().map(str::to_string))
            })
            .unwrap_or_else(|| format!("node{}", n.0))
    }

    /// A source's name in records: its host's, or its archive's.
    fn src_name(&self, s: Src) -> String {
        if s.store == s.host.live_store() {
            return self.name_of(s.host);
        }
        if s.store.is_disk() {
            let k = s.store.0 & 0xff;
            return self
                .vfs()
                .ok()
                .and_then(|v| {
                    v.data()
                        .with_reader(nest_meta::query::stores)
                        .ok()?
                        .into_iter()
                        .find(|r| r.id == s.store)
                        .map(|r| r.name)
                })
                .unwrap_or_else(|| format!("{}:disk{k}", self.name_of(s.host)));
        }
        self.vfs()
            .ok()
            .and_then(|v| v.data().archive_row(s.store))
            .map_or_else(|| format!("store{}", s.store.0), |(name, _)| name)
    }

    /// Milliseconds since the group started streaming, and the index of
    /// `source` among its sources.
    fn rec_at(g: &HubGroup, source: Src) -> (u64, Option<usize>) {
        (
            g.t0.elapsed().as_millis() as u64,
            g.sources.iter().position(|s| *s == source),
        )
    }

    /// A source's report: into the load's record.
    fn sent(&self, group: u64, source: Src, bytes: &[u64], rdma: u64, rpc: u64, local: u64) {
        let mut st = self.state.lock();
        let State { hub, history, .. } = &mut *st;
        let Some(g) = hub.get_mut(&group) else { return };
        let (at, Some(i)) = Self::rec_at(g, source) else {
            return;
        };
        let last = g.last_sent.entry(source).or_default();
        if let Some(r) = history.get_mut(group) {
            r.report(i, at, bytes, last);
            r.rdma_slots[i] = r.rdma_slots[i].max(rdma);
            r.rpc_slots[i] = r.rpc_slots[i].max(rpc);
            r.local_slots[i] = r.local_slots[i].max(local);
        }
    }

    /// A source's times so far: into the load's record, while the load
    /// runs. Best effort: what a source reports after the hub ended the
    /// load (it failed, or its last source was done) is dropped, and a
    /// report the hub did not take within `TIMES_WAIT` is given up, so the
    /// record has the last report that did arrive, which may be several
    /// ticks old, or none at all.
    fn times(&self, group: u64, source: Src, times: crate::push_record::SourceTimes) {
        let mut st = self.state.lock();
        let State { hub, history, .. } = &mut *st;
        let Some(i) = hub
            .get(&group)
            .and_then(|g| g.sources.iter().position(|s| *s == source))
        else {
            return;
        };
        if let Some(r) = history.get_mut(group) {
            r.times(i, times);
        }
    }

    /// Tests: take every source's `Times` only after `d`.
    pub fn delay_times(&self, d: Duration) {
        self.times_delay_ms
            .store(d.as_millis() as u64, Ordering::Relaxed);
    }

    /// Each recorded load's sources' times, by group: what `history`'s
    /// records carry, without copying the records and their bins.
    pub fn source_times(&self) -> Vec<(u64, Vec<crate::push_record::SourceTimes>)> {
        let st = self.state.lock();
        st.history
            .all()
            .map(|r| (r.group, r.source_times.clone()))
            .collect()
    }

    /// End the load's record.
    fn record_end(&self, group: u64, outcome: crate::push_record::Outcome, reason: Option<String>) {
        let mut st = self.state.lock();
        let at = st
            .hub
            .get(&group)
            .map(|g| g.t0.elapsed().as_millis() as u64);
        if let Some(r) = st.history.get_mut(group)
            && r.outcome == crate::push_record::Outcome::Running
        {
            if let Some(at) = at {
                r.elapsed_ms = r.elapsed_ms.max(at);
            }
            r.outcome = outcome;
            r.reason = reason;
        }
    }

    /// This hub's recent loads, newest last; `bins` only for `group`.
    pub fn history(&self, group: Option<u64>) -> Vec<crate::push_record::Record> {
        let mut st = self.state.lock();
        let State { hub, history, .. } = &mut *st;
        // Running loads: their elapsed time is now.
        for (id, g) in hub.iter() {
            if let Some(r) = history.get_mut(*id)
                && r.outcome == crate::push_record::Outcome::Running
            {
                r.elapsed_ms = r.elapsed_ms.max(g.t0.elapsed().as_millis() as u64);
            }
        }
        history
            .all()
            .map(|r| {
                if Some(r.group) == group {
                    r.clone()
                } else {
                    r.summary()
                }
            })
            .collect()
    }

    fn joined(&self, group: u64, rank: u32, slot_bytes: u32) -> NestResult<()> {
        let mut st = self.state.lock();
        let g = st
            .hub
            .get_mut(&group)
            .ok_or_else(|| invalid("no such group"))?;
        g.joined.insert(rank, slot_bytes);
        g.joined_notify.notify_waiters();
        Ok(())
    }

    /// A rank host's report: progress to the coordinator, and `Done` once
    /// every rank has everything.
    fn delivered(self: &Arc<Self>, group: u64, rank: u32, bytes: u64, complete: bool) {
        let mut st = self.state.lock();
        let Some(g) = st.hub.get_mut(&group) else {
            return;
        };
        let advanced = if let Some(d) = g.delivered.get_mut(rank as usize) {
            let advanced = bytes > *d;
            *d = (*d).max(bytes);
            advanced
        } else {
            false
        };
        let mut done_at = None;
        if complete && let Some(c) = g.complete.get_mut(rank as usize) {
            *c = true;
            done_at = Some(g.t0.elapsed().as_millis() as u64);
        }
        if let Some(at) = done_at
            && let Some(r) = st.history.get_mut(group)
            && let Some(d) = r.rank_done_ms.get_mut(rank as usize)
        {
            *d = Some(at);
        }
        let Some(g) = st.hub.get_mut(&group) else {
            return;
        };
        if advanced {
            g.progress_at = tokio::time::Instant::now();
            let (done, total): (u64, u64) = (g.delivered.iter().sum(), g.total);
            if g.logged_at.elapsed() >= PROGRESS_LOG {
                // A slow load (an off-grid source, say) reads as moving, not
                // stalled: the per-rank line above is logged only once.
                g.logged_at = tokio::time::Instant::now();
                let secs = g.t0.elapsed().as_secs_f64().max(0.001);
                tracing::info!(
                    group,
                    done,
                    total,
                    pct = (done as f64 * 100.0 / total.max(1) as f64).round() as u64,
                    elapsed_s = secs as u64,
                    mb_per_s = (done as f64 / secs / 1e6).round() as u64,
                    "push group progress"
                );
            }
            let _ = g.engine.send(Event::Progress { done, total });
            let hosts = g
                .rank_hosts
                .iter()
                .copied()
                .filter(|h| !g.no_progress.contains(h))
                .collect::<std::collections::BTreeSet<_>>();
            let first: Vec<NodeId> = hosts
                .iter()
                .copied()
                .filter(|h| g.told_progress.insert(*h))
                .collect();
            if !first.is_empty() {
                tracing::info!(group, done, total, hosts = ?first, "push group progress fanning out");
            }
            // Never hold state across RPC, nor make a rank's delivery wait for
            // a different host. Out-of-order advances are filtered at receipt.
            // An old host's decoder refuses the variant with exactly this
            // error; any other failure keeps it in the fan-out, which only
            // costs a refused message per advance and never fails the load.
            for host in hosts {
                let me = self.clone();
                tokio::spawn(async move {
                    if let Err(NestError::Unavailable(error)) = me
                        .send(host, PushMsg::GroupProgress { group, done, total })
                        .await
                        && error == DECODE_REFUSAL
                        && let Some(g) = me.state.lock().hub.get_mut(&group)
                    {
                        tracing::info!(group, %host, "push group progress refused by an older host; not sent there again");
                        g.no_progress.insert(host);
                    }
                });
            }
        }
        if g.complete.iter().all(|c| *c) {
            let _ = g.engine.send(Event::Done);
            drop(st);
            self.record_end(group, crate::push_record::Outcome::Done, None);
            self.state.lock().hub.remove(&group);
        }
    }

    fn group_progress(&self, hub: NodeId, group: u64, done: u64, total: u64) {
        let mut st = self.state.lock();
        for (&(id, r), rank) in &mut st.ranks {
            if id != group {
                continue;
            }
            let first = rank.group_progress == 0;
            if rank.progress(hub, done, total) {
                // Once per rank: shows the fan-out reached it (ADR-087).
                if first {
                    tracing::info!(
                        group,
                        rank = r,
                        done,
                        total,
                        engine = rank.engine.is_some(),
                        "push group progress reaching this rank"
                    );
                }
            } else if rank.hub != hub {
                tracing::warn!(group, rank = r, from = %hub, hub = %rank.hub, "push group progress from a host that is not this rank's hub; dropped");
            }
        }
    }

    async fn source_done(
        self: &Arc<Self>,
        group: u64,
        source: Src,
        slots: Vec<u64>,
        failed: Vec<(u32, String)>,
    ) {
        tracing::trace!(group, ?source, ?slots, ?failed, "push source done");
        let all_done = {
            let mut st = self.state.lock();
            let State { hub, history, .. } = &mut *st;
            let Some(g) = hub.get_mut(&group) else {
                return;
            };
            let (at, i) = Self::rec_at(g, source);
            if let (Some(i), Some(r)) = (i, history.get_mut(group)) {
                r.source_done_ms[i] = Some(at);
            }
            g.streaming.retain(|s| *s != source);
            for (i, n) in slots.iter().enumerate() {
                if let Some(t) = g.slots.get_mut(i) {
                    *t += n;
                }
            }
            g.failed.extend(failed);
            g.progress_at = tokio::time::Instant::now();
            // Ranks that this source owed: their hosts must stop granting
            // it slots (it will fill none), or a finished source collects
            // every free ring slot and the others starve.
            let mut tell = Vec::new();
            for (r, owing) in g.owing.iter_mut().enumerate() {
                if owing.contains(&source) {
                    owing.retain(|s| *s != source);
                    let sent = slots.get(r).copied().unwrap_or(0);
                    tell.push((g.rank_hosts[r], r as u32, owing.clone(), sent));
                }
            }
            (g.streaming.is_empty(), tell)
        };
        let (all_done, tell) = all_done;
        if all_done {
            self.finish(group).await;
            return;
        }
        // What it sent first: the rank host then keeps the grants its last
        // landings still fill when Sources drops it.
        for (host, rank, sources, sent) in tell {
            let _ = self
                .send(
                    host,
                    PushMsg::Owed {
                        group,
                        rank,
                        source,
                        slots: sent,
                    },
                )
                .await;
            let _ = self
                .send(
                    host,
                    PushMsg::Sources {
                        group,
                        rank,
                        sources,
                    },
                )
                .await;
        }
    }

    /// Every source reported: fail the group if any file failed (phase 1:
    /// the engine reloads the whole group), else tell each rank host how
    /// many slots its rank gets in all.
    async fn finish(self: &Arc<Self>, group: u64) {
        let (failed, files, slots, hosts) = {
            let st = self.state.lock();
            let Some(g) = st.hub.get(&group) else {
                return;
            };
            (
                g.failed.clone(),
                g.files.clone(),
                g.slots.clone(),
                g.rank_hosts.clone(),
            )
        };
        if let Some((_, why)) = failed.first() {
            let n = hosts.len() as u32;
            let missing = failed
                .iter()
                .filter_map(|(i, _)| files.get(*i as usize))
                .map(|f| Missing {
                    file: f.clone(),
                    ranks: (0..n).collect(),
                })
                .collect();
            self.fail(group, why.clone(), missing).await;
            return;
        }
        for (r, host) in hosts.iter().enumerate() {
            if let Err(e) = self
                .send(
                    *host,
                    PushMsg::RankDone {
                        group,
                        rank: r as u32,
                        slots: slots[r],
                    },
                )
                .await
            {
                self.fail(group, format!("telling rank {r}'s host: {e}"), Vec::new())
                    .await;
                return;
            }
        }
    }

    /// End the group everywhere with `reason`.
    async fn fail(self: &Arc<Self>, group: u64, reason: String, missing: Vec<Missing>) {
        tracing::info!(group, %reason, "push group failed; telling its hosts");
        self.record_end(
            group,
            crate::push_record::Outcome::Failed,
            Some(reason.clone()),
        );
        let hosts: Vec<NodeId> = {
            let mut st = self.state.lock();
            let Some(g) = st.hub.remove(&group) else {
                return;
            };
            let _ = g.engine.send(Event::Failed {
                reason: reason.clone(),
                missing,
            });
            let mut h = g.rank_hosts.clone();
            h.extend(g.sources.iter().map(|s| s.host));
            h.sort_unstable();
            h.dedup();
            h
        };
        // A lost source must not delay failure delivery to every rank.
        futures::future::join_all(hosts.into_iter().map(|h| {
            let end = PushMsg::End {
                group,
                reason: reason.clone(),
            };
            async move {
                if let Err(e) = self.send(h, end).await {
                    tracing::warn!(group, host = %h, error = %e, "push End not delivered");
                }
            }
        }))
        .await;
    }

    /// Fail groups that made no progress for `STALL`; report this host's
    /// live ranks' rings to their hubs.
    fn sweep(self: &Arc<Self>) {
        let stale: Vec<(u64, String)> = {
            let st = self.state.lock();
            st.hub
                .iter()
                .filter(|(_, g)| g.streams && g.progress_at.elapsed() > STALL)
                .map(|(id, g)| {
                    let why = g.stall_reason().map_or(String::new(), |w| format!(": {w}"));
                    (*id, format!("no progress for {} s{why}", STALL.as_secs()))
                })
                .collect()
        };
        for (g, why) in stale {
            let me = self.clone();
            tokio::spawn(async move { me.fail(g, why, Vec::new()).await });
        }
        // Small/slow streams can take longer than the engine idle deadline
        // to reach REPORT_EVERY. Report actual new bytes at the sweep too.
        let progressed = {
            let mut st = self.state.lock();
            st.ranks
                .iter_mut()
                .filter_map(|(&(group, rank), r)| {
                    if r.bytes > r.reported && !r.done_sent {
                        r.reported = r.bytes;
                        Some((r.hub, group, rank, r.bytes))
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>()
        };
        for (hub, group, rank, bytes) in progressed {
            self.report(group, rank, hub, bytes, false);
        }
        let live: Vec<(NodeId, u64, u32, RingState)> = {
            let st = self.state.lock();
            st.ranks
                .iter()
                .filter(|(_, r)| r.ring.is_some() && !r.done_sent)
                .map(|((g, k), r)| (r.hub, *g, *k, r.ring_state()))
                .collect()
        };
        for (hub, group, rank, ring) in live {
            let me = self.clone();
            tokio::spawn(async move {
                let _ = me.send(hub, PushMsg::RankState { group, rank, ring }).await;
            });
        }
    }

    /// A rank host's report of its rank's ring (hub).
    fn rank_state(&self, group: u64, rank: u32, ring: RingState) {
        let mut st = self.state.lock();
        if let Some(g) = st.hub.get_mut(&group) {
            g.rings.insert(rank, ring.clone());
        }
        if let Some(r) = st.history.get_mut(group) {
            let n = r.ranks.len();
            r.rings.resize(n, None);
            if let Some(x) = r.rings.get_mut(rank as usize) {
                *x = Some(ring);
            }
        }
    }

    // ---------------------------------------------------------- rank host

    fn expect(&self, group: u64, token: u64, hub: NodeId, rank: u32, arena: u64) -> NestResult<()> {
        self.state.lock().ranks.insert(
            (group, rank),
            RankSlot {
                hub,
                token,
                arena,
                ring: None,
                engine: None,
                filled: 0,
                expected: None,
                bytes: 0,
                reported: 0,
                free: Vec::new(),
                granted: HashMap::new(),
                floor: Default::default(),
                floor_n: 1,
                budget: 64 << 20,
                next_seq: 0,
                rdma: None,
                sources: Vec::new(),
                wants: HashMap::new(),
                landed_from: HashMap::new(),
                owed: HashMap::new(),
                next: 0,
                done_sent: false,
                group_progress: 0,
                joined_at: None,
                released: 0,
                last_release: None,
            },
        );
        Ok(())
    }

    /// `Join` from a rank's engine on this host.
    async fn join(
        self: &Arc<Self>,
        group: u64,
        token: u64,
        rank: u32,
        ring: Ring,
        engine: EngineTx,
    ) -> NestResult<()> {
        let (staging, pending) = tokio::sync::mpsc::unbounded_channel();
        let (budget, floor_n) = (self.budget(), self.floor());
        let (hub, slot_bytes) = {
            let mut st = self.state.lock();
            let r = st
                .ranks
                .get_mut(&(group, rank))
                .ok_or_else(|| invalid("this host does not expect that rank"))?;
            if r.token != token {
                return Err(invalid("bad token"));
            }
            if r.ring.is_some() {
                return Err(invalid("rank already joined"));
            }
            r.free = (0..ring.slots).rev().collect();
            (r.budget, r.floor_n) = (budget, floor_n);
            let b = ring.slot_bytes;
            // With a fabric, sources' NICs write straight into the ring;
            // a ring the NIC cannot register is filled over RPC instead.
            if ring.slots <= 1 << 12
                && let Ok(v) = self.vfs()
                && let Some(f) = v.fabric()
            {
                f.set_push_sink(self.landings());
                match f.register_push_ring(ring.map.clone()) {
                    Ok(reg) => r.rdma = Some(Arc::new(reg)),
                    Err(e) => {
                        tracing::info!(error = %e, "push ring not registered with the NIC; slots come over RPC")
                    }
                }
            }
            r.ring = Some(Arc::new(ring));
            r.engine = Some(staging);
            r.joined_at = Some(tokio::time::Instant::now());
            (r.hub, b)
        };
        let reply = self
            .send(
                hub,
                PushMsg::Joined {
                    group,
                    rank,
                    slot_bytes,
                },
            )
            .await;
        State::finish_join(&self.state, (group, rank), token, pending, engine, reply)
    }

    /// The sources owing this rank, at Start and again whenever one
    /// finishes. A source no longer listed is given no more grants; those
    /// it holds come back once its last slots have landed (`reclaim`).
    fn rank_sources(self: &Arc<Self>, group: u64, rank: u32, sources: Vec<Src>) {
        {
            let mut st = self.state.lock();
            let Some(r) = st.ranks.get_mut(&(group, rank)) else {
                return;
            };
            r.sources = sources;
        }
        self.reclaim(group, rank);
        self.grant(group, rank);
    }

    /// `source` finished, having sent this rank `slots` slots.
    fn owed(self: &Arc<Self>, group: u64, rank: u32, source: Src, slots: u64) {
        {
            let mut st = self.state.lock();
            let Some(r) = st.ranks.get_mut(&(group, rank)) else {
                return;
            };
            r.owed.insert(source, slots);
        }
        self.reclaim(group, rank);
        self.grant(group, rank);
    }

    /// Grants held by sources no longer listed come back, but only those
    /// of a source whose every slot has landed: a source's send completes
    /// when its RDMA write reaches the ring, and the landing is handed on
    /// here after that, possibly after the hub has said it finished.
    fn reclaim(&self, group: u64, rank: u32) {
        let mut st = self.state.lock();
        let Some(r) = st.ranks.get_mut(&(group, rank)) else {
            return;
        };
        let back = r.reclaimable();
        let mut budgeted = 0;
        for slot in &back {
            r.granted.remove(slot);
            if !r.floor.remove(slot) {
                budgeted += 1;
            }
            r.free.push(*slot);
        }
        let b = r.ring.as_ref().map_or(0, |x| x.slot_bytes as u64);
        st.granted_bytes = st.granted_bytes.saturating_sub(b * budgeted);
    }

    /// Hand free ring slots to sources as grants: first each owing source's
    /// floor (`push-grant-floor` grants of this rank held at once, outside
    /// the budget), then, while this host's grants outstanding stay within
    /// the incast budget, each to the owing source holding fewest of those
    /// with data for this rank soon (`Want`; ADR-085): a source whose next
    /// files feed other ranks would hold budget it cannot fill.
    ///
    /// Fewest held, not round robin: a slow source (an archive disk, an
    /// off-grid host over TCP) fills its grants slowly, and round robin
    /// kept handing it its turn until it held nearly the whole budget and
    /// every fast source waited on one grant each. Now it holds at most an
    /// even share, and streams at its own pace beside the others.
    ///
    /// The floor is what keeps two ranks on one host live: sources stream
    /// in file order, so a source blocked on rank B's credit holds rank A's
    /// grants unfilled; with one budget for both ranks, A's parked grants
    /// could take all of it and B never get one (group 120235912134667).
    fn grant(self: &Arc<Self>, group: u64, rank: u32) {
        let mut out: Vec<(Src, Vec<Grant>)> = Vec::new();
        {
            let mut st = self.state.lock();
            let State {
                ranks,
                tokens,
                next_token,
                granted_bytes,
                ..
            } = &mut *st;
            let mut granted = *granted_bytes;
            let Some(r) = ranks.get_mut(&(group, rank)) else {
                return;
            };
            let (budget, floor_n) = (r.budget, r.floor_n);
            if r.sources.is_empty() {
                return;
            }
            let slot_bytes = r.ring.as_ref().map_or(0, |x| x.slot_bytes) as u64;
            // Each owing source's floor first, then the budget's round robin.
            let mut held: HashMap<Src, usize> = HashMap::new();
            for (s, _) in r.granted.values() {
                *held.entry(*s).or_default() += 1;
            }
            let wanting = r.wanting();
            let mut floor: VecDeque<Src> = r
                .sources
                .iter()
                .flat_map(|s| {
                    // A source with nothing for this rank soon keeps only
                    // what it would not hand back (`KEEP`).
                    let n = if wanting.contains(s) {
                        floor_n
                    } else {
                        floor_n.min(KEEP)
                    };
                    let need = n.saturating_sub(held.get(s).copied().unwrap_or(0));
                    std::iter::repeat_n(*s, need)
                })
                .collect();
            loop {
                let (s, is_floor) = if let Some(s) = floor.pop_front() {
                    (s, true)
                } else if granted + slot_bytes <= budget && !wanting.is_empty() {
                    let s = fewest(&wanting, &held, r.next);
                    r.next = r.next.wrapping_add(1);
                    (s, false)
                } else {
                    break;
                };
                let Some(slot) = r.free.pop() else { break };
                let seq = r.next_seq;
                r.next_seq += 1;
                r.granted.insert(slot, (s, seq));
                *held.entry(s).or_default() += 1;
                if is_floor {
                    r.floor.insert(slot);
                }
                let target = r.rdma.as_ref().map(|ring| {
                    // 31 bits; one still named by a live rank is skipped.
                    let token = loop {
                        *next_token = (*next_token + 1) & (u32::MAX >> 1);
                        if !tokens.contains_key(next_token) {
                            break *next_token;
                        }
                    };
                    let id = GrantId {
                        group,
                        rank,
                        slot,
                        seq,
                    };
                    tokens.insert(token, id);
                    ring.target(slot as u64 * slot_bytes, token)
                });
                let g = Grant { slot, seq, target };
                match out.iter_mut().find(|(n, _)| *n == s) {
                    Some((_, v)) => v.push(g),
                    None => out.push((s, vec![g])),
                }
                if !is_floor {
                    granted += slot_bytes;
                }
            }
            *granted_bytes = granted;
        }
        for (src, grants) in out {
            let me = self.clone();
            tokio::spawn(async move {
                if let Err(e) = me
                    .send(
                        src.host,
                        PushMsg::Credit {
                            group,
                            store: src.store,
                            rank,
                            grants,
                        },
                    )
                    .await
                {
                    let from = me.src_name(src);
                    me.end_rank(group, rank, format!("credit to source {from}: {e}"));
                }
            });
        }
    }

    /// A filled slot has arrived for one grant (ADR-100): write it if it
    /// came by RPC, check it, count it and hand it to the engine, all under
    /// one lock. Nothing happens unless the grant it names still holds the
    /// slot. Older sources resent a failed RDMA write by RPC, but
    /// the write may have landed all the same (the ack was lost, then the
    /// lane failed), so one grant can be filled twice, in either order, and
    /// the slot may be granted again before the second arrives. Its bytes
    /// must then not be written over the next fill, nor counted as it.
    fn arrive(self: &Arc<Self>, arrival: Arrival) -> NestResult<()> {
        let (group, rank, hub, delivered, complete, report) = {
            let mut guard = self.state.lock();
            let st = &mut *guard;
            let (id, sent) = match arrival {
                Arrival::Rdma(token) => match st.tokens.remove(&token) {
                    Some(id) => (id, None),
                    None => {
                        tracing::debug!(token, "push landing for a rank that left");
                        return Ok(());
                    }
                },
                Arrival::Rpc(id, source, bytes) => (id, Some((source, bytes))),
            };
            let GrantId {
                group,
                rank,
                slot,
                seq,
            } = id;
            let r = st
                .ranks
                .get_mut(&(group, rank))
                .ok_or_else(|| invalid("no such rank here"))?;
            let ring = r.ring.clone().ok_or_else(|| invalid("rank not joined"))?;
            let from = match r.granted.get(&slot) {
                Some(&(from, s)) if s == seq && sent.is_none_or(|(by, _)| by == from) => from,
                _ if seq < r.next_seq => {
                    tracing::debug!(
                        group,
                        rank,
                        slot,
                        seq,
                        rdma = sent.is_none(),
                        "push slot arrived again; dropped"
                    );
                    return Ok(());
                }
                _ => return Err(invalid("a slot without a credit")),
            };
            if let Some((_, bytes)) = sent {
                ring.write_slot(slot, bytes)?;
            }
            r.granted.remove(&slot);
            *r.landed_from.entry(from).or_default() += 1;
            // The slot is no longer in flight: its budget is free (a floor
            // grant never took any).
            if !r.floor.remove(&slot) {
                let b = ring.slot_bytes as u64;
                st.granted_bytes = st.granted_bytes.saturating_sub(b);
            }
            let p = match slot::parse(ring.slot(slot), r.arena) {
                Ok(p) => p,
                Err(e) => {
                    r.free.push(slot);
                    return Err(invalid(format!("bad slot: {e}")));
                }
            };
            r.filled += 1;
            r.bytes += p.payload as u64;
            tracing::trace!(group, rank, slot, filled = r.filled, expected = ?r.expected, engine = r.engine.is_some(), "push filled");
            if let Some(e) = &r.engine {
                let _ = e.send(Event::Filled {
                    slot,
                    len: ring.slot_bytes,
                });
            }
            let complete = r.expected == Some(r.filled) && !r.done_sent;
            if complete {
                r.done_sent = true;
                if let Some(e) = &r.engine {
                    let _ = e.send(Event::Done);
                }
            }
            let report = complete || r.bytes - r.reported >= REPORT_EVERY;
            if report {
                r.reported = r.bytes;
            }
            (group, rank, r.hub, r.bytes, complete, report)
        };
        if report {
            self.report(group, rank, hub, delivered, complete);
        }
        // Budget freed: every rank here waiting for it may get grants now.
        self.grant_waiting();
        Ok(())
    }

    /// Grant to every rank on this host that has free ring slots.
    fn grant_waiting(self: &Arc<Self>) {
        let ranks: Vec<(u64, u32)> = {
            let st = self.state.lock();
            st.ranks
                .iter()
                .filter(|(_, r)| !r.free.is_empty() && !r.sources.is_empty())
                .map(|(k, _)| *k)
                .collect()
        };
        for (g, r) in ranks {
            self.grant(g, r);
        }
    }

    /// The incast budget: what this host lets sources have in flight at
    /// once toward its rings: `push-incast-mib`, else the fabric's read
    /// budget, or 64 MiB without a fabric.
    fn budget(&self) -> u64 {
        let Ok(v) = self.vfs() else { return 64 << 20 };
        match v.setting(nest_types::Setting::PushIncastMib) {
            0 => v.fabric().map_or(64 << 20, |f| f.incast_bytes()),
            mib => mib << 20,
        }
    }

    /// Grants of a rank each owing source always holds (`push-grant-floor`,
    /// at least 1).
    fn floor(&self) -> usize {
        self.vfs().map_or(1, |v| {
            v.setting(nest_types::Setting::PushGrantFloor).max(1) as usize
        })
    }

    fn report(self: &Arc<Self>, group: u64, rank: u32, hub: NodeId, bytes: u64, complete: bool) {
        let me = self.clone();
        tokio::spawn(async move {
            let _ = me
                .send(
                    hub,
                    PushMsg::Delivered {
                        group,
                        rank,
                        bytes,
                        complete,
                    },
                )
                .await;
        });
    }

    /// The engine released ring slot `slot`: free for a new credit.
    fn release(self: &Arc<Self>, group: u64, rank: u32, slot: u32) {
        {
            let mut st = self.state.lock();
            let Some(r) = st.ranks.get_mut(&(group, rank)) else {
                return;
            };
            if r.ring.as_ref().is_some_and(|ring| slot < ring.slots) && !r.free.contains(&slot) {
                r.free.push(slot);
                r.released += 1;
                r.last_release = Some(tokio::time::Instant::now());
            }
        }
        self.grant(group, rank);
    }

    /// A source's demand for `rank` (`Want`), and grants it hands back.
    fn want(
        self: &Arc<Self>,
        group: u64,
        rank: u32,
        source: Src,
        seq: u64,
        want: bool,
        returned: &[(u32, u64)],
    ) {
        let back = {
            let mut st = self.state.lock();
            let Some(r) = st.ranks.get_mut(&(group, rank)) else {
                return;
            };
            if r.wants.get(&source).is_none_or(|w| w.0 < seq) {
                r.wants.insert(source, (seq, want));
            }
            let back = r.give_back(source, returned);
            let b = r.ring.as_ref().map_or(0, |x| x.slot_bytes as u64);
            st.granted_bytes = st.granted_bytes.saturating_sub(b * back);
            back
        };
        if back > 0 {
            // Budget freed: other ranks here may get grants too.
            self.grant_waiting();
        } else {
            self.grant(group, rank);
        }
    }

    fn rank_done(self: &Arc<Self>, group: u64, rank: u32, slots: u64) {
        tracing::trace!(group, rank, slots, "push rank done");
        let report = {
            let mut st = self.state.lock();
            let Some(r) = st.ranks.get_mut(&(group, rank)) else {
                return;
            };
            r.expected = Some(slots);
            // Sources are done: no more credits needed.
            r.sources.clear();
            if r.filled == slots && !r.done_sent {
                r.done_sent = true;
                if let Some(e) = &r.engine {
                    let _ = e.send(Event::Done);
                }
                Some((r.hub, r.bytes))
            } else {
                None
            }
        };
        if let Some((hub, bytes)) = report {
            self.report(group, rank, hub, bytes, true);
        }
    }

    fn end_rank(&self, group: u64, rank: u32, reason: String) {
        let mut st = self.state.lock();
        let removed = st.remove_rank(group, rank);
        if let Some(r) = &removed
            && let Some(e) = &r.engine
            && !r.done_sent
        {
            let _ = e.send(Event::Failed {
                reason,
                missing: Vec::new(),
            });
        }
        drop(st); // Unregister the ring outside the lock.
    }

    /// `End` for `group`: drop this host's part of it.
    fn end_here(&self, group: u64, reason: &str) {
        let mut st = self.state.lock();
        let mut failed_ranks = Vec::new();
        let ranks: Vec<(u64, u32)> = st
            .ranks
            .keys()
            .filter(|(g, _)| *g == group)
            .copied()
            .collect();
        for k in ranks {
            let removed = st.remove_rank(k.0, k.1);
            if let Some(r) = removed
                && let Some(e) = r.engine
                && !r.done_sent
            {
                failed_ranks.push(k.1);
                let _ = e.send(Event::Failed {
                    reason: reason.to_string(),
                    missing: Vec::new(),
                });
            }
        }
        tracing::info!(group, %reason, ranks = ?failed_ranks, "push group ended here; ranks told");
        for ((g, _), s) in st.sources.iter_mut() {
            if *g == group {
                s.cancelled.get_or_insert_with(|| reason.to_string());
                s.notify.notify_waiters();
            }
        }
        st.early.retain(|(g, _, _), _| *g != group);
        if let Some(g) = st.hub.remove(&group) {
            let _ = g.engine.send(Event::Failed {
                reason: reason.to_string(),
                missing: Vec::new(),
            });
        }
    }

    // -------------------------------------------------------------- source

    fn stream(
        self: &Arc<Self>,
        group: u64,
        hub: NodeId,
        source: Src,
        patterns: Vec<Pattern>,
        files: Vec<SourceFile>,
        ranks: Vec<(NodeId, u32)>,
    ) {
        let notify = Arc::new(tokio::sync::Notify::new());
        {
            let mut st = self.state.lock();
            let mut credits: Vec<VecDeque<Grant>> = vec![VecDeque::new(); ranks.len()];
            for (r, c) in credits.iter_mut().enumerate() {
                *c = st
                    .early
                    .remove(&(group, source.store, r as u32))
                    .unwrap_or_default()
                    .into();
            }
            let n = ranks.len();
            st.sources.insert(
                (group, source.store),
                SourceState {
                    credits,
                    notify: notify.clone(),
                    cancelled: None,
                    src: source,
                    rank_hosts: ranks.iter().map(|(h, _)| *h).collect(),
                    // As a rank host assumes of a source it has not heard.
                    wants: vec![true; n],
                    legacy: vec![false; n],
                    want_seq: 0,
                },
            );
        }
        let me = self.clone();
        tokio::spawn(async move {
            let src = source;
            // Staging for RDMA writes, sized to the largest ring slot: one
            // per send in flight, one per rank being packed, and one per
            // slot set aside for a credit.
            let slot_max = ranks.iter().map(|(_, b)| *b as usize).max().unwrap_or(0);
            let staged = in_flight(slot_max) + ranks.len() + PARK;
            let pool = me
                .vfs()
                .ok()
                .and_then(|v| v.fabric())
                .and_then(|f| f.push_pool(staged as u32, slot_max).ok())
                .map(Arc::new);
            let counters = Arc::new(Counters::new(ranks.len()));
            let bufs = Buffers::new(READ_AHEAD, staged, me.buffered.clone());
            let mut s = Stream {
                hub,
                push: me.clone(),
                group,
                me: src,
                ranks,
                notify,
                open: Vec::new(),
                parked: Vec::new(),
                n_parked: 0,
                ahead: Vec::new(),
                told: Vec::new(),
                sent: Vec::new(),
                sends: tokio::task::JoinSet::new(),
                pool,
                bufs,
                counters: counters.clone(),
                waited: 0,
            };
            // What it has sent, to the hub every tick (the load's record).
            let ticker = {
                let (me2, c) = (me.clone(), counters.clone());
                tokio::spawn(async move {
                    let mut t = tokio::time::interval(crate::push_record::TICK);
                    loop {
                        t.tick().await;
                        let _ = me2.send(hub, c.msg(group, src)).await;
                        let times = me2.send(hub, c.times(group, src));
                        let _ = tokio::time::timeout(TIMES_WAIT, times).await;
                    }
                })
            };
            let failed = s.run(&patterns, files).await;
            ticker.abort();
            let _ = me.send(hub, counters.msg(group, src)).await;
            // Its last times, if the hub takes them at once: after
            // `SourceDone` the hub may have closed the load's record.
            let times = me.send(hub, counters.times(group, src));
            let _ = tokio::time::timeout(TIMES_WAIT, times).await;
            let slots = std::mem::take(&mut s.sent);
            // After a whole load its buffers are free before the hub hears
            // that it is done. After a cancelled one, reads still running in
            // blocking tasks each hold the `Buffers`, and with it all that
            // are kept, past `SourceDone`, until the last of them returns.
            drop(s);
            me.state.lock().sources.remove(&(group, src.store));
            let _ = me
                .send(
                    hub,
                    PushMsg::SourceDone {
                        group,
                        source: src,
                        slots,
                        failed,
                    },
                )
                .await;
        });
    }

    fn credit(self: &Arc<Self>, group: u64, store: StoreId, rank: u32, grants: Vec<Grant>) {
        let mut st = self.state.lock();
        match st.sources.get_mut(&(group, store)) {
            Some(s) => {
                let ri = rank as usize;
                if ri < s.credits.len() {
                    s.credits[ri].extend(grants);
                    s.notify.notify_waiters();
                    // Granted before its host heard this stream has nothing
                    // for the rank soon: handed back.
                    if !s.wants[ri] && !s.legacy[ri] && s.credits[ri].len() > KEEP {
                        let back = s.spare(ri);
                        s.want_seq += 1;
                        let (src, to, seq) = (s.src, s.rank_hosts[ri], s.want_seq);
                        drop(st);
                        self.send_want(group, src, rank, to, seq, false, back);
                    }
                }
            }
            None => st
                .early
                .entry((group, store, rank))
                .or_default()
                .extend(grants),
        }
    }

    /// A grant for `rank` if one is here; Err once the stream is cancelled.
    fn try_credit(&self, group: u64, store: StoreId, rank: u32) -> Result<Option<Grant>, String> {
        let mut st = self.state.lock();
        let s = st
            .sources
            .get_mut(&(group, store))
            .ok_or_else(|| "cancelled".to_string())?;
        if let Some(reason) = &s.cancelled {
            return Err(reason.clone());
        }
        Ok(s.credits[rank as usize].pop_front())
    }

    /// Tell `rank`'s host whether stream `src` has data for it soon; going
    /// quiet, it hands back its grants beyond `KEEP`.
    fn set_want(self: &Arc<Self>, group: u64, src: Src, rank: u32, want: bool) {
        let (to, seq, back) = {
            let mut st = self.state.lock();
            let Some(s) = st.sources.get_mut(&(group, src.store)) else {
                return;
            };
            let ri = rank as usize;
            if s.legacy[ri] || s.wants[ri] == want {
                return;
            }
            s.wants[ri] = want;
            s.want_seq += 1;
            let back = if want { Vec::new() } else { s.spare(ri) };
            (s.rank_hosts[ri], s.want_seq, back)
        };
        self.send_want(group, src, rank, to, seq, want, back);
    }

    /// Send a `Want`. A host that refuses it (an older sparknestd) keeps
    /// granting as before: the grants come back here, and it is not told
    /// again.
    #[allow(clippy::too_many_arguments)]
    fn send_want(
        self: &Arc<Self>,
        group: u64,
        src: Src,
        rank: u32,
        to: NodeId,
        seq: u64,
        want: bool,
        back: Vec<Grant>,
    ) {
        let me = self.clone();
        tokio::spawn(async move {
            let returned = back.iter().map(|g| (g.slot, g.seq)).collect();
            let m = PushMsg::Want {
                group,
                rank,
                source: src,
                seq,
                want,
                returned,
            };
            if let Err(e) = deliver_want(m, |m| me.send(to, m)).await {
                if !refused_demand(&e) {
                    tracing::warn!(group, rank, node = to.0, error = %e, "push demand failed");
                }
                if let Some(s) = me.state.lock().sources.get_mut(&(group, src.store)) {
                    s.want_failed(rank as usize, back, &e);
                }
            }
        });
    }

    // ----------------------------------------------------- engine sockets

    /// Serve one engine connection until it closes (its own threads: the
    /// socket is blocking).
    pub fn serve_engine(self: &Arc<Self>, conn: Conn) {
        let me = self.clone();
        let rt = tokio::runtime::Handle::current();
        std::thread::Builder::new()
            .name("push-engine".into())
            .spawn(move || me.engine_loop(conn, rt))
            .expect("thread");
    }

    fn engine_loop(self: Arc<Self>, conn: Conn, rt: tokio::runtime::Handle) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Event>();
        let conn = Arc::new(conn);
        let out = conn.clone();
        let writer = std::thread::Builder::new()
            .name("push-events".into())
            .spawn(move || write_events(&out, rx))
            .expect("thread");
        let mut owns_group: Option<u64> = None;
        let mut owns_rank: Option<(u64, u32)> = None;
        let mut group_started = false;
        let mut bad_request: Option<String> = None;
        loop {
            let (req, fd) = match conn.next_request() {
                Ok(Some(v)) => v,
                Ok(None) => break,
                Err(e) => {
                    if e.kind() == std::io::ErrorKind::InvalidData {
                        tracing::warn!(
                            error = %e,
                            group = ?owns_group,
                            rank = ?owns_rank,
                            "push socket request could not be decoded"
                        );
                        bad_request = Some(e.to_string());
                    }
                    break;
                }
            };
            let fresh = owns_group.is_none() && owns_rank.is_none();
            let ev = match req {
                Request::Create {
                    version: _,
                    ranks,
                    files,
                } if fresh => match rt.block_on(self.create(ranks, files, tx.clone())) {
                    Ok((group, token)) => {
                        owns_group = Some(group);
                        Some(Event::Created { group, token })
                    }
                    Err(e) => Some(Event::Refused(e.to_string())),
                },
                Request::Files(f) => owns_group
                    .ok_or_else(|| invalid("no group"))
                    .and_then(|g| {
                        if group_started {
                            return Err(invalid("already started"));
                        }
                        self.add_files(g, f)
                    })
                    .err()
                    .map(|e| Event::Refused(e.to_string())),
                Request::Patterns(p) => owns_group
                    .ok_or_else(|| invalid("no group"))
                    .and_then(|g| {
                        if group_started {
                            return Err(invalid("already started"));
                        }
                        self.add_plan(g, p, Vec::new())
                    })
                    .err()
                    .map(|e| Event::Refused(e.to_string())),
                Request::Entries(e) => owns_group
                    .ok_or_else(|| invalid("no group"))
                    .and_then(|g| {
                        if group_started {
                            return Err(invalid("already started"));
                        }
                        self.add_plan(g, Vec::new(), e)
                    })
                    .err()
                    .map(|e| Event::Refused(e.to_string())),
                Request::Start => match owns_group {
                    None => Some(Event::Refused("no group".into())),
                    Some(g) => {
                        group_started = true;
                        let (me, tx2) = (self.clone(), tx.clone());
                        rt.spawn(async move {
                            if let Err(e) = me.start(g).await {
                                let _ = tx2.send(Event::Refused(e.to_string()));
                                me.fail(g, e.to_string(), Vec::new()).await;
                            }
                        });
                        None
                    }
                },
                Request::Join {
                    version: _,
                    group,
                    token,
                    rank,
                    slots,
                    slot_bytes,
                } if fresh => {
                    let joined = fd
                        .ok_or_else(|| invalid("Join needs the ring's fd"))
                        .and_then(|fd| Ring::map(fd, slots, slot_bytes))
                        .and_then(|ring| {
                            rt.block_on(self.join(group, token, rank, ring, tx.clone()))
                        });
                    match joined {
                        Ok(()) => {
                            owns_rank = Some((group, rank));
                            None
                        }
                        Err(e) => Some(Event::Refused(e.to_string())),
                    }
                }
                Request::Release { slot } => {
                    if let Some((g, r)) = owns_rank {
                        let me = self.clone();
                        rt.spawn(async move { me.release(g, r, slot) });
                    }
                    None
                }
                _ => Some(Event::Refused("unexpected request".into())),
            };
            if let Some(e) = ev {
                let _ = tx.send(e);
            }
        }
        // The engine closed (or sent an undecodable frame): a coordinator
        // cancels its group, a rank that had not finished fails it.
        if let Some(g) = owns_group {
            let me = self.clone();
            let reason = if let Some(bad) = &bad_request {
                format!("bad push request: {bad}")
            } else {
                // A coordinator that gives up on a stalled load: say why it stalled.
                let why = {
                    let st = self.state.lock();
                    st.hub
                        .get(&g)
                        .filter(|h| h.streams && h.progress_at.elapsed() > STALL_NOTE)
                        .and_then(|h| {
                            h.stall_reason().map(|w| {
                                format!(
                                    "; no progress for {} s: {w}",
                                    h.progress_at.elapsed().as_secs()
                                )
                            })
                        })
                        .unwrap_or_default()
                };
                format!("the coordinator closed its socket{why}")
            };
            rt.spawn(async move { me.fail(g, reason, Vec::new()).await });
        }
        if let Some((g, r)) = owns_rank {
            let unfinished = {
                let mut st = self.state.lock();
                let rs = st.remove_rank(g, r);
                rs.and_then(|rs| (!rs.done_sent).then_some(rs.hub))
            };
            if let Some(hub) = unfinished {
                let me = self.clone();
                let reason = match &bad_request {
                    Some(bad) => format!("rank {r} sent a bad push request: {bad}"),
                    None => format!("rank {r} closed its socket"),
                };
                rt.spawn(async move {
                    let _ = me.send(hub, PushMsg::End { group: g, reason }).await;
                });
            }
        }
        drop(tx);
        let _ = writer.join();
    }
}

/// One source's pass over its files for a group.
/// A source's counters for one group, shared with its sends and ticker.
#[derive(Default)]
struct Counters {
    bytes: Vec<AtomicU64>,
    rdma: AtomicU64,
    rpc: AtomicU64,
    /// Slots to a rank on this host: no network.
    local: AtomicU64,
    /// A lane failure can flush many writes. Send one End per stream.
    ending: AtomicBool,
    /// Where the stream's task has spent its time, and what it waits for
    /// now. A lock taken once per wait and per read, and by each report.
    times: Mutex<TaskTimes>,
}

impl Counters {
    fn new(ranks: usize) -> Counters {
        Counters {
            bytes: (0..ranks).map(|_| AtomicU64::new(0)).collect(),
            ..Default::default()
        }
    }

    fn msg(&self, group: u64, source: Src) -> PushMsg {
        PushMsg::Sent {
            group,
            source,
            bytes: self
                .bytes
                .iter()
                .map(|b| b.load(Ordering::Relaxed))
                .collect(),
            rdma: self.rdma.load(Ordering::Relaxed),
            rpc: self.rpc.load(Ordering::Relaxed),
            local: self.local.load(Ordering::Relaxed),
        }
    }

    /// The task starts to wait for `what`.
    fn waiting(&self, what: Wait) {
        self.times.lock().running = Some((what, std::time::Instant::now()));
    }

    /// Its wait is over; how long it was, in nanoseconds.
    fn waited(&self) -> u64 {
        let mut t = self.times.lock();
        let Some((what, since)) = t.running.take() else {
            return 0;
        };
        let ns = since.elapsed().as_nanos() as u64;
        *t.of(what) += ns;
        ns
    }

    /// It packed a read for `ns` nanoseconds, its waits not counted.
    fn packed(&self, ns: u64) {
        self.times.lock().pack += ns;
    }

    /// The times so far, with the wait that runs now up to this moment: a
    /// source that hangs waiting shows what it waits for. That wait is
    /// added to its total only when it ends, so never twice.
    fn times(&self, group: u64, source: Src) -> PushMsg {
        // The wait's time so far is read while the lock is held: one that
        // ends meanwhile is in its total or in this, never in neither.
        let mut t = {
            let guard = self.times.lock();
            let mut t = *guard;
            if let Some((what, since)) = t.running {
                *t.of(what) += since.elapsed().as_nanos() as u64;
            }
            t
        };
        t.running = None;
        PushMsg::Times {
            group,
            source,
            times: crate::push_record::SourceTimes {
                read_wait_us: t.read / 1000,
                pack_us: t.pack / 1000,
                credit_wait_us: t.credit / 1000,
                send_wait_us: t.send / 1000,
            },
        }
    }
}

/// What a source's task waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wait {
    /// A read: its own, or after that failed the same bytes from another
    /// holder.
    Read,
    /// A rank host's credit.
    Credit,
    /// A send in flight: its place, its staging slot, or at the end of the
    /// stream its completion.
    Send,
}

/// A source's times in nanoseconds, and its wait in progress.
#[derive(Clone, Copy, Default)]
struct TaskTimes {
    read: u64,
    pack: u64,
    credit: u64,
    send: u64,
    running: Option<(Wait, std::time::Instant)>,
}

impl TaskTimes {
    fn of(&mut self, what: Wait) -> &mut u64 {
        match what {
            Wait::Read => &mut self.read,
            Wait::Credit => &mut self.credit,
            Wait::Send => &mut self.send,
        }
    }
}

/// How long a source waits for the hub to take its times: they are for
/// the record only, and must hold up neither its reports of what it sent
/// nor the end of its stream.
const TIMES_WAIT: Duration = Duration::from_millis(200);

struct Stream {
    hub: NodeId,
    push: Arc<Push>,
    group: u64,
    /// The store this stream reads, and this host.
    me: Src,
    /// Per rank: its host and slot size.
    ranks: Vec<(NodeId, u32)>,
    notify: Arc<tokio::sync::Notify>,
    /// Per rank: the slot being packed.
    open: Vec<Option<slot::Packer<SlotBuf>>>,
    /// Per rank: full slots waiting for a credit (buffer, payload bytes),
    /// and how many over all ranks (at most `PARK` once `flush` returns).
    parked: Vec<VecDeque<(SlotBuf, usize)>>,
    n_parked: usize,
    /// Per rank: reads within the next `WANT_AHEAD` that feed it, and
    /// whether its host was last told this stream wants it (`Want`).
    ahead: Vec<u32>,
    told: Vec<bool>,
    /// Slots sent per rank (counted when handed to a send).
    sent: Vec<u64>,
    /// Sends in flight (bounded by `in_flight`).
    sends: tokio::task::JoinSet<Result<(), String>>,
    /// Registered staging for RDMA sends, when this host has a fabric.
    pool: Option<Arc<nest_fabric::push::PushPool>>,
    /// What it reads into, and packs slots for its own host's ranks in.
    bufs: Arc<Buffers>,
    counters: Arc<Counters>,
    /// Nanoseconds this stream's task has waited (for a credit, or for a
    /// send in flight) since it last began packing a read: taken off that
    /// read's packing time.
    waited: u64,
}

/// Slot sends a source keeps in flight, at most: 8 capped a source near
/// 2.5 GB/s (each 1 MiB write waits a round trip) while its disk reads
/// several times that. Ranks' grants bound what reaches each port.
const IN_FLIGHT: usize = 32;
/// Registered staging a source keeps per group, at most.
const STAGING_BYTES: usize = 64 << 20;

/// Of `sources` (not empty), the one holding fewest grants; ties go to
/// the first from `from` on, so equal sources take turns.
fn fewest(sources: &[Src], held: &HashMap<Src, usize>, from: usize) -> Src {
    let n = sources.len();
    (0..n)
        .map(|k| sources[(from + k) % n])
        .min_by_key(|s| held.get(s).copied().unwrap_or(0))
        .expect("sources is not empty")
}

/// Sends in flight for slots of `slot_bytes`.
fn in_flight(slot_bytes: usize) -> usize {
    (STAGING_BYTES / slot_bytes.max(1)).clamp(2, IN_FLIGHT)
}

/// A file's reads, in order: its entries' ranges merged across small
/// gaps, cut into `READ_CHUNK`s.
fn reads_of(index: &FileEntries) -> Vec<(u64, u64)> {
    let mut merged: Vec<(u64, u64)> = Vec::new();
    for (a, b) in index.ranges() {
        match merged.last_mut() {
            Some(last) if a <= last.1.saturating_add(GAP) => last.1 = last.1.max(b),
            _ => merged.push((a, b)),
        }
    }
    merged
        .iter()
        .flat_map(|&(a, b)| {
            (a..b)
                .step_by(READ_CHUNK as usize)
                .map(move |at| (at, (at + READ_CHUNK).min(b)))
        })
        .collect()
}

/// A slot's memory while it is packed: registered staging when it is
/// bound for another host (packed in place, and the NIC sends it from
/// there), one of the load's own when it stays on this host, else plain.
enum SlotBuf {
    Staged(nest_fabric::push::PushSlot),
    Local(SlotMem),
    Plain(Vec<u8>),
}

impl AsRef<[u8]> for SlotBuf {
    fn as_ref(&self) -> &[u8] {
        match self {
            SlotBuf::Staged(s) => s.as_ref(),
            SlotBuf::Local(m) => m.as_ref(),
            SlotBuf::Plain(v) => v,
        }
    }
}

impl AsMut<[u8]> for SlotBuf {
    fn as_mut(&mut self) -> &mut [u8] {
        match self {
            SlotBuf::Staged(s) => s.as_mut(),
            SlotBuf::Local(m) => m.as_mut(),
            SlotBuf::Plain(v) => v,
        }
    }
}

impl Stream {
    /// Stream every file; the files that failed, by plan index.
    async fn run(&mut self, patterns: &[Pattern], files: Vec<SourceFile>) -> Vec<(u32, String)> {
        let n = self.ranks.len();
        self.open = (0..n).map(|_| None).collect();
        self.parked = (0..n).map(|_| VecDeque::new()).collect();
        self.ahead = vec![0; n];
        // As every rank host assumes of a stream it has not heard from.
        self.told = vec![true; n];
        self.sent = vec![0; n];
        let mut failed: Vec<(u32, String)> = Vec::new();
        let vfs = match self.push.vfs() {
            Ok(v) => v,
            Err(e) => return files.iter().map(|f| (f.index, e.to_string())).collect(),
        };
        // Each pattern's extent, checked once (plans hold millions of
        // entries over a few patterns).
        let extents: Vec<Option<nest_push::plan::Extent>> =
            patterns.iter().map(|p| p.check().ok()).collect();
        // Each file's entries by offset: each read visits only those that
        // read it.
        let index: Vec<FileEntries> = files
            .iter()
            .map(|f| FileEntries::new(&f.entries, &extents))
            .collect();
        // Every read of every file, in order, with `READ_AHEAD` in flight
        // while earlier ones are packed, across file boundaries: the disk
        // never waits for the packing, nor for the next file's open.
        let reads: Vec<(usize, u64, u64)> = index
            .iter()
            .enumerate()
            .flat_map(|(i, x)| reads_of(x).into_iter().map(move |(a, b)| (i, a, b)))
            .collect();
        // The ranks each read feeds: rank hosts are told `WANT_AHEAD` of
        // reads ahead which ranks this stream will need grants for.
        let feeds: Vec<Vec<u32>> = reads
            .iter()
            .map(|&(i, a, b)| {
                let mut rs: Vec<u32> = index[i].overlapping(a, b).map(|e| e.rank).collect();
                rs.sort_unstable();
                rs.dedup();
                rs
            })
            .collect();
        let (mut window_end, mut window_bytes) = (0usize, 0u64);
        // Each file is opened by its first read, and closed after its last.
        type Opened = Arc<std::sync::OnceLock<Result<crate::vfs::PushObject, String>>>;
        let mut objs: Vec<Opened> = files.iter().map(|_| Opened::default()).collect();
        let mut ahead: VecDeque<tokio::task::JoinHandle<Result<PushRead, String>>> =
            VecDeque::new();
        let mut next = 0;
        for (k, &(i, at, end)) in reads.iter().enumerate() {
            // The demand window: this read and those after it, up to
            // `WANT_AHEAD` bytes.
            while window_end < reads.len() && (window_end <= k || window_bytes < WANT_AHEAD) {
                let (_, a, b) = reads[window_end];
                window_bytes += b - a;
                for &r in &feeds[window_end] {
                    self.ahead[r as usize] += 1;
                }
                window_end += 1;
            }
            self.tell_wants();
            while next < reads.len() && ahead.len() < READ_AHEAD {
                let (fi, a, b) = reads[next];
                let (v, obj, f) = (vfs.clone(), objs[fi].clone(), &files[fi]);
                let (file, generation, store) = (f.file, f.generation, self.me.store);
                let bufs = self.bufs.clone();
                ahead.push_back(tokio::task::spawn_blocking(move || {
                    let o = obj
                        .get_or_init(|| {
                            v.push_open_from(store, file, generation)
                                .map_err(|e| e.to_string())
                        })
                        .as_ref()
                        .map_err(|e| e.clone())?;
                    o.read(a, (b - a) as usize, &bufs)
                        .map_err(|e| format!("reading: {e}"))
                }));
                next += 1;
            }
            self.counters.waiting(Wait::Read);
            let read = ahead
                .pop_front()
                .expect("a read in flight")
                .await
                .map_err(|e| e.to_string())
                .and_then(|r| r);
            self.counters.waited();
            if reads.get(k + 1).is_none_or(|r| r.0 != i) {
                objs[i] = Opened::default();
            }
            // The rest of a file that failed is skipped.
            if failed.last().is_some_and(|f| f.0 == files[i].index) {
                continue;
            }
            let read = match read {
                Err(why) if !self.cancelled() => {
                    let f = &files[i];
                    tracing::warn!(file = f.file.0, offset = at, %why, "push read failed; trying another holder");
                    self.counters.waiting(Wait::Read);
                    let other = vfs
                        .push_read_any(f.file, f.generation, at, (end - at) as usize)
                        .await;
                    self.counters.waited();
                    other.map_err(|e| format!("{why}; from another copy: {e}"))
                }
                other => other,
            };
            let packing = std::time::Instant::now();
            self.waited = 0;
            let packed = match read {
                Ok(buf) => self.pack(patterns, &index[i], at, end, &buf).await,
                Err(e) => Err(e),
            };
            // All of it but the waits within it: the copies, and whatever
            // else kept the task (a lock, a busy processor).
            let all = packing.elapsed().as_nanos() as u64;
            self.counters.packed(all.saturating_sub(self.waited));
            if let Err(e) = packed {
                failed.push((files[i].index, e));
                if self.cancelled() {
                    // Join posted writes below before reporting the failure.
                    break;
                }
            }
            window_bytes -= end - at;
            for &r in &feeds[k] {
                self.ahead[r as usize] -= 1;
            }
        }
        let mut last = Ok(());
        for r in 0..n as u32 {
            last = self.flush(r).await;
            if last.is_err() {
                break;
            }
        }
        if let Err(e) = last.and(self.drain(0).await) {
            failed.push((u32::MAX, e));
        }
        loop {
            self.counters.waiting(Wait::Send);
            let r = self.sends.join_next().await;
            self.counters.waited();
            let Some(r) = r else { break };
            if let Err(e) = r.map_err(|e| e.to_string()).and_then(|x| x) {
                failed.push((u32::MAX, e));
            }
        }
        failed
    }

    fn cancelled(&self) -> bool {
        let st = self.push.state.lock();
        st.sources
            .get(&(self.group, self.me.store))
            .is_none_or(|s| s.cancelled.is_some())
    }

    /// Pack one read's bytes (`buf`, file range `[at, end)`) into the
    /// slots of the ranks whose entries read it.
    async fn pack(
        &mut self,
        patterns: &[Pattern],
        index: &FileEntries,
        at: u64,
        end: u64,
        buf: &[u8],
    ) -> Result<(), String> {
        for e in index.overlapping(at, end) {
            let p = &patterns[e.pattern as usize];
            for (s, d, n) in RunWalk::new(p, e, at, end) {
                let off = (s - at) as usize;
                self.put(e.rank, d, &buf[off..off + n as usize]).await?;
            }
        }
        Ok(())
    }

    /// Pack `data` (for arena offset `dst` of rank `r`), sending slots as
    /// they fill.
    async fn put(&mut self, r: u32, mut dst: u64, mut data: &[u8]) -> Result<(), String> {
        let ri = r as usize;
        while !data.is_empty() {
            if self.open[ri].is_none() {
                let (host, len) = (self.ranks[ri].0, self.ranks[ri].1 as usize);
                let buf = match &self.pool {
                    _ if host == self.me.host => SlotBuf::Local(self.bufs.slot(len)),
                    Some(p) if len <= p.slot_bytes() => {
                        self.counters.waiting(Wait::Send);
                        let slot = p.acquire(len).await;
                        self.waited += self.counters.waited();
                        SlotBuf::Staged(slot)
                    }
                    _ => SlotBuf::Plain(vec![0u8; len]),
                };
                self.open[ri] = Some(slot::Packer::new(buf));
            }
            let s = self.open[ri].as_mut().expect("opened above");
            let took = s.push(dst, data);
            if took == 0 {
                self.flush(r).await?;
                continue;
            }
            data = &data[took..];
            dst += took as u64;
        }
        Ok(())
    }

    /// Rank `r`'s open slot is done (full, or the stream ends): set it
    /// aside, send every set-aside slot a credit allows, and wait for
    /// credits only once more than `PARK` are set aside. One rank slow to
    /// grant so holds up this stream's other ranks only when it is far
    /// behind, not at its first full slot (ADR-085).
    async fn flush(&mut self, r: u32) -> Result<(), String> {
        if let Some(s) = self.open[r as usize].take() {
            let (buf, payload, _) = s.finish();
            self.parked[r as usize].push_back((buf, payload));
            self.n_parked += 1;
        }
        self.drain(PARK).await
    }

    /// Send set-aside slots as credits come, until at most `keep` remain.
    async fn drain(&mut self, keep: usize) -> Result<(), String> {
        let notify = self.notify.clone();
        loop {
            // Before looking: a credit arriving meanwhile still wakes it.
            let woken = notify.notified();
            for ri in 0..self.parked.len() {
                while !self.parked[ri].is_empty() {
                    let Some(grant) = self.push.try_credit(self.group, self.me.store, ri as u32)?
                    else {
                        break;
                    };
                    let (buf, payload) = self.parked[ri].pop_front().expect("not empty");
                    self.n_parked -= 1;
                    self.send(ri as u32, buf, payload, grant).await?;
                }
            }
            self.tell_wants();
            if self.n_parked <= keep {
                return Ok(());
            }
            self.counters.waiting(Wait::Credit);
            let late = tokio::time::timeout(STALL, woken).await.is_err();
            self.waited += self.counters.waited();
            if late {
                return Err("no credit came".into());
            }
        }
    }

    /// Tell each rank's host whether this stream needs its grants: it does
    /// while a read in the window feeds the rank or a slot for it waits.
    fn tell_wants(&mut self) {
        for r in 0..self.told.len() {
            let want = self.ahead[r] > 0 || !self.parked[r].is_empty();
            if want != self.told[r] {
                self.told[r] = want;
                self.push.set_want(self.group, self.me, r as u32, want);
            }
        }
    }

    /// Send one slot of rank `r` into the ring slot `grant` names: by RDMA
    /// when possible, else by RPC.
    async fn send(
        &mut self,
        r: u32,
        buf: SlotBuf,
        payload: usize,
        grant: Grant,
    ) -> Result<(), String> {
        let ri = r as usize;
        let limit = in_flight(
            self.ranks
                .iter()
                .map(|(_, b)| *b as usize)
                .max()
                .unwrap_or(0),
        );
        while self.sends.len() >= limit {
            self.counters.waiting(Wait::Send);
            let res = self.sends.join_next().await;
            self.waited += self.counters.waited();
            if let Some(res) = res {
                res.map_err(|e| e.to_string())??;
            }
        }
        let (push, group, me, to) = (self.push.clone(), self.group, self.me, self.ranks[ri].0);
        let c = self.counters.clone();
        c.bytes[ri].fetch_add(payload as u64, Ordering::Relaxed);
        let hub = self.hub;
        self.sends.spawn(async move {
            let result = match buf {
                // This host's own rank: handed over in memory.
                SlotBuf::Local(mem) => {
                    c.local.fetch_add(1, Ordering::Relaxed);
                    let id = GrantId {
                        group,
                        rank: r,
                        slot: grant.slot,
                        seq: grant.seq,
                    };
                    return push
                        .arrive(Arrival::Rpc(id, me, mem.as_ref()))
                        .map_err(|e| format!("sending a slot: {e}"));
                }
                SlotBuf::Plain(_) if push.fail_lane.load(Ordering::Relaxed) => {
                    Err(PushWriteError::Posted(NestError::Unavailable(
                        "failed completion".into(),
                    )))
                }
                SlotBuf::Plain(v) if push.reject_posts.load(Ordering::Relaxed) => {
                    Err(PushWriteError::NotPosted(
                        NestError::Unavailable("post rejected".into()),
                        v,
                    ))
                }
                SlotBuf::Plain(v) => Ok(v),
                SlotBuf::Staged(slot) => {
                    match (&grant.target, push.vfs().ok().and_then(|v| v.fabric())) {
                        (Some(t), Some(f)) => {
                            // Tests for receivers with old sources (ADR-100):
                            // duplicate a write only after confirmed success.
                            let lost = push
                                .lose_acks
                                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                                    n.checked_sub(1)
                                })
                                .is_ok();
                            let copy = lost.then(|| slot.as_ref().to_vec());
                            match f.push_write(to, slot, t).await {
                                Ok(()) if !lost => {
                                    push.rdma_slots.fetch_add(1, Ordering::Relaxed);
                                    c.rdma.fetch_add(1, Ordering::Relaxed);
                                    return Ok(());
                                }
                                Ok(()) => Ok(copy.expect("copied above")),
                                Err(e) => Err(e),
                            }
                        }
                        _ => Ok(slot.as_ref().to_vec()),
                    }
                }
            };
            let bytes = match result {
                Ok(bytes) => bytes,
                Err(PushWriteError::NotPosted(e, bytes)) => {
                    tracing::debug!(error = %e, "RDMA push not posted, using RPC");
                    bytes
                }
                Err(e @ PushWriteError::Posted(_)) => {
                    // The stream can be waiting for credits this write will
                    // never return. Tell the hub now, before joining sends.
                    let reason = format!(
                        "source {} sending to rank {r} ({}): {e}",
                        push.name_of(me.host),
                        push.name_of(to),
                    );
                    if c.ending.swap(true, Ordering::Relaxed) {
                        return Err(reason);
                    }
                    let end = PushMsg::End {
                        group,
                        reason: reason.clone(),
                    };
                    if let Err(error) = push.send(hub, end).await {
                        tracing::warn!(group, %hub, %error, %reason, "source could not end push group");
                    }
                    return Err(reason);
                }
            };
            push.rpc_slots.fetch_add(1, Ordering::Relaxed);
            c.rpc.fetch_add(1, Ordering::Relaxed);
            push.send_bulk(
                to,
                PushMsg::Slot {
                    group,
                    rank: r,
                    source: me,
                    slot: grant.slot,
                    seq: grant.seq,
                    bytes,
                },
            )
            .await
            .map_err(|e| format!("sending a slot: {e}"))
        });
        self.sent[ri] += 1;
        Ok(())
    }
}

/// RDMA landings, from the fabric's completion thread (a plain thread:
/// the runtime to hand work to is captured here).
pub(crate) struct Landings(std::sync::Weak<Push>, tokio::runtime::Handle);

impl nest_fabric::push::PushSink for Landings {
    fn landed(&self, token: u32, _len: u32) {
        let Some(p) = self.0.upgrade() else { return };
        tracing::trace!(token, "push landed");
        // Off the completion thread: checking takes locks and may send.
        self.1.spawn(async move {
            let delay = p.landing_delay_ms.load(Ordering::Relaxed);
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            if let Err(e) = p.arrive(Arrival::Rdma(token)) {
                tracing::warn!(error = %e, token, "bad push slot");
            }
        });
    }
}

/// The `service::PUSH` handler.
struct PushService(std::sync::Weak<Push>);

impl nest_rpc::Handler for PushService {
    fn call(
        &self,
        peer: NodeId,
        body: bytes::Bytes,
    ) -> BoxFuture<'static, Result<bytes::Bytes, String>> {
        let p = self.0.clone();
        async move {
            let m: PushMsg = nest_rpc::decode(&body).map_err(|e| e.to_string())?;
            let Some(p) = p.upgrade() else {
                return Err("shutting down".to_string());
            };
            let r: Result<(), String> = p.on_msg(peer, m).await.map_err(|e| e.to_string());
            nest_rpc::encode(&r)
                .map(bytes::Bytes::from)
                .map_err(|e| e.to_string())
        }
        .boxed()
    }
}

impl nest_fabric::tcp::MessageSink for PushService {
    fn message(&self, peer: NodeId, data: Vec<u8>) -> BoxFuture<'static, NestResult<()>> {
        let p = self.0.clone();
        async move {
            let m: PushMsg = nest_rpc::decode(&data).map_err(|e| invalid(e.to_string()))?;
            let p = p
                .upgrade()
                .ok_or_else(|| NestError::Unavailable("shutting down".into()))?;
            p.on_msg(peer, m).await
        }
        .boxed()
    }
}

/// Send an engine its events until its channel or its socket closes. Any
/// failed send closes the socket: the engine would wait for that event, and
/// `engine_loop`'s receive for an engine that only stopped reading. The
/// group ends there.
fn write_events(conn: &Conn, mut events: tokio::sync::mpsc::UnboundedReceiver<Event>) {
    use std::io::ErrorKind::{BrokenPipe, ConnectionReset};
    while let Some(event) = events.blocking_recv() {
        if let Err(e) = conn.send_event(&event) {
            if !matches!(e.kind(), BrokenPipe | ConnectionReset) {
                tracing::warn!(error = %e, "push event not sent; closing the engine's socket");
            }
            conn.shutdown();
            return;
        }
    }
}

fn out_of_resources(e: &std::io::Error) -> bool {
    use nix::errno::Errno::{EMFILE, ENFILE, ENOBUFS, ENOMEM};
    e.raw_os_error().is_some_and(|n| {
        [EMFILE, ENFILE, ENOBUFS, ENOMEM].contains(&nix::errno::Errno::from_raw(n))
    })
}

/// Listen for engines on `path` (`@name`: abstract) until the process
/// ends. Only this process's uid and root may connect (ADR-063 §8).
pub fn listen(push: Arc<Push>, path: &str) -> std::io::Result<()> {
    let l = nest_push::client::Listener::bind(path)?;
    let uid = nix::unistd::getuid().as_raw();
    let rt = tokio::runtime::Handle::current();
    std::thread::Builder::new()
        .name("push-listen".into())
        .spawn(move || {
            let _rt = rt.enter();
            loop {
                let conn = match l.accept() {
                    Ok(c) => c,
                    // No memory or file descriptors just then: the waiting
                    // engine and later ones still need this listener.
                    Err(e) if out_of_resources(&e) => {
                        tracing::warn!(error = %e, "push socket accept failed; trying again");
                        std::thread::sleep(Duration::from_millis(250));
                        continue;
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "push socket accept failed");
                        return;
                    }
                };
                match conn.peer() {
                    Ok((_, u, _)) if u == uid || u == 0 => push.serve_engine(conn),
                    Ok((pid, u, _)) => tracing::warn!(
                        pid,
                        uid = u,
                        "push socket: refused a connection from another user"
                    ),
                    Err(_) => {}
                }
            }
        })?;
    Ok(())
}

/// A lane error that says nothing about the message itself (the lane or
/// its peer went away), rather than the receiver's answer.
fn is_lane_failure(e: &NestError) -> bool {
    matches!(e, NestError::Io(m) if m.contains("outcome unknown"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn times_of(c: &Counters) -> crate::push_record::SourceTimes {
        let src = Src::host(NodeId(1));
        match c.times(1, src) {
            PushMsg::Times { times, .. } => times,
            other => panic!("{other:?}"),
        }
    }

    /// A report taken while the task waits has that wait up to now; once
    /// the wait is over it is counted once, not again on top.
    #[test]
    fn a_wait_in_progress_is_reported_and_never_counted_twice() {
        let c = Counters::new(1);
        c.waiting(Wait::Credit);
        std::thread::sleep(Duration::from_millis(30));
        let during = times_of(&c);
        assert!(during.credit_wait_us >= 30_000, "{during:?}");
        assert_eq!(
            (during.read_wait_us, during.send_wait_us, during.pack_us),
            (0, 0, 0)
        );
        let ns = c.waited();
        let after = times_of(&c);
        assert_eq!(after.credit_wait_us, ns / 1000);
        assert!(after.credit_wait_us >= during.credit_wait_us);
        assert!(
            after.credit_wait_us < 2 * during.credit_wait_us + 20_000,
            "{after:?}"
        );
        // No wait runs now: time passing adds nothing, nor does a second end.
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(c.waited(), 0);
        assert_eq!(times_of(&c), after);
        // Each kind to its own total, packing beside them.
        c.waiting(Wait::Read);
        c.waited();
        c.waiting(Wait::Send);
        std::thread::sleep(Duration::from_millis(2));
        c.packed(7_000_000);
        let last = times_of(&c);
        assert!(
            last.send_wait_us >= 2_000 && last.pack_us == 7_000,
            "{last:?}"
        );
        assert_eq!(last.credit_wait_us, after.credit_wait_us);
    }

    fn rank_slot() -> RankSlot {
        RankSlot {
            hub: NodeId(1),
            token: 0,
            arena: 0,
            ring: None,
            engine: None,
            filled: 0,
            expected: None,
            bytes: 0,
            reported: 0,
            free: Vec::new(),
            granted: HashMap::new(),
            floor: Default::default(),
            floor_n: 1,
            budget: 64 << 20,
            next_seq: 0,
            rdma: None,
            sources: Vec::new(),
            wants: HashMap::new(),
            landed_from: HashMap::new(),
            owed: HashMap::new(),
            next: 0,
            done_sent: false,
            group_progress: 0,
            joined_at: None,
            released: 0,
            last_release: None,
        }
    }

    /// An engine that stopped reading but keeps its socket open: the send
    /// gives EPIPE, and the daemon's receive ends too.
    #[test]
    fn a_half_closed_engine_ends_the_daemons_receive() {
        let (engine, daemon) = Conn::pair().unwrap();
        daemon.set_timeout(Some(Duration::from_secs(10))).unwrap();
        nix::sys::socket::shutdown(
            std::os::fd::AsRawFd::as_raw_fd(&engine.fd()),
            nix::sys::socket::Shutdown::Read,
        )
        .unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(Event::Done).unwrap();
        write_events(&daemon, rx);
        assert!(daemon.next_request().unwrap().is_none());
        drop(engine);
    }

    #[test]
    fn accept_goes_on_only_after_a_lack_of_memory_or_descriptors() {
        let e = std::io::Error::from_raw_os_error;
        for n in [libc::EMFILE, libc::ENFILE, libc::ENOBUFS, libc::ENOMEM] {
            assert!(out_of_resources(&e(n)));
        }
        assert!(!out_of_resources(&e(libc::EBADF)));
        assert!(!out_of_resources(&std::io::Error::other("x")));
    }

    /// An event the socket refuses closes it on both sides, after the
    /// events before it.
    #[test]
    fn an_event_that_cannot_be_sent_closes_the_engines_socket() {
        let (engine, daemon) = Conn::pair().unwrap();
        engine.set_timeout(Some(Duration::from_secs(10))).unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(Event::Joined).unwrap();
        // Over net.core.wmem_max on any host: EMSGSIZE.
        tx.send(Event::Refused("x".repeat(64 << 20))).unwrap();
        tx.send(Event::Done).unwrap();
        write_events(&daemon, rx);
        assert_eq!(engine.event().unwrap(), Some(Event::Joined));
        assert_eq!(engine.event().unwrap(), None);
        assert!(daemon.next_request().unwrap().is_none());
    }

    #[tokio::test]
    async fn retry_only_demand_without_grants_or_decode_refusal() {
        for (returned, error, attempts) in [
            (vec![], "outcome unknown", 2),
            (vec![(0, 7)], "outcome unknown", 1),
            (vec![], DECODE_REFUSAL, 1),
        ] {
            let msg = PushMsg::Want {
                group: 2,
                rank: 0,
                source: Src::host(NodeId(3)),
                seq: 9,
                want: false,
                returned,
            };
            let wire = nest_rpc::encode(&msg).unwrap();
            let mut sent = 0;
            let result = deliver_want(msg, |m| {
                assert_eq!(nest_rpc::encode(&m).unwrap(), wire);
                sent += 1;
                std::future::ready(if sent == 1 {
                    Err(NestError::Unavailable(error.into()))
                } else {
                    Ok(())
                })
            })
            .await;
            assert_eq!(sent, attempts);
            assert_eq!(result.is_ok(), attempts == 2);
        }
    }

    #[tokio::test]
    async fn lost_want_reply_never_restores_a_reassigned_grant() {
        let src = Src::host(NodeId(2));
        for refused in [false, true] {
            let mut rank = rank_slot();
            let mut source = SourceState {
                src,
                rank_hosts: vec![NodeId(1)],
                wants: vec![false],
                legacy: vec![false],
                want_seq: 1,
                cancelled: None,
                notify: Arc::new(tokio::sync::Notify::new()),
                credits: vec![VecDeque::new()],
            };
            for slot in 0..=KEEP as u32 {
                rank.granted.insert(slot, (src, 7));
                source.credits[0].push_back(Grant {
                    slot,
                    seq: 7,
                    target: None,
                });
            }
            let back = source.spare(0);
            let slot = back[0].slot;
            let error = if refused {
                NestError::Unavailable(
                    "remote error: encoding error: Serde Deserialization Error".into(),
                )
            } else {
                assert_eq!(rank.give_back(src, &[(slot, 7)]), 1);
                rank.granted
                    .insert(rank.free.pop().unwrap(), (Src::host(NodeId(3)), 8));
                NestError::Unavailable("outcome unknown".into())
            };
            let notify = source.notify.clone();
            let waiting = notify.notified();
            source.want_failed(0, back, &error);
            tokio::time::timeout(Duration::from_secs(1), waiting)
                .await
                .unwrap();
            assert_eq!(source.legacy[0], refused);
            assert_eq!(
                source.cancelled,
                (!refused).then(|| format!("push demand to node 1 failed: {error}"))
            );
            assert_eq!(source.credits[0].iter().any(|g| g.slot == slot), refused);
            for g in &source.credits[0] {
                assert_eq!(rank.granted[&g.slot], (src, g.seq));
            }
        }
    }

    #[test]
    fn an_archive_can_use_its_second_gateway() {
        let mut f = files(1, 10, &[1]).pop().unwrap();
        let store = StoreId(crate::local::ARCHIVE_STORE_BASE);
        f.copies = [2, 3, 4]
            .map(|i| {
                (
                    Src {
                        store,
                        host: NodeId(i),
                    },
                    1,
                )
            })
            .to_vec();
        assert!(f.reachable(&[NodeId(3), NodeId(4)].into()));
        assert_eq!(
            f.holders,
            vec![Src {
                store,
                host: NodeId(3)
            }]
        );
    }

    #[test]
    fn join_reply_precedes_immediate_slots_and_refusal_discards_them() {
        for accepted in [true, false] {
            let mut st = State::default();
            let (engine, mut events) = tokio::sync::mpsc::unbounded_channel();
            let (tx, pending) = tokio::sync::mpsc::unbounded_channel();
            let mut rank = rank_slot();
            rank.engine = Some(tx);
            st.ranks.insert((1, 0), rank);
            // Start won the race against the Joined RPC reply.
            let filled = Event::Filled { slot: 0, len: 4096 };
            st.ranks[&(1, 0)]
                .engine
                .as_ref()
                .unwrap()
                .send(filled.clone())
                .unwrap();
            let reply = accepted
                .then_some(())
                .ok_or_else(|| invalid("no such group"));
            let state = Mutex::new(st);
            let result = State::finish_join(&state, (1, 0), 0, pending, engine, reply);
            let st = state.into_inner();
            if accepted {
                result.unwrap();
                st.ranks[&(1, 0)]
                    .engine
                    .as_ref()
                    .unwrap()
                    .send(Event::Done)
                    .unwrap();
                assert_eq!(events.try_recv().unwrap(), Event::Joined);
                assert_eq!(events.try_recv().unwrap(), filled);
                assert_eq!(events.try_recv().unwrap(), Event::Done);
            } else {
                assert!(result.is_err());
                assert!(!st.ranks.contains_key(&(1, 0)));
                assert!(events.try_recv().is_err());
            }
        }
    }

    #[test]
    fn progress_requires_a_new_byte_count_from_the_hub_and_a_live_rank() {
        let mut rank = rank_slot();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        rank.engine = Some(tx);
        rank.progress(NodeId(2), 10, 100);
        rank.progress(NodeId(1), 0, 100);
        assert!(rx.try_recv().is_err());
        rank.progress(NodeId(1), 10, 100);
        assert_eq!(
            rx.try_recv().unwrap(),
            Event::Progress {
                done: 10,
                total: 100
            }
        );
        rank.progress(NodeId(1), 10, 100);
        rank.progress(NodeId(1), 9, 100);
        assert!(rx.try_recv().is_err());
        rank.progress(NodeId(1), 11, 100);
        assert_eq!(
            rx.try_recv().unwrap(),
            Event::Progress {
                done: 11,
                total: 100
            }
        );
        rank.done_sent = true;
        rank.progress(NodeId(1), 12, 100);
        assert!(rx.try_recv().is_err());
        assert_eq!(rank.group_progress, 11);
    }

    /// A finished source's grants stay granted, so not re-granted, until
    /// every slot it sent has landed: its last writes are in the ring
    /// before the rank host hands their landings on, and a slot granted
    /// again meanwhile would take a late landing for another source's fill
    /// while that one writes over it.
    #[test]
    fn a_finished_sources_grants_come_back_only_once_its_slots_landed() {
        let (a, b) = (Src::host(NodeId(2)), Src::host(NodeId(3)));
        let mut r = rank_slot();
        r.sources = vec![a, b];
        // a holds slots 0..3, b slot 3; a has landed one slot so far.
        for (slot, s) in [(0, a), (1, a), (2, a), (3, b)] {
            r.granted.insert(slot, (s, slot as u64));
        }
        r.landed_from.insert(a, 1);
        // The hub drops a before its count arrives: nothing comes back.
        r.sources = vec![b];
        assert!(r.reclaimable().is_empty());
        // a sent 3: two of its landings are still on their way.
        r.owed.insert(a, 3);
        assert!(r.reclaimable().is_empty());
        // One lands (slot 0): still one owed.
        r.granted.remove(&0);
        r.landed_from.insert(a, 2);
        assert!(r.reclaimable().is_empty());
        // The last lands (slot 1): a's unused grant (slot 2) comes back,
        // and b's, still streaming, stays.
        r.granted.remove(&1);
        r.landed_from.insert(a, 3);
        assert_eq!(r.reclaimable(), vec![2]);
    }

    /// The budget's grants go only to sources with data for the rank soon
    /// (or never heard from); one that went quiet hands its grants back.
    #[test]
    fn only_sources_wanting_a_rank_get_its_budget() {
        let (a, b, c) = (
            Src::host(NodeId(2)),
            Src::host(NodeId(3)),
            Src::host(NodeId(4)),
        );
        let mut r = rank_slot();
        r.sources = vec![a, b, c];
        r.wants.insert(a, (1, true));
        r.wants.insert(b, (1, false));
        assert_eq!(
            r.wanting(),
            vec![a, c],
            "c never said: it still gets grants"
        );
        // b had grants 0 (budget) and 1 (floor), and a grant 2.
        r.granted.insert(0, (b, 10));
        r.granted.insert(1, (b, 11));
        r.floor.insert(1);
        r.granted.insert(2, (a, 12));
        // b hands back 0 and 1, and names a stale grant and a's: ignored.
        let budgeted = r.give_back(b, &[(0, 10), (1, 11), (2, 12), (5, 3)]);
        assert_eq!(budgeted, 1, "only slot 0 took budget");
        let mut free = r.free.clone();
        free.sort();
        assert_eq!(free, vec![0, 1]);
        assert!(r.floor.is_empty());
        assert_eq!(r.granted.get(&2), Some(&(a, 12)));
    }

    /// Bytes each rank has received when the slowest source finishes its
    /// first `upto` files, simulated as `reorder` does.
    fn received_at(order: &[Vec<usize>], frb: &[u64], ranks: usize, upto: usize) -> Vec<u64> {
        let mut got = vec![0; ranks];
        for fs in order {
            for &f in fs.iter().take(upto) {
                for (r, g) in got.iter_mut().enumerate() {
                    *g += frb[f * ranks + r];
                }
            }
        }
        got
    }

    #[test]
    fn reordered_sources_feed_every_rank_together() {
        // Two sources, four ranks: plan order has each file feed one rank,
        // rank by rank (dense layers in rank order), so both sources start
        // on rank 0 and rank 3 waits for the end.
        let ranks = 4;
        let n = 16;
        let mut frb = vec![0u64; n * ranks];
        for f in 0..n {
            frb[f * ranks + f * ranks / n] = 10;
        }
        let sizes = vec![10u64; n];
        let plan: Vec<Vec<usize>> = vec![(0..n).step_by(2).collect(), (1..n).step_by(2).collect()];
        let mut order = plan.clone();
        reorder(&mut order, &frb, ranks, &sizes, &[1.0, 1.0], 0);
        assert_eq!(order, plan, "lookahead 0 keeps plan order");
        // A quarter of the way in, plan order has fed rank 0 only.
        assert_eq!(received_at(&order, &frb, ranks, 2), vec![40, 0, 0, 0]);
        reorder(&mut order, &frb, ranks, &sizes, &[1.0, 1.0], 8);
        assert_eq!(received_at(&order, &frb, ranks, 2), vec![10, 10, 10, 10]);
        // Every file is still streamed once, by the source holding it.
        for (s, fs) in order.iter().enumerate() {
            let mut a = fs.clone();
            a.sort();
            assert_eq!(a, plan[s]);
        }
    }

    #[test]
    fn a_reorder_window_never_looks_past_its_lookahead() {
        // One source, two ranks; rank 1's only file is last. A window of 2
        // cannot reach it until the end.
        let ranks = 2;
        let mut frb = vec![0u64; 6 * ranks];
        for f in 0..5 {
            frb[f * ranks] = 1;
        }
        frb[5 * ranks + 1] = 1;
        let mut order = vec![(0..6).collect::<Vec<_>>()];
        reorder(&mut order, &frb, ranks, &[1; 6], &[1.0], 2);
        assert_eq!(order[0][..4], [0, 1, 2, 3]);
        let mut order = vec![(0..6).collect::<Vec<_>>()];
        reorder(&mut order, &frb, ranks, &[1; 6], &[1.0], 6);
        assert_eq!(order[0][1], 5, "{order:?}");
    }

    #[test]
    fn reordering_a_large_plan_takes_well_under_a_second() {
        // 3,000 files on 8 sources to 8 ranks, every file feeding every
        // rank unevenly; the largest lookahead.
        let (n, ranks, sources) = (3_000usize, 8usize, 8usize);
        let frb: Vec<u64> = (0..n * ranks)
            .map(|i| (i as u64 * 2_654_435_761) % 1_000)
            .collect();
        let sizes: Vec<u64> = (0..n)
            .map(|f| frb[f * ranks..(f + 1) * ranks].iter().sum())
            .collect();
        let mut order: Vec<Vec<usize>> = (0..sources)
            .map(|s| (s..n).step_by(sources).collect())
            .collect();
        let max = nest_types::Setting::PushReorderLookahead.range().1 as usize;
        let t = std::time::Instant::now();
        reorder(&mut order, &frb, ranks, &sizes, &[1.0; 8], max);
        let ms = t.elapsed().as_millis();
        assert_eq!(order.iter().map(|o| o.len()).sum::<usize>(), n);
        assert!(ms < 1_000, "{ms} ms");
    }

    fn files(n: usize, size: u64, holders: &[u64]) -> Vec<Resolved> {
        (0..n)
            .map(|i| Resolved {
                file: FileId(i as u64 + 1),
                generation: Generation(1),
                size,
                copies: Vec::new(),
                holders: holders.iter().map(|h| Src::host(NodeId(*h))).collect(),
            })
            .collect()
    }

    fn bytes(files: &[Resolved], to: &[Src]) -> HashMap<u64, u64> {
        let mut b = HashMap::new();
        for (f, s) in files.iter().zip(to) {
            *b.entry(s.store.0).or_default() += f.size;
        }
        b
    }

    #[test]
    fn without_rates_bytes_balance() {
        let f = files(12, 10, &[1, 2, 3]);
        let b = bytes(&f, &assign(&f, NodeId(1), &HashMap::new()));
        assert_eq!(b, HashMap::from([(1, 40), (2, 40), (3, 40)]));
    }

    #[test]
    fn faster_disks_carry_more_and_finish_together() {
        // Two disks twice as fast as the other four (rhea and moa against
        // the 5.6 GB/s Sparks).
        let rates: HashMap<StoreId, u64> = [(1, 6), (2, 6), (3, 6), (4, 6), (5, 12), (6, 12)]
            .into_iter()
            .map(|(n, r)| (StoreId(n), r))
            .collect();
        let f = files(80, 1, &[1, 2, 3, 4, 5, 6]);
        let b = bytes(&f, &assign(&f, NodeId(1), &rates));
        for n in 1..=4 {
            assert_eq!(b[&n], 10, "{b:?}");
        }
        assert_eq!(b[&5], 20, "{b:?}");
        assert_eq!(b[&6], 20, "{b:?}");
    }

    #[test]
    fn unknown_rates_count_at_the_median_and_own_copy_wins_ties() {
        let rates = HashMap::from([(StoreId(2), 10), (StoreId(3), 0)]);
        let f = files(1, 5, &[2, 1, 3]);
        assert_eq!(assign(&f, NodeId(1), &rates), vec![Src::host(NodeId(1))]);
    }

    #[test]
    fn a_source_slow_to_fill_its_grants_gets_no_more_until_others_catch_up() {
        let [slow, a, b] = [1, 2, 3].map(|n| Src::host(NodeId(n)));
        let sources = [slow, a, b];
        let mut held = HashMap::from([(slow, 0), (a, 0), (b, 0)]);
        // Grant 30 while only the fast sources fill theirs: the slow one
        // stops at an even share, however long it holds them.
        for k in 0..30 {
            let s = fewest(&sources, &held, k);
            *held.get_mut(&s).unwrap() += 1;
            if s != slow {
                *held.get_mut(&s).unwrap() -= 1;
            }
        }
        assert_eq!(held[&slow], 1, "{held:?}");
        // Equal sources take turns.
        let held = HashMap::new();
        let turns: Vec<Src> = (0..3).map(|k| fewest(&sources, &held, k)).collect();
        assert_eq!(turns, sources);
    }

    #[test]
    fn an_archive_is_a_stream_of_its_own_beside_its_gateways_store() {
        // Host 1 holds half the files on its own store; the other half are
        // only in an archive host 1 is the gateway of: two streams.
        let archive = Src {
            store: StoreId(crate::local::ARCHIVE_STORE_BASE),
            host: NodeId(1),
        };
        let mut f = files(4, 10, &[1]);
        for r in &mut f[2..] {
            r.holders = vec![archive];
        }
        let to = assign(&f, NodeId(1), &HashMap::from([(StoreId(1), 10)]));
        assert_eq!(to[..2], [Src::host(NodeId(1)); 2]);
        assert_eq!(to[2..], [archive; 2]);
    }

    #[test]
    fn a_hosts_disks_are_streams_of_their_own_at_their_own_rates() {
        // Host 1 has its live store and two disks, each twice a Spark's
        // speed; hosts 2 and 3 one disk each. Every file is everywhere.
        let d = |k| Src {
            store: NodeId(1).disk_store(k),
            host: NodeId(1),
        };
        let mut f = files(70, 1, &[1, 2, 3]);
        for r in &mut f {
            r.holders.extend([d(1), d(2)]);
        }
        let rates = HashMap::from([
            (StoreId(1), 10),
            (NodeId(1).disk_store(1), 20),
            (NodeId(1).disk_store(2), 20),
            (StoreId(2), 10),
            (StoreId(3), 10),
        ]);
        let b = bytes(&f, &assign(&f, NodeId(2), &rates));
        assert_eq!(b[&1], 10, "{b:?}");
        assert_eq!(b[&NodeId(1).disk_store(1).0], 20, "{b:?}");
        assert_eq!(b[&NodeId(1).disk_store(2).0], 20, "{b:?}");
        assert_eq!(b[&2], 10, "{b:?}");
        assert_eq!(b[&3], 10, "{b:?}");
    }

    fn bare_push() -> Push {
        Push {
            vfs: std::sync::Weak::new(),
            state: Mutex::new(State::default()),
            next_group: AtomicU64::new(1),
            landings: std::sync::OnceLock::new(),
            rdma_slots: AtomicU64::new(0),
            rpc_slots: AtomicU64::new(0),
            lose_acks: AtomicU64::new(0),
            fail_lane: AtomicBool::new(false),
            reject_posts: AtomicBool::new(false),
            landing_delay_ms: AtomicU64::new(0),
            times_delay_ms: AtomicU64::new(0),
            slow_plans: Default::default(),
            buffered: Default::default(),
        }
    }

    #[tokio::test]
    async fn add_files_appends_in_order_and_rejects_unknown_or_started_groups() {
        let p = bare_push();
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let now = tokio::time::Instant::now();
        p.state.lock().hub.insert(
            7,
            HubGroup {
                ranks: vec![RankSpec {
                    rank: 0,
                    host: "n1".into(),
                    arena_bytes: 4096,
                }],
                rank_hosts: vec![NodeId(1)],
                files: vec!["/f0.bin".into()],
                patterns: Vec::new(),
                entries: Vec::new(),
                engine: tx,
                joined: HashMap::new(),
                joined_notify: Arc::new(tokio::sync::Notify::new()),
                streaming: Vec::new(),
                sources: Vec::new(),
                slots: vec![0],
                failed: Vec::new(),
                total: 0,
                delivered: vec![0],
                complete: vec![false],
                progress_at: now,
                started: false,
                streams: false,
                t0: now,
                last_sent: HashMap::new(),
                rings: HashMap::new(),
                owing: Vec::new(),
                no_progress: Default::default(),
                told_progress: Default::default(),
                logged_at: now,
            },
        );
        // Unknown group is refused.
        let err = p.add_files(99, vec!["/x.bin".into()]).unwrap_err();
        assert!(err.to_string().contains("no such group"), "{err}");

        // Multiple batches append in order after Create's initial files.
        p.add_files(7, vec!["/f1.bin".into(), "/f2.bin".into()])
            .unwrap();
        p.add_files(7, Vec::new()).unwrap();
        p.add_files(7, vec!["/f3.bin".into()]).unwrap();
        assert_eq!(
            p.state.lock().hub[&7].files,
            vec!["/f0.bin", "/f1.bin", "/f2.bin", "/f3.bin"]
        );

        // Once started, both non-empty and empty batches are refused without mutation.
        p.state.lock().hub.get_mut(&7).unwrap().started = true;
        for batch in [vec!["/late.bin".into()], Vec::new()] {
            let err = p.add_files(7, batch).unwrap_err();
            assert!(err.to_string().contains("already started"), "{err}");
        }
        assert_eq!(
            p.state.lock().hub[&7].files,
            vec!["/f0.bin", "/f1.bin", "/f2.bin", "/f3.bin"]
        );
    }
}
