//! A daemon that is killed while it recovers from a host crash, at every
//! step of the recovery (#1381): started again, the recovery completes, the
//! most advanced metadata wins and no copy is lost.
//!
//! The recovering hosts are processes of their own (this test binary, run as
//! [`host`]), so the kill is a real one. The cluster before the power cut
//! and the checks after the recovery run in process.

use nest_data::vfs::oflags;
use nest_testkit::{TestCluster, fast_tuning, sparknestd};
use nest_types::*;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The steps of the host whose metadata seeds the new group, in order.
const SEED: &[&str] = &[
    "marked",
    "decided",
    "written down",
    "seed ready",
    "raft.sqlite",
    "meta.sqlite",
    "moved aside",
    "installed",
    "raft started",
    "founded",
    "compacted",
    "learners added",
    "expanded",
    "caught up",
    "object moved",
    "checked",
];

/// The steps of every other host that takes part.
const OTHER: &[&str] = &[
    "marked",
    "decided",
    "written down",
    "seed ready",
    "raft.sqlite",
    "meta.sqlite",
    "moved aside",
    "installed",
    "raft started",
    "caught up",
    "checked",
];

/// Not a test: one host's daemon, started by [`Host::start`]. Ends itself
/// with SIGKILL at the step `NEST_KILL_AT`, and waits at the step the file
/// beside its config names ([`hold`]).
#[test]
#[ignore = "a host of the other tests here"]
fn host() {
    let Ok(cfg) = std::env::var("NEST_HOST_CONFIG") else {
        return;
    };
    let cfg: sparknestd::config::Config =
        toml::from_str(&std::fs::read_to_string(cfg).unwrap()).unwrap();
    let mut tuning = fast_tuning();
    tuning.boot_id = Some(std::env::var("NEST_HOST_BOOT").unwrap());
    // Longer than a killed daemon stays away here: a re-found that starts
    // without the host is another case, and loses what only that one knew.
    tuning.recovery_grace = Duration::from_secs(4);
    nest_testkit::init_tracing();
    nest_raft::step::on_step(|step| {
        println!("step: {step}");
        if std::env::var("NEST_KILL_AT").is_ok_and(|s| s == step) {
            nix::sys::signal::raise(nix::sys::signal::SIGKILL).unwrap();
        }
        let hold = PathBuf::from(std::env::var("NEST_HOST_CONFIG").unwrap()).with_extension("hold");
        while std::fs::read_to_string(&hold).is_ok_and(|s| s == step) {
            std::thread::sleep(Duration::from_millis(50));
        }
    });
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut term =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
        // The host's last run may still be closing its sockets.
        for _ in 0..200 {
            match tokio::net::TcpListener::bind(cfg.node.listen).await {
                Ok(_) => break,
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
        let node =
            match sparknestd::Node::start(cfg, b"testkit-secret".to_vec(), tuning, false).await {
                Ok(n) => n,
                Err(e) => {
                    println!("refused: {e:#}");
                    std::process::exit(1);
                }
            };
        println!("RUNNING");
        let stop = async {
            term.recv().await;
        };
        if let Err(e) = node.run(stop).await {
            println!("ended: {e:#}");
            std::process::exit(1);
        }
        println!("stopped");
    });
    std::process::exit(0);
}

/// Host `id` waits at `step`, until the file returned is removed.
fn hold(c: &TestCluster, id: u64, step: &str) -> PathBuf {
    let hold = c.state_dir(id).with_extension("hold");
    std::fs::write(&hold, step).unwrap();
    hold
}

/// A host whose daemon runs as a process. Killed when dropped.
struct Host {
    /// Where the log of its current run begins.
    from: usize,
    /// Another release's daemon to run instead of this build's.
    older: Option<PathBuf>,
    cfg: PathBuf,
    log: PathBuf,
    boot: String,
    child: Child,
}

impl Host {
    fn start(c: &TestCluster, id: u64, kill_at: Option<&str>) -> Host {
        Self::start_in(c, id, c.boot_id(id), kill_at)
    }

    /// Start it in the kernel boot `boot`.
    fn start_in(c: &TestCluster, id: u64, boot: String, kill_at: Option<&str>) -> Host {
        let dir = c.state_dir(id);
        let cfg = dir.with_extension("toml");
        let mut config = c.node_config(id);
        config.node.counters_listen = Some("127.0.0.1:0".parse().unwrap());
        // On real hosts the config also names members without a vote.
        for &i in c.running().iter().filter(|i| c.is_offgrid(**i)) {
            if !config.cluster.members.iter().any(|m| m.id == NodeId(i)) {
                config.cluster.members.push(sparknestd::config::Member {
                    id: NodeId(i),
                    name: format!("n{i}"),
                    addr: c.node(i).rpc.local_addr(),
                    voter: false,
                    lanes: None,
                    lan: None,
                });
            }
        }
        std::fs::write(&config.cluster.secret_file, b"testkit-secret").unwrap();
        std::fs::write(&cfg, toml::to_string(&config).unwrap()).unwrap();
        let log = dir.with_extension("log");
        let from = std::fs::metadata(&log).map_or(0, |m| m.len() as usize);
        let child = Self::spawn(&cfg, &log, &boot, kill_at);
        Host {
            from,
            older: None,
            cfg,
            log,
            boot,
            child,
        }
    }

    fn spawn(cfg: &PathBuf, log: &PathBuf, boot: &str, kill_at: Option<&str>) -> Child {
        let log = std::fs::File::options()
            .create(true)
            .append(true)
            .open(log)
            .unwrap();
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", "host", "--ignored", "--nocapture"])
            .env("NEST_HOST_CONFIG", cfg)
            .env("NEST_HOST_BOOT", boot)
            .env_remove("NEST_KILL_AT")
            .stdin(Stdio::null())
            .stderr(log.try_clone().unwrap())
            .stdout(log);
        if let Some(s) = kill_at {
            cmd.env("NEST_KILL_AT", s);
        }
        cmd.spawn().unwrap()
    }

    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    /// Start the daemon again (after a kill, or as systemd does after an
    /// error).
    fn again(&mut self) {
        self.kill();
        self.from = self.text().len();
        self.child = match &self.older {
            None => Self::spawn(&self.cfg, &self.log, &self.boot, None),
            Some(bin) => {
                let log = std::fs::File::options().append(true).open(&self.log);
                Command::new(bin)
                    .arg("--config")
                    .arg(&self.cfg)
                    .env("RUST_LOG", "sparknestd=info,openraft=error")
                    .stdin(Stdio::null())
                    .stdout(log.unwrap())
                    .spawn()
                    .unwrap()
            }
        };
    }

    fn ended(&mut self) -> bool {
        self.child.try_wait().unwrap().is_some()
    }

    fn runs(&self) -> bool {
        self.said("RUNNING") || self.said("sparknestd running")
    }

    /// Whether a line of its current run ends with `what`.
    fn said(&self, what: &str) -> bool {
        self.text()[self.from..].lines().any(|l| l.ends_with(what))
    }

    /// The log of all its runs.
    fn text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap()
    }

    async fn says(&self, what: &str) {
        let mut limit = Limit::new(IN_TIME);
        loop {
            let said = self.said(what);
            limit.check(&format!("it says {what:?}"), said, || on_disk(self));
            if said {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn signal(&self, s: nix::sys::signal::Signal) {
        let pid = nix::unistd::Pid::from_raw(self.child.id() as i32);
        nix::sys::signal::kill(pid, s).unwrap();
    }

    async fn stop(mut self) {
        self.signal(nix::sys::signal::SIGTERM);
        let end = Instant::now() + Duration::from_secs(20);
        while !self.ended() {
            assert!(Instant::now() < end, "a daemon does not stop");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.kill();
    }
}

/// The logs of a case's hosts, printed when it fails.
struct Logs(String, Vec<PathBuf>);

impl Logs {
    fn of(case: impl Into<String>, hosts: &[Host]) -> Logs {
        Logs(case.into(), hosts.iter().map(|h| h.log.clone()).collect())
    }
}

impl Drop for Logs {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let mut t = String::new();
            for log in &self.1 {
                t += &format!("== {}: {}\n", self.0, log.display());
                t += &std::fs::read_to_string(log).unwrap_or_default();
            }
            eprintln!("{t}");
        }
    }
}

/// Most waits take under 5 s. With some 300 runnable threads on 64 cores one
/// took 85 s: the hosts missed heartbeats and elected again and again.
const IN_TIME: Duration = Duration::from_secs(120);

/// How long a case that missed its time goes on, to tell whether it was
/// late or stuck. It fails either way.
const LATE: Duration = Duration::from_secs(180);

/// Fails a wait that took more than `limit`: at once if it is `over`, else
/// once `LATE` has passed too. `state` is printed when the limit is passed.
struct Limit(Instant, Duration, bool);

impl Limit {
    fn new(limit: Duration) -> Limit {
        Limit(Instant::now(), limit, false)
    }

    fn check(&mut self, what: &str, over: bool, state: impl Fn() -> String) {
        let t = self.0.elapsed();
        if t > self.1 && !self.2 {
            self.2 = true;
            eprintln!("NOT IN TIME: {what}\n{}", state());
        }
        if self.2 && over {
            panic!("LATE, not stuck: {what} after {t:?}");
        }
        assert!(t < self.1 + LATE, "STUCK: {what}\n{}", state());
    }
}

/// What a host's files say: marker, position, incarnation, vote, voters, and
/// the last line of its log.
fn on_disk(h: &Host) -> String {
    let dir = h.cfg.with_extension("");
    let get = |db: &str, q: &str| -> Option<Vec<u8>> {
        let c = nest_meta::open_read(&dir.join(db)).ok()?;
        c.query_row(q, [], |r| r.get(0)).ok()
    };
    let meta = |k: &str| {
        get(
            "meta.sqlite",
            &format!("SELECT v FROM sm_state WHERE k='{k}'"),
        )
    };
    type Members = openraft::alias::StoredMembershipOf<nest_raft::TypeConfig>;
    let members = meta("membership").and_then(|b| postcard::from_bytes::<Members>(&b).ok());
    let vote = get("raft.sqlite", "SELECT v FROM state WHERE k='vote'");
    let text = h.text();
    format!(
        "{}: marker {}, applied {:?}, incarnation {:?}, vote {:?}, voters {:?}, last line {:?}",
        dir.display(),
        std::fs::read_to_string(dir.join("run.json")).unwrap_or_default(),
        nest_raft::seed::applied_of(&dir.join("meta.sqlite")),
        meta("refound_id").map(|b| String::from_utf8_lossy(&b).into_owned()),
        vote.and_then(|b| postcard::from_bytes::<nest_raft::Vote>(&b).ok()),
        members.map(|m| m.membership().get_joint_config().clone()),
        text.lines().last(),
    )
}

/// Wait until every host serves. One that ends by itself is started again,
/// as systemd does.
async fn all_run(hosts: &mut [Host]) {
    let mut limit = Limit::new(IN_TIME);
    loop {
        let up = hosts.iter().filter(|h| h.runs()).count();
        let what = format!("{up} of {} hosts serve", hosts.len());
        limit.check(&what, up == hosts.len(), || {
            hosts.iter().map(on_disk).collect::<Vec<_>>().join("\n")
        });
        if up == hosts.len() {
            return;
        }
        for h in hosts.iter_mut() {
            if h.ended() {
                h.again();
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Wait until `h` has ended itself at its step.
async fn killed(h: &mut Host, step: &str) {
    let mut limit = Limit::new(IN_TIME);
    loop {
        let ended = h.ended();
        limit.check(&format!("the step {step:?}"), ended, || on_disk(h));
        if ended {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        h.said(&format!("step: {step}")),
        "ended before the step {step:?}"
    );
}

/// Wait until one of `hosts` has ended itself at its step, and a moment for
/// the others: some steps are the seed's alone, or need a majority.
async fn one_killed(hosts: &mut [Host], step: &str) {
    let mut limit = Limit::new(IN_TIME);
    loop {
        let ended = hosts.iter_mut().any(|h| h.ended());
        limit.check(&format!("a host's step {step:?}"), ended, || {
            hosts.iter().map(on_disk).collect::<Vec<_>>().join("\n")
        });
        if ended {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
}

async fn serving(c: &TestCluster) {
    let mut limit = Limit::new(IN_TIME);
    let up = |i: &u64| c.node(*i).data.caught_up() && c.node(*i).data.session().is_some();
    loop {
        let all = c.running().iter().all(up);
        limit.check("the hosts serve in process", all, || {
            let state = |i: &u64| format!("n{i}: up {}, {:?}", up(i), c.node(*i).meta.metrics());
            c.running().iter().map(state).collect::<Vec<_>>().join("\n")
        });
        if all {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A file named and filled `name` whose only copy is on `node`.
async fn write_file(c: &TestCluster, node: u64, name: &str) {
    let v = c.node(node).vfs.clone();
    let (a, fh, _) = v
        .create(FileId::ROOT, name.as_bytes(), 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v.write(fh, 0, name.as_bytes().to_vec()).await.unwrap();
    v.release(fh, None).await;
    c.eventually("stable", IN_TIME, |c| {
        c.attr(node, a.id)
            .is_some_and(|x| x.gen_state == GenState::Stable)
    })
    .await;
}

async fn read_file(c: &TestCluster, node: u64, f: FileId) -> Vec<u8> {
    let v = c.node(node).vfs.clone();
    let (fh, _) = v.open(f, 0).await.unwrap();
    let b = v.read(fh, 0, 1 << 16).await.unwrap();
    v.release(fh, None).await;
    b
}

/// An object on the stopped host `id` that no metadata knows.
fn stray(c: &TestCluster, id: u64) {
    let key = nest_store::ObjectKey::new(FileId(7_000_000 + id), Generation(1));
    let store = nest_store::ObjectStore::open(&c.state_dir(id)).unwrap();
    std::fs::create_dir_all(store.path(key).parent().unwrap()).unwrap();
    std::fs::write(store.path(key), format!("stray {id}")).unwrap();
}

/// Every file is readable on every host, the stray objects of `strays` are
/// in `/.lost+found`, and no host is held.
async fn check(c: &TestCluster, files: &[&str], strays: &[u64]) {
    serving(c).await;
    c.converge().await;
    let inc = c.node(1).meta.incarnation();
    for i in c.running() {
        assert_eq!(c.node(i).meta.incarnation(), inc, "n{i}");
        assert!(
            !c.state_dir(i).join(nest_data::HOLD_FILE).exists(),
            "n{i} is held"
        );
        for name in files {
            let f = c.lookup(i, FileId::ROOT, name);
            let f = f.unwrap_or_else(|| panic!("n{i} does not know {name}"));
            assert_eq!(read_file(c, i, f).await, name.as_bytes(), "n{i} {name}");
        }
    }
    for id in strays {
        // By its bytes: a recovery that ends between moving the object and
        // recording it finds it again under the id it moved it to.
        let mut found = 0;
        if let Some(lf) = c.lookup(1, FileId::ROOT, ".lost+found") {
            for (_, run) in c.node(1).vfs.readdir(lf, 0, 64).unwrap() {
                let dir = c
                    .lookup(1, run.id, &format!("n{id}"))
                    .and_then(|d| c.lookup(1, d, "unknown"));
                let Some(dir) = dir else { continue };
                for (_, f) in c.node(1).vfs.readdir(dir, 0, 64).unwrap() {
                    if f.name != b"."
                        && f.name != b".."
                        && read_file(c, 1, f.id).await == format!("stray {id}").as_bytes()
                    {
                        found += 1;
                    }
                }
            }
        }
        assert_eq!(found, 1, "the stray object of n{id} is kept");
    }
    write_file(c, 1, "after").await;
}

/// `n` hosts, each with a file only it holds. Host 2 has written `late`
/// after the last point the other disks kept, so only its metadata names it.
/// Then the power fails on `cut`; the others were stopped before.
async fn power_cut(n: u64, cut: &[u64]) -> TestCluster {
    let mut c = TestCluster::start_on_own_ports(n).await;
    serving(&c).await;
    for i in 1..=n {
        write_file(&c, i, &format!("on{i}")).await;
    }
    c.converge().await;
    for i in 1..=n {
        c.stop(i).await;
    }
    let mut disks = vec![];
    for &i in cut.iter().filter(|i| **i != 2) {
        disks.push((i, c.save_disk(i)));
    }
    c.restart_many(cut).await;
    serving(&c).await;
    write_file(&c, 2, "late").await;
    for (i, d) in &disks {
        c.power_loss(*i, Some(d)).await;
    }
    c.power_loss(2, None).await;
    for &i in &[1, 2] {
        stray(&c, i);
    }
    c
}

/// After a power cut on `cut`, kill the daemons of `victims` at `step`, let
/// the others go on for a while, and start them again; with `cut_again` the
/// power failed once more, on every host.
async fn full_outage(cut: Vec<u64>, victims: Vec<u64>, step: &'static str, cut_again: bool) {
    let mut c = power_cut(3, &cut).await;
    let mut hosts: Vec<Host> = cut
        .iter()
        .map(|&i| Host::start(&c, i, victims.contains(&i).then_some(step)))
        .collect();
    let _logs = Logs::of(format!("{victims:?} at {step:?}"), &hosts);
    if victims.len() == 1 {
        let v = cut.iter().position(|i| *i == victims[0]).unwrap();
        killed(&mut hosts[v], step).await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        hosts[v].again();
    } else {
        one_killed(&mut hosts, step).await;
        for h in &mut hosts {
            h.kill();
            if cut_again {
                h.boot += "-again";
            }
        }
        for h in &mut hosts {
            h.again();
        }
    }
    all_run(&mut hosts).await;
    for h in hosts {
        h.stop().await;
    }
    c.restart_many(&cut).await;
    if !cut.contains(&3) {
        serving(&c).await;
        c.restart(3).await;
    }
    check(&c, &["on1", "on2", "on3", "late"], &[1, 2]).await;
}

/// The seed host is killed while it founds the new group and does not come
/// back. The others wait for it; restarted, a majority re-founds without it,
/// one that still waits notices and joins, and so does the seed host later.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_seed_host_does_not_come_back() {
    let all = [1, 2, 3, 4, 5];
    let mut c = power_cut(5, &all).await;
    let mut hosts: Vec<Host> = all
        .iter()
        .map(|&i| Host::start(&c, i, (i == 2).then_some("founded")))
        .collect();
    let _logs = Logs::of("the seed host is gone", &hosts);
    killed(&mut hosts[1], "founded").await;
    let mut seed = hosts.remove(1);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(hosts.iter().all(|h| !h.runs()));
    for h in &mut hosts[1..] {
        h.again();
    }
    all_run(&mut hosts).await;
    assert!(
        hosts[0]
            .text()
            .contains("refused: the cluster was re-founded without this host")
    );
    seed.again();
    hosts.push(seed);
    all_run(&mut hosts).await;
    for h in hosts {
        h.stop().await;
    }
    c.restart_many(&all).await;
    check(&c, &["on1", "on2", "on3", "on4", "on5"], &[1, 2]).await;
}

/// Host 2 stops while it founds plan P, and hosts 1 and 3 re-found the
/// cluster as Q without it and go on. The power fails on them, and host 2 is
/// back first, still at P: nobody goes back to P. With one of the others
/// only, host 2 gives P up, as both are needed.
async fn outdated_plan_of_the_seed_host(both: bool) {
    let all = [1, 2, 3];
    let mut c = power_cut(3, &all).await;
    let mut hosts: Vec<Host> = all
        .iter()
        .map(|&i| Host::start(&c, i, (i == 2).then_some("founded")))
        .collect();
    let _logs = Logs::of(format!("outdated plan of the seed host, {both}"), &hosts);
    killed(&mut hosts[1], "founded").await;
    let mut seed = hosts.remove(1);
    for h in &mut hosts {
        h.again();
    }
    all_run(&mut hosts).await;
    for h in hosts {
        h.stop().await;
    }
    c.restart_many(&[1, 3]).await;
    serving(&c).await;
    write_file(&c, 1, "on Q").await;
    c.converge().await;
    c.power_loss(1, None).await;
    c.power_loss(3, None).await;
    seed.again();
    seed.says("step: founded").await;
    let mut hosts = vec![seed, Host::start(&c, 1, None)];
    if both {
        hosts.push(Host::start(&c, 3, None));
    }
    all_run(&mut hosts).await;
    for h in hosts {
        h.stop().await;
    }
    c.restart_many(if both { &all } else { &all[..2] }).await;
    if !both {
        serving(&c).await;
        c.restart(3).await;
    }
    check(&c, &["on1", "on2", "on3", "on Q"], &[1, 2]).await;
}

/// The other way round: host 2, the seed of plan P, is killed with its seed
/// built. Host 1 waits for it, cut off from the others (its process is
/// stopped), who re-found the cluster as Q; host 2 joins them and takes
/// writes. After a power cut host 2 sees host 1 only, still at P.
async fn outdated_plan_of_another_host() {
    let all = [1, 2, 3, 4, 5];
    let mut c = power_cut(5, &all).await;
    let mut hosts: Vec<Host> = all
        .iter()
        .map(|&i| Host::start(&c, i, (i == 2).then_some("seed ready")))
        .collect();
    let _logs = Logs::of("outdated plan of another host", &hosts);
    killed(&mut hosts[1], "seed ready").await;
    let cut_off = hosts.remove(0);
    cut_off.says("step: written down").await;
    cut_off.signal(nix::sys::signal::SIGSTOP);
    for h in &mut hosts[1..] {
        h.again();
    }
    all_run(&mut hosts[1..]).await;
    hosts[0].again();
    all_run(&mut hosts).await;
    for h in hosts {
        h.stop().await;
    }
    let left = c.state_dir(2).join("refound").exists();
    c.restart_many(&all[1..]).await;
    serving(&c).await;
    write_file(&c, 2, "on Q").await;
    c.converge().await;
    for i in 2..=5 {
        c.power_loss(i, None).await;
    }
    cut_off.signal(nix::sys::signal::SIGCONT);
    let two = Host::start(&c, 2, None);
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert!(!two.said("step: decided"), "two of five hosts went ahead");
    let mut hosts = vec![cut_off, two];
    hosts.extend((3..=5).map(|i| Host::start(&c, i, None)));
    all_run(&mut hosts).await;
    for h in hosts {
        h.stop().await;
    }
    c.restart_many(&all).await;
    check(&c, &["on1", "on2", "on3", "on4", "on5", "on Q"], &[1, 2]).await;
    assert!(!left, "the copy of an outdated seed was still there");
}

/// No host goes back to a plan the cluster has gone on from.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_outdated_plan_stays_dead() {
    let boxed = |f| -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> { f };
    run_cases(vec![
        (
            "the seed host is behind, all return".into(),
            boxed(Box::pin(outdated_plan_of_the_seed_host(true))),
        ),
        (
            "the seed host is behind, one returns".into(),
            boxed(Box::pin(outdated_plan_of_the_seed_host(false))),
        ),
        (
            "another host is behind".into(),
            boxed(Box::pin(outdated_plan_of_another_host())),
        ),
    ])
    .await;
}

/// A leader cut off from the other voters goes on naming itself, and a
/// member without a vote still follows it. The others re-found the cluster;
/// the leader comes back into sight while they do. It is no reason for them
/// to give the new cluster up.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_former_leader_stops_no_refound() {
    let mut c = TestCluster::start_on_own_ports(3).await;
    serving(&c).await;
    for i in 1..=3 {
        write_file(&c, i, &format!("on{i}")).await;
    }
    c.converge().await;
    c.add_offgrid(4).await;
    c.converge().await;
    let leader = c.wait_leader().await;
    let others: Vec<u64> = (1..=3).filter(|i| *i != leader).collect();
    for &i in &others {
        c.node(leader).rpc.filter().block(NodeId(i));
        c.node(4).rpc.filter().block(NodeId(i));
    }
    let mut holds = vec![];
    for &i in &others {
        c.power_loss(i, None).await;
        holds.push(hold(&c, i, "founded"));
    }
    let mut hosts: Vec<Host> = others.iter().map(|&i| Host::start(&c, i, None)).collect();
    let _logs = Logs::of("former leader", &hosts);
    let end = Instant::now() + Duration::from_secs(20);
    // Both have left the old cluster; until then they may go back to it.
    while !hosts.iter().any(|h| h.said("step: founded"))
        || !hosts.iter().all(|h| h.said("step: raft started"))
    {
        assert!(Instant::now() < end, "the others do not re-found");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for i in [leader, 4] {
        assert_eq!(c.node(i).meta.leader(), Some(NodeId(leader)), "n{i}");
        c.node(i).rpc.filter().unblock_all();
    }
    tokio::time::sleep(Duration::from_secs(6)).await;
    for h in &hosts {
        assert!(!h.text().contains("refused: "), "{}", h.text());
    }
    for h in &holds {
        std::fs::remove_file(h).unwrap();
    }
    all_run(&mut hosts).await;
    for i in [4, leader] {
        c.stop(i).await;
    }
    // The former leader returns to the cluster that runs now.
    let mut back = vec![Host::start(&c, leader, None)];
    all_run(&mut back).await;
    for h in back.into_iter().chain(hosts) {
        h.stop().await;
    }
    c.restart_many(&[1, 2, 3]).await;
    assert!(c.node(1).meta.incarnation().is_some());
    check(&c, &["on1", "on2", "on3"], &[]).await;
}

/// One voter of three is off, one crashed: it is the one the leader lacks
/// for a majority, so it must not wait for one. A member without a vote is
/// there too.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_crashed_host_and_the_leader_make_a_majority() {
    let mut c = TestCluster::start_on_own_ports(3).await;
    serving(&c).await;
    c.add_offgrid(4).await;
    let leader = c.wait_leader().await;
    let mut others = (1..=3).filter(|i| *i != leader);
    let (crashed, off) = (others.next().unwrap(), others.next().unwrap());
    write_file(&c, crashed, "on the crashed host").await;
    c.converge().await;
    c.stop(off).await;
    c.power_loss(crashed, None).await;
    let mut hosts = [Host::start(&c, crashed, None)];
    let _logs = Logs::of("crashed host", &hosts);
    all_run(&mut hosts).await;
    write_file(&c, leader, "after").await;
    let [h] = hosts;
    h.stop().await;
    c.restart(crashed).await;
    serving(&c).await;
    c.converge().await;
    let f = c.lookup(leader, FileId::ROOT, "on the crashed host");
    let got = read_file(&c, leader, f.unwrap()).await;
    assert_eq!(got, b"on the crashed host");
}

/// The requests and answers of the META service, by their place there.
#[derive(serde::Serialize)]
enum Ask {
    Propose(nest_raft::Request),
    ReadIndex,
}

/// Unscoped like 0.10.3, with its original Info and META wire layouts.
async fn legacy_client(incarnation: Option<String>) -> nest_rpc::Rpc {
    let rpc = nest_rpc::Rpc::bind(nest_rpc::RpcConfig {
        node: NodeId(9),
        cluster: "testkit".into(),
        secret: b"testkit-secret".to_vec(),
        listen: "127.0.0.1:0".parse().unwrap(),
        connect_timeout: Duration::from_secs(1),
    })
    .await
    .unwrap();
    #[derive(serde::Serialize)]
    enum Greeting {
        Info(sparknestd::recovery::Info),
    }
    let mut response = nest_rpc::encode(&Greeting::Info(sparknestd::recovery::Info {
        version: "0.10.3".into(),
        raft_format: nest_raft::RAFT_FORMAT,
        phase: sparknestd::recovery::Phase::Running { leader: None },
        incarnation,
        accepted: None,
        committed: false,
        seed: None,
        refounds: None,
        carries_learners: false,
        rejoin_state: sparknestd::recovery::RejoinState::Unknown,
    }))
    .unwrap();
    // 0.10.3 Info ends at seed, before `refounds`, `carries_learners` and `rejoin_state`.
    assert_eq!(response.pop(), Some(0));
    assert_eq!(response.pop(), Some(0));
    assert_eq!(response.pop(), Some(0));
    rpc.register(
        nest_rpc::service::HELLO,
        Arc::new(move |_: NodeId, _: bytes::Bytes| {
            let response = response.clone();
            Box::pin(async move { Ok(bytes::Bytes::from(response)) })
                as futures::future::BoxFuture<'static, Result<bytes::Bytes, String>>
        }),
    );
    rpc
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_client_cannot_read_or_write_across_a_refound() {
    let c = TestCluster::start_on_own_ports(3).await;
    serving(&c).await;
    let leader = c.wait_leader().await;
    let meta = &c.node(leader).meta;
    let setting = nest_types::Setting::SmallFileMib.name();
    let settings = || nest_meta::query::settings(&meta.open_reader().unwrap()).unwrap();
    let before = settings();
    let stale = Some("older-group".to_string());
    assert_ne!(meta.incarnation(), stale);
    for incarnation in [stale, meta.incarnation()] {
        let same = incarnation == meta.incarnation();
        let rpc = legacy_client(incarnation).await;
        rpc.set_peer(NodeId(leader), c.node(leader).rpc.local_addr());
        let write = nest_raft::Request {
            client: 9,
            seq: 1,
            cmd: nest_meta::Command::SetSetting {
                name: setting.into(),
                value: Some(7),
            },
        };
        for (req, tag) in [(Ask::ReadIndex, 1), (Ask::Propose(write), 0)] {
            let reply = rpc
                .call(
                    NodeId(leader),
                    nest_rpc::service::META,
                    nest_rpc::encode(&req).unwrap().into(),
                    Duration::from_secs(3),
                )
                .await;
            if same {
                assert_eq!(reply.unwrap()[0], tag);
            } else {
                let e = reply.unwrap_err();
                assert_eq!(e, nest_rpc::RpcError::NoService(nest_rpc::service::META));
                assert!(e.not_delivered());
            }
        }
        if same {
            assert!(settings().contains(&(setting.into(), 7)));
        } else {
            assert_eq!(settings(), before);
        }
        rpc.shutdown();
    }
}

/// While the seed host is the only voter of the new group it is a majority
/// by itself. It answers no client then, though its Raft would.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_group_of_one_answers_no_client() {
    const NO_QUORUM: u8 = 3;

    let all = [1, 2, 3];
    let c = power_cut(3, &all).await;
    let held = hold(&c, 2, "founded");
    let mut hosts: Vec<Host> = all.iter().map(|&i| Host::start(&c, i, None)).collect();
    let _logs = Logs::of("group of one", &hosts);
    hosts[1].says("step: founded").await;
    // The client must identify as a member of the group under test so
    // that the proposal reaches the founding guard.
    let db = nest_meta::open_read(&c.state_dir(2).join("meta.sqlite")).unwrap();
    let incarnation = nest_raft::seed::refound_of(&db).unwrap();
    drop(db);
    assert!(incarnation.is_some());
    let rpc = legacy_client(incarnation).await;
    rpc.set_peer(NodeId(2), c.node_config(2).node.listen);
    let write = nest_raft::Request {
        client: 9,
        seq: 1,
        cmd: nest_meta::Command::SetSetting {
            name: nest_types::Setting::SmallFileMib.name().into(),
            value: Some(7),
        },
    };
    for ask in [Ask::ReadIndex, Ask::Propose(write)] {
        let body = nest_rpc::encode(&ask).unwrap();
        let answer = rpc
            .call(
                NodeId(2),
                nest_rpc::service::META,
                body.into(),
                Duration::from_secs(3),
            )
            .await
            .unwrap();
        assert_eq!(answer[0], NO_QUORUM, "{answer:?}");
    }
    std::fs::remove_file(held).unwrap();
    all_run(&mut hosts).await;
    let end = Instant::now() + Duration::from_secs(10);
    let leads = |i| nest_raft::node::leads(&rpc, NodeId(i), Duration::from_secs(1));
    for i in [1, 3] {
        rpc.set_peer(NodeId(i), c.node_config(i).node.listen);
    }
    while !(leads(1).await || leads(2).await || leads(3).await) {
        assert!(Instant::now() < end, "nobody leads the group");
    }
}

/// Two hosts end with their old metadata moved away and the seed's not there
/// yet, and the seed host is gone. Both have a copy of the seed: they finish
/// with it, and go on from there.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_install_is_finished_without_the_seed_host() {
    let all = [1, 2, 3];
    let mut c = power_cut(3, &all).await;
    let mut hosts: Vec<Host> = all
        .iter()
        .map(|&i| Host::start(&c, i, (i != 2).then_some("meta.sqlite")))
        .collect();
    let _logs = Logs::of("install without the seed host", &hosts);
    killed(&mut hosts[0], "meta.sqlite").await;
    killed(&mut hosts[2], "meta.sqlite").await;
    let mut seed = hosts.remove(1);
    seed.kill();
    for h in &mut hosts {
        h.again();
    }
    all_run(&mut hosts).await;
    seed.again();
    hosts.push(seed);
    all_run(&mut hosts).await;
    for h in hosts {
        h.stop().await;
    }
    c.restart_many(&all).await;
    check(&c, &["on1", "on2", "on3", "late"], &[1, 2]).await;
}

/// A recovery fsck that cannot record what it finds: the others are gone, so
/// nothing commits. The recovery stays pending, and the object is saved at a
/// later start. (Taken for done, the start after it deletes the object.)
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn objects_the_fsck_cannot_save_are_kept() {
    let all = [1, 2, 3];
    let mut c = power_cut(3, &all).await;
    let held = hold(&c, 1, "caught up");
    let mut hosts: Vec<Host> = all.iter().map(|&i| Host::start(&c, i, None)).collect();
    let _logs = Logs::of("a fsck without a majority", &hosts);
    hosts[0].says("step: caught up").await;
    all_run(&mut hosts[1..]).await;
    for h in &mut hosts[1..] {
        h.kill();
    }
    std::fs::remove_file(held).unwrap();
    let mut limit = Limit::new(IN_TIME);
    loop {
        let over = hosts[0].ended() || hosts[0].runs();
        limit.check("the fsck is over", over, || on_disk(&hosts[0]));
        if over {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for h in &mut hosts {
        h.again();
    }
    all_run(&mut hosts).await;
    for h in hosts {
        h.stop().await;
    }
    c.restart_many(&all).await;
    check(&c, &["on1", "on2", "on3", "late"], &[1, 2]).await;
}

/// An object that stays unreadable keeps the host out, and the daemon says
/// which one and what to do. Once it is moved away the recovery goes on. The
/// other one is dated in the future, and saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_object_that_cannot_be_read_is_named() {
    let all = [1, 2, 3];
    let mut c = power_cut(3, &all).await;
    let path = |c: &TestCluster, id: u64, file: u64| {
        let key = nest_store::ObjectKey::new(FileId(file), Generation(1));
        let store = nest_store::ObjectStore::open(&c.state_dir(id)).unwrap();
        std::fs::create_dir_all(store.path(key).parent().unwrap()).unwrap();
        store.path(key)
    };
    let future = std::time::SystemTime::now() + Duration::from_secs(86_400);
    let other = std::fs::File::options()
        .write(true)
        .open(path(&c, 2, 7_000_002));
    other.unwrap().set_modified(future).unwrap();
    let bad = path(&c, 2, 8_000_000);
    std::os::unix::fs::symlink(&bad, &bad).unwrap();
    let mut hosts: Vec<Host> = all.iter().map(|&i| Host::start(&c, i, None)).collect();
    let _logs = Logs::of("an unreadable object", &hosts);
    for _ in 0..2 {
        let mut limit = Limit::new(IN_TIME);
        loop {
            let over = hosts[1].ended() || hosts[1].runs();
            limit.check("the fsck is over", over, || on_disk(&hosts[1]));
            if over {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let said = hosts[1].text()[hosts[1].from..].to_string();
        assert!(!hosts[1].runs(), "it serves");
        for part in [
            bad.to_str().unwrap(),
            "to a safe place",
            "refused: 1 objects",
        ] {
            assert!(said.contains(part), "{part:?} is not in\n{said}");
        }
        hosts[1].again();
    }
    hosts[1].kill();
    std::fs::remove_file(&bad).unwrap();
    all_run(&mut hosts).await;
    for h in hosts {
        h.stop().await;
    }
    c.restart_many(&all).await;
    check(&c, &["on1", "on2", "on3", "late"], &[1, 2]).await;
}

/// The term in the vote on `h`'s disk.
fn term(h: &Host) -> u64 {
    let c = nest_meta::open_read(&h.cfg.with_extension("").join("raft.sqlite")).unwrap();
    let vote = |r: &rusqlite::Row| r.get::<_, Vec<u8>>(0);
    let b = c.query_row("SELECT v FROM state WHERE k='vote'", [], vote);
    let v: nest_raft::Vote = postcard::from_bytes(&b.unwrap()).unwrap();
    v.leader_id.term
}

/// The leader writes to its log where it moved an object to, and ends before
/// that commits. Its next fsck must know of it: moved once more, the object
/// leaves an entry behind that has no copy. That takes an unlucky moment, so
/// this also looks at what rules it out: the leader is elected anew, and
/// commits its log before it answers a read.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_restarted_leader_knows_what_its_log_says() {
    let mut c = power_cut(3, &[1, 2]).await;
    let held = hold(&c, 2, "object moved");
    let mut hosts: Vec<Host> = [1, 2].map(|i| Host::start(&c, i, None)).into();
    let _logs = Logs::of("an entry not committed", &hosts);
    hosts[1].says("step: object moved").await;
    hosts[0].kill();
    std::fs::remove_file(held).unwrap();
    let mut limit = Limit::new(IN_TIME);
    loop {
        let over = hosts[1].ended();
        limit.check("the leader gave up", over, || on_disk(&hosts[1]));
        if over {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let before = term(&hosts[1]);
    for h in &mut hosts {
        h.again();
    }
    all_run(&mut hosts).await;
    assert!(term(&hosts[1]) > before, "it went on leading term {before}");
    for h in hosts {
        h.stop().await;
    }
    c.restart_many(&[1, 2]).await;
    serving(&c).await;
    c.restart(3).await;
    check(&c, &["on1", "on2", "on3", "late"], &[1, 2]).await;
}

/// Metadata that is there and cannot be read: the host refuses to start and
/// touches nothing. It is not taken for a host without metadata, or for one
/// of an old schema. (A process of its own: SQLite in this one may still
/// have the file open.)
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn unreadable_metadata_is_refused_untouched() {
    use std::os::unix::fs::PermissionsExt;
    let all = [1, 2, 3];
    let mut c = power_cut(3, &all).await;
    let meta = c.state_dir(2).join("meta.sqlite");
    let mode = |m| std::fs::set_permissions(&meta, PermissionsExt::from_mode(m)).unwrap();
    let state = |c: &TestCluster| {
        let files = std::fs::read_dir(c.state_dir(2)).unwrap();
        let mut l: Vec<_> = files.map(|e| e.unwrap().file_name()).collect();
        l.sort();
        let marker = std::fs::read_to_string(c.state_dir(2).join("run.json")).unwrap();
        (l, marker)
    };
    let before = state(&c);
    mode(0o000);
    let mut hosts: Vec<Host> = all.iter().map(|&i| Host::start(&c, i, None)).collect();
    let _logs = Logs::of("unreadable metadata", &hosts);
    if std::fs::read(&meta).is_err() {
        // Not as root, who reads everything.
        let end = Instant::now() + Duration::from_secs(10);
        while !hosts[1].ended() {
            assert!(Instant::now() < end, "not refused");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let refused = format!("refused: reading {}", meta.display());
        assert!(hosts[1].text().contains(&refused), "{}", hosts[1].text());
        assert_eq!(state(&c), before);
    }
    mode(0o644);
    all_run(&mut hosts).await;
    for h in hosts {
        h.stop().await;
    }
    c.restart_many(&all).await;
    check(&c, &["on1", "on2", "on3"], &[1, 2]).await;
}

/// 0.10.3 (`NEST_OLD_DAEMON`) runs the cluster, re-founded without host 3:
/// this release joins it, though 0.10.3 reports nothing new.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires NEST_OLD_DAEMON (0.10.3), without NEST_TEST_ACTIVATE_LISTINGS"]
async fn a_host_joins_an_older_daemons_cluster() {
    let older = PathBuf::from(std::env::var_os("NEST_OLD_DAEMON").unwrap());
    let mut c = power_cut(3, &[1, 2]).await;
    let mut hosts: Vec<Host> = [1, 2].map(|i| Host::start(&c, i, Some("marked"))).into();
    let _logs = Logs::of("older cluster", &hosts);
    for h in &mut hosts {
        killed(h, "marked").await;
        h.older = Some(older.clone());
        h.again();
    }
    all_run(&mut hosts).await;
    let mut three = [Host::start(&c, 3, None)];
    all_run(&mut three).await;
    assert!(three[0].text().contains("joining it afresh"));
    hosts.extend(three);
    for h in hosts {
        h.stop().await;
    }
    c.restart_many(&[1, 2, 3]).await;
    check(&c, &["on1", "on2", "on3", "late"], &[1, 2]).await;
}

/// Hosts go back to 0.10.3 (`NEST_OLD_DAEMON`) with a recovery pending: it
/// takes the marker for a host crash and recovers from the start. (Between
/// setting the state aside and catching up with the new group it cannot: it
/// knows no way on from there.)
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires NEST_OLD_DAEMON (0.10.3), without NEST_TEST_ACTIVATE_LISTINGS"]
async fn an_older_daemon_recovers_from_a_pending_marker() {
    let older = PathBuf::from(std::env::var_os("NEST_OLD_DAEMON").unwrap());
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap();
    let mut cases = vec![];
    for step in ["marked", "decided", "caught up", "checked"] {
        let (older, boot) = (older.clone(), boot.trim().to_string());
        cases.push((format!("0.10.3 after {step:?}"), async move {
            let all = [1, 2, 3];
            let mut c = power_cut(3, &all).await;
            // In this kernel's boot, as 0.10.3 will be.
            let holds = all.map(|i| hold(&c, i, step));
            let mut hosts: Vec<Host> = all
                .map(|i| Host::start_in(&c, i, boot.clone(), None))
                .into();
            let _logs = Logs::of(step, &hosts);
            for h in &hosts {
                h.says(&format!("step: {step}")).await;
            }
            for (h, held) in hosts.iter_mut().zip(holds) {
                h.kill();
                std::fs::remove_file(held).unwrap();
            }
            for h in &mut hosts {
                h.older = Some(older.clone());
                h.again();
            }
            all_run(&mut hosts).await;
            for h in &hosts {
                let t = h.text();
                assert!(t.contains("recovery fsck done"), "{t}");
            }
            for h in hosts {
                h.stop().await;
            }
            c.restart_many(&all).await;
            check(&c, &["on1", "on2", "on3", "late"], &[1, 2]).await;
        }));
    }
    run_cases(cases).await;
}

/// Hosts `old` run 0.10.3. After a power cut on every host, `off` misses the
/// re-found; after another one it takes part, further applied in the first
/// cluster than the others are in the second (#1386).
async fn missed_a_refound_among(older: PathBuf, boot: String, old: Vec<u64>, off: u64) {
    let all = [1, 2, 3];
    let there: Vec<u64> = all.into_iter().filter(|i| *i != off).collect();
    let mut c = TestCluster::start_on_own_ports(3).await;
    serving(&c).await;
    for i in all {
        write_file(&c, i, &format!("on{i}")).await;
    }
    for i in 0..20 {
        write_file(&c, 1, &format!("more{i}")).await;
    }
    c.converge().await;
    let mut warned = false;
    for ids in [there.clone(), all.to_vec()] {
        for &i in &ids {
            c.power_loss(i, None).await;
        }
        if !ids.contains(&off) {
            c.power_loss(off, None).await;
        }
        let mut hosts = vec![];
        for &i in &ids {
            let _ = std::fs::remove_file(c.state_dir(i).with_extension("log"));
            let first = old.contains(&i).then_some("marked");
            hosts.push(Host::start_in(&c, i, boot.clone(), first));
        }
        let _logs = Logs::of(format!("{old:?} on 0.10.3, {off} was off"), &hosts);
        for h in &mut hosts {
            if old
                .iter()
                .any(|i| h.log == c.state_dir(*i).with_extension("log"))
            {
                killed(h, "marked").await;
                h.older = Some(older.clone());
                h.again();
            }
        }
        all_run(&mut hosts).await;
        for h in &hosts {
            let t = std::fs::read_to_string(&h.log).unwrap();
            warned |= t.contains("but that of n2 may be newer");
        }
        for h in hosts {
            h.stop().await;
        }
        c.restart_many(&ids).await;
        serving(&c).await;
        if ids.len() < all.len() {
            assert!(!warned);
            write_file(&c, 2, "between").await;
            c.converge().await;
        }
    }
    check(&c, &["on1", "on2", "on3", "more19"], &[]).await;
    let kept = c.lookup(1, FileId::ROOT, "between").is_some();
    println!("{old:?} on 0.10.3, {off} was off: kept {kept}, warned {warned}");
    if old.contains(&1) {
        // 0.10.3 chooses, by the applied position alone.
        assert!(kept || warned);
    } else {
        assert!(kept && !warned);
        check(&c, &["between"], &[]).await;
    }
}

/// A rolling upgrade from 0.10.3 (`NEST_OLD_DAEMON`): the two releases
/// re-found the cluster together, and 0.10.3 runs on metadata that the new
/// one built. Where the new one chooses the metadata, the later one wins.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires NEST_OLD_DAEMON (0.10.3), without NEST_TEST_ACTIVATE_LISTINGS"]
async fn missed_a_refound_with_an_older_daemon() {
    let older = PathBuf::from(std::env::var_os("NEST_OLD_DAEMON").unwrap());
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap();
    let mut cases = vec![];
    for (old, off) in [(vec![2], 3), (vec![3], 1), (vec![1], 3)] {
        cases.push((
            format!("{old:?} on 0.10.3, {off} was off"),
            missed_a_refound_among(older.clone(), boot.trim().into(), old, off),
        ));
    }
    run_cases(cases).await;
}

/// Run the cases a few at a time and report every one that fails.
async fn run_cases<F>(cases: Vec<(String, F)>)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let slots = Arc::new(tokio::sync::Semaphore::new(4));
    let tasks: Vec<_> = cases
        .into_iter()
        .map(|(name, f)| {
            let slots = slots.clone();
            let t = tokio::spawn(async move {
                let _slot = slots.acquire_owned().await.unwrap();
                tokio::time::timeout(4 * IN_TIME + LATE, f)
                    .await
                    .expect("not done in time");
            });
            (name, t)
        })
        .collect();
    let (all, mut failed) = (tasks.len(), vec![]);
    for (name, t) in tasks {
        let r = t.await;
        println!("{} {name}", if r.is_ok() { "ok    " } else { "FAILED" });
        if r.is_err() {
            failed.push(name);
        }
    }
    assert!(
        failed.is_empty(),
        "{} of {all} cases failed: {failed:#?}",
        failed.len()
    );
}

/// Every host lost power; the daemon of one, or of all, is killed.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn killed_in_a_refound() {
    let mut cases = vec![];
    for (who, steps) in [(vec![2], SEED), (vec![3], OTHER), (vec![1, 2, 3], SEED)] {
        for &step in steps {
            cases.push((
                format!("three hosts, {who:?} killed at {step:?}"),
                full_outage(vec![1, 2, 3], who.clone(), step, false),
            ));
        }
    }
    run_cases(cases).await;
}

/// The same with one host switched off, so that both others are needed.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn killed_in_a_refound_of_a_bare_majority() {
    let mut cases = vec![];
    for (who, steps) in [(vec![2], SEED), (vec![1], OTHER), (vec![1, 2], SEED)] {
        for &step in steps {
            cases.push((
                format!("two of three hosts, {who:?} killed at {step:?}"),
                full_outage(vec![1, 2], who.clone(), step, false),
            ));
        }
    }
    run_cases(cases).await;
}

/// The power fails again during the recovery, on every host.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn power_cut_again_in_a_refound() {
    let mut cases = vec![];
    for &step in SEED {
        cases.push((
            format!("three hosts, power cut again at {step:?}"),
            full_outage(vec![1, 2, 3], vec![1, 2, 3], step, true),
        ));
    }
    run_cases(cases).await;
}

/// Host 3 comes back to a cluster that runs: after a crash (`crashed`), or
/// after the others re-founded without it. Its daemon is killed at `step`.
/// With `host_1_off`, host 1 is stopped before host 3 starts again.
async fn returning(crashed: bool, step: &'static str, host_1_off: bool) {
    let mut c = TestCluster::start_on_own_ports(3).await;
    serving(&c).await;
    for i in 1..=3 {
        write_file(&c, i, &format!("on{i}")).await;
    }
    c.converge().await;
    if crashed {
        c.power_loss(3, None).await;
    } else {
        c.stop(3).await;
        stray(&c, 3);
        c.power_loss(1, None).await;
        c.power_loss(2, None).await;
        c.restart_many(&[1, 2]).await;
        serving(&c).await;
    }
    write_file(&c, 1, "late").await;
    let mut h = [Host::start(&c, 3, Some(step))];
    let _logs = Logs::of(format!("host 3 at {step:?}"), &h);
    killed(&mut h[0], step).await;
    if host_1_off {
        c.stop(1).await;
    }
    h[0].again();
    all_run(&mut h).await;
    let [h] = h;
    if host_1_off {
        c.eventually("two of three serve", IN_TIME, |c| {
            c.node(2).meta.leader().is_some()
        })
        .await;
        c.restart(1).await;
    }
    h.stop().await;
    c.restart(3).await;
    let strays: &[u64] = if crashed { &[] } else { &[3] };
    check(&c, &["on1", "on2", "on3", "late"], strays).await;
}

/// Host 3 was off while the others re-founded the cluster, and starts while
/// they are off: it finds no cluster and starts in the first one, or without
/// any state (`wiped`). Once the others run, it ends by itself, once, and
/// joins them when it is started again (#1406).
async fn back_before_the_others(wiped: bool) {
    let mut c = TestCluster::start_on_own_ports(3).await;
    serving(&c).await;
    for i in 1..=2 {
        write_file(&c, i, &format!("on{i}")).await;
    }
    c.converge().await;
    c.stop(3).await;
    if wiped {
        c.wipe(3);
    }
    for i in 1..=2 {
        c.power_loss(i, None).await;
    }
    c.restart_many(&[1, 2]).await;
    serving(&c).await;
    write_file(&c, 1, "late").await;
    let new = c.node(1).meta.incarnation();
    for i in 1..=2 {
        c.stop(i).await;
    }
    let mut h = Host::start(&c, 3, None);
    let _logs = Logs::of(
        format!("back first, wiped {wiped}"),
        std::slice::from_ref(&h),
    );
    h.says("RUNNING").await;
    // Past its first election and its first look at its objects.
    tokio::time::sleep(Duration::from_secs(1)).await;
    stray(&c, 3);
    c.restart_many(&[1, 2]).await;
    serving(&c).await;
    let mut limit = Limit::new(IN_TIME);
    let mut ended = 0;
    loop {
        if h.ended() {
            ended += 1;
            h.again();
        }
        let db = nest_meta::open_read(&c.state_dir(3).join("meta.sqlite"));
        let on = db.ok().and_then(|d| nest_raft::seed::refound_of(&d).ok());
        let joined = on.flatten() == new && h.runs();
        limit.check("host 3 joins", joined, || on_disk(&h));
        if joined {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(ended, 1, "starts it took beyond the first");
    h.stop().await;
    c.restart(3).await;
    check(&c, &["on1", "on2", "late"], &[3]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_host_back_before_the_others_joins_them() {
    let cases = [false, true].map(|w| (format!("wiped: {w}"), back_before_the_others(w)));
    run_cases(cases.into()).await;
}

/// A host that returns to a running cluster, killed at every step.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn killed_while_joining_a_running_cluster() {
    let mut cases = vec![];
    for step in ["marked", "decided", "raft started", "caught up", "checked"] {
        cases.push((
            format!("crashed host, killed at {step:?}"),
            returning(true, step, false),
        ));
    }
    for step in [
        "marked",
        "decided",
        "raft.sqlite",
        "meta.sqlite",
        "installed",
        "raft started",
        "caught up",
        "checked",
    ] {
        cases.push((
            format!("host of the old cluster, killed at {step:?}"),
            returning(false, step, false),
        ));
    }
    for step in ["caught up", "checked"] {
        for crashed in [true, false] {
            cases.push((
                format!("killed at {step:?}, then needed for a majority, crashed: {crashed}"),
                returning(crashed, step, true),
            ));
        }
    }
    run_cases(cases).await;
}

/// A crash after the rename must leave the new id recoverable on that same disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn extra_disk_survives_a_kill_and_reconcile() {
    let all = [1, 2, 3];
    let mut c = TestCluster::start_on_own_ports(3).await;
    serving(&c).await;
    c.eventually("the names of the hosts", Duration::from_secs(8), |c| {
        let nodes = c.node(2).placer.nodes();
        nodes.is_ok_and(|n| n.len() == 3 && n.iter().all(|h| !h.name.starts_with("node")))
    })
    .await;
    let dir = c.state_dir(2).parent().unwrap().join("second");
    std::fs::create_dir_all(&dir).unwrap();
    let p = c.node(2).placer.clone();
    let disk = p.add_disk("n2", dir.to_str().unwrap(), None).await.unwrap();
    drop(p);
    c.converge().await;
    for i in all {
        c.power_loss(i, None).await;
    }
    let store = nest_store::ObjectStore::open(&dir).unwrap();
    let key = nest_store::ObjectKey::new(FileId(7_000_002), Generation(1));
    std::fs::create_dir_all(store.path(key).parent().unwrap()).unwrap();
    std::fs::write(store.path(key), b"stray 2").unwrap();
    let mut hosts: Vec<_> = all
        .iter()
        .map(|&i| Host::start(&c, i, (i == 2).then_some("object moved")))
        .collect();
    let _logs = Logs::of("extra disk", &hosts);
    hosts[1].says("step: object moved").await;
    killed(&mut hosts[1], "object moved").await;
    hosts[1].again();
    all_run(&mut hosts).await;
    for h in hosts {
        h.stop().await;
    }
    c.restart_many(&all).await;
    serving(&c).await;
    c.node(2).data.reconcile().await.unwrap();
    let objects = store.scan().unwrap();
    assert_eq!(objects.len(), 1);
    let saved = objects[0].key;
    assert_ne!(saved, key);
    let reader = c.node(2).meta.open_reader().unwrap();
    let copies = nest_meta::query::replicas(&reader, saved.file).unwrap();
    assert_eq!(copies.iter().map(|r| r.store).collect::<Vec<_>>(), [disk]);
    check(&c, &[], &[2]).await;
}

/// A seed host killed mid-founding (or followed by a second power cut) still
/// reinstates the off-grid learner when recovery finishes (#1422).
async fn offgrid_survives_kill(step: &'static str, cut_again: bool) {
    let mut c = TestCluster::start_on_own_ports(3).await;
    serving(&c).await;
    c.add_offgrid(4).await;
    serving(&c).await;
    for i in 1..=4 {
        write_file(&c, i, &format!("on{i}")).await;
    }
    c.converge().await;
    // Host 2 holds `late`, so it seeds the re-found.
    for i in [1, 3] {
        c.stop(i).await;
    }
    let d1 = c.save_disk(1);
    let d3 = c.save_disk(3);
    c.restart_many(&[1, 3]).await;
    serving(&c).await;
    write_file(&c, 2, "late").await;
    c.power_loss(1, Some(&d1)).await;
    c.power_loss(3, Some(&d3)).await;
    c.power_loss(2, None).await;
    c.power_loss(4, None).await;

    let mut hosts: Vec<Host> = [1, 2, 3, 4]
        .iter()
        .map(|&i| Host::start(&c, i, (i == 2).then_some(step)))
        .collect();
    let _logs = Logs::of(
        format!("offgrid kill at {step:?}, again {cut_again}"),
        &hosts,
    );
    killed(&mut hosts[1], step).await;
    if cut_again {
        for h in &mut hosts {
            h.kill();
            h.boot += "-again";
        }
        for h in &mut hosts {
            h.again();
        }
    } else {
        tokio::time::sleep(Duration::from_millis(500)).await;
        hosts[1].again();
    }
    all_run(&mut hosts).await;
    for h in hosts {
        h.stop().await;
    }
    c.restart_many(&[1, 2, 3, 4]).await;
    check(&c, &["on1", "on2", "on3", "on4", "late"], &[]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn killed_in_a_refound_keeps_offgrid_learners() {
    let mut cases = vec![];
    for &(step, cut_again) in &[
        ("written down", false),
        ("founded", false),
        ("founded", true),
        ("compacted", true),
        ("learners added", false),
        ("learners added", true),
        ("expanded", false),
    ] {
        cases.push((
            format!("seed killed at {step:?}, cut_again={cut_again}"),
            offgrid_survives_kill(step, cut_again),
        ));
    }
    run_cases(cases).await;
}

/// Outage with an off-grid learner (4) across mixed 0.10.3 and new builds
/// (`NEST_OLD_DAEMON`). `old` names which hosts run 0.10.3; `list_in_configs`
/// controls whether fabric configs also list host 4 (`voter = false`);
/// `lan_addr` registers host 4 with its LAN address (like kakapo/maxq/NAS)
/// instead of dial-in NAT; `behind` rolls those voters' disks back before
/// writing `ahead` so the remaining voters are strictly further applied.
async fn offgrid_outage_mix(
    older: PathBuf,
    boot: String,
    old: Vec<u64>,
    list_in_configs: bool,
    lan_addr: bool,
    behind: Vec<u64>,
    expect_auto: bool,
) {
    let mut c = TestCluster::start_on_own_ports(3).await;
    serving(&c).await;
    c.set_list_offgrid(list_in_configs);
    if lan_addr {
        c.add_offgrid_at(4).await;
    } else {
        c.add_offgrid(4).await;
    }
    serving(&c).await;
    for i in 1..=4 {
        write_file(&c, i, &format!("on{i}")).await;
    }
    c.converge().await;

    let mut saved = vec![];
    if !behind.is_empty() {
        for &i in &behind {
            c.stop(i).await;
            saved.push((i, c.save_disk(i)));
        }
        c.restart_many(&behind).await;
        serving(&c).await;
        let writer = [1, 2, 3]
            .into_iter()
            .find(|i| !behind.contains(i))
            .expect("a voter not rolled back");
        write_file(&c, writer, "ahead").await;
        c.converge().await;
    }
    // Cut links before stopping each host so sequential shutdowns do not
    // trigger a leadership handoff or extra election term between them.
    c.partition(&[1], &[2, 3]);
    c.partition(&[2], &[3]);
    for (i, d) in &saved {
        c.power_loss(*i, Some(d)).await;
    }
    for i in [1, 2, 3, 4] {
        if !saved.iter().any(|(s, _)| *s == i) {
            c.power_loss(i, None).await;
        }
    }

    let mut hosts = vec![];
    for i in [1, 2, 3, 4] {
        let first = old.contains(&i).then_some("marked");
        hosts.push(Host::start_in(&c, i, boot.clone(), first));
    }
    let _logs = Logs::of(
        format!("old={old:?} listed={list_in_configs} lan={lan_addr} behind={behind:?}"),
        &hosts,
    );
    for (idx, h) in hosts.iter_mut().enumerate() {
        let id = (idx + 1) as u64;
        if old.contains(&id) {
            killed(h, "marked").await;
            h.older = Some(older.clone());
            h.again();
        }
    }

    if expect_auto {
        all_run(&mut hosts).await;
        for h in hosts {
            h.stop().await;
        }
        c.restart_many(&[1, 2, 3, 4]).await;
        let mut files = vec!["on1", "on2", "on3", "on4"];
        if !behind.is_empty() {
            files.push("ahead");
        }
        check(&c, &files, &[]).await;
        let m = c.node(1).meta.metrics().membership_config;
        let n4 = m
            .nodes()
            .find(|(id, _)| **id == 4)
            .map(|(_, n)| n.addr.clone())
            .expect("n4 in membership");
        let want_addr = if lan_addr {
            c.fabric_addr(4).to_string()
        } else {
            String::new()
        };
        assert_eq!(n4, want_addr);
    } else {
        // Voters recover, while an older (0.10.3) seed did not carry learner 4
        // and learner 4 never bypasses membership to add itself.
        all_run(&mut hosts[..3]).await;
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert!(
            !hosts[3].runs(),
            "off-grid host must not self-admit when a 0.10.3 seed dropped it"
        );
        // Any new voter that participated warns about the older seed.
        if [1, 2, 3].iter().any(|i| !old.contains(i)) {
            let warned = (0..3).any(|idx| {
                !old.contains(&((idx + 1) as u64))
                    && hosts[idx]
                        .text()
                        .contains("non-voting members are not carried over")
            });
            assert!(warned, "expected older-seed warning on new voter");
        }
        // Host 4 is still inside `Node::start` (waiting to reach the cluster),
        // before `host()` enters its SIGTERM loop, so kill it directly.
        let mut offgrid = hosts.pop().unwrap();
        offgrid.kill();
        for h in hosts {
            h.stop().await;
        }
        c.restart_many(&[1, 2, 3]).await;
        serving(&c).await;
        let leader = c.wait_leader().await;
        assert!(
            !c.node(leader)
                .meta
                .metrics()
                .membership_config
                .nodes()
                .any(|(id, _)| *id == 4)
        );
        // Manual `nest cluster add` still brings it back with its file intact.
        let addr = if lan_addr {
            c.fabric_addr(4).to_string()
        } else {
            String::new()
        };
        let meta = c.node(leader).meta.clone();
        let add = tokio::spawn(async move { meta.add_node(NodeId(4), addr, false).await });
        c.restart(4).await;
        add.await.unwrap().unwrap();
        let mut files = vec!["on1", "on2", "on3", "on4"];
        if !behind.is_empty() {
            files.push("ahead");
        }
        check(&c, &files, &[]).await;
    }
}

/// Outage with an off-grid host across 0.10.3 / new version mixes (#1422).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires NEST_OLD_DAEMON (0.10.3), without NEST_TEST_ACTIVATE_LISTINGS"]
async fn outage_with_offgrid_in_mixed_versions() {
    let older = PathBuf::from(std::env::var_os("NEST_OLD_DAEMON").unwrap());
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .unwrap()
        .trim()
        .to_string();
    let cases = vec![
        // All new, LAN-addressed (kakapo/maxq/NAS style), unlisted and listed.
        (
            "all new, LAN, unlisted".into(),
            offgrid_outage_mix(
                older.clone(),
                boot.clone(),
                vec![],
                false,
                true,
                vec![],
                true,
            ),
        ),
        (
            "all new, NAT, listed".into(),
            offgrid_outage_mix(
                older.clone(),
                boot.clone(),
                vec![],
                true,
                false,
                vec![],
                true,
            ),
        ),
        // Fabric voters new, off-grid host still on 0.10.3.
        (
            "voters new, off-grid 0.10.3".into(),
            offgrid_outage_mix(
                older.clone(),
                boot.clone(),
                vec![4],
                false,
                true,
                vec![],
                true,
            ),
        ),
        // Mixed voters following upgrade order (raptor=1 new, 2 & 3 on 0.10.3).
        (
            "mixed voters (1 new, 2+3 old), off-grid new".into(),
            offgrid_outage_mix(
                older.clone(),
                boot.clone(),
                vec![2, 3],
                false,
                true,
                vec![],
                true,
            ),
        ),
        // Tie-breaker: 1 (new) rolled back; 2 (0.10.3) and 3 (new) tied -> 3 seeds!
        (
            "mixed voters tie prefers new seed (2 old, 3 new)".into(),
            offgrid_outage_mix(
                older.clone(),
                boot.clone(),
                vec![2],
                true,
                true,
                vec![1],
                true,
            ),
        ),
        // 0.10.3 voter strictly ahead (1 and 3 rolled back) -> 2 must seed; new voters warn.
        (
            "mixed voters (2 old strictly ahead)".into(),
            offgrid_outage_mix(
                older.clone(),
                boot.clone(),
                vec![2],
                false,
                true,
                vec![1, 3],
                false,
            ),
        ),
        // Only off-grid host new (all voters 0.10.3): does not self-add.
        (
            "only off-grid new (voters all 0.10.3)".into(),
            offgrid_outage_mix(
                older.clone(),
                boot.clone(),
                vec![1, 2, 3],
                false,
                true,
                vec![],
                false,
            ),
        ),
    ];
    run_cases(cases).await;
}

/// Outage with an off-grid host across 0.11.0 (2ab0ca3, which already reports
/// `refounds` without carrying learners) and this build (#1422, ADR-118).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires NEST_0110_DAEMON (0.11.0 at 2ab0ca3)"]
async fn outage_with_offgrid_in_mixed_0_11_0() {
    let older = PathBuf::from(std::env::var_os("NEST_0110_DAEMON").unwrap());
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .unwrap()
        .trim()
        .to_string();
    let cases = vec![
        // Fabric voters new, off-grid host still on 0.11.0.
        (
            "voters new, off-grid 0.11.0".into(),
            offgrid_outage_mix(
                older.clone(),
                boot.clone(),
                vec![4],
                false,
                true,
                vec![],
                true,
            ),
        ),
        // Mixed voters following upgrade order (raptor=1 new, 2 & 3 on 0.11.0).
        (
            "mixed voters (1 new, 2+3 on 0.11.0), off-grid new".into(),
            offgrid_outage_mix(
                older.clone(),
                boot.clone(),
                vec![2, 3],
                false,
                true,
                vec![],
                true,
            ),
        ),
        // Tie-breaker against 0.11.0 (which also reports `refounds`): 1 (new)
        // rolled back; 2 (0.11.0) and 3 (new) tied -> `carries_learners` picks 3!
        (
            "mixed voters tie prefers new seed over 0.11.0 (2 old, 3 new)".into(),
            offgrid_outage_mix(
                older.clone(),
                boot.clone(),
                vec![2],
                true,
                true,
                vec![1],
                true,
            ),
        ),
        // 0.11.0 voter strictly ahead -> 2 must seed; upgraded voters warn even
        // though 2 reported `refounds`.
        (
            "mixed voters (2 on 0.11.0 strictly ahead)".into(),
            offgrid_outage_mix(
                older.clone(),
                boot.clone(),
                vec![2],
                false,
                true,
                vec![1, 3],
                false,
            ),
        ),
        // Only off-grid host new (all voters 0.11.0): does not self-add.
        (
            "only off-grid new (voters all 0.11.0)".into(),
            offgrid_outage_mix(
                older.clone(),
                boot.clone(),
                vec![1, 2, 3],
                false,
                true,
                vec![],
                false,
            ),
        ),
    ];
    run_cases(cases).await;
}
