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
/// with SIGKILL at the step `NEST_KILL_AT`.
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
        term.recv().await;
        node.shutdown().await;
        println!("stopped");
    });
    std::process::exit(0);
}

/// A host whose daemon runs as a process. Killed when dropped.
struct Host {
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
        std::fs::write(&config.cluster.secret_file, b"testkit-secret").unwrap();
        std::fs::write(&cfg, toml::to_string(&config).unwrap()).unwrap();
        let log = dir.with_extension("log");
        let child = Self::spawn(&cfg, &log, &boot, kill_at);
        Host {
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

    fn said(&self, what: &str) -> bool {
        std::fs::read_to_string(&self.log)
            .unwrap()
            .lines()
            .any(|l| l.ends_with(what))
    }

    async fn stop(mut self) {
        let pid = nix::unistd::Pid::from_raw(self.child.id() as i32);
        nix::sys::signal::kill(pid, nix::sys::signal::SIGTERM).unwrap();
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

/// Wait until every host serves. One that ends by itself is started again,
/// as systemd does.
async fn all_run(hosts: &mut [Host]) {
    let end = Instant::now() + Duration::from_secs(30);
    loop {
        let up = hosts.iter().filter(|h| h.runs()).count();
        if up == hosts.len() {
            return;
        }
        for h in hosts.iter_mut() {
            if h.ended() {
                h.again();
            }
        }
        assert!(
            Instant::now() < end,
            "only {up} of {} hosts serve",
            hosts.len()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Wait until `h` has ended itself at its step.
async fn killed(h: &mut Host, step: &str) {
    let end = Instant::now() + Duration::from_secs(20);
    while !h.ended() {
        assert!(Instant::now() < end, "never came to the step {step:?}");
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
    let end = Instant::now() + Duration::from_secs(20);
    while !hosts.iter_mut().any(|h| h.ended()) {
        assert!(Instant::now() < end, "no host came to the step {step:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
}

async fn serving(c: &TestCluster) {
    c.eventually("serving", Duration::from_secs(15), |c| {
        c.running()
            .iter()
            .all(|&i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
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
    c.eventually("stable", Duration::from_secs(5), |c| {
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
        let mut found = vec![];
        if let Some(lf) = c.lookup(1, FileId::ROOT, ".lost+found") {
            for (_, run) in c.node(1).vfs.readdir(lf, 0, 64).unwrap() {
                let name = format!("{:016x}.1", 7_000_000 + id);
                found.extend(
                    c.lookup(1, run.id, &format!("n{id}"))
                        .and_then(|d| c.lookup(1, d, "unknown"))
                        .and_then(|d| c.lookup(1, d, &name)),
                );
            }
        }
        assert_eq!(found.len(), 1, "the stray object of n{id} is kept");
        assert_eq!(
            read_file(c, 1, found[0]).await,
            format!("stray {id}").into_bytes()
        );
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
        std::fs::read_to_string(&hosts[0].log)
            .unwrap()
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

/// Hosts go back to 0.10.3 (`NEST_OLD_DAEMON`) with a recovery pending: it
/// takes the marker for a host crash and recovers from the start. (Between
/// setting the state aside and founding the group it cannot: it knows no way
/// on from there.)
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
            let mut hosts: Vec<Host> = all
                .map(|i| Host::start_in(&c, i, boot.clone(), Some(step)))
                .into();
            let _logs = Logs::of(step, &hosts);
            one_killed(&mut hosts, step).await;
            for h in &mut hosts {
                h.kill();
            }
            for h in &mut hosts {
                h.older = Some(older.clone());
                h.again();
            }
            all_run(&mut hosts).await;
            for h in &hosts {
                let t = std::fs::read_to_string(&h.log).unwrap();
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
                tokio::time::timeout(Duration::from_secs(120), f)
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
        c.eventually("two of three serve", Duration::from_secs(15), |c| {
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
