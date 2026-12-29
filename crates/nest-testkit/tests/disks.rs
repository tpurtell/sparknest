//! Several disks per host (ADR-073): each extra disk is a place of its own,
//! named like a host; copies go there only when it is named.

use nest_data::vfs::oflags;
use nest_place::Selector;
use nest_testkit::TestCluster;
use nest_types::NewFiles;
use nest_types::*;
use std::time::Duration;

async fn ready(n: u64) -> TestCluster {
    let c = TestCluster::start(n).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        (1..=n).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c.eventually("names", Duration::from_secs(8), |c| {
        c.node(1)
            .placer
            .nodes()
            .map(|n| n.iter().all(|h| !h.name.starts_with("node")))
            .unwrap_or(false)
    })
    .await;
    c
}

fn stores_of(c: &TestCluster, f: FileId) -> Vec<StoreId> {
    let r = c.node(1).meta.open_reader().unwrap();
    nest_meta::query::replicas(&r, f)
        .unwrap()
        .iter()
        .filter(|r| r.state == ReplicaState::Live)
        .map(|r| r.store)
        .collect()
}

async fn write_file(c: &TestCluster, on: u64, name: &str, byte: u8, len: usize) -> FileId {
    let v = &c.node(on).vfs;
    let (a, fh, _) = v
        .create(FileId::ROOT, name.as_bytes(), 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v.write(fh, 0, vec![byte; len]).await.unwrap();
    v.release(fh, None).await;
    c.eventually("stable", Duration::from_secs(5), |c| {
        c.attr(1, a.id)
            .is_some_and(|x| x.gen_state == GenState::Stable)
    })
    .await;
    a.id
}

async fn read_all(v: &nest_data::Vfs, f: FileId) -> Vec<u8> {
    let (fh, _) = v.open(f, 0).await.unwrap();
    let mut out = Vec::new();
    loop {
        let b = v.read(fh, out.len() as u64, 1 << 20).await.unwrap();
        if b.is_empty() {
            break;
        }
        out.extend(b);
    }
    v.release(fh, None).await;
    out
}

async fn wait_job(c: &TestCluster, id: u64) -> nest_place::placer::ClusterJob {
    c.eventually("job finished", Duration::from_secs(30), |c| {
        c.node(1).placer.job(id).is_some_and(|j| j.finished)
    })
    .await;
    c.node(1).placer.job(id).unwrap()
}

/// A directory standing in for a mounted disk on host `id`.
fn disk_dir(c: &TestCluster, id: u64, name: &str) -> String {
    let d = c
        .state_dir(id)
        .parent()
        .unwrap()
        .join(format!("n{id}-{name}"));
    std::fs::create_dir_all(&d).unwrap();
    d.to_str().unwrap().to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_disk_is_a_place_of_its_own() {
    let mut c = ready(3).await;
    let p = c.node(1).placer.clone();
    let d2 = disk_dir(&c, 2, "nvme1");
    let d3 = disk_dir(&c, 2, "nvme2");
    let s2 = p.add_disk("n2", &d2, None).await.unwrap();
    let s3 = p.add_disk("n2", &d3, None).await.unwrap();
    assert_eq!((s2, s3), (NodeId(2).disk_store(1), NodeId(2).disk_store(2)));
    assert_eq!(p.find_disk("n2 (D2)").unwrap().0, s2);
    assert_eq!(p.find_disk("n2:d3").unwrap().0, s3);
    // The same path again is the same disk.
    assert_eq!(p.add_disk("n2", &d2, None).await.unwrap(), s2);
    let listed = p.disks().await.unwrap();
    let n2 = listed
        .iter()
        .find(|(h, _)| h.name == "n2")
        .unwrap()
        .1
        .as_ref()
        .unwrap();
    assert_eq!(n2.len(), 3, "{n2:?}");
    assert!(n2[0].primary && n2.iter().all(|d| d.healthy), "{n2:?}");
    let names: Vec<String> = p.places().unwrap().into_iter().map(|h| h.name).collect();
    assert_eq!(names, ["n1", "n2", "n3", "n2 (D2)", "n2 (D3)"]);

    let mut files = Vec::new();
    for i in 0..6u8 {
        files.push(write_file(&c, 1, &format!("w{i}"), i + 1, 3 << 20).await);
    }
    // A host's name is its primary disk: nothing goes to D2 or D3 unasked.
    let job = p
        .replicate(
            Selector::parse("/w0", "/hub").unwrap(),
            vec!["n2".into()],
            4,
        )
        .await
        .unwrap();
    assert!(wait_job(&c, job).await.error.is_none());
    assert!(stores_of(&c, files[0]).contains(&StoreId(2)));
    // Named, a disk takes a copy of its own, beside the primary's.
    let job = p
        .replicate(
            Selector::parse("/w0", "/hub").unwrap(),
            vec!["n2 (D2)".into()],
            4,
        )
        .await
        .unwrap();
    let j = wait_job(&c, job).await;
    assert!(
        j.error.is_none() && j.hosts["n2 (D2)"].failed.is_empty(),
        "{j:?}"
    );
    let st = stores_of(&c, files[0]);
    assert!(st.contains(&StoreId(2)) && st.contains(&s2), "{st:?}");

    // Room as on real disks (the test dirs share one, nearly full).
    for n in 1..=3 {
        c.node(n).data.store().set_free(Some(1 << 40));
    }
    for d in [s2, s3] {
        c.node(2)
            .data
            .disk(d)
            .unwrap()
            .store
            .set_free(Some(1 << 40));
    }
    // Place: one copy of each file over n2 (D2) and n2 (D3), even.
    let plan = p
        .plan(nest_place::plan::Goal::Place {
            selector: "/".into(),
            hosts: vec!["n2 (D2)".into(), "n2:d3".into()],
            factor: 0.5,
            by_speed: false,
            hub: "/hub".into(),
        })
        .await
        .unwrap();
    assert!(plan.feasible, "{plan:?}");
    let job = p.apply_plan(plan.id).await.unwrap();
    let j = wait_job(&c, job).await;
    assert!(j.error.is_none(), "{j:?}");
    c.converge().await;
    let (mut on2, mut on3) = (0, 0);
    for f in &files {
        let st = stores_of(&c, *f);
        let picked: Vec<_> = st.iter().filter(|s| **s == s2 || **s == s3).collect();
        assert_eq!(picked.len(), 1, "one of the two disks: {st:?}");
        if st.contains(&s2) {
            on2 += 1;
        } else {
            on3 += 1;
        }
    }
    assert_eq!((on2, on3), (3, 3), "even");

    // A disk's copy is read on its host, and from it by others.
    let on_d = *files
        .iter()
        .find(|f| stores_of(&c, **f).contains(&s3))
        .unwrap();
    let want = read_all(&c.node(1).vfs, on_d).await;
    assert_eq!(read_all(&c.node(2).vfs, on_d).await, want);
    for h in ["n1", "n2"] {
        let r = p
            .evict(&Selector::parse("/", "/hub").unwrap(), &[h.into()])
            .await
            .unwrap();
        assert!(!r.is_empty());
    }
    c.converge().await;
    assert_eq!(stores_of(&c, on_d), vec![s3]);
    assert_eq!(read_all(&c.node(3).vfs, on_d).await, want);
    assert_eq!(c.node(3).vfs.read_order(on_d).unwrap(), vec![NodeId(2)]);

    // A restart keeps the disk copies (reconciled, not discarded).
    c.stop(2).await;
    c.restart(2).await;
    c.eventually("n2 serving", Duration::from_secs(10), |c| {
        c.node(2).data.caught_up()
    })
    .await;
    assert_eq!(read_all(&c.node(2).vfs, on_d).await, want);
    assert_eq!(read_all(&c.node(3).vfs, on_d).await, want);
    let on_n2_disk = on_d;

    // Writing a file held only on a disk: n2 owns it, the old copy goes.
    let v2 = &c.node(2).vfs;
    let (fh, _) = v2.open(on_n2_disk, oflags::WRONLY).await.unwrap();
    v2.write(fh, 0, vec![0xee; 4096]).await.unwrap();
    v2.release(fh, None).await;
    c.eventually("stable again", Duration::from_secs(10), |c| {
        c.attr(1, on_n2_disk)
            .is_some_and(|x| x.gen_state == GenState::Stable && x.generation.0 > 1)
    })
    .await;
    assert_eq!(stores_of(&c, on_n2_disk), vec![StoreId(2)]);
    let got = read_all(&c.node(3).vfs, on_n2_disk).await;
    assert_eq!(&got[..4096], &[0xee; 4096][..]);
    assert_eq!(&got[4096..], &want[4096..]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_disk_is_drained_and_removed_and_an_unmounted_one_is_never_used() {
    let c = ready(3).await;
    let p = c.node(1).placer.clone();
    let d1 = disk_dir(&c, 2, "nvme1");
    let s1 = p.add_disk("n2", &d1, None).await.unwrap();
    let f = write_file(&c, 1, "big", 7, 2 << 20).await;
    // write_file waits for n1. The copy starts from n2's local view.
    c.eventually("stable on n2", Duration::from_secs(5), |c| {
        c.attr(2, f)
            .is_some_and(|a| a.gen_state == GenState::Stable)
    })
    .await;
    // Fill n2's disk directly: copy into it.
    c.node(2).vfs.replicate_into(f, s1).await.unwrap();
    assert!(stores_of(&c, f).contains(&s1));
    // Not removable while it holds a copy.
    assert!(p.remove_disk("n2 (D2)", false).await.is_err());

    // A listed but missing primary cannot justify forgetting the disk.
    let key = nest_store::ObjectKey::new(f, c.attr(1, f).unwrap().generation);
    let source = c.node(1).data.store().path(key);
    let saved = std::fs::read(&source).unwrap();
    std::fs::remove_file(&source).unwrap();
    assert!(p.remove_disk("n2 (D2)", true).await.is_err());
    assert!(stores_of(&c, f).contains(&s1));
    std::fs::write(&source, saved).unwrap();

    // The disk goes away (unmounted): its marker is gone, so it is never
    // read; n3 reads from n1 instead.
    let marker = std::path::Path::new(&d1).join(nest_store::MARKER);
    let saved = std::fs::read(&marker).unwrap();
    std::fs::remove_file(&marker).unwrap();
    c.eventually("unusable", Duration::from_secs(10), |c| {
        c.node(2).data.disk(s1).is_none()
    })
    .await;
    let listed = p.disks().await.unwrap();
    let n2 = listed
        .iter()
        .find(|(h, _)| h.name == "n2")
        .unwrap()
        .1
        .as_ref()
        .unwrap()
        .clone();
    assert!(!n2[1].healthy, "{n2:?}");
    assert!(!c.node(2).vfs.holds_live(&c.attr(2, f).unwrap()));
    // Back: served again.
    std::fs::write(&marker, saved).unwrap();
    c.eventually("usable", Duration::from_secs(10), |c| {
        c.node(2).data.disk(s1).is_some()
    })
    .await;
    assert!(c.node(2).vfs.holds_live(&c.attr(2, f).unwrap()));

    // Drain: the copy moves to n2's live store, on n2.
    let job = p.drain_disk("n2 (D2)", None).await.unwrap();
    let j = wait_job(&c, job).await;
    assert!(j.error.is_none(), "{j:?}");
    c.converge().await;
    let st = stores_of(&c, f);
    assert!(st.contains(&StoreId(2)) && !st.contains(&s1), "{st:?}");
    c.eventually("disk emptied", Duration::from_secs(5), |_| {
        std::fs::read_dir(std::path::Path::new(&d1).join("objects"))
            .unwrap()
            .all(|d| {
                std::fs::read_dir(d.unwrap().path())
                    .unwrap()
                    .next()
                    .is_none()
            })
    })
    .await;
    p.remove_disk("n2 (D2)", false).await.unwrap();
    assert!(p.find_disk("n2 (D2)").is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_download_for_a_disk_moves_onto_it() {
    let c = ready(3).await;
    let p = c.node(1).placer.clone();
    let d = disk_dir(&c, 2, "nvme1");
    let s = p.add_disk("n2", &d, None).await.unwrap();
    // As a Hub fetch on n2 leaves them: blobs written through n2's mount,
    // here on its primary disk (its policy says so), and snapshot entries
    // linking to them.
    set_new_files(&c, "n2").await;
    let v2 = &c.node(2).vfs;
    let hub = v2.mkdir(FileId::ROOT, b"hub", 0o755).await.unwrap().id;
    let repo = v2.mkdir(hub, b"models--o--m", 0o755).await.unwrap().id;
    let blobs = v2.mkdir(repo, b"blobs", 0o755).await.unwrap().id;
    let snaps = v2.mkdir(repo, b"snapshots", 0o755).await.unwrap().id;
    let snap = v2.mkdir(snaps, b"abc", 0o755).await.unwrap().id;
    let mut files = Vec::new();
    for (i, n) in ["a.safetensors", "b.safetensors"].iter().enumerate() {
        let blob = format!("e{i}");
        let (a, fh, _) = v2
            .create(blobs, blob.as_bytes(), 0o644, oflags::WRONLY)
            .await
            .unwrap();
        v2.write(fh, 0, vec![i as u8 + 1; 1 << 20]).await.unwrap();
        v2.release(fh, None).await;
        v2.symlink(snap, n.as_bytes(), format!("../../blobs/{blob}").as_bytes())
            .await
            .unwrap();
        files.push(a.id);
    }
    for f in &files {
        c.eventually("stable", Duration::from_secs(5), |c| {
            c.attr(1, *f)
                .is_some_and(|x| x.gen_state == GenState::Stable)
        })
        .await;
        assert_eq!(stores_of(&c, *f), vec![StoreId(2)]);
    }
    let unmoved = p
        .settle_onto(
            None,
            NodeId(2),
            "/hub/models--o--m/snapshots/abc",
            vec![
                "a.safetensors".into(),
                "b.safetensors".into(),
                "gone".into(),
            ],
            s,
        )
        .await
        .unwrap();
    // The one that is not there is reported; the others are on the disk only.
    assert_eq!(unmoved, vec!["gone".to_string()]);
    c.converge().await;
    for (i, f) in files.iter().enumerate() {
        assert_eq!(stores_of(&c, *f), vec![s]);
        assert_eq!(
            read_all(&c.node(3).vfs, *f).await,
            vec![i as u8 + 1; 1 << 20]
        );
    }
    // A download for the primary whose files the mount put on the disk
    // (ADR-077) ends on the primary; one already there is left alone.
    let unmoved = p
        .settle_onto(
            None,
            NodeId(2),
            "/hub/models--o--m/snapshots/abc",
            vec!["a.safetensors".into(), "b.safetensors".into()],
            StoreId(2),
        )
        .await
        .unwrap();
    assert!(unmoved.is_empty(), "{unmoved:?}");
    let again = p
        .settle_onto(
            None,
            NodeId(2),
            "/hub/models--o--m/snapshots/abc",
            vec!["a.safetensors".into()],
            StoreId(2),
        )
        .await
        .unwrap();
    assert!(again.is_empty(), "{again:?}");
    c.converge().await;
    for (i, f) in files.iter().enumerate() {
        assert_eq!(stores_of(&c, *f), vec![StoreId(2)]);
        assert_eq!(
            read_all(&c.node(3).vfs, *f).await,
            vec![i as u8 + 1; 1 << 20]
        );
    }
}

/// Where n2 puts new files (ADR-077), as the API stores it.
async fn set_new_files(c: &TestCluster, mode: &str) {
    c.node(1).placer.set_new_files("n2", mode).await.unwrap();
    c.eventually("policy applied on n2", Duration::from_secs(5), |c| {
        c.node(2).placer.new_files(NodeId(2)).ok() == c.node(1).placer.new_files(NodeId(2)).ok()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn new_files_go_where_their_host_says_and_survive_a_crash_mid_write() {
    let mut c = ready(3).await;
    let p = c.node(1).placer.clone();
    let s2 = p
        .add_disk("n2", &disk_dir(&c, 2, "nvme1"), None)
        .await
        .unwrap();
    let s3 = p
        .add_disk("n2", &disk_dir(&c, 2, "nvme2"), None)
        .await
        .unwrap();

    // Fixed on D2: every new file is written there and its copy is D2's.
    set_new_files(&c, "n2 (D2)").await;
    assert_eq!(p.new_files(NodeId(2)).unwrap(), NewFiles::Disk(1));
    let mut on_d2 = Vec::new();
    for i in 0..4u8 {
        on_d2.push(write_file(&c, 2, &format!("d2-{i}"), i + 1, 1 << 20).await);
    }
    for f in &on_d2 {
        assert_eq!(stores_of(&c, *f), vec![s2], "{f}");
        assert_eq!(
            read_all(&c.node(3).vfs, *f).await,
            vec![1 + (f.0 - on_d2[0].0) as u8; 1 << 20]
        );
    }
    let d2 = c.node(2).data.disk(s2).unwrap();
    assert!(on_d2.iter().all(|f| {
        d2.store
            .exists(nest_store::ObjectKey::new(*f, Generation(1)))
    }));
    assert!(on_d2.iter().all(|f| {
        !c.node(2)
            .data
            .store()
            .exists(nest_store::ObjectKey::new(*f, Generation(1)))
    }));
    // Hosts with one disk, and other hosts' writes, are unaffected.
    // Reading them on n2 is a local read of D2, counted for D2 (not the
    // primary, not an archive).
    let before = c.node(2).vfs.store_reads();
    let local0 = c.node(2).vfs.local_read_bytes();
    assert_eq!(read_all(&c.node(2).vfs, on_d2[0]).await.len(), 1 << 20);
    let after = c.node(2).vfs.store_reads();
    let got = |v: &[(StoreId, u64)], s: StoreId| v.iter().find(|x| x.0 == s).unwrap().1;
    assert_eq!(got(&after, s2) - got(&before, s2), 1 << 20);
    assert_eq!(got(&after, StoreId(2)), got(&before, StoreId(2)));
    assert_eq!(c.node(2).vfs.local_read_bytes() - local0, 1 << 20);
    let n1 = write_file(&c, 1, "n1-file", 9, 4096).await;
    assert_eq!(stores_of(&c, n1), vec![StoreId(1)]);

    // The primary, named by the host's own name.
    set_new_files(&c, "n2").await;
    let f = write_file(&c, 2, "primary", 7, 4096).await;
    assert_eq!(stores_of(&c, f), vec![StoreId(2)]);

    // Most free: the emptiest of the three, each time.
    for n in 1..=3 {
        c.node(n).data.store().set_free(Some(1 << 30));
    }
    c.node(2)
        .data
        .disk(s2)
        .unwrap()
        .store
        .set_free(Some(2 << 30));
    c.node(2)
        .data
        .disk(s3)
        .unwrap()
        .store
        .set_free(Some(5 << 30));
    set_new_files(&c, "most-free").await;
    let f = write_file(&c, 2, "most-free", 3, 4096).await;
    assert_eq!(stores_of(&c, f), vec![s3]);

    // Weighted: every store with room gets some.
    set_new_files(&c, "weighted").await;
    c.node(2)
        .data
        .disk(s3)
        .unwrap()
        .store
        .set_free(Some(1 << 30));
    let mut seen = std::collections::HashSet::new();
    for i in 0..24u8 {
        let f = write_file(&c, 2, &format!("w-{i}"), i, 4096).await;
        seen.extend(stores_of(&c, f));
    }
    assert_eq!(seen.len(), 3, "{seen:?}");

    // A file half written on D2 when its host loses power keeps what it
    // had: found on D2 and finalized there, not recreated empty.
    set_new_files(&c, "n2 (D2)").await;
    let v2 = &c.node(2).vfs;
    let (a, fh, _) = v2
        .create(FileId::ROOT, b"interrupted", 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v2.write(fh, 0, vec![0x5a; 3 << 20]).await.unwrap();
    v2.fsync(fh, false).await.unwrap();
    assert!(
        d2.store
            .exists(nest_store::ObjectKey::new(a.id, a.generation))
    );
    drop(d2);
    c.power_loss(2, None).await;
    c.restart(2).await;
    c.eventually("n2 serving", Duration::from_secs(15), |c| {
        c.node(2).data.caught_up() && c.node(2).data.session().is_some()
    })
    .await;
    c.eventually("finalized on D2", Duration::from_secs(15), |c| {
        c.attr(1, a.id)
            .is_some_and(|x| x.gen_state == GenState::Stable)
    })
    .await;
    assert_eq!(stores_of(&c, a.id), vec![s2]);
    assert_eq!(read_all(&c.node(3).vfs, a.id).await, vec![0x5a; 3 << 20]);
    // A clean restart reconciles the disk and keeps every copy on it.
    c.stop(2).await;
    c.restart(2).await;
    c.eventually("n2 back", Duration::from_secs(10), |c| {
        c.node(2).data.caught_up()
    })
    .await;
    for f in on_d2.iter().chain([&a.id]) {
        assert_eq!(stores_of(&c, *f), vec![s2]);
        assert!(!read_all(&c.node(2).vfs, *f).await.is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_import_links_into_the_disk_its_files_are_on() {
    let c = ready(3).await;
    let p = c.node(1).placer.clone();
    // A disk and a quant beside it on a filesystem other than the hosts'
    // primaries (the crate's directory, against the system temp dir the
    // cluster runs in), where it differs; else every store shares one and
    // any of them could link it.
    let base = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let dir = base.path().join("disk");
    std::fs::create_dir_all(&dir).unwrap();
    let s2 = p.add_disk("n2", dir.to_str().unwrap(), None).await.unwrap();
    let src = base.path().join("n2-quant");
    std::fs::create_dir_all(&src).unwrap();
    for i in 0..3u8 {
        std::fs::write(src.join(format!("shard-{i}.bin")), vec![i + 1; 1 << 20]).unwrap();
    }
    let probe = c.state_dir(2).join("probe");
    let apart = std::fs::hard_link(src.join("shard-0.bin"), &probe).is_err();
    if !apart {
        let _ = std::fs::remove_file(&probe);
    }
    // Always give `shard-0.bin` an external hard link on the same filesystem as
    // `src` and the test disk (never depending on whether `TMPDIR` shares a FS
    // with the checkout) so ADR-096 sealed no-copy import always exercises
    // `st_nlink > 1` (e.g. hard-linked HF staging -> no-copy import).
    let ext_link = base.path().join("external-shard-0.bin");
    std::fs::hard_link(src.join("shard-0.bin"), &ext_link).unwrap();
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(
            std::fs::metadata(src.join("shard-0.bin")).unwrap().nlink(),
            2,
            "shard-0.bin must start with an external hard link before import"
        );
    }
    let job = c.node(2).placer.import(nest_place::import::ImportOptions {
        src: src.clone(),
        dst: "/quant".into(),
        r#move: false,
        seal: nest_place::import::SealMode::All,
        copy: false,
    });
    c.eventually("import done", Duration::from_secs(20), |c| {
        c.node(2).placer.job(job).is_some_and(|j| j.finished)
    })
    .await;
    let j = c.node(2).placer.job(job).unwrap();
    assert!(j.error.is_none(), "{j:?}");
    let r = c.node(1).meta.open_reader().unwrap();
    for i in 0..3u8 {
        let f = nest_meta::query::resolve_follow(&r, format!("/quant/shard-{i}.bin").as_bytes())
            .unwrap()
            .unwrap();
        let st = stores_of(&c, f);
        // A no-copy import keeps the source's own file (ADR-096): the
        // backing attribute names its inode, linked into the store (nlink >= 3
        // for externally hard-linked shard-0, >= 2 for single-link shards), on
        // the importer only, whichever of its disks took it.
        {
            use std::os::unix::fs::MetadataExt;
            let m = std::fs::metadata(src.join(format!("shard-{i}.bin"))).unwrap();
            let b = c.node(2).vfs.backing(f).unwrap();
            assert_eq!(
                (b.st_dev, b.st_ino, b.st_nlink),
                (m.dev(), m.ino(), m.nlink())
            );
            let min_nlink = if i == 0 { 3 } else { 2 };
            assert!(
                m.nlink() >= min_nlink,
                "shard {i}: expected nlink >= {min_nlink}, got {}",
                m.nlink()
            );
            assert!(matches!(c.node(1).vfs.backing(f), Err(NestError::NotFound)));
        }
        if apart {
            // Linked into the disk it sits on, the only store that can.
            assert_eq!(st, vec![s2], "shard {i}");
        } else {
            assert!(st == vec![StoreId(2)] || st == vec![s2], "{st:?}");
        }
        assert_eq!(read_all(&c.node(3).vfs, f).await, vec![i + 1; 1 << 20]);
    }
    if !apart {
        eprintln!("one filesystem here: linking into the matching disk not exercised");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn remote_write_to_only_copy_on_extra_disk() {
    let c = ready(3).await;
    let disk = c
        .node(1)
        .placer
        .add_disk("n2", &disk_dir(&c, 2, "extra"), None)
        .await
        .unwrap();
    set_new_files(&c, "n2 (D2)").await;
    let f = write_file(&c, 2, "remote", 7, 4096).await;
    c.converge().await;
    assert_eq!(stores_of(&c, f), vec![disk]);
    let v = &c.node(3).vfs;
    let (fh, _) = v.open(f, oflags::WRONLY).await.unwrap();
    v.write(fh, 0, vec![9]).await.unwrap();
    v.release(fh, None).await;
    c.eventually("stable on primary", Duration::from_secs(10), |c| {
        stores_of(c, f) == vec![StoreId(2)]
    })
    .await;
    let mut expected = vec![7; 4096];
    expected[0] = 9;
    assert_eq!(read_all(&c.node(1).vfs, f).await, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn replicate_tracks_hosts_before_and_after_failed_start() {
    let c = ready(4).await;
    let f = write_file(&c, 1, "spread", 5, 4096).await;
    c.converge().await;
    c.partition(&[1], &[3]);
    let id = c
        .node(1)
        .placer
        .replicate(
            Selector::parse("/spread", "/hub").unwrap(),
            vec!["n2".into(), "n3".into(), "n4".into()],
            1,
        )
        .await
        .unwrap();
    let job = wait_job(&c, id).await;
    c.heal();
    let error = job.error.as_deref().unwrap();
    assert!(
        error.contains("n3") && error.contains("may still be running"),
        "{error}"
    );
    assert!(job.hosts["n3"].finished);
    for name in ["n2", "n4"] {
        let part = &job.hosts[name];
        assert!(part.finished && part.done_files == 1, "{part:?}");
    }
    c.converge().await;
    let stores = stores_of(&c, f);
    assert!(stores.contains(&StoreId(2)) && stores.contains(&StoreId(4)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_writers_follow_the_grant_on_a_remote_extra_disk() {
    let c = ready(3).await;
    let disk = c
        .node(1)
        .placer
        .add_disk("n2", &disk_dir(&c, 2, "extra"), None)
        .await
        .unwrap();
    set_new_files(&c, "n2 (D2)").await;
    let f = write_file(&c, 2, "shared", 7, 4096).await;
    c.converge().await;
    assert_eq!(stores_of(&c, f), vec![disk]);
    let a = &c.node(1).vfs;
    let b = &c.node(3).vfs;
    let (fa, _) = a.open(f, oflags::WRONLY).await.unwrap();
    let (fb, _) = b.open(f, oflags::WRONLY).await.unwrap();

    // Start n3 first but delay its PrepareOwner at n2 until n1 has
    // taken ownership there. Keep both handles open across the race.
    c.node(2).rpc.filter().slow(
        NodeId(3),
        nest_rpc::service::DATA,
        Duration::from_millis(500),
    );
    let (second, first) = tokio::join!(biased; b.write(fb, 1, vec![8]), a.write(fa, 0, vec![9]));
    c.heal();
    first.unwrap();
    second.unwrap();
    a.release(fa, None).await;
    b.release(fb, None).await;
    c.eventually("stable on primary", Duration::from_secs(10), |c| {
        stores_of(c, f) == vec![StoreId(2)]
    })
    .await;
    let mut expected = vec![7; 4096];
    expected[..2].copy_from_slice(&[9, 8]);
    assert_eq!(read_all(a, f).await, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn disk_init_waits_for_registration_on_the_host() {
    let c = ready(3).await;
    let leader = c.wait_leader().await;
    let host = leader % 3 + 1;
    let path = disk_dir(&c, host, "lagged");
    // The leader and the other voter can commit before this host gets
    // RegisterStore. Let the admin request overtake Raft replication.
    c.node(host).rpc.filter().slow(
        NodeId(leader),
        nest_rpc::service::RAFT,
        Duration::from_millis(80),
    );
    let id = c
        .node(leader)
        .placer
        .add_disk(&format!("n{host}"), &path, None)
        .await
        .unwrap();
    c.heal();
    assert_eq!(id, NodeId(host).disk_store(1));
    assert!(c.node(host).data.disk(id).is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn empty_extra_disk_copy_falls_back_to_remote_primary() {
    let c = ready(3).await;
    let p = &c.node(1).placer;
    let disk = p
        .add_disk("n2", &disk_dir(&c, 2, "nvme1"), None)
        .await
        .unwrap();
    let file = write_file(&c, 1, "extra", 42, 4096).await;
    let job = p
        .replicate(
            Selector::parse("/extra", "/hub").unwrap(),
            vec!["n2 (D2)".into()],
            1,
        )
        .await
        .unwrap();
    assert!(wait_job(&c, job).await.error.is_none());
    c.converge().await;

    let node = c.node(2);
    let key = nest_store::ObjectKey::new(file, c.attr(2, file).unwrap().generation);
    let (source, store) = node.data.servable_local(key).unwrap();
    assert_eq!(source, disk);
    std::fs::write(store.path(key), b"").unwrap();
    assert_eq!(read_all(&node.vfs, file).await, vec![42; 4096]);
    assert_eq!(store.size(key).unwrap(), 0);
    assert_eq!(stores_of(&c, file), [StoreId(1), disk]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn recovery_checks_the_working_object_before_deleting_strays() {
    use nest_data::fsck::{FsckOptions, Orphans};
    use nest_store::ObjectKey;
    let c = ready(3).await;
    let p = &c.node(1).placer;
    let d2 = p
        .add_disk("n2", &disk_dir(&c, 2, "one"), None)
        .await
        .unwrap();
    let d3 = p
        .add_disk("n2", &disk_dir(&c, 2, "two"), None)
        .await
        .unwrap();
    set_new_files(&c, "n2 (D3)").await;
    let n = c.node(2);
    let (a, fh, _) = n
        .vfs
        .create(FileId::ROOT, b"interrupted", 0o644, oflags::WRONLY)
        .await
        .unwrap();
    n.vfs.write(fh, 0, vec![42; 4096]).await.unwrap();
    n.vfs.fsync(fh, false).await.unwrap();
    let key = ObjectKey::new(a.id, a.generation);
    let working = n.data.store_for(d3).unwrap().path(key);
    let missing = working.with_extension("hidden");
    std::fs::rename(&working, &missing).unwrap();
    std::os::unix::fs::symlink(&working, &working).unwrap();
    let opts = FsckOptions {
        repair: true,
        orphans: Orphans::Delete,
        deep: false,
        recheck: false,
        settle_owned: true,
        min_age: Duration::ZERO,
        host: "n2".into(),
        stamp: "test".into(),
    };
    n.data.working_done(key);
    let error = n.vfs.fsck(&opts).await.unwrap_err();
    assert!(
        error.to_string().contains(working.to_str().unwrap()),
        "{error}"
    );
    assert_eq!(c.attr(2, a.id).unwrap().gen_state, GenState::Owned);
    assert!(!n.data.store().path(key).exists());
    std::fs::rename(missing, &working).unwrap();
    let stray = ObjectKey::new(FileId(9_999_999), Generation(3));
    let paths = [d2, d3].map(|id| n.data.store_for(id).unwrap().path(stray));
    for path in &paths {
        std::fs::write(path, b"stray").unwrap();
    }
    let report = n.vfs.fsck(&opts).await.unwrap();
    assert!(report.unsaved().is_empty());
    assert!(paths.iter().all(|p| !p.exists()));
    c.converge().await;
    assert_eq!(stores_of(&c, a.id), vec![d3]);
    assert_eq!(std::fs::read(working).unwrap(), vec![42; 4096]);
    // The operation behind 'nest disk rm NAME --forget-copies' refuses the last copy.
    assert!(
        matches!(p.remove_disk("n2 (D3)", true).await, Err(NestError::Busy(s)) if s == "last live copy")
    );
    if let Some(cli) = std::env::var_os("NEST_TEST_CLI") {
        let result = tokio::process::Command::new(cli)
            .arg("--socket")
            .arg(c.node_config(1).api_socket())
            .args(["disk", "rm", "n2 (D3)", "--forget-copies"])
            .output()
            .await
            .unwrap();
        let err = String::from_utf8_lossy(&result.stderr);
        assert!(
            !result.status.success() && err.contains("last live copy"),
            "{err}"
        );
    }
    assert_eq!(stores_of(&c, a.id), vec![d3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn recovery_checks_listed_extra_copies_by_store() {
    use nest_data::fsck::{Action, FsckOptions, Issue, Orphans};
    use nest_store::ObjectKey;
    let c = ready(3).await;
    let p = &c.node(1).placer;
    let disk = p
        .add_disk("n2", &disk_dir(&c, 2, "one"), None)
        .await
        .unwrap();
    let n = c.node(2);
    let store = n.data.store_for(disk).unwrap();
    set_new_files(&c, "n2").await;
    let copied = write_file(&c, 2, "copied", 42, 4096).await;
    let absent = write_file(&c, 2, "absent", 43, 4096).await;
    let intact = write_file(&c, 2, "intact", 44, 4096).await;
    for name in ["/copied", "/absent", "/intact"] {
        let job = p
            .replicate(
                Selector::parse(name, "/hub").unwrap(),
                vec!["n2 (D2)".into()],
                1,
            )
            .await
            .unwrap();
        assert!(wait_job(&c, job).await.error.is_none());
    }
    c.converge().await;
    let key = |f| ObjectKey::new(f, c.attr(2, f).unwrap().generation);
    for f in [copied, absent, intact] {
        assert_eq!(stores_of(&c, f), [StoreId(2), disk]);
    }
    std::fs::write(store.path(key(copied)), b"short").unwrap();
    std::fs::remove_file(store.path(key(absent))).unwrap();
    let opts = FsckOptions {
        repair: true,
        orphans: Orphans::Quarantine,
        deep: false,
        recheck: false,
        settle_owned: true,
        min_age: Duration::ZERO,
        host: "n2".into(),
        stamp: "test".into(),
    };
    let report = n.vfs.fsck(&opts).await.unwrap();
    c.converge().await;
    assert_eq!(report.findings.len(), 2, "{report:?}");
    for finding in &report.findings {
        assert!(matches!(finding.action, Action::Retired), "{finding:?}");
        match finding.issue {
            Issue::Damaged {
                store: Some(id),
                file,
                expected: 4096,
                found: 5,
                other_copies: 1,
                ..
            } => assert_eq!((id, file), (disk.0, copied.0)),
            Issue::Missing {
                store: Some(id),
                file,
                other_copies: 1,
                ..
            } => assert_eq!((id, file), (disk.0, absent.0)),
            _ => panic!("unexpected finding {finding:?}"),
        }
    }
    for f in [copied, absent] {
        assert_eq!(stores_of(&c, f), [StoreId(2)]);
        assert_eq!(n.data.store().size(key(f)).unwrap(), 4096);
    }
    assert_eq!(stores_of(&c, intact), [StoreId(2), disk]);
    assert_eq!(store.size(key(intact)).unwrap(), 4096);
    assert!(!store.path(key(copied)).exists());

    // A nonempty fragment with no other listing must be preserved on D2.
    set_new_files(&c, "n2 (D2)").await;
    let only = write_file(&c, 2, "only", 45, 4096).await;
    c.converge().await;
    assert_eq!(stores_of(&c, only), [disk]);
    std::fs::write(store.path(key(only)), b"fragment").unwrap();
    let report = n.vfs.fsck(&opts).await.unwrap();
    assert_eq!(report.findings.len(), 1, "{report:?}");
    let finding = &report.findings[0];
    assert!(matches!(finding.issue, Issue::Damaged {
        store: Some(id), file, expected: 4096, found: 8, other_copies: 0, ..
    } if id == disk.0 && file == only.0));
    assert!(
        matches!(&finding.action, Action::Lost { to: Some(to) }
        if to == "/.lost+found/test/n2/only"),
        "{finding:?}"
    );
    c.converge().await;
    let mut saved = FileId::ROOT;
    for part in [".lost+found", "test", "n2", "only"] {
        saved = c.lookup(1, saved, part).unwrap();
    }
    assert_eq!(stores_of(&c, saved), [disk]);
    assert_eq!(read_all(&c.node(1).vfs, saved).await, b"fragment");
}

/// Regression test for #1603 (Part 3, #52724):
/// When a non-local coordinator (`n1`) calls `remove_disk("n2 (D2)", true)`,
/// the disk's actual holder (`n2`) MUST see the retiring state immediately so
/// concurrent `ProbeReplica` / eviction calls from another host (`n3`) cannot
/// confirm `n2 (D2)` as a surviving copy. Also verifies the offline-holder
/// fallback when `n2` is stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn coordinator_remove_disk_marks_retiring_on_holder_and_blocks_concurrent_probes() {
    let mut c = ready(3).await;
    let d2 = c
        .node(1)
        .placer
        .add_disk("n2", &disk_dir(&c, 2, "retire-d2"), None)
        .await
        .unwrap();

    // Create two files on n3 and replicate both onto n2 (D2) so each has live
    // copies on [n3, n2 (D2)].
    let f1 = write_file(&c, 3, "retire-a.bin", 0x11, 4096).await;
    let f2 = write_file(&c, 3, "retire-b.bin", 0x22, 4096).await;
    for path in ["/retire-a.bin", "/retire-b.bin"] {
        let job = c
            .node(1)
            .placer
            .replicate(
                Selector::parse(path, "/hub").unwrap(),
                vec!["n2 (D2)".into()],
                1,
            )
            .await
            .unwrap();
        assert!(wait_job(&c, job).await.error.is_none());
    }
    c.converge().await;
    let k1 = nest_store::ObjectKey::new(f1, c.attr(2, f1).unwrap().generation);
    assert_eq!(stores_of(&c, f1), vec![StoreId(3), d2]);
    assert_eq!(stores_of(&c, f2), vec![StoreId(3), d2]);

    // Delay n2 -> n3 DATA probes so n2 stays inside `forget_disk_copies` long
    // enough to deterministically observe retiring state on holder n2 and test
    // a concurrent eviction probe from n3 against n2 (D2).
    c.node(3).rpc.filter().slow(
        NodeId(2),
        nest_rpc::service::DATA,
        Duration::from_millis(800),
    );

    let coord = c.node(1).placer.clone();
    let rm_task = tokio::spawn(async move { coord.remove_disk("n2 (D2)", true).await });

    // Holder n2 MUST see `d2` retiring immediately (even though coordinator is n1).
    c.eventually(
        "holder n2 sees disk retiring during coordinator remove_disk",
        Duration::from_secs(5),
        |c| c.node(2).vfs.is_store_retiring(d2) && c.node(2).vfs.is_retiring(d2, k1),
    )
    .await;

    // Concurrent eviction of f1 on n3 probes n2 (D2) -> n2 MUST reject the
    // probe because d2 is marked retiring on n2!
    let evict_err = c
        .node(3)
        .vfs
        .evict_here(f1)
        .await
        .expect_err("n3 must not confirm retiring disk n2 (D2) as a surviving copy");
    assert!(
        matches!(evict_err, NestError::Unavailable(_)),
        "expected Unavailable (unconfirmed copy on retiring disk), got {evict_err:?}"
    );

    // Let n1's remove_disk finish cleanly.
    c.heal();
    let forgot = rm_task.await.unwrap().unwrap();
    assert_eq!(forgot, 2);
    assert!(
        !c.node(2).vfs.is_store_retiring(d2),
        "retiring mark on holder must clear once remove_disk completes"
    );
    c.converge().await;
    assert_eq!(stores_of(&c, f1), vec![StoreId(3)]);
    assert_eq!(stores_of(&c, f2), vec![StoreId(3)]);
    assert_eq!(read_all(&c.node(1).vfs, f1).await, vec![0x11; 4096]);
    assert_eq!(read_all(&c.node(1).vfs, f2).await, vec![0x22; 4096]);

    // Offline-holder fallback: add another disk on n2, stop n2, and confirm
    // coordinator n1 can still remove the dead host's disk with --forget-copies.
    let d3 = c
        .node(1)
        .placer
        .add_disk("n2", &disk_dir(&c, 2, "offline-d3"), None)
        .await
        .unwrap();
    let d3_name = c
        .node(1)
        .data
        .with_reader(nest_meta::query::stores)
        .unwrap()
        .into_iter()
        .find(|s| s.id == d3)
        .expect("d3 registered")
        .name;
    let job = c
        .node(1)
        .placer
        .replicate(
            Selector::parse("/retire-a.bin", "/hub").unwrap(),
            vec![d3_name.clone()],
            1,
        )
        .await
        .unwrap();
    assert!(wait_job(&c, job).await.error.is_none());
    c.converge().await;
    assert_eq!(stores_of(&c, f1), vec![StoreId(3), d3]);

    c.stop(2).await;
    let forgot_offline = c.node(1).placer.remove_disk(&d3_name, true).await.unwrap();
    assert_eq!(forgot_offline, 1);
    assert_eq!(stores_of(&c, f1), vec![StoreId(3)]);
    assert_eq!(read_all(&c.node(1).vfs, f1).await, vec![0x11; 4096]);
}
