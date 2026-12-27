//! The filesystem through a real kernel FUSE mount on this machine.

use nest_data::vfs::oflags;
use nest_testkit::TestCluster;
use nest_types::FileId;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{FileExt, MetadataExt, PermissionsExt};
use std::os::unix::io::AsRawFd;
use std::path::PathBuf;

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(f).await.unwrap()
}

async fn cluster_with_mount(n: u64) -> Option<(TestCluster, PathBuf)> {
    let c = TestCluster::start(n).await;
    c.eventually("caught up", std::time::Duration::from_secs(5), |c| {
        c.node(1).data.caught_up()
    })
    .await;
    let mp = c.mount(1)?;
    Some((c, mp))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn posix_basics_through_the_kernel() {
    let Some((c, mp)) = cluster_with_mount(3).await else {
        return;
    };
    blocking(move || {
        let d = mp.join("hub");
        fs::create_dir(&d).unwrap();
        assert!(fs::create_dir(&d).is_err());

        // Write, read back, stat.
        fs::write(d.join("config.json"), b"{\"a\": 1}").unwrap();
        assert_eq!(fs::read(d.join("config.json")).unwrap(), b"{\"a\": 1}");
        assert_eq!(fs::metadata(d.join("config.json")).unwrap().len(), 8);

        // Append, then overwrite in the middle.
        let mut f = OpenOptions::new()
            .append(true)
            .open(d.join("config.json"))
            .unwrap();
        f.write_all(b"\n").unwrap();
        drop(f);
        let f = OpenOptions::new()
            .write(true)
            .open(d.join("config.json"))
            .unwrap();
        f.write_all_at(b"b", 2).unwrap();
        drop(f);
        assert_eq!(fs::read(d.join("config.json")).unwrap(), b"{\"b\": 1}\n");

        // Truncate via set_len and via O_TRUNC.
        let f = OpenOptions::new()
            .write(true)
            .open(d.join("config.json"))
            .unwrap();
        f.set_len(3).unwrap();
        drop(f);
        assert_eq!(fs::read(d.join("config.json")).unwrap(), b"{\"b");
        fs::write(d.join("config.json"), b"new").unwrap();
        assert_eq!(fs::read(d.join("config.json")).unwrap(), b"new");

        // O_EXCL.
        assert!(
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(d.join("config.json"))
                .is_err()
        );

        // Rename over an existing file, hard links, symlinks.
        fs::write(d.join("a.incomplete"), b"blob").unwrap();
        fs::write(d.join("a"), b"old").unwrap();
        fs::rename(d.join("a.incomplete"), d.join("a")).unwrap();
        assert_eq!(fs::read(d.join("a")).unwrap(), b"blob");
        fs::hard_link(d.join("a"), d.join("a2")).unwrap();
        assert_eq!(fs::metadata(d.join("a")).unwrap().nlink(), 2);
        assert_eq!(
            fs::metadata(d.join("a")).unwrap().ino(),
            fs::metadata(d.join("a2")).unwrap().ino()
        );
        std::os::unix::fs::symlink("../hub/a", d.join("link")).unwrap();
        assert_eq!(
            fs::read_link(d.join("link")).unwrap(),
            PathBuf::from("../hub/a")
        );
        assert_eq!(fs::read(d.join("link")).unwrap(), b"blob");

        // Directory listing.
        let mut names: Vec<String> = fs::read_dir(&d)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        assert_eq!(names, vec!["a", "a2", "config.json", "link"]);

        // Permissions.
        fs::set_permissions(d.join("a"), fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(
            fs::metadata(d.join("a")).unwrap().permissions().mode() & 0o777,
            0o600
        );

        // Unlink while open: the open descriptor keeps working.
        let mut f = File::open(d.join("a2")).unwrap();
        fs::remove_file(d.join("a")).unwrap();
        fs::remove_file(d.join("a2")).unwrap();
        let mut s = String::new();
        f.read_to_string(&mut s).unwrap();
        assert_eq!(s, "blob");
        drop(f);

        // Directory removal.
        assert!(fs::remove_dir(&d).is_err());
        fs::remove_file(d.join("config.json")).unwrap();
        fs::remove_file(d.join("link")).unwrap();
        fs::remove_dir(&d).unwrap();
        assert!(fs::read_dir(&mp).unwrap().next().is_none());
    })
    .await;
    c.node(1).unmount();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn large_file_roundtrip_and_sparse_seek() {
    let Some((c, mp)) = cluster_with_mount(1).await else {
        return;
    };
    blocking(move || {
        let p = mp.join("shard.safetensors");
        let chunk: Vec<u8> = (0..(1 << 20)).map(|i| (i * 7 % 251) as u8).collect();
        let mut f = File::create(&p).unwrap();
        for _ in 0..64 {
            f.write_all(&chunk).unwrap();
        }
        f.sync_all().unwrap();
        drop(f);
        assert_eq!(fs::metadata(&p).unwrap().len(), 64 << 20);
        let mut f = File::open(&p).unwrap();
        let mut buf = vec![0u8; 1 << 20];
        for _ in 0..64 {
            f.read_exact(&mut buf).unwrap();
            assert!(buf == chunk);
        }
        // Positional reads across chunk boundaries.
        f.seek(SeekFrom::Start((5 << 20) - 3)).unwrap();
        let mut small = [0u8; 6];
        f.read_exact(&mut small).unwrap();
        let base = (5usize << 20) - 3;
        let want: Vec<u8> = (0..6)
            .map(|i| (((base + i) % (1 << 20)) * 7 % 251) as u8)
            .collect();
        assert_eq!(&small[..], &want[..]);
        // Writing past EOF leaves a hole that reads as zeros.
        let g = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(mp.join("sparse"))
            .unwrap();
        g.write_all_at(b"end", 10 << 20).unwrap();
        drop(g);
        let data = fs::read(mp.join("sparse")).unwrap();
        assert_eq!(data.len(), (10 << 20) + 3);
        assert!(data[..10 << 20].iter().all(|b| *b == 0));
    })
    .await;
    c.node(1).unmount();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn flock_is_exclusive_across_descriptors() {
    let Some((c, mp)) = cluster_with_mount(3).await else {
        return;
    };
    c.eventually("session", std::time::Duration::from_secs(5), |c| {
        c.node(1).data.session().is_some()
    })
    .await;
    blocking(move || {
        let p = mp.join("model.lock");
        let a = File::create(&p).unwrap();
        let b = File::open(&p).unwrap();
        unsafe {
            assert_eq!(libc::flock(a.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB), 0);
            assert_eq!(
                libc::flock(b.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB),
                -1
            );
            assert_eq!(
                std::io::Error::last_os_error().raw_os_error(),
                Some(libc::EWOULDBLOCK)
            );
        }
        // Closing releases the flock, but FUSE delivers that unlock with
        // the asynchronous RELEASE request, after close() has returned. Poll
        // the way huggingface's filelock does.
        drop(a);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            if unsafe { libc::flock(b.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "flock never released");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        unsafe {
            assert_eq!(libc::flock(b.as_raw_fd(), libc::LOCK_UN), 0);
        }
    })
    .await;
    c.node(1).unmount();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn sealed_files_are_immutable_and_mmap_readable() {
    let Some((c, mp)) = cluster_with_mount(1).await else {
        return;
    };
    let p = mp.join("blob");
    let p2 = p.clone();
    blocking(move || fs::write(&p2, vec![42u8; 3 << 20]).unwrap()).await;
    let id = c.lookup(1, nest_types::FileId::ROOT, "blob").unwrap();
    c.eventually("finalized", std::time::Duration::from_secs(3), |c| {
        c.attr(1, id).unwrap().gen_state == nest_types::GenState::Stable
    })
    .await;
    c.node(1).vfs.seal(id, true).await.unwrap();
    blocking(move || {
        // Writes are refused; reads (including mmap) see the content.
        let e = OpenOptions::new().write(true).open(&p).unwrap_err();
        assert_eq!(e.raw_os_error(), Some(libc::EPERM));
        let f = File::open(&p).unwrap();
        let len = 3 << 20;
        unsafe {
            let m = libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_PRIVATE,
                f.as_raw_fd(),
                0,
            );
            assert_ne!(m, libc::MAP_FAILED);
            let s = std::slice::from_raw_parts(m as *const u8, len);
            assert!(s.iter().all(|b| *b == 42));
            libc::munmap(m, len);
        }
        // Rename and unlink still work on sealed files.
        fs::rename(&p, p.with_file_name("blob2")).unwrap();
        fs::remove_file(p.with_file_name("blob2")).unwrap();
    })
    .await;
    c.node(1).unmount();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn explicit_times_survive_ownership_and_finalize() {
    let Some((c, mp)) = cluster_with_mount(1).await else {
        return;
    };
    let when = std::time::UNIX_EPOCH + std::time::Duration::new(1_577_808_000, 123_456_789);
    let p = mp.join("stamped");
    let p2 = p.clone();
    blocking(move || {
        // Freshly created (still owned by this node) and then stamped, as
        // `touch -d`, tar and rsync -t do.
        let f = File::create(&p2).unwrap();
        f.set_times(std::fs::FileTimes::new().set_modified(when))
            .unwrap();
        drop(f);
        assert_eq!(fs::metadata(&p2).unwrap().modified().unwrap(), when);
    })
    .await;
    let id = c.lookup(1, nest_types::FileId::ROOT, "stamped").unwrap();
    c.eventually("finalized", std::time::Duration::from_secs(3), |c| {
        c.attr(1, id).unwrap().gen_state == nest_types::GenState::Stable
    })
    .await;
    blocking(move || assert_eq!(fs::metadata(&p).unwrap().modified().unwrap(), when)).await;
    c.node(1).unmount();
}

/// hf_xet's download pattern: several threads pwrite disjoint ranges of one
/// `.incomplete` file in arbitrary order, then it is renamed into place.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn parallel_random_offset_writers() {
    let Some((c, mp)) = cluster_with_mount(1).await else {
        return;
    };
    blocking(move || {
        let tmp = mp.join("blob.incomplete");
        let blocks = 96usize;
        let bs = 1usize << 20;
        let f = std::sync::Arc::new(File::create(&tmp).unwrap());
        // A fixed shuffle of block order.
        let mut order: Vec<usize> = (0..blocks).collect();
        let mut x = 0x2545F4914F6CDD1Du64;
        for i in (1..blocks).rev() {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            order.swap(i, (x % (i as u64 + 1)) as usize);
        }
        let order = std::sync::Arc::new(order);
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let (f, order) = (f.clone(), order.clone());
                std::thread::spawn(move || {
                    for &b in order.iter().skip(t).step_by(8) {
                        let data = vec![(b % 251) as u8; bs];
                        f.write_all_at(&data, (b * bs) as u64).unwrap();
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        drop(f);
        fs::rename(&tmp, mp.join("blob")).unwrap();
        let data = fs::read(mp.join("blob")).unwrap();
        assert_eq!(data.len(), blocks * bs);
        for b in 0..blocks {
            assert!(
                data[b * bs..(b + 1) * bs]
                    .iter()
                    .all(|v| *v == (b % 251) as u8),
                "block {b}"
            );
        }
    })
    .await;
    c.node(1).unmount();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn seal_through_an_extended_attribute() {
    let Some((c, mp)) = cluster_with_mount(1).await else {
        return;
    };
    let p = mp.join("weights.safetensors");
    let p2 = p.clone();
    blocking(move || fs::write(&p2, b"tensor").unwrap()).await;
    let id = c
        .lookup(1, nest_types::FileId::ROOT, "weights.safetensors")
        .unwrap();
    c.eventually("stable", std::time::Duration::from_secs(3), |c| {
        c.attr(1, id).unwrap().gen_state == nest_types::GenState::Stable
    })
    .await;
    blocking(move || {
        use std::ffi::CString;
        let path = CString::new(p.as_os_str().as_encoded_bytes()).unwrap();
        let name = CString::new("user.sparknest.sealed").unwrap();
        let get = || {
            let mut buf = [0u8; 8];
            let n = unsafe {
                libc::getxattr(
                    path.as_ptr(),
                    name.as_ptr(),
                    buf.as_mut_ptr() as *mut _,
                    buf.len(),
                )
            };
            assert!(n > 0, "getxattr: {}", std::io::Error::last_os_error());
            buf[..n as usize].to_vec()
        };
        assert_eq!(get(), b"0");
        let r = unsafe {
            libc::setxattr(
                path.as_ptr(),
                name.as_ptr(),
                b"1".as_ptr() as *const _,
                1,
                0,
            )
        };
        assert_eq!(r, 0, "setxattr: {}", std::io::Error::last_os_error());
        assert_eq!(get(), b"1");
        assert_eq!(
            OpenOptions::new()
                .write(true)
                .open(&p)
                .unwrap_err()
                .raw_os_error(),
            Some(libc::EPERM)
        );
        assert_eq!(fs::read(&p).unwrap(), b"tensor");
    })
    .await;
    c.node(1).unmount();
}

/// With `fuse.enable_uring=1`, requests are served through the per-CPU
/// rings rather than /dev/fuse, and behave the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn io_uring_serves_requests_when_the_kernel_offers_it() {
    let Some((c, mp)) = cluster_with_mount(1).await else {
        return;
    };
    if std::fs::read_to_string("/sys/module/fuse/parameters/enable_uring")
        .map(|s| s.trim() != "Y")
        .unwrap_or(true)
    {
        eprintln!("skipping: fuse.enable_uring is off on this host");
        c.node(1).unmount();
        return;
    }
    let (queues, before) = c.node(1).io_uring().unwrap();
    assert!(queues > 0, "no io_uring queues running");
    let dir = mp.clone();
    let n = blocking(move || {
        let mut n = 0u64;
        for i in 0..200 {
            let p = dir.join(format!("u{i}"));
            let data = vec![i as u8; 4096 + i * 1000];
            std::fs::write(&p, &data).unwrap();
            assert_eq!(std::fs::read(&p).unwrap(), data);
            n += std::fs::metadata(&p).unwrap().len();
        }
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 200);
        n
    })
    .await;
    assert!(n > 0);
    let (_, after) = c.node(1).io_uring().unwrap();
    assert!(
        after > before + 800,
        "only {} requests came through io_uring",
        after - before
    );
    c.node(1).unmount();
}

fn uring_enabled() -> bool {
    std::fs::read_to_string("/sys/module/fuse/parameters/enable_uring")
        .map(|s| s.trim() == "Y")
        .unwrap_or(false)
}

/// A listing carries attributes (READDIRPLUS): stat after readdir, as `du`
/// and `ls -l` do, costs no LOOKUP per entry (ADR-054).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn listing_then_stat_takes_no_request_per_entry() {
    let Some((c, mp)) = cluster_with_mount(1).await else {
        return;
    };
    if !uring_enabled() {
        eprintln!("skipping: fuse.enable_uring is off on this host");
        c.node(1).unmount();
        return;
    }
    // Made behind the kernel's back, so it has nothing cached.
    let v = &c.node(1).vfs;
    let dir = v.mkdir(FileId::ROOT, b"many", 0o755).await.unwrap();
    for i in 0..300u64 {
        let name = format!("f{i}");
        let (_, fh, _) = v
            .create(dir.id, name.as_bytes(), 0o644, oflags::WRONLY)
            .await
            .unwrap();
        v.write(fh, 0, vec![1; i as usize]).await.unwrap();
        v.release(fh, None).await;
    }
    let (_, before) = c.node(1).io_uring().unwrap();
    let d = mp.join("many");
    let total = blocking(move || {
        fs::read_dir(&d)
            .unwrap()
            .map(|e| fs::symlink_metadata(e.unwrap().path()).unwrap().len())
            .sum::<u64>()
    })
    .await;
    let (_, after) = c.node(1).io_uring().unwrap();
    assert_eq!(total, (0..300).sum::<u64>());
    assert!(
        after - before < 30,
        "{} requests to list and stat 300 files",
        after - before
    );
    c.node(1).unmount();
}

/// A file being written on another host is listed with its live size: its
/// attributes are not cached from the listing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn listing_shows_the_live_size_of_a_file_written_elsewhere() {
    let Some((c, mp)) = cluster_with_mount(3).await else {
        return;
    };
    let v2 = &c.node(2).vfs;
    let (_, fh, _) = v2
        .create(FileId::ROOT, b"log", 0o644, oflags::WRONLY)
        .await
        .unwrap();
    v2.write(fh, 0, b"hello".to_vec()).await.unwrap();
    c.converge().await;
    let sizes = |mp: PathBuf| {
        blocking(move || {
            fs::read_dir(&mp)
                .unwrap()
                .map(|e| fs::symlink_metadata(e.unwrap().path()).unwrap().len())
                .collect::<Vec<_>>()
        })
    };
    assert_eq!(sizes(mp.clone()).await, vec![5]);
    v2.write(fh, 5, b" world".to_vec()).await.unwrap();
    assert_eq!(sizes(mp.clone()).await, vec![11]);
    v2.release(fh, None).await;
    c.node(1).unmount();
}

/// Files in the bare mountpoint would be hidden by the mount: refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refuses_a_nonempty_mountpoint() {
    if !std::path::Path::new("/dev/fuse").exists() {
        return;
    }
    let c = TestCluster::start(1).await;
    let d = c.root_dir().join("mnt-nonempty");
    std::fs::create_dir_all(&d).unwrap();
    std::fs::write(d.join("written-while-unmounted"), b"x").unwrap();
    let e = c.node(1).mount_at(&d).unwrap_err();
    assert!(format!("{e:#}").contains("not empty"), "{e:#}");
}

/// Files written into the bare mountpoint are moved aside, the mount goes
/// ahead, and they reappear under /.lost+found/<run>/<host>/unmounted/.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rescues_files_written_while_unmounted() {
    if !std::path::Path::new("/dev/fuse").exists() {
        return;
    }
    let c = TestCluster::start(1).await;
    let mp = c.state_dir(1).join("mnt-rescue");
    std::fs::create_dir_all(mp.join("sub")).unwrap();
    std::fs::write(mp.join("sub/while-unmounted.txt"), b"keep me").unwrap();
    c.node(1).mount_with_rescue(&mp).unwrap();
    let mp2 = mp.clone();
    let found = blocking(move || {
        for _ in 0..200 {
            let lf = mp2.join(".lost+found");
            if let Ok(runs) = std::fs::read_dir(&lf) {
                for r in runs.flatten() {
                    let p = r.path().join("n1/unmounted/sub/while-unmounted.txt");
                    if let Ok(b) = std::fs::read(&p) {
                        return Some(b);
                    }
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        None
    })
    .await;
    assert_eq!(found.as_deref(), Some(b"keep me".as_slice()));
    c.node(1).unmount();
}

/// Read-only placement attributes (ADR-064): answered by getxattr, never
/// listed (so `cp -a` and `rsync -X` do not copy them), refused on set.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn placement_attributes_are_readable_and_never_listed() {
    let Some((c, mp)) = cluster_with_mount(3).await else {
        return;
    };
    let p = mp.join("shard.safetensors");
    let p2 = p.clone();
    blocking(move || fs::write(&p2, vec![7u8; 1 << 16]).unwrap()).await;
    let id = c.lookup(1, FileId::ROOT, "shard.safetensors").unwrap();
    c.eventually("stable", std::time::Duration::from_secs(3), |c| {
        c.attr(1, id).unwrap().gen_state == nest_types::GenState::Stable
    })
    .await;
    // A second copy, on node 2.
    c.converge().await;
    assert!(c.node(2).vfs.replicate_here(id).await.unwrap() > 0);
    // A copy is listed once its host has registered its name.
    c.eventually("both copies", std::time::Duration::from_secs(8), |c| {
        c.node(1).vfs.copies(id).unwrap().1.len() == 2
    })
    .await;
    let (_, copies) = c.node(1).vfs.copies(id).unwrap();
    let names: Vec<String> = copies.iter().map(|x| x.store.clone()).collect();
    let mp2 = mp.clone();
    blocking(move || {
        use std::ffi::CString;
        let get = |path: &std::path::Path, name: &str| -> Result<Vec<u8>, i32> {
            let path = CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
            let name = CString::new(name).unwrap();
            let mut buf = vec![0u8; 4096];
            let n = unsafe {
                libc::getxattr(
                    path.as_ptr(),
                    name.as_ptr(),
                    buf.as_mut_ptr() as *mut _,
                    buf.len(),
                )
            };
            if n < 0 {
                return Err(std::io::Error::last_os_error().raw_os_error().unwrap());
            }
            buf.truncate(n as usize);
            Ok(buf)
        };
        // hosts: both holders, this host's own copy first.
        let hosts = String::from_utf8(get(&p, "user.sparknest.hosts").unwrap()).unwrap();
        assert_eq!(hosts.split(',').count(), 2, "{hosts}");
        assert_eq!(hosts.split(',').next().unwrap(), names[0], "{hosts}");
        // where: size, generation, copies with their kinds.
        let w: serde_json::Value =
            serde_json::from_slice(&get(&p, "user.sparknest.where").unwrap()).unwrap();
        assert_eq!(w["size"], 1 << 16, "{w}");
        assert_eq!(w["copies"][0]["kind"], "local", "{w}");
        assert_eq!(w["copies"][1]["kind"], "fabric", "{w}");
        // cluster: on the root only.
        let cl: serde_json::Value =
            serde_json::from_slice(&get(&mp2, "user.sparknest.cluster").unwrap()).unwrap();
        assert_eq!(cl["hosts"].as_array().unwrap().len(), 3, "{cl}");
        assert_eq!(
            cl["hosts"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|h| h["me"] == true)
                .count(),
            1,
            "{cl}"
        );
        assert_eq!(get(&p, "user.sparknest.cluster"), Err(libc::ENODATA));
        // Directories have no placement.
        assert_eq!(get(&mp2, "user.sparknest.hosts"), Err(libc::ENODATA));
        // Never listed: only the seal attribute is.
        let path = CString::new(p.as_os_str().as_encoded_bytes()).unwrap();
        let mut buf = vec![0u8; 4096];
        let n = unsafe { libc::listxattr(path.as_ptr(), buf.as_mut_ptr() as *mut _, buf.len()) };
        assert!(n > 0);
        assert_eq!(&buf[..n as usize], b"user.sparknest.sealed\0");
        // Read-only.
        let name = CString::new("user.sparknest.hosts").unwrap();
        let r = unsafe {
            libc::setxattr(
                path.as_ptr(),
                name.as_ptr(),
                b"x".as_ptr() as *const _,
                1,
                0,
            )
        };
        assert_eq!(r, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EPERM)
        );
    })
    .await;
    c.node(1).unmount();
}

/// `getxattr(path, name)` with a buffer of `len` bytes: the value, or errno.
fn getx(path: &std::path::Path, name: &str, len: usize) -> Result<Vec<u8>, i32> {
    use std::ffi::CString;
    let path = CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
    let name = CString::new(name).unwrap();
    let mut buf = vec![0u8; len];
    let n = unsafe {
        libc::getxattr(
            path.as_ptr(),
            name.as_ptr(),
            buf.as_mut_ptr() as *mut _,
            buf.len(),
        )
    };
    if n < 0 {
        return Err(std::io::Error::last_os_error().raw_os_error().unwrap());
    }
    buf.truncate(n as usize);
    Ok(buf)
}

/// The backing attribute through the kernel (ADR-096): the local object
/// file's identity for a sealed file, followed through symlinks like
/// stat(2); ENODATA where there is none; never listed; never writable.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn backing_attribute_names_the_local_object_file() {
    let Some((c, mp)) = cluster_with_mount(3).await else {
        return;
    };
    let p = mp.join("shard.safetensors");
    let p2 = p.clone();
    blocking(move || fs::write(&p2, vec![5u8; 1 << 16]).unwrap()).await;
    let id = c.lookup(1, FileId::ROOT, "shard.safetensors").unwrap();
    c.eventually("stable", std::time::Duration::from_secs(3), |c| {
        c.attr(1, id).unwrap().gen_state == nest_types::GenState::Stable
    })
    .await;
    const ATTR: &str = "user.sparknest.backing";
    // Not sealed yet: nothing.
    let p2 = p.clone();
    assert_eq!(
        blocking(move || getx(&p2, ATTR, 4096)).await,
        Err(libc::ENODATA)
    );
    let sealed = c.node(1).vfs.seal(id, true).await.unwrap();
    let object = c
        .node(1)
        .data
        .store()
        .path(nest_store::ObjectKey::new(id, sealed.generation));
    let mp2 = mp.clone();
    blocking(move || {
        use std::ffi::CString;
        let m = fs::symlink_metadata(&object).unwrap();
        let b: serde_json::Value = serde_json::from_slice(&getx(&p, ATTR, 4096).unwrap()).unwrap();
        assert_eq!(b["node"], 1, "{b}");
        assert_eq!(b["file_id"], fs::metadata(&p).unwrap().ino(), "{b}");
        assert_eq!(b["generation"], sealed.generation.0, "{b}");
        assert_eq!(b["size"], 1 << 16, "{b}");
        assert_eq!(b["st_dev"], m.dev(), "{b}");
        assert_eq!(b["st_ino"], m.ino(), "{b}");
        assert_eq!(b["st_nlink"], m.nlink(), "{b}");
        // Through a symlink (an HF snapshot entry), like stat(2).
        let link = mp2.join("snapshot-entry");
        std::os::unix::fs::symlink("shard.safetensors", &link).unwrap();
        assert_eq!(
            getx(&link, ATTR, 4096).unwrap(),
            getx(&p, ATTR, 4096).unwrap()
        );
        // Its size when asked with no buffer; ERANGE when the buffer is short.
        let len = getx(&p, ATTR, 4096).unwrap().len();
        let path = CString::new(p.as_os_str().as_encoded_bytes()).unwrap();
        let name = CString::new(ATTR).unwrap();
        let n = unsafe { libc::getxattr(path.as_ptr(), name.as_ptr(), std::ptr::null_mut(), 0) };
        assert_eq!(n as usize, len);
        assert_eq!(getx(&p, ATTR, 4), Err(libc::ERANGE));
        // Directories have none.
        assert_eq!(getx(&mp2, ATTR, 4096), Err(libc::ENODATA));
        // Never listed: only the seal attribute is.
        let mut buf = vec![0u8; 4096];
        let n = unsafe { libc::listxattr(path.as_ptr(), buf.as_mut_ptr() as *mut _, buf.len()) };
        assert_eq!(&buf[..n as usize], b"user.sparknest.sealed\0");
        // Read-only: set and remove are refused.
        let r = unsafe {
            libc::setxattr(
                path.as_ptr(),
                name.as_ptr(),
                b"{}".as_ptr() as *const _,
                2,
                0,
            )
        };
        assert_eq!(r, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EPERM)
        );
        let r = unsafe { libc::removexattr(path.as_ptr(), name.as_ptr()) };
        assert_eq!(r, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EPERM)
        );
    })
    .await;
    c.node(1).unmount();
}

/// Closing a sealed file opened for reading asks the daemon nothing, so it
/// never waits behind reads of a host that is gone (CuteAFD #1344: killed
/// servers hung in the FLUSH of files on this very host). Files open for
/// writing keep their FLUSH.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn closing_a_sealed_file_does_not_wait_behind_stuck_reads() {
    use std::time::{Duration, Instant};
    let mut tuning = nest_testkit::fast_tuning();
    let wait = Duration::from_secs(4);
    tuning.vfs.restart_wait = wait;
    let mut c = TestCluster::start_with(3, tuning).await;
    c.eventually("caught up", Duration::from_secs(5), |c| {
        (1..=3).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    for (on, name, mib) in [(1, "here", 1), (3, "there", 20), (1, "probe", 1)] {
        let v = c.node(on).vfs.clone();
        let (a, fh, _) = v
            .create(FileId::ROOT, name.as_bytes(), 0o644, oflags::WRONLY)
            .await
            .unwrap();
        for i in 0..mib {
            v.write(fh, i << 20, vec![7; 1 << 20]).await.unwrap();
        }
        v.release(fh, None).await;
        c.eventually("stable", Duration::from_secs(5), |c| {
            c.attr(on, a.id)
                .is_some_and(|a| a.gen_state == nest_types::GenState::Stable)
        })
        .await;
        v.seal(a.id, true).await.unwrap();
    }
    c.converge().await;
    let Some(mp) = c.mount(1) else { return };
    let (here, there, new) = (mp.join("here"), mp.join("there"), mp.join("new"));
    let (here, there, new) = blocking(move || {
        let new = File::create(new).unwrap();
        (File::open(here).unwrap(), File::open(there).unwrap(), new)
    })
    .await;
    let probe = mp.join("probe");
    let mut writer = File::create(mp.join("written")).unwrap();
    writer.write_all(b"x").unwrap();
    c.stop(3).await;
    // On a thread of its own, which stays on one CPU: so do its requests.
    let (healthy, sealed, written) = std::thread::spawn(move || {
        // SAFETY: a zeroed cpu_set_t is valid, and only this thread moves.
        unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_SET(libc::sched_getcpu() as usize, &mut set);
            assert_eq!(libc::sched_setaffinity(0, size_of_val(&set), &set), 0);
        }
        let advise = |i: i64| {
            // SAFETY: plain advice on an open descriptor.
            let r = unsafe {
                libc::posix_fadvise(
                    there.as_raw_fd(),
                    i << 20,
                    128 << 10,
                    libc::POSIX_FADV_WILLNEED,
                )
            };
            assert_eq!(r, 0);
        };
        // #1346: a typical readahead burst must still leave room for
        // metadata and FLUSH, even when submitted immediately afterwards.
        (0..16).for_each(advise);
        let t = Instant::now();
        assert_eq!(probe.metadata().unwrap().len(), 1 << 20);
        let _opened = File::open(probe).unwrap();
        // SAFETY: transfer ownership once to observe FLUSH errors.
        let fd = std::os::fd::IntoRawFd::into_raw_fd(writer);
        assert_eq!(unsafe { libc::close(fd) }, 0);
        let healthy = t.elapsed();
        // #1344: exceed the new depth to check NOFLUSH under saturation.
        (16..20).for_each(advise);
        std::thread::sleep(Duration::from_millis(300));
        let t = Instant::now();
        drop(here);
        let sealed = t.elapsed();
        let t = Instant::now();
        drop(new);
        (healthy, sealed, t.elapsed())
    })
    .join()
    .unwrap();
    assert!(sealed < Duration::from_millis(500), "waited {sealed:?}");
    if nest_fuse_uring() {
        assert!(healthy < wait / 4, "same CPU: {healthy:?}");
        assert!(written > wait / 4, "the queue was not blocked: {written:?}");
    }
    c.node(1).unmount();
}

fn nest_fuse_uring() -> bool {
    fs::read_to_string("/sys/module/fuse/parameters/enable_uring")
        .is_ok_and(|s| matches!(s.trim(), "Y" | "1"))
}

/// Without a FLUSH, a `fcntl` lock on a sealed file goes with the last
/// descriptor of its open.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lock_on_a_sealed_file_ends_with_its_last_descriptor() {
    let Some((c, mp)) = cluster_with_mount(1).await else {
        return;
    };
    let p = mp.join("blob");
    let p2 = p.clone();
    blocking(move || fs::write(p2, b"sealed").unwrap()).await;
    let id = c.lookup(1, FileId::ROOT, "blob").unwrap();
    c.eventually("finalized", std::time::Duration::from_secs(3), |c| {
        c.attr(1, id).unwrap().gen_state == nest_types::GenState::Stable
    })
    .await;
    let v = c.node(1).vfs.clone();
    v.seal(id, true).await.unwrap();
    let (other, _) = v.open(id, 0).await.unwrap();
    let locked = || {
        v.getlk(other, 1, 0, i64::MAX as u64, true)
            .unwrap()
            .is_some()
    };
    let (f, dup) = blocking(move || {
        let f = File::open(p).unwrap();
        // SAFETY: a zeroed flock is valid; the descriptor is open.
        unsafe {
            let mut l: libc::flock = std::mem::zeroed();
            l.l_type = libc::F_RDLCK as _;
            assert_eq!(libc::fcntl(f.as_raw_fd(), libc::F_SETLK, &l), 0);
        }
        let dup = f.try_clone().unwrap();
        (f, dup)
    })
    .await;
    assert!(locked());
    blocking(move || drop(f)).await;
    assert!(locked(), "a descriptor of the open is left");
    blocking(move || drop(dup)).await;
    c.eventually("unlocked", std::time::Duration::from_secs(3), |_| !locked())
        .await;
    v.release(other, None).await;
    c.node(1).unmount();
}

/// Child-process helper for [`teardown_unmounts_normal_and_rescue_mounts_after_sigkill`]:
/// boots a real `sparknestd::Node`, mounts FUSE at `NEST_TEST_MOUNT_PATH`
/// (either directly or via `mount_with_rescue`), prints `MOUNTED`, and waits
/// to be hard-killed with `SIGKILL`.
#[test]
#[ignore = "helper process for teardown_unmounts_normal_and_rescue_mounts_after_sigkill"]
fn killed_mount_helper() {
    let Ok(cfg_path) = std::env::var("NEST_TEST_NODE_CFG") else {
        return;
    };
    let boot = std::env::var("NEST_TEST_NODE_BOOT").unwrap();
    let mp = PathBuf::from(std::env::var("NEST_TEST_MOUNT_PATH").unwrap());
    let rescue = std::env::var("NEST_TEST_MOUNT_RESCUE").is_ok_and(|v| v == "1");
    let cfg: nest_testkit::sparknestd::config::Config =
        toml::from_str(&fs::read_to_string(&cfg_path).unwrap()).unwrap();
    let mut tuning = nest_testkit::fast_tuning();
    tuning.boot_id = Some(boot);
    nest_testkit::init_tracing();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut tries = 0;
        let node = loop {
            match nest_testkit::sparknestd::Node::start(
                cfg.clone(),
                b"testkit-secret".to_vec(),
                tuning.clone(),
                false,
            )
            .await
            {
                Ok(n) => break n,
                Err(e) if tries < 100 && format!("{e:#}").contains("Address already in use") => {
                    tries += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                Err(e) => panic!("helper starting node: {e:#}"),
            }
        };
        if rescue {
            node.mount_with_rescue(&mp).unwrap();
        } else {
            node.mount_at(&mp).unwrap();
        }
        println!("MOUNTED");
        let _ = std::io::stdout().flush();
        // Hold the mount open until the parent sends SIGKILL (bounded safety
        // sleep so a detached helper cannot linger forever).
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    });
}

struct KillOnDrop(Option<std::process::Child>);

impl KillOnDrop {
    fn kill_and_wait(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

async fn verify_killed_mount_teardown(rescue: bool, hold_open_fd: bool) {
    let mut c = TestCluster::start(1).await;
    c.eventually("caught up", std::time::Duration::from_secs(5), |c| {
        c.node(1).data.caught_up()
    })
    .await;
    let root = c.root_dir().to_path_buf();
    let mp = if rescue {
        let p = c.state_dir(1).join("mnt-rescue");
        fs::create_dir_all(p.join("sub")).unwrap();
        fs::write(p.join("sub/while-unmounted.txt"), b"keep me").unwrap();
        p
    } else {
        let p = root.join("mnt1");
        fs::create_dir_all(&p).unwrap();
        p
    };

    let cfg = c.node_config(1);
    let boot = c.boot_id(1);
    let cfg_path = root.join("node1-killed.toml");
    let log_path = root.join("node1-killed.log");
    fs::write(&cfg.cluster.secret_file, b"testkit-secret").unwrap();
    fs::write(&cfg_path, toml::to_string(&cfg).unwrap()).unwrap();
    c.stop(1).await;

    let log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "killed_mount_helper", "--ignored", "--nocapture"])
        .env("NEST_TEST_NODE_CFG", &cfg_path)
        .env("NEST_TEST_NODE_BOOT", &boot)
        .env("NEST_TEST_MOUNT_PATH", &mp)
        .env("NEST_TEST_MOUNT_RESCUE", if rescue { "1" } else { "0" })
        .stdin(std::process::Stdio::null())
        .stdout(log_file.try_clone().unwrap())
        .stderr(log_file)
        .spawn()
        .unwrap();
    let mut child = KillOnDrop(Some(child));

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        if fs::read_to_string(&log_path)
            .unwrap_or_default()
            .lines()
            .any(|l| l == "MOUNTED")
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "helper never mounted; log:\n{}",
            fs::read_to_string(&log_path).unwrap_or_default()
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }

    assert_eq!(
        nest_testkit::sparknest_mounts_under(&root).unwrap(),
        vec![mp.clone()],
        "mount should be live in /proc/mounts before SIGKILL"
    );
    let mp_check = mp.clone();
    assert!(blocking(move || fs::read_dir(&mp_check).is_ok()).await);

    // Optionally hold an open descriptor on the mountpoint so `fusermount3 -u`
    // returns EBUSY and teardown must fall back to `fusermount3 -uz`.
    let held = if hold_open_fd {
        let mp_open = mp.clone();
        Some(blocking(move || File::open(&mp_open).unwrap()).await)
    } else {
        None
    };

    // Hard-kill the node process with SIGKILL so its own Drop never runs.
    child.kill_and_wait();

    // Confirm we actually reproduced the dead ENOTCONN FUSE mount before
    // teardown (FUSE-over-io_uring may briefly return ECONNABORTED/ECANCELED
    // while kernel ring teardown completes before settling on ENOTCONN).
    assert_eq!(
        nest_testkit::sparknest_mounts_under(&root).unwrap(),
        vec![mp.clone()],
        "killed node should leave dead mount prior to harness teardown (rescue={rescue}, hold_open_fd={hold_open_fd})"
    );
    let dead_deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        match fs::read_dir(&mp) {
            Err(e) if e.raw_os_error() == Some(libc::ENOTCONN) => break,
            Err(e)
                if matches!(e.raw_os_error(), Some(libc::ECONNABORTED | libc::ECANCELED))
                    && std::time::Instant::now() < dead_deadline =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            other => panic!(
                "dead FUSE mount should settle to ENOTCONN (rescue={rescue}, hold_open_fd={hold_open_fd}), got {other:?}"
            ),
        }
    }

    // Dropping the test harness must unmount the dead FUSE mount BEFORE
    // removing the tempdir.
    drop(c);

    let remaining = nest_testkit::sparknest_mounts_under(&root).unwrap();
    assert!(
        remaining.is_empty(),
        "teardown leaked fuse.sparknest mounts under {}: {:?}",
        root.display(),
        remaining
    );
    assert!(
        !root.exists(),
        "tempdir {} should be removed cleanly after unmount",
        root.display()
    );
    drop(held);
}

/// Regression test (#1510): hard-killing a mounted node (`SIGKILL`) leaves a
/// dead `ENOTCONN` FUSE mount; dropping `TestCluster` must cleanly unmount
/// both normal (`mnt1`) and rescue (`node1/mnt-rescue`, including busy `-uz`
/// fallback) mounts before removing the tempdir.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn teardown_unmounts_normal_and_rescue_mounts_after_sigkill() {
    if !std::path::Path::new("/dev/fuse").exists() {
        return;
    }
    verify_killed_mount_teardown(false, false).await;
    verify_killed_mount_teardown(true, true).await;
}

/// Regression test (#1510): panicking without calling `unmount()` must still
/// unmount multi-node normal and rescue mounts in `TestCluster::drop` before
/// `TempDir` removal.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn teardown_unmounts_multi_node_and_rescue_mounts_on_panic() {
    if !std::path::Path::new("/dev/fuse").exists() {
        return;
    }
    let (tx, rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(async move {
        let c = TestCluster::start(2).await;
        c.eventually("caught up", std::time::Duration::from_secs(5), |c| {
            c.node(1).data.caught_up() && c.node(2).data.caught_up()
        })
        .await;
        let root = c.root_dir().to_path_buf();
        let mp1 = c.mount(1).unwrap();
        let mp2 = c.state_dir(2).join("mnt-rescue");
        fs::create_dir_all(mp2.join("sub")).unwrap();
        fs::write(mp2.join("sub/stray.txt"), b"panic test").unwrap();
        c.node(2).mount_with_rescue(&mp2).unwrap();
        let mounts = nest_testkit::sparknest_mounts_under(&root).unwrap();
        assert!(mounts.contains(&mp1), "{mounts:?}");
        assert!(mounts.contains(&mp2), "{mounts:?}");
        let _ = tx.send(root);
        panic!("simulated test panic before explicit unmount");
    });
    let err = handle.await.unwrap_err();
    assert!(err.is_panic());
    let root = rx.await.unwrap();
    let remaining = nest_testkit::sparknest_mounts_under(&root).unwrap();
    assert!(
        remaining.is_empty(),
        "panic teardown leaked fuse.sparknest mounts under {}: {:?}",
        root.display(),
        remaining
    );
    assert!(
        !root.exists(),
        "tempdir {} should be removed cleanly after panic teardown",
        root.display()
    );
}

/// Regression test (#1512): `nest import --move` refuses FUSE sources (direct
/// mount paths, symlinks into the mount, `import_entries`, and `POST
/// /v1/import`) fail-closed before importing or deleting any file.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn import_move_refuses_fuse_mount_and_symlinks_without_deleting() {
    use nest_place::import::{Entry, ImportOptions, SealMode, import_entries};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let Some((c, mp)) = cluster_with_mount(1).await else {
        return;
    };
    let hub = mp.join("hf-home/hub");
    let blob = hub.join("models--org--m/blobs/etag-1");
    let snap = hub.join("models--org--m/snapshots/c1/model.bin");
    let blob_data = b"model-weights-do-not-delete".to_vec();
    let (hub_c, blob_c, snap_c, data_c) =
        (hub.clone(), blob.clone(), snap.clone(), blob_data.clone());
    let sym = c.state_dir(1).parent().unwrap().join("hub-symlink");
    let sym_c = sym.clone();
    blocking(move || {
        fs::create_dir_all(blob_c.parent().unwrap()).unwrap();
        fs::write(&blob_c, &data_c).unwrap();
        fs::create_dir_all(snap_c.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink("../../blobs/etag-1", &snap_c).unwrap();
        std::os::unix::fs::symlink(&hub_c, &sym_c).unwrap();
    })
    .await;

    let n = c.node(1);
    // 1. Direct FUSE path and symlink into FUSE via `placer.import` (`import::run`).
    for src in [hub.clone(), sym.clone()] {
        let id = n.placer.import(ImportOptions {
            src,
            dst: "/hf-home/hub".into(),
            r#move: true,
            seal: SealMode::Auto,
            copy: false,
        });
        c.eventually("import finished", std::time::Duration::from_secs(10), |c| {
            c.node(1).placer.job(id).is_some_and(|j| j.finished)
        })
        .await;
        let job = n.placer.job(id).unwrap();
        assert!(
            job.error
                .as_deref()
                .is_some_and(|e| e.contains("refusing import --move") && e.contains("FUSE")),
            "{job:?}"
        );
    }

    // 2. Direct file and symlink into FUSE via `import_entries`.
    let sym_blob = c.state_dir(1).parent().unwrap().join("blob-symlink");
    let (blob_c, sym_blob_c) = (blob.clone(), sym_blob.clone());
    blocking(move || std::os::unix::fs::symlink(&blob_c, &sym_blob_c).unwrap()).await;
    for src in [blob.clone(), sym_blob] {
        let progress = Default::default();
        let err = import_entries(
            &n.vfs,
            vec![Entry {
                src,
                dst: "/other/etag-1".into(),
                seal: false,
            }],
            true,
            false,
            None,
            &progress,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, nest_types::NestError::Invalid(_))
                && err.to_string().contains("refusing import --move")
                && err.to_string().contains("FUSE"),
            "{err:?}"
        );
    }

    // 3. HTTP API `POST /v1/import` returns 400 before creating any job.
    let jobs_before = n.placer.jobs().len();
    let api = nest_api::Api {
        vfs: n.vfs.clone(),
        push: None,
        placer: n.placer.clone(),
        mountpoint: Some(mp.to_string_lossy().into_owned()),
        hub: "/hf-home/hub".into(),
        web_token: String::new(),
        web_addr: None,
        host: "node1".into(),
        events: Default::default(),
        refs_cache: Default::default(),
    };
    let sock = c.state_dir(1).join("import-fuse-api.sock");
    tokio::spawn(nest_api::serve_unix(api, sock.clone()));
    c.eventually("api up", std::time::Duration::from_secs(5), |_| {
        sock.exists()
    })
    .await;
    for src in [&hub, &sym] {
        let mut s = tokio::net::UnixStream::connect(&sock).await.unwrap();
        let payload = serde_json::json!({
            "src": src,
            "dst": "/hf-home/hub",
            "move": true,
        })
        .to_string();
        let req = format!(
            "POST /v1/import HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
            payload.len()
        );
        s.write_all(req.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        s.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8_lossy(&raw);
        let (head, body) = text.split_once("\r\n\r\n").unwrap();
        assert!(head.contains("400 Bad Request"), "{head}\n{body}");
        assert!(
            body.contains("refusing import --move") && body.contains("FUSE"),
            "{body}"
        );
    }
    assert_eq!(n.placer.jobs().len(), jobs_before);

    // Everything on the FUSE mount remains completely intact.
    let (blob_c, snap_c, data_c) = (blob, snap, blob_data);
    blocking(move || {
        assert_eq!(fs::read(&blob_c).unwrap(), data_c);
        assert_eq!(fs::read(&snap_c).unwrap(), data_c);
    })
    .await;
    c.node(1).unmount();
}
