//! A push load reads from the disk, not through the page cache (ADR-119).
//! In a program of its own: it counts the whole process's disk reads, and
//! runs on sparknestd's allocator. That one hands out pages nothing has
//! touched, which is what sent direct reads through the cache; the system's
//! writes zeros into aligned memory, and the fault cannot show.

use nest_data::vfs::oflags;
use nest_push::client::{Coordinator, JoinArgs, Rank};
use nest_push::plan::{Dim, Entry, Pattern, Steps};
use nest_push::proto::{Event, RankSpec};
use nest_testkit::TestCluster;
use nest_types::{FileId, GenState};
use std::os::fd::AsRawFd;
use std::time::Duration;

#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Bytes this process had read from a disk so far.
fn from_disk() -> u64 {
    std::fs::read_to_string("/proc/self/io")
        .unwrap()
        .lines()
        .find_map(|l| l.strip_prefix("read_bytes: "))
        .unwrap()
        .parse()
        .unwrap()
}

/// Load `/a.bin` (`len` bytes) into one rank on n1 and drop what arrives.
fn load(sock: &str, len: u64) {
    const RUN: u32 = 1 << 20;
    let (slots, slot_bytes) = (16u32, 1u32 << 20);
    let wait = Some(Duration::from_secs(30));
    let spec = RankSpec {
        rank: 0,
        host: "n1".into(),
        arena_bytes: len,
    };
    let g = Coordinator::create(sock, vec![spec], vec!["/a.bin".into()], wait).unwrap();
    g.patterns(vec![Pattern {
        run: RUN,
        dims: vec![Dim {
            steps: Steps::Count((len / RUN as u64) as u32),
            src_stride: RUN as u64,
            dst_stride: RUN as u64,
        }],
    }])
    .unwrap();
    g.entries(vec![Entry {
        file: 0,
        pattern: 0,
        src_base: 0,
        dst_base: 0,
        rank: 0,
    }])
    .unwrap();
    let (sock, group, token) = (sock.to_string(), g.group, g.token);
    let rank = std::thread::spawn(move || {
        let ring =
            nix::sys::memfd::memfd_create(c"ring", nix::sys::memfd::MFdFlags::MFD_CLOEXEC).unwrap();
        nix::unistd::ftruncate(&ring, (slots * slot_bytes) as i64).unwrap();
        let args = JoinArgs {
            group,
            token,
            rank: 0,
            ring_fd: ring.as_raw_fd(),
            slots,
            slot_bytes,
        };
        let k = Rank::join(&sock, args, wait).unwrap();
        loop {
            match k.next().unwrap().expect("socket closed") {
                Event::Filled { slot, .. } => k.release(slot).unwrap(),
                Event::Progress { .. } => {}
                Event::Done => return,
                other => panic!("unexpected {other:?}"),
            }
        }
    });
    g.start().unwrap();
    rank.join().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_reads_a_cached_file_from_the_disk() {
    let c = TestCluster::start(1).await;
    c.eventually("serving", Duration::from_secs(15), |c| {
        c.node(1).data.caught_up() && c.node(1).data.session().is_some()
    })
    .await;
    c.eventually("named", Duration::from_secs(15), |c| {
        c.node(1)
            .placer
            .nodes()
            .is_ok_and(|n| n.iter().all(|h| !h.name.starts_with("node")))
    })
    .await;
    // Twice what the source reads ahead, so buffers go round too.
    let len = 256u64 << 20;
    let v = &c.node(1).vfs;
    let (a, fh, _) = v
        .create(FileId::ROOT, b"a.bin", 0o644, oflags::WRONLY)
        .await
        .unwrap();
    for i in 0..len >> 20 {
        v.write(fh, i << 20, vec![i as u8; 1 << 20]).await.unwrap();
    }
    v.release(fh, None).await;
    c.eventually("stable", Duration::from_secs(15), |c| {
        c.attr(1, a.id).unwrap().gen_state == GenState::Stable
    })
    .await;
    v.seal(a.id, true).await.unwrap();
    let object = c
        .data_dir(1)
        .join("objects")
        .join(format!("{:02x}", a.id.0 & 0xff))
        .join(format!(
            "{:016x}.{:x}",
            a.id.0,
            c.attr(1, a.id).unwrap().generation.0
        ));
    // Written out and in the page cache: a load through it would read
    // nothing from the disk.
    std::fs::File::open(&object).unwrap().sync_all().unwrap();
    std::fs::read(&object).unwrap();
    // Whether there is a disk with direct I/O below (tmpfs has none).
    use std::os::unix::fs::{FileExt, OpenOptionsExt};
    let probe = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECT)
        .open(&object);
    let before = from_disk();
    let mut buf = nest_store::uring::AlignedBuf::copy_of(&[1u8; 1 << 20]);
    let direct =
        probe.is_ok_and(|f| f.read_exact_at(buf.as_mut_slice(), 0).is_ok()) && from_disk() > before;
    if !direct {
        eprintln!("skipped: no direct I/O to a disk at {}", object.display());
        return;
    }
    let sock = c.push_socket(1);
    let before = from_disk();
    tokio::task::spawn_blocking(move || load(&sock, len))
        .await
        .unwrap();
    let read = from_disk() - before;
    assert!(read >= len, "{read} of {len} bytes came from the disk");
}
