//! The local file behind a sealed copy (ADR-096): what it names, and every
//! case where there is none to name.

use nest_data::vfs::oflags;
use nest_place::Selector;
use nest_store::ObjectKey;
use nest_testkit::TestCluster;
use nest_types::*;
use std::os::unix::fs::MetadataExt;
use std::time::Duration;

async fn ready(n: u64) -> TestCluster {
    let c = TestCluster::start(n).await;
    c.eventually("serving", Duration::from_secs(8), |c| {
        (1..=n).all(|i| c.node(i).data.caught_up() && c.node(i).data.session().is_some())
    })
    .await;
    c
}

async fn write(c: &TestCluster, node: u64, f: Option<FileId>, name: &str, data: &[u8]) -> FileId {
    let v = &c.node(node).vfs;
    let (id, fh) = match f {
        None => {
            let (a, fh, _) = v
                .create(
                    FileId::ROOT,
                    name.as_bytes(),
                    0o644,
                    oflags::WRONLY | oflags::EXCL,
                )
                .await
                .unwrap();
            (a.id, fh)
        }
        Some(id) => {
            let (fh, _) = v.open(id, oflags::WRONLY | oflags::TRUNC).await.unwrap();
            (id, fh)
        }
    };
    v.write(fh, 0, data.to_vec()).await.unwrap();
    v.release(fh, None).await;
    c.eventually("stable", Duration::from_secs(5), |c| {
        c.attr(node, id)
            .is_some_and(|a| a.gen_state == GenState::Stable && a.size == data.len() as u64)
    })
    .await;
    id
}

fn backing(c: &TestCluster, node: u64, f: FileId) -> NestResult<nest_data::vfs::Backing> {
    c.node(node).vfs.backing(f)
}

/// The object file on `node`'s own store for `f`'s current generation.
fn object(c: &TestCluster, node: u64, f: FileId) -> std::fs::Metadata {
    let a = c.attr(node, f).unwrap();
    let path = c
        .node(node)
        .data
        .store()
        .path(ObjectKey::new(f, a.generation));
    std::fs::symlink_metadata(path).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn backing_names_the_local_file_of_a_sealed_copy() {
    let c = ready(3).await;
    let f = write(&c, 1, None, "shard.bin", &[7u8; 1 << 16]).await;

    // Not sealed: its bytes may still change, so nothing to name.
    assert!(matches!(backing(&c, 1, f), Err(NestError::NotFound)));
    let sealed = c.node(1).vfs.seal(f, true).await.unwrap();
    c.converge().await;

    let b = backing(&c, 1, f).unwrap();
    let m = object(&c, 1, f);
    assert_eq!(b.node, 1);
    assert_eq!(b.file_id, f.0);
    assert_eq!(b.generation, sealed.generation.0);
    assert_eq!(b.size, 1 << 16);
    assert_eq!(
        (b.st_dev, b.st_ino, b.st_nlink),
        (m.dev(), m.ino(), m.nlink())
    );

    // A host without a copy of its own names nothing, though it can read
    // the file from another.
    assert!(matches!(backing(&c, 3, f), Err(NestError::NotFound)));

    // A second copy: each host names its own file.
    assert!(c.node(2).vfs.replicate_here(f).await.unwrap() > 0);
    c.converge().await;
    let b2 = backing(&c, 2, f).unwrap();
    let m2 = object(&c, 2, f);
    assert_eq!(b2.node, 2);
    assert_eq!((b2.st_dev, b2.st_ino), (m2.dev(), m2.ino()));
    assert_eq!(b2.generation, b.generation);

    // A directory has no backing file.
    let d = c
        .node(1)
        .vfs
        .mkdir(FileId::ROOT, b"dir", 0o755)
        .await
        .unwrap();
    assert!(matches!(backing(&c, 1, d.id), Err(NestError::NotFound)));
    assert!(matches!(
        backing(&c, 1, FileId::ROOT),
        Err(NestError::NotFound)
    ));

    // Evicted from host 1: it names nothing; host 2 still does.
    c.node(1)
        .placer
        .evict(&Selector::parse("/", "/shard.bin").unwrap(), &["n1".into()])
        .await
        .unwrap();
    c.converge().await;
    c.eventually("evicted from n1", Duration::from_secs(5), |c| {
        backing(c, 1, f).is_err()
    })
    .await;
    assert!(matches!(backing(&c, 1, f), Err(NestError::NotFound)));
    assert_eq!(backing(&c, 2, f).unwrap().st_ino, m2.ino());

    // Rewritten: unsealed while it changes, then the new generation's file.
    c.node(2).vfs.seal(f, false).await.unwrap();
    c.converge().await;
    assert!(matches!(backing(&c, 2, f), Err(NestError::NotFound)));
    write(&c, 2, Some(f), "", &[9u8; 1 << 15]).await;
    let resealed = c.node(2).vfs.seal(f, true).await.unwrap();
    c.converge().await;
    assert!(resealed.generation > sealed.generation);
    let b3 = backing(&c, 2, f).unwrap();
    let m3 = object(&c, 2, f);
    assert_eq!(b3.generation, resealed.generation.0);
    assert_eq!(b3.size, 1 << 15);
    assert_eq!((b3.st_dev, b3.st_ino), (m3.dev(), m3.ino()));

    // Deleted: nothing.
    c.node(2)
        .vfs
        .unlink(FileId::ROOT, b"shard.bin")
        .await
        .unwrap();
    c.converge().await;
    assert!(backing(&c, 2, f).is_err());
}

/// Without a valid lease a host may not serve its copy, so it names none:
/// the copy may already be stale. Named again once the lease is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn backing_refuses_without_a_lease() {
    let c = ready(3).await;
    let f = write(&c, 2, None, "shard.bin", &[3u8; 1 << 16]).await;
    c.node(2).vfs.seal(f, true).await.unwrap();
    c.converge().await;
    let before = backing(&c, 2, f).unwrap();

    c.partition(&[2], &[1, 3]);
    c.eventually("n2 lost its lease", Duration::from_secs(15), |c| {
        !c.node(2).data.lease_valid()
    })
    .await;
    assert!(matches!(backing(&c, 2, f), Err(NestError::NotFound)));

    c.heal();
    c.eventually("n2 serving again", Duration::from_secs(20), |c| {
        c.node(2).data.lease_valid() && backing(c, 2, f).is_ok()
    })
    .await;
    let after = backing(&c, 2, f).unwrap();
    assert_eq!((after.st_dev, after.st_ino), (before.st_dev, before.st_ino));
}
