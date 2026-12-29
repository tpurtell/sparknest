//! Who may touch an object the metadata does not list (ADR-103).
//!
//! An object's key says which bytes it holds, not who put it there. So in
//! this process one [`Claim`] per (store, key) covers it from before it is
//! put in place until it is listed, refused or gone, and only the holder
//! installs, replaces or deletes. A blocking thread that puts an object in
//! place holds the claim too: abandoned, it ends its work before anyone
//! else gets at the key.
//!
//! An object whose publishing got no answer (ADR-013) may be listed yet:
//! it is only ever published again. What is never listed goes at the
//! host's next start, like any unlisted object.

use crate::local::{DataNode, DeleteHold, is_archive};
use nest_meta::{Command, Reply, query};
use nest_store::{ObjectKey, ObjectStore};
use nest_types::{NestError, NestResult, StoreId};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::{fs, io, path::PathBuf};
use tokio::sync::Notify;

enum Entry {
    Held,
    /// Nobody holds it; the metadata may come to list the object.
    Unanswered,
}

#[derive(Default)]
pub(crate) struct Claims {
    all: Mutex<HashMap<(StoreId, ObjectKey), Entry>>,
    freed: Notify,
}

impl Claims {
    /// The metadata listed the copy, or dropped it: no commit is awaited.
    pub(crate) fn settled(&self, store: StoreId, key: ObjectKey) {
        let mut all = self.all.lock();
        if matches!(all.get(&(store, key)), Some(Entry::Unanswered)) {
            all.remove(&(store, key));
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Mine {
    /// No object, or none this claim answers for.
    Nothing,
    /// Put in place under this claim; goes with it.
    Installed,
    /// The metadata was asked to list it, now or before this claim.
    Asked,
    /// A shared archive proposal may still commit. Keep its marker too.
    Publishing,
}

/// The right to install, replace or delete one unlisted object. Dropped, it
/// takes along what was put in place and never asked for.
pub struct Claim {
    claims: Arc<Claims>,
    store: StoreId,
    key: ObjectKey,
    dest: Arc<ObjectStore>,
    /// No other process writes to the store.
    sole: bool,
    marker: Mutex<Option<PathBuf>>,
    mine: Mutex<Mine>,
}

/// What [`DataNode::look`] found at a claimed key.
#[derive(Debug, PartialEq)]
pub enum Found {
    /// A copy the metadata lists.
    Listed,
    /// A complete one whose publishing got no answer: publish it again.
    Unanswered,
    /// Nothing: the holder may put its own there.
    Nothing,
}

/// What [`DataNode::remove_unlisted`] did.
#[derive(Debug, PartialEq)]
pub(crate) enum Removal {
    Removed,
    /// Listed, being written, or may yet be listed.
    Kept,
    /// Somebody is at it.
    Claimed,
}

impl Claim {
    /// An exclusive create on the share, outside every gateway's staging
    /// tree. Never steal a marker by age: its owner may still be copying,
    /// or its proposal may reach the leader after a read barrier.
    async fn mark_shared(self: &Arc<Self>) -> io::Result<()> {
        let owner = self.clone();
        tokio::task::spawn_blocking(move || {
            let path = owner.dest.root().join(format!(
                ".claim-{:016x}.{:x}",
                owner.key.file.0, owner.key.generation.0
            ));
            fs::File::create_new(&path)?;
            *owner.marker.lock() = Some(path);
            Ok(())
        })
        .await
        .expect("blocking task")
    }

    pub(crate) fn store_id(&self) -> StoreId {
        self.store
    }

    pub fn key(&self) -> ObjectKey {
        self.key
    }

    pub fn dest(&self) -> &Arc<ObjectStore> {
        &self.dest
    }

    /// A complete object was put in place.
    pub fn installed(&self) {
        let mut mine = self.mine.lock();
        if *mine == Mine::Nothing {
            *mine = Mine::Installed;
        }
    }

    /// The command listing the object as a copy.
    fn listing(&self) -> Command {
        Command::PublishReplica {
            file: self.key.file,
            generation: self.key.generation,
            store: self.store,
        }
    }

    /// The metadata is about to be asked to list it.
    pub(crate) fn asked(&self) {
        *self.mine.lock() = Mine::Asked;
    }

    /// The question is settled: listed, or the object is not here any more.
    pub(crate) fn settled(&self) {
        *self.mine.lock() = Mine::Nothing;
    }

    /// An earlier publishing of this object got no answer.
    pub(crate) fn unanswered(&self) -> bool {
        *self.mine.lock() == Mine::Asked
    }

    /// The state machine refused it, for good: the file has moved on or is
    /// gone, so nobody can list this object any more.
    fn refused(&self) {
        let _ = self.dest.delete(self.key);
        self.settled();
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        let mine = *self.mine.get_mut();
        if let Some(path) = self.marker.get_mut().take() {
            if mine == Mine::Publishing {
                tracing::error!(?path, "keeping archive claim after uncertain publication");
            } else if let Err(error) = fs::remove_file(&path) {
                tracing::error!(?path, %error, "could not release archive claim");
            }
        }
        let left = match mine {
            Mine::Nothing => None,
            Mine::Installed if self.sole => {
                let _ = self.dest.delete(self.key);
                None
            }
            // Another gateway may have published it by now.
            Mine::Installed | Mine::Asked | Mine::Publishing => Some(Entry::Unanswered),
        };
        let mut all = self.claims.all.lock();
        match left {
            Some(e) => all.insert((self.store, self.key), e),
            None => all.remove(&(self.store, self.key)),
        };
        drop(all);
        self.claims.freed.notify_waiters();
    }
}

impl DataNode {
    /// Claim `key` in `store` (whose objects are `dest`), unless it is
    /// claimed already.
    pub fn try_claim(
        &self,
        store: StoreId,
        dest: &Arc<ObjectStore>,
        key: ObjectKey,
    ) -> Option<Claim> {
        let sole = !is_archive(store)
            || self
                .archive_row(store)
                .is_some_and(|(_, c)| c.gateways.len() <= 1);
        let mut all = self.claims.all.lock();
        let mine = match all.get(&(store, key)) {
            Some(Entry::Held) => return None,
            Some(Entry::Unanswered) => Mine::Asked,
            None => Mine::Nothing,
        };
        all.insert((store, key), Entry::Held);
        Some(Claim {
            claims: self.claims.clone(),
            store,
            key,
            dest: dest.clone(),
            sole,
            marker: Mutex::new(None),
            mine: Mutex::new(mine),
        })
    }

    /// [`DataNode::try_claim`], waiting for whoever has it. Only for callers
    /// that hold no other claim and no transfer slot: two never wait for
    /// each other then.
    pub async fn claim(&self, store: StoreId, dest: &Arc<ObjectStore>, key: ObjectKey) -> Claim {
        loop {
            let freed = self.claims.freed.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            if let Some(c) = self.try_claim(store, dest, key) {
                return c;
            }
            freed.await;
        }
    }

    /// What is at the claimed key. An object nobody answers for (left by an
    /// earlier run) is removed with `clear`, else refused; where another
    /// gateway writes too it may be that one's, so it is always refused.
    pub async fn look(&self, c: &Arc<Claim>, clear: bool) -> NestResult<Found> {
        if !c.sole {
            if let Err(e) = c.mark_shared().await {
                if e.kind() != io::ErrorKind::AlreadyExists {
                    return Err(NestError::Io(e.to_string()));
                }
                let name = self
                    .archive_row(c.store)
                    .map_or_else(|| c.store.to_string(), |(n, _)| n);
                return Err(NestError::Invalid(format!(
                    "archive {name} has a gateway claim on {}. Retry later. If this stays, check all gateways and pending commits before clearing the claim by hand",
                    c.dest.path(c.key).display()
                )));
            }
            // A previous holder could have committed before releasing
            // the marker while our local metadata was still behind.
            self.meta().barrier().await?;
            if self.archive_row(c.store).is_none() {
                return Err(NestError::Stale);
            }
        }
        if self.lists(c.store, c.key)? {
            return Ok(Found::Listed);
        }
        if !c.dest.exists(c.key) {
            return Ok(Found::Nothing);
        }
        if c.unanswered() {
            return Ok(Found::Unanswered);
        }
        let path = c.dest.path(c.key);
        if c.sole && clear {
            // Never unlink an object whose invalidating commit is still held
            // waiting for durable metadata (#1603) or off-shard pre-delete
            // replacement sync (#1626): flush both before unlinking.
            if self.is_delete_held(c.store, c.key) {
                self.flush_held_deletes().await;
                match self.delete_hold(c.store, c.key) {
                    None => {}
                    Some(DeleteHold::Meta) => return Err(NestError::NoQuorum),
                    Some(DeleteHold::ReplacementSync) => {
                        return Err(NestError::Io(format!(
                            "{}: replacement object could not be synced before deleting old copy",
                            path.display()
                        )));
                    }
                }
            }
            // The thread holds the claim until it is done: whoever asked
            // may be gone by then, and the key somebody else's.
            let c = c.clone();
            tokio::task::spawn_blocking(move || c.dest.delete(c.key))
                .await
                .expect("blocking task")
                .map_err(|e| NestError::Io(format!("{}: {e}", path.display())))?;
            return Ok(Found::Nothing);
        }
        if c.sole {
            return Err(NestError::Io(format!(
                "{} is there already, not listed; this host is held and keeps it",
                path.display()
            )));
        }
        let name = self
            .archive_row(c.store)
            .map_or_else(|| c.store.to_string(), |(n, _)| n);
        // `Invalid`: a person decides, and an import reports it.
        Err(NestError::Invalid(format!(
            "archive {name} already has {}, which the metadata does not list: another gateway may \
             be copying it, or left it behind. If this stays, check with `nest where` that the \
             file has no copy on {name}, then remove that object by hand",
            path.display()
        )))
    }

    /// Ask the metadata to list claimed objects, with one command each, in
    /// one commit. An answer per object: a refused one is deleted. An error
    /// for all of them means no answer: keep the objects, and any shared
    /// marker whose publication may still arrive.
    pub async fn publish(
        &self,
        asked: Vec<(Arc<Claim>, Command)>,
    ) -> NestResult<Vec<NestResult<()>>> {
        if asked.is_empty() {
            return Ok(Vec::new());
        }
        // New imports use newly reserved file ids and cannot race an
        // earlier retirement. Existing generations took a marker in look.
        if asked.iter().any(|(c, cmd)| {
            !c.sole && matches!(cmd, Command::PublishReplica { .. }) && c.marker.lock().is_none()
        }) {
            return Err(NestError::Invalid("missing shared archive claim".into()));
        }
        if asked.iter().any(|(c, _)| c.marker.lock().is_some()) {
            // Losing the caller must not abandon a proposal in flight.
            let meta = self.meta().clone();
            return tokio::spawn(async move { Self::commit(&meta, asked).await })
                .await
                .expect("archive publication");
        }
        Self::commit(self.meta(), asked).await
    }

    async fn commit(
        meta: &nest_raft::MetaNode,
        asked: Vec<(Arc<Claim>, Command)>,
    ) -> NestResult<Vec<NestResult<()>>> {
        let (claims, cmds): (Vec<_>, Vec<_>) = asked.into_iter().unzip();
        for c in &claims {
            if c.marker.lock().is_some() {
                *c.mine.lock() = Mine::Publishing;
            } else {
                c.asked();
            }
        }
        // A batch, also of one, so that an error of `propose` is never the
        // state machine's: those come inside the reply.
        let answers = match meta.propose(Command::Batch(cmds)).await {
            Err(e) => {
                // NoQuorum means no attempt was delivered (ADR-013).
                // Otherwise only a listing proves the outcome: look
                // observed absence after a barrier with this marker held.
                for c in &claims {
                    if *c.mine.lock() == Mine::Publishing {
                        if e == NestError::NoQuorum {
                            c.asked();
                        } else if meta.open_reader().is_ok_and(|r| {
                            query::has_live_replica(&r, c.key.file, c.key.generation, c.store)
                                .unwrap_or(false)
                        }) {
                            c.settled();
                        }
                    }
                }
                return Err(e);
            }
            Ok(Reply::Batch(r)) if r.len() == claims.len() => r,
            other => return Err(NestError::Io(format!("unexpected {other:?}"))),
        };
        let answers: Vec<NestResult<()>> = answers
            .into_iter()
            .map(|r| match r {
                // A nested batch fails as a whole on its first failure.
                Ok(Reply::Batch(inner)) => inner.into_iter().find_map(Result::err),
                other => other.err(),
            })
            .map(|e| e.map_or(Ok(()), Err))
            .collect();
        let mut refused = Vec::new();
        for (c, r) in claims.into_iter().zip(&answers) {
            match r {
                Ok(()) => c.settled(),
                Err(_) => refused.push(c),
            }
        }
        if !refused.is_empty() {
            tokio::task::spawn_blocking(move || refused.iter().for_each(|c| c.refused()))
                .await
                .expect("blocking task");
        }
        Ok(answers)
    }

    /// List claimed objects as copies ([`DataNode::publish`]).
    pub async fn publish_copies(&self, copies: Vec<Arc<Claim>>) -> NestResult<Vec<NestResult<()>>> {
        self.publish(
            copies
                .into_iter()
                .map(|c| (c.clone(), c.listing()))
                .collect(),
        )
        .await
    }

    pub async fn publish_copy(&self, copy: Arc<Claim>) -> NestResult<()> {
        let mut r = self.publish_copies(vec![copy]).await?;
        r.pop().expect("an answer per copy")
    }

    /// Keep the local and shared claims through the actual unlink, even
    /// if the waiter is cancelled. Never occupy a blocking worker while
    /// waiting for Raft (which needs that same pool to apply the log).
    pub(crate) async fn remove_archive(
        self: &Arc<Self>,
        store: StoreId,
        dest: &Arc<ObjectStore>,
        key: ObjectKey,
    ) -> io::Result<Removal> {
        let Some(c) = self.try_claim(store, dest, key) else {
            return Ok(Removal::Claimed);
        };
        let c = Arc::new(c);
        if !c.sole {
            c.mark_shared().await?;
            self.meta().barrier().await.map_err(io::Error::other)?;
            if self.archive_row(store).is_none() {
                return Ok(Removal::Kept);
            }
        }
        let d = self.clone();
        tokio::task::spawn_blocking(move || d.remove_claimed(&c))
            .await
            .expect("blocking task")
    }

    /// Delete `key` from `store` unless the metadata lists it there, this
    /// host is writing it, or somebody answers for it.
    pub(crate) fn remove_unlisted(
        &self,
        store: StoreId,
        dest: &Arc<ObjectStore>,
        key: ObjectKey,
    ) -> std::io::Result<Removal> {
        let Some(c) = self.try_claim(store, dest, key) else {
            return Ok(Removal::Claimed);
        };
        if !c.sole {
            return Ok(Removal::Kept);
        }
        self.remove_claimed(&c)
    }

    fn remove_claimed(&self, c: &Claim) -> io::Result<Removal> {
        let (store, key, dest) = (c.store, c.key, &c.dest);
        // Looked up under the claim: nobody publishes it from here on.
        // Also keep any object still held for durable metadata (#1603) so
        // reconciliation cannot delete it before a checkpoint/sync covers its
        // invalidating commit.
        if c.unanswered()
            || self.is_delete_held(store, key)
            || self.lists(store, key).unwrap_or(true)
            || self.writing(key)
        {
            return Ok(Removal::Kept);
        }
        dest.delete(key)?;
        Ok(Removal::Removed)
    }

    pub(crate) fn lists(&self, store: StoreId, key: ObjectKey) -> NestResult<bool> {
        #[cfg(debug_assertions)]
        if self.failing_list.lock().take_if(|k| *k == key).is_some() {
            return Err(NestError::Io("a read that fails".into()));
        }
        self.with_reader(|c| query::has_live_replica(c, key.file, key.generation, store))
            .map_err(|e| NestError::Io(e.to_string()))
    }

    /// Whether `key` is a working object of this host.
    pub(crate) fn try_writing(&self, key: ObjectKey) -> rusqlite::Result<bool> {
        #[cfg(debug_assertions)]
        {
            use std::sync::atomic::Ordering::SeqCst;
            let left = |n: u64| n.checked_sub(1);
            if self.failing_reads.try_update(SeqCst, SeqCst, left).is_ok() {
                return Err(rusqlite::Error::InvalidQuery);
            }
        }
        let a = self.with_reader(|c| query::getattr(c, key.file))?;
        Ok(a.is_some_and(|a| a.owner == Some(self.id()) && a.generation == key.generation))
    }

    /// The same for deleting: true also if the metadata cannot be read.
    pub(crate) fn writing(&self, key: ObjectKey) -> bool {
        self.try_writing(key).unwrap_or(true)
    }
}
