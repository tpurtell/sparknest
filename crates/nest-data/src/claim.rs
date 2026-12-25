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

use crate::local::{DataNode, is_archive};
use nest_meta::{Command, Reply, query};
use nest_store::{ObjectKey, ObjectStore};
use nest_types::{NestError, NestResult, StoreId};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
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
        let left = match *self.mine.lock() {
            Mine::Nothing => None,
            Mine::Installed if self.sole => {
                let _ = self.dest.delete(self.key);
                None
            }
            // Another gateway may have published it by now.
            Mine::Installed | Mine::Asked => Some(Entry::Unanswered),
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
        // The other gateway may have just published it.
        self.meta().barrier().await?;
        if self.lists(c.store, c.key)? {
            return Ok(Found::Listed);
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
    /// for all of them means no answer: they stay, to be published again.
    pub async fn publish(
        &self,
        asked: Vec<(Arc<Claim>, Command)>,
    ) -> NestResult<Vec<NestResult<()>>> {
        if asked.is_empty() {
            return Ok(Vec::new());
        }
        let (claims, cmds): (Vec<_>, Vec<_>) = asked.into_iter().unzip();
        claims.iter().for_each(|c| c.asked());
        // A batch, also of one, so that an error of `propose` is never the
        // state machine's: those come inside the reply.
        let answers = match self.meta().propose(Command::Batch(cmds)).await? {
            Reply::Batch(r) if r.len() == claims.len() => r,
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
        // Looked up under the claim: nobody publishes it from here on.
        if c.unanswered() || self.lists(store, key).unwrap_or(true) || self.writing(key) {
            return Ok(Removal::Kept);
        }
        dest.delete(key)?;
        Ok(Removal::Removed)
    }

    pub(crate) fn lists(&self, store: StoreId, key: ObjectKey) -> NestResult<bool> {
        self.with_reader(|c| query::has_live_replica(c, key.file, key.generation, store))
            .map_err(|e| NestError::Io(e.to_string()))
    }

    /// Whether `key` is a working object of this host.
    fn writing(&self, key: ObjectKey) -> bool {
        self.with_reader(|c| query::getattr(c, key.file))
            .map(|a| {
                a.is_some_and(|a| a.owner == Some(self.id()) && a.generation == key.generation)
            })
            .unwrap_or(true)
    }
}
