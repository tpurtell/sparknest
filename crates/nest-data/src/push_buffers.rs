//! The memory a push source reads and packs into, reused through its whole
//! load (ADR-119).
//!
//! A fresh buffer per read had pages nothing had touched yet, and the
//! kernel (btrfs on 7.0) answers a direct read into such pages through the
//! page cache: the load filled the cache and copied every byte once more.
//! A fresh buffer per slot was zeroed for nothing. Both kinds now go round.
//!
//! What goes round holds old bytes. A reader sees only what its own read
//! put there ([`crate::vfs::PushRead`]), and a slot's reader only its
//! payload, table and footer (`nest_push::slot`).
//!
//! One `Buffers` belongs to one source's part in one load. It is freed when
//! the last buffer and the stream are gone, however the load ended.

use nest_store::uring::AlignedBuf;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

pub(crate) struct Buffers {
    reads: Mutex<Vec<AlignedBuf>>,
    slots: Mutex<Vec<Vec<u8>>>,
    /// Free buffers kept, at most: reads, slots.
    keep: (usize, usize),
    /// Bytes this host's sources hold in such buffers now, over all loads.
    held: Arc<AtomicU64>,
    /// A read through the page cache was logged.
    noted: AtomicBool,
}

impl Buffers {
    pub fn new(reads: usize, slots: usize, held: Arc<AtomicU64>) -> Arc<Buffers> {
        Arc::new(Buffers {
            reads: Mutex::default(),
            slots: Mutex::default(),
            keep: (reads, slots),
            held,
            noted: AtomicBool::new(false),
        })
    }

    /// A buffer to read `len` bytes into, its pages resident. It may hold
    /// an earlier read's bytes.
    pub fn read(self: &Arc<Self>, len: usize) -> ReadBuf {
        let old = self.reads.lock().pop();
        let buf = match old {
            Some(mut b) if b.capacity() >= len => {
                b.set_len(len);
                b
            }
            // Too small for this read: replaced by one that is not.
            other => {
                if let Some(b) = other {
                    self.freed(b.capacity());
                }
                let b = AlignedBuf::resident(len);
                self.held.fetch_add(b.capacity() as u64, Ordering::Relaxed);
                b
            }
        };
        ReadBuf {
            buf: Some(buf),
            home: self.clone(),
        }
    }

    /// Memory for a slot of `len` bytes, which may hold an earlier one's.
    pub fn slot(self: &Arc<Self>, len: usize) -> SlotMem {
        let old = self.slots.lock().pop();
        let v = match old {
            Some(v) if v.len() == len => v,
            other => {
                if let Some(v) = other {
                    self.freed(v.len());
                }
                self.held.fetch_add(len as u64, Ordering::Relaxed);
                vec![0u8; len]
            }
        };
        SlotMem {
            v,
            home: self.clone(),
        }
    }

    /// This load reads through the page cache, and why (logged once).
    pub fn note_cached(&self, why: &str) {
        if !self.noted.swap(true, Ordering::Relaxed) {
            tracing::info!(
                why,
                "push source cannot read directly; reading through the page cache"
            );
        }
    }

    fn freed(&self, bytes: usize) {
        self.held.fetch_sub(bytes as u64, Ordering::Relaxed);
    }
}

impl Drop for Buffers {
    fn drop(&mut self) {
        let reads: usize = self.reads.get_mut().iter().map(|b| b.capacity()).sum();
        let slots: usize = self.slots.get_mut().iter().map(|v| v.len()).sum();
        self.freed(reads + slots);
    }
}

/// A read buffer, back to its load's others when dropped.
pub struct ReadBuf {
    /// None only while dropping.
    buf: Option<AlignedBuf>,
    home: Arc<Buffers>,
}

impl std::ops::Deref for ReadBuf {
    type Target = AlignedBuf;

    fn deref(&self) -> &AlignedBuf {
        self.buf.as_ref().expect("held until dropped")
    }
}

impl std::ops::DerefMut for ReadBuf {
    fn deref_mut(&mut self) -> &mut AlignedBuf {
        self.buf.as_mut().expect("held until dropped")
    }
}

impl Drop for ReadBuf {
    fn drop(&mut self) {
        let Some(b) = self.buf.take() else { return };
        let mut free = self.home.reads.lock();
        if free.len() < self.home.keep.0 {
            free.push(b);
        } else {
            self.home.freed(b.capacity());
        }
    }
}

/// A slot's memory, back to its load's others when dropped.
pub(crate) struct SlotMem {
    v: Vec<u8>,
    home: Arc<Buffers>,
}

impl AsRef<[u8]> for SlotMem {
    fn as_ref(&self) -> &[u8] {
        &self.v
    }
}

impl AsMut<[u8]> for SlotMem {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.v
    }
}

impl Drop for SlotMem {
    fn drop(&mut self) {
        let v = std::mem::take(&mut self.v);
        let mut free = self.home.slots.lock();
        if free.len() < self.home.keep.1 {
            free.push(v);
        } else {
            self.home.freed(v.len());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held(h: &Arc<AtomicU64>) -> u64 {
        h.load(Ordering::Relaxed)
    }

    #[test]
    fn buffers_go_round_within_their_bound_and_are_freed_with_the_last() {
        let h: Arc<AtomicU64> = Default::default();
        let b = Buffers::new(2, 1, h.clone());
        let three = [b.read(8192), b.read(8192), b.read(8192)];
        assert_eq!(held(&h), 3 * 8192);
        drop(three);
        assert_eq!(held(&h), 2 * 8192, "two are kept, the third is freed");
        // One that is too small makes room for one that is not.
        let big = b.read(16384);
        assert_eq!((big.len(), held(&h)), (16384, 8192 + 16384));
        let slots = [b.slot(4096), b.slot(4096)];
        assert_eq!(held(&h), 8192 + 16384 + 2 * 4096);
        drop(slots);
        assert_eq!(held(&h), 8192 + 16384 + 4096);
        // The load is over while a read still runs: freed when it returns.
        drop(b);
        assert_eq!(held(&h), 8192 + 16384 + 4096);
        drop(big);
        assert_eq!(held(&h), 0);
    }

    #[test]
    fn a_smaller_read_sees_only_its_own_length() {
        let b = Buffers::new(1, 1, Default::default());
        b.read(8192).as_mut_slice().fill(7);
        let again = b.read(100);
        assert_eq!((again.len(), again.as_slice().len()), (100, 100));
        assert!(again.capacity() >= 8192, "the same buffer");
    }
}
