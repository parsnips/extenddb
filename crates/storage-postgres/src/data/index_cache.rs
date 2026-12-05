// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A short-lived cache of the index sets the write path reads.
//!
//! Every item write reads the table's GSI/LSI definitions and its vector indexes
//! from the catalog before it opens its data transaction
//! ([`super::index::fetch_write_path_indexes`]). Those rows change only on DDL,
//! so under a steady write load the two statements return the same rows on every
//! call, at the cost of two round trips and a catalog pool checkout per write.
//!
//! This cache keeps the last read per table for a TTL of at most [`MAX_TTL`]. It
//! is off unless `storage.postgres.write_path_index_cache_ttl_ms` is set.
//!
//! # Why a hit is safe
//!
//! A hit returns the [`WriteStamp`] of the catalog read that filled the entry,
//! not the time of the hit. To everything downstream, a write served from the
//! cache is therefore a write that read the catalog that long ago and was slow to
//! get going, which is a case the online index build already handles
//! (`gsi_build`): a write that finishes within [`GRACE_WRITE`] of its stamp is one
//! the build's barrier waits for, and a slower one re-reads the catalog and
//! queues a repair for any index it did not know about. Nothing here has to know
//! when the catalog changes, so a change made by another server process or by a
//! command is covered exactly as one made by this process is.
//!
//! The TTL is capped at half of [`GRACE_WRITE`] so that a write served from the
//! oldest entry still has the other half to finish in before it is treated as
//! slow. A larger TTL would not be unsafe, only pointless: every write served
//! from an entry older than the grace would re-read the catalog anyway.
//!
//! # What a stale entry can cost
//!
//! For up to the TTL after a change commits:
//!
//! - A new index is not maintained inline by a write that did not see it. The
//!   build's backfill or the write's own repair covers it, as above.
//! - A deleted index is still written to. The write path and the queue already
//!   tolerate a data table that is gone.
//! - A vector index that became `ACTIVE` is still treated as `CREATING`, so the
//!   write is queued rather than applied inline, and applies in order.
//! - A changed per-index propagation delay takes effect a TTL late.
//!
//! [`GRACE_WRITE`]: super::gsi_build::GRACE_WRITE

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use extenddb_storage::vector_lifecycle::VectorIndexMeta;

use super::gsi_build::{GRACE_WRITE, WriteStamp};
use super::index::IndexMeta;

/// The longest an entry may be served: half of [`GRACE_WRITE`].
pub const MAX_TTL: Duration = Duration::from_millis(GRACE_WRITE.as_millis() as u64 / 2);

/// Entries above which a fill first drops the expired ones, so tables that were
/// deleted or are no longer written do not accumulate.
const SWEEP_AT: usize = 1024;

/// The index sets one write path read returns.
pub(crate) type WritePathIndexes = (Vec<IndexMeta>, Vec<(VectorIndexMeta, String)>);

struct Entry {
    /// When the catalog read that produced `indexes` was taken.
    read_at: WriteStamp,
    indexes: Arc<WritePathIndexes>,
}

/// One engine's cache. Clones of an engine share it.
#[derive(Default)]
pub(crate) struct WritePathIndexCache {
    /// TTL in milliseconds; zero means off.
    ttl_ms: AtomicU64,
    entries: RwLock<HashMap<String, Entry>>,
}

impl WritePathIndexCache {
    /// Set the TTL, clamped to [`MAX_TTL`]. `None` or zero turns the cache off
    /// and drops every entry. Returns the TTL in effect.
    pub(crate) fn set_ttl(&self, ttl: Option<Duration>) -> Option<Duration> {
        let ttl = ttl.filter(|d| !d.is_zero()).map(|d| d.min(MAX_TTL));
        let ms = ttl.map_or(0, |d| {
            u64::try_from(d.as_millis()).unwrap_or(u64::MAX).max(1)
        });
        self.ttl_ms.store(ms, Ordering::Relaxed);
        if ms == 0
            && let Ok(mut entries) = self.entries.write()
        {
            entries.clear();
        }
        ttl
    }

    fn ttl(&self) -> Option<Duration> {
        match self.ttl_ms.load(Ordering::Relaxed) {
            0 => None,
            ms => Some(Duration::from_millis(ms)),
        }
    }

    /// The cached index set for `table_id` and the stamp of the read that
    /// produced it, or `None` when the caller must read the catalog.
    pub(crate) fn lookup(&self, table_id: &str) -> Option<(Arc<WritePathIndexes>, WriteStamp)> {
        let ttl = self.ttl()?;
        let entries = self.entries.read().ok()?;
        let entry = entries.get(table_id)?;
        if entry.read_at.elapsed() >= ttl {
            return None;
        }
        Some((Arc::clone(&entry.indexes), entry.read_at))
    }

    /// Store the result of a catalog read taken at `read_at`. A no-op when the
    /// cache is off.
    pub(crate) fn fill(&self, table_id: &str, read_at: WriteStamp, indexes: &WritePathIndexes) {
        let Some(ttl) = self.ttl() else {
            return;
        };
        let Ok(mut entries) = self.entries.write() else {
            return;
        };
        // Two writers can read the catalog at the same time and fill in either
        // order; keep the later read.
        if let Some(existing) = entries.get(table_id)
            && existing.read_at.elapsed() < read_at.elapsed()
        {
            return;
        }
        if entries.len() >= SWEEP_AT {
            entries.retain(|_, e| e.read_at.elapsed() < ttl);
        }
        entries.insert(
            table_id.to_owned(),
            Entry {
                read_at,
                indexes: Arc::new(indexes.clone()),
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty() -> WritePathIndexes {
        (Vec::new(), Vec::new())
    }

    #[test]
    fn off_by_default_and_never_hits() {
        let cache = WritePathIndexCache::default();
        cache.fill("t", WriteStamp::now(), &empty());
        assert!(cache.lookup("t").is_none());
    }

    #[test]
    fn a_hit_carries_the_stamp_of_the_read_that_filled_it() {
        let cache = WritePathIndexCache::default();
        cache.set_ttl(Some(Duration::from_millis(200)));
        let read_at = WriteStamp::now();
        cache.fill("t", read_at, &empty());
        std::thread::sleep(Duration::from_millis(20));
        let (_, stamp) = cache.lookup("t").expect("a fresh fill is a hit");
        assert!(
            stamp.elapsed() >= Duration::from_millis(20),
            "the stamp is the fill's, not the lookup's: {:?}",
            stamp.elapsed()
        );
    }

    #[test]
    fn an_entry_expires_at_the_ttl() {
        let cache = WritePathIndexCache::default();
        cache.set_ttl(Some(Duration::from_millis(5)));
        cache.fill("t", WriteStamp::now(), &empty());
        std::thread::sleep(Duration::from_millis(15));
        assert!(cache.lookup("t").is_none());
    }

    #[test]
    fn the_ttl_is_clamped_below_the_write_grace() {
        let cache = WritePathIndexCache::default();
        let applied = cache.set_ttl(Some(Duration::from_secs(60)));
        assert_eq!(applied, Some(MAX_TTL));
        assert!(MAX_TTL < GRACE_WRITE);
    }

    #[test]
    fn turning_it_off_drops_the_entries() {
        let cache = WritePathIndexCache::default();
        cache.set_ttl(Some(Duration::from_millis(200)));
        cache.fill("t", WriteStamp::now(), &empty());
        assert_eq!(cache.set_ttl(None), None);
        cache.set_ttl(Some(Duration::from_millis(200)));
        assert!(cache.lookup("t").is_none());
    }

    #[test]
    fn an_older_read_does_not_replace_a_newer_one() {
        let cache = WritePathIndexCache::default();
        cache.set_ttl(Some(Duration::from_millis(200)));
        let older = WriteStamp::now();
        std::thread::sleep(Duration::from_millis(10));
        cache.fill("t", WriteStamp::now(), &empty());
        cache.fill("t", older, &empty());
        let (_, stamp) = cache.lookup("t").expect("hit");
        assert!(stamp.elapsed() < older.elapsed());
    }
}
