// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Coalesces single-item writes that arrive together into batches.
//!
//! A storage backend hands each eligible write to [`Batcher::submit`] and
//! awaits its outcome. Writes that are waiting at the same moment, whether
//! they come from one request or from many, are handed to the backend's flush
//! function as one batch, which the backend writes as one multi-row
//! statement.
//!
//! There is no timer. A write submitted while no flusher is free waits for
//! the next one, and a flusher takes whatever has gathered by the time it is
//! free. An idle server therefore writes each item at once, and a busy one
//! writes larger batches, the way group commit behaves.
//!
//! Writes are queued per group (for a SQL backend, one statement shape on one
//! table). Within a group:
//!
//! - A batch holds at most `max_rows` writes.
//! - A batch never holds two writes with the same dedupe key (the item's
//!   primary key). The later write stays queued for a later batch.
//! - At most `max_flushers` batches are in flight at once. With one, two
//!   writes to one item are flushed in the order they were submitted. With
//!   more, their batches may be in flight together, as the two writes would
//!   be without the batcher: neither was answered when the other was sent.
//!
//! The batcher knows nothing about SQL. What a write is, and what its outcome
//! is, are the backend's types.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::hash::{BuildHasher, Hash, RandomState};
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};

use futures::FutureExt;
use tokio::sync::oneshot;

/// The future a flush function returns: one outcome per write of the batch,
/// in the batch's order.
pub type FlushFuture<R> = Pin<Box<dyn Future<Output = Vec<R>> + Send>>;

type FlushFn<G, T, R> = dyn Fn(G, Vec<T>) -> FlushFuture<R> + Send + Sync;

/// Coalesces writes of type `T` into batches per group `G`, keeping writes
/// with the same dedupe key `D` in separate batches. `R` is a write's outcome.
pub struct Batcher<G, D, T, R> {
    inner: Arc<Inner<G, D, T, R>>,
}

impl<G, D, T, R> Clone for Batcher<G, D, T, R> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

struct Inner<G, D, T, R> {
    max_rows: usize,
    max_flushers: usize,
    flush: Box<FlushFn<G, T, R>>,
    groups: Mutex<HashMap<G, Group<D, T, R>>>,
}

struct Group<D, T, R> {
    queue: VecDeque<Pending<D, T, R>>,
    /// The flusher tasks running for this group.
    flushers: usize,
}

struct Pending<D, T, R> {
    dedupe: D,
    item: T,
    reply: oneshot::Sender<R>,
}

impl<G, D, T, R> Batcher<G, D, T, R>
where
    G: Hash + Eq + Clone + Send + 'static,
    D: Hash + Eq + Send + 'static,
    T: Send + 'static,
    R: Send + 'static,
{
    /// A batcher that hands batches of at most `max_rows` writes to `flush`,
    /// at most `max_flushers` at a time per group. Both bounds are raised to 1
    /// when given as 0.
    ///
    /// `flush` returns one outcome per write, in the order it was given them.
    /// It reports a failure inside an outcome: it has no other way to fail.
    pub fn new<F>(max_rows: usize, max_flushers: usize, flush: F) -> Self
    where
        F: Fn(G, Vec<T>) -> FlushFuture<R> + Send + Sync + 'static,
    {
        Self {
            inner: Arc::new(Inner {
                max_rows: max_rows.max(1),
                max_flushers: max_flushers.max(1),
                flush: Box::new(flush),
                groups: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Queue one write and wait for its outcome.
    ///
    /// `None` means the batcher lost the write's outcome: the flush function
    /// panicked or returned too few outcomes. The write may or may not have
    /// been applied, and the caller decides what to do, as it would after a
    /// lost connection.
    ///
    /// Dropping the returned future does not withdraw the write. It is
    /// flushed with its batch and its outcome is discarded.
    ///
    /// Must be called from within a Tokio runtime.
    pub async fn submit(&self, group: G, dedupe: D, item: T) -> Option<R> {
        let (reply, outcome) = oneshot::channel();
        let start_flusher = {
            let mut groups = self.inner.lock();
            let entry = groups.entry(group.clone()).or_insert_with(|| Group {
                queue: VecDeque::new(),
                flushers: 0,
            });
            entry.queue.push_back(Pending {
                dedupe,
                item,
                reply,
            });
            if entry.flushers < self.inner.max_flushers {
                entry.flushers += 1;
                true
            } else {
                false
            }
        };
        if start_flusher {
            tokio::spawn(run_flusher(Arc::clone(&self.inner), group));
        }
        outcome.await.ok()
    }

    /// The number of groups with a queued write or a running flusher.
    #[must_use]
    pub fn active_groups(&self) -> usize {
        self.inner.lock().len()
    }
}

impl<G, D, T, R> Inner<G, D, T, R> {
    fn lock(&self) -> MutexGuard<'_, HashMap<G, Group<D, T, R>>> {
        // The lock is held only over queue operations, which do not panic; a
        // poisoned lock still guards a consistent map.
        self.groups
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Flush batches of `group` until its queue is empty, then stop.
async fn run_flusher<G, D, T, R>(inner: Arc<Inner<G, D, T, R>>, group: G)
where
    G: Hash + Eq + Clone + Send + 'static,
    D: Hash + Eq + Send + 'static,
    T: Send + 'static,
    R: Send + 'static,
{
    loop {
        // Let the tasks that are ready to submit do so first: the statements
        // of one request are submitted one after another without yielding, and
        // taking the first of them alone would defeat the batch.
        tokio::task::yield_now().await;
        let batch = {
            let mut groups = inner.lock();
            let Some(entry) = groups.get_mut(&group) else {
                return;
            };
            let batch = take_batch(&mut entry.queue, inner.max_rows);
            if batch.is_empty() {
                entry.flushers -= 1;
                if entry.flushers == 0 {
                    groups.remove(&group);
                }
                return;
            }
            batch
        };
        let mut items = Vec::with_capacity(batch.len());
        let mut replies = Vec::with_capacity(batch.len());
        for pending in batch {
            items.push(pending.item);
            replies.push(pending.reply);
        }
        // A panic in the flush function must not strand the group with one
        // flusher fewer. The replies are dropped, which tells each caller its
        // outcome is lost.
        let flushed = AssertUnwindSafe((inner.flush)(group.clone(), items))
            .catch_unwind()
            .await;
        if let Ok(outcomes) = flushed {
            for (reply, outcome) in replies.into_iter().zip(outcomes) {
                // A caller that stopped waiting has dropped its receiver.
                let _ = reply.send(outcome);
            }
        }
    }
}

/// Take the next batch off `queue`: its writes in order, up to `max_rows`,
/// leaving behind any write whose dedupe key an earlier write of the batch
/// has. The writes left behind keep their order at the front of the queue.
fn take_batch<D: Hash + Eq, T, R>(
    queue: &mut VecDeque<Pending<D, T, R>>,
    max_rows: usize,
) -> Vec<Pending<D, T, R>> {
    let mut batch: Vec<Pending<D, T, R>> = Vec::with_capacity(queue.len().min(max_rows));
    let mut held: Vec<Pending<D, T, R>> = Vec::new();
    // The keys taken so far, by hash. Two keys with one hash are treated as
    // one key, which only delays the second write by a batch.
    let hasher = RandomState::new();
    let mut seen: HashSet<u64> = HashSet::with_capacity(batch.capacity());
    while batch.len() < max_rows {
        let Some(pending) = queue.pop_front() else {
            break;
        };
        if seen.insert(hasher.hash_one(&pending.dedupe)) {
            batch.push(pending);
        } else {
            held.push(pending);
        }
    }
    for pending in held.into_iter().rev() {
        queue.push_front(pending);
    }
    batch
}

#[cfg(test)]
mod tests;
