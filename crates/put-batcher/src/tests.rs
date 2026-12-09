// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::Batcher;

/// The batches a flush function saw, in the order it saw them.
type Seen = Arc<Mutex<Vec<Vec<u32>>>>;

/// A batcher whose flush function records each batch, waits `delay`, and
/// answers each write with its own value.
fn recording(
    max_rows: usize,
    max_flushers: usize,
    delay: Duration,
) -> (Batcher<&'static str, u32, u32, u32>, Seen) {
    let seen: Seen = Arc::default();
    let record = Arc::clone(&seen);
    let batcher = Batcher::new(max_rows, max_flushers, move |_group, items: Vec<u32>| {
        let record = Arc::clone(&record);
        Box::pin(async move {
            record.lock().unwrap().push(items.clone());
            tokio::time::sleep(delay).await;
            items
        })
    });
    (batcher, seen)
}

#[tokio::test]
async fn a_single_write_is_flushed_alone_and_the_group_is_forgotten() {
    let (batcher, seen) = recording(10, 1, Duration::ZERO);
    assert_eq!(batcher.submit("t", 1, 1).await, Some(1));
    assert_eq!(*seen.lock().unwrap(), vec![vec![1]]);
    // The flusher stops after its reply; give it the turn it needs.
    for _ in 0..100 {
        if batcher.active_groups() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(batcher.active_groups(), 0);
}

#[tokio::test]
async fn writes_submitted_together_share_a_batch_and_each_gets_its_outcome() {
    let (batcher, seen) = recording(100, 1, Duration::ZERO);
    let writes = (0..25u32).map(|n| batcher.submit("t", n, n));
    let outcomes = futures::future::join_all(writes).await;
    assert_eq!(outcomes, (0..25).map(Some).collect::<Vec<_>>());
    assert_eq!(*seen.lock().unwrap(), vec![(0..25).collect::<Vec<_>>()]);
}

#[tokio::test]
async fn a_batch_holds_at_most_max_rows() {
    let (batcher, seen) = recording(10, 1, Duration::ZERO);
    let writes = (0..25u32).map(|n| batcher.submit("t", n, n));
    futures::future::join_all(writes).await;
    let sizes: Vec<usize> = seen.lock().unwrap().iter().map(Vec::len).collect();
    assert_eq!(sizes, vec![10, 10, 5]);
}

#[tokio::test]
async fn writes_with_one_key_go_in_separate_batches_in_order() {
    let batches: Seen = Arc::default();
    let record = Arc::clone(&batches);
    // The dedupe key is the item's tens digit.
    let batcher: Batcher<&str, u32, u32, u32> = Batcher::new(100, 1, move |_g, items: Vec<u32>| {
        let record = Arc::clone(&record);
        Box::pin(async move {
            record.lock().unwrap().push(items.clone());
            items
        })
    });
    let writes = [10u32, 20, 11, 30, 12, 21]
        .into_iter()
        .map(|n| batcher.submit("t", n / 10, n));
    futures::future::join_all(writes).await;
    assert_eq!(
        *batches.lock().unwrap(),
        vec![vec![10, 20, 30], vec![11, 21], vec![12]]
    );
}

#[tokio::test]
async fn groups_are_flushed_apart() {
    let (batcher, seen) = recording(100, 1, Duration::ZERO);
    let a = (0..5u32).map(|n| batcher.submit("a", n, n));
    let b = (10..15u32).map(|n| batcher.submit("b", n, n));
    futures::future::join(futures::future::join_all(a), futures::future::join_all(b)).await;
    let mut batches = seen.lock().unwrap().clone();
    batches.sort();
    assert_eq!(batches, vec![vec![0, 1, 2, 3, 4], vec![10, 11, 12, 13, 14]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_that_arrive_during_a_flush_wait_for_the_next_one() {
    let (batcher, seen) = recording(1000, 1, Duration::from_millis(20));
    let mut tasks = Vec::new();
    for n in 0..200u32 {
        let batcher = batcher.clone();
        tasks.push(tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(u64::from(n % 40))).await;
            batcher.submit("t", n, n).await
        }));
    }
    for (n, task) in tasks.into_iter().enumerate() {
        assert_eq!(task.await.unwrap(), Some(u32::try_from(n).unwrap()));
    }
    let seen = seen.lock().unwrap();
    assert_eq!(seen.iter().map(Vec::len).sum::<usize>(), 200);
    // 200 writes over 40 ms against a 20 ms flush: far fewer flushes than writes.
    assert!(seen.len() < 20, "{} flushes", seen.len());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_more_than_max_flushers_run_at_once() {
    let running = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let (r, p) = (Arc::clone(&running), Arc::clone(&peak));
    let batcher: Batcher<&str, u32, u32, u32> = Batcher::new(1, 3, move |_g, items: Vec<u32>| {
        let (r, p) = (Arc::clone(&r), Arc::clone(&p));
        Box::pin(async move {
            let now = r.fetch_add(1, Ordering::SeqCst) + 1;
            p.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(5)).await;
            r.fetch_sub(1, Ordering::SeqCst);
            items
        })
    });
    let writes = (0..30u32).map(|n| batcher.submit("t", n, n));
    futures::future::join_all(writes).await;
    let peak = peak.load(Ordering::SeqCst);
    assert!((2..=3).contains(&peak), "peak {peak}");
}

#[tokio::test]
async fn a_flush_that_panics_loses_its_outcomes_and_the_group_recovers() {
    let calls = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&calls);
    let batcher: Batcher<&str, u32, u32, u32> = Batcher::new(100, 1, move |_g, items: Vec<u32>| {
        let first = c.fetch_add(1, Ordering::SeqCst) == 0;
        Box::pin(async move {
            assert!(!first, "the first flush fails");
            items
        })
    });
    let lost = futures::future::join_all((0..3u32).map(|n| batcher.submit("t", n, n))).await;
    assert_eq!(lost, vec![None, None, None]);
    assert_eq!(batcher.submit("t", 7, 7).await, Some(7));
}

#[tokio::test]
async fn a_flush_that_answers_short_loses_the_rest() {
    let batcher: Batcher<&str, u32, u32, u32> = Batcher::new(100, 1, |_g, mut items: Vec<u32>| {
        Box::pin(async move {
            items.truncate(1);
            items
        })
    });
    let outcomes = futures::future::join_all((0..3u32).map(|n| batcher.submit("t", n, n))).await;
    assert_eq!(outcomes, vec![Some(0), None, None]);
}
