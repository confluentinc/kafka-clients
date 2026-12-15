// Copyright 2025 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `FetchBuffer` — a thread-safe queue of [`CompletedFetch`] entries plus a
//! wakeup primitive.
//!
//! Translated from
//! `org.apache.kafka.clients.consumer.internals.FetchBuffer`.
//!
//! # Translation decisions (consumer-threading.md §16 / §11)
//!
//! - Inner state behind `std::sync::Mutex<FetchBufferInner>` — the buffer
//!   is shared between the bg task that adds and the app task that polls,
//!   critical sections are short and never await.
//! - `wokenup: AtomicBool` for the cross-task wakeup flag.
//! - `await_wakeup(timeout)` is `async`: uses `tokio::time::timeout` with
//!   `tokio::sync::Notify::notified()`. Java's `InterruptException` path
//!   is dropped — tokio cancellation flows through the consumer's wakeup
//!   token (consumer-threading.md §11), not through the buffer.
//!
//! `peek` returns nothing in this Rust port — Java's `CompletedFetch` is a
//! mutable reference and the buffer's caller cooperates on lifetime. The
//! Rust port retains the Java contract by exposing
//! [`FetchBuffer::has_completed_fetches`] (Java's predicate-based check)
//! for the few call sites that want a peek-shaped operation.

#![cfg_attr(not(test), expect(dead_code))]

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use log::debug;
use tokio::sync::Notify;

use crate::common::TopicPartition;
use crate::consumer::internals::{CompletedFetch, DecodeBudget};

/// Thread-safe buffer of [`CompletedFetch`] entries returned by fetch
/// responses, awaiting consumption by the application.
///
/// Corresponds to
/// `org.apache.kafka.clients.consumer.internals.FetchBuffer`.
#[derive(Debug)]
#[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBuffer")]
pub(crate) struct FetchBuffer {
    inner: Mutex<FetchBufferInner>,
    notify: Notify,
    wokenup: AtomicBool,
    /// The decode jobs this consumer's fetches may have started and not yet
    /// consumed, one per CPU-pool thread, handed to every fetch the buffer
    /// receives and offered to the fetches in the order the application reads
    /// them (`FetchBuffer::top_up_decodes`).
    ///
    /// Rust-only (no Java field): Java decompresses each batch on the
    /// application thread when it reaches it.
    decode_budget: Arc<DecodeBudget>,
}

#[derive(Debug, Default)]
struct FetchBufferInner {
    completed_fetches: VecDeque<CompletedFetch>,
    next_in_line_fetch: Option<CompletedFetch>,
    /// The partition of an unconsumed fetch that
    /// [`FetchBuffer::take_next_in_line_fetch`] or
    /// [`FetchBuffer::poll_checked_out`] handed out and the collector has not
    /// yet put back.
    ///
    /// Rust-only (no Java field). Java's `FetchCollector` works on the
    /// next-in-line fetch *in place*, so the background thread keeps seeing it
    /// in `bufferedPartitions()` until it is drained, and KAFKA-15529 orders
    /// that drain after the position update. The Rust collector moves the
    /// fetch out to work on it; without this marker the partition would read
    /// as unbuffered for that whole window, and the background task could
    /// fetch it again at the stale position, which is the duplicate fetch
    /// KAFKA-15529 fixes. The fetch is put back once read, or, read to the
    /// end, held in `exhausted_fetches` until the collector has moved the
    /// position, so the background task sees the consumed fetch only together
    /// with the new position.
    checked_out_next_in_line: Option<TopicPartition>,
    /// The fetches a `collect_fetch` call has read to the end and whose
    /// partitions' positions it has not yet moved, drained by
    /// [`FetchBuffer::drain_exhausted`] once it has.
    ///
    /// Rust-only (no Java field). Java's `collectFetch` moves a partition's
    /// position and drains its exhausted fetch in the same step (KAFKA-15529),
    /// with no deserializer in between. The Rust collector moves every
    /// position only after its last deserializer has returned, so an exhausted
    /// fetch waits here: still unconsumed, its partition stays in
    /// [`FetchBuffer::buffered_partitions`] and the background task does not
    /// fetch it again from the position not yet moved.
    exhausted_fetches: Vec<CompletedFetch>,
    /// How many fetches in `completed_fetches` and `next_in_line_fetch` want
    /// a decode slot, that is would start another decoding ahead: those whose
    /// `counted_as_wanting_decode_slot` is set.
    /// Each is counted as it enters (`count_in`) and uncounted as it leaves
    /// (`count_out`) or once [`FetchBuffer::top_up_decodes`] finds it no
    /// longer wants one, so the top-up costs nothing while no fetch can use a
    /// slot, uncompressed data in particular.
    ///
    /// Rust-only (no Java field), like the decoding ahead it serves. A
    /// buffered fetch changes only through the buffer, under its lock, so the
    /// count stays exact.
    wanting_decode_slot: usize,
    /// How many fetches the top-ups visited, for a test to count.
    #[cfg(test)]
    top_up_visits: usize,
    closed: bool,
}

/// Counts `fetch`, entering the buffer, among the fetches that want a decode
/// slot when it wants one.
fn count_in(wanting: &mut usize, fetch: &mut CompletedFetch) {
    fetch.counted_as_wanting_decode_slot = fetch.wants_decode_slot();
    *wanting += usize::from(fetch.counted_as_wanting_decode_slot);
}

/// Uncounts `fetch`, leaving the buffer.
fn count_out(wanting: &mut usize, fetch: &mut CompletedFetch) {
    if std::mem::take(&mut fetch.counted_as_wanting_decode_slot) {
        *wanting -= 1;
    }
}

impl FetchBuffer {
    /// Constructs an empty fetch buffer.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBuffer#FetchBuffer")]
    pub(crate) fn new() -> Self {
        Self::with_decode_budget(DecodeBudget::for_consumer())
    }

    /// Constructs an empty fetch buffer whose fetches may start at most
    /// `slots` decode jobs at a time, each fetch decoding its run of
    /// compressed batches, whatever its size, as one chunk, so a test's small
    /// batches are decoded ahead one slot per fetch.
    #[cfg(test)]
    pub(crate) fn with_decode_slots(slots: usize) -> Self {
        Self::with_decode_budget(DecodeBudget::with_slots_and_min_chunk_bytes(slots, 0))
    }

    /// Constructs an empty fetch buffer whose fetches decode ahead under
    /// `decode_budget`.
    #[cfg(test)]
    pub(crate) fn with_decode_budget_for_test(decode_budget: Arc<DecodeBudget>) -> Self {
        Self::with_decode_budget(decode_budget)
    }

    /// Constructs an empty fetch buffer whose fetches may start at most
    /// `slots` decode jobs at a time, a fetch holding more than
    /// `min_chunk_bytes` of compressed batches on the wire being decoded
    /// ahead as one chunk.
    #[cfg(test)]
    pub(crate) fn with_decode_slots_and_min_chunk_bytes(slots: usize, min_chunk_bytes: usize) -> Self {
        Self::with_decode_budget(DecodeBudget::with_slots_and_min_chunk_bytes(slots, min_chunk_bytes))
    }

    fn with_decode_budget(decode_budget: Arc<DecodeBudget>) -> Self {
        Self {
            inner: Mutex::new(FetchBufferInner::default()),
            notify: Notify::new(),
            wokenup: AtomicBool::new(false),
            decode_budget,
        }
    }

    /// Offers the free decode slots to the fetches the application reads
    /// next: the next-in-line fetch, then the queue from its head.
    ///
    /// A fetch that got no slot when it arrived gets one here once the fetches
    /// ahead of it have consumed or dropped theirs; the fetch the collector is
    /// reading starts its own as it moves from batch to batch
    /// (`CompletedFetch::maybe_start_decode_ahead`). A visited fetch, queued
    /// or being read, takes as many free slots as it has chunks left to start
    /// (`DecodeRun`).
    ///
    /// Only the fetches counted as wanting a slot, those that would start
    /// another decoding, are offered one
    /// (`FetchBufferInner::wanting_decode_slot`), and none is visited while
    /// none is counted or no slot is free. A visit either starts a decoding or
    /// finds the fetch no longer wants a slot, unless the fetch being read
    /// took the free slot meanwhile, so each scan that visits a fetch serves
    /// at least one compressed batch.
    fn top_up_decodes(&self, inner: &mut FetchBufferInner) {
        let FetchBufferInner {
            completed_fetches,
            next_in_line_fetch,
            wanting_decode_slot,
            #[cfg(test)]
            top_up_visits,
            ..
        } = inner;
        if *wanting_decode_slot == 0 {
            return;
        }
        for fetch in next_in_line_fetch.iter_mut().chain(completed_fetches.iter_mut()) {
            if *wanting_decode_slot == 0 || !self.decode_budget.has_free_slot() {
                break;
            }
            #[cfg(test)]
            {
                *top_up_visits += 1;
            }
            if !fetch.counted_as_wanting_decode_slot {
                continue;
            }
            fetch.maybe_start_decode_ahead();
            if !fetch.wants_decode_slot() {
                fetch.counted_as_wanting_decode_slot = false;
                *wanting_decode_slot -= 1;
            }
        }
    }

    /// How many fetches the top-ups have visited.
    #[cfg(test)]
    pub(crate) fn top_up_visits_for_test(&self) -> usize {
        self.inner.lock().expect("FetchBuffer mutex poisoned").top_up_visits
    }

    /// How many buffered fetches are counted as wanting a decode slot, after
    /// checking the count against the fetches' own flags.
    #[cfg(test)]
    pub(crate) fn wanting_decode_slot_for_test(&self) -> usize {
        let guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        let flagged = guard
            .next_in_line_fetch
            .iter()
            .chain(guard.completed_fetches.iter())
            .filter(|cf| cf.counted_as_wanting_decode_slot)
            .count();
        assert_eq!(flagged, guard.wanting_decode_slot, "the count matches the flags");
        guard.wanting_decode_slot
    }

    /// Runs `f` on the next-in-line fetch, if any.
    #[cfg(test)]
    pub(crate) fn with_next_in_line_for_test<R>(&self, f: impl FnOnce(&CompletedFetch) -> R) -> Option<R> {
        self.inner
            .lock()
            .expect("FetchBuffer mutex poisoned")
            .next_in_line_fetch
            .as_ref()
            .map(f)
    }

    /// Returns true if there are no completed fetches pending return to
    /// the user.
    ///
    /// Translates `boolean isEmpty()`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBuffer#isEmpty")]
    pub(crate) fn is_empty(&self) -> bool {
        let guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        guard.completed_fetches.is_empty()
    }

    /// Returns true if any completed fetch matches the predicate.
    ///
    /// Translates `boolean hasCompletedFetches(Predicate)`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBuffer#hasCompletedFetches")]
    pub(crate) fn has_completed_fetches(&self, predicate: impl FnMut(&CompletedFetch) -> bool) -> bool {
        let guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        guard.completed_fetches.iter().any(predicate)
    }

    /// Adds a single completed fetch to the buffer.
    ///
    /// Translates `void add(CompletedFetch)`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBuffer#add")]
    pub(crate) fn add(&self, completed_fetch: CompletedFetch) {
        self.add_all_impl([completed_fetch]);
    }

    /// Adds all completed fetches in the iterator to the buffer.
    ///
    /// Translates `void addAll(Collection<CompletedFetch>)`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBuffer#addAll")]
    pub(crate) fn add_all<I>(&self, completed_fetches: I)
    where
        I: IntoIterator<Item = CompletedFetch>,
    {
        self.add_all_impl(completed_fetches);
    }

    fn add_all_impl<I>(&self, items: I)
    where
        I: IntoIterator<Item = CompletedFetch>,
    {
        let mut guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        let mut any = false;
        for mut cf in items {
            cf.set_decode_budget(Arc::clone(&self.decode_budget));
            count_in(&mut guard.wanting_decode_slot, &mut cf);
            guard.completed_fetches.push_back(cf);
            any = true;
        }
        if any {
            self.top_up_decodes(&mut guard);
            // Drop the lock before notifying to avoid contention on the
            // notify path. Java's signalAll runs with the lock held, but
            // tokio's Notify::notify_waiters is lock-free.
            drop(guard);
            self.wokenup.store(true, Ordering::SeqCst);
            self.notify.notify_waiters();
        }
    }

    /// Removes and returns the next completed fetch in FIFO order, or
    /// `None` if the buffer is empty.
    ///
    /// Translates `CompletedFetch poll()`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBuffer#poll")]
    pub(crate) fn poll(&self) -> Option<CompletedFetch> {
        let mut guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        let mut fetch = guard.completed_fetches.pop_front();
        if let Some(cf) = fetch.as_mut() {
            count_out(&mut guard.wanting_decode_slot, cf);
        }
        self.top_up_decodes(&mut guard);
        fetch
    }

    /// Returns whether the front of the queue is initialized (peek view).
    /// `None` if the queue is empty. Translates Java's
    /// `fetchBuffer.peek().isInitialized()` access pattern from
    /// `FetchCollector.collectFetch`.
    pub(crate) fn peek_initialized(&self) -> Option<bool> {
        let guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        guard.completed_fetches.front().map(|cf| cf.is_initialized())
    }

    /// Runs `f` on the front of the queue without removing it. Returns
    /// `None` if the queue is empty, otherwise `Some(f(&CompletedFetch))`.
    ///
    /// Pushes a completed fetch back to the FRONT of the queue.
    ///
    /// This has no direct Java analog because Java's `FetchCollector.collectFetch`
    /// uses `peek()` (non-destructive) before deciding whether to `poll()`.
    /// The Rust collector instead `poll()`s up front (taking ownership) and
    /// uses `push_front` to restore the entry when initialization fails and
    /// the entry must be left on the queue for the next collect_fetch call.
    /// This preserves the Java behavior exactly: an entry is removed iff the
    /// Java code would have polled it.
    pub(crate) fn push_front(&self, mut completed_fetch: CompletedFetch) {
        let mut guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        count_in(&mut guard.wanting_decode_slot, &mut completed_fetch);
        guard.completed_fetches.push_front(completed_fetch);
        // A fetch handed out by `poll_checked_out` is queued again.
        guard.checked_out_next_in_line = None;
        self.top_up_decodes(&mut guard);
    }

    /// Removes and returns the head of the queue, as [`Self::poll`] does, but
    /// keeps an unconsumed fetch's partition in [`Self::buffered_partitions`]
    /// (`FetchBufferInner::checked_out_next_in_line`) until the caller hands
    /// the fetch back with [`Self::set_next_in_line_fetch`] or
    /// [`Self::push_front`], or gives it up with
    /// [`Self::clear_checked_out_next_in_line`].
    ///
    /// Rust-only. Java's `FetchCollector.collectFetch` `peek()`s the head,
    /// initializes it and sets it next-in-line before it `poll()`s it
    /// (`FetchCollector#collectFetch`), so the fetch never leaves the buffer.
    /// The Rust collector takes ownership to initialize it; without the marker
    /// the partition would read as unbuffered in between, and the background
    /// task could fetch it again (the KAFKA-15529 duplicate fetch).
    pub(crate) fn poll_checked_out(&self) -> Option<CompletedFetch> {
        let mut guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        let mut fetch = guard.completed_fetches.pop_front();
        if let Some(cf) = fetch.as_mut() {
            count_out(&mut guard.wanting_decode_slot, cf);
        }
        guard.checked_out_next_in_line = fetch.as_ref().filter(|cf| !cf.is_consumed()).map(|cf| cf.partition.clone());
        self.top_up_decodes(&mut guard);
        fetch
    }

    /// Forgets the fetch handed out by [`Self::poll_checked_out`] or
    /// [`Self::take_next_in_line_fetch`], for a caller that discards it
    /// (Java's `fetchBuffer.poll()` after a failed initialize).
    pub(crate) fn clear_checked_out_next_in_line(&self) {
        let mut guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        guard.checked_out_next_in_line = None;
    }

    /// Returns the next-in-line fetch (the one currently being iterated
    /// by `FetchCollector`).
    ///
    /// Java returns the reference directly; Rust returns `None` if absent
    /// (the caller does not need ownership in the way Java's mutable
    /// reference semantics imply — Phase 7b's `FetchCollector` will use
    /// [`FetchBuffer::take_next_in_line_fetch`] / `set_next_in_line_fetch`
    /// to move it in and out).
    ///
    /// Translates `CompletedFetch nextInLineFetch()` — the boolean
    /// "is there a next-in-line, and is it not yet consumed" check that
    /// Java callers run after this getter.
    pub(crate) fn has_next_in_line_fetch(&self) -> bool {
        let guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        guard.next_in_line_fetch.is_some()
    }

    /// Takes the current next-in-line fetch out of the buffer, leaving
    /// `None` in its place.
    ///
    /// An unconsumed fetch still counts towards [`Self::buffered_partitions`]
    /// until it is put back with [`Self::set_next_in_line_fetch`] (see
    /// `FetchBufferInner::checked_out_next_in_line`).
    pub(crate) fn take_next_in_line_fetch(&self) -> Option<CompletedFetch> {
        let mut guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        let mut fetch = guard.next_in_line_fetch.take();
        if let Some(cf) = fetch.as_mut() {
            count_out(&mut guard.wanting_decode_slot, cf);
        }
        guard.checked_out_next_in_line = fetch.as_ref().filter(|cf| !cf.is_consumed()).map(|cf| cf.partition.clone());
        self.top_up_decodes(&mut guard);
        fetch
    }

    /// Sets the next-in-line fetch. Pass `None` to clear it.
    ///
    /// If a previous next-in-line was set, it is `drain()`ed before the
    /// new value replaces it (mirrors Java's
    /// `FetchBuffer.close()`/`retainAll(...)` semantics, which drain the
    /// outgoing next-in-line so the `bytes_read > 0` →
    /// `move_partition_to_end` SubscriptionState nudge fires).
    ///
    /// Translates `void setNextInLineFetch(CompletedFetch)`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBuffer#setNextInLineFetch")]
    pub(crate) fn set_next_in_line_fetch(&self, mut fetch: Option<CompletedFetch>) {
        let mut guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        let FetchBufferInner { next_in_line_fetch, wanting_decode_slot, .. } = &mut *guard;
        if let Some(prev) = next_in_line_fetch.as_mut() {
            count_out(wanting_decode_slot, prev);
            prev.drain();
        }
        if let Some(cf) = fetch.as_mut() {
            count_in(wanting_decode_slot, cf);
        }
        guard.next_in_line_fetch = fetch;
        guard.checked_out_next_in_line = None;
        self.top_up_decodes(&mut guard);
    }

    /// Holds `completed_fetch`, which the collector has read to the end, until
    /// [`Self::drain_exhausted`], keeping its partition buffered (see
    /// `FetchBufferInner::exhausted_fetches`). Forgets the fetch handed out by
    /// [`Self::take_next_in_line_fetch`], as [`Self::set_next_in_line_fetch`]
    /// does.
    ///
    /// Rust-only: Java drains such a fetch at once (`FetchCollector#fetchRecords`).
    pub(crate) fn hold_exhausted(&self, completed_fetch: CompletedFetch) {
        let mut guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        guard.exhausted_fetches.push(completed_fetch);
        guard.checked_out_next_in_line = None;
    }

    /// Drains the fetches [`Self::hold_exhausted`] holds, so their partitions
    /// can be fetched again: Java's `completedFetch.drain()` of an exhausted
    /// fetch (`FetchCollector#fetchRecords`), which follows the position update
    /// (KAFKA-15529).
    ///
    /// The fetches are drained outside the buffer lock, since a drain locks
    /// the `SubscriptionState`; their partitions are then fetched from the
    /// positions already moved.
    pub(crate) fn drain_exhausted(&self) {
        let mut held = {
            let mut guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
            if guard.exhausted_fetches.is_empty() {
                return;
            }
            std::mem::take(&mut guard.exhausted_fetches)
        };
        for cf in &mut held {
            cf.drain();
        }
        held.clear();
        // Give the allocation back, so the next call holds without allocating.
        let mut guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        if guard.exhausted_fetches.is_empty() {
            guard.exhausted_fetches = held;
        }
    }

    /// Awaits until the buffer is woken up (data added or explicit wakeup)
    /// or `timeout` elapses.
    ///
    /// Translates `void awaitWakeup(Timer timer)`. Java throws
    /// `InterruptException` if the calling thread was interrupted; the
    /// Rust port instead relies on tokio task cancellation propagating
    /// through the caller's wakeup token (consumer-threading.md §11) —
    /// the buffer's only job is to surface the data-arrived signal.
    ///
    /// # Race-free registration
    ///
    /// `tokio::sync::Notify::notified()` only registers a waiter on the
    /// first poll (or via `enable()` on a pinned reference). To avoid
    /// losing a `notify_waiters` that arrives between our pre-check and
    /// the timeout's first poll, we:
    /// 1. Construct the `Notified` future,
    /// 2. Pin and `enable()` it — registers us as a waiter,
    /// 3. Re-check the woken flag (any add/wakeup between step 1 and
    ///    step 3 either set the flag, or fired `notify_waiters` which we
    ///    now hold a permit for),
    /// 4. Race the (already-registered) future against the timeout.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBuffer#awaitWakeup")]
    pub(crate) async fn await_wakeup(&self, timeout: Duration) {
        // Check / clear the woken flag first — short-circuit if a
        // wakeup happened before we got here.
        if self.wokenup.swap(false, Ordering::SeqCst) {
            return;
        }
        let notified = self.notify.notified();
        tokio::pin!(notified);
        // Register as a waiter BEFORE the second flag check, so any
        // concurrent `notify_waiters` after our first check still
        // finds us registered.
        notified.as_mut().enable();
        if self.wokenup.swap(false, Ordering::SeqCst) {
            return;
        }
        // Race the (registered) notify against the timeout.
        let _ = tokio::time::timeout(timeout, notified).await;
        // Clear the woken flag (per Java's compareAndSet(true, false)
        // loop). It's fine if the timeout fired without a notification —
        // the flag stays false in that case.
        let _ = self.wokenup.compare_exchange(true, false, Ordering::SeqCst, Ordering::SeqCst);
    }

    /// Forces any thread waiting in [`Self::await_wakeup`] to return.
    ///
    /// Translates `void wakeup()`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBuffer#wakeup")]
    pub(crate) fn wakeup(&self) {
        self.wokenup.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// Whether a wakeup is pending, i.e. the next [`Self::await_wakeup`]
    /// would return at once. Read without clearing, so a test can assert
    /// that a code path did (or did not) wake the buffer by value instead of
    /// by timing a wait.
    #[cfg(test)]
    pub(crate) fn is_woken_up_for_test(&self) -> bool {
        self.wokenup.load(Ordering::SeqCst)
    }

    /// Drops every buffered fetch whose partition is not in the retain set.
    ///
    /// Translates `void retainAll(Set<TopicPartition>)`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBuffer#retainAll")]
    pub(crate) fn retain_all(&self, partitions: &HashSet<TopicPartition>) {
        let mut guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        let FetchBufferInner { completed_fetches, next_in_line_fetch, wanting_decode_slot, .. } = &mut *guard;
        completed_fetches.retain_mut(|cf| {
            if !partitions.contains(&cf.partition) {
                debug!(
                    "Removing {} from buffered fetch data as it is not in the set of partitions to retain",
                    cf.partition
                );
                count_out(wanting_decode_slot, cf);
                cf.drain();
                false
            } else {
                true
            }
        });
        if let Some(next) = next_in_line_fetch.as_mut()
            && !partitions.contains(&next.partition)
        {
            count_out(wanting_decode_slot, next);
            next.drain();
            *next_in_line_fetch = None;
        }
        if guard
            .checked_out_next_in_line
            .as_ref()
            .is_some_and(|partition| !partitions.contains(partition))
        {
            guard.checked_out_next_in_line = None;
        }
        guard.exhausted_fetches.retain_mut(|cf| {
            if partitions.contains(&cf.partition) {
                true
            } else {
                cf.drain();
                false
            }
        });
        self.top_up_decodes(&mut guard);
    }

    /// Returns the set of partitions for which we have data in the buffer,
    /// either in the queue or the next-in-line slot.
    ///
    /// Translates `Set<TopicPartition> bufferedPartitions()`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBuffer#bufferedPartitions")]
    pub(crate) fn buffered_partitions(&self) -> HashSet<TopicPartition> {
        let guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
        let mut out: HashSet<TopicPartition> = HashSet::new();
        if let Some(next) = guard.next_in_line_fetch.as_ref()
            && !next.is_consumed()
        {
            out.insert(next.partition.clone());
        }
        if let Some(partition) = guard.checked_out_next_in_line.as_ref() {
            out.insert(partition.clone());
        }
        for cf in &guard.completed_fetches {
            out.insert(cf.partition.clone());
        }
        for cf in guard.exhausted_fetches.iter().filter(|cf| !cf.is_consumed()) {
            out.insert(cf.partition.clone());
        }
        out
    }

    /// Drops all buffered data and marks the buffer closed. Idempotent.
    ///
    /// Translates `void close()` (Java's `IdempotentCloser`).
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBuffer#close")]
    pub(crate) fn close(&self) {
        let already_closed = {
            let mut guard = self.inner.lock().expect("FetchBuffer mutex poisoned");
            if guard.closed {
                true
            } else {
                guard.closed = true;
                false
            }
        };
        if already_closed {
            return;
        }
        // Drain by retaining nothing.
        self.retain_all(&HashSet::new());
    }
}

impl Default for FetchBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for FetchBuffer {
    fn drop(&mut self) {
        // Mirror Java's try-with-resources cleanup semantics.
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fetch_response_data::PartitionData;
    use std::sync::Arc;
    use std::time::Instant;

    fn tp(topic: &str, partition: i32) -> TopicPartition {
        TopicPartition::new(topic.to_string(), partition)
    }

    fn cf(topic: &str, partition: i32) -> CompletedFetch {
        CompletedFetch::new(tp(topic, partition), PartitionData::new())
    }

    /// Translated from `FetchBufferTest.testBasicPeekAndPoll`. The Rust
    /// port replaces Java's `peek`/`assertSame(reference)` with
    /// `has_completed_fetches(|_| true)` plus a `poll().unwrap()` that
    /// checks the popped value's partition.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBufferTest#testBasicPeekAndPoll")]
    fn test_basic_peek_and_poll() {
        let buffer = FetchBuffer::new();
        assert!(buffer.is_empty());
        buffer.add(cf("topic-a", 0));
        assert!(buffer.has_completed_fetches(|_| true));
        assert!(!buffer.is_empty());
        let popped = buffer.poll().expect("popped");
        assert_eq!(tp("topic-a", 0), popped.partition);
        assert!(buffer.poll().is_none());
    }

    /// Translated from `FetchBufferTest.testCloseClearsData`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBufferTest#testCloseClearsData")]
    fn test_close_clears_data() {
        let buffer = FetchBuffer::new();
        assert!(!buffer.has_next_in_line_fetch());
        assert!(buffer.is_empty());

        buffer.add(cf("topic-a", 0));
        assert!(!buffer.is_empty());

        buffer.set_next_in_line_fetch(Some(cf("topic-a", 0)));
        assert!(buffer.has_next_in_line_fetch());

        buffer.close();
        assert!(!buffer.has_next_in_line_fetch());
        assert!(buffer.is_empty());
    }

    /// Translated from `FetchBufferTest.testBufferedPartitions`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBufferTest#testBufferedPartitions")]
    fn test_buffered_partitions() {
        let buffer = FetchBuffer::new();
        buffer.set_next_in_line_fetch(Some(cf("topic-a", 0)));
        buffer.add(cf("topic-a", 1));
        buffer.add(cf("topic-a", 2));
        let mut expected: HashSet<TopicPartition> = HashSet::new();
        expected.insert(tp("topic-a", 0));
        expected.insert(tp("topic-a", 1));
        expected.insert(tp("topic-a", 2));
        assert_eq!(expected, buffer.buffered_partitions());

        buffer.set_next_in_line_fetch(None);
        let mut expected = HashSet::new();
        expected.insert(tp("topic-a", 1));
        expected.insert(tp("topic-a", 2));
        assert_eq!(expected, buffer.buffered_partitions());

        buffer.poll();
        let mut expected = HashSet::new();
        expected.insert(tp("topic-a", 2));
        assert_eq!(expected, buffer.buffered_partitions());

        buffer.poll();
        assert_eq!(HashSet::new(), buffer.buffered_partitions());
    }

    /// Translated from `FetchBufferTest.testAddAllAndRetainAll`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBufferTest#testAddAllAndRetainAll")]
    fn test_add_all_and_retain_all() {
        let buffer = FetchBuffer::new();
        buffer.set_next_in_line_fetch(Some(cf("topic-a", 0)));
        buffer.add_all([cf("topic-a", 1), cf("topic-a", 2)]);
        let mut all = HashSet::new();
        all.insert(tp("topic-a", 0));
        all.insert(tp("topic-a", 1));
        all.insert(tp("topic-a", 2));
        assert_eq!(all, buffer.buffered_partitions());

        let mut retain = HashSet::new();
        retain.insert(tp("topic-a", 1));
        retain.insert(tp("topic-a", 2));
        buffer.retain_all(&retain);
        assert_eq!(retain, buffer.buffered_partitions());

        let mut retain = HashSet::new();
        retain.insert(tp("topic-a", 2));
        buffer.retain_all(&retain);
        assert_eq!(retain, buffer.buffered_partitions());

        buffer.retain_all(&HashSet::new());
        assert_eq!(HashSet::new(), buffer.buffered_partitions());
    }

    /// Translated from `FetchBufferTest.testWakeup`. A separate tokio
    /// task awaits with a long timeout; the main task wakes it up.
    #[tokio::test(flavor = "current_thread")]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchBufferTest#testWakeup")]
    async fn test_wakeup() {
        let buffer = Arc::new(FetchBuffer::new());
        let buffer_for_task = Arc::clone(&buffer);
        let task = tokio::spawn(async move {
            // Long timeout — should not be hit.
            buffer_for_task.await_wakeup(Duration::from_secs(60)).await;
        });
        // Give the task a beat to enter `await_wakeup`.
        tokio::task::yield_now().await;
        buffer.wakeup();
        // The task should complete promptly.
        let start = Instant::now();
        let join_result = tokio::time::timeout(Duration::from_secs(10), task).await;
        assert!(join_result.is_ok(), "wakeup did not release the awaiting task within 10s");
        // The elapsed wall-clock time is dominated by `start_paused` semantics
        // — we just assert the join succeeded.
        let _ = start;
    }

    /// `await_wakeup` returns promptly when the buffer was already woken.
    #[tokio::test(flavor = "current_thread")]
    async fn test_await_wakeup_returns_when_already_woken() {
        let buffer = FetchBuffer::new();
        // Adding data sets the woken flag.
        buffer.add(cf("topic-a", 0));
        let elapsed = {
            let start = Instant::now();
            buffer.await_wakeup(Duration::from_secs(30)).await;
            start.elapsed()
        };
        // Should not have slept the full 30s — the woken flag short-circuits.
        assert!(
            elapsed < Duration::from_secs(1),
            "await_wakeup did not short-circuit: {elapsed:?}"
        );
    }

    /// `await_wakeup` returns after `timeout` if no wakeup arrives.
    #[tokio::test(flavor = "current_thread")]
    async fn test_await_wakeup_times_out() {
        let buffer = FetchBuffer::new();
        let start = Instant::now();
        // Short timeout so the test doesn't drag.
        buffer.await_wakeup(Duration::from_millis(50)).await;
        let elapsed = start.elapsed();
        // Must have taken at least the timeout — slack for runtime
        // scheduling.
        assert!(
            elapsed >= Duration::from_millis(40),
            "await_wakeup returned too quickly: {elapsed:?}"
        );
        // And not absurdly longer.
        assert!(elapsed < Duration::from_secs(5), "await_wakeup hung: {elapsed:?}");
    }

    /// `close` is idempotent — calling twice does not panic.
    #[test]
    fn test_close_is_idempotent() {
        let buffer = FetchBuffer::new();
        buffer.add(cf("topic-a", 0));
        buffer.close();
        buffer.close(); // no panic
        assert!(buffer.is_empty());
    }

    /// `set_next_in_line_fetch(None)` drains the previous next-in-line
    /// (mirrors Java's `retainAll`/`close` semantics).
    #[test]
    fn test_set_next_in_line_fetch_drains_previous() {
        let buffer = FetchBuffer::new();
        let cf_a = cf("topic-a", 0);
        buffer.set_next_in_line_fetch(Some(cf_a));
        assert!(buffer.has_next_in_line_fetch());
        // Replace with None — previous must be drained (no panic + slot empty).
        buffer.set_next_in_line_fetch(None);
        assert!(!buffer.has_next_in_line_fetch());

        // Replace with Some, then Some again — previous drained.
        buffer.set_next_in_line_fetch(Some(cf("topic-a", 1)));
        buffer.set_next_in_line_fetch(Some(cf("topic-b", 0)));
        // The slot now holds topic-b; topic-a was drained.
        let partitions = buffer.buffered_partitions();
        assert!(partitions.contains(&tp("topic-b", 0)));
        assert!(!partitions.contains(&tp("topic-a", 1)));
    }

    /// `await_wakeup` does NOT lose a wakeup that races our flag check.
    /// Hammers the race window with a tokio task that wakes up after
    /// `yield_now`; the awaiter must observe the wakeup promptly.
    #[tokio::test(flavor = "current_thread")]
    async fn test_await_wakeup_does_not_lose_race() {
        let buffer = Arc::new(FetchBuffer::new());
        let buffer_for_task = Arc::clone(&buffer);
        let task = tokio::spawn(async move {
            // Long timeout — must not be hit.
            buffer_for_task.await_wakeup(Duration::from_secs(30)).await;
        });
        // Yield once so the task enters await_wakeup before we wake it.
        tokio::task::yield_now().await;
        buffer.wakeup();
        let join_result = tokio::time::timeout(Duration::from_secs(5), task).await;
        assert!(join_result.is_ok(), "wakeup race lost: awaiter did not return");
    }

    /// `has_completed_fetches` predicate filters correctly.
    #[test]
    fn test_has_completed_fetches_with_predicate() {
        let buffer = FetchBuffer::new();
        buffer.add(cf("topic-a", 0));
        buffer.add(cf("topic-b", 1));
        assert!(buffer.has_completed_fetches(|cf| cf.partition.topic() == "topic-a"));
        assert!(buffer.has_completed_fetches(|cf| cf.partition.topic() == "topic-b"));
        assert!(!buffer.has_completed_fetches(|cf| cf.partition.topic() == "topic-c"));
    }

    /// KAFKA-15529 in the Rust ownership model: while the collector holds the
    /// unconsumed next-in-line fetch, its partition still reads as buffered, so
    /// the background task does not fetch it again at the old position. Once
    /// the fetch is put back drained, the partition is no longer buffered.
    #[test]
    fn test_checked_out_next_in_line_fetch_stays_buffered() {
        let buffer = FetchBuffer::new();
        let partition = TopicPartition::new("topic", 0);
        buffer.set_next_in_line_fetch(Some(CompletedFetch::new(partition.clone(), PartitionData::new())));

        let mut fetch = buffer.take_next_in_line_fetch().expect("next in line");
        assert_eq!(HashSet::from([partition.clone()]), buffer.buffered_partitions());

        fetch.drain();
        buffer.set_next_in_line_fetch(Some(fetch));
        assert!(buffer.buffered_partitions().is_empty());

        // A consumed fetch taken out does not count.
        let _consumed = buffer.take_next_in_line_fetch().expect("next in line");
        assert!(buffer.buffered_partitions().is_empty());
        buffer.set_next_in_line_fetch(None);

        // `retainAll` forgets a checked-out partition it does not retain.
        buffer.set_next_in_line_fetch(Some(CompletedFetch::new(partition.clone(), PartitionData::new())));
        let _fetch = buffer.take_next_in_line_fetch().expect("next in line");
        buffer.retain_all(&HashSet::new());
        assert!(buffer.buffered_partitions().is_empty());
    }

    /// Critic 100 L1: `poll_checked_out` keeps the head's partition buffered
    /// until the fetch is handed back (`set_next_in_line_fetch`, `push_front`)
    /// or given up (`clear_checked_out_next_in_line`).
    #[test]
    fn test_poll_checked_out_keeps_the_head_buffered() {
        let buffer = FetchBuffer::new();
        let partition = TopicPartition::new("topic", 0);
        let all = HashSet::from([partition.clone()]);

        buffer.add(CompletedFetch::new(partition.clone(), PartitionData::new()));
        let fetch = buffer.poll_checked_out().expect("head");
        assert_eq!(all, buffer.buffered_partitions());
        buffer.push_front(fetch);
        assert_eq!(all, buffer.buffered_partitions());
        // `push_front` cleared the marker: once the queued fetch is removed
        // with a plain `poll()`, nothing is buffered.
        let fetch = buffer.poll().expect("head");
        assert!(buffer.buffered_partitions().is_empty());
        buffer.add(fetch);

        let fetch = buffer.poll_checked_out().expect("head");
        buffer.set_next_in_line_fetch(Some(fetch));
        assert_eq!(all, buffer.buffered_partitions());
        buffer.set_next_in_line_fetch(None);
        assert!(buffer.buffered_partitions().is_empty());

        buffer.add(CompletedFetch::new(partition, PartitionData::new()));
        let _discarded = buffer.poll_checked_out().expect("head");
        assert_eq!(all, buffer.buffered_partitions());
        buffer.clear_checked_out_next_in_line();
        assert!(buffer.buffered_partitions().is_empty());
    }
}
