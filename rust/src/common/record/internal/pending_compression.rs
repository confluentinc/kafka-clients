// Copyright 2026 Confluent Inc.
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

//! The compression of one record batch, on the CPU pool or on the caller of `close()`.
//!
//! Rust-only, with no Java counterpart (DoD #7). Java's `MemoryRecordsBuilder` writes each record
//! through the codec's output stream as it is appended and finishes that stream in
//! `closeForRecordAppends`. The Rust builder stages the uncompressed records instead and, when
//! the batch is closed for appends, hands them to a [`PendingCompression`] together with the
//! batch's own buffer, which compresses them on the process-wide pool
//! (`common::utils::internals::cpu_pool`) straight into that buffer, after the batch header's
//! slot, as Java's codec stream writes into the batch's buffer. The builder takes the buffer back
//! when it writes the batch header in `close()`, or when the batch is aborted or deallocated.
//!
//! The producer creates the compression without starting it ([`PendingCompression::new_staged`])
//! and, for gzip and zstd (`cpu_pool::compresses`), starts several at once in one pool job
//! ([`PendingCompression::start_group`]), one after the other, since one job per small batch costs
//! more than compressing it. One it never starts, which includes every snappy and lz4 batch, is
//! compressed by `close()` on the caller: the Sender task, as it drains the batch.
//!
//! The Sender never waits for a compression: it leaves a node whose batches are still compressing
//! out of its drain, registering them with one [`CompressionWakeLatch`] for the node through
//! [`PendingCompression::is_done_or_wake`], so the job that finishes the node's last one wakes the
//! Sender's poll once and the next pass drains the node.
//! The asynchronous `PendingCompression::wait` serves the tests; the synchronous
//! [`PendingCompression::take`] and [`PendingCompression::cancel`] serve every other path (a split,
//! an expiry or abort, the tests): when no pool thread has started on the records, `take`
//! compresses them on the caller and `cancel` drops them uncompressed; when one has, both wait
//! for it, which takes at most the compression of this one batch.
//!
//! The mutexes are leaf locks: nothing outside this type is locked while one is held, the
//! wake-up's lock is only taken under the state's or alone, and the compression itself runs
//! outside both.

use std::any::Any;
use std::io::{self, Write};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use bytes::{BufMut, BytesMut};
use log::error;
use tokio::sync::Notify;

use crate::common::compress::Compression;
use crate::common::record::internal::StagingCharge;
use crate::common::utils::internals::cpu_pool;

/// The result of compressing a batch: the batch's buffer holding the header slot and the
/// compressed records, or the codec's error, or the payload of a panic, which
/// [`PendingCompression::take`] resumes on its caller.
type Outcome = Result<io::Result<BytesMut>, Box<dyn Any + Send + 'static>>;

/// Where the compression of the batch is.
enum State {
    /// Not started: the batch's buffer and its uncompressed records.
    Input {
        buffer: BytesMut,
        records: Vec<u8>,
        charge: Option<StagingCharge>,
    },
    /// A thread is compressing the records.
    Running,
    /// Compressed, not yet taken.
    Done(Outcome),
    /// The outcome has been taken by [`PendingCompression::take`] or given up on.
    Taken,
}

/// One wake-up of the Sender for the pending head compressions of one node in one pass of
/// `RecordAccumulator::prepare_drain`: the last of them to finish, or to be given up on, pokes the
/// Sender's `Notify` once, since the node is drainable only when all of them have.
///
/// Rust-only, with no Java counterpart (DoD #7): Java compresses inside the drain, so its I/O
/// thread has nothing to be woken for.
///
/// `remaining` counts one hold for the pass registering the node's compressions plus one per
/// registered compression not finished. It reaches zero, and the Sender is poked, only once the
/// pass has released its hold ([`release`](Self::release)) and every compression has finished or
/// been given up on. So a compression that finishes while the pass is still registering the
/// others cannot wake the Sender early, and when all of them finish before the pass ends, the
/// pass's own release pokes the `Notify`, whose `notify_one` stores a permit, so the Sender's
/// next poll returns at once. A compression a later pass registers with a newer latch leaves this
/// one without a wake-up (see [`PendingCompression::is_done_or_wake`]), so this latch can reach
/// zero silently, but never stays short of a member the newer latch counts.
pub(crate) struct CompressionWakeLatch {
    remaining: AtomicUsize,
    notify: Arc<Notify>,
}

impl CompressionWakeLatch {
    /// A latch poking `notify`, held by the pass that creates it until it calls
    /// [`release`](Self::release).
    pub(crate) fn new(notify: &Arc<Notify>) -> Arc<Self> {
        Arc::new(Self { remaining: AtomicUsize::new(1), notify: Arc::clone(notify) })
    }

    /// Releases one hold, the pass's or a finished compression's, poking the `Notify` when it was
    /// the last.
    pub(crate) fn release(&self) {
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.notify.notify_one();
        }
    }
}

/// The compression of one record batch, shared by the builder that staged its records, the pool
/// job that compresses them and the Sender that waits for them. See the module documentation.
pub(crate) struct PendingCompression {
    state: Mutex<State>,
    /// Wakes the synchronous [`take`](Self::take) and [`cancel`](Self::cancel) waiting for a
    /// running compression.
    finished: Condvar,
    /// Wakes the asynchronous `wait` of the tests.
    notify: Notify,
    /// The latch of the node this compression is a pending head of, registered by
    /// [`is_done_or_wake`](Self::is_done_or_wake) and released once when the compression finishes
    /// or is given up on. Taken under the state's lock or alone.
    waker: Mutex<Option<Arc<CompressionWakeLatch>>>,
    compression: Compression,
    magic: i8,
    /// Where the compressed records start in the buffer: the end of the batch header's slot.
    header_end: usize,
    /// Test seam: runs on the compressing thread before it compresses, to hold a compression
    /// while it is running or to make it panic. It only delays or replaces the real job.
    #[cfg(test)]
    before_compress: Option<Arc<dyn Fn() + Send + Sync>>,
}

#[cfg(test)]
thread_local! {
    /// The number of [`PendingCompression::take`] calls on this thread that found the
    /// compression not finished, so compressed the records or waited for them.
    static INLINE_TAKES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };

    /// A hook the next compression created on this thread by [`PendingCompression::start`] or
    /// [`PendingCompression::new_staged`] installs as its `before_compress`, so a test outside
    /// this module can hold a compression the builder creates. Taken by that one compression.
    static NEXT_START_HOOK: std::cell::RefCell<Option<Arc<dyn Fn() + Send + Sync>>> =
        const { std::cell::RefCell::new(None) };

    /// The number of compressions in each pool job [`PendingCompression::start_group`] submitted
    /// on this thread, in submission order.
    static STARTED_GROUPS: std::cell::RefCell<Vec<usize>> = const { std::cell::RefCell::new(Vec::new()) };

    /// The compressions in each pool job [`PendingCompression::start_group`] submitted on this
    /// thread, by address, in submission order and in the order the job compresses them.
    static STARTED_GROUP_MEMBERS: std::cell::RefCell<Vec<Vec<usize>>> = const { std::cell::RefCell::new(Vec::new()) };
}

impl PendingCompression {
    /// The compression of `records`, the uncompressed records of a batch of version `magic`,
    /// with `compression`, into `buffer` from `header_end` on, not started yet.
    fn new(
        buffer: BytesMut,
        records: Vec<u8>,
        charge: Option<StagingCharge>,
        compression: Compression,
        magic: i8,
        header_end: usize,
    ) -> Self {
        Self {
            state: Mutex::new(State::Input { buffer, records, charge }),
            finished: Condvar::new(),
            notify: Notify::new(),
            waker: Mutex::new(None),
            compression,
            magic,
            header_end,
            #[cfg(test)]
            before_compress: None,
        }
    }

    /// Starts compressing `records` on the CPU pool into `buffer`, after its first `header_end`
    /// bytes, and returns the handle to the result.
    pub(crate) fn start(
        buffer: BytesMut,
        records: Vec<u8>,
        charge: Option<StagingCharge>,
        compression: Compression,
        magic: i8,
        header_end: usize,
    ) -> Arc<Self> {
        let pending = Self::new_staged(buffer, records, charge, compression, magic, header_end);
        Self::start_group(vec![Arc::clone(&pending)]);
        pending
    }

    /// The compression of `records` into `buffer`, after its first `header_end` bytes, not
    /// started: [`start_group`](Self::start_group) starts it on the CPU pool, or
    /// [`take`](Self::take) compresses it on its caller.
    pub(crate) fn new_staged(
        buffer: BytesMut,
        records: Vec<u8>,
        charge: Option<StagingCharge>,
        compression: Compression,
        magic: i8,
        header_end: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            #[cfg(test)]
            before_compress: NEXT_START_HOOK.with(|hook| hook.borrow_mut().take()),
            ..Self::new(buffer, records, charge, compression, magic, header_end)
        })
    }

    /// Starts the compressions of `group` in one CPU pool job, which compresses them one after
    /// the other, each into its own batch's buffer with its own outcome: a compression that fails
    /// or panics stores its error or panic and the job goes on with the next one. A compression
    /// another thread has already claimed (taken, cancelled, abandoned or started) is skipped.
    pub(crate) fn start_group(group: Vec<Arc<Self>>) {
        #[cfg(test)]
        STARTED_GROUPS.with(|groups| groups.borrow_mut().push(group.len()));
        #[cfg(test)]
        STARTED_GROUP_MEMBERS.with(|groups| {
            groups
                .borrow_mut()
                .push(group.iter().map(|pending| Arc::as_ptr(pending) as usize).collect());
        });
        cpu_pool::spawn(move || {
            for pending in &group {
                pending.run();
            }
        });
    }

    /// The size of the staged records while no thread has started compressing them, `None`
    /// once one has or they have been given up on.
    pub(crate) fn staged_size(&self) -> Option<usize> {
        match &*self.lock() {
            State::Input { records, .. } => Some(records.len()),
            _ => None,
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // No code panics while holding the lock, so a poisoned lock still holds a valid state.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The pool job: compresses the records unless [`take`](Self::take) or
    /// [`cancel`](Self::cancel) has already claimed them.
    fn run(&self) {
        if let Some((buffer, records, charge)) = self.claim() {
            self.finish(self.compress(buffer, records, charge));
        }
    }

    /// Moves `Input` to `Running` and returns the buffer and the records, or `None` when another
    /// thread has claimed them.
    fn claim(&self) -> Option<(BytesMut, Vec<u8>, Option<StagingCharge>)> {
        let mut state = self.lock();
        match std::mem::replace(&mut *state, State::Running) {
            State::Input { buffer, records, charge } => Some((buffer, records, charge)),
            other => {
                *state = other;
                None
            },
        }
    }

    /// Compresses `records` in one write into `buffer` after the header slot, outside the lock,
    /// catching a panic. The staged records are freed as soon as they are compressed.
    fn compress(&self, mut buffer: BytesMut, records: Vec<u8>, charge: Option<StagingCharge>) -> Outcome {
        catch_unwind(AssertUnwindSafe(move || {
            // Released with the staged records, also when the codec fails or panics.
            let _charge = charge;
            #[cfg(test)]
            if let Some(hook) = &self.before_compress {
                hook();
            }
            buffer.truncate(self.header_end);
            let mut writer = self.compression.wrap_for_output(buffer.writer(), self.magic)?;
            writer.write_all(&records)?;
            drop(records);
            Ok(writer.finish()?.into_inner())
        }))
    }

    /// Stores the outcome and wakes every waiter.
    fn finish(&self, outcome: Outcome) {
        *self.lock() = State::Done(outcome);
        self.finished.notify_all();
        self.notify.notify_waiters();
        self.wake_registered();
    }

    /// Releases the latch registered by [`is_done_or_wake`](Self::is_done_or_wake), once: this
    /// compression counts as finished for it. Called after the state has moved to `Done` or
    /// `Taken`, with no lock held.
    fn wake_registered(&self) {
        let latch = self.waker.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(latch) = latch {
            latch.release();
        }
    }

    /// Whether the compression has finished (successfully or not), or been given up on; when it
    /// has not, registers it with `latch`, its node's latch for this pass, which counts it until
    /// it finishes or is given up on.
    ///
    /// No finish is missed: the latch is counted and stored under the state's lock, after seeing
    /// the state not finished, and the finishing thread takes it after moving the state on under
    /// the same lock, so it finds it and releases it. A latch an earlier pass registered is
    /// replaced and released without a wake-up: the compression now counts for `latch`, and the
    /// earlier pass's node is covered by this pass.
    pub(crate) fn is_done_or_wake(&self, latch: &Arc<CompressionWakeLatch>) -> bool {
        let state = self.lock();
        if matches!(*state, State::Done(_) | State::Taken) {
            return true;
        }
        let mut registered = self.waker.lock().unwrap_or_else(PoisonError::into_inner);
        if registered.as_ref().is_some_and(|old| Arc::ptr_eq(old, latch)) {
            return false;
        }
        latch.remaining.fetch_add(1, Ordering::Relaxed);
        if let Some(old) = registered.replace(Arc::clone(latch)) {
            old.remaining.fetch_sub(1, Ordering::AcqRel);
        }
        false
    }

    /// Compresses `records` into `buffer` on the calling thread, for a batch closed before its
    /// records were handed to the pool, and returns the buffer.
    ///
    /// # Errors
    ///
    /// The codec's error.
    pub(crate) fn compress_inline(
        buffer: BytesMut,
        records: Vec<u8>,
        charge: Option<StagingCharge>,
        compression: Compression,
        magic: i8,
        header_end: usize,
    ) -> io::Result<BytesMut> {
        Self::new(buffer, records, charge, compression, magic, header_end).take()
    }

    /// Gives up on the result and returns the batch's buffer, for a batch that is aborted or
    /// deallocated: records no thread has started on are dropped without being compressed;
    /// a running compression is waited for, which takes at most the compression of this batch,
    /// and its output discarded. `None` when the buffer is lost: the compression failed or
    /// panicked (the panic is logged, not resumed: the records are being discarded), or the
    /// result was already taken.
    pub(crate) fn cancel(&self) -> Option<BytesMut> {
        let mut state = self.lock();
        loop {
            match std::mem::replace(&mut *state, State::Taken) {
                State::Input { buffer, records, charge } => {
                    // The lock is a leaf lock: give the charge back after releasing it.
                    drop(state);
                    drop(records);
                    drop(charge);
                    self.notify.notify_waiters();
                    self.wake_registered();
                    return Some(buffer);
                },
                State::Running => {
                    *state = State::Running;
                    state = self.finished.wait(state).unwrap_or_else(PoisonError::into_inner);
                },
                State::Done(Ok(Ok(buffer))) => return Some(buffer),
                State::Done(Ok(Err(_))) | State::Taken => return None,
                State::Done(Err(_)) => {
                    error!("The compression of a discarded record batch panicked");
                    return None;
                },
            }
        }
    }

    /// Gives up on the result without waiting, for a builder being dropped: records no thread
    /// has started on are dropped uncompressed, and a running compression finishes for nobody.
    pub(crate) fn abandon(&self) {
        let mut state = self.lock();
        if let State::Input { .. } = *state {
            let input = std::mem::replace(&mut *state, State::Taken);
            // The lock is a leaf lock: give the charge back after releasing it.
            drop(state);
            drop(input);
            self.notify.notify_waiters();
            self.wake_registered();
        }
    }

    /// Whether the compression has finished (successfully or not), or been given up on.
    pub(crate) fn is_done(&self) -> bool {
        matches!(*self.lock(), State::Done(_) | State::Taken)
    }

    /// The size of the compressed records, once they have been compressed successfully.
    pub(crate) fn compressed_size(&self) -> Option<usize> {
        match &*self.lock() {
            State::Done(Ok(Ok(buffer))) => Some(buffer.len() - self.header_end),
            _ => None,
        }
    }

    /// Waits, without blocking the thread, until the compression has finished.
    #[cfg(test)]
    pub(crate) async fn wait(&self) {
        loop {
            // Registered before the state is checked, so a `finish` between the check and the
            // await is not missed (`notify_waiters` stores no permit).
            let mut notified = std::pin::pin!(self.notify.notified());
            notified.as_mut().enable();
            if self.is_done() {
                return;
            }
            notified.await;
        }
    }

    /// Takes the batch's buffer with the compressed records after the header slot, blocking the
    /// thread until they are ready: when no thread has started on them, they are compressed
    /// here; when one has, this waits for it, which takes at most the compression of this one
    /// batch.
    ///
    /// # Errors
    ///
    /// The codec's error, or an `Other` error when the result has already been taken.
    ///
    /// # Panics
    ///
    /// Resumes the panic of the thread that compressed the records.
    pub(crate) fn take(&self) -> io::Result<BytesMut> {
        let mut state = self.lock();
        #[cfg(test)]
        if matches!(*state, State::Input { .. } | State::Running) {
            INLINE_TAKES.with(|takes| takes.set(takes.get() + 1));
        }
        loop {
            match std::mem::replace(&mut *state, State::Taken) {
                State::Input { buffer, records, charge } => {
                    *state = State::Running;
                    drop(state);
                    self.finish(self.compress(buffer, records, charge));
                    state = self.lock();
                },
                State::Running => {
                    *state = State::Running;
                    state = self.finished.wait(state).unwrap_or_else(PoisonError::into_inner);
                },
                State::Done(Ok(result)) => return result,
                State::Done(Err(payload)) => {
                    drop(state);
                    resume_unwind(payload);
                },
                State::Taken => return Err(io::Error::other("The compressed records have already been taken")),
            }
        }
    }

    /// The number of [`take`](Self::take) calls on this thread that did not find the compression
    /// finished.
    #[cfg(test)]
    pub(crate) fn inline_takes_on_this_thread() -> usize {
        INLINE_TAKES.with(std::cell::Cell::get)
    }

    /// Installs `hook` to run on the compressing thread before the next compression created on
    /// this thread compresses, so a test can hold it while it runs or make it panic.
    #[cfg(test)]
    pub(crate) fn hold_next_start_on_this_thread(hook: Arc<dyn Fn() + Send + Sync>) {
        NEXT_START_HOOK.with(|next| *next.borrow_mut() = Some(hook));
    }

    /// Takes the sizes of the pool jobs [`start_group`](Self::start_group) submitted on this
    /// thread since the last call: the number of compressions in each, in submission order.
    #[cfg(test)]
    pub(crate) fn take_started_groups_on_this_thread() -> Vec<usize> {
        STARTED_GROUP_MEMBERS.with(|groups| groups.borrow_mut().clear());
        STARTED_GROUPS.with(|groups| std::mem::take(&mut *groups.borrow_mut()))
    }

    /// Takes the compressions, by address, of each pool job [`start_group`](Self::start_group)
    /// submitted on this thread since the last call or the last
    /// [`take_started_groups_on_this_thread`](Self::take_started_groups_on_this_thread), in
    /// submission order and in the order each job compresses them.
    #[cfg(test)]
    pub(crate) fn take_started_group_members_on_this_thread() -> Vec<Vec<usize>> {
        STARTED_GROUPS.with(|groups| groups.borrow_mut().clear());
        STARTED_GROUP_MEMBERS.with(|groups| std::mem::take(&mut *groups.borrow_mut()))
    }
}

#[cfg(all(test, feature = "gzip"))]
mod tests {
    use std::io::Read;
    use std::sync::Mutex;
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    /// The size of the header slot the tests leave in front of the compressed records.
    const HEADER: usize = 61;

    fn input() -> Vec<u8> {
        (0..64 * 1024).map(|i| (i % 251) as u8).collect()
    }

    fn compression() -> Compression {
        Compression::gzip().build()
    }

    /// A batch buffer as the builder hands it over: the header slot, filled with a marker the
    /// compression must leave alone, and room for the compressed records.
    fn batch_buffer() -> BytesMut {
        let mut buffer = BytesMut::with_capacity(128 * 1024);
        buffer.resize(HEADER, 0xAB);
        buffer
    }

    fn pending(input: Vec<u8>) -> PendingCompression {
        PendingCompression::new(batch_buffer(), input, None, compression(), 2, HEADER)
    }

    /// A staging budget counting the bytes it has handed out.
    #[derive(Default)]
    struct CountingBudget(Mutex<usize>);

    impl crate::common::record::internal::StagingBudget for CountingBudget {
        fn try_reserve_staging(&self, bytes: usize) -> bool {
            *self.0.lock().unwrap() += bytes;
            true
        }

        fn release_staging(&self, bytes: usize) {
            *self.0.lock().unwrap() -= bytes;
        }
    }

    /// A charge of one step from a fresh budget, and that budget.
    fn charge() -> (Arc<CountingBudget>, Option<StagingCharge>) {
        let budget = Arc::new(CountingBudget::default());
        let mut charge = StagingCharge::new(
            Arc::clone(&budget) as Arc<dyn crate::common::record::internal::StagingBudget>,
            1024,
        );
        assert!(charge.cover(1));
        assert_eq!(1024, *budget.0.lock().unwrap());
        (budget, Some(charge))
    }

    /// The staged records' charge is given back once they are compressed or dropped, on every
    /// path: the pool, the steal path, a cancel, an abandon and a panicking job.
    #[test]
    fn test_the_charge_is_released_on_every_path() {
        let outstanding = |budget: &CountingBudget| *budget.0.lock().unwrap();

        let (budget, staged) = charge();
        let pooled = PendingCompression::start(batch_buffer(), input(), staged, compression(), 2, HEADER);
        assert_compressed_batch(&pooled.take().unwrap());
        assert_eq!(0, outstanding(&budget), "pool");

        let (budget, staged) = charge();
        let stolen = PendingCompression::new(batch_buffer(), input(), staged, compression(), 2, HEADER);
        assert_compressed_batch(&stolen.take().unwrap());
        assert_eq!(0, outstanding(&budget), "steal");

        let (budget, staged) = charge();
        let cancelled = PendingCompression::new(batch_buffer(), input(), staged, compression(), 2, HEADER);
        assert!(cancelled.cancel().is_some());
        assert_eq!(0, outstanding(&budget), "cancel");

        let (budget, staged) = charge();
        let abandoned = PendingCompression::new(batch_buffer(), input(), staged, compression(), 2, HEADER);
        abandoned.abandon();
        assert_eq!(0, outstanding(&budget), "abandon");

        let (budget, staged) = charge();
        PendingCompression::hold_next_start_on_this_thread(Arc::new(|| panic!("compression panicked")));
        let panicked = PendingCompression::start(batch_buffer(), input(), staged, compression(), 2, HEADER);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !panicked.is_done() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(panicked.cancel().is_none(), "the job panicked");
        assert_eq!(0, outstanding(&budget), "panic");
    }

    fn decompress(compressed: &[u8]) -> Vec<u8> {
        let mut reader = compression().wrap_for_input(compressed, 2).unwrap();
        let mut out = Vec::new();
        reader.read_to_end(&mut out).unwrap();
        out
    }

    /// The bytes one write of `input` through a fresh encoder gives.
    fn compressed_inline(input: &[u8]) -> Vec<u8> {
        let mut writer = compression().wrap_for_output(Vec::new(), 2).unwrap();
        writer.write_all(input).unwrap();
        writer.finish().unwrap()
    }

    /// The header slot is untouched and the compressed records follow it.
    fn assert_compressed_batch(buffer: &BytesMut) {
        assert_eq!(&buffer[..HEADER], &[0xAB; HEADER][..]);
        assert_eq!(&buffer[HEADER..], &compressed_inline(&input())[..]);
        assert_eq!(decompress(&buffer[HEADER..]), input());
    }

    /// The pool compresses into the batch's own buffer: the same allocation comes back, with no
    /// separate output buffer.
    #[tokio::test]
    async fn test_pool_path() {
        let buffer = batch_buffer();
        let allocation = buffer.as_ptr();
        let before = PendingCompression::inline_takes_on_this_thread();
        let pending = PendingCompression::start(buffer, input(), None, compression(), 2, HEADER);
        pending.wait().await;
        assert!(pending.is_done());
        let size = pending.compressed_size().expect("compressed");
        let compressed = pending.take().unwrap();
        assert_eq!(compressed.len(), HEADER + size);
        assert_eq!(compressed.as_ptr(), allocation, "compressed into the batch's buffer");
        assert_compressed_batch(&compressed);
        assert_eq!(PendingCompression::inline_takes_on_this_thread(), before);
    }

    #[test]
    fn test_steal_path() {
        // Not spawned: `take` finds the records unclaimed and compresses them itself, into the
        // batch's buffer.
        let pending = Arc::new(pending(input()));
        assert!(!pending.is_done());
        assert_eq!(pending.compressed_size(), None);
        let before = PendingCompression::inline_takes_on_this_thread();
        let compressed = pending.take().unwrap();
        assert_eq!(PendingCompression::inline_takes_on_this_thread(), before + 1);
        assert_compressed_batch(&compressed);
        // The pool job that runs later finds nothing to do.
        pending.run();
        assert!(pending.is_done());
        let err = pending.take().unwrap_err();
        assert_eq!(err.to_string(), "The compressed records have already been taken");
        assert!(pending.cancel().is_none());
    }

    /// `compress_inline` gives the same batch as the pool.
    #[test]
    fn test_compress_inline() {
        let compressed =
            PendingCompression::compress_inline(batch_buffer(), input(), None, compression(), 2, HEADER).unwrap();
        assert_compressed_batch(&compressed);
    }

    /// Cancelled before any thread started on it: the buffer comes back as it was handed over,
    /// and the records are never compressed.
    #[test]
    fn test_cancel_returns_the_buffer_uncompressed() {
        let mut pending = pending(input());
        pending.before_compress = Some(Arc::new(|| panic!("a cancelled compression never runs")));
        let pending = Arc::new(pending);
        let buffer = pending.cancel().expect("the buffer comes back");
        assert_eq!(&buffer[..], &[0xAB; HEADER][..]);
        assert!(pending.is_done());
        // The pool job that runs later finds nothing to compress.
        pending.run();
        assert_eq!(pending.compressed_size(), None);
        assert!(pending.cancel().is_none(), "the buffer comes back once");
    }

    /// Abandoned before any thread started on it: nothing is compressed, and `wait` returns.
    #[tokio::test]
    async fn test_abandon_drops_the_records_uncompressed() {
        let mut pending = pending(input());
        pending.before_compress = Some(Arc::new(|| panic!("an abandoned compression never runs")));
        let pending = Arc::new(pending);
        pending.abandon();
        pending.run();
        tokio::time::timeout(Duration::from_secs(1), pending.wait())
            .await
            .expect("done");
        assert_eq!(pending.compressed_size(), None);
    }

    /// Whether `notify` holds a permit: a poke nobody has consumed yet. Consumes it.
    async fn poked(notify: &Notify) -> bool {
        tokio::time::timeout(Duration::from_millis(50), notify.notified()).await.is_ok()
    }

    /// A latch whose two compressions are running pokes once, after the second finishes, not
    /// after the first; a compression already finished is not registered, the call answering that
    /// it is done.
    #[tokio::test]
    async fn test_a_latch_pokes_once_after_its_last_compression_finishes() {
        let wake = Arc::new(Notify::new());
        let (first, first_started, release_first) = held_compression();
        let (second, second_started, release_second) = held_compression();
        first_started.recv_timeout(Duration::from_secs(10)).expect("job started");
        second_started.recv_timeout(Duration::from_secs(10)).expect("job started");
        let latch = CompressionWakeLatch::new(&wake);
        assert!(!first.is_done_or_wake(&latch), "running");
        assert!(!second.is_done_or_wake(&latch), "running");
        assert!(!second.is_done_or_wake(&latch), "registering twice counts once");
        latch.release();
        assert!(!poked(&wake).await, "both running");

        release_first.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), first.wait()).await.expect("done");
        assert!(!poked(&wake).await, "not after the first");
        release_second.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), second.wait())
            .await
            .expect("done");
        // The permit `notify_one` stores lets a waiter that arrives after the finish return.
        assert!(poked(&wake).await, "after the second");
        assert!(!poked(&wake).await, "once");
        let later = CompressionWakeLatch::new(&wake);
        assert!(first.is_done_or_wake(&later), "finished");
        later.release();
        assert!(
            poked(&wake).await,
            "a latch with nothing registered pokes at its pass's release"
        );
    }

    /// A compression that finishes while the pass is still registering the others of its node
    /// does not poke: the pass's hold keeps the latch from reaching zero. When all of them have
    /// finished before the pass releases its hold, the release pokes, so the node is picked up at
    /// once.
    #[tokio::test]
    async fn test_a_latch_waits_for_its_pass_to_finish_registering() {
        let wake = Arc::new(Notify::new());
        let (first, first_started, release_first) = held_compression();
        let (second, second_started, release_second) = held_compression();
        first_started.recv_timeout(Duration::from_secs(10)).expect("job started");
        second_started.recv_timeout(Duration::from_secs(10)).expect("job started");

        let latch = CompressionWakeLatch::new(&wake);
        assert!(!first.is_done_or_wake(&latch));
        release_first.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), first.wait()).await.expect("done");
        assert!(!poked(&wake).await, "the pass is still registering");
        assert!(!second.is_done_or_wake(&latch));
        latch.release();
        assert!(!poked(&wake).await, "the second is running");
        release_second.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), second.wait())
            .await
            .expect("done");
        assert!(poked(&wake).await);

        // All finished before the pass ends: its release pokes.
        let (third, third_started, release_third) = held_compression();
        third_started.recv_timeout(Duration::from_secs(10)).expect("job started");
        let latch = CompressionWakeLatch::new(&wake);
        assert!(!third.is_done_or_wake(&latch));
        release_third.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), third.wait()).await.expect("done");
        assert!(!poked(&wake).await, "the pass holds the latch");
        latch.release();
        assert!(poked(&wake).await, "the pass's release pokes");
    }

    /// A later pass's latch replaces an earlier one's: a compression of both does not leave the
    /// newer one short, which pokes once its members finish, and the earlier one, whose members
    /// moved to the newer one, does not poke.
    #[tokio::test]
    async fn test_a_later_latch_replaces_an_earlier_one() {
        let (earlier_wake, later_wake) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let (first, first_started, release_first) = held_compression();
        let (second, second_started, release_second) = held_compression();
        first_started.recv_timeout(Duration::from_secs(10)).expect("job started");
        second_started.recv_timeout(Duration::from_secs(10)).expect("job started");
        let earlier = CompressionWakeLatch::new(&earlier_wake);
        assert!(!first.is_done_or_wake(&earlier));
        assert!(!second.is_done_or_wake(&earlier));
        earlier.release();
        let later = CompressionWakeLatch::new(&later_wake);
        assert!(!first.is_done_or_wake(&later));
        assert!(!second.is_done_or_wake(&later));
        later.release();

        release_first.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), first.wait()).await.expect("done");
        assert!(!poked(&later_wake).await, "the second is running");
        release_second.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), second.wait())
            .await
            .expect("done");
        assert!(poked(&later_wake).await, "the later latch pokes");
        assert!(!poked(&earlier_wake).await, "the earlier one does not");
    }

    /// Giving up on a compression, cancelled or abandoned, counts as finished for its latch.
    #[tokio::test]
    async fn test_a_cancelled_or_abandoned_compression_counts_as_finished() {
        let wake = Arc::new(Notify::new());
        let (running, started, release) = held_compression();
        started.recv_timeout(Duration::from_secs(10)).expect("job started");
        let (cancelled, abandoned) = (Arc::new(pending_staged()), Arc::new(pending_staged()));
        let latch = CompressionWakeLatch::new(&wake);
        for compression in [&running, &cancelled, &abandoned] {
            assert!(!compression.is_done_or_wake(&latch));
        }
        latch.release();
        assert!(cancelled.cancel().is_some());
        abandoned.abandon();
        assert!(!poked(&wake).await, "one running");
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), running.wait())
            .await
            .expect("done");
        assert!(poked(&wake).await);

        let latch = CompressionWakeLatch::new(&wake);
        let given_up = Arc::new(pending_staged());
        assert!(!given_up.is_done_or_wake(&latch));
        latch.release();
        assert!(!poked(&wake).await);
        assert!(given_up.cancel().is_some());
        assert!(poked(&wake).await, "the cancel of the last member pokes");
    }

    /// A compression not started.
    fn pending_staged() -> PendingCompression {
        pending(input())
    }

    /// A pending compression whose job blocks until `release` receives, after signalling
    /// `started`.
    fn held_compression() -> (Arc<PendingCompression>, mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (started_tx, started_rx) = mpsc::sync_channel(1);
        let (release_tx, release_rx) = mpsc::sync_channel::<()>(1);
        let release_rx = Mutex::new(release_rx);
        PendingCompression::hold_next_start_on_this_thread(Arc::new(move || {
            started_tx.send(()).unwrap();
            release_rx.lock().unwrap().recv().unwrap();
        }));
        let pending = PendingCompression::start(batch_buffer(), input(), None, compression(), 2, HEADER);
        (pending, started_rx, release_tx)
    }

    #[test]
    fn test_take_waits_while_running() {
        let (pending, started, release) = held_compression();
        started.recv_timeout(Duration::from_secs(10)).expect("job started");
        assert!(!pending.is_done());
        let taker = {
            let pending = Arc::clone(&pending);
            std::thread::spawn(move || pending.take())
        };
        // `take` cannot finish while the job is held.
        std::thread::sleep(Duration::from_millis(50));
        assert!(!taker.is_finished());
        release.send(()).unwrap();
        assert_compressed_batch(&taker.join().unwrap().unwrap());
    }

    /// Cancelled while a pool thread compresses: `cancel` waits for it and gets the buffer back.
    #[test]
    fn test_cancel_waits_while_running() {
        let (pending, started, release) = held_compression();
        started.recv_timeout(Duration::from_secs(10)).expect("job started");
        let canceller = {
            let pending = Arc::clone(&pending);
            std::thread::spawn(move || pending.cancel())
        };
        std::thread::sleep(Duration::from_millis(50));
        assert!(!canceller.is_finished());
        release.send(()).unwrap();
        let buffer = canceller.join().unwrap().expect("the buffer comes back");
        assert_eq!(&buffer[..HEADER], &[0xAB; HEADER][..]);
        assert!(pending.take().is_err(), "given up on");
    }

    #[tokio::test]
    async fn test_wait_while_running_and_after_done() {
        let (pending, started, release) = held_compression();
        started.recv_timeout(Duration::from_secs(10)).expect("job started");
        let waiter = tokio::spawn({
            let pending = Arc::clone(&pending);
            async move { pending.wait().await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiter.is_finished());
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), waiter)
            .await
            .expect("wait returns once done")
            .unwrap();
        // A second wait, after `Done`, returns at once.
        tokio::time::timeout(Duration::from_secs(1), pending.wait())
            .await
            .expect("wait after done");
        let before = PendingCompression::inline_takes_on_this_thread();
        assert_compressed_batch(&pending.take().unwrap());
        assert_eq!(PendingCompression::inline_takes_on_this_thread(), before);
        // And after the result has been taken.
        tokio::time::timeout(Duration::from_secs(1), pending.wait())
            .await
            .expect("wait after take");
    }

    /// A panic in the pool job resurfaces in `take`, on the task that consumes the result.
    #[tokio::test]
    async fn test_a_panic_in_the_job_resurfaces_in_take() {
        PendingCompression::hold_next_start_on_this_thread(Arc::new(|| panic!("compression panicked")));
        let pending = PendingCompression::start(batch_buffer(), input(), None, compression(), 2, HEADER);
        tokio::time::timeout(Duration::from_secs(10), pending.wait())
            .await
            .expect("a panicked job finishes");
        assert!(pending.is_done());
        assert_eq!(pending.compressed_size(), None);
        let payload = catch_unwind(AssertUnwindSafe(|| pending.take())).expect_err("the panic resurfaces");
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"compression panicked"));
    }

    /// One job compresses a group one compression after the other, each into its own buffer
    /// with its own outcome: a compression that panics stores its panic and the job goes on, and
    /// one already taken by its batch is skipped.
    #[tokio::test]
    async fn test_a_group_job_gives_each_compression_its_own_outcome() {
        let fine = Arc::new(pending(input()));
        let mut panicking = pending(input());
        panicking.before_compress = Some(Arc::new(|| panic!("compression panicked")));
        let panicking = Arc::new(panicking);
        let stolen = Arc::new(pending(input()));
        let last = Arc::new(pending(input()));
        assert_compressed_batch(&stolen.take().unwrap());

        PendingCompression::take_started_groups_on_this_thread();
        PendingCompression::start_group(vec![
            Arc::clone(&fine),
            Arc::clone(&panicking),
            Arc::clone(&stolen),
            Arc::clone(&last),
        ]);
        assert_eq!(vec![4], PendingCompression::take_started_groups_on_this_thread());
        for compression in [&fine, &panicking, &stolen, &last] {
            tokio::time::timeout(Duration::from_secs(10), compression.wait())
                .await
                .expect("every compression of the group finishes");
        }
        let before = PendingCompression::inline_takes_on_this_thread();
        assert_compressed_batch(&fine.take().unwrap());
        assert_compressed_batch(&last.take().unwrap());
        assert_eq!(
            before,
            PendingCompression::inline_takes_on_this_thread(),
            "compressed by the job"
        );
        let payload = catch_unwind(AssertUnwindSafe(|| panicking.take())).expect_err("its own panic");
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"compression panicked"));
        assert!(stolen.take().is_err(), "taken once, by its batch");
    }

    /// A compression created with `new_staged` is not started: it stays staged until a group
    /// job or `take` claims it.
    #[test]
    fn test_new_staged_does_not_start() {
        let staged = PendingCompression::new_staged(batch_buffer(), input(), None, compression(), 2, HEADER);
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(Some(input().len()), staged.staged_size());
        assert!(!staged.is_done());
        let before = PendingCompression::inline_takes_on_this_thread();
        assert_compressed_batch(&staged.take().unwrap());
        assert_eq!(before + 1, PendingCompression::inline_takes_on_this_thread());
        assert_eq!(None, staged.staged_size());
    }

    /// A panic in a compression that is then cancelled is not resumed: the records are being
    /// discarded. The buffer is lost with the panicked job.
    #[tokio::test]
    async fn test_cancel_after_a_panic_does_not_resume_it() {
        PendingCompression::hold_next_start_on_this_thread(Arc::new(|| panic!("compression panicked")));
        let pending = PendingCompression::start(batch_buffer(), input(), None, compression(), 2, HEADER);
        tokio::time::timeout(Duration::from_secs(10), pending.wait())
            .await
            .expect("a panicked job finishes");
        assert!(pending.cancel().is_none());
    }
}
