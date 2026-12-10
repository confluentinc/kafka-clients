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

//! The process-wide pool of threads the client runs CPU-bound batch work on.
//!
//! Rust-only, with no Java counterpart (DoD #7). The Java client compresses a record batch on
//! the thread that fills it and on its single sender thread; a Java application that needs more
//! cores calls the client from several threads. Here the Sender is a single task too, so with
//! compression on it would compress every batch of every partition one after another on one
//! core. Batches are instead compressed on this pool, sized to
//! [`std::thread::available_parallelism`], while the Sender keeps its single-task design.
//!
//! Only the codecs that are expensive per byte use the pool ([`compresses`], [`decompresses`]):
//! a job's hand-off costs more than snappy or lz4 spend on a batch. The producer stages the
//! records of every compressed batch uncompressed ([`stages`]) and compresses them as one block
//! once the batch is closed for appends: on the pool for gzip and zstd, and on the Sender task,
//! as it drains the batch, for snappy and lz4. The consumer decodes the batches of those codecs as
//! its application reads them.
//!
//! The pool is built on first use and never torn down: idle workers sleep. It is not
//! configurable and has no public API.
//!
//! A job must not panic: [`spawn`] catches a panic and logs it, so that it never reaches
//! `rayon-core`'s default handler, which aborts the process. A job whose result someone waits
//! for catches its own panic and stores it with the result (`PendingCompression`), so the panic
//! resurfaces on the task that consumes it.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::OnceLock;

use log::{error, warn};

use crate::common::record::internal::CompressionType;

/// Whether the producer compresses the staged records of `codec` ([`stages`]) in a pool job, once
/// a batch is closed for appends: only for gzip and zstd. Snappy and lz4 spend less on a batch than
/// the job's hand-off, so their batches get no job: the Sender compresses each one on its own task
/// when it drains it.
pub(crate) fn compresses(codec: CompressionType) -> bool {
    matches!(codec, CompressionType::Gzip | CompressionType::Zstd)
}

/// Whether the producer stages the records of `codec` uncompressed and compresses them as one
/// block once the batch is closed for appends, rather than record by record as they are appended,
/// inside `send()`: every codec but `none`. Where that block is compressed is [`compresses`]'s
/// choice.
pub(crate) fn stages(codec: CompressionType) -> bool {
    codec != CompressionType::None
}

/// Whether the consumer decodes the batches of `codec` ahead of its application on the pool,
/// rather than as the application reads them: only for gzip. The other codecs decompress fast
/// enough that a job's hand-off costs more than it saves.
pub(crate) fn decompresses(codec: CompressionType) -> bool {
    matches!(codec, CompressionType::Gzip)
}

/// The pool, or `None` when its threads could not be started, in which case jobs run on the
/// caller.
static POOL: OnceLock<Option<rayon_core::ThreadPool>> = OnceLock::new();

/// The number of threads the pool starts: the available parallelism, at least one.
fn pool_size() -> usize {
    std::thread::available_parallelism().map_or(1, usize::from)
}

fn pool() -> Option<&'static rayon_core::ThreadPool> {
    POOL.get_or_init(|| {
        let built = rayon_core::ThreadPoolBuilder::new()
            .num_threads(pool_size())
            .thread_name(|index| format!("kafka-cpu-{index}"))
            .panic_handler(|_| error!("A job panicked on the kafka-cpu pool"))
            .build();
        match built {
            Ok(pool) => Some(pool),
            Err(e) => {
                warn!("Could not start the kafka-cpu pool, running its jobs on the caller: {e}");
                None
            },
        }
    })
    .as_ref()
}

#[cfg(test)]
thread_local! {
    /// Test seam: makes [`thread_count`] report the pool unavailable on this thread, as if its
    /// threads could not be started, without stopping the pool.
    static REPORT_UNAVAILABLE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Makes [`thread_count`] report the pool unavailable on this thread, or available again.
#[cfg(test)]
pub(crate) fn report_unavailable_for_test(unavailable: bool) {
    REPORT_UNAVAILABLE.with(|flag| flag.set(unavailable));
}

/// The number of threads the pool runs jobs on, starting it if it has not been: zero when its
/// threads could not be started, in which case [`spawn`] runs jobs on the caller. Work that is
/// only worth doing off the caller's thread, such as decoding a fetch ahead of the application,
/// checks this first.
pub(crate) fn thread_count() -> usize {
    #[cfg(test)]
    if REPORT_UNAVAILABLE.with(std::cell::Cell::get) {
        return 0;
    }
    pool().map_or(0, rayon_core::ThreadPool::current_num_threads)
}

/// Runs `job` on the pool, or on the calling thread when the pool could not be started.
///
/// A panic in `job` is caught and logged; a job whose outcome matters stores it itself.
pub(crate) fn spawn(job: impl FnOnce() + Send + 'static) {
    let guarded = move || {
        if catch_unwind(AssertUnwindSafe(job)).is_err() {
            error!("A job panicked on the kafka-cpu pool");
        }
    };
    match pool() {
        Some(pool) => pool.spawn(guarded),
        None => guarded(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    #[test]
    fn test_only_the_expensive_codecs_use_the_pool() {
        let compressed: Vec<CompressionType> = CompressionType::values()
            .iter()
            .copied()
            .filter(|codec| compresses(*codec))
            .collect();
        assert_eq!(vec![CompressionType::Gzip, CompressionType::Zstd], compressed);
        let staged: Vec<CompressionType> = CompressionType::values()
            .iter()
            .copied()
            .filter(|codec| stages(*codec))
            .collect();
        assert_eq!(
            vec![
                CompressionType::Gzip,
                CompressionType::Snappy,
                CompressionType::Lz4,
                CompressionType::Zstd
            ],
            staged
        );
        let decompressed: Vec<CompressionType> = CompressionType::values()
            .iter()
            .copied()
            .filter(|codec| decompresses(*codec))
            .collect();
        assert_eq!(vec![CompressionType::Gzip], decompressed);
    }

    #[test]
    fn test_jobs_run_on_the_pool() {
        let (tx, rx) = mpsc::channel();
        for i in 0..16 {
            let tx = tx.clone();
            spawn(move || {
                let name = std::thread::current().name().map(str::to_owned);
                tx.send((i, name)).unwrap();
            });
        }
        let mut seen: Vec<i32> = Vec::new();
        for _ in 0..16 {
            let (i, name) = rx.recv_timeout(Duration::from_secs(10)).expect("job ran");
            let name = name.expect("pool threads are named");
            assert!(name.starts_with("kafka-cpu-"), "{name}");
            seen.push(i);
        }
        seen.sort_unstable();
        assert_eq!(seen, (0..16).collect::<Vec<_>>());
    }

    #[test]
    fn test_pool_size_equals_available_parallelism() {
        let pool = pool().expect("the pool starts");
        assert_eq!(pool.current_num_threads(), std::thread::available_parallelism().unwrap().get());
    }

    #[test]
    fn test_thread_count_is_the_pool_size_unless_reported_unavailable() {
        assert_eq!(pool_size(), thread_count());
        report_unavailable_for_test(true);
        assert_eq!(0, thread_count());
        report_unavailable_for_test(false);
        assert_eq!(pool_size(), thread_count());
    }

    #[test]
    fn test_a_panicking_job_does_not_stop_the_pool() {
        spawn(|| panic!("job panics"));
        let (tx, rx) = mpsc::channel();
        // More jobs than threads, so a worker that died would leave one unrun.
        for _ in 0..pool_size() * 2 {
            let tx = tx.clone();
            spawn(move || tx.send(()).unwrap());
        }
        for _ in 0..pool_size() * 2 {
            rx.recv_timeout(Duration::from_secs(10)).expect("job ran after a panic");
        }
    }
}
