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

//! A first poll of an operation outside the runtime.
//!
//! A blocking call of the C FFI runs its operation with `block_on`, inside
//! the runtime's context and the scopes of its cancellation. An operation
//! that waits for nothing, a `send` whose metadata is cached and whose batch
//! has room, needs none of them, and setting them up costs more than a tenth
//! of such a send. So the FFI polls it once with [`poll_once`], outside the
//! runtime, and enters the runtime only when that poll is pending, resuming
//! the same future there.
//!
//! What makes this sound is [`before_wait`]: the operation awaits it right
//! before each wait (a timer, an interrupt point), and under [`poll_once`] it
//! is pending, so the operation stops there, before it needs the runtime.
//! Polled anywhere else it is ready at once. No Java counterpart (DoD #7):
//! a Java thread blocks where it is.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

thread_local! {
    /// Set while [`poll_once`] polls on this thread.
    static OUTSIDE_RUNTIME: Cell<bool> = const { Cell::new(false) };
}

/// Polls `future` once on the calling thread, outside any runtime: a future
/// that reaches a wait behind [`before_wait`] is left pending there, to be
/// resumed inside the runtime. Its waker does nothing, so a pending future
/// must be polled again by the caller.
#[cfg_attr(not(any(feature = "ffi", test)), expect(dead_code))]
pub(crate) fn poll_once<F: Future + ?Sized>(future: Pin<&mut F>) -> Poll<F::Output> {
    /// Restores the flag, also when the poll panics.
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            OUTSIDE_RUNTIME.set(self.0);
        }
    }
    let _restore = Restore(OUTSIDE_RUNTIME.replace(true));
    future.poll(&mut Context::from_waker(Waker::noop()))
}

/// Runs `body`, which drives an operation inside the runtime, with the
/// [`poll_once`] mark of this thread cleared: a blocking call made from inside
/// a first poll (by a delivery callback that poll fired) waits where it has
/// to, instead of stopping before its waits for good.
#[cfg_attr(not(any(feature = "ffi", test)), expect(dead_code))]
pub(crate) fn inside_runtime<R>(body: impl FnOnce() -> R) -> R {
    /// Restores the flag, also when `body` panics.
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            OUTSIDE_RUNTIME.set(self.0);
        }
    }
    let _restore = Restore(OUTSIDE_RUNTIME.replace(false));
    body()
}

/// To await right before a wait that needs the runtime: pending under
/// [`poll_once`], ready anywhere else.
pub(crate) fn before_wait() -> BeforeWait {
    BeforeWait
}

/// The future of [`before_wait`].
pub(crate) struct BeforeWait;

impl Future for BeforeWait {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        if OUTSIDE_RUNTIME.get() {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    /// A blocking call nested in a first poll runs as inside the runtime, and
    /// the first poll goes on as before once it returned.
    #[test]
    fn inside_runtime_clears_the_mark_for_its_body_only() {
        let mut op = pin!(async {
            let nested = inside_runtime(|| {
                let mut wait = pin!(before_wait());
                wait.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_ready()
            });
            assert!(nested, "a wait inside the nested call is ready");
            before_wait().await;
        });
        assert_eq!(
            poll_once(op.as_mut()),
            Poll::Pending,
            "the outer poll still stops before its wait"
        );
    }

    use super::*;

    #[test]
    fn an_operation_that_waits_for_nothing_completes_in_the_first_poll() {
        let mut op = pin!(async { 7 });
        assert_eq!(poll_once(op.as_mut()), Poll::Ready(7));
    }

    #[test]
    fn an_operation_stops_before_its_wait_and_resumes_inside_the_runtime() {
        let mut op = pin!(async {
            before_wait().await;
            // Needs the runtime: panics when polled outside it.
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            7
        });
        assert_eq!(poll_once(op.as_mut()), Poll::Pending);
        // Still pending on a second poll outside the runtime, and the flag is cleared between.
        assert_eq!(poll_once(op.as_mut()), Poll::Pending);
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        assert_eq!(runtime.block_on(op), 7);
    }

    #[test]
    fn the_flag_is_restored_after_a_panicking_poll() {
        let panicked = std::panic::catch_unwind(|| {
            let mut op = pin!(async { panic!("in the poll") });
            let _: Poll<()> = poll_once(op.as_mut());
        });
        assert!(panicked.is_err());
        let mut op = pin!(before_wait());
        assert_eq!(op.as_mut().poll(&mut Context::from_waker(Waker::noop())), Poll::Ready(()));
    }
}
