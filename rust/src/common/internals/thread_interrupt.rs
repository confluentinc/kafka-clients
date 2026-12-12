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

//! The interrupt status of the task running a client call: the stand-in for
//! Java's `Thread.interrupt()` / `Thread.interrupted()`.
//!
//! No Java counterpart (DoD #7). A Java client call blocks its thread, and an
//! interrupt of that thread surfaces as an `InterruptedException` at the waits
//! that check it, which the client turns into
//! `org.apache.kafka.common.errors.InterruptException` (the interrupt points:
//! `ConsumerUtils#getResult`, `ApplicationEventHandler#addAndGet`,
//! `FetchBuffer#awaitWakeup`, `KafkaProducer#waitOnMetadata`,
//! `KafkaProducer#awaitTopicMetadata`, `BufferPool#allocate`,
//! `KafkaProducer#flush`, `TransactionalRequestResult#await`, the
//! `KafkaProducer#close` joins). A Rust task has no interrupt, and a Rust
//! caller drops the future instead; the C FFI, whose caller cannot drop a
//! future, runs a call inside [`scope`] with the `CancellationToken` its caller
//! cancels, and the translations of those waits run through [`interruptible`],
//! [`interruptible_checked_first`] or [`check_interrupt`], so that the call
//! stops there, and only there, with Java's `InterruptException`. Outside a
//! [`scope`] nothing is ever interrupted, so the Rust API is unchanged.
//!
//! The status is sticky, as Java's is: a wait that throws
//! `InterruptedException` clears the thread's interrupt status, but every
//! `InterruptException` constructor interrupts the thread again, so once a
//! point raised the interrupt every later point of the same call raises it
//! too (a `close`, which goes on after an error, records only the first). The
//! status is cleared only where Java catches the `InterruptedException`
//! without throwing an `InterruptException`: [`interruptible_clearing`]
//! (`ConsumerNetworkThread#closeInternal`'s join, which only logs).

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

use tokio_util::sync::CancellationToken;

use crate::common::Error;
use crate::common::errors::InterruptError;

/// The interrupt of the call a task runs.
struct ThreadInterrupt {
    token: CancellationToken,
    /// Whether a clearing point cleared the status: the token is cancelled
    /// once and for all, so a cleared status stays clear.
    cleared: AtomicBool,
    /// What the interrupt is, the message of Java's `InterruptedException`
    /// that an `InterruptException(InterruptedException)` takes as its own.
    description: &'static str,
}

impl ThreadInterrupt {
    /// Whether the status is set: `Thread.isInterrupted()`.
    fn is_set(&self) -> bool {
        self.token.is_cancelled() && !self.cleared.load(Ordering::SeqCst)
    }

    fn error(&self, message: impl FnOnce(&str) -> String) -> Error {
        Error::Interrupt(InterruptError::new(message(self.description)))
    }
}

tokio::task_local! {
    /// The interrupt of the call the current task polls, `None` inside
    /// [`without_interrupt`].
    static INTERRUPT: Option<ThreadInterrupt>;
}

/// Runs `op` with the interrupt `token`: once it is cancelled, every interrupt
/// point `op` reaches stops with an `InterruptError`, until a clearing point
/// clears the status.
// The C FFI is the only caller outside the tests.
#[cfg_attr(not(any(feature = "ffi", test)), expect(dead_code))]
pub(crate) async fn scope<F: Future>(token: CancellationToken, description: &'static str, op: F) -> F::Output {
    let interrupt = ThreadInterrupt { token, cleared: AtomicBool::new(false), description };
    INTERRUPT.scope(Some(interrupt), op).await
}

/// Runs `op` with no interrupt, inside a call that has one: for what the
/// application runs from inside a call it was handed control by (a serde it
/// invokes from a listener), which is not part of that call.
#[cfg_attr(not(any(feature = "ffi", test)), expect(dead_code))]
pub(crate) async fn without_interrupt<F: Future>(op: F) -> F::Output {
    INTERRUPT.scope(None, op).await
}

/// Java's `if (Thread.interrupted()) throw new InterruptException(..)`: the
/// error `message` describes (built from the interrupt's description) when
/// the status is set, `None` otherwise. The status stays set, as the
/// `InterruptException` interrupts the thread again.
pub(crate) fn check_interrupt(message: impl FnOnce(&str) -> String) -> Option<Error> {
    INTERRUPT
        .try_with(|interrupt| {
            let interrupt = interrupt.as_ref()?;
            interrupt.is_set().then(|| interrupt.error(message))
        })
        .ok()
        .flatten()
}

/// Whether the current task runs a call that an interrupt can still reach:
/// inside a [`scope`] whose status no clearing point cleared. Lets a point
/// prepare its message only where it may be needed.
pub(crate) fn can_be_interrupted() -> bool {
    INTERRUPT
        .try_with(|interrupt| {
            interrupt
                .as_ref()
                .is_some_and(|interrupt| !interrupt.cleared.load(Ordering::SeqCst))
        })
        .unwrap_or(false)
}

/// Which of a ready result and a set status a wait answers first.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Order {
    /// The result: `Future#get`, `Thread#join`, `Object#wait` behind a
    /// condition checked first.
    ResultFirst,
    /// The interrupt: `CountDownLatch#await`, `Condition#await`.
    InterruptFirst,
}

/// Waits for `wait` unless the status is or becomes set first (in `order`
/// on entry), `Err(())` then; `wait` is dropped on an interrupt.
async fn wait_interruptibly<F: Future>(wait: F, order: Order) -> Result<F::Output, ()> {
    let token = INTERRUPT
        .try_with(|interrupt| {
            interrupt
                .as_ref()
                .filter(|interrupt| !interrupt.cleared.load(Ordering::SeqCst))
                .map(|interrupt| interrupt.token.clone())
        })
        .ok()
        .flatten();
    let Some(token) = token else {
        return Ok(wait.await);
    };
    if order == Order::InterruptFirst && token.is_cancelled() {
        return Err(());
    }
    let mut wait = pin!(wait);
    let mut cancelled = pin!(token.cancelled());
    poll_fn(|cx| {
        if let Poll::Ready(output) = wait.as_mut().poll(cx) {
            return Poll::Ready(Ok(output));
        }
        if cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(()));
        }
        Poll::Pending
    })
    .await
}

/// The error of an interrupt point that the status stopped.
fn interrupted(message: impl FnOnce(&str) -> String) -> Error {
    INTERRUPT
        .try_with(|interrupt| interrupt.as_ref().map(|interrupt| interrupt.error(message)))
        .ok()
        .flatten()
        .unwrap_or_else(|| Error::Interrupt(InterruptError::new(String::new())))
}

/// An interrupt point whose result, when ready, wins over the status
/// (`Future#get`, `Thread#join`, an `Object#wait` behind a condition): waits
/// for `wait` unless the status is or becomes set first, then fails with the
/// `InterruptError` `message` describes (built from the interrupt's
/// description, as Java's `new InterruptException(e)` takes the
/// `InterruptedException`'s). The status stays set. `wait` is dropped on an
/// interrupt, so it must be safe to drop.
pub(crate) async fn interruptible<F: Future>(
    wait: F,
    message: impl FnOnce(&str) -> String,
) -> Result<F::Output, Error> {
    wait_interruptibly(wait, Order::ResultFirst)
        .await
        .map_err(|()| interrupted(message))
}

/// [`interruptible`] for a wait that checks the status before its result
/// (`CountDownLatch#await`, `Condition#await`): a set status wins over a
/// ready result.
pub(crate) async fn interruptible_checked_first<F: Future>(
    wait: F,
    message: impl FnOnce(&str) -> String,
) -> Result<F::Output, Error> {
    wait_interruptibly(wait, Order::InterruptFirst)
        .await
        .map_err(|()| interrupted(message))
}

/// A clearing point, a Java wait whose `InterruptedException` is caught and
/// only logged (`ConsumerNetworkThread#closeInternal`'s `join()`): waits for
/// `wait`, its result winning, unless the status is or becomes set first;
/// then clears the status and returns `None`. `wait` is dropped on an
/// interrupt, so it must be safe to drop.
pub(crate) async fn interruptible_clearing<F: Future>(wait: F) -> Option<F::Output> {
    match wait_interruptibly(wait, Order::ResultFirst).await {
        Ok(output) => Some(output),
        Err(()) => {
            let _ = INTERRUPT.try_with(|interrupt| {
                if let Some(interrupt) = interrupt {
                    interrupt.cleared.store(true, Ordering::SeqCst);
                }
            });
            None
        },
    }
}

/// The message of Java's `new InterruptException(InterruptedException e)`:
/// the interrupt's own description.
pub(crate) fn cause_message(description: &str) -> String {
    description.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    const DESCRIPTION: &str = "interrupted";

    #[tokio::test]
    async fn outside_a_scope_nothing_is_interrupted() {
        assert_eq!(interruptible(async { 1 }, cause_message).await.expect("no interrupt"), 1);
        assert_eq!(
            interruptible_checked_first(async { 2 }, cause_message)
                .await
                .expect("no interrupt"),
            2
        );
        assert_eq!(interruptible_clearing(async { 3 }).await, Some(3));
        assert!(check_interrupt(cause_message).is_none());
    }

    /// Java's status is sticky: every `InterruptException` constructor
    /// interrupts the thread again, so every later point of the call throws.
    #[tokio::test]
    async fn the_status_stays_set_after_a_point_raised_it() {
        let token = CancellationToken::new();
        let cancel = token.clone();
        let output = scope(token, DESCRIPTION, async move {
            let ready = interruptible(async { 7 }, cause_message).await;
            cancel.cancel();
            let first = interruptible(std::future::pending::<()>(), |d| format!("{d} at the first")).await;
            let second = interruptible(std::future::pending::<()>(), |d| format!("{d} at the second"));
            let second = tokio::time::timeout(std::time::Duration::from_secs(5), second).await;
            let checked = check_interrupt(|d| format!("{d} checked"));
            (ready, first, second, checked)
        })
        .await;
        assert_eq!(output.0.expect("not cancelled yet"), 7);
        let first = output.1.expect_err("interrupted");
        assert!(first.is_interrupt_error(), "{first:?}");
        assert_eq!(first.to_string(), "InterruptError: interrupted at the first");
        let second = output.2.expect("stopped at once").expect_err("still interrupted");
        assert_eq!(second.to_string(), "InterruptError: interrupted at the second");
        assert_eq!(output.3.expect("still set").to_string(), "InterruptError: interrupted checked");
    }

    /// `Future#get` returns a completed result although the thread is
    /// interrupted; `CountDownLatch#await` throws first.
    #[tokio::test]
    async fn a_ready_result_wins_only_where_java_checks_it_first() {
        let token = CancellationToken::new();
        token.cancel();
        let output = scope(token, DESCRIPTION, async {
            (
                interruptible(async { 8 }, cause_message).await,
                interruptible_checked_first(async { 9 }, cause_message).await,
            )
        })
        .await;
        assert_eq!(output.0.expect("a ready result wins"), 8);
        assert!(output.1.expect_err("the status wins").is_interrupt_error());
    }

    /// A clearing point (`ConsumerNetworkThread#closeInternal`'s join) stops
    /// waiting and clears the status, so the later points wait normally.
    #[tokio::test]
    async fn a_clearing_point_stops_and_clears_the_status() {
        let token = CancellationToken::new();
        let cancel = token.clone();
        let output = scope(token, DESCRIPTION, async move {
            cancel.cancel();
            let cleared = interruptible_clearing(std::future::pending::<()>()).await;
            let after = interruptible_checked_first(async { 10 }, cause_message).await;
            (cleared, after, check_interrupt(cause_message))
        })
        .await;
        assert!(output.0.is_none(), "stopped waiting");
        assert_eq!(output.1.expect("the status was cleared"), 10);
        assert!(output.2.is_none(), "cleared");
    }

    #[tokio::test]
    async fn check_interrupt_reads_without_clearing() {
        let token = CancellationToken::new();
        token.cancel();
        let taken = scope(token, DESCRIPTION, async {
            let nested = without_interrupt(async { check_interrupt(cause_message).is_some() }).await;
            (nested, check_interrupt(cause_message), check_interrupt(cause_message))
        })
        .await;
        assert!(!taken.0, "no interrupt inside without_interrupt");
        assert!(taken.1.expect("set").is_interrupt_error());
        assert!(taken.2.expect("still set").is_interrupt_error());
        let untouched = scope(CancellationToken::new(), DESCRIPTION, async { check_interrupt(cause_message) }).await;
        assert!(untouched.is_none(), "not cancelled");
    }
}
