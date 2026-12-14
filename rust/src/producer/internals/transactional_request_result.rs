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

//! Completion handle for an in-flight transactional request.

use crate::common::internals::thread_interrupt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::Notify;

use crate::common::Error;
use crate::common::errors::InterruptError;

/// The result of a transactional operation (`init_transactions`,
/// `commit_transaction`, `abort_transaction`, `send_offsets_to_transaction`).
///
/// Translated from
/// `org.apache.kafka.clients.producer.internals.TransactionalRequestResult`.
///
/// # Why this is not a `oneshot`
///
/// Java uses a `CountDownLatch(1)` plus a **separate** `volatile boolean
/// isAcked` that is set only inside `await()`. That asymmetry is load-bearing:
/// `TransactionManager::handle_cached_transaction_request_result` keys off
/// `is_acked()`, **not** `is_completed()`, so an operation that completed but
/// was never awaited must hand back the *same* result object when the user
/// retries. A `tokio::sync::oneshot` is single-consumer and not re-awaitable,
/// so it cannot express this at all.
///
/// See `.claude/rules/producer-transactions.md` §5.
///
/// # Java behaviors preserved deliberately
///
/// - `is_acked` is set by the awaiting methods only — never by [`Self::done`]
///   or [`Self::fail`].
/// - Java sets `isAcked = true` *before* checking the error, so a **failed**
///   result is still marked acked. Preserved.
/// - Java's `InterruptException` path has no Rust analogue: there is no task
///   interruption to translate, so the `InterruptedException` catch block is
///   intentionally absent.
#[derive(Debug)]
#[doc(alias = "org.apache.kafka.clients.producer.internals.TransactionalRequestResult")]
pub(crate) struct TransactionalRequestResult {
    /// Replaces Java's `CountDownLatch(1)`. Note `notify_waiters()` does not
    /// store a permit, so awaiting must check `completed` first — see
    /// [`Self::await_result_timeout`].
    notify: Notify,
    /// Replaces Java's `volatile RuntimeException error`.
    error: Mutex<Option<Error>>,
    /// Whether the operation has completed (successfully or not). Replaces
    /// `latch.getCount() == 0`.
    completed: AtomicBool,
    /// Whether the caller has observed completion via an await. Replaces
    /// Java's `volatile boolean isAcked`.
    acked: AtomicBool,
    /// The operation name, used in the timeout message.
    operation: String,
}

impl TransactionalRequestResult {
    /// Creates a pending result for the named operation.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.TransactionalRequestResult#TransactionalRequestResult")]
    pub(crate) fn new(operation: impl Into<String>) -> Self {
        Self {
            notify: Notify::new(),
            error: Mutex::new(None),
            completed: AtomicBool::new(false),
            acked: AtomicBool::new(false),
            operation: operation.into(),
        }
    }

    /// Completes the operation with an error.
    ///
    /// Corresponds to Java's `fail(RuntimeException)`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.TransactionalRequestResult#fail")]
    pub(crate) fn fail(&self, error: Error) {
        *self.error.lock().expect("transactional request result error mutex poisoned") = Some(error);
        self.completed.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// Completes the operation successfully.
    ///
    /// Corresponds to Java's `done()`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.TransactionalRequestResult#done")]
    pub(crate) fn done(&self) {
        self.completed.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// Waits indefinitely for the operation to complete.
    ///
    /// This is the Rust await-forever primitive — the equivalent of blocking on
    /// Java's `CountDownLatch` with no timeout. AK 4.3.1 removed the public no-arg
    /// `await()` convenience (and the two-arg `await(long, TimeUnit)`) in favor of
    /// the sole `await(long, TimeUnit, String)` overload, but the underlying wait
    /// itself has no timeout reason to carry, so it is kept as the primitive that
    /// [`Self::await_result_timeout`] wraps and that tests use when the result is
    /// guaranteed to resolve.
    // Used by the tests; `await_result_timeout` builds on `await_completed`.
    #[cfg_attr(not(test), expect(dead_code))]
    pub(crate) async fn await_result(&self) -> Result<(), Error> {
        self.await_completed().await;
        self.acknowledge()
    }

    /// Waits indefinitely for the operation to complete, without
    /// acknowledging it.
    async fn await_completed(&self) {
        loop {
            // Create the future *before* checking `completed` so a `done()`
            // racing between the check and the await cannot be missed.
            let notified = self.notify.notified();
            if self.completed.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }

    /// Waits up to `timeout` for the operation to complete.
    ///
    /// Corresponds to Java's `await(long timeout, TimeUnit unit, String
    /// expectedTimeoutReason)` (AK 4.3.1 consolidated the three `await` overloads
    /// into this one). Returns [`Error::Timeout`] if the deadline expires
    /// before completion, with `expected_timeout_reason` appended to the message
    /// so the caller can explain what the timeout means — exactly as Java appends
    /// `". " + expectedTimeoutReason`.
    pub(crate) async fn await_result_timeout(
        &self,
        timeout: Duration,
        expected_timeout_reason: &str,
    ) -> Result<(), Error> {
        self.await_completion_timeout(timeout, expected_timeout_reason).await?;
        self.acknowledge()
    }

    /// The wait of [`Self::await_result_timeout`], which leaves the result
    /// unacknowledged: the C FFI acknowledges it with [`Self::acknowledge`]
    /// once the C delivery callbacks that Java runs inside that wait have
    /// reported (`ffi::producer`).
    pub(crate) async fn await_completion_timeout(
        &self,
        timeout: Duration,
        expected_timeout_reason: &str,
    ) -> Result<(), Error> {
        // Java: `catch (InterruptedException e) { throw new InterruptException("Received interrupt
        // while awaiting " + operation, e); }`, with `isAcked` left unset: an interrupt point.
        // `CountDownLatch#await` checks the interrupt before the count, so it wins over a
        // completed result.
        let waited = thread_interrupt::interruptible_checked_first(
            tokio::time::timeout(timeout, self.await_completed()),
            |_| self.interrupt_message(),
        )
        .await?;
        waited.map_err(|_| self.timeout_error(timeout, expected_timeout_reason))
    }

    /// The message of the `InterruptException` Java's `await` throws when
    /// interrupted.
    fn interrupt_message(&self) -> String {
        format!("Received interrupt while awaiting {}", self.operation)
    }

    /// The `InterruptException` Java's `await` throws when interrupted.
    // The C FFI is the only caller.
    #[cfg_attr(not(feature = "ffi"), expect(dead_code))]
    pub(crate) fn interrupt_error(&self) -> Error {
        Error::Interrupt(InterruptError::new(self.interrupt_message()))
    }

    /// The `TimeoutException` Java's `await` throws once `timeout` expired.
    pub(crate) fn timeout_error(&self, timeout: Duration, expected_timeout_reason: &str) -> Error {
        Error::timeout(format!(
            "Timeout expired after {}ms while awaiting {}. {}",
            timeout.as_millis(),
            self.operation,
            expected_timeout_reason
        ))
    }

    /// Marks the result acknowledged and surfaces any error.
    ///
    /// Java sets `isAcked = true` and *then* throws, so a failed result is
    /// still acked. That ordering is preserved here.
    pub(crate) fn acknowledge(&self) -> Result<(), Error> {
        self.acked.store(true, Ordering::SeqCst);
        match self.error() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// The error this operation failed with, if any.
    ///
    /// Corresponds to Java's `error()`. Returns an owned clone because
    /// [`Error`] is `Clone` and the result may be awaited more than once.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.TransactionalRequestResult#error")]
    pub(crate) fn error(&self) -> Option<Error> {
        self.error
            .lock()
            .expect("transactional request result error mutex poisoned")
            .clone()
    }

    /// Whether the operation completed without error.
    ///
    /// Corresponds to Java's `isSuccessful()`.
    // Retained for Java parity (DoD #2); exercised only by this crate's tests.
    #[cfg_attr(not(test), expect(dead_code))]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.TransactionalRequestResult#isSuccessful")]
    pub(crate) fn is_successful(&self) -> bool {
        self.is_completed() && self.error().is_none()
    }

    /// Whether the operation has completed, successfully or not.
    ///
    /// Corresponds to Java's `isCompleted()`. Non-blocking.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.TransactionalRequestResult#isCompleted")]
    pub(crate) fn is_completed(&self) -> bool {
        self.completed.load(Ordering::SeqCst)
    }

    /// Whether a caller has observed completion by awaiting this result.
    ///
    /// Corresponds to Java's `isAcked()`. Distinct from [`Self::is_completed`]
    /// — see the type-level docs.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.TransactionalRequestResult#isAcked")]
    pub(crate) fn is_acked(&self) -> bool {
        self.acked.load(Ordering::SeqCst)
    }

    /// The operation name this result was created for.
    // Java `operation()` accessor.
    pub(crate) fn operation(&self) -> &str {
        &self.operation
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::common::protocol::Errors;

    #[test]
    fn test_new_is_pending() {
        let result = TransactionalRequestResult::new("testOp");
        assert!(!result.is_completed());
        assert!(!result.is_acked());
        assert!(!result.is_successful());
        assert!(result.error().is_none());
        assert_eq!(result.operation(), "testOp");
    }

    #[tokio::test]
    async fn test_done_then_await_succeeds() {
        let result = TransactionalRequestResult::new("commitTransaction");
        result.done();
        assert!(result.is_completed());
        assert!(result.is_successful());
        // Not acked until awaited.
        assert!(!result.is_acked());

        result.await_result().await.expect("should complete successfully");
        assert!(result.is_acked());
    }

    /// `Notify::notify_waiters()` stores no permit, so a waiter arriving after
    /// `done()` would block forever if the implementation awaited before
    /// checking the flag. Guards that ordering.
    #[tokio::test]
    async fn test_await_after_done_returns_immediately() {
        let result = TransactionalRequestResult::new("initTransactions");
        result.done();
        // Would hang before returning if the completed-check came after the await.
        result.await_result().await.expect("should not block");
        assert!(result.is_acked());
    }

    #[tokio::test]
    async fn test_await_returns_error_on_failure() {
        let result = TransactionalRequestResult::new("abortTransaction");
        result.fail(Error::with_message(Errors::InvalidTxnState, "bad state"));

        let error = result.await_result().await.expect_err("should surface the error");
        assert_eq!(error.message(), "bad state");
        assert!(!result.is_successful());
    }

    /// Java sets `isAcked = true` before checking `error`, so a failed result
    /// is still acked once awaited.
    #[tokio::test]
    async fn test_failed_result_is_still_acked() {
        let result = TransactionalRequestResult::new("commitTransaction");
        result.fail(Error::with_message(Errors::InvalidTxnState, "bad state"));
        assert!(!result.is_acked());

        let _ = result.await_result().await;
        assert!(result.is_acked());
    }

    /// The distinction `handle_cached_transaction_request_result` depends on:
    /// completed-but-not-acked is a real state.
    #[test]
    fn test_completed_but_not_acked() {
        let result = TransactionalRequestResult::new("commitTransaction");
        result.done();
        assert!(result.is_completed());
        assert!(!result.is_acked(), "done() must not set acked; only awaiting does");
    }

    /// A `oneshot` could not do this. The result must stay awaitable.
    #[tokio::test]
    async fn test_result_is_re_awaitable() {
        let result = TransactionalRequestResult::new("commitTransaction");
        result.done();
        result.await_result().await.expect("first await");
        result.await_result().await.expect("second await");
        result.await_result().await.expect("third await");
        assert!(result.is_acked());
    }

    #[tokio::test]
    async fn test_re_await_of_failed_result_yields_same_error() {
        let result = TransactionalRequestResult::new("commitTransaction");
        result.fail(Error::with_message(Errors::InvalidTxnState, "bad state"));

        let first = result.await_result().await.expect_err("first await");
        let second = result.await_result().await.expect_err("second await");
        assert_eq!(first.message(), second.message());
    }

    /// Java: `catch (InterruptedException e) { throw new InterruptException("Received interrupt
    /// while awaiting " + operation, e); }` (`TransactionalRequestResult#await`), the result
    /// not acked. `CountDownLatch#await` checks the interrupt before the count, so an
    /// interrupt wins over a completed result too; without one the completed result is
    /// returned and acked.
    #[tokio::test]
    async fn an_interrupt_stops_the_wait_unacked_even_when_the_result_completed() {
        let result = TransactionalRequestResult::new("commitTransaction");
        let token = tokio_util::sync::CancellationToken::new();
        token.cancel();
        let await_in = |token| {
            thread_interrupt::scope(
                token,
                "interrupted",
                result.await_result_timeout(Duration::from_secs(60), "Unexpected time out during the test."),
            )
        };
        let error = await_in(token.clone()).await.expect_err("interrupted");
        assert!(error.is_interrupt_error(), "{error:?}");
        assert_eq!(error.message(), "Received interrupt while awaiting commitTransaction");
        assert!(!result.is_acked(), "a retry finds the result to wait for");
        result.done();
        let error = await_in(token).await.expect_err("the interrupt wins over the completed result");
        assert_eq!(error.message(), "Received interrupt while awaiting commitTransaction");
        assert!(!result.is_acked());
        await_in(tokio_util::sync::CancellationToken::new())
            .await
            .expect("completed, not interrupted");
        assert!(result.is_acked());
    }

    #[tokio::test]
    async fn test_timeout_message_content() {
        let result = TransactionalRequestResult::new("commitTransaction");
        let error = result
            .await_result_timeout(Duration::from_millis(10), "Unexpected time out during the test.")
            .await
            .expect_err("should time out");
        // DoD §3: assert message content, not just that it errored. AK 4.3.1
        // appends the caller-supplied reason after the base timeout text.
        assert_eq!(
            error.message(),
            "Timeout expired after 10ms while awaiting commitTransaction. Unexpected time out during the test."
        );
        // A timeout does not complete or ack the result — it stays retryable.
        assert!(!result.is_completed());
        assert!(!result.is_acked());
    }

    #[tokio::test]
    async fn test_await_timeout_succeeds_when_completed_in_time() {
        let result = Arc::new(TransactionalRequestResult::new("initTransactions"));
        let completer = Arc::clone(&result);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            completer.done();
        });

        result
            .await_result_timeout(Duration::from_secs(5), "Unexpected time out during the test.")
            .await
            .expect("should complete before the deadline");
        assert!(result.is_acked());
    }

    /// A waiter already parked when `done()` fires must be woken.
    #[tokio::test]
    async fn test_waiter_parked_before_completion_is_woken() {
        let result = Arc::new(TransactionalRequestResult::new("commitTransaction"));
        let waiter = Arc::clone(&result);
        let handle = tokio::spawn(async move { waiter.await_result().await });

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!result.is_completed());
        result.done();

        handle
            .await
            .expect("task should not panic")
            .expect("should complete successfully");
        assert!(result.is_acked());
    }

    #[tokio::test]
    async fn test_multiple_concurrent_waiters_all_woken() {
        let result = Arc::new(TransactionalRequestResult::new("commitTransaction"));
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let waiter = Arc::clone(&result);
                tokio::spawn(async move { waiter.await_result().await })
            })
            .collect();

        tokio::time::sleep(Duration::from_millis(20)).await;
        result.done();

        for handle in handles {
            handle
                .await
                .expect("task should not panic")
                .expect("should complete successfully");
        }
    }

    #[test]
    fn test_fail_sets_error_and_completes() {
        let result = TransactionalRequestResult::new("abortTransaction");
        result.fail(Error::with_message(Errors::InvalidTxnState, "bad state"));
        assert!(result.is_completed());
        assert!(!result.is_successful());
        assert_eq!(result.error().expect("error should be set").message(), "bad state");
    }
}
