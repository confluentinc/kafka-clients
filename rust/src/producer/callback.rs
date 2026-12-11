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

//! Producer callback interface.
//!
//! Translated from `org.apache.kafka.clients.producer.Callback`.

use std::cell::Cell;
use std::sync::Arc;

use crate::common::Error;
use crate::producer::RecordMetadata;

/// A callback interface that the user can implement to allow code to execute
/// when the request is complete. This callback will generally execute in the
/// background I/O task so it should be fast.
///
/// # Translation notes
///
/// [`callback::new`](new) builds one from a closure, invoked exactly once.
#[doc(alias = "org.apache.kafka.clients.producer.Callback")]
pub trait Callback: Send + Sync {
    /// A callback method the user can implement to provide asynchronous
    /// handling of request completion. This method will be called when the
    /// record sent to the server has been acknowledged. When `error` is not
    /// `None` in the callback, `metadata` will contain the special -1 value for
    /// all fields. If the topic partition cannot be chosen, a -1 value will be
    /// assigned.
    ///
    /// # Arguments
    ///
    /// - `metadata` - The metadata for the record that was sent (i.e. the
    ///   partition and offset). An empty metadata with -1 value for all fields
    ///   will be returned if an error occurred.
    /// - `error` - The error raised during processing of this record. `None` if
    ///   no error occurred. Possible errors include:
    ///
    ///   Non-retriable errors (fatal, the message will never be sent):
    ///   `InvalidTopicError`, `OffsetMetadataTooLargeError`,
    ///   `RecordBatchTooLargeError`, `RecordTooLargeError`,
    ///   `UnknownServerError`, `UnknownProducerIdError`,
    ///   `InvalidProducerEpochError`, `AuthenticationError`,
    ///   `AuthorizationError`.
    ///
    ///   Retriable errors (transient, may be covered by increasing
    ///   `retries`): `CorruptRecordError`, `InvalidMetadataError`,
    ///   `NotEnoughReplicasAfterAppendError`, `NotEnoughReplicasError`,
    ///   `OffsetOutOfRangeError`, `TimeoutError`,
    ///   `UnknownTopicOrPartitionError`, `ProducerBufferExhaustedError`.
    #[doc(alias = "org.apache.kafka.clients.producer.Callback#onCompletion")]
    fn on_completion(self: Box<Self>, metadata: Option<&RecordMetadata>, error: Option<&Error>);
}

impl<F> Callback for F
where
    F: FnOnce(Option<&RecordMetadata>, Option<&Error>) + Send + Sync,
{
    fn on_completion(self: Box<Self>, metadata: Option<&RecordMetadata>, error: Option<&Error>) {
        (*self)(metadata, error)
    }
}

/// Returns a [`Callback`] that calls `function`, standing in for a Java lambda
/// implementing `Callback`: `function` is
/// [`on_completion`](Callback::on_completion), and every other method keeps
/// its default. A method Java adds later as an overload of `onCompletion` gets
/// its own factory, `with_<parameter>`, taking a function of that overload's
/// shape. The closure's parameter types are inferred:
///
/// ```
/// use confluent_kafka::producer::{callback, Callback};
///
/// let callback: Box<dyn Callback> = Box::new(callback::new(|metadata, error| {
///     if let Some(error) = error {
///         eprintln!("send failed: {error}");
///     } else if let Some(metadata) = metadata {
///         println!("sent at offset {}", metadata.offset());
///     }
/// }));
/// # callback.on_completion(None, None);
/// ```
///
/// Every `FnOnce(Option<&RecordMetadata>, Option<&Error>) + Send + Sync` also
/// implements `Callback` directly, but then the closure's parameter types must
/// be written out: Rust infers a closure's signature only from an `Fn` bound,
/// not from a trait it gets through a blanket impl.
///
/// # Arguments
///
/// - `function` - the body of [`on_completion`](Callback::on_completion),
///   called once with the record's metadata and error.
// stands in for a Java lambda implementing `Callback` (CLAUDE.md §3)
#[doc(alias = "rust-only")]
pub fn new<F>(function: F) -> impl Callback
where
    F: FnOnce(Option<&RecordMetadata>, Option<&Error>) + Send + Sync,
{
    struct FunctionCallback<F>(F);

    impl<F> Callback for FunctionCallback<F>
    where
        F: FnOnce(Option<&RecordMetadata>, Option<&Error>) + Send + Sync,
    {
        fn on_completion(self: Box<Self>, metadata: Option<&RecordMetadata>, error: Option<&Error>) {
            (self.0)(metadata, error)
        }
    }

    FunctionCallback(function)
}

thread_local! {
    /// Whether the calling thread is inside a callback whose failure leaves
    /// the call that runs it ([`PropagatingCallback`]).
    static CALLBACK_FAILURE_PROPAGATES: Cell<bool> = const { Cell::new(false) };
}

/// Marks the calling thread, until dropped, as running a callback that Java
/// calls with no `try`, so that what it throws leaves the method calling it:
/// the `callback.onCompletion(nullMetadata, e)` of `KafkaProducer#doSend`'s
/// `catch (ApiException e)`, for a record that failed inside `send`, and
/// `MockProducer.Completion#complete`. The I/O thread
/// (`ProducerBatch#completeFutureAndFireCallbacks`) catches and logs instead,
/// and does not enter it. A Rust callback's panic unwinds either way; the C
/// binding reads the marker to treat an error its callback reports the same
/// way. Entered only where a send fails and by the mock, never on the path of
/// a record the producer takes. No Java counterpart (DoD #7): Java tells the
/// two by where the `try` is.
pub(crate) struct PropagatingCallback(bool);

impl PropagatingCallback {
    pub(crate) fn enter() -> Self {
        Self(CALLBACK_FAILURE_PROPAGATES.replace(true))
    }
}

impl Drop for PropagatingCallback {
    /// Restores the thread's marker, also if the callback unwinds.
    fn drop(&mut self) {
        CALLBACK_FAILURE_PROPAGATES.set(self.0);
    }
}

/// Whether the calling thread is inside a callback whose failure leaves the
/// call that runs it ([`PropagatingCallback`]).
#[cfg_attr(not(any(feature = "ffi", test)), expect(dead_code))]
pub(crate) fn callback_failure_propagates() -> bool {
    CALLBACK_FAILURE_PROPAGATES.get()
}

/// The words an inline delivery callback carries for one record.
pub(crate) type InlineCallbackData = [usize; 3];

/// Receives the completion of the records sent with an [`InlineCallback`]:
/// one object for many records, each of which adds only its
/// [`InlineCallbackData`]. No Java counterpart (DoD #7): it stands for the
/// `Callback` object the C binding would otherwise allocate per record.
pub(crate) trait InlineCallbackTarget: Send + Sync {
    /// `Callback.onCompletion` for the record that carried `data`.
    fn on_completion(&self, data: InlineCallbackData, metadata: Option<&RecordMetadata>, error: Option<&Error>);
}

/// A delivery callback that needs no allocation of its own: a shared target
/// and the record's words. A batch keeps the target once and the words in the
/// record's thunk (`ProducerBatch::try_append`).
pub(crate) struct InlineCallback {
    pub(crate) target: Arc<dyn InlineCallbackTarget>,
    pub(crate) data: InlineCallbackData,
}

impl Callback for InlineCallback {
    fn on_completion(self: Box<Self>, metadata: Option<&RecordMetadata>, error: Option<&Error>) {
        self.target.on_completion(self.data, metadata, error);
    }
}

/// The delivery callback of a record inside the producer: the user's boxed
/// [`Callback`], or the inline form. Crate-internal; the public `send` takes
/// a `Box<dyn Callback>`.
pub(crate) enum RecordCallback {
    Boxed(Box<dyn Callback>),
    #[cfg_attr(not(any(feature = "ffi", test)), expect(dead_code))]
    Inline(InlineCallback),
}

impl RecordCallback {
    /// `Callback.onCompletion`.
    pub(crate) fn on_completion(self, metadata: Option<&RecordMetadata>, error: Option<&Error>) {
        match self {
            RecordCallback::Boxed(callback) => callback.on_completion(metadata, error),
            RecordCallback::Inline(callback) => callback.target.on_completion(callback.data, metadata, error),
        }
    }

    /// The callback as a boxed [`Callback`], allocating for the inline form.
    #[cfg_attr(not(feature = "ffi"), expect(dead_code))]
    pub(crate) fn into_boxed(self) -> Box<dyn Callback> {
        match self {
            RecordCallback::Boxed(callback) => callback,
            RecordCallback::Inline(callback) => Box::new(callback),
        }
    }
}

impl From<Box<dyn Callback>> for RecordCallback {
    fn from(callback: Box<dyn Callback>) -> Self {
        RecordCallback::Boxed(callback)
    }
}

/// One call a [`RecordingInlineTarget`] recorded: the record's first word,
/// its metadata and its error's message.
#[cfg(test)]
pub(crate) type RecordedCall = (usize, Option<RecordMetadata>, Option<String>);

/// A test [`InlineCallbackTarget`] recording each call: the record's first
/// word, its metadata and its error's message.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct RecordingInlineTarget {
    pub(crate) calls: std::sync::Mutex<Vec<RecordedCall>>,
}

#[cfg(test)]
impl RecordingInlineTarget {
    /// The inline callback of record `id` for `target`.
    pub(crate) fn callback(target: &Arc<RecordingInlineTarget>, id: usize) -> RecordCallback {
        let target: Arc<dyn InlineCallbackTarget> = Arc::clone(target) as Arc<dyn InlineCallbackTarget>;
        RecordCallback::Inline(InlineCallback { target, data: [id, 0, 0] })
    }

    /// The calls so far, sorted by record id.
    pub(crate) fn sorted_calls(&self) -> Vec<RecordedCall> {
        let mut calls = self.calls.lock().unwrap().clone();
        calls.sort_by_key(|(id, _, _)| *id);
        calls
    }
}

#[cfg(test)]
impl InlineCallbackTarget for RecordingInlineTarget {
    fn on_completion(&self, data: InlineCallbackData, metadata: Option<&RecordMetadata>, error: Option<&Error>) {
        self.calls
            .lock()
            .unwrap()
            .push((data[0], metadata.cloned(), error.map(|e| e.message().to_string())));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::common::TopicPartition;

    /// The marker is set while a [`PropagatingCallback`] lives, nests, and is
    /// restored when the callback unwinds, as when it returns.
    #[test]
    fn test_propagating_callback_marks_the_thread_until_dropped() {
        assert!(!callback_failure_propagates());
        {
            let _outer = PropagatingCallback::enter();
            assert!(callback_failure_propagates());
            {
                let _inner = PropagatingCallback::enter();
                assert!(callback_failure_propagates());
            }
            assert!(callback_failure_propagates(), "the inner one restores the outer's");
        }
        assert!(!callback_failure_propagates());

        let unwound = std::panic::catch_unwind(|| {
            let _propagating = PropagatingCallback::enter();
            std::panic::resume_unwind(Box::new(()));
        });
        assert!(unwound.is_err());
        assert!(!callback_failure_propagates(), "restored by the unwind");
    }

    #[test]
    fn new_calls_the_function_with_the_completion_arguments() {
        let seen: Arc<Mutex<Option<(i64, bool)>>> = Arc::new(Mutex::new(None));
        let sink = Arc::clone(&seen);
        let callback: Box<dyn Callback> = Box::new(new(move |metadata, error| {
            *sink.lock().unwrap() = Some((metadata.map_or(-2, RecordMetadata::offset), error.is_some()));
        }));
        let metadata = RecordMetadata::new(TopicPartition::new("t", 0), 7, 0, 0, 0, 0);
        callback.on_completion(Some(&metadata), None);
        assert_eq!(*seen.lock().unwrap(), Some((7, false)));
    }

    #[test]
    fn new_passes_the_error() {
        let seen = Arc::new(Mutex::new(None));
        let sink = Arc::clone(&seen);
        let callback: Box<dyn Callback> = Box::new(new(move |metadata, error: Option<&Error>| {
            *sink.lock().unwrap() = Some((metadata.is_some(), error.map(ToString::to_string)));
        }));
        callback.on_completion(None, Some(&Error::local_illegal_state("boom")));
        let (has_metadata, error) = seen.lock().unwrap().take().unwrap();
        assert!(!has_metadata);
        assert!(error.unwrap().contains("boom"));
    }
}
