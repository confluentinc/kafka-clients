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

//! The dyn-compatible view of [`Producer`].
//!
//! Has no Java counterpart (`definition-of-done.md` §7). A Java interface is
//! always usable as a runtime-polymorphic type, so a `List<Producer<K, V>>`
//! can hold a `KafkaProducer` next to a `MockProducer`. The Rust
//! [`Producer`] trait returns `impl Future` from its asynchronous methods,
//! which keeps statically dispatched calls (one per record on the send path)
//! free of a boxed future, but makes the trait itself not dyn-compatible.
//! `DynProducer` restores the Java capability (CLAUDE.md §3, "traits must be
//! dyn-compatible") by boxing each future, and only callers that go through
//! `dyn` pay for it.
//!
//! A method added to [`Producer`] goes in three places here: the trait, the
//! blanket impl and the impl on `dyn DynProducer`. `cargo xtask lint-custom`
//! (`check-dyn-forwarding`) fails until all three forward it.

use std::collections::HashMap;
use std::pin::Pin;
use std::time::Duration;

use crate::common::Error;
use crate::common::KafkaFuture;
use crate::common::PartitionInfo;
use crate::common::TopicPartition;
use crate::common::metrics::MetricsView;
use crate::consumer::ConsumerGroupMetadata;
use crate::consumer::OffsetAndMetadata;
use crate::producer::Callback;
#[cfg(feature = "ffi")]
use crate::producer::EndTransactionWait;
#[cfg(feature = "ffi")]
use crate::producer::KafkaProducer;
#[cfg(feature = "ffi")]
use crate::producer::MockProducer;
use crate::producer::Producer;
use crate::producer::ProducerRecord;
use crate::producer::RecordMetadata;
#[cfg(feature = "ffi")]
use crate::producer::TrySendOutcome;
#[cfg(feature = "ffi")]
use crate::producer::callback::RecordCallback;

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A `send_with_callback` future pinned in place, as
/// [`DynTrySend::drive_send_with_callback`] hands it to its driver.
#[cfg(feature = "ffi")]
pub(crate) type PinnedSend<'a> =
    Pin<&'a mut (dyn Future<Output = Result<KafkaFuture<RecordMetadata>, Error>> + Send + 'a)>;

mod private {
    // Deliberately unnameable: it seals `DynProducer` to `Producer` implementors.
    #[expect(unnameable_types)]
    pub trait Sealed<K, V> {}
}

impl<K, V, P: super::Producer<K, V>> private::Sealed<K, V> for P {}

/// A dyn-compatible [`Producer`], for holding different producer
/// implementations behind one type, e.g. `Vec<Box<dyn DynProducer<K, V>>>`.
///
/// Every [`Producer`] implements `DynProducer` automatically, and the trait is
/// sealed, so it cannot be implemented directly: implement [`Producer`]
/// instead. Each method forwards to the [`Producer`] method of the same name;
/// asynchronous methods return the future boxed, which costs one allocation per
/// call. `dyn DynProducer<K, V>` implements [`Producer`] in turn, so a boxed
/// producer can be passed as `&*boxed` to generic code taking
/// `P: Producer<K, V> + ?Sized`.
///
/// With both traits in scope a method call on a `dyn DynProducer` is ambiguous,
/// since both define it; call it as `DynProducer::send(&*producer, record)`, or
/// import only one of the two traits.
///
/// ```
/// use confluent_kafka::producer::{DynProducer, MockProducer};
///
/// let producers: Vec<Box<dyn DynProducer<String, String>>> = vec![
///     Box::new(MockProducer::<String, String>::with_auto_complete(true)),
///     Box::new(MockProducer::<String, String>::with_auto_complete(false)),
/// ];
/// assert_eq!(2, producers.len());
/// ```
// the dyn-compatible companion of the `Producer` trait (CLAUDE.md §3)
#[doc(alias = "rust-only")]
pub trait DynProducer<K, V>: private::Sealed<K, V> + Send + Sync {
    /// See [`Producer::init_transactions`].
    ///
    /// # Errors
    ///
    /// As [`Producer::init_transactions`].
    fn init_transactions<'a>(&'a self) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a;

    /// See [`Producer::begin_transaction`].
    ///
    /// # Errors
    ///
    /// As [`Producer::begin_transaction`].
    fn begin_transaction(&self) -> Result<(), Error>;

    /// See [`Producer::send_offsets_to_transaction`].
    ///
    /// # Arguments
    ///
    /// - `offsets` - as [`Producer::send_offsets_to_transaction`].
    /// - `group_metadata` - as [`Producer::send_offsets_to_transaction`].
    ///
    /// # Errors
    ///
    /// As [`Producer::send_offsets_to_transaction`].
    fn send_offsets_to_transaction<'a>(
        &'a self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        group_metadata: &'a dyn ConsumerGroupMetadata,
    ) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a;

    /// See [`Producer::commit_transaction`].
    ///
    /// # Errors
    ///
    /// As [`Producer::commit_transaction`].
    fn commit_transaction<'a>(&'a self) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a;

    /// See [`Producer::abort_transaction`].
    ///
    /// # Errors
    ///
    /// As [`Producer::abort_transaction`].
    fn abort_transaction<'a>(&'a self) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a;

    /// See [`Producer::send`].
    ///
    /// # Arguments
    ///
    /// - `record` - as [`Producer::send`].
    ///
    /// # Returns
    ///
    /// As [`Producer::send`].
    ///
    /// # Errors
    ///
    /// As [`Producer::send`].
    fn send<'a>(&'a self, record: ProducerRecord<K, V>) -> BoxFuture<'a, Result<KafkaFuture<RecordMetadata>, Error>>
    where
        K: 'a,
        V: 'a;

    /// See [`Producer::send_with_callback`].
    ///
    /// # Arguments
    ///
    /// - `record` - as [`Producer::send_with_callback`].
    /// - `callback` - as [`Producer::send_with_callback`].
    ///
    /// # Returns
    ///
    /// As [`Producer::send_with_callback`].
    ///
    /// # Errors
    ///
    /// As [`Producer::send_with_callback`].
    fn send_with_callback<'a>(
        &'a self,
        record: ProducerRecord<K, V>,
        callback: Option<Box<dyn Callback>>,
    ) -> BoxFuture<'a, Result<KafkaFuture<RecordMetadata>, Error>>
    where
        K: 'a,
        V: 'a;

    /// See [`Producer::flush`].
    ///
    /// # Errors
    ///
    /// As [`Producer::flush`].
    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a;

    /// See [`Producer::partitions_for`].
    ///
    /// # Arguments
    ///
    /// - `topic` - as [`Producer::partitions_for`].
    ///
    /// # Returns
    ///
    /// As [`Producer::partitions_for`].
    ///
    /// # Errors
    ///
    /// As [`Producer::partitions_for`].
    fn partitions_for<'a>(&'a self, topic: &'a str) -> BoxFuture<'a, Result<Vec<PartitionInfo>, Error>>
    where
        K: 'a,
        V: 'a;

    /// See [`Producer::metrics`].
    ///
    /// # Returns
    ///
    /// As [`Producer::metrics`].
    fn metrics(&self) -> MetricsView;

    /// See [`Producer::close`].
    ///
    /// # Errors
    ///
    /// As [`Producer::close`].
    fn close<'a>(&'a self) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a;

    /// See [`Producer::close_with_timeout`].
    ///
    /// # Arguments
    ///
    /// - `timeout` - as [`Producer::close_with_timeout`].
    ///
    /// # Errors
    ///
    /// As [`Producer::close_with_timeout`].
    fn close_with_timeout<'a>(&'a self, timeout: Duration) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a;
}

impl<K, V, P: Producer<K, V>> DynProducer<K, V> for P {
    fn init_transactions<'a>(&'a self) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a,
    {
        Box::pin(Producer::init_transactions(self))
    }

    fn begin_transaction(&self) -> Result<(), Error> {
        Producer::begin_transaction(self)
    }

    fn send_offsets_to_transaction<'a>(
        &'a self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        group_metadata: &'a dyn ConsumerGroupMetadata,
    ) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a,
    {
        Box::pin(Producer::send_offsets_to_transaction(self, offsets, group_metadata))
    }

    fn commit_transaction<'a>(&'a self) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a,
    {
        Box::pin(Producer::commit_transaction(self))
    }

    fn abort_transaction<'a>(&'a self) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a,
    {
        Box::pin(Producer::abort_transaction(self))
    }

    fn send<'a>(&'a self, record: ProducerRecord<K, V>) -> BoxFuture<'a, Result<KafkaFuture<RecordMetadata>, Error>>
    where
        K: 'a,
        V: 'a,
    {
        Box::pin(Producer::send(self, record))
    }

    fn send_with_callback<'a>(
        &'a self,
        record: ProducerRecord<K, V>,
        callback: Option<Box<dyn Callback>>,
    ) -> BoxFuture<'a, Result<KafkaFuture<RecordMetadata>, Error>>
    where
        K: 'a,
        V: 'a,
    {
        Box::pin(Producer::send_with_callback(self, record, callback))
    }

    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a,
    {
        Box::pin(Producer::flush(self))
    }

    fn partitions_for<'a>(&'a self, topic: &'a str) -> BoxFuture<'a, Result<Vec<PartitionInfo>, Error>>
    where
        K: 'a,
        V: 'a,
    {
        Box::pin(Producer::partitions_for(self, topic))
    }

    fn metrics(&self) -> MetricsView {
        Producer::metrics(self)
    }

    fn close<'a>(&'a self) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a,
    {
        Box::pin(Producer::close(self))
    }

    fn close_with_timeout<'a>(&'a self, timeout: Duration) -> BoxFuture<'a, Result<(), Error>>
    where
        K: 'a,
        V: 'a,
    {
        Box::pin(Producer::close_with_timeout(self, timeout))
    }
}

// On the trait object rather than on `Box<dyn DynProducer>`: a boxed producer
// that implemented `Producer` would also pick up the blanket `DynProducer` impl,
// and a method call on the box would then box every future twice.
impl<K, V> Producer<K, V> for dyn DynProducer<K, V> + '_ {
    fn init_transactions(&self) -> impl Future<Output = Result<(), Error>> + Send {
        DynProducer::init_transactions(self)
    }

    fn begin_transaction(&self) -> Result<(), Error> {
        DynProducer::begin_transaction(self)
    }

    // An `async fn` rather than returning the boxed future: the box is bounded by a
    // single lifetime, the intersection of `self`'s and `group_metadata`'s, which
    // the trait's opaque return type cannot name.
    async fn send_offsets_to_transaction(
        &self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        group_metadata: &dyn ConsumerGroupMetadata,
    ) -> Result<(), Error> {
        DynProducer::send_offsets_to_transaction(self, offsets, group_metadata).await
    }

    fn commit_transaction(&self) -> impl Future<Output = Result<(), Error>> + Send {
        DynProducer::commit_transaction(self)
    }

    fn abort_transaction(&self) -> impl Future<Output = Result<(), Error>> + Send {
        DynProducer::abort_transaction(self)
    }

    fn send(
        &self,
        record: ProducerRecord<K, V>,
    ) -> impl Future<Output = Result<KafkaFuture<RecordMetadata>, Error>> + Send {
        DynProducer::send(self, record)
    }

    fn send_with_callback(
        &self,
        record: ProducerRecord<K, V>,
        callback: Option<Box<dyn Callback>>,
    ) -> impl Future<Output = Result<KafkaFuture<RecordMetadata>, Error>> + Send {
        DynProducer::send_with_callback(self, record, callback)
    }

    fn flush(&self) -> impl Future<Output = Result<(), Error>> + Send {
        DynProducer::flush(self)
    }

    // `async fn` rather than returning the boxed future directly: that future
    // lives for the shorter of the two input lifetimes, which an opaque return
    // type cannot name.
    async fn partitions_for(&self, topic: &str) -> Result<Vec<PartitionInfo>, Error> {
        DynProducer::partitions_for(self, topic).await
    }

    fn metrics(&self) -> MetricsView {
        DynProducer::metrics(self)
    }

    fn close(&self) -> impl Future<Output = Result<(), Error>> + Send {
        DynProducer::close(self)
    }

    fn close_with_timeout(&self, timeout: Duration) -> impl Future<Output = Result<(), Error>> + Send {
        DynProducer::close_with_timeout(self, timeout)
    }
}

/// The non-blocking send of either producer behind one `dyn` handle: a
/// [`DynProducer`] with [`KafkaProducer::try_send`] beside its methods.
///
/// There is no Java counterpart (DoD #7). [`KafkaProducer::try_send`] has none
/// either — Java's `send` always blocks for up to `max.block.ms` — and it is an
/// inherent method rather than a [`Producer`] one, because only `KafkaProducer`
/// has pre-append wait points to skip. The C FFI, though, reaches the producer
/// it wraps only through a `dyn` handle (see [`DynProducer`]), and its
/// non-blocking send entry point needs the fast path of the real producer and
/// the `send` of the mock through that same handle. This trait is that
/// handle's type: [`try_send`](Self::try_send) is the real producer's
/// `try_send`, and the mock's `send_with_callback`, which has no metadata or
/// buffer wait to skip, reported as [`TrySendOutcome::Accepted`]. It cannot be a method of `DynProducer`: that
/// trait's blanket impl covers every [`Producer`], and a `Producer` has no
/// `try_send` to forward to. Crate-internal, and only the `ffi` feature names
/// it.
#[cfg(feature = "ffi")]
pub(crate) trait DynTrySend<K, V>: DynProducer<K, V> {
    /// See [`KafkaProducer::try_send`].
    fn try_send<'a>(
        &'a self,
        record: ProducerRecord<K, V>,
        callback: Option<Box<dyn Callback>>,
    ) -> BoxFuture<'a, Result<TrySendOutcome, Error>>
    where
        K: 'a,
        V: 'a;

    /// [`Producer::send_with_callback`], its future pinned on this method's
    /// stack frame and handed to `drive`, which runs it to completion: a
    /// caller that blocks on the send (the C binding's blocking send) reaches
    /// the producer's own future through the `dyn` handle without the box of
    /// [`DynProducer::send_with_callback`], one allocation fewer per record.
    fn drive_send_with_callback<'a>(
        &'a self,
        record: ProducerRecord<K, V>,
        callback: Option<Box<dyn Callback>>,
        drive: &mut dyn FnMut(PinnedSend<'_>) -> Result<KafkaFuture<RecordMetadata>, Error>,
    ) -> Result<KafkaFuture<RecordMetadata>, Error>
    where
        K: 'a,
        V: 'a;

    /// [`Self::drive_send_with_callback`] for a producer whose key and value
    /// serializers both pass the bytes through unchanged: `key_bytes` and
    /// `value_bytes` read the key and the value as their serialized bytes, so the send runs no serializer
    /// (`KafkaProducer::send_serialized_record`). The record is the caller's,
    /// only read. A producer with a custom partitioner, which takes the typed
    /// key and value, and the mock send a clone of it through
    /// [`Self::drive_send_with_callback`].
    fn drive_send_serialized_with_callback<'a>(
        &'a self,
        record: &ProducerRecord<K, V>,
        key_bytes: for<'x> fn(&'x K) -> Option<&'x [u8]>,
        value_bytes: for<'x> fn(&'x V) -> Option<&'x [u8]>,
        callback: Option<RecordCallback>,
        drive: &mut dyn FnMut(PinnedSend<'_>) -> Result<KafkaFuture<RecordMetadata>, Error>,
    ) -> Result<KafkaFuture<RecordMetadata>, Error>
    where
        K: Clone + 'a,
        V: Clone + 'a;

    /// Whether [`Self::drive_send_serialized_with_callback`] hands its driver
    /// the future of `KafkaProducer::send_serialized_record`: a `KafkaProducer` with
    /// no custom partitioner. That future calls no serializer or partitioner
    /// and waits only behind `first_poll::before_wait`, so its driver may
    /// poll it first outside the runtime (`first_poll::poll_once`).
    fn sends_serialized_directly(&self) -> bool;

    /// Whether this producer has a sender task that no close has stopped: a
    /// `KafkaProducer` not closed yet. What the C binding's `destroy` leaves
    /// running closes such a producer before dropping it. The mock has no
    /// sender.
    fn has_unclosed_sender(&self) -> bool;

    /// See [`KafkaProducer::join_unjoined_sender`]; the mock has no sender.
    fn join_unjoined_sender(&self) -> BoxFuture<'_, ()>;

    /// See [`KafkaProducer::sender_stopped`]; `None` for the mock, which has
    /// no sender task.
    fn sender_stopped(&self) -> Option<tokio_util::sync::CancellationToken>;

    /// `commitTransaction` (`committed`) or `abortTransaction`, up to the
    /// completion of its EndTxn result: for a `KafkaProducer`
    /// [`KafkaProducer::end_transaction_completed`], whose result the C binding
    /// acknowledges with [`Self::acknowledge_end_transaction`] once the C
    /// delivery callbacks reported; the mock's operation, which has no such
    /// wait, ends here.
    fn end_transaction<'a>(&'a self, committed: bool) -> BoxFuture<'a, Result<EndTransaction, Error>>;

    /// See [`KafkaProducer::acknowledge_end_transaction`].
    fn acknowledge_end_transaction(&self, completed: &EndTransactionWait) -> Result<(), Error>;
}

/// How far [`DynTrySend::end_transaction`] went.
///
/// No Java counterpart (DoD #7), as [`EndTransactionWait`].
#[cfg(feature = "ffi")]
pub(crate) enum EndTransaction {
    /// The operation is over (the mock's).
    Ended,
    /// The result completed and waits to be acknowledged.
    Completed(EndTransactionWait),
}

#[cfg(feature = "ffi")]
impl<K, V> DynTrySend<K, V> for KafkaProducer<K, V>
where
    K: Send + Sync,
    V: Send + Sync,
{
    fn try_send<'a>(
        &'a self,
        record: ProducerRecord<K, V>,
        callback: Option<Box<dyn Callback>>,
    ) -> BoxFuture<'a, Result<TrySendOutcome, Error>>
    where
        K: 'a,
        V: 'a,
    {
        Box::pin(KafkaProducer::try_send(self, record, callback.map(RecordCallback::Boxed)))
    }

    fn drive_send_with_callback<'a>(
        &'a self,
        record: ProducerRecord<K, V>,
        callback: Option<Box<dyn Callback>>,
        drive: &mut dyn FnMut(PinnedSend<'_>) -> Result<KafkaFuture<RecordMetadata>, Error>,
    ) -> Result<KafkaFuture<RecordMetadata>, Error>
    where
        K: 'a,
        V: 'a,
    {
        drive(std::pin::pin!(Producer::send_with_callback(self, record, callback)))
    }

    fn drive_send_serialized_with_callback<'a>(
        &'a self,
        record: &ProducerRecord<K, V>,
        key_bytes: for<'x> fn(&'x K) -> Option<&'x [u8]>,
        value_bytes: for<'x> fn(&'x V) -> Option<&'x [u8]>,
        callback: Option<RecordCallback>,
        drive: &mut dyn FnMut(PinnedSend<'_>) -> Result<KafkaFuture<RecordMetadata>, Error>,
    ) -> Result<KafkaFuture<RecordMetadata>, Error>
    where
        K: Clone + 'a,
        V: Clone + 'a,
    {
        if self.has_partitioner() {
            return DynTrySend::drive_send_with_callback(
                self,
                record.clone(),
                callback.map(RecordCallback::into_boxed),
                drive,
            );
        }
        drive(std::pin::pin!(self.send_serialized_record(
            record,
            key_bytes,
            value_bytes,
            callback
        )))
    }

    fn sends_serialized_directly(&self) -> bool {
        !self.has_partitioner()
    }

    fn has_unclosed_sender(&self) -> bool {
        self.is_running()
    }

    fn join_unjoined_sender(&self) -> BoxFuture<'_, ()> {
        Box::pin(KafkaProducer::join_unjoined_sender(self))
    }

    fn sender_stopped(&self) -> Option<tokio_util::sync::CancellationToken> {
        Some(KafkaProducer::sender_stopped(self))
    }

    fn end_transaction<'a>(&'a self, committed: bool) -> BoxFuture<'a, Result<EndTransaction, Error>> {
        Box::pin(async move { self.end_transaction_completed(committed).await.map(EndTransaction::Completed) })
    }

    fn acknowledge_end_transaction(&self, completed: &EndTransactionWait) -> Result<(), Error> {
        KafkaProducer::acknowledge_end_transaction(self, completed)
    }
}

/// The mock has no metadata or buffer wait — its `send_with_callback` awaits only
/// the serializers, then records the send under its own lock — so its
/// non-blocking send is its send, always `Accepted`.
#[cfg(feature = "ffi")]
impl<K, V> DynTrySend<K, V> for MockProducer<K, V>
where
    K: Send + Sync,
    V: Send + Sync,
{
    fn try_send<'a>(
        &'a self,
        record: ProducerRecord<K, V>,
        callback: Option<Box<dyn Callback>>,
    ) -> BoxFuture<'a, Result<TrySendOutcome, Error>>
    where
        K: 'a,
        V: 'a,
    {
        Box::pin(async move {
            Producer::send_with_callback(self, record, callback)
                .await
                .map(TrySendOutcome::Accepted)
        })
    }

    fn drive_send_with_callback<'a>(
        &'a self,
        record: ProducerRecord<K, V>,
        callback: Option<Box<dyn Callback>>,
        drive: &mut dyn FnMut(PinnedSend<'_>) -> Result<KafkaFuture<RecordMetadata>, Error>,
    ) -> Result<KafkaFuture<RecordMetadata>, Error>
    where
        K: 'a,
        V: 'a,
    {
        drive(std::pin::pin!(Producer::send_with_callback(self, record, callback)))
    }

    fn drive_send_serialized_with_callback<'a>(
        &'a self,
        record: &ProducerRecord<K, V>,
        _key_bytes: for<'x> fn(&'x K) -> Option<&'x [u8]>,
        _value_bytes: for<'x> fn(&'x V) -> Option<&'x [u8]>,
        callback: Option<RecordCallback>,
        drive: &mut dyn FnMut(PinnedSend<'_>) -> Result<KafkaFuture<RecordMetadata>, Error>,
    ) -> Result<KafkaFuture<RecordMetadata>, Error>
    where
        K: Clone + 'a,
        V: Clone + 'a,
    {
        DynTrySend::drive_send_with_callback(self, record.clone(), callback.map(RecordCallback::into_boxed), drive)
    }

    fn sends_serialized_directly(&self) -> bool {
        false
    }

    fn has_unclosed_sender(&self) -> bool {
        false
    }

    fn join_unjoined_sender(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn sender_stopped(&self) -> Option<tokio_util::sync::CancellationToken> {
        None
    }

    fn end_transaction<'a>(&'a self, committed: bool) -> BoxFuture<'a, Result<EndTransaction, Error>> {
        Box::pin(async move {
            match committed {
                true => Producer::commit_transaction(self).await,
                false => Producer::abort_transaction(self).await,
            }
            .map(|()| EndTransaction::Ended)
        })
    }

    /// Never called: the mock's [`Self::end_transaction`] ends the operation.
    fn acknowledge_end_transaction(&self, _completed: &EndTransactionWait) -> Result<(), Error> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::producer::MockProducer;
    use std::sync::Arc;

    fn record(value: &str) -> ProducerRecord<String, String> {
        ProducerRecord::with_key("topic".to_string(), Some("key".to_string()), Some(value.to_string()))
    }

    /// The mock's non-blocking send is its send: it has no wait to skip, so
    /// through the `dyn` handle every record is `Accepted` and lands in its
    /// history.
    #[cfg(feature = "ffi")]
    #[tokio::test]
    async fn test_mock_try_send_is_always_accepted() {
        let mock = MockProducer::<String, String>::with_auto_complete(true);
        let producer: &dyn DynTrySend<String, String> = &mock;

        let outcome = producer.try_send(record("value"), None).await.expect("try_send");

        let future = match outcome {
            TrySendOutcome::Accepted(future) => future,
            other => panic!("expected Accepted, got {other:?}"),
        };
        assert_eq!(future.get().await.expect("metadata").offset(), 0);
        assert_eq!(mock.history().len(), 1);
    }

    async fn send_through_generic<P: Producer<String, String> + ?Sized>(producer: &P, value: &str) -> i64 {
        let future = Producer::send(producer, record(value)).await.expect("send");
        future.get().await.expect("metadata").offset()
    }

    #[tokio::test]
    async fn test_different_producers_in_one_vec() {
        let auto = MockProducer::<String, String>::with_auto_complete(true);
        let manual = MockProducer::<String, String>::with_auto_complete(false);
        let producers: Vec<&dyn DynProducer<String, String>> = vec![&auto, &manual];

        for (index, producer) in producers.iter().enumerate() {
            DynProducer::send(*producer, record(&format!("value{index}")))
                .await
                .expect("send");
        }

        assert_eq!(vec![record("value0")], auto.history());
        assert_eq!(vec![record("value1")], manual.history());
        assert!(manual.complete_next(), "the manual mock still holds the uncompleted send");
    }

    #[tokio::test]
    async fn test_boxed_producers_in_one_vec() {
        let producers: Vec<Box<dyn DynProducer<String, String>>> = vec![
            Box::new(MockProducer::<String, String>::with_auto_complete(true)),
            Box::new(MockProducer::<String, String>::with_auto_complete(true)),
        ];

        for producer in &producers {
            let future = DynProducer::send(&**producer, record("value0")).await.expect("send");
            assert!(future.is_done(), "an auto-complete mock completes the send immediately");
            DynProducer::flush(&**producer).await.expect("flush");
        }
    }

    #[tokio::test]
    async fn test_dyn_producer_is_a_producer() {
        let boxed: Box<dyn DynProducer<String, String>> =
            Box::new(MockProducer::<String, String>::with_auto_complete(true));

        assert_eq!(0, send_through_generic(&*boxed, "value0").await);
        assert_eq!(1, send_through_generic(&*boxed, "value1").await);
    }

    #[test]
    fn test_errors_pass_through_unchanged() {
        let mock = MockProducer::<String, String>::with_auto_complete(true);
        let as_dyn: &dyn DynProducer<String, String> = &mock;

        let error = DynProducer::begin_transaction(as_dyn).expect_err("begin_transaction before init_transactions");
        let expected = Producer::begin_transaction(&mock).expect_err("same call on the mock itself");
        assert_eq!(expected.to_string(), error.to_string());
    }

    #[tokio::test]
    async fn test_dyn_producer_futures_can_be_spawned() {
        let shared: Arc<dyn DynProducer<String, String>> =
            Arc::new(MockProducer::<String, String>::with_auto_complete(true));
        let task = tokio::spawn({
            let shared = shared.clone();
            async move { DynProducer::send(&*shared, record("value0")).await.map(|_| ()) }
        });
        task.await.expect("join").expect("send");
    }
}
