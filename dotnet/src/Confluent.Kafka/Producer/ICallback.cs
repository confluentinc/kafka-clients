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

using System;
using Confluent.Kafka.Common;

namespace Confluent.Kafka.Producer;

/// <summary>
/// The callback of a record send, Java's <c>org.apache.kafka.clients.producer.Callback</c>. Pass it to
/// <see cref="IProducer{TKey, TValue}.Send(ProducerRecord{TKey, TValue}, ICallback)"/> or
/// <see cref="IAsyncProducer{TKey, TValue}.Send(ProducerRecord{TKey, TValue}, ICallback, System.Threading.CancellationToken)"/>,
/// which still return the record's future, as Java's <c>send(ProducerRecord, Callback)</c> does.
/// </summary>
/// <remarks>
/// <para>
/// <b>Thread.</b> It runs on the producer's completion thread, on both surfaces, as Java's runs on the
/// producer's I/O thread: one producer's callbacks never overlap, and a slow callback delays every other
/// completion of that producer. A callback still pending when the producer closes runs on the thread that
/// closes it. On <c>KafkaProducer</c> and <c>AsyncKafkaProducer</c>, for a record whose serializer threw an
/// <see cref="Common.Errors.ApiException"/>, it runs inside <c>Send</c>, on the caller's thread, or, on
/// <c>AsyncKafkaProducer</c> behind an awaited serializer, on the thread that ended the serialization, as Java's
/// <c>doSend</c> runs it; the mocks rethrow that exception from <c>Send</c>, or, on <c>AsyncMockProducer</c>
/// behind an awaited serializer, end the first stage with it, as Java's <c>MockProducer</c> throws it. An
/// instance shared across producers can run on several threads at once, so it must be thread-safe.
/// </para>
/// <para>
/// <b>Order.</b> It runs before the record's future completes, as in Java.
/// </para>
/// <para>
/// <b>Which records fire it.</b> Every record the producer accepted fires it exactly once, on success or
/// failure, also when the wait on its future was abandoned, with one case left out, as in Java and Python:
/// a record whose batch a produce response did not complete, still in flight when a graceful <c>Close</c>
/// ends, is dropped by the producer without a delivery, so it fires nothing and its future never completes.
/// On <c>KafkaProducer</c> and <c>AsyncKafkaProducer</c>, a record the producer refuses before appending it with an
/// <see cref="Common.Errors.ApiException"/> (its
/// topic's metadata not found within <c>max.block.ms</c>, a record larger than <c>max.request.size</c>) fires it
/// once and fails its future, as in Java, but later, on the completion thread: when <c>Send</c> returns, or the
/// asynchronous <c>Send</c>'s first stage completes, the callback may not have run yet and the future may not be
/// done, and a running callback delays both, where Java runs it inside <c>send</c> and returns a future already
/// done. A serializer's <see cref="Common.Errors.ApiException"/> there fires it where <b>Thread</b> (above) says. On
/// the mocks, a send exception set with <c>SendException</c>, an <see cref="Common.Errors.ApiException"/>
/// included, fires nothing: <c>MockProducer</c>'s <c>Send</c> throws it and <c>AsyncMockProducer</c>'s
/// <c>Send</c> ends its first stage with it, as Java's <c>MockProducer.send</c> throws it. Any other refusal before
/// the append fires nothing: the synchronous <c>Send</c> throws, and the asynchronous <c>Send</c>'s first stage
/// faults. An error from <c>Send</c> does not prove that the callback will
/// not fire: a record that reached the accumulator before the send failed (a transactional
/// producer's send outside a transaction) still fires it once. A record that <c>Close</c> fails while it
/// waits for metadata ("Producer closed while send in progress") or buffer memory ("Producer closed while
/// allocating memory") fires nothing, as in Java.
/// </para>
/// <para>
/// <b>Inside it.</b> Sending again is supported. <c>Get()</c> on the record's own future never returns, as
/// in Java; <c>Get(TimeSpan)</c> and <c>Get(CancellationToken)</c> end as usual. <c>Close</c> closes with a
/// zero timeout and returns at once, as Java's does. On <see cref="KafkaProducer{TKey, TValue}"/> and
/// <see cref="AsyncKafkaProducer{TKey, TValue}"/>, <c>Flush</c> writes Java's "may lead to deadlock" message to
/// <see cref="System.Diagnostics.Trace"/> as an error, as Java logs it, and throws it as a
/// <see cref="KafkaException"/>, and <c>PartitionsFor</c>, whose wait is queued behind the callback, ends
/// after <c>max.block.ms</c> with a retriable <see cref="KafkaException"/>.
/// </para>
/// <para>
/// <b>Throwing.</b> An exception it throws is reported to the producer, which logs it, and is written once
/// to <see cref="System.Diagnostics.Trace"/>. It changes neither the record's outcome nor any other record. A
/// throw from the call inside <c>Send</c> leaves <c>Send</c>, as in Java.
/// </para>
/// </remarks>
public interface ICallback
{
    /// <summary>
    /// Java's <c>onCompletion</c>: invoked once, when the record's send completes.
    /// </summary>
    /// <param name="metadata">
    /// The record's metadata. Never <see langword="null"/>: on failure it is Java's placeholder, the
    /// record's topic and partition (or <c>-1</c>), with <c>-1</c> for the offset, the timestamp and the serialized
    /// sizes.
    /// </param>
    /// <param name="exception">
    /// <see langword="null"/> on success; otherwise the exception the record's future fails with, the same
    /// instance.
    /// </param>
    void OnCompletion(RecordMetadata metadata, Exception? exception);
}
