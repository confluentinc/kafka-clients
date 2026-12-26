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
/// <b>Thread.</b> On <c>KafkaProducer</c> and <c>AsyncKafkaProducer</c> it runs where the producer completes the
/// record: on the producer's I/O thread for a record the broker acknowledged or failed, one callback at a time,
/// those of one partition in order, as in Java; inside <c>Send</c>, on the caller's thread, for a record the
/// producer refuses there, as in Java. For a record the asynchronous <c>Send</c> queued and the producer then
/// refuses, it runs on one of the producer's threads, where Java runs it inside <c>send</c>: there it counts as a
/// callback on the producer's thread (<b>Inside it</b>, below). While it runs on the I/O thread, the producer
/// sends and completes nothing else, so it should be fast. On <c>AsyncKafkaProducer</c>, while an
/// <see cref="IAsyncCallback"/>'s task runs or completions wait behind one, it waits behind them and runs on the
/// producer's pump thread, in completion order. On the mocks
/// it runs on the producer's completion thread, and one still pending when the producer closes runs on the
/// thread that closes it. On <c>KafkaProducer</c> and <c>AsyncKafkaProducer</c>, for a record whose serializer threw an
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
/// once and fails its future, as in Java: inside <c>Send</c>, which returns the future already failed, or, for a
/// record the asynchronous <c>Send</c> queued, before its first stage completes; behind a running
/// <see cref="IAsyncCallback"/>, later, on the pump thread. A serializer's
/// <see cref="Common.Errors.ApiException"/> there fires it where <b>Thread</b> (above) says. On the mocks, a send exception set with <c>SendException</c>, an <see cref="Common.Errors.ApiException"/>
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
/// <see cref="KafkaException"/>; <c>PartitionsFor</c> ends after <c>max.block.ms</c> with a retriable
/// <see cref="KafkaException"/>, since what it waits for needs the thread the callback runs on, and a <c>Send</c>
/// that must wait for metadata or buffer memory waits up to <c>max.block.ms</c> for the same reason. A
/// callback run inside a <c>Send</c> that was not itself called from a callback of this producer is not on the
/// producer's thread: there every call behaves as anywhere else, as in Java, and <c>Close</c> closes the producer,
/// which finishes releasing it once that <c>Send</c> returns; inside a <c>Send</c> called from a callback, the
/// rules above still apply, as in Java. One
/// for a record the asynchronous <c>Send</c> queued is on the producer's thread, so the rules above apply there,
/// where Java's calls inside <c>send</c> are ordinary.
/// </para>
/// <para>
/// <b>Throwing.</b> An exception it throws changes neither the record's outcome nor any other record. It is
/// written once to <see cref="System.Diagnostics.Trace"/>, except for a serializer's
/// <see cref="Common.Errors.ApiException"/>, and the producer also logs it on its I/O thread and on the mocks.
/// For a record refused in <c>Send</c> it leaves <c>Send</c>, or ends the asynchronous <c>Send</c>'s first stage,
/// as in Java, unless the callback ran later behind an <see cref="IAsyncCallback"/>: then it is only written to
/// <see cref="System.Diagnostics.Trace"/>.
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
