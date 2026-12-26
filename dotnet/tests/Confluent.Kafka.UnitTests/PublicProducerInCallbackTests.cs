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
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Common;
using Confluent.Kafka.Internal;

using Confluent.Kafka.Producer;
using Xunit;

using static Confluent.Kafka.UnitTests.UnreachableProducers;

using KafkaTimeoutException = Confluent.Kafka.Common.Errors.TimeoutException;

namespace Confluent.Kafka.UnitTests;

/// <summary>
/// The waits called from inside a delivery callback, on <see cref="KafkaProducer{TKey, TValue}"/> and
/// <see cref="AsyncKafkaProducer{TKey, TValue}"/>. The callback is a record's failure on an unreachable broker. On the
/// async producer it runs on a task of the core's, a callback of the producer's: <c>Flush</c> is refused, a
/// queued wait ends after <c>max.block.ms</c>, and <c>Close</c> closes with a 0 ms timeout and tears down after the
/// callback. On the sync producer it runs inside <c>Send</c>, on the caller's thread, as Java's <c>doSend</c> runs it,
/// which is not a callback of the producer's: the calls behave as ordinary calls, and <c>Close</c> closes and tears down
/// once <c>Send</c> returned. The sync producer's in-callback rules are checked against a broker
/// (<c>ProducerInCallbackBrokerTests</c>).
/// </summary>
public sealed class PublicProducerInCallbackTests
{
    private const int MaxBlockMs = 500;

    // The max.block.ms of the cases whose call returns at once: above AtOnceMs, so a call that waits for max.block.ms
    // fails the bound.
    private const int AtOnceMaxBlockMs = 2500;

    // How long a call that returns at once may take: below AtOnceMaxBlockMs and the 5 s close timeout, with room for a
    // slow runner.
    private const int AtOnceMs = 2000;

    private const string FlushMessage =
        "KafkaProducer.flush() invocation inside a callback is not permitted because it may lead to deadlock.";

    private const string CloseOverride =
        "Overriding close timeout {0} ms to 0 ms in order to prevent useless blocking due to " +
        "self-join. This means you have incorrectly invoked close with a non-zero timeout from the producer call-back.";

    private const string Close = "Close";
    private const string CloseWithTimeout = "Close(TimeSpan)";
    private const string CloseWithZeroTimeout = "Close(TimeSpan.Zero)";
    private const string Dispose = "Dispose";

    private static readonly TimeSpan s_closeTimeout = TimeSpan.FromSeconds(5);

    [Theory]
    [InlineData(SyncFlavor)]
    [InlineData(AsyncFlavor)]
    public async Task Flush_FromADeliveryCallback_ThrowsJavasDeadlockMessageOnTheProducersThread_AndFlushesInsideSend(string flavor)
    {
        Exception? refused = null;
        bool faultedInCall = false;
        await Run(
            flavor,
            "in-callback-flush",
            producer =>
            {
                Stopwatch elapsed = Stopwatch.StartNew();
                if (producer is KafkaProducer<byte[], byte[]> sync)
                {
                    refused = Record(() => sync.Flush());
                }
                else
                {
                    Task flush = ((AsyncKafkaProducer<byte[], byte[]>)producer).Flush();
                    faultedInCall = flush.IsFaulted;
                    refused = flush.Exception?.InnerException;
                }

                Assert.True(elapsed.ElapsedMilliseconds < AtOnceMs, $"Flush waited {elapsed.ElapsedMilliseconds} ms");
            },
            maxBlockMs: AtOnceMaxBlockMs);

        if (flavor == SyncFlavor)
        {
            // Inside Send: an ordinary flush, nothing buffered.
            Assert.Null(refused);
            return;
        }

        KafkaException error = Assert.IsType<KafkaException>(refused);
        Assert.Equal(FlushMessage, error.Message);
        Assert.Equal(-1, error.Code);
        Assert.False(error is Common.Errors.RetriableException);
        // Java's KafkaException(String): no cause.
        Assert.Null(error.InnerException);
        Assert.Equal(flavor == AsyncFlavor, faultedInCall);
    }

    [Theory]
    [InlineData(SyncFlavor)]
    [InlineData(AsyncFlavor)]
    public async Task Flush_FromADeliveryCallback_TracesJavasDeadlockMessageOnTheProducersThread_AndNothingInsideSend(string flavor)
    {
        using TraceCapture trace = new TraceCapture(FlushMessage);
        int flushThread = -1;
        await Run(
            flavor,
            "in-callback-flush-trace",
            producer =>
            {
                flushThread = Environment.CurrentManagedThreadId;
                if (producer is KafkaProducer<byte[], byte[]> sync)
                {
                    _ = Record(() => sync.Flush());
                }
                else
                {
                    _ = ((AsyncKafkaProducer<byte[], byte[]>)producer).Flush();
                }
            },
            maxBlockMs: AtOnceMaxBlockMs);

        if (flavor == SyncFlavor)
        {
            Assert.Empty(trace.LinesFrom(flushThread));
            return;
        }

        Assert.Equal(FlushMessage, Assert.Single(trace.LinesFrom(flushThread)));
        Assert.Contains((TraceEventType.Error, FlushMessage), trace.Events());
    }

    [Theory]
    [InlineData(SyncFlavor, "string")]
    [InlineData(SyncFlavor, "int")]
    [InlineData(SyncFlavor, "long")]
    [InlineData(AsyncFlavor, "string")]
    [InlineData(AsyncFlavor, "int")]
    [InlineData(AsyncFlavor, "long")]
    public async Task PartitionsFor_FromADeliveryCallback_EndsAfterMaxBlockMsOnTheProducersThread_AndIsOrdinaryInsideSend(
        string flavor,
        string maxBlockMsType)
    {
        string topic = Topic("in-callback-partitions-for");
        Exception? timedOut = null;
        long elapsedMs = 0;
        object maxBlockMs = maxBlockMsType switch
        {
            "int" => (object)MaxBlockMs,
            "long" => (object)(long)MaxBlockMs,
            _ => MaxBlockMs.ToString(CultureInfo.InvariantCulture),
        };
        await Run(
            flavor,
            "in-callback-partitions-for-vehicle",
            producer =>
            {
                Stopwatch elapsed = Stopwatch.StartNew();
                timedOut = producer is KafkaProducer<byte[], byte[]> sync
                    ? Record(() => sync.PartitionsFor(topic))
                    : Record(() => WaitFor(((AsyncKafkaProducer<byte[], byte[]>)producer).PartitionsFor(topic)));
                elapsedMs = elapsed.ElapsedMilliseconds;
            },
            maxBlockMs: maxBlockMs);

        KafkaTimeoutException error = Assert.IsType<KafkaTimeoutException>(timedOut);
        Assert.Equal(7, error.Code);
        Assert.IsAssignableFrom<Common.Errors.RetriableException>(error);
        Assert.Equal(
            flavor == SyncFlavor
                ? MetadataTimeout(topic, MaxBlockMs)
                : $"Timeout expired after {MaxBlockMs}ms while awaiting the metadata of topic {topic} from a send() " +
                    "callback, which blocks the producer thread it runs on",
            error.Message);
        Assert.InRange(elapsedMs, MaxBlockMs - 50, (long)Deadline.TotalMilliseconds);
    }

    [Theory]
    [InlineData(SyncFlavor, Close)]
    [InlineData(SyncFlavor, CloseWithTimeout)]
    [InlineData(SyncFlavor, CloseWithZeroTimeout)]
    [InlineData(SyncFlavor, Dispose)]
    [InlineData(AsyncFlavor, Close)]
    [InlineData(AsyncFlavor, CloseWithTimeout)]
    [InlineData(AsyncFlavor, CloseWithZeroTimeout)]
    [InlineData(AsyncFlavor, Dispose)]
    public async Task Close_FromADeliveryCallback_ReturnsAtOnce_AndTearsDownAfterTheCallback(
        string flavor,
        string how)
    {
        using TraceCapture trace = new TraceCapture("Overriding close timeout");
        int destroysBeforeTheCallbackReturned = -1;
        int closingThread = -1;
        long closeMs = -1;
        bool closeTaskDone = false;
        object? producerSeen = null;
        TeardownLog? teardowns = null;
        await Run(
            flavor,
            "in-callback-close",
            producer =>
            {
                closingThread = Environment.CurrentManagedThreadId;
                Stopwatch elapsed = Stopwatch.StartNew();
                if (producer is KafkaProducer<byte[], byte[]> sync)
                {
                    switch (how)
                    {
                        case Close:
                            sync.Close();
                            break;
                        case CloseWithTimeout:
                            sync.Close(s_closeTimeout);
                            break;
                        case CloseWithZeroTimeout:
                            sync.Close(TimeSpan.Zero);
                            break;
                        default:
                            sync.Dispose();
                            break;
                    }

                    closeTaskDone = true;
                }
                else
                {
                    AsyncKafkaProducer<byte[], byte[]> async = (AsyncKafkaProducer<byte[], byte[]>)producer;
                    closeTaskDone = how switch
                    {
                        Close => async.Close().IsCompleted,
                        CloseWithTimeout => async.Close(s_closeTimeout).IsCompleted,
                        CloseWithZeroTimeout => async.Close(TimeSpan.Zero).IsCompleted,
                        _ => async.DisposeAsync().IsCompleted,
                    };
                }

                closeMs = elapsed.ElapsedMilliseconds;
                Thread.Sleep(Settle);
                destroysBeforeTheCallbackReturned = teardowns!.Teardowns().Count;
            },
            producer =>
            {
                producerSeen = producer;
                teardowns = WatchTeardown(producer);
            },
            AtOnceMaxBlockMs);

        Assert.True(closeTaskDone, "Close from the callback did not return a completed close");
        Assert.InRange(closeMs, 0, AtOnceMs);
        if (how == CloseWithZeroTimeout || flavor == SyncFlavor)
        {
            Assert.Empty(trace.LinesFrom(closingThread));
        }
        else
        {
            long overridden = how == CloseWithTimeout ? (long)s_closeTimeout.TotalMilliseconds : long.MaxValue;
            Assert.Equal(
                string.Format(CultureInfo.InvariantCulture, CloseOverride, overridden),
                Assert.Single(trace.LinesFrom(closingThread)));
        }

        Assert.True(teardowns!.WaitForATeardown(Deadline), "the teardown never ran after the callback");
        (int _, string? destroyThread) = Assert.Single(teardowns.Teardowns());
        Assert.Equal(flavor == SyncFlavor ? NativeProducer.CompletionThreadName : NativeProducer.PumpThreadName, destroyThread);
        Assert.Equal(0, destroysBeforeTheCallbackReturned);
        Assert.Throws<IllegalStateException>(() => SendAfterClose(producerSeen!));
    }

    private static IReadOnlyList<PartitionInfo> WaitFor(Task<IReadOnlyList<PartitionInfo>> partitions) =>
        partitions.GetAwaiter().GetResult();

    private static Exception? Record(Action action)
    {
        try
        {
            action();
            return null;
        }
        catch (Exception failure)
        {
            return failure;
        }
    }

    private static void SendAfterClose(object producer)
    {
        if (producer is KafkaProducer<byte[], byte[]> sync)
        {
            _ = sync.Send(UnreachableProducers.Record("in-callback-after-close"));
        }
        else
        {
            _ = ((AsyncKafkaProducer<byte[], byte[]>)producer).Send(UnreachableProducers.Record("in-callback-after-close"));
        }
    }

    private static async Task Run(
        string flavor,
        string topicPrefix,
        Action<object> inCallback,
        Action<object>? beforeSend = null,
        object? maxBlockMs = null)
    {
        object maxBlock = maxBlockMs ?? MaxBlockMs.ToString(CultureInfo.InvariantCulture);
        object producer = flavor == SyncFlavor ? Sync(maxBlock) : await Async(maxBlock);
        int callbackThread = -1;
        ProbeCallback callback = new ProbeCallback((_, _) =>
        {
            callbackThread = Environment.CurrentManagedThreadId;
            inCallback(producer);
        });
        try
        {
            beforeSend?.Invoke(producer);
            ProducerRecord<byte[], byte[]> record = UnreachableProducers.Record(Topic(topicPrefix));
            if (producer is KafkaProducer<byte[], byte[]> sync)
            {
                _ = sync.Send(record, callback);
            }
            else
            {
                _ = await TestTimeout.Run(
                    () => ((AsyncKafkaProducer<byte[], byte[]>)producer).Send(record, callback).AsTask(),
                    Deadline);
            }

            Assert.True(callback.WaitDone(Deadline), "the delivery callback never ran");
            Assert.Null(callback.BodyFailure);
            Assert.Equal(1, callback.Calls);
            if (flavor == SyncFlavor)
            {
                // Inside Send, on the caller's thread.
                Assert.Equal(Environment.CurrentManagedThreadId, callbackThread);
            }
            else
            {
                // A task of the core's (the record's own, once it waited for metadata), a native thread.
                Assert.Null(callback.ThreadName);
            }
        }
        finally
        {
            if (producer is KafkaProducer<byte[], byte[]> sync)
            {
                TestTimeout.Run(sync.Dispose, Deadline);
            }
            else
            {
                await TestTimeout.Run(() => ((AsyncKafkaProducer<byte[], byte[]>)producer).DisposeAsync().AsTask(), Deadline);
            }
        }
    }
}
