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

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Performance.Tests;
using Confluent.Kafka.Producer;

using Xunit;
using Xunit.Abstractions;

using KafkaTimeoutException = Confluent.Kafka.Common.Errors.TimeoutException;

namespace Confluent.Kafka.IntegrationTests;

/// <summary>
/// The calls made from inside a delivery callback that runs on the producer's own thread, where the core completes an
/// acknowledged record: on <see cref="KafkaProducer{TKey, TValue}"/>, <c>Flush</c> is refused with Java's message,
/// <c>PartitionsFor</c> and a transaction call end after <c>max.block.ms</c> with Kafka's <c>TimeoutException</c>, and
/// <c>Close</c> closes as for a zero timeout. On <see cref="AsyncKafkaProducer{TKey, TValue}"/>, a commit or an abort
/// waits for a running <see cref="IAsyncCallback"/>, and one made from inside it, after an <c>await</c>, ends after
/// <c>max.block.ms</c>. A unit test cannot reach the producer's thread without a broker.
/// </summary>
[Collection(BrokerCollection.Name)]
public sealed class ProducerInCallbackBrokerTests
{
    private const int MaxBlockMs = 1000;

    private const string FlushMessage =
        "KafkaProducer.flush() invocation inside a callback is not permitted because it may lead to deadlock.";

    private const string CloseOverride =
        "Overriding close timeout 9223372036854775807 ms to 0 ms in order to prevent useless blocking due to " +
        "self-join. This means you have incorrectly invoked close with a non-zero timeout from the producer call-back.";

    private static readonly TimeSpan s_deadline = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan s_settle = TimeSpan.FromMilliseconds(500);

    private readonly KafkaBrokerFixture _broker;
    private readonly ITestOutputHelper _output;

    public ProducerInCallbackBrokerTests(KafkaBrokerFixture broker, ITestOutputHelper output)
    {
        _broker = broker;
        _output = output;
    }

    [SkippableFact]
    public async Task Flush_FromADeliveryCallbackOnTheProducersThread_ThrowsJavasDeadlockMessage()
    {
        string topic = await TopicAsync();
        using KafkaProducer<byte[], byte[]> producer = Sync(Configs());
        Exception? refused = null;
        string? callbackThread = "unset";
        ProbeCallback callback = new ProbeCallback(() =>
        {
            callbackThread = Thread.CurrentThread.Name;
            refused = Catch(producer.Flush);
        });

        _ = producer.Send(Record(topic), callback).Get(s_deadline);

        Assert.True(callback.WaitDone(s_deadline), "the delivery callback never ran");
        // The core's I/O task, a native thread.
        Assert.Null(callbackThread);
        KafkaException error = Assert.IsType<KafkaException>(refused);
        Assert.Equal(FlushMessage, error.Message);
        Assert.Null(error.InnerException);
    }

    [SkippableFact]
    public async Task PartitionsFor_FromADeliveryCallbackOnTheProducersThread_EndsAfterMaxBlockMs()
    {
        string topic = await TopicAsync();
        string unknown = "dotnet-in-callback-unknown-" + Unique();
        using KafkaProducer<byte[], byte[]> producer = Sync(Configs());
        Exception? timedOut = null;
        long elapsedMs = 0;
        ProbeCallback callback = new ProbeCallback(() =>
        {
            Stopwatch elapsed = Stopwatch.StartNew();
            timedOut = Catch(() => producer.PartitionsFor(unknown));
            elapsedMs = elapsed.ElapsedMilliseconds;
        });

        _ = producer.Send(Record(topic), callback).Get(s_deadline);

        Assert.True(callback.WaitDone(s_deadline), "the delivery callback never ran");
        KafkaTimeoutException error = Assert.IsType<KafkaTimeoutException>(timedOut);
        Assert.InRange(elapsedMs, MaxBlockMs - 50, (long)s_deadline.TotalMilliseconds);
    }

    [SkippableFact]
    public async Task CommitTransaction_FromADeliveryCallbackOnTheProducersThread_EndsAfterMaxBlockMs()
    {
        string topic = await TopicAsync();
        using KafkaProducer<byte[], byte[]> producer = Sync(TransactionalConfigs());
        producer.InitTransactions();
        producer.BeginTransaction();
        Exception? timedOut = null;
        long elapsedMs = 0;
        ProbeCallback callback = new ProbeCallback(() =>
        {
            Stopwatch elapsed = Stopwatch.StartNew();
            timedOut = Catch(producer.CommitTransaction);
            elapsedMs = elapsed.ElapsedMilliseconds;
        });

        _ = producer.Send(Record(topic), callback);

        Assert.True(callback.WaitDone(s_deadline), "the delivery callback never ran");
        KafkaTimeoutException error = Assert.IsType<KafkaTimeoutException>(timedOut);
        Assert.Equal(
            $"Timeout expired after {MaxBlockMs}ms while awaiting EndTxn(true) from a send() callback, which blocks " +
            "the producer's completion thread",
            error.Message);
        Assert.InRange(elapsedMs, MaxBlockMs - 50, (long)s_deadline.TotalMilliseconds);
    }

    [SkippableFact]
    public async Task Close_FromADeliveryCallbackOnTheProducersThread_ClosesAsForAZeroTimeout()
    {
        string topic = await TopicAsync();
        KafkaProducer<byte[], byte[]> producer = Sync(Configs());
        using CloseTraceListener trace = new CloseTraceListener();
        long closeMs = -1;
        ProbeCallback callback = new ProbeCallback(() =>
        {
            trace.Thread = Environment.CurrentManagedThreadId;
            Stopwatch elapsed = Stopwatch.StartNew();
            producer.Close();
            closeMs = elapsed.ElapsedMilliseconds;
        });
        try
        {
            _ = producer.Send(Record(topic), callback);

            Assert.True(callback.WaitDone(s_deadline), "the delivery callback never ran");
            Assert.InRange(closeMs, 0, MaxBlockMs);
            Assert.Equal(CloseOverride, Assert.Single(trace.Lines()));
            IllegalStateException closed = Assert.IsType<IllegalStateException>(Catch(() => producer.Send(Record(topic))));
            Assert.Equal("Cannot perform operation after producer has been closed", closed.Message);
        }
        finally
        {
            producer.Dispose();
        }
    }

    [SkippableTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CommitOrAbort_WaitsForARunningAsyncCallback(bool commit)
    {
        string topic = await TopicAsync();
        await using AsyncKafkaProducer<byte[], byte[]> producer = await AsyncKafkaProducer<byte[], byte[]>.Create(
            TransactionalConfigs(), new AsyncByteArraySerializer(), new AsyncByteArraySerializer());
        await producer.InitTransactions();
        await producer.BeginTransaction();
        TaskCompletionSource<bool> release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        GatedAsyncCallback callback = new GatedAsyncCallback(release.Task);

        AsyncKafkaFuture<RecordMetadata> future = await producer.Send(Record(topic), callback);
        Assert.True(callback.WaitStarted(s_deadline), "the async callback never started");
        Task ending = commit ? producer.CommitTransaction() : producer.AbortTransaction();
        _ = await Task.WhenAny(ending, Task.Delay(s_settle));

        Assert.False(ending.IsCompleted, "the transaction ended while its record's async callback still ran");
        Assert.False(future.IsDone(), "the record's future completed before its async callback ended");
        release.SetResult(true);
        await ending.WaitAsync(s_deadline);
        Assert.True(future.IsDone());
    }

    [SkippableFact]
    public async Task CommitTransaction_FromAnAsyncCallbackAfterAnAwait_EndsAfterMaxBlockMs()
    {
        string topic = await TopicAsync();
        await using AsyncKafkaProducer<byte[], byte[]> producer = await AsyncKafkaProducer<byte[], byte[]>.Create(
            TransactionalConfigs(), new AsyncByteArraySerializer(), new AsyncByteArraySerializer());
        await producer.InitTransactions();
        await producer.BeginTransaction();
        Exception? timedOut = null;
        long elapsedMs = 0;
        TaskCompletionSource<bool> done = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        AfterAwait callback = new AfterAwait(async () =>
        {
            Stopwatch elapsed = Stopwatch.StartNew();
            try
            {
                await producer.CommitTransaction();
            }
            catch (Exception failure)
            {
                timedOut = failure;
            }

            elapsedMs = elapsed.ElapsedMilliseconds;
            done.SetResult(true);
        });

        _ = await producer.Send(Record(topic), callback);

        await done.Task.WaitAsync(s_deadline);
        KafkaTimeoutException error = Assert.IsType<KafkaTimeoutException>(timedOut);
        Assert.Equal(
            $"Timeout expired after {MaxBlockMs}ms while awaiting EndTxn(true) from an async send() callback, whose " +
            "own report it waits for",
            error.Message);
        Assert.InRange(elapsedMs, MaxBlockMs - 50, (long)s_deadline.TotalMilliseconds);
    }

    [SkippableFact]
    public async Task Close_FromACallbackInsideAsyncSend_ClosesTheProducer()
    {
        string topic = await TopicAsync();
        Dictionary<string, object?> configs = Configs();
        configs["max.request.size"] = "1024";
        AsyncKafkaProducer<byte[], byte[]> producer = await AsyncKafkaProducer<byte[], byte[]>.Create(
            configs, new AsyncByteArraySerializer(), new AsyncByteArraySerializer());
        try
        {
            // The topic's metadata cached, a record too large is refused inside the send, on the caller's thread.
            _ = await (await producer.Send(Record(topic))).Get().WaitAsync(s_deadline);
            int sendThread = -1;
            int callbackThread = -1;
            Exception? refusal = null;
            bool closeCompleted = false;
            ProbeCallback callback = new ProbeCallback(() =>
            {
                callbackThread = Environment.CurrentManagedThreadId;
                closeCompleted = producer.Close().Wait(s_deadline);
            });
            ProducerRecord<byte[], byte[]> large =
                new ProducerRecord<byte[], byte[]>(topic, value: new byte[4096], key: null, partition: 0);

            sendThread = Environment.CurrentManagedThreadId;
            ValueTask<AsyncKafkaFuture<RecordMetadata>> stage = producer.Send(large, callback, CancellationToken.None);
            try
            {
                AsyncKafkaFuture<RecordMetadata> future = await stage;
                refusal = await Record(() => future.Get());
            }
            catch (Exception failure)
            {
                refusal = failure;
            }

            Assert.True(callback.WaitDone(s_deadline), "the delivery callback never ran");
            Assert.Equal(sendThread, callbackThread);
            Assert.True(closeCompleted, "Close inside Send did not complete");
            Assert.NotNull(refusal);
            IllegalStateException closed =
                Assert.IsType<IllegalStateException>(Catch(() => _ = producer.Send(Record(topic))));
            Assert.Equal("Cannot perform operation after producer has been closed", closed.Message);
        }
        finally
        {
            await producer.DisposeAsync().AsTask().WaitAsync(s_deadline);
        }
    }

    private static async Task<Exception?> Record(Func<Task> action)
    {
        try
        {
            await action();
            return null;
        }
        catch (Exception failure)
        {
            return failure;
        }
    }

    private static KafkaProducer<byte[], byte[]> Sync(Dictionary<string, object?> configs) =>
        KafkaProducer<byte[], byte[]>.Create(configs, Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer());

    private static ProducerRecord<byte[], byte[]> Record(string topic) =>
        new ProducerRecord<byte[], byte[]>(topic, value: Encoding.UTF8.GetBytes("v"), key: null, partition: 0);

    private static Exception? Catch(Action action)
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

    private static string Unique() => Guid.NewGuid().ToString("N").Substring(0, 12);

    private async Task<string> TopicAsync()
    {
        await _broker.EnsureStartedAsync(_output);
        string topic = "dotnet-in-callback-" + Unique();
        await _broker.CreateTopicAsync(topic, partitions: 1);
        return topic;
    }

    private Dictionary<string, object?> Configs() => new Dictionary<string, object?>
    {
        ["bootstrap.servers"] = _broker.ExternalBootstrap!,
        ["max.block.ms"] = MaxBlockMs.ToString(CultureInfo.InvariantCulture),
    };

    private Dictionary<string, object?> TransactionalConfigs()
    {
        Dictionary<string, object?> configs = Configs();
        configs["transactional.id"] = "dotnet-in-callback-txn-" + Unique();
        return configs;
    }

    /// <summary>Runs its body once, on whatever thread delivers the record, and records a throw.</summary>
    private sealed class ProbeCallback : ICallback
    {
        private readonly Action _body;
        private readonly ManualResetEventSlim _done = new ManualResetEventSlim();

        internal ProbeCallback(Action body) => _body = body;

        public void OnCompletion(RecordMetadata metadata, Exception? exception)
        {
            try
            {
                _body();
            }
            finally
            {
                _done.Set();
            }
        }

        internal bool WaitDone(TimeSpan timeout) => _done.Wait(timeout);
    }

    /// <summary>An async callback whose task ends when the gate does.</summary>
    private sealed class GatedAsyncCallback : IAsyncCallback
    {
        private readonly Task _gate;
        private readonly ManualResetEventSlim _started = new ManualResetEventSlim();

        internal GatedAsyncCallback(Task gate) => _gate = gate;

        public Task OnCompletion(RecordMetadata metadata, Exception? exception)
        {
            _started.Set();
            return _gate;
        }

        internal bool WaitStarted(TimeSpan timeout) => _started.Wait(timeout);
    }

    /// <summary>An async callback that runs its body after its first <c>await</c>.</summary>
    private sealed class AfterAwait : IAsyncCallback
    {
        private readonly Func<Task> _body;

        internal AfterAwait(Func<Task> body) => _body = body;

        public async Task OnCompletion(RecordMetadata metadata, Exception? exception)
        {
            await Task.Yield();
            await _body();
        }
    }

    /// <summary>Records the close-override warnings written on one thread.</summary>
    private sealed class CloseTraceListener : TraceListener
    {
        private readonly ConcurrentQueue<(int Thread, string Line)> _lines = new ConcurrentQueue<(int Thread, string Line)>();

        internal CloseTraceListener() => Trace.Listeners.Add(this);

        internal int Thread { get; set; } = -1;

        internal List<string> Lines()
        {
            List<string> lines = new List<string>();
            foreach ((int thread, string line) in _lines)
            {
                if (thread == Thread)
                {
                    lines.Add(line);
                }
            }

            return lines;
        }

        public override void TraceEvent(TraceEventCache? eventCache, string source, TraceEventType eventType, int id, string? message) =>
            Record(message);

        public override void TraceEvent(
            TraceEventCache? eventCache, string source, TraceEventType eventType, int id, string? format, params object?[]? args) =>
            Record(args is null || format is null ? format : string.Format(CultureInfo.InvariantCulture, format, args));

        public override void Write(string? message)
        {
        }

        public override void WriteLine(string? message)
        {
        }

        protected override void Dispose(bool disposing)
        {
            Trace.Listeners.Remove(this);
            base.Dispose(disposing);
        }

        private void Record(string? message)
        {
            if (message is not null && message.StartsWith("Overriding close timeout", StringComparison.Ordinal))
            {
                _lines.Enqueue((Environment.CurrentManagedThreadId, message));
            }
        }
    }
}
