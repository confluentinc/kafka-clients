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
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Admin;
using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Consumer;
using Confluent.Kafka.Internal;
using Confluent.Kafka.Internal.Interop;
using Confluent.Kafka.Producer;

using Xunit;

namespace Confluent.Kafka.UnitTests;

/// <summary>
/// The garbage collector destroys a client, never its <c>Dispose</c>: a client nothing refers to is destroyed once,
/// closed or not, without blocking the finalizer thread; a record whose future or callback is still owed keeps its
/// producer alive until it completes, and an admin future its client until it is done, as Java's collected client
/// keeps delivering what it holds; a consumer's records and their memory keep nothing alive.
/// </summary>
public sealed class PublicClientCollectionTests
{
    private const BindingFlags Private = BindingFlags.NonPublic | BindingFlags.Instance;

    private const string Topic = "collection-topic";

    private const int MaxBlockMs = 1500;

    private const string ProducerClosed = "Cannot perform operation after producer has been closed";

    private const string ConsumerClosed = "This consumer has already been closed.";

    private static readonly TimeSpan s_deadline = TimeSpan.FromSeconds(30);

    // How long one finalizer pass may take: the destroy never blocks.
    private static readonly TimeSpan s_finalizerBound = TimeSpan.FromSeconds(1);

    private static readonly TopicPartition s_tp0 = new TopicPartition(Topic, 0);

    public static TheoryData<string> Kinds() => new TheoryData<string>
    {
        "producer", "async producer", "consumer", "async consumer", "admin", "async admin",
    };

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task AnIdleClientNeverDisposed_IsDestroyedOnceByTheCollector_WithoutBlockingTheFinalizerThread(string kind)
    {
        DestroyProbe probe = await Abandoned(kind, dispose: false);

        TimeSpan longest = Collect(() => probe.Count > 0);

        Assert.Equal(1, probe.Count);
        Assert.NotEqual(Environment.CurrentManagedThreadId, probe.ThreadId);
        Assert.True(longest < s_finalizerBound, "a finalizer pass took " + longest);
        Collect(() => false, TimeSpan.FromMilliseconds(100));
        Assert.Equal(1, probe.Count);
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task DisposeDestroysNothing_TheCollectorThenDestroysOnce(string kind)
    {
        // Abandoned checks that the Dispose destroyed nothing while the client is still referenced: once it returns,
        // another test's collection may destroy it.
        DestroyProbe probe = await Abandoned(kind, dispose: true);

        TimeSpan longest = Collect(() => probe.Count > 0);

        Assert.Equal(1, probe.Count);
        Assert.True(longest < s_finalizerBound, "a finalizer pass took " + longest);
    }

    [Fact]
    public async Task UsesAfterDispose_ThrowWhatTheyThrewBefore()
    {
        KafkaProducer<byte[], byte[]> producer = UnreachableProducer();
        TestTimeout.Run(producer.Dispose, s_deadline);
        Assert.Equal(ProducerClosed, Assert.Throws<IllegalStateException>(() => producer.Send(Record())).Message);
        Assert.Equal(ProducerClosed, Assert.Throws<IllegalStateException>(() => producer.Flush()).Message);

        AsyncKafkaProducer<byte[], byte[]> asyncProducer = await UnreachableAsyncProducer();
        await TestTimeout.Run(() => asyncProducer.DisposeAsync().AsTask(), s_deadline);
        Assert.Equal(ProducerClosed, Assert.Throws<IllegalStateException>(() => asyncProducer.Send(Record())).Message);

        KafkaConsumer<byte[], byte[]> consumer = UnreachableConsumer();
        TestTimeout.Run(consumer.Dispose, s_deadline);
        Assert.Equal(ConsumerClosed, Assert.Throws<IllegalStateException>(() => consumer.Assignment()).Message);

        IAdmin admin = IAdmin.Create(AdminConfig());
        TestTimeout.Run(admin.Dispose, s_deadline);
        Assert.Throws<IllegalStateException>(() => admin.ListTopics());
    }

    // A record whose future is still owed holds its producer: dropped while the record waits for metadata, the
    // producer is not destroyed before the send failed and its callback ran.
    [Fact]
    public async Task AProducerDroppedWithASendOutstanding_IsNotDestroyedUntilTheSendCompleted()
    {
        (Task<AsyncKafkaFuture<RecordMetadata>> send, DestroyProbe probe, CountingCallback callback) = SendThenDrop();

        TimeSpan longest = Collect(
            () => send.Status == TaskStatus.RanToCompletion && send.Result.IsDone() && callback.Calls > 0,
            check: () =>
            {
                if (callback.Calls == 0)
                {
                    Assert.Equal(0, probe.Count);
                }
            });

        AsyncKafkaFuture<RecordMetadata> record = await send;
        ExecutionException wrapped = await Assert.ThrowsAsync<ExecutionException>(() => record.Get());
        KafkaException failure = Assert.IsAssignableFrom<KafkaException>(wrapped.InnerException);
        Assert.Equal(TimeoutMessage(callback.Topic), failure.Message);
        Assert.Equal(1, callback.Calls);
        Assert.Equal(0, callback.DestroysWhenCalled);
        Collect(() => probe.Count > 0);
        Assert.Equal(1, probe.Count);
        Assert.True(longest < s_finalizerBound, "a finalizer pass took " + longest);
    }

    // The delivery callback alone, with neither the producer nor the send's task kept, keeps the producer until it
    // fired.
    [Fact]
    public void AProducerDroppedWithOnlyADeliveryCallbackOwed_IsNotDestroyedUntilItFired()
    {
        (DestroyProbe probe, CountingCallback callback) = SendWithACallbackThenDropEverything();

        Collect(() => callback.Calls > 0, check: () =>
        {
            if (callback.Calls == 0)
            {
                Assert.Equal(0, probe.Count);
            }
        });

        Assert.Equal(1, callback.Calls);
        Assert.Equal(0, callback.DestroysWhenCalled);
        Assert.IsAssignableFrom<KafkaException>(callback.Exception);
        Collect(() => probe.Count > 0);
        Assert.Equal(1, probe.Count);
    }

    // A callback queued for a client nothing refers to, before its completion thread drains it, is held by the
    // notify hook until it ran: the destroy, which would drop it, comes after. The completion thread is kept busy
    // outside a drain, so only the hook's hold keeps the producer.
    [Fact]
    public void AQueuedCallback_KeepsItsProducerUntilItRan()
    {
        using ManualResetEventSlim release = new ManualResetEventSlim();
        (DestroyProbe probe, CountingCallback callback) = CompleteOnAMockThenDrop(release);

        Collect(() => false, TimeSpan.FromMilliseconds(500));
        Assert.Equal(0, callback.Calls);
        Assert.Equal(0, probe.Count);

        release.Set();
        Collect(() => probe.Count > 0);

        Assert.Equal(1, callback.Calls);
        Assert.Equal(0, callback.DestroysWhenCalled);
        Assert.Equal(1, probe.Count);
    }

    // An admin future not yet done holds its client: dropped while the call waits for a broker, the client is not
    // destroyed before the future failed with the call's timeout.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnAdminClientDroppedWithAFutureOutstanding_IsNotDestroyedUntilTheFutureIsDone(bool async)
    {
        (Func<bool> done, Func<Exception?> failure, DestroyProbe probe) = ListTopicsThenDrop(async);

        Collect(done, check: () =>
        {
            if (!done())
            {
                Assert.Equal(0, probe.Count);
            }
        });

        Assert.IsType<Confluent.Kafka.Common.Errors.TimeoutException>(failure());
        Collect(() => probe.Count > 0);
        Assert.Equal(1, probe.Count);
    }

    // An admin client closed from one of its own callbacks does not wait for the close, whose completion holds nothing,
    // and its drain thread ends with the teardown: the completion runs on the thread pool once the hook announces it,
    // the hook holding the client until then, or, if the client was collected first, through its destroy, which the
    // core refuses while the client owes it. Either way the client is destroyed once.
    [Fact]
    public void AnAdminClientClosedFromItsOwnCallbackThenDropped_IsDestroyedOnce()
    {
        using ManualResetEventSlim closeReturned = new ManualResetEventSlim();
        DestroyProbe probe = CloseFromItsOwnCallbackThenDrop(closeReturned);
        Assert.True(closeReturned.Wait(s_deadline), "the callback's close never returned");

        Collect(() => probe.Count > 0);

        Assert.Equal(1, probe.Count);
        Collect(() => false, TimeSpan.FromMilliseconds(100));
        Assert.Equal(1, probe.Count);
    }

    // A consumer's records and the memory a zero-copy deserializer handed out keep nothing alive: the consumer is
    // collected and destroyed while they are held, and they stay readable.
    [Fact]
    public void AConsumerDropped_WhileItsRecordsAndAZeroCopyValueAreHeld_IsDestroyed_AndTheyStayReadable()
    {
        (ConsumerRecords<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?> records, ReadOnlyMemory<byte> value, DestroyProbe probe) =
            PollThenDrop();

        Collect(() => probe.Count > 0);

        Assert.Equal(1, probe.Count);
        Assert.Equal("value-0", Encoding.UTF8.GetString(value.ToArray()));
        ConsumerRecord<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?> record = Assert.Single(records);
        Assert.Equal("value-0", Encoding.UTF8.GetString(record.Value()!.Value.ToArray()));
        GC.KeepAlive(records);
    }

    private static string TimeoutMessage(string topic) => $"Topic {topic} not present in metadata after {MaxBlockMs} ms.";

    private static ProducerRecord<byte[], byte[]> Record(string topic = Topic) =>
        new ProducerRecord<byte[], byte[]>(topic, value: Encoding.UTF8.GetBytes("v"));

    private static Dictionary<string, object?> ProducerConfig() => new Dictionary<string, object?>
    {
        ["bootstrap.servers"] = "127.0.0.1:1",
        ["max.block.ms"] = MaxBlockMs.ToString(System.Globalization.CultureInfo.InvariantCulture),
    };

    private static Dictionary<string, object?> AdminConfig() => new Dictionary<string, object?>
    {
        ["bootstrap.servers"] = "127.0.0.1:1",
        ["request.timeout.ms"] = "1000",
        ["default.api.timeout.ms"] = "1500",
    };

    private static Dictionary<string, object?> ConsumerConfig() => new Dictionary<string, object?>
    {
        ["bootstrap.servers"] = "127.0.0.1:1",
        ["group.protocol"] = "consumer",
        ["group.id"] = "collection-group",
    };

    private static KafkaProducer<byte[], byte[]> UnreachableProducer() =>
        KafkaProducer<byte[], byte[]>.Create(ProducerConfig(), Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer());

    private static Task<AsyncKafkaProducer<byte[], byte[]>> UnreachableAsyncProducer() =>
        AsyncKafkaProducer<byte[], byte[]>.Create(ProducerConfig(), new AsyncByteArraySerializer(), new AsyncByteArraySerializer());

    private static KafkaConsumer<byte[], byte[]> UnreachableConsumer() =>
        KafkaConsumer<byte[], byte[]>.Create(ConsumerConfig(), Serdes.ByteArray().Deserializer(), Serdes.ByteArray().Deserializer());

    // Not inlined, so the client is unreachable once it returns: only the probe, which the handle holds, is left.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<DestroyProbe> Abandoned(string kind, bool dispose)
    {
        DestroyProbe probe;
        switch (kind)
        {
            case "producer":
                {
                    KafkaProducer<byte[], byte[]> client = UnreachableProducer();
                    probe = DestroyProbe.Attach(client);
                    if (dispose)
                    {
                        TestTimeout.Run(client.Dispose, s_deadline);
                        Assert.Equal(0, probe.Count);
                        GC.KeepAlive(client);
                    }

                    break;
                }

            case "async producer":
                {
                    AsyncKafkaProducer<byte[], byte[]> client = await UnreachableAsyncProducer();
                    probe = DestroyProbe.Attach(client);
                    if (dispose)
                    {
                        await TestTimeout.Run(() => client.DisposeAsync().AsTask(), s_deadline);
                        Assert.Equal(0, probe.Count);
                        GC.KeepAlive(client);
                    }

                    break;
                }

            case "consumer":
                {
                    KafkaConsumer<byte[], byte[]> client = UnreachableConsumer();
                    probe = DestroyProbe.Attach(client);
                    if (dispose)
                    {
                        TestTimeout.Run(client.Dispose, s_deadline);
                        Assert.Equal(0, probe.Count);
                        GC.KeepAlive(client);
                    }

                    break;
                }

            case "async consumer":
                {
                    AsyncKafkaConsumer<byte[], byte[]> client = await AsyncKafkaConsumer<byte[], byte[]>.Create(
                        ConsumerConfig(), new AsyncByteArrayDeserializer(), new AsyncByteArrayDeserializer());
                    probe = DestroyProbe.Attach(client);
                    if (dispose)
                    {
                        await TestTimeout.Run(() => client.DisposeAsync().AsTask(), s_deadline);
                        Assert.Equal(0, probe.Count);
                        GC.KeepAlive(client);
                    }

                    break;
                }

            case "admin":
                {
                    IAdmin client = IAdmin.Create(AdminConfig());
                    probe = DestroyProbe.Attach(client);
                    if (dispose)
                    {
                        TestTimeout.Run(client.Dispose, s_deadline);
                        Assert.Equal(0, probe.Count);
                        GC.KeepAlive(client);
                    }

                    break;
                }

            default:
                {
                    IAsyncAdmin client = IAsyncAdmin.Create(AdminConfig());
                    probe = DestroyProbe.Attach(client);
                    if (dispose)
                    {
                        await TestTimeout.Run(() => client.DisposeAsync().AsTask(), s_deadline);
                        Assert.Equal(0, probe.Count);
                        GC.KeepAlive(client);
                    }

                    break;
                }
        }

        return probe;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (Task<AsyncKafkaFuture<RecordMetadata>> Send, DestroyProbe Probe, CountingCallback Callback) SendThenDrop()
    {
        AsyncKafkaProducer<byte[], byte[]> producer = UnreachableAsyncProducer().GetAwaiter().GetResult();
        DestroyProbe probe = DestroyProbe.Attach(producer);
        CountingCallback callback = new CountingCallback(probe, "collection-send-" + Guid.NewGuid().ToString("N"));
        Task<AsyncKafkaFuture<RecordMetadata>> send = producer.Send(Record(callback.Topic), callback).AsTask();
        return (send, probe, callback);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (DestroyProbe Probe, CountingCallback Callback) SendWithACallbackThenDropEverything()
    {
        AsyncKafkaProducer<byte[], byte[]> producer = UnreachableAsyncProducer().GetAwaiter().GetResult();
        DestroyProbe probe = DestroyProbe.Attach(producer);
        CountingCallback callback = new CountingCallback(probe, "collection-callback-" + Guid.NewGuid().ToString("N"));
        _ = producer.Send(Record(callback.Topic), callback);
        return (probe, callback);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (DestroyProbe Probe, CountingCallback Callback) CompleteOnAMockThenDrop(ManualResetEventSlim release)
    {
        MockProducer<byte[], byte[]> producer = new MockProducer<byte[], byte[]>(
            autoComplete: false, Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer());
        DestroyProbe probe = DestroyProbe.Attach(producer);
        object native = producer.GetType().GetField("_native", Private)!.GetValue(producer)!;
        CompletionThread completion = (CompletionThread)native.GetType().GetField("_completion", Private)!.GetValue(native)!;
        using ManualResetEventSlim busy = new ManualResetEventSlim();
        completion.Post(() =>
        {
            busy.Set();
            _ = release.Wait(s_deadline);
        });
        Assert.True(busy.Wait(s_deadline), "the completion thread never ran the posted action");
        CountingCallback callback = new CountingCallback(probe, Topic);
        _ = producer.Send(Record(), callback);
        Assert.True(producer.CompleteNext());
        Assert.True(completion.HoldsClient, "the notify hook did not hold the producer");
        return (probe, callback);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (Func<bool> Done, Func<Exception?> Failure, DestroyProbe Probe) ListTopicsThenDrop(bool async)
    {
        if (async)
        {
            IAsyncAdmin admin = IAsyncAdmin.Create(AdminConfig());
            DestroyProbe asyncProbe = DestroyProbe.Attach(admin);
            AsyncKafkaFuture<IReadOnlyCollection<string>> names = admin.ListTopics().Names();
            return (names.IsDone, () => Failure(() => names.Get().GetAwaiter().GetResult()), asyncProbe);
        }

        IAdmin syncAdmin = IAdmin.Create(AdminConfig());
        DestroyProbe probe = DestroyProbe.Attach(syncAdmin);
        KafkaFuture<IReadOnlyCollection<string>> future = syncAdmin.ListTopics().Names();
        return (future.IsDone, () => Failure(() => future.Get()), probe);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static DestroyProbe CloseFromItsOwnCallbackThenDrop(ManualResetEventSlim closeReturned)
    {
        IAdmin admin = IAdmin.Create(AdminConfig());
        DestroyProbe probe = DestroyProbe.Attach(admin);
        _ = admin.ListTopics(new ListTopicsOptions().TimeoutMs(100)).Names().WhenComplete((_, _) =>
        {
            admin.Close();
            closeReturned.Set();
        });
        return probe;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (ConsumerRecords<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?> Records, ReadOnlyMemory<byte> Value, DestroyProbe Probe)
        PollThenDrop()
    {
        KafkaConsumer<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?> consumer =
            DecodingConsumers.Create<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?>(
                Serdes.ReadOnlyMemory().Deserializer(), Serdes.ReadOnlyMemory().Deserializer());
        DestroyProbe probe = DestroyProbe.Attach(consumer);
        consumer.Assign(new[] { s_tp0 });
        consumer.Seek(s_tp0, 0);
        consumer.AddRecord(Topic, 0, 0, Encoding.UTF8.GetBytes("key-0"), Encoding.UTF8.GetBytes("value-0"));
        ConsumerRecords<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?> records = consumer.Poll(TimeSpan.FromMilliseconds(100));
        ReadOnlyMemory<byte> value = Assert.Single(records).Value()!.Value;
        return (records, value, probe);
    }

    private static Exception? Failure(Action get)
    {
        try
        {
            get();
            return null;
        }
        catch (ExecutionException wrapped)
        {
            return wrapped.InnerException;
        }
        catch (Exception failure)
        {
            return failure;
        }
    }

    // Collects until done, or the deadline; answers the longest a pass waited for the finalizers.
    private static TimeSpan Collect(Func<bool> done, TimeSpan? limit = null, Action? check = null)
    {
        TimeSpan longest = TimeSpan.Zero;
        Stopwatch waited = Stopwatch.StartNew();
        TimeSpan deadline = limit ?? s_deadline;
        while (!done() && waited.Elapsed < deadline)
        {
            check?.Invoke();
            Stopwatch pass = Stopwatch.StartNew();
            GC.Collect();
            GC.WaitForPendingFinalizers();
            pass.Stop();
            longest = pass.Elapsed > longest ? pass.Elapsed : longest;
            Thread.Sleep(5);
        }

        if (limit is null)
        {
            Assert.True(done(), "the condition did not hold within " + deadline);
        }

        return longest;
    }

    /// <summary>A delivery callback that counts its calls and the destroys of its producer seen when it ran.</summary>
    private sealed class CountingCallback : ICallback
    {
        private readonly DestroyProbe _probe;
        private int _calls;

        internal CountingCallback(DestroyProbe probe, string topic)
        {
            _probe = probe;
            Topic = topic;
        }

        internal string Topic { get; }

        internal int Calls => Volatile.Read(ref _calls);

        internal int DestroysWhenCalled { get; private set; } = -1;

        internal Exception? Exception { get; private set; }

        public void OnCompletion(RecordMetadata metadata, Exception? exception)
        {
            DestroysWhenCalled = _probe.Count;
            Exception = exception;
            Interlocked.Increment(ref _calls);
        }
    }

    /// <summary>
    /// Counts the destroys of a client's native handle and the thread of the last one. Only the handle holds the
    /// action that records them, so a test holding the probe does not keep the client alive.
    /// </summary>
    private sealed class DestroyProbe
    {
        private int _count;

        internal int Count => Volatile.Read(ref _count);

        internal int ThreadId { get; private set; }

        internal static DestroyProbe Attach(object client)
        {
            object native = client.GetType().GetField("_native", Private)!.GetValue(client)!;
            SafeClientHandle handle = (SafeClientHandle)native.GetType().GetField("_handle", Private)!.GetValue(native)!;
            FieldInfo field = typeof(SafeClientHandle).GetField("_afterDestroy", Private)!;
            Action? release = (Action?)field.GetValue(handle);
            DestroyProbe probe = new DestroyProbe();
            handle.ReleaseAfterDestroy(() =>
            {
                probe.ThreadId = Environment.CurrentManagedThreadId;
                Interlocked.Increment(ref probe._count);
                release?.Invoke();
            });
            return probe;
        }
    }
}
