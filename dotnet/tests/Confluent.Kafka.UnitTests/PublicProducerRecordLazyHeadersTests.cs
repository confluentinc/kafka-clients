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
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Header;
using Confluent.Kafka.Common.Header.Internals;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Internal;
using Confluent.Kafka.Producer;
using Confluent.Kafka.UnitTests.Interop;

using Xunit;
#if NET8_0_OR_GREATER
using Xunit.Abstractions;
#endif

using static Confluent.Kafka.UnitTests.UnreachableProducers;

namespace Confluent.Kafka.UnitTests;

/// <summary>
/// A record built without headers makes its headers object only when it is needed, and keeps every promise of
/// <c>Headers()</c>: never null, the same instance on every call and from every thread, read-only once a
/// <c>KafkaProducer</c> or <c>AsyncKafkaProducer</c> sent the record (writable when a serializer threw), handed to a
/// serializer's headers form, and the same equality, hash and text as a record built with no headers.
/// </summary>
public sealed class PublicProducerRecordLazyHeadersTests
{
    private const string Closed = "RecordHeaders has been closed.";

    private const int MaxBlockMs = 200;

    private const int Threads = 8;

    private const int Rounds = 200;

    private static readonly byte[] s_value = Encoding.UTF8.GetBytes("v");

#if NET8_0_OR_GREATER
    private readonly ITestOutputHelper _output;

    public PublicProducerRecordLazyHeadersTests(ITestOutputHelper output)
    {
        _output = output;
    }
#endif

    [Fact]
    public void Headers_OfARecordBuiltWithout_IsNeverNull_AndTheSameInstance()
    {
        ProducerRecord<byte[], byte[]> record = Record("lazy-headers");

        IHeaders first = record.Headers();

        Assert.NotNull(first);
        Assert.Same(first, record.Headers());
        Assert.Empty(first.ToArray());
        Assert.False(((RecordHeaders)first).IsReadOnly());
        Assert.NotSame(RecordHeaders.SentWithNone, first);
        first.Add("k", s_value);
        Assert.Same(first, record.Headers());
        Assert.Single(record.Headers().ToArray());
    }

    [Fact]
    public void Headers_ReadFirstByManyThreadsAtOnce_IsOneInstance()
    {
        for (int round = 0; round < Rounds; round++)
        {
            ProducerRecord<byte[], byte[]> record = Record("lazy-headers");
            IHeaders?[] seen = new IHeaders?[Threads];
            using Barrier start = new Barrier(Threads);
            Thread[] threads = new Thread[Threads];
            for (int t = 0; t < Threads; t++)
            {
                int index = t;
                threads[t] = new Thread(() =>
                {
                    start.SignalAndWait();
                    seen[index] = record.Headers();
                });
                threads[t].Start();
            }

            foreach (Thread thread in threads)
            {
                Assert.True(thread.Join(Deadline));
            }

            IHeaders winner = record.Headers();
            foreach (IHeaders? headers in seen)
            {
                Assert.Same(winner, headers);
            }
        }
    }

    [Fact]
    public void KafkaProducer_AHeaderlessRecordNeverTouched_IsReadOnlyAfterTheSend()
    {
        using KafkaProducer<byte[], byte[]> producer = Sync(MaxBlockMs);
        using IDisposable teardown = TestTimeout.Disposal(producer);
        ProducerRecord<byte[], byte[]> record = Record(Topic("lazy-headers"));

        _ = producer.Send(record);

        AssertSealed(record);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AsyncKafkaProducer_AHeaderlessRecordNeverTouched_IsReadOnlyAfterTheSend(bool awaited)
    {
        AsyncKafkaProducer<byte[], byte[]> producer = awaited ? await AwaitingProducer(new Completing()) : await Async(MaxBlockMs);
        await using IAsyncDisposable teardown = TestTimeout.AsyncDisposal(producer);
        ProducerRecord<byte[], byte[]> record = Record(Topic("lazy-headers"));

        _ = await TestTimeout.Run(() => producer.Send(record).AsTask(), Deadline);

        AssertSealed(record);
    }

    [Fact]
    public void KafkaProducer_ASerializerThatThrows_LeavesAHeaderlessRecordWritable()
    {
        using KafkaProducer<byte[], byte[]> producer = KafkaProducer<byte[], byte[]>.Create(
            Unreachable(), Serdes.ByteArray().Serializer(), new Throwing());
        using IDisposable teardown = TestTimeout.Disposal(producer);
        ProducerRecord<byte[], byte[]> record = Record(Topic("lazy-headers"));

        InvalidOperationException thrown = Assert.Throws<InvalidOperationException>(() => producer.Send(record));

        Assert.Equal(Throwing.Message, thrown.Message);
        AssertWritable(record);
    }

    [Fact]
    public async Task AsyncKafkaProducer_AnAwaitedSerializerThatThrows_LeavesAHeaderlessRecordWritable()
    {
        AsyncKafkaProducer<byte[], byte[]> producer = await AwaitingProducer(new Throwing());
        await using IAsyncDisposable teardown = TestTimeout.AsyncDisposal(producer);
        ProducerRecord<byte[], byte[]> record = Record(Topic("lazy-headers"));

        InvalidOperationException thrown = await Assert.ThrowsAsync<InvalidOperationException>(
            () => TestTimeout.Run(() => producer.Send(record).AsTask(), Deadline));

        Assert.Equal(Throwing.Message, thrown.Message);
        AssertWritable(record);
    }

    [Fact]
    public void Serialize_AHeadersFormOnAHeaderlessRecord_GetsTheRecordsOwnHeaders_WhoseHeaderIsSent()
    {
        ProducerRecord<byte[], byte[]> record = Record("lazy-headers");
        HeaderAdding serializer = new HeaderAdding();

        SerializedProducerRecord serialized = SerializedProducerRecord.Serialize(
            record, Serdes.ByteArray().Serializer(), null, serializer, serializer, mock: false);

        Assert.Same(record.Headers(), serializer.Seen);
        Assert.Same(record.Headers(), serialized.Headers);
        Assert.True(((RecordHeaders)record.Headers()).IsReadOnly());
        AssertSentHeader(in serialized);
    }

    [Fact]
    public async Task SerializeAsync_AnAwaitedHeadersFormOnAHeaderlessRecord_GetsTheRecordsOwnHeaders_WhoseHeaderIsSent()
    {
        ProducerRecord<byte[], byte[]> record = Record("lazy-headers");
        HeaderAdding serializer = new HeaderAdding();

        SerializedProducerRecord serialized = await TestTimeout.Run(
            () => SerializedProducerRecord.SerializeAsync(
                record,
                new AsyncSerializerCall<byte[]>(new AsyncByteArraySerializer()),
                new AsyncSerializerCall<byte[]>(serializer),
                mock: false,
                CancellationToken.None).AsTask(),
            Deadline);

        Assert.Same(record.Headers(), serializer.Seen);
        Assert.Same(record.Headers(), serialized.Headers);
        Assert.True(((RecordHeaders)record.Headers()).IsReadOnly());
        AssertSentHeader(in serialized);
    }

    [Fact]
    public void Serialize_WithoutAHeadersForm_MakesNoHeadersObject_AndSealsItsLaterOne()
    {
        ProducerRecord<byte[], byte[]> record = Record("lazy-headers");

        SerializedProducerRecord serialized = SerializedProducerRecord.Serialize(
            record, Serdes.ByteArray().Serializer(), null, Serdes.ByteArray().Serializer(), null, mock: false);

        Assert.Null(serialized.Headers);
        Assert.Null(record.ExistingHeaders);
        AssertSealed(record);
    }

    [Fact]
    public void Serialize_OnAMock_LeavesAHeaderlessRecordWithoutAHeadersObject_AndWritable()
    {
        ProducerRecord<byte[], byte[]> record = Record("lazy-headers");
        HeaderAdding serializer = new HeaderAdding();

        SerializedProducerRecord serialized = SerializedProducerRecord.Serialize(
            record, Serdes.ByteArray().Serializer(), null, serializer, serializer, mock: true);

        Assert.Null(serialized.Headers);
        Assert.Null(record.ExistingHeaders);
        Assert.NotSame(record.Headers(), serializer.Seen);
        AssertWritable(record);
    }

    [Fact]
    public void AHeaderlessRecord_EqualsHashesAndPrintsAsOneBuiltWithEmptyHeaders_BeforeAndAfterASend()
    {
        string topic = Topic("lazy-headers");
        ProducerRecord<byte[], byte[]> lazy = new ProducerRecord<byte[], byte[]>(topic, 0, null, s_value, (IEnumerable<IHeader>?)null);
        ProducerRecord<byte[], byte[]> empty =
            new ProducerRecord<byte[], byte[]>(topic, 0, null, s_value, Array.Empty<IHeader>());

        Assert.Equal(empty, lazy);
        Assert.Equal(lazy, empty);
        Assert.Equal(empty.GetHashCode(), lazy.GetHashCode());
        Assert.Equal(empty.ToString(), lazy.ToString());

        ProducerRecord<byte[], byte[]> sentLazy = new ProducerRecord<byte[], byte[]>(topic, 0, null, s_value, (IEnumerable<IHeader>?)null);
        ProducerRecord<byte[], byte[]> sentEmpty =
            new ProducerRecord<byte[], byte[]>(topic, 0, null, s_value, Array.Empty<IHeader>());
        using (KafkaProducer<byte[], byte[]> producer = Sync(MaxBlockMs))
        using (TestTimeout.Disposal(producer))
        {
            _ = producer.Send(sentLazy);
            _ = producer.Send(sentEmpty);
        }

        Assert.Equal(sentEmpty, sentLazy);
        Assert.Equal(sentLazy, sentEmpty);
        Assert.Equal(sentEmpty.GetHashCode(), sentLazy.GetHashCode());
        Assert.Equal(sentEmpty.ToString(), sentLazy.ToString());
        Assert.Contains("isReadOnly = true", sentLazy.ToString(), StringComparison.Ordinal);
        Assert.Equal(lazy.GetHashCode(), sentLazy.GetHashCode());
    }

    [Fact]
    public void SealRacingTheFirstHeadersRead_AlwaysEndsWithOneReadOnlyInstance()
    {
        for (int round = 0; round < Rounds * 5; round++)
        {
            ProducerRecord<byte[], byte[]> record = Record("lazy-headers");
            using Barrier start = new Barrier(2);
            RecordHeaders? sealedHeaders = null;
            IHeaders? read = null;
            Thread sealer = new Thread(() =>
            {
                start.SignalAndWait();
                sealedHeaders = record.SealHeaders();
            });
            Thread reader = new Thread(() =>
            {
                start.SignalAndWait();
                read = record.Headers();
            });
            sealer.Start();
            reader.Start();
            Assert.True(sealer.Join(Deadline));
            Assert.True(reader.Join(Deadline));

            IHeaders final = record.Headers();
            Assert.Same(final, read);
            Assert.NotSame(RecordHeaders.SentWithNone, final);
            Assert.True(((RecordHeaders)final).IsReadOnly());
            if (sealedHeaders is not null)
            {
                Assert.Same(final, sealedHeaders);
            }
        }
    }

    [Fact]
    public void TheMarker_IsReadOnly_AndNeverHandedOut()
    {
        Assert.True(RecordHeaders.SentWithNone.IsReadOnly());
        IllegalStateException thrown = Assert.Throws<IllegalStateException>(() => RecordHeaders.SentWithNone.Add("k", s_value));
        Assert.Equal(Closed, thrown.Message);

        ProducerRecord<byte[], byte[]> record = Record("lazy-headers");
        Assert.Null(record.SealHeaders());
        Assert.Null(record.SealHeaders());
        Assert.Null(record.ExistingHeaders);
        IHeaders headers = record.Headers();
        Assert.NotSame(RecordHeaders.SentWithNone, headers);
        Assert.Same(headers, record.ExistingHeaders);
        Assert.Same(headers, record.SealHeaders());
    }

#if NET8_0_OR_GREATER

    // The size of a ProducerRecord<byte[], byte[]> in a 64-bit process: its six fields and the object header. It makes
    // no headers object when it is built without headers.
    private const long RecordBytes = 72;

    private const int RecordCount = 64;

    [Fact]
    public void ARecordBuiltWithoutHeaders_IsOneObject()
    {
        string topic = "lazy-headers";
        ProducerRecord<byte[], byte[]>[] records = new ProducerRecord<byte[], byte[]>[RecordCount];
        for (int round = 0; round < 3; round++)
        {
            Build(records, topic);
        }

        long bytes = long.MaxValue;
        for (int attempt = 0; attempt < 8; attempt++)
        {
            Array.Clear(records, 0, records.Length);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            long before = GC.GetAllocatedBytesForCurrentThread();
            Build(records, topic);
            bytes = Math.Min(bytes, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        GC.KeepAlive(records);
        _output.WriteLine(
            $"new ProducerRecord<byte[], byte[]>(topic, value): {bytes / RecordCount} B per record ({bytes} B over " +
            $"{RecordCount} records, best of 8, {IntPtr.Size * 8}-bit process).");
        if (Environment.Is64BitProcess)
        {
            Assert.Equal(RecordBytes * RecordCount, bytes);
        }
    }

    private static void Build(ProducerRecord<byte[], byte[]>[] records, string topic)
    {
        for (int i = 0; i < records.Length; i++)
        {
            records[i] = new ProducerRecord<byte[], byte[]>(topic, s_value);
        }
    }

#endif

    private static ProducerRecord<byte[], byte[]> Record(string topic) =>
        new ProducerRecord<byte[], byte[]>(topic, value: s_value);

    // A null array is a null value; the implicit conversion would make it an empty one.
    private static ReadOnlyMemory<byte>? AsMemory(byte[]? data) => data is null ? null : new ReadOnlyMemory<byte>(data);

    private static void AssertSealed(ProducerRecord<byte[], byte[]> record)
    {
        IHeaders headers = record.Headers();
        Assert.Same(headers, record.Headers());
        Assert.NotSame(RecordHeaders.SentWithNone, headers);
        Assert.True(((RecordHeaders)headers).IsReadOnly());
        IllegalStateException added = Assert.Throws<IllegalStateException>(() => headers.Add("k", s_value));
        Assert.Equal(Closed, added.Message);
        IllegalStateException removed = Assert.Throws<IllegalStateException>(() => headers.Remove("k"));
        Assert.Equal(Closed, removed.Message);
        Assert.Equal("RecordHeaders(headers = [], isReadOnly = true)", headers.ToString());
    }

    private static void AssertWritable(ProducerRecord<byte[], byte[]> record)
    {
        IHeaders headers = record.Headers();
        Assert.False(((RecordHeaders)headers).IsReadOnly());
        headers.Add("k", s_value);
        Assert.Single(record.Headers().ToArray());
    }

    private static void AssertSentHeader(in SerializedProducerRecord serialized)
    {
        IntPtr native = ProducerRecordBuildTests.Build(in serialized, IntPtr.Zero, IntPtr.Zero);
        try
        {
            (string? Key, byte[]? Value) header = Assert.Single(ProducerRecordBuildTests.HeadersOf(native));
            Assert.Equal(HeaderAdding.Key, header.Key);
            Assert.Equal(HeaderAdding.Value, header.Value);
        }
        finally
        {
            ProducerRecordBuildTests.Destroy(native);
        }
    }

    private static async Task<AsyncKafkaProducer<byte[], byte[]>> AwaitingProducer(IAsyncSerializer<byte[]> value) =>
        await AsyncKafkaProducer<byte[], byte[]>.Create(Unreachable(), new AsyncByteArraySerializer(), value);

    private static Dictionary<string, object?> Unreachable() =>
        new Dictionary<string, object?>
        {
            ["bootstrap.servers"] = "localhost:1",
            ["max.block.ms"] = MaxBlockMs.ToString(System.Globalization.CultureInfo.InvariantCulture),
        };

    /// <summary>A serializer that is not a built-in and completes at once, so the async producer awaits it.</summary>
    private sealed class Completing : IAsyncSerializer<byte[]>
    {
        public ValueTask<ReadOnlyMemory<byte>?> Serialize(
            string topic, byte[]? data, CancellationToken cancellationToken = default) =>
            new ValueTask<ReadOnlyMemory<byte>?>(AsMemory(data));
    }

    /// <summary>A serializer that throws, in both the sync and the async form.</summary>
    private sealed class Throwing : ISerializer<byte[]>, IAsyncSerializer<byte[]>
    {
        internal const string Message = "serializer failed";

        public ReadOnlyMemory<byte>? Serialize(string topic, byte[]? data) => throw new InvalidOperationException(Message);

        public ValueTask<ReadOnlyMemory<byte>?> Serialize(
            string topic, byte[]? data, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException(Message);
    }

    /// <summary>A headers-form serializer, sync and async, that adds one header and records the headers it got.</summary>
    private sealed class HeaderAdding : ISerializerWithHeaders<byte[]>, IAsyncSerializerWithHeaders<byte[]>
    {
        internal const string Key = "schema-id";

        internal static readonly byte[] Value = { 7 };

        internal IHeaders? Seen { get; private set; }

        public ReadOnlyMemory<byte>? Serialize(string topic, byte[]? data) => AsMemory(data);

        public ReadOnlyMemory<byte>? Serialize(string topic, IHeaders headers, byte[]? data)
        {
            Seen = headers;
            headers.Add(Key, Value);
            return AsMemory(data);
        }

        public ValueTask<ReadOnlyMemory<byte>?> Serialize(
            string topic, byte[]? data, CancellationToken cancellationToken = default) =>
            new ValueTask<ReadOnlyMemory<byte>?>(Serialize(topic, data));

        public ValueTask<ReadOnlyMemory<byte>?> Serialize(
            string topic, IHeaders headers, byte[]? data, CancellationToken cancellationToken = default) =>
            new ValueTask<ReadOnlyMemory<byte>?>(Serialize(topic, headers, data));
    }
}
