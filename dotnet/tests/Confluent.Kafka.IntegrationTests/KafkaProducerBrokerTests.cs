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
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Header;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Consumer;
using Confluent.Kafka.Performance.Tests;

using Confluent.Kafka.Producer;
using Confluent.Kafka.UnitTests;
using Xunit;
using Xunit.Abstractions;

namespace Confluent.Kafka.IntegrationTests;

/// <summary>
/// The producer's send against a broker: a record taken on the calling thread once its topic's metadata is
/// cached, a record taken at once while another waits for a partition the topic does not have yet, the
/// serialized sizes and timestamp a delivery reports, the record headers the broker receives, header classes of the
/// user's own included, with and without a timestamp, and the bytes a
/// serializer's memory gives: an array slice, native memory freed once the record is taken, and an empty key or value
/// kept apart from a null one.
/// </summary>
[Collection(BrokerCollection.Name)]
public sealed class KafkaProducerBrokerTests
{
    private const int NativeValueLength = 1024;

    private static readonly TimeSpan s_get = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan s_partitionWait = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan s_readBackWindow = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan s_readBackPoll = TimeSpan.FromSeconds(0.5);
    private static readonly TimeSpan s_firstSendStarts = TimeSpan.FromSeconds(1);
    private static readonly long s_timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
    private static readonly byte[] s_sliceKey = { 0xA3, 0xA4, 0xA5, 0xA6 };

    private static readonly (string Key, byte[]? Value)[] s_headers =
    {
        ("trace", Encoding.UTF8.GetBytes("abc")),
        ("empty", Array.Empty<byte>()),
        ("null", null),
    };

    private static readonly (string Key, byte[]? Value)[] s_userHeaders =
    {
        ("given", Encoding.UTF8.GetBytes("1")),
        ("added", null),
        ("schema-id", Encoding.UTF8.GetBytes("7")),
    };

    private readonly KafkaBrokerFixture _broker;
    private readonly ITestOutputHelper _output;

    public KafkaProducerBrokerTests(KafkaBrokerFixture broker, ITestOutputHelper output)
    {
        _broker = broker;
        _output = output;
    }

    [SkippableFact]
    public async Task AsyncSend_WithCachedMetadata_CompletesTheFirstStageInsideTheCall()
    {
        string topic = await TopicAsync();
        await using AsyncKafkaProducer<byte[], byte[]> producer =
            await AsyncKafkaProducer<byte[], byte[]>.Create(Configs(), new AsyncByteArraySerializer(), new AsyncByteArraySerializer());

        ValueTask<AsyncKafkaFuture<RecordMetadata>> firstStage = producer.Send(Record(topic, 0, "a"));
        Assert.False(firstStage.IsCompleted, "the first record was taken inside the call");
        AsyncKafkaFuture<RecordMetadata> first = await firstStage;
        Assert.Equal(0L, (await first.Get(s_get)).Offset());

        ValueTask<AsyncKafkaFuture<RecordMetadata>> secondStage = producer.Send(Record(topic, 0, "b"));
        Assert.True(secondStage.IsCompletedSuccessfully, "the second record was not taken inside the call");
        AsyncKafkaFuture<RecordMetadata> second = await secondStage;
        Assert.Equal(1L, (await second.Get(s_get)).Offset());
    }

    [SkippableFact]
    public async Task ARecordTakenAtOnce_IsNotHeldBehindOneWaitingOnAnotherThread()
    {
        string topic = await TopicAsync();
        using KafkaProducer<byte[], byte[]> producer =
            KafkaProducer<byte[], byte[]>.Create(Configs(maxBlockMs: 60000), Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer());

        KafkaFuture<RecordMetadata> warmUp = producer.Send(Record(topic, 0, "warm-up"));
        Assert.Equal(0L, warmUp.Get(s_get).Offset());

        KafkaFuture<RecordMetadata>? first = null;
        Exception? firstFailure = null;
        Thread waiting = new Thread(() =>
        {
            try
            {
                first = producer.Send(Record(topic, 1, "a"));
            }
            catch (Exception e)
            {
                firstFailure = e;
            }
        });
        waiting.Start();

        // The blocking Send gives no signal that its record is queued, so the first send is given time to start.
        await Task.Delay(s_firstSendStarts);
        KafkaFuture<RecordMetadata> second = producer.Send(Record(topic, 0, "b"));
        Assert.Equal(1L, second.Get(s_get).Offset());
        Assert.Equal(new (long, string?)[] { (1L, "b") }, RecordsOf(topic, 0, fromOffset: 1));
        Assert.True(waiting.IsAlive, "the first Send no longer waits for its partition");

        await _broker.AddPartitionsAsync(topic, 2);
        Assert.True(waiting.Join(s_partitionWait), "the first Send still waits after the partition appeared");
        Assert.Null(firstFailure);
        Assert.NotNull(first);
        Assert.Equal(1, first.Get(s_partitionWait).Partition());
    }

    [SkippableFact]
    public async Task AsyncSend_ARecordTakenAtOnce_IsNotHeldBehindOneWaitingOnAnotherThread()
    {
        string topic = await TopicAsync();
        await using AsyncKafkaProducer<byte[], byte[]> producer =
            await AsyncKafkaProducer<byte[], byte[]>.Create(Configs(maxBlockMs: 60000), new AsyncByteArraySerializer(), new AsyncByteArraySerializer());

        AsyncKafkaFuture<RecordMetadata> warmUp = await producer.Send(Record(topic, 0, "warm-up"));
        Assert.Equal(0L, (await warmUp.Get(s_get)).Offset());

        ValueTask<AsyncKafkaFuture<RecordMetadata>> firstStage = producer.Send(Record(topic, 1, "a"));
        Assert.False(firstStage.IsCompleted, "the first record was taken inside the call");
        ValueTask<AsyncKafkaFuture<RecordMetadata>> secondStage = producer.Send(Record(topic, 0, "b"));
        Assert.True(secondStage.IsCompletedSuccessfully, "the second record was held behind the first");
        AsyncKafkaFuture<RecordMetadata> second = await secondStage;
        Assert.Equal(1L, (await second.Get(s_get)).Offset());
        Assert.Equal(new (long, string?)[] { (1L, "b") }, RecordsOf(topic, 0, fromOffset: 1));
        Assert.False(firstStage.IsCompleted, "the first record no longer waits for its partition");

        await _broker.AddPartitionsAsync(topic, 2);
        AsyncKafkaFuture<RecordMetadata> first = await firstStage.AsTask().WaitAsync(s_partitionWait);
        Assert.Equal(1, (await first.Get(s_partitionWait)).Partition());
    }

    [SkippableFact]
    public async Task Send_ReportsTheSerializedSizesAndTheTimestamp()
    {
        string topic = await TopicAsync();
        using KafkaProducer<byte[], byte[]> producer =
            KafkaProducer<byte[], byte[]>.Create(Configs(), Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer());

        AssertDelivered(producer.Send(SizedRecord(topic)).Get(s_get), keySize: 3, valueSize: 5);
        AssertDelivered(producer.Send(TombstoneRecord(topic)).Get(s_get), keySize: -1, valueSize: -1);
    }

    [SkippableFact]
    public async Task AsyncSend_ReportsTheSerializedSizesAndTheTimestamp()
    {
        string topic = await TopicAsync();
        await using AsyncKafkaProducer<byte[], byte[]> producer =
            await AsyncKafkaProducer<byte[], byte[]>.Create(Configs(), new AsyncByteArraySerializer(), new AsyncByteArraySerializer());

        AssertDelivered(await (await producer.Send(SizedRecord(topic))).Get(s_get), keySize: 3, valueSize: 5);
        AssertDelivered(await (await producer.Send(TombstoneRecord(topic))).Get(s_get), keySize: -1, valueSize: -1);
    }

    [SkippableFact]
    public async Task Send_DeliversTheRecordHeaders()
    {
        string topic = await TopicAsync();
        using (KafkaProducer<byte[], byte[]> producer =
            KafkaProducer<byte[], byte[]>.Create(Configs(), Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer()))
        {
            Assert.Equal(0L, producer.Send(HeadersRecord(topic, HeadersOf(s_headers))).Get(s_get).Offset());
        }

        AssertHeaders(s_headers, ConsumedHeaders(topic));
    }

    [SkippableFact]
    public async Task Send_DeliversHeaderObjectsAndHeadersAddedBeforeTheSend()
    {
        string topic = await TopicAsync();
        using (KafkaProducer<byte[], byte[]> producer =
            KafkaProducer<byte[], byte[]>.Create(Configs(), Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer()))
        {
            ProducerRecord<byte[], byte[]> record =
                HeadersRecord(topic, new IHeader[] { new UserHeader("given", Encoding.UTF8.GetBytes("1")) });
            record.Headers().Add("added", null);
            Assert.Equal(0L, producer.Send(record).Get(s_get).Offset());

            IllegalStateException closed = Assert.Throws<IllegalStateException>(
                () => record.Headers().Add("late", Encoding.UTF8.GetBytes("x")));
            Assert.Equal("RecordHeaders has been closed.", closed.Message);
        }

        AssertHeaders(
            new (string Key, byte[]? Value)[] { ("given", Encoding.UTF8.GetBytes("1")), ("added", null) },
            ConsumedHeaders(topic));
    }

    [SkippableFact]
    public async Task AsyncSend_DeliversTheRecordHeaders()
    {
        string topic = await TopicAsync();
        await using (AsyncKafkaProducer<byte[], byte[]> producer =
            await AsyncKafkaProducer<byte[], byte[]>.Create(Configs(), new AsyncByteArraySerializer(), new AsyncByteArraySerializer()))
        {
            AsyncKafkaFuture<RecordMetadata> future = await producer.Send(HeadersRecord(topic, HeadersOf(s_headers)));
            Assert.Equal(0L, (await future.Get(s_get)).Offset());
        }

        AssertHeaders(s_headers, ConsumedHeaders(topic));
    }

    [SkippableFact]
    public async Task Send_DeliversTheHeadersAndTheTimestamp_OfARecordWithBoth()
    {
        string topic = await TopicAsync();
        using (KafkaProducer<byte[], byte[]> producer =
            KafkaProducer<byte[], byte[]>.Create(Configs(), Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer()))
        {
            RecordMetadata metadata = producer.Send(TimestampedHeadersRecord(topic)).Get(s_get);
            Assert.Equal(0L, metadata.Offset());
            Assert.Equal(s_timestamp, metadata.Timestamp());
        }

        AssertHeaders(s_headers, ConsumedHeaders(topic));
    }

    [SkippableFact]
    public async Task AsyncSend_DeliversTheHeadersAndTheTimestamp_OfARecordWithBoth()
    {
        string topic = await TopicAsync();
        await using (AsyncKafkaProducer<byte[], byte[]> producer =
            await AsyncKafkaProducer<byte[], byte[]>.Create(Configs(), new AsyncByteArraySerializer(), new AsyncByteArraySerializer()))
        {
            AsyncKafkaFuture<RecordMetadata> future = await producer.Send(TimestampedHeadersRecord(topic));
            RecordMetadata metadata = await future.Get(s_get);
            Assert.Equal(0L, metadata.Offset());
            Assert.Equal(s_timestamp, metadata.Timestamp());
        }

        AssertHeaders(s_headers, ConsumedHeaders(topic));
    }

    [SkippableFact]
    public async Task Send_DeliversUserHeadersGivenAddedAndAddedByTheSerializer()
    {
        string topic = await TopicAsync();
        using (KafkaProducer<byte[], byte[]> producer = KafkaProducer<byte[], byte[]>.Create(
            Configs(), new UserHeaderAddingSerializer(), Serdes.ByteArray().Serializer()))
        {
            Assert.Equal(0L, producer.Send(UserHeadersRecord(topic)).Get(s_get).Offset());
        }

        AssertHeaders(s_userHeaders, ConsumedHeaders(topic));
    }

    [SkippableFact]
    public async Task AsyncSend_DeliversUserHeadersGivenAddedAndAddedByTheSerializer()
    {
        string topic = await TopicAsync();
        await using (AsyncKafkaProducer<byte[], byte[]> producer = await AsyncKafkaProducer<byte[], byte[]>.Create(
            Configs(), new UserHeaderAddingSerializer(), new AsyncByteArraySerializer()))
        {
            AsyncKafkaFuture<RecordMetadata> future = await producer.Send(UserHeadersRecord(topic));
            Assert.Equal(0L, (await future.Get(s_get)).Offset());
        }

        AssertHeaders(s_userHeaders, ConsumedHeaders(topic));
    }

    [SkippableFact]
    public async Task Send_DeliversAnArraySliceAndNativeMemoryUnchanged()
    {
        string topic = await TopicAsync();
        using NativeMemoryManager value = new NativeMemoryManager(NativeValueLength);
        using (KafkaProducer<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?> producer =
            KafkaProducer<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?>.Create(
                Configs(), MemorySerializer.Instance, MemorySerializer.Instance))
        {
            RecordMetadata metadata = producer.Send(MemoryRecord(topic, SliceKey(), value.Memory)).Get(s_get);
            Assert.Equal(4, metadata.SerializedKeySize());
            Assert.Equal(NativeValueLength, metadata.SerializedValueSize());
        }

        (byte[]? Key, byte[]? Value) consumed = Assert.Single(ConsumedKeysAndValues(topic, count: 1));
        Assert.Equal(s_sliceKey, consumed.Key);
        Assert.Equal(IndexPattern(NativeValueLength), consumed.Value);
    }

    [SkippableFact]
    public async Task AsyncSend_NativeMemoryOverwrittenAndFreedAfterTheFirstStage_IsDeliveredUnchanged()
    {
        string topic = await TopicAsync();
        using NativeMemoryManager value = new NativeMemoryManager(NativeValueLength);
        await using (AsyncKafkaProducer<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?> producer =
            await AsyncKafkaProducer<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?>.Create(
                Configs(), new AsyncReadOnlyMemorySerializer(), new AsyncReadOnlyMemorySerializer()))
        {
            AsyncKafkaFuture<RecordMetadata> delivery =
                await producer.Send(MemoryRecord(topic, SliceKey(), value.Memory));

            OverwriteAndFree(value);
            RecordMetadata metadata = await delivery.Get(s_get);
            Assert.Equal(4, metadata.SerializedKeySize());
            Assert.Equal(NativeValueLength, metadata.SerializedValueSize());
        }

        (byte[]? Key, byte[]? Value) consumed = Assert.Single(ConsumedKeysAndValues(topic, count: 1));
        Assert.Equal(s_sliceKey, consumed.Key);
        Assert.Equal(IndexPattern(NativeValueLength), consumed.Value);
    }

    [SkippableFact]
    public async Task Send_KeepsAnEmptyKeyOrValueApartFromANullOne()
    {
        string topic = await TopicAsync();
        using (KafkaProducer<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?> producer =
            KafkaProducer<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?>.Create(
                Configs(), MemorySerializer.Instance, MemorySerializer.Instance))
        {
            RecordMetadata emptyKey = producer.Send(MemoryRecord(topic, ReadOnlyMemory<byte>.Empty, null)).Get(s_get);
            RecordMetadata emptyValue = producer.Send(MemoryRecord(topic, null, ReadOnlyMemory<byte>.Empty)).Get(s_get);
            AssertSizes(emptyKey, keySize: 0, valueSize: -1);
            AssertSizes(emptyValue, keySize: -1, valueSize: 0);
        }

        AssertEmptyApartFromNull(ConsumedKeysAndValues(topic, count: 2));
    }

    [SkippableFact]
    public async Task AsyncSend_KeepsAnEmptyKeyOrValueApartFromANullOne()
    {
        string topic = await TopicAsync();
        await using (AsyncKafkaProducer<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?> producer =
            await AsyncKafkaProducer<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?>.Create(
                Configs(), new AsyncReadOnlyMemorySerializer(), new AsyncReadOnlyMemorySerializer()))
        {
            AsyncKafkaFuture<RecordMetadata> emptyKey =
                await producer.Send(MemoryRecord(topic, ReadOnlyMemory<byte>.Empty, null));
            AsyncKafkaFuture<RecordMetadata> emptyValue =
                await producer.Send(MemoryRecord(topic, null, ReadOnlyMemory<byte>.Empty));
            AssertSizes(await emptyKey.Get(s_get), keySize: 0, valueSize: -1);
            AssertSizes(await emptyValue.Get(s_get), keySize: -1, valueSize: 0);
        }

        AssertEmptyApartFromNull(ConsumedKeysAndValues(topic, count: 2));
    }

    private static void AssertSizes(RecordMetadata metadata, int keySize, int valueSize)
    {
        Assert.Equal(keySize, metadata.SerializedKeySize());
        Assert.Equal(valueSize, metadata.SerializedValueSize());
    }

    private static void AssertEmptyApartFromNull(List<(byte[]? Key, byte[]? Value)> consumed)
    {
        Assert.Equal(2, consumed.Count);
        Assert.Equal(Array.Empty<byte>(), consumed[0].Key);
        Assert.Null(consumed[0].Value);
        Assert.Null(consumed[1].Key);
        Assert.Equal(Array.Empty<byte>(), consumed[1].Value);
    }

    private static ReadOnlyMemory<byte> SliceKey()
    {
        byte[] array = new byte[16];
        for (int i = 0; i < array.Length; i++)
        {
            array[i] = unchecked((byte)(0xA0 + i));
        }

        return array.AsMemory(3, 4);
    }

    private static byte[] IndexPattern(int length)
    {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++)
        {
            bytes[i] = unchecked((byte)i);
        }

        return bytes;
    }

    private static void OverwriteAndFree(NativeMemoryManager value)
    {
        Span<byte> bytes = value.GetSpan();
        for (int i = 0; i < bytes.Length; i++)
        {
            bytes[i] = unchecked((byte)~i);
        }

        ((IDisposable)value).Dispose();
        Assert.Equal(IntPtr.Zero, value.Pointer);
    }

    private static ProducerRecord<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?> MemoryRecord(
        string topic, ReadOnlyMemory<byte>? key, ReadOnlyMemory<byte>? value) =>
        new ProducerRecord<ReadOnlyMemory<byte>?, ReadOnlyMemory<byte>?>(topic, value: value, key: key, partition: 0);

    private static void AssertHeaders((string Key, byte[]? Value)[] expected, (string Key, byte[]? Value)[] actual)
    {
        Assert.Equal(Array.ConvertAll(expected, header => header.Key), Array.ConvertAll(actual, header => header.Key));
        for (int i = 0; i < expected.Length; i++)
        {
            Assert.Equal(expected[i].Value, actual[i].Value);
        }
    }

    private static IHeader[] HeadersOf((string Key, byte[]? Value)[] headers) =>
        Array.ConvertAll(headers, header => (IHeader)new UserHeader(header.Key, header.Value));

    private static ProducerRecord<byte[], byte[]> HeadersRecord(string topic, IHeader[] headers) =>
        new ProducerRecord<byte[], byte[]>(
            topic, value: Encoding.UTF8.GetBytes("v"), key: Encoding.UTF8.GetBytes("k"), partition: 0, headers: headers);

    private static ProducerRecord<byte[], byte[]> TimestampedHeadersRecord(string topic) =>
        new ProducerRecord<byte[], byte[]>(
            topic,
            value: Encoding.UTF8.GetBytes("v"),
            key: Encoding.UTF8.GetBytes("k"),
            partition: 0,
            timestamp: s_timestamp,
            headers: HeadersOf(s_headers));

    private static ProducerRecord<byte[], byte[]> UserHeadersRecord(string topic)
    {
        ProducerRecord<byte[], byte[]> record = new ProducerRecord<byte[], byte[]>(
            topic,
            value: Encoding.UTF8.GetBytes("v"),
            key: Encoding.UTF8.GetBytes("k"),
            partition: 0,
            headers: new IHeader[] { new UserHeader("given", Encoding.UTF8.GetBytes("1")) });
        record.Headers().Add(new UserHeader("added", null));
        return record;
    }

    private static ProducerRecord<byte[], byte[]> SizedRecord(string topic) =>
        new ProducerRecord<byte[], byte[]>(
            topic, value: Encoding.UTF8.GetBytes("hello"), key: Encoding.UTF8.GetBytes("abc"), partition: 0, timestamp: s_timestamp);

    private static ProducerRecord<byte[], byte[]> TombstoneRecord(string topic) =>
        new ProducerRecord<byte[], byte[]>(topic, value: null, key: null, partition: 0, timestamp: s_timestamp);

    private static void AssertDelivered(RecordMetadata metadata, int keySize, int valueSize)
    {
        Assert.True(metadata.HasOffset());
        Assert.True(metadata.HasTimestamp());
        Assert.Equal(s_timestamp, metadata.Timestamp());
        Assert.Equal(keySize, metadata.SerializedKeySize());
        Assert.Equal(valueSize, metadata.SerializedValueSize());
    }

    // Java's collected producer goes on sending what it accepted: a producer dropped without Dispose, with nothing
    // kept of its send, is collected only once the record is delivered, and the broker has it.
    [SkippableFact]
    public async Task AProducerDroppedWithoutDispose_StillDeliversARecordNobodyKept()
    {
        string topic = await TopicAsync();
        Dictionary<string, object?> configs = Configs();
        configs["linger.ms"] = "500";
        WeakReference producer = SendThenDrop(configs, topic);

        Stopwatch elapsed = Stopwatch.StartNew();
        while (producer.IsAlive && elapsed.Elapsed < s_get)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Task.Delay(10);
        }

        Assert.False(producer.IsAlive, "the dropped producer was never collected");
        Assert.Equal(new (long, string?)[] { (0L, "dropped") }, RecordsOf(topic, 0, fromOffset: 0));
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static WeakReference SendThenDrop(Dictionary<string, object?> configs, string topic)
    {
        KafkaProducer<byte[], byte[]> producer =
            KafkaProducer<byte[], byte[]>.Create(configs, Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer());
        _ = producer.Send(Record(topic, 0, "dropped"));
        return new WeakReference(producer);
    }

    private static ProducerRecord<byte[], byte[]> Record(string topic, int partition, string value) =>
        new ProducerRecord<byte[], byte[]>(topic, value: Encoding.UTF8.GetBytes(value), key: null, partition: partition);

    private async Task<string> TopicAsync()
    {
        await _broker.EnsureStartedAsync(_output);
        string topic = "dotnet-producer-" + Guid.NewGuid().ToString("N").Substring(0, 12);
        await _broker.CreateTopicAsync(topic, partitions: 1);
        return topic;
    }

    private Dictionary<string, object?> Configs(int? maxBlockMs = null)
    {
        Dictionary<string, object?> configs = new Dictionary<string, object?>
        {
            ["bootstrap.servers"] = _broker.ExternalBootstrap!,
        };
        if (maxBlockMs is int ms)
        {
            configs["max.block.ms"] = ms.ToString(CultureInfo.InvariantCulture);
        }

        return configs;
    }

    private (string Key, byte[]? Value)[] ConsumedHeaders(string topic)
    {
        using KafkaConsumer<byte[], byte[]> consumer = ReadBackConsumer(topic, partition: 0, fromOffset: 0);
        Stopwatch elapsed = Stopwatch.StartNew();
        while (elapsed.Elapsed < s_partitionWait)
        {
            foreach (ConsumerRecord<byte[], byte[]> record in consumer.Poll(s_readBackPoll))
            {
                return Array.ConvertAll(record.Headers().ToArray(), header => (Key: header.Key(), Value: header.Value()));
            }
        }

        throw new InvalidOperationException("the record was not consumed");
    }

    private List<(long Offset, string? Value)> RecordsOf(string topic, int partition, long fromOffset)
    {
        using KafkaConsumer<byte[], byte[]> consumer = ReadBackConsumer(topic, partition, fromOffset);
        List<(long Offset, string? Value)> records = new List<(long Offset, string? Value)>();
        Stopwatch elapsed = Stopwatch.StartNew();
        while (elapsed.Elapsed < s_readBackWindow)
        {
            foreach (ConsumerRecord<byte[], byte[]> record in consumer.Poll(s_readBackPoll))
            {
                records.Add((Offset: record.Offset(), record.Value() is byte[] value ? Encoding.UTF8.GetString(value) : null));
            }
        }

        return records;
    }

    private List<(byte[]? Key, byte[]? Value)> ConsumedKeysAndValues(string topic, int count)
    {
        using KafkaConsumer<byte[], byte[]> consumer = ReadBackConsumer(topic, partition: 0, fromOffset: 0);
        List<(byte[]? Key, byte[]? Value)> records = new List<(byte[]? Key, byte[]? Value)>();
        Stopwatch elapsed = Stopwatch.StartNew();
        while (records.Count < count && elapsed.Elapsed < s_partitionWait)
        {
            foreach (ConsumerRecord<byte[], byte[]> record in consumer.Poll(s_readBackPoll))
            {
                records.Add((record.Key(), record.Value()));
            }
        }

        return records;
    }

    private KafkaConsumer<byte[], byte[]> ReadBackConsumer(string topic, int partition, long fromOffset)
    {
        Dictionary<string, object?> configs = new Dictionary<string, object?>
        {
            ["bootstrap.servers"] = _broker.ExternalBootstrap!,
            ["group.protocol"] = "consumer",
            ["group.id"] = "dotnet-read-back-" + Guid.NewGuid().ToString("N").Substring(0, 12),
            ["enable.auto.commit"] = "false",
        };
        KafkaConsumer<byte[], byte[]> consumer =
            KafkaConsumer<byte[], byte[]>.Create(configs, Serdes.ByteArray().Deserializer(), Serdes.ByteArray().Deserializer());
        try
        {
            TopicPartition tp = new TopicPartition(topic, partition);
            consumer.Assign(new[] { tp });
            consumer.Seek(tp, fromOffset);
            return consumer;
        }
        catch
        {
            // The caller's using takes the consumer only once this returns.
            consumer.Dispose();
            throw;
        }
    }

    /// <summary>A header of the user's own.</summary>
    private sealed class UserHeader : IHeader
    {
        private readonly string _key;
        private readonly byte[]? _value;

        internal UserHeader(string key, byte[]? value)
        {
            _key = key;
            _value = value;
        }

        public string Key() => _key;

        public byte[]? Value() => _value;
    }

    /// <summary>
    /// A bytes serializer whose headers form adds a header of the user's own to the record's headers. The async forms
    /// do the same.
    /// </summary>
    private sealed class UserHeaderAddingSerializer : ISerializerWithHeaders<byte[]>, IAsyncSerializerWithHeaders<byte[]>
    {
        public ReadOnlyMemory<byte>? Serialize(string topic, byte[]? data) =>
            data is null ? (ReadOnlyMemory<byte>?)null : data;

        public ReadOnlyMemory<byte>? Serialize(string topic, IHeaders headers, byte[]? data)
        {
            headers.Add(new UserHeader("schema-id", Encoding.UTF8.GetBytes("7")));
            return Serialize(topic, data);
        }

        public ValueTask<ReadOnlyMemory<byte>?> Serialize(
            string topic, byte[]? data, CancellationToken cancellationToken) =>
            new ValueTask<ReadOnlyMemory<byte>?>(Serialize(topic, data));

        public ValueTask<ReadOnlyMemory<byte>?> Serialize(
            string topic, IHeaders headers, byte[]? data, CancellationToken cancellationToken) =>
            new ValueTask<ReadOnlyMemory<byte>?>(Serialize(topic, headers, data));
    }

    /// <summary>Returns the memory it is given unchanged, <see langword="null"/> included.</summary>
    private sealed class MemorySerializer : ISerializer<ReadOnlyMemory<byte>?>
    {
        internal static readonly MemorySerializer Instance = new MemorySerializer();

        public ReadOnlyMemory<byte>? Serialize(string topic, ReadOnlyMemory<byte>? data) => data;
    }
}
