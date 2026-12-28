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
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Internal;
using Confluent.Kafka.Producer;

using Xunit;

using static Confluent.Kafka.UnitTests.UnreachableProducers;

namespace Confluent.Kafka.UnitTests;

/// <summary>
/// The topic of a delivered record's <see cref="RecordMetadata"/> is the record's own string, not a copy decoded from
/// the core: on the mocks, whose completions run on the completion thread, and on the real producers, whose refused
/// records complete inside the sync <c>Send</c> or on a task of the core's. A topic holding a surrogate pair is read
/// back from the core and still equals the record's.
/// </summary>
public sealed class ProducerMetadataTopicTests
{
    private const int MaxBlockMs = 200;

    private static readonly byte[] s_value = Encoding.UTF8.GetBytes("v");

    [Theory]
    [InlineData("metadata-topic")]
    [InlineData("tópico-ü")]
    public void MockProducer_TheMetadataTopic_IsTheRecordsOwnString(string name)
    {
        MockProducer<byte[], byte[]> producer =
            new MockProducer<byte[], byte[]>(Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer());
        using IDisposable teardown = TestTimeout.Disposal(producer);
        string topic = Copy(name);
        Capture callback = new Capture();

        RecordMetadata metadata = null!;
        TestTimeout.Run(() => metadata = producer.Send(Record(topic), callback).Get(), Deadline);

        Assert.Same(topic, metadata.Topic());
        Assert.Same(metadata, callback.Metadata);
    }

    [Theory]
    [InlineData("metadata-topic")]
    [InlineData("tópico-ü")]
    public async Task AsyncMockProducer_TheMetadataTopic_IsTheRecordsOwnString(string name)
    {
        AsyncMockProducer<byte[], byte[]> producer =
            new AsyncMockProducer<byte[], byte[]>(new AsyncByteArraySerializer(), new AsyncByteArraySerializer());
        await using IAsyncDisposable teardown = TestTimeout.AsyncDisposal(producer);
        string topic = Copy(name);
        Capture callback = new Capture();

        AsyncKafkaFuture<RecordMetadata> future =
            await TestTimeout.Run(() => producer.Send(Record(topic), callback).AsTask(), Deadline);
        RecordMetadata metadata = await TestTimeout.Run(() => future.Get(), Deadline);

        Assert.Same(topic, metadata.Topic());
        Assert.Same(metadata, callback.Metadata);
    }

    [Fact]
    public void MockProducer_ATopicWithASurrogatePair_IsReadBackEqual()
    {
        MockProducer<byte[], byte[]> producer =
            new MockProducer<byte[], byte[]>(Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer());
        using IDisposable teardown = TestTimeout.Disposal(producer);
        string topic = "t😀u";

        RecordMetadata metadata = null!;
        TestTimeout.Run(() => metadata = producer.Send(Record(topic)).Get(), Deadline);

        Assert.Equal(topic, metadata.Topic());
    }

    [Fact]
    public void KafkaProducer_ARecordRefusedInsideSend_SeesItsOwnTopicString()
    {
        using KafkaProducer<byte[], byte[]> producer = Sync(MaxBlockMs);
        using IDisposable teardown = TestTimeout.Disposal(producer);
        string topic = Topic("refused-topic");
        Capture callback = new Capture();

        KafkaFuture<RecordMetadata> future = producer.Send(Record(topic), callback);

        Assert.True(future.IsDone());
        Assert.NotNull(callback.Exception);
        Assert.Same(topic, callback.Metadata!.Topic());
        Assert.Equal(-1L, callback.Metadata.Offset());
    }

    [Fact]
    public async Task AsyncKafkaProducer_AQueuedRecordRefusedLater_SeesItsOwnTopicString()
    {
        AsyncKafkaProducer<byte[], byte[]> producer = await Async(MaxBlockMs);
        await using IAsyncDisposable teardown = TestTimeout.AsyncDisposal(producer);
        string topic = Topic("refused-topic");
        Capture callback = new Capture();

        AsyncKafkaFuture<RecordMetadata> future =
            await TestTimeout.Run(() => producer.Send(Record(topic), callback).AsTask(), Deadline);
        _ = await Assert.ThrowsAsync<ExecutionException>(() => TestTimeout.Run(() => future.Get(), Deadline));

        Assert.NotNull(callback.Exception);
        Assert.Same(topic, callback.Metadata!.Topic());
    }

    [Fact]
    public void MockProducer_ATopicWithALoneSurrogate_ReadsTheCoresCopy_AfterACleanTopicWasMemoized()
    {
        MockProducer<byte[], byte[]> producer =
            new MockProducer<byte[], byte[]>(Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer());
        using IDisposable teardown = TestTimeout.Disposal(producer);
        string clean = Copy("clean-topic");
        RecordMetadata first = null!;
        RecordMetadata second = null!;
        RecordMetadata third = null!;

        TestTimeout.Run(() => first = producer.Send(Record(clean)).Get(), Deadline);
        TestTimeout.Run(() => second = producer.Send(Record("t\uD800u")).Get(), Deadline);
        TestTimeout.Run(() => third = producer.Send(Record(clean)).Get(), Deadline);

        Assert.Same(clean, first.Topic());
        Assert.Equal("t?u", second.Topic());
        Assert.Same(clean, third.Topic());
    }

    [Fact]
    public void TheCleanTopicMemo_IsPerProducer_AndNeverHoldsASurrogateTopic()
    {
        NativeProducer one = NativeProducer.CreateMock(autoComplete: true);
        using IDisposable oneTeardown = TestTimeout.Disposal(one);
        NativeProducer two = NativeProducer.CreateMock(autoComplete: true);
        using IDisposable twoTeardown = TestTimeout.Disposal(two);
        DeliveryReporter first = ReporterOf(one);
        DeliveryReporter second = ReporterOf(two);
        string clean = Copy("clean-topic");

        Assert.False(first.TopicHasSurrogate(clean));
        Assert.Same(clean, MemoOf(first));
        Assert.Null(MemoOf(second));

        Assert.True(first.TopicHasSurrogate("t\uD800u"));
        Assert.True(first.TopicHasSurrogate("t\uD83D\uDE00u"));
        Assert.Same(clean, MemoOf(first));

        string other = Copy("other-topic");
        Assert.False(second.TopicHasSurrogate(other));
        Assert.Same(other, MemoOf(second));
        Assert.Same(clean, MemoOf(first));
    }

    private static DeliveryReporter ReporterOf(NativeProducer producer) =>
        (DeliveryReporter)typeof(NativeProducer)
            .GetField("_reporter", BindingFlags.NonPublic | BindingFlags.Instance)!
            .GetValue(producer)!;

    private static string? MemoOf(DeliveryReporter reporter) =>
        (string?)typeof(DeliveryReporter)
            .GetField("_topicWithoutSurrogate", BindingFlags.NonPublic | BindingFlags.Instance)!
            .GetValue(reporter);

    // A string of its own, so a reference check cannot pass through string interning.
    private static string Copy(string value) => new string(value.ToCharArray());

    private static ProducerRecord<byte[], byte[]> Record(string topic) =>
        new ProducerRecord<byte[], byte[]>(topic, value: s_value);

    private sealed class Capture : ICallback
    {
        private RecordMetadata? _metadata;
        private Exception? _exception;

        internal RecordMetadata? Metadata => Volatile.Read(ref _metadata);

        internal Exception? Exception => Volatile.Read(ref _exception);

        public void OnCompletion(RecordMetadata metadata, Exception? exception)
        {
            Volatile.Write(ref _exception, exception);
            Volatile.Write(ref _metadata, metadata);
        }
    }
}
