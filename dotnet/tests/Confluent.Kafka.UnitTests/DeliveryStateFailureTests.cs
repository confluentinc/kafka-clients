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
using System.Reflection;
using System.Text;

using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Errors;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Internal;
using Confluent.Kafka.Internal.Interop;
using Confluent.Kafka.Producer;

using Xunit;

namespace Confluent.Kafka.UnitTests;

/// <summary>
/// A send that failed holds its producer only while the core still owes its callback, as Java's
/// <c>KafkaProducer#doSend</c> decides it: a record that reached the accumulator before <c>maybeAddPartition</c>
/// threw fires its callback with its batch, so it holds the producer until that callback fired or the close
/// completed; one rejected before the append never fires it, so it lets go of the producer at once.
/// </summary>
public sealed class DeliveryStateFailureTests
{
    private const BindingFlags Private = BindingFlags.NonPublic | BindingFlags.Instance;

    private const string NotInATransaction = "Cannot add partition t-0 to transaction while in state  READY";

    private static readonly TimeSpan s_deadline = TimeSpan.FromSeconds(30);

    public static TheoryData<Exception, bool> Failures() => new TheoryData<Exception, bool>
    {
        // Thrown by maybeAddPartition after the append: the callback is owed.
        { new IllegalStateException(NotInATransaction), true },
        { new KafkaException("Cannot execute transactional method because we are in an error state"), true },
        // Thrown before the append: never.
        { new IllegalStateException("Cannot perform operation after producer has been closed"), false },
        { new KafkaException("Producer closed while send in progress"), false },
        { new KafkaException("Producer closed while allocating memory"), false },
        { new BootstrapResolutionException("Failed to resolve bootstrap servers"), false },
        { new InterruptException("interrupted"), false },
        { new SerializationException("bad"), false },
        { new ArgumentException("Invalid partition given with record: 7 is not in the range [0...1]."), false },
    };

    // The refusals of a closed producer, each thrown before the append: throwIfProducerClosed, the relabelling of a
    // close racing the metadata wait, and BufferPool#allocate's refusal of a send waiting for buffer memory.
    public static TheoryData<Exception> ClosedRefusals() => new TheoryData<Exception>
    {
        new IllegalStateException("Cannot perform operation after producer has been closed"),
        new KafkaException("Producer closed while send in progress"),
        new KafkaException("Producer closed while allocating memory"),
    };

    [Theory]
    [MemberData(nameof(Failures))]
    public void CallbackOwed_FollowsJavasDoSend(Exception failure, bool owed)
    {
        Assert.Equal(owed, DeliveryState.CallbackOwed(failure));
    }

    [Fact]
    public void AFailedSendWhoseCallbackIsOwed_HoldsTheProducerUntilTheCloseCompleted()
    {
        KafkaProducer<byte[], byte[]> producer = UnreachableProducer();
        DeliveryState state = FailedSend(producer, new IllegalStateException(NotInATransaction));

        Assert.NotNull(HeldProducer(state));
        Assert.Contains(state, Kept(producer));

        TestTimeout.Run(producer.Dispose, s_deadline);

        Assert.Null(HeldProducer(state));
        state.Release();
    }

    [Theory]
    [MemberData(nameof(ClosedRefusals))]
    public void AFailedSendWhoseCallbackIsNeverOwed_LetsGoOfTheProducerAtOnce(Exception refusal)
    {
        KafkaProducer<byte[], byte[]> producer = UnreachableProducer();
        DeliveryState state = FailedSend(producer, refusal);

        Assert.Null(HeldProducer(state));
        Assert.Contains(state, Kept(producer));

        TestTimeout.Run(producer.Dispose, s_deadline);
        state.Release();
    }

    private static KafkaProducer<byte[], byte[]> UnreachableProducer() =>
        KafkaProducer<byte[], byte[]>.Create(
            new Dictionary<string, object?> { ["bootstrap.servers"] = "127.0.0.1:1" },
            Serdes.ByteArray().Serializer(),
            Serdes.ByteArray().Serializer());

    private static object Native(KafkaProducer<byte[], byte[]> producer) =>
        producer.GetType().GetField("_native", Private)!.GetValue(producer)!;

    // A send's state, holding the producer as NativeProducer.Send's does, whose send then failed with `failure`.
    private static DeliveryState FailedSend(KafkaProducer<byte[], byte[]> producer, Exception failure)
    {
        object native = Native(producer);
        DeliveryReporter reporter = (DeliveryReporter)native.GetType().GetField("_reporter", Private)!.GetValue(native)!;
        SafeProducerHandle handle = (SafeProducerHandle)native.GetType().GetField("_handle", Private)!.GetValue(native)!;
        DeliveryState state = new DeliveryState(
            reporter, KafkaFutureImpl<RecordMetadata>.ForSend(), callback: null, "t", -1);
        state.HoldProducer(handle);
        state.KeepAfterFailure(failure);
        return state;
    }

    private static object? HeldProducer(DeliveryState state) =>
        typeof(DeliveryState).GetField("_producer", Private)!.GetValue(state);

    private static HashSet<DeliveryState> Kept(KafkaProducer<byte[], byte[]> producer)
    {
        object native = Native(producer);
        DeliveryReporter reporter = (DeliveryReporter)native.GetType().GetField("_reporter", Private)!.GetValue(native)!;
        HashSet<DeliveryState> kept = (HashSet<DeliveryState>)typeof(DeliveryReporter).GetField("_kept", Private)!.GetValue(reporter)!;
        lock (kept)
        {
            return new HashSet<DeliveryState>(kept);
        }
    }
}
