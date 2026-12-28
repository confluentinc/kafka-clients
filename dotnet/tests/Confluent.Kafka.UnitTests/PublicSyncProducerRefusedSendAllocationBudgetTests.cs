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

#if NET8_0_OR_GREATER

using System;
using System.Text;

using Confluent.Kafka.Common;
using Confluent.Kafka.Producer;

using Xunit;
using Xunit.Abstractions;

using static Confluent.Kafka.UnitTests.UnreachableProducers;

namespace Confluent.Kafka.UnitTests;

/// <summary>
/// The caller-thread cost of a sync <c>KafkaProducer.Send</c> whose record the core refuses inside the call: on an
/// unreachable broker with <c>max.block.ms</c> 0 the metadata wait fails at once, so the record's synchronous delivery
/// callback runs on the caller's thread, and the whole send, record and outcome included, is measured there.
/// </summary>
public sealed class PublicSyncProducerRefusedSendAllocationBudgetTests
{
    private const string Topic = "sync-refused-send-alloc-topic";

    private const int SendCount = 64;

    private const int WarmupRounds = 3;

    // Best of N: a one-off allocation (a growth, a first use) raises one attempt, while a real per-send regression
    // raises every attempt, the minimum included.
    private const int MeasurementAttempts = 8;

    // The measured 664 B (net10.0, both library builds; the record, which makes no RecordHeaders when it has no
    // headers, the delivery state, the record's future, the RecordMetadata and the timeout error the core refused the
    // record with) plus 16 B, less than one more object (24 B).
    private const long PerSendBudgetBytes = 680;

    private static readonly byte[] s_value = Encoding.UTF8.GetBytes("v");

    private readonly ITestOutputHelper _output;

    public PublicSyncProducerRefusedSendAllocationBudgetTests(ITestOutputHelper output)
    {
        _output = output;
    }

    [Fact]
    public void RefusedSend_PerSendCallerThreadAllocation_StaysWithinItsMeasuredBudget()
    {
        using KafkaProducer<byte[], byte[]> producer = Sync(0);
        using IDisposable teardown = TestTimeout.Disposal(producer);

        // Pre-allocated outside every measured window; storing a future into it allocates nothing.
        KafkaFuture<RecordMetadata>[] futures = new KafkaFuture<RecordMetadata>[SendCount];

        for (int round = 0; round < WarmupRounds; round++)
        {
            _ = SendAndMeasure(producer, futures);
            AssertRefused(futures);
        }

        long bytes = long.MaxValue;
        for (int attempt = 0; attempt < MeasurementAttempts; attempt++)
        {
            bytes = Math.Min(bytes, SendAndMeasure(producer, futures));
            AssertRefused(futures);
        }

        long perSend = bytes / SendCount;
        _output.WriteLine(
            $"Refused sync send, caller thread: {perSend} B/send ({bytes} B over {SendCount} sends, best of " +
            $"{MeasurementAttempts}).");

        Assert.True(
            perSend <= PerSendBudgetBytes,
            $"A refused sync send allocated {perSend} B on the caller's thread, over the budget {PerSendBudgetBytes} B " +
            $"({bytes} B over {SendCount} sends, best of {MeasurementAttempts}).");
    }

    private static long SendAndMeasure(KafkaProducer<byte[], byte[]> producer, KafkaFuture<RecordMetadata>[] futures)
    {
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < SendCount; i++)
        {
            futures[i] = producer.Send(new ProducerRecord<byte[], byte[]>(Topic, value: s_value));
        }

        return GC.GetAllocatedBytesForCurrentThread() - before;
    }

    // Each record was refused inside its Send, so its future is done before Send returned.
    private static void AssertRefused(KafkaFuture<RecordMetadata>[] futures)
    {
        foreach (KafkaFuture<RecordMetadata> future in futures)
        {
            Assert.True(future.IsDone());
            Assert.True(future.IsCompletedExceptionally());
        }
    }
}

#endif
