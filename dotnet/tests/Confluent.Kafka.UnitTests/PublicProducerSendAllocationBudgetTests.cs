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
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Common.Header;
using Confluent.Kafka.Common.Header.Internals;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Producer;
using Xunit;

namespace Confluent.Kafka.UnitTests;

// GC.GetAllocatedBytesForCurrentThread has no net462 equivalent, so the class is net8.0+ only.
#if NET8_0_OR_GREATER

/// <summary>
/// The send-path allocation audit for the async <c>Send</c>: a large value costs the same as a small one (the key
/// and value are pinned, never copied onto the heap), and the absolute per-send caller-thread cost stays within
/// its budget, with two built-in serializers and with serializers that are awaited and complete at once. Measured
/// with the per-thread allocation counter around the synchronous part of Send, best of N.
/// </summary>
public sealed class PublicProducerSendAllocationBudgetTests
{
    private static readonly TimeSpan s_deadline = TimeSpan.FromSeconds(30);

    private const string Topic = "send-alloc-topic";

    private const int SendCount = 64;
    private const int SmallValueSize = 64;
    private const int LargeValueSize = 512 * 1024;

    // A generous ceiling on the value-size-independent per-send cost that still catches a value-sized copy
    // (~LargeValueSize bytes per send) or a Task-scoped pin.
    private const long PerSendBudgetBytes = 512;

    // Each measurement is repeated and the lowest result taken.
    private const int MeasurementAttempts = 4;

    // The absolute per-send budget, which the marginal budget cannot see: the measured 448 B (net10.0; the delivery
    // state, the record's future, an AsyncKafkaFutureImpl with the field that caches the Get() task, the delivery task
    // and the record, which makes no RecordHeaders when it has no headers) plus 8 B, less than one more object.
    private const long FastPathPerSendBudgetBytes = 456;

    // The same send through two serializers that are not built-ins and complete at once, so the awaited path runs with
    // no wait: the measured 448 B (net10.0), the fast path's, as the mock makes a new RecordHeaders for a serializer
    // only when it has the headers form, which these have not; the budget is 72 B above it.
    private const long AwaitedPathPerSendBudgetBytes = 520;

    // The same on an unoptimized (Debug) library, where each async method's state machine is a heap object although
    // the serializers complete at once: the measured 1136 B (net10.0); the budget is 72 B above it.
    private const long AwaitedPathPerSendUnoptimizedBudgetBytes = 1208;

    // More attempts than the marginal test, as an absolute figure has no matched pair to cancel a one-off allocation.
    private const int AbsoluteMeasurementAttempts = 8;

    [Fact]
    public async Task Send_PerRecordAllocation_HasNoValueSizedCopy()
    {
        byte[] key = MakeBytes(16, 0xAB);
        byte[] smallValue = MakeBytes(SmallValueSize, 0xCD);
        byte[] largeValue = MakeBytes(LargeValueSize, 0xCD);

        AsyncMockProducer<byte[], byte[]> producer = new AsyncMockProducer<byte[], byte[]>(new AsyncByteArraySerializer(), new AsyncByteArraySerializer());
        using IDisposable producerDisposal = TestTimeout.Disposal(producer);

        // Warm up so the measured runs are steady-state.
        for (int i = 0; i < 3; i++)
        {
            _ = FireAndMeasure(producer, smallValue, key, out Task<RecordMetadata>[] warmup);
            await AwaitAll(warmup);
        }

        // Best of N over matched small/large pairs: a one-off allocation is noise, while a value-sized copy would add
        // ~LargeValueSize bytes to every attempt.
        long smallBytes = 0;
        long largeBytes = 0;
        long perSendMarginal = long.MaxValue;
        for (int attempt = 0; attempt < MeasurementAttempts; attempt++)
        {
            long small = FireAndMeasure(producer, smallValue, key, out Task<RecordMetadata>[] smallSends);
            await AwaitAll(smallSends);

            long large = FireAndMeasure(producer, largeValue, key, out Task<RecordMetadata>[] largeSends);
            await AwaitAll(largeSends);

            long marginal = (large - small) / SendCount;
            if (marginal < perSendMarginal)
            {
                perSendMarginal = marginal;
                smallBytes = small;
                largeBytes = large;
            }
        }

        Assert.True(
            perSendMarginal <= PerSendBudgetBytes,
            $"Per-send caller-thread allocation marginal {perSendMarginal} B exceeded the budget " +
            $"{PerSendBudgetBytes} B (small={smallBytes} B, large={largeBytes} B over {SendCount} sends) — " +
            "a value-sized managed copy or a Task-scoped pin would show here.");
    }

    [Fact]
    public async Task Send_FastPath_PerRecordAllocation_StaysWithinItsMeasuredBudget()
    {
        // Send(record) allocates nothing for the first stage. Measured absolutely (bytes per Send over 64 sends, no
        // token, no callback, best of 8), against a budget that one more Task-sized allocation per send exceeds.
        byte[] key = MakeBytes(16, 0xAB);
        byte[] value = MakeBytes(SmallValueSize, 0xCD);

        AsyncMockProducer<byte[], byte[]> producer = new AsyncMockProducer<byte[], byte[]>(new AsyncByteArraySerializer(), new AsyncByteArraySerializer());
        using IDisposable producerDisposal = TestTimeout.Disposal(producer);

        for (int i = 0; i < 3; i++)
        {
            _ = FireAndMeasure(producer, value, key, out Task<RecordMetadata>[] warmup);
            await AwaitAll(warmup);
        }

        // Best of N: a per-send regression raises every attempt, the minimum included.
        long bytes = long.MaxValue;
        for (int attempt = 0; attempt < AbsoluteMeasurementAttempts; attempt++)
        {
            long measured = FireAndMeasure(producer, value, key, out Task<RecordMetadata>[] sends);
            await AwaitAll(sends);
            bytes = Math.Min(bytes, measured);
        }

        long perSend = bytes / SendCount;
        Assert.True(
            perSend <= FastPathPerSendBudgetBytes,
            $"Fast-path Send per-send caller-thread allocation {perSend} B exceeded the budget " +
            $"{FastPathPerSendBudgetBytes} B ({bytes} B over {SendCount} sends) — the first stage must " +
            "allocate nothing of its own, and the record's future must stay one engine object.");
    }

    [Fact]
    public async Task Send_AwaitedPath_CompletedSerializers_PerRecordAllocation_StaysWithinItsMeasuredBudget()
    {
        // Serializers that are awaited but complete at once box no state machine and copy nothing. Measured as the
        // fast path is.
        byte[] key = MakeBytes(16, 0xAB);
        byte[] value = MakeBytes(SmallValueSize, 0xCD);

        AsyncMockProducer<byte[], byte[]> producer = new AsyncMockProducer<byte[], byte[]>(new CompletedSerializer(), new CompletedSerializer());
        using IDisposable producerDisposal = TestTimeout.Disposal(producer);

        for (int i = 0; i < 3; i++)
        {
            _ = FireAndMeasure(producer, value, key, out Task<RecordMetadata>[] warmup);
            await AwaitAll(warmup);
        }

        long bytes = long.MaxValue;
        for (int attempt = 0; attempt < AbsoluteMeasurementAttempts; attempt++)
        {
            long measured = FireAndMeasure(producer, value, key, out Task<RecordMetadata>[] sends);
            await AwaitAll(sends);
            bytes = Math.Min(bytes, measured);
        }

        long budget = LibraryBuild.IsOptimized
            ? AwaitedPathPerSendBudgetBytes
            : AwaitedPathPerSendUnoptimizedBudgetBytes;
        long perSend = bytes / SendCount;
        Assert.True(
            perSend <= budget,
            $"Awaited-path Send per-send caller-thread allocation {perSend} B exceeded the budget " +
            $"{budget} B ({bytes} B over {SendCount} sends, optimized library: {LibraryBuild.IsOptimized}) — " +
            "serializers that complete at once must not cost a boxed state machine or a copy.");
    }

    [Fact]
    public async Task Send_AwaitedPath_PerRecordAllocation_HasNoValueSizedCopy()
    {
        // The bytes an awaited serializer returns are pinned, not copied: a large value costs what a small one does.
        byte[] key = MakeBytes(16, 0xAB);
        byte[] small = MakeBytes(SmallValueSize, 0xCD);
        byte[] large = MakeBytes(LargeValueSize, 0xEF);

        AsyncMockProducer<byte[], byte[]> producer = new AsyncMockProducer<byte[], byte[]>(new CompletedSerializer(), new CompletedSerializer());
        using IDisposable producerDisposal = TestTimeout.Disposal(producer);

        for (int i = 0; i < 3; i++)
        {
            _ = FireAndMeasure(producer, small, key, out Task<RecordMetadata>[] warmup);
            await AwaitAll(warmup);
        }

        long smallBytes = 0;
        long largeBytes = 0;
        long perSendMarginal = long.MaxValue;
        for (int attempt = 0; attempt < MeasurementAttempts; attempt++)
        {
            long measuredSmall = FireAndMeasure(producer, small, key, out Task<RecordMetadata>[] smallSends);
            await AwaitAll(smallSends);
            long measuredLarge = FireAndMeasure(producer, large, key, out Task<RecordMetadata>[] largeSends);
            await AwaitAll(largeSends);

            long marginal = (measuredLarge - measuredSmall) / SendCount;
            if (marginal < perSendMarginal)
            {
                perSendMarginal = marginal;
                smallBytes = measuredSmall;
                largeBytes = measuredLarge;
            }
        }

        Assert.True(
            perSendMarginal <= PerSendBudgetBytes,
            $"Awaited-path Send per-send marginal allocation {perSendMarginal} B exceeded the budget " +
            $"{PerSendBudgetBytes} B (small={smallBytes} B, large={largeBytes} B over {SendCount} sends) — " +
            "the bytes a serializer returns must be pinned, not copied.");
    }

    [Fact]
    public async Task Send_NativeMemoryValue_PerRecordAllocation_HasNoValueSizedCopy()
    {
        byte[] key = MakeBytes(16, 0xAB);
        using NativeMemoryManager smallValue = new NativeMemoryManager(SmallValueSize);
        using NativeMemoryManager largeValue = new NativeMemoryManager(LargeValueSize);

        AsyncMockProducer<byte[], ReadOnlyMemory<byte>?> producer =
            new AsyncMockProducer<byte[], ReadOnlyMemory<byte>?>(new AsyncByteArraySerializer(), new AsyncReadOnlyMemorySerializer());
        using IDisposable producerDisposal = TestTimeout.Disposal(producer);

        for (int i = 0; i < 3; i++)
        {
            _ = FireAndMeasureMemory(producer, smallValue.Memory, key, out Task<RecordMetadata>[] warmup);
            await AwaitAll(warmup);
        }

        long smallBytes = 0;
        long largeBytes = 0;
        long perSendMarginal = long.MaxValue;
        for (int attempt = 0; attempt < MeasurementAttempts; attempt++)
        {
            long small = FireAndMeasureMemory(producer, smallValue.Memory, key, out Task<RecordMetadata>[] smallSends);
            await AwaitAll(smallSends);

            long large = FireAndMeasureMemory(producer, largeValue.Memory, key, out Task<RecordMetadata>[] largeSends);
            await AwaitAll(largeSends);

            long marginal = (large - small) / SendCount;
            if (marginal < perSendMarginal)
            {
                perSendMarginal = marginal;
                smallBytes = small;
                largeBytes = large;
            }
        }

        Assert.True(
            perSendMarginal <= PerSendBudgetBytes,
            $"Per-send caller-thread allocation marginal {perSendMarginal} B exceeded the budget " +
            $"{PerSendBudgetBytes} B (small={smallBytes} B, large={largeBytes} B over {SendCount} sends) — " +
            "a native-memory value must be pinned in place, never copied onto the heap.");
    }

    private static long FireAndMeasureMemory(
        AsyncMockProducer<byte[], ReadOnlyMemory<byte>?> producer,
        ReadOnlyMemory<byte> value,
        byte[] key,
        out Task<RecordMetadata>[] sends)
    {
        Task<RecordMetadata>[] tasks = new Task<RecordMetadata>[SendCount];

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < SendCount; i++)
        {
            tasks[i] = producer.Send(
                new ProducerRecord<byte[], ReadOnlyMemory<byte>?>(Topic, value: value, key: key, partition: 0)).Delivery();
        }

        long after = GC.GetAllocatedBytesForCurrentThread();

        sends = tasks;
        return after - before;
    }

    private static long FireAndMeasure(AsyncMockProducer<byte[], byte[]> producer, byte[] value, byte[] key, out Task<RecordMetadata>[] sends)
    {
        // Pre-allocate the task array OUTSIDE the measured window (its allocation is not per-send).
        Task<RecordMetadata>[] tasks = new Task<RecordMetadata>[SendCount];

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < SendCount; i++)
        {
            // Same `value` / `key` references across sends — the value buffer is NOT re-allocated
            // per send, so any value-sized allocation here would come from the send path itself.
            tasks[i] = producer.Send(new ProducerRecord<byte[], byte[]>(Topic, value: value, key: key, partition: 0)).Delivery();
        }

        long after = GC.GetAllocatedBytesForCurrentThread();

        sends = tasks;
        return after - before;
    }

    private static async Task AwaitAll(Task<RecordMetadata>[] sends) =>
        await TestTimeout.Run(() => Task.WhenAll(sends), s_deadline);

    /// <summary>A byte-array serializer that is not a built-in, so it is awaited, and that completes at once.</summary>
    private sealed class CompletedSerializer : IAsyncSerializer<byte[]>
    {
        public ValueTask<ReadOnlyMemory<byte>?> Serialize(
            string topic, byte[]? data, CancellationToken cancellationToken) =>
            new ValueTask<ReadOnlyMemory<byte>?>(data is null ? (ReadOnlyMemory<byte>?)null : data);
    }

    private static byte[] MakeBytes(int size, byte fill)
    {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++)
        {
            bytes[i] = fill;
        }

        return bytes;
    }
}

#endif
