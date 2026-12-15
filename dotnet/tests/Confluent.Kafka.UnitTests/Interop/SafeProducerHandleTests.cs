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
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka.Internal;
using Confluent.Kafka.Internal.Interop;
using Xunit;
using Stopwatch = System.Diagnostics.Stopwatch;

namespace Confluent.Kafka.UnitTests.Interop;

/// <summary>
/// Tests the producer handle's lifetime: create and dispose, the teardown order (close, wait for the calls in flight,
/// join the completion thread), the close from the completion thread, and the destroy, which the garbage collector
/// runs once nothing refers to the producer, closed or not, on the finalizer thread, never on the closing thread,
/// stopping the completion thread and then releasing the notify opaque.
/// </summary>
public sealed class SafeProducerHandleTests
{
    private static readonly TimeSpan s_deadline = TimeSpan.FromSeconds(30);

    [Fact]
    public void Create_ThenDispose_LeavesTheHandleToTheCollector()
    {
        NativeProducer producer = NativeProducer.Create(Config());
        SafeProducerHandle handle = producer.Handle;
        Assert.IsType<SafeKafkaProducerHandle>(handle);
        Assert.False(handle.IsInvalid);

        TestTimeout.Run(producer.Dispose, s_deadline);

        Assert.False(handle.IsClosed);
    }

    [Fact]
    public void Dispose_CalledTwice_IsSafe()
    {
        NativeProducer producer = NativeProducer.Create(Config());

        TestTimeout.Run(producer.Dispose, s_deadline);
        TestTimeout.Run(producer.Dispose, s_deadline);
    }

    [Fact]
    public async Task DisposeAsync_ThenDispose_IsSafe()
    {
        NativeProducer producer = NativeProducer.Create(Config());

        await TestTimeout.Run(() => producer.DisposeAsync().AsTask(), s_deadline);
        TestTimeout.Run(producer.Dispose, s_deadline);

        Assert.Throws<IllegalStateException>(() => producer.Handle);
    }

    [Fact]
    public void Handle_AfterDispose_ThrowsIllegalState()
    {
        NativeProducer producer = NativeProducer.Create(Config());

        TestTimeout.Run(producer.Dispose, s_deadline);

        IllegalStateException failure = Assert.Throws<IllegalStateException>(() => producer.Handle);
        Assert.Equal("Cannot perform operation after producer has been closed", failure.Message);
    }

    [Fact]
    public void Flush_AfterDispose_ThrowsIllegalState()
    {
        NativeProducer producer = NativeProducer.Create(Config());

        TestTimeout.Run(producer.Dispose, s_deadline);

        Assert.Throws<IllegalStateException>(() => producer.Flush());
    }

    [Fact]
    public void CreateAndDisposeMany_NoLeakOrCrash()
    {
        for (int i = 0; i < 20; i++)
        {
            NativeProducer producer = NativeProducer.Create(Config());
            Assert.False(producer.Handle.IsInvalid);
            TestTimeout.Run(producer.Dispose, s_deadline);
        }
    }

    [Fact]
    public void Dispose_StopsTheCompletionThread_AndDestroysNothing_TheCollectorThenDestroysOnceAndReleasesTheOpaque()
    {
        // DisposedOnAThread checks that the Dispose destroyed nothing while the producer is still referenced: once it
        // returns, another test's collection may destroy it.
        (DestroyProbe probe, CompletionThread completion, Thread completionThread, int closer) = DisposedOnAThread();

        Assert.False(completionThread.IsAlive);

        Collect(() => probe.Ran);

        Assert.Equal(1, probe.Count);
        Assert.NotEqual(closer, probe.ThreadId);
        Assert.NotEqual(Environment.CurrentManagedThreadId, probe.ThreadId);
        Assert.False(probe.OpaqueReleasedAtDestroy);
        Assert.True(OpaqueReleased(completion));
    }

    // Java's collected producer goes on with its I/O thread; here the completion thread of a producer never closed
    // ends once the collector destroyed it, and the finalizer thread is not blocked by the destroy.
    [Fact]
    public void AProducerNeverClosed_IsDestroyedOnceByTheCollector_WhichStopsItsCompletionThread()
    {
        (DestroyProbe probe, CompletionThread completion, Thread completionThread) = Abandoned();

        Stopwatch collecting = Stopwatch.StartNew();
        Collect(() => probe.Ran);
        collecting.Stop();

        Assert.Equal(1, probe.Count);
        Assert.NotEqual(Environment.CurrentManagedThreadId, probe.ThreadId);
        Assert.NotEqual(completionThread.ManagedThreadId, probe.ThreadId);
        Assert.True(probe.FinalizerTime < TimeSpan.FromSeconds(1), "the destroy took " + probe.FinalizerTime);
        Assert.True(completionThread.Join(s_deadline));
        Assert.True(OpaqueReleased(completion));
    }

    [Fact]
    public void Close_OnTheCompletionThread_TearsDownOnThatThread_AfterItsDrain_WithoutADestroy()
    {
        NativeProducer producer = NativeProducer.Create(Config());
        CompletionThread completion = CompletionOf(producer);
        Thread completionThread = ThreadOf(completion);
        DestroyProbe probe = DestroyProbe.Attach(producer, completion, completionThread);

        completion.Post(producer.Close);

        Assert.True(completionThread.Join(s_deadline));
        Assert.False(probe.Ran);
        Assert.False(OpaqueReleased(completion));
        Assert.Throws<IllegalStateException>(() => producer.Handle);
    }

    // The completion thread outlives a call in flight, so a callback that call queues (a mock completes its record
    // inside the send) still runs in its last drain: the destroy, which runs none, comes later, from the collector.
    [Fact]
    public void Dispose_WaitsForACallInFlight_BeforeTheLastDrain()
    {
        NativeProducer producer = NativeProducer.Create(Config());
        CompletionThread completion = CompletionOf(producer);
        Thread completionThread = ThreadOf(completion);
        DestroyProbe probe = DestroyProbe.Attach(producer, completion, completionThread);
        Invoke(producer, "EnterUse");

        Thread closer = new Thread(producer.Dispose);
        closer.Start();
        Assert.True(SpinWait.SpinUntil(() => (closer.ThreadState & ThreadState.WaitSleepJoin) != 0, s_deadline));

        Assert.False(completionThread.Join(TimeSpan.FromMilliseconds(200)));
        Assert.False(probe.Destroyed.Wait(TimeSpan.FromMilliseconds(200)));
        Assert.False(probe.Ran);

        Invoke(producer, "ExitUse");

        Assert.True(closer.Join(s_deadline));
        Assert.True(completionThread.Join(s_deadline));
        Assert.False(probe.Ran);

        // The producer stays referenced to here: unreferenced, a collection may destroy it before the last check.
        GC.KeepAlive(producer);
    }

    private static Dictionary<string, object?> Config() => new Dictionary<string, object?>
    {
        ["bootstrap.servers"] = "localhost:9092",
    };

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (DestroyProbe Probe, CompletionThread Completion, Thread CompletionThread) Abandoned()
    {
        NativeProducer producer = NativeProducer.Create(Config());
        CompletionThread completion = CompletionOf(producer);
        Thread completionThread = ThreadOf(completion);
        return (DestroyProbe.Attach(producer, completion, completionThread), completion, completionThread);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (DestroyProbe Probe, CompletionThread Completion, Thread CompletionThread, int Closer) DisposedOnAThread()
    {
        NativeProducer producer = NativeProducer.Create(Config());
        CompletionThread completion = CompletionOf(producer);
        Thread completionThread = ThreadOf(completion);
        DestroyProbe probe = DestroyProbe.Attach(producer, completion, completionThread);
        Thread closer = new Thread(producer.Dispose);
        closer.Start();
        Assert.True(closer.Join(s_deadline));
        Assert.False(probe.Ran);
        Assert.False(OpaqueReleased(completion));
        GC.KeepAlive(producer);
        return (probe, completion, completionThread, closer.ManagedThreadId);
    }

    private static void Collect(Func<bool> done)
    {
        Stopwatch waited = Stopwatch.StartNew();
        while (!done() && waited.Elapsed < s_deadline)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            Thread.Sleep(1);
        }

        Assert.True(done(), "the collector did not destroy the producer");
    }

    private static CompletionThread CompletionOf(NativeProducer producer) =>
        (CompletionThread)Field(typeof(NativeProducer), "_completion").GetValue(producer)!;

    private static Thread ThreadOf(CompletionThread completion) =>
        (Thread)Field(typeof(CompletionThread), "_thread").GetValue(completion)!;

    private static bool OpaqueReleased(CompletionThread completion) =>
        (int)Field(typeof(CompletionThread), "_opaqueReleased").GetValue(completion)! != 0;

    private static void Invoke(NativeProducer producer, string method) =>
        (typeof(NativeProducer).GetMethod(method, BindingFlags.NonPublic | BindingFlags.Instance)
            ?? throw new InvalidOperationException(nameof(NativeProducer) + " has no method " + method + "."))
        .Invoke(producer, null);

    private static FieldInfo Field(Type type, string name) =>
        type.GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)
        ?? throw new InvalidOperationException(type.Name + " has no field " + name + ".");

    /// <summary>
    /// Wraps the action the handle runs after its destroy, to record where and when the destroy ran. Only the handle
    /// holds that action, so a test holding the probe does not keep the producer alive.
    /// </summary>
    private sealed class DestroyProbe
    {
        private readonly CompletionThread _completion;
        private readonly Thread _completionThread;

        private DestroyProbe(CompletionThread completion, Thread completionThread)
        {
            _completion = completion;
            _completionThread = completionThread;
        }

        internal ManualResetEventSlim Destroyed { get; } = new ManualResetEventSlim();

        internal bool Ran => Count > 0;

        internal int Count { get; private set; }

        internal TimeSpan FinalizerTime { get; private set; }

        internal int ThreadId { get; private set; }

        internal bool CompletionThreadAlive { get; private set; }

        internal bool OpaqueReleasedAtDestroy { get; private set; }

        internal static DestroyProbe Attach(NativeProducer producer, CompletionThread completion, Thread completionThread)
        {
            SafeProducerHandle handle = producer.Handle;
            Action release = (Action)Field(typeof(SafeClientHandle), "_afterDestroy").GetValue(handle)!;
            var probe = new DestroyProbe(completion, completionThread);
            handle.ReleaseAfterDestroy(() => probe.AfterDestroy(release));
            return probe;
        }

        private void AfterDestroy(Action release)
        {
            Stopwatch running = Stopwatch.StartNew();
            Count++;
            ThreadId = Environment.CurrentManagedThreadId;
            CompletionThreadAlive = _completionThread.IsAlive && Thread.CurrentThread != _completionThread;
            OpaqueReleasedAtDestroy = OpaqueReleased(_completion);
            release();
            FinalizerTime = running.Elapsed;
            Destroyed.Set();
        }
    }
}
