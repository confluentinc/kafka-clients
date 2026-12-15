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

namespace Confluent.Kafka.UnitTests.Interop;

/// <summary>
/// Tests the consumer handle's lifetime: create and dispose, the teardown order (refuse new calls, wait for the calls
/// in flight, close), the failed construction, and the destroy, which the garbage collector runs once nothing refers
/// to the consumer, closed or not, never the closing thread.
/// </summary>
public sealed class SafeConsumerHandleTests
{
    private const int HandleRaceRounds = 200;

    private const int HandleRaceCreators = 4;

    private const string ClassicProtocolMessage =
        "Classic group protocol is not yet supported in this client; set group.protocol=consumer (KIP-848).";

    private static readonly TimeSpan s_deadline = TimeSpan.FromSeconds(30);

    [Fact]
    public void MockConsumer_Create_ThenDispose_ClosesWithoutADestroy()
    {
        NativeConsumer consumer = NativeConsumer.CreateMock();
        SafeConsumerHandle handle = consumer.Handle;
        Assert.IsType<SafeMockConsumerHandle>(handle);
        Assert.False(handle.IsInvalid);
        DestroyProbe probe = DestroyProbe.Attach(handle);

        RunOnThread(consumer.Dispose);

        Assert.False(handle.IsClosed);
        Assert.Equal(0, probe.Count);
        GC.KeepAlive(handle);
    }

    [Fact]
    public void KafkaConsumer_Create_ThenDispose_ClosesWithoutADestroy()
    {
        NativeConsumer consumer = NativeConsumer.Create(Config());
        SafeConsumerHandle handle = consumer.Handle;
        Assert.IsType<SafeKafkaConsumerHandle>(handle);
        Assert.False(handle.IsInvalid);
        DestroyProbe probe = DestroyProbe.Attach(handle);

        RunOnThread(consumer.Dispose);

        Assert.False(handle.IsClosed);
        Assert.Equal(0, probe.Count);
        GC.KeepAlive(handle);
    }

    [Fact]
    public void KafkaConsumer_Close_ClosesWithoutADestroy_ThenDisposeIsSafe()
    {
        NativeConsumer consumer = NativeConsumer.Create(Config());
        SafeConsumerHandle handle = consumer.Handle;
        DestroyProbe probe = DestroyProbe.Attach(handle);

        RunOnThread(consumer.CloseSync);
        Assert.False(handle.IsClosed);
        Assert.Equal(0, probe.Count);

        TestTimeout.Run(consumer.Dispose, s_deadline);
        TestTimeout.Run(consumer.CloseSync, s_deadline);
        Assert.Equal(0, probe.Count);
        GC.KeepAlive(handle);
    }

    [Fact]
    public void Dispose_CalledTwice_ThenCollected_DestroysOnce()
    {
        DestroyProbe probe = DisposedTwice();

        Assert.Equal(0, probe.Count);
        Collect(() => probe.Count > 0);

        Assert.Equal(1, probe.Count);
        Assert.NotEqual(Environment.CurrentManagedThreadId, probe.ThreadId);
    }

    [Fact]
    public async Task DisposeAsync_ThenDispose_DestroysNothing()
    {
        NativeConsumer consumer = NativeConsumer.CreateMock();
        DestroyProbe probe = DestroyProbe.Attach(consumer.Handle);

        await TestTimeout.Run(() => consumer.DisposeAsync().AsTask(), s_deadline);
        TestTimeout.Run(consumer.Dispose, s_deadline);

        Assert.Equal(0, probe.Count);
        Assert.Throws<IllegalStateException>(() => consumer.Handle);
    }

    [Fact]
    public void Handle_AfterDispose_ThrowsIllegalState()
    {
        NativeConsumer consumer = NativeConsumer.CreateMock();

        TestTimeout.Run(consumer.Dispose, s_deadline);

        IllegalStateException failure = Assert.Throws<IllegalStateException>(() => consumer.Handle);
        Assert.Equal("This consumer has already been closed.", failure.Message);
    }

    [Fact]
    public void Getters_AfterDispose_ThrowIllegalState_AndWakeupIsANoOp()
    {
        NativeConsumer consumer = NativeConsumer.CreateMock();

        TestTimeout.Run(consumer.Dispose, s_deadline);

        Assert.Throws<IllegalStateException>(() => consumer.Assignment());
        Assert.Throws<IllegalStateException>(() => consumer.Subscription());
        Assert.Throws<IllegalStateException>(() => consumer.Paused());
        Assert.Throws<IllegalStateException>(() => consumer.GroupMetadata());
        consumer.Wakeup();
    }

    [Fact]
    public void CreateAndDisposeMany_MockConsumers_NoLeakOrCrash()
    {
        for (int i = 0; i < 100; i++)
        {
            NativeConsumer consumer = NativeConsumer.CreateMock();
            Assert.False(consumer.Handle.IsInvalid);
            TestTimeout.Run(consumer.Dispose, s_deadline);
        }
    }

    [Fact]
    public void Create_WithTheClassicProtocol_ThrowsTheCoreError()
    {
        Dictionary<string, object?> config = Config();
        config["group.protocol"] = "classic";

        for (int i = 0; i < 50; i++)
        {
            UnsupportedOperationException failure = Assert.Throws<UnsupportedOperationException>(() => NativeConsumer.Create(config));
            Assert.Equal(ClassicProtocolMessage, failure.Message);
        }
    }

    [Fact]
    public void CreateMock_WithAnUnknownResetStrategy_ThrowsTheCoreError()
    {
        IllegalArgumentException failure = Assert.Throws<IllegalArgumentException>(() => NativeConsumer.CreateMock("nowhere"));
        Assert.Equal("Unknown auto offset reset strategy: nowhere", failure.Message);
    }

    [Fact]
    public void Dispose_WaitsForACallInFlight_ThenCloses()
    {
        NativeConsumer consumer = NativeConsumer.CreateMock();
        SafeConsumerHandle handle = consumer.Handle;
        DestroyProbe probe = DestroyProbe.Attach(handle);
        int owner = EnterUse(consumer);

        Exception? closeFailure = null;
        Thread closer = new Thread(() => closeFailure = Record(consumer.Dispose));
        closer.Start();
        Assert.True(SpinWait.SpinUntil(() => (closer.ThreadState & ThreadState.WaitSleepJoin) != 0, s_deadline));

        Assert.False(closer.Join(TimeSpan.FromMilliseconds(200)));
        Assert.False(handle.IsClosed);
        Assert.Equal(0, probe.Count);
        Assert.Throws<IllegalStateException>(() => consumer.Assignment());

        ExitUse(consumer, owner);

        Assert.True(closer.Join(s_deadline));
        Assert.Null(closeFailure);
        Assert.False(handle.IsClosed);
        Assert.Equal(0, probe.Count);
        GC.KeepAlive(handle);
    }

    [Fact]
    public void Close_WaitsForACallInFlight_ThenCloses()
    {
        NativeConsumer consumer = NativeConsumer.CreateMock();
        SafeConsumerHandle handle = consumer.Handle;
        DestroyProbe probe = DestroyProbe.Attach(handle);
        int owner = EnterUse(consumer);

        Exception? closeFailure = null;
        Thread closer = new Thread(() => closeFailure = Record(consumer.CloseSync));
        closer.Start();
        Assert.True(SpinWait.SpinUntil(() => (closer.ThreadState & ThreadState.WaitSleepJoin) != 0, s_deadline));

        Assert.False(closer.Join(TimeSpan.FromMilliseconds(200)));
        Assert.False(handle.IsClosed);
        Assert.Equal(0, probe.Count);
        Assert.Empty(consumer.Subscription());

        ExitUse(consumer, owner);

        Assert.True(closer.Join(s_deadline));
        Assert.Null(closeFailure);
        Assert.False(handle.IsClosed);
        Assert.Equal(0, probe.Count);
        GC.KeepAlive(handle);
    }

    [Fact]
    public void Dispose_WhileOtherThreadsCreateCoreHandlesInsideAUse_RefusesThemOnceItReturns_WithoutADestroy()
    {
        for (int round = 0; round < HandleRaceRounds; round++)
        {
            NativeConsumer consumer = NativeConsumer.CreateMock(withPump: false);
            DestroyProbe probe = DestroyProbe.Attach(consumer.Handle);
            int started = 0;
            Exception? creatorFailure = null;
            Thread[] creators = new Thread[HandleRaceCreators];
            for (int i = 0; i < creators.Length; i++)
            {
                creators[i] = new Thread(() =>
                {
                    Interlocked.Increment(ref started);
                    try
                    {
                        while (true)
                        {
                            int owner = EnterUse(consumer, "Unowned");
                            try
                            {
                                NativeConsumerHandle.Create(consumer).Dispose();
                            }
                            finally
                            {
                                ExitUse(consumer, owner);
                            }
                        }
                    }
                    catch (IllegalStateException)
                    {
                    }
                    catch (TargetInvocationException e) when (e.InnerException is IllegalStateException)
                    {
                    }
                    catch (Exception e)
                    {
                        Interlocked.CompareExchange(ref creatorFailure, e, null);
                    }
                });
                creators[i].IsBackground = true;
                creators[i].Start();
            }

            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref started) == creators.Length, s_deadline));
            Thread.SpinWait(500 + ((round % 7) * 300));

            consumer.Dispose();
            int destroysWhenDisposeReturned = probe.Count;

            foreach (Thread creator in creators)
            {
                Assert.True(creator.Join(s_deadline));
            }

            Assert.Null(creatorFailure);
            Assert.Equal(0, destroysWhenDisposeReturned);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AConsumerNeverClosed_IsDestroyedOnceByTheCollector(bool mock)
    {
        (WeakReference handle, DestroyProbe probe) = Abandon(mock);

        Collect(() => probe.Count > 0);

        Assert.False(handle.IsAlive);
        Assert.Equal(1, probe.Count);
        Assert.NotEqual(Environment.CurrentManagedThreadId, probe.ThreadId);
    }

    private static Dictionary<string, object?> Config() => new Dictionary<string, object?>
    {
        ["bootstrap.servers"] = "localhost:9092",
        ["group.protocol"] = "consumer",
    };

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (WeakReference Handle, DestroyProbe Probe) Abandon(bool mock)
    {
        NativeConsumer consumer = mock ? NativeConsumer.CreateMock() : NativeConsumer.Create(Config());
        SafeConsumerHandle handle = consumer.Handle;
        return (new WeakReference(handle), DestroyProbe.Attach(handle));
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static DestroyProbe DisposedTwice()
    {
        NativeConsumer consumer = NativeConsumer.CreateMock();
        DestroyProbe probe = DestroyProbe.Attach(consumer.Handle);
        TestTimeout.Run(consumer.Dispose, s_deadline);
        TestTimeout.Run(consumer.Dispose, s_deadline);
        return probe;
    }

    private static void Collect(Func<bool> done)
    {
        DateTime deadline = DateTime.UtcNow + s_deadline;
        while (!done() && DateTime.UtcNow < deadline)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            Thread.Sleep(1);
        }

        Assert.True(done(), "the collector did not destroy the consumer");
    }

    private static void RunOnThread(Action action)
    {
        Exception? failure = null;
        Thread thread = new Thread(() => failure = Record(action));
        thread.Start();
        Assert.True(thread.Join(s_deadline));
        Assert.Null(failure);
    }

    private static Exception? Record(Action action)
    {
        try
        {
            action();
            return null;
        }
        catch (Exception e)
        {
            return e;
        }
    }

    private static int EnterUse(NativeConsumer consumer, string useKind = "Owned")
    {
        Type kind = typeof(NativeConsumer).GetNestedType("UseKind", BindingFlags.NonPublic)
            ?? throw new InvalidOperationException(nameof(NativeConsumer) + " has no UseKind.");
        return (int)Method("EnterUse").Invoke(consumer, new[] { Enum.Parse(kind, useKind), (object)0 })!;
    }

    private static void ExitUse(NativeConsumer consumer, int owner) =>
        Method("ExitUse").Invoke(consumer, new object[] { owner });

    private static MethodInfo Method(string name) =>
        typeof(NativeConsumer).GetMethod(name, BindingFlags.NonPublic | BindingFlags.Instance)
            ?? throw new InvalidOperationException(nameof(NativeConsumer) + " has no method " + name + ".");

    /// <summary>
    /// Records how often, and on which thread, the handle ran the action it runs after its destroy. Only the
    /// handle holds that action, so a test holding the probe does not keep the consumer alive.
    /// </summary>
    private sealed class DestroyProbe
    {
        private int _count;

        internal int Count => Volatile.Read(ref _count);

        internal int ThreadId { get; private set; }

        internal static DestroyProbe Attach(SafeConsumerHandle handle)
        {
            FieldInfo field = typeof(SafeClientHandle).GetField("_afterDestroy", BindingFlags.NonPublic | BindingFlags.Instance)
                ?? throw new InvalidOperationException(nameof(SafeConsumerHandle) + " has no field _afterDestroy.");
            Action? release = (Action?)field.GetValue(handle);
            DestroyProbe probe = new DestroyProbe();
            handle.ReleaseAfterDestroy(() =>
            {
                probe.Record();
                release?.Invoke();
            });
            return probe;
        }

        private void Record()
        {
            ThreadId = Environment.CurrentManagedThreadId;
            Interlocked.Increment(ref _count);
        }
    }
}
