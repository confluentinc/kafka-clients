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
using System.Runtime.CompilerServices;
using System.Threading;

using Confluent.Kafka.Internal;
using Confluent.Kafka.Internal.Interop;

using Xunit;

namespace Confluent.Kafka.UnitTests.Interop;

/// <summary>
/// Tests the <see cref="SafeClientHandle"/> base's destroy, over a subclass whose destroy records the pointer it is
/// given: the release destroys, finalization included; a destroy the core refuses while the notify hook runs is
/// retried on a helper thread, never on the finalizer thread; and the action after the destroy runs once.
/// </summary>
public sealed class SafeClientHandleTests
{
    private const string RefusedText =
        "kafka_producer_KafkaProducer_destroy called while a function of the caller's runs on one of the client's threads";

    private const string OwesText =
        "kafka_producer_KafkaProducer_destroy_err called while the client still owes 2 callback(s), queued, running or " +
        "still to be queued by an operation in progress or announced by a notify hook call in flight: a client may be " +
        "destroyed only once it owes none, so run them with its __execute_callbacks and destroy it then";

    private static readonly TimeSpan s_deadline = TimeSpan.FromSeconds(30);

    private static long s_nextPointer = 0x7A0000;

    [Fact]
    public void Release_DestroysWithTheClassPointer_NeverTheView()
    {
        (IntPtr view, IntPtr classPointer) = FakePointers();
        var destroyed = new List<IntPtr>();
        var handle = new RecordingClientHandle(view, classPointer, destroyed);
#pragma warning disable CKRDA0005 // The test reads the view the handle holds; nothing passes it to native code.
        Assert.Equal(view, handle.DangerousGetHandle());
#pragma warning restore CKRDA0005

        handle.Dispose();

        Assert.True(handle.IsClosed);
        Assert.Equal(new[] { classPointer }, destroyed);
    }

    [Fact]
    public void Finalization_DestroysOnce_AndRunsTheActionAfterTheDestroy()
    {
        (IntPtr view, IntPtr classPointer) = FakePointers();
        var destroyed = new List<IntPtr>();
        var after = new List<IntPtr>();

        WeakReference abandoned = Abandon(view, classPointer, destroyed, after, refusals: 0);
        CollectUntil(() => Count(after) == 1);

        Assert.False(abandoned.IsAlive);
        lock (destroyed)
        {
            Assert.Equal(new[] { classPointer }, destroyed);
        }

        Assert.Equal(new[] { classPointer }, Snapshot(after));
    }

    [Fact]
    public void ARefusedDestroy_IsRetriedOnAHelperThread_WithoutBlockingTheFinalizerThread()
    {
        (IntPtr view, IntPtr classPointer) = FakePointers();
        var destroyed = new List<IntPtr>();
        var after = new List<IntPtr>();
        var threads = new List<string?>();

        WeakReference abandoned = Abandon(view, classPointer, destroyed, after, refusals: 3, threads);
        Stopwatch finalizers = Stopwatch.StartNew();
        for (int attempt = 0; attempt < 10 && abandoned.IsAlive; attempt++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        finalizers.Stop();
        Assert.False(abandoned.IsAlive);
        Assert.True(
            finalizers.Elapsed < TimeSpan.FromSeconds(5),
            "The finalizers took " + finalizers.Elapsed + ": a refused destroy blocked the finalizer thread.");

        Stopwatch waited = Stopwatch.StartNew();
        while (Count(after) == 0 && waited.Elapsed < s_deadline)
        {
            Thread.Sleep(1);
        }

        Assert.Equal(new[] { classPointer }, Snapshot(after));
        lock (destroyed)
        {
            Assert.Equal(new[] { classPointer }, destroyed);
        }

        lock (threads)
        {
            // Four attempts: the finalizer's, refused, then the helper thread's until one is accepted.
            Assert.Equal(4, threads.Count);
            Assert.All(threads.GetRange(1, 3), name => Assert.Equal("confluent-kafka-destroy", name));
            Assert.NotEqual("confluent-kafka-destroy", threads[0]);
        }
    }

    // A client collected while it still owes callbacks: the core refuses its destroy, the handle staying valid. The
    // helper thread, never the finalizer thread, runs the callbacks through the client's __execute_callbacks on its
    // view, then the destroy is tried again and accepted.
    [Fact]
    public void ADestroyRefusedForOwedCallbacks_RunsThemOnTheHelperThread_ThenDestroys()
    {
        (IntPtr view, IntPtr classPointer) = FakePointers();
        var destroyed = new List<IntPtr>();
        var after = new List<IntPtr>();
        var threads = new List<string?>();
        var ran = new List<(IntPtr View, string? Thread)>();

        WeakReference abandoned = Abandon(view, classPointer, destroyed, after, refusals: 0, threads, owed: 2, ran);
        CollectUntil(() => !abandoned.IsAlive);
        Assert.False(abandoned.IsAlive);

        Stopwatch waited = Stopwatch.StartNew();
        while (Count(after) == 0 && waited.Elapsed < s_deadline)
        {
            Thread.Sleep(1);
        }

        Assert.Equal(new[] { classPointer }, Snapshot(after));
        lock (destroyed)
        {
            Assert.Equal(new[] { classPointer }, destroyed);
        }

        lock (ran)
        {
            Assert.Equal(2, ran.Count);
            Assert.All(ran, callback =>
            {
                Assert.Equal(view, callback.View);
                Assert.Equal("confluent-kafka-destroy", callback.Thread);
            });
        }

        lock (threads)
        {
            // The finalizer's attempt, refused, then the helper thread's: refused, the callbacks run, accepted.
            Assert.NotEqual("confluent-kafka-destroy", threads[0]);
            Assert.All(threads.GetRange(1, threads.Count - 1), name => Assert.Equal("confluent-kafka-destroy", name));
            Assert.Equal(3, threads.Count);
        }
    }

    // A callback still owed that the client has not queued yet (an operation in progress): the helper thread keeps
    // running the client's queue and trying the destroy every millisecond until it is accepted.
    [Fact]
    public void ADestroyRefusedForACallbackNotQueuedYet_IsRetriedUntilItRanAndTheDestroyIsAccepted()
    {
        (IntPtr view, IntPtr classPointer) = FakePointers();
        var destroyed = new List<IntPtr>();
        var after = new List<IntPtr>();
        var ran = new List<(IntPtr View, string? Thread)>();

        WeakReference abandoned = Abandon(
            view, classPointer, destroyed, after, refusals: 0, threads: null, owed: 1, ran, queuedAfterDrains: 20);
        CollectUntil(() => !abandoned.IsAlive);

        Stopwatch waited = Stopwatch.StartNew();
        while (Count(after) == 0 && waited.Elapsed < s_deadline)
        {
            Thread.Sleep(1);
        }

        Assert.Equal(new[] { classPointer }, Snapshot(after));
        lock (ran)
        {
            Assert.Single(ran);
        }
    }

    [Fact]
    public void Counts_CountEachCreatedAndEachDestroyedHandle()
    {
        (IntPtr view, IntPtr classPointer) = FakePointers();
        var destroyed = new List<IntPtr>();
        (long created, long destroyedBefore) = SafeClientHandle.Counts;

        var handle = new RecordingClientHandle(view, classPointer, destroyed);
        Assert.True(SafeClientHandle.Counts.Created > created);

        handle.Dispose();
        handle.Dispose();

        Assert.True(SafeClientHandle.Counts.Destroyed > destroyedBefore);
        Assert.Equal(new[] { classPointer }, destroyed);
    }

    [Fact]
    public void DangerousAddRefClass_ReturnsTheClassPointer_AndKeepsTheHandleOpenUntilReleased()
    {
        (IntPtr view, IntPtr classPointer) = FakePointers();
        var destroyed = new List<IntPtr>();
        var handle = new RecordingClientHandle(view, classPointer, destroyed);

        bool added = false;
        try
        {
            Assert.Equal(classPointer, handle.DangerousAddRefClass(ref added));
            Assert.True(added);

            handle.Dispose();

            Assert.False(handle.IsClosed);
            Assert.Empty(destroyed);
        }
        finally
        {
            if (added)
            {
                handle.DangerousRelease();
            }
        }

        Assert.True(handle.IsClosed);
        Assert.Equal(new[] { classPointer }, destroyed);
    }

    [Fact]
    public void DangerousAddRefClass_OnAClosedHandle_IsRefusedAsASafeHandleParameterIs()
    {
        (IntPtr view, IntPtr classPointer) = FakePointers();
        var destroyed = new List<IntPtr>();
        var handle = new RecordingClientHandle(view, classPointer, destroyed);
        handle.Dispose();

        bool added = false;
#pragma warning disable CKRDA0006 // The handle is closed, so each call throws before it takes a reference.
        ObjectDisposedException refused = Assert.Throws<ObjectDisposedException>(() => handle.DangerousAddRefClass(ref added));

        Assert.False(added);
        bool marshallerAdded = false;
        ObjectDisposedException reference = Assert.Throws<ObjectDisposedException>(() => handle.DangerousAddRef(ref marshallerAdded));
#pragma warning restore CKRDA0006
        Assert.Equal(reference.Message, refused.Message);
        Assert.Equal(new[] { classPointer }, destroyed);
    }

    private static (IntPtr View, IntPtr ClassPointer) FakePointers()
    {
        long view = Interlocked.Add(ref s_nextPointer, 0x100);
        return (new IntPtr(view), new IntPtr(view + 0x10));
    }

    private static int Count(List<IntPtr> list)
    {
        lock (list)
        {
            return list.Count;
        }
    }

    private static IntPtr[] Snapshot(List<IntPtr> list)
    {
        lock (list)
        {
            return list.ToArray();
        }
    }

    private static void CollectUntil(Func<bool> done)
    {
        Stopwatch waited = Stopwatch.StartNew();
        while (!done() && waited.Elapsed < s_deadline)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            Thread.Sleep(1);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference Abandon(
        IntPtr view,
        IntPtr classPointer,
        List<IntPtr> destroyed,
        List<IntPtr> after,
        int refusals,
        List<string?>? threads = null,
        int owed = 0,
        List<(IntPtr View, string? Thread)>? ran = null,
        int queuedAfterDrains = 0)
    {
        var handle = new RecordingClientHandle(view, classPointer, destroyed, refusals, threads, owed, ran, queuedAfterDrains);
        handle.ReleaseAfterDestroy(() =>
        {
            lock (after)
            {
                after.Add(classPointer);
            }
        });
        return new WeakReference(handle);
    }

    /// <summary>
    /// A client handle over fake pointers whose destroy records the pointer it is given, after refusing the first
    /// <c>refusals</c> calls as the core refuses a destroy while the notify hook runs, and every call while it owes
    /// callbacks (<c>owed</c>), as the core refuses a destroy then. Its __execute_callbacks runs one owed callback per
    /// call, the first only once it was called <c>queuedAfterDrains</c> times (a callback not queued yet).
    /// </summary>
    private sealed class RecordingClientHandle : SafeClientHandle
    {
        private readonly List<IntPtr> _destroyed;
        private readonly List<string?>? _threads;
        private readonly List<(IntPtr View, string? Thread)>? _ran;
        private int _refusals;
        private int _owed;
        private int _queuedAfterDrains;

        internal RecordingClientHandle(
            IntPtr view,
            IntPtr classPointer,
            List<IntPtr> destroyed,
            int refusals = 0,
            List<string?>? threads = null,
            int owed = 0,
            List<(IntPtr View, string? Thread)>? ran = null,
            int queuedAfterDrains = 0)
            : base(view, classPointer)
        {
            _destroyed = destroyed;
            _refusals = refusals;
            _threads = threads;
            _owed = owed;
            _ran = ran;
            _queuedAfterDrains = queuedAfterDrains;
        }

        protected override IntPtr DestroyOnce(IntPtr classPointer)
        {
            if (_threads is not null)
            {
                lock (_threads)
                {
                    _threads.Add(Thread.CurrentThread.Name);
                }
            }

            if (_refusals > 0)
            {
                _refusals--;
                return Refused(RefusedText);
            }

            if (Volatile.Read(ref _owed) > 0)
            {
                return Refused(OwesText);
            }

            lock (_destroyed)
            {
                _destroyed.Add(classPointer);
            }

            return IntPtr.Zero;
        }

        protected override int ExecuteCallbacksOnce(IntPtr view, ref IntPtr outErr)
        {
            if (_queuedAfterDrains > 0)
            {
                _queuedAfterDrains--;
                return 0;
            }

            if (Volatile.Read(ref _owed) == 0)
            {
                return 0;
            }

            if (_ran is not null)
            {
                lock (_ran)
                {
                    _ran.Add((view, Thread.CurrentThread.Name));
                }
            }

            Interlocked.Decrement(ref _owed);
            return 1;
        }

        private static IntPtr Refused(string text)
        {
            using Utf8Marshal.PinnedUtf8String message = Utf8Marshal.Pin(text);
            IntPtr outErr = IntPtr.Zero;
            IntPtr error = NativeMethods.ErrorLocalIllegalState(message.Pointer, ref outErr);
            Assert.Equal(IntPtr.Zero, outErr);
            return error;
        }
    }
}
