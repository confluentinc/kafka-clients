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
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Common;
using Confluent.Kafka.Internal;
using Confluent.Kafka.Producer;

using Xunit;

using static Confluent.Kafka.UnitTests.UnreachableProducers;

using KafkaTimeoutException = Confluent.Kafka.Common.Errors.TimeoutException;

namespace Confluent.Kafka.UnitTests;

/// <summary>
/// The real producers' one synchronous delivery callback: each record finds its state again through its opaque, the
/// callback runs where the core completes the record, and a completion that finds an async callback in progress waits
/// behind it on the pump, in completion order; flush and close wait for that chain. The records fail on an unreachable
/// broker: the sync producer's inside <c>Send</c>, the async producer's on the core's submission task. A refusal
/// inside the async <c>Send</c> needs a broker (<c>ProducerInCallbackBrokerTests</c>).
/// </summary>
public sealed class ProducerSyncDeliveryCallbackTests
{
    private const int MaxBlockMs = 300;

    [Fact]
    public void EachRecord_ReachesItsOwnCallbackAndFuture_InsideSend()
    {
        using KafkaProducer<byte[], byte[]> producer = Sync(MaxBlockMs);
        using IDisposable teardown = TestTimeout.Disposal(producer);
        string[] topics = { Topic("ticket-a"), Topic("ticket-b"), Topic("ticket-c") };
        int sendThread = Environment.CurrentManagedThreadId;
        foreach (string topic in topics)
        {
            RecordingProbe callback = new RecordingProbe();
            KafkaFuture<RecordMetadata> future = producer.Send(Record(topic), callback);

            (string Topic, int Thread, string? ThreadName) call = Assert.Single(callback.Calls);
            Assert.Equal(topic, call.Topic);
            Assert.Equal(sendThread, call.Thread);
            Assert.NotEqual(NativeProducer.CompletionThreadName, call.ThreadName);
            Assert.True(future.IsDone());
            KafkaTimeoutException failure = FutureAssert.Throws<KafkaTimeoutException>(() => future.Get(Deadline));
            Assert.Equal(MetadataTimeout(topic, MaxBlockMs), failure.Message);
        }
    }

    [Fact]
    public async Task AnAsyncSendsCallback_RunsOnTheCoresThread_NotThePump()
    {
        AsyncKafkaProducer<byte[], byte[]> producer = await Async(MaxBlockMs);
        await using IAsyncDisposable teardown = TestTimeout.AsyncDisposal(producer);
        string topic = Topic("ticket-async");
        RecordingProbe callback = new RecordingProbe();

        AsyncKafkaFuture<RecordMetadata> future =
            await TestTimeout.Run(() => producer.Send(Record(topic), callback).AsTask(), Deadline);
        _ = await Assert.ThrowsAnyAsync<Exception>(() => TestTimeout.Run(() => future.Get(), Deadline));

        (string Topic, int _, string? ThreadName) call = Assert.Single(callback.Calls);
        Assert.Equal(topic, call.Topic);
        Assert.Null(call.ThreadName);
    }

    [Fact]
    public void ARecordSentBeforeTheFirstAsyncCallback_CompletingWhileItsTaskRuns_WaitsBehindIt()
    {
        using Chain chain = new Chain();
        List<string> order = new List<string>();
        RecordingProbe a = new RecordingProbe(() => Add(order, "A"));
        DeliveryState first = chain.State(a, null);
        TaskCompletionSource<bool> gate = NewGate();
        GatedCallback b = new GatedCallback(gate.Task, () => Add(order, "B start"));

        chain.Reporter.AsyncCallbackSent();
        DeliveryState second = chain.State(null, b);
        Assert.False(chain.Reporter.RunNowOrHand(second));
        Assert.True(b.WaitStarted(Deadline), "the async callback never started");
        Assert.False(chain.Reporter.RunNowOrHand(first));
        Thread.Sleep(Settle);
        Assert.Empty(a.Calls);
        Assert.False(Done(first));
        Assert.False(Done(second));

        gate.SetResult(true);
        Assert.True(a.WaitDone(Deadline), "the waiting callback never ran");
        Assert.Equal(new[] { "B start", "A" }, Snapshot(order));
        Assert.Equal(NativeProducer.PumpThreadName, Assert.Single(a.Calls).ThreadName);
        Assert.True(Done(second));
        Assert.True(SpinWait.SpinUntil(() => Done(first), Deadline));

        // The chain is idle again: a plain completion runs where the core completes it.
        Assert.True(chain.Reporter.RunNowOrHand(chain.State(new RecordingProbe(), null)));
    }

    [Fact]
    public void MixedCompletions_BehindARunningAsyncCallback_RunInCompletionOrder()
    {
        using Chain chain = new Chain();
        List<string> order = new List<string>();
        TaskCompletionSource<bool> gate = NewGate();
        GatedCallback b = new GatedCallback(gate.Task, () => Add(order, "B"));
        RecordingProbe c = new RecordingProbe(() => Add(order, "C"));
        GatedCallback d = new GatedCallback(Task.CompletedTask, () => Add(order, "D"));
        RecordingProbe f = new RecordingProbe(() => Add(order, "F"));
        chain.Reporter.AsyncCallbackSent();
        DeliveryState[] states =
        {
            chain.State(null, b), chain.State(c, null), chain.State(null, d), chain.State(null, null), chain.State(f, null),
        };

        foreach (DeliveryState state in states)
        {
            Assert.False(chain.Reporter.RunNowOrHand(state));
        }

        Assert.True(b.WaitStarted(Deadline), "the async callback never started");
        Thread.Sleep(Settle);
        Assert.Equal(new[] { "B" }, Snapshot(order));

        gate.SetResult(true);
        Assert.True(f.WaitDone(Deadline), "the last waiting callback never ran");
        Assert.Equal(new[] { "B", "C", "D", "F" }, Snapshot(order));
        Assert.True(SpinWait.SpinUntil(() => Array.TrueForAll(states, state => Done(state)), Deadline));
    }

    [Fact]
    public async Task WhenHandedFinished_EndsAtTheTargetItRead_UnderAStreamOfNewAsyncCompletions()
    {
        using Chain chain = new Chain();
        TaskCompletionSource<bool> first = NewGate();
        TaskCompletionSource<bool> later = NewGate();
        GatedCallback b = new GatedCallback(first.Task);
        chain.Reporter.AsyncCallbackSent();
        Assert.False(chain.Reporter.RunNowOrHand(chain.State(null, b)));
        Assert.True(b.WaitStarted(Deadline), "the async callback never started");

        Task handed = chain.Reporter.WhenHandedFinished();
        for (int i = 0; i < 5; i++)
        {
            Assert.False(chain.Reporter.RunNowOrHand(chain.State(null, new GatedCallback(later.Task))));
        }

        Assert.NotSame(handed, await Task.WhenAny(handed, Task.Delay(Settle)));
        first.SetResult(true);
        await TestTimeout.Run(() => handed, Deadline);
        Assert.False(chain.Reporter.WhenHandedFinished().IsCompleted);
        later.SetResult(true);
        await TestTimeout.Run(() => chain.Reporter.WhenHandedFinished(), Deadline);
    }

    [Fact]
    public async Task Flush_WaitsForARunningAsyncCallback_AndTheCompletionBehindIt_WhichRunsOnThePump()
    {
        AsyncKafkaProducer<byte[], byte[]> producer = await Async(MaxBlockMs);
        await using IAsyncDisposable teardown = TestTimeout.AsyncDisposal(producer);
        TaskCompletionSource<bool> gate = NewGate();
        List<string> order = new List<string>();
        GatedCallback b = new GatedCallback(gate.Task, () => Add(order, "B"));
        RecordingProbe a = new RecordingProbe(() => Add(order, "A"));

        AsyncKafkaFuture<RecordMetadata> bFuture =
            await TestTimeout.Run(() => producer.Send(Record(Topic("flush-b")), b).AsTask(), Deadline);
        Assert.True(b.WaitStarted(Deadline), "the async callback never started");
        AsyncKafkaFuture<RecordMetadata> aFuture =
            await TestTimeout.Run(() => producer.Send(Record(Topic("flush-a")), a).AsTask(), Deadline);
        Task flush = producer.Flush();
        _ = await Task.WhenAny(flush, Task.Delay(Settle));

        Assert.False(flush.IsCompleted, "Flush returned while an async callback of a record it covers still ran");
        Assert.Empty(a.Calls);
        gate.SetResult(true);
        await TestTimeout.Run(() => flush, Deadline);
        Assert.Equal(new[] { "B", "A" }, Snapshot(order));
        Assert.Equal(NativeProducer.PumpThreadName, Assert.Single(a.Calls).ThreadName);
        Assert.True(bFuture.IsDone());
        Assert.True(aFuture.IsDone());
    }

    [Fact]
    public async Task Close_WaitsForARunningAsyncCallback()
    {
        AsyncKafkaProducer<byte[], byte[]> producer = await Async(MaxBlockMs);
        TaskCompletionSource<bool> gate = NewGate();
        GatedCallback b = new GatedCallback(gate.Task);
        try
        {
            AsyncKafkaFuture<RecordMetadata> future =
                await TestTimeout.Run(() => producer.Send(Record(Topic("close-wait")), b).AsTask(), Deadline);
            Assert.True(b.WaitStarted(Deadline), "the async callback never started");
            Task close = producer.Close();
            _ = await Task.WhenAny(close, Task.Delay(Settle));

            Assert.False(close.IsCompleted, "Close returned while an async callback still ran");
            Assert.False(future.IsDone());
            gate.SetResult(true);
            await TestTimeout.Run(() => close, Deadline);
            Assert.True(future.IsDone());
        }
        finally
        {
            gate.TrySetResult(true);
            await TestTimeout.DisposeAsync(producer);
        }
    }

    [Fact]
    public async Task Close_FromInsideAnAsyncCallbackAfterAnAwait_ReturnsAtOnce_AndTearsDownAfterItEnds()
    {
        AsyncKafkaProducer<byte[], byte[]> producer = await Async(MaxBlockMs);
        TeardownLog teardowns = WatchTeardown(producer);
        TaskCompletionSource<bool> gate = NewGate();
        bool closeReturnedCompleted = false;
        int teardownsInsideTheCallback = -1;
        AfterAwaitCallback callback = new AfterAwaitCallback(async () =>
        {
            closeReturnedCompleted = producer.Close().IsCompleted;
            await gate.Task;
            await Task.Delay(Settle);
            teardownsInsideTheCallback = teardowns.Teardowns().Count;
        });
        try
        {
            _ = await TestTimeout.Run(() => producer.Send(Record(Topic("close-in-async")), callback).AsTask(), Deadline);
            Assert.True(SpinWait.SpinUntil(() => callback.Entered, Deadline), "the async callback never ran its body");
            Thread.Sleep(Settle);
            Assert.True(closeReturnedCompleted, "Close from the async callback did not return at once");
            Assert.Empty(teardowns.Teardowns());

            gate.SetResult(true);
            Assert.True(teardowns.WaitForATeardown(Deadline), "the teardown never ran after the callback");
            Assert.Equal(0, teardownsInsideTheCallback);
            (int _, string? thread) = Assert.Single(teardowns.Teardowns());
            Assert.Equal(NativeProducer.PumpThreadName, thread);
        }
        finally
        {
            gate.TrySetResult(true);
            await TestTimeout.DisposeAsync(producer);
        }
    }

    [Fact]
    public async Task AnotherProducersFlush_InsideThisProducersCallback_IsNotInACallback()
    {
        AsyncKafkaProducer<byte[], byte[]> producer = await Async(MaxBlockMs);
        await using IAsyncDisposable teardown = TestTimeout.AsyncDisposal(producer);
        using KafkaProducer<byte[], byte[]> other = Sync(MaxBlockMs);
        using IDisposable otherTeardown = TestTimeout.Disposal(other);
        Exception? ownFlush = null;
        Exception? otherFlush = new InvalidOperationException("not run");
        RecordingProbe callback = new RecordingProbe(() =>
        {
            ownFlush = producer.Flush().Exception?.InnerException;
            otherFlush = Catch(other.Flush);
        });

        AsyncKafkaFuture<RecordMetadata> future =
            await TestTimeout.Run(() => producer.Send(Record(Topic("two-producers")), callback).AsTask(), Deadline);
        _ = await Assert.ThrowsAnyAsync<Exception>(() => TestTimeout.Run(() => future.Get(), Deadline));

        Assert.True(callback.WaitDone(Deadline));
        Assert.IsType<KafkaException>(ownFlush);
        Assert.Null(otherFlush);
    }

    [Fact]
    public void AThrowingCallbackDuringARefusalInsideSend_LeavesNoKeptState()
    {
        KafkaProducer<byte[], byte[]> producer = Sync(MaxBlockMs);
        using IDisposable teardown = TestTimeout.Disposal(producer);
        string marker = "refused-throw-" + Guid.NewGuid().ToString("N");
        RecordingProbe callback = new RecordingProbe(() => throw new InvalidOperationException(marker));

        Exception? thrown = Catch(() => producer.Send(Record(Topic("kept-state")), callback));

        Assert.Equal(marker, Assert.IsType<InvalidOperationException>(thrown).Message);
        Assert.Empty(KeptStates(producer));
    }

    [Fact]
    public void Close_FromACallbackInsideSyncSend_Closes_AndTearsDownOnceSendReturned()
    {
        KafkaProducer<byte[], byte[]> producer = Sync(MaxBlockMs);
        TeardownLog teardowns = WatchTeardown(producer);
        int teardownsInsideSend = -1;
        RecordingProbe callback = new RecordingProbe(() =>
        {
            producer.Close();
            Thread.Sleep(Settle);
            teardownsInsideSend = teardowns.Teardowns().Count;
        });
        try
        {
            TestTimeout.Run(() => producer.Send(Record(Topic("close-in-send")), callback), Deadline);

            Assert.True(callback.WaitDone(Deadline));
            Assert.Equal(0, teardownsInsideSend);
            Assert.True(teardowns.WaitForATeardown(Deadline), "the teardown never ran after Send returned");
            Assert.Equal(NativeProducer.CompletionThreadName, Assert.Single(teardowns.Teardowns()).ThreadName);
            IllegalStateException closed =
                Assert.IsType<IllegalStateException>(Catch(() => producer.Send(Record(Topic("after-close")))));
            Assert.Equal("Cannot perform operation after producer has been closed", closed.Message);
        }
        finally
        {
            TestTimeout.Dispose(producer);
        }
    }

    [Fact]
    public void Close_FromAnotherProducersCallbackNestedInsideThisProducersSend_Closes_AndTearsDownOnceSendReturned()
    {
        // A's record is refused inside A.Send; its callback sends on B, whose record is refused inside B.Send; B's
        // callback closes A, so A's own Send is further down this thread's stack.
        KafkaProducer<byte[], byte[]> a = Sync(MaxBlockMs);
        KafkaProducer<byte[], byte[]> b = Sync(MaxBlockMs);
        TeardownLog teardowns = WatchTeardown(a);
        int teardownsInsideSend = -1;
        Exception? closeFailure = new InvalidOperationException("not run");
        RecordingProbe bCallback = new RecordingProbe(() =>
        {
            closeFailure = Catch(a.Close);
            Thread.Sleep(Settle);
            teardownsInsideSend = teardowns.Teardowns().Count;
        });
        RecordingProbe aCallback = new RecordingProbe(() => _ = b.Send(Record(Topic("nested-b")), bCallback));
        try
        {
            TestTimeout.Run(() => a.Send(Record(Topic("nested-a")), aCallback), Deadline);

            Assert.True(bCallback.WaitDone(Deadline), "the nested callback never ran");
            Assert.Null(closeFailure);
            Assert.Equal(0, teardownsInsideSend);
            Assert.True(teardowns.WaitForATeardown(Deadline), "the teardown never ran after Send returned");
            Assert.Equal(NativeProducer.CompletionThreadName, Assert.Single(teardowns.Teardowns()).ThreadName);
            Assert.IsType<IllegalStateException>(Catch(() => a.Send(Record(Topic("after-close")))));
        }
        finally
        {
            TestTimeout.Dispose(a);
            TestTimeout.Dispose(b);
        }
    }

    private static ProducerRecord<byte[], byte[]> Record(string topic) => UnreachableProducers.Record(topic);

    private static bool Done(DeliveryState state) => ((KafkaFutureImpl<RecordMetadata>)state.Future).IsDone();

    private static TaskCompletionSource<bool> NewGate() =>
        new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

    private static void Add(List<string> order, string entry)
    {
        lock (order)
        {
            order.Add(entry);
        }
    }

    private static string[] Snapshot(List<string> order)
    {
        lock (order)
        {
            return order.ToArray();
        }
    }

    private static Exception? Catch(Action action)
    {
        try
        {
            action();
            return null;
        }
        catch (Exception failure)
        {
            return failure;
        }
    }

    private static object Field(object owner, string name) =>
        owner.GetType().GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(owner)!;

    private static HashSet<DeliveryState> KeptStates(object producer)
    {
        DeliveryReporter reporter = (DeliveryReporter)Field(Field(producer, "_native"), "_reporter");
        HashSet<DeliveryState> kept = (HashSet<DeliveryState>)Field(reporter, "_kept");
        lock (kept)
        {
            return new HashSet<DeliveryState>(kept);
        }
    }

    /// <summary>A producer's delivery chain on its own pump, with states that came through the synchronous callback.</summary>
    private sealed class Chain : IDisposable
    {
        private readonly NativeProducer _producer =
            NativeProducer.CreateMock(completionThreadName: NativeProducer.PumpThreadName);

        private readonly List<DeliveryState> _states = new List<DeliveryState>();

        internal Chain() => Reporter = (DeliveryReporter)Field(_producer, "_reporter");

        internal DeliveryReporter Reporter { get; }

        internal DeliveryState State(ICallback? callback, IAsyncCallback? asyncCallback)
        {
            DeliveryState state = new DeliveryState(
                Reporter, KafkaFutureImpl<RecordMetadata>.ForSend(), callback, asyncCallback, "chain-topic", 0);
            _ = state.Ticket();
            _states.Add(state);
            return state;
        }

        public void Dispose()
        {
            foreach (DeliveryState state in _states)
            {
                state.Release();
            }

            TestTimeout.Dispose(_producer);
        }
    }

    /// <summary>Records each call's topic and thread, then runs its body.</summary>
    private sealed class RecordingProbe : ICallback
    {
        private readonly Action? _body;
        private readonly ConcurrentQueue<(string Topic, int Thread, string? ThreadName)> _calls =
            new ConcurrentQueue<(string Topic, int Thread, string? ThreadName)>();

        private readonly ManualResetEventSlim _done = new ManualResetEventSlim();

        internal RecordingProbe(Action? body = null) => _body = body;

        internal (string Topic, int Thread, string? ThreadName)[] Calls => _calls.ToArray();

        public void OnCompletion(RecordMetadata metadata, Exception? exception)
        {
            _calls.Enqueue((metadata?.Topic() ?? "", Environment.CurrentManagedThreadId, Thread.CurrentThread.Name));
            try
            {
                _body?.Invoke();
            }
            finally
            {
                _done.Set();
            }
        }

        internal bool WaitDone(TimeSpan timeout) => _done.Wait(timeout);
    }

    /// <summary>An async callback whose task ends when its gate does.</summary>
    private sealed class GatedCallback : IAsyncCallback
    {
        private readonly Task _gate;
        private readonly Action? _onStart;
        private readonly ManualResetEventSlim _started = new ManualResetEventSlim();

        internal GatedCallback(Task gate, Action? onStart = null)
        {
            _gate = gate;
            _onStart = onStart;
        }

        public Task OnCompletion(RecordMetadata metadata, Exception? exception)
        {
            _onStart?.Invoke();
            _started.Set();
            return _gate;
        }

        internal bool WaitStarted(TimeSpan timeout) => _started.Wait(timeout);
    }

    /// <summary>An async callback that runs its body after its first <c>await</c>.</summary>
    private sealed class AfterAwaitCallback : IAsyncCallback
    {
        private readonly Func<Task> _body;
        private volatile bool _entered;

        internal AfterAwaitCallback(Func<Task> body) => _body = body;

        internal bool Entered => _entered;

        public async Task OnCompletion(RecordMetadata metadata, Exception? exception)
        {
            await Task.Yield();
            _entered = true;
            await _body();
        }
    }
}
