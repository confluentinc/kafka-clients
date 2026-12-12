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
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;

using Confluent.Kafka.Internal;

using Xunit;

namespace Confluent.Kafka.UnitTests.Interop;

/// <summary>
/// Tests <see cref="CompletionThread"/>, the drain thread the notify hook signals, over fake drain functions driven
/// through the production hook.
/// </summary>
public sealed class CompletionThreadTests
{
    private const int SteadyArrivalCalls = 100;

    private static readonly TimeSpan s_deadline = TimeSpan.FromSeconds(30);

    [Fact]
    public void Post_FromAnotherThread_RunsOnTheDrainThread_InPostingOrder_AndAfterTheStopRunsInline()
    {
        using var blocked = new ManualResetEventSlim(false);
        using var release = new ManualResetEventSlim(false);
        var thread = new CompletionThread(UniqueName(), () => 0);
        try
        {
            int drainThreadId = 0;
            thread.Post(() =>
            {
                drainThreadId = Environment.CurrentManagedThreadId;
                blocked.Set();
                release.Wait(s_deadline);
            });
            Assert.True(blocked.Wait(s_deadline));

            const int Count = 64;
            var ran = new ConcurrentQueue<(int Index, int ThreadId)>();
            using var done = new CountdownEvent(Count);
            var poster = new Thread(() =>
            {
                for (int i = 0; i < Count; i++)
                {
                    int index = i;
                    thread.Post(() =>
                    {
                        ran.Enqueue((index, Environment.CurrentManagedThreadId));
                        done.Signal();
                    });
                }
            });
            poster.Start();
            Assert.True(poster.Join(s_deadline));
            release.Set();
            Assert.True(done.Wait(s_deadline));

            Assert.Equal(Enumerable.Range(0, Count), ran.Select(entry => entry.Index));
            Assert.All(ran, entry => Assert.Equal(drainThreadId, entry.ThreadId));
            Assert.NotEqual(poster.ManagedThreadId, drainThreadId);
            Assert.NotEqual(Environment.CurrentManagedThreadId, drainThreadId);

            thread.Dispose();
            int inlineThreadId = 0;
            thread.Post(() => inlineThreadId = Environment.CurrentManagedThreadId);
            Assert.Equal(Environment.CurrentManagedThreadId, inlineThreadId);
        }
        finally
        {
            release.Set();
            thread.Dispose();
            thread.ReleaseNotifyOpaque();
        }
    }

    [Fact]
    public void Post_RunsAfterEachDrainCall_NotOnlyOnceACallRunsNothing()
    {
        var log = new ConcurrentQueue<string>();
        using var inFirstDrain = new ManualResetEventSlim(false);
        using var posted = new ManualResetEventSlim(false);
        using var thirdDrain = new ManualResetEventSlim(false);
        int calls = 0;
        var thread = new CompletionThread(UniqueName(), () =>
        {
            int call = Interlocked.Increment(ref calls);
            if (call > 3)
            {
                return 0;
            }

            log.Enqueue("drain " + call);
            if (call == 1)
            {
                inFirstDrain.Set();
                posted.Wait(s_deadline);
            }

            if (call == 3)
            {
                thirdDrain.Set();
            }

            return call < 3 ? 1 : 0;
        });
        try
        {
            CompletionThread.NotifyHook(thread.NotifyOpaque);
            Assert.True(inFirstDrain.Wait(s_deadline));
            thread.Post(() => log.Enqueue("posted"));
            posted.Set();
            Assert.True(thirdDrain.Wait(s_deadline));
            thread.Dispose();

            Assert.Equal(new[] { "drain 1", "posted", "drain 2", "drain 3" }, log);
        }
        finally
        {
            posted.Set();
            thread.Dispose();
            thread.ReleaseNotifyOpaque();
        }
    }

    [Fact]
    public void NotifyHook_OnlySignals_TheDrainRunsOnTheDrainThread()
    {
        var drainThreadIds = new ConcurrentQueue<int>();
        using var inFirstDrain = new ManualResetEventSlim(false);
        using var release = new ManualResetEventSlim(false);
        using var secondDrain = new ManualResetEventSlim(false);
        int calls = 0;
        var thread = new CompletionThread(UniqueName(), () =>
        {
            drainThreadIds.Enqueue(Environment.CurrentManagedThreadId);
            if (Interlocked.Increment(ref calls) == 1)
            {
                inFirstDrain.Set();
                release.Wait(s_deadline);
            }
            else
            {
                secondDrain.Set();
            }

            return 0;
        });
        try
        {
            CompletionThread.NotifyHook(thread.NotifyOpaque);
            Assert.True(inFirstDrain.Wait(s_deadline));

            int hookThreadId = 0;
            var hook = new Thread(() =>
            {
                hookThreadId = Environment.CurrentManagedThreadId;
                CompletionThread.NotifyHook(thread.NotifyOpaque);
            });
            hook.Start();
            Assert.True(hook.Join(s_deadline));
            Assert.Equal(1, Volatile.Read(ref calls));

            release.Set();
            Assert.True(secondDrain.Wait(s_deadline));
            Assert.Equal(2, Volatile.Read(ref calls));
            Assert.Single(drainThreadIds.Distinct());
            Assert.DoesNotContain(hookThreadId, drainThreadIds);
            Assert.DoesNotContain(Environment.CurrentManagedThreadId, drainThreadIds);
        }
        finally
        {
            release.Set();
            thread.Dispose();
            thread.ReleaseNotifyOpaque();
        }
    }

    [Fact]
    public void RequestTeardown_FromACallback_RunsOnTheDrainThread_AfterTheDrainReturns_ThenTheThreadEnds()
    {
        var log = new ConcurrentQueue<string>();
        using var tornDown = new ManualResetEventSlim(false);
        int drainThreadId = 0;
        int teardownThreadId = 0;
        Thread? drainThread = null;
        CompletionThread thread = null!;
        thread = new CompletionThread(UniqueName(), () =>
        {
            if (drainThread != null)
            {
                return 0;
            }

            drainThread = Thread.CurrentThread;
            drainThreadId = Environment.CurrentManagedThreadId;
            log.Enqueue("drain start");
            thread.RequestTeardown(() =>
            {
                teardownThreadId = Environment.CurrentManagedThreadId;
                log.Enqueue("teardown");
                tornDown.Set();
            });
            log.Enqueue("drain end");
            return 0;
        });
        try
        {
            CompletionThread.NotifyHook(thread.NotifyOpaque);
            Assert.True(tornDown.Wait(s_deadline));
            Assert.True(drainThread!.Join(s_deadline));

            Assert.Equal(new[] { "drain start", "drain end", "teardown" }, log);
            Assert.Equal(drainThreadId, teardownThreadId);

            int inlineThreadId = 0;
            thread.Post(() => inlineThreadId = Environment.CurrentManagedThreadId);
            Assert.Equal(Environment.CurrentManagedThreadId, inlineThreadId);
        }
        finally
        {
            thread.Dispose();
            thread.ReleaseNotifyOpaque();
        }
    }

    [Fact]
    public void AnActionPostedWhileTheTeardownRuns_RunsOnceOnTheDrainThread_AfterTheTeardown()
    {
        var log = new ConcurrentQueue<string>();
        using var inTeardown = new ManualResetEventSlim(false);
        using var releaseTeardown = new ManualResetEventSlim(false);
        int drainThreadId = 0;
        int postedThreadId = 0;
        int postedRuns = 0;
        Thread? drainThread = null;
        CompletionThread thread = null!;
        thread = new CompletionThread(UniqueName(), () =>
        {
            if (drainThread != null)
            {
                return 0;
            }

            drainThread = Thread.CurrentThread;
            drainThreadId = Environment.CurrentManagedThreadId;
            thread.RequestTeardown(() =>
            {
                log.Enqueue("teardown start");
                inTeardown.Set();
                releaseTeardown.Wait(s_deadline);
                log.Enqueue("teardown end");
            });
            return 0;
        });
        try
        {
            CompletionThread.NotifyHook(thread.NotifyOpaque);
            Assert.True(inTeardown.Wait(s_deadline));

            thread.Post(() =>
            {
                Interlocked.Increment(ref postedRuns);
                postedThreadId = Environment.CurrentManagedThreadId;
                log.Enqueue("posted");
            });
            Assert.Equal(0, Volatile.Read(ref postedRuns));
            releaseTeardown.Set();
            Assert.True(drainThread!.Join(s_deadline));

            Assert.Equal(1, Volatile.Read(ref postedRuns));
            Assert.Equal(drainThreadId, postedThreadId);
            Assert.Equal(new[] { "teardown start", "teardown end", "posted" }, log);

            int inlineThreadId = 0;
            thread.Post(() => inlineThreadId = Environment.CurrentManagedThreadId);
            Assert.Equal(Environment.CurrentManagedThreadId, inlineThreadId);
            Assert.Equal(1, Volatile.Read(ref postedRuns));
        }
        finally
        {
            releaseTeardown.Set();
            thread.Dispose();
            thread.ReleaseNotifyOpaque();
        }
    }

    [Fact]
    public void ATeardownRequestedFromACallback_DrainsWhatIsLeft_ThenTearsDown()
    {
        var log = new ConcurrentQueue<string>();
        int calls = 0;
        Thread? drainThread = null;
        CompletionThread thread = null!;
        thread = new CompletionThread(UniqueName(), () =>
        {
            int call = Interlocked.Increment(ref calls);
            log.Enqueue("drain " + call);
            if (call == 1)
            {
                drainThread = Thread.CurrentThread;
                thread.RequestTeardown(() => log.Enqueue("teardown"));
            }

            return call < SteadyArrivalCalls ? 1 : 0;
        });
        try
        {
            CompletionThread.NotifyHook(thread.NotifyOpaque);
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref drainThread) != null, s_deadline));
            Assert.True(drainThread!.Join(s_deadline));

            // The steady loop ends at the request; the final drain then runs until a call runs nothing (the
            // client's _destroy runs no callback), and the teardown follows.
            Assert.Equal(SteadyArrivalCalls, Volatile.Read(ref calls));
            Assert.Equal("teardown", log.Last());
            Assert.Equal(SteadyArrivalCalls + 1, log.Count);
        }
        finally
        {
            thread.Dispose();
            thread.ReleaseNotifyOpaque();
        }
    }

    [Fact]
    public void ADisposeFromACallback_DrainsWhatIsLeft_ThenEnds()
    {
        int calls = 0;
        Thread? drainThread = null;
        CompletionThread thread = null!;
        thread = new CompletionThread(UniqueName(), () =>
        {
            int call = Interlocked.Increment(ref calls);
            if (call == 1)
            {
                drainThread = Thread.CurrentThread;
                thread.Dispose();
            }

            return call < SteadyArrivalCalls ? 1 : 0;
        });
        try
        {
            CompletionThread.NotifyHook(thread.NotifyOpaque);
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref drainThread) != null, s_deadline));
            Assert.True(drainThread!.Join(s_deadline));

            // The final drain runs until a call runs nothing: the client's _destroy runs no callback.
            Assert.Equal(SteadyArrivalCalls, Volatile.Read(ref calls));
        }
        finally
        {
            thread.Dispose();
            thread.ReleaseNotifyOpaque();
        }
    }

    [Fact]
    public void Dispose_JoinsTheThread_AndASecondDisposeReturns()
    {
        using var inDrain = new ManualResetEventSlim(false);
        using var release = new ManualResetEventSlim(false);
        Thread? drainThread = null;
        var thread = new CompletionThread(UniqueName(), () =>
        {
            drainThread = Thread.CurrentThread;
            inDrain.Set();
            release.Wait(s_deadline);
            return 0;
        });
        try
        {
            CompletionThread.NotifyHook(thread.NotifyOpaque);
            Assert.True(inDrain.Wait(s_deadline));

            var disposer = new Thread(thread.Dispose);
            disposer.Start();
            Assert.False(disposer.Join(TimeSpan.FromMilliseconds(200)));
            release.Set();
            Assert.True(disposer.Join(s_deadline));
            Assert.False(drainThread!.IsAlive);

            thread.Dispose();
        }
        finally
        {
            release.Set();
            thread.Dispose();
            thread.ReleaseNotifyOpaque();
        }
    }

    [Fact]
    public void TheThread_IsABackgroundThread_WithTheGivenName_AndKnowsItIsCurrent()
    {
        const string Name = "confluent-kafka-producer-completion";
        using var drained = new ManualResetEventSlim(false);
        string? seenName = null;
        bool background = false;
        bool current = false;
        CompletionThread thread = null!;
        thread = new CompletionThread(Name, () =>
        {
            seenName = Thread.CurrentThread.Name;
            background = Thread.CurrentThread.IsBackground;
            current = thread.IsCurrentThread;
            drained.Set();
            return 0;
        });
        try
        {
            CompletionThread.NotifyHook(thread.NotifyOpaque);
            Assert.True(drained.Wait(s_deadline));

            Assert.Equal(Name, seenName);
            Assert.True(background);
            Assert.True(current);
            Assert.False(thread.IsCurrentThread);
        }
        finally
        {
            thread.Dispose();
            thread.ReleaseNotifyOpaque();
        }
    }

    [Fact]
    public void ADrainThatThrows_IsTraced_AndTheNextSignalDrainsAgain()
    {
        string name = UniqueName();
        using TraceCapture trace = TraceCapture.Start();
        using var secondDrain = new ManualResetEventSlim(false);
        int calls = 0;
        var thread = new CompletionThread(name, () =>
        {
            if (Interlocked.Increment(ref calls) == 1)
            {
                throw new InvalidOperationException("drain failed in " + name);
            }

            secondDrain.Set();
            return 0;
        });
        try
        {
            CompletionThread.NotifyHook(thread.NotifyOpaque);
            Assert.True(SpinWait.SpinUntil(() => trace.LinesContaining(name).Count > 0, s_deadline));
            CompletionThread.NotifyHook(thread.NotifyOpaque);
            Assert.True(secondDrain.Wait(s_deadline));

            string line = Assert.Single(trace.LinesContaining(name));
            Assert.Contains("Confluent.Kafka: error running the callbacks of '" + name + "'", line, StringComparison.Ordinal);
            Assert.Contains("System.InvalidOperationException: drain failed in " + name, line, StringComparison.Ordinal);
        }
        finally
        {
            thread.Dispose();
            thread.ReleaseNotifyOpaque();
        }
    }

    [Fact]
    public void APostedActionThatThrows_IsTraced_AndTheNextPostedActionStillRuns()
    {
        string name = UniqueName();
        using TraceCapture trace = TraceCapture.Start();
        using var next = new ManualResetEventSlim(false);
        var thread = new CompletionThread(name, () => 0);
        try
        {
            thread.Post(() => throw new InvalidOperationException("posted action failed in " + name));
            thread.Post(next.Set);
            Assert.True(next.Wait(s_deadline));

            string line = Assert.Single(trace.LinesContaining(name));
            Assert.Contains("Confluent.Kafka: error running a posted action of '" + name + "'", line, StringComparison.Ordinal);
            Assert.Contains("System.InvalidOperationException: posted action failed in " + name, line, StringComparison.Ordinal);
        }
        finally
        {
            thread.Dispose();
            thread.ReleaseNotifyOpaque();
        }
    }

    [Fact]
    public void APostedActionThatThrows_AfterTheStop_IsTraced_NotThrownToThePoster()
    {
        string name = UniqueName();
        using TraceCapture trace = TraceCapture.Start();
        var thread = new CompletionThread(name, () => 0);
        thread.Dispose();
        try
        {
            thread.Post(() => throw new InvalidOperationException("inline action failed in " + name));

            string line = Assert.Single(trace.LinesContaining(name));
            Assert.Contains("Confluent.Kafka: error running a posted action of '" + name + "'", line, StringComparison.Ordinal);
            Assert.Contains("System.InvalidOperationException: inline action failed in " + name, line, StringComparison.Ordinal);
        }
        finally
        {
            thread.ReleaseNotifyOpaque();
        }
    }

    // The last drain before the thread ends waits for the calls into the client still in flight on other threads: a
    // callback one of them queues after a drain that ran nothing runs too, on the drain thread.
    [Fact]
    public void TheLastDrain_WaitsForTheCallsInFlight_ACallbackOneQueuesAfterAnEmptyDrainIncluded()
    {
        int queued = 0;
        int callsInFlight = 1;
        int ran = 0;
        int emptyDrains = 0;
        const string Name = "completion-thread-test-calls-in-flight";
        string? ranOn = null;
        var thread = new CompletionThread(
            Name,
            () =>
            {
                if (Interlocked.Exchange(ref queued, 0) == 1)
                {
                    Interlocked.Increment(ref ran);
                    ranOn = Thread.CurrentThread.Name;
                    Interlocked.Exchange(ref callsInFlight, 0);
                    return 1;
                }

                // The call in flight queues its callback only after the stop's first drains ran nothing.
                if (Interlocked.Increment(ref emptyDrains) == 3)
                {
                    Interlocked.Exchange(ref queued, 1);
                }

                return 0;
            },
            () => Volatile.Read(ref callsInFlight));
        thread.Dispose();
        thread.ReleaseNotifyOpaque();
        Assert.Equal(1, Volatile.Read(ref ran));
        Assert.Equal(0, Volatile.Read(ref callsInFlight));
        Assert.Equal(Name, ranOn);
    }

    // With no call in flight the last drain ends once a drain ran nothing: the core is not asked what the client
    // owes. A hook that fired during that drain announced a callback it may have missed, which the thread pool drains
    // once the thread has ended, as it drains one a hook announces afterwards.
    [Fact]
    public void AHookFiredDuringTheLastEmptyDrain_IsDrainedOnTheThreadPool_OnceTheThreadEnded()
    {
        const string Name = "completion-thread-test-late-hook";
        int stopping = 0;
        int hooked = 0;
        int queued = 0;
        int ran = 0;
        string? ranOn = null;
        CompletionThread? thread = null;
        thread = new CompletionThread(Name, () =>
        {
            if (Interlocked.Exchange(ref queued, 0) == 1)
            {
                ranOn = Thread.CurrentThread.Name;
                Interlocked.Increment(ref ran);
                return 1;
            }

            // In the last drain the callback is queued and its hook fires once the drain found nothing.
            if (Volatile.Read(ref stopping) == 1 && Interlocked.Exchange(ref hooked, 1) == 0)
            {
                Interlocked.Exchange(ref queued, 1);
                CompletionThread.NotifyHook(thread!.NotifyOpaque);
            }

            return 0;
        });
        try
        {
            Volatile.Write(ref stopping, 1);
            thread.Dispose();

            Assert.True(
                SpinWait.SpinUntil(() => Volatile.Read(ref ran) == 1, s_deadline),
                "the callback announced during the last drain never ran");
            Assert.NotEqual(Name, ranOn);
        }
        finally
        {
            thread.ReleaseNotifyOpaque();
        }
    }

    // The hook's hold ends once a drain ran nothing with no hook fired since it began, whatever the client still owes
    // or which calls are still in flight: the core's count of owed callbacks is not asked, and it stays above 0 for a
    // moment after a callback ran (a hook call that has not returned yet, a task that has queued its callback and not
    // ended yet), so no later hook would end a hold kept for that: the collector would never destroy the client.
    [Fact]
    public void TheHooksHold_EndsOnceADrainRanNothing_WhateverTheClientStillOwes()
    {
        object client = new object();
        int queued = 1;
        int callsInFlight = 1;
        int heldWhileTheCallbackRan = 0;
        CompletionThread? thread = null;
        thread = new CompletionThread(
            UniqueName(),
            () =>
            {
                if (Interlocked.Exchange(ref queued, 0) == 0)
                {
                    return 0;
                }

                Interlocked.Exchange(ref heldWhileTheCallbackRan, thread!.HoldsClient ? 1 : 0);
                return 1;
            },
            () => Volatile.Read(ref callsInFlight),
            () => client);
        try
        {
            CompletionThread.NotifyHook(thread.NotifyOpaque);

            Assert.True(
                SpinWait.SpinUntil(() => !thread.HoldsClient, s_deadline),
                "the hold was kept after the callback ran, although no hook fired since");
            Assert.Equal(0, Volatile.Read(ref queued));
            Assert.Equal(1, Volatile.Read(ref heldWhileTheCallbackRan));
            Assert.Equal(1, Volatile.Read(ref callsInFlight));
        }
        finally
        {
            Interlocked.Exchange(ref callsInFlight, 0);
            thread.Dispose();
            thread.ReleaseNotifyOpaque();
        }
    }

    private static string UniqueName() => "completion-thread-test-" + Guid.NewGuid().ToString("N");
}
