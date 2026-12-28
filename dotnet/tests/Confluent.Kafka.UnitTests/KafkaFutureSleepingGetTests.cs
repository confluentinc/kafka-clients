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
using System.Diagnostics;
using System.Threading;

using Confluent.Kafka.Internal;
using Confluent.Kafka.Producer;

using Xunit;

using FutureTimeoutException = Confluent.Kafka.TimeoutException;

namespace Confluent.Kafka.UnitTests;

/// <summary>
/// A blocking <c>Get</c> that is already asleep on a pending future when the future completes is woken: each test
/// waits until every getter thread sleeps, then completes the future, and every <c>Get</c> must return well before its
/// own timeout. On a plain <see cref="KafkaFutureImpl{T}"/> and on a send's future.
/// </summary>
public sealed class KafkaFutureSleepingGetTests
{
    // The whole test's bound: a getter that was never woken would sleep for the long timeout or forever.
    private static readonly TimeSpan s_deadline = TimeSpan.FromSeconds(10);

    // Longer than the deadline, so a timed Get that returns in time was woken, not timed out.
    private static readonly TimeSpan s_longTimeout = TimeSpan.FromMinutes(5);

    private static readonly RecordMetadata s_metadata = new RecordMetadata("t", 0, 7L, 0L, 0, 0);

    public static TheoryData<string, bool, bool, int> Cases()
    {
        TheoryData<string, bool, bool, int> cases = new TheoryData<string, bool, bool, int>();
        foreach (string form in new[] { "Get()", "Get(TimeSpan)", "Get(CancellationToken)" })
        {
            foreach (bool send in new[] { false, true })
            {
                foreach (bool fail in new[] { false, true })
                {
                    cases.Add(form, send, fail, 1);
                }

                cases.Add(form, send, false, 4);
            }
        }

        return cases;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void ASleepingGet_IsWokenByTheCompletion(string form, bool send, bool fail, int sleepers)
    {
        KafkaFutureImpl<RecordMetadata> future = send
            ? KafkaFutureImpl<RecordMetadata>.ForSend()
            : new KafkaFutureImpl<RecordMetadata>();
        using CancellationTokenSource neverCancelled = new CancellationTokenSource();
        InvalidOperationException error = new InvalidOperationException("failed");
        List<Getter> getters = new List<Getter>();
        for (int i = 0; i < sleepers; i++)
        {
            getters.Add(Getter.Start(() => Get(future, form, neverCancelled.Token)));
        }

        foreach (Getter getter in getters)
        {
            getter.WaitUntilAsleep();
        }

        Assert.False(future.IsDone());
        if (fail)
        {
            Assert.True(future.CompleteWithError(error));
        }
        else
        {
            Assert.True(future.Complete(s_metadata));
        }

        foreach (Getter getter in getters)
        {
            getter.AssertReturned();
            if (fail)
            {
                ExecutionException thrown = Assert.IsType<ExecutionException>(getter.Thrown);
                Assert.Same(error, thrown.InnerException);
            }
            else
            {
                Assert.Null(getter.Thrown);
                Assert.Same(s_metadata, getter.Result);
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AGetThatTimedOut_ThenACompletion_ThenASleepingGet_IsWoken(bool send)
    {
        KafkaFutureImpl<RecordMetadata> future = send
            ? KafkaFutureImpl<RecordMetadata>.ForSend()
            : new KafkaFutureImpl<RecordMetadata>();

        Assert.Throws<FutureTimeoutException>(() => future.Get(TimeSpan.FromMilliseconds(50)));

        Getter later = Getter.Start(() => future.Get());
        later.WaitUntilAsleep();
        Assert.True(future.Complete(s_metadata));

        later.AssertReturned();
        Assert.Null(later.Thrown);
        Assert.Same(s_metadata, later.Result);

        // A Get after the completion answers at once.
        Assert.Same(s_metadata, future.Get(TimeSpan.Zero));
    }

    private static RecordMetadata Get(KafkaFutureImpl<RecordMetadata> future, string form, CancellationToken token) =>
        form switch
        {
            "Get()" => future.Get(),
            "Get(TimeSpan)" => future.Get(s_longTimeout),
            _ => future.Get(token),
        };

    /// <summary>A background thread that runs one blocking <c>Get</c> and records its outcome.</summary>
    private sealed class Getter
    {
        private readonly Thread _thread;
        private readonly Func<RecordMetadata> _get;

        private Getter(Func<RecordMetadata> get)
        {
            _get = get;
            _thread = new Thread(Run) { IsBackground = true, Name = "sleeping-get" };
        }

        internal RecordMetadata? Result { get; private set; }

        internal Exception? Thrown { get; private set; }

        internal static Getter Start(Func<RecordMetadata> get)
        {
            Getter getter = new Getter(get);
            getter._thread.Start();
            return getter;
        }

        // Asleep in the future's wait: nothing else holds the future's lock, so a getter blocked there is in
        // Monitor.Wait.
        internal void WaitUntilAsleep()
        {
            Stopwatch clock = Stopwatch.StartNew();
            while ((_thread.ThreadState & System.Threading.ThreadState.WaitSleepJoin) == 0)
            {
                Assert.True(_thread.IsAlive, "The getter returned before the future completed.");
                Assert.True(clock.Elapsed < s_deadline, "The getter never went to sleep.");
                Thread.Sleep(1);
            }
        }

        internal void AssertReturned() =>
            Assert.True(_thread.Join(s_deadline), "A Get asleep on the future was not woken by its completion.");

        private void Run()
        {
            try
            {
                Result = _get();
            }
            catch (Exception thrown)
            {
                Thrown = thrown;
            }
        }
    }
}
