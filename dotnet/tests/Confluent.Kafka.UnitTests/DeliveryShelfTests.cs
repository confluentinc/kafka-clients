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
using System.Runtime.CompilerServices;
using System.Threading;

using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Internal;
using Confluent.Kafka.Producer;

using Xunit;

namespace Confluent.Kafka.UnitTests;

/// <summary>
/// The shelf a producer's synchronous delivery callback finds each record's state on: a ticket finds exactly the
/// state it was given for, never another record's, a spot is never held by two states at once, and nothing is left
/// once every state is removed; and a producer's shelf lives until the producer's destroy, closed or not, and no
/// longer. Each test uses its own shelf, so tests running in parallel do not disturb its counts.
/// </summary>
public sealed class DeliveryShelfTests
{
    private const int ChunkSize = 16384;

    private const BindingFlags Private = BindingFlags.NonPublic | BindingFlags.Instance;

    private static readonly TimeSpan s_deadline = TimeSpan.FromSeconds(30);

    // The constructor only stores its arguments, so states for the shelf share one future and need no producer.
    private static readonly IKafkaFutureImpl<RecordMetadata> s_future = KafkaFutureImpl<RecordMetadata>.ForSend();

    [Fact]
    public void Put_ThenFind_GivesTheSameState_AndTheTicketIsNeverZero()
    {
        DeliveryShelf shelf = new DeliveryShelf();
        DeliveryState first = NewState();
        DeliveryState second = NewState();

        IntPtr firstTicket = shelf.Put(first);
        IntPtr secondTicket = shelf.Put(second);

        Assert.NotEqual(IntPtr.Zero, firstTicket);
        Assert.NotEqual(IntPtr.Zero, secondTicket);
        Assert.NotEqual(firstTicket, secondTicket);
        Assert.Same(first, shelf.Find(firstTicket));
        Assert.Same(second, shelf.Find(secondTicket));
        Assert.Equal(firstTicket, first.TicketValue);
        Assert.Equal(2, shelf.CountInUse());
    }

    // Where a pointer has 32 bits (any build on win-x86) the ticket has no room for the turn: a reused spot gets the
    // same ticket again, and the old ticket finds the new state.
    [Fact]
    public void AfterRemove_TheOldTicketFindsNothing_AlsoOnceItsSpotHoldsAnotherState()
    {
        DeliveryShelf shelf = new DeliveryShelf();
        DeliveryState first = NewState();
        IntPtr firstTicket = shelf.Put(first);

        shelf.Remove(firstTicket);

        Assert.Null(shelf.Find(firstTicket));

        DeliveryState second = NewState();
        IntPtr secondTicket = shelf.Put(second);

        // The free list hands the spot just removed out first: the same spot, a later turn.
        Assert.Equal(SpotOf(firstTicket), SpotOf(secondTicket));
        if (IntPtr.Size == 8)
        {
            Assert.NotEqual(firstTicket, secondTicket);
            Assert.Null(shelf.Find(firstTicket));
        }
        else
        {
            Assert.Equal(firstTicket, secondTicket);
            Assert.Same(second, shelf.Find(firstTicket));
        }

        Assert.Same(second, shelf.Find(secondTicket));
    }

    [Fact]
    public void Find_OfANumberNoStateHolds_GivesNothing_AndNeverThrows()
    {
        DeliveryShelf shelf = new DeliveryShelf();
        Assert.Null(shelf.Find(IntPtr.Zero));

        List<IntPtr> tickets = new List<IntPtr>();
        for (int i = 0; i < 10; i++)
        {
            tickets.Add(shelf.Put(NewState()));
        }

        bool wide = IntPtr.Size == 8;
        Assert.Null(shelf.Find(IntPtr.Zero));
        Assert.Null(shelf.Find((IntPtr)(-5L)));                                     // a negative spot
        Assert.Null(shelf.Find((IntPtr)DeliveryShelf.TicketOf(ChunkSize, 1, wide)));         // past the shelf
        Assert.Null(shelf.Find((IntPtr)DeliveryShelf.TicketOf(2_000_000, 1, wide)));
        Assert.Null(shelf.Find((IntPtr)DeliveryShelf.TicketOf(int.MaxValue - 1, 1, wide)));
        if (wide)
        {
            Assert.Null(shelf.Find((IntPtr)DeliveryShelf.TicketOf(3, 99, wide)));  // a spot in use, another turn
            Assert.Null(shelf.Find((IntPtr)DeliveryShelf.TicketOf(20, 1, wide)));  // an empty spot
            Assert.Null(shelf.Find(new IntPtr(long.MinValue)));
            Assert.Null(shelf.Find(new IntPtr(long.MaxValue)));
        }

        HashSet<IntPtr> held = new HashSet<IntPtr>(tickets);
        Random random = new Random(42);
        byte[] bytes = new byte[8];
        for (int i = 0; i < 100_000; i++)
        {
            random.NextBytes(bytes);
            long number = BitConverter.ToInt64(bytes, 0);
            IntPtr ticket = wide ? (IntPtr)number : (IntPtr)(int)number;
            if (!held.Contains(ticket))
            {
                Assert.Null(shelf.Find(ticket));
            }
        }
    }

    [Fact]
    public void ManyStates_GetDistinctTickets_AndAShelfEmptiedAndRefilledGrowsNoFurther()
    {
        const int Count = 50_000;
        DeliveryShelf shelf = new DeliveryShelf();
        DeliveryState[] states = new DeliveryState[Count];
        IntPtr[] tickets = new IntPtr[Count];
        HashSet<IntPtr> distinct = new HashSet<IntPtr>();
        for (int i = 0; i < Count; i++)
        {
            states[i] = NewState();
            tickets[i] = shelf.Put(states[i]);
            Assert.True(distinct.Add(tickets[i]), "a ticket was handed out twice");
        }

        for (int i = 0; i < Count; i++)
        {
            Assert.Same(states[i], shelf.Find(tickets[i]));
        }

        int chunks = shelf.ChunkCount;
        Assert.Equal((Count + ChunkSize - 1) / ChunkSize, chunks);

        for (int i = 0; i < Count; i++)
        {
            shelf.Remove(tickets[i]);
        }

        Assert.Equal(0, shelf.CountInUse());

        for (int i = 0; i < Count; i++)
        {
            states[i] = NewState();
            tickets[i] = shelf.Put(states[i]);
        }

        for (int i = 0; i < Count; i++)
        {
            Assert.Same(states[i], shelf.Find(tickets[i]));
        }

        Assert.Equal(chunks, shelf.ChunkCount);
        Assert.Equal(Count, shelf.CountInUse());
    }

    // Eight threads each put and remove a million states, as the sending threads and the I/O thread do: every second
    // state is removed by the next thread rather than the one that put it. Each holder checks, just before it
    // removes, that its ticket still finds its own state, so a spot handed to two states at once is caught; at the
    // end nothing is left on the shelf.
    [Fact]
    public void ConcurrentPutAndRemove_NeverGiveASpotToTwoStates_AndLeaveNothingBehind()
    {
        const int Threads = 8;
        const int PerThread = 1_000_000;
        const int Window = 16;
        DeliveryShelf shelf = new DeliveryShelf();
        ConcurrentQueue<(IntPtr Ticket, DeliveryState State)>[] inboxes =
            new ConcurrentQueue<(IntPtr, DeliveryState)>[Threads];
        for (int t = 0; t < Threads; t++)
        {
            inboxes[t] = new ConcurrentQueue<(IntPtr, DeliveryState)>();
        }

        int finishedPutting = 0;
        long wrong = 0;
        long removed = 0;

        void Check(IntPtr ticket, DeliveryState state)
        {
            if (!ReferenceEquals(shelf.Find(ticket), state))
            {
                Interlocked.Increment(ref wrong);
            }

            shelf.Remove(ticket);
            Interlocked.Increment(ref removed);
        }

        void DrainInbox(int t)
        {
            while (inboxes[t].TryDequeue(out (IntPtr Ticket, DeliveryState State) handed))
            {
                Check(handed.Ticket, handed.State);
            }
        }

        void PutAndHandOver(int t)
        {
            ConcurrentQueue<(IntPtr, DeliveryState)> next = inboxes[(t + 1) % Threads];
            (IntPtr Ticket, DeliveryState State)[] window = new (IntPtr, DeliveryState)[Window];
            DeliveryState[] pool = new DeliveryState[Window * 4];
            for (int i = 0; i < pool.Length; i++)
            {
                pool[i] = NewState();
            }

            for (int i = 0; i < PerThread; i++)
            {
                int slot = i % Window;
                if (i >= Window)
                {
                    (IntPtr ticket, DeliveryState state) = window[slot];
                    if ((i & 1) == 0)
                    {
                        Check(ticket, state);
                    }
                    else
                    {
                        next.Enqueue((ticket, state));
                    }
                }

                // An even state is removed here before its pool slot comes round again, so it is reused; an odd one
                // goes to the next thread, so a new one is made.
                DeliveryState fresh = (i & 1) == 0 ? pool[i % pool.Length] : NewState();
                window[slot] = (shelf.Put(fresh), fresh);
                if ((i & 1023) == 0)
                {
                    DrainInbox(t);
                }
            }

            for (int slot = 0; slot < Window; slot++)
            {
                Check(window[slot].Ticket, window[slot].State);
            }
        }

        RunTogether(Threads, t =>
        {
            try
            {
                PutAndHandOver(t);
            }
            finally
            {
                // Counted on every path, so a thread that failed leaves no other spinning below.
                Interlocked.Increment(ref finishedPutting);
            }

            while (Volatile.Read(ref finishedPutting) < Threads || !inboxes[t].IsEmpty)
            {
                DrainInbox(t);
                Thread.Yield();
            }
        });

        Assert.Equal(0, Interlocked.Read(ref wrong));
        Assert.Equal((long)Threads * PerThread, Interlocked.Read(ref removed));
        Assert.Equal(0, shelf.CountInUse());
    }

    // The shelf holds all but sixteen spots of its one chunk while eight threads each put, find and remove a state a
    // million times, so the few free spots keep coming back to the head of the free list while another thread is
    // between its read of the head and its swap: without the head's version such a swap would succeed on a stale read
    // and hand one spot to two states, which the holder's Find then sees.
    [Fact]
    public void ConcurrentPutAndRemove_OnAShortFreeList_NeverGiveASpotToTwoStates()
    {
        const int Threads = 8;
        const int PerThread = 1_000_000;
        const int Free = 16;
        DeliveryShelf shelf = new DeliveryShelf();
        IntPtr[] held = new IntPtr[ChunkSize - Free];
        for (int i = 0; i < held.Length; i++)
        {
            held[i] = shelf.Put(NewState());
        }

        long wrong = 0;
        RunTogether(Threads, t =>
        {
            DeliveryState state = NewState();
            for (int i = 0; i < PerThread; i++)
            {
                IntPtr ticket = shelf.Put(state);
                if (!ReferenceEquals(shelf.Find(ticket), state))
                {
                    Interlocked.Increment(ref wrong);
                }

                shelf.Remove(ticket);
            }
        });

        Assert.Equal(0, Interlocked.Read(ref wrong));
        Assert.Equal(held.Length, shelf.CountInUse());
        Assert.Equal(1, shelf.ChunkCount);
        foreach (IntPtr ticket in held)
        {
            shelf.Remove(ticket);
        }

        Assert.Equal(0, shelf.CountInUse());
    }

    [Fact]
    public void AStateOnTheShelf_IsNotCollected_AndOnceRemovedItIs()
    {
        DeliveryShelf shelf = new DeliveryShelf();
        (IntPtr ticket, WeakReference state) = PutUnreferenced(shelf);

        for (int i = 0; i < 3; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.True(state.IsAlive, "the shelf did not keep its state alive");
        }

        Assert.True(Holds(shelf, ticket), "the shelf lost its state");

        shelf.Remove(ticket);

        for (int i = 0; i < 100 && state.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
        }

        Assert.False(state.IsAlive, "a removed state is still reachable from the shelf");
        GC.KeepAlive(shelf);
    }

    // Sixteen threads start together on an empty shelf, so several find it empty and grow it at once, and all their
    // states are on it together before any is removed. The shelf grows only when no spot is free, so it ends with
    // exactly the chunks the 320,000 states need.
    [Fact]
    public void ThreadsGrowingAnEmptyShelfTogether_GetDistinctTickets_AndAddOnlyTheChunksNeeded()
    {
        const int Threads = 16;
        const int PerThread = 20_000;
        DeliveryShelf shelf = new DeliveryShelf();
        IntPtr[][] tickets = new IntPtr[Threads][];
        DeliveryState[][] states = new DeliveryState[Threads][];
        long wrong = 0;
        using Barrier allPut = new Barrier(Threads);

        RunTogether(Threads, t =>
        {
            try
            {
                tickets[t] = new IntPtr[PerThread];
                states[t] = new DeliveryState[PerThread];
                for (int i = 0; i < PerThread; i++)
                {
                    states[t][i] = NewState();
                    tickets[t][i] = shelf.Put(states[t][i]);
                }
            }
            catch
            {
                // Leaves the barrier, so the other threads do not wait for this one.
                allPut.RemoveParticipant();
                throw;
            }

            allPut.SignalAndWait();

            for (int i = 0; i < PerThread; i++)
            {
                if (!ReferenceEquals(shelf.Find(tickets[t][i]), states[t][i]))
                {
                    Interlocked.Increment(ref wrong);
                }

                shelf.Remove(tickets[t][i]);
            }
        });

        HashSet<IntPtr> distinct = new HashSet<IntPtr>();
        foreach (IntPtr[] own in tickets)
        {
            foreach (IntPtr ticket in own)
            {
                Assert.True(distinct.Add(ticket), "a ticket was handed out twice");
            }
        }

        Assert.Equal(0, Interlocked.Read(ref wrong));
        Assert.Equal(0, shelf.CountInUse());
        Assert.Equal((Threads * PerThread + ChunkSize - 1) / ChunkSize, shelf.ChunkCount);
    }

    // A closed producer's shelf goes once the collector has destroyed the producer: the GCHandle its callback holds on
    // the shelf is freed after the destroy.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AClosedProducersShelf_IsCollectedOnceTheProducerIsDestroyed(bool asynchronous)
    {
        WeakReference shelf = ShelfOfAProducerThenDrop(asynchronous, close: true);

        Assert.True(CollectedWithin(shelf), "the closed producer's shelf is still reachable after its destroy");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AProducerCollectedWithoutAClose_FreesItsShelf(bool asynchronous)
    {
        WeakReference shelf = ShelfOfAProducerThenDrop(asynchronous, close: false);

        Assert.True(CollectedWithin(shelf), "the collected producer's shelf is still reachable after its destroy");
    }

    [Fact]
    public void TicketOfAndSpotOf_RoundTripInBothForms_AndNoTicketIsZero()
    {
        int[] spots = { 0, 1, ChunkSize - 1, ChunkSize, 2_000_000, int.MaxValue - 1 };
        int[] turns = { 0, 1, int.MaxValue, -1, int.MinValue };
        foreach (int spot in spots)
        {
            foreach (int turn in turns)
            {
                long wide = DeliveryShelf.TicketOf(spot, turn, wide: true);
                Assert.NotEqual(0L, wide);
                Assert.Equal(spot, DeliveryShelf.SpotOf(wide, wide: true));
                Assert.Equal(turn, (int)(wide >> 32));

                long narrow = DeliveryShelf.TicketOf(spot, turn, wide: false);
                Assert.NotEqual(0L, narrow);
                Assert.InRange(narrow, 1L, int.MaxValue);
                Assert.Equal(spot, DeliveryShelf.SpotOf(narrow, wide: false));
            }
        }

        // The turn tells two handouts of one spot apart only in the wide form.
        Assert.NotEqual(DeliveryShelf.TicketOf(7, 1, wide: true), DeliveryShelf.TicketOf(7, 2, wide: true));
        Assert.Equal(DeliveryShelf.TicketOf(7, 1, wide: false), DeliveryShelf.TicketOf(7, 2, wide: false));
    }

    private static DeliveryState NewState() => new DeliveryState(null!, s_future, null, "t", -1);

    private static int SpotOf(IntPtr ticket) => DeliveryShelf.SpotOf((long)ticket, IntPtr.Size == 8);

    // Not inlined, so nothing but the shelf refers to the state once it returns.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (IntPtr Ticket, WeakReference State) PutUnreferenced(DeliveryShelf shelf)
    {
        DeliveryState state = NewState();
        return (shelf.Put(state), new WeakReference(state));
    }

    // Not inlined, so nothing but the native handle's teardown refers to the producer once it returns. An unreachable
    // broker makes the record wait for metadata until max.block.ms, then the core refuses it: inside the send on
    // KafkaProducer, on a task of the producer's before the first stage completes on AsyncKafkaProducer. Either way its
    // state has been on the shelf and left it before the producer is dropped.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference ShelfOfAProducerThenDrop(bool asynchronous, bool close)
    {
        Dictionary<string, object?> configs = new Dictionary<string, object?>
        {
            ["bootstrap.servers"] = "127.0.0.1:1",
            ["max.block.ms"] = "500",
        };
        ProducerRecord<byte[], byte[]> record = new ProducerRecord<byte[], byte[]>("shelf-topic", new byte[] { 1 });
        object producer;
        if (asynchronous)
        {
            AsyncKafkaProducer<byte[], byte[]> client = AsyncKafkaProducer<byte[], byte[]>.Create(
                configs, new AsyncByteArraySerializer(), new AsyncByteArraySerializer()).GetAwaiter().GetResult();
            AsyncKafkaFuture<RecordMetadata> future = client.Send(record).AsTask().GetAwaiter().GetResult();
            Assert.True(future.IsCompletedExceptionally());
            if (close)
            {
                TestTimeout.Run(() => client.DisposeAsync().AsTask(), s_deadline).GetAwaiter().GetResult();
            }

            producer = client;
        }
        else
        {
            KafkaProducer<byte[], byte[]> client =
                KafkaProducer<byte[], byte[]>.Create(configs, Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer());
            Assert.True(client.Send(record).IsCompletedExceptionally());
            if (close)
            {
                TestTimeout.Run(client.Dispose, s_deadline);
            }

            producer = client;
        }

        object native = producer.GetType().GetField("_native", Private)!.GetValue(producer)!;
        DeliveryReporter reporter = (DeliveryReporter)native.GetType().GetField("_reporter", Private)!.GetValue(native)!;
        DeliveryShelf shelf = reporter.Shelf;
        Assert.Equal(0, shelf.CountInUse());
        return new WeakReference(shelf);
    }

    private static bool CollectedWithin(WeakReference reference)
    {
        DateTime deadline = DateTime.UtcNow + s_deadline;
        while (reference.IsAlive && DateTime.UtcNow < deadline)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Thread.Sleep(5);
        }

        return !reference.IsAlive;
    }

    // Not inlined, so no frame of the calling test keeps the state it finds.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static bool Holds(DeliveryShelf shelf, IntPtr ticket) => shelf.Find(ticket) is not null;

    // Runs `body` on `count` threads released together, and rethrows the first exception one of them threw as soon as
    // it is thrown, without waiting for the others. The synchronization objects are not disposed: a thread left behind
    // by a failure may still use them.
    private static void RunTogether(int count, Action<int> body)
    {
        Barrier start = new Barrier(count);
        CountdownEvent finished = new CountdownEvent(count);
        ManualResetEventSlim failed = new ManualResetEventSlim();
        Exception? failure = null;
        for (int t = 0; t < count; t++)
        {
            int index = t;
            Thread thread = new Thread(() =>
            {
                try
                {
                    start.SignalAndWait();
                    body(index);
                }
                catch (Exception e)
                {
                    Interlocked.CompareExchange(ref failure, e, null);
                    failed.Set();
                }
                finally
                {
                    finished.Signal();
                }
            })
            { IsBackground = true };
            thread.Start();
        }

        int signalled = WaitHandle.WaitAny(new[] { finished.WaitHandle, failed.WaitHandle }, TimeSpan.FromMinutes(5));
        Exception? thrown = Volatile.Read(ref failure);
        if (thrown is not null)
        {
            throw new InvalidOperationException("a shelf thread failed: " + thrown.Message, thrown);
        }

        Assert.True(signalled != WaitHandle.WaitTimeout, "a shelf thread did not finish");
    }
}
