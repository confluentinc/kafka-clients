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
using System.Threading;

namespace Confluent.Kafka.Internal;

/// <summary>
/// The states of the records in flight through the producer's synchronous callback, each on a numbered spot. A record
/// carries its ticket (the spot and the spot's turn) as its opaque, and the callback finds the state again by it. A
/// static instance roots each state until Remove, as a GCHandle would; spots live in chunks that never move, so a
/// reader never sees one change place. Put and Remove are lock-free; only growing takes a lock, which holds no other
/// lock and calls no user or native code.
/// </summary>
internal sealed class DeliveryShelf
{
    /// <summary>The producers' shelf; a test makes its own, so it can count what is left.</summary>
    internal static readonly DeliveryShelf Shared = new DeliveryShelf();

    private const int ChunkBits = 14;                    // 16,384 spots per chunk
    private const int ChunkSize = 1 << ChunkBits;
    private const int ChunkMask = ChunkSize - 1;

    // Every spot's ticket, spot + 1, must fit an int.
    private const int MaxChunks = int.MaxValue >> ChunkBits;

    private sealed class Chunk
    {
        internal readonly DeliveryState?[] States = new DeliveryState?[ChunkSize];
        internal readonly int[] Next = new int[ChunkSize];      // free-list links
        internal readonly int[] Turns = new int[ChunkSize];     // times each spot was handed out
    }

    private readonly object _growLock = new object();
    private Chunk?[] _chunks = new Chunk?[4];                   // doubled when full; old chunks are copied over
    private int _chunkCount;

    // Low 32 bits: the first free spot (-1 when none). High 32 bits: a version, raised by every change, so a CAS
    // that read the list before another thread changed it fails and retries. A 64-bit long on every platform.
    private long _free = Pack(-1, 0);

    /// <summary>
    /// Puts <paramref name="state"/> on a free spot, growing the shelf when none is free, and returns its ticket, never
    /// zero, which it also stores as the state's <see cref="DeliveryState.TicketValue"/> before the state can be found.
    /// </summary>
    internal IntPtr Put(DeliveryState state)
    {
        while (true)
        {
            long head = Volatile.Read(ref _free);
            int spot = (int)head;
            if (spot < 0)
            {
                Grow();
                continue;
            }

            Chunk chunk = ChunkOf(spot);
            int next = Volatile.Read(ref chunk.Next[spot & ChunkMask]);
            if (Interlocked.CompareExchange(ref _free, Pack(next, unchecked(Version(head) + 1)), head) == head)
            {
                int turn = unchecked(++chunk.Turns[spot & ChunkMask]);     // only this thread owns the spot now
                IntPtr ticket = (IntPtr)TicketOf(spot, turn, IntPtr.Size == 8);
                state.TicketValue = ticket;
                Volatile.Write(ref chunk.States[spot & ChunkMask], state);
                return ticket;
            }
        }
    }

    /// <summary>
    /// The state whose ticket is exactly <paramref name="ticket"/>, or <c>null</c> for any other number: one outside
    /// the shelf, an empty spot, or a spot handed out again since.
    /// </summary>
    internal DeliveryState? Find(IntPtr ticket)
    {
        int spot = SpotOf((long)ticket, IntPtr.Size == 8);
        if (spot < 0 || spot >= ((long)Volatile.Read(ref _chunkCount) << ChunkBits))
        {
            return null;
        }

        DeliveryState? state = Volatile.Read(ref ChunkOf(spot).States[spot & ChunkMask]);
        return state is not null && state.TicketValue == ticket ? state : null;
    }

    /// <summary>Empties the spot of <paramref name="ticket"/>, one that Put returned, and frees it for the next Put.</summary>
    internal void Remove(IntPtr ticket)
    {
        int spot = SpotOf((long)ticket, IntPtr.Size == 8);
        Chunk chunk = ChunkOf(spot);
        Volatile.Write(ref chunk.States[spot & ChunkMask], null);
        while (true)
        {
            long head = Volatile.Read(ref _free);
            Volatile.Write(ref chunk.Next[spot & ChunkMask], (int)head);
            if (Interlocked.CompareExchange(ref _free, Pack(spot, unchecked(Version(head) + 1)), head) == head)
            {
                return;
            }
        }
    }

    // The ticket, never 0 ("no ticket"): (turn << 32) | (spot + 1) where a pointer has 64 bits, spot + 1 where it has
    // 32, with no room for the turn. `wide` is a parameter so that tests check both forms on a 64-bit machine.
    internal static long TicketOf(int spot, int turn, bool wide) =>
        wide ? ((long)turn << 32) | (uint)(spot + 1) : spot + 1;

    internal static int SpotOf(long ticket, bool wide) => wide ? (int)(uint)ticket - 1 : (int)ticket - 1;

    // Tests only: how many chunks the shelf has.
    internal int ChunkCount => Volatile.Read(ref _chunkCount);

    // Tests only: how many spots hold a state. Walks the shelf; never called by the producer.
    internal int CountInUse()
    {
        int count = 0;
        int chunks = Volatile.Read(ref _chunkCount);
        for (int c = 0; c < chunks; c++)
        {
            DeliveryState?[] states = ChunkOf(c << ChunkBits).States;
            for (int i = 0; i < ChunkSize; i++)
            {
                if (Volatile.Read(ref states[i]) is not null)
                {
                    count++;
                }
            }
        }

        return count;
    }

    // Adds one chunk if the free list is still empty once the lock is held, so threads that all found it empty add
    // one between them. The chunk is in the directory and counted before its spots go on the free list, so a spot any
    // thread takes from the list, or Find checks against the count, has its chunk.
    private void Grow()
    {
        lock (_growLock)
        {
            if ((int)Volatile.Read(ref _free) >= 0)
            {
                return;
            }

            int count = _chunkCount;
            if (count == MaxChunks)
            {
                throw new OutOfMemoryException("The producer's delivery shelf is full.");
            }

            Chunk chunk = new Chunk();
            int first = count << ChunkBits;
            for (int i = 0; i < ChunkMask; i++)
            {
                chunk.Next[i] = first + i + 1;
            }

            Chunk?[] chunks = _chunks;
            if (count == chunks.Length)
            {
                Chunk?[] doubled = new Chunk?[Math.Min(chunks.Length * 2, MaxChunks)];
                Array.Copy(chunks, doubled, count);
                chunks = doubled;
            }

            chunks[count] = chunk;
            Volatile.Write(ref _chunks, chunks);
            Volatile.Write(ref _chunkCount, count + 1);

            while (true)
            {
                long head = Volatile.Read(ref _free);
                Volatile.Write(ref chunk.Next[ChunkMask], (int)head);
                if (Interlocked.CompareExchange(ref _free, Pack(first, unchecked(Version(head) + 1)), head) == head)
                {
                    return;
                }
            }
        }
    }

    private Chunk ChunkOf(int spot) => Volatile.Read(ref _chunks)[spot >> ChunkBits]!;

    private static long Pack(int spot, int version) => ((long)(uint)version << 32) | (uint)spot;

    private static int Version(long head) => (int)(head >> 32);
}
