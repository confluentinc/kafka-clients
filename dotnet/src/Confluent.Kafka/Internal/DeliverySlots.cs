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
using System.Threading;

namespace Confluent.Kafka.Internal;

/// <summary>
/// PROTOTYPE (no GCHandle per record): a process-wide shelf of the states of records in flight through the producer's
/// synchronous callback. A record's opaque is its slot number plus one (0 stays "none"); the shelf, a static field and
/// so a GC root, keeps each state alive until its slot is returned, as the per-record GCHandle did. Slots live in
/// fixed-size chunks that never move, so a reader on another thread never sees a slot relocate; free slots form a
/// lock-free stack whose head carries a version tag, so a slot returned and taken again meanwhile cannot corrupt it.
/// </summary>
internal static class DeliverySlots
{
    private const int ChunkBits = 14;
    private const int ChunkSize = 1 << ChunkBits;
    private const int ChunkMask = ChunkSize - 1;
    private const int MaxChunks = 256;

    private static readonly DeliveryState?[]?[] s_states = new DeliveryState?[]?[MaxChunks];
    private static readonly int[]?[] s_next = new int[]?[MaxChunks];
    private static readonly object s_growGate = new object();
    private static int s_chunks;

    // Low 32 bits: the first free slot (-1 when none); high 32 bits: a version, bumped by every change.
    private static long s_head = Pack(-1, 0);

    internal static IntPtr Take(DeliveryState state)
    {
        while (true)
        {
            long head = Volatile.Read(ref s_head);
            int index = (int)head;
            if (index < 0)
            {
                Grow();
                continue;
            }

            int next = Volatile.Read(ref s_next[index >> ChunkBits]![index & ChunkMask]);
            if (Interlocked.CompareExchange(ref s_head, Pack(next, (int)(head >> 32) + 1), head) == head)
            {
                Volatile.Write(ref s_states[index >> ChunkBits]![index & ChunkMask], state);
                return (IntPtr)(index + 1);
            }
        }
    }

    internal static DeliveryState? Get(IntPtr opaque)
    {
        long index = (long)opaque - 1;
        if (index < 0 || index >= (long)Volatile.Read(ref s_chunks) << ChunkBits)
        {
            return null;
        }

        return Volatile.Read(ref s_states[index >> ChunkBits]![index & ChunkMask]);
    }

    internal static void Give(IntPtr opaque)
    {
        int index = (int)((long)opaque - 1);
        Volatile.Write(ref s_states[index >> ChunkBits]![index & ChunkMask], null);
        while (true)
        {
            long head = Volatile.Read(ref s_head);
            Volatile.Write(ref s_next[index >> ChunkBits]![index & ChunkMask], (int)head);
            if (Interlocked.CompareExchange(ref s_head, Pack(index, (int)(head >> 32) + 1), head) == head)
            {
                return;
            }
        }
    }

    private static void Grow()
    {
        lock (s_growGate)
        {
            if ((int)Volatile.Read(ref s_head) >= 0)
            {
                return;
            }

            int chunk = s_chunks;
            if (chunk == MaxChunks)
            {
                throw new InvalidOperationException("Too many records in flight for the delivery shelf.");
            }

            int first = chunk << ChunkBits;
            var states = new DeliveryState?[ChunkSize];
            var next = new int[ChunkSize];
            for (int i = 0; i < ChunkSize - 1; i++)
            {
                next[i] = first + i + 1;
            }

            Volatile.Write(ref s_states[chunk], states);
            Volatile.Write(ref s_next[chunk], next);
            Volatile.Write(ref s_chunks, chunk + 1);
            while (true)
            {
                long head = Volatile.Read(ref s_head);
                Volatile.Write(ref next[ChunkSize - 1], (int)head);
                if (Interlocked.CompareExchange(ref s_head, Pack(first, (int)(head >> 32) + 1), head) == head)
                {
                    return;
                }
            }
        }
    }

    private static long Pack(int index, int version) => ((long)(uint)version << 32) | (uint)index;
}
