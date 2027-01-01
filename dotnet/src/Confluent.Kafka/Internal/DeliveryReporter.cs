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
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Internal.Interop;
using Confluent.Kafka.Producer;

namespace Confluent.Kafka.Internal;

/// <summary>
/// A producer's side of its sends' delivery callbacks: one chain that handles the completions in order, each waiting
/// while an async callback's task runs; the report of each callback's end to the producer until the producer's
/// destroy begins; and the state of every send that failed, kept until that destroy has returned. It holds the
/// producer weakly, so that the kept states never keep a producer from its finalizer.
/// <para>
/// A completion that comes through the producer's synchronous callback runs where the core completes the record,
/// unless the chain is busy with an async callback or it has one itself: then it is handed to the chain, which runs
/// it on the completion thread. The core cannot see what the chain still runs, so the producer's flush, commit, abort
/// and close wait for it here (<see cref="WhenHandedFinished"/>).
/// </para>
/// </summary>
internal sealed class DeliveryReporter
{
    private readonly WeakReference<SafeProducerHandle> _producer;
    private readonly CompletionThread _completion;
    private readonly DeliveryShelf _shelf;
    private readonly HashSet<DeliveryState> _kept = new HashSet<DeliveryState>();
    private readonly object _chainGate = new object();
    private readonly Queue<DeliveryState> _waiting = new Queue<DeliveryState>();
    private readonly AsyncLocal<bool> _inAsyncCallback = new AsyncLocal<bool>();
    private readonly List<(long Target, TaskCompletionSource<bool> Done)> _finishWaiters =
        new List<(long Target, TaskCompletionSource<bool> Done)>();
    private bool _running;
    private volatile bool _destroying;

    // Set before the first send with an IAsyncCallback, never reset. That send happens before its record can
    // complete, so while it is false no completion can find the chain busy, and the core's thread takes no lock.
    private volatile bool _asyncCallbackSent;

    // The completions handed to the chain, and of those the ones whose callback ended and future completed; both
    // under _chainGate.
    private long _handed;
    private long _finished;

    // The last topic found to hold no surrogate, compared by reference, so a run of records on one topic string scans
    // it once. It only ever holds a topic already checked, so a race between completing threads costs a rescan, never a
    // wrong answer.
    private string? _topicWithoutSurrogate;

    internal DeliveryReporter(SafeProducerHandle producer, CompletionThread completion, DeliveryShelf shelf)
    {
        _producer = new WeakReference<SafeProducerHandle>(producer);
        _completion = completion;
        _shelf = shelf;
    }

    // The shelf the producer's synchronous callback finds its records' states on. A mock has one too, which its sends
    // never use: they keep their own queued callback.
    internal DeliveryShelf Shelf => _shelf;

    internal bool InAsyncCallback => _inAsyncCallback.Value;

    internal void Deliver(DeliveryState state)
    {
        lock (_chainGate)
        {
            if (_running)
            {
                _waiting.Enqueue(state);
                return;
            }

            _running = true;
        }

        RunChain(state, queued: false);
    }

    internal void AsyncCallbackSent() => _asyncCallbackSent = true;

    // Whether a record's topic holds a surrogate, so its metadata's topic must be read from the core.
    internal bool TopicHasSurrogate(string topic)
    {
        if (ReferenceEquals(Volatile.Read(ref _topicWithoutSurrogate), topic))
        {
            return false;
        }

        if (RecordMetadataMarshal.HasSurrogate(topic))
        {
            return true;
        }

        Volatile.Write(ref _topicWithoutSurrogate, topic);
        return false;
    }

    // On the thread the core completes the record on. True: the caller runs it now. False: it was handed to the chain,
    // behind what runs or waits there, and the completion thread runs it.
    internal bool RunNowOrHand(DeliveryState state)
    {
        if (!state.HasAsyncCallback && !_asyncCallbackSent)
        {
            return true;
        }

        lock (_chainGate)
        {
            if (!state.HasAsyncCallback && !_running)
            {
                return true;
            }

            _handed++;
            if (_running)
            {
                _waiting.Enqueue(state);
                return false;
            }

            _running = true;
        }

        HandToChain(state);
        return false;
    }

    // Its own method, as a lambda that captures a parameter makes its closure where its method starts: so the closure
    // is made only for a completion handed to the chain, never for one the caller runs.
    private void HandToChain(DeliveryState state) => _completion.Post(() => RunChain(state, queued: true));

    // An item of the chain handed by RunNowOrHand, once its callback ended and its future completed.
    internal void ItemFinished(DeliveryState state)
    {
        if (!state.ViaSyncHandle)
        {
            return;
        }

        List<TaskCompletionSource<bool>>? ready = null;
        lock (_chainGate)
        {
            _finished++;
            for (int i = _finishWaiters.Count - 1; i >= 0; i--)
            {
                if (_finishWaiters[i].Target <= _finished)
                {
                    (ready ??= new List<TaskCompletionSource<bool>>()).Add(_finishWaiters[i].Done);
                    _finishWaiters.RemoveAt(i);
                }
            }
        }

        if (ready is not null)
        {
            foreach (TaskCompletionSource<bool> done in ready)
            {
                done.TrySetResult(true);
            }
        }
    }

    // Ends once every completion handed to the chain so far has finished. Read after the core completed a flush, a
    // commit, an abort or a close: every record those cover had its synchronous callback return before that, so it
    // either ran or was handed by then. The target is fixed here, so a steady stream of new completions cannot keep it
    // from ending.
    internal Task WhenHandedFinished()
    {
        lock (_chainGate)
        {
            long target = _handed;
            if (_finished >= target)
            {
                return Task.CompletedTask;
            }

            TaskCompletionSource<bool> done =
                new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            _finishWaiters.Add((target, done));
            return done.Task;
        }
    }

    internal void Resume()
    {
        DeliveryState? next = Next();
        if (next is not null)
        {
            RunChain(next, queued: true);
        }
    }

    internal void Post(Action action) => _completion.Post(action);

    internal Task CallAsync(IAsyncCallback callback, RecordMetadata metadata, Exception? exception)
    {
        _inAsyncCallback.Value = true;
        try
        {
            return callback.OnCompletion(metadata, exception);
        }
        finally
        {
            _inAsyncCallback.Value = false;
        }
    }

    internal void Report(long callbackId, IntPtr error)
    {
        if (_destroying || !_producer.TryGetTarget(out SafeProducerHandle? producer))
        {
            FreeError(error);
            return;
        }

        IntPtr outErr = IntPtr.Zero;
        try
        {
            NativeMethods.ProducerSetCallbackResult(producer, callbackId, IntPtr.Zero, error, ref outErr);
        }
        catch (Exception)
        {
            FreeError(error);
            return;
        }

        FreeError(outErr);
    }

    internal void Keep(DeliveryState state)
    {
        lock (_kept)
        {
            _kept.Add(state);
        }
    }

    internal void Forget(DeliveryState state)
    {
        lock (_kept)
        {
            _kept.Remove(state);
        }
    }

    internal void BeginDestroy() => _destroying = true;

    // The producer's close completed: no kept state's callback can fire any more, so none holds the producer.
    internal void LetGoOfProducers()
    {
        DeliveryState[] kept;
        lock (_kept)
        {
            kept = new DeliveryState[_kept.Count];
            _kept.CopyTo(kept);
        }

        foreach (DeliveryState state in kept)
        {
            state.LetGoOfProducer();
        }
    }

    internal void ReleaseKept()
    {
        DeliveryState[] kept;
        lock (_kept)
        {
            kept = new DeliveryState[_kept.Count];
            _kept.CopyTo(kept);
            _kept.Clear();
        }

        foreach (DeliveryState state in kept)
        {
            state.Release();
        }
    }

    private void RunChain(DeliveryState state, bool queued)
    {
        DeliveryState? next = state;
        while (next is not null)
        {
            if (next.Run(queued))
            {
                return;
            }

            ItemFinished(next);
            next = Next();
            queued = true;
        }
    }

    private DeliveryState? Next()
    {
        lock (_chainGate)
        {
            if (_waiting.Count == 0)
            {
                _running = false;
                return null;
            }

            return _waiting.Dequeue();
        }
    }

    private static void FreeError(IntPtr error)
    {
        if (error != IntPtr.Zero)
        {
            NativeMethods.ErrorDestroy(error);
        }
    }
}
