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
using System.Runtime.InteropServices;
using System.Threading;

namespace Confluent.Kafka.Internal;

/// <summary>
/// A client's drain thread: woken by the client's notify hook, it calls the client's <c>__execute_callbacks</c> until
/// a call runs nothing, runs the actions posted to it in order after each call, and runs a teardown requested from a
/// callback once the drain has returned, then ends. Before it ends it drains until the client owes nothing more
/// (<c>__pending_callbacks</c>, plus the calls into the client still in flight): the client's _destroy runs no callback.
/// A hook that fires once the thread has ended (a completion queued after the client's close) has the queue drained
/// on the thread pool instead.
/// <para>
/// The thread and the hook hold the client weakly, so that a client nothing refers to is collected and destroyed. A
/// client that keeps its callbacks alive (<c>keepAlive</c>) is held strongly from the hook that announces queued
/// callbacks until a drain runs nothing with no hook fired since it began, so a callback queued for a client nobody
/// refers to still runs before the collector destroys the client, which would drop it.
/// </para>
/// </summary>
internal sealed class CompletionThread : IDisposable
{
    /// <summary>The notify hook the core calls each time the client's callback queue turns non-empty.</summary>
    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    internal delegate void NotifyCallback(IntPtr opaque);

    internal static readonly NotifyCallback NotifyHook = OnNotify;

    private readonly Func<int> _drain;

    private readonly Func<int> _owed;

    private readonly Func<object?>? _keepAlive;

    private readonly object _lateDrainGate = new object();

    private readonly Thread _thread;

    private readonly IntPtr _opaque;

    private readonly object _gate = new object();

    private readonly Queue<Action> _posted = new Queue<Action>();

    private bool _signaled;

    private bool _stopping;

    private bool _stopped;

    private bool _draining;

    private Action? _teardown;

    private int _opaqueReleased;

    // The client, held from the hook announcing queued callbacks until a drain runs nothing with no hook fired since
    // it began (keepAlive).
    private object? _held;

    // owed: what the client still owes (callbacks and calls in flight), which the last drain runs down to 0; none when
    // omitted. keepAlive: the client, if it is still alive, which the hook then holds; nothing is held when omitted.
    internal CompletionThread(string name, Func<int> drain, Func<int>? owed = null, Func<object?>? keepAlive = null)
    {
        _drain = drain;
        _owed = owed ?? (() => 0);
        _keepAlive = keepAlive;
        _opaque = GCHandle.ToIntPtr(GCHandle.Alloc(this));
        _thread = new Thread(Run) { IsBackground = true, Name = name };
        _thread.Start();
    }

    internal IntPtr NotifyOpaque => _opaque;

    internal bool IsCurrentThread => Thread.CurrentThread == _thread;

    internal bool IsDraining => IsCurrentThread && _draining;

    // Whether the hook holds the client, for the tests.
    internal bool HoldsClient => Volatile.Read(ref _held) is not null;

    internal void Post(Action action)
    {
        lock (_gate)
        {
            if (!_stopped)
            {
                _posted.Enqueue(action);
                _signaled = true;
                Monitor.Pulse(_gate);
                return;
            }
        }

        RunGuarded(action, "a posted action");
    }

    internal void PostAfterDrain(Action action) =>
        Post(() =>
        {
            Drain();
            action();
        });

    internal void RequestTeardown(Action teardown)
    {
        lock (_gate)
        {
            _teardown ??= teardown;
            Monitor.Pulse(_gate);
        }
    }

    internal void ReleaseNotifyOpaque()
    {
        if (Interlocked.Exchange(ref _opaqueReleased, 1) == 0)
        {
            GCHandle.FromIntPtr(_opaque).Free();
        }
    }

    public void Dispose()
    {
        Stop();
        if (!IsCurrentThread)
        {
            _thread.Join();
        }
    }

    /// <summary>
    /// Asks the thread to end after its last drain, without waiting for it: what the client's destroy does, on the
    /// finalizer thread, which never waits.
    /// </summary>
    internal void Stop()
    {
        lock (_gate)
        {
            _stopping = true;
            Monitor.Pulse(_gate);
        }
    }

    private static void OnNotify(IntPtr opaque)
    {
        try
        {
            ((CompletionThread)GCHandle.FromIntPtr(opaque).Target!).Signal();
        }
        catch (Exception)
        {
            // Never unwind into native.
        }
    }

    private void Signal()
    {
        bool late;
        lock (_gate)
        {
            if (_keepAlive is not null && _held is null)
            {
                _held = _keepAlive();
            }

            _signaled = true;
            Monitor.Pulse(_gate);
            late = _stopped;
        }

        if (late)
        {
            ThreadPool.UnsafeQueueUserWorkItem(static state => ((CompletionThread)state!).DrainLate(), this);
        }
    }

    // A completion queued once the thread has ended (a get_cb on a closed admin client's future): drained on the
    // thread pool, one drain at a time, until nothing more runs.
    private void DrainLate()
    {
        lock (_lateDrainGate)
        {
            int ran;
            do
            {
                // The thread has ended, so nothing else clears the hook's mark: a hook that fires from here on is
                // seen by the release below.
                lock (_gate)
                {
                    _signaled = false;
                }

                ran = Drain();
                RunPosted();
            }
            while (ran > 0);

            ReleaseIfNothingQueued();
        }
    }

    // Lets go of the client the hook held, after a drain that ran nothing, unless a hook has fired since that drain
    // began: the callbacks the hook announced have run. It is decided under the lock the hook holds the client under,
    // so a hook that fires later holds the client again, and one that fired meanwhile keeps it for the next drain.
    // What the client still owes is not asked. A callback still to be queued belongs to an operation that holds the
    // client itself, or is queued inside a call of the caller's, whose hook runs before that call returns. And the
    // count is too high for a moment after a callback ran (a hook call that has not returned yet, a task that has
    // queued its callback and not ended yet): a client kept for that would be kept until the next hook, which may
    // never come, so the collector would never destroy it.
    private void ReleaseIfNothingQueued()
    {
        if (Volatile.Read(ref _held) is null)
        {
            return;
        }

        lock (_gate)
        {
            if (!_signaled)
            {
                _held = null;
            }
        }
    }

    private void Run()
    {
        while (WaitForWork())
        {
            int ran;
            do
            {
                ran = Drain();
                RunPosted();
            }
            while (ran > 0 && !StopOrTeardownRequested());

            // A stop or a teardown that ended the loop leaves the client to the last drain below.
            if (ran == 0)
            {
                ReleaseIfNothingQueued();
            }
        }

        // The client's _destroy runs no callback: every callback the client still owes runs here, before the thread
        // ends, one still on its way from a task included. Once nothing is owed and no call into the client is in
        // flight, nothing more can be queued.
        while (true)
        {
            int ran = Drain();
            RunPosted();
            if (ran == 0 && Owed() == 0)
            {
                break;
            }

            if (ran == 0)
            {
                WaitForSignal(SettleWaitMs);
            }
        }

        RunPosted();
        Action? teardown;
        lock (_gate)
        {
            teardown = _teardown;
        }

        if (teardown != null)
        {
            RunGuarded(teardown, "the teardown");
        }

        FinishPosted();
    }

    private bool WaitForWork()
    {
        lock (_gate)
        {
            while (!_signaled && !_stopping && _teardown == null)
            {
                Monitor.Wait(_gate);
            }

            _signaled = false;
            return !_stopping && _teardown == null;
        }
    }

    // How long the last drain waits for a callback still on its way before it looks again at what the client owes.
    private const int SettleWaitMs = 1;

    private void WaitForSignal(int timeoutMs)
    {
        lock (_gate)
        {
            if (!_signaled)
            {
                Monitor.Wait(_gate, timeoutMs);
            }

            _signaled = false;
        }
    }

    // A count that cannot be read counts as nothing owed: the client is gone.
    private int Owed()
    {
        try
        {
            return _owed();
        }
        catch (Exception exception)
        {
            TraceSwallowed("the callbacks owed", exception);
            return 0;
        }
    }

    private bool StopOrTeardownRequested()
    {
        lock (_gate)
        {
            return _stopping || _teardown != null;
        }
    }

    // A drain that throws counts as one that ran nothing: the core has put back what it left unrun, and the hook has
    // fired for it.
    private int Drain()
    {
        _draining = true;
        try
        {
            return _drain();
        }
        catch (Exception exception)
        {
            TraceSwallowed("the callbacks", exception);
            return 0;
        }
        finally
        {
            _draining = false;
        }
    }

    private void RunPosted()
    {
        Action? action;
        while ((action = TakePosted()) != null)
        {
            RunGuarded(action, "a posted action");
        }
    }

    private Action? TakePosted()
    {
        lock (_gate)
        {
            return _posted.Count == 0 ? null : _posted.Dequeue();
        }
    }

    private void FinishPosted()
    {
        while (true)
        {
            Action action;
            lock (_gate)
            {
                if (_posted.Count == 0)
                {
                    // Nothing is owed any more, and the notify hook's handle, alive until the client's destroy, must
                    // not keep the client from it.
                    _stopped = true;
                    _teardown = null;
                    _held = null;
                    return;
                }

                action = _posted.Dequeue();
            }

            RunGuarded(action, "a posted action");
        }
    }

    // What throws is logged and the thread goes on, as Python's admin pump and event loop do.
    private void RunGuarded(Action action, string what)
    {
        try
        {
            action();
        }
        catch (Exception exception)
        {
            TraceSwallowed(what, exception);
        }
    }

    private void TraceSwallowed(string what, Exception exception)
    {
        try
        {
            Trace.TraceError(
                "Confluent.Kafka: error running {0} of '{1}'; the exception was swallowed. Details: {2}",
                what,
                _thread.Name,
                exception);
        }
        catch (Exception)
        {
            // A throwing TraceListener must not end the thread.
        }
    }
}
