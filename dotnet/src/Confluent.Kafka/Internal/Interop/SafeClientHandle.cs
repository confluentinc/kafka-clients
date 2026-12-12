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
using System.Threading;

namespace Confluent.Kafka.Internal.Interop;

/// <summary>
/// A client's owned handle: <c>handle</c> is the view every operation takes, and the class pointer is kept beside it
/// for the class-only calls, which take a reference on the handle through <see cref="DangerousAddRefClass"/>, and for
/// the destroy. The destroy runs when the handle is released, which the client leaves to the garbage collector: a
/// client's <c>Dispose</c> closes it and runs the callbacks its close owes, and the collector destroys it once nothing
/// refers to it, closed or not, as Java leaves a closed client's objects to its own collector. The destroy never
/// blocks and runs no callback. One the core refuses is retried on a helper thread, so the finalizer thread never
/// waits: refused because the client's notify hook (or another function of the binding's) runs on one of its
/// threads, or because the destroying thread is inside a call, callback or hook of the same client, it is tried again;
/// refused because the client still owes callbacks, the helper thread first runs them with the client's
/// <c>__execute_callbacks</c>, the handle staying valid until the destroy is accepted. The action given to
/// <see cref="ReleaseAfterDestroy"/> runs once the destroy has returned.
/// </summary>
internal abstract class SafeClientHandle : SafeHandleZeroIsInvalid
{
    // The text of the precondition failure a client's destroy reports when one of the caller's functions runs on
    // one of the client's threads.
    private const string RefusedMarker =
        " called while a function of the caller's runs on one of the client's threads";

    // The text of the one it reports when the destroying thread is inside a call or a callback of the same client.
    private const string RefusedInsideMarker = "a client may not be destroyed from inside one of its own calls";

    // The text of the one it reports while the client still owes callbacks: queued, running, or still to be queued by
    // an operation in progress or announced by a notify hook call in flight.
    private const string OwesMarker = " called while the client still owes ";

    // How long a destroy may stay refused before the refusal is traced, once; it is retried all the same.
    private static readonly TimeSpan s_refusedTraceAfter = TimeSpan.FromSeconds(5);

    private static long s_created;

    private static long s_destroyed;

    private readonly IntPtr _classPointer;

    private Action? _afterDestroy;

    protected SafeClientHandle(IntPtr view, IntPtr classPointer)
    {
        _classPointer = classPointer;
        SetHandle(view);
        Interlocked.Increment(ref s_created);
    }

    private enum Refusal
    {
        // Not a refusal: the destroy ended, an error included.
        None,

        // A function of the binding's runs on one of the client's threads, or the destroying thread is inside the
        // client: tried again as it is.
        Retry,

        // The client still owes callbacks: run them, then try again.
        Owes,
    }

    /// <summary>
    /// How many client handles were created and how many were destroyed in this process, for the tests that check
    /// that every handle is destroyed once.
    /// </summary>
    internal static (long Created, long Destroyed) Counts =>
        (Interlocked.Read(ref s_created), Interlocked.Read(ref s_destroyed));

    // Exists because the class-only calls need the class pointer back: DangerousAddRef returns nothing, and
    // DangerousGetHandle returns the view.
    internal IntPtr DangerousAddRefClass(ref bool success)
    {
        DangerousAddRef(ref success);
        return _classPointer;
    }

    /// <summary>
    /// Sets the action run once the destroy has returned, on the thread that destroyed: the finalizer thread, or the
    /// helper thread of a refused destroy. It must not block, and must not use a managed object with a finalizer of
    /// its own, which may already have run.
    /// </summary>
    internal void ReleaseAfterDestroy(Action release) => _afterDestroy = release;

    /// <summary>
    /// One call of the class's destroy, which never blocks: <see cref="IntPtr.Zero"/>, or the error it stored, which
    /// the caller frees.
    /// </summary>
    protected abstract IntPtr DestroyOnce(IntPtr classPointer);

    /// <summary>
    /// One call of the client's <c>__execute_callbacks</c> on its view, for a destroy refused because the client still
    /// owes callbacks: how many it ran, the error it stored, if any, in <paramref name="outErr"/>.
    /// </summary>
    protected abstract int ExecuteCallbacksOnce(IntPtr view, ref IntPtr outErr);

    protected sealed override bool ReleaseHandle()
    {
        Destroyer destroyer = new Destroyer(
            DestroyOnce, ExecuteCallbacksOnce, handle, _classPointer, _afterDestroy, GetType().Name);
        if (!destroyer.TryDestroy(mayRunCallbacks: false))
        {
            DeferredDestroys.Add(destroyer);
        }

        return true;
    }

    // Which precondition failure the destroy's error is, if any: one of a destroy called while one of the binding's
    // functions (the notify hook) runs on one of the client's threads, or inside a call or a callback of the same
    // client, or while the client still owes callbacks. The core refused it at once, the handle staying valid, so it
    // is tried again. The error is freed either way; its text is kept for the trace of a lasting refusal.
    private static Refusal RefusalOf(IntPtr outErr, out string? text)
    {
        IntPtr slot = IntPtr.Zero;
        Refusal refusal = Refusal.None;
        text = null;
        try
        {
            IntPtr message = NativeMethods.ErrorMessage(outErr, ref slot);
            if (slot == IntPtr.Zero)
            {
                text = Utf8Marshal.PtrToString(message);
                if (text is not null)
                {
                    if (text.IndexOf(OwesMarker, StringComparison.Ordinal) >= 0)
                    {
                        refusal = Refusal.Owes;
                    }
                    else if (text.IndexOf(RefusedMarker, StringComparison.Ordinal) >= 0
                        || text.IndexOf(RefusedInsideMarker, StringComparison.Ordinal) >= 0)
                    {
                        refusal = Refusal.Retry;
                    }
                }
            }
        }
        finally
        {
            if (slot != IntPtr.Zero)
            {
                NativeMethods.ErrorDestroy(slot);
            }

            NativeMethods.ErrorDestroy(outErr);
        }

        return refusal;
    }

    private static void TraceFailure(string format, params object[] args)
    {
        try
        {
            System.Diagnostics.Trace.TraceError(format, args);
        }
        catch (Exception)
        {
            // A throwing TraceListener must not escape the release.
        }
    }

    /// <summary>One handle's destroy, held without the handle: what a deferred retry needs.</summary>
    private sealed class Destroyer
    {
        private readonly Func<IntPtr, IntPtr> _destroyOnce;
        private readonly ExecuteCallbacks _executeCallbacks;
        private readonly IntPtr _view;
        private readonly IntPtr _classPointer;
        private readonly Action? _afterDestroy;
        private readonly string _name;
        private Stopwatch? _refusedFor;
        private bool _traced;

        internal Destroyer(
            Func<IntPtr, IntPtr> destroyOnce,
            ExecuteCallbacks executeCallbacks,
            IntPtr view,
            IntPtr classPointer,
            Action? afterDestroy,
            string name)
        {
            _destroyOnce = destroyOnce;
            _executeCallbacks = executeCallbacks;
            _view = view;
            _classPointer = classPointer;
            _afterDestroy = afterDestroy;
            _name = name;
        }

        internal delegate int ExecuteCallbacks(IntPtr view, ref IntPtr outErr);

        // False only when the core refused the destroy because a function of the binding's runs on one of the client's
        // threads, this thread is inside a call, callback or hook of the client, or the client still owes callbacks;
        // any other outcome, an error included, ends the destroy and runs the action after it. A destroy refused for
        // callbacks still owed runs them first when mayRunCallbacks (on the helper thread, never on the finalizer
        // thread, since they run the user's code), then is tried again at once.
        internal bool TryDestroy(bool mayRunCallbacks)
        {
            try
            {
                Refusal refusal = DestroyOnce(out string? text);
                if (refusal == Refusal.Owes && mayRunCallbacks)
                {
                    RunOwedCallbacks();
                    refusal = DestroyOnce(out text);
                }

                if (refusal != Refusal.None)
                {
                    TraceIfLasting(text);
                    return false;
                }
            }
            catch (Exception exception)
            {
                TraceFailure("Confluent.Kafka: destroying {0} 0x{1:X} failed: {2}", _name, _classPointer.ToInt64(), exception);
            }

            Interlocked.Increment(ref s_destroyed);
            try
            {
                _afterDestroy?.Invoke();
            }
            catch (Exception exception)
            {
                TraceFailure(
                    "Confluent.Kafka: the release after destroying {0} 0x{1:X} failed: {2}",
                    _name,
                    _classPointer.ToInt64(),
                    exception);
            }

            return true;
        }

        private Refusal DestroyOnce(out string? text)
        {
            text = null;
            IntPtr outErr = _destroyOnce(_classPointer);
            return outErr == IntPtr.Zero ? Refusal.None : RefusalOf(outErr, out text);
        }

        // Runs what the client has queued, until a call runs nothing: the callbacks of a client nobody refers to any
        // more (a completion of an operation still in progress when it was collected, or queued after its close), each
        // guarded by its own trampoline. A failure is the callback's own call's to report.
        private void RunOwedCallbacks()
        {
            int ran;
            do
            {
                IntPtr outErr = IntPtr.Zero;
                ran = _executeCallbacks(_view, ref outErr);
                if (outErr != IntPtr.Zero)
                {
                    NativeMethods.ErrorDestroy(outErr);
                    return;
                }
            }
            while (ran > 0);
        }

        // A refusal that lasts is traced once, then retried all the same: the core keeps the handle valid meanwhile.
        private void TraceIfLasting(string? text)
        {
            _refusedFor ??= Stopwatch.StartNew();
            if (_traced || _refusedFor.Elapsed < s_refusedTraceAfter)
            {
                return;
            }

            _traced = true;
            TraceFailure(
                "Confluent.Kafka: destroying {0} 0x{1:X} has been refused for {2}; it is still retried: {3}",
                _name,
                _classPointer.ToInt64(),
                _refusedFor.Elapsed,
                text ?? "(no message)");
        }
    }

    /// <summary>
    /// The destroys the core refused for the moment, retried on one background helper thread every millisecond until
    /// each is accepted; the thread ends once none is left. A refusal for a function of the binding's lasts only while
    /// that function runs, and the hook only schedules; one for callbacks still owed lasts until the helper thread has
    /// run them, an operation still in progress (a get_cb, a _cb call) owing its completion until it ends. The helper
    /// thread is never inside a call of the client, except the drain it runs, so the third refusal never meets it.
    /// The callbacks it runs are the user's: one that blocks delays the other refused destroys, as it would the
    /// client's own drain thread.
    /// </summary>
    private static class DeferredDestroys
    {
        private const int RetryMs = 1;

        private static readonly object s_gate = new object();

        private static readonly List<Destroyer> s_pending = new List<Destroyer>();

        private static bool s_running;

        internal static void Add(Destroyer destroyer)
        {
            lock (s_gate)
            {
                s_pending.Add(destroyer);
                if (s_running)
                {
                    return;
                }

                s_running = true;
            }

            try
            {
                new Thread(Run) { IsBackground = true, Name = "confluent-kafka-destroy" }.Start();
            }
            catch (Exception exception)
            {
                // The process is shutting down, or out of threads: the client is not destroyed, as at process exit.
                lock (s_gate)
                {
                    s_running = false;
                }

                TraceFailure("Confluent.Kafka: a refused destroy could not be retried: {0}", exception);
            }
        }

        private static void Run()
        {
            while (true)
            {
                Thread.Sleep(RetryMs);
                Destroyer[] batch;
                lock (s_gate)
                {
                    batch = s_pending.ToArray();
                    s_pending.Clear();
                }

                List<Destroyer> left = new List<Destroyer>();
                foreach (Destroyer destroyer in batch)
                {
                    if (!destroyer.TryDestroy(mayRunCallbacks: true))
                    {
                        left.Add(destroyer);
                    }
                }

                lock (s_gate)
                {
                    s_pending.AddRange(left);
                    if (s_pending.Count == 0)
                    {
                        s_running = false;
                        return;
                    }
                }
            }
        }
    }
}
