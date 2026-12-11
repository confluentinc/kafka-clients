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

namespace Confluent.Kafka.Internal.Interop;

/// <summary>
/// A client's owned handle: <c>handle</c> is the view every operation takes, and the class pointer is kept beside it
/// for the class-only calls, which take a reference on the handle through <see cref="DangerousAddRefClass"/>, and for
/// the destroy. The destroy runs when the handle is released, which the client leaves to the garbage collector: a
/// client's <c>Dispose</c> closes it and runs every callback it owes, and the collector destroys it once nothing
/// refers to it, closed or not, as Java leaves a closed client's objects to its own collector. The destroy never
/// blocks and runs no callback; one the core refuses, because the client's notify hook runs on one of its threads or
/// because the destroying thread is inside a call, callback or hook of the same client, is retried on a helper thread,
/// so the finalizer thread never waits. The action given to <see cref="ReleaseAfterDestroy"/> runs once the
/// destroy has returned.
/// </summary>
internal abstract class SafeClientHandle : SafeHandleZeroIsInvalid
{
    // The text of the precondition failure a client's destroy reports when one of the caller's functions runs on
    // one of the client's threads.
    private const string RefusedMarker =
        " called while a function of the caller's runs on one of the client's threads";

    // The text of the one it reports when the destroying thread is inside a call or a callback of the same client.
    private const string RefusedInsideMarker = "a client may not be destroyed from inside one of its own calls";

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

    protected sealed override bool ReleaseHandle()
    {
        Destroyer destroyer = new Destroyer(DestroyOnce, _classPointer, _afterDestroy, GetType().Name);
        if (!destroyer.TryDestroy())
        {
            DeferredDestroys.Add(destroyer);
        }

        return true;
    }

    // Whether the destroy's error is the precondition failure of a destroy called while one of the binding's
    // functions (the notify hook) runs on one of the client's threads, or inside a call or a callback of the same
    // client: the core refused it at once, the handle staying valid, so it is tried again. The error is freed
    // either way.
    private static bool RefusedWhileHookRuns(IntPtr outErr)
    {
        IntPtr slot = IntPtr.Zero;
        bool refused = false;
        try
        {
            IntPtr message = NativeMethods.ErrorMessage(outErr, ref slot);
            if (slot == IntPtr.Zero)
            {
                string? text = Utf8Marshal.PtrToString(message);
                refused = text is not null
                    && (text.IndexOf(RefusedMarker, StringComparison.Ordinal) >= 0
                        || text.IndexOf(RefusedInsideMarker, StringComparison.Ordinal) >= 0);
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

        return refused;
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
        private readonly IntPtr _classPointer;
        private readonly Action? _afterDestroy;
        private readonly string _name;

        internal Destroyer(Func<IntPtr, IntPtr> destroyOnce, IntPtr classPointer, Action? afterDestroy, string name)
        {
            _destroyOnce = destroyOnce;
            _classPointer = classPointer;
            _afterDestroy = afterDestroy;
            _name = name;
        }

        // False only when the core refused the destroy because the notify hook runs on one of the client's threads or
        // this thread is inside a call, callback or hook of the client; any other outcome, an error included, ends
        // the destroy and runs the action after it.
        internal bool TryDestroy()
        {
            try
            {
                IntPtr outErr = _destroyOnce(_classPointer);
                if (outErr != IntPtr.Zero && RefusedWhileHookRuns(outErr))
                {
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
    }

    /// <summary>
    /// The destroys the core refused for the moment, retried on one background helper thread every millisecond until
    /// each is accepted; the thread ends once none is left. A refusal lasts only while the notify hook runs, which
    /// only schedules: the helper thread is never inside a call of the client, so the other refusal never meets it.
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
                    if (!destroyer.TryDestroy())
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
