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
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Common;
using Confluent.Kafka.Internal.Interop;
using Confluent.Kafka.Producer;

namespace Confluent.Kafka.Internal;

/// <summary>
/// One send's state: the user's delivery callback, sync or async, if any, and the record's future. A mock's send
/// makes it the <c>self</c> of its own queued <c>kafka_producer_Callback_t</c>, whose <c>on_completion</c> copies the
/// outcome and hands the state to the producer's delivery chain, which runs the callback, completes the future and
/// reports to the producer. A producer's send passes the producer's one synchronous callback instead, the record
/// carrying the state's ticket on the producer's <see cref="DeliveryShelf"/> as its opaque (<see cref="Ticket"/>), the
/// callback's <c>self</c> being a GCHandle over that shelf: the core calls it where the record completes, and the
/// callback runs there, or in the chain when an async callback is in progress.
/// Until then the state holds the producer's handle, from the root its <see cref="GCHandle"/> or the shelf is, so that
/// a producer nothing else refers to is not destroyed, which would drop the callback, before it fired.
/// </summary>
internal class DeliveryState
{
    private const string CallbackThrew =
        "Confluent.Kafka: an ICallback (OnCompletion) threw; the producer was told, and the record's " +
        "outcome is unchanged. Details: {0}";

    // The messages of the errors Java's doSend throws before the append whose classes it also throws after it.
    private const string ClosedMessage = "Cannot perform operation after producer has been closed";
    private const string ClosedWhileSendingMessage = "Producer closed while send in progress";
    private const string ClosedWhileAllocatingMessage = "Producer closed while allocating memory";

    private const string UnknownTicket =
        "Confluent.Kafka: a delivery callback came with a ticket that no record in flight holds; it was ignored.";

    private const string AsyncCallbackFailed =
        "Confluent.Kafka: an IAsyncCallback (OnCompletion) threw, or its task faulted or was canceled; the " +
        "producer was told, and the record's outcome is unchanged. Details: {0}";

    private static readonly NativeMethods.CallbackOnCompletion s_onCompletion = OnCompletion;

    private static readonly NativeMethods.CallbackOnCompletionSync s_onSyncCompletion = OnSyncCompletion;

    // The chain of the producer whose synchronous callback this thread runs, compared by reference: a call from it is
    // one from a callback of that producer only.
    [ThreadStatic]
    private static DeliveryReporter? s_inSyncCallbackOf;

    // The states this thread is sending through the synchronous callback, the innermost last: a record the core
    // refuses inside that send runs its callback here, which is not a callback of the producer's, as Java's doSend runs
    // it on the caller, unless the send was itself made from a callback of the producer, whose marker stays. A send
    // nests in another through a callback; the stack is per thread, so a send allocates nothing for it.
    [ThreadStatic]
    private static DeliveryState?[]? s_sending;

    [ThreadStatic]
    private static int s_sendingDepth;

    private static readonly Action<Task, object?> s_onAsyncCallbackEnded = OnAsyncCallbackEnded;

    private readonly DeliveryReporter _reporter;
    private readonly ICallback? _callback;
    private readonly IAsyncCallback? _asyncCallback;
    private readonly string _topic;
    private readonly int _partition;
    private IntPtr _ticket;    // a mock's GCHandle as a number, or the producer's shelf ticket (_viaSyncHandle)
    private int _released;
    private volatile bool _kept;
    private RecordMetadata? _delivered;
    private Exception? _failure;
    private long _callbackId;
    private bool _viaSyncHandle;

    // The producer's handle, held until the callback fired, or, for a failed send whose callback is owed, until the
    // close completed: none for a state kept until the destroy, which must not keep the producer from it.
    private object? _producer;

    internal DeliveryState(
        DeliveryReporter reporter, IKafkaFutureImpl<RecordMetadata> future, ICallback? callback, string topic, int partition)
        : this(reporter, future, callback, null, topic, partition)
    {
    }

    internal DeliveryState(
        DeliveryReporter reporter,
        IKafkaFutureImpl<RecordMetadata> future,
        ICallback? callback,
        IAsyncCallback? asyncCallback,
        string topic,
        int partition)
    {
        _reporter = reporter;
        _callback = callback;
        _asyncCallback = asyncCallback;
        _topic = topic;
        _partition = partition;
        Future = future;
    }

    internal IKafkaFutureImpl<RecordMetadata> Future { get; }

    internal bool HasAsyncCallback => _asyncCallback is not null;

    // The state's ticket while it is on the shelf, which Put sets before the state can be found.
    internal IntPtr TicketValue
    {
        get => _ticket;
        set => _ticket = value;
    }

    // Sent through the producer's synchronous callback: nothing to report to, and the chain counts it.
    internal bool ViaSyncHandle => _viaSyncHandle;

    // Whether this thread runs a synchronous callback of the producer whose chain is `reporter`.
    internal static bool InSyncCallbackOf(DeliveryReporter reporter) => ReferenceEquals(s_inSyncCallbackOf, reporter);

    // The producer's one synchronous callback handle, which every record sent with it shares. Its self is a GCHandle
    // over the producer's shelf, returned in `self` for DestroySyncCallback to free.
    internal static IntPtr NewSyncCallback(DeliveryShelf shelf, out IntPtr self)
    {
        self = GCHandle.ToIntPtr(GCHandle.Alloc(shelf));
        try
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr callback = NativeMethods.CallbackNewSync(self, s_onSyncCompletion, ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
            return callback;
        }
        catch
        {
            GCHandle.FromIntPtr(self).Free();
            self = IntPtr.Zero;
            throw;
        }
    }

    // Records still in flight keep the function and their own opaque, so the handle may go before they complete; the
    // GCHandle over the shelf, `self`, is freed only once no callback can come any more: after the producer's destroy
    // returned, or when the producer was never built.
    internal static void DestroySyncCallback(IntPtr callback, IntPtr self)
    {
        if (callback != IntPtr.Zero)
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.CallbackDestroy(callback, ref outErr);
            FreeError(outErr);
        }

        if (self != IntPtr.Zero)
        {
            GCHandle.FromIntPtr(self).Free();
        }
    }

    // Marks `state` as the one this thread sends until Unsending, nested in the sends it was already in.
    internal static void Sending(DeliveryState state)
    {
        DeliveryState?[] stack = s_sending ??= new DeliveryState?[4];
        if (s_sendingDepth == stack.Length)
        {
            Array.Resize(ref stack, stack.Length * 2);
            s_sending = stack;
        }

        stack[s_sendingDepth++] = state;
    }

    internal static void Unsending()
    {
        s_sending![--s_sendingDepth] = null;
    }

    // Whether this thread is inside a send of the producer whose chain is `reporter`, at any depth.
    internal static bool SendingFor(DeliveryReporter reporter)
    {
        DeliveryState?[]? stack = s_sending;
        for (int i = s_sendingDepth - 1; i >= 0; i--)
        {
            if (ReferenceEquals(stack![i]!._reporter, reporter))
            {
                return true;
            }
        }

        return false;
    }

    // Whether this thread's innermost send is this state's: a refusal inside it.
    private bool IsBeingSentHere() => s_sendingDepth > 0 && ReferenceEquals(s_sending![s_sendingDepth - 1], this);

    internal static void DestroyFuture(IntPtr future)
    {
        if (future == IntPtr.Zero)
        {
            return;
        }

        IntPtr outErr = IntPtr.Zero;
        NativeMethods.KafkaFutureDestroy(future, ref outErr);
        FreeError(outErr);
    }

    internal IntPtr Register()
    {
        _ticket = GCHandle.ToIntPtr(GCHandle.Alloc(this));
        IntPtr outErr = IntPtr.Zero;
        IntPtr callback;
        try
        {
            callback = NativeMethods.CallbackNew(_ticket, s_onCompletion, ref outErr);
        }
        catch
        {
            Release();
            throw;
        }

        if (outErr != IntPtr.Zero)
        {
            Release();
            KafkaException.ThrowIfFfiFailed(ref outErr);
        }

        return callback;
    }

    // The record's opaque for the synchronous callback: the shelf ticket that finds this state again, removed by
    // Release.
    internal IntPtr Ticket()
    {
        _viaSyncHandle = true;
        return _reporter.Shelf.Put(this);
    }

    internal void HoldProducer(SafeProducerHandle producer) => _producer = producer;

    // A state the core may still call until the producer's destroy has returned (a mock's send, a failed send whose
    // callback is not owed): kept until then, without holding the producer, whose destroy would otherwise never come;
    // the completion thread holds the producer once a callback is queued.
    internal void KeepUntilDestroy()
    {
        _producer = null;
        _kept = true;
        _reporter.Keep(this);
    }

    // A send that failed with `failure`: while the core still owes its callback (CallbackOwed) the state keeps holding
    // the producer, until the callback fired or the producer's close completed (DeliveryReporter.LetGoOfProducers),
    // as Java's I/O thread holds a producer nobody closed; otherwise it lets go of it at once.
    // A state already released (its callback ran inside the send that failed) has nothing left to keep.
    internal void KeepAfterFailure(Exception failure)
    {
        if (Volatile.Read(ref _released) != 0)
        {
            return;
        }

        if (Volatile.Read(ref _producer) is not null && CallbackOwed(failure))
        {
            _kept = true;
            _reporter.Keep(this);
        }
        else
        {
            KeepUntilDestroy();
        }

        // Released meanwhile, by a callback on another thread: Release may have missed the mark.
        if (Volatile.Read(ref _released) != 0)
        {
            _reporter.Forget(this);
        }
    }

    // The close completed: no callback can fire any more, so a kept state lets go of the producer.
    internal void LetGoOfProducer() => GC.KeepAlive(Interlocked.Exchange(ref _producer, null));

    // Whether the core still owes the callback of a record whose send failed with `failure`, as Java's
    // KafkaProducer#doSend decides it: only a record that reached the accumulator before maybeAddPartition threw (an
    // IllegalStateException for a send out of order with the transactional API, the bare KafkaException of a producer
    // in an error state) completes with its batch, its callback firing then; one rejected before the append (a closed
    // producer, an interrupt, a serialization, bootstrap resolution or partition error) never fires it. The C API does
    // not say which happened (the callback registration is consumed either way), so the error decides: those two
    // classes, other than a closed producer's.
    internal static bool CallbackOwed(Exception failure)
    {
        Type type = failure.GetType();
        if (type != typeof(IllegalStateException) && type != typeof(KafkaException))
        {
            return false;
        }

        return failure.Message != ClosedMessage && failure.Message != ClosedWhileSendingMessage
            && failure.Message != ClosedWhileAllocatingMessage;
    }

    internal void Release()
    {
        if (Interlocked.Exchange(ref _released, 1) == 0)
        {
            GC.KeepAlive(Interlocked.Exchange(ref _producer, null));
            if (_kept)
            {
                _reporter.Forget(this);
            }

            IntPtr ticket = _ticket;
            _ticket = IntPtr.Zero;
            if (ticket != IntPtr.Zero)
            {
                if (_viaSyncHandle)
                {
                    _reporter.Shelf.Remove(ticket);
                }
                else
                {
                    GCHandle.FromIntPtr(ticket).Free();
                }
            }
        }
    }

    internal bool Run(bool queued)
    {
        if (_asyncCallback is not null)
        {
            return RunAsyncCallback();
        }

        IntPtr report = IntPtr.Zero;
        bool completed = false;
        try
        {
            if (_callback is not null)
            {
                try
                {
                    _callback.OnCompletion(_delivered!, _failure);
                }
                catch (Exception thrown)
                {
                    report = ReportOf(thrown, CallbackThrew);
                }
            }

            // A completion queued behind an async callback reports before it completes the future, as that
            // callback's own end does.
            if (!queued)
            {
                CompleteFuture();
                completed = true;
            }
        }
        finally
        {
            Finish(report);
            if (!completed)
            {
                CompleteFuture();
            }
        }

        return false;
    }

    private static void OnCompletion(IntPtr self, IntPtr metadata, IntPtr error, long callbackId)
    {
        try
        {
            ((DeliveryState)GCHandle.FromIntPtr(self).Target!).Arrive(metadata, error, callbackId);
        }
        catch (Exception)
        {
            // Never unwind into native.
        }
    }

    // Called by the core where the record completes (its I/O task, a task of its own for a record the async send
    // queued, or inside the send that refused the record).
    private static void OnSyncCompletion(IntPtr self, IntPtr metadata, IntPtr error, ref IntPtr outErr)
    {
        try
        {
            IntPtr readErr = IntPtr.Zero;
            IntPtr ticket = NativeMethods.RecordMetadataOpaque(metadata, ref readErr);
            FreeError(readErr);
            if (ticket != IntPtr.Zero)
            {
                DeliveryState? state = (GCHandle.FromIntPtr(self).Target as DeliveryShelf)?.Find(ticket);
                if (state is null)
                {
                    // Never expected: the core calls once per record, and the state stays on the shelf until then.
                    System.Diagnostics.Trace.TraceError(UnknownTicket);
                    return;
                }

                state.ArriveSync(metadata, error, ref outErr);
            }
        }
        catch (Exception)
        {
            // Never unwind into native.
        }
    }

    private static void FreeError(IntPtr error)
    {
        if (error != IntPtr.Zero)
        {
            NativeMethods.ErrorDestroy(error);
        }
    }

    private static Exception? FailureOf(IntPtr error)
    {
        try
        {
            return KafkaException.FromFfiError(error, owned: false);
        }
        catch (Exception unreadable)
        {
            return unreadable;
        }
    }

    private static IntPtr ReportOf(Exception thrown, string message)
    {
        try
        {
            System.Diagnostics.Trace.TraceError(message, thrown);
        }
        catch (Exception)
        {
            // A throwing TraceListener must not stop the report.
        }

        try
        {
            return ManagedExceptionCarrier.ToError(thrown);
        }
        catch (Exception)
        {
            return IntPtr.Zero;
        }
    }

    private static Exception? FailureOfTask(Task task)
    {
        if (task.Status == TaskStatus.RanToCompletion)
        {
            return null;
        }

        try
        {
            task.GetAwaiter().GetResult();
            return null;
        }
        catch (Exception failure)
        {
            return failure;
        }
    }

    private static void OnAsyncCallbackEnded(Task task, object? state)
    {
        DeliveryState delivery = (DeliveryState)state!;
        delivery._reporter.Post(() =>
        {
            delivery.EndAsyncCallback(FailureOfTask(task));
            delivery._reporter.ItemFinished(delivery);
            delivery._reporter.Resume();
        });
    }

    private void Arrive(IntPtr metadata, IntPtr error, long callbackId)
    {
        _callbackId = callbackId;
        CopyOutcome(metadata, error);
        _reporter.Deliver(this);
    }

    // The callback runs here, then the future completes, as Java's ProducerBatch fires its thunks before done(), unless
    // the chain takes it; the future's actions run here too, so they are in a callback as well. A throw is stored in
    // `outErr`: the core logs it, or the send that refused the record fails with it.
    private void ArriveSync(IntPtr metadata, IntPtr error, ref IntPtr outErr)
    {
        // Borrowed for the call, so copied whoever runs the callback.
        CopyOutcome(metadata, error);
        if (!_reporter.RunNowOrHand(this))
        {
            return;
        }

        IntPtr report = IntPtr.Zero;
        DeliveryReporter? outer = s_inSyncCallbackOf;
        if (!IsBeingSentHere())
        {
            s_inSyncCallbackOf = _reporter;
        }

        try
        {
            if (_callback is not null)
            {
                try
                {
                    _callback.OnCompletion(_delivered!, _failure);
                }
                catch (Exception thrown)
                {
                    report = ReportOf(thrown, CallbackThrew);
                }
            }

            CompleteFuture();
        }
        finally
        {
            s_inSyncCallbackOf = outer;
            outErr = report;
            Release();
        }
    }

    private void CopyOutcome(IntPtr metadata, IntPtr error)
    {
        _failure = FailureOf(error);
        try
        {
            _delivered = RecordMetadataMarshal.CopyOut(metadata, _topic, _reporter.TopicHasSurrogate(_topic));
        }
        catch (Exception unreadable)
        {
            // The callback still runs once, with Java's placeholder; a failed record keeps its own error.
            _delivered = new RecordMetadata(_topic, _partition, -1L, -1L, -1, -1);
            _failure ??= unreadable;
        }
    }

    private bool RunAsyncCallback()
    {
        Task? task;
        try
        {
            task = _reporter.CallAsync(_asyncCallback!, _delivered!, _failure);
        }
        catch (Exception thrown)
        {
            EndAsyncCallback(thrown);
            return false;
        }

        if (task is null || task.IsCompleted)
        {
            EndAsyncCallback(task is null ? null : FailureOfTask(task));
            return false;
        }

        task.ContinueWith(
            s_onAsyncCallbackEnded,
            this,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return true;
    }

    private void EndAsyncCallback(Exception? thrown)
    {
        try
        {
            Finish(thrown is null ? IntPtr.Zero : ReportOf(thrown, AsyncCallbackFailed));
        }
        finally
        {
            CompleteFuture();
        }
    }

    private void CompleteFuture()
    {
        if (_failure is null)
        {
            Future.Complete(_delivered!);
        }
        else
        {
            Future.CompleteWithError(_failure);
        }
    }

    // A record that came through the synchronous callback has no callback_id and nothing to report to: its throw was
    // traced once already.
    private void Finish(IntPtr report)
    {
        if (_viaSyncHandle)
        {
            FreeError(report);
        }
        else
        {
            _reporter.Report(_callbackId, report);
        }

        Release();
    }
}
