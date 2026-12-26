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
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Common;
using Confluent.Kafka.Consumer;
using Confluent.Kafka.Internal.Interop;

namespace Confluent.Kafka.Internal;

/// <summary>
/// The five transaction operations, built as <c>Flush</c> is: the closed check, the mock's in-drain branch, then the
/// <c>_cb</c> form and a managed wait. The core checks the arguments and the state, and rejects an operation that
/// overlaps another one on the same producer.
/// </summary>
internal sealed partial class NativeProducer
{
    // The operation names of the in-callback timeout message, Python's (producer.py, async_producer.py).
    private const string InitTransactionsOperation = "InitProducerId";

    private const string BeginTransactionOperation = "beginTransaction";

    private const string SendOffsetsOperation = "AddOffsetsToTxn";

    private const string CommitTransactionOperation = "EndTxn(true)";

    private const string AbortTransactionOperation = "EndTxn(false)";

    private delegate void BlockingCall(ref IntPtr outErr);

    internal void InitTransactions() =>
        Transaction(
            InitTransactionsOperation,
            waitsForReports: false,
            opaque => NativeMethods.ProducerInitTransactionsCb(_handle, IntPtr.Zero, s_voidCompletion, opaque),
            (ref IntPtr outErr) => NativeMethods.ProducerInitTransactions(_handle, IntPtr.Zero, ref outErr));

    internal void BeginTransaction() =>
        Transaction(
            BeginTransactionOperation,
            waitsForReports: false,
            opaque => NativeMethods.ProducerBeginTransactionCb(_handle, IntPtr.Zero, s_voidCompletion, opaque),
            (ref IntPtr outErr) => NativeMethods.ProducerBeginTransaction(_handle, IntPtr.Zero, ref outErr));

    internal void SendOffsetsToTransaction(
        IReadOnlyDictionary<TopicPartition, OffsetAndMetadata>? offsets,
        IConsumerGroupMetadata? groupMetadata)
    {
        ThrowIfClosed();
        WithTransactionOffsets(offsets, groupMetadata, (map, metadata, values, deferred) =>
        {
            Transaction(
                SendOffsetsOperation,
                waitsForReports: false,
                opaque => NativeMethods.ProducerSendOffsetsToTransactionCb(_handle, map, metadata, IntPtr.Zero, s_voidCompletion, opaque),
                (ref IntPtr outErr) => NativeMethods.ProducerSendOffsetsToTransaction(_handle, map, metadata, IntPtr.Zero, ref outErr),
                values);
            return deferred is null ? 0 : throw deferred;
        });
    }

    internal void CommitTransaction() =>
        Transaction(
            CommitTransactionOperation,
            waitsForReports: true,
            opaque => NativeMethods.ProducerCommitTransactionCb(_handle, IntPtr.Zero, s_voidCompletion, opaque),
            (ref IntPtr outErr) => NativeMethods.ProducerCommitTransaction(_handle, IntPtr.Zero, ref outErr));

    internal void AbortTransaction() =>
        Transaction(
            AbortTransactionOperation,
            waitsForReports: true,
            opaque => NativeMethods.ProducerAbortTransactionCb(_handle, IntPtr.Zero, s_voidCompletion, opaque),
            (ref IntPtr outErr) => NativeMethods.ProducerAbortTransaction(_handle, IntPtr.Zero, ref outErr));

    internal Task InitTransactionsWithCallback(CancellationToken cancellationToken = default) =>
        TransactionWithCallback(
            InitTransactionsOperation,
            waitsForReports: false,
            opaque => NativeMethods.ProducerInitTransactionsCb(_handle, IntPtr.Zero, s_voidCompletion, opaque),
            (ref IntPtr outErr) => NativeMethods.ProducerInitTransactions(_handle, IntPtr.Zero, ref outErr),
            cancellationToken);

    internal Task BeginTransactionWithCallback(CancellationToken cancellationToken = default) =>
        TransactionWithCallback(
            BeginTransactionOperation,
            waitsForReports: false,
            opaque => NativeMethods.ProducerBeginTransactionCb(_handle, IntPtr.Zero, s_voidCompletion, opaque),
            (ref IntPtr outErr) => NativeMethods.ProducerBeginTransaction(_handle, IntPtr.Zero, ref outErr),
            cancellationToken);

    internal Task SendOffsetsToTransactionWithCallback(
        IReadOnlyDictionary<TopicPartition, OffsetAndMetadata>? offsets,
        IConsumerGroupMetadata? groupMetadata,
        CancellationToken cancellationToken = default)
    {
        ThrowIfClosed();
        cancellationToken.ThrowIfCancellationRequested();

        // The core copies the map and takes its own reference on the metadata during the call, so both are freed
        // once the submit has returned.
        return WithTransactionOffsets(offsets, groupMetadata, (map, metadata, values, deferred) =>
        {
            Task sent = TransactionWithCallback(
                SendOffsetsOperation,
                waitsForReports: false,
                opaque => NativeMethods.ProducerSendOffsetsToTransactionCb(_handle, map, metadata, IntPtr.Zero, s_voidCompletion, opaque),
                (ref IntPtr outErr) => NativeMethods.ProducerSendOffsetsToTransaction(_handle, map, metadata, IntPtr.Zero, ref outErr),
                cancellationToken,
                values);
            return deferred is null ? sent : ThrowAfter(sent, deferred);
        });
    }

    // Answers a null key or a NUL once the checks the core made for the empty map sent in its place have passed.
    private static async Task ThrowAfter(Task checks, Exception deferred)
    {
        await checks.ConfigureAwait(false);
        throw deferred;
    }

    // Commit and abort flush, so they also wait for the completions the chain still runs and the async callbacks of
    // serializer failures, as Flush does.
    internal Task CommitTransactionWithCallback(CancellationToken cancellationToken = default) =>
        _failureCallbacks.After(
            ThenTheChain(
                TransactionWithCallback(
                    CommitTransactionOperation,
                    waitsForReports: true,
                    opaque => NativeMethods.ProducerCommitTransactionCb(_handle, IntPtr.Zero, s_voidCompletion, opaque),
                    (ref IntPtr outErr) => NativeMethods.ProducerCommitTransaction(_handle, IntPtr.Zero, ref outErr),
                    cancellationToken),
                CommitTransactionOperation,
                cancellationToken),
            cancellationToken);

    internal Task AbortTransactionWithCallback(CancellationToken cancellationToken = default) =>
        _failureCallbacks.After(
            ThenTheChain(
                TransactionWithCallback(
                    AbortTransactionOperation,
                    waitsForReports: true,
                    opaque => NativeMethods.ProducerAbortTransactionCb(_handle, IntPtr.Zero, s_voidCompletion, opaque),
                    (ref IntPtr outErr) => NativeMethods.ProducerAbortTransaction(_handle, IntPtr.Zero, ref outErr),
                    cancellationToken),
                AbortTransactionOperation,
                cancellationToken),
            cancellationToken);

    // On a mock, the blocking form from a sync delivery callback that the drain runs: the core sees the callback and
    // does not wait for the reports, and a nested drain runs no other callback. From a mock callback the core cannot
    // see, the blocking form too for the three operations that wait for no report: it runs no queued callback and
    // completes at once, as Java's mock does (ffi-marshalling.md §A7). Everywhere else the _cb form, whose wait is
    // bounded by max.block.ms inside a callback, where its completion is queued behind it.
    private void Transaction(
        string operation,
        bool waitsForReports,
        Action<IntPtr> submit,
        BlockingCall blocking,
        IDisposable? keepUntilDone = null)
    {
        ThrowIfClosed();
        if (MockTakesTheBlockingForm(waitsForReports))
        {
            try
            {
                TransactionBlocking(blocking);
            }
            finally
            {
                keepUntilDone?.Dispose();
            }

            return;
        }

        TimeSpan timeout = ReportWaitTimeout;
        string format = CallbackWaitFormat;
        Completion<IntPtr> done = new Completion<IntPtr>(FreeError);
        IntPtr error = WaitQueued(
            done, Completing(done.Complete, keepUntilDone), submit, operation, waitsForReports);
        KafkaException.ThrowIfFfiFailed(ref error);
        if (waitsForReports)
        {
            WaitForTheChain(timeout, format, operation);
        }
    }

    // Not async, so the closed check and an already cancelled token throw at the call.
    private Task TransactionWithCallback(
        string operation,
        bool waitsForReports,
        Action<IntPtr> submit,
        BlockingCall blocking,
        CancellationToken cancellationToken,
        IDisposable? keepUntilDone = null)
    {
        ThrowIfClosed();
        cancellationToken.ThrowIfCancellationRequested();
        if (MockTakesTheBlockingForm(waitsForReports))
        {
            try
            {
                TransactionBlocking(blocking);
                return Task.CompletedTask;
            }
            catch (Exception exception)
            {
                return Task.FromException(exception);
            }
            finally
            {
                keepUntilDone?.Dispose();
            }
        }

        TimeSpan timeout = waitsForReports ? ReportWaitTimeout : WaitTimeout;
        string format = CallbackWaitFormat;
        AsyncCompletion<IntPtr> done = new AsyncCompletion<IntPtr>(FreeError);
        Submit(Completing(done.Complete, keepUntilDone), submit);
        return AwaitVoid(done, timeout, format, operation, cancellationToken);
    }

    // A user's group metadata is read by the core until it completes the operation, which may be after the caller
    // stopped waiting, so its values are freed in the completion, which the submit roots until it runs. A path that
    // never submits leaves them to the finalizer.
    private static Action<IntPtr> Completing(Action<IntPtr> complete, IDisposable? keepUntilDone) =>
        keepUntilDone is null
            ? complete
            : error =>
            {
                keepUntilDone.Dispose();
                complete(error);
            };

    private bool MockTakesTheBlockingForm(bool waitsForReports) =>
        IsMock && (_completion.IsDraining || (!waitsForReports && InCallback));

    private void TransactionBlocking(BlockingCall blocking)
    {
        IntPtr outErr = IntPtr.Zero;
        EnterUse();
        try
        {
            blocking(ref outErr);
        }
        finally
        {
            ExitUse();
        }

        KafkaException.ThrowIfFfiFailed(ref outErr);
    }

    /// <summary>
    /// Runs one <c>SendOffsetsToTransaction</c> call with its native arguments: the offsets map and a reference on the
    /// group metadata's handle, both released after the call. A null argument crosses as <c>NULL</c>, which the core
    /// reports with Java's error; with a null group metadata the offsets are not read, as the core reads them only
    /// after it. A consumer's group metadata passes the core's own handle; any other implementation is read first, as
    /// Java's producers read it first, and registered for this call, its values given to the call to free once the
    /// operation has completed. Java's producers read a key only after the checks they make for an empty map (Java's
    /// <c>MockProducer</c> after its state checks and its injected exception), so offsets with a null key cross as an
    /// empty map, for the core to make those checks, and the call's last argument is the error the caller throws once
    /// they have passed. A topic or metadata holding a NUL, which the C string would cut, is answered the same way.
    /// </summary>
    private static T WithTransactionOffsets<T>(
        IReadOnlyDictionary<TopicPartition, OffsetAndMetadata>? offsets,
        IConsumerGroupMetadata? groupMetadata,
        Func<IntPtr, IntPtr, ConsumerGroupMetadataValues?, Exception?, T> call)
    {
        if (groupMetadata is null)
        {
            return call(IntPtr.Zero, IntPtr.Zero, null, null);
        }

        ConsumerGroupMetadataValues? values = null;
        SafeConsumerGroupMetadataHandle metadata;
        if (groupMetadata is ConsumerGroupMetadataImpl consumers)
        {
            metadata = consumers.Handle;
        }
        else
        {
            values = ConsumerGroupMetadataValues.Of(groupMetadata);
            try
            {
                metadata = values.Register();
            }
            catch
            {
                values.Dispose();
                throw;
            }
        }

        NativeCallArguments? arguments = null;
        bool added = false;
        try
        {
            IntPtr map = IntPtr.Zero;
            Exception? deferred = null;
            if (offsets is not null)
            {
                OffsetsSnapshot? snapshot = OffsetsSnapshot.TryOf(offsets);
                deferred = snapshot is null ? OffsetsSnapshot.NullKey()
                    : snapshot.Value.NulMessage is { } message ? OffsetsSnapshot.NulString(message)
                    : null;
                arguments = new NativeCallArguments();
                map = arguments.OffsetMap(deferred is null ? snapshot.GetValueOrDefault() : default);
            }

            metadata.DangerousAddRef(ref added);
            return call(map, metadata.DangerousGetHandle(), values, deferred);
        }
        finally
        {
            if (added)
            {
                metadata.DangerousRelease();
            }

            if (values is not null)
            {
                metadata.Dispose();
            }

            arguments?.Dispose();
        }
    }
}
