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
using System.Globalization;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Config;
using Confluent.Kafka.Internal.Interop;
using Confluent.Kafka.Producer;

namespace Confluent.Kafka.Internal;

/// <summary>
/// The native producer behind every producer class: it owns the producer's handle and its completion thread, counts
/// the calls in flight, and tears down in order: refuse new calls, close, join the completion thread, wait for the
/// calls in flight, then dispose the serializers. The handle is destroyed by the garbage collector once nothing
/// refers to the producer, closed or not: a send whose callback has not fired holds the handle until it fires, and
/// the completion thread holds it while callbacks are queued, so the destroy, which drops them, never runs before.
/// </summary>
internal sealed partial class NativeProducer : IDisposable, IAsyncDisposable
{
    internal const string CompletionThreadName = "confluent-kafka-producer-completion";

    internal const string PumpThreadName = "confluent-kafka-producer-pump";

    private const string RecordNotBuilt = "The producer record could not be built.";

    internal const string ConstructionFailedMessage = "Failed to construct kafka producer";

    private const string MaxBlockMsConfig = "max.block.ms";

    private const long DefaultMaxBlockMs = 60000;

    private const string FlushInCallbackMessage =
        "KafkaProducer.flush() invocation inside a callback is not permitted because it may lead to deadlock.";

    private const string CallbackWaitTimeoutMessage =
        "Timeout expired after {0}ms while awaiting {1} from a send() callback, which blocks the producer thread " +
        "it runs on";

    private const string AsyncCallbackWaitTimeoutMessage =
        "Timeout expired after {0}ms while awaiting {1} from an async send() callback, whose own report it waits for";

    private const string CloseNegativeTimeoutMessage = "The timeout cannot be negative.";

    private const string ClosedMessage = "Cannot perform operation after producer has been closed";

    private const string MockClosedMessage = "MockProducer is already closed.";

    private const string CloseInCallbackMessage =
        "Overriding close timeout {0} ms to 0 ms in order to prevent useless blocking due to self-join. This means " +
        "you have incorrectly invoked close with a non-zero timeout from the producer call-back.";

    private delegate T MockCall<T>(IntPtr mock, ref IntPtr outErr);

    private static readonly NativeMethods.ProducerVoidCallback s_voidCompletion = OnVoidCompletion;

    private static readonly NativeMethods.ProducerListCallback s_listCompletion = OnListCompletion;

    private readonly SafeProducerHandle _handle;

    // The one synchronous delivery callback every send of a producer shares; zero for a mock, whose sends keep their
    // own queued callback.
    private readonly IntPtr _syncCallback;

    // The sync callback's self, a GCHandle over the producer's shelf, freed with the callback after the destroy.
    private readonly IntPtr _syncCallbackSelf;
    private readonly CompletionThread _completion;
    private readonly DeliveryReporter _reporter;
    private readonly long _maxBlockMs;
    private readonly HandleUses _uses = new HandleUses();
    private readonly FutureFailure.PendingCallbacks _failureCallbacks = new FutureFailure.PendingCallbacks();
    private readonly SerdeDisposal? _serdes;
    private readonly object _outstandingGate = new object();
    private Task _serializersDisposed = Task.CompletedTask;
    private int _closed;
    private int _outstanding;
    private Action? _onTornDown;

    private NativeProducer(
        SafeProducerHandle handle,
        string completionThreadName,
        long maxBlockMs,
        SerdeDisposal? serdes)
    {
        _handle = handle;
        _maxBlockMs = maxBlockMs;
        _serdes = serdes;

        // Before the completion thread, which a failure here would leave running.
        DeliveryShelf shelf = new DeliveryShelf();
        if (handle is not SafeMockProducerHandle)
        {
            _syncCallback = DeliveryState.NewSyncCallback(shelf, out _syncCallbackSelf);
        }

        try
        {
            _completion = new CompletionThread(
                completionThreadName, DrainOf(handle, _uses), CompletionThread.CallsInFlightOf(_uses), KeepAliveOf(handle));
        }
        catch
        {
            DeliveryState.DestroySyncCallback(_syncCallback, _syncCallbackSelf);
            throw;
        }

        _reporter = new DeliveryReporter(handle, _completion, shelf);
        handle.ReleaseAfterDestroy(AfterDestroy);
    }

    internal SafeProducerHandle Handle
    {
        get
        {
            ThrowIfClosed();
            return _handle;
        }
    }

    /// <summary>
    /// Creates the producer in Java's order: the binding's and the core's checks of the configuration, bare; then the
    /// part inside Java's constructor <c>try</c>, where <paramref name="serdes"/> builds the serializers that were not
    /// given and the core builds the client.
    /// </summary>
    internal static NativeProducer Create(
        IReadOnlyCollection<KeyValuePair<string, object?>> configs,
        string completionThreadName = CompletionThreadName,
        ConfiguredSerdes? serdes = null)
    {
        IReadOnlyList<KeyValuePair<string, string>> prepared = ClientConfigs.Prepare(configs, ClientKind.Producer);
        IntPtr classPointer;
        SerdeDisposal? disposal;
        using (ConfigMarshal.ValidatedConfig config = ConfigMarshal.Validate(prepared, ClientKind.Producer))
        {
            disposal = serdes?.Build();
            try
            {
                classPointer = config.CreateClient();
            }
            catch (KafkaException failure) when (failure.Message == ConstructionFailedMessage)
            {
                // Java's constructor closes the serializers when a step inside its try fails, which the core reports
                // wrapped.
                disposal?.DisposeOnce();
                throw;
            }
            catch
            {
                // A failure the core reports bare is one Java raises outside that try, which closes nothing: a given
                // serializer stays its owner's, and one built here has no other owner.
                serdes?.DisposeBuilt();
                throw;
            }
        }

        try
        {
            return Started(classPointer, completionThreadName, prepared, disposal);
        }
        catch
        {
            disposal?.DisposeOnce();
            throw;
        }
    }

    /// <summary>
    /// The awaited form of <see cref="Create"/>, for a producer whose serializers' <c>Configure</c> may wait: the
    /// same steps in the same order. The checks of the configuration throw from the call; what follows, from the
    /// first function on, completes or fails the task, and a disposal it makes is awaited.
    /// </summary>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="cancellationToken"/> was cancelled before the core built the client: the serializers built so
    /// far are disposed, and the given ones are not. Once the client exists the token is not read again.
    /// </exception>
    internal static Task<NativeProducer> CreateAwaited(
        IReadOnlyCollection<KeyValuePair<string, object?>> configs,
        string completionThreadName,
        ConfiguredSerdes serdes,
        CancellationToken cancellationToken)
    {
        IReadOnlyList<KeyValuePair<string, string>> prepared = ClientConfigs.Prepare(configs, ClientKind.Producer);
        ConfigMarshal.ValidatedConfig config = ConfigMarshal.Validate(prepared, ClientKind.Producer);
        return CreateAwaited(config, prepared, completionThreadName, serdes, cancellationToken);
    }

    private static async Task<NativeProducer> CreateAwaited(
        ConfigMarshal.ValidatedConfig validated,
        IReadOnlyList<KeyValuePair<string, string>> prepared,
        string completionThreadName,
        ConfiguredSerdes serdes,
        CancellationToken cancellationToken)
    {
        IntPtr classPointer;
        SerdeDisposal disposal;
        using (ConfigMarshal.ValidatedConfig config = validated)
        {
            disposal = await serdes.BuildAwaited(cancellationToken).ConfigureAwait(false);
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                classPointer = config.CreateClient();
            }
            catch (KafkaException failure) when (failure.Message == ConstructionFailedMessage)
            {
                await disposal.DisposeOnceAsync().ConfigureAwait(false);
                throw;
            }
            catch
            {
                // A cancellation, like a failure the core reports bare, is not one of Java's constructor.
                await serdes.DisposeBuiltAwaited().ConfigureAwait(false);
                throw;
            }
        }

        try
        {
            return Started(classPointer, completionThreadName, prepared, disposal);
        }
        catch
        {
            await disposal.DisposeOnceAsync().ConfigureAwait(false);
            throw;
        }
    }

    private static NativeProducer Started(
        IntPtr classPointer,
        string completionThreadName,
        IReadOnlyList<KeyValuePair<string, string>> prepared,
        SerdeDisposal? disposal)
    {
        IntPtr outErr = IntPtr.Zero;
        IntPtr view = NativeMethods.KafkaProducerAsProducer(classPointer, ref outErr);
        if (outErr != IntPtr.Zero)
        {
            IntPtr destroyErr = IntPtr.Zero;
            NativeMethods.KafkaProducerDestroy(classPointer, ref destroyErr);
            FreeError(ref destroyErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
        }

        NativeProducer producer =
            Start(new SafeKafkaProducerHandle(view, classPointer), completionThreadName, MaxBlockMsOf(prepared), disposal);
        PreviewWarning.Log();
        return producer;
    }

    internal static NativeProducer CreateMock(
        bool autoComplete = true,
        string completionThreadName = CompletionThreadName)
    {
        IntPtr outErr = IntPtr.Zero;
        IntPtr classPointer = NativeMethods.MockProducerWithAutoComplete(autoComplete ? (sbyte)1 : (sbyte)0, ref outErr);
        KafkaException.ThrowIfFfiFailed(ref outErr);
        IntPtr view = NativeMethods.MockProducerAsProducer(classPointer, ref outErr);
        if (outErr != IntPtr.Zero)
        {
            IntPtr destroyErr = IntPtr.Zero;
            NativeMethods.MockProducerDestroy(classPointer, ref destroyErr);
            FreeError(ref destroyErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
        }

        return Start(
            new SafeMockProducerHandle(view, classPointer), completionThreadName, DefaultMaxBlockMs, serdes: null);
    }

    // The async callbacks of serializer failures, which run in managed code only, that Flush and Close wait for.
    internal FutureFailure.PendingCallbacks FailureCallbacks => _failureCallbacks;

    internal Task FlushWithCallback(CancellationToken cancellationToken = default) =>
        _failureCallbacks.After(
            ThenTheChain(FlushNativeWithCallback(cancellationToken), "flush", cancellationToken), cancellationToken);

    private Task FlushNativeWithCallback(CancellationToken cancellationToken)
    {
        ThrowIfClosed();
        cancellationToken.ThrowIfCancellationRequested();
        if (IsMock)
        {
            if (_completion.IsDraining)
            {
                return FlushBlockingAsTask();
            }

            if (InCallback)
            {
                return CompletePendingAsTask();
            }
        }
        else if (InCallback)
        {
            return Task.FromException(FlushInCallback());
        }

        TimeSpan timeout = ReportWaitTimeout;
        string format = CallbackWaitFormat;
        AsyncCompletion<IntPtr> done = new AsyncCompletion<IntPtr>(FreeError);
        Submit(
            new Action<IntPtr>(done.Complete),
            opaque => NativeMethods.ProducerFlushCb(_handle, IntPtr.Zero, s_voidCompletion, opaque));
        return AwaitVoid(done, timeout, format, "flush", cancellationToken);
    }

    internal Task<IReadOnlyList<PartitionInfo>> PartitionsForWithCallback(
        string topic,
        CancellationToken cancellationToken = default)
    {
        if (topic is null)
        {
            throw new ArgumentNullException(nameof(topic));
        }

        ThrowIfClosed();
        ValidatePartitionsForTopic(topic);
        cancellationToken.ThrowIfCancellationRequested();
        if (IsMock && _completion.IsCurrentThread)
        {
            return PartitionsForBlockingAsTask(topic);
        }

        TimeSpan timeout = WaitTimeout;
        string format = CallbackWaitFormat;
        AsyncCompletion<(IntPtr Value, IntPtr Error)> done =
            new AsyncCompletion<(IntPtr Value, IntPtr Error)>(FreeListPayload);
        using (Utf8Marshal.PinnedUtf8String topicPin = Utf8Marshal.Pin(topic))
        {
            IntPtr topicPointer = topicPin.Pointer;
            Submit(
                new Action<IntPtr, IntPtr>((value, error) => done.Complete((value, error))),
                opaque => NativeMethods.ProducerPartitionsForCb(_handle, topicPointer, IntPtr.Zero, s_listCompletion, opaque));
        }

        return AwaitPartitions(done, timeout, format, topic, cancellationToken);
    }

    internal ValueTask<AsyncKafkaFuture<RecordMetadata>> SendViaPump(
        SerializedProducerRecord record,
        ICallback? callback,
        CancellationToken cancellationToken = default,
        IAsyncCallback? asyncCallback = null)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnterUse();
        try
        {
            AsyncDeliveryState state = new AsyncDeliveryState(
                _reporter, callback, asyncCallback, record.Topic, record.Partition ?? -1, cancellationToken);
            HoldOrKeep(state);
            if (asyncCallback is not null)
            {
                // Before the send, so before its record can complete.
                _reporter.AsyncCallbackSent();
            }

            IntPtr outErr = IntPtr.Zero;
            if (!state.Send(_handle, in record, _syncCallback, ref outErr))
            {
                KafkaException.ThrowIfFfiFailed(ref outErr);
                throw new InvalidOperationException(RecordNotBuilt);
            }

            return state.FirstStage();
        }
        finally
        {
            ExitUse();
        }
    }

    internal KafkaFuture<RecordMetadata> Send(SerializedProducerRecord record, ICallback? callback)
    {
        EnterUse();
        try
        {
            KafkaFutureImpl<RecordMetadata> delivery = KafkaFutureImpl<RecordMetadata>.ForSend();
            DeliveryState state = new DeliveryState(_reporter, delivery, callback, record.Topic, record.Partition ?? -1);
            HoldOrKeep(state);
            IntPtr outErr = IntPtr.Zero;
            IntPtr future;
            bool sent;
            try
            {
                future = ProducerSendMarshal.Send(_handle, in record, state, _syncCallback, ref outErr, out sent);
            }
            catch
            {
                state.Release();
                throw;
            }

            DeliveryState.DestroyFuture(future);
            if (!sent)
            {
                state.Release();
                KafkaException.ThrowIfFfiFailed(ref outErr);
                throw new InvalidOperationException(RecordNotBuilt);
            }

            if (outErr != IntPtr.Zero)
            {
                Exception failure = KafkaException.FromFfiError(outErr, owned: true)!;
                outErr = IntPtr.Zero;
                state.KeepAfterFailure(failure);
                throw failure;
            }

            return delivery;
        }
        finally
        {
            ExitUse();
        }
    }

    // The core's mock drops a send it never completes (Clear, destroy) without its callback, so the state is kept
    // until the destroy has returned, without holding the mock: Java's mock with a send never completed is collected
    // with it. A producer's send holds the producer until its callback fired, which the destroy would drop.
    private void HoldOrKeep(DeliveryState state)
    {
        if (IsMock)
        {
            state.KeepUntilDestroy();
        }
        else
        {
            state.HoldProducer(_handle);
        }
    }

    internal void Flush()
    {
        ThrowIfClosed();
        if (IsMock)
        {
            if (_completion.IsDraining)
            {
                FlushBlocking();
                return;
            }

            if (InCallback)
            {
                CompletePending();
                return;
            }
        }
        else if (InCallback)
        {
            throw FlushInCallback();
        }

        TimeSpan timeout = ReportWaitTimeout;
        string format = CallbackWaitFormat;
        Completion<IntPtr> done = new Completion<IntPtr>(FreeError);
        IntPtr error = WaitQueued(
            done,
            new Action<IntPtr>(done.Complete),
            opaque => NativeMethods.ProducerFlushCb(_handle, IntPtr.Zero, s_voidCompletion, opaque),
            "flush",
            waitsForReports: true);
        KafkaException.ThrowIfFfiFailed(ref error);
        WaitForTheChain(timeout, format, "flush");
    }

    internal IReadOnlyList<PartitionInfo> PartitionsFor(string topic)
    {
        if (topic is null)
        {
            throw new ArgumentNullException(nameof(topic));
        }

        ThrowIfClosed();
        ValidatePartitionsForTopic(topic);
        if (IsMock && _completion.IsCurrentThread)
        {
            return PartitionsForBlocking(topic);
        }

        Completion<(IntPtr Value, IntPtr Error)> done = new Completion<(IntPtr Value, IntPtr Error)>(FreeListPayload);
        (IntPtr Value, IntPtr Error) payload;
        using (Utf8Marshal.PinnedUtf8String topicPin = Utf8Marshal.Pin(topic))
        {
            IntPtr topicPointer = topicPin.Pointer;
            payload = WaitQueued(
                done,
                new Action<IntPtr, IntPtr>((value, error) => done.Complete((value, error))),
                opaque => NativeMethods.ProducerPartitionsForCb(_handle, topicPointer, IntPtr.Zero, s_listCompletion, opaque),
                MetadataOf(topic));
        }

        return PartitionsOf(payload);
    }

    // The mocks answer a NUL topic as Java's MockProducer does: no mock constructor takes a cluster, so the topic the
    // C ABI cuts at the NUL finds no partitions, and an injected exception still comes first.
    private void ValidatePartitionsForTopic(string topic)
    {
        if (!IsMock)
        {
            NativeStrings.Validate(topic, NativeStrings.InvalidTopicMessage, nameof(topic));
        }
    }

    internal IReadOnlyDictionary<MetricName, IMetric> Metrics()
    {
        IntPtr outErr = IntPtr.Zero;
        IntPtr view;
        EnterUse();
        try
        {
            view = NativeMethods.ProducerMetrics(_handle, ref outErr);
        }
        finally
        {
            ExitUse();
        }

        KafkaException.ThrowIfFfiFailed(ref outErr);
        return view == IntPtr.Zero
            ? new Dictionary<MetricName, IMetric>()
            : MetricsViewMarshal.CopyOutAndDestroy(view);
    }

    internal bool MockCompleteNext() =>
        CallMock((IntPtr mock, ref IntPtr outErr) => NativeMethods.MockProducerCompleteNext(mock, ref outErr)) != 0;

    // A null exception completes the send successfully, as Java's errorNext(null), which completeNext() calls.
    internal bool MockErrorNext(Exception? exception)
    {
        if (exception is null)
        {
            return MockCompleteNext();
        }

        return CallMock((IntPtr mock, ref IntPtr outErr) =>
            NativeMethods.MockProducerErrorNext(mock, ManagedExceptionCarrier.ToError(exception), ref outErr)) != 0;
    }

    internal int MockHistoryCount()
    {
        IntPtr history = CallMock((IntPtr mock, ref IntPtr outErr) => NativeMethods.MockProducerHistory(mock, ref outErr));
        IntPtr sizeErr = IntPtr.Zero;
        int count;
        try
        {
            count = history == IntPtr.Zero ? 0 : NativeMethods.ListSize(history, ref sizeErr);
        }
        finally
        {
            FreeList(history);
        }

        KafkaException.ThrowIfFfiFailed(ref sizeErr);
        return count;
    }

    internal void MockClear() =>
        CallMock((IntPtr mock, ref IntPtr outErr) =>
        {
            NativeMethods.MockProducerClear(mock, ref outErr);
            return 0;
        });

    // Close tears the native mock down, so once closed the answer is the managed state's, as Java's closed() still is.
    internal bool MockClosed()
    {
        if (Volatile.Read(ref _closed) != 0)
        {
            return true;
        }

        try
        {
            return CallMock((IntPtr mock, ref IntPtr outErr) => NativeMethods.MockProducerClosed(mock, ref outErr)) != 0;
        }
        catch (IllegalStateException) when (Volatile.Read(ref _closed) != 0)
        {
            return true;
        }
    }

    internal bool MockFlushed() =>
        CallMock((IntPtr mock, ref IntPtr outErr) => NativeMethods.MockProducerFlushed(mock, ref outErr)) != 0;

    internal Task CloseWithCallback(CancellationToken cancellationToken = default) =>
        CloseWithCallbackWithin(null, cancellationToken);

    internal Task CloseWithCallback(TimeSpan timeout, CancellationToken cancellationToken = default) =>
        CloseWithCallbackWithin(CloseTimeoutMs(timeout), cancellationToken);

    internal void Close() => CloseWithin(null);

    internal void Close(TimeSpan timeout) => CloseWithin(CloseTimeoutMs(timeout));

    public void Dispose()
    {
        FlushOpenMock();
        if (!TryBeginClose())
        {
            return;
        }

        if (InCallback)
        {
            CloseFromCallback(null);
            return;
        }

        if (InsideOwnSend)
        {
            try
            {
                CloseInsideOwnSend(null);
            }
            catch (Exception)
            {
                // Dispose does not throw; Close reports the same error.
            }

            return;
        }

        try
        {
            CloseAndTearDown(null);
        }
        catch (Exception)
        {
            // Dispose does not throw; Close reports the same error.
        }

        _failureCallbacks.Wait();
        WaitForTheSerializers();
    }

    public async ValueTask DisposeAsync()
    {
        await FlushOpenMockAsync().ConfigureAwait(false);
        if (!TryBeginClose())
        {
            return;
        }

        if (InCallback)
        {
            CloseFromCallback(null);
            return;
        }

        if (InsideOwnSend)
        {
            try
            {
                await CloseInsideOwnSendAsync(null).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // DisposeAsync does not throw; Close reports the same error.
            }

            return;
        }

        try
        {
            await CloseAndTearDownAsync(null).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // DisposeAsync does not throw; Close reports the same error.
        }

        await _failureCallbacks.Snapshot().ConfigureAwait(false);
        await TheSerializersDisposed().ConfigureAwait(false);
    }

    // A mock completes its pending sends before it closes, as Python's mock does on exit.
    private void FlushOpenMock()
    {
        if (!IsMock || Volatile.Read(ref _closed) != 0)
        {
            return;
        }

        try
        {
            Flush();
        }
        catch (Exception)
        {
            // Dispose does not throw; Flush reports the same error.
        }
    }

    private async Task FlushOpenMockAsync()
    {
        if (!IsMock || Volatile.Read(ref _closed) != 0)
        {
            return;
        }

        try
        {
            await FlushWithCallback().ConfigureAwait(false);
        }
        catch (Exception)
        {
            // DisposeAsync does not throw; Flush reports the same error.
        }
    }

    internal void ThrowIfClosed()
    {
        if (Volatile.Read(ref _closed) != 0)
        {
            throw new IllegalStateException(IsMock ? MockClosedMessage : ClosedMessage);
        }
    }

    private static long MaxBlockMsOf(IReadOnlyList<KeyValuePair<string, string>> configs) =>
        long.TryParse(
            ConfigMarshal.TextOf(configs, MaxBlockMsConfig),
            NumberStyles.Integer,
            CultureInfo.InvariantCulture,
            out long maxBlockMs)
            ? maxBlockMs
            : DefaultMaxBlockMs;

    private static NativeProducer Start(
        SafeProducerHandle handle,
        string completionThreadName,
        long maxBlockMs,
        SerdeDisposal? serdes)
    {
        NativeProducer producer = new NativeProducer(handle, completionThreadName, maxBlockMs, serdes);
        try
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.ProducerSetCallbacksNotify(
                handle, CompletionThread.NotifyHook, producer._completion.NotifyOpaque, ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
        }
        catch
        {
            Interlocked.Exchange(ref producer._closed, 1);
            producer.TearDown();
            throw;
        }

        return producer;
    }

    // The drain holds the handle weakly so that a producer nothing refers to is collected, and destroyed. It is a use
    // of the handle that a close does not refuse, since the close's own completion needs it.
    private static Func<int> DrainOf(SafeProducerHandle handle, HandleUses uses)
    {
        WeakReference<SafeProducerHandle> weak = new WeakReference<SafeProducerHandle>(handle);
        return () =>
        {
            if (!weak.TryGetTarget(out SafeProducerHandle? target))
            {
                return 0;
            }

            uses.Enter();

            try
            {
                return ExecuteCallbacks(target);
            }
            finally
            {
                if (uses.Exit())
                {
                    uses.Wake();
                }
            }
        };
    }

    // The handle while it is alive, which the completion thread holds while callbacks are queued.
    private static Func<object?> KeepAliveOf(SafeProducerHandle handle)
    {
        WeakReference<SafeProducerHandle> weak = new WeakReference<SafeProducerHandle>(handle);
        return () => weak.TryGetTarget(out SafeProducerHandle? target) ? target : null;
    }

    private static int ExecuteCallbacks(SafeProducerHandle handle)
    {
        IntPtr outErr = IntPtr.Zero;
        int ran = NativeMethods.ProducerExecuteCallbacks(handle, ref outErr);
        KafkaException.ThrowIfFfiFailed(ref outErr);
        return ran;
    }

    private static void FreeError(IntPtr error)
    {
        if (error != IntPtr.Zero)
        {
            NativeMethods.ErrorDestroy(error);
        }
    }

    private static void FreeError(ref IntPtr error)
    {
        FreeError(error);
        error = IntPtr.Zero;
    }

    private static void FreeList(IntPtr list)
    {
        if (list != IntPtr.Zero)
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.ListDestroy(list, ref outErr);
            FreeError(outErr);
        }
    }

    private static void FreeListPayload((IntPtr Value, IntPtr Error) payload)
    {
        FreeList(payload.Value);
        FreeError(payload.Error);
    }

    private static IReadOnlyList<PartitionInfo> PartitionsOf((IntPtr Value, IntPtr Error) payload)
    {
        IntPtr error = payload.Error;
        if (error != IntPtr.Zero)
        {
            FreeList(payload.Value);
            KafkaException.ThrowIfFfiFailed(ref error);
        }

        return payload.Value == IntPtr.Zero
            ? Array.Empty<PartitionInfo>()
            : PartitionInfoListMarshal.CopyOutAndDestroy(payload.Value);
    }

    private static string MetadataOf(string topic) => "the metadata of topic " + topic;

    private static Exception FlushInCallback()
    {
        try
        {
            Trace.TraceError(FlushInCallbackMessage);
        }
        catch (Exception)
        {
            // A throwing TraceListener must not replace the refusal.
        }

        using Utf8Marshal.PinnedUtf8String message = Utf8Marshal.Pin(FlushInCallbackMessage);
        IntPtr outErr = IntPtr.Zero;
        IntPtr error = NativeMethods.ErrorKafkaMessage(message.Pointer, ref outErr);
        return CoreError(error, ref outErr);
    }

    private static Exception CoreError(IntPtr error, ref IntPtr outErr)
    {
        KafkaException.ThrowIfFfiFailed(ref outErr);
        return KafkaException.FromFfiError(error, owned: true)!;
    }

    private static void OnVoidCompletion(IntPtr error, IntPtr opaque)
    {
        try
        {
            GCHandle gcHandle = GCHandle.FromIntPtr(opaque);
            Action<IntPtr> completion = (Action<IntPtr>)gcHandle.Target!;
            gcHandle.Free();
            completion(error);
        }
        catch (Exception)
        {
            // Never unwind into native.
        }
    }

    private static void OnListCompletion(IntPtr value, IntPtr error, IntPtr opaque)
    {
        try
        {
            GCHandle gcHandle = GCHandle.FromIntPtr(opaque);
            Action<IntPtr, IntPtr> completion = (Action<IntPtr, IntPtr>)gcHandle.Target!;
            gcHandle.Free();
            completion(value, error);
        }
        catch (Exception)
        {
            // Never unwind into native.
        }
    }

    // Counts the completion until it ran: the teardown waits for every one submitted, since the producer's _destroy
    // drops a completion still queued instead of running it.
    private void SubmitOwned(Delegate completion, Action<IntPtr> submit)
    {
        Delegate counted = completion switch
        {
            Action<IntPtr> one => new Action<IntPtr>(error =>
            {
                try
                {
                    one(error);
                }
                finally
                {
                    CompletionRan();
                }
            }),
            Action<IntPtr, IntPtr> two => new Action<IntPtr, IntPtr>((value, error) =>
            {
                try
                {
                    two(value, error);
                }
                finally
                {
                    CompletionRan();
                }
            }),
            _ => throw new ArgumentException("Unsupported completion type", nameof(completion)),
        };
        lock (_outstandingGate)
        {
            _outstanding++;
        }

        GCHandle gcHandle = GCHandle.Alloc(counted);
        try
        {
            submit(GCHandle.ToIntPtr(gcHandle));
        }
        catch
        {
            gcHandle.Free();
            CompletionRan();
            throw;
        }
    }

    private void CompletionRan()
    {
        lock (_outstandingGate)
        {
            if (--_outstanding == 0)
            {
                Monitor.PulseAll(_outstandingGate);
            }
        }
    }

    private void WaitForTheCompletions()
    {
        lock (_outstandingGate)
        {
            while (_outstanding > 0)
            {
                Monitor.Wait(_outstandingGate);
            }
        }
    }

    private static void TraceCloseOverride(long timeoutMs)
    {
        if (timeoutMs <= 0)
        {
            return;
        }

        try
        {
            Trace.TraceWarning(string.Format(CultureInfo.InvariantCulture, CloseInCallbackMessage, timeoutMs));
        }
        catch (Exception)
        {
            // A throwing TraceListener must not stop the close.
        }
    }

    private long CloseTimeoutMs(TimeSpan timeout)
    {
        if (timeout < TimeSpan.Zero && !IsMock)
        {
            throw new IllegalArgumentException(CloseNegativeTimeoutMessage);
        }

        return (long)timeout.TotalMilliseconds;
    }

    private bool IsMock => _handle is SafeMockProducerHandle;

    // On a thread that a callback of this producer blocks while it runs: the completion thread, or the core's thread
    // running a synchronous callback.
    private bool OnCallbackThread => _completion.IsCurrentThread || DeliveryState.InSyncCallbackOf(_reporter);

    private bool InCallback => OnCallbackThread || _reporter.InAsyncCallback;

    private bool InsideOwnSend => DeliveryState.SendingFor(_reporter);

    private TimeSpan WaitTimeout => OnCallbackThread ? MaxBlock : Timeout.InfiniteTimeSpan;

    // A wait that also waits for the reports cannot end inside an async callback, which reports only once it ends.
    private TimeSpan ReportWaitTimeout =>
        OnCallbackThread || _reporter.InAsyncCallback ? MaxBlock : Timeout.InfiniteTimeSpan;

    private TimeSpan MaxBlock => TimeSpan.FromMilliseconds(Math.Min(_maxBlockMs, int.MaxValue));

    private string CallbackWaitFormat => OnCallbackThread ? CallbackWaitTimeoutMessage : AsyncCallbackWaitTimeoutMessage;

    private Exception CallbackWaitTimeout(string format, string operation)
    {
        using Utf8Marshal.PinnedUtf8String message = Utf8Marshal.Pin(
            string.Format(CultureInfo.InvariantCulture, format, _maxBlockMs, operation));
        IntPtr outErr = IntPtr.Zero;
        IntPtr error = NativeMethods.ErrorTimeout(message.Pointer, ref outErr);
        return CoreError(error, ref outErr);
    }

    // One use spans the submit only: the teardown's last drain runs a completion still pending, so a use never waits
    // for one.
    private void Submit(Delegate completion, Action<IntPtr> submit)
    {
        EnterUse();
        try
        {
            SubmitOwned(completion, submit);
        }
        finally
        {
            ExitUse();
        }
    }

    private T WaitQueued<T>(
        Completion<T> done,
        Delegate completion,
        Action<IntPtr> submit,
        string operation,
        bool waitsForReports = false)
    {
        TimeSpan timeout = waitsForReports ? ReportWaitTimeout : WaitTimeout;
        string format = CallbackWaitFormat;
        Submit(completion, submit);
        if (!done.Wait(timeout, out T payload))
        {
            throw CallbackWaitTimeout(format, operation);
        }

        return payload;
    }

    private async Task<T> AwaitQueued<T>(
        AsyncCompletion<T> done,
        TimeSpan timeout,
        string format,
        string operation,
        CancellationToken cancellationToken)
    {
        if (!await done.Wait(timeout, cancellationToken).ConfigureAwait(false))
        {
            throw CallbackWaitTimeout(format, operation);
        }

        return done.Payload;
    }

    // The completions the chain still runs (behind an async callback) belong to the records a flush, a commit or an
    // abort covers, which the core counts as done once their synchronous callback returned: the operation waits for
    // them after it succeeded, bounded as its own wait is.
    private void WaitForTheChain(TimeSpan timeout, string format, string operation)
    {
        Task chain = _reporter.WhenHandedFinished();
        if (!chain.IsCompleted && !chain.Wait(timeout))
        {
            throw CallbackWaitTimeout(format, operation);
        }
    }

    private Task ThenTheChain(Task coreOperation, string operation, CancellationToken cancellationToken) =>
        ThenTheChain(coreOperation, ReportWaitTimeout, CallbackWaitFormat, operation, cancellationToken);

    private async Task ThenTheChain(
        Task coreOperation,
        TimeSpan timeout,
        string format,
        string operation,
        CancellationToken cancellationToken)
    {
        await coreOperation.ConfigureAwait(false);
        Task chain = _reporter.WhenHandedFinished();
        if (chain.IsCompleted)
        {
            return;
        }

        if (timeout != Timeout.InfiniteTimeSpan || cancellationToken.CanBeCanceled)
        {
            using CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            Task first = await Task.WhenAny(chain, Task.Delay(timeout, stop.Token)).ConfigureAwait(false);
            stop.Cancel();
            if (first != chain)
            {
                cancellationToken.ThrowIfCancellationRequested();
                throw CallbackWaitTimeout(format, operation);
            }
        }

        await chain.ConfigureAwait(false);
    }

    private async Task AwaitVoid(
        AsyncCompletion<IntPtr> done,
        TimeSpan timeout,
        string format,
        string operation,
        CancellationToken cancellationToken)
    {
        IntPtr error = await AwaitQueued(done, timeout, format, operation, cancellationToken).ConfigureAwait(false);
        KafkaException.ThrowIfFfiFailed(ref error);
    }

    private async Task<IReadOnlyList<PartitionInfo>> AwaitPartitions(
        AsyncCompletion<(IntPtr Value, IntPtr Error)> done,
        TimeSpan timeout,
        string format,
        string topic,
        CancellationToken cancellationToken) =>
        PartitionsOf(
            await AwaitQueued(done, timeout, format, MetadataOf(topic), cancellationToken).ConfigureAwait(false));

    private void FlushBlocking()
    {
        IntPtr outErr = IntPtr.Zero;
        EnterUse();
        try
        {
            NativeMethods.ProducerFlush(_handle, IntPtr.Zero, ref outErr);
        }
        finally
        {
            ExitUse();
        }

        KafkaException.ThrowIfFfiFailed(ref outErr);
    }

    private Task FlushBlockingAsTask()
    {
        try
        {
            FlushBlocking();
            return Task.CompletedTask;
        }
        catch (Exception exception)
        {
            return Task.FromException(exception);
        }
    }

    // From a mock callback the core cannot see, Java's mock flush body: complete every pending send and return without
    // waiting for the reports, which the core queues to run after the calling callback returns.
    private void CompletePending()
    {
        Exception? flushError = Volatile.Read(ref _mockFlushError);
        if (flushError is not null)
        {
            throw flushError;
        }

        while (MockCompleteNext())
        {
        }
    }

    private Task CompletePendingAsTask()
    {
        try
        {
            CompletePending();
            return Task.CompletedTask;
        }
        catch (Exception exception)
        {
            return Task.FromException(exception);
        }
    }

    private IReadOnlyList<PartitionInfo> PartitionsForBlocking(string topic)
    {
        IntPtr outErr = IntPtr.Zero;
        IntPtr list;
        EnterUse();
        try
        {
            using Utf8Marshal.PinnedUtf8String topicPin = Utf8Marshal.Pin(topic);
            list = NativeMethods.ProducerPartitionsFor(_handle, topicPin.Pointer, IntPtr.Zero, ref outErr);
        }
        finally
        {
            ExitUse();
        }

        return PartitionsOf((list, outErr));
    }

    private Task<IReadOnlyList<PartitionInfo>> PartitionsForBlockingAsTask(string topic)
    {
        try
        {
            return Task.FromResult(PartitionsForBlocking(topic));
        }
        catch (Exception exception)
        {
            return Task.FromException<IReadOnlyList<PartitionInfo>>(exception);
        }
    }

    private T CallMock<T>(MockCall<T> call)
    {
        IntPtr outErr = IntPtr.Zero;
        T result;
        bool added = false;
        EnterUse();
        try
        {
            result = call(_handle.DangerousAddRefClass(ref added), ref outErr);
        }
        finally
        {
            if (added)
            {
                _handle.DangerousRelease();
            }

            ExitUse();
        }

        KafkaException.ThrowIfFfiFailed(ref outErr);
        return result;
    }

    private Task CloseWithCallbackWithin(long? timeoutMs, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (Volatile.Read(ref _mockCloseError) is Exception closeError)
        {
            return Task.FromException(closeError);
        }

        if (!TryBeginClose())
        {
            return Task.CompletedTask;
        }

        if (InCallback)
        {
            CloseFromCallback(timeoutMs);
            return Task.CompletedTask;
        }

        if (InsideOwnSend)
        {
            return CloseInsideOwnSendAsync(timeoutMs);
        }

        return ThenTheSerializersAsync(_failureCallbacks.After(CloseAndTearDownAsync(timeoutMs), CancellationToken.None));
    }

    private void CloseWithin(long? timeoutMs)
    {
        if (Volatile.Read(ref _mockCloseError) is Exception closeError)
        {
            throw closeError;
        }

        if (!TryBeginClose())
        {
            return;
        }

        if (InCallback)
        {
            CloseFromCallback(timeoutMs);
            return;
        }

        if (InsideOwnSend)
        {
            CloseInsideOwnSend(timeoutMs);
            return;
        }

        try
        {
            CloseAndTearDown(timeoutMs);
        }
        finally
        {
            _failureCallbacks.Wait();
            WaitForTheSerializers();
        }
    }

    private void SubmitClose(long? timeoutMs, Action<IntPtr> onClosed) =>
        SubmitOwned(
            onClosed,
            opaque =>
            {
                if (timeoutMs is long ms)
                {
                    NativeMethods.ProducerCloseWithTimeoutCb(_handle, ms, IntPtr.Zero, s_voidCompletion, opaque);
                }
                else
                {
                    NativeMethods.ProducerCloseCb(_handle, IntPtr.Zero, s_voidCompletion, opaque);
                }
            });

    private void CloseFromCallback(long? timeoutMs)
    {
        if (!IsMock)
        {
            TraceCloseOverride(timeoutMs ?? long.MaxValue);
        }

        // An async callback's synchronous part runs inside the drain, where the close would not wait for its report.
        if (_reporter.InAsyncCallback && _completion.IsCurrentThread)
        {
            _completion.Post(SubmitCloseFromCallback);
            return;
        }

        SubmitCloseFromCallback();
    }

    // The close(0) from the callback does not join the I/O task, as Java's does not: once it completed, an ordinary
    // close, submitted outside a drain, joins it, the callbacks of the records it aborts running meanwhile where
    // the core completes them, a mock's queued ones on this thread (the producer's _destroy runs no callback); the
    // teardown follows its completion and the delivery chain.
    private void SubmitCloseFromCallback() =>
        SubmitOwned(
            new Action<IntPtr>(error =>
            {
                FreeError(error);
                _completion.Post(SubmitJoiningClose);
            }),
            opaque => NativeMethods.ProducerCloseWithTimeoutCb(_handle, 0, IntPtr.Zero, s_voidCompletion, opaque));

    private void SubmitJoiningClose() =>
        SubmitOwned(
            new Action<IntPtr>(error =>
            {
                FreeError(error);
                TearDownAfterTheChain();
            }),
            opaque => NativeMethods.ProducerCloseCb(_handle, IntPtr.Zero, s_voidCompletion, opaque));

    // The teardown stops the completion thread, where the chain runs: requested once the chain finished, never by
    // blocking that thread, since a close from an async callback is in the chain itself.
    private void TearDownAfterTheChain() =>
        _reporter.WhenHandedFinished().ContinueWith(
            _ => _completion.RequestTeardown(TearDown),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    // From a callback that runs inside this thread's own send (a record refused there), which is not one on the
    // producer's thread: the core closes as Java's close() does there, but the teardown, which waits until no call is
    // in flight, is left to the completion thread, whose last loop runs it once that send returned.
    private void CloseInsideOwnSend(long? timeoutMs)
    {
        Completion<IntPtr> closed = new Completion<IntPtr>(FreeError);
        IntPtr error = IntPtr.Zero;
        try
        {
            SubmitClose(timeoutMs, closed.Complete);
            _ = closed.Wait(Timeout.InfiniteTimeSpan, out error);
        }
        finally
        {
            TearDownAfterTheChain();
        }

        KafkaException.ThrowIfFfiFailed(ref error);
    }

    private async Task CloseInsideOwnSendAsync(long? timeoutMs)
    {
        TaskCompletionSource<IntPtr> closed =
            new TaskCompletionSource<IntPtr>(TaskCreationOptions.RunContinuationsAsynchronously);
        IntPtr error = IntPtr.Zero;
        try
        {
            SubmitClose(timeoutMs, e => closed.SetResult(e));
            error = await closed.Task.ConfigureAwait(false);
        }
        finally
        {
            TearDownAfterTheChain();
        }

        KafkaException.ThrowIfFfiFailed(ref error);
    }

    private void CloseAndTearDown(long? timeoutMs)
    {
        Completion<IntPtr> closed = new Completion<IntPtr>(FreeError);
        IntPtr error = IntPtr.Zero;
        try
        {
            SubmitClose(timeoutMs, closed.Complete);
            _ = closed.Wait(Timeout.InfiniteTimeSpan, out error);

            // The chain runs on the completion thread, which the teardown stops.
            _reporter.WhenHandedFinished().Wait();
        }
        finally
        {
            TearDownKeeping(ref error);
        }

        KafkaException.ThrowIfFfiFailed(ref error);
    }

    private async Task CloseAndTearDownAsync(long? timeoutMs)
    {
        TaskCompletionSource<IntPtr> closed =
            new TaskCompletionSource<IntPtr>(TaskCreationOptions.RunContinuationsAsynchronously);
        IntPtr error = IntPtr.Zero;
        try
        {
            SubmitClose(timeoutMs, e => closed.SetResult(e));
            error = await closed.Task.ConfigureAwait(false);
            await _reporter.WhenHandedFinished().ConfigureAwait(false);
        }
        finally
        {
            TearDownKeeping(ref error);
        }

        KafkaException.ThrowIfFfiFailed(ref error);
    }

    private void TearDownKeeping(ref IntPtr closeError)
    {
        try
        {
            TearDown();
        }
        catch
        {
            FreeError(ref closeError);
            throw;
        }
    }

    private void TearDown()
    {
        // The completions submitted so far run on the completion thread before it ends: the producer's _destroy runs
        // none. Not from that thread, which runs them. The calls still in flight end first, so a callback one of them
        // queues (a mock completes its record inside the send) is run by the completion thread's last drain, which
        // also waits for a call in flight on another thread. The close's completion is queued after the reports of
        // the records it covers, so their callbacks have run.
        if (!_completion.IsCurrentThread)
        {
            WaitForTheCompletions();
            _uses.WaitForNone();
        }

        _completion.Dispose();
        _uses.WaitForNone();
        // The close completed and its callbacks ran: none can fire any more, so the failed sends kept for an owed
        // callback let go of the producer.
        _reporter.LetGoOfProducers();
        _onTornDown?.Invoke();
        Volatile.Write(ref _serializersDisposed, DisposeTheSerializersAfter(_failureCallbacks.All()));
    }

    // Runs on the thread that tears the producer down, once its completion thread has stopped and no call is in
    // flight, before the serializers are disposed: as the consumer's, for the tests that check where and when the
    // teardown ran.
    internal void OnTornDown(Action action) => _onTornDown = action;

    // Runs on the thread that destroyed the collected producer, the finalizer thread or the helper thread of a
    // refused destroy: it waits for nothing. A producer never closed has its completion thread still waiting, told
    // here to end; its serializers are not disposed, as Java's collected producer never closes them.
    private void AfterDestroy()
    {
        _completion.Stop();
        _completion.ReleaseNotifyOpaque();
        _reporter.BeginDestroy();
        _reporter.ReleaseKept();
        DeliveryState.DestroySyncCallback(_syncCallback, _syncCallbackSelf);
    }

    // The serializers the producer was given are disposed once the producer is closed, on the thread that closed,
    // unless an async callback of a serializer failure, which may still use them, is running, the one that closed the
    // producer included: then once the last of those ends, as Python closes its serializers after its callbacks. A close
    // returns only once they are disposed, except one from inside such a callback, which would wait for itself. A
    // send still running on another thread when the close starts is not waited for, as in Java and Python. An
    // asynchronous serializer's DisposeAsync is started here and not waited for on this thread: the close awaits the
    // returned task, and a synchronous Dispose blocks on it.
    private Task DisposeTheSerializersAfter(Task failureCallbacks)
    {
        if (_serdes is not { } serdes)
        {
            return Task.CompletedTask;
        }

        if (failureCallbacks.IsCompleted)
        {
            ValueTask disposed = serdes.DisposeOnceAsync();
            return disposed.IsCompletedSuccessfully ? Task.CompletedTask : disposed.AsTask();
        }

        return failureCallbacks.ContinueWith(
            _ => serdes.DisposeOnceAsync().AsTask(),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default).Unwrap();
    }

    private void WaitForTheSerializers() => TheSerializersDisposed().GetAwaiter().GetResult();

    private Task TheSerializersDisposed() =>
        _failureCallbacks.Inside ? Task.CompletedTask : Volatile.Read(ref _serializersDisposed);

    private async Task ThenTheSerializersAsync(Task closing)
    {
        try
        {
            await closing.ConfigureAwait(false);
        }
        finally
        {
            await TheSerializersDisposed().ConfigureAwait(false);
        }
    }

    private void EnterUse()
    {
        _uses.Enter();
        if (Volatile.Read(ref _closed) != 0)
        {
            ExitUse();
            throw new IllegalStateException(IsMock ? MockClosedMessage : ClosedMessage);
        }
    }

    private void ExitUse()
    {
        if (_uses.Exit() && Volatile.Read(ref _closed) != 0)
        {
            _uses.Wake();
        }
    }

    private bool TryBeginClose() => Interlocked.CompareExchange(ref _closed, 1, 0) == 0;
}
