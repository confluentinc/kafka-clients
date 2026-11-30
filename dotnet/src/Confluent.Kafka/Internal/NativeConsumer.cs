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
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Config;
using Confluent.Kafka.Common.Errors;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Consumer;
using Confluent.Kafka.Internal.Interop;

using KafkaTimeoutException = Confluent.Kafka.Common.Errors.TimeoutException;

namespace Confluent.Kafka.Internal;

/// <summary>
/// The native consumer behind every consumer class: it owns the consumer's handle and, on the async consumers, its
/// drain thread; checks that one thread uses it at a time; routes a call made inside a callback to the consumer's
/// handle; and tears down in order: refuse new calls, close, join the drain thread, wait for the calls in flight,
/// then destroy on the closing thread.
/// </summary>
internal sealed partial class NativeConsumer : IDisposable, IAsyncDisposable
{
    private const string GroupIdConfig = "group.id";

    internal const string ConstructionFailedMessage = "Failed to construct kafka consumer";

    // The strategy CreateMock uses when none is given: the tests' consumers over the C mock.
    internal const string DefaultOffsetResetStrategy = "latest";

    private const string ByDurationStrategyPrefix = "by_duration:";

    private const string UnparsableDurationMessage = "Unable to parse duration string in by_duration offset reset strategy.";

    // The cause Java's fromString wraps when Duration.parse fails, as the core gives it.
    private const string DurationParseFailureMessage = "Text cannot be parsed to a Duration";

    private const int LocalConcurrentModification = -2;

    private const int WakeupCode = -18;

    private const string CloseNegativeTimeoutMessage = "The timeout cannot be negative.";

    private const string ConcurrentAccessMessage = "KafkaConsumer is not safe for multi-threaded access.";

    private const string ClosedMessage = "This consumer has already been closed.";

    private const string NullSubscribeTopicsMessage = "Topic collection to subscribe to cannot be null";

    private const string NullSubscribeTopicMessage =
        "Topic collection to subscribe to cannot contain null or empty topic";

    private const string NullListenerMessage = "RebalanceListener cannot be null";

    private const string OnPartitionsLostMethod = "OnPartitionsLost(IReadOnlyCollection<TopicPartition>)";

    private const string NullSubscribePatternMessage = "Topic pattern to subscribe to cannot be null";

    private const string NullMockPatternMessage = "Topic pattern cannot be null";

    private const string EmptyMockPatternMessage = "Topic pattern cannot be empty";

    private const string NullPatternTextMessage = "SubscriptionPattern.pattern must not be null.";

    private const string NullAssignPartitionsMessage = "Topic partitions collection to assign to cannot be null";

    private const string NullAssignTopicMessage = "Topic partitions to assign to cannot have null or empty topic";

    private const int Open = 0;

    private const int Closing = 1;

    private const int ClosePending = 2;

    private const string GroupIdNotDefinedMessage =
        "To use the group management or offset commit APIs, you must provide a valid group.id in the consumer " +
        "configuration.";

    private readonly SafeConsumerHandle _handle;
    private readonly HandleUses _uses = new HandleUses();
    private readonly SemaphoreSlim _closeGate = new SemaphoreSlim(1, 1);
    private readonly bool _groupIdDefined;

    private readonly SerdeDisposal? _serdes;

    // Set once the teardown has closed the consumer, run every callback it owed and stopped its pump, and never
    // cleared: from then on a Close or Dispose from any thread returns at once, as Python's closed check does. The
    // native consumer is destroyed later, by the garbage collector.
    private volatile bool _tornDown;
    // The mock's record bytes, with the polls holding a records handle and the batches left to the garbage collector,
    // under its lock.
    private readonly RecordBytes _recordBytes = new RecordBytes();

    // Whether the teardown that closed the consumer while some poll held a records handle handed them the
    // deserializers: under the _recordBytes lock.
    private bool _deserializersHandedOver;

    // Closing: a teardown that will close (a Dispose, or a close the core accepted). ClosePending: an explicit Close
    // begun while a call it does not wait for is in flight (its own thread's, or one made inside a callback), which
    // the core may still refuse; a close from inside a callback is a no-op only while Closing.
    private int _closed;

    private int _calls;

    // The owner check, as Java's acquire() and Python's use table: the thread whose calls hold the consumer and
    // how many, and the thread of an explicit Close in progress.
    private readonly object _owner = new object();

    private int _ownerThread;

    private int _ownerUses;

    private int _closingThread;

    // The owner check knows a thread by a number no other thread gets, not by its ManagedThreadId, which .NET gives
    // again to a new thread once the old one exits: an async call can still hold the consumer after the thread that
    // made it has exited, and the new thread must not pass for it.
    [ThreadStatic]
    private static int s_threadNumber;

    private static int s_lastThreadNumber;

    // An AsyncMockConsumer's Rebalance or LosePartitions refuses other threads for its whole use, as Python's mock does.
    private int _refusingUses;

    private readonly ConsumerCallbackReporter _reporter;

    // The registered listener's self_: replaced when a subscribe succeeds, kept across Unsubscribe and
    // Assign, released after the consumer's destroy has returned. The core registers a subscribe's listener before
    // most of its refusals, so a refused one becomes the registered one and the one it replaced is retained, both
    // kept until a subscribe succeeds or the consumer's destroy has returned. One the core refuses before the
    // registration, for an invalid argument, a missing group.id, concurrent use or an unresolvable bootstrap address,
    // is released at once.
    private ListenerRegistration? _listenerRegistration;

    private readonly List<ListenerRegistration> _retainedListenerRegistrations = new List<ListenerRegistration>();

    private bool _listenerRegistrationsReleased;

    // The commit-callback registrations whose commit reported an error: the core may still fire them, so they are
    // released after the consumer's destroy has returned.
    private readonly List<CommitCallbackRegistration> _parkedCommitCallbacks = new List<CommitCallbackRegistration>();

    private bool _parkedCommitCallbacksReleased;

    private CommitCallbackRegistration? _commitCallbackRegistration;

    private readonly object _wakeups = new object();

    private long _userWakeups;

    // A wakeup a cancel sent that its call ended without consuming: the next wakeable call the core ends with that
    // wakeup is submitted again, as Python does. The user's Wakeup() clears it.
    private bool _ownWakeLeft;

    // While a Dispose waits for the calls in flight, a call made inside a callback that the core ends with the
    // wakeup sends it again, so the op that delivered the callback still ends.
    private bool _disposeWaking;

    // The handle a call made inside a callback is routed to: made on first use, destroyed after the consumer.
    private readonly object _callbackHandleGate = new object();

    private NativeConsumerHandle? _callbackHandle;

    private bool _closeEnded;

    private Action? _onTornDown;

    private NativeConsumer(
        SafeConsumerHandle handle, bool groupIdDefined, bool withPump, SerdeDisposal? serdes)
    {
        _handle = handle;
        _groupIdDefined = groupIdDefined;
        _serdes = serdes;
#pragma warning disable CKRDA0005 // Reports use the raw view: an async callback reports from a thread that does not own the SafeHandle.
        _reporter = new ConsumerCallbackReporter(handle.DangerousGetHandle(), PulseOwnerWaiters);
#pragma warning restore CKRDA0005
        if (withPump)
        {
            _pump = new CompletionThread(PumpThreadName, DrainOf(handle, _uses), OwedOf(handle, _uses));
        }

        handle.ReleaseAfterDestroy(AfterDestroy);
    }

    private delegate void NativePartitionsCall(
        SafeConsumerHandle consumer, IntPtr partitions, IntPtr cancellationToken, ref IntPtr outErr);

    private delegate void NativeSubscribeWithListener(
        SafeConsumerHandle consumer, IntPtr subscription, IntPtr listener, IntPtr cancellationToken, ref IntPtr outErr);

    internal SafeConsumerHandle Handle
    {
        get
        {
            ThrowIfClosed();
            return _handle;
        }
    }

    // Whether the teardown has run: the consumer is closed and owes no callback, its native consumer left to the
    // collector.
    internal bool IsTornDown => _tornDown;

    internal ListenerRegistration? CurrentListenerRegistration => Volatile.Read(ref _listenerRegistration);

    internal int RetainedListenerRegistrationCount
    {
        get
        {
            lock (_retainedListenerRegistrations)
            {
                return _retainedListenerRegistrations.Count;
            }
        }
    }

    internal CommitCallbackRegistration? CurrentCommitCallbackRegistration => Volatile.Read(ref _commitCallbackRegistration);

    /// <summary>
    /// Creates the consumer in Java's order: the binding's and the core's checks of the configuration, bare; then the
    /// part inside Java's constructor <c>try</c>, where <paramref name="serdes"/> builds the deserializers that were
    /// not given and the core builds the client.
    /// </summary>
    internal static NativeConsumer Create(
        IReadOnlyCollection<KeyValuePair<string, object?>> configs,
        bool withPump = true,
        ConfiguredSerdes? serdes = null)
    {
        IReadOnlyList<KeyValuePair<string, string>> prepared = ClientConfigs.Prepare(configs, ClientKind.Consumer);
        IntPtr classPointer;
        SerdeDisposal? disposal;
        using (ConfigMarshal.ValidatedConfig config = ConfigMarshal.Validate(prepared, ClientKind.Consumer))
        {
            disposal = serdes?.Build();
            try
            {
                classPointer = config.CreateClient();
            }
            catch (KafkaException failure) when (failure.Message == ConstructionFailedMessage)
            {
                // Java's constructor closes the deserializers when a step inside its try fails, which the core
                // reports wrapped.
                disposal?.DisposeOnce();
                throw;
            }
            catch
            {
                // A failure the core reports bare is one Java raises outside that try, which closes nothing: a given
                // deserializer stays its owner's, and one built here has no other owner.
                serdes?.DisposeBuilt();
                throw;
            }
        }

        try
        {
            return Started(classPointer, withPump, prepared, disposal);
        }
        catch
        {
            disposal?.DisposeOnce();
            throw;
        }
    }

    /// <summary>
    /// The awaited form of <see cref="Create"/>, for a consumer whose deserializers' <c>Configure</c> may wait: the
    /// same steps in the same order. The checks of the configuration throw from the call; what follows, from the
    /// first function on, completes or fails the task, and a disposal it makes is awaited.
    /// </summary>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="cancellationToken"/> was cancelled before the core built the client: the deserializers built
    /// so far are disposed, and the given ones are not. Once the client exists the token is not read again.
    /// </exception>
    internal static Task<NativeConsumer> CreateAwaited(
        IReadOnlyCollection<KeyValuePair<string, object?>> configs,
        ConfiguredSerdes serdes,
        CancellationToken cancellationToken)
    {
        IReadOnlyList<KeyValuePair<string, string>> prepared = ClientConfigs.Prepare(configs, ClientKind.Consumer);
        ConfigMarshal.ValidatedConfig config = ConfigMarshal.Validate(prepared, ClientKind.Consumer);
        return CreateAwaited(config, prepared, serdes, cancellationToken);
    }

    private static async Task<NativeConsumer> CreateAwaited(
        ConfigMarshal.ValidatedConfig validated,
        IReadOnlyList<KeyValuePair<string, string>> prepared,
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
            return Started(classPointer, withPump: true, prepared, disposal);
        }
        catch
        {
            await disposal.DisposeOnceAsync().ConfigureAwait(false);
            throw;
        }
    }

    private static NativeConsumer Started(
        IntPtr classPointer,
        bool withPump,
        IReadOnlyList<KeyValuePair<string, string>> prepared,
        SerdeDisposal? disposal)
    {
        IntPtr outErr = IntPtr.Zero;
        IntPtr view = NativeMethods.KafkaConsumerAsConsumer(classPointer, ref outErr);
        if (outErr != IntPtr.Zero)
        {
            IntPtr destroyErr = IntPtr.Zero;
            NativeMethods.KafkaConsumerDestroy(classPointer, ref destroyErr);
            FreeError(ref destroyErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
        }

        NativeConsumer consumer = Start(
            new SafeKafkaConsumerHandle(view, classPointer),
            groupIdDefined: ConfigMarshal.TextOf(prepared, GroupIdConfig) is not null,
            withPump,
            disposal);
        PreviewWarning.Log();
        return consumer;
    }

    // A null strategy crosses as NULL, which the core refuses with Java's IllegalArgumentException
    // ("Auto offset reset strategy is null"), as Java's AutoOffsetResetStrategy.fromString does. A strategy holding a
    // NUL names no strategy, so the binding gives fromString's answer for it, which needs no native call: for a
    // by_duration one, Duration.parse fails on the NUL, so the answer carries that failure as its cause, as the core's
    // answer for any duration it cannot parse does.
    internal static NativeConsumer CreateMock(string? autoOffsetReset = DefaultOffsetResetStrategy, bool withPump = true) =>
        Start(NewMockHandle(autoOffsetReset), groupIdDefined: false, withPump, serdes: null);

    /// <summary>
    /// The C mock under a real consumer, for the binding's decode tests: <paramref name="serdes"/> builds the
    /// deserializers that were not given and the consumer owns them all, disposing them at its close or on a failure
    /// here, as one built by <see cref="Create"/> does.
    /// </summary>
    internal static NativeConsumer CreateMock(string? autoOffsetReset, bool withPump, ConfiguredSerdes serdes)
    {
        SerdeDisposal disposal = serdes.Build();
        SafeMockConsumerHandle handle;
        try
        {
            handle = NewMockHandle(autoOffsetReset);
        }
        catch
        {
            // A refused strategy is a check of the configuration, which Java makes before its constructor's try: a
            // given deserializer stays its owner's.
            serdes.DisposeBuilt();
            throw;
        }

        try
        {
            return Start(handle, groupIdDefined: false, withPump, disposal);
        }
        catch
        {
            disposal.DisposeOnce();
            throw;
        }
    }

    /// <summary>
    /// The awaited form of <see cref="CreateMock(string, bool, ConfiguredSerdes)"/>, with the pump, for a
    /// consumer whose deserializers' <c>Configure</c> may wait.
    /// </summary>
    internal static async Task<NativeConsumer> CreateMockAwaited(
        string? autoOffsetReset,
        ConfiguredSerdes serdes,
        CancellationToken cancellationToken)
    {
        SerdeDisposal disposal = await serdes.BuildAwaited(cancellationToken).ConfigureAwait(false);
        SafeMockConsumerHandle handle;
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            handle = NewMockHandle(autoOffsetReset);
        }
        catch
        {
            await serdes.DisposeBuiltAwaited().ConfigureAwait(false);
            throw;
        }

        try
        {
            return Start(handle, groupIdDefined: false, withPump: true, disposal);
        }
        catch
        {
            await disposal.DisposeOnceAsync().ConfigureAwait(false);
            throw;
        }
    }

    private static SafeMockConsumerHandle NewMockHandle(string? autoOffsetReset)
    {
        if (NativeStrings.ContainsNul(autoOffsetReset))
        {
            throw autoOffsetReset!.StartsWith(ByDurationStrategyPrefix, StringComparison.Ordinal)
                ? new IllegalArgumentException(
                    UnparsableDurationMessage, new IllegalArgumentException(DurationParseFailureMessage))
                : new IllegalArgumentException("Unknown auto offset reset strategy: " + autoOffsetReset);
        }

        IntPtr outErr = IntPtr.Zero;
        IntPtr classPointer;
        using (Utf8Marshal.PinnedUtf8String? strategy = autoOffsetReset is null ? null : Utf8Marshal.Pin(autoOffsetReset))
        {
            classPointer = NativeMethods.MockConsumerNew(strategy?.Pointer ?? IntPtr.Zero, ref outErr);
        }

        KafkaException.ThrowIfFfiFailed(ref outErr);
        IntPtr view = NativeMethods.MockConsumerAsConsumer(classPointer, ref outErr);
        if (outErr != IntPtr.Zero)
        {
            IntPtr destroyErr = IntPtr.Zero;
            NativeMethods.MockConsumerDestroy(classPointer, ref destroyErr);
            FreeError(ref destroyErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
        }

        return new SafeMockConsumerHandle(view, classPointer);
    }

    internal void Seek(TopicPartition partition, long offset)
    {
        CheckSeekArguments(partition, offset);
        string topic = partition.Topic();
        int number = partition.Partition();
        if (RoutesToTheHandle)
        {
            Route(handle => handle.Seek(topic, number, offset));
            return;
        }

        CallSync(arguments =>
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.ConsumerSeekWithOffset(_handle, arguments.TopicPartition(topic, number), offset, IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
        });
    }

    private static void RequireSeekOffset(long offset)
    {
        if (offset < 0)
        {
            throw new IllegalArgumentException("seek offset must not be a negative number");
        }
    }

    internal void SeekWithMetadata(TopicPartition partition, OffsetAndMetadata offsetAndMetadata)
    {
        CheckSeekArguments(partition, offsetAndMetadata);
        string topic = partition.Topic();
        int number = partition.Partition();
        if (RoutesToTheHandle)
        {
            Route(handle => handle.SeekWithMetadata(topic, number, offsetAndMetadata));
            return;
        }

        CallSync(arguments =>
        {
            IntPtr outErr = IntPtr.Zero;
            // Neither Java's seek nor the core reads the metadata, so a NUL in it is not refused.
            NativeMethods.ConsumerSeekWithOffsetAndMetadata(
                _handle,
                arguments.TopicPartition(topic, number),
                arguments.OffsetAndMetadata(
                    offsetAndMetadata.Offset(), offsetAndMetadata.LeaderEpoch() ?? -1, offsetAndMetadata.Metadata()),
                IntPtr.Zero,
                ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
        });
    }

    internal long? CurrentLag(TopicPartition partition)
    {
        if (CheckInAUse(() => LagOfAnUnknownPartition(partition), UseKind.UnownedOnMock))
        {
            return 0;
        }

        string topic = partition.Topic();
        int number = partition.Partition();
        if (RoutesToTheHandle)
        {
            return Route(handle => handle.CurrentLag(topic, number));
        }

        return QuerySync<long?>(arguments =>
        {
            IntPtr outErr = IntPtr.Zero;
            sbyte present = NativeMethods.ConsumerCurrentLag(
                _handle, arguments.TopicPartition(topic, number), out long lag, IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
            return present != 0 ? lag : null;
        },
        UseKind.UnownedOnMock);
    }

    internal void CommitAsync()
    {
        if (RoutesToTheHandle)
        {
            Route(handle => handle.CommitAsync());
            return;
        }

        CallSync(_ =>
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.ConsumerCommitAsync(_handle, IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
        });
    }

    internal void CommitAsync(IOffsetCommitCallback callback)
    {
        CheckInAUse(() => RequireCallback(callback));
        if (RoutesToTheHandle)
        {
            Route(handle => handle.CommitAsync(callback));
            return;
        }

        CallSync(_ => CommitWithRegistration(callback, emptyOffsets: false, callbackHandle =>
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.ConsumerCommitAsyncWithCallback(_handle, callbackHandle, IntPtr.Zero, ref outErr);
            return outErr;
        }));
    }

    internal void CommitAsync(
        IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets,
        IOffsetCommitCallback? callback)
    {
        OffsetsSnapshot snapshot = SnapshotCommitOffsetsWhenOpen(offsets);
        if (RoutesToTheHandle)
        {
            Route(handle => handle.CommitAsync(snapshot, callback));
            return;
        }

        CallSync(arguments =>
        {
            IntPtr map = arguments.OffsetMap(snapshot);
            CommitWithRegistration(callback, snapshot.Count == 0, callbackHandle =>
            {
                IntPtr outErr = IntPtr.Zero;
                NativeMethods.ConsumerCommitAsyncWithOffsetsCallback(_handle, map, callbackHandle, IntPtr.Zero, ref outErr);
                return outErr;
            });
        });
    }

    internal void CommitWithRegistration(
        IOffsetCommitCallback? callback,
        bool emptyOffsets,
        Func<IntPtr, IntPtr> commit) =>
        CommitWithRegistration(RootCommitCallback(callback, emptyOffsets), commit);

    internal void CommitWithRegistration(
        IAsyncOffsetCommitCallback callback,
        bool emptyOffsets,
        Func<IntPtr, IntPtr> commit) =>
        CommitWithRegistration(RootCommitCallback(callback, emptyOffsets), commit);

    private void CommitWithRegistration(CommitCallbackRegistration registration, Func<IntPtr, IntPtr> commit)
    {
        IntPtr outErr;
        try
        {
            IntPtr callbackHandle = registration.NewHandle();
            try
            {
                outErr = commit(callbackHandle);
            }
            finally
            {
                CommitCallbackRegistration.DestroyHandle(callbackHandle);
            }
        }
        catch
        {
            registration.Release();
            throw;
        }

        if (outErr != IntPtr.Zero)
        {
            ParkCommitCallback(registration);
        }

        ThrowIfWaitingCallFailed(ref outErr);
    }

    internal ConsumerCallbackReporter.HandleCommitScope EnterHandleCommit() => _reporter.EnterHandleCommit();

    private CommitCallbackRegistration RootCommitCallback(IOffsetCommitCallback? callback, bool emptyOffsets) =>
        Track(CommitCallbackRegistration.Root(callback, NullOffsetsFor(emptyOffsets), _reporter));

    private CommitCallbackRegistration RootCommitCallback(IAsyncOffsetCommitCallback callback, bool emptyOffsets) =>
        Track(CommitCallbackRegistration.Root(callback, NullOffsetsFor(emptyOffsets), _reporter));

    // Java's KafkaConsumer hands an explicit empty commit's callback null offsets; its MockConsumer hands the map.
    private bool NullOffsetsFor(bool emptyOffsets) => emptyOffsets && !IsMock;

    private CommitCallbackRegistration Track(CommitCallbackRegistration registration)
    {
        Volatile.Write(ref _commitCallbackRegistration, registration);
        return registration;
    }

    private void ParkCommitCallback(CommitCallbackRegistration registration)
    {
        lock (_parkedCommitCallbacks)
        {
            if (!_parkedCommitCallbacksReleased)
            {
                _parkedCommitCallbacks.Add(registration);
                return;
            }
        }

        registration.Release();
    }

    // The records are deserialized after the poll's use has ended, so a deserializer may dispose the consumer. A
    // record that fails to deserialize ends the batch: the records before it are returned, and every partition is
    // sought back to its first record not returned, the seeks taking one use of their own, so the failing record comes
    // next. A deserializer's memory form, given when it has one, is called with a memory over the batch, which is
    // then released as ReleaseRecords says.
    internal ConsumerRecords<TKey, TValue> PollTyped<TKey, TValue>(
        TimeSpan timeout,
        IDeserializer<TKey> keyDeserializer,
        IDeserializerWithHeaders<TKey>? keyWithHeaders,
        IDeserializerWithReadOnlyMemory<TKey>? keyWithMemory,
        IDeserializer<TValue> valueDeserializer,
        IDeserializerWithHeaders<TValue>? valueWithHeaders,
        IDeserializerWithReadOnlyMemory<TValue>? valueWithMemory)
    {
        long timeoutMs = TimerTimeoutMs(timeout);
        RefuseInsideACallback();
        IntPtr records = QuerySync(_ =>
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr polled = NativeMethods.ConsumerPoll(_handle, timeoutMs, IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
            HoldRecords();
            return polled;
        });

        ConsumerRecords<TKey, TValue> copied;
        RecordDeserializationException? error;
        IReadOnlyList<KeyValuePair<TopicPartition, long>> rewind;
        SafeConsumerRecordsHandle? batch = null;
        try
        {
            copied = ConsumerRecordsMarshal.CopyOut(
                records, keyDeserializer, keyWithHeaders, keyWithMemory, valueDeserializer, valueWithHeaders,
                valueWithMemory, ref batch, out error, out rewind);
        }
        finally
        {
            if (batch is null)
            {
                DestroyRecords(records);
            }
            else
            {
                ReleaseRecords(batch);
            }
        }

        if (error is null)
        {
            return copied;
        }

        SeekBack(rewind);
        if (copied.Count() == 0)
        {
            throw error;
        }

        return copied;
    }

    // The mock consumer's poll: the batch's key and value slots hold ids, resolved through `slots`, so nothing is
    // deserialized and nothing is rewound. The ids are resolved while the poll still holds its use, so a close or a
    // dispose from another thread, which waits for that use, clears `slots` only after this batch has left it.
    internal ConsumerRecords<TKey, TValue> PollResolved<TKey, TValue>(
        TimeSpan timeout,
        MockRecordSlots<TKey, TValue> slots)
    {
        long timeoutMs = TimerTimeoutMs(timeout);
        RefuseInsideACallback();
        return QuerySync(_ =>
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr records = NativeMethods.ConsumerPoll(_handle, timeoutMs, IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
            HoldRecords();
            try
            {
                return ConsumerRecordsMarshal.CopyOut(records, slots);
            }
            finally
            {
                DestroyRecords(records);
            }
        });
    }

    private void SeekBack(IReadOnlyList<KeyValuePair<TopicPartition, long>> positions)
    {
        if (positions.Count == 0)
        {
            return;
        }

        int owner;
        try
        {
            owner = EnterUse();
        }
        catch (Exception exception)
        {
            TraceSeekBackFailures(positions, exception);
            return;
        }

        try
        {
            using NativeCallArguments arguments = new NativeCallArguments();
            foreach (KeyValuePair<TopicPartition, long> position in positions)
            {
                try
                {
                    IntPtr outErr = IntPtr.Zero;
                    NativeMethods.ConsumerSeekWithOffset(
                        _handle,
                        arguments.TopicPartition(position.Key.Topic(), position.Key.Partition()),
                        position.Value,
                        IntPtr.Zero,
                        ref outErr);
                    ThrowIfWaitingCallFailed(ref outErr);
                }
                catch (Exception exception)
                {
                    TraceSeekBackFailure(position.Key, position.Value, exception);
                }
            }
        }
        finally
        {
            ExitUse(owner);
        }
    }

    private static void TraceSeekBackFailures(
        IReadOnlyList<KeyValuePair<TopicPartition, long>> positions,
        Exception exception)
    {
        foreach (KeyValuePair<TopicPartition, long> position in positions)
        {
            TraceSeekBackFailure(position.Key, position.Value, exception);
        }
    }

    private static void TraceSeekBackFailure(TopicPartition partition, long offset, Exception exception) =>
        Trace.TraceError("Could not seek {0} back to offset {1}: {2}", partition, offset, exception);

    internal void Subscribe(IReadOnlyCollection<string> topics)
    {
        string[] topicArray = CheckAfterAcquire(() => SnapshotTopics(topics));
        RefuseInsideACallback();
        CallSync(arguments =>
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.ConsumerSubscribeWithTopics(_handle, arguments.StringList(topicArray), IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
            SettleListener(null, subscribed: true, Unsubscribes(topicArray));
        });
    }

    internal void Subscribe(IReadOnlyCollection<string> topics, IConsumerRebalanceListener listener)
    {
        RequireListener(listener);
        string[] topicArray = CheckAfterAcquire(() => SnapshotTopics(topics));
        SubscribeWithListener(
            arguments => arguments.StringList(topicArray),
            NativeMethods.ConsumerSubscribeWithTopicsListener,
            listener,
            Unsubscribes(topicArray));
    }

    internal void Subscribe(SubscriptionPattern pattern)
    {
        string patternText = SnapshotPattern(pattern);
        RefuseInsideACallback();
        CallSync(arguments =>
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.ConsumerSubscribeWithPattern(_handle, arguments.SubscriptionPattern(patternText), IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
            SettleListener(null, subscribed: true, notRegistered: false);
        });
    }

    internal void Subscribe(SubscriptionPattern pattern, IConsumerRebalanceListener listener)
    {
        RequireListener(listener);
        string patternText = SnapshotPattern(pattern);
        SubscribeWithListener(
            arguments => arguments.SubscriptionPattern(patternText),
            NativeMethods.ConsumerSubscribeWithPatternListener,
            listener,
            unsubscribes: false);
    }

    private void SubscribeWithListener(
        Func<NativeCallArguments, IntPtr> subscription,
        NativeSubscribeWithListener subscribe,
        IConsumerRebalanceListener listener,
        bool unsubscribes)
    {
        RefuseInsideACallback();
        CallSync(arguments =>
        {
            IntPtr nativeSubscription = subscription(arguments);
            ListenerRegistration registration = ListenerRegistration.Root(listener, _reporter);
            bool called = false;
            bool subscribed = false;
            bool notRegistered = unsubscribes;
            try
            {
                IntPtr listenerHandle = registration.NewHandle();
                try
                {
                    IntPtr outErr = IntPtr.Zero;
                    subscribe(_handle, nativeSubscription, listenerHandle, IntPtr.Zero, ref outErr);
                    called = true;
                    subscribed = outErr == IntPtr.Zero;
                    notRegistered |= KafkaException.RefusedBeforeRegistering(outErr);
                    ThrowIfWaitingCallFailed(ref outErr);
                }
                finally
                {
                    ListenerRegistration.DestroyHandle(listenerHandle);
                }
            }
            finally
            {
                if (called)
                {
                    SettleListener(registration, subscribed, notRegistered);
                }
                else
                {
                    registration.Release();
                }
            }
        });
    }

    internal void Rebalance<TKey, TValue>(
        IReadOnlyCollection<TopicPartition> newAssignment,
        MockRecordSlots<TKey, TValue> slots)
    {
        (string Topic, int Partition)[] snapshot = SnapshotPartitions(newAssignment, paramName: nameof(newAssignment));
        CallMock((mock, arguments) =>
        {
            IntPtr list = arguments.TopicPartitionList(snapshot);
            MockRecordSlots<TKey, TValue>.InCore[] inCore = slots.SnapshotInCore();
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.MockConsumerRebalance(mock, list, IntPtr.Zero, ref outErr);
            DiscardIfTheCoreDid(outErr, slots, inCore, partitions: null);
            KafkaException.ThrowIfFfiFailed(ref outErr);
        });
    }

    internal void LosePartitions<TKey, TValue>(
        IReadOnlyCollection<TopicPartition> partitionsLost,
        MockRecordSlots<TKey, TValue> slots)
    {
        (string Topic, int Partition)[] snapshot = TrySnapshotPartitions(partitionsLost, nameof(partitionsLost))
            ?? throw NotAssignedToLose(partitionsLost);
        CallMock((mock, arguments) =>
        {
            IntPtr list = arguments.TopicPartitionList(snapshot);
            MockRecordSlots<TKey, TValue>.InCore[] inCore = slots.SnapshotInCore();
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.MockConsumerLosePartitions(mock, list, IntPtr.Zero, ref outErr);
            DiscardIfTheCoreDid(outErr, slots, inCore, new HashSet<(string Topic, int Partition)>(snapshot));
            KafkaException.ThrowIfFfiFailed(ref outErr);
        });
    }

    // Java's MockConsumer drops the record objects of the records rebalance clears and losePartitions removes; the
    // binding drops their entries once the C mock has discarded the records, which it has when the call succeeded or
    // failed after the discard: a listener's exception (carried by the core's error) or the IllegalArgumentException
    // of assignFromSubscribed. Every other failure comes before it: the core's refusal of concurrent use, the
    // not-assigned IllegalStateException of lose_partitions, or a caught panic, whose point is unknown. Those keep
    // the entries, which the native teardown clears. Bookkeeping only: a failure to read the error keeps them too.
    internal static void DiscardIfTheCoreDid<TKey, TValue>(
        IntPtr error,
        MockRecordSlots<TKey, TValue> slots,
        MockRecordSlots<TKey, TValue>.InCore[] inCore,
        ICollection<(string Topic, int Partition)>? partitions)
    {
        if (inCore.Length == 0 || !CoreDiscarded(error))
        {
            return;
        }

        slots.Discard(inCore, partitions);
    }

    private static bool CoreDiscarded(IntPtr error)
    {
        if (error == IntPtr.Zero)
        {
            return true;
        }

        try
        {
            return ManagedExceptionCarrier.Carried(error) is not null
                || NativeMethods.Code(error) == ErrorClasses.Ids[typeof(IllegalArgumentException)];
        }
        catch (Exception)
        {
            return false;
        }
    }

    // A null partition is never assigned and cannot cross the C ABI, so the binding gives Java's MockConsumer answer
    // itself: every lost partition that is not assigned, once each, in the given order, as the core lists them.
    private IllegalStateException NotAssignedToLose(IReadOnlyCollection<TopicPartition> partitionsLost)
    {
        HashSet<TopicPartition> assignment = new HashSet<TopicPartition>(Assignment());
        List<TopicPartition?> notAssigned = new List<TopicPartition?>();
        foreach (TopicPartition? tp in partitionsLost)
        {
            if ((tp is null || !assignment.Contains(tp)) && !notAssigned.Contains(tp))
            {
                notAssigned.Add(tp);
            }
        }

        return new IllegalStateException(
            "Cannot lose partitions that are not currently assigned: " + JavaText.ValueOf(notAssigned));
    }

    private void SettleListener(ListenerRegistration? registration, bool subscribed, bool notRegistered)
    {
        if (notRegistered)
        {
            registration?.Release();
            return;
        }

        if (!subscribed && registration is null)
        {
            return;
        }

        lock (_retainedListenerRegistrations)
        {
            if (_listenerRegistrationsReleased)
            {
                registration?.Release();
                return;
            }

            ListenerRegistration? replaced = Interlocked.Exchange(ref _listenerRegistration, registration);
            if (!subscribed)
            {
                if (replaced is not null)
                {
                    _retainedListenerRegistrations.Add(replaced);
                }

                return;
            }

            replaced?.Release();
            foreach (ListenerRegistration retained in _retainedListenerRegistrations)
            {
                retained.Release();
            }

            _retainedListenerRegistrations.Clear();
        }
    }

    // On KafkaConsumer a subscribe to no topics is unsubscribe(): whatever its outcome, the core keeps the registered
    // listener and never stores the subscribe's own. MockConsumer registers it, as Java's does.
    private bool Unsubscribes(string[] topics) => topics.Length == 0 && !IsMock;

    // Java checks the listener before the topics. A listener with a public OnPartitionsLost the consumer would never
    // call, since its type lacks the interface that replaces Java's default, is refused right after the null check.
    // Only a method of the form's return type counts: a Task OnPartitionsLost on a sync listener, or a void one on an
    // async listener, implements the other form's interface.
    private static void RequireListener(IConsumerRebalanceListener listener)
    {
        RequireNotNull(listener);
        if (listener is not IConsumerRebalanceListenerWithPartitionsLost && DeclaresOnPartitionsLost(listener, typeof(void)))
        {
            throw DefaultMethodGuard.NeverCalled(
                listener,
                OnPartitionsLostMethod,
                nameof(IConsumerRebalanceListenerWithPartitionsLost),
                DefaultMethodGuard.Consumer);
        }
    }

    private static void RequireListener(IAsyncConsumerRebalanceListener listener)
    {
        RequireNotNull(listener);
        if (listener is not IAsyncConsumerRebalanceListenerWithPartitionsLost && DeclaresOnPartitionsLost(listener, typeof(Task)))
        {
            throw DefaultMethodGuard.NeverCalled(
                listener,
                OnPartitionsLostMethod,
                nameof(IAsyncConsumerRebalanceListenerWithPartitionsLost),
                DefaultMethodGuard.Consumer);
        }
    }

    private static void RequireNotNull(object listener)
    {
        if (listener is null)
        {
            throw new IllegalArgumentException(NullListenerMessage);
        }
    }

    private static bool DeclaresOnPartitionsLost(object listener, Type returnType) =>
        DefaultMethodGuard.DeclaresReturning(
            listener,
            returnType,
            nameof(IConsumerRebalanceListenerWithPartitionsLost.OnPartitionsLost),
            typeof(IReadOnlyCollection<TopicPartition>));

    // KafkaConsumer refuses a null collection or topic with Java's messages, and the core refuses a blank topic
    // with the same text. Java's KafkaConsumer checks group.id first, so without one the refusal is the core's
    // InvalidGroupIdException, which the binding throws itself where it refuses the topics. Java's MockConsumer has no
    // check of its own (a null is its NullPointerException). A NUL in a topic, which the C string would cut, is refused
    // after the null checks (NativeStrings), still after the group.id check. On KafkaConsumer a blank topic comes
    // before it, with Java's message: the core checks blank topics only in the call the NUL stops, and a topic with a
    // NUL can itself be blank (JavaText.IsBlank).
    private string[] SnapshotTopics(IReadOnlyCollection<string> topics)
    {
        if (topics is null)
        {
            throw IsMock
                ? new ArgumentNullException(nameof(topics))
                : GroupIdMissing ? GroupIdNotDefined() : new IllegalArgumentException(NullSubscribeTopicsMessage);
        }

        string[] topicArray = new string[topics.Count];
        int index = 0;
        foreach (string topic in topics)
        {
            if (topic is null)
            {
                throw IsMock
                    ? new ArgumentNullException(nameof(topics), "topics must not contain null")
                    : GroupIdMissing ? GroupIdNotDefined() : new IllegalArgumentException(NullSubscribeTopicMessage);
            }

            topicArray[index++] = topic;
        }

        foreach (string topic in topicArray)
        {
            if (NativeStrings.ContainsNul(topic))
            {
                throw GroupIdMissing
                    ? GroupIdNotDefined()
                    : !IsMock && HasBlankTopic(topicArray)
                        ? new IllegalArgumentException(NullSubscribeTopicMessage)
                        : new ArgumentException(NativeStrings.InvalidTopicMessage, nameof(topics));
            }
        }

        return topicArray;
    }

    // KafkaConsumer refuses a null pattern after acquireAndEnsureOpen() and the group.id check, with Java's message,
    // and the core refuses an empty one with Java's text. Java's MockConsumer refuses a null or empty pattern before
    // ensureNotClosed(), with its own messages; the binding answers them before the use, because Close tears the
    // native mock down. A null pattern text is Java's NullPointerException, at the same point. A NUL in the text, which
    // the C string would cut, is refused next (NativeStrings), still after the group.id check.
    private string SnapshotPattern(SubscriptionPattern pattern)
    {
        if (!IsMock)
        {
            return CheckAfterAcquire(() =>
            {
                if (pattern is null)
                {
                    throw GroupIdMissing
                        ? GroupIdNotDefined()
                        : new IllegalArgumentException(NullSubscribePatternMessage);
                }

                string text = pattern.Pattern() ?? throw (GroupIdMissing
                    ? GroupIdNotDefined()
                    : new ArgumentNullException(nameof(pattern), NullPatternTextMessage));
                if (GroupIdMissing && text.IndexOf('\0') >= 0)
                {
                    throw GroupIdNotDefined();
                }

                NativeStrings.Validate(text, NativeStrings.InvalidSubscriptionPatternMessage, nameof(pattern));
                return text;
            });
        }

        if (pattern is null)
        {
            throw new IllegalArgumentException(NullMockPatternMessage);
        }

        string patternText = pattern.Pattern() ?? throw new ArgumentNullException(nameof(pattern), NullPatternTextMessage);
        NativeStrings.Validate(patternText, NativeStrings.InvalidSubscriptionPatternMessage, nameof(pattern));
        if (patternText.Length == 0)
        {
            throw new IllegalArgumentException(EmptyMockPatternMessage);
        }

        return CheckAfterAcquire(() => patternText);
    }

    internal void Unsubscribe()
    {
        RefuseInsideACallback();
        CallSync(_ =>
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.ConsumerUnsubscribe(_handle, IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
        });
    }

    internal void Assign(IReadOnlyCollection<TopicPartition> partitions) =>
        RunPartitionsSync(CheckAfterAcquire(() => SnapshotAssignPartitions(partitions)), NativeMethods.ConsumerAssign);

    internal void Pause(IReadOnlyCollection<TopicPartition> partitions) =>
        RunPartitionsSync(
            CheckInAUse(() => SnapshotPausePartitions(partitions)),
            NativeMethods.ConsumerPause,
            (handle, snapshot) => handle.Pause(snapshot));

    internal void Resume(IReadOnlyCollection<TopicPartition> partitions) =>
        RunPartitionsSync(
            CheckInAUse(() => SnapshotPausePartitions(partitions)),
            NativeMethods.ConsumerResume,
            (handle, snapshot) => handle.Resume(snapshot));

    internal void SeekToBeginning(IReadOnlyCollection<TopicPartition> partitions) =>
        RunPartitionsSync(
            SnapshotSeekPartitions(partitions),
            NativeMethods.ConsumerSeekToBeginning,
            (handle, snapshot) => handle.SeekToBeginning(snapshot));

    internal void SeekToEnd(IReadOnlyCollection<TopicPartition> partitions) =>
        RunPartitionsSync(
            SnapshotSeekPartitions(partitions),
            NativeMethods.ConsumerSeekToEnd,
            (handle, snapshot) => handle.SeekToEnd(snapshot));

    internal long Position(TopicPartition partition)
    {
        CheckInAUse(() => RequirePositionPartition(partition));
        return Position(partition, timeoutMs: null);
    }

    internal long Position(TopicPartition partition, TimeSpan timeout) =>
        Position(partition, PositionTimeoutMs(partition, timeout));

    internal void CommitSync()
    {
        if (RoutesToTheHandle)
        {
            Route(handle => handle.CommitSync(timeoutMs: null));
            return;
        }

        CommitSync(timeoutMs: null);
    }

    internal void CommitSync(TimeSpan timeout)
    {
        long timeoutMs = CommitTimeoutMs(timeout);
        if (RoutesToTheHandle)
        {
            Route(handle => handle.CommitSync(timeoutMs));
            return;
        }

        CommitSync(timeoutMs);
    }

    internal void CommitSyncOffsets(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets)
    {
        OffsetsSnapshot snapshot = SnapshotCommitOffsetsWhenOpen(offsets);
        if (RoutesToTheHandle)
        {
            Route(handle => handle.CommitSync(snapshot, timeoutMs: null));
            return;
        }

        CommitSyncOffsets(snapshot, timeoutMs: null);
    }

    internal void CommitSyncOffsets(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets, TimeSpan timeout)
    {
        (OffsetsSnapshot snapshot, long timeoutMs) = CommitArguments(offsets, timeout);
        if (RoutesToTheHandle)
        {
            Route(handle => handle.CommitSync(snapshot, timeoutMs));
            return;
        }

        CommitSyncOffsets(snapshot, timeoutMs);
    }

    internal IReadOnlyDictionary<TopicPartition, OffsetAndMetadata?> Committed(
        IReadOnlyCollection<TopicPartition> partitions)
    {
        (string Topic, int Partition)[] snapshot = CheckInAUse(() => CommittedPartitions(partitions));
        return RoutesToTheHandle
            ? Route(handle => handle.Committed(snapshot, timeoutMs: null))
            : Committed(snapshot, timeoutMs: null);
    }

    internal IReadOnlyDictionary<TopicPartition, OffsetAndMetadata?> Committed(
        IReadOnlyCollection<TopicPartition> partitions, TimeSpan timeout)
    {
        ((string Topic, int Partition)[] snapshot, long timeoutMs) = CommittedArguments(partitions, timeout);
        return RoutesToTheHandle
            ? Route(handle => handle.Committed(snapshot, timeoutMs))
            : Committed(snapshot, timeoutMs);
    }

    internal IReadOnlyDictionary<TopicPartition, long> BeginningOffsets(
        IReadOnlyCollection<TopicPartition> partitions) =>
        LookUpOffsets(partitions, timeout: null, beginning: true);

    internal IReadOnlyDictionary<TopicPartition, long> BeginningOffsets(
        IReadOnlyCollection<TopicPartition> partitions, TimeSpan timeout) =>
        LookUpOffsets(partitions, timeout, beginning: true);

    internal IReadOnlyDictionary<TopicPartition, long> EndOffsets(
        IReadOnlyCollection<TopicPartition> partitions) =>
        LookUpOffsets(partitions, timeout: null, beginning: false);

    internal IReadOnlyDictionary<TopicPartition, long> EndOffsets(
        IReadOnlyCollection<TopicPartition> partitions, TimeSpan timeout) =>
        LookUpOffsets(partitions, timeout, beginning: false);

    internal IReadOnlyDictionary<TopicPartition, OffsetAndTimestamp?> OffsetsForTimes(
        IReadOnlyDictionary<TopicPartition, long> timestampsToSearch)
    {
        TimestampsSnapshot snapshot =
            CheckInAUse(() => SnapshotSearch(timestampsToSearch)) ?? throw NotImplementedOnMock();
        return RoutesToTheHandle
            ? Route(handle => handle.OffsetsForTimes(snapshot, timeoutMs: null))
            : OffsetsForTimes(snapshot, timeoutMs: null);
    }

    internal IReadOnlyDictionary<TopicPartition, OffsetAndTimestamp?> OffsetsForTimes(
        IReadOnlyDictionary<TopicPartition, long> timestampsToSearch, TimeSpan timeout)
    {
        (TimestampsSnapshot? search, long timeoutMs) =
            CheckInAUse(() => (SnapshotSearch(timestampsToSearch), TimeoutMs(timeout)));
        TimestampsSnapshot snapshot = search ?? throw NotImplementedOnMock();
        return RoutesToTheHandle
            ? Route(handle => handle.OffsetsForTimes(snapshot, timeoutMs))
            : OffsetsForTimes(snapshot, timeoutMs);
    }

    internal IReadOnlyList<PartitionInfo> PartitionsFor(string topic)
    {
        CheckInAUse(() => RequirePartitionsForTopic(topic, timeoutMs: null));
        return RoutesToTheHandle
            ? Route(handle => handle.PartitionsFor(topic, timeoutMs: null))
            : PartitionsFor(topic, timeoutMs: null);
    }

    internal IReadOnlyList<PartitionInfo> PartitionsFor(string topic, TimeSpan timeout)
    {
        long timeoutMs = PartitionsForTimeoutMs(topic, timeout);
        return RoutesToTheHandle
            ? Route(handle => handle.PartitionsFor(topic, timeoutMs))
            : PartitionsFor(topic, timeoutMs);
    }

    internal IReadOnlyDictionary<string, IReadOnlyList<PartitionInfo>> ListTopics() =>
        RoutesToTheHandle
            ? Route(handle => handle.ListTopics(timeoutMs: null))
            : ListTopics(timeoutMs: null);

    internal IReadOnlyDictionary<string, IReadOnlyList<PartitionInfo>> ListTopics(TimeSpan timeout)
    {
        long timeoutMs = CheckInAUse(() => TimeoutMs(timeout));
        return RoutesToTheHandle
            ? Route(handle => handle.ListTopics(timeoutMs))
            : ListTopics(timeoutMs);
    }

    private IReadOnlyDictionary<TopicPartition, long> LookUpOffsets(
        IReadOnlyCollection<TopicPartition> partitions, TimeSpan? timeout, bool beginning)
    {
        ((string Topic, int Partition)[]? snapshot, long? timeoutMs) =
            CheckInAUse(() => (SnapshotOffsetPartitions(partitions), OptionalTimeoutMs(timeout)));
        if (snapshot is null)
        {
            throw NoOffsetOnMock(beginning);
        }

        if (RoutesToTheHandle)
        {
            return Route(handle => beginning
                ? handle.BeginningOffsets(snapshot, timeoutMs)
                : handle.EndOffsets(snapshot, timeoutMs));
        }

        return ListOffsets(snapshot, timeoutMs, beginning);
    }

    // A call checks its arguments in Python's order: closed and owner first, inside one use, then the arguments.
    private void CheckInAUse(Action checks, UseKind kind = UseKind.Owned)
    {
        int owner = EnterUse(kind);
        try
        {
            checks();
        }
        finally
        {
            ExitUse(owner);
        }
    }

    private T CheckInAUse<T>(Func<T> checks, UseKind kind = UseKind.Owned)
    {
        int owner = EnterUse(kind);
        try
        {
            return checks();
        }
        finally
        {
            ExitUse(owner);
        }
    }

    private long PositionTimeoutMs(TopicPartition partition, TimeSpan timeout) =>
        CheckInAUse(() =>
        {
            RequirePositionPartition(partition);
            return TimerTimeoutMs(timeout);
        });

    private long CommitTimeoutMs(TimeSpan timeout) =>
        CheckInAUse(() =>
        {
            ThrowIfNoGroupIdBefore(timeout);
            return TimerTimeoutMs(timeout);
        });

    private ((string Topic, int Partition)[] Snapshot, long TimeoutMs) CommittedArguments(
        IReadOnlyCollection<TopicPartition> partitions, TimeSpan timeout) =>
        CheckInAUse(() =>
        {
            ThrowIfNoGroupIdBefore(timeout);
            long timeoutMs = TimeoutMs(timeout);
            return (CommittedPartitions(partitions), timeoutMs);
        });

    private long PartitionsForTimeoutMs(string topic, TimeSpan timeout) =>
        CheckInAUse(() =>
        {
            long timeoutMs = TimeoutMs(timeout);
            RequirePartitionsForTopic(topic, timeoutMs);
            return timeoutMs;
        });

    // Java's commitSync(Map, Duration) builds its Timer, which checks the timeout, after the group check and before it
    // waits for the commit, which a null key fails.
    private (OffsetsSnapshot Snapshot, long TimeoutMs) CommitArguments(
        IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets, TimeSpan timeout)
    {
        OffsetsSnapshot? snapshot = TrySnapshotCommitOffsetsWhenOpen(offsets);
        long timeoutMs = CheckInAUse(() =>
        {
            ThrowIfNoGroupIdBefore(timeout);
            long ms = TimerTimeoutMs(timeout);
            return CommitOffsetsError(snapshot) is { } error ? throw error : ms;
        });
        return (snapshot.GetValueOrDefault(), timeoutMs);
    }

    private OffsetsSnapshot SnapshotCommitOffsetsWhenOpen(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets)
    {
        OffsetsSnapshot? snapshot = TrySnapshotCommitOffsetsWhenOpen(offsets);
        return CommitOffsetsError(snapshot) is { } error
            ? CheckInAUse<OffsetsSnapshot>(() => throw error)
            : snapshot.GetValueOrDefault();
    }

    // A NUL in a topic or a metadata string, which the C string would cut, is answered where a null key is.
    private Exception? CommitOffsetsError(OffsetsSnapshot? snapshot) =>
        snapshot is null ? NullCommitKey()
        : snapshot.Value.NulMessage is { } message
            ? GroupIdMissing ? GroupIdNotDefined() : OffsetsSnapshot.NulString(message)
            : null;

    // Java's commitSync and commitAsync copy the map before acquire(), a null key included, and only the background
    // thread reads the key, after the group check: on a KafkaConsumer a null key gives no snapshot, for the caller to
    // answer it there. Java's MockConsumer stores the map after ensureNotClosed(), which the mock's use makes.
    private OffsetsSnapshot? TrySnapshotCommitOffsetsWhenOpen(IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets)
    {
        if (IsMock)
        {
            return CheckInAUse(() => OffsetsSnapshot.Of(offsets));
        }

        ThrowIfClosed();
        return OffsetsSnapshot.TryOf(offsets);
    }

    private Exception NullCommitKey() => GroupIdMissing ? GroupIdNotDefined() : OffsetsSnapshot.NullKey();

    // Java checks these before acquire(), so on a KafkaConsumer they come after the closed check and before the owner
    // check, as in Python; on the mocks they come inside the use, after the owner wait, as Python's mock takes its
    // lock first.
    private void CheckWhenOpen(Action checks)
    {
        if (IsMock)
        {
            CheckInAUse(checks);
            return;
        }

        ThrowIfClosed();
        checks();
    }

    // Java's KafkaConsumer checks subscribe's and assign's arguments after acquireAndEnsureOpen(): after the closed
    // check, the refusal inside a callback and the owner check. Java's MockConsumer checks them after
    // ensureNotClosed(), which the mock's use makes.
    private T CheckAfterAcquire<T>(Func<T> checks)
    {
        if (IsMock)
        {
            return CheckInAUse(checks);
        }

        RefuseInsideACallback();
        return CheckInAUse(checks);
    }

    // Java's KafkaConsumer checks these arguments before acquire(), so before the closed and owner checks, which the
    // call's own use makes; Java's MockConsumer checks them after ensureNotClosed(), which the mock's use makes.
    private T CheckBeforeAcquire<T>(Func<T> checks) => IsMock ? CheckInAUse(checks) : checks();

    private T CheckWhenOpen<T>(Func<T> checks)
    {
        if (IsMock)
        {
            return CheckInAUse(checks);
        }

        ThrowIfClosed();
        return checks();
    }

    // Java's KafkaConsumer checks the offset before acquire(), so before the closed and owner checks; Java's
    // MockConsumer checks no offset, and the core mock answers a negative one as Java's does.
    private void CheckSeekArguments(TopicPartition partition, long offset)
    {
        if (IsMock)
        {
            CheckInAUse(() => RequireAssignedPartition(partition));
            return;
        }

        RequireSeekOffset(offset);
        CheckInAUse(() => RequireAssignedPartition(partition));
    }

    // Java's KafkaConsumer reads the offset before acquire(); Java's MockConsumer after ensureNotClosed(). With a
    // leader epoch, Java's KafkaConsumer records the epoch for the partition first, which wraps its
    // NullPointerException for a null partition in a KafkaException.
    private void CheckSeekArguments(TopicPartition partition, OffsetAndMetadata offsetAndMetadata)
    {
        CheckBeforeAcquire(() =>
        {
            if (offsetAndMetadata is null)
            {
                throw new ArgumentNullException(nameof(offsetAndMetadata));
            }

            return true;
        });
        CheckInAUse(() =>
        {
            if (partition is null && !IsMock && offsetAndMetadata.LeaderEpoch() is not null)
            {
                throw new KafkaException(new ArgumentNullException(nameof(partition)));
            }

            RequireAssignedPartition(partition);
        });
    }

    private static void RequireCallback(object callback)
    {
        if (callback is null)
        {
            throw new ArgumentNullException(nameof(callback));
        }
    }

    // Java's committed checks the group before it reads the partitions. Java's MockConsumer keeps only the partitions
    // it has a committed offset for, which a null one never has.
    private (string Topic, int Partition)[] CommittedPartitions(IReadOnlyCollection<TopicPartition> partitions)
    {
        if (partitions is null && GroupIdMissing)
        {
            throw GroupIdNotDefined();
        }

        if (IsMock)
        {
            return SnapshotPartitions(partitions!, nullElement: NullElement.Skipped);
        }

        if (GroupIdMissing)
        {
            (string Topic, int Partition)[]? snapshot = TrySnapshotPartitions(partitions!, nulTopic: NulTopic.Kept);
            return snapshot is null || HasNulTopic(snapshot) ? throw GroupIdNotDefined() : snapshot;
        }

        return SnapshotPartitions(partitions!);
    }

    // Java's MockConsumer answers a partition it has no offset for, which a null one never has, with
    // IllegalStateException. It checks the partitions in order, after the offsets exception; since the core cannot
    // receive a null one, the mocks give no snapshot for it and the binding answers it before the call. A real
    // consumer refuses a null one before the call, whatever the timeout.
    private (string Topic, int Partition)[]? SnapshotOffsetPartitions(IReadOnlyCollection<TopicPartition> partitions) =>
        IsMock ? TrySnapshotPartitions(partitions) : SnapshotPartitions(partitions);

    private static IllegalStateException NoOffsetOnMock(bool beginning) =>
        new IllegalStateException(
            beginning
                ? "The partition null does not have a beginning offset."
                : "The partition null does not have an end offset.");

    // Java's MockConsumer answers every map with UnsupportedOperationException; since the core cannot receive a null
    // key, the mocks give no snapshot for it and the binding gives that answer itself.
    private TimestampsSnapshot? SnapshotSearch(IReadOnlyDictionary<TopicPartition, long> timestampsToSearch) =>
        IsMock ? TrySnapshotTimestamps(timestampsToSearch) : SnapshotTimestamps(timestampsToSearch);

    private static UnsupportedOperationException NotImplementedOnMock() =>
        new UnsupportedOperationException("Not implemented yet.");

    // Java's partitionsFor finds no partitions for a null topic, so a zero timeout times out at once; Java's mock
    // answers none, which a null topic cannot reach through the native mock.
    private void RequirePartitionsForTopic(string topic, long? timeoutMs)
    {
        if (topic is not null)
        {
            NativeStrings.Validate(topic, NativeStrings.InvalidTopicMessage, nameof(topic));
            return;
        }

        if (timeoutMs == 0 && !IsMock)
        {
            throw new KafkaTimeoutException(string.Empty);
        }

        throw new ArgumentNullException(nameof(topic));
    }

    // Java's commitSync and committed check the group before they read the timeout.
    private void ThrowIfNoGroupIdBefore(TimeSpan timeout)
    {
        if (timeout < TimeSpan.Zero && GroupIdMissing)
        {
            throw GroupIdNotDefined();
        }
    }

    private bool GroupIdMissing => !IsMock && !_groupIdDefined;

    private static InvalidGroupIdException GroupIdNotDefined() => new InvalidGroupIdException(GroupIdNotDefinedMessage);

    private static long? OptionalTimeoutMs(TimeSpan? timeout) => timeout is TimeSpan value ? TimeoutMs(value) : null;

    private long Position(TopicPartition partition, long? timeoutMs) =>
        RoutesToTheHandle
            ? Route(handle => handle.Position(partition.Topic(), partition.Partition(), timeoutMs))
            : QuerySync(arguments =>
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr topicPartition = arguments.TopicPartition(partition.Topic(), partition.Partition());
            long position = timeoutMs is long ms
                ? NativeMethods.ConsumerPositionWithTimeout(_handle, topicPartition, ms, IntPtr.Zero, ref outErr)
                : NativeMethods.ConsumerPosition(_handle, topicPartition, IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
            return position;
        });

    private void CommitSync(long? timeoutMs) =>
        CallSync(_ =>
        {
            IntPtr outErr = IntPtr.Zero;
            if (timeoutMs is long ms)
            {
                NativeMethods.ConsumerCommitSyncWithTimeout(_handle, ms, IntPtr.Zero, ref outErr);
            }
            else
            {
                NativeMethods.ConsumerCommitSync(_handle, IntPtr.Zero, ref outErr);
            }

            ThrowIfWaitingCallFailed(ref outErr);
        });

    private void CommitSyncOffsets(OffsetsSnapshot snapshot, long? timeoutMs) =>
        CallSync(arguments =>
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr offsets = arguments.OffsetMap(snapshot);
            if (timeoutMs is long ms)
            {
                NativeMethods.ConsumerCommitSyncWithOffsetsTimeout(_handle, offsets, ms, IntPtr.Zero, ref outErr);
            }
            else
            {
                NativeMethods.ConsumerCommitSyncWithOffsets(_handle, offsets, IntPtr.Zero, ref outErr);
            }

            ThrowIfWaitingCallFailed(ref outErr);
        });

    private IReadOnlyDictionary<TopicPartition, OffsetAndMetadata?> Committed(
        (string Topic, int Partition)[] snapshot, long? timeoutMs) =>
        QuerySync(arguments =>
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr partitions = arguments.TopicPartitionList(snapshot);
            IntPtr map = timeoutMs is long ms
                ? NativeMethods.ConsumerCommittedWithTimeout(_handle, partitions, ms, IntPtr.Zero, ref outErr)
                : NativeMethods.ConsumerCommitted(_handle, partitions, IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
            return CopyCommitted(map, snapshot);
        });

    // Every requested partition gets an entry, null where it has no committed offset, as Java's
    // KafkaConsumer.committed; the mock keeps Java's MockConsumer.committed, which leaves such a partition out.
    internal IReadOnlyDictionary<TopicPartition, OffsetAndMetadata?> CopyCommitted(
        IntPtr map, (string Topic, int Partition)[] requested) =>
        OffsetMapMarshal.CopyOutAndDestroy(map, IsMock ? null : requested);

    private IReadOnlyDictionary<TopicPartition, long> ListOffsets(
        (string Topic, int Partition)[] snapshot, long? timeoutMs, bool beginning) =>
        QuerySync(arguments =>
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr partitions = arguments.TopicPartitionList(snapshot);
            IntPtr map;
            if (timeoutMs is long ms)
            {
                map = beginning
                    ? NativeMethods.ConsumerBeginningOffsetsWithTimeout(_handle, partitions, ms, IntPtr.Zero, ref outErr)
                    : NativeMethods.ConsumerEndOffsetsWithTimeout(_handle, partitions, ms, IntPtr.Zero, ref outErr);
            }
            else
            {
                map = beginning
                    ? NativeMethods.ConsumerBeginningOffsets(_handle, partitions, IntPtr.Zero, ref outErr)
                    : NativeMethods.ConsumerEndOffsets(_handle, partitions, IntPtr.Zero, ref outErr);
            }

            ThrowIfWaitingCallFailed(ref outErr);
            return LongOffsetMapMarshal.CopyOutAndDestroy(map);
        });

    private IReadOnlyDictionary<TopicPartition, OffsetAndTimestamp?> OffsetsForTimes(
        TimestampsSnapshot snapshot, long? timeoutMs) =>
        QuerySync(arguments =>
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr timestamps = arguments.LongMap(snapshot.Topics, snapshot.Partitions, snapshot.Timestamps, snapshot.Count);
            IntPtr map = timeoutMs is long ms
                ? NativeMethods.ConsumerOffsetsForTimesWithTimeout(_handle, timestamps, ms, IntPtr.Zero, ref outErr)
                : NativeMethods.ConsumerOffsetsForTimes(_handle, timestamps, IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
            return CopyOffsetsForTimes(map, snapshot);
        });

    internal static IReadOnlyDictionary<TopicPartition, OffsetAndTimestamp?> CopyOffsetsForTimes(
        IntPtr map, TimestampsSnapshot requested) =>
        OffsetAndTimestampMapMarshal.CopyOutAndDestroy(map, requested.Topics, requested.Partitions, requested.Count);

    private IReadOnlyList<PartitionInfo> PartitionsFor(string topic, long? timeoutMs) =>
        QuerySync(arguments =>
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr topicPointer = arguments.Utf8(topic);
            IntPtr list = timeoutMs is long ms
                ? NativeMethods.ConsumerPartitionsForWithTimeout(_handle, topicPointer, ms, IntPtr.Zero, ref outErr)
                : NativeMethods.ConsumerPartitionsFor(_handle, topicPointer, IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
            return PartitionInfoListMarshal.CopyOutAndDestroy(list);
        });

    private IReadOnlyDictionary<string, IReadOnlyList<PartitionInfo>> ListTopics(long? timeoutMs) =>
        QuerySync(_ =>
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr map = timeoutMs is long ms
                ? NativeMethods.ConsumerListTopicsWithTimeout(_handle, ms, IntPtr.Zero, ref outErr)
                : NativeMethods.ConsumerListTopics(_handle, IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
            return TopicPartitionInfoMapMarshal.CopyOutAndDestroy(map);
        });

    private void RunPartitionsSync(
        (string Topic, int Partition)[] snapshot,
        NativePartitionsCall call,
        Action<NativeConsumerHandle, (string Topic, int Partition)[]>? routed = null)
    {
        if (RoutesToTheHandle)
        {
            if (routed is null)
            {
                RefuseInsideACallback();
            }
            else
            {
                Route(handle => routed(handle, snapshot));
                return;
            }
        }

        CallSync(arguments =>
        {
            IntPtr outErr = IntPtr.Zero;
            call(_handle, arguments.TopicPartitionList(snapshot), IntPtr.Zero, ref outErr);
            ThrowIfWaitingCallFailed(ref outErr);
        });
    }

    // Inside a callback a call the core's ConsumerHandle has a form of, timed or not, goes to it, as Python's
    // binding routes it; Poll, Subscribe, Unsubscribe and Assign, which it lacks, are refused before anything reaches
    // the core.
    private bool RoutesToTheHandle => _reporter.InCallback;

    private void Route(Action<NativeConsumerHandle> call)
    {
        int owner = EnterUse();
        try
        {
            call(CallbackHandle());
        }
        finally
        {
            ExitUse(owner);
        }
    }

    private T Route<T>(Func<NativeConsumerHandle, T> call)
    {
        int owner = EnterUse();
        try
        {
            return call(CallbackHandle());
        }
        finally
        {
            ExitUse(owner);
        }
    }

    private NativeConsumerHandle CallbackHandle()
    {
        lock (_callbackHandleGate)
        {
            return _callbackHandle ??= NativeConsumerHandle.Create(this, _handle);
        }
    }

    private void RefuseInsideACallback()
    {
        if (!_reporter.InCallback)
        {
            return;
        }

        if (IsClosed())
        {
            throw new IllegalStateException(ClosedMessage);
        }

        throw new ConcurrentModificationException(ConcurrentAccessMessage);
    }

    // Inside a callback a call is refused as closed only once the close has ended, so a listener the close runs can
    // call back in.
    private bool IsClosed() =>
        _reporter.InCallback ? Volatile.Read(ref _closeEnded) : Volatile.Read(ref _closed) != Open;

    private void CallSync(Action<NativeCallArguments> call, UseKind kind = UseKind.Owned)
    {
        int owner = EnterUse(kind);
        try
        {
            ExecuteCallbacks();
            using NativeCallArguments arguments = new NativeCallArguments();
            call(arguments);
        }
        finally
        {
            ExitUse(owner);
        }
    }

    private T QuerySync<T>(Func<NativeCallArguments, T> call, UseKind kind = UseKind.Owned)
    {
        int owner = EnterUse(kind);
        try
        {
            ExecuteCallbacks();
            using NativeCallArguments arguments = new NativeCallArguments();
            return call(arguments);
        }
        finally
        {
            ExitUse(owner);
        }
    }

    private void DrainBeforeDestroy()
    {
        try
        {
            while (true)
            {
                IntPtr outErr = IntPtr.Zero;
                int ran = NativeMethods.ConsumerExecuteCallbacks(_handle, ref outErr);
                KafkaException.ThrowIfFfiFailed(ref outErr);
                if (ran > 0)
                {
                    continue;
                }

                int pending = NativeMethods.ConsumerPendingCallbacks(_handle, ref outErr);
                KafkaException.ThrowIfFfiFailed(ref outErr);
                if (pending == 0)
                {
                    break;
                }

                // A callback still on its way from a task.
                Thread.Sleep(1);
            }
        }
        catch (Exception)
        {
            // The teardown goes on; the callback's failure was its own call's to report.
        }
    }

    private void ExecuteCallbacks()
    {
        if (_pump is not null)
        {
            return;
        }

        IntPtr outErr = IntPtr.Zero;
        NativeMethods.ConsumerExecuteCallbacks(_handle, ref outErr);
        KafkaException.ThrowIfFfiFailed(ref outErr);
    }

    private static long TimeoutMs(TimeSpan timeout)
    {
        if (timeout < TimeSpan.Zero)
        {
            throw new IllegalArgumentException("Timeout must not be negative");
        }

        return (long)timeout.TotalMilliseconds;
    }

    // Commit and Position build Java's Timer from the timeout, so they take its message.
    internal static long TimerTimeoutMs(TimeSpan timeout)
    {
        if (timeout < TimeSpan.Zero)
        {
            throw new IllegalArgumentException(
                "Invalid negative timeout " + ((long)Math.Floor(timeout.TotalMilliseconds)).ToString(CultureInfo.InvariantCulture));
        }

        return (long)timeout.TotalMilliseconds;
    }

    // A null partition, a null topic or a topic holding a NUL is never assigned (Assign and Subscribe refuse a NUL, and
    // no topic name holds one), and none crosses the C ABI unchanged, so the binding throws what Java's
    // SubscriptionState.assignedState throws for a partition that is not assigned. A negative partition goes to the
    // core, which answers as Java does.
    internal static void RequireAssignedPartition(TopicPartition? partition)
    {
        if (IsNeverAssigned(partition))
        {
            throw new IllegalStateException(NoCurrentAssignment(partition));
        }
    }

    private static bool IsNeverAssigned(TopicPartition? partition) =>
        partition is null || partition.Topic() is null || NativeStrings.ContainsNul(partition.Topic());

    // Java's MockConsumer answers a lag of 0 for a partition it has no end offset for, which a null partition, a null
    // topic or a topic holding a NUL never has; Java's KafkaConsumer refuses the partition as not assigned. Returns
    // whether the lag is the mock's 0.
    private bool LagOfAnUnknownPartition(TopicPartition? partition)
    {
        if (IsNeverAssigned(partition) && IsMock)
        {
            return true;
        }

        RequireAssignedPartition(partition);
        return false;
    }

    // Java's text for a partition that is not assigned, a null partition and a null topic printed as Java prints them.
    internal static string NoCurrentAssignment(TopicPartition? partition) =>
        "No current assignment for partition " + JavaText.ValueOf(partition);

    internal const string PositionNotAssigned =
        "You can only check the position for partitions assigned to this consumer.";

    private const string AddRecordNotAssignedMessage =
        "Cannot add records for a partition that is not assigned to the consumer";

    // Java's position checks isAssigned first: KafkaConsumer throws IllegalStateException, MockConsumer
    // IllegalArgumentException. A partition that is never assigned (IsNeverAssigned) gets that answer here.
    private void RequirePositionPartition(TopicPartition partition)
    {
        if (IsNeverAssigned(partition))
        {
            throw IsMock
                ? new IllegalArgumentException(PositionNotAssigned)
                : new IllegalStateException(PositionNotAssigned);
        }
    }

    internal void CloseSync() => CloseSync(IntPtr.Zero);

    internal void CloseSync(CloseOptions option)
    {
        RequireCloseOptions(option);
        IntPtr options = NewCloseOptions(option);
        try
        {
            CloseSync(options);
        }
        finally
        {
            DestroyCloseOptions(options);
        }
    }

    private void RequireCloseOptions(CloseOptions option)
    {
        if (option is null)
        {
            throw new ArgumentNullException(nameof(option));
        }

        if (option.Timeout() < TimeSpan.Zero && !IsMock)
        {
            throw new IllegalArgumentException(CloseNegativeTimeoutMessage);
        }
    }

    private static IntPtr NewCloseOptions(CloseOptions option)
    {
        IntPtr outErr = IntPtr.Zero;
        IntPtr options = NativeMethods.CloseOptionsWithOperation(Operation(option.GroupMembershipOperation()), ref outErr);
        KafkaException.ThrowIfFfiFailed(ref outErr);
        if (option.Timeout() is TimeSpan timeout)
        {
            try
            {
                NativeMethods.CloseOptionsWithTimeout(options, (long)timeout.TotalMilliseconds, ref outErr);
                KafkaException.ThrowIfFfiFailed(ref outErr);
            }
            catch
            {
                DestroyCloseOptions(options);
                throw;
            }
        }

        return options;
    }

    private static void DestroyCloseOptions(IntPtr options)
    {
        if (options == IntPtr.Zero)
        {
            return;
        }

        IntPtr destroyErr = IntPtr.Zero;
        NativeMethods.CloseOptionsDestroy(options, ref destroyErr);
        FreeError(ref destroyErr);
    }

    private static IntPtr Operation(GroupMembershipOperation operation)
    {
        IntPtr outErr = IntPtr.Zero;
        IntPtr singleton = operation switch
        {
            GroupMembershipOperation.LEAVE_GROUP => NativeMethods.CloseOptionsLeaveGroup(ref outErr),
            GroupMembershipOperation.REMAIN_IN_GROUP => NativeMethods.CloseOptionsRemainInGroup(ref outErr),
            _ => NativeMethods.CloseOptionsDefault(ref outErr),
        };
        KafkaException.ThrowIfFfiFailed(ref outErr);
        return singleton;
    }

    private void CloseSync(IntPtr options)
    {
        if (_tornDown)
        {
            return;
        }

        if (_reporter.InCallback)
        {
            ThrowUnlessClosing();
            return;
        }

        if (TryEnterUse(out int owner))
        {
            try
            {
                ExecuteCallbacks();
            }
            finally
            {
                ExitUse(owner);
            }
        }

        _closeGate.Wait();
        bool tornDownBefore = _tornDown;
        try
        {
            if (!TryBeginExplicitClose(CurrentThreadNumber()))
            {
                return;
            }

            try
            {
                IntPtr outErr = IntPtr.Zero;
                if (options == IntPtr.Zero)
                {
                    NativeMethods.ConsumerClose(_handle, IntPtr.Zero, ref outErr);
                }
                else
                {
                    NativeMethods.ConsumerCloseWithOptions(_handle, options, IntPtr.Zero, ref outErr);
                }

                ReopenIfRefused(ref outErr);
                TearDownThenThrow(ref outErr);
            }
            finally
            {
                EndExplicitClose();
            }
        }
        finally
        {
            ReleaseTheGateThenDisposeTheDeserializers(tornDownBefore);
        }
    }

    private void ReopenIfRefused(ref IntPtr error)
    {
        if (error != IntPtr.Zero && NativeMethods.Code(error) == LocalConcurrentModification)
        {
            // An op still in the core holds it: Java's close() fails in acquire() and the consumer stays open.
            lock (_owner)
            {
                Volatile.Write(ref _closed, Open);
                _closingThread = 0;
            }

            KafkaException.ThrowIfFfiFailed(ref error);
        }

        Volatile.Write(ref _closed, Closing);
    }

    private void TearDownThenThrow(ref IntPtr error, Exception? kept = null)
    {
        try
        {
            TearDown();
        }
        catch
        {
            FreeError(ref error);
            throw;
        }

        if (kept is not null)
        {
            FreeError(ref error);
            throw KafkaException.WrapAtClose(kept);
        }

        KafkaException.ThrowIfFfiFailed(ref error);
    }

    internal void UpdatePartitions(string topic, IReadOnlyList<PartitionInfo> partitions) =>
        CallMock((mock, arguments) =>
        {
            // Java's MockConsumer stores the arguments after ensureNotClosed(), so they are checked here: a null the C
            // ABI cannot hold, and a NUL the C string would cut.
            if (topic is null)
            {
                throw new ArgumentNullException(nameof(topic));
            }

            if (partitions is null)
            {
                throw new ArgumentNullException(nameof(partitions));
            }

            NativeStrings.Validate(topic, NativeStrings.InvalidTopicMessage, nameof(topic));
            PartitionInfo[] snapshot = new PartitionInfo[partitions.Count];
            for (int i = 0; i < snapshot.Length; i++)
            {
                snapshot[i] = ValidatedPartition(partitions[i]);
            }

            IntPtr list = arguments.List();
            foreach (PartitionInfo info in snapshot)
            {
                arguments.Add(list, arguments.PartitionInfo(info));
            }

            IntPtr outErr = IntPtr.Zero;
            NativeMethods.MockConsumerUpdatePartitions(mock, arguments.Utf8(topic), list, ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
        });

    private static PartitionInfo ValidatedPartition(PartitionInfo? info)
    {
        const string Partitions = "partitions";
        if (info is null)
        {
            throw new ArgumentNullException(Partitions, "partitions must not contain null");
        }

        if (info.Topic() is null)
        {
            throw new ArgumentNullException(Partitions, "partitions must not contain a PartitionInfo with a null topic");
        }

        NativeStrings.Validate(info.Topic(), NativeStrings.InvalidTopicMessage, Partitions);
        if (info.Leader() is { } leader)
        {
            ValidateNode(leader, Partitions);
        }

        ValidateNodes(info.Replicas(), "replicas");
        ValidateNodes(info.InSyncReplicas(), "inSyncReplicas");
        ValidateNodes(info.OfflineReplicas(), "offlineReplicas");
        return info;
    }

    private static void ValidateNodes(Node[]? nodes, string field)
    {
        const string Partitions = "partitions";
        if (nodes is null)
        {
            throw new ArgumentNullException(Partitions, "partitions must not contain a PartitionInfo with null " + field);
        }

        foreach (Node? node in nodes)
        {
            if (node is null)
            {
                throw new ArgumentNullException(Partitions, "partitions must not contain a PartitionInfo with a null node");
            }

            ValidateNode(node, Partitions);
        }
    }

    private static void ValidateNode(Node node, string parameterName)
    {
        NativeStrings.Validate(node.Host(), NativeStrings.InvalidArgumentStringMessage, parameterName);
        NativeStrings.Validate(node.Rack(), NativeStrings.InvalidArgumentStringMessage, parameterName);
    }

    internal void Assign(IReadOnlyList<(string Topic, int Partition)> topicPartitions)
    {
        if (topicPartitions is null)
        {
            throw new ArgumentNullException(nameof(topicPartitions));
        }

        (string Topic, int Partition)[] snapshot = new (string, int)[topicPartitions.Count];
        for (int i = 0; i < snapshot.Length; i++)
        {
            (string topic, int partition) = topicPartitions[i];
            if (topic is null)
            {
                throw new ArgumentNullException(nameof(topicPartitions), "topicPartitions must not contain a null topic");
            }

            if (partition < 0)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(topicPartitions), partition, "Partition must not be negative.");
            }

            snapshot[i] = (topic, partition);
        }

        if (HasNulTopic(snapshot))
        {
            throw new ArgumentException(NativeStrings.InvalidTopicMessage, nameof(topicPartitions));
        }

        RunPartitionsSync(snapshot, NativeMethods.ConsumerAssign);
    }

    // Java's MockConsumer.addRecord for the typed mocks: every field of the record crosses into a C record, its key
    // and value as ids into `slots` (see MockRecordSlots). The entries are added before the core takes the record,
    // so a poll on another thread that delivers it finds them, removed when the core refuses it, and marked in the
    // core once it has taken it, so a later Rebalance or LosePartitions can discard them.
    internal void AddRecord<TKey, TValue>(ConsumerRecord<TKey, TValue> record, MockRecordSlots<TKey, TValue> slots)
    {
        if (record is null)
        {
            throw new ArgumentNullException(nameof(record));
        }

        CallMock((mock, _) =>
        {
            // Java's MockConsumer checks the partition is assigned after ensureNotClosed(); a topic holding a NUL never
            // is, and its name would reach the native mock cut.
            if (NativeStrings.ContainsNul(record.Topic()))
            {
                throw new IllegalStateException(AddRecordNotAssignedMessage);
            }

            slots.Add(record.Key(), record.Value(), out nint keySlot, out nint valueSlot);
            bool added = false;
            try
            {
                IntPtr nativeRecord = ConsumerRecordMarshal.BuildRecord(record, keySlot, valueSlot);
                try
                {
                    IntPtr outErr = IntPtr.Zero;
                    NativeMethods.MockConsumerAddRecord(mock, nativeRecord, ref outErr);
                    KafkaException.ThrowIfFfiFailed(ref outErr);
                    added = true;
                    slots.MarkInCore(keySlot, valueSlot, record.Topic(), record.Partition());
                }
                finally
                {
                    IntPtr destroyError = IntPtr.Zero;
                    NativeMethods.ConsumerRecordDestroy(nativeRecord, ref destroyError);
                    KafkaException.ThrowIfFfiFailed(ref destroyError);
                }
            }
            finally
            {
                if (!added)
                {
                    slots.Remove(keySlot, valueSlot);
                }
            }
        });
    }

    internal void AddRecord(
        string topic,
        int partition,
        long offset,
        byte[]? key,
        byte[]? value)
    {
        if (topic is null)
        {
            throw new ArgumentNullException(nameof(topic));
        }

        if (partition < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(partition), partition, "Partition must not be negative.");
        }

        CallMock((mock, arguments) =>
        {
            // Java's MockConsumer checks the partition is assigned after ensureNotClosed(); a topic holding a NUL never
            // is, and its name would reach the native mock cut.
            if (NativeStrings.ContainsNul(topic))
            {
                throw new IllegalStateException(AddRecordNotAssignedMessage);
            }

            IntPtr keyBytes = KeepRecordBytes(key);
            IntPtr valueBytes = KeepRecordBytes(value);
            IntPtr outErr = IntPtr.Zero;
            IntPtr record = NativeMethods.ConsumerRecordNew(
                arguments.Utf8(topic), partition, offset, keyBytes, valueBytes, ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
            try
            {
                NativeMethods.MockConsumerAddRecord(mock, record, ref outErr);
                KafkaException.ThrowIfFfiFailed(ref outErr);
            }
            finally
            {
                IntPtr destroyError = IntPtr.Zero;
                NativeMethods.ConsumerRecordDestroy(record, ref destroyError);
                KafkaException.ThrowIfFfiFailed(ref destroyError);
            }
        });
    }

    // The mock shares a record's key and value bytes until the records holding them are destroyed, so each one
    // is copied into an unmanaged kafka_Bytes_t block that lives until the consumer's destroy has returned, no
    // poll holds a records handle any more and every batch left to the garbage collector is released.
    private IntPtr KeepRecordBytes(byte[]? data)
    {
        if (data is null)
        {
            return IntPtr.Zero;
        }

        int header = Marshal.SizeOf<KafkaBytes>();
        IntPtr block = Marshal.AllocHGlobal(header + Math.Max(data.Length, 1));
        lock (_recordBytes)
        {
            _recordBytes.Blocks.Add(block);
        }

        IntPtr bytes = block + header;
        Marshal.Copy(data, 0, bytes, data.Length);
        Marshal.StructureToPtr(new KafkaBytes(bytes, data.Length), block, false);
        return block;
    }

    // Runs on the thread that destroyed the collected consumer, the finalizer thread or the helper thread of a refused
    // destroy: it waits for nothing. A pump still waiting, of a consumer never closed, is told to end.
    private void AfterDestroy()
    {
        _reporter.MarkDestroyed();
        ReleaseTheCallbacks();
        _pump?.Stop();
        _pump?.ReleaseNotifyOpaque();
        lock (_recordBytes)
        {
            _recordBytes.Releasable = true;
            if (_recordBytes.Held == 0 && _recordBytes.Retained == 0)
            {
                _recordBytes.Free();
            }
        }
    }

    // Releases what the core calls back through: the routing handle, the listener's registrations and the commit
    // callbacks parked after a refused commit. The teardown does it once the consumer is closed and owes no callback,
    // after which nothing reaches the native consumer any more (the calls are refused as closed, and a handle the user
    // still holds refuses its blocking operations as after the destroy), so the core calls none of them again; the
    // destroy does it for a consumer never closed.
    private void ReleaseTheCallbacks()
    {
        lock (_callbackHandleGate)
        {
            _callbackHandle?.Dispose();
        }

        lock (_retainedListenerRegistrations)
        {
            Interlocked.Exchange(ref _listenerRegistration, null)?.Release();
            foreach (ListenerRegistration retained in _retainedListenerRegistrations)
            {
                retained.Release();
            }

            _retainedListenerRegistrations.Clear();
            _listenerRegistrationsReleased = true;
        }

        lock (_parkedCommitCallbacks)
        {
            foreach (CommitCallbackRegistration registration in _parkedCommitCallbacks)
            {
                registration.Release();
            }

            _parkedCommitCallbacks.Clear();
            _parkedCommitCallbacksReleased = true;
        }
    }

    // The deserializers are disposed after the close gate is released, as Python closes them outside its lifecycle
    // lock, so a deserializer's Dispose may wait for a thread parked on the gate, which then finds the consumer
    // closed. Only the call whose teardown closed the consumer disposes them, on its own thread: that is decided
    // before the release, after which a waiting close may tear it down. While a poll is still deserializing, that call
    // hands them over instead and returns, and the last such poll disposes them once it has deserialized.
    private void ReleaseTheGateThenDisposeTheDeserializers(bool tornDownBefore)
    {
        bool tornDownByThisCall = !tornDownBefore && _tornDown;
        _closeGate.Release();
        if (tornDownByThisCall && !HandTheDeserializersToThePolls())
        {
            _serdes?.DisposeOnce();
        }
    }

    // The same for a close that runs asynchronously, which awaits an asynchronous deserializer's disposal.
    private ValueTask ReleaseTheGateThenDisposeTheDeserializersAsync(bool tornDownBefore)
    {
        bool tornDownByThisCall = !tornDownBefore && _tornDown;
        _closeGate.Release();
        return tornDownByThisCall && !HandTheDeserializersToThePolls() && _serdes is not null
            ? _serdes.DisposeOnceAsync()
            : default;
    }

    // A poll takes its records inside its use, and the teardown runs only once the uses have ended while new ones are
    // refused as closed, so after the teardown no poll takes records again and the count only falls: the teardown
    // and the last poll decide under one lock, and exactly one of them disposes.
    private bool HandTheDeserializersToThePolls()
    {
        lock (_recordBytes)
        {
            _deserializersHandedOver = _recordBytes.Held != 0;
            return _deserializersHandedOver;
        }
    }

    private void HoldRecords()
    {
        lock (_recordBytes)
        {
            _recordBytes.Held++;
        }
    }

    private void DestroyRecords(IntPtr records)
    {
        try
        {
            ConsumerRecordsMarshal.Destroy(records);
        }
        finally
        {
            EndRecordsHold();
        }
    }

    // A batch whose bytes a deserializer was given is never destroyed here, also when one of its records failed to
    // deserialize: what the deserializers returned may be memory over it, so it is left to the garbage collector,
    // which releases it once no such memory is reachable. The poll's hold ends here either way.
    private void ReleaseRecords(SafeConsumerRecordsHandle batch)
    {
        try
        {
            ReleaseBatch(batch);
        }
        finally
        {
            EndRecordsHold();
        }
    }

    // The release of an asynchronous poll's records, by either rule above, which awaits the disposal of the
    // deserializers when a close handed them to this poll.
    private async ValueTask ReleaseRecordsAsync(IntPtr records, SafeConsumerRecordsHandle? batch)
    {
        try
        {
            if (batch is null)
            {
                ConsumerRecordsMarshal.Destroy(records);
            }
            else
            {
                ReleaseBatch(batch);
            }
        }
        finally
        {
            if (EndRecordsHoldOnly() && _serdes is not null)
            {
                await _serdes.DisposeOnceAsync().ConfigureAwait(false);
            }
        }
    }

    private void ReleaseBatch(SafeConsumerRecordsHandle batch)
    {
        if (!batch.HandedOut && !(IsMock && batch.Lent))
        {
            batch.Dispose();
            return;
        }

        Action? released = null;
        if (IsMock)
        {
            lock (_recordBytes)
            {
                _recordBytes.Retained++;
            }

            released = _recordBytes.ReleaseRetained;
        }

        if (batch.HandedOut)
        {
            batch.Retain(released);
        }
        else
        {
            // A pin taken on a lent memory defers the release past this poll, and the mock's record bytes with it.
            batch.Dispose(released!);
        }
    }

    private void EndRecordsHold()
    {
        if (EndRecordsHoldOnly())
        {
            _serdes?.DisposeOnce();
        }
    }

    // Ends a poll's hold and answers whether a close handed the deserializers to this poll to dispose.
    private bool EndRecordsHoldOnly()
    {
        bool disposeTheDeserializers = false;
        lock (_recordBytes)
        {
            _recordBytes.Held--;
            if (_recordBytes.Held == 0)
            {
                if (_recordBytes.Releasable && _recordBytes.Retained == 0)
                {
                    _recordBytes.Free();
                }

                disposeTheDeserializers = _deserializersHandedOver;
                _deserializersHandedOver = false;
            }
        }

        return disposeTheDeserializers;
    }


    internal void SetPollException(KafkaException? exception) =>
        CallMock((mock, _) =>
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.MockConsumerSetPollError(
                mock, exception is null ? IntPtr.Zero : ManagedExceptionCarrier.ToError(exception), ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
        });

    internal void SetOffsetsException(KafkaException? exception) =>
        CallMock((mock, _) =>
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.MockConsumerSetOffsetsError(
                mock, exception is null ? IntPtr.Zero : ManagedExceptionCarrier.ToError(exception), ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
        });

    internal void UpdateBeginningOffsets(IReadOnlyDictionary<TopicPartition, long> newOffsets) =>
        UpdateOffsets(newOffsets, MockOffsets.Beginning);

    internal void UpdateEndOffsets(IReadOnlyDictionary<TopicPartition, long> newOffsets) =>
        UpdateOffsets(newOffsets, MockOffsets.End);

    internal void UpdateDurationOffsets(IReadOnlyDictionary<TopicPartition, long> newOffsets) =>
        UpdateOffsets(newOffsets, MockOffsets.Duration);

    private void UpdateOffsets(IReadOnlyDictionary<TopicPartition, long> newOffsets, MockOffsets kind)
    {
        if (newOffsets is null)
        {
            throw new ArgumentNullException(nameof(newOffsets));
        }

        int count = newOffsets.Count;
        string[] topics = new string[count];
        int[] partitions = new int[count];
        long[] offsets = new long[count];
        int index = 0;
        foreach (KeyValuePair<TopicPartition, long> entry in newOffsets)
        {
            if (entry.Key is null)
            {
                throw new ArgumentNullException(nameof(newOffsets), "newOffsets must not contain null");
            }

            topics[index] = entry.Key.Topic() ?? throw new ArgumentNullException(
                nameof(newOffsets), "newOffsets must not contain a TopicPartition with a null topic");
            partitions[index] = entry.Key.Partition();
            offsets[index] = entry.Value;
            index++;
        }

        foreach (string topic in topics)
        {
            NativeStrings.Validate(topic, NativeStrings.InvalidTopicMessage, nameof(newOffsets));
        }

        CallMock((mock, arguments) =>
        {
            IntPtr map = arguments.LongMap(topics, partitions, offsets, count);
            IntPtr outErr = IntPtr.Zero;
            switch (kind)
            {
                case MockOffsets.Beginning:
                    NativeMethods.MockConsumerUpdateBeginningOffsets(mock, map, ref outErr);
                    break;
                case MockOffsets.End:
                    NativeMethods.MockConsumerUpdateEndOffsets(mock, map, ref outErr);
                    break;
                default:
                    NativeMethods.MockConsumerUpdateDurationOffsets(mock, map, ref outErr);
                    break;
            }

            KafkaException.ThrowIfFfiFailed(ref outErr);
        });
    }

    internal void ScheduleNopPollTask() =>
        CallMock((mock, _) =>
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.MockConsumerScheduleNopPollTask(mock, ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
        });

    internal void SetMaxPollRecords(long maxPollRecords) =>
        CallMock((mock, _) =>
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.MockConsumerSetMaxPollRecords(mock, maxPollRecords, ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
        });

    // Java's lastPollTimeout() is the one mock helper that is not synchronized, so this read takes no ownership and
    // answers while another thread's call holds the mock, as the native getter does.
    internal TimeSpan? LastPollTimeout()
    {
        long timeoutMs = -1;
        CallMock(
            (mock, _) =>
            {
                IntPtr outErr = IntPtr.Zero;
                timeoutMs = NativeMethods.MockConsumerLastPollTimeout(mock, ref outErr);
                KafkaException.ThrowIfFfiFailed(ref outErr);
            },
            UseKind.Unowned);
        return timeoutMs < 0 ? null : TimeSpan.FromMilliseconds(timeoutMs);
    }

    // Close tears the native mock down, so once closed the answer is the managed state's, as Java's closed() still is.
    internal bool MockClosed()
    {
        if (Volatile.Read(ref _closed) != Open)
        {
            return true;
        }

        bool closed = false;
        try
        {
            CallMock((mock, _) =>
            {
                IntPtr outErr = IntPtr.Zero;
                closed = NativeMethods.MockConsumerClosed(mock, ref outErr) != 0;
                KafkaException.ThrowIfFfiFailed(ref outErr);
            });
        }
        catch (IllegalStateException) when (Volatile.Read(ref _closed) != Open)
        {
            return true;
        }

        return closed;
    }

    internal void Wakeup()
    {
        if (!TryEnterUse(out int owner, UseKind.Unowned))
        {
            return;
        }

        try
        {
            CountUserWakeup();
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.ConsumerWakeup(_handle, ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
        }
        finally
        {
            ExitUse(owner);
        }
    }

    internal void CountUserWakeup()
    {
        lock (_wakeups)
        {
            _userWakeups++;
            _ownWakeLeft = false;
        }
    }

    internal bool OwnWakeRaised(ref IntPtr error)
    {
        bool woken = error != IntPtr.Zero && NativeMethods.Code(error) == WakeupCode;
        if (woken)
        {
            WakeAgainWhileADisposeWaits();
        }

        if (!OwnWakeOutcome(ConsumerCompletion.NoOwnWake, woken, ending: false))
        {
            return false;
        }

        FreeError(ref error);
        return true;
    }

    private void WakeAgainWhileADisposeWaits()
    {
        lock (_wakeups)
        {
            if (!_disposeWaking)
            {
                return;
            }
        }

        IntPtr outErr = IntPtr.Zero;
        NativeMethods.ConsumerWakeup(_handle, ref outErr);
        FreeError(ref outErr);
    }

    private void WakeForTheDispose(bool waking)
    {
        lock (_wakeups)
        {
            _disposeWaking = waking;
        }

        if (waking)
        {
            IntPtr outErr = IntPtr.Zero;
            NativeMethods.ConsumerWakeup(_handle, ref outErr);
            FreeError(ref outErr);
        }
    }

    private long OwnWake()
    {
        long mark = Interlocked.Read(ref _userWakeups);
        IntPtr outErr = IntPtr.Zero;
        NativeMethods.ConsumerWakeup(_handle, ref outErr);
        KafkaException.ThrowIfFfiFailed(ref outErr);
        return mark;
    }

    private bool OwnWakeOutcome(long mark, bool woken, bool ending)
    {
        lock (_wakeups)
        {
            if (woken)
            {
                bool left = _ownWakeLeft;
                _ownWakeLeft = false;
                return left && !ending;
            }

            if (mark != ConsumerCompletion.NoOwnWake && mark == _userWakeups)
            {
                _ownWakeLeft = true;
            }
        }

        return false;
    }

    internal ConsumerGroupMetadataImpl GroupMetadata()
    {
        int owner = EnterUse(UseKind.UnownedOnMock);
        try
        {
            if (GroupIdMissing)
            {
                throw GroupIdNotDefined();
            }

            if (RoutesToTheHandle)
            {
                return CallbackHandle().GroupMetadata();
            }

            IntPtr outErr = IntPtr.Zero;
            IntPtr metadata = NativeMethods.ConsumerGroupMetadata(_handle, ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
            return ConsumerGroupMetadataMarshal.CopyOutAndKeep(metadata);
        }
        finally
        {
            ExitUse(owner);
        }
    }

    // Java's KafkaConsumer.metrics() takes no acquire(), so another thread's call does not refuse it; the use only keeps
    // the handle alive. Java's MockConsumer.metrics() is synchronized, so the mock waits as for any call.
    internal IReadOnlyDictionary<MetricName, IMetric> Metrics()
    {
        int owner = EnterUse(UseKind.OwnedOnMock);
        try
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr view = NativeMethods.ConsumerMetrics(_handle, ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
            return MetricsViewMarshal.CopyOutAndDestroy(view);
        }
        finally
        {
            ExitUse(owner);
        }
    }

    internal IReadOnlyCollection<TopicPartition> Assignment()
    {
        if (RoutesToTheHandle)
        {
            return Route(handle => handle.Assignment());
        }

        int owner = EnterUse();
        try
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr list = NativeMethods.ConsumerAssignment(_handle, ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
            return TopicPartitionListMarshal.CopyOutAndDestroy(list);
        }
        finally
        {
            ExitUse(owner);
        }
    }

    internal IReadOnlyCollection<string> Subscription()
    {
        int owner = EnterUse();
        try
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr list = NativeMethods.ConsumerSubscription(_handle, ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
            return StringListMarshal.CopyOutAndDestroy(list);
        }
        finally
        {
            ExitUse(owner);
        }
    }

    internal IReadOnlyCollection<TopicPartition> Paused()
    {
        if (RoutesToTheHandle)
        {
            return Route(handle => handle.Paused());
        }

        int owner = EnterUse();
        try
        {
            IntPtr outErr = IntPtr.Zero;
            IntPtr list = NativeMethods.ConsumerPaused(_handle, ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
            return TopicPartitionListMarshal.CopyOutAndDestroy(list);
        }
        finally
        {
            ExitUse(owner);
        }
    }

    // Java's enforceRebalance only logs (KafkaConsumer) or sets a flag (MockConsumer): it takes no acquire() and makes no
    // closed check, so after close it returns and another thread's call does not refuse it. The use only keeps the
    // handle alive; it runs no queued callback, which belongs to the thread that owns the consumer.
    internal void EnforceRebalance(string? reason)
    {
        if (!TryEnterUse(out int owner, UseKind.Unowned))
        {
            return;
        }

        try
        {
            using NativeCallArguments arguments = new NativeCallArguments();
            IntPtr outErr = IntPtr.Zero;
            if (reason is null)
            {
                NativeMethods.ConsumerEnforceRebalance(_handle, IntPtr.Zero, ref outErr);
            }
            else
            {
                // Java's KIP-848 consumer only logs the reason, so a NUL in it is not refused.
                NativeMethods.ConsumerEnforceRebalanceWithReason(_handle, arguments.Utf8(reason), IntPtr.Zero, ref outErr);
            }

            KafkaException.ThrowIfFfiFailed(ref outErr);
        }
        finally
        {
            ExitUse(owner);
        }
    }

    public void Dispose()
    {
        if (_tornDown)
        {
            return;
        }

        if (_reporter.InCallback)
        {
            DisposeInsideACallback();
            return;
        }

        _closeGate.Wait();
        bool tornDownBefore = _tornDown;
        try
        {
            if (!TryBeginClose())
            {
                return;
            }

            try
            {
                WakeUpThenCloseAfterTheUses();
            }
            catch (Exception)
            {
                // Dispose does not throw; Close reports the same error.
            }

            _reporter.WaitForKeptCallbacks();
            try
            {
                TearDown();
            }
            catch (Exception)
            {
                // Dispose does not throw.
            }
        }
        finally
        {
            ReleaseTheGateThenDisposeTheDeserializers(tornDownBefore);
        }
    }

    private void DisposeInsideACallback()
    {
        // The sync consumer's callback runs inside the op that holds the consumer, so Dispose throws as Close
        // does; the async consumer's Dispose schedules the teardown, which waits for that op to end.
        if (_pump is null)
        {
            ThrowUnlessClosing();
        }
        else
        {
            _ = Task.Run(DisposeOnThePumpAsync);
        }
    }

    private void ThrowUnlessClosing()
    {
        if (Volatile.Read(ref _closed) != Closing)
        {
            throw new ConcurrentModificationException(ConcurrentAccessMessage);
        }
    }

    private void WakeUpThenCloseAfterTheUses()
    {
        WakeForTheDispose(waking: true);
        try
        {
            _uses.WaitForNone();
        }
        finally
        {
            WakeForTheDispose(waking: false);
        }

        IntPtr outErr = IntPtr.Zero;
        if (_pump is null)
        {
            NativeMethods.ConsumerClose(_handle, IntPtr.Zero, ref outErr);
        }
        else
        {
            outErr = CloseOnThePump();
        }

        FreeError(ref outErr);
    }

    private void TearDown()
    {
        lock (_owner)
        {
            Volatile.Write(ref _closeEnded, true);
        }

        if (_pump is not null)
        {
            _uses.WaitForNone();
            _pump.Dispose();
        }
        else
        {
            // The consumer's _destroy runs no callback: every one it still owes runs here, first, once no call is in
            // flight.
            _uses.WaitForNone();
            DrainBeforeDestroy();
        }

        _uses.WaitForNone();
        // No report is owed any more: every callback ran.
        _reporter.MarkDestroyed();
        _tornDown = true;
        ReleaseTheCallbacks();
        _onTornDown?.Invoke();
    }

    // The mocks empty the table of their records' ids here: only once the consumer is closed, never on a close or a
    // dispose that left it open (refused, canceled before it began, or an argument error), and only after every use,
    // a poll resolving its batch's ids included, has ended. A dispose inside an async consumer's callback reaches it
    // from the teardown it schedules.
    internal void OnTornDown(Action action) => _onTornDown = action;

    // KafkaConsumer refuses a null collection, or a null partition or a partition with a null topic, with Java's
    // messages, and the core refuses a blank topic with the same text. Java's MockConsumer has no check of its own (a
    // null is its NullPointerException). A NUL in a topic, which the C string would cut, is refused after the null
    // checks (NativeStrings). On KafkaConsumer a blank topic comes before it, with Java's message: the core checks
    // blank topics only in the call the NUL stops, and a topic with a NUL can itself be blank (JavaText.IsBlank).
    private (string Topic, int Partition)[] SnapshotAssignPartitions(IReadOnlyCollection<TopicPartition> partitions)
    {
        if (IsMock)
        {
            return SnapshotPartitions(partitions);
        }

        if (partitions is null)
        {
            throw new IllegalArgumentException(NullAssignPartitionsMessage);
        }

        foreach (TopicPartition? tp in partitions)
        {
            if (tp is null || tp.Topic() is null)
            {
                throw new IllegalArgumentException(NullAssignTopicMessage);
            }
        }

        (string Topic, int Partition)[] snapshot = Snapshot(
            partitions, nullTopicIsUnassigned: false, nameof(partitions), NullElement.Refused, NulTopic.Kept)!;
        if (HasNulTopic(snapshot))
        {
            throw HasBlankTopic(snapshot)
                ? new IllegalArgumentException(NullAssignTopicMessage)
                : new ArgumentException(NativeStrings.InvalidTopicMessage, nameof(partitions));
        }

        return snapshot;
    }

    // KafkaConsumer's seekToBeginning and seekToEnd refuse a null collection with Java's message before acquire(), so
    // before the closed and owner checks; Java's MockConsumer has no check of its own. A null partition, or one whose
    // topic holds a NUL, is one that is not assigned, which Java finds after acquire(), so after the owner check too,
    // the first in the collection's order.
    private (string Topic, int Partition)[] SnapshotSeekPartitions(IReadOnlyCollection<TopicPartition> partitions)
    {
        if (IsMock)
        {
            return CheckInAUse(
                () => SnapshotPartitions(partitions, nullElement: NullElement.NotAssigned, nulTopic: NulTopic.NotAssigned));
        }

        if (partitions is null)
        {
            throw new IllegalArgumentException("Partitions collection cannot be null");
        }

        (string Topic, int Partition)[]? snapshot =
            CheckWhenOpen(() => TrySnapshotPartitions(partitions, nulTopic: NulTopic.GivesNone));
        if (snapshot is null)
        {
            TopicPartition? unassigned = FirstNullOrNulPartition(partitions);
            return CheckInAUse<(string Topic, int Partition)[]>(
                () => throw new IllegalStateException(NoCurrentAssignment(unassigned)));
        }

        return snapshot;
    }

    // The first partition in the collection's order that is null or whose topic holds a NUL.
    private static TopicPartition? FirstNullOrNulPartition(IReadOnlyCollection<TopicPartition> partitions)
    {
        foreach (TopicPartition? tp in partitions)
        {
            if (tp is null || (tp.Topic() is { } topic && NativeStrings.ContainsNul(topic)))
            {
                return tp;
            }
        }

        return null;
    }

    /// <summary>What a partition collection's snapshot does with a <see langword="null"/> element.</summary>
    internal enum NullElement
    {
        /// <summary>Throws <c>ArgumentNullException</c> "&lt;param&gt; must not contain null".</summary>
        Refused,

        /// <summary>Throws Java's answer for a partition that is not assigned.</summary>
        NotAssigned,

        /// <summary>Leaves it out.</summary>
        Skipped,
    }

    /// <summary>What a partition collection's snapshot does with a topic holding a NUL, which the C string would cut.</summary>
    internal enum NulTopic
    {
        /// <summary>Throws <c>ArgumentException</c> once every element has passed the null checks.</summary>
        Refused,

        /// <summary>
        /// Throws Java's answer for a partition that is not assigned, where the collection's order reaches it: no topic
        /// holding a NUL is ever assigned.
        /// </summary>
        NotAssigned,

        /// <summary>Gives no snapshot, as a null element does, for the caller to answer it.</summary>
        GivesNone,

        /// <summary>Keeps it in the snapshot, for the caller to answer it.</summary>
        Kept,
    }

    // A partition number goes to the core, which answers as Java does. A null partition or a null topic cannot cross the
    // C ABI: where Java looks the partition up in the assignment (pause, resume), it is refused as Java refuses a
    // partition that is not assigned. A topic holding a NUL is refused too, or, where Java looks it up in the assignment
    // (NulTopic.NotAssigned), answered as one that is not assigned.
    internal static (string Topic, int Partition)[] SnapshotPartitions(
        IReadOnlyCollection<TopicPartition> partitions,
        bool nullTopicIsUnassigned = false,
        string paramName = "partitions",
        NullElement nullElement = NullElement.Refused,
        NulTopic nulTopic = NulTopic.Refused) =>
        Snapshot(partitions, nullTopicIsUnassigned, paramName, nullElement, nulTopic)!;

    // Java's pause and resume look every partition up in the assignment, which holds no null partition, null topic or
    // topic holding a NUL.
    private static (string Topic, int Partition)[] SnapshotPausePartitions(IReadOnlyCollection<TopicPartition> partitions) =>
        SnapshotPartitions(
            partitions, nullTopicIsUnassigned: true, nullElement: NullElement.NotAssigned, nulTopic: NulTopic.NotAssigned);

    // The snapshot, or null when an element is null (or, with NulTopic.GivesNone, its topic holds a NUL), for the caller
    // to answer it; the elements after it are not read.
    private static (string Topic, int Partition)[]? TrySnapshotPartitions(
        IReadOnlyCollection<TopicPartition> partitions, string paramName = "partitions", NulTopic nulTopic = NulTopic.Refused) =>
        Snapshot(partitions, nullTopicIsUnassigned: false, paramName, nullElement: null, nulTopic);

    // Gives no snapshot for a null element only when nullElement is null. A topic holding a NUL, which the C string
    // would cut, is answered as nulTopic says: refused once every element has passed the null checks, as Java reaches a
    // later null element, or answered where the collection's order reaches it.
    private static (string Topic, int Partition)[]? Snapshot(
        IReadOnlyCollection<TopicPartition> partitions,
        bool nullTopicIsUnassigned,
        string paramName,
        NullElement? nullElement,
        NulTopic nulTopic)
    {
        if (partitions is null)
        {
            throw new ArgumentNullException(paramName);
        }

        (string Topic, int Partition)[] snapshot = new (string, int)[partitions.Count];
        int index = 0;
        foreach (TopicPartition? tp in partitions)
        {
            if (tp is null)
            {
                switch (nullElement)
                {
                    case null:
                        return null;
                    case NullElement.Skipped:
                        continue;
                    case NullElement.NotAssigned:
                        throw new IllegalStateException(NoCurrentAssignment(null));
                    default:
                        throw new ArgumentNullException(paramName, paramName + " must not contain null");
                }
            }

            if (tp.Topic() is null)
            {
                throw nullTopicIsUnassigned
                    ? new IllegalStateException(NoCurrentAssignment(tp))
                    : new ArgumentNullException(paramName, paramName + " must not contain a TopicPartition with a null topic");
            }

            if (nulTopic is NulTopic.NotAssigned or NulTopic.GivesNone && NativeStrings.ContainsNul(tp.Topic()))
            {
                return nulTopic == NulTopic.NotAssigned ? throw new IllegalStateException(NoCurrentAssignment(tp)) : null;
            }

            snapshot[index++] = (Topic: tp.Topic(), Partition: tp.Partition());
        }

        if (index != snapshot.Length)
        {
            Array.Resize(ref snapshot, index);
        }

        if (nulTopic == NulTopic.Refused && HasNulTopic(snapshot))
        {
            throw new ArgumentException(NativeStrings.InvalidTopicMessage, paramName);
        }

        return snapshot;
    }

    private static bool HasNulTopic((string Topic, int Partition)[] snapshot)
    {
        foreach ((string topic, int _) in snapshot)
        {
            if (NativeStrings.ContainsNul(topic))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasBlankTopic(string[] topics)
    {
        foreach (string topic in topics)
        {
            if (JavaText.IsBlank(topic))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasBlankTopic((string Topic, int Partition)[] snapshot)
    {
        foreach ((string topic, int _) in snapshot)
        {
            if (JavaText.IsBlank(topic))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The validated timestamps to search, as the parallel arrays the timestamp map is built from.</summary>
    internal readonly struct TimestampsSnapshot
    {
        internal TimestampsSnapshot(string[] topics, int[] partitions, long[] timestamps, int count)
        {
            Topics = topics;
            Partitions = partitions;
            Timestamps = timestamps;
            Count = count;
        }

        internal string[] Topics { get; }

        internal int[] Partitions { get; }

        internal long[] Timestamps { get; }

        internal int Count { get; }
    }

    internal static TimestampsSnapshot SnapshotTimestamps(IReadOnlyDictionary<TopicPartition, long> timestampsToSearch) =>
        SnapshotTimestamps(timestampsToSearch, nullKeyGivesNone: false).GetValueOrDefault();

    // The snapshot, or null when a key is null, for the caller to answer it.
    private static TimestampsSnapshot? TrySnapshotTimestamps(IReadOnlyDictionary<TopicPartition, long> timestampsToSearch) =>
        SnapshotTimestamps(timestampsToSearch, nullKeyGivesNone: true);

    private static TimestampsSnapshot? SnapshotTimestamps(
        IReadOnlyDictionary<TopicPartition, long> timestampsToSearch, bool nullKeyGivesNone)
    {
        if (timestampsToSearch is null)
        {
            throw new ArgumentNullException(nameof(timestampsToSearch));
        }

        int count = timestampsToSearch.Count;
        string[] topics = new string[count];
        int[] partitionArray = new int[count];
        long[] timestamps = new long[count];
        int index = 0;
        foreach (KeyValuePair<TopicPartition, long> entry in timestampsToSearch)
        {
            TopicPartition? tp = entry.Key;
            if (tp is null)
            {
                if (nullKeyGivesNone)
                {
                    return null;
                }

                ThrowIfATargetTimeIsNegative(timestampsToSearch);
                throw new ArgumentNullException(nameof(timestampsToSearch), "timestampsToSearch must not contain null");
            }

            if (tp.Topic() is null)
            {
                throw new ArgumentNullException(
                    nameof(timestampsToSearch), "timestampsToSearch must not contain a TopicPartition with a null topic");
            }

            topics[index] = tp.Topic();
            partitionArray[index] = tp.Partition();
            timestamps[index] = entry.Value;
            index++;
        }

        // A topic holding a NUL, which the C string would cut, is answered where a null key is: the mocks answer
        // every map as Java's MockConsumer does, so it gives no snapshot there.
        foreach (string topic in topics)
        {
            if (NativeStrings.ContainsNul(topic))
            {
                if (nullKeyGivesNone)
                {
                    return null;
                }

                ThrowIfATargetTimeIsNegative(timestampsToSearch);
                throw new ArgumentException(NativeStrings.InvalidTopicMessage, nameof(timestampsToSearch));
            }
        }

        return new TimestampsSnapshot(topics, partitionArray, timestamps, count);
    }

    // Java's offsetsForTimes checks every target time at the call, which the core repeats for a map it receives; only
    // Java's background thread reads a null key, so a negative target time is reported first.
    private static void ThrowIfATargetTimeIsNegative(IReadOnlyDictionary<TopicPartition, long> timestampsToSearch)
    {
        foreach (KeyValuePair<TopicPartition, long> entry in timestampsToSearch)
        {
            if (entry.Value < 0)
            {
                throw new IllegalArgumentException(
                    "The target time for partition " + JavaText.ValueOf(entry.Key) + " is "
                    + entry.Value.ToString(CultureInfo.InvariantCulture) + ". The target time cannot be negative.");
            }
        }
    }

    private void CallMock(Action<IntPtr, NativeCallArguments> call, UseKind kind = UseKind.Owned)
    {
        bool added = false;
        int owner = EnterUse(kind);
        try
        {
            using NativeCallArguments arguments = new NativeCallArguments();
            call(_handle.DangerousAddRefClass(ref added), arguments);
        }
        finally
        {
            if (added)
            {
                _handle.DangerousRelease();
            }

            ExitUse(owner);
        }
    }

    private bool TryBeginClose()
    {
        if (Interlocked.CompareExchange(ref _closed, Closing, Open) != Open)
        {
            return false;
        }

        // A mock call waiting for another thread's use is a new call: it wakes and is refused as closed.
        PulseOwnerWaiters();
        return true;
    }

    private bool TryBeginExplicitClose(int thread)
    {
        lock (_owner)
        {
            while (true)
            {
                if (Volatile.Read(ref _closed) != Open)
                {
                    return false;
                }

                if (!HeldByAnotherThread(UseKind.Owned, thread))
                {
                    break;
                }

                if (RefusedWhileBusy)
                {
                    throw new ConcurrentModificationException(ConcurrentAccessMessage);
                }

                Monitor.Wait(_owner);
            }

            if (Interlocked.CompareExchange(ref _closed, ClosePending, Open) != Open)
            {
                return false;
            }

            _closingThread = thread;
            if (Volatile.Read(ref _calls) == 0)
            {
                Volatile.Write(ref _closed, Closing);
            }

            return true;
        }
    }

    private void EndExplicitClose()
    {
        lock (_owner)
        {
            _closingThread = 0;
            Monitor.PulseAll(_owner);
        }
    }

    private void PulseOwnerWaiters()
    {
        lock (_owner)
        {
            Monitor.PulseAll(_owner);
        }
    }

    // A call waiting when the window opens is woken, and refused.
    private void RefuseOtherThreads(bool refusing)
    {
        lock (_owner)
        {
            _refusingUses += refusing ? 1 : -1;
            Monitor.PulseAll(_owner);
        }
    }

    private bool IsMock => _handle is SafeMockConsumerHandle;

    private int EnterUse(UseKind kind = UseKind.Owned, int thread = 0)
    {
        if (!TryEnterUse(out int owner, kind, thread))
        {
            throw new IllegalStateException(ClosedMessage);
        }

        return owner;
    }

    // A use records the thread that made the call, or the thread a later step of that call is made for; an
    // unchecked use records none. The closed check comes first, then the owner check, as in Python. On a mock, a call
    // that another thread's use or close keeps out waits for it, as Java's synchronized MockConsumer does, unless an
    // async callback is running, which refuses it as Python's mock does.
    private bool TryEnterUse(out int owner, UseKind kind = UseKind.Owned, int thread = 0)
    {
        owner = ChecksOwner(kind) ? (thread != 0 ? thread : CurrentThreadNumber()) : 0;
        bool refused = false;
        bool closed = false;
        lock (_owner)
        {
            while (true)
            {
                _uses.Enter();
                Interlocked.Increment(ref _calls);
                bool closingElsewhere = owner != 0 && _closingThread != 0 && _closingThread != owner;
                closed = !closingElsewhere && IsClosed();
                bool heldElsewhere =
                    !closingElsewhere && !closed && owner != 0 && _ownerUses != 0 && _ownerThread != owner;
                if (!closingElsewhere && !heldElsewhere)
                {
                    break;
                }

                if (RefusedWhileBusy)
                {
                    refused = true;
                    break;
                }

                Interlocked.Decrement(ref _calls);
                if (_uses.Exit() && Volatile.Read(ref _closed) != Open)
                {
                    _uses.Wake();
                }

                Monitor.Wait(_owner);
            }

            if (!refused && !closed && owner != 0)
            {
                _ownerThread = owner;
                _ownerUses++;
            }
        }

        if (refused || closed)
        {
            ExitUse(0);
            owner = 0;
            if (refused)
            {
                throw new ConcurrentModificationException(ConcurrentAccessMessage);
            }

            return false;
        }

        return true;
    }

    private void ExitUse(int owner)
    {
        if (owner != 0)
        {
            lock (_owner)
            {
                if (--_ownerUses == 0)
                {
                    _ownerThread = 0;
                    Monitor.PulseAll(_owner);
                }
            }
        }

        Interlocked.Decrement(ref _calls);
        if (_uses.Exit() && Volatile.Read(ref _closed) != Open)
        {
            _uses.Wake();
        }
    }

    private bool ChecksOwner(UseKind kind) =>
        (kind == UseKind.Owned
            || (kind == UseKind.UnownedOnMock && !IsMock)
            || (kind == UseKind.OwnedOnMock && IsMock))
        && !_reporter.InCallback;

    private bool RefusedWhileBusy => !IsMock || _reporter.RunsAsyncCallback || Volatile.Read(ref _refusingUses) != 0;

    // Never 0, which a use records for no thread.
    private static int CurrentThreadNumber()
    {
        int number = s_threadNumber;
        if (number == 0)
        {
            do
            {
                number = Interlocked.Increment(ref s_lastThreadNumber);
            }
            while (number == 0);

            s_threadNumber = number;
        }

        return number;
    }

    private bool HeldByAnotherThread(UseKind kind, int thread) =>
        ChecksOwner(kind) && _ownerUses != 0 && _ownerThread != thread;

    private void ThrowIfHeldByAnotherThread(int thread)
    {
        lock (_owner)
        {
            bool closingElsewhere = ChecksOwner(UseKind.Owned) && _closingThread != 0 && _closingThread != thread;
            bool busy = closingElsewhere ||
                (Volatile.Read(ref _closed) == Open && HeldByAnotherThread(UseKind.Owned, thread));
            if (busy && RefusedWhileBusy)
            {
                throw new ConcurrentModificationException(ConcurrentAccessMessage);
            }
        }
    }

    private static void FreeError(ref IntPtr error)
    {
        if (error != IntPtr.Zero)
        {
            NativeMethods.ErrorDestroy(error);
            error = IntPtr.Zero;
        }
    }

    internal static void ThrowIfWaitingCallFailed(ref IntPtr outErr)
    {
        IntPtr error = outErr;
        outErr = IntPtr.Zero;
        if (error != IntPtr.Zero)
        {
            ExceptionDispatchInfo.Capture(WaitingCallException(error)).Throw();
        }
    }

    // A waiting call's error, read as Python's binding reads it: a KafkaException a callback threw, carried in the
    // error's cause chain, is thrown as the same instance, as Java's maybeWrapAsKafkaException leaves it unwrapped where
    // the core wraps a listener's in "User rebalance callback throws an error" (Poll, Unsubscribe, and Subscribe or
    // Assign with an empty collection, which unsubscribe). Close keeps its own wrap.
    internal static Exception WaitingCallException(IntPtr error)
    {
        Exception? carried;
        try
        {
            carried = CarriedInTheChain(error);
        }
        catch
        {
            NativeMethods.ErrorDestroy(error);
            throw;
        }

        if (carried is KafkaException)
        {
            NativeMethods.ErrorDestroy(error);
            return carried;
        }

        return KafkaException.FromFfiError(error, owned: true)!;
    }

    private static Exception? CarriedInTheChain(IntPtr error)
    {
        for (IntPtr current = error; current != IntPtr.Zero;)
        {
            Exception? carried = ManagedExceptionCarrier.Carried(current);
            if (carried is not null)
            {
                return carried;
            }

            IntPtr outErr = IntPtr.Zero;
            current = NativeMethods.ErrorSource(current, ref outErr);
            KafkaException.ThrowIfFfiFailed(ref outErr);
        }

        return null;
    }

    private void ThrowIfClosed()
    {
        int thread = CurrentThreadNumber();
        bool refused;
        lock (_owner)
        {
            bool closingElsewhere = ChecksOwner(UseKind.Owned) && _closingThread != 0 && _closingThread != thread;
            refused = closingElsewhere && RefusedWhileBusy;
            if (!closingElsewhere && IsClosed())
            {
                throw new IllegalStateException(ClosedMessage);
            }
        }

        if (refused)
        {
            throw new ConcurrentModificationException(ConcurrentAccessMessage);
        }
    }

    /// <summary>
    /// Whether a use is checked against the owner: <c>Owned</c> always; <c>UnownedOnMock</c>, the calls Java's
    /// MockConsumer leaves unsynchronized but Java's KafkaConsumer guards with acquire(), only on a real consumer;
    /// <c>OwnedOnMock</c>, Metrics, which Java's KafkaConsumer leaves outside acquire() but Java's MockConsumer
    /// synchronizes, only on a mock; <c>Unowned</c>, Wakeup, Handle and EnforceRebalance, never.
    /// </summary>
    private enum UseKind
    {
        Owned,
        Unowned,
        UnownedOnMock,
        OwnedOnMock,
    }

    /// <summary>The offsets of a mock consumer that one of its updates sets.</summary>
    private enum MockOffsets
    {
        Beginning,
        End,
        Duration,
    }

    /// <summary>
    /// The mock's record bytes: each key and value copied into an unmanaged block, freed once the consumer is
    /// destroyed, no poll holds a records handle and every batch left to the garbage collector is released. A batch's
    /// release refers to this alone, not to the consumer, so the records a user still holds keep the consumer from
    /// nothing, the collector's destroy included.
    /// </summary>
    private sealed class RecordBytes
    {
        internal RecordBytes()
        {
            ReleaseRetained = OnRetainedReleased;
        }

        internal List<IntPtr> Blocks { get; } = new List<IntPtr>();

        // The polls holding a records handle, each from inside its use until it has deserialized.
        internal int Held { get; set; }

        // The batches left to the garbage collector whose keys and values are in Blocks.
        internal int Retained { get; set; }

        // Set once the consumer is destroyed.
        internal bool Releasable { get; set; }

        // What a retained batch runs at its release.
        internal Action ReleaseRetained { get; }

        // Under the lock.
        internal void Free()
        {
            foreach (IntPtr block in Blocks)
            {
                Marshal.FreeHGlobal(block);
            }

            Blocks.Clear();
        }

        private void OnRetainedReleased()
        {
            lock (this)
            {
                Retained--;
                if (Releasable && Held == 0 && Retained == 0)
                {
                    Free();
                }
            }
        }
    }
}
