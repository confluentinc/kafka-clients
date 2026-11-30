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
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Errors;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Consumer;
using Confluent.Kafka.Internal.Interop;

namespace Confluent.Kafka.Internal;

/// <summary>
/// The async consumer's operations: each calls its <c>_cb</c> twin, whose completion the consumer's drain thread
/// runs, and holds a use of the handle until the awaiting continuation has finished with the result.
/// </summary>
internal sealed partial class NativeConsumer
{
    internal const string PumpThreadName = "confluent-kafka-consumer-pump";

    private static readonly Func<IntPtr, long, bool> s_void = (_, _) => true;

    private static readonly Func<IntPtr, long, long> s_scalar = (_, value) => value;

    private static readonly Func<IntPtr, long, IntPtr> s_records = (records, _) => records;

    private static readonly Func<IntPtr, long, long?> s_lag = (present, value) => present != IntPtr.Zero ? value : null;

    private static readonly NativeMethods.ConsumerVoidCallback s_closed = OnClosed;

    private readonly CompletionThread? _pump;

    // The core frees its busy flag before it queues a completion, so a second subscribe could settle before the
    // first and release the listener the core holds. Until the core queues first, a subscribe started before
    // another has settled is refused with the core's concurrent-use error, before the native call.
    private object? _subscribeInFlight;

    /// <summary>The async operations, named for the Java methods they translate.</summary>
    internal enum AsyncOperation
    {
        Subscribe,
        Unsubscribe,
        Assign,
        Pause,
        Resume,
        SeekToBeginning,
        SeekToEnd,
        Seek,
        Poll,
        Commit,
        CommitAsync,
        Position,
        Committed,
        OffsetsForTimes,
        BeginningOffsets,
        EndOffsets,
        PartitionsFor,
        ListTopics,
        CurrentLag,
        Rebalance,
        LosePartitions,
    }

    private delegate void NativePartitionsCb(
        SafeConsumerHandle consumer,
        IntPtr partitions,
        IntPtr cancellationToken,
        NativeMethods.ConsumerVoidCallback cb,
        IntPtr opaque);

    private delegate void NativeMockPartitionsCb(
        IntPtr mock, IntPtr partitions, IntPtr cancellationToken, NativeMethods.ConsumerVoidCallback cb, IntPtr opaque);

    private delegate void NativeSubscribeWithListenerCb(
        SafeConsumerHandle consumer,
        IntPtr subscription,
        IntPtr listener,
        IntPtr cancellationToken,
        NativeMethods.ConsumerVoidCallback cb,
        IntPtr opaque);

    // Only the operations Java's wakeup() interrupts are woken by a cancel: a wakeup any other operation leaves
    // unconsumed would fail the next wakeable call.
    internal static bool IsWakeable(AsyncOperation operation) =>
        operation is AsyncOperation.Poll
            or AsyncOperation.Commit
            or AsyncOperation.Position
            or AsyncOperation.Committed
            or AsyncOperation.PartitionsFor
            or AsyncOperation.ListTopics;

    internal Task SubscribeWithCallback(
        IReadOnlyCollection<string> topics,
        CancellationToken cancellationToken = default)
    {
        string[] snapshot = CheckAfterAcquire(() => SnapshotTopics(topics));
        RefuseInsideACallback();
        return Finish(
            Submit(
                cancellationToken,
                s_void,
                (arguments, opaque) =>
                    NativeMethods.ConsumerSubscribeWithTopicsCb(
                        _handle, arguments.StringList(snapshot), IntPtr.Zero, ConsumerCompletion.Void, opaque),
                error => SettleListener(null, error == IntPtr.Zero, Unsubscribes(snapshot)),
                subscribes: true),
            AsyncOperation.Subscribe,
            cancellationToken);
    }

    internal Task SubscribeWithCallback(
        IReadOnlyCollection<string> topics,
        IConsumerRebalanceListener listener,
        CancellationToken cancellationToken = default)
    {
        RequireListener(listener);
        return SubscribeWithRegistration(
            topics, () => ListenerRegistration.Root(listener, _reporter), cancellationToken);
    }

    internal Task SubscribeWithCallback(
        IReadOnlyCollection<string> topics,
        IAsyncConsumerRebalanceListener listener,
        CancellationToken cancellationToken = default)
    {
        RequireListener(listener);
        return SubscribeWithRegistration(
            topics, () => ListenerRegistration.Root(listener, _reporter), cancellationToken);
    }

    internal Task SubscribeWithCallback(
        SubscriptionPattern pattern,
        CancellationToken cancellationToken = default)
    {
        string patternText = SnapshotPattern(pattern);
        RefuseInsideACallback();
        return Finish(
            Submit(
                cancellationToken,
                s_void,
                (arguments, opaque) =>
                    NativeMethods.ConsumerSubscribeWithPatternCb(
                        _handle, arguments.SubscriptionPattern(patternText), IntPtr.Zero, ConsumerCompletion.Void, opaque),
                error => SettleListener(null, error == IntPtr.Zero, notRegistered: false),
                subscribes: true),
            AsyncOperation.Subscribe,
            cancellationToken);
    }

    internal Task SubscribeWithCallback(
        SubscriptionPattern pattern,
        IConsumerRebalanceListener listener,
        CancellationToken cancellationToken = default)
    {
        RequireListener(listener);
        return SubscribeWithRegistration(
            pattern, () => ListenerRegistration.Root(listener, _reporter), cancellationToken);
    }

    internal Task SubscribeWithCallback(
        SubscriptionPattern pattern,
        IAsyncConsumerRebalanceListener listener,
        CancellationToken cancellationToken = default)
    {
        RequireListener(listener);
        return SubscribeWithRegistration(
            pattern, () => ListenerRegistration.Root(listener, _reporter), cancellationToken);
    }

    internal Task RebalanceWithCallback<TKey, TValue>(
        IReadOnlyCollection<TopicPartition> newAssignment,
        MockRecordSlots<TKey, TValue> slots,
        CancellationToken cancellationToken = default) =>
        RunMockPartitions(
            SnapshotPartitions(newAssignment, paramName: nameof(newAssignment)),
            NativeMethods.MockConsumerRebalanceCb,
            AsyncOperation.Rebalance,
            slots,
            lost: null,
            cancellationToken);

    internal Task LosePartitionsWithCallback<TKey, TValue>(
        IReadOnlyCollection<TopicPartition> partitionsLost,
        MockRecordSlots<TKey, TValue> slots,
        CancellationToken cancellationToken = default)
    {
        (string Topic, int Partition)[]? snapshot = TrySnapshotPartitions(partitionsLost, nameof(partitionsLost));
        return snapshot is null
            ? Task.FromException(NotAssignedToLose(partitionsLost))
            : RunMockPartitions(
                snapshot,
                NativeMethods.MockConsumerLosePartitionsCb,
                AsyncOperation.LosePartitions,
                slots,
                new HashSet<(string Topic, int Partition)>(snapshot),
                cancellationToken);
    }

    private Task SubscribeWithRegistration(
        IReadOnlyCollection<string> topics,
        Func<ListenerRegistration> root,
        CancellationToken cancellationToken)
    {
        string[] snapshot = CheckAfterAcquire(() => SnapshotTopics(topics));
        return SubscribeWithRegistration(
            arguments => arguments.StringList(snapshot),
            NativeMethods.ConsumerSubscribeWithTopicsListenerCb,
            root,
            Unsubscribes(snapshot),
            cancellationToken);
    }

    private Task SubscribeWithRegistration(
        SubscriptionPattern pattern,
        Func<ListenerRegistration> root,
        CancellationToken cancellationToken)
    {
        string patternText = SnapshotPattern(pattern);
        return SubscribeWithRegistration(
            arguments => arguments.SubscriptionPattern(patternText),
            NativeMethods.ConsumerSubscribeWithPatternListenerCb,
            root,
            unsubscribes: false,
            cancellationToken);
    }

    private Task SubscribeWithRegistration(
        Func<NativeCallArguments, IntPtr> subscription,
        NativeSubscribeWithListenerCb subscribe,
        Func<ListenerRegistration> root,
        bool unsubscribes,
        CancellationToken cancellationToken)
    {
        RefuseInsideACallback();
        ListenerRegistration? registration = null;
        ConsumerCompletion<bool> completion;
        try
        {
            completion = Submit(
                cancellationToken,
                s_void,
                (arguments, opaque) =>
                {
                    IntPtr nativeSubscription = subscription(arguments);
                    registration = root();
                    IntPtr listenerHandle = registration.NewHandle();
                    try
                    {
                        subscribe(_handle, nativeSubscription, listenerHandle, IntPtr.Zero, ConsumerCompletion.Void, opaque);
                    }
                    finally
                    {
                        ListenerRegistration.DestroyHandle(listenerHandle);
                    }
                },
                error => SettleListener(
                    registration,
                    error == IntPtr.Zero,
                    unsubscribes || KafkaException.RefusedBeforeRegistering(error)),
                subscribes: true);
        }
        catch
        {
            registration?.Release();
            throw;
        }

        return Finish(completion, AsyncOperation.Subscribe, cancellationToken);
    }

    // The records the core discards lose their entries in the completion's settle, where the native outcome is
    // known, so a cancelled call, which ends in OperationCanceledException whatever the core did, still drops them.
    private Task RunMockPartitions<TKey, TValue>(
        (string Topic, int Partition)[] snapshot,
        NativeMockPartitionsCb call,
        AsyncOperation operation,
        MockRecordSlots<TKey, TValue> slots,
        HashSet<(string Topic, int Partition)>? lost,
        CancellationToken cancellationToken)
    {
        MockRecordSlots<TKey, TValue>.InCore[] inCore = Array.Empty<MockRecordSlots<TKey, TValue>.InCore>();
        return Finish(
            Submit(
                cancellationToken,
                s_void,
                (arguments, opaque) =>
                {
                    IntPtr list = arguments.TopicPartitionList(snapshot);
                    inCore = slots.SnapshotInCore();
                    bool added = false;
                    try
                    {
                        call(_handle.DangerousAddRefClass(ref added), list, IntPtr.Zero, ConsumerCompletion.Void, opaque);
                    }
                    finally
                    {
                        if (added)
                        {
                            _handle.DangerousRelease();
                        }
                    }
                },
                error => DiscardIfTheCoreDid(error, slots, inCore, lost),
                refusesOtherThreads: true),
            operation,
            cancellationToken);
    }

    internal Task UnsubscribeWithCallback(CancellationToken cancellationToken = default)
    {
        RefuseInsideACallback();
        return Finish(
            Submit(cancellationToken, s_void, (_, opaque) =>
                NativeMethods.ConsumerUnsubscribeCb(_handle, IntPtr.Zero, ConsumerCompletion.Void, opaque)),
            AsyncOperation.Unsubscribe,
            cancellationToken);
    }

    internal Task AssignWithCallback(
        IReadOnlyCollection<TopicPartition> partitions,
        CancellationToken cancellationToken = default) =>
        RunPartitions(CheckAfterAcquire(() => SnapshotAssignPartitions(partitions)), NativeMethods.ConsumerAssignCb, AsyncOperation.Assign, cancellationToken);

    internal Task PauseWithCallback(
        IReadOnlyCollection<TopicPartition> partitions,
        CancellationToken cancellationToken = default) =>
        RunPartitions(
            CheckInAUse(() => SnapshotPausePartitions(partitions)),
            NativeMethods.ConsumerPauseCb,
            AsyncOperation.Pause,
            cancellationToken,
            (handle, snapshot) => handle.Pause(snapshot));

    internal Task ResumeWithCallback(
        IReadOnlyCollection<TopicPartition> partitions,
        CancellationToken cancellationToken = default) =>
        RunPartitions(
            CheckInAUse(() => SnapshotPausePartitions(partitions)),
            NativeMethods.ConsumerResumeCb,
            AsyncOperation.Resume,
            cancellationToken,
            (handle, snapshot) => handle.Resume(snapshot));

    internal Task SeekToBeginningWithCallback(
        IReadOnlyCollection<TopicPartition> partitions,
        CancellationToken cancellationToken = default) =>
        RunPartitions(
            SnapshotSeekPartitions(partitions),
            NativeMethods.ConsumerSeekToBeginningCb,
            AsyncOperation.SeekToBeginning,
            cancellationToken,
            (handle, snapshot) => handle.SeekToBeginning(snapshot));

    internal Task SeekToEndWithCallback(
        IReadOnlyCollection<TopicPartition> partitions,
        CancellationToken cancellationToken = default) =>
        RunPartitions(
            SnapshotSeekPartitions(partitions),
            NativeMethods.ConsumerSeekToEndCb,
            AsyncOperation.SeekToEnd,
            cancellationToken,
            (handle, snapshot) => handle.SeekToEnd(snapshot));

    internal Task SeekWithCallback(TopicPartition partition, long offset, CancellationToken cancellationToken = default)
    {
        CheckSeekArguments(partition, offset);
        if (RoutesToTheHandle)
        {
            return RouteAsync(cancellationToken, handle => handle.Seek(partition.Topic(), partition.Partition(), offset));
        }

        return Finish(
            Submit(cancellationToken, s_void, (arguments, opaque) =>
                NativeMethods.ConsumerSeekWithOffsetCb(
                    _handle,
                    arguments.TopicPartition(partition.Topic(), partition.Partition()),
                    offset,
                    IntPtr.Zero,
                    ConsumerCompletion.Void,
                    opaque)),
            AsyncOperation.Seek,
            cancellationToken);
    }

    internal Task SeekWithCallback(
        TopicPartition partition,
        OffsetAndMetadata offsetAndMetadata,
        CancellationToken cancellationToken = default)
    {
        CheckSeekArguments(partition, offsetAndMetadata);
        if (RoutesToTheHandle)
        {
            return RouteAsync(
                cancellationToken,
                handle => handle.SeekWithMetadata(partition.Topic(), partition.Partition(), offsetAndMetadata));
        }

        return Finish(
            Submit(cancellationToken, s_void, (arguments, opaque) =>
                NativeMethods.ConsumerSeekWithOffsetAndMetadataCb(
                    _handle,
                    arguments.TopicPartition(partition.Topic(), partition.Partition()),
                    arguments.OffsetAndMetadata(
                        offsetAndMetadata.Offset(), offsetAndMetadata.LeaderEpoch() ?? -1, offsetAndMetadata.Metadata()),
                    IntPtr.Zero,
                    ConsumerCompletion.Void,
                    opaque)),
            AsyncOperation.Seek,
            cancellationToken);
    }

    internal Task<long?> CurrentLagWithCallback(TopicPartition partition, CancellationToken cancellationToken = default)
    {
        if (CheckInAUse(() => LagOfAnUnknownPartition(partition), UseKind.UnownedOnMock))
        {
            // The mock's 0 needs no native call, but the token is checked as Submit and RouteAsync check it.
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult<long?>(0);
        }

        if (RoutesToTheHandle)
        {
            return RouteAsync(cancellationToken, handle => handle.CurrentLag(partition.Topic(), partition.Partition()));
        }

        return Finish(
            Submit(
                cancellationToken,
                s_lag,
                (arguments, opaque) => NativeMethods.ConsumerCurrentLagCb(
                    _handle,
                    arguments.TopicPartition(partition.Topic(), partition.Partition()),
                    IntPtr.Zero,
                    ConsumerCompletion.OptionalScalar,
                    opaque),
                kind: UseKind.UnownedOnMock),
            AsyncOperation.CurrentLag,
            cancellationToken);
    }

    internal Task CommitAsyncWithCallback(CancellationToken cancellationToken = default) =>
        RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.CommitAsync())
            : Finish(
                Submit(cancellationToken, s_void, (_, opaque) =>
                    NativeMethods.ConsumerCommitAsyncCb(_handle, IntPtr.Zero, ConsumerCompletion.Void, opaque)),
                AsyncOperation.CommitAsync,
                cancellationToken);

    internal Task CommitAsyncWithCallback(IOffsetCommitCallback callback, CancellationToken cancellationToken = default)
    {
        CheckInAUse(() => RequireCallback(callback));

        if (RoutesToTheHandle)
        {
            return RouteAsync(cancellationToken, handle => handle.CommitAsync(callback));
        }

        return SubmitCommitWithRegistration(emptyOffsets => RootCommitCallback(callback, emptyOffsets), null, cancellationToken);
    }

    internal Task CommitAsyncWithCallback(
        IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets,
        IOffsetCommitCallback? callback,
        CancellationToken cancellationToken = default)
    {
        OffsetsSnapshot snapshot = SnapshotCommitOffsetsWhenOpen(offsets);
        if (RoutesToTheHandle)
        {
            return RouteAsync(cancellationToken, handle => handle.CommitAsync(snapshot, callback));
        }

        return SubmitCommitWithRegistration(
            emptyOffsets => RootCommitCallback(callback, emptyOffsets),
            snapshot,
            cancellationToken);
    }

    internal Task CommitAsyncWithCallback(IAsyncOffsetCommitCallback callback, CancellationToken cancellationToken = default)
    {
        CheckInAUse(() => RequireCallback(callback));

        if (RoutesToTheHandle)
        {
            return RouteAsync(cancellationToken, handle => handle.CommitAsync(callback));
        }

        return SubmitCommitWithRegistration(emptyOffsets => RootCommitCallback(callback, emptyOffsets), null, cancellationToken);
    }

    internal Task CommitAsyncWithCallback(
        IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets,
        IAsyncOffsetCommitCallback callback,
        CancellationToken cancellationToken = default)
    {
        OffsetsSnapshot? search = TrySnapshotCommitOffsetsWhenOpen(offsets);
        OffsetsSnapshot snapshot = CheckInAUse(() =>
        {
            RequireCallback(callback);
            return CommitOffsetsError(search) is { } error ? throw error : search.GetValueOrDefault();
        });

        if (RoutesToTheHandle)
        {
            return RouteAsync(cancellationToken, handle => handle.CommitAsync(snapshot, callback));
        }

        return SubmitCommitWithRegistration(
            emptyOffsets => RootCommitCallback(callback, emptyOffsets),
            snapshot,
            cancellationToken);
    }

    private Task SubmitCommitWithRegistration(
        Func<bool, CommitCallbackRegistration> root,
        OffsetsSnapshot? snapshot,
        CancellationToken cancellationToken)
    {
        CommitCallbackRegistration? registration = null;
        ConsumerCompletion<bool> completion;
        try
        {
            completion = Submit(
                cancellationToken,
                s_void,
                (arguments, opaque) =>
                {
                    IntPtr map = snapshot is OffsetsSnapshot offsets ? arguments.OffsetMap(offsets) : IntPtr.Zero;
                    registration = root(snapshot?.Count == 0);
                    IntPtr callbackHandle = registration.NewHandle();
                    try
                    {
                        if (snapshot is null)
                        {
                            NativeMethods.ConsumerCommitAsyncWithCallbackCb(
                                _handle, callbackHandle, IntPtr.Zero, ConsumerCompletion.Void, opaque);
                        }
                        else
                        {
                            NativeMethods.ConsumerCommitAsyncWithOffsetsCallbackCb(
                                _handle, map, callbackHandle, IntPtr.Zero, ConsumerCompletion.Void, opaque);
                        }
                    }
                    finally
                    {
                        CommitCallbackRegistration.DestroyHandle(callbackHandle);
                    }
                },
                error =>
                {
                    if (error != IntPtr.Zero)
                    {
                        ParkCommitCallback(registration!);
                    }
                });
        }
        catch
        {
            registration?.Release();
            throw;
        }

        return Finish(completion, AsyncOperation.CommitAsync, cancellationToken);
    }

    internal Task<ConsumerRecords<TKey, TValue>> PollWithCallback<TKey, TValue>(
        TimeSpan timeout,
        AsyncDeserializerCall<TKey> key,
        AsyncDeserializerCall<TValue> value,
        CancellationToken cancellationToken = default)
    {
        long timeoutMs = TimerTimeoutMs(timeout);
        RefuseInsideACallback();
        ConsumerCompletion<IntPtr> completion = Submit(
            cancellationToken,
            s_records,
            (_, opaque) => NativeMethods.ConsumerPollCb(_handle, timeoutMs, IntPtr.Zero, ConsumerCompletion.Pointer, opaque),
            atPoll: true);
        return CompletePoll(completion, key, value, slots: null, cancellationToken);
    }

    // The asynchronous mock consumer's poll: the batch's key and value slots hold ids, resolved through `slots` as
    // the synchronous mock's PollResolved does, with nothing awaited per record.
    internal Task<ConsumerRecords<TKey, TValue>> PollWithCallback<TKey, TValue>(
        TimeSpan timeout,
        MockRecordSlots<TKey, TValue> slots,
        CancellationToken cancellationToken = default)
    {
        long timeoutMs = TimerTimeoutMs(timeout);
        RefuseInsideACallback();
        ConsumerCompletion<IntPtr> completion = Submit(
            cancellationToken,
            s_records,
            (_, opaque) => NativeMethods.ConsumerPollCb(_handle, timeoutMs, IntPtr.Zero, ConsumerCompletion.Pointer, opaque),
            atPoll: true);
        return CompletePoll<TKey, TValue>(completion, key: null, value: null, slots, cancellationToken);
    }

    internal Task<long> PositionWithCallback(TopicPartition partition, CancellationToken cancellationToken = default)
    {
        CheckInAUse(() => RequirePositionPartition(partition));
        return SubmitPosition(partition, timeoutMs: null, cancellationToken);
    }

    internal Task<long> PositionWithCallback(
        TopicPartition partition,
        TimeSpan timeout,
        CancellationToken cancellationToken = default) =>
        SubmitPosition(partition, PositionTimeoutMs(partition, timeout), cancellationToken);

    internal Task<IReadOnlyDictionary<TopicPartition, OffsetAndMetadata?>> CommittedWithCallback(
        IReadOnlyCollection<TopicPartition> partitions,
        CancellationToken cancellationToken = default)
    {
        (string Topic, int Partition)[] snapshot = CheckInAUse(() => CommittedPartitions(partitions));
        return RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.Committed(snapshot, timeoutMs: null))
            : SubmitCommitted(snapshot, timeoutMs: null, cancellationToken);
    }

    internal Task<IReadOnlyDictionary<TopicPartition, OffsetAndMetadata?>> CommittedWithCallback(
        IReadOnlyCollection<TopicPartition> partitions,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        ((string Topic, int Partition)[] snapshot, long timeoutMs) = CommittedArguments(partitions, timeout);
        return RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.Committed(snapshot, timeoutMs))
            : SubmitCommitted(snapshot, timeoutMs, cancellationToken);
    }

    internal Task<IReadOnlyDictionary<TopicPartition, OffsetAndTimestamp?>> OffsetsForTimesWithCallback(
        IReadOnlyDictionary<TopicPartition, long> timestampsToSearch,
        CancellationToken cancellationToken = default)
    {
        if (CheckInAUse(() => SnapshotSearch(timestampsToSearch)) is not TimestampsSnapshot snapshot)
        {
            return Task.FromException<IReadOnlyDictionary<TopicPartition, OffsetAndTimestamp?>>(NotImplementedOnMock());
        }

        return RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.OffsetsForTimes(snapshot, timeoutMs: null))
            : SubmitOffsetsForTimes(snapshot, timeoutMs: null, cancellationToken);
    }

    internal Task<IReadOnlyDictionary<TopicPartition, OffsetAndTimestamp?>> OffsetsForTimesWithCallback(
        IReadOnlyDictionary<TopicPartition, long> timestampsToSearch,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        (TimestampsSnapshot? search, long timeoutMs) =
            CheckInAUse(() => (SnapshotSearch(timestampsToSearch), TimeoutMs(timeout)));
        if (search is not TimestampsSnapshot snapshot)
        {
            return Task.FromException<IReadOnlyDictionary<TopicPartition, OffsetAndTimestamp?>>(NotImplementedOnMock());
        }

        return RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.OffsetsForTimes(snapshot, timeoutMs))
            : SubmitOffsetsForTimes(snapshot, timeoutMs, cancellationToken);
    }

    internal Task<IReadOnlyDictionary<TopicPartition, long>> BeginningOffsetsWithCallback(
        IReadOnlyCollection<TopicPartition> partitions,
        CancellationToken cancellationToken = default) =>
        LookUpOffsetsWithCallback(partitions, timeout: null, beginning: true, cancellationToken);

    internal Task<IReadOnlyDictionary<TopicPartition, long>> BeginningOffsetsWithCallback(
        IReadOnlyCollection<TopicPartition> partitions,
        TimeSpan timeout,
        CancellationToken cancellationToken = default) =>
        LookUpOffsetsWithCallback(partitions, timeout, beginning: true, cancellationToken);

    internal Task<IReadOnlyDictionary<TopicPartition, long>> EndOffsetsWithCallback(
        IReadOnlyCollection<TopicPartition> partitions,
        CancellationToken cancellationToken = default) =>
        LookUpOffsetsWithCallback(partitions, timeout: null, beginning: false, cancellationToken);

    internal Task<IReadOnlyDictionary<TopicPartition, long>> EndOffsetsWithCallback(
        IReadOnlyCollection<TopicPartition> partitions,
        TimeSpan timeout,
        CancellationToken cancellationToken = default) =>
        LookUpOffsetsWithCallback(partitions, timeout, beginning: false, cancellationToken);

    internal Task CommitWithCallback(CancellationToken cancellationToken = default) =>
        RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.CommitSync(timeoutMs: null))
            : SubmitCommit(timeoutMs: null, cancellationToken);

    internal Task CommitWithCallback(TimeSpan timeout, CancellationToken cancellationToken = default)
    {
        long timeoutMs = CommitTimeoutMs(timeout);
        return RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.CommitSync(timeoutMs))
            : SubmitCommit(timeoutMs, cancellationToken);
    }

    internal Task CommitWithCallback(
        IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets,
        CancellationToken cancellationToken = default)
    {
        OffsetsSnapshot snapshot = SnapshotCommitOffsetsWhenOpen(offsets);
        return RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.CommitSync(snapshot, timeoutMs: null))
            : SubmitCommitOffsets(snapshot, timeoutMs: null, cancellationToken);
    }

    internal Task CommitWithCallback(
        IReadOnlyDictionary<TopicPartition, OffsetAndMetadata> offsets,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        (OffsetsSnapshot snapshot, long timeoutMs) = CommitArguments(offsets, timeout);
        return RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.CommitSync(snapshot, timeoutMs))
            : SubmitCommitOffsets(snapshot, timeoutMs, cancellationToken);
    }

    internal Task<IReadOnlyList<PartitionInfo>> PartitionsForWithCallback(
        string topic,
        CancellationToken cancellationToken = default)
    {
        CheckInAUse(() => RequirePartitionsForTopic(topic, timeoutMs: null));
        return RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.PartitionsFor(topic, timeoutMs: null))
            : SubmitPartitionsFor(topic, timeoutMs: null, cancellationToken);
    }

    internal Task<IReadOnlyList<PartitionInfo>> PartitionsForWithCallback(
        string topic,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        long timeoutMs = PartitionsForTimeoutMs(topic, timeout);
        return RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.PartitionsFor(topic, timeoutMs))
            : SubmitPartitionsFor(topic, timeoutMs, cancellationToken);
    }

    internal Task<IReadOnlyDictionary<string, IReadOnlyList<PartitionInfo>>> ListTopicsWithCallback(
        CancellationToken cancellationToken = default) =>
        RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.ListTopics(timeoutMs: null))
            : SubmitListTopics(timeoutMs: null, cancellationToken);

    internal Task<IReadOnlyDictionary<string, IReadOnlyList<PartitionInfo>>> ListTopicsWithCallback(
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        long timeoutMs = CheckInAUse(() => TimeoutMs(timeout));
        return RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.ListTopics(timeoutMs))
            : SubmitListTopics(timeoutMs, cancellationToken);
    }

    internal ValueTask CloseWithCallback(CancellationToken cancellationToken = default) =>
        StartClose(option: null, cancellationToken);

    internal ValueTask CloseWithCallback(CloseOptions option, CancellationToken cancellationToken = default)
    {
        RequireCloseOptions(option);
        return StartClose(option, cancellationToken);
    }

    public ValueTask DisposeAsync()
    {
        if (_tornDown)
        {
            return default;
        }

        if (_pump is null || _reporter.InCallback)
        {
            Dispose();
            return default;
        }

        return new ValueTask(DisposeOnThePumpAsync());
    }

    private static NativeConsumer Start(
        SafeConsumerHandle handle,
        bool groupIdDefined,
        bool withPump,
        SerdeDisposal? serdes)
    {
        NativeConsumer consumer = new NativeConsumer(handle, groupIdDefined, withPump, serdes);
        try
        {
            if (consumer._pump is not null)
            {
                IntPtr outErr = IntPtr.Zero;
                NativeMethods.ConsumerSetCallbacksNotify(
                    handle, CompletionThread.NotifyHook, consumer._pump.NotifyOpaque, ref outErr);
                KafkaException.ThrowIfFfiFailed(ref outErr);
            }
        }
        catch
        {
            Interlocked.Exchange(ref consumer._closed, 1);
            consumer.TearDown();
            throw;
        }

        return consumer;
    }

    // The drain holds the handle weakly so that a consumer nothing refers to is collected, and destroyed. It is a use
    // of the handle that a close does not refuse, since the close's own completion needs it.
    // What the client still owes before its teardown ends, for the completion thread's last drain: the callbacks the
    // core counts (queued, running, or still to be queued by an operation in progress) and the calls into the client
    // still in flight, which may queue one. Nothing once the handle is collected.
    private static Func<int> OwedOf(SafeConsumerHandle handle, HandleUses uses)
    {
        WeakReference<SafeConsumerHandle> weak = new WeakReference<SafeConsumerHandle>(handle);
        return () =>
        {
            if (!weak.TryGetTarget(out SafeConsumerHandle? target))
            {
                return 0;
            }

            uses.Enter();

            try
            {
                IntPtr outErr = IntPtr.Zero;
                int pending = NativeMethods.ConsumerPendingCallbacks(target, ref outErr);
                KafkaException.ThrowIfFfiFailed(ref outErr);
                return pending + uses.Count - 1;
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

    private static Func<int> DrainOf(SafeConsumerHandle handle, HandleUses uses)
    {
        WeakReference<SafeConsumerHandle> weak = new WeakReference<SafeConsumerHandle>(handle);
        return () =>
        {
            if (!weak.TryGetTarget(out SafeConsumerHandle? target))
            {
                return 0;
            }

            uses.Enter();

            try
            {
                IntPtr outErr = IntPtr.Zero;
                int ran = NativeMethods.ConsumerExecuteCallbacks(target, ref outErr);
                KafkaException.ThrowIfFfiFailed(ref outErr);
                return ran;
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

    private static void OnClosed(IntPtr error, IntPtr opaque)
    {
        try
        {
            GCHandle gcHandle = GCHandle.FromIntPtr(opaque);
            if (gcHandle.Target is not Action<IntPtr> complete)
            {
                return;
            }

            gcHandle.Free();
            complete(error);
        }
        catch (Exception)
        {
            // Never unwind into native.
        }
    }

    private static void FreeError(IntPtr error) => FreeError(ref error);

    private Task RunPartitions(
        (string Topic, int Partition)[] snapshot,
        NativePartitionsCb call,
        AsyncOperation operation,
        CancellationToken cancellationToken,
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
                return RouteAsync(cancellationToken, handle => routed(handle, snapshot));
            }
        }

        return Finish(
            Submit(cancellationToken, s_void, (arguments, opaque) =>
                call(_handle, arguments.TopicPartitionList(snapshot), IntPtr.Zero, ConsumerCompletion.Void, opaque)),
            operation,
            cancellationToken);
    }

    private Task<IReadOnlyDictionary<TopicPartition, long>> LookUpOffsetsWithCallback(
        IReadOnlyCollection<TopicPartition> partitions,
        TimeSpan? timeout,
        bool beginning,
        CancellationToken cancellationToken)
    {
        ((string Topic, int Partition)[]? snapshot, long? timeoutMs) =
            CheckInAUse(() => (SnapshotOffsetPartitions(partitions), OptionalTimeoutMs(timeout)));
        if (snapshot is null)
        {
            return Task.FromException<IReadOnlyDictionary<TopicPartition, long>>(NoOffsetOnMock(beginning));
        }

        if (RoutesToTheHandle)
        {
            return RouteAsync(cancellationToken, handle => beginning
                ? handle.BeginningOffsets(snapshot, timeoutMs)
                : handle.EndOffsets(snapshot, timeoutMs));
        }

        return ListOffsets(snapshot, timeoutMs, beginning, cancellationToken);
    }

    private Task<long> SubmitPosition(TopicPartition partition, long? timeoutMs, CancellationToken cancellationToken) =>
        RoutesToTheHandle
            ? RouteAsync(cancellationToken, handle => handle.Position(partition.Topic(), partition.Partition(), timeoutMs))
            : Finish(
            Submit(cancellationToken, s_scalar, (arguments, opaque) =>
            {
                IntPtr topicPartition = arguments.TopicPartition(partition.Topic(), partition.Partition());
                if (timeoutMs is long ms)
                {
                    NativeMethods.ConsumerPositionWithTimeoutCb(
                        _handle, topicPartition, ms, IntPtr.Zero, ConsumerCompletion.Scalar, opaque);
                }
                else
                {
                    NativeMethods.ConsumerPositionCb(_handle, topicPartition, IntPtr.Zero, ConsumerCompletion.Scalar, opaque);
                }
            }),
            AsyncOperation.Position,
            cancellationToken);

    private Task SubmitCommit(long? timeoutMs, CancellationToken cancellationToken) =>
        Finish(
            Submit(cancellationToken, s_void, (_, opaque) =>
            {
                if (timeoutMs is long ms)
                {
                    NativeMethods.ConsumerCommitSyncWithTimeoutCb(_handle, ms, IntPtr.Zero, ConsumerCompletion.Void, opaque);
                }
                else
                {
                    NativeMethods.ConsumerCommitSyncCb(_handle, IntPtr.Zero, ConsumerCompletion.Void, opaque);
                }
            }),
            AsyncOperation.Commit,
            cancellationToken);

    private Task SubmitCommitOffsets(
        OffsetsSnapshot snapshot,
        long? timeoutMs,
        CancellationToken cancellationToken) =>
        Finish(
            Submit(cancellationToken, s_void, (arguments, opaque) =>
            {
                IntPtr offsets = arguments.OffsetMap(snapshot);
                if (timeoutMs is long ms)
                {
                    NativeMethods.ConsumerCommitSyncWithOffsetsTimeoutCb(
                        _handle, offsets, ms, IntPtr.Zero, ConsumerCompletion.Void, opaque);
                }
                else
                {
                    NativeMethods.ConsumerCommitSyncWithOffsetsCb(_handle, offsets, IntPtr.Zero, ConsumerCompletion.Void, opaque);
                }
            }),
            AsyncOperation.Commit,
            cancellationToken);

    private Task<IReadOnlyDictionary<TopicPartition, OffsetAndMetadata?>> SubmitCommitted(
        (string Topic, int Partition)[] snapshot,
        long? timeoutMs,
        CancellationToken cancellationToken) =>
        Finish(
            Submit(
                cancellationToken,
                (map, _) => CopyCommitted(map, snapshot),
                (arguments, opaque) =>
                {
                    IntPtr list = arguments.TopicPartitionList(snapshot);
                    if (timeoutMs is long ms)
                    {
                        NativeMethods.ConsumerCommittedWithTimeoutCb(
                            _handle, list, ms, IntPtr.Zero, ConsumerCompletion.Pointer, opaque);
                    }
                    else
                    {
                        NativeMethods.ConsumerCommittedCb(_handle, list, IntPtr.Zero, ConsumerCompletion.Pointer, opaque);
                    }
                }),
            AsyncOperation.Committed,
            cancellationToken);

    private Task<IReadOnlyDictionary<TopicPartition, OffsetAndTimestamp?>> SubmitOffsetsForTimes(
        TimestampsSnapshot snapshot,
        long? timeoutMs,
        CancellationToken cancellationToken) =>
        Finish(
            Submit(
                cancellationToken,
                (map, _) => CopyOffsetsForTimes(map, snapshot),
                (arguments, opaque) =>
                {
                    IntPtr timestamps = arguments.LongMap(
                        snapshot.Topics, snapshot.Partitions, snapshot.Timestamps, snapshot.Count);
                    if (timeoutMs is long ms)
                    {
                        NativeMethods.ConsumerOffsetsForTimesWithTimeoutCb(
                            _handle, timestamps, ms, IntPtr.Zero, ConsumerCompletion.Pointer, opaque);
                    }
                    else
                    {
                        NativeMethods.ConsumerOffsetsForTimesCb(_handle, timestamps, IntPtr.Zero, ConsumerCompletion.Pointer, opaque);
                    }
                }),
            AsyncOperation.OffsetsForTimes,
            cancellationToken);

    private Task<IReadOnlyDictionary<TopicPartition, long>> ListOffsets(
        (string Topic, int Partition)[] snapshot,
        long? timeoutMs,
        bool beginning,
        CancellationToken cancellationToken) =>
        Finish(
            Submit(
                cancellationToken,
                (map, _) => LongOffsetMapMarshal.CopyOutAndDestroy(map),
                (arguments, opaque) =>
                {
                    IntPtr list = arguments.TopicPartitionList(snapshot);
                    switch ((beginning, timeoutMs))
                    {
                        case (true, long ms):
                            NativeMethods.ConsumerBeginningOffsetsWithTimeoutCb(
                                _handle, list, ms, IntPtr.Zero, ConsumerCompletion.Pointer, opaque);
                            break;
                        case (true, null):
                            NativeMethods.ConsumerBeginningOffsetsCb(_handle, list, IntPtr.Zero, ConsumerCompletion.Pointer, opaque);
                            break;
                        case (false, long ms):
                            NativeMethods.ConsumerEndOffsetsWithTimeoutCb(
                                _handle, list, ms, IntPtr.Zero, ConsumerCompletion.Pointer, opaque);
                            break;
                        default:
                            NativeMethods.ConsumerEndOffsetsCb(_handle, list, IntPtr.Zero, ConsumerCompletion.Pointer, opaque);
                            break;
                    }
                }),
            beginning ? AsyncOperation.BeginningOffsets : AsyncOperation.EndOffsets,
            cancellationToken);

    private Task<IReadOnlyList<PartitionInfo>> SubmitPartitionsFor(
        string topic,
        long? timeoutMs,
        CancellationToken cancellationToken) =>
        Finish(
            Submit(
                cancellationToken,
                (list, _) => PartitionInfoListMarshal.CopyOutAndDestroy(list),
                (arguments, opaque) =>
                {
                    IntPtr utf8 = arguments.Utf8(topic);
                    if (timeoutMs is long ms)
                    {
                        NativeMethods.ConsumerPartitionsForWithTimeoutCb(
                            _handle, utf8, ms, IntPtr.Zero, ConsumerCompletion.Pointer, opaque);
                    }
                    else
                    {
                        NativeMethods.ConsumerPartitionsForCb(_handle, utf8, IntPtr.Zero, ConsumerCompletion.Pointer, opaque);
                    }
                }),
            AsyncOperation.PartitionsFor,
            cancellationToken);

    private Task<IReadOnlyDictionary<string, IReadOnlyList<PartitionInfo>>> SubmitListTopics(
        long? timeoutMs,
        CancellationToken cancellationToken) =>
        Finish(
            Submit(
                cancellationToken,
                (map, _) => TopicPartitionInfoMapMarshal.CopyOutAndDestroy(map),
                (_, opaque) =>
                {
                    if (timeoutMs is long ms)
                    {
                        NativeMethods.ConsumerListTopicsWithTimeoutCb(_handle, ms, IntPtr.Zero, ConsumerCompletion.Pointer, opaque);
                    }
                    else
                    {
                        NativeMethods.ConsumerListTopicsCb(_handle, IntPtr.Zero, ConsumerCompletion.Pointer, opaque);
                    }
                }),
            AsyncOperation.ListTopics,
            cancellationToken);

    private ValueTask StartClose(CloseOptions? option, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return new ValueTask(Task.FromCanceled(cancellationToken));
        }

        if (_tornDown)
        {
            return default;
        }

        if (_pump is null || _reporter.InCallback)
        {
            try
            {
                if (option is null)
                {
                    CloseSync();
                }
                else
                {
                    CloseSync(option);
                }

                return default;
            }
            catch (Exception e)
            {
                return new ValueTask(Task.FromException(e));
            }
        }

        int thread = CurrentThreadNumber();
        try
        {
            ThrowIfHeldByAnotherThread(thread);
        }
        catch (Exception e)
        {
            return new ValueTask(Task.FromException(e));
        }

        return new ValueTask(CloseAsync(option, thread, cancellationToken));
    }

    // A routed call blocks; its Task comes back completed, or faulted with the handle's error. The token is checked
    // before the call only, as nothing interrupts a handle op.
    private Task RouteAsync(CancellationToken cancellationToken, Action<NativeConsumerHandle> call) =>
        RouteAsync(cancellationToken, handle =>
        {
            call(handle);
            return true;
        });

    private Task<T> RouteAsync<T>(CancellationToken cancellationToken, Func<NativeConsumerHandle, T> call)
    {
        ThrowIfClosed();
        cancellationToken.ThrowIfCancellationRequested();
        int owner = EnterUse();
        try
        {
            T result;
            try
            {
                result = call(CallbackHandle());
            }
            catch (Exception exception)
            {
                return Task.FromException<T>(exception);
            }

            return Task.FromResult(result);
        }
        finally
        {
            ExitUse(owner);
        }
    }

    private ConsumerCompletion<T> Submit<T>(
        CancellationToken cancellationToken,
        Func<IntPtr, long, T> convert,
        Action<NativeCallArguments, IntPtr> submit,
        Action<IntPtr>? settle = null,
        UseKind kind = UseKind.Owned,
        bool refusesOtherThreads = false,
        bool atPoll = false,
        bool subscribes = false)
    {
        ThrowIfClosed();
        cancellationToken.ThrowIfCancellationRequested();
        ThrowKeptForTheNextCall(atPoll);
        int owner = EnterUse(kind);
        if (refusesOtherThreads)
        {
            RefuseOtherThreads(true);
        }

        object? subscribing = null;
        try
        {
            if (subscribes)
            {
                subscribing = BeginSubscribe();
                settle = EndingTheSubscribe(settle, subscribing);
            }

            ConsumerCompletion<T> completion = Start(convert, submit, settle);
            completion.UseOwner = owner;
            completion.RefusesOtherThreads = refusesOtherThreads;
            return completion;
        }
        catch
        {
            EndSubscribe(subscribing);
            EndUse(owner, refusesOtherThreads);
            throw;
        }
    }

    private object BeginSubscribe()
    {
        object subscribing = new object();
        if (Interlocked.CompareExchange(ref _subscribeInFlight, subscribing, null) is not null)
        {
            throw new ConcurrentModificationException(ConcurrentAccessMessage);
        }

        return subscribing;
    }

    private void EndSubscribe(object? subscribing)
    {
        if (subscribing is not null)
        {
            Interlocked.CompareExchange(ref _subscribeInFlight, null, subscribing);
        }
    }

    private Action<IntPtr> EndingTheSubscribe(Action<IntPtr>? settle, object subscribing) => error =>
    {
        try
        {
            settle?.Invoke(error);
        }
        finally
        {
            EndSubscribe(subscribing);
        }
    };

    private static ConsumerCompletion<T> Start<T>(
        Func<IntPtr, long, T> convert,
        Action<NativeCallArguments, IntPtr> submit,
        Action<IntPtr>? settle)
    {
        ConsumerCompletion<T> completion = new ConsumerCompletion<T>(convert, settle)
        {
            Again = () => Start(convert, submit, settle),
        };
        IntPtr opaque = completion.Root();
        try
        {
            using NativeCallArguments arguments = new NativeCallArguments();
            submit(arguments, opaque);
        }
        catch
        {
            ConsumerCompletion.Abandon(opaque);
            throw;
        }

        return completion;
    }

    private async Task<T> Finish<T>(
        ConsumerCompletion<T> completion,
        AsyncOperation operation,
        CancellationToken cancellationToken)
    {
        try
        {
            T result;
            try
            {
                result = await Outcome(completion, operation, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception) when (_reporter.HasKeptCallbacks)
            {
                await ThrowKeptError(cancellationToken).ConfigureAwait(false);
                throw;
            }

            if (_reporter.HasKeptCallbacks)
            {
                await ThrowKeptError(cancellationToken).ConfigureAwait(false);
            }

            cancellationToken.ThrowIfCancellationRequested();
            return result;
        }
        finally
        {
            EndUse(completion.UseOwner, completion.RefusesOtherThreads);
        }
    }

    // The first exception of the async commit callbacks kept during the call wins over the call's own outcome and is
    // thrown as is; a cancelled call keeps it for the next call, as a Poll does.
    private async Task ThrowKeptError(CancellationToken cancellationToken)
    {
        await _reporter.WhenKeptCallbacksEnd().ConfigureAwait(false);
        Exception? error = _reporter.TakeKeptError();
        if (error is null)
        {
            return;
        }

        if (cancellationToken.IsCancellationRequested)
        {
            _reporter.KeepForTheNextCall(error);
            return;
        }

        ExceptionDispatchInfo.Capture(error).Throw();
    }

    private async Task KeepKeptError()
    {
        await _reporter.WhenKeptCallbacksEnd().ConfigureAwait(false);
        _reporter.KeepForTheNextCall(_reporter.TakeKeptError());
    }

    private void ThrowKeptForTheNextCall(bool atPoll)
    {
        if (_reporter.InCallback)
        {
            return;
        }

        Exception? error = _reporter.TakeKeptForTheNextCall();
        if (error is null)
        {
            return;
        }

        if (atPoll)
        {
            throw KafkaException.WrapAtPoll(error);
        }

        ExceptionDispatchInfo.Capture(error).Throw();
    }

    private void EndUse(int owner, bool refusedOtherThreads)
    {
        if (refusedOtherThreads)
        {
            RefuseOtherThreads(false);
        }

        ExitUse(owner);
    }

    private async Task<T> Outcome<T>(
        ConsumerCompletion<T> completion,
        AsyncOperation operation,
        CancellationToken cancellationToken)
    {
        bool wakeable = IsWakeable(operation);
        while (true)
        {
            using (WakeOnCancel(completion, wakeable, cancellationToken))
            {
                try
                {
                    T result = await completion.Result.ConfigureAwait(false);
                    if (wakeable)
                    {
                        _ = OwnWakeOutcome(completion.OwnWakeMark, woken: false, ending: false);
                    }

                    return result;
                }
                catch (Exception)
                {
                    bool ending = cancellationToken.IsCancellationRequested;
                    bool woken = completion.ErrorCode == WakeupCode;
                    if (!wakeable || !OwnWakeOutcome(completion.OwnWakeMark, woken, ending))
                    {
                        if (ending)
                        {
                            throw new OperationCanceledException(cancellationToken);
                        }

                        throw;
                    }
                }
            }

            completion = completion.Again!();
        }
    }

    // The wakeup is sent from the drain thread after a drain, so an operation whose completion was already queued
    // when the token fired is seen as finished and leaves no wakeup armed.
    private CancellationTokenRegistration WakeOnCancel(
        ConsumerCompletion completion,
        bool wakeable,
        CancellationToken cancellationToken)
    {
        if (!wakeable || !cancellationToken.CanBeCanceled)
        {
            return default;
        }

        return cancellationToken.Register(() => _pump!.PostAfterDrain(() =>
        {
            if (!completion.HasArrived)
            {
                completion.OwnWakeMark = OwnWake();
            }
        }));
    }

    // The records are deserialized after the poll's use has ended, so a deserializer may dispose the consumer, and
    // the seeks back take one use of their own. Once the token has fired the poll ends canceled whatever it returned,
    // so its records are dropped and every partition is sought back to its first record, as a failed deserialization
    // seeks back to the first record not returned. Two built-in deserializers copy the batch out as a synchronous
    // consumer does, with nothing awaited per record; any other pair is awaited one record at a time.
    // A mock's poll passes `slots` and no deserializer calls: its records are resolved, not deserialized, and
    // before the poll's use ends, so a close or a dispose from another thread clears `slots` only after this batch
    // has left it. Resolving runs no user code. A mock batch is never dropped: the C mock removes the records it
    // delivers, as Java's MockConsumer.poll does, so a dropped batch could not be delivered again after a seek back.
    // Cancellation is cooperative, and a poll that already has its records completes with them; it ends canceled
    // only when the token ended it before the C mock delivered any record.
    private async Task<ConsumerRecords<TKey, TValue>> CompletePoll<TKey, TValue>(
        ConsumerCompletion<IntPtr> completion,
        AsyncDeserializerCall<TKey>? key,
        AsyncDeserializerCall<TValue>? value,
        MockRecordSlots<TKey, TValue>? slots,
        CancellationToken cancellationToken)
    {
        IntPtr records;
        ConsumerRecords<TKey, TValue>? copied = null;
        ExceptionDispatchInfo? resolveFailure = null;
        try
        {
            try
            {
                records = await Outcome(completion, AsyncOperation.Poll, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception) when (_reporter.HasKeptCallbacks)
            {
                await KeepKeptError().ConfigureAwait(false);
                throw;
            }

            if (_reporter.HasKeptCallbacks)
            {
                await KeepKeptError().ConfigureAwait(false);
            }

            HoldRecords();
            if (slots is not null)
            {
                try
                {
                    copied = ConsumerRecordsMarshal.CopyOut(records, slots);
                }
                catch (Exception exception)
                {
                    // Thrown once the records are released below.
                    resolveFailure = ExceptionDispatchInfo.Capture(exception);
                }
            }
        }
        finally
        {
            ExitUse(completion.UseOwner);
        }

        RecordDeserializationException? error = null;
        IReadOnlyList<KeyValuePair<TopicPartition, long>> rewind = Array.Empty<KeyValuePair<TopicPartition, long>>();
        IReadOnlyList<KeyValuePair<TopicPartition, long>>? dropped = null;
        SafeConsumerRecordsHandle? batch = null;
        AsyncCopyOut<TKey, TValue>? awaited = null;
        try
        {
            if (!cancellationToken.IsCancellationRequested && slots is null)
            {
                if (key!.Inner is null || value!.Inner is null)
                {
                    awaited = new AsyncCopyOut<TKey, TValue>();
                    await ConsumerRecordsMarshal.CopyOutAsync(records, key, value!, awaited, cancellationToken)
                        .ConfigureAwait(false);
                    copied = awaited.Records;
                    error = awaited.Error;
                    rewind = awaited.Rewind;
                }
                else if (key.InnerWithMemory is null && value.InnerWithMemory is null)
                {
                    copied = ConsumerRecordsMarshal.CopyOut(
                        records, key.Inner, key.InnerWithHeaders, value.Inner, value.InnerWithHeaders, out error,
                        out rewind);
                }
                else
                {
                    copied = ConsumerRecordsMarshal.CopyOut(
                        records, key.Inner, key.InnerWithHeaders, key.InnerWithMemory, value.Inner,
                        value.InnerWithHeaders, value.InnerWithMemory, ref batch, out error, out rewind);
                }
            }

            if (cancellationToken.IsCancellationRequested && slots is null)
            {
                dropped = ConsumerRecordsMarshal.FirstPositions(records);
            }
        }
        finally
        {
            await ReleaseRecordsAsync(records, batch ?? awaited?.Batch).ConfigureAwait(false);
        }

        resolveFailure?.Throw();

        // A mock poll the token ended with no record delivered: nothing is lost by ending it canceled.
        if (slots is not null && cancellationToken.IsCancellationRequested && copied!.Count() == 0)
        {
            throw new OperationCanceledException(cancellationToken);
        }

        if (dropped is not null)
        {
            await SeekBackAsync(dropped, completion.UseOwner).ConfigureAwait(false);
            throw new OperationCanceledException(cancellationToken);
        }

        if (error is not null)
        {
            await SeekBackAsync(rewind, completion.UseOwner).ConfigureAwait(false);
            if (copied!.Count() == 0)
            {
                throw error;
            }
        }

        return copied!;
    }

    // The seeks back are one use of the poll's thread, after the poll's use, whichever thread they run on.
    private async Task SeekBackAsync(IReadOnlyList<KeyValuePair<TopicPartition, long>> positions, int pollOwner)
    {
        if (positions.Count == 0)
        {
            return;
        }

        int owner;
        try
        {
            owner = EnterUse(pollOwner == 0 ? UseKind.Unowned : UseKind.Owned, pollOwner);
        }
        catch (Exception exception)
        {
            TraceSeekBackFailures(positions, exception);
            return;
        }

        try
        {
            foreach (KeyValuePair<TopicPartition, long> position in positions)
            {
                try
                {
                    ConsumerCompletion<bool> completion = Start(
                        s_void,
                        (arguments, opaque) => NativeMethods.ConsumerSeekWithOffsetCb(
                            _handle,
                            arguments.TopicPartition(position.Key.Topic(), position.Key.Partition()),
                            position.Value,
                            IntPtr.Zero,
                            ConsumerCompletion.Void,
                            opaque),
                        settle: null);
                    await completion.Result.ConfigureAwait(false);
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

    private async Task CloseAsync(CloseOptions? option, int thread, CancellationToken cancellationToken)
    {
        try
        {
            await CloseOnceAsync(option, thread).ConfigureAwait(false);
        }
        catch (Exception) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }

        cancellationToken.ThrowIfCancellationRequested();
    }

    private async Task CloseOnceAsync(CloseOptions? option, int thread)
    {
        IntPtr options = option is null ? IntPtr.Zero : NewCloseOptions(option);
        try
        {
            await _closeGate.WaitAsync().ConfigureAwait(false);
            bool tornDownBefore = _tornDown;
            try
            {
                if (!TryBeginExplicitClose(thread))
                {
                    return;
                }

                Exception? kept = _reporter.TakeKeptForTheNextCall();
                try
                {
                    IntPtr error = await CloseOnThePumpAsync(options).ConfigureAwait(false);
                    try
                    {
                        ReopenIfRefused(ref error);
                    }
                    catch
                    {
                        _reporter.KeepForTheNextCall(kept);
                        throw;
                    }

                    await _uses.WhenNone().ConfigureAwait(false);
                    await _reporter.WhenKeptCallbacksEnd().ConfigureAwait(false);
                    Exception? keptDuringTheClose = _reporter.TakeKeptError();
                    TearDownThenThrow(ref error, kept ?? keptDuringTheClose);
                }
                finally
                {
                    EndExplicitClose();
                }
            }
            finally
            {
                await ReleaseTheGateThenDisposeTheDeserializersAsync(tornDownBefore).ConfigureAwait(false);
            }
        }
        finally
        {
            DestroyCloseOptions(options);
        }
    }

    private async Task DisposeOnThePumpAsync()
    {
        await _closeGate.WaitAsync().ConfigureAwait(false);
        bool tornDownBefore = _tornDown;
        try
        {
            if (!TryBeginClose())
            {
                return;
            }

            try
            {
                WakeForTheDispose(waking: true);
                try
                {
                    await _uses.WhenNone().ConfigureAwait(false);
                }
                finally
                {
                    WakeForTheDispose(waking: false);
                }

                FreeError(await CloseOnThePumpAsync(IntPtr.Zero).ConfigureAwait(false));
            }
            catch (Exception)
            {
                // Dispose does not throw; Close reports the same error.
            }

            await _reporter.WhenKeptCallbacksEnd().ConfigureAwait(false);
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
            await ReleaseTheGateThenDisposeTheDeserializersAsync(tornDownBefore).ConfigureAwait(false);
        }
    }

    private IntPtr CloseOnThePump()
    {
        Completion<IntPtr> closed = new Completion<IntPtr>(FreeError);
        SubmitClose(IntPtr.Zero, closed.Complete);
        _ = closed.Wait(Timeout.InfiniteTimeSpan, out IntPtr error);
        return error;
    }

    private async Task<IntPtr> CloseOnThePumpAsync(IntPtr options)
    {
        AsyncCompletion<IntPtr> closed = new AsyncCompletion<IntPtr>(FreeError);
        SubmitClose(options, closed.Complete);
        _ = await closed.Wait(Timeout.InfiniteTimeSpan, CancellationToken.None).ConfigureAwait(false);
        return closed.Payload;
    }

    private void SubmitClose(IntPtr options, Action<IntPtr> complete)
    {
        IntPtr opaque = GCHandle.ToIntPtr(GCHandle.Alloc(complete));
        try
        {
            if (options == IntPtr.Zero)
            {
                NativeMethods.ConsumerCloseCb(_handle, IntPtr.Zero, s_closed, opaque);
            }
            else
            {
                NativeMethods.ConsumerCloseWithOptionsCb(_handle, options, IntPtr.Zero, s_closed, opaque);
            }
        }
        catch
        {
            GCHandle.FromIntPtr(opaque).Free();
            throw;
        }
    }
}
