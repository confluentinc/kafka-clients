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
using System.Runtime.InteropServices;

using Confluent.Kafka.Admin;
using Confluent.Kafka.Common;
using Confluent.Kafka.Internal.Interop;

namespace Confluent.Kafka.Internal;

/// <summary>
/// A native <c>CreateTopicsResult_t</c>: its per-topic <c>values()</c> futures, and each per-topic getter's future read
/// from the C accessor when asked, linked to the topic's future; the accessor's future fails for a topic not in the request.
/// </summary>
internal sealed class CreateTopicsRefinements
{
    private static readonly Func<IntPtr, Config> s_copyOutConfig = ConfigEntriesMarshal.CopyOut;

    private static readonly Func<IntPtr, Uuid> s_copyOutUuid = UuidMarshal.CopyOut;

    private static readonly Func<IntPtr, int> s_readInt32 = static value => Marshal.ReadInt32(value);

    internal CreateTopicsRefinements(
        SafeAdminResultHandle result, IReadOnlyDictionary<string, IKafkaFutureImpl<object?>> values, AdminFlavour flavour)
    {
        Result = result;
        Values = values;
        Flavour = flavour;
    }

    internal SafeAdminResultHandle Result { get; }

    internal IReadOnlyDictionary<string, IKafkaFutureImpl<object?>> Values { get; }

    internal AdminFlavour Flavour { get; }

    internal IKafkaFutureImpl<Config> Config(string topic) =>
        Refine(topic, NativeMethods.CreateTopicsResultConfig, s_copyOutConfig);

    internal IKafkaFutureImpl<Uuid> TopicId(string topic) =>
        Refine(topic, NativeMethods.CreateTopicsResultTopicId, s_copyOutUuid);

    internal IKafkaFutureImpl<int> NumPartitions(string topic) =>
        Refine(topic, NativeMethods.CreateTopicsResultNumPartitions, s_readInt32);

    internal IKafkaFutureImpl<int> ReplicationFactor(string topic) =>
        Refine(topic, NativeMethods.CreateTopicsResultReplicationFactor, s_readInt32);

    private IKafkaFutureImpl<T> Refine<T>(
        string topic, NativeAdminClient.KeyedResultFuture accessor, Func<IntPtr, T> convert)
    {
        if (topic is null)
        {
            throw new ArgumentNullException(nameof(topic));
        }

        NativeStrings.Validate(topic, NativeStrings.InvalidAdminStringMessage, nameof(topic));
        IntPtr future;
        using (Utf8Marshal.PinnedUtf8String name = Utf8Marshal.Pin(topic))
        {
            future = NativeAdminClient.CallAccessor(Result, accessor, name.Pointer);
        }

        IKafkaFutureImpl<T> source = NativeFutureSource<T>.Start(SafeKafkaFutureHandle.Owned(future), convert, Flavour, Result.Client);
        if (!Values.TryGetValue(topic, out IKafkaFutureImpl<object?>? key))
        {
            return source;
        }

        IKafkaFutureImpl<T> linked = source.ThenApplyFunc(static value => value);
        key.AddListener(_ =>
        {
            if (key.IsCancelled() && key.Failure is { } cancellation)
            {
                linked.Propagate(cancellation);
            }
        });
        return linked;
    }
}
