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
using System.Diagnostics;
using System.Threading.Tasks;

using Confluent.Kafka.Admin;
using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Errors;
using Confluent.Kafka.Performance.Tests;

namespace Confluent.Kafka.IntegrationTests;

/// <summary>Topic administration for the broker-backed tests, through the binding's own admin client.</summary>
internal static class BrokerTopics
{
    internal static async Task CreateTopicAsync(this KafkaBrokerFixture broker, string topic, int partitions)
    {
        await using IAsyncAdmin admin = CreateAdmin(broker);
        await admin.CreateTopics(new[] { new NewTopic(topic, partitions, 1) }).All().Get();
        await WaitForPartitionLeadersAsync(admin, topic, partitions);
    }

    internal static async Task AddPartitionsAsync(this KafkaBrokerFixture broker, string topic, int partitions)
    {
        await using IAsyncAdmin admin = CreateAdmin(broker);
        await admin.CreatePartitions(new Dictionary<string, NewPartitions>
        {
            [topic] = NewPartitions.IncreaseTo(partitions),
        }).All().Get();
        await WaitForPartitionLeadersAsync(admin, topic, partitions);
    }

    // Waits until the leader of each partition serves it. The controller answers before the broker has applied its
    // leadership. An idempotent producer that sends in between can have its first batch refused with
    // NOT_LEADER_OR_FOLLOWER and the next one accepted; the broker then answers every retry of the first with
    // OUT_OF_ORDER_SEQUENCE_NUMBER, until it expires. ListOffsets meets the same leader check as a produce and writes
    // nothing. It retries while a partition has no leader, but not while the broker does not know the topic yet.
    private static async Task WaitForPartitionLeadersAsync(IAsyncAdmin admin, string topic, int partitions)
    {
        var latest = new Dictionary<TopicPartition, OffsetSpec>();
        for (int partition = 0; partition < partitions; partition++)
        {
            latest[new TopicPartition(topic, partition)] = OffsetSpec.Latest();
        }

        var waited = Stopwatch.StartNew();
        while (true)
        {
            try
            {
                await admin.ListOffsets(latest).All().Get();
                return;
            }
            catch (ExecutionException e)
                when (e.InnerException is UnknownTopicOrPartitionException && waited.Elapsed < TimeSpan.FromSeconds(30))
            {
                await Task.Delay(50);
            }
        }
    }

    private static IAsyncAdmin CreateAdmin(KafkaBrokerFixture broker) =>
        IAsyncAdmin.Create(new Dictionary<string, object?> { ["bootstrap.servers"] = broker.BootstrapServers });
}
