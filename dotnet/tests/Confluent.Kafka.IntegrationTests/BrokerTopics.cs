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

using System.Collections.Generic;
using System.Threading.Tasks;

using Confluent.Kafka.Admin;
using Confluent.Kafka.Performance.Tests;

namespace Confluent.Kafka.IntegrationTests;

/// <summary>Topic administration for the broker-backed tests, through the binding's own admin client.</summary>
internal static class BrokerTopics
{
    internal static async Task CreateTopicAsync(this KafkaBrokerFixture broker, string topic, int partitions)
    {
        await using IAsyncAdmin admin = CreateAdmin(broker);
        await admin.CreateTopics(new[] { new NewTopic(topic, partitions, 1) }).All().Get();
    }

    internal static async Task AddPartitionsAsync(this KafkaBrokerFixture broker, string topic, int partitions)
    {
        await using IAsyncAdmin admin = CreateAdmin(broker);
        await admin.CreatePartitions(new Dictionary<string, NewPartitions>
        {
            [topic] = NewPartitions.IncreaseTo(partitions),
        }).All().Get();
    }

    private static IAsyncAdmin CreateAdmin(KafkaBrokerFixture broker) =>
        IAsyncAdmin.Create(new Dictionary<string, object?> { ["bootstrap.servers"] = broker.BootstrapServers });
}
