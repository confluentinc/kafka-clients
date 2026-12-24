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
using System.IO;

using Xunit;

namespace Confluent.Kafka.Performance.Tests;

/// <summary>
/// The settings the C and Rust harnesses share with this one: <c>SOCKET_BUFFER_BYTES</c>, the capped message pool,
/// <c>AUTO_OFFSET_RESET</c> and <c>CLIENT_CONFIG_FILE</c>.
/// </summary>
[Collection(PerfEngineCollection.Name)]
public sealed class HarnessSettingsTests
{
    // Temporary: unset reads as the operating system's sizes, for the cloud runs. Setting the variable to an empty string
    // in-process deletes it, so the empty case, which keeps the client's defaults, is not testable here.
    [Fact]
    public void SocketBufferBytes_Unset_IsTheOperatingSystemSize()
    {
        Apply(new Dictionary<string, string>(StringComparer.Ordinal));
        Assert.Equal(-1, PerfEnv.SocketBufferBytes());
    }

    [Theory]
    [InlineData("-1", -1)]
    [InlineData("0", 0)]
    [InlineData("131072", 131072)]
    public void SocketBufferBytes_ReadsTheOperatingSystemSizeOrAByteCount(string value, int expected)
    {
        Apply(new Dictionary<string, string>(StringComparer.Ordinal) { ["SOCKET_BUFFER_BYTES"] = value });
        Assert.Equal(expected, PerfEnv.SocketBufferBytes());
    }

    [Theory]
    [InlineData("-2")]
    [InlineData("abc")]
    [InlineData("4294967296")]
    public void SocketBufferBytes_RefusesAnythingElse(string value)
    {
        Apply(new Dictionary<string, string>(StringComparer.Ordinal) { ["SOCKET_BUFFER_BYTES"] = value });
        ArgumentException e = Assert.Throws<ArgumentException>(() => PerfEnv.SocketBufferBytes());
        Assert.Equal($"SOCKET_BUFFER_BYTES must be -1 or a byte count, got '{value}'", e.Message);
    }

    [Theory]
    [InlineData(0, 1024, MessageGenerator.DefaultCount)]
    [InlineData(0, 0, MessageGenerator.DefaultCount)]
    [InlineData(0, 1_000_000, 67)]
    [InlineData(100, 999_900, 67)]
    [InlineData(0, 128 * 1024 * 1024, 1)]
    public void CountFor_CapsThePoolAt64MiB(int keySize, int valueSize, int expected)
    {
        int count = MessageGenerator.CountFor(keySize, valueSize);
        Assert.Equal(expected, count);
        Assert.True(count == 1 || (long)count * (keySize + valueSize) <= MessageGenerator.MaxPoolBytes);
    }

    [Fact]
    public void AutoOffsetReset_DefaultsToLatest()
    {
        Apply(new Dictionary<string, string>(StringComparer.Ordinal));
        ConsumerBenchmarkConfig config = ConsumerBenchmarkConfig.FromEnv();

        Assert.Equal("latest", config.AutoOffsetReset);
        Assert.False(config.ReadsBacklog);
    }

    [Fact]
    public void AutoOffsetReset_Earliest_ReadsTheBacklog()
    {
        Apply(new Dictionary<string, string>(StringComparer.Ordinal) { ["AUTO_OFFSET_RESET"] = "earliest" });
        ConsumerBenchmarkConfig config = ConsumerBenchmarkConfig.FromEnv();

        Assert.Equal("earliest", config.AutoOffsetReset);
        Assert.True(config.ReadsBacklog);
    }

    [Fact]
    public void AutoOffsetReset_RefusesAnythingElse()
    {
        Apply(new Dictionary<string, string>(StringComparer.Ordinal) { ["AUTO_OFFSET_RESET"] = "none" });
        ArgumentException e = Assert.Throws<ArgumentException>(() => ConsumerBenchmarkConfig.FromEnv());
        Assert.Equal("AUTO_OFFSET_RESET must be latest or earliest; got 'none'", e.Message);
    }

    [Fact]
    public void ClientConfigFromFile_Unset_IsEmpty()
    {
        Apply(new Dictionary<string, string>(StringComparer.Ordinal));
        Assert.Empty(PerfEnv.ClientConfigFromFile());
    }

    [Fact]
    public void ClientConfigFromFile_ReadsKeyValueLines_SkippingBlanksAndComments()
    {
        string path = Path.GetTempFileName();
        try
        {
            File.WriteAllLines(path, new[]
            {
                "# librdkafka settings",
                "check.crcs=true",
                string.Empty,
                "! another comment",
                "  fetch.queue.backoff.ms = 10  ",
                "sasl.jaas.config=a=b",
            });
            Apply(new Dictionary<string, string>(StringComparer.Ordinal) { ["CLIENT_CONFIG_FILE"] = path });

            Assert.Equal(
                new[]
                {
                    new KeyValuePair<string, string>("check.crcs", "true"),
                    new KeyValuePair<string, string>("fetch.queue.backoff.ms", "10"),
                    new KeyValuePair<string, string>("sasl.jaas.config", "a=b"),
                },
                PerfEnv.ClientConfigFromFile());
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public void ClientConfigFromFile_RefusesALineWithoutAKey()
    {
        string path = Path.GetTempFileName();
        try
        {
            File.WriteAllLines(path, new[] { "=value" });
            Apply(new Dictionary<string, string>(StringComparer.Ordinal) { ["CLIENT_CONFIG_FILE"] = path });

            ArgumentException e = Assert.Throws<ArgumentException>(() => PerfEnv.ClientConfigFromFile());
            Assert.Equal("CLIENT_CONFIG_FILE: expected key=value, got '=value'", e.Message);
        }
        finally
        {
            File.Delete(path);
        }
    }

    private static void Apply(IReadOnlyDictionary<string, string> values) => PerfEngineFixture.Apply(values);
}
