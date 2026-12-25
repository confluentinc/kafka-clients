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

using Xunit;

namespace Confluent.Kafka.Performance.Tests;

/// <summary>
/// <c>SOCKET_BUFFER_BYTES</c>, the producer's socket buffers: <c>-1</c> or a positive byte count, unset or empty for
/// the client's defaults.
/// </summary>
[Collection(PerfEngineCollection.Name)]
public sealed class HarnessSettingsTests
{
    [Fact]
    public void SocketBufferBytes_UnsetOrEmpty_KeepsTheClientDefaults()
    {
        Apply(new Dictionary<string, string>(StringComparer.Ordinal));
        Assert.Null(PerfEnv.SocketBufferBytes());

        Apply(new Dictionary<string, string>(StringComparer.Ordinal) { ["SOCKET_BUFFER_BYTES"] = string.Empty });
        Assert.Null(PerfEnv.SocketBufferBytes());
    }

    [Theory]
    [InlineData("-1", -1)]
    [InlineData("131072", 131072)]
    public void SocketBufferBytes_ReadsTheOperatingSystemSizeOrAByteCount(string value, int expected)
    {
        Apply(new Dictionary<string, string>(StringComparer.Ordinal) { ["SOCKET_BUFFER_BYTES"] = value });
        Assert.Equal(expected, PerfEnv.SocketBufferBytes());
    }

    [Theory]
    [InlineData("0")]
    [InlineData("-2")]
    [InlineData("abc")]
    [InlineData("4294967296")]
    public void SocketBufferBytes_RefusesAnythingElse(string value)
    {
        Apply(new Dictionary<string, string>(StringComparer.Ordinal) { ["SOCKET_BUFFER_BYTES"] = value });
        ArgumentException e = Assert.Throws<ArgumentException>(() => PerfEnv.SocketBufferBytes());
        Assert.Equal($"SOCKET_BUFFER_BYTES must be -1 or a positive byte count, got '{value}'", e.Message);
    }

    private static void Apply(IReadOnlyDictionary<string, string> values) => PerfEngineFixture.Apply(values);
}
