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
using System.Globalization;

using Xunit;

namespace Confluent.Kafka.Performance.Tests;

/// <summary>
/// The rate limiter (<c>LIMIT_RPS</c>, zero or less meaning max rate), as Python's <c>pacing_wait_s</c>: every
/// <c>max(floor(LIMIT_RPS / 1000), 1)</c> sends the sender sleeps until the cumulative deadline
/// <c>first send + sends / LIMIT_RPS</c>, and after the last send it waits for what the run still owes, off the
/// checkpoint.
/// </summary>
[Collection(PerfEngineCollection.Name)]
public sealed class PacingTests
{
    [Theory]
    [InlineData(500000, 500)]
    [InlineData(333333, 333)]
    [InlineData(2000, 2)]
    [InlineData(1999, 1)]
    [InlineData(5, 1)]
    [InlineData(1, 1)]
    public void Checkpoint_IsAThousandthOfTheRate_ButNeverBelowOne(int limitRps, long expected)
    {
        Apply(limitRps: limitRps.ToString(CultureInfo.InvariantCulture));

        ProducerBenchmarkConfig config = ProducerBenchmarkConfig.FromEnv();

        Assert.Equal(limitRps, config.LimitRps);
        Assert.Equal(expected, config.PacingCheckpoint);
    }

    [Fact]
    public void Limit_SetsTheMessageCount_ToRateTimesDuration()
    {
        Apply(limitRps: "1000", numMessages: "7", testDurationSeconds: "60");

        Assert.Equal(60_000L, ProducerBenchmarkConfig.FromEnv().NumMessages);
    }

    [Fact]
    public void Limit_MessageCount_IsComputedIn64Bits()
    {
        Apply(limitRps: "5000000", testDurationSeconds: "600");

        Assert.Equal(3_000_000_000L, ProducerBenchmarkConfig.FromEnv().NumMessages);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("0")]
    [InlineData("-5")]
    public void NoLimit_ZeroOrNegative_MeansMaxRate(string? limitRps)
    {
        Apply(limitRps: limitRps, numMessages: "123");

        ProducerBenchmarkConfig config = ProducerBenchmarkConfig.FromEnv();

        Assert.Null(config.LimitRps);
        Assert.Equal(0L, config.PacingCheckpoint);
        Assert.Equal(123L, config.NumMessages);
        Assert.Equal(0.0, ProducerBenchmark.PacingWaitSeconds(config, messagesSent: 100, elapsedSeconds: 0.0));
    }

    [Fact]
    public void Wait_IsOnlyAtACheckpoint_UntilTheCumulativeDeadline()
    {
        Apply(limitRps: "100000");
        ProducerBenchmarkConfig config = ProducerBenchmarkConfig.FromEnv();

        Assert.Equal(0.0, ProducerBenchmark.PacingWaitSeconds(config, messagesSent: 99, elapsedSeconds: 0.0));

        Assert.Equal(0.0005, ProducerBenchmark.PacingWaitSeconds(config, messagesSent: 100, elapsedSeconds: 0.0005), 9);

        Assert.True(ProducerBenchmark.PacingWaitSeconds(config, messagesSent: 200, elapsedSeconds: 0.0025) <= 0.0);

        Assert.Equal(0.0005, ProducerBenchmark.PacingWaitSeconds(config, messagesSent: 300, elapsedSeconds: 0.0025), 9);
    }

    [Fact]
    public void Wait_HonoursARateThatIsNotAMultipleOfAThousand()
    {
        Apply(limitRps: "333333");
        ProducerBenchmarkConfig config = ProducerBenchmarkConfig.FromEnv();

        Assert.Equal(333.0 / 333_333.0, ProducerBenchmark.PacingWaitSeconds(config, messagesSent: 333, elapsedSeconds: 0.0), 12);
    }

    [Fact]
    public void FinalWait_IsOffTheCheckpoint_ForWhatTheRunStillOwes()
    {
        Apply(limitRps: "100000");
        ProducerBenchmarkConfig config = ProducerBenchmarkConfig.FromEnv();

        Assert.Equal(0.0, ProducerBenchmark.PacingWaitSeconds(config, messagesSent: 150, elapsedSeconds: 0.001));

        Assert.Equal(0.0005, ProducerBenchmark.PacingWaitSeconds(config, messagesSent: 150, elapsedSeconds: 0.001, final: true), 9);

        Assert.True(ProducerBenchmark.PacingWaitSeconds(config, messagesSent: 150, elapsedSeconds: 0.002, final: true) <= 0.0);
    }

    [Fact]
    public void FinalWait_WithNoLimit_IsNone()
    {
        Apply(limitRps: null, numMessages: "150");

        Assert.Equal(0.0, ProducerBenchmark.PacingWaitSeconds(ProducerBenchmarkConfig.FromEnv(), messagesSent: 150, elapsedSeconds: 0.0, final: true));
    }

    private static void Apply(string? limitRps, string numMessages = "0", string testDurationSeconds = "600")
    {
        var values = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["NUM_MESSAGES"] = numMessages,
            ["TEST_DURATION_SECONDS"] = testDurationSeconds,
        };
        if (limitRps is not null)
        {
            values["LIMIT_RPS"] = limitRps;
        }

        PerfEngineFixture.Apply(values);
    }
}
