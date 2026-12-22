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
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Testserver;

using Grpc.Net.Client;

using Xunit;

namespace Confluent.Kafka.Performance.Tests;

/// <summary>
/// A single-node cluster of the Kafka test server (<c>tools/kafka-test-server</c>), for the perf smoke and the broker
/// integration tests, as Python's <c>kafka_broker</c>. It needs a JDK and the built server (<c>make test-server</c> in
/// the repository root), which it starts unless <c>KAFKA_TEST_SERVER_ADDRESS</c> (<c>host:port</c>) names a running one.
/// </summary>
public sealed class KafkaBrokerFixture : IAsyncLifetime
{
    // What the server prints, followed by its address, once it accepts calls.
    private const string Listening = "Kafka test server listening on ";

    // How long the server may take to start, and then the cluster: a hang fails the tests with a message instead of
    // holding them.
    private static readonly TimeSpan s_startTimeout = TimeSpan.FromSeconds(120);

    private static readonly TimeSpan s_exitTimeout = TimeSpan.FromSeconds(60);

    private Process? _server;
    private GrpcChannel? _channel;
    private Cluster? _cluster;
    private string? _bootstrapServers;

    /// <summary>The address of the broker's PLAINTEXT listener.</summary>
    public string BootstrapServers =>
        _bootstrapServers ?? throw new InvalidOperationException("The Kafka cluster is not started.");

    public async Task InitializeAsync()
    {
        string? address = Environment.GetEnvironmentVariable("KAFKA_TEST_SERVER_ADDRESS");
        if (string.IsNullOrEmpty(address))
        {
            address = await StartServerAsync().ConfigureAwait(false);
        }

        _channel = GrpcChannel.ForAddress("http://" + address);
        var request = new CreateClusterRequest
        {
            Brokers = 1,
            Controllers = 1,
            Combined = true,
            DisksPerBroker = 1,
            // What a single-node cluster needs besides the server's own defaults.
            ServerProperties =
            {
                ["transaction.state.log.replication.factor"] = "1",
                ["transaction.state.log.min.isr"] = "1",
                ["share.coordinator.state.topic.replication.factor"] = "1",
                ["share.coordinator.state.topic.min.isr"] = "1",
                ["group.initial.rebalance.delay.ms"] = "0",
            },
        };
        _cluster = await new KafkaClusterService.KafkaClusterServiceClient(_channel)
            .CreateClusterAsync(request, deadline: DateTime.UtcNow + s_startTimeout).ResponseAsync.ConfigureAwait(false);
        Listener listener = _cluster.Brokers[0].Listeners.First(each => each.Protocol == SecurityProtocol.Plaintext);
        _bootstrapServers = listener.Host + ":" + listener.Port.ToString(CultureInfo.InvariantCulture);
    }

    public async Task DisposeAsync()
    {
        try
        {
            if (_cluster is not null)
            {
                await new KafkaClusterService.KafkaClusterServiceClient(_channel)
                    .DestroyClusterAsync(new DestroyClusterRequest { Id = _cluster.Id }).ResponseAsync.ConfigureAwait(false);
            }
        }
        finally
        {
            _channel?.Dispose();
            if (_server is not null)
            {
                // The server exits when its standard input closes, so it also ends with a test process that crashes.
                _server.StandardInput.Close();
                try
                {
                    await _server.WaitForExitAsync().WaitAsync(s_exitTimeout).ConfigureAwait(false);
                }
                catch (System.TimeoutException)
                {
                    _server.Kill();
                    throw;
                }
                finally
                {
                    _server.Dispose();
                }
            }
        }
    }

    /// <summary>Runs a Kafka command line tool to its end, in a JVM of its own.</summary>
    public async Task RunToolAsync(string mainClass, params string[] args)
    {
        ToolResult result = await Tools().RunToolAsync(new RunToolRequest { MainClass = mainClass, Args = { args } })
            .ResponseAsync.ConfigureAwait(false);
        if (result.ExitCode != 0)
        {
            throw new InvalidOperationException(
                $"{mainClass} failed (exit code {result.ExitCode}): {result.Stdout.ToStringUtf8()}{result.Stderr.ToStringUtf8()}");
        }
    }

    /// <summary>
    /// Starts Kafka's <c>ProducerPerformance</c>, which writes records stamped with their creation time, without waiting
    /// for its end; the result is the id for <see cref="StopToolAsync"/>.
    /// </summary>
    public async Task<string> StartProducerPerformanceAsync(string topic, long numRecords, int recordSize, int throughput)
    {
        StartToolResponse started = await Tools().StartToolAsync(new RunToolRequest
        {
            MainClass = "org.apache.kafka.tools.ProducerPerformance",
            Args =
            {
                "--topic", topic,
                "--num-records", numRecords.ToString(CultureInfo.InvariantCulture),
                "--record-size", recordSize.ToString(CultureInfo.InvariantCulture),
                "--throughput", throughput.ToString(CultureInfo.InvariantCulture),
                "--producer-props", "bootstrap.servers=" + BootstrapServers, "acks=1",
            },
        }).ResponseAsync.ConfigureAwait(false);
        return started.Id;
    }

    /// <summary>Kills a started tool if it still runs, and returns its output.</summary>
    public async Task<string> StopToolAsync(string id)
    {
        ToolResult result = await Tools().StopToolAsync(new StopToolRequest { Id = id }).ResponseAsync.ConfigureAwait(false);
        return result.Stdout.ToStringUtf8() + result.Stderr.ToStringUtf8();
    }

    private KafkaToolService.KafkaToolServiceClient Tools() => new(_channel);

    private async Task<string> StartServerAsync()
    {
        string repository = RepositoryRoot();
        string install = Path.Combine(repository, "tools", "kafka-test-server", "build", "install", "kafka-test-server");
        if (!Directory.Exists(Path.Combine(install, "lib")))
        {
            throw new InvalidOperationException(
                $"The Kafka test server is not built: run `make test-server` in the repository root ({install} is missing).");
        }

        // On a disk: the system's temporary directory can be a small one in memory.
        string data = Path.Combine(repository, "rust", "target", "kafka-test-server");
        Directory.CreateDirectory(data);
        string log = Path.Combine(data, typeof(KafkaBrokerFixture).Assembly.GetName().Name + ".log");

        string? javaHome = Environment.GetEnvironmentVariable("JAVA_HOME");
        var startInfo = new ProcessStartInfo(string.IsNullOrEmpty(javaHome) ? "java" : Path.Combine(javaHome, "bin", "java"))
        {
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        startInfo.ArgumentList.Add("@" + Path.Combine(install, "server.args"));
        startInfo.ArgumentList.Add("-cp");
        startInfo.ArgumentList.Add(Path.Combine(install, "lib", "*"));
        startInfo.ArgumentList.Add("io.confluent.kafka.testserver.TestServer");
        startInfo.ArgumentList.Add("--data-dir");
        startInfo.ArgumentList.Add(data);

        _server = Process.Start(startInfo)!;
        _ = CopyToFileAsync(_server.StandardError, log);

        // Killing the server ends its output, and so the loop.
        using var startTimeout = new CancellationTokenSource(s_startTimeout);
        using CancellationTokenRegistration kill = startTimeout.Token.Register(_server.Kill);
        while (await _server.StandardOutput.ReadLineAsync().ConfigureAwait(false) is { } line)
        {
            if (line.StartsWith(Listening, StringComparison.Ordinal))
            {
                // Nothing else is expected there, but a full pipe would block the server.
                _ = _server.StandardOutput.BaseStream.CopyToAsync(Stream.Null);
                return line.Substring(Listening.Length).Trim();
            }
        }

        throw new InvalidOperationException(
            $"The Kafka test server did not start within {s_startTimeout.TotalSeconds} s, or exited; see {log}.");
    }

    private static async Task CopyToFileAsync(StreamReader reader, string path)
    {
        using FileStream file = new(path, FileMode.Create, FileAccess.Write, FileShare.ReadWrite, bufferSize: 0);
        await reader.BaseStream.CopyToAsync(file).ConfigureAwait(false);
    }

    private static string RepositoryRoot()
    {
        for (DirectoryInfo? directory = new(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (Directory.Exists(Path.Combine(directory.FullName, "tools", "kafka-test-server")))
            {
                return directory.FullName;
            }
        }

        throw new InvalidOperationException($"{AppContext.BaseDirectory} is not inside the repository.");
    }
}
