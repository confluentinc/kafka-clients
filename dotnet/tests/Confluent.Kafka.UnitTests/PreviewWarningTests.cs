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
using System.Globalization;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Admin;
using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Consumer;
using Confluent.Kafka.Internal;
using Confluent.Kafka.Producer;
using Xunit;

namespace Confluent.Kafka.UnitTests;

/// <summary>
/// A non-parallel xUnit collection for <see cref="PreviewWarningTests"/>, which change the process-wide
/// <see cref="Trace"/> listeners, standard error and the preview warning's switch.
/// </summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class PreviewWarningCollection
{
    internal const string Name = "preview-warning";
}

/// <summary>
/// Each Kafka client, blocking and async, writes the preview warning once each time one is created: to
/// <see cref="Trace"/>, as a warning, and to standard error when the application has no trace listener of its own.
/// The switch turns both off; a mock client, and a client whose creation fails, write none; a throwing
/// <see cref="TraceListener"/> or standard error does not fail the creation.
/// </summary>
[Collection(PreviewWarningCollection.Name)]
public sealed class PreviewWarningTests : IDisposable
{
    public const string KafkaProducerClient = "KafkaProducer";
    public const string AsyncKafkaProducerClient = "AsyncKafkaProducer";
    public const string KafkaConsumerClient = "KafkaConsumer";
    public const string AsyncKafkaConsumerClient = "AsyncKafkaConsumer";
    public const string KafkaAdminClientClient = "KafkaAdminClient";
    public const string AsyncKafkaAdminClientClient = "AsyncKafkaAdminClient";

    private const string Unreachable = "localhost:1";

    private static readonly TimeSpan s_deadline = TimeSpan.FromSeconds(30);

    private readonly bool _disabledBefore;

    public PreviewWarningTests()
    {
        _disabledBefore = AppContext.TryGetSwitch(PreviewWarning.DisableSwitchName, out bool disabled) && disabled;
        AppContext.SetSwitch(PreviewWarning.DisableSwitchName, false);
    }

    public static TheoryData<string> Clients => new TheoryData<string>
    {
        KafkaProducerClient,
        AsyncKafkaProducerClient,
        KafkaConsumerClient,
        AsyncKafkaConsumerClient,
        KafkaAdminClientClient,
        AsyncKafkaAdminClientClient,
    };

    public void Dispose() => AppContext.SetSwitch(PreviewWarning.DisableSwitchName, _disabledBefore);

    [Fact]
    public void Message_IsThePreviewNote()
    {
        Assert.Equal(
            "The .NET client is in preview and not yet recommended for production use. The public API is not stable "
            + "before the GA release and may change. We welcome your feedback while the design is still open",
            PreviewWarning.Message);
    }

    [Fact]
    public void DisableSwitchName_IsTheDocumentedOne()
    {
        Assert.Equal("Confluent.Kafka.DisablePreviewWarning", PreviewWarning.DisableSwitchName);
    }

    [Theory]
    [MemberData(nameof(Clients))]
    public async Task Create_WithAnApplicationListener_WritesTheWarningToTraceOnly(string client)
    {
        using var stderr = new StandardError();
        using var trace = new UnreachableProducers.TraceCapture(PreviewWarning.Message);

        await Constructs(client, Configs(client));

        Assert.Equal(new[] { (TraceEventType.Warning, PreviewWarning.Message) }, trace.Events());
        Assert.Equal(string.Empty, stderr.Text());
    }

    [Theory]
    [MemberData(nameof(Clients))]
    public async Task Create_WithNoApplicationListener_WritesTheWarningToStandardError(string client)
    {
        using var listeners = new DefaultListenerOnly();
        using var stderr = new StandardError();

        await Constructs(client, Configs(client));

        Assert.Equal(PreviewWarning.Message + Environment.NewLine, stderr.Text());
    }

    [Theory]
    [MemberData(nameof(Clients))]
    public async Task EachCreatedClient_WritesItsOwnPreviewWarning(string client)
    {
        using (var trace = new UnreachableProducers.TraceCapture(PreviewWarning.Message))
        {
            await Constructs(client, Configs(client));
            await Constructs(client, Configs(client));

            Assert.Equal(2, trace.Events().Count);
        }

        using var listeners = new DefaultListenerOnly();
        using var stderr = new StandardError();

        await Constructs(client, Configs(client));
        await Constructs(client, Configs(client));

        Assert.Equal(PreviewWarning.Message + Environment.NewLine + PreviewWarning.Message + Environment.NewLine, stderr.Text());
    }

    [Theory]
    [MemberData(nameof(Clients))]
    public async Task Disabled_WritesNoPreviewWarning(string client)
    {
        AppContext.SetSwitch(PreviewWarning.DisableSwitchName, true);

        using (var trace = new UnreachableProducers.TraceCapture(PreviewWarning.Message))
        {
            await Constructs(client, Configs(client));

            Assert.Empty(trace.Events());
        }

        using var listeners = new DefaultListenerOnly();
        using var stderr = new StandardError();

        await Constructs(client, Configs(client));

        Assert.Equal(string.Empty, stderr.Text());
    }

    [Theory]
    [MemberData(nameof(Clients))]
    public async Task FailedCreate_WritesNoPreviewWarning(string client)
    {
        Dictionary<string, object?> configs = Configs(client);
        configs.Remove("bootstrap.servers");

        using (var trace = new UnreachableProducers.TraceCapture(PreviewWarning.Message))
        {
            await Assert.ThrowsAnyAsync<KafkaException>(() => Constructs(client, configs));

            Assert.Empty(trace.Events());
        }

        using var listeners = new DefaultListenerOnly();
        using var stderr = new StandardError();

        await Assert.ThrowsAnyAsync<KafkaException>(() => Constructs(client, configs));

        Assert.Equal(string.Empty, stderr.Text());
    }

    [Theory]
    [MemberData(nameof(Clients))]
    public async Task ThrowingTraceListener_DoesNotFailCreate(string client)
    {
        using var throwing = new ThrowingTraceListener(PreviewWarning.Message);

        await Constructs(client, Configs(client));

        Assert.Equal(1, throwing.Throws);
    }

    [Theory]
    [MemberData(nameof(Clients))]
    public async Task ThrowingStandardError_DoesNotFailCreate(string client)
    {
        using var listeners = new DefaultListenerOnly();
        using var throwing = new ThrowingWriter();
        using var stderr = new StandardError(throwing);

        await Constructs(client, Configs(client));

        Assert.True(throwing.Writes > 0);
    }

    [Fact]
    public async Task DefaultListenerWithALogFile_IsAnApplicationListener()
    {
        string logFile = Path.Combine(Path.GetTempPath(), "preview-warning-" + Guid.NewGuid().ToString("N") + ".log");
        try
        {
            using (var listeners = new DefaultListenerOnly())
            using (var stderr = new StandardError())
            {
                listeners.Listener.LogFileName = logFile;

                await Constructs(KafkaProducerClient, Configs(KafkaProducerClient));

                Assert.Equal(string.Empty, stderr.Text());
            }

            Assert.Contains(PreviewWarning.Message, File.ReadAllText(logFile), StringComparison.Ordinal);
        }
        finally
        {
            File.Delete(logFile);
        }
    }

    [Fact]
    public async Task Mocks_WriteNoPreviewWarning()
    {
        using (var trace = new UnreachableProducers.TraceCapture(PreviewWarning.Message))
        {
            await CreateMocks();

            Assert.Empty(trace.Events());
        }

        using var listeners = new DefaultListenerOnly();
        using var stderr = new StandardError();

        await CreateMocks();

        Assert.Equal(string.Empty, stderr.Text());
    }

    private static async Task CreateMocks()
    {
        TestTimeout.Dispose(
            new MockProducer<byte[], byte[]>(Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer()),
            s_deadline);
        await TestTimeout.DisposeAsync(
            new AsyncMockProducer<byte[], byte[]>(new AsyncByteArraySerializer(), new AsyncByteArraySerializer()),
            s_deadline);
        TestTimeout.Dispose(new MockConsumer<byte[], byte[]>("earliest"), s_deadline);
        await TestTimeout.DisposeAsync(new AsyncMockConsumer<byte[], byte[]>("earliest"), s_deadline);
        TestTimeout.Dispose(new MockAdminClient(), s_deadline);
        await TestTimeout.DisposeAsync(new AsyncMockAdminClient(), s_deadline);
    }

    private static Dictionary<string, object?> Configs(string client)
    {
        var configs = new Dictionary<string, object?>(StringComparer.Ordinal) { ["bootstrap.servers"] = Unreachable };
        if (client is KafkaConsumerClient or AsyncKafkaConsumerClient)
        {
            configs["group.protocol"] = "consumer";
        }

        return configs;
    }

    private static async Task<IDisposable> Create(string client, IReadOnlyDictionary<string, object?> configs) => client switch
    {
        KafkaProducerClient => KafkaProducer<byte[], byte[]>.Create(configs, Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer()),
        AsyncKafkaProducerClient => await AsyncKafkaProducer<byte[], byte[]>.Create(configs, new AsyncByteArraySerializer(), new AsyncByteArraySerializer()),
        KafkaConsumerClient => KafkaConsumer<byte[], byte[]>.Create(configs, Serdes.ByteArray().Deserializer(), Serdes.ByteArray().Deserializer()),
        AsyncKafkaConsumerClient => await AsyncKafkaConsumer<byte[], byte[]>.Create(configs, new AsyncByteArrayDeserializer(), new AsyncByteArrayDeserializer()),
        KafkaAdminClientClient => IAdmin.Create(configs),
        AsyncKafkaAdminClientClient => IAsyncAdmin.Create(configs),
        _ => throw new ArgumentOutOfRangeException(nameof(client), client, null),
    };

    private static async Task Constructs(string client, IReadOnlyDictionary<string, object?> configs) =>
        TestTimeout.Dispose(await Create(client, configs), s_deadline);

    /// <summary>
    /// Replaces the <see cref="Trace"/> listeners with one plain <see cref="DefaultTraceListener"/>, those of an
    /// application that adds none, and puts the previous ones back when disposed.
    /// </summary>
    private sealed class DefaultListenerOnly : IDisposable
    {
        private readonly TraceListener[] _previous;

        internal DefaultListenerOnly()
        {
            _previous = new TraceListener[Trace.Listeners.Count];
            Trace.Listeners.CopyTo(_previous, 0);
            Trace.Listeners.Clear();
            Trace.Listeners.Add(Listener);
        }

        internal DefaultTraceListener Listener { get; } = new DefaultTraceListener();

        public void Dispose()
        {
            Trace.Listeners.Clear();
            Trace.Listeners.AddRange(_previous);
            Listener.Dispose();
        }
    }

    /// <summary>Points <see cref="Console.Error"/> at a writer, a capturing one by default, until disposed.</summary>
    private sealed class StandardError : IDisposable
    {
        private readonly TextWriter _previous = Console.Error;
        private readonly StringWriter _captured = new StringWriter(CultureInfo.InvariantCulture);

        internal StandardError()
        {
            Console.SetError(_captured);
        }

        internal StandardError(TextWriter writer)
        {
            Console.SetError(writer);
        }

        internal string Text() => _captured.ToString();

        public void Dispose()
        {
            Console.SetError(_previous);
            _captured.Dispose();
        }
    }

    /// <summary>A standard error whose every write throws, as a closed stream's does.</summary>
    private sealed class ThrowingWriter : TextWriter
    {
        private int _writes;

        public override Encoding Encoding => Encoding.UTF8;

        internal int Writes => Volatile.Read(ref _writes);

        public override void Write(char value) => Fail();

        public override void Write(string? value) => Fail();

        public override void WriteLine(string? value) => Fail();

        private void Fail()
        {
            Interlocked.Increment(ref _writes);
            throw new IOException("Standard error is closed.");
        }
    }

    /// <summary>A <see cref="TraceListener"/> that throws on each trace event whose message contains a given text.</summary>
    private sealed class ThrowingTraceListener : TraceListener
    {
        private readonly string _text;
        private int _throws;

        internal ThrowingTraceListener(string text)
        {
            _text = text;
            Trace.Listeners.Add(this);
        }

        internal int Throws => Volatile.Read(ref _throws);

        public override void Write(string? message)
        {
        }

        public override void WriteLine(string? message)
        {
        }

        public override void TraceEvent(
            TraceEventCache? eventCache,
            string source,
            TraceEventType eventType,
            int id,
            string? message)
        {
            ThrowOn(message);
            base.TraceEvent(eventCache, source, eventType, id, message);
        }

        public override void TraceEvent(
            TraceEventCache? eventCache,
            string source,
            TraceEventType eventType,
            int id,
            string? format,
            params object?[]? args)
        {
            ThrowOn(format);
            base.TraceEvent(eventCache, source, eventType, id, format, args);
        }

        protected override void Dispose(bool disposing)
        {
            Trace.Listeners.Remove(this);
            base.Dispose(disposing);
        }

        private void ThrowOn(string? message)
        {
            if (message is not null && message.Contains(_text))
            {
                Interlocked.Increment(ref _throws);
                throw new InvalidOperationException("The trace listener failed.");
            }
        }
    }
}
