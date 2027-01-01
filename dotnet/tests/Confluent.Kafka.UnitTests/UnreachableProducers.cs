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
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Internal;
using Confluent.Kafka.Internal.Interop;
using Confluent.Kafka.Producer;

using Xunit;

namespace Confluent.Kafka.UnitTests;

/// <summary>
/// Real producers on an unreachable broker (<c>localhost:1</c>), where a record waits for its topic's metadata for
/// <c>max.block.ms</c> and then fails, and the probes the tests built on them share.
/// </summary>
internal static class UnreachableProducers
{
    internal const string SyncFlavor = "sync";

    internal const string AsyncFlavor = "async";

    internal static readonly TimeSpan Deadline = TimeSpan.FromSeconds(30);

    internal static readonly TimeSpan Settle = TimeSpan.FromMilliseconds(300);

    internal static KafkaProducer<byte[], byte[]> Sync(int maxBlockMs) =>
        Sync((object)maxBlockMs.ToString(CultureInfo.InvariantCulture));

    internal static KafkaProducer<byte[], byte[]> Sync(object maxBlockMs) =>
        KafkaProducer<byte[], byte[]>.Create(Config(maxBlockMs), Serdes.ByteArray().Serializer(), Serdes.ByteArray().Serializer());

    internal static async Task<AsyncKafkaProducer<byte[], byte[]>> Async(int maxBlockMs) =>
        await Async((object)maxBlockMs.ToString(CultureInfo.InvariantCulture));

    internal static async Task<AsyncKafkaProducer<byte[], byte[]>> Async(object maxBlockMs) =>
        await AsyncKafkaProducer<byte[], byte[]>.Create(Config(maxBlockMs), new AsyncByteArraySerializer(), new AsyncByteArraySerializer());

    internal static string Topic(string prefix) => prefix + "-" + Guid.NewGuid().ToString("N");

    internal static ProducerRecord<byte[], byte[]> Record(string topic) =>
        new ProducerRecord<byte[], byte[]>(topic, value: Encoding.UTF8.GetBytes("v"));

    internal static string MetadataTimeout(string topic, int maxBlockMs) =>
        $"Topic {topic} not present in metadata after {maxBlockMs} ms.";

    internal static DestroyLog WatchDestroy(object producer, Action? onDestroy = null)
    {
        NativeProducer native = NativeOf(producer);
        FieldInfo afterDestroy = typeof(SafeProducerHandle)
            .GetField("_afterDestroy", BindingFlags.NonPublic | BindingFlags.Instance)!;
        Action release = (Action)afterDestroy.GetValue(native.Handle)!;
        DestroyLog log = new DestroyLog();
        afterDestroy.SetValue(native.Handle, new Action(() =>
        {
            onDestroy?.Invoke();
            log.Add(Thread.CurrentThread);
            release();
        }));
        return log;
    }

    /// <summary>
    /// Waits until a synchronous <c>Send</c> on another thread, the producer's only call, holds the producer's in-use
    /// count, which it takes just before the native call, or has ended. A started thread is not enough: a close refuses
    /// a send that does not hold the count yet, instead of waking it. The caller still gives the send a moment to reach
    /// its wait in the core, which nothing here can see.
    /// </summary>
    internal static void WaitUntilSendEntered(object producer, Task send)
    {
        NativeProducer native = NativeOf(producer);
        object uses = typeof(NativeProducer).GetField("_uses", BindingFlags.NonPublic | BindingFlags.Instance)!
            .GetValue(native)!;
        FieldInfo count = uses.GetType().GetField("_count", BindingFlags.NonPublic | BindingFlags.Instance)!;
        Assert.True(
            SpinWait.SpinUntil(() => send.IsCompleted || (int)count.GetValue(uses)! > 0, Deadline),
            $"The send neither took the in-use count nor ended within {Deadline}.");
    }

    private static NativeProducer NativeOf(object producer) =>
        (NativeProducer)producer.GetType()
            .GetField("_native", BindingFlags.NonPublic | BindingFlags.Instance)!
            .GetValue(producer)!;

    private static Dictionary<string, object?> Config(object maxBlockMs) =>
        new Dictionary<string, object?>
        {
            ["bootstrap.servers"] = "localhost:1",
            ["max.block.ms"] = maxBlockMs,
        };

    /// <summary>The threads a producer's native handle was destroyed on, with what had happened before.</summary>
    internal sealed class DestroyLog
    {
        private readonly List<(int ThreadId, string? ThreadName)> _destroys = new List<(int ThreadId, string? ThreadName)>();

        internal IReadOnlyList<(int ThreadId, string? ThreadName)> Destroys()
        {
            lock (_destroys)
            {
                return new List<(int ThreadId, string? ThreadName)>(_destroys);
            }
        }

        internal bool WaitForADestroy(TimeSpan timeout)
        {
            lock (_destroys)
            {
                return _destroys.Count > 0 || (Monitor.Wait(_destroys, timeout) && _destroys.Count > 0);
            }
        }

        internal void Add(Thread thread)
        {
            lock (_destroys)
            {
                _destroys.Add((thread.ManagedThreadId, thread.Name));
                Monitor.PulseAll(_destroys);
            }
        }
    }

    /// <summary>
    /// Captures the trace lines that contain a given text, with the thread that wrote each, and the trace events whose
    /// message contains it, with their level.
    /// </summary>
    internal sealed class TraceCapture : TraceListener
    {
        private readonly string _text;
        private readonly List<(int Thread, string Line)> _lines = new List<(int Thread, string Line)>();
        private readonly List<(TraceEventType Type, string Message)> _events = new List<(TraceEventType Type, string Message)>();

        internal TraceCapture(string text)
        {
            _text = text;
            Trace.Listeners.Add(this);
        }

        public override void Write(string? message) => Capture(message);

        public override void WriteLine(string? message) => Capture(message);

        public override void TraceEvent(
            TraceEventCache? eventCache,
            string source,
            TraceEventType eventType,
            int id,
            string? message)
        {
            CaptureEvent(eventType, message);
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
            CaptureEvent(
                eventType,
                args is null || format is null ? format : string.Format(CultureInfo.InvariantCulture, format, args));
            base.TraceEvent(eventCache, source, eventType, id, format, args);
        }

        internal IReadOnlyList<string> Lines()
        {
            lock (_lines)
            {
                return _lines.ConvertAll(line => line.Line);
            }
        }

        internal IReadOnlyList<(TraceEventType Type, string Message)> Events()
        {
            lock (_events)
            {
                return _events.ToArray();
            }
        }

        internal IReadOnlyList<string> LinesFrom(int thread)
        {
            lock (_lines)
            {
                return _lines.FindAll(line => line.Thread == thread).ConvertAll(line => line.Line);
            }
        }

        protected override void Dispose(bool disposing)
        {
            Trace.Listeners.Remove(this);
            base.Dispose(disposing);
        }

        private void Capture(string? message)
        {
            if (message is not null && message.Contains(_text))
            {
                lock (_lines)
                {
                    _lines.Add((Environment.CurrentManagedThreadId, message));
                }
            }
        }

        private void CaptureEvent(TraceEventType eventType, string? message)
        {
            if (message is not null && message.Contains(_text))
            {
                lock (_events)
                {
                    _events.Add((eventType, message));
                }
            }
        }
    }

    /// <summary>A delivery callback that runs a test's body on the producer's thread and records its own end.</summary>
    internal sealed class ProbeCallback : ICallback
    {
        private readonly Action<RecordMetadata, Exception?> _body;
        private readonly ManualResetEventSlim _done = new ManualResetEventSlim();
        private int _calls;

        internal ProbeCallback(Action<RecordMetadata, Exception?> body) => _body = body;

        internal int Calls => Volatile.Read(ref _calls);

        internal string? ThreadName { get; private set; }

        internal Exception? Delivered { get; private set; }

        internal Exception? BodyFailure { get; private set; }

        public void OnCompletion(RecordMetadata metadata, Exception? exception)
        {
            Interlocked.Increment(ref _calls);
            ThreadName = Thread.CurrentThread.Name;
            Delivered = exception;
            try
            {
                _body(metadata, exception);
            }
            catch (Exception failure)
            {
                BodyFailure = failure;
            }
            finally
            {
                _done.Set();
            }
        }

        internal bool WaitDone(TimeSpan timeout) => _done.Wait(timeout);
    }

    /// <summary>
    /// A delivery callback that holds the producer's completion thread until released, so the completions queued
    /// behind it, the delivery of a later record included, wait.
    /// </summary>
    internal sealed class HoldingCallback : ICallback
    {
        private readonly ManualResetEventSlim _entered = new ManualResetEventSlim();
        private readonly ManualResetEventSlim _release = new ManualResetEventSlim();

        public void OnCompletion(RecordMetadata metadata, Exception? exception)
        {
            _entered.Set();
            _ = _release.Wait(Deadline);
        }

        internal bool WaitEntered(TimeSpan timeout) => _entered.Wait(timeout);

        internal void Release() => _release.Set();
    }
}
