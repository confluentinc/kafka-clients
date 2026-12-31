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
using System.Threading;

namespace Confluent.Kafka.Performance;

/// <summary>One reading of a producer's buffer: bytes held, its capacity, and a cumulative "blocked" counter.</summary>
public readonly struct BucketSample
{
    public BucketSample(double usedBytes, double totalBytes, double blocked)
    {
        UsedBytes = usedBytes;
        TotalBytes = totalBytes;
        Blocked = blocked;
    }

    public double UsedBytes { get; }

    public double TotalBytes { get; }

    public double Blocked { get; }
}

/// <summary>
/// EXPERIMENT: samples a producer's buffer once a second and prints a line every 10 s and a summary of the measured
/// interval (WARMUP_SECONDS to WARMUP_SECONDS + TEST_DURATION_SECONDS) when disposed, so a run shows directly whether
/// the buffer was full. <c>blockedUnit</c> names what the cumulative counter counts.
/// </summary>
public sealed class BucketProbe : IDisposable
{
    private readonly string _label;
    private readonly string _blockedUnit;
    private readonly Func<BucketSample?> _sample;
    private readonly Thread _thread;
    private readonly long _startTicks = Environment.TickCount64;
    private readonly List<(double T, BucketSample S)> _samples = new List<(double, BucketSample)>();
    private volatile bool _stopped;
    private int _disposed;

    private BucketProbe(string label, string blockedUnit, Func<BucketSample?> sample)
    {
        _label = label;
        _blockedUnit = blockedUnit;
        _sample = sample;
        _thread = new Thread(Run) { IsBackground = true, Name = "bucket-probe" };
        _thread.Start();
    }

    public static BucketProbe Start(string label, string blockedUnit, Func<BucketSample?> sample) =>
        new BucketProbe(label, blockedUnit, sample);

    private void Run()
    {
        int windowStart = 0;
        while (!_stopped)
        {
            Thread.Sleep(1000);
            BucketSample? s = null;
            try
            {
                s = _sample();
            }
            catch (Exception)
            {
                // A producer closing under the sampler; the next reading or the summary covers it.
            }

            if (s is BucketSample sample)
            {
                lock (_samples)
                {
                    _samples.Add(((Environment.TickCount64 - _startTicks) / 1000.0, sample));
                    if (_samples.Count - windowStart >= 10)
                    {
                        Console.WriteLine(Line("t=" + Num(_samples[_samples.Count - 1].T, 0), windowStart, _samples.Count));
                        windowStart = _samples.Count;
                    }
                }
            }
        }
    }

    private string Line(string head, int from, int to)
    {
        double sum = 0;
        double max = 0;
        double total = 0;
        for (int i = from; i < to; i++)
        {
            BucketSample s = _samples[i].S;
            sum += s.UsedBytes;
            max = Math.Max(max, s.UsedBytes);
            total = Math.Max(total, s.TotalBytes);
        }

        int n = to - from;
        double avg = n > 0 ? sum / n : 0;
        double blocked = n > 0 ? _samples[to - 1].S.Blocked - (from > 0 ? _samples[from - 1].S.Blocked : 0) : 0;
        string pct = total > 0 ? Num(100 * avg / total, 1) : "-";
        return $"[BUCKET {_label}] {head} used_mib_avg={Num(avg / 1048576, 2)} used_mib_max={Num(max / 1048576, 2)} " +
            $"capacity_mib={Num(total / 1048576, 2)} full_pct_avg={pct} blocked_{_blockedUnit}={Num(blocked, 1)} samples={n}";
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        _stopped = true;
        if (_thread.IsAlive)
        {
            _thread.Join();
        }

        double warmup = EnvSeconds("WARMUP_SECONDS");
        double duration = EnvSeconds("TEST_DURATION_SECONDS");
        lock (_samples)
        {
            int from = _samples.FindIndex(x => x.T >= warmup);
            int to = duration > 0 ? _samples.FindLastIndex(x => x.T <= warmup + duration) + 1 : _samples.Count;
            if (from >= 0 && to > from)
            {
                Console.WriteLine(Line($"summary measured {Num(_samples[from].T, 0)}-{Num(_samples[to - 1].T, 0)}s", from, to));
            }
        }
    }

    private static double EnvSeconds(string name) =>
        double.TryParse(Environment.GetEnvironmentVariable(name), NumberStyles.Float, CultureInfo.InvariantCulture, out double v) ? v : 0;

    private static string Num(double v, int decimals) => v.ToString("F" + decimals, CultureInfo.InvariantCulture);
}
