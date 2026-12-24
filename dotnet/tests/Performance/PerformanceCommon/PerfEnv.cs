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
using System.IO;

namespace Confluent.Kafka.Performance;

/// <summary>
/// Environment-variable parsing with the Python perf suite's conventions: a boolean is true only for the
/// case-sensitive <c>"True"</c> (Python's <c>os.getenv(name, "False") == "True"</c>), and numbers parse invariantly.
/// </summary>
public static class PerfEnv
{
    public static string GetString(string name, string fallback)
    {
        string? value = Environment.GetEnvironmentVariable(name);
        return value is null ? fallback : value;
    }

    public static string? GetStringOrNull(string name) => Environment.GetEnvironmentVariable(name);

    // Set, an empty value included, as Python's `name in os.environ`.
    public static bool Has(string name) => Environment.GetEnvironmentVariable(name) is not null;

    public static int ParseInt(string name) =>
        int.Parse(Environment.GetEnvironmentVariable(name) ?? string.Empty, CultureInfo.InvariantCulture);

    public static int GetInt(string name, int fallback)
    {
        string? value = Environment.GetEnvironmentVariable(name);
        if (string.IsNullOrEmpty(value))
        {
            return fallback;
        }

        return int.Parse(value, CultureInfo.InvariantCulture);
    }

    public static long GetLong(string name, long fallback)
    {
        string? value = Environment.GetEnvironmentVariable(name);
        if (string.IsNullOrEmpty(value))
        {
            return fallback;
        }

        return long.Parse(value, CultureInfo.InvariantCulture);
    }

    public static bool GetBool(string name, bool fallback)
    {
        string? value = Environment.GetEnvironmentVariable(name);
        if (value is null)
        {
            return fallback;
        }

        return value == "True";
    }

    /// <summary>
    /// The client properties of the file <c>CLIENT_CONFIG_FILE</c> names, as the C and Rust consumer harnesses'
    /// <c>--client-config</c> reads them: <c>key=value</c> lines, blank lines and lines starting with <c>#</c> or
    /// <c>!</c> skipped. Empty when the variable is unset or empty. Each client merges them last, over its own settings.
    /// </summary>
    public static IReadOnlyList<KeyValuePair<string, string>> ClientConfigFromFile()
    {
        string? path = Environment.GetEnvironmentVariable("CLIENT_CONFIG_FILE");
        if (string.IsNullOrEmpty(path))
        {
            return Array.Empty<KeyValuePair<string, string>>();
        }

        var properties = new List<KeyValuePair<string, string>>();
        foreach (string rawLine in File.ReadAllLines(path))
        {
            string line = rawLine.Trim();
            if (line.Length == 0 || line[0] == '#' || line[0] == '!')
            {
                continue;
            }

            int separator = line.IndexOf('=');
            if (separator <= 0)
            {
                throw new ArgumentException($"CLIENT_CONFIG_FILE: expected key=value, got '{line}'");
            }

            properties.Add(new KeyValuePair<string, string>(line.Substring(0, separator).Trim(), line.Substring(separator + 1).Trim()));
        }

        return properties;
    }

    /// <summary>
    /// <c>SOCKET_BUFFER_BYTES</c>, as the C and Rust harnesses read it: both socket buffers in bytes, <c>-1</c> for the
    /// operating system's sizes; <c>-1</c> when unset (temporary, for the cloud runs); <c>null</c> when empty, which
    /// keeps the client's defaults.
    /// </summary>
    public static int? SocketBufferBytes()
    {
        string? value = Environment.GetEnvironmentVariable("SOCKET_BUFFER_BYTES");
        if (value is null)
        {
            return -1;
        }

        if (value.Length == 0)
        {
            return null;
        }

        if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out int bytes) || bytes < -1)
        {
            throw new ArgumentException($"SOCKET_BUFFER_BYTES must be -1 or a byte count, got '{value}'");
        }

        return bytes;
    }
}
