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
using System.Diagnostics;

namespace Confluent.Kafka.Internal;

/// <summary>
/// The warning each Kafka client writes when it is created, while the .NET client is in preview: to
/// <see cref="Trace"/>, and to standard error when the application has no trace listener of its own, as Python's
/// logging falls back to standard error when no handler is configured. The switch
/// <see cref="DisableSwitchName"/> turns it off. The mock clients write none, and Java's clients have no such
/// warning.
/// </summary>
internal static class PreviewWarning
{
    internal const string Message =
        "The .NET client is in preview and not yet recommended for production use. The public API is not stable " +
        "before the GA release and may change. We welcome your feedback while the design is still open";

    internal const string DisableSwitchName = "Confluent.Kafka.DisablePreviewWarning";

    internal static void Log()
    {
        if (AppContext.TryGetSwitch(DisableSwitchName, out bool disabled) && disabled)
        {
            return;
        }

        try
        {
            Trace.TraceWarning(Message);
        }
        catch (Exception)
        {
            // A throwing TraceListener must not fail the client's creation.
        }

        try
        {
            if (!HasApplicationListener())
            {
                Console.Error.WriteLine(Message);
            }
        }
        catch (Exception)
        {
            // A standard error that cannot be written must not fail the client's creation.
        }
    }

    private static bool HasApplicationListener()
    {
        try
        {
            foreach (TraceListener listener in Trace.Listeners)
            {
                if (listener is not DefaultTraceListener defaultListener
                    || !string.IsNullOrEmpty(defaultListener.LogFileName))
                {
                    return true;
                }
            }

            return false;
        }
        catch (InvalidOperationException)
        {
            // The collection changed while it was read: the application is adding or removing its own listeners.
            return true;
        }
    }
}
