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

namespace Confluent.Kafka.Internal.Interop;

/// <summary>
/// A consumer's owned handle over its <c>kafka_consumer_Consumer_t</c> view, which every consumer operation takes.
/// </summary>
internal abstract class SafeConsumerHandle : SafeClientHandle
{
    private protected SafeConsumerHandle(IntPtr view, IntPtr classPointer)
        : base(view, classPointer)
    {
    }

    protected sealed override int ExecuteCallbacksOnce(IntPtr view, ref IntPtr outErr) =>
        NativeMethods.ConsumerViewExecuteCallbacks(view, ref outErr);
}
