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

package io.confluent.kafka.mockinjector;

/** A class the unit tests transform: {@link #value()} returns 1 unless an interceptor changes it. */
public final class ServiceTarget {

    private ServiceTarget() {
    }

    /**
     * Returns the value.
     *
     * @return 1, unless an interceptor is registered
     */
    public static int value() {
        return 1;
    }
}
