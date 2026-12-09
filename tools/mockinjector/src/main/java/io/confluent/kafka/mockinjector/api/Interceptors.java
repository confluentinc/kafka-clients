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

package io.confluent.kafka.mockinjector.api;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;

/**
 * Static lookup from a registration id to its live {@link MockInterceptor}.
 *
 * <p>This class is loaded by the system class loader, like the broker classes, so inlined advice
 * can call it. The interceptor's own class is not visible from broker classes: advice that needs
 * per-registration state casts the instance to a JDK type it also implements, for example
 * {@code java.util.function.IntSupplier}.
 *
 * <p>An entry exists from the upload of a registration until its deletion, whether or not the
 * registration is currently registered.
 */
public final class Interceptors {

    private static final ConcurrentMap<String, MockInterceptor> LIVE = new ConcurrentHashMap<>();

    private Interceptors() {
    }

    /**
     * Returns the interceptor of a registration.
     *
     * @param registrationId the registration id
     * @return the interceptor, or {@code null} if the id is unknown or deleted
     */
    public static MockInterceptor get(String registrationId) {
        return LIVE.get(registrationId);
    }

    /**
     * Returns an advice transformer for the registration: it reads advice classes from the
     * registration's class loader and binds parameters annotated with {@link RegistrationId}.
     *
     * @param registrationId the registration id passed to {@link MockInterceptor#configure}
     * @return a new advice transformer
     * @throws IllegalArgumentException if the id is unknown or deleted
     */
    public static AgentBuilder.Transformer.ForAdvice advice(String registrationId) {
        MockInterceptor interceptor = LIVE.get(registrationId);
        if (interceptor == null) {
            throw new IllegalArgumentException("Unknown registration id " + registrationId);
        }
        return new AgentBuilder.Transformer.ForAdvice(
                Advice.withCustomMapping().bind(RegistrationId.class, registrationId))
                .include(interceptor.getClass().getClassLoader());
    }

    /**
     * Publishes the interceptor of a new registration. Called by the registration store.
     *
     * @param registrationId the registration id
     * @param interceptor the interceptor instance
     */
    public static void bind(String registrationId, MockInterceptor interceptor) {
        LIVE.put(Objects.requireNonNull(registrationId), Objects.requireNonNull(interceptor));
    }

    /**
     * Removes the interceptor of a deleted registration. Called by the registration store.
     *
     * @param registrationId the registration id
     */
    public static void unbind(String registrationId) {
        LIVE.remove(registrationId);
    }
}
