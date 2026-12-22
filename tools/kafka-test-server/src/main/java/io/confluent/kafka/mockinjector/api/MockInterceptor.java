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

import net.bytebuddy.agent.builder.AgentBuilder;

/**
 * The interface an uploaded class implements.
 *
 * <p>The test server compiles the uploaded source in its own JVM, which runs the brokers, loads it in a
 * class loader of its own, instantiates it through its public no-argument constructor and calls
 * {@link #configure}. The registrar installs the returned {@link AgentBuilder} on the broker's
 * {@code Instrumentation} and keeps the resulting transformer, so that the registration can be
 * reset later.
 *
 * <p>Only {@link net.bytebuddy.asm.Advice} is supported: classes that are already loaded are
 * retransformed, and retransformation cannot add fields or methods. Advice code is inlined into
 * broker classes, so it may refer only to JDK, broker and injector-API types (this package and
 * ByteBuddy). Build the advice transformer with {@link Interceptors#advice(String)}: it can read
 * the advice classes from the registration's class loader and binds {@link RegistrationId}.
 *
 * <pre>{@code
 * public class FailListOffsets implements MockInterceptor {
 *     public AgentBuilder configure(AgentBuilder builder, String registrationId) {
 *         return builder.type(named("kafka.server.KafkaApis"))
 *                 .transform(Interceptors.advice(registrationId)
 *                         .advice(named("handleListOffsetRequest"), Enter.class.getName()));
 *     }
 *
 *     public static class Enter {
 *         @Advice.OnMethodEnter
 *         static void enter() {
 *             throw new IllegalStateException("mocked");
 *         }
 *     }
 * }
 * }</pre>
 */
public interface MockInterceptor {

    /**
     * Adds type matchers and transformations to {@code builder}.
     *
     * @param builder the registrar's base builder: class format changes disabled,
     *     retransformation, the decorate type strategy and an error-collecting listener
     * @param registrationId the id of this registration
     * @return the builder to install
     */
    AgentBuilder configure(AgentBuilder builder, String registrationId);
}
