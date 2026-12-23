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
package io.confluent.kafka.testserver.cluster;

import static net.bytebuddy.matcher.ElementMatchers.named;

import java.lang.instrument.Instrumentation;
import java.net.InetAddress;
import java.net.InetSocketAddress;

import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;

/**
 * Binds the sockets that {@code KafkaClusterTestKit} opens itself to the loopback address.
 *
 * <p>The kit binds them to every address, on a port the OS picks. macOS may pick one that another
 * process already listens on at 127.0.0.1, which then gets the connections meant for the broker.
 */
public final class LoopbackListeners {

    private LoopbackListeners() {
    }

    /**
     * Changes {@code ServerSocketFactory.KafkaServerSocketFactory.openServerSocket}.
     *
     * @param instrumentation the JVM's instrumentation
     */
    public static void install(Instrumentation instrumentation) {
        new AgentBuilder.Default()
                .disableClassFormatChanges()
                .with(AgentBuilder.RedefinitionStrategy.RETRANSFORMATION)
                .with(AgentBuilder.TypeStrategy.Default.DECORATE)
                .with(AgentBuilder.Listener.StreamWriting.toSystemError().withErrorsOnly())
                .type(named("org.apache.kafka.server.ServerSocketFactory$KafkaServerSocketFactory"))
                .transform(new AgentBuilder.Transformer.ForAdvice()
                        .include(LoopbackListeners.class.getClassLoader())
                        .advice(named("openServerSocket"), OpenServerSocket.class.getName()))
                .installOn(instrumentation);
    }

    /** The code added to {@code openServerSocket(String, InetSocketAddress, int, int)}. */
    static final class OpenServerSocket {

        private OpenServerSocket() {
        }

        @Advice.OnMethodEnter
        static void enter(@Advice.Argument(value = 1, readOnly = false) InetSocketAddress address) {
            if (address.getAddress() != null && address.getAddress().isAnyLocalAddress()) {
                address = new InetSocketAddress(InetAddress.getLoopbackAddress(), address.getPort());
            }
        }
    }
}
