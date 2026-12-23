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
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.Callable;

import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;

/**
 * Binds the sockets that {@code KafkaClusterTestKit} opens itself to the loopback address, on ports
 * of the test server.
 *
 * <p>The kit binds them to every address, on a port the OS picks. macOS may pick one that another
 * process already listens on at 127.0.0.1, which then gets the connections meant for the broker. And
 * the OS picks from its ephemeral range, so an outgoing connection can take the port of a stopped
 * broker, which then cannot restart.
 */
public final class LoopbackListeners {

    private static final ThreadLocal<Queue<Integer>> PORTS = new ThreadLocal<>();

    private LoopbackListeners() {
    }

    /**
     * Runs an action whose sockets on a port the OS picks get one of these ports instead, in order.
     *
     * @param ports the ports; once they are used up the OS picks again
     * @param action opens the sockets, on this thread
     * @return what the action returns
     * @throws Exception what the action throws
     */
    static <T> T onPorts(Collection<Integer> ports, Callable<T> action) throws Exception {
        PORTS.set(new ArrayDeque<>(ports));
        try {
            return action.call();
        } finally {
            PORTS.remove();
        }
    }

    /**
     * The address to bind instead of the one asked for. Public for the code added to Kafka's class.
     *
     * @param address the address asked for
     * @return a loopback address if it was every address, else {@code address}
     */
    public static InetSocketAddress loopback(InetSocketAddress address) {
        if (address.getAddress() == null || !address.getAddress().isAnyLocalAddress()) {
            return address;
        }
        Queue<Integer> ports = PORTS.get();
        Integer port = address.getPort() == 0 && ports != null ? ports.poll() : null;
        return new InetSocketAddress(InetAddress.getLoopbackAddress(), port == null ? address.getPort() : port);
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
            address = loopback(address);
        }
    }
}
