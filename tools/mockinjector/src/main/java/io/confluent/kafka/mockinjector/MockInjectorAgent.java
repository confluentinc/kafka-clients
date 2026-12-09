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

import java.lang.instrument.Instrumentation;
import java.util.Map;

/**
 * The javaagent entry point.
 *
 * <p>In the {@code apache/kafka} image both the storage-format JVM
 * ({@code kafka.docker.KafkaDockerWrapper}) and the broker ({@code kafka.Kafka}) load the agent
 * through {@code JAVA_TOOL_OPTIONS}; the gRPC server starts only in the broker. The port comes
 * from the agent argument {@code port=<n>} (default {@value #DEFAULT_PORT}), overridden by the
 * {@code MOCKINJECTOR_PORT} environment variable.
 *
 * <p>This class references no gRPC type, so the agent costs the other JVMs nothing.
 */
public final class MockInjectorAgent {

    /** The default gRPC port. */
    public static final int DEFAULT_PORT = 50051;

    /** The main class of the broker JVM. */
    static final String BROKER_MAIN_CLASS = "kafka.Kafka";

    // Netty's io.netty.transport.noNative, under gRPC's shading prefix.
    private static final String NETTY_NO_NATIVE = "io.grpc.netty.shaded.io.netty.transport.noNative";

    private MockInjectorAgent() {
    }

    /**
     * Starts the gRPC server on a daemon thread when this JVM is the broker.
     *
     * @param args the agent arguments, {@code key=value} pairs separated by commas
     * @param instrumentation the JVM instrumentation
     */
    public static void premain(String args, Instrumentation instrumentation) {
        if (!isBrokerJvm(System.getProperty("sun.java.command"))) {
            return;
        }
        int port;
        try {
            port = port(args, System.getenv());
        } catch (IllegalArgumentException e) {
            System.err.println("[mockinjector] not starting: " + e.getMessage());
            return;
        }
        // The shaded Netty's native transports are glibc builds; the image is Alpine (musl), and
        // loading them only logs restricted-method warnings before falling back to NIO.
        if (System.getProperty(NETTY_NO_NATIVE) == null) {
            System.setProperty(NETTY_NO_NATIVE, "true");
        }
        Thread starter = new Thread(() -> start(instrumentation, port), "mockinjector-start");
        starter.setDaemon(true);
        starter.start();
    }

    private static void start(Instrumentation instrumentation, int port) {
        try {
            io.confluent.kafka.mockinjector.grpc.MockInjectorServer.start(instrumentation, port);
            System.out.println("MockInjector gRPC server listening on port " + port);
        } catch (Exception | LinkageError e) {
            System.err.println("[mockinjector] cannot start the gRPC server on port " + port + ": " + e);
            e.printStackTrace();
        }
    }

    /**
     * Whether {@code sun.java.command} names the broker's main class.
     *
     * @param command the value of {@code sun.java.command}, possibly {@code null}
     * @return true for {@code kafka.Kafka}, with or without arguments
     */
    static boolean isBrokerJvm(String command) {
        if (command == null) {
            return false;
        }
        String trimmed = command.strip();
        int space = trimmed.indexOf(' ');
        String main = space < 0 ? trimmed : trimmed.substring(0, space);
        return main.equals(BROKER_MAIN_CLASS);
    }

    /**
     * Resolves the port from the agent arguments and the environment.
     *
     * @param args the agent arguments, possibly {@code null}
     * @param env the environment
     * @return the port
     * @throws IllegalArgumentException if a port value is not a number in 0..65535 or an
     *     argument is not {@code key=value}
     */
    static int port(String args, Map<String, String> env) {
        int port = DEFAULT_PORT;
        if (args != null && !args.isBlank()) {
            for (String pair : args.split(",")) {
                int eq = pair.indexOf('=');
                if (eq < 0) {
                    throw new IllegalArgumentException("agent argument '" + pair + "' is not key=value");
                }
                if (pair.substring(0, eq).strip().equals("port")) {
                    port = parsePort(pair.substring(eq + 1).strip(), "agent argument port");
                }
            }
        }
        String override = env.get("MOCKINJECTOR_PORT");
        if (override != null && !override.isBlank()) {
            port = parsePort(override.strip(), "MOCKINJECTOR_PORT");
        }
        return port;
    }

    private static int parsePort(String value, String source) {
        int port;
        try {
            port = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(source + " '" + value + "' is not a number");
        }
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException(source + " " + port + " is out of range");
        }
        return port;
    }
}
