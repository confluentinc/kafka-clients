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

package io.confluent.kafka.testserver;

import java.io.IOException;
import java.io.PrintStream;
import java.lang.instrument.Instrumentation;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.security.GeneralSecurityException;

import io.confluent.kafka.mockinjector.compiler.InMemoryJavaCompiler;
import io.confluent.kafka.mockinjector.grpc.MockInjectorService;
import io.confluent.kafka.mockinjector.registry.ByteBuddyInterceptorRegistrar;
import io.confluent.kafka.mockinjector.registry.RegistrationStore;
import io.confluent.kafka.testserver.cluster.BrokerCertificates;
import io.confluent.kafka.testserver.cluster.ClusterManager;
import io.confluent.kafka.testserver.cluster.DataDirectory;
import io.confluent.kafka.testserver.cluster.ExitGuard;
import io.confluent.kafka.testserver.cluster.LoopbackListeners;
import io.confluent.kafka.testserver.cluster.WindowsFileRetry;
import io.confluent.kafka.testserver.cluster.WindowsLogRename;
import io.confluent.kafka.testserver.grpc.ClusterService;
import io.confluent.kafka.testserver.grpc.OAuthService;
import io.confluent.kafka.testserver.grpc.ToolService;
import io.confluent.kafka.testserver.oauth.OAuthServer;
import io.confluent.kafka.testserver.tool.ToolRunner;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;
import net.bytebuddy.agent.ByteBuddyAgent;
import org.apache.kafka.common.config.internals.BrokerSecurityConfigs;
import org.jose4j.lang.JoseException;

/**
 * The Kafka test server: Kafka clusters, an OAuth login server, the Kafka tools and the mock injector
 * behind one gRPC API, on the loopback interface only, since it runs code sent to it.
 *
 * <p>Once it accepts calls it prints {@value #LISTENING}{@code 127.0.0.1:<port>} on stdout. It stops
 * when its standard input ends, which happens on every OS when the process that started it dies.
 *
 * <p>Options: {@code --port <n>} (default 0, any free port), {@code --data-dir <path>} (default: the
 * JVM's temporary directory) and {@code --ignore-stdin}, to keep running without a parent.
 */
public final class TestServer {

    /** What precedes the address in the line printed at startup. */
    public static final String LISTENING = "Kafka test server listening on ";

    // A file sent to a tool, or an interceptor source.
    private static final int MAX_REQUEST_BYTES = 64 * 1024 * 1024;
    // Netty's io.netty.transport.noNative, under gRPC's shading prefix.
    private static final String NETTY_NO_NATIVE = "io.grpc.netty.shaded.io.netty.transport.noNative";

    private TestServer() {
    }

    /**
     * Runs the server.
     *
     * @param args the options
     * @throws Exception if the server cannot start
     */
    public static void main(String[] args) throws Exception {
        Options options;
        try {
            options = Options.parse(args);
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.exit(2);
            return;
        }
        // Stdout carries the address only: Kafka prints to it too, and would block once the pipe of a
        // parent that stopped reading is full.
        PrintStream stdout = System.out;
        System.setOut(System.err);
        // NIO behaves the same on every OS, and needs no native library.
        if (System.getProperty(NETTY_NO_NATIVE) == null) {
            System.setProperty(NETTY_NO_NATIVE, "true");
        }
        Path data = DataDirectory.create(options.dataDirectory());
        ToolRunner tools = new ToolRunner(data);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> cleanUp(tools, data), "test-server-cleanup"));

        Server server = start(options.port(), data, tools);
        stdout.println(LISTENING + "127.0.0.1:" + server.getPort());
        stdout.flush();
        if (options.ignoreStdin()) {
            server.awaitTermination();
        } else {
            while (System.in.read() >= 0) {
                // Only the end of the stream means something.
            }
            System.exit(0);
        }
    }

    private static Server start(int port, Path data, ToolRunner tools)
            throws IOException, GeneralSecurityException, JoseException {
        BrokerCertificates certificates = BrokerCertificates.generate();
        OAuthServer oauth = new OAuthServer(certificates);
        // Kafka fetches a token or a key only from the URLs listed here.
        System.setProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_URLS_CONFIG, String.join(",", oauth.urls()));
        ClusterManager clusters = new ClusterManager(data, certificates, oauth.brokerProperties());
        ExitGuard.install(clusters);
        Instrumentation instrumentation = ByteBuddyAgent.install();
        LoopbackListeners.install(instrumentation);
        WindowsLogRename.installIfNeeded(instrumentation);
        WindowsFileRetry.installIfNeeded(instrumentation);
        RegistrationStore registrations = new RegistrationStore(
                InMemoryJavaCompiler.forCurrentJvm(),
                new ByteBuddyInterceptorRegistrar(instrumentation),
                ClassLoader.getSystemClassLoader());
        Server server = NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), port))
                .maxInboundMessageSize(MAX_REQUEST_BYTES)
                .addService(new ClusterService(clusters))
                .addService(new OAuthService(oauth))
                .addService(new ToolService(tools))
                .addService(new MockInjectorService(registrations))
                .addService(ProtoReflectionServiceV1.newInstance())
                .build()
                .start();
        // Last: its threads would keep a process alive whose start failed.
        oauth.start();
        return server;
    }

    // The clusters are not stopped: nothing outlives the process but their data, and stopping them
    // cleanly takes seconds at the end of every test run.
    private static void cleanUp(ToolRunner tools, Path data) {
        tools.killAll();
        try {
            DataDirectory.delete(data);
        } catch (IOException e) {
            // Files still open, or being written by a running broker: the next server deletes them.
            return;
        } finally {
            Runtime.getRuntime().halt(0);
        }
    }

    record Options(int port, Path dataDirectory, boolean ignoreStdin) {

        static Options parse(String[] args) {
            int port = 0;
            Path dataDirectory = Path.of(System.getProperty("java.io.tmpdir"), "kafka-test-server");
            boolean ignoreStdin = false;
            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--port" -> port = port(value(args, ++i));
                    case "--data-dir" -> dataDirectory = Path.of(value(args, ++i)).toAbsolutePath();
                    case "--ignore-stdin" -> ignoreStdin = true;
                    default -> throw new IllegalArgumentException("Unknown option " + args[i]);
                }
            }
            return new Options(port, dataDirectory, ignoreStdin);
        }

        private static String value(String[] args, int index) {
            if (index >= args.length) {
                throw new IllegalArgumentException(args[index - 1] + " needs a value");
            }
            return args[index];
        }

        private static int port(String value) {
            try {
                int port = Integer.parseInt(value);
                if (port >= 0 && port <= 65535) {
                    return port;
                }
            } catch (NumberFormatException e) {
                // Reported below.
            }
            throw new IllegalArgumentException("--port must be a number in 0-65535, got '" + value + "'");
        }
    }
}
