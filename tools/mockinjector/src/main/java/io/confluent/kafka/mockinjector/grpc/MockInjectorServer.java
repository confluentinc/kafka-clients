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

package io.confluent.kafka.mockinjector.grpc;

import java.io.IOException;
import java.lang.instrument.Instrumentation;

import io.confluent.kafka.mockinjector.compiler.InMemoryJavaCompiler;
import io.confluent.kafka.mockinjector.registry.ByteBuddyInterceptorRegistrar;
import io.confluent.kafka.mockinjector.registry.RegistrationStore;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;

/**
 * Starts the gRPC server: the {@link MockInjectorService} plus server reflection, on every
 * interface.
 */
public final class MockInjectorServer {

    private MockInjectorServer() {
    }

    /**
     * Builds the service on the given instrumentation and starts the server.
     *
     * @param instrumentation the JVM instrumentation, from {@code premain}
     * @param port the TCP port
     * @return the started server
     * @throws IOException if the port cannot be bound
     */
    public static Server start(Instrumentation instrumentation, int port) throws IOException {
        RegistrationStore store = new RegistrationStore(
                InMemoryJavaCompiler.forCurrentJvm(),
                new ByteBuddyInterceptorRegistrar(instrumentation),
                ClassLoader.getSystemClassLoader());
        return NettyServerBuilder.forPort(port)
                .addService(new MockInjectorService(store))
                .addService(ProtoReflectionServiceV1.newInstance())
                .build()
                .start();
    }
}
