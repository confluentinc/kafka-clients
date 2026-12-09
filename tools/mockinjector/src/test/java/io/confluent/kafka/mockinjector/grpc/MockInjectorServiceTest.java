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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import io.confluent.kafka.mockinjector.ServiceTarget;
import io.confluent.kafka.mockinjector.Sources;
import io.confluent.kafka.mockinjector.compiler.InMemoryJavaCompiler;
import io.confluent.kafka.mockinjector.grpc.proto.DeleteRequest;
import io.confluent.kafka.mockinjector.grpc.proto.ListRequest;
import io.confluent.kafka.mockinjector.grpc.proto.MockInjectorServiceGrpc;
import io.confluent.kafka.mockinjector.grpc.proto.RegisterRequest;
import io.confluent.kafka.mockinjector.grpc.proto.RegistrationInfo;
import io.confluent.kafka.mockinjector.grpc.proto.RegistrationState;
import io.confluent.kafka.mockinjector.grpc.proto.UnregisterRequest;
import io.confluent.kafka.mockinjector.grpc.proto.UploadRequest;
import io.confluent.kafka.mockinjector.grpc.proto.UploadResponse;
import io.confluent.kafka.mockinjector.registry.ByteBuddyInterceptorRegistrar;
import io.confluent.kafka.mockinjector.registry.RegistrationStore;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import net.bytebuddy.agent.ByteBuddyAgent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

class MockInjectorServiceTest {

    private static final String TARGET = ServiceTarget.class.getName();

    private Server server;
    private ManagedChannel channel;
    private MockInjectorServiceGrpc.MockInjectorServiceBlockingStub stub;

    @BeforeEach
    void start() throws Exception {
        RegistrationStore store = new RegistrationStore(InMemoryJavaCompiler.forCurrentJvm(),
                new ByteBuddyInterceptorRegistrar(ByteBuddyAgent.install()), ClassLoader.getSystemClassLoader());
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(new MockInjectorService(store)).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        stub = MockInjectorServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void stop() {
        for (RegistrationInfo info : stub.list(ListRequest.getDefaultInstance()).getRegistrationsList()) {
            stub.delete(DeleteRequest.newBuilder().setId(info.getId()).build());
        }
        channel.shutdownNow();
        server.shutdownNow();
        assertEquals(1, ServiceTarget.value());
    }

    @Test
    void fullLifecycle() {
        UploadResponse upload = stub.upload(UploadRequest.newBuilder()
                .setSource(Sources.returning("svc", "Five", TARGET, 5)).build());
        String id = upload.getId();
        assertEquals(5, ServiceTarget.value());
        assertEquals(List.of(RegistrationInfo.newBuilder().setId(id).setClassName("svc.Five")
                        .setState(RegistrationState.REGISTRATION_STATE_REGISTERED).build()),
                stub.list(ListRequest.getDefaultInstance()).getRegistrationsList());

        stub.unregister(UnregisterRequest.newBuilder().setId(id).build());
        assertEquals(1, ServiceTarget.value());
        assertEquals(RegistrationState.REGISTRATION_STATE_UNREGISTERED,
                stub.list(ListRequest.getDefaultInstance()).getRegistrations(0).getState());

        stub.register(RegisterRequest.newBuilder().setId(id).build());
        assertEquals(5, ServiceTarget.value());

        stub.delete(DeleteRequest.newBuilder().setId(id).build());
        assertEquals(1, ServiceTarget.value());
        assertEquals(0, stub.list(ListRequest.getDefaultInstance()).getRegistrationsCount());
    }

    @Test
    void anExplicitClassNameIsUsed() {
        String id = stub.upload(UploadRequest.newBuilder()
                .setSource(Sources.returning("svc", "Six", TARGET, 6))
                .setClassName("svc.Six").build()).getId();
        assertEquals(6, ServiceTarget.value());
        assertEquals("svc.Six", stub.list(ListRequest.getDefaultInstance()).getRegistrations(0).getClassName());
        stub.delete(DeleteRequest.newBuilder().setId(id).build());
    }

    @Test
    void statusCodes() {
        assertStatus(Status.Code.NOT_FOUND, "Unknown registration id x",
                () -> stub.register(RegisterRequest.newBuilder().setId("x").build()));
        assertStatus(Status.Code.NOT_FOUND, "Unknown registration id x",
                () -> stub.unregister(UnregisterRequest.newBuilder().setId("x").build()));
        assertStatus(Status.Code.NOT_FOUND, "Unknown registration id x",
                () -> stub.delete(DeleteRequest.newBuilder().setId("x").build()));

        String id = stub.upload(UploadRequest.newBuilder()
                .setSource(Sources.returning("svc", "Seven", TARGET, 7)).build()).getId();
        assertStatus(Status.Code.FAILED_PRECONDITION, "Registration " + id + " is already registered",
                () -> stub.register(RegisterRequest.newBuilder().setId(id).build()));
        stub.unregister(UnregisterRequest.newBuilder().setId(id).build());
        assertStatus(Status.Code.FAILED_PRECONDITION, "Registration " + id + " is not registered",
                () -> stub.unregister(UnregisterRequest.newBuilder().setId(id).build()));
    }

    @Test
    void aCompileErrorIsInvalidArgumentWithTheDiagnostics() {
        StatusRuntimeException e = assertStatus(Status.Code.INVALID_ARGUMENT, null,
                () -> stub.upload(UploadRequest.newBuilder()
                        .setSource("public class Broken { int x = \"s\"; }").build()));
        String description = e.getStatus().getDescription();
        assertTrue(description.startsWith("Compilation of Broken failed\nerror: 1:31: incompatible types:"),
                description);
    }

    @Test
    void aNonInterceptorIsInvalidArgument() {
        assertStatus(Status.Code.INVALID_ARGUMENT,
                "p.Plain does not implement io.confluent.kafka.mockinjector.api.MockInterceptor",
                () -> stub.upload(UploadRequest.newBuilder().setSource("package p; public class Plain {}").build()));
    }

    private static StatusRuntimeException assertStatus(Status.Code code, String description, Executable call) {
        StatusRuntimeException e = assertThrows(StatusRuntimeException.class, call);
        assertEquals(code, e.getStatus().getCode());
        if (description != null) {
            assertEquals(description, e.getStatus().getDescription());
        }
        return e;
    }
}
