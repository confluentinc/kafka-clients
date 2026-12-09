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

import io.confluent.kafka.mockinjector.grpc.proto.DeleteRequest;
import io.confluent.kafka.mockinjector.grpc.proto.DeleteResponse;
import io.confluent.kafka.mockinjector.grpc.proto.ListRequest;
import io.confluent.kafka.mockinjector.grpc.proto.ListResponse;
import io.confluent.kafka.mockinjector.grpc.proto.MockInjectorServiceGrpc;
import io.confluent.kafka.mockinjector.grpc.proto.RegisterRequest;
import io.confluent.kafka.mockinjector.grpc.proto.RegisterResponse;
import io.confluent.kafka.mockinjector.grpc.proto.RegistrationInfo;
import io.confluent.kafka.mockinjector.grpc.proto.RegistrationState;
import io.confluent.kafka.mockinjector.grpc.proto.UnregisterRequest;
import io.confluent.kafka.mockinjector.grpc.proto.UnregisterResponse;
import io.confluent.kafka.mockinjector.grpc.proto.UploadRequest;
import io.confluent.kafka.mockinjector.grpc.proto.UploadResponse;
import io.confluent.kafka.mockinjector.registry.Registration;
import io.confluent.kafka.mockinjector.registry.RegistrationException;
import io.confluent.kafka.mockinjector.registry.RegistrationStore;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

/**
 * The {@code MockInjectorService} implementation: each RPC maps to one
 * {@link RegistrationStore} operation, and each {@link RegistrationException.Kind} to the gRPC
 * status code of the same name. The status description carries the message followed by the
 * diagnostics, one per line.
 */
public final class MockInjectorService extends MockInjectorServiceGrpc.MockInjectorServiceImplBase {

    private final RegistrationStore store;

    /**
     * Creates the service.
     *
     * @param store the registration store
     */
    public MockInjectorService(RegistrationStore store) {
        this.store = store;
    }

    @Override
    public void upload(UploadRequest request, StreamObserver<UploadResponse> response) {
        try {
            RegistrationStore.UploadResult result = store.upload(request.getSource(),
                    request.hasClassName() ? request.getClassName() : null);
            reply(response, UploadResponse.newBuilder()
                    .setId(result.id())
                    .addAllDiagnostics(result.warnings())
                    .build());
        } catch (RegistrationException e) {
            fail(response, e);
        }
    }

    @Override
    public void register(RegisterRequest request, StreamObserver<RegisterResponse> response) {
        try {
            store.register(request.getId());
            reply(response, RegisterResponse.getDefaultInstance());
        } catch (RegistrationException e) {
            fail(response, e);
        }
    }

    @Override
    public void unregister(UnregisterRequest request, StreamObserver<UnregisterResponse> response) {
        try {
            store.unregister(request.getId());
            reply(response, UnregisterResponse.getDefaultInstance());
        } catch (RegistrationException e) {
            fail(response, e);
        }
    }

    @Override
    public void delete(DeleteRequest request, StreamObserver<DeleteResponse> response) {
        try {
            store.delete(request.getId());
            reply(response, DeleteResponse.getDefaultInstance());
        } catch (RegistrationException e) {
            fail(response, e);
        }
    }

    @Override
    public void list(ListRequest request, StreamObserver<ListResponse> response) {
        ListResponse.Builder builder = ListResponse.newBuilder();
        for (RegistrationStore.Info info : store.list()) {
            builder.addRegistrations(RegistrationInfo.newBuilder()
                    .setId(info.id())
                    .setClassName(info.className())
                    .setState(info.state() == Registration.State.REGISTERED
                            ? RegistrationState.REGISTRATION_STATE_REGISTERED
                            : RegistrationState.REGISTRATION_STATE_UNREGISTERED));
        }
        reply(response, builder.build());
    }

    private static <T> void reply(StreamObserver<T> response, T value) {
        response.onNext(value);
        response.onCompleted();
    }

    private static void fail(StreamObserver<?> response, RegistrationException e) {
        Status status = switch (e.kind()) {
            case NOT_FOUND -> Status.NOT_FOUND;
            case FAILED_PRECONDITION -> Status.FAILED_PRECONDITION;
            case INVALID_ARGUMENT -> Status.INVALID_ARGUMENT;
            case INTERNAL -> Status.INTERNAL;
        };
        StringBuilder description = new StringBuilder(String.valueOf(e.getMessage()));
        for (String diagnostic : e.diagnostics()) {
            description.append('\n').append(diagnostic);
        }
        response.onError(status.withDescription(description.toString()).asRuntimeException());
    }
}
