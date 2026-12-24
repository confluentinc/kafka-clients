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

package io.confluent.kafka.testserver.grpc;

import java.io.IOException;

import io.confluent.kafka.testserver.cluster.BrokerCertificates;
import io.confluent.kafka.testserver.oauth.OAuthServer;
import io.confluent.kafka.testserver.oauth.RegisteredClient;
import io.confluent.kafka.testserver.proto.CreateOAuthClientRequest;
import io.confluent.kafka.testserver.proto.OAuthClient;
import io.confluent.kafka.testserver.proto.OAuthClientDescription;
import io.confluent.kafka.testserver.proto.OAuthClientRequest;
import io.confluent.kafka.testserver.proto.OAuthServiceGrpc;
import io.confluent.kafka.testserver.proto.RotateSigningKeyResponse;
import io.confluent.kafka.testserver.proto.SetTokenSettingsRequest;
import io.confluent.kafka.testserver.proto.SetTokenSettingsResponse;
import io.confluent.kafka.testserver.proto.SignAssertionRequest;
import io.confluent.kafka.testserver.proto.SignAssertionResponse;
import io.confluent.kafka.testserver.proto.TokenSettings;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.stub.StreamObserver;
import org.jose4j.lang.JoseException;

/** The {@code OAuthService} implementation, over an {@link OAuthServer}. */
public final class OAuthService extends OAuthServiceGrpc.OAuthServiceImplBase {

    private final OAuthServer oauth;

    /**
     * Creates the service.
     *
     * @param oauth the login server
     */
    public OAuthService(OAuthServer oauth) {
        this.oauth = oauth;
    }

    @Override
    public void createOAuthClient(CreateOAuthClientRequest request, StreamObserver<OAuthClient> response) {
        answer(response, () -> {
            RegisteredClient client = oauth.register(request.getId(), request.getSecret(),
                    request.getAssertionAlgorithm(), checked(request.getSettings()));
            if (client == null) {
                throw Status.ALREADY_EXISTS.withDescription("Client " + request.getId() + " exists").asException();
            }
            return OAuthClient.newBuilder()
                    .setId(client.id())
                    .setSecret(client.secret())
                    .setPrivateKeyPem(client.assertionKey() == null ? ""
                            : BrokerCertificates.pem("PRIVATE KEY", client.assertionKey().getPrivateKey().getEncoded()))
                    .setTokenUrl(oauth.tokenUrl())
                    .setHttpsTokenUrl(oauth.httpsTokenUrl())
                    .build();
        });
    }

    @Override
    public void setTokenSettings(SetTokenSettingsRequest request, StreamObserver<SetTokenSettingsResponse> response) {
        answer(response, () -> {
            client(request.getId()).setSettings(checked(request.getSettings()));
            return SetTokenSettingsResponse.getDefaultInstance();
        });
    }

    @Override
    public void describeOAuthClient(OAuthClientRequest request, StreamObserver<OAuthClientDescription> response) {
        answer(response, () -> {
            RegisteredClient client = client(request.getId());
            return OAuthClientDescription.newBuilder()
                    .setTokenRequests(client.requests()).setTokensIssued(client.issued()).build();
        });
    }

    @Override
    public void rotateSigningKey(OAuthClientRequest request, StreamObserver<RotateSigningKeyResponse> response) {
        answer(response, () -> {
            oauth.rotateSigningKey(client(request.getId()));
            return RotateSigningKeyResponse.getDefaultInstance();
        });
    }

    @Override
    public void signAssertion(SignAssertionRequest request, StreamObserver<SignAssertionResponse> response) {
        answer(response, () -> {
            RegisteredClient client = client(request.getId());
            if (client.assertionKey() == null) {
                throw Status.FAILED_PRECONDITION.withDescription("Client " + client.id() + " has no key pair")
                        .asException();
            }
            String audience = request.getAudience().isEmpty() ? oauth.tokenUrl() : request.getAudience();
            return SignAssertionResponse.newBuilder()
                    .setAssertion(client.signAssertion(audience, request.getLifetimeMs())).build();
        });
    }

    private RegisteredClient client(String id) throws StatusException {
        RegisteredClient client = oauth.client(id);
        if (client == null) {
            throw Status.NOT_FOUND.withDescription("No OAuth client " + id).asException();
        }
        return client;
    }

    private static TokenSettings checked(TokenSettings settings) {
        int status = settings.getFailure().getHttpStatus();
        if (settings.getDelayMs() < 0 || settings.getFailure().getRequests() < 0
                || status != 0 && (status < 400 || status > 599)) {
            throw new IllegalArgumentException("Impossible token settings: " + settings);
        }
        return settings;
    }

    private interface Operation<T> {
        T run() throws StatusException, JoseException, IOException, InterruptedException;
    }

    private static <T> void answer(StreamObserver<T> response, Operation<T> operation) {
        T value;
        try {
            value = operation.run();
        } catch (StatusException e) {
            response.onError(e);
            return;
        } catch (IllegalArgumentException e) {
            response.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage()).withCause(e).asException());
            return;
        } catch (JoseException | IOException | InterruptedException e) {
            response.onError(Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asException());
            return;
        }
        response.onNext(value);
        response.onCompleted();
    }
}
