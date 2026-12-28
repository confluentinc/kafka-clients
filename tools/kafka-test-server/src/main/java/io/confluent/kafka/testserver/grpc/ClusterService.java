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

import java.time.Duration;

import com.google.protobuf.ByteString;
import io.confluent.kafka.testserver.cluster.ClusterException;
import io.confluent.kafka.testserver.cluster.ClusterManager;
import io.confluent.kafka.testserver.cluster.ClusterSpec;
import io.confluent.kafka.testserver.cluster.TestCluster;
import io.confluent.kafka.testserver.proto.Broker;
import io.confluent.kafka.testserver.proto.BrokerRequest;
import io.confluent.kafka.testserver.proto.BrokerResponse;
import io.confluent.kafka.testserver.proto.ClientCertificate;
import io.confluent.kafka.testserver.proto.Cluster;
import io.confluent.kafka.testserver.proto.Controller;
import io.confluent.kafka.testserver.proto.CreateClientCertificateRequest;
import io.confluent.kafka.testserver.proto.CreateClusterRequest;
import io.confluent.kafka.testserver.proto.DestroyClusterRequest;
import io.confluent.kafka.testserver.proto.DestroyClusterResponse;
import io.confluent.kafka.testserver.proto.EnsureConsistentMetadataRequest;
import io.confluent.kafka.testserver.proto.EnsureConsistentMetadataResponse;
import io.confluent.kafka.testserver.proto.KafkaClusterServiceGrpc;
import io.confluent.kafka.testserver.proto.ListClustersRequest;
import io.confluent.kafka.testserver.proto.ListClustersResponse;
import io.confluent.kafka.testserver.proto.Listener;
import io.confluent.kafka.testserver.proto.SecurityProtocol;
import io.confluent.kafka.testserver.proto.WaitForReadyBrokersRequest;
import io.confluent.kafka.testserver.proto.WaitForReadyBrokersResponse;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

/** The {@code KafkaClusterService} implementation, over a {@link ClusterManager}. */
public final class ClusterService extends KafkaClusterServiceGrpc.KafkaClusterServiceImplBase {

    private static final long DEFAULT_WAIT_MS = 60_000;
    private static final String DEFAULT_COMMON_NAME = "client";
    private static final String DEFAULT_STORE_PASSWORD = "changeit";

    private final ClusterManager clusters;

    /**
     * Creates the service.
     *
     * @param clusters the clusters it manages
     */
    public ClusterService(ClusterManager clusters) {
        this.clusters = clusters;
    }

    @Override
    public void createCluster(CreateClusterRequest request, StreamObserver<Cluster> response) {
        answer(response, () -> {
            TestCluster cluster = clusters.create(new ClusterSpec(request.getBrokers(), request.getControllers(),
                    request.getCombined(), request.getDisksPerBroker() == 0 ? 1 : request.getDisksPerBroker(),
                    request.getOauth(), request.getServerPropertiesMap()));
            if (Context.current().isCancelled()) {
                // Nobody is left to receive the id, so nobody would destroy it.
                clusters.destroy(cluster.id());
            }
            return describe(cluster);
        });
    }

    @Override
    public void destroyCluster(DestroyClusterRequest request, StreamObserver<DestroyClusterResponse> response) {
        answer(response, () -> {
            clusters.destroy(request.getId());
            return DestroyClusterResponse.getDefaultInstance();
        });
    }

    @Override
    public void listClusters(ListClustersRequest request, StreamObserver<ListClustersResponse> response) {
        answer(response, () -> {
            ListClustersResponse.Builder builder = ListClustersResponse.newBuilder();
            clusters.list().forEach(cluster -> builder.addClusters(describe(cluster)));
            return builder.build();
        });
    }

    @Override
    public void shutdownBroker(BrokerRequest request, StreamObserver<BrokerResponse> response) {
        answer(response, () -> {
            clusters.shutdownBroker(request.getId(), request.getNodeId());
            return BrokerResponse.getDefaultInstance();
        });
    }

    @Override
    public void startBroker(BrokerRequest request, StreamObserver<BrokerResponse> response) {
        answer(response, () -> {
            clusters.startBroker(request.getId(), request.getNodeId());
            return BrokerResponse.getDefaultInstance();
        });
    }

    @Override
    public void waitForReadyBrokers(WaitForReadyBrokersRequest request,
            StreamObserver<WaitForReadyBrokersResponse> response) {
        answer(response, () -> {
            long timeoutMs = request.getTimeoutMs() == 0 ? DEFAULT_WAIT_MS : request.getTimeoutMs();
            clusters.waitForReadyBrokers(request.getId(), Duration.ofMillis(timeoutMs));
            return WaitForReadyBrokersResponse.getDefaultInstance();
        });
    }

    @Override
    public void ensureConsistentMetadata(EnsureConsistentMetadataRequest request,
            StreamObserver<EnsureConsistentMetadataResponse> response) {
        answer(response, () -> {
            long timeoutMs = request.getTimeoutMs() == 0 ? DEFAULT_WAIT_MS : request.getTimeoutMs();
            clusters.ensureConsistentMetadata(request.getId(), Duration.ofMillis(timeoutMs));
            return EnsureConsistentMetadataResponse.getDefaultInstance();
        });
    }

    @Override
    public void createClientCertificate(CreateClientCertificateRequest request,
            StreamObserver<ClientCertificate> response) {
        answer(response, () -> {
            String storePassword = request.getStorePassword().isEmpty()
                    ? DEFAULT_STORE_PASSWORD : request.getStorePassword();
            String keyPassword = request.getKeyPassword().isEmpty() ? storePassword : request.getKeyPassword();
            var certificate = clusters.createClientCertificate(
                    request.getCommonName().isEmpty() ? DEFAULT_COMMON_NAME : request.getCommonName(),
                    storePassword, keyPassword, request.getUntrusted());
            return ClientCertificate.newBuilder()
                    .setJks(ByteString.copyFrom(certificate.jks()))
                    .setPkcs12(ByteString.copyFrom(certificate.pkcs12()))
                    .setLegacyPkcs12(ByteString.copyFrom(certificate.legacyPkcs12()))
                    .setCertificateChainPem(certificate.chainPem())
                    .setPrivateKeyPem(certificate.privateKeyPem())
                    .setEncryptedPrivateKeyPem(certificate.encryptedPrivateKeyPem())
                    .setTrustStoreJks(ByteString.copyFrom(certificate.trustStoreJks()))
                    .setTrustStorePkcs12(ByteString.copyFrom(certificate.trustStorePkcs12()))
                    .setStorePassword(storePassword)
                    .setKeyPassword(keyPassword)
                    .build();
        });
    }

    private static Cluster describe(TestCluster cluster) {
        Cluster.Builder builder = Cluster.newBuilder()
                .setId(cluster.id())
                .setClusterId(cluster.clusterId())
                .setCaCertificatePem(cluster.caPem())
                .setSaslUsername(TestCluster.SASL_USERNAME)
                .setSaslPassword(TestCluster.SASL_PASSWORD)
                .setFailure(cluster.failure());
        for (TestCluster.BrokerInfo broker : cluster.brokers()) {
            Broker.Builder info = Broker.newBuilder()
                    .setNodeId(broker.nodeId())
                    .addAllLogDirs(broker.logDirs())
                    .setRunning(broker.running());
            broker.ports().forEach((protocol, port) -> info.addListeners(Listener.newBuilder()
                    .setProtocol(SecurityProtocol.valueOf("SECURITY_PROTOCOL_" + protocol.name))
                    .setHost(TestCluster.HOST)
                    .setPort(port)));
            builder.addBrokers(info);
        }
        for (TestCluster.ControllerInfo controller : cluster.controllers()) {
            builder.addControllers(Controller.newBuilder()
                    .setNodeId(controller.nodeId())
                    .setHost(TestCluster.HOST)
                    .setPort(controller.port()));
        }
        return builder.build();
    }

    private interface Operation<T> {
        T run() throws ClusterException;
    }

    private static <T> void answer(StreamObserver<T> response, Operation<T> operation) {
        T value;
        try {
            value = operation.run();
        } catch (ClusterException e) {
            Status status = switch (e.kind()) {
                case INVALID_ARGUMENT -> Status.INVALID_ARGUMENT;
                case NOT_FOUND -> Status.NOT_FOUND;
                case FAILED_PRECONDITION -> Status.FAILED_PRECONDITION;
                case DEADLINE_EXCEEDED -> Status.DEADLINE_EXCEEDED;
                case INTERNAL -> Status.INTERNAL;
            };
            response.onError(status.withDescription(e.getMessage()).withCause(e).asRuntimeException());
            return;
        }
        response.onNext(value);
        response.onCompleted();
    }
}
