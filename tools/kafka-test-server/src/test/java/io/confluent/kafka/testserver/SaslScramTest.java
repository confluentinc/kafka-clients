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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import io.confluent.kafka.testserver.proto.Broker;
import io.confluent.kafka.testserver.proto.Cluster;
import io.confluent.kafka.testserver.proto.EnsureConsistentMetadataRequest;
import io.confluent.kafka.testserver.proto.SecurityProtocol;
import io.grpc.Status;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ScramCredentialInfo;
import org.apache.kafka.clients.admin.ScramMechanism;
import org.apache.kafka.clients.admin.UserScramCredentialAlteration;
import org.apache.kafka.clients.admin.UserScramCredentialDeletion;
import org.apache.kafka.clients.admin.UserScramCredentialUpsertion;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** SCRAM logins of Java's own clients, which show that the brokers are set up for them. */
class SaslScramTest {

    private static final List<String> MECHANISMS = List.of("SCRAM-SHA-256", "SCRAM-SHA-512");
    private static final List<SecurityProtocol> PROTOCOLS = List.of(
            SecurityProtocol.SECURITY_PROTOCOL_SASL_PLAINTEXT, SecurityProtocol.SECURITY_PROTOCOL_SASL_SSL);

    @TempDir
    static Path data;
    private static ServerProcess server;

    @BeforeAll
    static void startServer() throws Exception {
        server = new ServerProcess(data);
    }

    @AfterAll
    static void stopServer() throws Exception {
        if (server != null) {
            server.close();
        }
    }

    @AfterEach
    void cleanUp() {
        server.destroyAll();
    }

    private static void alterUser(Cluster cluster, Admin admin, UserScramCredentialAlteration alteration)
            throws Exception {
        admin.alterUserScramCredentials(List.of(alteration)).all().get(30, TimeUnit.SECONDS);
        server.clusters.ensureConsistentMetadata(
                EnsureConsistentMetadataRequest.newBuilder().setId(cluster.getId()).build());
    }

    private static void assertLogsIn(Cluster cluster, Map<String, Object> config) throws Exception {
        try (Admin admin = Admin.create(config)) {
            assertEquals(cluster.getClusterId(), admin.describeCluster().clusterId().get(30, TimeUnit.SECONDS));
        }
    }

    private static void assertRefused(Map<String, Object> config) {
        try (Admin admin = Admin.create(config)) {
            ExecutionException e = assertThrows(ExecutionException.class,
                    () -> admin.describeCluster().clusterId().get(30, TimeUnit.SECONDS));
            assertInstanceOf(SaslAuthenticationException.class, e.getCause(), e.toString());
            assertEquals("Authentication failed during authentication due to invalid credentials with SASL mechanism "
                    + config.get("sasl.mechanism"), e.getCause().getMessage());
        }
    }

    @Test
    void theReportedUserLogsInWithEveryMechanism() throws Exception {
        Cluster cluster = server.create(1, 1, true);
        String user = cluster.getSaslUsername();
        try (Admin admin = Clients.admin(cluster)) {
            Clients.createTopic(admin, "topic", 1, 1);
            long offset = 0;
            for (SecurityProtocol protocol : PROTOCOLS) {
                for (String mechanism : MECHANISMS) {
                    Clients.produce(Clients.scramConfig(cluster, protocol, mechanism, user,
                            cluster.getSaslPassword()), "topic");
                    assertEquals(++offset, Clients.latestOffset(admin, "topic"), protocol + " " + mechanism);
                    assertRefused(Clients.scramConfig(cluster, protocol, mechanism, user, "wrong"));
                    assertRefused(Clients.scramConfig(cluster, protocol, mechanism, "nobody",
                            cluster.getSaslPassword()));
                }
            }
        }
    }

    @Test
    void aUserCreatedLaterLogsInToEveryBroker() throws Exception {
        Cluster cluster = server.create(3, 1, false);
        SecurityProtocol protocol = SecurityProtocol.SECURITY_PROTOCOL_SASL_PLAINTEXT;
        String phrase = "a phrase, = and all";
        try (Admin admin = Clients.admin(cluster)) {
            alterUser(cluster, admin, new UserScramCredentialUpsertion("alice",
                    new ScramCredentialInfo(ScramMechanism.SCRAM_SHA_256, 8192), phrase));
            for (Broker broker : cluster.getBrokersList()) {
                // One bootstrap server: the first login is to this broker.
                Cluster only = cluster.toBuilder().clearBrokers().addBrokers(broker).build();
                assertLogsIn(cluster, Clients.scramConfig(only, protocol, "SCRAM-SHA-256", "alice", phrase));
                assertRefused(Clients.scramConfig(only, protocol, "SCRAM-SHA-512", "alice", phrase));
            }
            alterUser(cluster, admin, new UserScramCredentialDeletion("alice", ScramMechanism.SCRAM_SHA_256));
            for (Broker broker : cluster.getBrokersList()) {
                Cluster only = cluster.toBuilder().clearBrokers().addBrokers(broker).build();
                assertRefused(Clients.scramConfig(only, protocol, "SCRAM-SHA-256", "alice", phrase));
            }
        }
    }

    @Test
    void theMetadataOfAnUnknownClusterIsNotFound() {
        ServerProcess.assertStatus(Status.Code.NOT_FOUND, () -> server.clusters.ensureConsistentMetadata(
                EnsureConsistentMetadataRequest.newBuilder().setId("unknown").build()));
    }
}
