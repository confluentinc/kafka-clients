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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import io.confluent.kafka.testserver.proto.Broker;
import io.confluent.kafka.testserver.proto.BrokerRequest;
import io.confluent.kafka.testserver.proto.Cluster;
import io.confluent.kafka.testserver.proto.Controller;
import io.confluent.kafka.testserver.proto.CreateClusterRequest;
import io.confluent.kafka.testserver.proto.DeleteRequest;
import io.confluent.kafka.testserver.proto.EnsureConsistentMetadataRequest;
import io.confluent.kafka.testserver.proto.ListRequest;
import io.confluent.kafka.testserver.proto.RegisterRequest;
import io.confluent.kafka.testserver.proto.RegistrationState;
import io.confluent.kafka.testserver.proto.SecurityProtocol;
import io.confluent.kafka.testserver.proto.UnregisterRequest;
import io.confluent.kafka.testserver.proto.UploadRequest;
import io.confluent.kafka.testserver.proto.WaitForReadyBrokersRequest;
import io.grpc.Status;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.TopicPartitionReplica;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Drives the installed server through its gRPC API, with real Kafka clients. */
class TestServerTest {

    /** Makes every broker answer ListOffsets requests with UNKNOWN_SERVER_ERROR: %s throws. */
    private static final String LIST_OFFSETS_INTERCEPTOR = """
            package it;

            import static net.bytebuddy.matcher.ElementMatchers.named;

            import io.confluent.kafka.mockinjector.api.Interceptors;
            import io.confluent.kafka.mockinjector.api.MockInterceptor;
            import net.bytebuddy.agent.builder.AgentBuilder;
            import net.bytebuddy.asm.Advice;
            import org.apache.kafka.common.utils.internals.Exit;

            public class ListOffsetsInterceptor implements MockInterceptor {
                @Override
                public AgentBuilder configure(AgentBuilder builder, String registrationId) {
                    return builder.type(named("kafka.server.KafkaApis"))
                            .transform(Interceptors.advice(registrationId)
                                    .advice(named("handleListOffsetRequest"), Enter.class.getName()));
                }

                public static class Enter {
                    @Advice.OnMethodEnter
                    static void enter() {
                        %s;
                    }
                }
            }
            """;
    private static final String FAIL = LIST_OFFSETS_INTERCEPTOR.formatted(
            "throw new IllegalStateException(\"mocked\")");
    private static final String HALT = LIST_OFFSETS_INTERCEPTOR.formatted("Exit.halt(7, \"mocked halt\")");

    private static final String INACTIVE_CONTROLLER = """
            package it;

            import static net.bytebuddy.matcher.ElementMatchers.named;

            import io.confluent.kafka.mockinjector.api.Interceptors;
            import io.confluent.kafka.mockinjector.api.MockInterceptor;
            import net.bytebuddy.agent.builder.AgentBuilder;
            import net.bytebuddy.asm.Advice;

            public class InactiveController implements MockInterceptor {
                @Override
                public AgentBuilder configure(AgentBuilder builder, String registrationId) {
                    return builder.type(named("org.apache.kafka.controller.QuorumController"))
                            .transform(Interceptors.advice(registrationId)
                                    .advice(named("curClaimEpoch"), Exit.class.getName()));
                }

                public static class Exit {
                    @Advice.OnMethodExit
                    static void exit(@Advice.Return(readOnly = false) int epoch) {
                        epoch = -1;
                    }
                }
            }
            """;

    /** The brokers apply no metadata while this is registered. */
    private static final String HOLD_METADATA = """
            package it;

            import static net.bytebuddy.matcher.ElementMatchers.named;

            import io.confluent.kafka.mockinjector.api.Interceptors;
            import io.confluent.kafka.mockinjector.api.MockInterceptor;
            import io.confluent.kafka.mockinjector.api.RegistrationId;
            import net.bytebuddy.agent.builder.AgentBuilder;
            import net.bytebuddy.asm.Advice;

            public class HoldMetadata implements MockInterceptor {
                @Override
                public AgentBuilder configure(AgentBuilder builder, String registrationId) {
                    return builder.type(named("org.apache.kafka.metadata.publisher.ScramPublisher"))
                            .transform(Interceptors.advice(registrationId)
                                    .advice(named("onMetadataUpdate"), Enter.class.getName()));
                }

                public static class Enter {
                    @Advice.OnMethodEnter
                    static void enter(@RegistrationId String id) throws InterruptedException {
                        while (Interceptors.get(id) != null) {
                            Thread.sleep(20);
                        }
                    }
                }
            }
            """;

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
        server.injector.list(ListRequest.getDefaultInstance()).getRegistrationsList()
                .forEach(r -> server.injector.delete(DeleteRequest.newBuilder().setId(r.getId()).build()));
        server.destroyAll();
    }

    private static String upload(String source) {
        return server.injector.upload(UploadRequest.newBuilder().setSource(source).build()).getId();
    }

    private static void assertListOffsetsFails(Admin admin) {
        ExecutionException e = assertThrows(ExecutionException.class, () -> Clients.latestOffset(admin, "topic"));
        assertInstanceOf(UnknownServerException.class, e.getCause(), e.toString());
    }

    @Test
    void aCombinedClusterServesTheFourProtocols() throws Exception {
        Cluster cluster = server.clusters.createCluster(CreateClusterRequest.newBuilder()
                .setBrokers(1).setControllers(1).setCombined(true).setDisksPerBroker(2)
                .putServerProperties("num.partitions", "5").build());
        assertEquals(List.of(cluster), server.list());
        assertEquals(1, cluster.getBrokersCount());
        assertEquals(2, cluster.getBrokers(0).getLogDirsCount());
        assertTrue(cluster.getBrokers(0).getRunning());
        assertEquals("", cluster.getFailure());

        try (Admin admin = Clients.admin(cluster)) {
            assertEquals(cluster.getClusterId(), admin.describeCluster().clusterId().get(30, TimeUnit.SECONDS));
            Clients.createTopic(admin, "topic", 1, 1);
            long offset = 0;
            for (SecurityProtocol protocol : List.of(SecurityProtocol.SECURITY_PROTOCOL_PLAINTEXT,
                    SecurityProtocol.SECURITY_PROTOCOL_SSL, SecurityProtocol.SECURITY_PROTOCOL_SASL_PLAINTEXT,
                    SecurityProtocol.SECURITY_PROTOCOL_SASL_SSL)) {
                Clients.produce(cluster, protocol, "topic");
                assertEquals(++offset, Clients.latestOffset(admin, "topic"), protocol.toString());
            }
            // -1 partitions: the broker's num.partitions.
            Clients.createTopic(admin, "default-partitions", -1, 1);
            assertEquals(5, admin.describeTopics(List.of("default-partitions")).allTopicNames()
                    .get(30, TimeUnit.SECONDS).get("default-partitions").partitions().size());
            admin.deleteTopics(List.of("topic")).all().get(30, TimeUnit.SECONDS);
        }

        Path logs = Path.of(cluster.getBrokers(0).getLogDirs(0));
        assertTrue(Files.exists(logs));
        server.destroy(cluster);
        assertFalse(Files.exists(logs));
        assertEquals(List.of(), server.list());
        ServerProcess.assertStatus(Status.Code.NOT_FOUND, () -> server.destroy(cluster));
    }

    @Test
    void aClusterCanReplaceTheSaslUsers() throws Exception {
        Cluster cluster = server.clusters.createCluster(CreateClusterRequest.newBuilder()
                .setBrokers(1).setControllers(1).setCombined(true)
                .putServerProperties("listener.name.sasl_plaintext.plain.sasl.jaas.config",
                        "org.apache.kafka.common.security.plain.PlainLoginModule required user_alice=\"alice-secret\";")
                .build());
        Map<String, Object> config = Clients.config(cluster, SecurityProtocol.SECURITY_PROTOCOL_SASL_PLAINTEXT);
        try (Admin admin = Admin.create(config)) {
            ExecutionException error = assertThrows(ExecutionException.class,
                    () -> admin.describeCluster().clusterId().get(30, TimeUnit.SECONDS));
            assertInstanceOf(SaslAuthenticationException.class, error.getCause());
        }
        config.put("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required "
                + "username=\"alice\" password=\"alice-secret\";");
        try (Admin admin = Admin.create(config)) {
            assertEquals(cluster.getClusterId(), admin.describeCluster().clusterId().get(30, TimeUnit.SECONDS));
        }
        server.destroy(cluster);
    }

    /** Windows refuses to rename or delete an open or memory-mapped file, which takes the log directory offline. */
    @Test
    void aDeletedTopicLeavesItsBrokerUsable() throws Exception {
        Cluster cluster = server.clusters.createCluster(CreateClusterRequest.newBuilder()
                .setBrokers(1).setControllers(1).setCombined(true)
                .putServerProperties("file.delete.delay.ms", "500").build());
        try (Admin admin = Clients.admin(cluster)) {
            Clients.createTopic(admin, "kept", 1, 1);
            for (int round = 0; round < 3; round++) {
                Clients.createTopic(admin, "deleted", 2, 1);
                Clients.produce(cluster, SecurityProtocol.SECURITY_PROTOCOL_PLAINTEXT, "deleted");
                admin.deleteTopics(List.of("deleted")).all().get(30, TimeUnit.SECONDS);
                // Past file.delete.delay.ms: the files are gone, not only renamed.
                Thread.sleep(1500);
                Clients.produce(cluster, SecurityProtocol.SECURITY_PROTOCOL_PLAINTEXT, "kept");
                assertEquals(round + 1, Clients.latestOffset(admin, "kept"));
            }
            admin.describeLogDirs(List.of(0)).allDescriptions().get(30, TimeUnit.SECONDS).get(0)
                    .forEach((directory, description) -> assertNull(description.error(), directory));
        }
        assertEquals("", server.list().get(0).getFailure());
    }

    /** The move renames the directories of both replicas, and the moved one stays in use. */
    @Test
    void aReplicaMovesToAnotherDisk() throws Exception {
        Cluster cluster = server.clusters.createCluster(CreateClusterRequest.newBuilder()
                .setBrokers(1).setControllers(1).setCombined(true).setDisksPerBroker(2).build());
        TopicPartitionReplica replica = new TopicPartitionReplica("moved", 0, 0);
        try (Admin admin = Clients.admin(cluster)) {
            Clients.createTopic(admin, "moved", 1, 1);
            Clients.produce(cluster, SecurityProtocol.SECURITY_PROTOCOL_PLAINTEXT, "moved");
            String source = currentDirectory(admin, replica);
            String target = cluster.getBrokers(0).getLogDirsList().stream()
                    .filter(directory -> !directory.equals(source)).findFirst().orElseThrow();
            admin.alterReplicaLogDirs(Map.of(replica, target)).all().get(30, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (!target.equals(currentDirectory(admin, replica))) {
                assertTrue(System.nanoTime() < deadline, "The replica did not move");
                Thread.sleep(100);
            }
            Clients.produce(cluster, SecurityProtocol.SECURITY_PROTOCOL_PLAINTEXT, "moved");
            assertEquals(2, Clients.latestOffset(admin, "moved"));
            admin.describeLogDirs(List.of(0)).allDescriptions().get(30, TimeUnit.SECONDS).get(0)
                    .forEach((directory, description) -> assertNull(description.error(), directory));
        }
        assertEquals("", server.list().get(0).getFailure());
    }

    private static String currentDirectory(Admin admin, TopicPartitionReplica replica) throws Exception {
        return admin.describeReplicaLogDirs(List.of(replica)).all().get(30, TimeUnit.SECONDS)
                .get(replica).getCurrentReplicaLogDir();
    }

    @Test
    void aRestartedBrokerKeepsItsAddressesAndData() throws Exception {
        Cluster cluster = server.create(3, 1, false);
        assertEquals(List.of(3000), cluster.getControllersList().stream().map(Controller::getNodeId).toList());
        assertEquals(List.of(0, 1, 2), cluster.getBrokersList().stream().map(Broker::getNodeId).toList());
        // An outgoing connection could take a stopped broker's port in the ephemeral range, from 32768 on Linux.
        for (Broker each : cluster.getBrokersList()) {
            assertTrue(each.getListenersList().stream().allMatch(listener -> listener.getPort() < 32_768),
                    each.toString());
        }
        assertTrue(cluster.getControllers(0).getPort() < 32_768, cluster.getControllers(0).toString());
        BrokerRequest broker = BrokerRequest.newBuilder().setId(cluster.getId()).setNodeId(1).build();
        WaitForReadyBrokersRequest ready = WaitForReadyBrokersRequest.newBuilder().setId(cluster.getId()).build();

        try (Admin admin = Clients.admin(cluster)) {
            Clients.createTopic(admin, "topic", 1, 3);
            Clients.produce(cluster, SecurityProtocol.SECURITY_PROTOCOL_PLAINTEXT, "topic");

            ServerProcess.assertStatus(Status.Code.FAILED_PRECONDITION, () -> server.clusters.startBroker(broker));
            server.clusters.shutdownBroker(broker);
            ServerProcess.assertStatus(Status.Code.FAILED_PRECONDITION, () -> server.clusters.shutdownBroker(broker));
            server.clusters.waitForReadyBrokers(ready);
            assertEquals(2, admin.describeCluster().nodes().get(30, TimeUnit.SECONDS).size());
            Cluster stopped = server.list().get(0);
            assertFalse(stopped.getBrokers(1).getRunning());
            assertEquals(cluster.getBrokers(1).getListenersList(), stopped.getBrokers(1).getListenersList());

            server.clusters.startBroker(broker);
            server.clusters.waitForReadyBrokers(ready);
            assertEquals(cluster, server.list().get(0));
            for (SecurityProtocol protocol : List.of(SecurityProtocol.SECURITY_PROTOCOL_PLAINTEXT,
                    SecurityProtocol.SECURITY_PROTOCOL_SASL_SSL)) {
                Cluster only = cluster.toBuilder().clearBrokers().addBrokers(cluster.getBrokers(1)).build();
                Clients.produce(only, protocol, "topic");
            }
            assertEquals(3, Clients.latestOffset(admin, "topic"));
        }
    }

    @Test
    void anInterceptorActsOnEveryClusterUntilUnregistered() throws Exception {
        Cluster first = server.create(1, 1, true);
        Cluster second = server.create(1, 1, true);
        assertNotEquals(first.getClusterId(), second.getClusterId());
        try (Admin a = Clients.admin(first); Admin b = Clients.admin(second)) {
            Clients.createTopic(a, "topic", 1, 1);
            Clients.createTopic(b, "topic", 1, 1);
            assertEquals(0, Clients.latestOffset(a, "topic"));

            String id = upload(FAIL);
            assertEquals(RegistrationState.REGISTRATION_STATE_REGISTERED,
                    server.injector.list(ListRequest.getDefaultInstance()).getRegistrations(0).getState());
            assertListOffsetsFails(a);
            assertListOffsetsFails(b);

            server.injector.unregister(UnregisterRequest.newBuilder().setId(id).build());
            assertEquals(0, Clients.latestOffset(a, "topic"));
            assertEquals(0, Clients.latestOffset(b, "topic"));

            server.injector.register(RegisterRequest.newBuilder().setId(id).build());
            assertListOffsetsFails(a);

            server.injector.delete(DeleteRequest.newBuilder().setId(id).build());
            assertEquals(0, Clients.latestOffset(a, "topic"));
            assertEquals(0, server.injector.list(ListRequest.getDefaultInstance()).getRegistrationsCount());
        }
    }

    @Test
    void aHaltingBrokerFailsOnlyItsCluster() throws Exception {
        Cluster halting = server.create(1, 1, true);
        Cluster other = server.create(1, 1, true);
        try (Admin a = Clients.admin(halting); Admin b = Clients.admin(other)) {
            Clients.createTopic(a, "topic", 1, 1);
            Clients.createTopic(b, "topic", 1, 1);
            String id = upload(HALT);
            assertListOffsetsFails(a);
            server.injector.delete(DeleteRequest.newBuilder().setId(id).build());

            for (Cluster cluster : server.list()) {
                if (cluster.getId().equals(halting.getId())) {
                    assertTrue(cluster.getFailure().endsWith("asked the JVM to halt with status 7: mocked halt"),
                            cluster.getFailure());
                } else {
                    assertEquals("", cluster.getFailure());
                }
            }
            assertEquals(0, Clients.latestOffset(b, "topic"));
        }
    }

    @Test
    void aControllerThatIsNotActiveIsReportedWithinTheTimeout() {
        Cluster cluster = server.create(1, 1, true);
        upload(INACTIVE_CONTROLLER);
        long start = System.nanoTime();
        ServerProcess.assertStatus(Status.Code.DEADLINE_EXCEEDED, () -> server.clusters.waitForReadyBrokers(
                WaitForReadyBrokersRequest.newBuilder().setId(cluster.getId()).setTimeoutMs(500).build()));
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(20), "waited past its timeout");
    }

    @Test
    void theMetadataIsConsistentOnceTheBrokersAppliedIt() throws Exception {
        Cluster cluster = server.create(1, 1, true);
        EnsureConsistentMetadataRequest request =
                EnsureConsistentMetadataRequest.newBuilder().setId(cluster.getId()).build();
        String id = upload(HOLD_METADATA);
        try (Admin admin = Clients.admin(cluster)) {
            Clients.createTopic(admin, "topic", 1, 1);
        }
        ServerProcess.assertStatus(Status.Code.DEADLINE_EXCEEDED, () ->
                server.clusters.ensureConsistentMetadata(request.toBuilder().setTimeoutMs(300).build()));
        server.injector.delete(DeleteRequest.newBuilder().setId(id).build());
        server.clusters.ensureConsistentMetadata(request);
    }

    @Test
    void aDestroyedClusterLeavesNoBrokerInMemory() throws Exception {
        Cluster cluster = server.create(2, 1, true);
        try (Admin admin = Clients.admin(cluster)) {
            Clients.createTopic(admin, "topic", 2, 2);
        }
        assertEquals(2, liveBrokers());
        server.destroy(cluster);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (liveBrokers() > 0) {
            assertTrue(System.nanoTime() < deadline, "a stopped broker is still referenced");
            Thread.sleep(200);
        }
    }

    // The histogram counts live objects only: it starts with a full collection.
    private static long liveBrokers() throws Exception {
        Process jcmd = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "jcmd").toString(),
                Long.toString(server.process.pid()), "GC.class_histogram").redirectErrorStream(true).start();
        String output = new String(jcmd.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, jcmd.waitFor(), output);
        return output.lines().map(line -> line.trim().split("\\s+"))
                .filter(columns -> columns.length > 3 && columns[3].equals("kafka.server.BrokerServer"))
                .mapToLong(columns -> Long.parseLong(columns[1])).sum();
    }

    @Test
    void anInvalidClusterIsRejected() {
        ServerProcess.assertStatus(Status.Code.INVALID_ARGUMENT, () -> server.create(0, 1, false));
        ServerProcess.assertStatus(Status.Code.INVALID_ARGUMENT, () -> server.create(1, 0, false));
        ServerProcess.assertStatus(Status.Code.INTERNAL, () -> server.clusters.createCluster(CreateClusterRequest.newBuilder()
                .setBrokers(1).setControllers(1).setCombined(true)
                .putServerProperties("num.partitions", "many").build()));
        assertEquals(List.of(), server.list());

        Cluster combined = server.create(1, 1, true);
        ServerProcess.assertStatus(Status.Code.FAILED_PRECONDITION, () -> server.clusters.shutdownBroker(
                BrokerRequest.newBuilder().setId(combined.getId()).setNodeId(0).build()));
    }

    @Test
    void theServerStopsWithItsInputAndDeletesItsData(@TempDir Path directory) throws Exception {
        try (ServerProcess own = new ServerProcess(directory)) {
            own.clusters.createCluster(CreateClusterRequest.newBuilder()
                    .setBrokers(1).setControllers(1).setCombined(true).build());
            Path serverData = directory.resolve("server-" + own.process.pid());
            assertTrue(Files.isDirectory(serverData));
            assertTrue(own.stop(Duration.ofSeconds(20)), "still running after its input ended");
            assertEquals(0, own.process.exitValue());
        }
        // What a stopping server leaves, the next one deletes.
        Files.writeString(Files.createDirectories(directory.resolve("server-999999999")).resolve("f"), "x",
                StandardCharsets.UTF_8);
        try (ServerProcess next = new ServerProcess(directory);
                var entries = Files.list(directory)) {
            assertEquals(List.of("server-" + next.process.pid()),
                    entries.map(path -> path.getFileName().toString()).toList());
        }
    }
}
