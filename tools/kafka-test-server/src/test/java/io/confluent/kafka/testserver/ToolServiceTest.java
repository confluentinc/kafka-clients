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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import com.google.protobuf.ByteString;
import io.confluent.kafka.testserver.proto.Cluster;
import io.confluent.kafka.testserver.proto.KafkaToolServiceGrpc;
import io.confluent.kafka.testserver.proto.RunToolRequest;
import io.confluent.kafka.testserver.proto.SecurityProtocol;
import io.confluent.kafka.testserver.proto.StopToolRequest;
import io.confluent.kafka.testserver.proto.ToolResult;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Runs Kafka's tools through the installed server. */
class ToolServiceTest {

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

    @Test
    void aToolReadsItsInputAndFiles() throws Exception {
        Cluster cluster = server.create(1, 1, true);
        String bootstrap = Clients.bootstrap(cluster, SecurityProtocol.SECURITY_PROTOCOL_PLAINTEXT);
        ToolResult produced = server.tools.runTool(RunToolRequest.newBuilder()
                .setMainClass("org.apache.kafka.tools.ConsoleProducer")
                .addAllArgs(List.of("--bootstrap-server", bootstrap, "--topic", "tool"))
                .setStdin(ByteString.copyFromUtf8("één\ntwo\n"))
                .setTimeoutMs(60_000).build());
        assertEquals(0, produced.getExitCode(), produced.getStderr().toStringUtf8());

        ToolResult consumed = server.tools.runTool(RunToolRequest.newBuilder()
                .setMainClass("org.apache.kafka.tools.consumer.ConsoleConsumer")
                .addAllArgs(List.of("--bootstrap-server", bootstrap, "--topic", "tool", "--from-beginning",
                        "--max-messages", "2", "--command-config", "client.properties"))
                .putFiles("client.properties", ByteString.copyFromUtf8("client.id=from-file\n"))
                .setTimeoutMs(60_000).build());
        assertEquals(0, consumed.getExitCode(), consumed.getStderr().toStringUtf8());
        assertEquals("één\ntwo\n", consumed.getStdout().toStringUtf8().replace("\r", ""));

        ToolResult failed = server.tools.runTool(RunToolRequest.newBuilder()
                .setMainClass("org.apache.kafka.tools.ConsoleProducer").setTimeoutMs(60_000).build());
        assertEquals(1, failed.getExitCode());
        assertTrue(failed.getStderr().toStringUtf8().contains("bootstrap-server"));
    }

    @Test
    void aStartedToolRunsUntilStopped() throws Exception {
        Cluster cluster = server.create(1, 1, true);
        String bootstrap = Clients.bootstrap(cluster, SecurityProtocol.SECURITY_PROTOCOL_PLAINTEXT);
        try (Admin admin = Clients.admin(cluster)) {
            Clients.createTopic(admin, "topic", 1, 1);
            String id = server.tools.startTool(RunToolRequest.newBuilder()
                    .setMainClass("org.apache.kafka.tools.ProducerPerformance")
                    .addAllArgs(List.of("--topic", "topic", "--num-records", "100000000", "--record-size", "10",
                            "--throughput", "100", "--bootstrap-server", bootstrap)).build()).getId();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (Clients.latestOffset(admin, "topic") == 0) {
                assertTrue(System.nanoTime() < deadline, "the tool produced nothing");
                Thread.sleep(100);
            }
            StopToolRequest stop = StopToolRequest.newBuilder().setId(id).build();
            assertNotEquals(0, server.tools.stopTool(stop).getExitCode());
            ServerProcess.assertStatus(Status.Code.NOT_FOUND, () -> server.tools.stopTool(stop));
        }
    }

    @Test
    void aRunningToolEndsWithTheServer(@TempDir Path directory) throws Exception {
        try (ServerProcess own = new ServerProcess(directory)) {
            // Never answered: the server goes away first.
            KafkaToolServiceGrpc.newStub(own.tools.getChannel()).runTool(RunToolRequest.newBuilder()
                    .setMainClass("org.apache.kafka.tools.consumer.ConsoleConsumer")
                    .addAllArgs(List.of("--bootstrap-server", "127.0.0.1:1", "--topic", "none")).build(),
                    new StreamObserver<>() {
                        @Override
                        public void onNext(ToolResult result) {
                        }

                        @Override
                        public void onError(Throwable error) {
                        }

                        @Override
                        public void onCompleted() {
                        }
                    });
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            List<ProcessHandle> tools = List.of();
            while (tools.isEmpty()) {
                assertTrue(System.nanoTime() < deadline, "the tool did not start");
                Thread.sleep(50);
                tools = own.process.children().toList();
            }
            // Past the short time in which a new process is not registered yet.
            Thread.sleep(500);
            assertTrue(own.stop(Duration.ofSeconds(20)), "still running after its input ended");
            for (ProcessHandle tool : tools) {
                tool.onExit().get(20, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void aToolIsKilledAtItsTimeoutAndCannotLeaveItsDirectory() {
        RunToolRequest.Builder tool = RunToolRequest.newBuilder()
                .setMainClass("org.apache.kafka.tools.consumer.ConsoleConsumer")
                .addAllArgs(List.of("--bootstrap-server", "127.0.0.1:1", "--topic", "none"));
        ServerProcess.assertStatus(Status.Code.DEADLINE_EXCEEDED,
                () -> server.tools.runTool(tool.clone().setTimeoutMs(500).build()));
        for (String name : List.of("../escape", "/absolute", "a/b", "a\\b", "..", ".", "")) {
            ServerProcess.assertStatus(Status.Code.INVALID_ARGUMENT,
                    () -> server.tools.runTool(tool.clone().putFiles(name, ByteString.EMPTY).build()));
        }
        ServerProcess.assertStatus(Status.Code.INVALID_ARGUMENT,
                () -> server.tools.runTool(RunToolRequest.getDefaultInstance()));
    }
}
