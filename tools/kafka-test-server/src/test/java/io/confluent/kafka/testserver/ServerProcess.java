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
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import io.confluent.kafka.testserver.proto.Cluster;
import io.confluent.kafka.testserver.proto.CreateClusterRequest;
import io.confluent.kafka.testserver.proto.DestroyClusterRequest;
import io.confluent.kafka.testserver.proto.KafkaClusterServiceGrpc;
import io.confluent.kafka.testserver.proto.KafkaClusterServiceGrpc.KafkaClusterServiceBlockingStub;
import io.confluent.kafka.testserver.proto.KafkaToolServiceGrpc;
import io.confluent.kafka.testserver.proto.KafkaToolServiceGrpc.KafkaToolServiceBlockingStub;
import io.confluent.kafka.testserver.proto.ListClustersRequest;
import io.confluent.kafka.testserver.proto.MockInjectorServiceGrpc;
import io.confluent.kafka.testserver.proto.MockInjectorServiceGrpc.MockInjectorServiceBlockingStub;
import io.confluent.kafka.testserver.proto.OAuthServiceGrpc;
import io.confluent.kafka.testserver.proto.OAuthServiceGrpc.OAuthServiceBlockingStub;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;

/** The installed server in a process of its own, started and called as the test harnesses do. */
final class ServerProcess implements AutoCloseable {

    final Process process;
    final KafkaClusterServiceBlockingStub clusters;
    final KafkaToolServiceBlockingStub tools;
    final MockInjectorServiceBlockingStub injector;
    final OAuthServiceBlockingStub oauth;
    private final ManagedChannel channel;

    ServerProcess(Path dataDirectory) throws IOException {
        Path install = Path.of(System.getProperty("testserver.install"));
        process = new ProcessBuilder(new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "@" + install.resolve("server.args"),
                "-cp", install.resolve("lib") + java.io.File.separator + "*",
                TestServer.class.getName(),
                "--data-dir", dataDirectory.toString())))
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
        BufferedReader stdout = new BufferedReader(
                new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));
        String line = stdout.readLine();
        if (line == null || !line.startsWith(TestServer.LISTENING)) {
            process.destroyForcibly();
            throw new IOException("Unexpected first line: " + line);
        }
        channel = NettyChannelBuilder.forTarget(line.substring(TestServer.LISTENING.length())).usePlaintext().build();
        clusters = KafkaClusterServiceGrpc.newBlockingStub(channel);
        tools = KafkaToolServiceGrpc.newBlockingStub(channel);
        injector = MockInjectorServiceGrpc.newBlockingStub(channel);
        oauth = OAuthServiceGrpc.newBlockingStub(channel);
    }

    List<Cluster> list() {
        return clusters.listClusters(ListClustersRequest.getDefaultInstance()).getClustersList();
    }

    Cluster create(int brokers, int controllers, boolean combined) {
        return clusters.createCluster(CreateClusterRequest.newBuilder()
                .setBrokers(brokers).setControllers(controllers).setCombined(combined).build());
    }

    void destroy(Cluster cluster) {
        clusters.destroyCluster(DestroyClusterRequest.newBuilder().setId(cluster.getId()).build());
    }

    static void assertStatus(Status.Code expected, Runnable call) {
        StatusRuntimeException e = assertThrows(StatusRuntimeException.class, call::run);
        assertEquals(expected, e.getStatus().getCode(), e.toString());
    }

    void destroyAll() {
        list().forEach(this::destroy);
    }

    /** Closes the server's standard input, which stops it. */
    boolean stop(Duration timeout) throws IOException, InterruptedException {
        process.getOutputStream().close();
        return process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() throws IOException {
        channel.shutdownNow();
        process.getOutputStream().close();
        process.onExit().orTimeout(30, TimeUnit.SECONDS).exceptionally(e -> process.destroyForcibly()).join();
    }
}
