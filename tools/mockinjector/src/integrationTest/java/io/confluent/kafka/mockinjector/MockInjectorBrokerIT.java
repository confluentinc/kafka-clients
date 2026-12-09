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

package io.confluent.kafka.mockinjector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.confluent.kafka.mockinjector.grpc.proto.DeleteRequest;
import io.confluent.kafka.mockinjector.grpc.proto.ListRequest;
import io.confluent.kafka.mockinjector.grpc.proto.MockInjectorServiceGrpc;
import io.confluent.kafka.mockinjector.grpc.proto.RegisterRequest;
import io.confluent.kafka.mockinjector.grpc.proto.RegistrationState;
import io.confluent.kafka.mockinjector.grpc.proto.UnregisterRequest;
import io.confluent.kafka.mockinjector.grpc.proto.UploadRequest;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.UnknownServerException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Runs the MockInjector image (combined KRaft broker and controller, plaintext) and drives a
 * registration through its whole lifecycle against a real {@code Admin.listOffsets}.
 */
class MockInjectorBrokerIT {

    private static final int GRPC_PORT = 50051;
    private static final String LISTENING = "MockInjector gRPC server listening on port " + GRPC_PORT;
    private static final String TOPIC = "mockinjector-it";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

    /** Makes the broker answer every ListOffsets request with UNKNOWN_SERVER_ERROR. */
    private static final String FAIL_LIST_OFFSETS = """
            package it;

            import static net.bytebuddy.matcher.ElementMatchers.named;

            import io.confluent.kafka.mockinjector.api.Interceptors;
            import io.confluent.kafka.mockinjector.api.MockInterceptor;
            import net.bytebuddy.agent.builder.AgentBuilder;
            import net.bytebuddy.asm.Advice;

            public class FailListOffsets implements MockInterceptor {
                @Override
                public AgentBuilder configure(AgentBuilder builder, String registrationId) {
                    return builder.type(named("kafka.server.KafkaApis"))
                            .transform(Interceptors.advice(registrationId)
                                    .advice(named("handleListOffsetRequest"), Enter.class.getName()));
                }

                public static class Enter {
                    @Advice.OnMethodEnter
                    static void enter() {
                        throw new IllegalStateException("mocked by MockInjector");
                    }
                }
            }
            """;

    private static KafkaContainer kafka;
    private static ManagedChannel channel;
    private static MockInjectorServiceGrpc.MockInjectorServiceBlockingStub injector;
    private static Admin admin;

    @BeforeAll
    static void start() throws Exception {
        DockerImageName image = DockerImageName.parse(System.getProperty("mockinjector.image"))
                .asCompatibleSubstituteFor("apache/kafka");
        kafka = new KafkaContainer(image);
        kafka.addExposedPort(GRPC_PORT);
        kafka.start();
        awaitLog("Kafka Server started", Duration.ofMinutes(2));
        awaitLog(LISTENING, Duration.ofMinutes(1));

        channel = NettyChannelBuilder.forAddress(kafka.getHost(), kafka.getMappedPort(GRPC_PORT))
                .usePlaintext().build();
        injector = MockInjectorServiceGrpc.newBlockingStub(channel);

        admin = Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 30_000));
        admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get(1, TimeUnit.MINUTES);
    }

    @AfterAll
    static void stop() throws InterruptedException {
        if (admin != null) {
            admin.close(Duration.ofSeconds(10));
        }
        if (channel != null) {
            channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
        }
        if (kafka != null) {
            kafka.stop();
        }
    }

    private static void awaitLog(String text, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!kafka.getLogs().contains(text)) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("The container did not log '" + text + "':\n" + kafka.getLogs());
            }
            Thread.sleep(200);
        }
    }

    private static long latestOffset() throws Exception {
        return admin.listOffsets(Map.of(PARTITION, OffsetSpec.latest()))
                .partitionResult(PARTITION).get(1, TimeUnit.MINUTES).offset();
    }

    private static void assertListOffsetsFails() {
        ExecutionException e = assertThrows(ExecutionException.class, MockInjectorBrokerIT::latestOffset);
        assertInstanceOf(UnknownServerException.class, e.getCause(), e.toString());
    }

    @Test
    void registrationLifecycleAgainstARealBroker() throws Exception {
        assertEquals(0, latestOffset());

        String id = injector.upload(UploadRequest.newBuilder().setSource(FAIL_LIST_OFFSETS).build()).getId();
        assertEquals(RegistrationState.REGISTRATION_STATE_REGISTERED,
                injector.list(ListRequest.getDefaultInstance()).getRegistrations(0).getState());
        assertListOffsetsFails();

        injector.unregister(UnregisterRequest.newBuilder().setId(id).build());
        assertEquals(0, latestOffset());

        injector.register(RegisterRequest.newBuilder().setId(id).build());
        assertListOffsetsFails();

        injector.delete(DeleteRequest.newBuilder().setId(id).build());
        assertEquals(0, latestOffset());
        assertEquals(0, injector.list(ListRequest.getDefaultInstance()).getRegistrationsCount());
    }

    @Test
    void onlyTheBrokerJvmStartsTheServer() {
        // The storage-format JVM (KafkaDockerWrapper) loads the agent too, through
        // JAVA_TOOL_OPTIONS, but must not start a server.
        Matcher matcher = Pattern.compile(Pattern.quote(LISTENING)).matcher(kafka.getLogs());
        int count = 0;
        while (matcher.find()) {
            count++;
        }
        assertEquals(1, count, kafka.getLogs());
    }
}
