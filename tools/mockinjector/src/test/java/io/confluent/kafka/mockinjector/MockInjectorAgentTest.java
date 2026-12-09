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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.junit.jupiter.api.Test;

class MockInjectorAgentTest {

    @Test
    void startsOnlyInTheBrokerJvm() {
        assertTrue(MockInjectorAgent.isBrokerJvm("kafka.Kafka /opt/kafka/config/server.properties"));
        assertTrue(MockInjectorAgent.isBrokerJvm("kafka.Kafka"));
        assertFalse(MockInjectorAgent.isBrokerJvm(
                "kafka.docker.KafkaDockerWrapper setup --default-configs-dir /etc/kafka/docker"));
        assertFalse(MockInjectorAgent.isBrokerJvm("kafka.KafkaOther"));
        assertFalse(MockInjectorAgent.isBrokerJvm("org.apache.kafka.tools.TopicCommand --list"));
        assertFalse(MockInjectorAgent.isBrokerJvm(""));
        assertFalse(MockInjectorAgent.isBrokerJvm(null));
    }

    @Test
    void premainDoesNothingOutsideTheBroker() {
        // The test JVM's sun.java.command is Gradle's worker, not kafka.Kafka: no server, no
        // thread, and the instrumentation is not touched.
        MockInjectorAgent.premain("port=1", null);
        assertTrue(Thread.getAllStackTraces().keySet().stream()
                .noneMatch(t -> t.getName().equals("mockinjector-start")));
    }

    @Test
    void portDefaultsAndOverrides() {
        assertEquals(50051, MockInjectorAgent.port(null, Map.of()));
        assertEquals(50051, MockInjectorAgent.port("", Map.of()));
        assertEquals(6000, MockInjectorAgent.port("port=6000", Map.of()));
        assertEquals(6000, MockInjectorAgent.port("other=x, port = 6000", Map.of()));
        assertEquals(7000, MockInjectorAgent.port("port=6000", Map.of("MOCKINJECTOR_PORT", "7000")));
        assertEquals(7000, MockInjectorAgent.port(null, Map.of("MOCKINJECTOR_PORT", " 7000 ")));
    }

    @Test
    void invalidPortsAreRejected() {
        assertEquals("agent argument port 'x' is not a number",
                assertThrows(IllegalArgumentException.class,
                        () -> MockInjectorAgent.port("port=x", Map.of())).getMessage());
        assertEquals("MOCKINJECTOR_PORT 70000 is out of range",
                assertThrows(IllegalArgumentException.class,
                        () -> MockInjectorAgent.port(null, Map.of("MOCKINJECTOR_PORT", "70000"))).getMessage());
        assertEquals("agent argument 'port' is not key=value",
                assertThrows(IllegalArgumentException.class,
                        () -> MockInjectorAgent.port("port", Map.of())).getMessage());
    }
}
