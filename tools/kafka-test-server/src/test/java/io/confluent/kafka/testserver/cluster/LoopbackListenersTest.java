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
package io.confluent.kafka.testserver.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.channels.ServerSocketChannel;
import java.util.List;

import net.bytebuddy.agent.ByteBuddyAgent;
import org.apache.kafka.server.ServerSocketFactory;
import org.junit.jupiter.api.Test;

class LoopbackListenersTest {

    @Test
    void bindsTheLoopbackAddressInsteadOfEveryAddress() throws Exception {
        LoopbackListeners.install(ByteBuddyAgent.install());

        // The address KafkaClusterTestKit passes.
        try (ServerSocketChannel socket = ServerSocketFactory.INSTANCE.openServerSocket(
                "PLAINTEXT", new InetSocketAddress(0), -1, -1)) {
            InetSocketAddress bound = (InetSocketAddress) socket.getLocalAddress();
            assertEquals(InetAddress.getLoopbackAddress(), bound.getAddress());
            assertNotEquals(0, bound.getPort());
        }
    }

    @Test
    void bindsTheGivenPortsWhereTheOsWouldPick() throws Exception {
        LoopbackListeners.install(ByteBuddyAgent.install());
        PortAllocator allocator = new PortAllocator();
        List<Integer> ports = allocator.reserve(2);

        List<Integer> bound = LoopbackListeners.onPorts(ports, () -> List.of(boundPort(), boundPort()));

        assertEquals(ports, bound);
        assertFalse(ports.contains(boundPort()), "the ports were still given after the action");
    }

    private static int boundPort() throws IOException {
        try (ServerSocketChannel socket = ServerSocketFactory.INSTANCE.openServerSocket(
                "PLAINTEXT", new InetSocketAddress(0), -1, -1)) {
            return socket.socket().getLocalPort();
        }
    }
}
