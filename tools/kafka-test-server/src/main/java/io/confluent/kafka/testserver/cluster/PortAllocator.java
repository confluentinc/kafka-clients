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

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Hands out fixed ports for the listeners {@code KafkaClusterTestKit} does not bind itself.
 *
 * <p>The ports are below the ephemeral range of every OS, so an outgoing connection cannot take
 * the port of a broker that is stopped and about to restart.
 */
final class PortAllocator {

    static final int FIRST = 20_000;
    static final int LAST = 32_767;

    private final Set<Integer> reserved = new HashSet<>();
    private int next = ThreadLocalRandom.current().nextInt(FIRST, LAST + 1);

    /**
     * Reserves free ports until {@link #release}.
     *
     * @param count how many
     * @return the ports
     * @throws IOException if the range has not enough free ports
     */
    synchronized List<Integer> reserve(int count) throws IOException {
        List<Integer> ports = new ArrayList<>(count);
        for (int tried = 0; ports.size() < count; tried++) {
            if (tried > LAST - FIRST) {
                reserved.removeAll(ports);
                throw new IOException("No free port left in " + FIRST + "-" + LAST);
            }
            int port = next;
            next = port == LAST ? FIRST : port + 1;
            if (!reserved.contains(port) && isFree(port)) {
                reserved.add(port);
                ports.add(port);
            }
        }
        return ports;
    }

    synchronized void release(Collection<Integer> ports) {
        reserved.removeAll(ports);
    }

    private static boolean isFree(int port) {
        try (ServerSocket socket = new ServerSocket()) {
            socket.setReuseAddress(false);
            socket.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), port));
            return true;
        } catch (IOException e) {
            return false;
        }
    }
}
