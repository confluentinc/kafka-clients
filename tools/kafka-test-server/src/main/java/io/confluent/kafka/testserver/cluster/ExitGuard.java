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

import org.apache.kafka.common.utils.internals.Exit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps a failing broker from stopping the JVM the other clusters run in.
 *
 * <p>Kafka stops its process through {@link Exit}, for example when every log directory of a broker
 * failed. Here that marks the broker's cluster as failed and ends only the calling thread.
 */
public final class ExitGuard {

    private static final Logger LOG = LoggerFactory.getLogger(ExitGuard.class);

    private ExitGuard() {
    }

    /** Thrown to the code that asked the JVM to stop, which expects not to return. */
    static final class ExitRefused extends Error {
        ExitRefused(String message) {
            super(message);
        }
    }

    /**
     * Replaces Kafka's exit and halt procedures.
     *
     * @param clusters the clusters to attribute an exit to
     */
    public static void install(ClusterManager clusters) {
        Exit.setExitProcedure((status, message) -> refuse(clusters, "exit", status, message));
        Exit.setHaltProcedure((status, message) -> refuse(clusters, "halt", status, message));
    }

    private static void refuse(ClusterManager clusters, String action, int status, String message) {
        Thread thread = Thread.currentThread();
        String reason = "Thread " + thread.getName() + " asked the JVM to " + action + " with status " + status
                + (message == null ? "" : ": " + message);
        ExitRefused refused = new ExitRefused(reason);
        LOG.error("{}", reason, refused);
        clusters.halted(thread, reason);
        throw refused;
    }
}
