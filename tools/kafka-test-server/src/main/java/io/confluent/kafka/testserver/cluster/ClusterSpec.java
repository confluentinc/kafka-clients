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

import java.util.Map;

/**
 * The shape of a cluster to create.
 *
 * @param brokers number of brokers
 * @param controllers number of controllers
 * @param combined whether the controllers run inside the first brokers
 * @param disksPerBroker log directories per broker
 * @param oauth whether the SASL listeners accept OAUTHBEARER too
 * @param serverProperties server properties of every node
 */
public record ClusterSpec(int brokers, int controllers, boolean combined, int disksPerBroker, boolean oauth,
        Map<String, String> serverProperties) {

    public ClusterSpec {
        serverProperties = Map.copyOf(serverProperties);
    }

    void validate() throws ClusterException {
        check(brokers >= 1, "brokers must be at least 1, got " + brokers);
        check(controllers >= 1, "controllers must be at least 1, got " + controllers);
        check(disksPerBroker >= 1, "disks_per_broker must be at least 1, got " + disksPerBroker);
        check(!combined || controllers <= brokers,
                "a combined cluster cannot have more controllers (" + controllers + ") than brokers (" + brokers + ")");
    }

    private static void check(boolean condition, String message) throws ClusterException {
        if (!condition) {
            throw new ClusterException(ClusterException.Kind.INVALID_ARGUMENT, message);
        }
    }
}
