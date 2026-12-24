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

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import io.confluent.kafka.testserver.proto.Cluster;
import io.confluent.kafka.testserver.proto.OAuthClient;
import io.confluent.kafka.testserver.proto.SecurityProtocol;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;

/** Kafka clients of a cluster, configured only from what the server reported about it. */
final class Clients {

    private Clients() {
    }

    static String bootstrap(Cluster cluster, SecurityProtocol protocol) {
        return cluster.getBrokersList().stream()
                .flatMap(broker -> broker.getListenersList().stream())
                .filter(listener -> listener.getProtocol() == protocol)
                .map(listener -> listener.getHost() + ":" + listener.getPort())
                .collect(Collectors.joining(","));
    }

    static Map<String, Object> config(Cluster cluster, SecurityProtocol protocol) {
        String name = protocol.name().substring("SECURITY_PROTOCOL_".length());
        Map<String, Object> config = new HashMap<>();
        config.put("bootstrap.servers", bootstrap(cluster, protocol));
        config.put("security.protocol", name);
        config.put("default.api.timeout.ms", 30_000);
        config.put("request.timeout.ms", 10_000);
        if (name.endsWith("SSL")) {
            config.put("ssl.truststore.type", "PEM");
            config.put("ssl.truststore.certificates", cluster.getCaCertificatePem());
        }
        if (name.startsWith("SASL")) {
            config.put("sasl.mechanism", "PLAIN");
            config.put("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\""
                    + cluster.getSaslUsername() + "\" password=\"" + cluster.getSaslPassword() + "\";");
        }
        return config;
    }

    /** {@link #config}, logging in with a SCRAM mechanism as the given user instead. */
    static Map<String, Object> scramConfig(Cluster cluster, SecurityProtocol protocol, String mechanism,
            String username, String password) {
        Map<String, Object> config = config(cluster, protocol);
        config.put("sasl.mechanism", mechanism);
        config.put("sasl.jaas.config", "org.apache.kafka.common.security.scram.ScramLoginModule required username=\""
                + username + "\" password=\"" + password + "\";");
        return config;
    }

    /** {@link #config}, logging in with a token that the client gets with its secret instead. */
    static Map<String, Object> oauthConfig(Cluster cluster, SecurityProtocol protocol, OAuthClient client,
            String tokenUrl) {
        Map<String, Object> config = config(cluster, protocol);
        config.put("sasl.mechanism", "OAUTHBEARER");
        // The TLS settings of the token URL are options of the login module.
        config.put("sasl.jaas.config", "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required"
                + " ssl.truststore.type=\"PEM\" ssl.truststore.certificates=\""
                + cluster.getCaCertificatePem().replace("\n", "\\n") + "\";");
        config.put("sasl.login.callback.handler.class",
                "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler");
        config.put("sasl.oauthbearer.token.endpoint.url", tokenUrl);
        config.put("sasl.oauthbearer.client.credentials.client.id", client.getId());
        config.put("sasl.oauthbearer.client.credentials.client.secret", client.getSecret());
        return config;
    }

    static Admin admin(Cluster cluster) {
        return Admin.create(config(cluster, SecurityProtocol.SECURITY_PROTOCOL_PLAINTEXT));
    }

    static void createTopic(Admin admin, String topic, int partitions, int replicationFactor) throws Exception {
        admin.createTopics(List.of(new NewTopic(topic, partitions, (short) replicationFactor)))
                .all().get(30, TimeUnit.SECONDS);
    }

    static void produce(Cluster cluster, SecurityProtocol protocol, String topic) throws Exception {
        produce(config(cluster, protocol), topic);
    }

    static void produce(Map<String, Object> clientConfig, String topic) throws Exception {
        Map<String, Object> config = new HashMap<>(clientConfig);
        config.remove("default.api.timeout.ms");
        config.put("acks", "all");
        try (KafkaProducer<String, String> producer =
                new KafkaProducer<>(config, new StringSerializer(), new StringSerializer())) {
            producer.send(new ProducerRecord<>(topic, "key", "value")).get(30, TimeUnit.SECONDS);
        }
    }

    static long latestOffset(Admin admin, String topic) throws Exception {
        TopicPartition partition = new TopicPartition(topic, 0);
        return admin.listOffsets(Map.of(partition, OffsetSpec.latest()))
                .partitionResult(partition).get(Duration.ofMinutes(1).toMillis(), TimeUnit.MILLISECONDS).offset();
    }
}
