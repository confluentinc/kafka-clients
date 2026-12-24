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
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import io.confluent.kafka.testserver.cluster.ClusterException.Kind;

/** The live clusters, by object id. */
public final class ClusterManager {

    private final Map<String, TestCluster> clusters = new ConcurrentHashMap<>();
    private final PortAllocator ports = new PortAllocator();
    private final BrokerCertificates certificates;
    private final Map<String, String> oauthProperties;
    private final Path dataDirectory;

    /**
     * Creates a manager without clusters.
     *
     * @param dataDirectory where the clusters keep their data
     * @param certificates the certificate of every broker
     * @param oauthProperties the OAUTHBEARER properties of a SASL listener, without its prefix
     */
    public ClusterManager(Path dataDirectory, BrokerCertificates certificates, Map<String, String> oauthProperties) {
        this.dataDirectory = dataDirectory;
        this.certificates = certificates;
        this.oauthProperties = oauthProperties;
    }

    public TestCluster create(ClusterSpec spec) throws ClusterException {
        spec.validate();
        TestCluster cluster = new TestCluster(spec, certificates, oauthProperties, ports, dataDirectory);
        // Listed before it starts, so that a halt during startup finds it.
        clusters.put(cluster.id(), cluster);
        try {
            cluster.start();
        } catch (ClusterException e) {
            clusters.remove(cluster.id());
            throw e;
        }
        return cluster;
    }

    public void destroy(String id) throws ClusterException {
        TestCluster cluster = clusters.remove(id);
        if (cluster == null) {
            throw unknown(id);
        }
        cluster.close();
    }

    public List<TestCluster> list() {
        return clusters.values().stream().filter(TestCluster::isStarted).toList();
    }

    public void shutdownBroker(String id, int nodeId) throws ClusterException {
        get(id).shutdownBroker(nodeId);
    }

    public void startBroker(String id, int nodeId) throws ClusterException {
        get(id).startBroker(nodeId);
    }

    public void waitForReadyBrokers(String id, Duration timeout) throws ClusterException {
        get(id).waitForReadyBrokers(timeout);
    }

    public void ensureConsistentMetadata(String id, Duration timeout) throws ClusterException {
        get(id).ensureConsistentMetadata(timeout);
    }

    /**
     * Issues a client certificate.
     *
     * @param commonName the name of the client
     * @param storePassword the password of every store
     * @param keyPassword the password of the key in them
     * @param untrusted whether a CA signs it that no broker trusts
     * @return the certificate, with trust stores for the brokers
     * @throws ClusterException if it cannot be generated
     */
    public ClientCertificate createClientCertificate(String commonName, String storePassword, String keyPassword,
            boolean untrusted) throws ClusterException {
        CertificateAuthority trusted = certificates.authority();
        try {
            return ClientCertificate.issue(untrusted ? new CertificateAuthority() : trusted, trusted, commonName,
                    storePassword, keyPassword);
        } catch (GeneralSecurityException | IOException e) {
            throw new ClusterException(Kind.INTERNAL, "Cannot issue a client certificate: " + e, e);
        }
    }

    void halted(Thread thread, String reason) {
        clusters.values().stream().filter(cluster -> cluster.owns(thread)).forEach(cluster -> cluster.halted(reason));
    }

    private TestCluster get(String id) throws ClusterException {
        TestCluster cluster = clusters.get(id);
        if (cluster == null) {
            throw unknown(id);
        }
        return cluster;
    }

    private static ClusterException unknown(String id) {
        return new ClusterException(Kind.NOT_FOUND, "No cluster " + id);
    }
}
