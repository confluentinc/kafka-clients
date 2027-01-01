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
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import com.yammer.metrics.core.MetricsRegistry;
import io.confluent.kafka.testserver.cluster.ClusterException.Kind;
import kafka.server.BrokerServer;
import kafka.server.ControllerServer;
import org.apache.kafka.common.message.AlterUserScramCredentialsRequestData;
import org.apache.kafka.common.message.AlterUserScramCredentialsRequestData.ScramCredentialUpsertion;
import org.apache.kafka.common.message.AlterUserScramCredentialsResponseData.AlterUserScramCredentialsResult;
import org.apache.kafka.common.message.RequestHeaderData;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.security.scram.internals.ScramFormatter;
import org.apache.kafka.common.security.scram.internals.ScramMechanism;
import org.apache.kafka.common.test.KafkaClusterTestKit;
import org.apache.kafka.common.test.TestKitNodes;
import org.apache.kafka.controller.Controller;
import org.apache.kafka.controller.ControllerRequestContext;
import org.apache.kafka.metadata.bootstrap.BootstrapMetadata;
import org.apache.kafka.server.common.Feature;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.fault.FaultHandlerException;
import org.apache.kafka.server.metrics.KafkaYammerMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One live {@link KafkaClusterTestKit} and what the tests need to know about it.
 *
 * <p>Every operation that starts Kafka threads runs in the cluster's own {@link ThreadGroup}, which
 * those threads inherit: that is how {@link ExitGuard} tells which cluster asked the JVM to halt.
 */
public final class TestCluster {

    public static final String SASL_USERNAME = "admin";
    public static final String SASL_PASSWORD = "admin-secret";
    public static final String HOST = "127.0.0.1";

    private static final Logger LOG = LoggerFactory.getLogger(TestCluster.class);
    private static final String CONTROLLER_LISTENER = "CONTROLLER";
    // The kit binds the PLAINTEXT listener itself; these are added to it.
    private static final List<SecurityProtocol> EXTRA_PROTOCOLS =
            List.of(SecurityProtocol.SSL, SecurityProtocol.SASL_PLAINTEXT, SecurityProtocol.SASL_SSL);

    private final String id = UUID.randomUUID().toString();
    private final ThreadGroup threads = new ThreadGroup("kafka-cluster-" + id);
    private final ClusterSpec spec;
    private final BrokerCertificates certificates;
    private final Map<String, String> oauthProperties;
    private final PortAllocator allocator;
    private final Path directory;
    private final Map<Integer, Map<SecurityProtocol, Integer>> extraPorts = new TreeMap<>();
    private final Map<Integer, Integer> plaintextPorts = new HashMap<>();
    private final List<Integer> kitPorts = new ArrayList<>();
    private KafkaClusterTestKit kit;
    private volatile boolean started;
    private volatile String halt = "";

    TestCluster(ClusterSpec spec, BrokerCertificates certificates, Map<String, String> oauthProperties,
            PortAllocator allocator, Path dataDirectory) {
        this.spec = spec;
        this.certificates = certificates;
        this.oauthProperties = spec.oauth() ? oauthProperties : Map.of();
        this.allocator = allocator;
        this.directory = dataDirectory.resolve(id);
    }

    /** One broker, as reported to the tests. */
    public record BrokerInfo(int nodeId, Map<SecurityProtocol, Integer> ports, List<String> logDirs, boolean running) {
    }

    /** One controller, as reported to the tests. */
    public record ControllerInfo(int nodeId, int port) {
    }

    synchronized void start() throws ClusterException {
        try {
            for (int node = 0; node < spec.brokers(); node++) {
                List<Integer> ports = allocator.reserve(EXTRA_PROTOCOLS.size());
                Map<SecurityProtocol, Integer> byProtocol = new EnumMap<>(SecurityProtocol.class);
                for (int i = 0; i < ports.size(); i++) {
                    byProtocol.put(EXTRA_PROTOCOLS.get(i), ports.get(i));
                }
                extraPorts.put(node, byProtocol);
            }
            // The kit opens one PLAINTEXT socket per broker and one CONTROLLER socket per controller.
            kitPorts.addAll(allocator.reserve(spec.brokers() + spec.controllers()));
            inThreadGroup("start", () -> {
                TestKitNodes nodes = nodes();
                KafkaClusterTestKit.Builder builder = new KafkaClusterTestKit.Builder(nodes)
                        // DataDirectory deletes it: the kit fails on Windows' read-only files.
                        .setDeleteOnClose(false);
                properties().forEach(builder::setConfigProp);
                kit = LoopbackListeners.onPorts(kitPorts, builder::build);
                kit.format();
                kit.startup();
                return null;
            });
            waitForReadyBrokers(Duration.ofSeconds(60));
            createScramUser(Duration.ofSeconds(60));
            ensureConsistentMetadata(Duration.ofSeconds(60));
            // Remembers the ports the brokers got.
            brokers();
            started = true;
        } catch (Exception | AssertionError e) {
            close();
            throw e instanceof ClusterException known ? known
                    : new ClusterException(Kind.INTERNAL, "Cannot start the cluster: " + describe(e), e);
        }
    }

    private TestKitNodes nodes() {
        MetadataVersion version = MetadataVersion.LATEST_PRODUCTION;
        Map<String, Short> features = Feature.PRODUCTION_FEATURES.stream()
                .collect(Collectors.toMap(Feature::featureName, feature -> feature.defaultLevel(version)));
        BootstrapMetadata bootstrap = BootstrapMetadata.fromVersions(version, features, "test server");

        Map<Integer, Map<String, String>> perServer = new HashMap<>();
        extraPorts.forEach((node, ports) -> {
            StringBuilder listeners = new StringBuilder("PLAINTEXT://" + HOST + ":0");
            if (spec.combined() && node < spec.controllers()) {
                listeners.append("," + CONTROLLER_LISTENER + "://" + HOST + ":0");
            }
            ports.forEach((protocol, port) ->
                    listeners.append(',').append(protocol.name).append("://" + HOST + ":").append(port));
            perServer.put(node, Map.of("listeners", listeners.toString()));
        });
        if (!spec.combined()) {
            for (int i = 0; i < spec.controllers(); i++) {
                perServer.put(3000 + i, Map.of("listeners", CONTROLLER_LISTENER + "://" + HOST + ":0"));
            }
        }
        return new TestKitNodes.Builder(bootstrap)
                .setNumBrokerNodes(spec.brokers())
                .setNumControllerNodes(spec.controllers())
                .setCombined(spec.combined())
                .setNumDisksPerBroker(spec.disksPerBroker())
                .setBaseDirectory(directory)
                .setBrokerListenerName(ListenerName.forSecurityProtocol(SecurityProtocol.PLAINTEXT))
                .setControllerListenerName(new ListenerName(CONTROLLER_LISTENER))
                .setPerServerProperties(perServer)
                .build();
    }

    private Map<String, String> properties() {
        Map<String, String> props = new HashMap<>();
        props.put("offsets.topic.replication.factor", Integer.toString(Math.min(spec.brokers(), 3)));
        // Tests produce records with timestamp 0, already expired under the default retention, and
        // a cluster shared by several tests lives past the first retention check.
        props.put("log.retention.ms", "-1");
        // Index files are preallocated at their maximum size, on Windows without being sparse.
        props.put("log.index.size.max.bytes", "1048576");
        // Many brokers share the JVM, each with four listeners.
        props.put("num.network.threads", "2");
        props.put("num.io.threads", "4");
        // As a broker outside the test kit, which turns both on.
        props.put("unstable.api.versions.enable", "false");
        props.put("unstable.feature.versions.enable", "false");

        // A cluster that needs other users than the one CreateCluster reports overrides these.
        String jaas = "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"" + SASL_USERNAME
                + "\" password=\"" + SASL_PASSWORD + "\" user_" + SASL_USERNAME + "=\"" + SASL_PASSWORD + "\";";
        for (String listener : List.of("listener.name.sasl_plaintext.", "listener.name.sasl_ssl.")) {
            props.put(listener + "plain.sasl.jaas.config", jaas);
            // No users here: a SCRAM user is in the cluster's metadata.
            for (ScramMechanism mechanism : ScramMechanism.values()) {
                props.put(listener + mechanism.mechanismName().toLowerCase(Locale.ROOT) + ".sasl.jaas.config",
                        "org.apache.kafka.common.security.scram.ScramLoginModule required;");
            }
            oauthProperties.forEach((name, value) -> props.put(listener + "oauthbearer." + name, value));
        }

        props.putAll(spec.serverProperties());

        StringBuilder protocols = new StringBuilder(CONTROLLER_LISTENER + ":PLAINTEXT,PLAINTEXT:PLAINTEXT");
        EXTRA_PROTOCOLS.forEach(p -> protocols.append(',').append(p.name).append(':').append(p.name));
        props.put("listener.security.protocol.map", protocols.toString());
        props.put("ssl.keystore.type", "PEM");
        props.put("ssl.keystore.certificate.chain", certificates.certificatePem());
        props.put("ssl.keystore.key", certificates.privateKeyPem());
        props.put("ssl.truststore.type", "PEM");
        props.put("ssl.truststore.certificates", certificates.caPem());
        props.put("sasl.enabled.mechanisms", "PLAIN," + String.join(",", ScramMechanism.mechanismNames())
                + (spec.oauth() ? ",OAUTHBEARER" : ""));
        return props;
    }

    // Gives the user of SASL/PLAIN the same password for SCRAM. The kit cannot format a cluster with
    // SCRAM users, and the controller is asked directly because an authorizer may refuse a client.
    private void createScramUser(Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        ControllerRequestContext context = new ControllerRequestContext(
                new RequestHeaderData(), KafkaPrincipal.ANONYMOUS, OptionalLong.empty());
        // One request each: the controller refuses the same user twice in one.
        for (ScramMechanism mechanism : ScramMechanism.values()) {
            ScramFormatter formatter = new ScramFormatter(mechanism);
            byte[] salt = formatter.secureRandomBytes();
            int iterations = mechanism.minIterations();
            AlterUserScramCredentialsRequestData request = new AlterUserScramCredentialsRequestData();
            request.upsertions().add(new ScramCredentialUpsertion()
                    .setName(SASL_USERNAME)
                    .setMechanism(mechanism.type())
                    .setIterations(iterations)
                    .setSalt(salt)
                    .setSaltedPassword(formatter.saltedPassword(SASL_PASSWORD, salt, iterations)));
            try {
                for (AlterUserScramCredentialsResult result : activeController(deadline)
                        .alterUserScramCredentials(context, request)
                        .get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS).results()) {
                    Errors.forCode(result.errorCode()).maybeThrow();
                }
            } catch (TimeoutException e) {
                throw new ClusterException(Kind.INTERNAL,
                        "The SCRAM user was not created within " + timeout.toMillis() + " ms", e);
            }
        }
    }

    synchronized void shutdownBroker(int nodeId) throws ClusterException {
        BrokerServer broker = dedicatedBroker(nodeId);
        if (broker.isShutdown()) {
            throw new ClusterException(Kind.FAILED_PRECONDITION, "Broker " + nodeId + " is already stopped");
        }
        broker.shutdown();
        broker.awaitShutdown();
    }

    synchronized void startBroker(int nodeId) throws ClusterException {
        if (!dedicatedBroker(nodeId).isShutdown()) {
            throw new ClusterException(Kind.FAILED_PRECONDITION, "Broker " + nodeId + " is running");
        }
        try {
            inThreadGroup("restart-" + nodeId, () -> {
                kit.restartBroker(nodeId, Map.of());
                return null;
            });
        } catch (Exception e) {
            throw new ClusterException(Kind.INTERNAL, "Cannot start broker " + nodeId + ": " + describe(e), e);
        }
    }

    private BrokerServer dedicatedBroker(int nodeId) throws ClusterException {
        if (spec.combined()) {
            throw new ClusterException(Kind.FAILED_PRECONDITION,
                    "Brokers can be stopped and started only in a cluster with dedicated controllers");
        }
        BrokerServer broker = kit.brokers().get(nodeId);
        if (broker == null) {
            throw new ClusterException(Kind.NOT_FOUND, "No broker " + nodeId + " in cluster " + id);
        }
        return broker;
    }

    /**
     * Waits until every running broker sees exactly the running brokers as alive.
     *
     * <p>The kit's own wait counts the stopped brokers too, so it would never end with one stopped.
     */
    synchronized void waitForReadyBrokers(Duration timeout) throws ClusterException {
        long deadline = System.nanoTime() + timeout.toNanos();
        Map<Integer, BrokerServer> brokers = kit.brokers();
        Set<Integer> running = new HashSet<>();
        brokers.forEach((node, broker) -> {
            if (!broker.isShutdown()) {
                running.add(node);
            }
        });
        try {
            activeController(deadline).waitForReadyBrokers(running.size())
                    .get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            while (!seesExactly(brokers, running)) {
                if (System.nanoTime() >= deadline) {
                    throw new TimeoutException();
                }
                Thread.sleep(20);
            }
        } catch (TimeoutException e) {
            throw new ClusterException(Kind.DEADLINE_EXCEEDED,
                    "Brokers " + running + " not ready within " + timeout.toMillis() + " ms", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ClusterException(Kind.INTERNAL, "Interrupted while waiting for the brokers", e);
        } catch (ExecutionException e) {
            throw new ClusterException(Kind.INTERNAL, "The controller failed: " + describe(e), e);
        }
    }

    /**
     * Waits until every running broker has applied the metadata the controllers have now, so that it
     * knows, for example, a SCRAM user created before this call.
     *
     * <p>The check of Kafka's own {@code ClusterInstance.ensureConsistentMetadata}.
     */
    synchronized void ensureConsistentMetadata(Duration timeout) throws ClusterException {
        long deadline = System.nanoTime() + timeout.toNanos();
        long offset = kit.controllers().values().stream()
                .mapToLong(controller -> controller.raftManager().raftLog().endOffset().offset() - 1)
                .max().orElseThrow();
        List<BrokerServer> running = kit.brokers().values().stream().filter(broker -> !broker.isShutdown()).toList();
        try {
            while (!running.stream().allMatch(broker ->
                    broker.sharedServer().loader().lastAppliedOffset() >= offset)) {
                if (System.nanoTime() >= deadline) {
                    throw new ClusterException(Kind.DEADLINE_EXCEEDED, "The brokers did not apply the metadata"
                            + " up to offset " + offset + " within " + timeout.toMillis() + " ms");
                }
                Thread.sleep(20);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ClusterException(Kind.INTERNAL, "Interrupted while waiting for the brokers", e);
        }
    }

    // The kit's own wait takes 60 s whatever the caller's limit, and ends with an AssertionError.
    private Controller activeController(long deadline) throws InterruptedException, TimeoutException {
        while (true) {
            for (ControllerServer server : kit.controllers().values()) {
                if (server.controller().isActive()) {
                    return server.controller();
                }
            }
            if (System.nanoTime() >= deadline) {
                throw new TimeoutException();
            }
            Thread.sleep(20);
        }
    }

    private static boolean seesExactly(Map<Integer, BrokerServer> brokers, Set<Integer> running) {
        return running.stream().map(node -> brokers.get(node).metadataCache())
                .allMatch(cache -> brokers.keySet().stream()
                        .allMatch(node -> cache.hasAliveBroker(node) == running.contains(node)));
    }

    /** Stops everything, best effort: the caller is done with the cluster whatever happens. */
    synchronized void close() {
        if (kit != null) {
            try {
                inThreadGroup("close", () -> {
                    kit.close();
                    return null;
                });
            } catch (Exception e) {
                LOG.warn("Cluster {} did not close cleanly", id, e);
            }
            releaseMetrics();
        }
        extraPorts.values().forEach(ports -> allocator.release(ports.values()));
        extraPorts.clear();
        allocator.release(kitPorts);
        kitPorts.clear();
        try {
            DataDirectory.delete(directory);
        } catch (IOException e) {
            LOG.warn("Cannot delete the data of cluster {}", id, e);
        }
    }

    // Stopped brokers leave gauges in the registry of the process, and each keeps its whole broker in
    // memory. Those of the clusters still running go too: nothing here reads them.
    private static void releaseMetrics() {
        MetricsRegistry registry = KafkaYammerMetrics.defaultRegistry();
        List.copyOf(registry.allMetrics().keySet()).forEach(registry::removeMetric);
    }

    private void inThreadGroup(String name, Callable<Void> action) throws Exception {
        FutureTask<Void> task = new FutureTask<>(action);
        new Thread(threads, task, "kafka-cluster-" + name).start();
        try {
            task.get();
        } catch (ExecutionException e) {
            throw e.getCause() instanceof Exception cause ? cause : e;
        }
    }

    boolean isStarted() {
        return started;
    }

    boolean owns(Thread thread) {
        for (ThreadGroup group = thread.getThreadGroup(); group != null; group = group.getParent()) {
            if (group == threads) {
                return true;
            }
        }
        return false;
    }

    void halted(String reason) {
        if (halt.isEmpty()) {
            halt = reason;
        }
    }

    public String id() {
        return id;
    }

    public synchronized String clusterId() {
        return kit.nodes().clusterId();
    }

    public String caPem() {
        return certificates.caPem();
    }

    public synchronized List<BrokerInfo> brokers() {
        List<BrokerInfo> infos = new ArrayList<>();
        kit.nodes().brokerNodes().forEach((node, details) -> {
            BrokerServer broker = kit.brokers().get(node);
            Map<SecurityProtocol, Integer> ports = new EnumMap<>(extraPorts.get(node));
            // A stopped broker has no bound port to ask for, but keeps the one it had.
            ports.put(SecurityProtocol.PLAINTEXT, plaintextPorts.computeIfAbsent(node,
                    ignored -> broker.boundPort(ListenerName.forSecurityProtocol(SecurityProtocol.PLAINTEXT))));
            infos.add(new BrokerInfo(node, ports, List.copyOf(details.logDataDirectories()), !broker.isShutdown()));
        });
        return infos;
    }

    public synchronized List<ControllerInfo> controllers() {
        return kit.controllers().entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(entry -> new ControllerInfo(entry.getKey(),
                        entry.getValue().socketServer().boundPort(new ListenerName(CONTROLLER_LISTENER))))
                .toList();
    }

    /** The first fatal failure, or an empty string. */
    public synchronized String failure() {
        if (!halt.isEmpty()) {
            return halt;
        }
        FaultHandlerException fault = kit.fatalFaultHandler().firstException();
        return fault == null ? "" : describe(fault);
    }

    private static String describe(Throwable e) {
        Throwable root = e;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root == e ? e.toString() : e + ", caused by " + root;
    }
}
