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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.net.ssl.SSLHandshakeException;

import com.google.protobuf.ByteString;
import io.confluent.kafka.testserver.proto.ClientCertificate;
import io.confluent.kafka.testserver.proto.Cluster;
import io.confluent.kafka.testserver.proto.CreateClientCertificateRequest;
import io.confluent.kafka.testserver.proto.CreateClusterRequest;
import io.confluent.kafka.testserver.proto.SecurityProtocol;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.bouncycastle.asn1.x509.Extension;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Logins of Java's own clients with a client certificate, in every key store format they read. */
class SslClientCertificateTest {

    @TempDir
    static Path data;
    @TempDir
    static Path stores;
    private static ServerProcess server;
    private static Cluster cluster;

    @BeforeAll
    static void startCluster() throws Exception {
        server = new ServerProcess(data);
        cluster = server.clusters.createCluster(CreateClusterRequest.newBuilder()
                .setBrokers(1).setControllers(1).setCombined(true)
                .putServerProperties("listener.name.ssl.ssl.client.auth", "required")
                .putServerProperties("authorizer.class.name",
                        "org.apache.kafka.metadata.authorizer.StandardAuthorizer")
                // The brokers connect to each other over PLAINTEXT.
                .putServerProperties("super.users", "User:ANONYMOUS;User:CN=alice")
                .build());
    }

    @AfterAll
    static void stopServer() throws Exception {
        if (server != null) {
            server.close();
        }
    }

    private static ClientCertificate issue(CreateClientCertificateRequest.Builder request) {
        return server.clusters.createClientCertificate(request.setCommonName("alice").build());
    }

    private static String write(ByteString content) throws Exception {
        return Files.write(Files.createTempFile(stores, "store", null), content.toByteArray()).toString();
    }

    private static Map<String, Object> config(Map<String, Object> keyStore) {
        Map<String, Object> config = Clients.config(cluster, SecurityProtocol.SECURITY_PROTOCOL_SSL);
        config.putAll(keyStore);
        return config;
    }

    /** The settings for a JKS or PKCS12 file whose key has the password of the store. */
    private static Map<String, Object> keyStore(String type, ByteString content, String password) throws Exception {
        return Map.of("ssl.keystore.type", type, "ssl.keystore.location", write(content),
                "ssl.keystore.password", password);
    }

    /** {@link #keyStore(String, ByteString, String)}, with a key that has a password of its own. */
    private static Map<String, Object> keyStore(String type, ByteString content, String password, String keyPassword)
            throws Exception {
        Map<String, Object> settings = new HashMap<>(keyStore(type, content, password));
        settings.put("ssl.key.password", keyPassword);
        return settings;
    }

    private static Map<String, Object> encryptedPem(ClientCertificate certificate, String keyPassword) {
        return Map.of("ssl.keystore.type", "PEM",
                "ssl.keystore.certificate.chain", certificate.getCertificateChainPem(),
                "ssl.keystore.key", certificate.getEncryptedPrivateKeyPem(),
                "ssl.key.password", keyPassword);
    }

    private static void assertLogsIn(Map<String, Object> config) throws Exception {
        try (Admin admin = Admin.create(config)) {
            assertEquals(cluster.getClusterId(), admin.describeCluster().clusterId().get(30, TimeUnit.SECONDS));
            // Only a super user may: the principal is User:CN=alice.
            admin.describeAcls(AclBindingFilter.ANY).values().get(30, TimeUnit.SECONDS);
        }
    }

    /** The broker refuses the certificate with one of these TLS alerts. */
    private static void assertRefused(Map<String, Object> config, String... alerts) {
        try (Admin admin = Admin.create(config)) {
            ExecutionException e = assertThrows(ExecutionException.class,
                    () -> admin.describeCluster().clusterId().get(30, TimeUnit.SECONDS));
            assertInstanceOf(SslAuthenticationException.class, e.getCause(), e.toString());
            // With TLS 1.3 the client's own handshake is over before the broker checks the certificate.
            assertEquals("Failed to process post-handshake messages", e.getCause().getMessage());
            SSLHandshakeException cause = assertInstanceOf(SSLHandshakeException.class, e.getCause().getCause());
            assertTrue(Stream.of(alerts).anyMatch(cause.getMessage()::contains), cause.getMessage());
        }
    }

    /** The client cannot be created, because of {@code reason}. */
    private static void assertUnreadable(Map<String, Object> keyStore, String reason) {
        Throwable cause = assertThrows(KafkaException.class, () -> Admin.create(config(keyStore)).close());
        StringBuilder messages = new StringBuilder();
        for (; cause != null; cause = cause.getCause()) {
            messages.append(cause).append('\n');
        }
        assertTrue(messages.toString().contains(reason), messages.toString());
    }

    @Test
    void everyKeyStoreFormatLogsIn() throws Exception {
        ClientCertificate same = issue(CreateClientCertificateRequest.newBuilder());
        String password = same.getStorePassword();
        assertEquals(password, same.getKeyPassword());
        assertLogsIn(config(keyStore("JKS", same.getJks(), password)));
        assertLogsIn(config(keyStore("PKCS12", same.getPkcs12(), password)));
        assertLogsIn(config(keyStore("PKCS12", same.getLegacyPkcs12(), password)));
        // The default type: Java looks at the file.
        assertLogsIn(config(keyStore("JKS", same.getPkcs12(), password)));

        ClientCertificate own = issue(CreateClientCertificateRequest.newBuilder()
                .setStorePassword("store-secret").setKeyPassword("key-secret"));
        assertLogsIn(config(keyStore("JKS", own.getJks(), "store-secret", "key-secret")));
        assertLogsIn(config(keyStore("PKCS12", own.getPkcs12(), "store-secret", "key-secret")));
        assertLogsIn(config(keyStore("PKCS12", own.getLegacyPkcs12(), "store-secret", "key-secret")));
        assertLogsIn(config(encryptedPem(own, "key-secret")));
        assertLogsIn(config(Map.of("ssl.keystore.type", "PEM",
                "ssl.keystore.certificate.chain", own.getCertificateChainPem(),
                "ssl.keystore.key", own.getPrivateKeyPem())));
        assertLogsIn(config(Map.of("ssl.keystore.type", "PEM", "ssl.keystore.location",
                write(ByteString.copyFromUtf8(own.getPrivateKeyPem() + own.getCertificateChainPem())))));
    }

    @Test
    void everyTrustStoreFormatVerifiesTheBroker() throws Exception {
        ClientCertificate certificate = issue(CreateClientCertificateRequest.newBuilder());
        Map<String, ByteString> trustStores = Map.of(
                "JKS", certificate.getTrustStoreJks(), "PKCS12", certificate.getTrustStorePkcs12());
        for (Map.Entry<String, ByteString> trustStore : trustStores.entrySet()) {
            Map<String, Object> config = config(
                    keyStore("PKCS12", certificate.getPkcs12(), certificate.getStorePassword()));
            config.remove("ssl.truststore.certificates");
            config.put("ssl.truststore.type", trustStore.getKey());
            config.put("ssl.truststore.location", write(trustStore.getValue()));
            config.put("ssl.truststore.password", certificate.getStorePassword());
            assertLogsIn(config);
        }
    }

    @Test
    void aMissingOrUntrustedCertificateIsRefused() throws Exception {
        // The second one is from a broker on a JDK before 21.0.9.
        assertRefused(config(Map.of()), "certificate_required", "bad_certificate");
        ClientCertificate untrusted = issue(CreateClientCertificateRequest.newBuilder().setUntrusted(true));
        assertRefused(config(keyStore("PKCS12", untrusted.getPkcs12(), untrusted.getStorePassword())),
                "certificate_unknown");
    }

    @Test
    void aWrongPasswordIsRefused() throws Exception {
        ClientCertificate certificate = issue(CreateClientCertificateRequest.newBuilder()
                .setStorePassword("store-secret").setKeyPassword("key-secret"));
        String incorrect = "password was incorrect";
        assertUnreadable(keyStore("JKS", certificate.getJks(), "wrong", "key-secret"), incorrect);
        assertUnreadable(keyStore("PKCS12", certificate.getPkcs12(), "wrong", "key-secret"), incorrect);
        assertUnreadable(keyStore("PKCS12", certificate.getLegacyPkcs12(), "wrong", "key-secret"), incorrect);

        assertUnreadable(keyStore("JKS", certificate.getJks(), "store-secret", "wrong"), "Cannot recover key");
        // Not the rest of the message: a wrong key can decrypt to something that is no key either.
        assertUnreadable(keyStore("PKCS12", certificate.getPkcs12(), "store-secret", "wrong"), "Get Key failed");
        assertUnreadable(keyStore("PKCS12", certificate.getLegacyPkcs12(), "store-secret", "wrong"), "Get Key failed");
        assertUnreadable(encryptedPem(certificate, "wrong"), "Invalid PEM keystore configs");
    }

    /** Java would read a store in another format too, and so not notice a wrong one. */
    private static void assertFormats(ClientCertificate certificate) {
        assertTrue(KeyStoreFilesTest.isJks(certificate.getJks().toByteArray()));
        assertTrue(KeyStoreFilesTest.isJks(certificate.getTrustStoreJks().toByteArray()));
        for (ByteString store : List.of(certificate.getPkcs12(), certificate.getTrustStorePkcs12())) {
            assertEquals(KeyStoreFilesTest.CURRENT_PKCS12, KeyStoreFilesTest.algorithms(store.toByteArray()));
        }
        assertEquals(KeyStoreFilesTest.LEGACY_PKCS12,
                KeyStoreFilesTest.algorithms(certificate.getLegacyPkcs12().toByteArray()));
    }

    @Test
    void everyStoreHasTheFormatOfItsName() {
        assertFormats(issue(CreateClientCertificateRequest.newBuilder()));
    }

    @Test
    void aCommonNameCanHaveSpecialCharacters() {
        // The name of Java's SslEndToEndAuthorizationTest, and the principal it has there.
        ClientCertificate certificate = server.clusters.createClientCertificate(CreateClientCertificateRequest
                .newBuilder().setCommonName("#A client with special chars in CN : (, + \" \\ < > ; ')").build());
        assertEquals("CN=\\#A client with special chars in CN : (\\, \\+ \\\" \\\\ \\< \\> \\; ')",
                certificate(certificate).getSubjectX500Principal().getName());
    }

    @Test
    void certificatesCanBeIssuedAtTheSameTime() {
        List<X509Certificate> certificates = IntStream.range(0, 64).parallel()
                .mapToObj(i -> issue(CreateClientCertificateRequest.newBuilder()))
                .peek(SslClientCertificateTest::assertFormats)
                .map(SslClientCertificateTest::certificate)
                .toList();
        assertEquals(64, certificates.stream().map(X509Certificate::getSerialNumber).distinct().count());
        // The id of the CA's key: a broker refuses a certificate with another one.
        assertEquals(1, certificates.stream()
                .map(certificate -> HexFormat.of().formatHex(
                        certificate.getExtensionValue(Extension.authorityKeyIdentifier.getId())))
                .distinct().count());
    }

    private static X509Certificate certificate(ClientCertificate certificate) {
        try {
            return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(
                    certificate.getCertificateChainPemBytes().newInput());
        } catch (CertificateException e) {
            throw new AssertionError(e);
        }
    }
}
