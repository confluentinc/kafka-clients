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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.StringWriter;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.google.protobuf.ByteString;
import io.confluent.kafka.testserver.proto.Cluster;
import io.confluent.kafka.testserver.proto.CreateClusterRequest;
import io.confluent.kafka.testserver.proto.CreateOAuthClientRequest;
import io.confluent.kafka.testserver.proto.OAuthClient;
import io.confluent.kafka.testserver.proto.OAuthClientDescription;
import io.confluent.kafka.testserver.proto.OAuthClientRequest;
import io.confluent.kafka.testserver.proto.RunToolRequest;
import io.confluent.kafka.testserver.proto.SecurityProtocol;
import io.confluent.kafka.testserver.proto.SetTokenSettingsRequest;
import io.confluent.kafka.testserver.proto.SignAssertionRequest;
import io.confluent.kafka.testserver.proto.TokenFailure;
import io.confluent.kafka.testserver.proto.TokenSettings;
import io.confluent.kafka.testserver.proto.ToolResult;
import io.grpc.Status;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.internals.BrokerSecurityConfigs;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnsupportedSaslMechanismException;
import org.jose4j.json.JsonUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * OAUTHBEARER logins of Java's own clients with the tokens of the login server.
 *
 * <p>The tests share one cluster, and each has OAuth clients of its own, as the tests of every
 * language do.
 */
class SaslOAuthTest {

    private static final SecurityProtocol PLAINTEXT = SecurityProtocol.SECURITY_PROTOCOL_SASL_PLAINTEXT;
    private static final String CLIENT_CREDENTIALS = "client_credentials";
    private static final String JWT_BEARER = "urn:ietf:params:oauth:grant-type:jwt-bearer";
    private static final String CLIENT_ASSERTION_TYPE = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";
    private static final TokenSettings DEFAULTS = TokenSettings.getDefaultInstance();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @TempDir
    static Path data;
    private static ServerProcess server;
    private static Cluster cluster;

    @BeforeAll
    static void start() throws Exception {
        server = new ServerProcess(data);
        cluster = server.clusters.createCluster(CreateClusterRequest.newBuilder()
                .setBrokers(1).setControllers(1).setCombined(true).setOauth(true).build());
        OAuthClient client = createClient();
        System.setProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_URLS_CONFIG,
                client.getTokenUrl() + "," + client.getHttpsTokenUrl());
    }

    @AfterAll
    static void stop() throws Exception {
        System.clearProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_URLS_CONFIG);
        System.clearProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_FILES_CONFIG);
        if (server != null) {
            server.close();
        }
    }

    private static OAuthClient createClient() {
        return server.oauth.createOAuthClient(CreateOAuthClientRequest.getDefaultInstance());
    }

    private static OAuthClient createClient(TokenSettings settings) {
        return server.oauth.createOAuthClient(CreateOAuthClientRequest.newBuilder().setSettings(settings).build());
    }

    private static void set(OAuthClient client, TokenSettings settings) {
        server.oauth.setTokenSettings(
                SetTokenSettingsRequest.newBuilder().setId(client.getId()).setSettings(settings).build());
    }

    private static TokenSettings failing(int httpStatus, int requests) {
        return TokenSettings.newBuilder()
                .setFailure(TokenFailure.newBuilder().setHttpStatus(httpStatus).setRequests(requests)).build();
    }

    private static OAuthClientRequest request(OAuthClient client) {
        return OAuthClientRequest.newBuilder().setId(client.getId()).build();
    }

    private static void assertCounts(int requests, int issued, OAuthClient client) {
        assertEquals(OAuthClientDescription.newBuilder().setTokenRequests(requests).setTokensIssued(issued).build(),
                server.oauth.describeOAuthClient(request(client)));
    }

    private static Map<String, Object> config(OAuthClient client) {
        return Clients.oauthConfig(cluster, PLAINTEXT, client, client.getTokenUrl());
    }

    private static void assertLogsIn(Map<String, Object> config) throws Exception {
        try (Admin admin = Admin.create(config)) {
            assertEquals(cluster.getClusterId(), admin.describeCluster().clusterId().get(30, TimeUnit.SECONDS));
        }
    }

    private static void assertRefusedByTheBroker(Map<String, Object> config) {
        try (Admin admin = Admin.create(config)) {
            ExecutionException e = assertThrows(ExecutionException.class,
                    () -> admin.describeCluster().clusterId().get(30, TimeUnit.SECONDS));
            assertInstanceOf(SaslAuthenticationException.class, e.getCause(), e.toString());
            assertEquals("{\"status\":\"invalid_token\"}", e.getCause().getMessage());
        }
    }

    /** The client gets no token, so it is not even created. */
    private static void assertRefusedByTheLoginServer(String reason, Map<String, Object> config) {
        Throwable e = assertThrows(KafkaException.class, () -> Admin.create(config).close());
        while (e.getCause() != null) {
            e = e.getCause();
        }
        assertTrue(e.getMessage().contains(reason), e.toString());
    }

    private static String form(String... namesAndValues) {
        StringBuilder form = new StringBuilder();
        for (int i = 0; i < namesAndValues.length; i += 2) {
            form.append(form.isEmpty() ? "" : "&").append(namesAndValues[i]).append('=')
                    .append(URLEncoder.encode(namesAndValues[i + 1], StandardCharsets.UTF_8));
        }
        return form.toString();
    }

    private static String basic(String id, String secret) {
        return "Basic " + Base64.getEncoder().encodeToString((id + ":" + secret).getBytes(StandardCharsets.UTF_8));
    }

    private static HttpRequest.Builder tokenRequest(OAuthClient client) {
        return HttpRequest.newBuilder(URI.create(client.getTokenUrl())).timeout(Duration.ofSeconds(30));
    }

    private static HttpRequest post(OAuthClient client, String authorization, String form) {
        HttpRequest.Builder request = tokenRequest(client)
                .header("Content-Type", "application/x-www-form-urlencoded").POST(BodyPublishers.ofString(form));
        if (authorization != null) {
            request.header("Authorization", authorization);
        }
        return request.build();
    }

    private static void assertAnswer(int status, String error, HttpRequest request) throws Exception {
        HttpResponse<String> response = HTTP.send(request, BodyHandlers.ofString());
        assertEquals(status, response.statusCode(), response.body());
        assertEquals("{\"error\":\"" + error + "\"}", response.body());
        assertEquals(status == 401, response.headers().firstValue("WWW-Authenticate").isPresent());
    }

    @Test
    void aClientLogsInOverHttpAndHttps() throws Exception {
        OAuthClient client = createClient();
        try (Admin admin = Clients.admin(cluster)) {
            Clients.createTopic(admin, "topic", 1, 1);
            int logins = 0;
            for (SecurityProtocol protocol : List.of(PLAINTEXT, SecurityProtocol.SECURITY_PROTOCOL_SASL_SSL)) {
                for (String tokenUrl : List.of(client.getTokenUrl(), client.getHttpsTokenUrl())) {
                    Clients.produce(Clients.oauthConfig(cluster, protocol, client, tokenUrl), "topic");
                    logins++;
                    assertEquals(logins, Clients.latestOffset(admin, "topic"), protocol + " " + tokenUrl);
                    assertCounts(logins, logins, client);
                }
            }
        }
    }

    @Test
    void aToolLogsIn() throws Exception {
        OAuthClient client = server.oauth.createOAuthClient(
                CreateOAuthClientRequest.newBuilder().setAssertionAlgorithm("ES256").build());
        // An assertion instead of the secret: Kafka allows the tool the token URL and this file.
        Map<String, Object> config = config(client);
        config.remove("sasl.oauthbearer.client.credentials.client.secret");
        config.put("sasl.oauthbearer.assertion.file", "assertion.jwt");
        Properties properties = new Properties();
        config.forEach((name, value) -> properties.setProperty(name, value.toString()));
        StringWriter file = new StringWriter();
        properties.store(file, null);
        ToolResult result = server.tools.runTool(RunToolRequest.newBuilder()
                .setMainClass("org.apache.kafka.tools.ClusterTool")
                .addAllArgs(List.of("cluster-id", "--bootstrap-server", Clients.bootstrap(cluster, PLAINTEXT),
                        "--command-config", "client.properties"))
                .putFiles("client.properties", ByteString.copyFromUtf8(file.toString()))
                .putFiles("assertion.jwt", server.oauth.signAssertion(
                        SignAssertionRequest.newBuilder().setId(client.getId()).build()).getAssertionBytes())
                .setTimeoutMs(60_000).build());
        assertEquals(0, result.getExitCode(), result.getStderr().toStringUtf8());
        assertTrue(result.getStdout().toStringUtf8().contains(cluster.getClusterId()));
        assertCounts(1, 1, client);
    }

    @Test
    void theClientIdIsThePrincipal() throws Exception {
        OAuthClient allowed = createClient();
        OAuthClient other = createClient();
        Cluster authorized = server.clusters.createCluster(CreateClusterRequest.newBuilder()
                .setBrokers(1).setControllers(1).setCombined(true).setOauth(true)
                .putServerProperties("authorizer.class.name", "org.apache.kafka.metadata.authorizer.StandardAuthorizer")
                .putServerProperties("super.users", "User:ANONYMOUS;User:" + allowed.getId()).build());
        try (Admin admin = Admin.create(
                Clients.oauthConfig(authorized, PLAINTEXT, allowed, allowed.getTokenUrl()))) {
            Clients.createTopic(admin, "topic", 1, 1);
        }
        try (Admin admin = Admin.create(Clients.oauthConfig(authorized, PLAINTEXT, other, other.getTokenUrl()))) {
            ExecutionException e = assertThrows(ExecutionException.class,
                    () -> Clients.createTopic(admin, "refused", 1, 1));
            assertInstanceOf(TopicAuthorizationException.class, e.getCause(), e.toString());
        }
        server.destroy(authorized);
    }

    @Test
    void credentialsWithSpecialCharactersLogInRawAndEncoded() throws Exception {
        OAuthClient client = server.oauth.createOAuthClient(CreateOAuthClientRequest.newBuilder()
                .setId("an id, é+%41&=/").setSecret("a secret: é+%41&=/").build());
        Map<String, Object> config = config(client);
        for (boolean encoded : List.of(false, true)) {
            config.put("sasl.oauthbearer.header.urlencode", encoded);
            assertLogsIn(config);
        }
        assertCounts(2, 2, client);
    }

    @Test
    void theIdAndTheSecretAreReadTheSameWay() throws Exception {
        CreateOAuthClientRequest.Builder create = CreateOAuthClientRequest.newBuilder();
        OAuthClient client = server.oauth.createOAuthClient(create.setId("a b").setSecret("one+two").build());
        // Its id is the encoded id of the first.
        OAuthClient other = server.oauth.createOAuthClient(create.setId("a+b").setSecret("three+four").build());
        String grant = form("grant_type", CLIENT_CREDENTIALS);
        for (String login : List.of(
                basic("a b", "one+two"), basic("a+b", "one%2Btwo"), basic("a+b", "three+four"))) {
            assertEquals(200, HTTP.send(post(client, login, grant), BodyHandlers.ofString()).statusCode(), login);
        }
        assertCounts(2, 2, client);
        assertCounts(1, 1, other);
        // Only the id encoded, and only the secret.
        server.oauth.createOAuthClient(create.setId("100%").setSecret("five+six").build());
        for (String login : List.of(basic("a+b", "one+two"), basic("a b", "one%2Btwo"),
                basic("a+b", "three%2Bfour"), basic("100%", "five%2Bsix"))) {
            assertAnswer(401, "invalid_client", post(client, login, grant));
        }
    }

    @Test
    void aWrongSecretIsRefusedByTheLoginServer() {
        OAuthClient client = createClient();
        Map<String, Object> config = config(client);
        config.put("sasl.oauthbearer.client.credentials.client.secret", "wrong");
        assertRefusedByTheLoginServer("invalid_client", config);
        assertCounts(1, 0, client);
        config.put("sasl.oauthbearer.client.credentials.client.id", "nobody");
        assertRefusedByTheLoginServer("invalid_client", config);
    }

    @Test
    void aWrongTokenOfOneClientIsRefusedByTheBroker() throws Exception {
        OAuthClient client = createClient();
        OAuthClient other = createClient();
        for (TokenSettings settings : List.of(
                TokenSettings.newBuilder().setAudience("another").build(),
                TokenSettings.newBuilder().setLifetimeMs(-60_000).build(),
                TokenSettings.newBuilder().setDamagedSignature(true).build())) {
            set(client, settings);
            assertRefusedByTheBroker(config(client));
            assertLogsIn(config(other));
        }
        set(client, DEFAULTS);
        assertLogsIn(config(client));
    }

    @Test
    void shortTokensAreRenewed() throws Exception {
        OAuthClient client = createClient(TokenSettings.newBuilder().setLifetimeMs(5_000).build());
        Map<String, Object> config = config(client);
        config.put("sasl.login.refresh.min.period.seconds", (short) 0);
        config.put("sasl.login.refresh.buffer.seconds", (short) 0);
        try (Admin admin = Admin.create(config)) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (server.oauth.describeOAuthClient(request(client)).getTokensIssued() < 4) {
                assertTrue(System.nanoTime() < deadline, "the tokens are not renewed");
                assertEquals(cluster.getClusterId(), admin.describeCluster().clusterId().get(30, TimeUnit.SECONDS));
                Thread.sleep(100);
            }
        }
    }

    @Test
    void anOutageOfTheLoginServerEnds() throws Exception {
        // The connection closed twice is one attempt of the client: the JDK sends the request again.
        for (int status : List.of(503, 0)) {
            OAuthClient client = createClient(failing(status, 2));
            assertLogsIn(config(client));
            assertCounts(3, 1, client);
        }

        OAuthClient client = createClient(failing(500, 0));
        Map<String, Object> config = config(client);
        config.put("sasl.login.retry.backoff.max.ms", 500L);
        assertRefusedByTheLoginServer("temporarily_unavailable", config);
        assertEquals(0, server.oauth.describeOAuthClient(request(client)).getTokensIssued());
        set(client, DEFAULTS);
        assertLogsIn(config);
    }

    @Test
    void aSlowAnswerDelaysOneClientOnly() throws Exception {
        OAuthClient slow = createClient(TokenSettings.newBuilder().setDelayMs(5_000).build());
        CompletableFuture<HttpResponse<String>> answer = HTTP.sendAsync(
                post(slow, basic(slow.getId(), slow.getSecret()), form("grant_type", CLIENT_CREDENTIALS)),
                BodyHandlers.ofString());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (server.oauth.describeOAuthClient(request(slow)).getTokenRequests() == 0) {
            assertTrue(System.nanoTime() < deadline, "the request does not arrive");
            assertFalse(answer.isDone());
            Thread.sleep(10);
        }
        assertLogsIn(config(createClient()));
        assertFalse(answer.isDone());
        assertEquals(200, answer.get(30, TimeUnit.SECONDS).statusCode());
        assertCounts(1, 1, slow);
    }

    @Test
    void aNewSigningKeyIsAcceptedSoon() throws Exception {
        OAuthClient first = createClient();
        assertLogsIn(config(first));
        server.oauth.rotateSigningKey(request(first));
        // The broker fetches the keys because of this token, after it refused it.
        assertRefusedByTheBroker(config(first));
        assertLogsInSoon(first);
        // Still with the first key.
        assertLogsIn(config(createClient()));

        // Other clients whose new keys make the broker fetch shortly after each other.
        try (ExecutorService executor = Executors.newCachedThreadPool()) {
            List<Future<?>> logins = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                logins.add(executor.submit(() -> {
                    OAuthClient client = createClient();
                    server.oauth.rotateSigningKey(request(client));
                    assertLogsInSoon(client);
                    return null;
                }));
                Thread.sleep(100);
            }
            for (Future<?> login : logins) {
                login.get();
            }
        }
    }

    private static void assertLogsInSoon(OAuthClient client) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            try {
                assertLogsIn(config(client));
                break;
            } catch (ExecutionException e) {
                assertTrue(System.nanoTime() < deadline, e.toString());
                Thread.sleep(100);
            }
        }
    }

    @Test
    void aClientLogsInWithAnAssertion(@TempDir Path directory) throws Exception {
        Path assertion = directory.resolve("assertion.jwt");
        Path key = directory.resolve("key.pem");
        Path otherKey = directory.resolve("other-key.pem");
        System.setProperty(BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_FILES_CONFIG,
                assertion + "," + key + "," + otherKey);
        for (String algorithm : List.of("RS256", "ES256")) {
            CreateOAuthClientRequest create =
                    CreateOAuthClientRequest.newBuilder().setAssertionAlgorithm(algorithm).build();
            OAuthClient client = server.oauth.createOAuthClient(create);
            Files.writeString(assertion, server.oauth.signAssertion(
                    SignAssertionRequest.newBuilder().setId(client.getId()).build()).getAssertion());
            Files.writeString(key, client.getPrivateKeyPem());
            Files.writeString(otherKey, server.oauth.createOAuthClient(create).getPrivateKeyPem());

            Map<String, Object> fromFile = config(client);
            fromFile.remove("sasl.oauthbearer.client.credentials.client.secret");
            Map<String, Object> fromKey = Map.of("sasl.oauthbearer.assertion.algorithm", algorithm,
                    "sasl.oauthbearer.assertion.private.key.file", key.toString(),
                    "sasl.oauthbearer.assertion.claim.iss", client.getId(),
                    "sasl.oauthbearer.assertion.claim.sub", client.getId(),
                    "sasl.oauthbearer.assertion.claim.aud", client.getHttpsTokenUrl());
            // client_credentials with a client assertion, and the jwt-bearer grant.
            for (String retriever : List.of("DefaultJwtRetriever", "JwtBearerJwtRetriever")) {
                fromFile.put("sasl.oauthbearer.jwt.retriever.class",
                        "org.apache.kafka.common.security.oauthbearer." + retriever);
                Map<String, Object> signing = new HashMap<>(fromFile);
                signing.putAll(fromKey);
                fromFile.put("sasl.oauthbearer.assertion.file", assertion.toString());
                assertLogsIn(fromFile);
                fromFile.remove("sasl.oauthbearer.assertion.file");
                assertLogsIn(signing);

                String refusal = retriever.startsWith("Default") ? "invalid_client" : "invalid_grant";
                signing.put("sasl.oauthbearer.assertion.claim.sub", "another");
                assertRefusedByTheLoginServer(refusal, signing);
                signing.put("sasl.oauthbearer.assertion.claim.sub", client.getId());
                signing.put("sasl.oauthbearer.assertion.private.key.file", otherKey.toString());
                assertRefusedByTheLoginServer(refusal, signing);
            }
            assertCounts(8, 4, client);
        }
    }

    @Test
    void theOtherMechanismsAreUnchanged() throws Exception {
        assertLogsIn(Clients.config(cluster, PLAINTEXT));
        assertLogsIn(Clients.scramConfig(cluster, PLAINTEXT, "SCRAM-SHA-256", cluster.getSaslUsername(),
                cluster.getSaslPassword()));

        Cluster without = server.create(1, 1, true);
        OAuthClient client = createClient();
        try (Admin admin = Admin.create(
                Clients.oauthConfig(without, PLAINTEXT, client, client.getTokenUrl()))) {
            ExecutionException e = assertThrows(ExecutionException.class,
                    () -> admin.describeCluster().clusterId().get(30, TimeUnit.SECONDS));
            assertInstanceOf(UnsupportedSaslMechanismException.class, e.getCause(), e.toString());
        }
        server.destroy(without);
    }

    @Test
    void theTokenEndpointAnswersAsTheStandardSays() throws Exception {
        OAuthClient client = server.oauth.createOAuthClient(
                CreateOAuthClientRequest.newBuilder().setAssertionAlgorithm("ES256").build());
        String login = basic(client.getId(), client.getSecret());
        String grant = form("grant_type", CLIENT_CREDENTIALS);

        HttpResponse<String> response = HTTP.send(
                post(client, login, form("grant_type", CLIENT_CREDENTIALS, "scope", "read write")),
                BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        Map<String, Object> answer = JsonUtil.parseJson(response.body());
        String token = (String) answer.remove("access_token");
        assertEquals(Map.of("token_type", "Bearer", "expires_in", 3600L, "scope", "read write"), answer);
        Map<String, Object> claims = JsonUtil.parseJson(new String(
                Base64.getUrlDecoder().decode(token.split("\\.")[1]), StandardCharsets.UTF_8));
        assertEquals(client.getId(), claims.get("sub"));
        assertEquals("read write", claims.get("scope"));
        assertEquals(3600L, (long) claims.get("exp") - (long) claims.get("iat"));

        // The name of the scheme has no case.
        assertEquals(200, HTTP.send(post(client, login.replace("Basic", "basic"), grant), BodyHandlers.ofString())
                .statusCode());

        assertAnswer(405, "invalid_request", tokenRequest(client).header("Authorization", login).build());
        assertAnswer(400, "invalid_request", post(client, login, "scope=kafka"));
        assertAnswer(400, "invalid_request", post(client, login, form("grant_type", JWT_BEARER)));
        assertAnswer(400, "unsupported_grant_type", post(client, login, form("grant_type", "password")));
        assertAnswer(401, "invalid_client", post(client, null, grant));
        assertAnswer(401, "invalid_client", post(client, "Basic not-base64", grant));
        assertAnswer(401, "invalid_client", post(client, "Bearer " + token, grant));
        assertAnswer(400, "invalid_request", tokenRequest(client)
                .header("Authorization", login).POST(BodyPublishers.ofString(grant)).build());
        set(client, failing(0, 1));
        assertThrows(IOException.class, () -> HTTP.send(post(client, login, grant), BodyHandlers.ofString()));
        assertTrue(client.getHttpsTokenUrl().startsWith("https://"), client.getHttpsTokenUrl());

        SignAssertionRequest valid = SignAssertionRequest.newBuilder().setId(client.getId()).build();
        for (SignAssertionRequest wrong : List.of(valid.toBuilder().setAudience("another").build(),
                valid.toBuilder().setLifetimeMs(-1_000).build())) {
            String assertion = server.oauth.signAssertion(wrong).getAssertion();
            assertAnswer(400, "invalid_grant",
                    post(client, null, form("grant_type", JWT_BEARER, "assertion", assertion)));
            assertAnswer(401, "invalid_client", post(client, null, form("grant_type", CLIENT_CREDENTIALS,
                    "client_assertion_type", CLIENT_ASSERTION_TYPE, "client_assertion", assertion)));
        }
        String assertion = server.oauth.signAssertion(valid).getAssertion();
        assertAnswer(400, "invalid_grant",
                post(client, null, form("grant_type", JWT_BEARER, "assertion", "not.a.token")));
        assertAnswer(400, "invalid_request",
                post(client, null, form("grant_type", CLIENT_CREDENTIALS, "client_assertion", assertion)));
        assertAnswer(401, "invalid_client", post(client, null, form("grant_type", CLIENT_CREDENTIALS, "client_id",
                "another", "client_assertion_type", CLIENT_ASSERTION_TYPE, "client_assertion", assertion)));
    }

    @Test
    void theServiceRefusesImpossibleCalls() {
        OAuthClient client = createClient();
        CreateOAuthClientRequest.Builder create = CreateOAuthClientRequest.newBuilder();
        ServerProcess.assertStatus(Status.Code.ALREADY_EXISTS,
                () -> server.oauth.createOAuthClient(create.clone().setId(client.getId()).build()));
        ServerProcess.assertStatus(Status.Code.INVALID_ARGUMENT,
                () -> server.oauth.createOAuthClient(create.clone().setAssertionAlgorithm("HS256").build()));
        for (TokenSettings settings : List.of(failing(200, 0), failing(503, -1),
                TokenSettings.newBuilder().setDelayMs(-1).build())) {
            ServerProcess.assertStatus(Status.Code.INVALID_ARGUMENT, () -> set(client, settings));
        }
        ServerProcess.assertStatus(Status.Code.FAILED_PRECONDITION, () -> server.oauth.signAssertion(
                SignAssertionRequest.newBuilder().setId(client.getId()).build()));

        OAuthClient unknown = client.toBuilder().setId("unknown").build();
        ServerProcess.assertStatus(Status.Code.NOT_FOUND, () -> set(unknown, DEFAULTS));
        ServerProcess.assertStatus(Status.Code.NOT_FOUND, () -> server.oauth.describeOAuthClient(request(unknown)));
        ServerProcess.assertStatus(Status.Code.NOT_FOUND, () -> server.oauth.rotateSigningKey(request(unknown)));
        ServerProcess.assertStatus(Status.Code.NOT_FOUND, () -> server.oauth.signAssertion(
                SignAssertionRequest.newBuilder().setId("unknown").build()));
    }
}
