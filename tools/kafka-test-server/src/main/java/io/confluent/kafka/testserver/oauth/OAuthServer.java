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

package io.confluent.kafka.testserver.oauth;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import javax.net.ssl.SSLContext;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import io.confluent.kafka.testserver.cluster.BrokerCertificates;
import io.confluent.kafka.testserver.proto.TokenSettings;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.security.ssl.DefaultSslEngineFactory;
import org.jose4j.json.JsonUtil;
import org.jose4j.jwk.JsonWebKey;
import org.jose4j.jwk.JsonWebKeySet;
import org.jose4j.jwk.PublicJsonWebKey;
import org.jose4j.jws.AlgorithmIdentifiers;
import org.jose4j.jwt.MalformedClaimException;
import org.jose4j.jwt.consumer.InvalidJwtException;
import org.jose4j.jwt.consumer.JwtConsumerBuilder;
import org.jose4j.lang.JoseException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An OAuth login server: a token endpoint over HTTP and HTTPS, and the public keys the brokers check
 * the tokens with.
 */
public final class OAuthServer {

    static final String AUDIENCE = "kafka";

    private static final Logger LOG = LoggerFactory.getLogger(OAuthServer.class);
    private static final String BASIC = "Basic ";
    // What a URL-encoded text consists of.
    private static final Pattern ENCODED = Pattern.compile("([\\w.*~+-]|%\\p{XDigit}{2})*");
    private static final String CLIENT_CREDENTIALS = "client_credentials";
    private static final String JWT_BEARER = "urn:ietf:params:oauth:grant-type:jwt-bearer";
    private static final String CLIENT_ASSERTION_TYPE = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";

    private final Map<String, RegisteredClient> clients = new ConcurrentHashMap<>();
    // Every key that ever signed a token, so that a new key of one client does not end another's tokens.
    private final List<JsonWebKey> keys = new CopyOnWriteArrayList<>();
    // The first key of every client: a broker that fetched the keys at its start knows it.
    private final PublicJsonWebKey firstKey = newSigningKey();
    private final HttpServer http;
    private final HttpsServer https;

    /**
     * Opens free ports of the loopback interface. {@link #start} answers on them.
     *
     * @param certificates the certificate of the HTTPS port
     * @throws IOException if a port cannot be opened
     * @throws JoseException if the first signing key cannot be generated
     */
    public OAuthServer(BrokerCertificates certificates) throws IOException, JoseException {
        InetSocketAddress anyPort = new InetSocketAddress("127.0.0.1", 0);
        http = HttpServer.create(anyPort, 0);
        https = HttpsServer.create(anyPort, 0);
        https.setHttpsConfigurator(new HttpsConfigurator(sslContext(certificates)));
        // As many threads as requests: one that waits must not hold up the others.
        Executor executor = Executors.newCachedThreadPool();
        for (HttpServer server : List.of(http, https)) {
            server.setExecutor(executor);
            server.createContext("/token", this::token);
        }
        http.createContext("/jwks", exchange -> answer(exchange, 200, new JsonWebKeySet(keys).toJson()));
    }

    /** Answers from now on, and keeps the process alive. */
    public void start() {
        http.start();
        https.start();
    }

    private static SSLContext sslContext(BrokerCertificates certificates) {
        try (DefaultSslEngineFactory factory = new DefaultSslEngineFactory()) {
            factory.configure(Map.of(
                    "ssl.protocol", "TLSv1.3",
                    "ssl.enabled.protocols", List.of(),
                    "ssl.cipher.suites", List.of(),
                    "ssl.keystore.type", "PEM",
                    "ssl.keystore.certificate.chain", new Password(certificates.certificatePem()),
                    "ssl.keystore.key", new Password(certificates.privateKeyPem())));
            return factory.sslContext();
        }
    }

    private static String url(String scheme, HttpServer server, String path) {
        return scheme + "://127.0.0.1:" + server.getAddress().getPort() + path;
    }

    public String tokenUrl() {
        return url("http", http, "/token");
    }

    public String httpsTokenUrl() {
        return url("https", https, "/token");
    }

    private String jwksUrl() {
        return url("http", http, "/jwks");
    }

    private String issuer() {
        return url("http", http, "");
    }

    /** Every URL Kafka may fetch a token or the keys from. */
    public List<String> urls() {
        return List.of(tokenUrl(), httpsTokenUrl(), jwksUrl());
    }

    /** The properties with which a broker accepts the tokens, without their listener and mechanism prefix. */
    public Map<String, String> brokerProperties() {
        return Map.of(
                "sasl.jaas.config", "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;",
                "sasl.server.callback.handler.class",
                "org.apache.kafka.common.security.oauthbearer.OAuthBearerValidatorCallbackHandler",
                "sasl.oauthbearer.jwks.endpoint.url", jwksUrl(),
                "sasl.oauthbearer.expected.issuer", issuer(),
                "sasl.oauthbearer.expected.audience", AUDIENCE);
    }

    /**
     * Registers a client.
     *
     * @param id its id, or an empty string to generate one
     * @param secret its secret, or an empty string to generate one
     * @param assertionAlgorithm the algorithm of its key pair, or an empty string for none
     * @param settings how it is treated at first
     * @return the client, or {@code null} if the id is taken
     * @throws IllegalArgumentException if the algorithm is unknown
     * @throws JoseException if the key pair cannot be generated
     */
    public RegisteredClient register(String id, String secret, String assertionAlgorithm, TokenSettings settings)
            throws JoseException {
        RegisteredClient client = new RegisteredClient(
                id.isEmpty() ? "client-" + UUID.randomUUID() : id,
                secret.isEmpty() ? UUID.randomUUID().toString() : secret,
                assertionAlgorithm.isEmpty() ? null : RegisteredClient.generateKey(assertionAlgorithm),
                firstKey, settings);
        return clients.putIfAbsent(client.id(), client) == null ? client : null;
    }

    /** The client with this id, or {@code null}. */
    public RegisteredClient client(String id) {
        return clients.get(id);
    }

    /**
     * Signs the next tokens of a client with a new key.
     *
     * @param client the client
     * @throws JoseException if the key cannot be generated
     * @throws InterruptedException if the thread is interrupted
     */
    public void rotateSigningKey(RegisteredClient client) throws JoseException, InterruptedException {
        PublicJsonWebKey key = newSigningKey();
        // A broker skips a fetch within 300 ms of its last one, and asks for an unknown key once a minute.
        // Used at once, this key could be refused for that minute, because another client's new key made
        // the broker fetch just before. After a second, such a fetch has brought this key too.
        Thread.sleep(1000);
        client.setSigningKey(key);
    }

    private PublicJsonWebKey newSigningKey() throws JoseException {
        // Generated in a millisecond, which an RSA key is not.
        PublicJsonWebKey key = RegisteredClient.generateKey(AlgorithmIdentifiers.ECDSA_USING_P256_CURVE_AND_SHA256);
        keys.add(key);
        return key;
    }

    /** A token request that is refused, as RFC 6749, section 5.2 says. */
    private static final class RefusedException extends Exception {
        final int status;

        RefusedException(int status, String error) {
            super(error);
            this.status = status;
        }
    }

    /** The client that a request named, and whether it proved to be that client. */
    private record Login(RegisteredClient client, boolean proven) {
    }

    private void token(HttpExchange exchange) throws IOException {
        try (exchange) {
            // Read first: a connection closed with unread data is reset, and the client may miss the answer.
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            try {
                if (!exchange.getRequestMethod().equals("POST")) {
                    throw new RefusedException(405, "invalid_request");
                }
                String type = exchange.getRequestHeaders().getFirst("Content-Type");
                if (type == null || !type.toLowerCase(Locale.ROOT).startsWith("application/x-www-form-urlencoded")) {
                    throw new RefusedException(400, "invalid_request");
                }
                Map<String, String> form = parseForm(body);
                Login login = login(exchange.getRequestHeaders().getFirst("Authorization"), form);
                TokenSettings settings = login.client().nextRequest();
                Thread.sleep(settings.getDelayMs());
                if (settings.hasFailure()) {
                    if (settings.getFailure().getHttpStatus() == 0) {
                        return;
                    }
                    throw new RefusedException(settings.getFailure().getHttpStatus(), "temporarily_unavailable");
                }
                if (!login.proven()) {
                    throw notProven(form);
                }
                Map<String, Object> answer = new LinkedHashMap<>();
                answer.put("access_token", login.client().issueToken(settings, issuer(), form.get("scope")));
                answer.put("token_type", "Bearer");
                answer.put("expires_in", RegisteredClient.lifetimeMs(settings.getLifetimeMs()) / 1000);
                if (form.containsKey("scope")) {
                    answer.put("scope", form.get("scope"));
                }
                answer(exchange, 200, JsonUtil.toJson(answer));
            } catch (RefusedException e) {
                if (e.status == 401) {
                    exchange.getResponseHeaders().add("WWW-Authenticate", "Basic realm=\"kafka\"");
                }
                answer(exchange, e.status, JsonUtil.toJson(Map.of("error", e.getMessage())));
            } catch (JoseException | InterruptedException | RuntimeException e) {
                // The HTTP server would close the connection without a word.
                LOG.error("Cannot answer a token request", e);
                answer(exchange, 500, "{}");
            }
        }
    }

    private Login login(String authorization, Map<String, String> form) throws RefusedException {
        String grant = form.get("grant_type");
        String assertion = form.get(JWT_BEARER.equals(grant) ? "assertion" : "client_assertion");
        if (grant == null || JWT_BEARER.equals(grant) && assertion == null || form.containsKey("client_assertion")
                && !CLIENT_ASSERTION_TYPE.equals(form.get("client_assertion_type"))) {
            throw new RefusedException(400, "invalid_request");
        }
        if (!grant.equals(CLIENT_CREDENTIALS) && !grant.equals(JWT_BEARER)) {
            throw new RefusedException(400, "unsupported_grant_type");
        }
        Login login = assertion == null ? basicLogin(authorization) : assertionLogin(assertion, form.get("client_id"));
        if (login.client() == null) {
            throw notProven(form);
        }
        return login;
    }

    private static RefusedException notProven(Map<String, String> form) {
        return form.get("grant_type").equals(JWT_BEARER)
                ? new RefusedException(400, "invalid_grant") : new RefusedException(401, "invalid_client");
    }

    private Login assertionLogin(String assertion, String clientId) {
        try {
            String issuer = new JwtConsumerBuilder().setSkipAllValidators().setSkipSignatureVerification()
                    .build().processToClaims(assertion).getIssuer();
            RegisteredClient client = issuer == null ? null : clients.get(issuer);
            return new Login(client, client != null
                    && client.acceptsAssertion(assertion, tokenUrl(), httpsTokenUrl())
                    && (clientId == null || clientId.equals(issuer)));
        } catch (InvalidJwtException | MalformedClaimException e) {
            return new Login(null, false);
        }
    }

    // RFC 6749 wants the id and the secret URL-encoded, but Kafka's clients send them raw by default. Both are read
    // as sent, or both decoded: a client that encodes only one of them is refused.
    private Login basicLogin(String authorization) {
        String[] sent = {};
        if (authorization != null && authorization.regionMatches(true, 0, BASIC, 0, BASIC.length())) {
            try {
                byte[] credentials = Base64.getDecoder().decode(authorization.substring(BASIC.length()));
                sent = new String(credentials, StandardCharsets.UTF_8).split(":", 2);
            } catch (IllegalArgumentException e) {
                // Not Base64: no credentials.
            }
        }
        if (sent.length != 2) {
            return new Login(null, false);
        }
        Login raw = secretLogin(sent[0], sent[1]);
        if (raw.proven() || !Stream.of(sent).allMatch(ENCODED.asMatchPredicate())) {
            return raw;
        }
        Login decoded = secretLogin(decode(sent[0]), decode(sent[1]));
        return decoded.proven() || raw.client() == null ? decoded : raw;
    }

    private Login secretLogin(String id, String secret) {
        RegisteredClient client = clients.get(id);
        return new Login(client, client != null && client.secret().equals(secret));
    }

    private static Map<String, String> parseForm(String body) {
        Map<String, String> form = new HashMap<>();
        for (String parameter : body.split("&")) {
            String[] parts = parameter.split("=", 2);
            if (parts.length == 2) {
                form.put(decode(parts[0]), decode(parts[1]));
            }
        }
        return form;
    }

    private static String decode(String value) {
        try {
            return URLDecoder.decode(value, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            // Not encoded: a raw scope with a percent sign.
            return value;
        }
    }

    private static void answer(HttpExchange exchange, int status, String json) throws IOException {
        byte[] body = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, body.length);
        exchange.getResponseBody().write(body);
        exchange.close();
    }
}
