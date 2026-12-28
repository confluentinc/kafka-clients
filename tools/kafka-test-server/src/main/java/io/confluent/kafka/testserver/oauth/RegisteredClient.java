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

import java.util.UUID;
import java.util.concurrent.TimeUnit;

import io.confluent.kafka.testserver.proto.OAuthClientDescription;
import io.confluent.kafka.testserver.proto.TokenFailure;
import io.confluent.kafka.testserver.proto.TokenSettings;
import org.jose4j.jwa.AlgorithmConstraints.ConstraintType;
import org.jose4j.jwk.EcJwkGenerator;
import org.jose4j.jwk.PublicJsonWebKey;
import org.jose4j.jwk.RsaJwkGenerator;
import org.jose4j.jws.AlgorithmIdentifiers;
import org.jose4j.jws.JsonWebSignature;
import org.jose4j.jwt.JwtClaims;
import org.jose4j.jwt.NumericDate;
import org.jose4j.jwt.consumer.InvalidJwtException;
import org.jose4j.jwt.consumer.JwtConsumerBuilder;
import org.jose4j.keys.EllipticCurves;
import org.jose4j.lang.JoseException;

/** A client of the {@link OAuthServer}: its credentials, its settings and what it has done. */
public final class RegisteredClient {

    private static final long DEFAULT_LIFETIME_MS = TimeUnit.HOURS.toMillis(1);

    private final String id;
    private final String secret;
    private final PublicJsonWebKey assertionKey;
    private volatile PublicJsonWebKey signingKey;
    private TokenSettings settings;
    private int requests;
    private int issued;

    RegisteredClient(String id, String secret, PublicJsonWebKey assertionKey, PublicJsonWebKey signingKey,
            TokenSettings settings) {
        this.id = id;
        this.secret = secret;
        this.assertionKey = assertionKey;
        this.signingKey = signingKey;
        this.settings = settings;
    }

    static PublicJsonWebKey generateKey(String algorithm) throws JoseException {
        PublicJsonWebKey key = switch (algorithm) {
            case AlgorithmIdentifiers.RSA_USING_SHA256 -> RsaJwkGenerator.generateJwk(2048);
            case AlgorithmIdentifiers.ECDSA_USING_P256_CURVE_AND_SHA256 ->
                    EcJwkGenerator.generateJwk(EllipticCurves.P256);
            default -> throw new IllegalArgumentException("Unknown algorithm '" + algorithm + "'");
        };
        key.setAlgorithm(algorithm);
        key.setKeyId(UUID.randomUUID().toString());
        return key;
    }

    public String id() {
        return id;
    }

    public String secret() {
        return secret;
    }

    /** The key pair for signed assertions, or {@code null}. */
    public PublicJsonWebKey assertionKey() {
        return assertionKey;
    }

    /** What the client has done so far. Both counts are from the same moment. */
    public synchronized OAuthClientDescription describe() {
        return OAuthClientDescription.newBuilder().setTokenRequests(requests).setTokensIssued(issued).build();
    }

    /** Replaces the settings, from the next request on. */
    public synchronized void setSettings(TokenSettings settings) {
        this.settings = settings;
    }

    void setSigningKey(PublicJsonWebKey signingKey) {
        this.signingKey = signingKey;
    }

    /** Counts a token request, and returns the settings it is treated with. */
    synchronized TokenSettings nextRequest() {
        requests++;
        TokenSettings current = settings;
        TokenFailure failure = current.getFailure();
        if (failure.getRequests() == 1) {
            settings = current.toBuilder().clearFailure().build();
        } else if (failure.getRequests() > 1) {
            settings = current.toBuilder()
                    .setFailure(failure.toBuilder().setRequests(failure.getRequests() - 1)).build();
        }
        return current;
    }

    String issueToken(TokenSettings settings, String issuer, String scope) throws JoseException {
        String audience = settings.getAudience().isEmpty() ? OAuthServer.AUDIENCE : settings.getAudience();
        JwtClaims claims = claims(issuer, audience, settings.getLifetimeMs());
        if (scope != null) {
            claims.setClaim("scope", scope);
        }
        String token = sign(claims, signingKey);
        if (settings.getDamagedSignature()) {
            int signature = token.lastIndexOf('.') + 1;
            char other = token.charAt(signature) == 'A' ? 'B' : 'A';
            token = token.substring(0, signature) + other + token.substring(signature + 1);
        }
        synchronized (this) {
            issued++;
        }
        return token;
    }

    /**
     * Signs an assertion with the client's own key.
     *
     * @param audience its audience
     * @param lifetimeMs when it expires, as in the token settings
     * @return the assertion
     * @throws JoseException if it cannot be signed
     */
    public String signAssertion(String audience, long lifetimeMs) throws JoseException {
        return sign(claims(id, audience, lifetimeMs), assertionKey);
    }

    /** Whether an assertion that names this client as its issuer is from it. */
    boolean acceptsAssertion(String assertion, String... audiences) {
        if (assertionKey == null) {
            return false;
        }
        try {
            new JwtConsumerBuilder()
                    .setJwsAlgorithmConstraints(ConstraintType.PERMIT, assertionKey.getAlgorithm())
                    .setVerificationKey(assertionKey.getPublicKey())
                    .setExpectedSubject(id)
                    .setExpectedAudience(audiences)
                    .setRequireExpirationTime()
                    .build().process(assertion);
            return true;
        } catch (InvalidJwtException e) {
            return false;
        }
    }

    static long lifetimeMs(long configured) {
        return configured == 0 ? DEFAULT_LIFETIME_MS : configured;
    }

    private JwtClaims claims(String issuer, String audience, long lifetimeMs) {
        long now = System.currentTimeMillis();
        JwtClaims claims = new JwtClaims();
        claims.setIssuer(issuer);
        claims.setSubject(id);
        claims.setAudience(audience);
        claims.setIssuedAt(NumericDate.fromMilliseconds(now));
        claims.setExpirationTime(NumericDate.fromMilliseconds(now + lifetimeMs(lifetimeMs)));
        return claims;
    }

    private static String sign(JwtClaims claims, PublicJsonWebKey key) throws JoseException {
        JsonWebSignature signature = new JsonWebSignature();
        signature.setPayload(claims.toJson());
        signature.setAlgorithmHeaderValue(key.getAlgorithm());
        signature.setKeyIdHeaderValue(key.getKeyId());
        signature.setKey(key.getPrivateKey());
        return signature.getCompactSerialization();
    }
}
