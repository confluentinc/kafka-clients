# Test framework for SCRAM, TLS key stores and OAUTHBEARER

Shared by the SASL SCRAM, TLS key store and SASL OAUTHBEARER (with OIDC) tasks. Branch
`dev_auth-test-framework`, from `dev_auth-ga`; its PRs target `dev_auth-ga`. Java: Kafka 4.4.0 in
`kafka/` (the submodule, tag `4.4.0-rc4`).

## Goal

Test these three ways to log in against real brokers, in all seven client variants: Rust, Python,
Python asyncio, C, .NET, .NET async and JavaScript.

The setup is built before the login code and proven with Java's client. A login test that fails
later then points at this client, not at the setup. The client's production code does not change.

## What exists today

- The integration tests run on the Java test server (`tools/kafka-test-server`, #411): one JVM that
  runs `KafkaClusterTestKit` clusters and is driven over gRPC. Every broker has a PLAINTEXT, an SSL,
  a SASL_PLAINTEXT and a SASL_SSL listener. The SASL listeners accept only PLAIN, and a test can't
  get a client certificate.
- A scenario is written once in Rust and runs in the seven variants, which
  `design/current/multilanguage-tests.md` calls arms (it doesn't list JavaScript's yet). CI runs
  each client's suite on every commit over PLAINTEXT, SSL, and SASL_SSL with PLAIN.
- This client accepts only `sasl.mechanism=PLAIN`. It reads plain PEM and refuses JKS, PKCS12 and
  encrypted keys. A PEM client certificate works, but only JavaScript's own tests log in with one.
- Java tests these logins in three ways:
  - **Against an echo server inside the test** (`NioEchoServer`), built from Kafka's broker-side
    classes: `SaslAuthenticatorTest`, `SslTransportLayerTest`. This client has no broker side, so
    their cases run against a real broker here, as those of `client_authentication_failure_test.rs`
    already do.
  - **Against real brokers**: `SaslClientsWithInvalidCredentialsTest`, and
    `EndToEndAuthorizationTest` with one subclass for each way to log in. No test here translates
    either yet.
  - **OAuth, against a login server**: `ClientOAuthIntegrationTest` gets its tokens from the
    `mock-oauth2-server` library, `ClientAssertionKeycloakIntegrationTest` from a Keycloak
    container.

## Decisions

1. **Extend the Java test server** instead of adding a second tool. The tests of every language
   already use it. It runs in a JVM, so it can call the broker's own code to create a SCRAM user,
   and the JDK to write key stores exactly as Java writes them.
2. **Java's client proves each addition.** The test server's own tests log in with it, and check
   what the broker or the login server refuses.
3. **SCRAM is on in every cluster.** Tests share clusters, so any of them can log in with SCRAM
   without a cluster of its own. A cluster takes 65 to 90 ms longer to start.
4. **The OAuth tokens come from a small login server inside the test server.** `mock-oauth2-server`
   2.3.0, the version Kafka uses, never compares the client secret, so a wrong secret would get a
   token too. It also brings Kotlin, Netty and Logback. Keycloak needs Docker, which the integration
   tests no longer use. The login server here needs the JDK's HTTP server and `jose4j`, which Kafka
   ships.
5. **All tests share that login server, and every setting belongs to one client.** Tests run in
   parallel, so each registers a client of its own and changes only how that one is treated.
6. **The login tests run in every variant. A whole suite with one of these logins runs only on
   request.** The bindings pass the settings to the core unchanged, which the login tests show.
   Repeating whole suites for each way to log in on every commit would find little more, so a
   promotion runs them for the client, the mechanism and the TLS setting that one picks.
7. **No new PEM key or certificate is committed**, not even a made-up one, because secret scanners
   refuse them. The made-up ones in `ssl_factory.rs` are from before. JKS and PKCS12 files are
   committed. A test that needs PEM writes it from `client.p12` while it runs.

## Work, in order

Parts 1 to 3 are the setup. Part 4 comes with each login type's Rust code, and part 5 with SCRAM's.

### 1. SCRAM users

- `TestCluster` accepts SCRAM-SHA-256 and SCRAM-SHA-512 next to PLAIN, and the user that
  `CreateCluster` returns gets the same password for all three. It asks the controller directly,
  after the brokers have started: the test kit can't format a cluster with SCRAM users, and an
  authorizer may refuse a client.
- `EnsureConsistentMetadata`, a new call: waits until every broker knows what was created before it,
  with the check of Java's `ClusterInstance.ensureConsistentMetadata`. A broker refuses a SCRAM user
  it does not know yet.
- In Rust, `scram.rs` creates a user and builds the settings of a client, and `java_client.rs` logs
  in with Java's client.
- A user created with each variant's admin client logs in with Java's client. This checks how this
  client hashes a password before it can log in with SCRAM itself.

### 2. Client certificates and key stores

- `CreateClientCertificate`, a new call: one key and its certificate as JKS, as PKCS12, as PKCS12
  with the algorithms of older JDKs, and as PEM with and without a password, plus trust stores for
  the brokers. The key is the same in all of them, so if one fails, the cause is its format.
- With `untrusted`, a CA that no broker trusts signs the certificate. That CA has the name of the
  trusted one: Java's client sends only a certificate whose issuer the broker names, so with another
  name the broker would see no certificate at all.
- A cluster requires a certificate with the server property
  `listener.name.ssl.ssl.client.auth=required`, so the server needs no setting of its own for it.
- In Rust, `client_certificate.rs` gets a certificate and builds the settings for one format.
  `client_certificate_single_broker()` is the cluster that requires one.
- Every variant logs in with a PEM certificate, and is refused without one and with an untrusted
  one. Java's client covers the formats this client can't read yet.
- `rust/tests/fixtures/key_stores/` holds ten small store files for unit tests, which run without
  Java. They come from the current JDK, the JDK's older format and OpenSSL; some are empty or hold
  several entries. Its README has the commands that made them, and a Java test opens each file.

### 3. OAuth login server

- `OAuthServer`, inside the test server: a token endpoint over HTTP and HTTPS, and the public keys
  that the brokers check the tokens with. It takes the `client_credentials` grant, with a secret or
  a signed assertion, and the `jwt-bearer` grant.
- `OAuthService`, a new gRPC service: registers a client, sets how its requests are answered (the
  lifetime and audience of its tokens, a damaged signature, a delay, failures), counts them, signs
  its tokens with a new key, and signs an assertion.
- A cluster created with `oauth` accepts the tokens. The client id is the principal, `User:<id>`.
- A new signing key is published one second before it signs a token. A broker asks for an unknown
  key at most once a minute and skips a fetch right after another one, so a key used at once could
  be refused for that minute.
- Kafka fetches tokens and reads assertion files only from what two JVM properties list:
  `org.apache.kafka.sasl.oauthbearer.allowed.urls` and
  `org.apache.kafka.sasl.oauthbearer.allowed.files`. Both are empty by default, which refuses
  everything. The server sets the first for its brokers, and both for the tools it runs.
- This client needs the same two lists. The OAUTHBEARER plan decides how they are set. The tests
  need a way that works in every variant: the token URL has a new port in each run, assertion files
  are temporary, and a binding's gRPC server starts once and serves all tests of the run.
- In Rust, `oauth.rs` registers a client and builds its settings. `oauth_single_broker()` is the
  cluster. Java's client logs in with them until this client supports OAUTHBEARER.

### 4. Login tests

The tests in the tables below, each with the Rust code of its login type. Tests that expect today's
refusals change with that code. Most of them are unit tests of the configuration. One runs in every
variant: `admin_ssl_test.rs` expects JKS and PKCS12 to be refused.

### 5. A CI promotion for whole suites

- No new job runs on every commit. The login tests are in the suites and connect to their own
  listener whatever `INTEGRATION_TEST_PROTOCOL` says, as `sasl_reauthentication_test.rs` does. So
  today's jobs run them: on Linux, on macOS, and on Windows for .NET.
- A whole suite with one login runs on request, through a promotion of the CI pipeline that is
  started by hand, modelled on librdkafka's SASL promotions. It asks for:
  - the client: Rust, C, Python, .NET, JavaScript, or all of them;
  - the SASL mechanism: none, PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 or OAUTHBEARER;
  - TLS: on or off.
- Its pipeline has one job for each client. The job runs that client's variants of the scenarios
  (`make -C python test-integration` and so on, for Rust `make -C rust test-integration`), or ends
  at once when its client was not picked. The bindings' own broker tests are not part of it, because
  they don't read `TestProtocol`.
- `TestProtocol` (`rust/tests/common/test_context.rs`) brings the choice to the tests: the scenarios
  of all seven variants take their settings from it. Today it reads `INTEGRATION_TEST_PROTOCOL`,
  which knows `plaintext`, `ssl`, and `sasl_ssl` with PLAIN. That variable gets `sasl_plaintext`,
  and a second one names the mechanism, PLAIN when it is not set. A scenario about one listener
  keeps that listener, as in today's SSL run.
- Its jobs must not leave a CI result, which `job-start.sh` and `ci-result.sh` write. A promotion
  shares the artifacts of its workflow, and "Create release tag" refuses a commit when a job outside
  its own list recorded one.
- With OAUTHBEARER, `TestContext::new` creates every cluster with `oauth`, and the run registers one
  client under the name of the tests' SASL user. Clusters that make this user a super user then need
  no change.
- The promotion comes with SCRAM's Rust code. OAUTHBEARER joins its list with its own code.
- Key stores are not on the list. Once the files are read, the connection is the TLS that the SSL
  runs already test.

## Tests

The first table of each login type runs in every variant, against a real broker. The cases under
"Rust only" sit entirely in the shared core. "Java" is the test that a case follows, and "With" is
how to write it on this setup.

The SASL cases connect over SASL_PLAINTEXT. Over TLS these logins run in the authorization suite,
and in every variant on request (part 5).

### SCRAM

| Case | Java | With |
|---|---|---|
| Each SCRAM type, then send and read | `SaslAuthenticatorTest#testValidSaslScramSha256`, `#testValidSaslScramMechanisms` | `scram_client_config(ctx, mechanism, SASL_USERNAME, SASL_PASSWORD)`, on any cluster |
| The same with `sasl.username` and `sasl.password` instead of `sasl.jaas.config` | none: these two are librdkafka's settings | `scram_client_config` without its JAAS line, and the two settings |
| Wrong password; unknown user | `#testInvalidPasswordSaslScram`, `#testUnknownUserSaslScram` | `scram_client_config` with other values |
| A user with only the other SCRAM type | `#testUserCredentialsUnavailableForScramMechanism` | `create_scram_user(ctx, &admin, &user, mechanism, password)` |
| A user name with a space, `=` and `,` | `#testScramUsernameWithSpecialCharacters` | `ctx.group_id("special user= test,scram")`, as in `admin_scram_test.rs` |
| A user created after a first failed login, with the producer, the consumer and the admin client | `SaslClientsWithInvalidCredentialsTest`, 6 tests | `create_scram_user` after the failure. As in Java, the idempotent producer is then created again and the transactional one stays failed; the others go on |
| A new login every few seconds | the re-authentication in `#testValidSaslScramSha256` | `connections.max.reauth.ms`, as in `sasl_reauthentication_test.rs` |
| A delegation token: unknown, with a wrong secret, valid, renewed while the client is connected, expired | `#testTokenAuthenticationOverSaslScram`, `#testTokenReauthenticationOverSaslScram` | see below |
| A password given as text, not only ASCII | none | a user created through the text form of each binding's admin client. The test of part 1 passes bytes, so it can't see how a binding encodes text. This needs a text field in `admin_service.proto`, and its use in each binding's gRPC server |

For the delegation token, the cluster needs `delegation.token.secret.key`,
`delegation.token.expiry.time.ms` at about 8000, and `delegation.token.expiry.check.interval.ms` at
about 1000, because its default is one hour. Create the token over SASL_PLAINTEXT without
`set_max_lifetime_ms`, which no renewal can pass. Call `ensure_consistent_metadata()`, and use
`scram_client_config` with the token's id and `hmac_as_base64_string()`, adding `tokenauth="true"`
to its JAAS line. Java's client then behaves like this:

- While the token is renewed in time, the client logs in again by itself and no call fails.
- Without a renewal, a connected client first gets `IllegalSaslStateException`: near the end it logs
  in again after less than a second, which a broker refuses on the same connection. After that it
  gets `SaslAuthenticationException`, as a new client does at once.

Rust only:

- A dishonest server: a nonce that does not start with the client's, too few iterations, a wrong
  signature. Java has no test for these three checks of its client, so a scripted server plays them.
- `ScramFormatterTest` (2 tests) and `ScramMessagesTest` (8).
- `SaslScramSslEndToEndAuthorizationTest`, `DelegationTokenEndToEndAuthorizationTest` and
  `DelegationTokenEndToEndAuthorizationWithOwnerTest`
  ([below](#javas-authorization-suite)).

### TLS key stores

| Case | Java | With |
|---|---|---|
| JKS, PKCS12, and encrypted PEM as text and as a file, with a broker that requires a certificate; then send and read | `SslTransportLayerTest#testClientAuthenticationRequiredValidProvided`, `#testPemFiles` | the cluster `client_certificate_single_broker()`; `ClientCertificate::create(false)` and its `client_config(ctx, format)`. The encrypted file needs one more `KeyStoreFormat`: the chain and `encrypted_private_key_pem` in one file |
| A trust store as JKS and as PKCS12 | the same | the same settings: the trust store has the type of the key store |
| No certificate; one that the broker does not trust | `#testClientAuthenticationRequiredNotProvided`, `#testClientAuthenticationRequiredUntrustedProvided` | `ssl_client_config(ctx)`; `ClientCertificate::create(true)`. For PEM, `client_certificate_test.rs` has them |
| A wrong store password; a wrong key password | `#testInvalidKeystorePassword`, `#testInvalidTruststorePassword`. None for the key password: `#testInvalidKeyPassword` is about the server's key | another `ssl.keystore.password`, `ssl.truststore.password` or `ssl.key.password` |

Keep the `ClientCertificate` until the end of the test: dropping it deletes its files. Create topics
on this cluster with `admin_for_plaintext(..)`. In the SSL run, `admin_for(..)` has no certificate
and is refused.

Rust only, with the files in `rust/tests/fixtures/key_stores/`:

- PKCS12 from the current JDK and from OpenSSL, which use AES-256, and from an older JDK, which used
  RC2, Triple DES and SHA-1.
- A PKCS12 file configured as JKS, which Java accepts.
- A trust store without its password (`SslTransportLayerTest#testNullTruststorePassword`). Java
  reads a JKS one. It opens a PKCS12 one too but finds no certificate in it, so no connection
  succeeds and the calls time out.
- An EC and an RSA key (`#testECKeyPair`). The test server issues EC keys; `several.*` hold an RSA
  one.
- An empty store, one with several entries, and a damaged one, made by the test from a good file.
- Java's rules on which settings can be combined, with its messages.
- `DefaultSslEngineFactoryTest` (10 tests) and the client side of `SslFactoryTest`. The PEM texts in
  the first can't be copied (decision 7), so its translation makes them while it runs. The encrypted
  keys come from `client.p12` (AES-256) and `client-legacy.p12` (Triple DES, as in Java's test):
  their key entries are encrypted PKCS#8 keys already, and only have to be written as PEM. The login
  code has to read both algorithms.
- `SslEndToEndAuthorizationTest` ([below](#javas-authorization-suite)).

### OAUTHBEARER

| Case | Java | With |
|---|---|---|
| A client id and secret, then send and read | `ClientOAuthIntegrationTest#testBasicClientCredentials` | the cluster `oauth_single_broker()`; `create_oauth_client(TokenSettings::default())` and `oauth_client_config(ctx, &client)` |
| A wrong secret | none: Java's mock server accepts any | another `client.secret` |
| An id and a secret with special characters, sent raw and URL-encoded | `ClientSecretRequestFormatterTest#testFormatAuthorizationHeaderEncoding`, without a login | `sasl.oauthbearer.header.urlencode` at `false` and `true`. The login server refuses a client that encodes only one of the two |
| A token for another audience; an expired token | none with a real broker | `audience`; `lifetime_ms: -60_000`, because a broker allows 30 s of clock difference |
| Tokens of a few seconds, renewed without a failed call | `ClientAssertionKeycloakIntegrationTest#testTokenRefreshWithClientAssertion` | `lifetime_ms: 5_000`, with `sasl.login.refresh.min.period.seconds` and `sasl.login.refresh.buffer.seconds` at 0. The broker ends a session with its token, so it needs no setting |
| A signed assertion, from a file and from a private key, with each grant | `ClientOAuthIntegrationTest#testBasicJwtBearer`, `#testBasicJwtBearer2`, `#testClientAssertionProduceConsume`, `#testClientAssertionFileBasedProduceConsume`, `#testClientAssertionAdminOperations` | `SignAssertion` for the file. The key and the grant: see below |
| A token URL that is not on the allowed list | `ConfigurationUtilsTest`, without a login | another `sasl.oauthbearer.token.endpoint.url` |

- **The key.** Write `client.private_key_pem` to a file for
  `sasl.oauthbearer.assertion.private.key.file`, and set `sasl.oauthbearer.assertion.algorithm`. Of
  the claims (`sasl.oauthbearer.assertion.claim.*`), `iss` and `sub` are the client id, and `aud` is
  the token URL. The values of Java's tests are refused, because this login server checks all three.
  `SaslOAuthTest` has settings that work.
- **The grant.** This client has no setting that names a class. So `oauth_client_config` alone has
  to make it ask the token URL, where Java's client also needs `sasl.login.callback.handler.class`.
  The OAUTHBEARER plan decides what picks the `jwt-bearer` grant instead of
  `sasl.oauthbearer.jwt.retriever.class`. It has to be a name and a value, which is all that the
  gRPC contract gives a binding; librdkafka has `sasl.oauthbearer.grant.type`. The login server
  takes a good assertion with either grant, so test each one with a wrong assertion too: the answer
  is `invalid_client` for `client_credentials` and `invalid_grant` for `jwt-bearer`.
- **A second client.** Clients with the same `sasl.*` settings share one login and its token. A
  second client that has to ask for a token of its own needs another value for one of these
  settings. Otherwise it logs in with the first one's token, and the test shows nothing.

Rust only:

- The login server is down, slow or failing, then works again: `failure`, with an `http_status` of 0
  or 5xx and a number of `requests`; `delay_ms`.
- A new signing key while clients are connected: `RotateSigningKey`, then wait for the client's next
  refresh, or log in with a second client until the broker accepts it. Calls of the connected client
  can fail until then ([below](#behaviour-the-login-code-should-expect)).
- The token URL over HTTPS with a private certificate: `https_token_url`. To trust it, a client
  needs the brokers' CA, `ctx.ca_cert_pem()`. Java takes it from the options in `sasl.jaas.config`,
  not from the client's own `ssl.*` settings: `ssl.truststore.type="PEM"` and
  `ssl.truststore.certificates`, its line breaks written as `\n`.
- A damaged token: `damaged_signature: true`, as in
  `ClientOAuthIntegrationTest#testAuthenticationErrorOnTamperedJwt`.
- From `SaslAuthenticatorTest`: a login that gives no token
  (`#testValidSaslOauthBearerMechanismWithoutServerTokens`), and the broker's answer as the text of
  the error (`#testInsufficientScopeSaslOauthBearerMechanism`; here it is
  `{"status":"invalid_token"}`). Java's tests use its default login, which makes an unsigned token
  itself. The OAUTHBEARER plan says whether this client has that login.
- The rest of `ClientOAuthIntegrationTest` (11 tests, 3 of them disabled in Java), without
  `#testUnsupportedJwtRetriever`, which names a class; and `ClientAssertionKeycloakIntegrationTest`
  (26). The login server takes Keycloak's place: it registers clients with an RS256 or ES256 key,
  and refuses an assertion that is expired, for another audience or signed with another key. Three
  of the 26 use an encrypted key. No crate here has a function to encrypt one, so
  `CreateOAuthClient` gets a field for it, as `CreateClientCertificate` has.
- The client-side unit tests of `org.apache.kafka.common.security.oauthbearer`.
- `SaslOAuthBearerSslEndToEndAuthorizationTest` ([below](#javas-authorization-suite)).

The Rust helpers for `SetTokenSettings`, `DescribeOAuthClient`, `RotateSigningKey` and
`SignAssertion`, and the id, the secret and the assertion algorithm of `create_oauth_client`, come
with the first test that uses them, because the lint refuses unused code.

### Java's authorization suite

`EndToEndAuthorizationTest` has 12 tests that send and read with and without the ACLs they need.
Java runs them once for each way to log in: through the subclasses named above, and for PLAIN
through `SaslPlainSslEndToEndAuthorizationTest`. No test here translates any of them. Three more
subclasses are left out: `PlaintextEndToEndAuthorizationTest` has no login,
`SaslGssapiSslEndToEndAuthorizationTest` needs Kerberos, and `GroupEndToEndAuthorizationTest` tests
a principal type of the broker.

Translate the 12 once, for Rust only, as test bodies that take the settings of a login and its
principal. PLAIN and SCRAM come first, and each later login type adds its own:

- The cluster has Java's settings: three brokers, three replicas, `min.insync.replicas=3`,
  `StandardAuthorizer`, and one super user, here `User:ANONYMOUS`. With
  `connections.max.reauth.ms=1500`, also Java's, every SASL client logs in again while it works.
  `authorizer_single_broker()` doesn't fit, because the tests' SASL user is a super user there too,
  and a super user is never refused. A TLS login also needs
  `listener.name.ssl.ssl.client.auth=required`, an OAUTHBEARER one `oauth`, and a delegation token
  `delegation.token.secret.key`.
- An admin client over PLAINTEXT is `User:ANONYMOUS`. It creates the topics, the users and the ACLs.
  Where Java calls `waitAndVerifyAcls` after a change of ACLs, call `ensure_consistent_metadata()`.
- The SASL clients under test use SASL_SSL, as in Java. `scram_client_config` and
  `oauth_client_config` give SASL_PLAINTEXT, so the test changes the listener and adds the CA.
- The principal under test is `User:<user>`, `User:CN=<common name>`, `User:<client id>`, or the
  owner of the delegation token. Java's TLS test has special characters in the common name.
  `CreateClientCertificate` takes them as they are, and the principal has them escaped. The Rust
  helper needs the common name as a parameter.
- Java runs `testNoDescribeProduceOrConsumeWithoutTopicDescribeAcl` only with the classic group
  protocol, which this client doesn't have. With `group.protocol=consumer`, Java's client passes it
  once the test allows one more error: after the consumer switches to the second topic, its first
  read still throws the `TopicAuthorizationException` of the first.
- One test is only for PLAIN, SCRAM and OAUTHBEARER: `testTwoConsumersWithDifferentSaslCredentials`,
  from `SaslEndToEndAuthorizationTest`. It needs a second user. For PLAIN, a cluster lists its own
  users in the server property `listener.name.sasl_ssl.plain.sasl.jaas.config`.
- The other tests of the subclasses come along: `testCreateUserWithDelegationToken`,
  `testCreateTokenForOtherUserFails`, `testDescribeTokenForOtherUserFails` and
  `testDescribeTokenForOtherUserPasses`. In the first, Java's token belongs to the super user.
  `User:ANONYMOUS` can't get a token, so `super.users` also names a SCRAM user for it.
- Leave out the principal builders and callback handlers that Java's PLAIN and SSL subclasses add.
  The broker's say nothing about this client, and this client has no setting for one of its own.
  Leave out `confirmReauthenticationMetrics` and `testAuthentications` too: they read the broker's
  metrics.

## Behaviour the login code should expect

- With TLS 1.3 a client learns that its certificate is refused only after its own handshake: an
  alert arrives instead of its first response. For a missing certificate, a broker on a JDK before
  21.0.9 sends `bad_certificate`, and a newer one `certificate_required`
  ([JDK-8311644](https://bugs.openjdk.org/browse/JDK-8311644)).
- Java opens JKS and PKCS12 files as each other. That a file opens says nothing about its format.
- Java's client is not created when a store can't be opened, a store or key password is wrong, the
  token URL is not allowed, or the login server gives no token. What the broker refuses (a password,
  a certificate, a token) fails the first call instead.
- A broker may refuse the first token signed with a new key, and accepts a later one. Java's client
  logs in again by itself, but until then the application sees `SaslAuthenticationException`: the
  consumer's `poll()` and admin calls throw it, and a record that is being sent can fail with it.
  The consumer misses no record. A transactional producer can be unusable afterwards, and then has
  to be created again.
- When a connection closes without an answer, Java's client sends the token request once more: the
  JDK's HTTP library does it by itself. A test that counts Java's requests has to allow for it.

## Run before review

- `make -C rust test-kafka-test-server`: the test server's own tests, with Java's client.
- `make -C rust test-all-features`, `test-all-features-ssl` and `test-all-features-sasl-ssl`: the
  Rust suite over each protocol.
- The other variants, each also with `-ssl` and `-sasl-ssl`: `make -C c test-integration`,
  `make -C python test-integration`, `make -C dotnet test-integration` and
  `make test-integration-javascript`.
- From `rust/`: `cargo xtask format-check`, `cargo xtask lint` and `cargo xtask check-generated`;
  and `make -C rust doc-check`.

## Not in this plan

- The login code. Each login type has a plan of its own.
- GSSAPI, which needs a Kerberos server.
- Long runs and faults in the middle of a run: those are chaos tests (`rust/tests/chaos`). Their
  brokers are processes of their own that accept only PLAIN. They can use the login server, which
  can delay, fail and change its key, once they get the settings and the allowed URLs of a cluster
  with `oauth`.
- The rest of `SslTransportLayerTest` and Java's TLS selector tests. They test the connection, the
  broker's side or a custom TLS engine. `#testDsaKeyPair` needs DSA keys, which rustls does not
  support.
- Tests of the broker side, such as `ScramSaslServerTest`, `ScramCredentialUtilsTest`,
  `OAuthBearerSaslServerTest` and `BrokerJwtValidatorTest`.

## Done when

- Java's client logs in with both SCRAM types, with every key store format and with the login
  server's tokens, and is refused with a wrong password, certificate, secret or token.
- Every case in the tables passes in every variant, and the "Rust only" cases pass in Rust.
- The promotion passes for every client with SCRAM and with OAUTHBEARER, with TLS on and off.
