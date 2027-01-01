# R2: Login framework in the Rust core

Shared by SASL SCRAM (R5), SASL OAUTHBEARER (R7) and SASL GSSAPI (R14). Branch `dev_auth-login`,
from `dev_auth-ga`; its PR (#417) targets `dev_auth-ga`. Java: Kafka 4.4.0 in `kafka/` (the
submodule, tag `4.4.0-rc4`).

## Goal

Replace the core's PLAIN shortcut with Java's login framework, so that a mechanism plugs in a
login module, a login and a SASL client instead of changing the authenticator. PLAIN is the first
mechanism on it, and a correctly configured PLAIN client works as it does today. No new mechanism
and no public API in this task.

## What exists today

- `SaslConfigs` keeps `sasl.mechanism` and `sasl.jaas.config` and scans the JAAS string for
  `username` and `password` (`parse_jaas_option`). There is no JAAS parser and no login module. Any
  module name, a missing `;` or a missing control flag is accepted, and other options are
  ignored. It also has Rust-only `username` / `password` fields, which only tests set.
- `ChannelBuilders::client_channel_builder` builds the `SslFactory` first, then
  `SaslChannelBuilder::new`. `new` checks the mechanism is PLAIN and resolves the username and
  password, failing the constructor if either is missing ("SASL PLAIN authentication requires a
  username / password"). `close()` does nothing, although `Selector::close` calls it
  (`selector.rs:1383`).
- The three client constructors map every channel-builder error to
  `ConfigError("Failed to create channel builder: …")` inside Java's "Failed to construct kafka
  producer" / "… consumer" / "Failed to create new KafkaAdminClient". The CHANGELOG documents
  that cause for the TLS errors. The comment beside the mapping says Java's JAAS errors can't be
  reached there. After R2 they can.
- `SaslClientAuthenticator` builds the PLAIN token itself and goes from `Intermediate` straight
  to `Complete`. `ClientComplete` is never reached.
- `KafkaChannel` keeps one authenticator for its life and resets it on re-authentication. Java
  builds a new one through `authenticatorCreator`.
- Java to translate: about 1,300 lines of classes (below), plus changes to `SaslChannelBuilder`,
  `SaslClientAuthenticator` and `KafkaChannel`. Tests: JaasContextTest 411 lines,
  LoginManagerTest 211, SaslChannelBuilderTest 241.

## Decisions

The code follows each of the five decisions below.

Decisions 1 and 2 are about JVM system properties, which a Rust program can't set. Whatever
replaces one keeps Java's default, so it denies where Java denies. If the implementation meets
another system property, ask rather than add a config key, an environment variable
or a global setter.

1. **Static JAAS file** (system property `java.security.auth.login.config`). No replacement. Without
   `sasl.jaas.config` the constructor fails as Java does when the property
   is unset: "Could not find a 'KafkaClient' entry in the JAAS configuration. System property
   'java.security.auth.login.config' is not set". That's Java's text, although it names a JVM
   property a Rust user can't set. R14 revisits this if Kerberos users need a file. The
   alternative is a config key or an environment variable naming a file, which is new public
   surface in five languages.
2. **Login-module allow-list** (system properties `org.apache.kafka.allowed.login.modules` and the
   deprecated `...disallowed...`). No replacement. Translate the check as Java runs it
   with neither property set: `JndiLoginModule` and `LdapLoginModule` are refused with Java's
   message, which also suggests a `-D` JVM flag. Only the modules the crate implements can load
   anyway: `PlainLoginModule` now, `ScramLoginModule` in R5, `OAuthBearerLoginModule` in R7 and
   `Krb5LoginModule` in R14. A module is named by Java's class name, exactly
   (`org.apache.kafka.common.security.plain.PlainLoginModule`): `sasl.jaas.config` is kept for
   compatibility with Java's clients. Any other name fails with the JDK's
   "No LoginModule found for <name>" (checked on the local JDK 17). An allow-list key has nothing to
   allow until users can
   supply their own login modules. The OAuth URL and file allow-list stays with R7.
3. **Shared login** (Java's behaviour). As Java's `LoginManager`: one
   process-wide, ref-counted cache keyed by the `sasl.jaas.config` value, the login and
   callback-handler kinds, and every `sasl.*` value, released when the client closes. Note for R7: a
   shared login
   outlives the client that created it, so OAuth's refresh task must not run on one client's task
   or runtime.
4. **When the login runs** (Java's behaviour for R2). Inside the client constructor, as Java does.
   `Login::login` stays synchronous because PLAIN's login (and SCRAM's) only copies options into
   the subject. The trait is crate-private, so R7 can change it without a contract change when
   it decides OAuth's first token fetch. Whether a login runs in the constructor or lazily comes
   back with R7: blocking in a sync constructor matters for OAuth's first token fetch, not for PLAIN
   or SCRAM.
5. **Missing PLAIN username or password** (Java's behaviour, rather than the earlier constructor
   error). Java constructs the client, then every
   connection fails while building its channel:
   - the authenticator's "Failed to configure SaslClientAuthenticator", caused by "Failed to
     create SaslClient with mechanism PLAIN";
   - the selector's "Channel could not be created for socket …";
   - a WARN "Error connecting to node", then a reconnect.

   Sends time out. Today's constructor error isn't recorded as a contract change. Following Java
   changes `test_missing_credentials_error` and one JS secret-leak test
   (`javascript/test/unit/producer/kafka_producer.test.js:4289`). Keeping the early error needs
   contract entries on the three constructors and their C exports.

Recording: decisions 1 and 2 also get a comment where they take effect in `JaasContext` (the
missing static file and the allow-list check), so a later task finds them in the code. Decisions
3 to 5 are Java's behaviour, which the translated code shows.

## Design points for review

- **The current subject.** Java's `SaslClientCallbackHandler` reads the subject from the calling
  context (`SecurityManagerCompatibility.get().current()`), which `callAs(subject, …)` sets
  around `Sasl.createSaslClient` and `evaluateChallenge`. Rust has no ambient subject. Proposed:
  the crate-private handler takes the subject as a parameter. That works while the client
  callback handler is always Kafka's own, which holds if R10's public hooks are only OAuth's
  login callbacks (the open hooks-scope question). If
  R10 also lets users replace the client callback handler (Java's
  `sasl.client.callback.handler.class`), their `handle(callbacks)` takes no subject, so R10 adds
  a scoped thread-local set around those synchronous calls, with no `.await` inside it, since a
  task can resume on another thread.
- **Nothing blocks the network loop.** The authenticator runs inside it (the selector's poll
  awaits `KafkaChannel::prepare`), so PLAIN's client and the callback handler never block or
  await. R14's GSSAPI step over libsasl2 can wait on the KDC, as Java's does on its network
  thread; R14 decides whether it runs on a detached thread. The SASL client trait is `Send` and
  crate-private, so a C library's client fits and R14 can change the trait.
- **The new errors keep Java's classes; the TLS errors don't change.** `client_channel_builder`
  returns `io::Result`, which can't carry a class, so it returns `Result<_, Error>`. The
  mapping at the three call sites (`kafka_producer.rs:1064`, `async_kafka_consumer.rs:3730`,
  `kafka_admin_client.rs:504`) is kept for the TLS errors:
  - the TLS errors keep `ConfigError("Failed to create channel builder: …")`, which the CHANGELOG
    documents (0.3.0) and the JS tests assert;
  - a JAAS error is Java's `IllegalArgumentException`, raised before the builder exists as in
    `ChannelBuilders.create`;
  - an unknown module is the `KafkaException` that `configure` wraps around the `LoginException`;
  - each is the cause of "Failed to create new NetworkClient", the `KafkaException` that
    `ClientUtils.createNetworkClient` throws from its `catch`, which is the cause of the existing
    "Failed to construct …" wrapper. That level is new for the TLS errors too: earlier releases
    had them as the wrapper's direct cause, and the changelogs say so.

  The comment at those sites, which says Java's JAAS errors can't be reached, is updated.

  Inside the authenticator, the SASL client's errors keep Java's split. A `SaslException` is an
  I/O error, so the channel closes and reconnects. A `SaslAuthenticationException` is an
  authentication failure (`authentication_io_error`).
- **`LoginException` has no Rust error.** `configure` wraps it as `new KafkaException(e)`, which
  the crate translates as `Error::kafka_source(source)`, and the source must be an `Error`.
  Recommend: in R2, where only an unknown module name throws it, `configure` returns
  `Error::kafka_message` with the JDK's text, "No LoginModule found for <name>", and no source.
  Java's message starts with the class name, which can't appear in Rust code (CLAUDE.md §2). A
  typed `LocalLoginError` comes with R7, whose token-fetch failure is the first normal path that
  throws it. It needs a new FFI id (the next at the most-negative end of `kafka_common_Error_e`,
  as its comment requires) and regenerated C predicates and binding error classes, which would
  otherwise land in R2.
- **Java's order in the channel builder.** `JaasContext` loads in `client_channel_builder`. Then
  `configure` creates the callback handler, acquires the login and only then builds the
  `SslFactory`. Today Rust builds the `SslFactory` first. With Java's order:
  - a TLS error releases the login (SaslChannelBuilderTest's release-on-failure test);
  - a bad JAAS string is reported before a bad TLS setting.

  `SaslChannelBuilder` gets Java's `new` / `configure` split.
- **The cache key.** Java compares `Class` objects and a map of `sasl.*` values. Rust uses a
  crate-private enum for the login and handler kinds, plus a test kind for LoginManagerTest, and
  a hashable snapshot of the parsed `sasl.*` values (an `f64` by its bits, a `Password` by its
  value).
- **Close and drop.** The builder's `close` releases its logins and is idempotent. A `Drop` that
  calls it means a client dropped without `close` doesn't keep a login, which will matter for
  R7's refresh task.
- **Re-authentication.** The new authenticator reads the previous one's original
  `ApiVersionsResponse`, as Java's `reauthenticate` does. `Box<dyn Authenticator>` can't be
  downcast today, so the trait gets a crate-private accessor for it.
- **A poll pass without a token.** Java's selector calls `authenticate` only for a selected key,
  so its `INTERMEDIATE` case normally runs once the server's token has arrived. This selector
  calls `prepare` on every poll pass. So in `Intermediate` a pass that read no whole token
  returns and tries again, and the login completes only in the pass that read the server's
  token. Java's lines alone would complete a PLAIN login without the SASL_AUTHENTICATE header
  (brokers before 1.0) on the next pass, because PLAIN's client is complete once its token is
  sent. The server's empty token would then be read as a Kafka response that no request waits
  for.

## Work, in order

### 1. Read the login setting

- `JaasConfig` (`common/security/jaas_config.rs`) parses any number of entries
  (JaasContextTest's `testMultipleLoginModules`). Only `JaasContext` limits a client to one. It
  uses Java's messages and a small stand-in for the `java.io.StreamTokenizer` settings Java uses,
  written from its documentation:
  - `//` and `/* */` comments, and a lone `/` starting a line comment, so an unquoted
    `keyTab=/etc/x.keytab` is "Value not specified";
  - `-`, `_` and `$` as word characters, except that a `-` not followed by a digit is a single
    character;
  - quoted strings with escapes (the decoding moves here from `sasl_configs.rs`);
  - numbers parsed, so an unquoted `key=123` is "Value not specified".

  The local JDK 17 (Homebrew `openjdk@17`) gives the expected tokens for a golden table of edge
  cases. A probe confirmed the comment, `-` and number cases above.
- `JaasContext`, client side only: `loadClientContext`, `load`, `throwIfLoginModuleIsNotAllowed`,
  `defaultContext` (no static configuration, so always the "Could not find" error) and
  `configEntryOption`. Also `JaasUtils`' constants. `loadServerContext` is broker-only.
- An empty `sasl.jaas.config` follows Java: it is set, and fails with "Login module not specified
  in JAAS config". Today the core treats it as unset, so `test_sasl_jaas_config_empty_is_none`
  changes.
- Secrets: in a malformed `sasl.jaas.config`, the token Java quotes in "Value not specified for
  key '…'" and "Invalid login module control flag '…'" can be part of a password. For a quoted
  password value of `ab`, a line break, then `cd`, Java says "Value not specified for key 'cd' in
  JAAS config". Both messages print `[hidden]`, the text of Java's `Password.toString()`, in its
  place. A quoted first token is the login module's name whatever it holds, so "No LoginModule
  found for …" prints `[hidden]` too for a name that is not written as a class name (letters,
  digits, `.`, `_`, `$`); a name written as one, known or not, is printed as in Java.
  That needs a `WARNING` and a proposed entry in `doc-contract-changes.md` for each of
  `crate::producer::KafkaProducer::new`, `crate::consumer::KafkaConsumer::new`,
  `crate::admin::AdminClient::create`, `kafka_producer_KafkaProducer_new`,
  `kafka_consumer_KafkaConsumer_new` and `kafka_admin_AdminClient_create`. They are accepted in the
  review.
  Bindings pass the core's message through unchanged.
- The "only PLAIN" check: under a SASL `security.protocol`, the config constructors refuse a
  `sasl.mechanism` other than `PLAIN`, where Java accepts any name and fails at authentication.
  Java implements every mechanism; this client has only PLAIN so far, and without the check a
  SCRAM configuration that works in Java would build a client that never connects. That contract
  change is on master, with six entries accepted on 26 Oct (the three config constructors and
  their C exports), and this task leaves the entries and their `WARNING` lines as they are. The
  errors of `sasl.username`, `sasl.password` and `sasl.mechanisms` are for keys Java doesn't
  have; they are documented under `# Errors` and add no entry. The check is temporary: R5, R7 and
  R14 each add their mechanism to it, and the task that
  adds the last one removes it with its six entries and `WARNING` lines, so that an unknown
  mechanism name fails as in Java. The six `[hidden]` entries above stay.
- Remove `parse_jaas_option`, `resolve_username`, `resolve_password` and the `username` /
  `password` fields. The tests that set the fields (`channel_builders.rs`,
  `sasl_channel_builder.rs`) set `sasl.jaas.config` instead.

### 2. Login and login manager

- Translate, all crate-private:
  - `Login` and `AuthenticateCallbackHandler` (traits);
  - `AbstractLogin` with `DefaultLoginCallbackHandler`, and `DefaultLogin`, keeping the INFO
    "Successfully logged in.";
  - `LoginManager` (`acquire_login_manager`, `release`, the cache of decision 3);
  - `SaslClientCallbackHandler`;
  - `SaslExtensions`, `SaslExtensionsCallback`, `ScramExtensionsCallback`, and `is_scram` on
    the crate-private `scram::internals::ScramMechanism`, which the handler uses (the public
    admin `ScramMechanism` has no `isScram` in Java);
  - `PlainLoginModule`.

  `Login`, `AuthenticateCallbackHandler`, `SaslExtensions`, `SaslExtensionsCallback`,
  `ScramExtensionsCallback` and `PlainLoginModule` are `@InterfaceAudience.Public`. They stay
  crate-private until R10, which adds their public shape, C exports and binding surfaces. The
  rest stay crate-private for good (CLAUDE.md §2): `JaasContext`, `JaasConfig` and `JaasUtils`
  aren't Public, the `authenticator` package is marked "not a supported Kafka API", and
  `ScramMechanism` is in `internals`.
- Secrets: `PlainLoginModule` puts the password into the subject's private credentials as a
  `Password`, never a `String`, and the Password callback carries a `Password`. A type that holds
  a secret outside a `Password` writes its own `Debug` that hides it. No secret sits in an
  `Option<String>` or goes into a `format!` that reaches a log or an error.
- `SaslConfigs` also keeps the parsed `sasl.*` values (Java's `configs` map), which the cache
  key uses and the logins read.
- Class keys: `sasl.login.class`, `sasl.login.callback.handler.class` and
  `sasl.client.callback.handler.class` aren't Rust keys, so `configuredClassOrDefault` always
  takes the default, and its multi-module `ConfigException` can't happen. A configuration that
  sets one runs without it and lists it as unused, as today.
  `SecurityUtils.addConfiguredSecurityProviders` is skipped, because `security.providers` names
  classes and the FIPS task decides it.
- Items that only a later row uses are translated and unit-tested now, with
  `#[cfg_attr(not(test), expect(dead_code))]` until that row:
  - `config_entry_option` and `JaasUtils::SERVICE_NAME` (Kerberos, R14);
  - the two extension callbacks (R5, R7);
  - `JaasContext`'s `Server` type.

### 3. Back-and-forth exchange

- `SaslClientAuthenticator` takes the configs, the callback handler, the subject, the service
  name and the host, as Java's constructor does. It creates its SASL client through the stand-in
  factory, passing it the callback handler and the subject, and runs `Intermediate` and
  `ClientComplete` as Java does, except on a poll pass without a token (Design points):
  - `is_complete`, `has_initial_response` and `evaluate_challenge`;
  - `send_sasl_client_token` returning whether it sent a token;
  - the null-token `IllegalSaslStateException`;
  - `close` disposing the client.

  Its username and password fields and the PLAIN code in `create_sasl_token` go. GSSAPI's
  client principal and the Kerberos error hints come with R14.
- A PLAIN SASL client written from RFC 4616. The SASL clients are translated from Java rather than
  taken from a library, but Kafka has no PLAIN client to translate: Java uses
  the JDK's `PlainClient`. It has an initial response: an empty authzid, then the authcid and
  password from the Name and Password callbacks, UTF-8. It is complete after that one token. If
  either is missing it fails to create, which gives decision 5. The token holds the password in
  plaintext, so it is never logged or put in an error.
- `SaslChannelBuilder::configure` follows Java's order (Design points). It picks the default
  login and handler for the mechanism; only PLAIN's arm exists until R7 and R14. `close`
  releases the logins.

### 4. Fresh login on re-authentication

- `KafkaChannel` holds an authenticator creator and builds a new authenticator on
  re-authentication, as Java's `swapAuthenticatorsAndBeginReauthentication` does.
  `ReauthenticationContext` carries the previous authenticator, which the new one reads and
  closes. The authenticator's self-reset in `reauthenticate` goes, and the docs that describe it
  are updated.
- The new authenticator reads the shared subject, so a login that refreshes credentials (OAuth in
  R7, Kerberos in R14) is used on the next re-authentication.

## JDK stand-ins (DoD #7)

Kafka's code calls JAAS, `javax.security.auth.callback` and `javax.security.sasl`. Neither std
nor the crate's dependencies cover them, and R2 adds no dependency. CLAUDE.md §1 says to ask
before implementing JDK code, and this table lists what was approved.
Each stand-in is crate-private, covers only what Kafka's code calls and has a comment saying why
it exists. None is translated
from OpenJDK: they are written from the JDK's documentation, and the PLAIN client from RFC 4616.
The Kafka classes around them keep Java's structure and names, so a reviewer can follow the
Java. Proposed home: one crate-private module, `common::security::jdk`.

| Stand-in | For | Smallest shape |
|---|---|---|
| `Subject` | `javax.security.auth.Subject` | principals plus typed public and private credential sets, shared behind a lock (a login refresh writes, authenticators read); `Debug` prints counts only |
| current subject | `Subject.current()`, `callAs` | the subject passed to the handler as a parameter (Design points) |
| `AppConfigurationEntry`, `LoginModuleControlFlag` | JAAS entries | name, flag, options; `JaasConfig` is the only `Configuration` (decision 1) |
| `LoginModule` + a fixed registry by name (Java's class name) | `javax.security.auth.spi.LoginModule`, reflection | `initialize`, `login`, `commit`, `abort`, `logout`; an unknown name fails with "No LoginModule found for <name>" |
| `LoginContext` | `javax.security.auth.login.LoginContext` | one entry (a client context has exactly one), with initialize, login and commit, or abort |
| `Callback` (Name, Password, Realm, Authorize, plus Kafka's two extension callbacks) | `javax.security.auth.callback` | a crate-private enum; R10 decides the public shape |
| `SaslClient` + a factory by mechanism | `javax.security.sasl` | `has_initial_response`, `evaluate_challenge`, `is_complete`, `dispose`, and `Send`; PLAIN now, then clients translated from Java's `ScramSaslClient` (R5) and `OAuthBearerSaslClient` (R7), and R14's over libsasl2 and SSPI |

## Tests

- **Translate:**
  - JaasContextTest: 16 of its 19 tests. Only their client halves, because the static halves
    load a static SERVER context. The allow-list tests keep only their default-list asserts,
    because decision 2 leaves no property to set.
  - LoginManagerTest: `testClientLoginManager` and `testLoginManagerWithDifferentConfigs`
    (their dynamic halves) and `testShouldReThrowExceptionOnErrorLoginAttempt`, with test
    login and handler kinds that record their `close` calls.
  - SaslChannelBuilderTest: the two close tests, the release-on-failure test, and
    `testClientChannelBuilderWithBrokerConfigs` for PLAIN over SASL_PLAINTEXT and SASL_SSL
    (broker keys set as unknown properties).
  - KafkaConsumerTest: `testConstructorFailsOnNetworkClientConstructorFailure`, whose unknown
    login module pins the constructor's cause chain. Its last two links are one here, because
    `LoginException` has no Rust error yet.
- **Skip, with the reason in the file:**
  - the 3 `testLoadForServer*` tests and `testServerLoginManager`, which are broker-only;
  - `testNativeGssapiCredentials`, which is broker-side GSSAPI;
  - the GSSAPI, OAUTHBEARER and SCRAM builders in `testClientChannelBuilderWithBrokerConfigs`,
    which their rows add.
- **Parallel tests share one cache.** Java's LoginManagerTest runs one test at a time and calls
  `closeAll()` in tearDown. `cargo test` runs tests in parallel in one process, and the client
  tests in the same binary acquire logins too. So each login-manager test uses its own JAAS
  string (a unique username), and no test empties the cache.
- **New unit tests:**
  - the PLAIN client against RFC 4616's token;
  - a challenge-response run through `ClientComplete` with a test SASL client;
  - a poll pass before the server's answer leaves the login incomplete, with and without the
    SASL_AUTHENTICATE header;
  - re-authentication builds a new authenticator that reads the shared subject;
  - the subject, the callbacks, the SASL client, the login manager and the JAAS errors never
    print a secret, in `Debug`, `Display` or an error message.
- **On every client variant:** beside the wrong-password scenarios in
  `client_authentication_failure_test.rs`, one where a malformed `sasl.jaas.config` fails each
  client's constructor with Java's message under Java's cause chain, and the password in it
  doesn't appear in the error.
- Test credentials are made up, and no assertion prints one.
- **Run before review:**
  - `make verify` (unit tests and lints, every language);
  - `make -C rust test-integration` (Docker), which covers `ssl_sasl_test.rs`,
    `sasl_plain_plaintext_consumer`, `sasl_ssl_consumer`, `client_authentication_failure` and
    `sasl_reauthentication`;
  - JS's `javascript/test/integration/sasl.test.js` and `admin_sasl.test.js`;
  - the 7 client variants: a short `cargo xtask chaos --security-protocol sasl_ssl` run with a
    producer and a consumer workload on each backend (`rust`, `python`, `python-async`, `c`,
    `dotnet`, `dotnet-async`, `javascript`).

## User-visible changes (for the PR description and the release changelog)

The first three are marked `**Breaking:**` in the Rust changelog.

- `sasl.jaas.config` is parsed as Java parses it. A string Java rejects now fails the
  constructor with Java's message: no `;`, no control flag, a short module name such as
  `PlainLoginModule`, an unquoted value starting with `/` or `-`, an unquoted number, or an empty
  value. Every JAAS string in this repo that reaches a client is valid. The soak tests' fake
  module names only feed the soak clients' own config checks.
- The PLAIN login module is named by Java's class name,
  `org.apache.kafka.common.security.plain.PlainLoginModule`, so a line written for Java's
  clients works unchanged. Earlier releases did not read the name; a line naming another module
  now fails with "No LoginModule found for <name>".
- A failure while a client builds its network client (a TLS store that can't be loaded, a
  `sasl.jaas.config` error) is the cause of "Failed to create new NetworkClient", which is the
  cause of the constructor's error, as in Java. Earlier releases had it as the constructor
  error's direct cause, so this also moves the released TLS errors one level down.
- New keys `sasl.username` and `sasl.password`, librdkafka's: the
  SASL/PLAIN credentials in place of `sasl.jaas.config`, which stays for compatibility with
  Java's clients. The configuration turns them into the PLAIN login module's JAAS entry, so the
  login framework reads one form. One key without the other fails the configuration with
  librdkafka's "sasl.username and sasl.password must be set"; either key next to
  `sasl.jaas.config` fails it too.
- librdkafka's `sasl.mechanisms` is read as `sasl.mechanism`. Both
  may be set when they name the same mechanism; otherwise the configuration fails with
  "sasl.mechanism and sasl.mechanisms cannot name different mechanisms".
- With neither `sasl.jaas.config` nor the two keys under SASL, the constructor error is Java's
  "Could not find a 'KafkaClient' entry…".
- Decision 5: a missing PLAIN username or password fails each connection instead of the
  constructor.
- Clients with the same SASL settings share one login. A new INFO "Successfully logged in." per
  new login.

## Not in this task

- Any new mechanism, and lifting the "only PLAIN" checks: R5, R7 and R14 each add their
  mechanism, and the last one removes the check (step 1).
- Public login and callback traits, C exports and binding surfaces (R10).
- The broker side: `SaslServerAuthenticator`, server callback handlers and `loadServerContext`.

## Done when

- PLAIN works over SASL_PLAINTEXT and SASL_SSL, including re-authentication, on the 7 client
  variants (the chaos run above). A malformed `sasl.jaas.config` fails on all 7 with Java's
  message and no secret. Binding code doesn't change; one JS test does, since decision 5 goes
  Java's way.
- `sasl.jaas.config` is parsed and checked as Java does it, with `[hidden]` where a token could
  leak, and its six contract entries are proposed. The six accepted entries of the "only PLAIN"
  check are untouched and go with the check (step 1).
- Clients with the same SASL settings share one login, released at close or drop.
- Decisions 1 and 2 are noted in `JaasContext`, as set out above.
- The checks in "Run before review" pass. The PR description lists the user-visible changes.
