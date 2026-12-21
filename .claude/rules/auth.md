# Auth translation rules

**What this is.** The general rules for translating the Java client's authentication and
encryption: SASL and its mechanisms, login and callback handlers, TLS, key stores, and the
plug-ins around them. Every auth task follows them, whichever mechanism it adds. Each task adds
its own rules when it starts (**Task rules**, at the end).

**How it loads.** Every agent session loads `.claude/rules/*.md`, so this file loads with the
others. It supplements `CLAUDE.md`, as `consumer-threading.md`, `producer-transactions.md` and
`admin-client.md` do. Those files still apply inside their clients. This file holds the rules for
the Rust core and for the C FFI, which is part of the crate (`rust/src/ffi/`). C's own auth rules
are §12. Each other binding has an Auth section in its own rules: `dotnet/.claude/rules/bindings.md`
§4, `javascript/CLAUDE.md` "Auth", and the "Auth" group of the Python Binding Conventions in
`CLAUDE.md`. A binding applies only the rules its section cites, under its own ground truth.

## Ground truth

For the Rust core and the C FFI, these decide every question, in this order:

1. Apache Kafka 4.4 in `kafka/`, for behaviour and messages.
2. `design/current/interface-audience-public-4.4.txt`, for what is public (`CLAUDE.md` §2).
3. `CLAUDE.md` and the other rules files.
4. For a protocol that Java leaves to the JDK, such as the GSSAPI exchange, its RFC.

## Auth across the layers

| Layer | What it does for auth |
|---|---|
| Java | JAAS, the `javax.security.auth.callback` and `javax.security.sasl` callbacks, system properties, and the JDK's providers and threads. |
| Rust core | All the logic, with small crate-private stand-ins for the JDK (§2). |
| C FFI | Configuration keys as strings, and hooks as interfaces once they are public (`CLAUDE.md` §4). Its rules are in this file. |
| Python, .NET, JavaScript | Keys passed through, and plug-in shapes once the hooks are public. Each binding's own rules are in its Auth section. |
| The -ce packages | Confluent's plug-ins. They live outside this repo (§8). |

A feature is done only when every layer has it, with its tests, its docs and its migration notes.

## 1. Client side only

Broker-only classes are not translated. `interface-audience-public-4.4.txt` decides what becomes
public. Internals, and the packages Java marks "not a supported Kafka API", stay crate-private
(`CLAUDE.md` §2). A public auth class stays crate-private until a task needs it public. That task
adds its C exports and its binding surfaces too.

**Why:** the client never runs the broker's side of a handshake. A public type is a promise in four
languages (`CLAUDE.md` §3), so it is made only when it is used.

**How to apply:**

  - Check the class's Javadoc before translating it. `BrokerJwtValidator` says it "is used by the
    broker", and `OAuthBearerValidatorCallbackHandler` that it "is intended only to be used on the
    Kafka broker side" (both in `org.apache.kafka.common.security.oauthbearer`). Being on the
    public list does not make a class client side.
  - `org.apache.kafka.common.security.kerberos`, `...security.authenticator` and
    `...security.ssl` carry the "not a supported Kafka API" disclaimer in their
    `package-info.java`. Their translations stay `pub(crate)`, as
    `rust/src/common/security/mod.rs` already declares `authenticator` and `ssl`.

## 2. The JDK boundary

Kafka's own code is translated. Where it calls the JDK (JAAS, callbacks, SASL, key stores,
GSS-API), the translation uses the smallest crate-private stand-in the code needs. JDK code is
translated only as a last resort, after asking (`CLAUDE.md` §1). A standard protocol is written
from its RFC.

**Why:** many JDK calls have no mechanical mapping. A small stand-in keeps the Kafka code
recognisable; a large one becomes a second, unreviewed JDK.

**How to apply:**

  - Keep the Kafka class's structure and names around the stand-in, so a reviewer can follow the
    Java.
  - A stand-in is not a translated class: keep it `pub(crate)` and record why it exists
    (`definition-of-done.md` §7). Look in `std` and the crate's dependencies first (`CLAUDE.md` §1).

**Anti-patterns to flag in review:** a stand-in made public without a task's decision; OpenJDK code
without an approval and its GPL + Classpath Exception header (`CLAUDE.md` §1, §9).

## 3. System properties

Java reads some settings from JVM system properties. In `org.apache.kafka.common.security.JaasContext`
these are the allowed and disallowed login modules and the JAAS file
(`org.apache.kafka.common.security.JaasUtils`); the OAuth URL and file allow-lists are others
(`org.apache.kafka.common.config.internals.BrokerSecurityConfigs#ALLOWED_SASL_OAUTHBEARER_URLS_CONFIG`).
The JDK reads more for itself, such as the Kerberos `krb5.conf`. The task that needs one decides
what replaces it, with the owner, and records it in this file. The replacement keeps Java's
default: it denies where Java denies.

**Why:** a Rust or C program has no JVM properties, and each replacement is a public choice. A
looser default opens a path Java keeps shut: Java's OAuth URL allow-list defaults to empty.

**How to apply:** when a task reaches a system property, stop and ask; do not pick an environment
variable, a config key or a global setter on your own.

## 4. Configuration

Use Java's key names, defaults and validation messages, except the key store and trust store type,
whose default is `PEM` (`rust/src/common/config/ssl_configs.rs`) until the key store task decides it
(Task rules). A class-valued key becomes a config setter that takes a trait, as
`ProducerConfig::set_partitioner` takes a `Box<dyn Partitioner<K, V>>` for `partitioner.class`
(`CLAUDE.md` §2).

**Why:** users bring their Java configuration, and the bindings pass keys through unchanged.

**How to apply:** keys and defaults come from `SaslConfigs`, `SslConfigs` and the client config
classes in `kafka/`. A `Type.PASSWORD` key is held as `Password` (§6). A key that names a class
(`sasl.login.callback.handler.class`, `ssl.engine.factory.class`) is never a Rust or C key.

## 5. Async and tasks

Java's blocking callbacks become async, and its threads become tokio tasks (`CLAUDE.md` §11). Nothing
blocks the client's network loop, no lock is held across an `.await`, and the network poll is never
raced (`consumer-threading.md` §10, `producer-transactions.md` §4).

**Why:** a handshake runs inside the client's single network loop. A blocking call there stalls
every connection, and a raced poll strands a connection (`consumer-threading.md` §10).

**How to apply:**

  - A Java thread, such as the refresh thread of
    `org.apache.kafka.common.security.oauthbearer.internals.expiring.ExpiringCredentialRefreshingLogin`,
    becomes a task with a shutdown path that close awaits (`CLAUDE.md` §11.4).
  - A call to an identity provider is async I/O with Java's timeouts and retries.
  - Work Java does on the caller's thread, such as a constructor loading a key store, stays there.
    Work that can block without bound runs on a detached thread, as `PendingBootstrapResolution`
    (`rust/src/network_client.rs`) explains; `spawn_blocking` would hold up the runtime's drop.

**Anti-patterns to flag in review:** `block_on` or a blocking `std` call on the network loop; a
`MutexGuard` held across `.await`; a `select!` arm that drops a handshake or a network poll.

## 6. Secrets

Passwords, client secrets, tokens and private keys are held in `Password`
(`rust/src/common/config/types/password.rs`). They never reach `Debug`, `Display`, logs, error
messages or test output, in the core or in a binding. Where Java's own message would carry a
secret, the layer prints `[hidden]`, the text of Java's `Password.toString()`, in its place, and
records that as its deviation (§10). The one case today is the `ConfigException` that
`org.apache.kafka.common.config.ConfigDef#parseType` throws for a `PASSWORD` value that is not a
string.

**Why:** a secret printed once is leaked. Java's `org.apache.kafka.common.config.types.Password`
prints `[hidden]` (`design/history/Milestone-17-password-redaction/PLAN.md`).

**How to apply:**

  - `Password` renders `[hidden]` for `Display` and `Debug`; only `Password::value` gives the
    plaintext, and a `String` read out of it is a bare secret again. It is crate-private today.
  - A secret held outside a `Password` (raw bytes, as `UserScramCredentialUpsertion`'s password and
    salt, Milestone 17 plan §4.5) gets a hand-written `Debug` that hides it. A type whose secrets are
    all `Password`s may derive `Debug` (`SslConfigs`). Where Java overrides `toString()`, `Display`
    hides the secret too, even where Java's prints it
    (`...oauthbearer.internals.secured.BasicOAuthBearerToken`), and `Debug` renders what `Display`
    renders; where Java has none, there is no `Display` (`CLAUDE.md` §3). Test that neither
    rendering contains the secret.

**Anti-patterns to flag in review:** a secret in an `Option<String>` field; `#[derive(Debug)]` on a
struct that holds a secret outside `Password`; a secret in a `format!` that reaches a log or an
`Error` message.

## 7. Crypto and dependencies

In the Rust core and C, crypto, and the randomness Java takes from `SecureRandom` (keys, salts,
nonces), go through aws-lc-rs, and TLS goes through rustls. Jitter, which Java takes from
`java.util.Random`, is out of scope, and so is a binding's own randomness. A new crate needs approval
first (`CLAUDE.md` §1). No dependency may link a system library that the package checks refuse.

**Why:** one crypto library keeps the FIPS path open and the review surface small. The packages
ship a statically linked core, and `.semaphore/check-npm.py` and `.semaphore/check-nupkg.py`
(their `native` command) refuse a native library that loads anything but the platform's system
libraries.

**How to apply:**

  - aws-lc-rs and rustls are the crate's `aws-lc-rs` and `rustls` features (`rust/Cargo.toml`), and
    rustls uses aws-lc-rs as its provider (`rust/src/common/security/ssl/ssl_factory.rs`).
  - Do not add `ring`, OpenSSL bindings or another TLS stack.
  - A crate that wraps a system library (Kerberos, a platform key store) is a task decision: ask.
  - Two exceptions predate this rule, and the FIPS task decides them: the admin SCRAM salt's
    `rand::rng()` (`rust/src/admin/user_scram_credential_upsertion.rs`), and the chain checks
    through the OS verifier on macOS and Windows in every package built by `rust/Makefile`
    `build-cdylib` (the `platform-verifier` feature, `rust/Cargo.toml`).

## 8. Licence lines

Kafka code carries the Apache header, copyright Confluent Inc. (`CLAUDE.md` §9). OpenJDK code needs
an ask first, and keeps its GPL + Classpath Exception header (`CLAUDE.md` §1). Confluent's enterprise
code (`ce-kafka`, with its plug-ins and FIPS rules) never comes into this repo.

**Why:** the repo is Apache-licensed; enterprise code has its own licence and home.

**How to apply:** if a task needs behaviour only enterprise code has, stop and ask.

## 9. Errors

Java's auth exceptions become `Error` variants with their predicates (`CLAUDE.md` §12.4). A JDK
exception is wrapped as Java wraps it, and messages match Java's, except where §6 hides a secret.
A new FFI id is appended, never renumbered, and the binding error classes are regenerated.

**Why:** users classify errors by predicate or class (`CLAUDE.md` §3). The FFI ids are ABI.

**How to apply:**

  - Wrap where Java wraps: `org.apache.kafka.common.security.authenticator.SaslClientAuthenticator`
    turns a failure to create its `SaslClient` into a `SaslAuthenticationException`.
  - A new Rust-local id takes the next number at the most-negative end of `kafka_common_Error_e`
    (`rust/src/ffi/common.rs`), as its comment requires.
  - Then run `cargo xtask generate-error-predicates` (the C predicates) and
    `cargo xtask generate-error-codes` (the Python, .NET and JavaScript classes). `check-generated`
    fails on stale output.

## 10. Contract changes

In the Rust core and C, any difference from Java's contract goes through `documentation.md` §6. A
binding records its deviation through its own process: Python's *(deviation)* mark (Python Binding
Conventions, Rule 1), JavaScript's own list of contract changes (JS conventions, Documentation), and
.NET's *(Deviation from Java: …)* marks (`dotnet/CLAUDE.md` §4). Adding a mechanism updates the
mechanism checks, their tests, the contract entries and the docs together.

**Why:** a contract change must be visible and accepted by the owner (`CLAUDE.md` §6).

**How to apply:**

  - Today `CommonClientConfigs::post_validate_supported_sasl_mechanism` refuses a `sasl.mechanism`
    other than `PLAIN` with "only PLAIN is supported by this client". The producer, consumer and
    admin config constructors and their C exports carry accepted entries for it in
    `design/current/doc-contract-changes.md`.
  - A task that adds a mechanism changes that check, the tests that assert its message in every
    language, those entries and every doc that names the restriction, in one change.

## 11. Testing

Java's auth tests are translated (`kafka/clients/src/test/java/org/apache/kafka/common/security/`;
`definition-of-done.md` §3). Every mechanism runs a scenario and its failure cases on all 7 client
variants, asserting Java's messages. Protocol messages are checked against known test vectors. No
real credentials go into CI.

**Why:** a mechanism works only if it works in every language, and a round trip cannot catch a
consistently wrong encoding.

**How to apply:**

  - The 7 variants are native Rust plus the six `BackendKind`s of
    `rust/tests/common/backend_pool.rs`: `Python`, `PythonAsync`, `C`, `Dotnet`, `DotnetAsync`
    and `Js`.
  - A failure case asserts the error's class or predicate and its exact message. Use the
    protocol's RFC test vectors where it has them.
  - Credentials come from the test's own broker or a local fake, and are made up. Assertions
    never print them.

## 12. C client: Auth

The general rules apply to C as written: C is part of the crate. C's conventions are `CLAUDE.md` §4.

  - **Configuration.** The auth keys reach the core as strings under Java's names, through the
    client's config constructor. The C layer adds no auth key and no auth logic.
  - **Secrets.** A password, client secret or token never appears in an error message, in a
    `_to_string` export (`CLAUDE.md` §3) or in a log.
  - **Errors.** The auth errors are the C predicates that `cargo xtask generate-error-predicates`
    writes (`rust/src/ffi/error_predicates.rs`), never written by hand, and the payload views of
    `CLAUDE.md` §4.
  - **Testing.** Each mechanism's scenario runs through `c/grpc_server` and `c/tests`.
  - **Docs and migration.** A security section in `c/README.md`, beside the header's own docs, and
    a map from librdkafka's configuration keys to the Java keys.
  - **Task rules.** C takes custom login and token handlers as interfaces, per `CLAUDE.md` §4
    (Traits). Each task decides only its details, and writes them here.

## Task rules

A task adds its own rules when it starts: to this file for the core and the C client, and to a
binding's Auth section for that binding. It makes its decisions then, with the owner. These rules
leave open, among others: when the login happens, whether logins are shared, what replaces each
system property, the default key store type, how much JKS is supported, where the JWT bearer grant
lives, client-side signature checks, the scope of the hooks, each binding's plug-in shape where its
rules don't already set it, the -ce packages, the FIPS shape, the TLS engine's shape, the Kerberos
library and a Windows keytab.

A call that these rules don't settle is not guessed: the agent stops and asks.

## What a reviewer checks on every auth change

  - The class is client side; its visibility is no wider than the public list and the package
    disclaimer allow, and a public auth type has its C export and binding surfaces (§1).
  - JDK calls go through small crate-private stand-ins; no JDK code without approval (§2).
  - No system property replaced without a recorded decision; defaults deny where Java denies (§3).
  - Java's key names, defaults and messages, but for §4's key store type; no class-valued key (§4).
  - Nothing blocks the network loop, and work Java does on the caller's thread stays there; no lock
    across `.await`, no raced poll (§5).
  - No secret in `Debug`, `Display`, `_to_string`, a log, an error or test output; `[hidden]` where
    Java's message carries one (§6, §12).
  - No new crate without approval; crypto and secure randomness through aws-lc-rs, TLS through
    rustls (§7).
  - Licence headers; no enterprise code (§8).
  - Predicates for each new error, ids appended, generated files current (§9).
  - Contract changes listed and accepted, the mechanism check updated (§10).
  - Java's tests translated, the scenario green on all 7 variants, no real credentials (§11).
  - Every layer done: core, C, Python, .NET, JavaScript, with docs and migration notes.
