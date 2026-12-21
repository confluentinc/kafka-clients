# Auth GA: plan for the general auth rules

Date: 2026-12-20. Owner: Ankith L. Branch `dev_auth-rules`, from `dev_auth-ga` at 488d75116.
Java source: `kafka/` at the pinned Apache Kafka 4.4.0-rc4.

## What this plan covers

The auth work for GA adds SASL SCRAM, SASL OAUTHBEARER with OIDC, custom login and callback
handlers, TLS key stores, FIPS, the AWS IAM and UAMI plug-ins, a custom TLS engine and GSSAPI.
Each lands in the Rust core, the C FFI and the Python, .NET and JavaScript bindings.

This plan writes the **general** auth rules: the ones every auth task follows, whichever mechanism
it adds. Each task writes its own specific rules, and makes its own decisions, when it starts, so
this plan makes no task decisions.

The general rules come before any auth code because much of Java's auth code leans on the JDK:
JAAS, the `javax.security.auth.callback` and `javax.security.sasl` types, key stores, system
properties and its own threads. Many calls therefore have no mechanical Java-to-Rust mapping.
Writing the general ones down once keeps every task and every review consistent.

## Deliverables

All on `dev_auth-rules`, with no code changes.

1. `.claude/rules/auth.md`: the general auth rules for the Rust core, for the C FFI, which is part
   of the crate (`rust/src/ffi/`), and for whatever crosses every layer. Every agent session in this
   repo loads `.claude/rules/*.md`, so the file stays short, about 300 lines: one rule per section,
   pointing to `CLAUDE.md` instead of restating it.
2. A section called **Auth** for each binding, in the file that holds that binding's rules. No
   binding gets a new file.

   | Binding | Where its Auth section goes | Note |
   |---|---|---|
   | C | `.claude/rules/auth.md`, as a section of its own | C has no rules file: its conventions are `CLAUDE.md` §4, and its API is written in the crate (`rust/src/ffi/`). `c/` holds its tests, its gRPC test server and the CMake build. |
   | .NET | `dotnet/.claude/rules/bindings.md` | |
   | JavaScript | `javascript/CLAUDE.md` | It has no `bindings.md`; all its rules are in this file. |
   | Python | The Python Binding Conventions, in the root `CLAUDE.md` | It has no `bindings.md`. Agents don't edit `CLAUDE.md`, so the section, with two amendments to the Configuration rules, is drafted in `design/current/auth-ga/python-auth-section.md` for the owner, who applies it once Pranav Rathi agrees. Until then a Python auth task stops and asks. |

   Each Auth section holds the general auth rules for its binding, and is where that binding's task
   rules go later. The sections outside `auth.md` point to it.

The agent definitions in `.claude/agents/` don't change. They name no topic rules file, yet reviews
already apply `consumer-threading.md`, `producer-transactions.md` and `admin-client.md` (43 review
comment files cite them), so `auth.md` reaches the agents the same way.

## What we take from the existing rules

| Source | What we take |
|---|---|
| Rust: the root `CLAUDE.md`, whose Translation Rules are the Rust rulebook, and its topic files in `.claude/rules/` (`consumer-threading.md`, `producer-transactions.md`, `admin-client.md`) | From `CLAUDE.md`: the rules every auth rule builds on, cited by section number and never restated. From the topic files: numbered sections, each one decision: the rule, **Why**, **How to apply**, and **Anti-patterns to flag in review** where useful; and an opening that says how the file supplements `CLAUDE.md`. |
| .NET: `dotnet/CLAUDE.md` | Its *(Deviation from Java: …)* marks, which `auth.md` §10 names as .NET's way to record a contract change. A list of what a reviewer checks, like §8.3, the Critic's lens, was considered and left out: drawn from the rules, it only restated them, and each rule's **Anti-patterns to flag in review** already serves the Critic. |
| JavaScript: `javascript/CLAUDE.md` | An opening that says what the file is and how it loads. A ground-truth list: JavaScript's ranks its sources, while `auth.md`'s says which kind of question each one decides. How undecided items are handled: an agent that reaches one stops and asks. |

## Outline of `auth.md`

The opening, before the numbered rules:

- **What this is and how it loads.** The general auth rules; each task adds its own sections when
  it starts. The file supplements `CLAUDE.md`, which wins where the two disagree; the client rules
  files still apply inside their clients; a binding applies only the rules its Auth section cites.
- **Ground truth**, each source deciding its own kind of question: the Java client in `kafka/`, at
  the release the submodule is pinned to, for behaviour and messages; the `@InterfaceAudience.Public`
  list at `AUDIENCE_REF` (`rust/xtask/src/java.rs`), for what is public; `CLAUDE.md` and the rules
  files, for the shape of the translation and the departures from Java they record; for a protocol
  that Java leaves to the JDK, such as the GSSAPI exchange, its RFC.

The general rules, each with its rule, **Why** and **How to apply**:

| # | Rule |
|---|---|
| 1 | **Client side only.** Broker-only classes are not translated; the class's Javadoc says which are. The public list decides what becomes public; internals, and the packages Java marks "not a supported Kafka API" (`kerberos`, `authenticator`, `ssl`), stay crate-private. A public auth class stays crate-private until a task needs it public, and that task adds its C exports and binding surfaces. |
| 2 | **The JDK boundary.** Kafka's own code is translated. Where it calls the JDK (JAAS, callbacks, SASL, key stores, GSS-API), the translation uses the smallest crate-private stand-in the code needs. JDK code is translated only as a last resort, after asking (`CLAUDE.md` §1); a standard protocol is written from its RFC. |
| 3 | **System properties.** Java reads some settings from JVM system properties, such as its allow-lists and the JAAS file, and the JDK reads more, such as `krb5.conf`. The task that needs one decides what replaces it, with the owner, and records it in this file. The replacement keeps Java's default: it denies where Java denies. |
| 4 | **Configuration.** Java's key names, defaults and validation messages, except the `PEM` key store type default until the key store task decides it. A class-valued key becomes a config setter that takes a trait, as `ProducerConfig::set_partitioner` does for `partitioner.class` (`CLAUDE.md` §2). A configuration that sets a key naming a Java class (the `sasl.*.class` keys, `ssl.engine.factory.class`, `security.providers`) is refused with a `ConfigError` that names the key, never ignored: the owner's decision, 21 Dec. The refusal is itself a contract change (rule 10). |
| 5 | **Async and tasks.** The SASL and TLS handshakes run inside the network loop, so no auth step blocks there. A thread Java starts for auth becomes a tokio task that close stops and awaits; an identity provider call is async HTTP with Java's `sasl.login.*` timeouts and retries; work Java does on the caller's thread stays there; a call that can block without bound runs on a detached thread, not `spawn_blocking`. |
| 6 | **Secrets.** Passwords, client secrets, tokens and private keys are held in `Password` (`rust/src/common/config/types/password.rs`). They never reach `Debug`, `Display`, logs, error messages or test output, in the core or in a binding. Where Java's own message would carry one, the layer prints `[hidden]` and records the deviation. Two kinds of Java message do today: `ConfigDef#parseType`'s for a `PASSWORD` value that is not a string, and `JaasConfig`'s that quote a token of `sasl.jaas.config`. |
| 7 | **Crypto and dependencies.** Crypto, and the randomness Java takes from `SecureRandom` (directly or through `UUID.randomUUID()`), go through aws-lc-rs, and TLS through rustls; a build without the feature fails with an explicit error. A new crate needs approval first (`CLAUDE.md` §1); one that wraps a system library or brings its own crypto is a task decision, and OpenSSL bindings wait for the FIPS task. No dependency links a system library that the package checks refuse. |
| 8 | **Enterprise code.** Confluent's enterprise code (`ce-kafka`, with its plug-ins and FIPS rules) never comes into this repo. The licence headers and the OpenJDK ask, first planned here, are left to `CLAUDE.md` §1 and §9, which already say them. |
| 9 | **Errors.** Java's auth exceptions become `Error` variants with predicates (`CLAUDE.md` §12.4). JDK exceptions are wrapped as Java wraps them, and messages match Java's, except where rule 6 hides a secret. New FFI ids are appended, never renumbered, and the binding error classes are regenerated. |
| 10 | **Contract changes.** In the core and C, any difference from Java's contract goes through `documentation.md` §6; each binding records it through its own process. Adding a mechanism updates both checks that refuse a mechanism other than `PLAIN`, the tests that assert their messages in every language, the contract entries and the docs together. |
| 11 | **Testing.** Java's auth tests are translated. Every mechanism runs a scenario and its failure cases on all 7 client variants, asserting Java's messages. Protocol messages are checked against known test vectors. No real credential is committed or printed; a run against Confluent Cloud reads its identity from the CI's secrets at run time. |

The closing sections:

- **C client: Auth.** C's Auth section, as outlined below.
- **Task rules.** A task adds its own rules when it starts: to this file for the core and the C
  client, and to a binding's Auth section for that binding; for Python, it drafts them for the
  owner. It makes its decisions then, with the owner, and is done when every layer it covers has
  it, with docs and migration notes. The section lists what the rules leave open. A call that these
  rules don't settle is not guessed: the agent stops and asks.

A closing list of what a reviewer checks on every auth change was planned and left out: it only
restated the rules.

## Outline of the bindings' Auth sections

Each section follows its file's own style: a numbered section in `auth.md` for C and in .NET's
`bindings.md`, a `###` section after "Transactions" in the JavaScript notes, and a bold bullet
group beside "Configuration" in the Python conventions. Each holds a few bullets:

- **The general rules apply.** Outside `auth.md`, a pointer to it that names the rules the section
  cites (`auth.md` §6, §9, §10, §11). The binding's own ground truth still decides its questions,
  and a contract change is recorded through the binding's own process.
- **Configuration.** The auth keys reach the core as plain values under Java's names. The binding
  adds no auth key and no auth logic.
- **Secrets.** A password, client secret or token never appears in the binding's error messages,
  its printed form of an object (C's `_to_string`, Python's `repr`, .NET's `ToString`, JavaScript's
  `util.inspect`, `toString()` and `toJSON()`) or its logs. Python and .NET check a config value's
  type themselves, so their `ConfigError` for a `PASSWORD` key shows the value as `[hidden]`,
  recorded as a deviation.
- **Errors.** The auth error classes come from the FFI enum through the binding's generator, as
  every other error does. In C, they are the predicates that `cargo xtask generate-error-predicates`
  writes.
- **Testing.** Each mechanism's scenario runs through the binding's gRPC test server and its own
  suites (for C, `c/grpc_server` and `c/tests`).
- **Docs and migration.** A security section in the binding's README (for C, `c/README.md`, beside
  the header's own docs), with a map from librdkafka's keys, which the clients it replaces use, to
  the Java keys. JavaScript keeps its map in `MIGRATION.md`.
- **Task rules.** Where the binding's later auth rules go. How a binding takes custom login and
  token handlers is left to the first task that takes one: C takes them as interfaces (`CLAUDE.md`
  §4, Traits); .NET starts from the two shapes `dotnet/CLAUDE.md` §4 **Serializers** names;
  JavaScript lists it under "Not decided yet" beside Q56, to be checked against TypeScript first.

## Steps

| Step | Work | When |
|---|---|---|
| 0 | Check out `kafka/` at the 4.4.0-rc4 pin. | Done, 20 Dec |
| 1 | Read the reference rules closely, and check the facts behind each rule against Java 4.4 and the repo, reusing the 17 and 18 Dec research. | Done, 21 Dec |
| 2 | Draft `auth.md`. | Done, 21 Dec |
| 3 | Draft the four Auth sections: C's in `auth.md`, .NET's and JavaScript's in their files, and Python's as text for the owner to apply. | Done, 21 Dec |
| 4 | A fresh read-only agent checks `auth.md` and the Auth sections against Java 4.4, `CLAUDE.md`, the other rules files and each binding's own rules: wrong facts, conflicts, rules restated from `CLAUDE.md`, and anything task-specific that slipped in. Its findings are fixed, then the owner reviews. | Done, 21 Dec, after the PR opened |
| 5 | The owner commits and opens a PR into `dev_auth-ga`. | Done, 21 Dec: PR #415 |
| 6 | The reviewers below review PR #415. The owner applies the Python section to `CLAUDE.md` once Pranav Rathi agrees, then deletes the draft. | From 22 Dec |

After this, each task starts by adding its own rules.

## Review

- Emanuele Sabellico and Pranav Rathi review `auth.md`. Emanuele Sabellico, the C binding's owner,
  also reviews its C section.
- Each other binding owner reviews their binding's Auth section: .NET, Pranav Shah; JavaScript,
  Kaushik Raina and Pratyush; Python, Pranav Rathi.

## Left for later

Found while writing and reviewing the rules, and outside this plan, which changes no code:

- The refusal of class-valued keys (rule 4) is not written yet: today the core lists them as unused
  and runs without them. It lands in one change with its tests, its `doc-contract-changes.md`
  entries and its docs (rule 10).
- The `PEM` key store default departs from Java's `JKS` with no `doc-contract-changes.md` entry and
  no `WARNING:` line (`rust/src/common/config/ssl_configs.rs` explains it in prose), and the
  bindings' `SslConfigs.DEFAULT_SSL_KEYSTORE_TYPE` constants say `JKS`, Java's value, which the core
  doesn't apply. The key store task decides it.
- Python's `check_type` (`python/confluent_kafka/_config.py`) prints a wrongly typed `PASSWORD`
  value in its `ConfigError` (NONJAVACLI-4570, item 4), so the Python section's `[hidden]` sentence
  is not yet true of the binding. The fix also updates `dotnet/CLAUDE.md` §4 **Config**, whose
  deviation says Python prints the value.

## Done when

- Every rule applies to more than one task, and none makes a task's decision.
- Every rule in `auth.md` has its **Why** and **How to apply**, and cites its source: a `CLAUDE.md`
  section, another rules file, or a Java member by fully qualified name, never by line number.
- Each binding's Auth section holds only that binding's general rules, and the sections outside
  `auth.md` point to it.
- Every fact has been checked against Java 4.4 and the repo.
- The reviewers have approved.
