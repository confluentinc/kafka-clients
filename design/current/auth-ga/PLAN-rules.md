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
   repo loads `.claude/rules/*.md`, so the file stays short, about 200 lines: one rule per section,
   pointing to `CLAUDE.md` instead of restating it.
2. A section called **Auth** for each binding, in the file that holds that binding's rules. No
   binding gets a new file.

   | Binding | Where its Auth section goes | Note |
   |---|---|---|
   | C | `.claude/rules/auth.md`, as a section of its own | C has no rules file: its conventions are `CLAUDE.md` §4, and its API is written in the crate (`rust/src/ffi/`). `c/` holds its tests, its gRPC test server and the CMake build. |
   | .NET | `dotnet/.claude/rules/bindings.md` | |
   | JavaScript | `javascript/CLAUDE.md` | It has no `bindings.md`; all its rules are in this file. |
   | Python | The Python Binding Conventions, in the root `CLAUDE.md` | It has no `bindings.md`. Agents don't edit `CLAUDE.md`, so this section is drafted for the owner, who applies it once Pranav Rathi agrees. |

   Each Auth section holds the general auth rules for its binding, and is where that binding's task
   rules go later. The sections outside `auth.md` point to it.

The agent definitions in `.claude/agents/` don't change. They name no topic rules file, yet reviews
already apply `consumer-threading.md`, `producer-transactions.md` and `admin-client.md` (33 review
comment files cite them), so `auth.md` reaches the agents the same way.

## What we take from the existing rules

| Source | What we take |
|---|---|
| Rust: the root `CLAUDE.md`, whose Translation Rules are the Rust rulebook, and its topic files in `.claude/rules/` (`consumer-threading.md`, `producer-transactions.md`, `admin-client.md`) | From `CLAUDE.md`: the rules every auth rule builds on, cited by section number and never restated. From the topic files: numbered sections, each one decision: the rule, **Why**, **How to apply**, and **Anti-patterns to flag in review** where useful; and an opening that says how the file supplements `CLAUDE.md`. |
| .NET: `dotnet/.claude/rules/bindings.md`, `dotnet/CLAUDE.md` | A short general rulebook built on a table of the layers (Java, Rust core, C ABI, bindings). A list of what a reviewer checks, like §8.3, the Critic's lens. |
| JavaScript: `javascript/CLAUDE.md` | An opening that says what the file is and how it loads. An ordered list of ground truth. How undecided items are handled: an agent that reaches one stops and asks. |

## Outline of `auth.md`

The opening, before the numbered rules:

- **What this is and how it loads.** The general auth rules; each task adds its own sections when
  it starts. How the file relates to `CLAUDE.md`, the other rules files and the bindings' Auth
  sections.
- **Ground truth**, in order: Apache Kafka 4.4 in `kafka/`, for behaviour and messages;
  `design/current/interface-audience-public-4.4.txt`, for what is public; `CLAUDE.md` and the other
  rules files; for a protocol that Java leaves to the JDK, such as the GSSAPI exchange, its RFC.
- **Auth across the layers.** A table of what each layer does:
  - Java: JAAS, callbacks, system properties and the JDK's providers.
  - The Rust core: all the logic, with small stand-ins for the JDK.
  - The C FFI: configuration keys as strings, and hooks as interfaces once they are public. Its
    auth rules, the C client's included, are in this file.
  - The other bindings: keys passed through, and plug-in shapes once the hooks are public. Each
    binding's own auth rules are in its Auth section.
  - The -ce packages: Confluent's plug-ins, outside this repo.

  A feature is done only when every layer has it, with its tests, docs and migration notes.

The general rules, each with its rule, **Why** and **How to apply**:

| # | Rule |
|---|---|
| 1 | **Client side only.** Broker-only classes are not translated. `interface-audience-public-4.4.txt` decides what becomes public; internals and the `kerberos` package, which is not a supported API, stay crate-private. A public auth class stays crate-private until a task needs it public, and that task adds its C exports and binding surfaces. |
| 2 | **The JDK boundary.** Kafka's own code is translated. Where it calls the JDK (JAAS, callbacks, SASL, key stores, GSS-API), the translation uses the smallest crate-private stand-in the code needs. JDK code is translated only as a last resort, after asking (`CLAUDE.md` §1); a standard protocol is written from its RFC. |
| 3 | **System properties.** Java reads some settings from JVM system properties, such as its allow-lists, the JAAS file and `krb5.conf`. The task that needs one decides what replaces it and records it in this file. The replacement keeps Java's default: it denies where Java denies. |
| 4 | **Configuration.** Java's key names, defaults and validation messages. A class-valued key becomes a config setter that takes a trait, as `ProducerConfig::set_partitioner` does for `partitioner.class` (`CLAUDE.md` §2). |
| 5 | **Async and tasks.** Java's blocking callbacks become async, and its threads become tokio tasks. Nothing blocks a runtime worker, no lock is held across an `.await`, and the network poll is never raced (`consumer-threading.md` §10). |
| 6 | **Secrets.** Passwords, client secrets, tokens and private keys are held in `Password` (`rust/src/common/config/types/password.rs`). They never reach `Debug`, `Display`, logs, error messages or test output, in the core or in a binding. |
| 7 | **Crypto and dependencies.** All crypto and randomness go through aws-lc-rs, and TLS through rustls. A new crate needs approval first (`CLAUDE.md` §1), and no dependency links a system library that the package checks refuse. |
| 8 | **Licence lines.** Kafka code carries the Apache header (`CLAUDE.md` §9). OpenJDK code needs an ask first. Confluent's enterprise code (`ce-kafka`, with its plug-ins and FIPS rules) never comes into this repo. |
| 9 | **Errors.** Java's auth exceptions become `Error` variants with predicates (`CLAUDE.md` §12). JDK exceptions are wrapped as Java wraps them, and messages match Java's. New FFI ids are appended, never renumbered, and the binding error classes are regenerated. |
| 10 | **Contract changes.** Any difference from Java's contract goes through `documentation.md` §6. Adding a mechanism updates the mechanism checks, their tests, the contract entries and the docs together. |
| 11 | **Testing.** Java's auth tests are translated. Every mechanism runs a scenario and its failure cases on all 7 client variants, asserting Java's messages. Protocol messages are checked against known test vectors. No real credentials go into CI. |

The closing sections:

- **C client: Auth.** C's Auth section, as outlined below.
- **Task rules.** A task adds its own rules when it starts: to this file for the core and the C
  client, and to a binding's Auth section for that binding. It makes its decisions then, with the
  owner. A call that these rules don't settle is not guessed: the agent stops and asks.
- **What a reviewer checks on every auth change.** A short list drawn from the rules above.

## Outline of the bindings' Auth sections

Each section follows its file's own style: a numbered section in `auth.md` for C and in .NET's
`bindings.md`, a `###` section beside "Transactions" in the JavaScript notes, and a bold bullet
group beside "Configuration" in the Python conventions. Each holds a few bullets:

- **The general rules apply.** Outside `auth.md`, a pointer to it.
- **Configuration.** The auth keys reach the core as plain values under Java's names. The binding
  adds no auth key and no auth logic.
- **Secrets.** A password, client secret or token never appears in the binding's error messages,
  its printed form of an object (C's `_to_string`, Python's `repr`, .NET's `ToString`, JavaScript's
  `util.inspect`) or its logs.
- **Errors.** The auth error classes come from the FFI enum through the binding's generator, as
  every other error does. In C, they are the predicates that `cargo xtask generate-error-predicates`
  writes.
- **Testing.** Each mechanism's scenario runs through the binding's gRPC test server and its own
  suites (for C, `c/grpc_server` and `c/tests`).
- **Docs and migration.** The README's security section (for C, `c/README.md`, beside the header's
  own docs), and a map from librdkafka's keys, which the 1.x clients use, to the Java keys.
- **Task rules.** Where the binding's later auth rules go, such as how it takes custom login and
  token handlers.

## Steps

| Step | Work | When |
|---|---|---|
| 0 | Check out `kafka/` at the 4.4.0-rc4 pin. | Done, 20 Dec |
| 1 | Read the reference rules closely, and check the facts behind each rule against Java 4.4 and the repo, reusing the 17 and 18 Dec research. | 21 Dec |
| 2 | Draft `auth.md`. | 21 Dec |
| 3 | Draft the four Auth sections: C's in `auth.md`, .NET's and JavaScript's in their files, and Python's as text for the owner to apply. | 21 Dec |
| 4 | A fresh read-only agent checks `auth.md` and the Auth sections against Java 4.4, `CLAUDE.md`, the other rules files and each binding's own rules: wrong facts, conflicts, rules restated from `CLAUDE.md`, and anything task-specific that slipped in. Its findings are fixed, then the owner reviews. | 22 Dec |
| 5 | The owner applies the Python section, commits, and opens a PR into `dev_auth-ga`. | 22 Dec |

After this, each task starts by adding its own rules.

## Review

- Emanuele Sabellico and Pranav Rathi review `auth.md`. Emanuele Sabellico, the C binding's owner,
  also reviews its C section.
- Each other binding owner reviews their binding's Auth section: .NET, Pranav Shah; JavaScript,
  Kaushik Raina and Pratyush; Python, Pranav Rathi.

## Done when

- Every rule applies to more than one task, and none makes a task's decision.
- Every rule in `auth.md` has its **Why** and **How to apply**, and cites its source: a `CLAUDE.md`
  section, another rules file, or a Java member by fully qualified name, never by line number.
- Each binding's Auth section holds only that binding's general rules, and the sections outside
  `auth.md` point to it.
- Every fact has been checked against Java 4.4 and the repo.
- The reviewers have approved.
