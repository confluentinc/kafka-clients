# Kafka test server

One Java process that runs the Kafka clusters of the integration tests of this repository,
for every language, on Linux, macOS and Windows. It needs a JDK (21 or later), not Docker.

It holds any number of `KafkaClusterTestKit` instances, the class Kafka's own integration
tests run on, and offers over gRPC:

- **clusters**: create one, get its object id and addresses, stop and start its brokers,
  destroy it;
- **login server**: register an OAuth client, get its id, secret and token URL, change how its
  token requests are answered;
- **tools**: run a command line tool of the Kafka distribution in a JVM of its own;
- **mock injector**: compile, install and remove a class that changes how the brokers answer,
  while they run.

> **Security.** The gRPC endpoint compiles and runs the code sent to it, unauthenticated. It
> listens on the loopback interface only. Never expose its port.

## Build, test, run

```sh
./gradlew installDist    # build/install/kafka-test-server
./gradlew test           # unit tests, and the installed server driven with Kafka clients
```

`-PkafkaVersion=<version>` builds it with another Kafka release (default 4.4.0). There is no
start script, so that every harness starts it the same way on every OS:

```sh
I=build/install/kafka-test-server
java @$I/server.args -cp "$I/lib/*" io.confluent.kafka.testserver.TestServer
```

It prints `Kafka test server listening on 127.0.0.1:<port>` on stdout once it accepts calls,
and **stops when its standard input ends**. A harness keeps the other end of that pipe open,
so the server and its data go away with the test process, however that one ends.

| Option | Meaning |
|---|---|
| `--port <n>` | gRPC port; default 0, any free one |
| `--data-dir <path>` | where the clusters keep their data; default `kafka-test-server` in the temporary directory |
| `--ignore-stdin` | keep running without a parent process |

`-Dtestserver.log.level=INFO` (default `WARN`) logs what the brokers do, on stderr. Server
reflection is on: `grpcurl -plaintext 127.0.0.1:<port> list`.

## gRPC API

`src/main/proto/kafka_test_server.proto`, package `confluent.kafka.testserver`.

### KafkaClusterService

| RPC | Behaviour | Errors |
|---|---|---|
| `CreateCluster` | starts a cluster and waits until its brokers are ready; returns its `id`, addresses, CA certificate and SASL credentials | `INVALID_ARGUMENT`; `INTERNAL` if it does not start |
| `DestroyCluster(id)` | stops it and deletes its data | `NOT_FOUND` |
| `ListClusters()` | every live cluster | — |
| `ShutdownBroker(id, node_id)`, `StartBroker(id, node_id)` | a clean stop, and a start with the same addresses and data | `NOT_FOUND`; `FAILED_PRECONDITION` if already so, or for any node of a combined cluster |
| `WaitForReadyBrokers(id, timeout_ms)` | waits until every running broker sees exactly the running ones | `NOT_FOUND`; `DEADLINE_EXCEEDED` |
| `EnsureConsistentMetadata(id, timeout_ms)` | waits until every running broker knows what was created before the call, such as a SCRAM user | `NOT_FOUND`; `DEADLINE_EXCEEDED` |
| `CreateClientCertificate(common_name, store_password, key_password, untrusted)` | issues a client certificate; returns it as JKS, PKCS12, PKCS12 with the algorithms of older JDKs, and PEM, with trust stores for the brokers | `INTERNAL` |

- Node ids are the test kit's: brokers from 0, dedicated controllers from 3000. In a combined
  cluster the first `controllers` brokers are controllers too.
- Every broker has a PLAINTEXT, an SSL, a SASL_PLAINTEXT and a SASL_SSL listener on
  `127.0.0.1`, named after their protocol (`listener.name.ssl.…`).
- The SASL listeners accept PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512, all with the credentials
  `CreateCluster` returns. More SCRAM users are created with an admin client, followed by
  `EnsureConsistentMetadata`: a broker refuses a user it does not know yet.
- With `oauth` set, the SASL listeners also accept OAUTHBEARER, with the tokens of the login
  server below.
- The SSL listener requires a client certificate with the server property
  `listener.name.ssl.ssl.client.auth=required`. `CreateClientCertificate` issues one that every
  cluster accepts, for 7 days; its principal is `User:CN=<common_name>`. One created with
  `untrusted` is refused.
- With TLS 1.3 a client learns that its certificate is refused, or missing, only after its own
  handshake: from an alert that arrives instead of its first response.
- `server_properties` are real Kafka property names, for every node.
- Kafka stops its process on some failures, such as a failed log directory. Here that is
  refused, and reported in the `failure` field of that cluster; the others keep working.
- A stopped broker can register again only when its session expires, so `StartBroker` takes
  about `broker.session.timeout.ms` (9 s).
- On Windows the server changes Kafka: `WindowsLogRename` closes a partition's files while
  Kafka renames their directory, which Windows refuses with the files open. Without it,
  deleting a topic or moving a replica takes the disk offline.
  `WindowsFileRetry` tries again, for 5 s, to replace a state file or to delete a topic's file
  that another process, such as a virus scanner, has open. It logs a warning with the first
  error and the outcome.

### OAuthService

An OAuth login server on `127.0.0.1`, whose tokens every cluster created with `oauth` accepts.
All tests share it, so each creates a client of its own; its settings touch no other client.

| RPC | Behaviour | Errors |
|---|---|---|
| `CreateOAuthClient(id?, secret?, assertion_algorithm?, settings)` | registers a client; returns its id, secret, private key and the token URLs | `ALREADY_EXISTS`; `INVALID_ARGUMENT` |
| `SetTokenSettings(id, settings)` | replaces its settings, from its next token request on: lifetime and audience of the tokens, a damaged signature, a delay, failing requests | `NOT_FOUND`; `INVALID_ARGUMENT` |
| `DescribeOAuthClient(id)` | how many tokens it asked for, and got | `NOT_FOUND` |
| `RotateSigningKey(id)` | signs its next tokens with a new key | `NOT_FOUND` |
| `SignAssertion(id, lifetime_ms, audience?)` | a JWT signed with its private key, for `sasl.oauthbearer.assertion.file` | `NOT_FOUND`; `FAILED_PRECONDITION` without a key pair |

- The token URL takes `client_credentials`, with the secret (HTTP Basic, raw or URL-encoded) or
  a signed assertion, and the `jwt-bearer` grant. The certificate of the HTTPS one is the
  brokers', signed by the `ca_certificate_pem` of any cluster.
- An assertion names the client in `iss` and `sub`, and one of the token URLs in `aud`.
- The client id is the principal: `User:<id>`.
- A wrong secret is refused by the login server, a wrong audience, an expired token and a
  damaged signature by the broker. A broker allows 30 s of clock difference: a token that must be
  expired needs a lifetime of −60 000 ms or less.
- A broker may refuse the first token signed with a new key, and fetches the keys because of it.
  Try again after a moment.
- Java's clients refuse a token URL that the JVM property
  `org.apache.kafka.sasl.oauthbearer.allowed.urls` does not list, and an assertion or key file that
  `org.apache.kafka.sasl.oauthbearer.allowed.files` does not. The server sets the first for its
  brokers, and both for the tools it runs, which may read the `files` sent with them.

### KafkaToolService

| RPC | Behaviour | Errors |
|---|---|---|
| `RunTool(main_class, args, stdin, files, timeout_ms)` | runs it to its end; returns exit code, stdout and stderr | `INVALID_ARGUMENT`; `DEADLINE_EXCEEDED` when killed at the timeout |
| `StartTool(…)` | starts it and returns an `id` | `INVALID_ARGUMENT` |
| `StopTool(id)` | kills it if it still runs; returns what it left | `NOT_FOUND` |

`files` are written to the tool's working directory, so arguments name them without a path.

### MockInjectorService

| RPC | Behaviour | Errors |
|---|---|---|
| `Upload(source, class_name?)` | compiles, loads in a new class loader, instantiates and registers; returns `id` and the compiler warnings | `INVALID_ARGUMENT` with the javac diagnostics, or when the class is not an instantiable `MockInterceptor`; `INTERNAL` if installing fails (nothing stays installed) |
| `Register(id)` | `UNREGISTERED` → `REGISTERED` | `NOT_FOUND`; `FAILED_PRECONDITION` if already registered |
| `Unregister(id)` | `REGISTERED` → `UNREGISTERED`: the original bytecode is restored | `NOT_FOUND`; `FAILED_PRECONDITION` if not registered |
| `Delete(id)` | unregisters if needed, then drops the registration | `NOT_FOUND` |
| `List()` | every registration not deleted: id, class name, state | — |

Without `class_name`, the class to instantiate is derived from the `package` line and
the first top-level `public class` or `public record`. Error details are in the status
description: the message, then one diagnostic per line.

Deleting a registration drops every strong reference to its class loader, instance and
transformer. The JVM unloads the classes at a later GC, not during the call.

## Writing an interceptor

An upload is one compilation unit whose class implements
`io.confluent.kafka.mockinjector.api.MockInterceptor` and has a public no-argument
constructor:

```java
package it;

import static net.bytebuddy.matcher.ElementMatchers.named;

import io.confluent.kafka.mockinjector.api.Interceptors;
import io.confluent.kafka.mockinjector.api.MockInterceptor;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;

/** Every ListOffsets request fails with UNKNOWN_SERVER_ERROR. */
public class FailListOffsets implements MockInterceptor {
    @Override
    public AgentBuilder configure(AgentBuilder builder, String registrationId) {
        return builder.type(named("kafka.server.KafkaApis"))
                .transform(Interceptors.advice(registrationId)
                        .advice(named("handleListOffsetRequest"), Enter.class.getName()));
    }

    public static class Enter {
        @Advice.OnMethodEnter
        static void enter() {
            throw new IllegalStateException("mocked by MockInjector");
        }
    }
}
```

`KafkaApis.handle` wraps each handler in a `try` that turns an exception into an error
response, so this makes `Admin.listOffsets` fail with `UnknownServerException` instead of
hanging.

The `AgentBuilder` passed to `configure` is already set up: class format changes disabled,
`RedefinitionStrategy.RETRANSFORMATION`, `TypeStrategy.Default.DECORATE`, the
registration's class loader as a class file fallback, and a listener that reports
transformation errors in the `Upload` / `Register` response (and logs later ones to the
server's stderr). Add type matchers and transformations to it and return it.

Rules:

- **Only Advice.** Classes already loaded are retransformed, and retransformation cannot
  add fields or methods.
- **Build the transformer with `Interceptors.advice(registrationId)`.** It reads the advice
  classes from the registration's class loader (the broker's loader cannot see them) and
  binds `@RegistrationId`. A plain `new AgentBuilder.Transformer.ForAdvice()` needs
  `.include(getClass().getClassLoader())` and does not bind `@RegistrationId`.
- **Advice code is inlined into broker classes**, so it may refer only to JDK, broker and
  injector-API types (`io.confluent.kafka.mockinjector.api`, `net.bytebuddy`), never to the
  upload's own classes.
- **Per-registration state.** Annotate an advice parameter `@RegistrationId String id` and
  call `Interceptors.get(id)`, which returns the live interceptor instance. Since advice
  cannot name the upload's class, have the interceptor also implement a JDK interface and
  cast to it:

  ```java
  public class Stateful implements MockInterceptor, IntSupplier {
      public int getAsInt() { return 42; }
      // ...
      public static class Exit {
          @Advice.OnMethodExit
          static void exit(@RegistrationId String id, @Advice.Return(readOnly = false) int value) {
              value = ((IntSupplier) Interceptors.get(id)).getAsInt();
          }
      }
  }
  ```

- The source is compiled for the running JDK, against the server's class path.
- **It acts on every cluster of the server.** An interceptor meant for one test filters on
  what only that test sends, such as its `client.id`, and one meant for one broker compares
  `KafkaApis.brokerId()`, reached through `@Advice.This`.

## Layout

```
src/main/proto                                       the gRPC API
src/main/dist/server.args                            the JVM options
src/main/java/io/confluent/kafka/testserver          main class
  cluster/                                           clusters, their ports, certificates and data
  oauth/                                             the OAuth login server
  tool/                                              tool processes
  grpc/                                              the cluster, OAuth and tool services
src/main/java/io/confluent/kafka/mockinjector/api    what an interceptor source imports
  compiler/                                          in-memory compiler, one class loader per upload
  registry/                                          installs and removes interceptors
  grpc/                                              the injector service
```
