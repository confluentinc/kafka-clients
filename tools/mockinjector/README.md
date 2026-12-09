# MockInjector: runtime mock injection into an Apache Kafka broker

MockInjector changes how a **real** Apache Kafka broker answers requests, while it runs.
It is a javaagent loaded into the broker JVM that:

- runs a gRPC server (`MockInjectorService`, port 50051);
- accepts the Java source of an interceptor class, compiles it inside the broker JVM
  with `javax.tools` and installs it with [ByteBuddy](https://bytebuddy.net) Advice;
- returns a registration id, which can then be unregistered (the original bytecode is
  restored), registered again, or deleted (its classes become unloadable).

The `Dockerfile` builds `apache/kafka` with the agent and a JDK preinstalled. It is the
broker image of the Rust integration tests in this repository
(`rust/tests/common/kafka_cluster.rs`): every node of a test cluster runs it, and the
`rust/Makefile` targets that run those tests build it first (`mockinjector-image`).

> **Security.** The gRPC endpoint runs arbitrary code inside the broker, unauthenticated.
> The image is for local tests only. Never publish it or expose its port beyond the test
> network.

## Build and test

Every target runs in Docker (`gradle:9-jdk25`), so no host JDK or Gradle is needed.

```sh
make -C tools/mockinjector test               # unit tests
make -C tools/mockinjector image              # confluent-kafka-rust/kafka-mockinjector:4.4.0-dev
make -C tools/mockinjector integration-test   # builds the image, then the Testcontainers test
```

Variables: `KAFKA_VERSION` (base image tag, default `4.4.0`), overridden by
`INTEGRATION_TEST_BROKER_TAG` when that is set, as for the Rust integration tests;
`MULTILANG_IMAGE_TAG` (default `dev`); `IMAGE` (full image name, default
`confluent-kafka-rust/kafka-mockinjector:<KAFKA_VERSION>-<MULTILANG_IMAGE_TAG>`, the
name the Rust harness runs). Gradle caches go to the
git-ignored `tools/mockinjector/.gradle-home`.

Run the image like `apache/kafka`:

```sh
docker run --rm -e CLUSTER_ID=4L6g3nShT-eMCtK--X86sw \
    -p 9092:9092 -p 50051:50051 confluent-kafka-rust/kafka-mockinjector:4.4.0-dev
```

The broker logs `MockInjector gRPC server listening on port 50051` once the server is up;
wait for that line before calling it. Server reflection is enabled:

```sh
grpcurl -plaintext localhost:50051 list
```

The image runs Kafka on a Temurin 25 JDK (`JAVA_HOME=/opt/mockinjector/jdk`) instead of
the base image's JRE, so the broker logs CDS warnings about the base image's shared
archive; they are harmless. The agent is wired through `JAVA_TOOL_OPTIONS` (port:
`-javaagent:…=port=<n>`, or the `MOCKINJECTOR_PORT` environment variable), because test
harnesses set `KAFKA_OPTS` themselves. Every JVM in the container loads the agent, but only
the broker (`kafka.Kafka`) starts the server: the storage-format JVM and the CLI tools do not.

## gRPC API

`src/main/proto/mock_injector.proto`, service `confluent.kafka.mockinjector.MockInjectorService`:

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
broker's stderr). Add type matchers and transformations to it and return it.

Rules:

- **Only Advice.** Classes already loaded are retransformed, and retransformation cannot
  add fields or methods.
- **Build the transformer with `Interceptors.advice(registrationId)`.** It reads the advice
  classes from the registration's class loader (the broker's loader cannot see them) and
  binds `@RegistrationId`. A plain `new AgentBuilder.Transformer.ForAdvice()` needs
  `.include(getClass().getClassLoader())` and does not bind `@RegistrationId`.
- **Advice code is inlined into broker classes**, so it may refer only to JDK, broker and
  agent-API types (`io.confluent.kafka.mockinjector.api`, `net.bytebuddy`), never to the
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

- The source is compiled with `--release 25` against the broker's class path plus the
  agent jar.

## Layout

```
Dockerfile, Dockerfile.dockerignore   image build (context: repository root)
Makefile                              test / image / integration-test, all through Docker
build.gradle, settings.gradle         Java 25, shadow jar (gRPC and protobuf relocated, ByteBuddy not)
src/main/proto/mock_injector.proto    the gRPC API
src/main/java/.../MockInjectorAgent   premain: starts the server in the broker JVM only
src/main/java/.../api                 MockInterceptor, RegistrationId, Interceptors
src/main/java/.../compiler            in-memory javax.tools compiler, per-registration class loader
src/main/java/.../registry            InterceptorRegistrar, ByteBuddyInterceptorRegistrar, RegistrationStore
src/main/java/.../grpc                gRPC service and server
src/test                              unit tests (self-attached Instrumentation, in-process gRPC)
src/integrationTest                   Testcontainers test against the image
```
