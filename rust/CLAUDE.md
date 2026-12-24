# Rust core: translation rules

These rules apply to the Rust core in `rust/` and to every binding built on its C FFI. Sections are cited across the repo as `CLAUDE.md §N`.

## Translation Rules
1. **Classes outside the repository**: when you find classes outside of the Kafka repository:
    1. In case code with same behaviour and equal or better performance is found in Rust standard library use that one.
    2. In case code with same behaviour and equal or better performance is found in a very popular Rust crate ask if possible to include the new dependency and then use it.
    3. As last resort implement it from scratch by translating it from latest stable OpenJDK source code, ask before doing it and
       keep the same licence: GPL + Classpath Exception (important).
2. **Naming Conventions**:
   - Java package `org.apache.kafka.message` → Rust module `message`
   - Java package `org.apache.kafka.clients.consumer` → Rust module `consumer`. `clients` MUST NOT appear in folder name or Rust module.
   - Java class names (PascalCase) → Rust struct/enum names (PascalCase)
   - Java method names (camelCase) → Rust function names (snake_case)
   - Java const CommonClientConfigs.RETRY_BACKOFF_EXP_BASE → Rust `CommonClientConfigs::RETRY_BACKOFF_EXP_BASE`
   - Each Java class MUST be in its own file, with all its nested classes and enums, but imports for the struct MUST use the parent module re-export, not the file module path. For example, `ProducerRecord` is defined in `producer_record.rs` but imported ONLY as
   `use crate::producer::ProducerRecord;` not `use crate::producer::producer_record::ProducerRecord;`. Only when there are nested classes, or nested enums, they can be available through the submodule, for example: `use crate::producer::producer_record::NestedStaticClassInJava`.
   - Constant MUST be exported only by the struct defining them. E.g.:
     `GROUP_METADATA_TOPIC_NAME` is accessible through
     `::common::internals::Topic::GROUP_METADATA_TOPIC_NAME`
   - Static functions MUST be exported through only by the struct defining them. E.g:
     `to_byte_buffer_accessor` is accessible through `::common::protocol::MessageUtil::to_byte_buffer_accessor`
   - Classes whose package contains `internal` MUST NOT be public
   - Classes whose package contains the disclamer "This module is not a supported API" MUST NOT be public
   - Classes that ARE NOT annotated as `@InterfaceAudience.Public` since Apache Kafka 4.4 MUST NOT be public
   - Java `Exception` → Rust `Error` (e.g. `TopicAuthorizationException` → `TopicAuthorizationError`)
     - they're all enums of Error
     - each error has its own file
     - they implement `ErrorHierarchy`
     - errors in packages different from `common` should have a prefix corresponding to their package to avoid conflicts like `ConsumerOffsetOutOfRange` for the `OffsetOutOfRange` error in `consumer` module.
     Java errors should all have the `Local` prefix, independently of the subpackage.
     - the word "exception" MUST never appear in Rust code, except in comments about the Java client.
   - Java `throws` / `throw` → Rust `return Err(...)` (e.g. `maybeThrowAnyException` → `maybe_return_any_error`)
   - Preserve original architecture and logical structure
   - Java `long` fields used in comparison (e.g. `Uuid`, producer IDs, offsets) must use `i64` in Rust, not `u64` — signed vs unsigned comparison produces different ordering for values with the high bit set
   - Nullable `string`/`bytes` fields in the Kafka message specs without an explicit `"default": "null"` must default to empty (`Some(String::new())` / `Some(Vec::new())`), not `None`. Only use `None` when the spec explicitly sets `"default": "null"`
   - Java interfaces become traits in Rust, except those translated to std traits or to functions, default method implementation on an interface become a default trait function implementation in Rust
    If a Java class implements multiple interfaces and that have a function in common with same signature, implement the function on the struct and delegate to it in both implementations.
    Constants that should be associated to the trait are exported through the module containing the trait, also nested structs, enums or static methods. If there's an inner interface that is nested and it needs static methods, they are free functions of the outer class's module named `<module>::<Inner>_<fn>` (`<fn>` being `static_method`, `new` or `with_<parameters>`), e.g. `kafka_future::BaseFunction_new` for Java's `KafkaFuture.BaseFunction`
   - The configuration MUST NOT take classes as values or "class" in the property name. A class is Java terminology and we don't use reflection here, every time there's a property with a class the corresponding value needs to be set in the properties struct through a setter and the value must be a trait.
   - When generating wire protocol code, always use per-field `flexibleVersions` overrides via `field_flexible_versions(field, msg_flex)` in the generator — never the raw message-level value. Some fields (e.g. `ClientId` in `RequestHeader`) override to `"none"` and must always use length-prefixed encoding
   - Overloaded methods: make sure there's:
     - a method with same name (after translation) that has the intersection of parameters from all overloaded methods, if that method exists in Java.
     - additional methods with <base_name>_with_<param1_name>_<param2_name> (ALWAYS using the "with" keyword in between).
     - when parameters have the same name and different type,
     **in case if the final names would collide**, use the Rust parameter type name instead of the parameter name to discriminate, only for the parameters with same name while continue using the parameter name for rest of parameters.
     In case the difference is **only** Optional use Rust's `Option` and a single method name
     - constructor translation from Java always uses `new`, not `from`. If there are parameters use `.with_<a>_<b>_<c>(a,b,c)`, not `.new_with_<a>_<b>_<c>(a,b,c)`
     - a static factory method sharing its name with an instance method keeps the name on the instance one and becomes `new_with_<parameters>` if the corresponding `with_<parameters>` is also taken by an instance method: `CloseOptions.timeout(Duration)` beside the getter `timeout()` and `withTimeout()` -> `CloseOptions::new_with_timeout`
     - a static NON-factory method sharing its name with an instance method becomes `do_<method_name>(_with_<parameters>)?`
     - if there a static method `from_<something>` that is translated from Java and a corresponding constructor `with_<something>` with same final signature, keep only the method `with_<something>`
     - if there are more than three parameters in the method name, add a dedicated non-exhaustive `Options` struct that is the only parameter to the method name with `_with_options` suffix. Also in case Java API makes some parameters of the intersection set optional in a later version, add this method with only the `options` parameter
     The `Options` struct must have a `OptionsBuilder` with a `new` parameterless constructor. All optional parameters have fluent setters in the builder. Finally the user calls `build` before passing the `Options` struct, there the different sets of mandatory parameters are validated and a `IllegalArgumentError` error is returned in case they weren't passed. Semantic validation is left to the method where the `Options` is passed.
     - getters and setters with same name: use `<field_name>` for the getter and `set_<field_name>` for the setter. If a method is a setter,
       use `set_<field_name>` even if there's no corresponding getter
     - examples:
       - `fooBar(a, b)`, `fooBar(a, c)` -> `foo_bar_with_b(a, b)`, `foo_bar_with_c(a, c)`
       - `fooBaz(a)`, `fooBaz(a, c)` -> `foo_baz(a)`, `foo_baz_with_c(a, c)`
       - `fooBar(a, b)`, `fooBar(a, c)`, `fooBar(a, b, c, d)`  -> `foo_bar_with_b(a, b)`, `foo_bar_with_c(a, c)`, `foo_bar_with_b_c_d(a, b, c, d)`
        - later: `foo_bar_with_b(a, b, c, d, e)` -> `foo_bar_with_options(options)`, `FooBarOptionsBuilder::new().set_a(a).build()`
        - later: `fooBar(b)`, `fooBar(c)` -> `FooBarOptionsBuilder::new().build()`
3. **Forward compatibility**
  The Rust client need to stay always forward compatible with any change that is done to the Java public API. Each type of change that doesn't require a major version in Java MUST not require a major version in Rust, that should be possible by maintaining the same design an not adopting ad-hoc solutions for each adaptation. Here are some of the rules:
    - Rust public enums and struct MUST be "#[non_exhaustive]" in case new values are added to Java ones
    - There should be no public field in public structures: getter, setters or builders are used depending on what's also used in Java client
    - Traits must be dyn-compatible: in Java we can put objects of different types in collections with an interface as generic argument. Exception are made for performance oriented trait such as the `Producer` but they must have a corresponding dyn trait such as `DynProducer` so they pay the cost only when needed
    - a public FunctionalInterface in Java MUST be translated to a trait, as it can gain overloaded methods. The trait module should have a static `new` and one `with_<params>` per default-method overload, named by the overloaded method rules, each taking a function with that shape and returning an implementation of the given trait that calls that function (`cargo xtask lint-custom`, `check-functional-interface-trait`)
    - classes that are translated from Java MUST have the same name as Java, considering the translation rules, except when there are other rules changing their name
    - methods that are translated from Java methods must not be public if they're not public in Java implementation
    - package names must be compatible with Java: in case two classes with same name are added to the Java clients, they must not collide in the same Rust package
    - deprecated API MUST NOT be translated since the first major version of the client. Ensure this is not affecting the ability to implement later some large features that are not implemented at the moment such as the classic consumer group, because of changes to public traits
    - NEVER EVER accept or return a fixed size array from a public interface
    - Every Error should have the corresponding predicate. Users must use a predicate instead of enum matching to make sure that when we match an error we also match all future subclasses of it in Java client
    - A public enum variant carries data only as a single wrapped type this crate defines (a struct, an enum, a trait object, possibly behind `Box`/`Arc`/`Rc`), never as inline fields or a `std` / foreign type, so the wrapped type keeps its own forward compatibility (`cargo xtask lint-custom`, `check-no-data-carrying-enum-variants`)
    - A public enum translates a Java `enum` or a Java class hierarchy (one variant per subclass of an interface, an abstract class or an extended class), never a plain class: a class nothing extends becomes a struct with private fields (`check-enum-translation`)
    - No public method is a native `async fn`: it is declared `fn name(..) -> impl Future<Output = T> + Send`, so `Send` is part of the signature rather than inferred from the body; an `#[async_trait]` method is exempt, its boxed future already being `Send` (`check-send-future`). A trait with such methods has a sealed, dyn-compatible `Dyn<Name>` companion blanket-implemented for it (`check-dyn-compatible`)
    - A `Dyn<Name>` companion declares the same methods as its trait; its blanket impl forwards each to `Name::<method>` and `impl Name for dyn Dyn<Name>` forwards each, defaulted ones included, to `Dyn<Name>::<method>`, the parameters in order (`check-dyn-forwarding`)
    - A public Java `@FunctionalInterface` is a trait, never a closure type, enum or struct, and no public method takes a closure in its place (`check-functional-interface-trait`)
    - Super and auto traits (`cargo xtask lint-custom`, `check-derive-translation`,
      `check-thread-safety-probe`):
      - `Debug`: every public type; a client, result or metrics type hand-writes one printing
        its identifiers, a type holding a secret renders what `Display` renders
      - `Clone`: on a value type (Java overrides `equals()`, an enum, an exception,
        `KafkaFuture`, an `*Options`), since cloning is how Rust aliases what Java shares by
        reference; never on a client (an implementor of `Producer`, `Consumer` or `Admin`) or
        a `*Config` holder
      - `Copy`: never on a struct or a data-carrying enum, except `Uuid` (a 128-bit value by
        definition, as `std`'s `Ipv6Addr`); a fieldless enum translating a Java enum may keep it
      - `PartialEq + Eq` and `Hash`: together, iff Java overrides `equals()` / `hashCode()`,
        directly or in a superclass of the client tree (`AbstractConfig`, `SampledStat`); a
        Java enum or record counts; an `f64` field hand-writes them over `to_bits()`
      - `PartialOrd + Ord`: iff Java implements `Comparable` (`Uuid`) or is an enum
        (`Enum.compareTo` by ordinal, so variants stay in Java declaration order)
      - `Display`: iff Java overrides `toString()`, directly or in a client-tree superclass; a
        Java enum prints the constant's name unless Java overrides it; an exception always has
        it (`Throwable.toString()`); each `Display` has the C `_to_string` export
      - `Send` and `Sync`: every public type is `Send + Sync`, except a type whose Java class
        is not thread-safe and whose methods Rust exposes through `&mut self`: the consumers
        (`KafkaConsumer`, `MockConsumer`, `DynConsumer`, and the share consumers once
        translated). Those carry a `PhantomData<Cell<()>>` field so they are `Send + !Sync`
        whatever their fields are, and `ConsumerHandle` is their `Sync` cross-thread view. A
        lazily computed field uses an atomic or `OnceLock`, never `Cell`/`RefCell`.
        `rust/src/api_promises.rs` asserts the auto traits of every public type
4. **C FFI Conventions**:
    - Always define types ending with '_t' for opaque or public structures
    - The crate's base error type `common::Error` -> `kafka_common_Error_t`. Note this
      is NOT Java's `KafkaException`: the handle wraps the whole flat `Error` enum and it allows to map other exceptions that aren't subclasses of `KafkaException`.
      (§12.3). Java's `KafkaException` maps to the embedded `common::KafkaError`
      struct, which never crosses the boundary on its own.
    - Fallible functions return their value (or `void`) and take a trailing `kafka_common_Error_t **out_err`, never NULL, with `*out_err` NULL on entry; on failure they store an owned error there and return NULL / 0 / -1, so the caller tests `*out_err`, not the value. The caller owns the error and the returned value. Interface method pointers that can fail take the same shape.
    - Language bindings include only `confluent_kafka_bindings.h`: it declares the fallible and `_cb` functions under their own names and every other function only as its `_err` twin, which takes the same trailing `out_err` and stores a caught panic there.
    - the word "exception" MUST never appear in C API and ffi code, except in comments about the Java client.
    - Classes that aren't public in Rust crate MUST NOT have C bindings.
    - Predicates on `Error` keep their Rust name behind the type prefix:
      `is_retriable_error` -> `kafka_common_Error_is_retriable_error`, and likewise every
      hierarchy predicate from §12.4, e.g. `is_kafka_error` ->
      `kafka_common_Error_is_kafka_error`. A predicate added on the Rust side is
      expected on the C side too — C cannot see enum variants, so these are the
      only way a C caller can classify an error beyond its numeric code. The C
      exports are generated from the predicates on `impl Error` by
      `cargo xtask generate-error-predicates` (`check-generated` fails when they
      are stale), never written by hand.
    - Exceptions having additional fields in Java: expose the corresponding C opaque type that can be retrieved from the `kafka_common_Error_t` like `kafka_common_Error_resource_not_found`. In case that error is not that type it returns `NULL`, otherwise the returned pointer can be used to access the additional fields with accessor functions. An example of these types and accessors is `kafka_common_ResourceNotFoundError_t` and `kafka_common_ResourceNotFoundError_resource`.
    - preserve Java namespaces in first part of the function name, skipping `clients`:
      - `org.apache.kafka.clients.producer.KafkaProducer` -> `kafka_producer_KafkaProducer_t`
      - `org.apache.kafka.clients.producer.MockProducer` -> `kafka_producer_MockProducer_t`
    - Do panic on failing type preconditions, for example when passing NULL for a mandatory parameter, and propagate the panic in the fallible functions, always in the calls from the bindings. The returned error and message must match the Java one including `LocalNullPointerError`. Delegate rest of precondition validation to the Rust client. In C headers dedicated to C users instead, the panic aborts instead of always returning an error.
    Never cause a segmentation fault from the C call.
    - Overloaded C function names MUST correspond to the Rust methods plus the corresponding prefix, `Option` struct builder MUST also
      be available to C when it's present in Rust.
    - Enums: as with errors given `base_package_Foo` is the enum name, we MUST have for every value, let's say `a` or `b` the corresponding function:
      `base_package_Foo_a` and `base_package_Foo_b` that return the value or structure corresponding to that enum key. A value without data is returned as a `const base_package_Foo_t *` static singleton, never freed and comparable with `==`; a value carrying data is built by the Java static factory and returned owned, freed with `_destroy`.
      There's also a corresponding C enum `base_package_Foo_e`, with enumerators `base_package_Foo_A` and `base_package_Foo_A`, to use in a switch and `base_package_Foo__enum()` returns the enum value. The enumerator keys MUST always be added in constant case as in `base_package_Foo_A` and without `_e_`.
    - Traits: when returning a trait we create a C interface by having a type whose constructor takes a void* and a list of typed function pointers corresponding to the methods (`base_package_FooInterface_<method>_fn_t`), each function is then invoked with the given void* as first argument when we call the corresponding method on the interface.
    Example: `base_package_FooInterface_t`, `base_package_FooInterface_t *base_package_FooInterface_new(void *self, base_package_FooInterface_do_foo_fn_t do_foo)`, `base_package_FooInterface_do_foo()` -> calls `do_foo` with `self` as first argument. The caller owns `self` and keeps it alive until the registration is released (each registering function documents its release point); there is no destroy hook. A Java default method is a nullable pointer, `NULL` meaning the Java default. A released constructor's parameter list never changes, as with the Rust trait module's factories (§3): when Java adds methods to the interface, a new constructor `base_package_FooInterface_with_<parameters>`, named by the overloaded-method rules (§2), takes the pointers of every method as of that release, while the existing constructors keep the Java default for the added ones. A method whose Rust counterpart is `async fn` returns `void`, takes a trailing `int64_t callback_id` and reports its result through `base_package_Client__set_callback_result(client, callback_id, void *result)` (`NULL` = success or void, `kafka_common_Error_t *` = failure), from any thread, synchronously or later. A class can be converted into an interface with the suffix `__as_FooInterface`: the result is a borrowed view valid until the class handle is destroyed and is never passed to the interface's `_destroy`. The double underscore marks functions derived by convention (`__enum`, `__as_`) that have no Java counterpart.
    - Primitive types: always use fixed size values like int8_t, int16_t, int32_t, int64_t for byte or boolean, short, int, long in Java, `double` for double. Unsigned types never appear in a signature: byte buffers cross as `kafka_Bytes_t` (`const uint8_t *data`, `int32_t len`), the only place `uint8_t` is used.
    - Async variants of blocking methods: given a blocking function `f_a` a second non-blocking `f_a_cb` is created. It takes `f_a_cb_t` as last argument together with an opaque pointer; `f_a_cb_t` receives the return value (always a pointer, omitted for void functions), a `kafka_common_Error_t *` (`NULL` on success) and the opaque pointer. When the non blocking function completes it adds (callback, return value, error, opaque) to a vector. There's no Rust thread executing these callbacks but each client has its `__execute_callbacks` function that runs the pending ones serially on the calling thread and returns how many it executed, and a `__set_callbacks_notify(fn, opaque)` whose hook is fired from a Rust task once each time the vector goes from empty to non-empty; the hook may only schedule, never run callbacks. `_destroy` runs the still pending callbacks so each fires exactly once. A blocking function invokes interface methods directly on the calling thread, a `_cb` function queues them; callbacks fired by Rust background tasks (delivery callbacks) are always queued. Once a callback finishes it runs `__set_callback_result` on the client to set the return value. The Rust task corresponding to that callback is then completed with the returned value.
    - Generic types: every time there's a generic argument it'll be replaced by a void* when it's used. Key and value serializers and deserializers are interfaces; when `NULL` is passed the `void*` is a `kafka_Bytes_t *`. Helpers standing for `java.util` types carry no package segment: `kafka_List_t`, `kafka_Map_t`, `kafka_Bytes_t`.
    - Serde interfaces: a C serializer or deserializer is asynchronous only. It is registered through `kafka_common_serialization_Serializer_new_async(self_, serialize, serialize_with_headers, configure, close)` / `kafka_common_serialization_Deserializer_new_async(self_, deserialize, deserialize_with_headers, deserialize_with_headers_bytes, configure, close)`, the first pointer required and the others `NULL` for the Java default; there is no synchronous constructor. Each method returns `void`, takes a trailing `int64_t callback_id` and reports through the handle's own `kafka_common_serialization_<Serde>__set_callback_result(self, callback_id, result, error)` (`error` `NULL` on success, else owned and taken over), from any thread, during the call or later; its arguments stay valid until it reports. `<Serde>__is_async` answers 1 for a C implementation and 0 for a built-in class's view, which completes within the call. The headers a `*_with_headers*` method receives are the record's own, not a copy, valid until the report: a mutable `kafka_common_header_internals_RecordHeaders_t *`, for a serializer as for a deserializer, which may add or remove headers as Java's may, the record carrying what they hold when it reports.
    - Nested types: `ClassA.ClassB` -> `package_prefix_ClassA_ClassB_t`
    - Static methods: `ClassA::static_method_a(a,b,c)` -> `package_prefix_ClassA_static_method_a(a,b,c)`
    - Instance methods: `a.instance_method_a(a,b,c)` -> `package_prefix_ClassA_instance_method_a(package_prefix_ClassA_t *self,a,b,c)`
5. **Tests**: Keep the same tests, after translating a class, also translate and run all its corresponding tests.
6. **Comments and documentation**: Keep similar comments as the Java source,
translate javadoc to rustdoc. Never change the contract of public API
  - all parameters, returns values, errors and panics must be documented. Copy them from Java when applicable
  - contract must be clearly documented. Copy it from Java when applicable
  - any additional Rust consideration MUST be in a dedicated "Translation notes" section, after the original documentation
  - total size of the docstring must not exceed 150% of the Java size, non including tags if they're missing in Java. In case the Java one is missing the documentation entirely, the Rust one should be complete but not verbose and doesn't contain "Translation notes"
  - when contract isn't the same the agent MUST add a WARNING to the Rust docstring and the linter MUST fail when finding it
  - any contract change MUST the validated and accepted by listing it in a .md file in `design/current` before changing the documentation and adding an exclusion
  - NEVER reference Java file lines, it's allowed to reference members of classes with their fully qualified class name
  - linter must enforce for public API documentation: parameters are documented, return value is documented, at least the javadoc errors are documented. Size should be validated following previous rule. It should fail it the agent annotated the docstring with a WARNING because of different contract
7. **Completeness**: Don't leave any TODO or FIXME — finish everything that should be done. If a Java code path is not yet implemented, fail the affected records/operations with an appropriate `Error` — silently completing or hanging futures is worse than an explicit error.
8. **Scripts**: Use xtask Rust programs instead of shell scripts
9. **License**: All translated code, except GPL with CPE from OpenJDK, includes the Apache 2.0 license header.
    Copyright holder for Apache licensed code is Confluent Inc.
10. **Non-blocking IO**: Use non-blocking IO (Tokio) with a single Selector for multiple TCP connections, as with Java Selector class.
11. **Concurrency**: 
    1. If a method is blocking in Java it should async in Rust
    2. Translate callbacks you find in Java client to code that is executed 
       after awaiting the corresponding call in Rust.
    3. In case the original method isn't blocking to await the callback response (for example awaiting a CompletableFuture), use Tokio `task::spawn` to create a coroutine that is detached from current flow.
    4. When Java uses `thread.join()` or `Future.get()` to block until completion, the Rust translation must actually `.await` the corresponding handle — setting a flag or dropping a channel is not equivalent to joining.
    5. Translating a Java callback to async does not eliminate the callback obligation. If Java guarantees exactly-once callback invocation per record at a specific lifecycle point (e.g. `completeFutureAndFireCallbacks`), the Rust translation must invoke the equivalent at the same point — not defer it or silently drop it.
    6. **Tokio-specific pitfalls** (no Java equivalent — Java threads do not have cancellation semantics):
       - `tokio::select!` cancels the losing branch's future mid-execution. Never put operations with side effects (incrementing a counter, sending on a channel, writing to a buffer) inside a `select!` arm unless the future is cancellation-safe. Use `biased;` when ordering matters.
       - Holding a `MutexGuard` across an `.await` point deadlocks the async runtime — always drop locks before awaiting.
    7. About naming, whenever we're talking about a "thread" in Java let's use the term "task" in Rust. E.g. in log messages.
12. **Error handling**: follow [Rust guidelines](https://doc.rust-lang.org/book/ch09-03-to-panic-or-not-to-panic.html) for error handling.
    1. Avoid `panic` for public API, use it only if there's no way to recover from a particular error, such as an OOM or a
       `ArithmeticException` like division by zero.
    2. Return a `Result` when Java code throws an exception even if unchecked but recoverable.
    3. **The base error type is `Error`** (`common::Error`) — the single type every
       fallible API returns. It is a flat enum with no Java counterpart: Rust cannot
       express Java's exception hierarchy, so one enum holds both `KafkaException`'s
       subclasses and the generic `java.lang` / `java.util` runtime exceptions that
       sit beside it. Java's `KafkaException` base class maps to the `KafkaError`
       struct (error code + optional message), embedded in each specific error
       struct.
    4. Because the hierarchy is flattened, every class in
       Java's error hierarchy MUST be recoverable as a predicate on `Error`, named
       `is_` + the class name snake_cased with the Exception suffix replaced by
       `Error` (§2). The `_error` suffix is applied uniformly — no exceptions, so
       the name is derivable from the Java class without judgement:

       | Java class                  | predicate                      |
       |-----------------------------|--------------------------------|
       | `KafkaException`            | `is_kafka_error()`             |
       | `ApiException`              | `is_api_error()`               |
       | `RetriableException`        | `is_retriable_error()`         |
       | `RefreshRetriableException` | `is_refresh_retriable_error()` |
       | `InvalidMetadataException`  | `is_invalid_metadata_error()`  |
       | `AuthenticationException`   | `is_authentication_error()`    |
       | `AuthorizationException`    | `is_authorization_error()`     |

       These predicates encode Java's `extends` chain, so the family contains
       all Java subclasses. A Java *static* that classifies an exception is
       NOT a predicate on `Error` and MUST NOT be added to this trait — it is
       translated as a free function in the module matching its Java home, taking
       `&Error`. The one such case is fatality: `RequestUtils.isFatalException`
       becomes `common::requests::request_utils::is_fatal_error(&Error)`, whose
       body mirrors the Java `instanceof` chain (delegating to
       `is_authentication_error` / `is_authorization_error` for the two base
       classes, matching variants for the standalone ones). It is deliberately
       NOT `Error::is_fatal_error`: fatality is not a property of an exception's
       *type* — the same class is fatal in one context and recoverable in another
       (Streams' `RecordCollectorImpl.isFatalException` and
       `TransactionManager`'s `FATAL_ERROR` state use entirely different notions),
       so it does not belong in the `extends`-encoding trait. Java itself keeps it
       a static with a single caller (`AdminMetadataManager`); the translation
       mirrors that shape. Being in an API that is not public 
       `common::requests::request_utils::is_fatal_error` is not exposed in C FFI.

       Leaf classes get a predicate too (§3): every `Error` variant has its own
       *class predicate*, named the same way after its payload type
       (`TopicExistsError` -> `is_topic_exists_error`, `InvalidRegularExpression`
       -> `is_invalid_regular_expression_error`), meaning Java's `instanceof` —
       true for the class and for every class that extends it. Users classify
       with these, not by matching the variant or comparing the code: a subclass
       a later Java release adds becomes a new variant that a `matches!` misses,
       while its payload answers `true` to its parent's predicate. So every
       predicate, leaf or intermediate, is an `ErrorHierarchy` method the payloads
       override — never an inherent `matches!` — with a `Box<T>` forwarder and a
       UFCS forwarder on `Error`. `cargo xtask lint-custom`
       (`check-error-predicate`) enforces each piece, and
       `ffi_every_class_has_its_own_predicate` checks every class predicate
       against one instance of every class. The crate's own code may still match
       variants internally.

       Each predicate additionally MUST:
         - document the exact set of variants it covers and cite the Java class it
           translates, because a flattened enum gives the reader no other way to
           see the hierarchy;
         - be covered by a test asserting BOTH directions over every error code
           against the Java `extends` chain (the precedent is `errors.rs`'s
           `test_retriable_errors_match_java_hierarchy`) — a sampled test cannot
           catch a code wrongly added to, or missing from, the set;
         - state its polarity relative to its siblings. These predicates are NOT
           complements of one another: `Serialization` and `Wakeup` are
           `KafkaException`s that are not `ApiException`s, so they answer `true` to
           `is_kafka_error()` and `false` to `is_api_error()`.
    5. **Panics policy.** A Java throw that only checks a programming precondition the
       caller can avoid by reading the signature (a guarded getter on a closed consumer,
       `group_metadata()` without `group.id`, a violated argument precondition such as
       `MetricConfig.samples(0)`) stays a Rust panic with Java's message, documented
       under `# Panics`; its C export keeps its shape (a `void` stays `void`). A runtime
       failure the caller cannot rule out is a `Result` (12.2). At the C boundary
       `#[ffi_guard]` catches the panic and reports it as an `IllegalStateError` whose
       message begins `Rust panic caught at the FFI boundary in <function>`, stored in
       `out_err` by a fallible function or an `_err` twin and delivered by a `_cb` twin's
       completion (`rust/src/ffi/common.rs` `panic_error`). `consumer-threading.md` §1
       and DoD #11 apply this policy to the consumer's guarded getters.
13. **Language-related optimizations**: When the memory can be kept on the stack even if Java code creates a new object, keep it on the stack. On hot paths (send path, batch drain, wire framing, per-record processing), also account for costs Java's JIT/GC masks but Rust makes explicit:
    - Identifiers cloned on every message (topic names, client IDs): prefer `Arc<str>` over `String` to make clones cheap
    - A single numeric field shared across tasks: prefer `AtomicI64`/`AtomicU64` over `Mutex<i64>` to avoid lock contention
    - Hot-path async dispatch: avoid `Pin<Box<dyn Future>>` per call — prefer concrete `async fn` return types or generic dispatch
    - Per-message `tokio::spawn` on the send path: avoid — use a shared completion task with a channel instead

    **"Hot path" definition**: per-record / per-message dispatch (send-path record build, batch drain, deserialize/serialize, wire framing). This does **not** include per-RPC or per-batch top-level API surfaces (e.g. the `Producer` / `Consumer` dispatch trait used at `send()` / `poll()` granularity) — there, one `Pin<Box<dyn Future>>` per call is amortized over many records and is negligible. `#[async_trait]` is acceptable for those top-level surfaces.

    Outside hot paths, prefer the simpler type (`String`, `Mutex`) unless profiling shows otherwise.
14. **Parameters and return values of public API**: Accept the most general borrowed form for input parameters. Borrow immutably, and return immutable values.
    Return a borrowed reference in case the data is still owned by the original struct (getter for example).
    When ownership is transferred to the caller prefer returning the struct (making use of RVO) over Box or Rc or Arc.
    Don't copy byte arrays holding the key, value or headers passed to ProduceRecord or received in ConsumeRecord. This zero-copy requirement extends through the entire write path: serialized bytes must be written directly into the batch buffer (no intermediate buffer), batch finalization must not copy already-serialized bytes, and wire sends must use vectored I/O (`IoSlice` / `write_vectored`) so the framing header and payload are sent without assembling a single contiguous buffer. On the receive path, the symmetric rule applies: fetched bytes are owned by one buffer in `CompletedFetch`, every downstream type borrows slices from it, and the `Deserializer<T>` trait (`rust/src/common/serialization/deserializer.rs`) is async, its methods returning `impl Future + Send` (no `#[async_trait]`), with the sealed dyn-compatible `DynDeserializer<T>` companion, whose methods return an `InlineFuture` so a call through `dyn` boxes no future per record; it takes `data: &[u8]` (plus the KIP-863 `deserialize_with_headers_bytes` overload taking `&Bytes`), borrowed from the fetch buffer — see `consumer-threading.md` §27.
15. **Consumer-specific rules**: see [consumer-threading.md](../.claude/rules/consumer-threading.md) for `AsyncKafkaConsumer` API shape, background-task design, `wakeup()` cancellation, `SubscriptionState` ownership, group-protocol scope, receive-path zero-copy, and `ConsumerRebalanceListener` invocation thread. These rules supplement #10/#11/#13/#14 inside the consumer module.
    Admin-client rules are in [admin-client.md](../.claude/rules/admin-client.md), and producer and transaction rules in [producer-transactions.md](../.claude/rules/producer-transactions.md); read them before changing code they govern outside their `paths:`.
