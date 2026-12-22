# JavaScript producer: decisions log

What was decided while aligning and completing the JavaScript producer (PRs #312 and #333), and while building the
admin client (its own PR, stacked on #312: entries 36 to 54), the consumer (entry 55) and the transactions (entries 56
to 61), why, and where each decision is recorded. The rules are `javascript/CLAUDE.md` "JavaScript Binding Conventions" from PR #327, checked against
`05abb9564`. The plan is `PLAN-producer-completion.md` in this folder. `javascript/CLAUDE.md` holds the binding's own
rules and readings. Newest entries are at the end; dates are in IST.

## How rules are read

1. **The rules come from PR #327's head**, never from a branch's copy of `CLAUDE.md` (2026-11-13). PR #327 is still
   open and still changing, and the 2026-11-12 plan was wrong because it read a stale copy. Fetch
   `origin/kraina-js-claude-rules` and diff it before planning or quoting a rule.
2. **A gap is first checked against a similar decided case** (2026-11-14). The same rule applies there, from the JS
   conventions, the Python conventions they defer to ("as in Python"), or root §2/§3/§4.
3. **Terms for things that stop work.** The rules use these:
   - **stop and ask:** a "Not decided yet" row;
   - **no row:** a type or FFI shape missing from its table;
   - **Future improvements:** never built;
   - **left out:** no FFI entry point, so the member is listed in the docs.

   A **blocker** is only something that needs a C FFI or Rust core change.
4. **A conflict between two rules of the JS conventions** is implemented as the JS conventions' text reads, then marked **(conventions conflict)** in
   `javascript/CLAUDE.md` for the rule owner. The exception is text that, read literally, breaks the client (see
   decisions 16 and 33) or misdescribes what the client does (see decision 27): there the code and docs follow Java and
   the core, and the mark stays.

## Structure

5. **Phases.** Phase A aligns PR #312's existing producer with the rules, and Phase B completes the producer in PR #333.
   Moved from A to B because they need serializers: the string-key `TypeError` (A6) and the null binding (part of A16).
6. **Tooling at the top of the stack** (2026-11-15). Jest, TypeDoc, the docs lint, Prettier and publint (A13/A14) land
   on PR #333, not PR #312. Moving every test to Jest and a repo-wide format on #312 would conflict with almost every
   file #333 changes. Both PRs land together.

## Buffers, zero copy and workers

7. **Zero copy on produce (Q21).** The binding borrows the app's key and value Buffers (a serializer's output and a
   `SharedArrayBuffer` included) with a reference, released at the hand-over.
   - **How the core takes the bytes:**
     - It copies them into the batch buffer when it registers the record: the FFI's `BytesPassthrough`, the
       accumulator's `append` and `DefaultRecord::write_to` (`rust/src/ffi/producer/kafka_producer.rs`,
       `rust/src/common/record/internal/memory_records_builder.rs`).
     - A queued record holds only a pointer (`GenericValue`) until then.
     - So once `send()` settles, the core has its own copy.
   - **Misuse is documented, not guarded.** Writing to, transferring or resizing a Buffer before `send()` settles is
     covered by the rule's docs text. Customers make a new Buffer per record; the owner discussed this with Emanuele
     (2026-11-13).
8. **Pinning.** Node-API's reference keeps a borrowed Buffer alive while the binding holds it, and Node never moves its
   bytes. What a reference can't do is outlive the worker's heap when the worker ends. Only V8's C++ API could hold the
   memory itself, which would tie the addon to one Node major version, so it isn't used.
9. **Workers.**
   - The preview doesn't support clients in worker threads (Q16, Q21); the docs say so, and the binding has no check.
   - Why JS differs from .NET: a .NET thread owns only its stack, and a pinned array lives on the shared heap. A Node
     worker owns its own heap, and Node frees it when the worker ends.
   - `worker.terminate()`, a `process.exit()` elsewhere in the worker, or an uncaught error can end a worker while an
     awaited `send()` is still pending. The process and the core keep running, so the core could read freed memory.
   - The cleanup hook that would prevent it is a Future improvement, needing FFI changes for all three clients.
10. **The debug check for borrowed Buffers** is a Future improvement. It isn't built.

## Readings by analogy (2026-11-14)

11. **Java's types and fields:**
    - A Java array taken is any iterable, as a `List` taken is.
    - A Java public mutable field becomes a setter only (`setSendException`), as Python's rule does for the same
      `MockProducer` field.
    - `metrics()` returns a snapshot, as Python's does. Java's view is live; that is a recorded deviation.
      Superseded by the team's later decision: `metrics()` is Java's live view, its metrics measured when read,
      as .NET's is; the mock keeps Java's `mockMetrics` map, which `setMockMetrics` fills.
12. **Checks and test runner:**
    - The NUL-byte refusal on strings that cross as C strings stays. It is a run-time type check TypeScript can't
      enforce, and Python's marshaling layer does the same.
    - Every test moves to Jest, the rule linter's tests included.
13. **Signatures:**
    - An enum's `toString()` follows Java's override (`SslClientAuth`), and `toJSON()` stays the constant's name.
    - A `null` key or value binds `never` through extra signatures, one per null combination, as Python's Binding rule
      adds a stub per combination.
14. **"Callers await what the client returns"** (`javascript/CLAUDE.md`, 2026-11-13). A finding that needs a caller
    who doesn't await is not a bug of the client. What the rules promise without `await` is still tested: a delivery
    future need not be awaited, sends can be awaited together, and a callback's Promise is awaited.

## Producer details

15. **Record futures wait on the core's future** (A7). `get()` uses `get_cb` and `get({ timeout })` uses
    `get_with_timeout_cb`; there is no per-record finalizer.
    - The A/B against the base is about 2% below on send throughput (−1.9% median, −2.4% mean), with GC time unchanged.
      Accepted.
    - A timed get's message is the core's text, a deviation that goes when the core uses Java's text.
16. **Serde config keys (Q53).** A key a serde config function reads is left out of the core's config only when the core
    doesn't know it, such as `schema.registry.url`. Read literally, the JS conventions would drop `bootstrap.servers` as well,
    but Java only marks read keys as used. Marked (conventions conflict).
    - Deviations: the function gets no computed `client.id`, and configured serializers run before the core checks
      the config.
    - **Superseded on 2026-11-25** by the rules' owner's rule (JS conventions, Serialization, Q53): every setting
      reaches the producer, the keys a serde config function reads included, and the core lists the ones it doesn't
      use, such as `schema.registry.url`, a deviation from Java's `originals()`. The generated producer key list goes.
      The (conventions conflict) mark stays, for another conflict: the Configuration rule still says the keys a serde
      config function reads don't reach the core. The code follows Serialization, the later rule written for this
      case, and `javascript/CLAUDE.md` proposes the Configuration wording.
17. **Serializer factories:**
    - `stringSerializer()` is built: the Types rule names it. The rest of the factory list stays parked.
    - It matches Java byte for byte for Java's six standard charsets.
    - Any other charset name throws Java's `SerializationError("Unsupported encoding <name>")`, as a deviation.
18. **`MockProducer` wraps the FFI's mock (Q62).**
    - The partitioner is never called, because Java's `send()` doesn't call it with `Cluster.empty()`
      (`MockProducer.java:311-318`), and the `Cluster` form is left out (Q30).
    - A `null` serializer means bytes.
    - A mock keeps Node running until `close()`.
    - The core's mock completes every record in `flush()` and completes a future after a throwing callback. Both are
      recorded as deviations; the callback's error still comes out of the completing call.
19. **Metrics:**
    - `KafkaMetric.config(MetricConfig)`, the setter, is left out (Q30).
    - `MetricName` keeps a `Map` argument by reference, as Java does; a plain object is read into a new `Map`.
    - `setMockMetrics` is left out: the FFI has no `KafkaMetric` constructor (entry 26).
20. **Error payloads:**
    - Every public type the errors reach is translated (`TimestampType`, `OffsetAndMetadata`,
      `RecordDeserializationError.DeserializationExceptionOrigin`). Q30 says untranslated types appear only in
      `MockProducer` and `KafkaMetric`.
    - `TopicPartitionMap` and `TopicPartitionSet` accept `null`, as Java's collections do.

## Headers (A8, decided by the owner 2026-11-15)

21. **Option 1: copy while the `Headers` can still change.** The JS conventions' row is still parked ("How a `Header` from a
    `Headers` that can still change … stays valid", Q31), so the rule's text needs this decision added by its owner.
    - **Superseded on 2026-11-24** by the rules' owner's rule (JS conventions, Serialization, Q31), which settles the
      three parked header rows: `Headers` and `RecordHeader` are plain TypeScript classes holding their own data, and
      the core gets a copy of the headers only at `send()`, so a `Header` read stays valid as Java's does without any
      copy or view. The wrapping below, its copies and views, the shared empty handles and their counts are gone;
      `native/headers.c` keeps only the send-time copy (`javascript/CLAUDE.md`, "Java shape, JS idiom").
    - **The rule:** in JavaScript, `Headers` and `Header` wrap the FFI's `RecordHeaders` and `RecordHeader`. This is
      js-only; Python and .NET keep plain headers and build the native ones at the send boundary. The reasons are that
      the core holds the headers and enforces read-only after `send()`, and a consumed record's header values stay
      Buffers over the fetched bytes.
    - **The problem:** `lastHeader()`, `headers()` and `toArray()` hand out a `Header` over a borrowed view into the
      native list. That view is valid only until the `Headers` next changes, while Java's `Header` stays valid.

      ```js
      const h = headers.lastHeader('trace');
      headers.add('span', bytes);   // the native list may move
      h.value();                    // could read freed memory
      ```

      Java allows this, so it isn't misuse. Only a `Headers` that can still change is affected: an app's own `Headers`
      before `send()`. A consumed record's headers, and a `Headers` sealed by `send()`, never change, but the FFI
      still frees a handle's views on every mutating call (`add_*`, `remove`), a refused one included, as its module
      docs say ("until the next mutating call on the same handle"). So the binding never makes such a call on read-only
      headers (below).
    - **The decision:** a `Header` handed out from a changeable `Headers` is the binding's own copy of that header's key
      and value. A read-only `Headers` hands out views. This needs no core change, and the `Header` stays valid as Java's
      does. The alternative, an FFI that hands out headers that stay valid, would be a core change.
    - **Zero copy holds:** the rule covers record keys and values. Header values are always copied on produce ("the C
      API has no borrowed form for them"), and `add()` copies already. The extra copy happens only when an app reads a
      header back before sending. The consume side stays zero copy.
    - **Python and .NET** have no such problem, because neither wraps the FFI. Python's `Header`/`Headers` are Python
      objects; a consumed value is a memoryview into the fetched batch. .NET's are a managed `List<Header>` with owned
      `byte[]` values, and consumed headers are copies.
    - **Implementation notes (A8):**
      - `native/headers.c` wraps each `RecordHeaders` and `RecordHeader` in a type-tagged, `napi_wrap`ed object over a
        refcounted box, so the handle is destroyed once, on the JS thread, when its last reference goes. A view's box
        holds a reference on its `RecordHeaders`' box, and a value `Buffer` (`napi_create_external_buffer` over
        `kafka_common_header_Header_value`'s bytes) holds one on its header's box, so no JS object references another
        through a strong `napi_ref` that the GC could never collect. Where the runtime refuses external buffers, the
        value is copied.
      - The addon picks copy or view from `RecordHeaders_is_read_only`, inside `lastHeader`, `headers(key)`,
        `toArray()` and iteration (`RecordHeaders`' `last_header`, `headers`, `to_array` and `iter` getters). A copy
        is `RecordHeader_new_err` over the borrowed header's key and value.
      - A `Headers` that never held a header has no `RecordHeaders` of its own: it reads one shared empty one, and
        sealing it gives it one shared empty read-only one, so every `ProducerRecord` without headers (the common
        case) still makes no native object for them. The first `add` makes its own.
      - `send()` seals the record's headers with `RecordHeaders_set_read_only` once the serializers have run, and
        hands their handle to `ProducerRecordOptionsBuilder_set_headers`, which copies it; the rebuild from
        `[key, value]` pairs in `native/record.c` is gone.
      - A key crosses as `encodeLikeJava`'s bytes in a C string, so a NUL is refused when the header is made (it
        used to be at `send()`), and `key()` reads a lone surrogate back as `?`, where Java's `RecordHeader` keeps
        the `String` (a recorded deviation).
      - The core reports the null checks with Java's text (a null header, key or header key).
      - On read-only headers, `add` and `remove` go, with their arguments unchanged, to the shared empty read-only
        `RecordHeaders`, which hands out no view, so the core's error comes from a handle whose views nothing holds
        and the views the app holds stay valid, as Java's `Header` does after a refused change. It is a check of the
        binding's own (`javascript/CLAUDE.md`, boundary rule 1), which goes when the FFI keeps a handle's views
        across a refused call. A suggestion for the core team, not made here: the FFI could drop the views only once
        a mutation has succeeded (`HeadersInner::headers_mut` would stop clearing, and the three mutating functions
        would clear only on `Ok`), and its module docs would then say "until the next successful mutation".
        `set_read_only` already keeps them, so a record sent twice keeps its views.
      - Java's `remove` checks the read-only state before the key, the FFI the key first, so on read-only headers
        `remove(null)` is the FFI's `IllegalArgumentError` "key cannot be null." where Java's is
        `IllegalStateException` (a recorded deviation: root §4 has the FFI check a NULL argument first, and Q35 has the
        binding repeat no precondition; it goes when the FFI checks the read-only state first).
      - `headerStats()`, a test-only registration, counts the handles made and freed, the copies and the views.
        `test/unit/common/header/headers.test.js` proves the two cases of option 1 through it and, in a
        `--expose-gc` child under `MallocScribble`, that a view keeps its `Headers` alive, a value `Buffer` its
        `Header`, that the views of a sent record's headers stay valid through refused `add` and `remove` calls and a
        second send, and that every handle is freed exactly once.
      - Not built: a consumed record's `Headers`, over `kafka_consumer_ConsumerRecord_headers`, which comes with
        the consumer. The row on plain `[key, value]` pairs stays parked: `ProducerRecord` takes `Header`
        objects only, as before.

## The tests' type check (A14, 2026-11-15)

22. **`checkJs`, not ts-jest.** `tsc --strict` runs over the tests (Q67, Q74) as `make typecheck-tests`, with
    `test/tsconfig.json` (`allowJs`, `checkJs`, `noEmit`, the library's own strict settings, the package typed by
    `dist/`'s declarations). The tests stay JavaScript: jest-light-runner runs them in plain Node.js and transforms
    nothing, so ts-jest cannot run under it (Q66, as Critic 128 confirmed).
    - Scope: every test file, the ones under `test/` and the verifiable clients' under `verifiable_clients/test/`, of
      every JavaScript and TypeScript extension (`.js`, `.mjs`, `.cjs`, `.ts`, `.mts`, `.cts`; the script checks the
      config's `include` against its list). A declaration file there is refused, since `skipLibCheck` would skip it.
    - The files the tests require from elsewhere (`scripts/`, `grpc-server/`, the verifiable clients themselves, the
      undeclared `dist/internal/*.js`) are read but not failed on: they are not tests, and their own checks are the
      build and the linter's and the clients' tests. A path filter in the script draws that line. `// @ts-nocheck` in
      those files would draw it too, but edits files that are not tests (`dist/` is generated), and `checkJs: false`
      with a `// @ts-check` opt-in in each test lets a test that forgets the comment go unchecked; the filter checks
      every test file with no comment.
    - A call into `dist/internal/*.js` is typed by inference over the compiled JavaScript, so most such calls are not
      checked (implicit `any` parameters). The three that the tests needed typed take their signature from the
      source, `typeof import('../../../src/internal/throwable').create` and `...config').configEntries`, so they
      cannot drift from `src/`.
    - It runs in the sub-make that builds `dist/` (`javascript/`'s `test`, the root `test-javascript-unit`), not in
      `lint-javascript`: under `make -j` a second `build-ts` beside the tests would delete `dist/` while they read it.
23. **What `@ts-expect-error` marks.** Only a misuse `tsc` catches, with a reason naming the run-time check it reaches
    and which kind it is:
    - a wrong argument;
    - a `null` the types forbid by the nullability rule: Java only stores it, so the type is `T`, while the run time
      stores the `null` as Java does (`OffsetOutOfRangeError`'s partitions, `NoOffsetForPartitionError`'s partition,
      `RecordDeserializationError`'s `timestampType` and `headers`);
    - a class instance given bare to `KafkaFuture.completedFuture` or `getNow`: TypeScript cannot tell it from a plain
      object, which the run time reads as the options object, so the types take it by name, `{ value }`.

    A valid call is never marked. The ones the published types rejected were fixed in `src/`: the options forms of
    `TopicPartitionMap`, `TopicPartitionSet` and `MetricNameMap` (Q15, as `partitionsFor` declares both). The
    library-only members the tests reach go through `test/_internal.js`. `@ts-ignore` and `@ts-nocheck` are refused.
24. **Types narrowed by the check.** `TimestampType.forName` takes a `string` (Java gives a null name no meaning).
25. **Limits of `tsc`**, the misuses the tests make that it lets through, so they carry no directive:
    - number ranges and integers: a fractional or out-of-range partition, leader epoch or batch index, a timestamp or
      offset past 2^53 or 2^63, a negative offset, negative timeouts, `NaN` and `-Infinity`, a `Temporal.Duration` in
      months;
    - a key computed at run time (`{ [field]: null }` for `MetricName`, `{ [name]: undefined }` for `ProducerRecord`,
      the serde config keys) and an options object from `Object.create`;
    - a parameter typed `unknown`: the placeholders (`KafkaMetric`'s `valueProvider`, `config`, `time` as `null`) and
      the value of a `TopicPartitionMap` built empty (`set(tp, undefined)`);
    - an `any[]`, such as `new Array(1).fill(null)` for `Headers`;
    - a `string` where an iterable of strings is taken (`unauthorizedTopics: 'abc'`), a string being one;
    - `undefined` for an optional key (`send({ record, callback: undefined })`), which only
      `exactOptionalPropertyTypes` would refuse, one of the other `tsc` settings that stay parked (Q74);
    - `undefined` for a value whose type is a type variable, which binds it to `undefined`: `ProducerRecord`'s
      `value: undefined` (`ProducerRecord<never, undefined>`) and `KafkaFuture.completedFuture({ value: undefined })`.
      The run time refuses both. A constraint refusing `undefined` would refuse every unconstrained generic caller as
      well, `<V>(x: V) => KafkaFuture.completedFuture({ value: x })`, the form the TSDoc tells generic code to use, so
      the types stay unconstrained, and `test/typing/usage.ts` pins that generic form;
    - config contents, which the core checks (Q52, Q54): a value of the wrong type (`'linger.ms': true`,
      `'batch.size': 42.5`, `acks: 5`), a missing `bootstrap.servers`, `{ configs: null }` read as a config map, and a
      NUL in a config key or value, a topic or a header key.

## Nothing left blocked on the core (2026-11-17)

26. **`QuotaViolationError.metric()` from the core** is built as the .NET client builds it: a `KafkaMetric` whose
    `MetricName` is the view's (`kafka_common_QuotaViolationError_metric_name`: name, group, description, tags) and
    whose value is the error's `value`, the value Java's `Sensor.checkQuotas` measured, measurable as Java's quota
    metric always is. Python keeps only the name and the group, behind a value that is not measurable, so the JS
    metric is the closer to Java's. With no name from the view it has an empty one, as .NET's. `metric()` is typed `KafkaMetric`. The items still left out match the
    other bindings: `setMockMetrics` is left out as in .NET, whose mock also wraps the FFI's, and
    `CorrelationIdMismatchError`'s ids are `-1` in all three. The core issues the producer's tests found are listed in entry
    31; the worker cleanup hook stays a Future improvement.

## Calls from inside a send callback (2026-11-17)

27. **`close()` from inside a send callback** closes at once, as Java's `KafkaProducer.close` documents and the core
    does (a logged warning, then `close(0)`, the records still pending failing with "Producer is closed
    forcefully."); only `flush()` is refused there. The JS conventions' Q46 says the core refuses these calls before the callback's
    first `await`, and that awaiting a later record's future waits for that same callback. In the core each record's
    future waits only for its own callback's report, so a later record's future completes while the callback is
    still pending; only the callback's own record's future waits for it, and the docs name that one. Both are a
    **(conventions conflict)** marked in `javascript/CLAUDE.md`, the docs following Java and the core (entry 4's exception
    for text that, read literally, misdescribes what the client does). The second no longer holds since entry 34:
    callbacks run one at a time, so a later record's future completes only after its own callback, which waits for
    this one, as Q46 says; the docs name both futures, and only the first conflict stays marked. Since entry 55 the
    binding answers `flush()` and `close()` itself in every callback of the producer, before or after its first
    `await`: `close()` resolves at once, its warning going to `process.emitWarning`.
    this one, as Q46 says; the docs name both futures, and only the first conflict stays marked.
    **Superseded on 2026-11-30** by the rules' owner's rule (JS conventions, Threads and callbacks, Q46): each send
    callback the core delivers runs under an `AsyncLocalStorage` mark naming its producer until it has reported, so
    `flush()` is refused and `close()` resolves at once and closes with a zero timeout after the callback's first
    `await` too. The (conventions conflict) mark goes.

## Java's configuration tests through the constructor (2026-11-18)

28. **`SaslConfigsTest` is ported through `new KafkaProducer`**, a reading by analogy (entry 2) with how
    `test/unit/producer/producer_config.test.js` ports `ProducerConfigTest`'s rejected values. Java's tests parse a
    `ConfigDef` built by `SaslConfigs.addClientSaslSupport`, which is not translated (Scope: the `ConfigDef`
    machinery), but the core's `ProducerConfig` defines the same four `sasl.login.refresh.*` keys with Java's ranges
    and checks them when the producer is built, so the ten tests of valid and refused values are observable with
    Java's `ConfigDef.Range` messages (decided by the Manager, 2026-11-18). The skip reason "the ConfigDef machinery"
    no longer applies to them; `testSaslLoginRefreshDefaults` stays skipped, as it reads parsed values no getter
    exposes. `ProducerConfigTest.testUpperboundCheckOfEnableIdempotence` is ported the same way: the constructor
    reaches the core's post-processing.

## Serializer errors in send() (decided by the owner, 2026-11-18)

29. **`KafkaProducer.send()` answers a serializer's throw as Java's `KafkaProducer#doSend` does**, whether the key or
    the value serializer throws or its Promise rejects:
    - an `ApiError` (Java's `catch (ApiException e)`) does not reject `send()`: the callback runs once, inside the call,
      with Java's failure metadata, `new RecordMetadata(appendCallbacks.topicPartition(), -1, -1,
      RecordBatch.NO_TIMESTAMP, -1, -1)` (the record's topic and its partition, or -1 before partitioning, as
      `KafkaProducer.AppendCallbacks#topicPartition` gives it), and `send()` resolves to a done future failed with the
      error, Java's `FutureFailure`. What that callback throws, or its Promise rejects with, rejects `send()`, as
      Java's `onCompletion` throws out of `doSend`'s catch;
    - a `TypeError`, the JavaScript form of Java's `ClassCastException`, rejects as a `SerializationError` with
      Java's message, "Can't convert key of class <class> to class <serializer> specified in key.serializer" (or
      `value`), the `TypeError` its `cause`. The classes are spelled as JavaScript names them: the value's constructor
      (`Buffer`), a primitive's wrapper (`String`), `null` for null, the serializer's class, or a built-in's factory
      (`stringSerializer`), a recorded deviation from Java's fully qualified names (and Java's null key throws
      `NullPointerException` there);
    - any other error rejects as it is, as Java rethrows it.

    No failure `send()` reports, a serializer's included, is counted in `record-error-rate` or `record-error-total`,
    which Java's `doSend` records for an `ApiException` or a `KafkaException` (a deviation with two causes: the core's
    `send()` records no error in that sensor, which goes when the core records them, entry 31; and a serializer's
    failure is answered in JavaScript, before the core, so the binding would have to count it, which it cannot today:
    the FFI hands out only an unmodifiable live view of the producer's metrics, never its `errors` sensor, and the
    binding gives the core no serializer. That part goes when the FFI can record a send failure on the producer, or the core runs the
    serializers). `MockProducer` keeps passing every serializer error out raw, as Java's
    `MockProducer#send` serializes with no `try`. `PlaintextProducerSendTest.testWrongSerializer` is ported. The .NET
    binding answers a synchronous callback the same way (`PublicProducerSerializerFailureTests`); for an async
    callback, .NET's async producer completes the send's first stage at once, fails the future once the callback
    ends, and keeps a faulted async callback out of the send, where this binding awaits the callback's Promise and
    rejects `send()` with its rejection, as Java's `onCompletion` throwing out of `send()`. Python passes the error
    through. A throw or rejection from that callback rejecting `send()` departs from the JS conventions' "the producer logs a
    send callback's error", which describes the paths the core runs; it is a **(conventions conflict)** marked in
    `javascript/CLAUDE.md` (entry 4). **Superseded on 2026-11-25** by the rules' owner's rule (JS conventions,
    Threads and callbacks, Q47): `send()` rejects with that callback's error instead of the producer logging it, so
    the mark goes.

## MockProducer callback rejections (decided by the owner, 2026-11-18)

30. **A rejected callback Promise is the callback's error on `MockProducer`, as a synchronous throw is**, restoring
    the design accepted earlier for the TypeScript mock: `send()` with `autoComplete` and `flush()` reject
    with it; `completeNext()` and `errorNext()`, being synchronous, keep it in a FIFO, and the next `send()`,
    `flush()` or `close()` raises the oldest, once (a deviation, as Python's `AsyncMockProducer`); no kept error is
    lost; `flush()` and `close()` (and `[Symbol.asyncDispose]`) wait for every callback Promise already started
    (`allSettled` semantics), then raise the oldest kept error, `flush()` flushing first even with a kept error.
    Nothing is logged. Only the record's own `send()` gets its callback's error: with `autoComplete` a record's
    callback is its own `send()`'s whichever drain runs it, so a nested `send()`, or a `send()` that drains a pending
    `flush()`'s callbacks, leaves their errors to their own calls. The callback queue does not nest, so with
    `autoComplete` a `send()` made from a callback's synchronous part has its callback run by the outer drain once that callback returns, and
    waits for it before it settles, rejecting with its error, as Java's nested `send()` throws it (a deviation: Java runs
    the callback inside the nested `send()`; it goes when a drain started inside a drain runs the callbacks); a `completeNext()`
    or `errorNext()` made there cannot wait, so the next record's throw comes out of the outer completing call (a
    deviation). A `close()` from one of the mock's callbacks, before its first `await`, skips the wait, as Python's
    `AsyncMockProducer`; after it the core's close waits for that callback's report, and a `flush()` from a callback
    does too, unless a flush error is set, which it rejects with at once, so a callback that awaits either otherwise
    never settles (`KafkaProducer` refuses a `flush()` made before the
    first `await`; Java's mock makes no such check). Java's mock calls `onCompletion`
    with no `try` (`MockProducer.Completion#complete`), so its error propagates and the record's future stays
    incomplete; here the core's mock completes the future once the Promise settled, the deviation already recorded
    for a throw, which now covers this case too. Since entry 34 the mock's callbacks run one at a time too, and these
    rules hold with it: a callback that waits for its turn runs after `completeNext()` or `errorNext()` returned, so
    what it throws goes to the FIFO, as a rejection does; `flush()` and `close()` also wait for the callbacks waiting
    for their turn; and a `send()` nested in a callback, settling after its own callback, never settles when that
    callback awaits it.

## Core issues (2026-11-18)

31. **Two divergences of the core's producer from Java's**, found by the ported tests. Each is a core change, so a
    blocker by entry 3, and is handed to the core team; neither is fixed in this PR:
    - **`buffer-exhausted-total` counts 3 for one dropped send, where Java counts 1.** The FFI's `send_cb` runs the
      core's non-waiting `try_send` on the calling thread, `submission_loop` runs it again, and then `send_waiter`
      runs the real wait with `max.block.ms`; each runs `BufferPool::allocate` and records one exhaustion, where
      Java's `BufferPool#awaitMemory` records once. The ported test is skipped; its skip is removed when the core
      records one exhaustion per dropped send (a `SendWait::Never` allocation not recording it, for example).
    - **`record-error-rate` and `record-error-total` count no failure of `send()`.** Java's `KafkaProducer#doSend`
      records the `errors` sensor for an `ApiException`, an `InterruptedException` or a `KafkaException`, a
      serializer's `SerializationException` included; the core's `KafkaProducer::do_send` records it for none. The
      client's deviation (`send()`'s TSDoc) goes, for the core's `send()` errors, when the core records them; a
      serializer's failure never reaches the core (the binding answers it in JavaScript, the core having no
      serializer), so it also needs an FFI entry that records a send failure on the producer, or the core running the
      serializers, entry 29.

## Generated code (decided by the owner, 2026-11-17)

32. **No generators beyond the error codes' and the config's.** The owner reads the rules' "Code is generated wherever
    it can be" as meant for the error codes. Those are generated, with the config constants and the producer's
    configuration keys (`cargo xtask generate-error-codes`). The JS conventions' text also calls the addon's C wrappers and
    `native_types.ts` (Q4), the class modules and their form tables generated. These stay hand-written, and Phase C,
    the plan's generators for them, is not built (`PLAN-producer-completion.md` §4). `javascript/CLAUDE.md`
    ("Generated files") records it as a permanent deviation from the JS conventions' wording.

## A call made on a closed client (2026-11-18)

33. **A call made on a closed client holds Node until its answer.** The JS conventions' Lifetime rule says the binding
    "calls `napi_unref_threadsafe_function` once `close()` has closed the client, so nothing is counted". Read
    literally, Node may exit from the first close completion on, so an answer the core queues after it is lost when
    nothing else holds Node: an awaited `close()`, `close(timeout)`, `[Symbol.asyncDispose]()`, `flush()` or
    `partitionsFor()` on a closed `KafkaProducer` or `MockProducer` never settled, the code after its `await` never
    ran and Node exited with code 0, and of two `close()` calls at once one was lost. That breaks the client: the
    rule's own reason ("this way no pending send or poll is cut off"), the JS conventions' "an async one rejects with it", and
    Java 4.4.0, whose calls all return there with the answers the core already gives. So the code follows the rule's
    intent, under entry 4's exception for text that, read literally, breaks the client:
    - the callback queue counts the client's `_cb` calls whose completion has not run yet, and `cbq_hold_update`
      holds Node while the client is open or a call waits (Node-API counts neither the reference nor the
      unreference, so the count is the binding's own);
    - every `_cb` call is counted, the sends' hand-overs, `partitions_for_cb` and the waits of a record's future
      included, and a `MockProducer` makes the same calls through the same view, so it needs nothing of its own;
    - `check-tsfn-lifetime` checks each count's begin and end, and the tests run each call in a child process with
      nothing else holding Node.

    No answer changes. It is marked **(conventions conflict)** in `javascript/CLAUDE.md` ("Threads and liveness"), with the
    wording proposed to the rules' owner: "…calls `napi_unref_threadsafe_function` once `close()` has closed the
    client and every call made on it has had its answer." The fix and its plan came with PR #312
    (`PLAN-close-liveness.md`). **Superseded on 2026-11-25** by the rules' owner's rule (JS conventions, Lifetime):
    the binding calls `napi_unref_threadsafe_function` only once every call has had its answer and counts the calls
    itself, so the mark goes. A closed client kept reachable while a call is pending stays the JS conventions' Future
    improvement (Q49).

## Callbacks one at a time (decided by the owner, 2026-11-18 and 2026-11-19)

34. **Send callbacks run one at a time, in completion order**, for Java parity, as Python's `AsyncProducer` and the
    .NET binding run them (owner's decision of 2026-11-18; the JS conventions leave it open). Java runs its
    delivery callbacks one after another on the producer's I/O thread, so a slow callback holds back the next. The
    addon (PR #312) keeps a callback the core delivers while another runs or its Promise is awaited in a run queue,
    with its `RecordMetadata` and error, and runs it once that Promise settled; the record's future still completes
    after its own callback, and `flush()` and `close()` wait for the callbacks waiting for their turn. On 2026-11-19
    the owner kept it with no core change and no binding-side mark of "inside a callback": a callback that waited for
    its turn runs from the settled Promise's continuation, outside the core's drain, so the core sees no callback
    running and it is as after its first `await`. Its `flush()` is not refused and its `close()` is not made
    `close(0)`, so one it awaits waits for that same callback; refusing them there stays the JS conventions' Future
    improvement. The docs say "before its first `await`" only of a callback the core runs in its drain. Superseded
    on 2026-11-30 by entry 55: the binding marks every callback the core delivers, waiting or not.
    `MockProducer` shares the producer's native layer, so its callbacks go through the same run queue (entry 30 says
    what changes there): a callback that waits for its turn runs after the `completeNext()` or `errorNext()` that
    completed its record returned, so its throw is kept as a rejection is, as Python's `AsyncMockProducer` keeps a
    callback task's error; the addon holds its function strongly from the moment it waits, so `clear()` leaves it to
    run, as Java's mock ran the callback of every record it completed; and with `autoComplete` a callback that awaits
    a `send()` it made never settles, the nested record's callback waiting for its turn behind it.
    **Superseded on 2026-11-30** by the rules' owner's rule (JS conventions, Threads and callbacks, Q46): there is now
    a binding-side mark, so a callback that waited for its turn has its `flush()` refused and its `close()` made
    `close(0)`, as a callback the core runs in its drain does; the measured cost is in `javascript/CLAUDE.md`
    ("Boundary rules", rule 5).

## No warning for a client never closed (decided by the owner, 2026-11-20)

35. **The producer's never-closed warning is removed, and the admin client gets none.** The warning counted the
    open producers and printed at `process` `'beforeExit'`, but an open producer keeps Node running (entry 33), so
    `'beforeExit'` never comes while one is open and the warning could never print. Kaushik's inline comment on
    "Q21: keeping Node running while work is pending" (Confluence, "JavaScript binding design decisions") reads
    "This case should not happen, because producer is alive", and the owner removed the dead code on 2026-11-20:
    the count, the `'beforeExit'` hook, the warning and its code `CONFLUENT_KAFKA_PRODUCER_NOT_CLOSED`, with their
    tests; the preview notice stays. The JS conventions' Lifetime sentence ("…runs until the process exits, with
    a warning") and their "Not decided yet" row on when and how that warning is logged describe a case that can't
    happen: marked **(conventions conflict)** in `javascript/CLAUDE.md` ("Threads and liveness") for the rules' owner.
    **Superseded on 2026-11-25** by the rules' owner's rule (JS conventions, Lifetime): nothing warns about a client
    that's never closed, and the "Not decided yet" row is gone, so the mark goes.

## An admin future's outcome after the call (decided by the owner, 2026-11-21)

36. **A `MockAdminClient` call's futures show their outcome on a later turn of the event loop, not when the call
    returns** *(deviation)*. Java's `MockAdminClient` completes every future before it returns, so a test can read
    `isDone()`, `isCompletedExceptionally()` and `getNow()` right after the call, and a `thenApply` / `whenComplete`
    registered then runs inside the registering call. Here the core's mock completes its futures inside the call, but
    `kafka_common_KafkaFuture_get_cb`, through which an admin future learns its outcome (its wait starts when its
    Result is made), answers even a completed future from a task it spawns on the core's runtime. That
    answer can reach the client's callback queue after the call returns, so draining the queue at the end of the call
    (as `MockProducer`'s pump does for its callbacks) races the task. A pump was built and measured: 5 of 20
    back-to-back `describeCluster()` calls were done at return. The JS rules forbid the blocking
    `kafka_common_KafkaFuture_get`, which Python uses to read a done future. `await get()` is unaffected; `isDone()`,
    `isCompletedExceptionally()` and `getNow()` show the outcome, and a `thenApply` / `whenComplete` registered
    right after the call runs, on a later turn, once the task answers (the binding runs the answer from its queue,
    never inside the call). The same holds for a `KafkaAdminClient` future
    the core fails at once (a call after `close()`, an unrepresentable topic name). Marked on `MockAdminClient` and
    on `KafkaFuture`'s `isDone()`, `isCompletedExceptionally()`, `getNow()`, `thenApply()` and `whenComplete()`. Goes when the core queues a completed future's answer before
    `get_cb` returns (a separate core PR); the binding then answers its queued callbacks once at the end of each
    call, as `MockProducer` does.

## The admin client (decided by the owner, 2026-11-20)

37. **The admin client is its own PR, stacked on #312**, on one branch, `dev/javascript-admin-client`. The removal of
    the producer's never-closed warning went on #312 (entry 35), so the admin PR holds only the admin work. The admin
    client gets no never-closed warning either (entry 35).
38. **A map keyed by a value class is a class of its own, one per key type, built as `TopicPartitionMap` is**
    *(js-only)*: `UuidMap` and `TopicPartitionReplicaMap` (`common`), `ConfigResourceMap` (`common/config`),
    `AclBindingMap` and `AclBindingFilterMap` (`common/acl`), `ClientQuotaEntityMap` (`common/quota`), and
    `MemberToRemoveSet` (`admin`), the set form, for `RemoveMembersFromConsumerGroupOptions`' members. JavaScript has
    no value equality for map keys (JS conventions, Class family, Q25). Each keys its entries by a string made from
    the fields its Java class's `equals` compares, keeps the original keys, and has `TopicPartitionMap`'s API. Where
    Java takes such a map, only its class is taken, and a plain `Map` is a `TypeError` with a hint. The seven names
    are invented names, which the JS conventions ask to list: they go to the rules' owner (entry 52), and a rename he asks
    for is a mechanical change before release.
39. **The admin data classes are the seven `*Description` classes**: `TopicDescription`, `ConsumerGroupDescription`,
    `ClassicGroupDescription`, `MemberDescription`, `TransactionDescription`, `LogDirDescription` and
    `UserScramCredentialsDescription` (JS conventions, Class family, Q9: the generator keeps the list). Their
    getters are frozen `readonly` fields, and a collection they hold is read-only. Every other admin class keeps
    Java's methods, and `PartitionInfo` stays as it is. Fields and methods meet inside one result
    (`description.partitions[0].leader().host`), so the README and the migration guide say which classes have
    fields. Naming the seven in the JS conventions' list goes to the rules' owner (entry 52).
40. **Each class's TSDoc is written with its code, and its wording reviewed once, after the code** (JS conventions,
    Documentation, Q64). The code reviews read the docs for their contract, not their wording.
41. **Tests run the way the review does: once per group of phases**, over all of the group's commits together, and
    the failures are fixed together, each fix a `fixup!` commit on its phase. Between commits the code is only
    compiled.
42. **The examples are tested by a JavaScript test**, `test/integration/admin_examples.test.js`, apart from the Rust
    tests: it runs each example as a user does (`node examples/admin/<rpc>.js …`) against the scratch broker of
    `make test-integration`. Since 2026-11-22 the examples, the producer's included, are also type-checked against
    the package's own types (`make typecheck-examples`) and linted with typescript-eslint's type-checked rules, so a
    wrong API call in an example fails a check (`javascript/CLAUDE.md`, "The rule linter").

## The admin client: settled by the rules or a decided case (2026-11-20)

43. **Values cross the FFI as the Python binding's rows say.** A value class a call takes crosses as a C handle built
    through its C constructor or builder, as the producer builds a `ProducerRecord`; a value class returned is read
    through its accessors into plain values, from which TypeScript builds the class, as the producer does for
    `PartitionInfo` and `Node`. A Result keeps its native result handle while it lives, as Python's `AdminResult`
    does: the futures it lends out stay valid until the Result and every future over them are gone.
44. **An admin future's wait starts when its Result is made.** `getNow()`, `isDone()`, `isCancelled()` and
    `isCompletedExceptionally()` are synchronous, and the binding calls no blocking C function (JS conventions,
    Futures and waiting), so the outcome must already be in JavaScript when the core completes the future, as
    Java's admin thread completes it. No Promise is made until a `get()` or `toCompletionStage()`, so a failed
    future nobody reads raises no unhandled rejection. A record's future keeps its lazy wait (entry 15). The
    outcome reaches JavaScript on a later turn of the event loop (entry 36).
45. **`MockAdminClient` stays public** (`.claude/rules/admin-client.md` §9, as in Rust, C, Python and .NET), and it
    wraps the FFI's mock (JS conventions, Implementation over the FFI, Q62). `AdminClient`, Java's abstract base
    class, is not translated, as in Python and .NET.
46. **The admin client's invented names follow decided patterns:** `AdminClientConfigs` (as `ProducerConfigs`), the
    admin client's `CloseArgs` (the `*Args` options types), `[Symbol.asyncDispose]` on both clients, and `toJSON()`
    on the value classes. They are listed in `lint-mapping.json`.
47. **An RPC after `close()` returns its Result, whose futures fail with the core's error.** The binding keeps no
    closed flag (JS conventions, Q61: "Python's deviations for the admin calls … don't carry over").
48. **A negative `close` timeout rejects with `IllegalArgumentError("The timeout cannot be negative.")`** on a
    `KafkaAdminClient`, Java's message, and the client stays open: a temporary check of the binding's, as the JS
    conventions now say (Signatures, from #327's `5f4732c10`), since the FFI's `close_timeout()` reads a negative value
    as zero (2026-11-30; it was read as zero until then). `MockAdminClient.close()` makes none, as Java's mock's
    `close(Duration)` is empty. A negative `timeoutMs` in the options is sent as `0`, which Java's `calcDeadlineMs` makes of it; `null` is
    `default.api.timeout.ms` (JS conventions, Signatures, Q22).
49. **A map keyed by strings that a call takes** (`createPartitions`, `updateFeatures`, the specs of
    `listConsumerGroupOffsets`) is a `Map` or a plain object. A plain object given alone is the options object, so
    the map goes under its parameter name (JS conventions, Signatures, Q15).
50. **An option class's reader with a Java name of its own keeps it**: `validateOnly(true)` sets,
    `shouldValidateOnly()` reads, and `validateOnly()` with no argument is a `TypeError` (JS conventions, Class
    family, Q17, the text of 2026-11-13, which decides the inline comment on Q17 of 2026-11-10).

## Core issues found by the admin client (2026-11-22)

51. **Divergences of the core's admin client and its C API from Java's**, found by the ported tests and the reviews.
    Each is a core change, so a blocker by entry 3, handed to the core team and not fixed in the binding; where the
    binding's answer differs from Java's because of one, the admin package's documentation (`src/admin/index.ts`)
    marks it *(deviation)*, with its Goes when, except two marked on `MockAdminClient`'s class doc, which that
    documentation points to: the futures not done when the call returns (entry 36, also on `KafkaFuture`) and
    `createDelegationToken` with no renewer.
    - **The FFI's mock answers through the Result where Java's mock throws from the call.** Java's
      `MockAdminClient` throws `UnsupportedOperationException` ("Not implemented yet") from the calls it does not
      implement; the core's mock fails their futures instead: `createPartitions`, a non-empty `deleteRecords`, the
      group calls (`describeConsumerGroups`, `describeClassicGroups`, `deleteConsumerGroups`,
      `deleteConsumerGroupOffsets`, `alterConsumerGroupOffsets`, `removeMembersFromConsumerGroup`), `electLeaders`,
      `listOffsets` with a timestamp spec, `listConsumerGroupOffsets` with other than one group, the ACL, quota and
      SCRAM calls, and the transaction and producer calls. Given an empty collection, several of them answer where
      Java throws. An RPC's entry point reports no error at the call but a caught panic, so no binding can follow
      Java there.
    - **The core's mock throws other classes, or none, where Java's mock throws:** `createTopics` on
      `new MockAdminClient()` (Java: `IndexOutOfBoundsException`, from `Node.noNode()`'s id; the core:
      `IllegalArgumentError`); `Builder.controller(index)` out of range and `numBrokers` shrinking below the log-dir
      list (Java: `IndexOutOfBoundsException`; the core: `IllegalArgumentError`); `setFetchesRemainingUntilVisible`
      on an unknown topic (Java: a bare `RuntimeException`; the core: `IllegalArgumentError`);
      `controller(null)` (Java: `IllegalArgumentException` "The controller node must be in the list of brokers";
      the FFI: `TypeError`); `addTopic` with a null name (Java adds a topic named null; the FFI: `TypeError`);
      `alterReplicaLogDirs` with a broker id beyond the log dirs, `listPartitionReassignments` after the topic is
      deleted or shrinks, and a BROKER resource named `abc` in `describeConfigs` and `incrementalAlterConfigs`
      (Java's mock throws `IndexOutOfBoundsException`, a bare `RuntimeException` or `NumberFormatException`; the
      core fails the future); `listOffsets` on a partition never seeded (Java's mock: a `NullPointerException`; the
      core: offset -1); `listConsumerGroupOffsets(groupId)` with seeded offsets (Java 4.4's default spec has null
      partitions, which Java's mock dereferences; the core answers every offset);
      `alterPartitionReassignments` on an unknown partition (Java's mock: `UnknownTopicOrPartitionException` with no
      message; the core: "This server does not host this topic-partition."); `createDelegationToken` with no renewer
      (Java's mock: `IndexOutOfBoundsException` from the call; the core: a failed future, `IllegalArgumentError`
      "createDelegationToken requires at least one renewer: …"; the FFI enum has no id for
      `IndexOutOfBoundsException` yet); `describeDelegationToken` with null owners, Java's default (Java's mock: a
      `NullPointerException`; the core lists every token). Where Java's mock returns null, the core's mock returns
      an empty list or `UNKNOWN`.
    - **`get_cb` answers a completed future from a task it spawns** (`kafka_common_KafkaFuture_get_cb`), so no
      binding can have a mock's future done when the RPC returns (entry 36).
    - **Nulls the C API cannot carry**, which Java reads only later, or never: a null topic name in `deleteTopics` and
      `describeTopics` (Java fails that topic's future with `InvalidTopicException`), a `NewTopic` with a null name
      (Java fails its future with "The given topic name 'null' cannot be represented in a request."), a null group id
      or group instance id, a null transactional id, a null isolation level, election type, spec,
      `OffsetAndMetadata` or seeded offset, a null HMAC, a null quota entity map or op key, a null filter state or
      producer id, a null `FeatureUpdate` or upgrade type, a null `AbortTransactionSpec` partition, and null options.
      The FFI refuses them at the call (`TypeError`), or reads them as another value: a `NaN` quota as null, a null
      log directory in `alterReplicaLogDirs` as `""` (Java's request carries a null path, which fails it), and a
      null feature name in `updateFeatures` as `""`, by which the mock keys its Result and words its message.
    - **`update_features_with_options` reads the options and each update before the core's checks**, so a null
      option, update or upgrade type is reported before Java's "Feature updates can not be null or empty." and
      "Provided feature can not be empty.".
    - **`KafkaAdminClient#nodeFor` with a BROKER or BROKER_LOGGER resource whose name is not a number**: Java throws
      `NumberFormatException` from `describeConfigs` and `incrementalAlterConfigs`; the core reads it as "any
      broker", so the call returns, the broker refuses the resource ("Broker id must be an integer, but it is: abc"),
      and its future fails with `InvalidRequestError`.
    - **`RemoveMembersFromConsumerGroupResult.memberResult` for a member not in the request**: the core's message is
      "Member other was not included in the original request", where Java prints the member's `Object.toString()`.
      A client's Result and one built through Java's constructor give different texts.
    - **Java's five-parameter `MockAdminClient.addTopic(…, usesTopicId)`** has no entry point, so it is left out.

## Open questions for the owner (2026-11-22)

52. **Open, each waiting for the owner or the rules' owner** (none blocks the admin client; the code records the
    current choice):
    - **Q24, strings that skip `encodeLikeJava`.** The rule lists the string serializer, the headers code and the
      config code, and says topic names skip it; the admin client adds the SCRAM upsertion's password, which Java
      turns into bytes with `getBytes(UTF_8)`. Every other admin string (ACL resource names, principals, hosts, user
      names, group ids, transactional ids, feature names) crosses as a C string, which writes a lone surrogate as U+FFFD where
      Java writes `?`. A Result keyed by such a string is rebuilt from the core's keys, so it no longer finds the
      caller's own object: `createAcls([b]).values().get(b)` is `null` for a resource name `'a\uD800b'`, where
      Java's map is keyed by the caller's object. Should these strings go through `encodeLikeJava`, should the
      Results key by the caller's objects, or is this an accepted limit? The JS conventions' Q24 list would also gain the
      SCRAM password and the group metadata's group ID, member ID and group instance ID that
      `sendOffsetsToTransaction` sends, or a principle in its place ("wherever Java turns a `String` into bytes with
      `getBytes(UTF_8)`").
    - **`ClientQuotaFilterComponent.match()`** has three states in Java (an `Optional` that is itself null for
      `ofEntityType`, empty for `ofDefaultEntity`, or a name) and two in `T | null`: both of the first two read as
      `null`, as in Python. The class keeps the three for `equals`, `hashCode`, `toString`, `toJSON` and the wire. Is
      a Types row wanted, or is the loss accepted?
    - **`OptionalLong` typed `bigint | null`**, the composition of the JS conventions' `long` and `Optional<T>` rows (Python's
      table lists `OptionalLong` with `Optional`), and a returned `Map<Integer, V>` as a `Map<number, V>` (a
      `ReadonlyMap` for Java's unmodifiable view). Answered by #327's Types table (`86fe9bb7f`), which has both rows;
      a returned `Set<MemberToRemove>` still has none of its own (entry 38).
    - **`Throwable` typed `unknown`** (`ElectLeadersResult.partitions()`, `ListGroupsResult.errors()`). Answered by
      #327's Types row (`72696c244`): a returned `Throwable` is `Error`, and only a place that can hold what the user's
      code threw (an error's `cause`, the error a `whenComplete` action gets) stays `unknown`; both methods now resolve
      to `Error`s (2026-11-30).
    - **The invented names, for the JS conventions' list:** `MemberToRemoveSet` and the other six classes of entry 38, and the
      seven data classes of entry 39 for the JS conventions' data-class list.
    - **For the rules' owner, smaller points:** whether an `*Options` class whose Java class has a public constructor
      with an argument (`ListOffsetsOptions`, `RemoveMembersFromConsumerGroupOptions`) gets the keyed constructor
      (built: it does not, as Python's rule says); Python's rule-4 sentence for a null the C API cannot carry, which
      Java reads only later (built: a `TypeError` at the call, marked *(deviation)*); Python's nullability rule (a
      `| null` only where Java gives null a meaning); and where a Java mock's `UnsupportedOperationException`
      surfaces when the FFI's mock answers through the Result (entry 51).

## `toJSON()` on `Node` and `PartitionInfo` (decided by the owner, 2026-11-21)

53. **`Node` and `PartitionInfo` get `toJSON()` on #312's branch, not in the admin PR.** Value classes have
    `toJSON()` (`javascript/CLAUDE.md`, "Java shape, JS idiom"; entry 46), and #312's `Node` and `PartitionInfo`,
    the producer's `partitionsFor()` value, had none: `JSON.stringify` wrote a `PartitionInfo` as `{}`, while a
    `Node`, a data object, already wrote its fields. With it, a `Node` writes the same fields a spread of it gives,
    and a `PartitionInfo` its topic, partition, leader and replica lists, each node in its own JSON form. Both
    classes are #312's code, so the owner put the change on #312's branch, as its own commit, on 2026-11-21, rather
    than in the admin PR's diff; the admin branch takes it when it is rebased onto #312.

## The admin client's null checks (2026-11-30)

54. **The binding repeats none of Java's null checks** (the JS conventions, Errors, Q35, Q36; a review comment on the
    admin PR asked for it). Every null check of the admin client was listed and sorted into three cases:
    1. a **plain TypeScript class** (value class, options, spec, a Result built in TypeScript) follows Java's own
       body: the check stays where Java throws, and goes where Java takes the null;
    2. an **FFI call whose entry point refuses the NULL**: the binding's check goes, the addon passes the NULL on, and
       the FFI's `LocalNullPointerError` reaches the caller as a `TypeError` with the FFI's message (`fromNative`),
       whose parameter names are the C ones (`new_topics must not be null`);
    3. an **FFI call that cannot carry the null** (the addon builds a value whose C constructor refuses it, a
       `TopicPartition`'s topic, an HMAC passed as bytes): the check stays, as a temporary deviation whose Goes when is
       the FFI change that would carry the null. A constructor's refusal is not case 2: the caller never called that constructor, and Java's
       constructor takes the null; the check goes when the constructor takes it and the core then answers as Java
       does.

    Where the FFI refuses a null that Java takes, the call fails at once where Java fails the future later. Changing
    the FFI so that it takes such a null, or reports it as Java does, is a separate item, to be evaluated for every
    binding before any FFI change is made; this round changes no FFI. Where a kept check is one Java makes after
    reading the options, null options are reported first, as Java does; elsewhere the FFI's order decides when
    several arguments are null. Java was read in `kafka/` 4.4.0 and run (`kafka-clients-4.4.0.jar` with
    `bootstrap.servers=localhost:1`, its `MockAdminClient` from the test fixtures); "later" means the future fails
    once the request is built. The checks, by call:

    | Call or class | Null | FFI or TS | Java 4.4.0 | FFI today | Decision |
    |---|---|---|---|---|---|
    | `Admin.create` | `configs` | FFI | NPE at the call | `AdminClientConfig_new`: "props must not be null" | drop (2) |
    | every RPC with options | `options` (`optionsFirst`) | FFI | NPE at the call | "options must not be null", after the other arguments | drop (2); kept only before a kept check Java makes after the options |
    | `createTopics` | `newTopics`, an element | FFI | NPE at the call | "new_topics must not be null" / "... contain null" | drop (2) |
    | `createTopics` | a `NewTopic`'s replica list | FFI | taken, AT | "replicas_assignments must not be null", in the `NewTopic` constructor the addon calls | keep, temporary |
    | `deleteTopics`, `describeTopics` | the names, a `TopicCollection` | FFI | NPE / IAE at the call | "topics must not be null", "topic_names must not be null" | drop (2) |
    | `deleteTopics` | a topic id | FFI | NPE at the call | "topics must not contain null" | drop (2) |
    | `describeTopics` | a topic id | FFI | that id's future fails `InvalidTopicException` | "topics must not contain null" | drop (2) |
    | `createPartitions` | the map, a value | FFI | NPE at the call | "new_partitions must not be null" / "... contain null" | drop (2) |
    | `deleteRecords` | the map, a key | FFI | NPE at the call | "records_to_delete must not be null" / "... contain null" | drop (2) |
    | `deleteRecords` | a value | FFI | taken, fails later | "records_to_delete must not contain null" | drop (2) |
    | `describeConfigs` | the resources, an element | FFI | NPE at the call | "config_resources must not be null" / "... contain null" | drop (2) |
    | `incrementalAlterConfigs` | the map, a key | FFI | NPE at the call | "configs must not be null" / "... contain null" | drop (2) |
    | `incrementalAlterConfigs` | an ops list, an op | FFI | taken, IE | "configs must not contain null" | drop (2) |
    | `incrementalAlterConfigs` | an op's `configEntry`, `opType` | FFI | taken, IE | `AlterConfigOp_new`: "config_entry must not be null", "operation_type must not be null" | keep, temporary |
    | `listConfigResources` | the types, a type | FFI | taken, IE | "config_resource_types must not be null" / "... contain null" | drop (2) |
    | `describeLogDirs` | the brokers, a broker | FFI | NPE at the call | "brokers must not be null" / "... contain null" | drop (2) |
    | `alterReplicaLogDirs` | the map, a key | FFI | NPE at the call | "replica_assignment must not be null" / "... contain null" | drop (2) |
    | `describeReplicaLogDirs` | the replicas, an element | FFI | NPE at the call | "replicas must not be null" / "... contain null" | drop (2) |
    | `updateFeatures` | the map | FFI | NPE at the call | "feature_updates must not be null" | drop (2) |
    | `updateFeatures` | a `FeatureUpdate` | FFI | taken, IE | "feature_updates must not contain null" | drop (2) |
    | `updateFeatures` | an upgrade type | FFI | taken, IE | `FeatureUpdate_new`: "upgrade_type must not be null" | keep, temporary |
    | `describeConsumerGroups`, `describeClassicGroups`, `deleteConsumerGroups` | the ids | FFI | NPE at the call | "group_ids must not be null" | drop (2) |
    | the same three | an id | FFI | a lone null: IAE at the call ("Unexpected size of key set: expected >= 1, but got 0"); beside others: taken, its future fails later | "group_ids must not contain null" | drop (2) |
    | `listConsumerGroupOffsets` | `groupId`, the specs map, a key | FFI | IAE / NPE at the call | "group_id must not be null", "group_specs must not be null" / "... contain null" | drop (2) |
    | `listConsumerGroupOffsets` | a spec | FFI | taken, fails later | "group_specs must not contain null" | drop (2) |
    | `listConsumerGroupOffsets` | a spec's partition | FFI | taken, fails later | "topic_partitions must not contain null" | drop (2) |
    | `alterConsumerGroupOffsets` | `groupId` | FFI | IAE at the call | "group_id must not be null" | drop (2) |
    | `alterConsumerGroupOffsets` | the map, a key, a value | FFI | taken, fails later | "offsets must not be null" / "... contain null" | drop (2) |
    | `deleteConsumerGroupOffsets` | `groupId` | FFI | IAE at the call | "group_id must not be null" | drop (2) |
    | `deleteConsumerGroupOffsets` | the partitions, an element | FFI | taken, fails later | "partitions must not be null" / "... contain null" | drop (2) |
    | `removeMembersFromConsumerGroup` | `groupId` | FFI | the future never completes | "group_id must not be null" | drop (2) |
    | `removeMembersFromConsumerGroup` | a member | FFI | NPE at the call | "members must not contain null" | drop (2) |
    | `removeMembersFromConsumerGroup` | a member's group instance id | FFI | taken, fails later | `MemberToRemove_new`: "group_instance_id must not be null" | keep, temporary |
    | `electLeaders` | the election type | FFI | taken, AT | "election_type must not be null" | drop (2) |
    | `electLeaders` | a partition | FFI | taken, AT | "partitions must not contain null" | drop (2) |
    | `alterPartitionReassignments` | the map, a key | FFI | NPE at the call | "reassignments must not be null" / "... contain null" | drop (2) |
    | `listPartitionReassignments` | the set, an element | FFI | NPE at the call | "partitions must not be null" / "... contain null" | drop (2) |
    | `listOffsets` | the map, a key | FFI | NPE at the call | "topic_partition_offsets must not be null" / "... contain null" | drop (2) |
    | `listOffsets` | the options' isolation level | FFI | taken, fails later | `ListOffsetsOptions_with_isolation_level`: "isolation_level must not be null" | keep, temporary |
    | every call taking partitions | a `TopicPartition` with a null topic | FFI | taken, fails per partition (`electLeaders`: AT) | `TopicPartition_new`: "topic must not be null" | keep, temporary |
    | `AlterConsumerGroupOffsetsResult.partitionResult` | `partition` | FFI | a future failing IAE "Alter offset for partition "null" was not attempted" | "partition must not be null" at the call | drop (2) |
    | `CreateTopicsResult.config` and its three siblings | `topic` | FFI (client), TS (constructor) | NPE at the call | `CreateTopicsResult_*`: "topic must not be null" | drop on the client's Result (2); keep on a Result built in TypeScript (1) |
    | `createAcls`, `deleteAcls` | the collection, an element | FFI | NPE at the call | "acls" / "filters must not be null" / "... contain null" | drop (2) |
    | `describeAcls` | `filter` | FFI | NPE at the call | "filter must not be null" | drop (2) |
    | `describeClientQuotas` | `filter` | FFI | taken, IE | "filter must not be null" | drop (2) |
    | `describeClientQuotas` | the components, a component | FFI | taken, IE | `ClientQuotaFilter_contains`: "components must not be null" / "... contain null" | keep, temporary |
    | `alterClientQuotas` | the entries, an entry | FFI | NPE at the call | "entries must not be null" / "... contain null" | drop (2) |
    | `alterClientQuotas` | an entity, its entries, the ops, an op, an op's key | FFI | taken, IE (a null key: AT) | the quota constructors refuse each | keep, temporary |
    | `describeUserScramCredentials` | a user | FFI | skipped by the request builder | "users must not contain null" | the binding leaves null users out, as Java's builder does |
    | `alterUserScramCredentials` | the list, an element | FFI | NPE at the call | "alterations must not be null" / "... contain null" | drop (2) |
    | `createDelegationToken` | the options' renewers, a renewer | FFI | NPE at the call | `CreateDelegationTokenOptions_set_renewers`: "renewers must not be null" / "... contain null" | drop (2) |
    | `renewDelegationToken`, `expireDelegationToken` | `hmac` | FFI | taken, AT | read as an empty HMAC | keep, temporary |
    | `describeDelegationToken` | an owner | FFI | taken, IE | "owners must not contain null" | drop (2) |
    | `describeTransactions`, `fenceProducers` | the ids | FFI | NPE at the call | "transactional_ids must not be null" | drop (2) |
    | `describeTransactions`, `fenceProducers` | an id | FFI | IAE at the call, or its future fails | "transactional_ids must not contain null" | drop (2) |
    | `forceTerminateTransaction` | the id | FFI | IAE at the call | "transactional_id must not be null" | drop (2) |
    | `describeProducers` | the partitions, an element | FFI | NPE at the call | "partitions must not be null" / "... contain null" | drop (2) |
    | `abortTransaction` | the spec, its partition | FFI | NPE at the call | "spec must not be null", "topic_partition must not be null" | drop (2) |
    | `listTransactions` | a filtered state, a producer id | FFI | taken, AT | "states" / "producer_ids must not contain null" | drop (2) |
    | `MockAdminClient` constructor, `Builder.brokers` | a broker | FFI | stored | "brokers must not contain null" | drop (2) |
    | `MockAdminClient.addTopic` | the partitions, an element | FFI | NPE at the call | "partitions must not be null" / "... contain null" | drop (2) |
    | `MockAdminClient.update*Offsets` | the map | FFI | NPE at the call | "new_offsets must not be null" | drop (2) |
    | `MockAdminClient.update*Offsets` | a key | FFI | stored | "new_offsets must not contain null" | drop (2) |
    | `MockAdminClient.update*Offsets` | a value | FFI | stored, NPE when read | read as 0 | keep, temporary |
    | `MockAdminClient.Builder` feature levels, group configs | a key; a level | FFI | stored (a level NPEs at `build()`) | refused at the setter | drop (2) |
    | `MockAdminClient.Builder.defaultGroupConfigs` | a value | FFI | stored | read as `""` | keep, temporary |
    | `MockAdminClient.Builder.brokerLogDirs` | an inner list, a string | FFI | stored | "broker_log_dirs must not contain null" | drop (2) |
    | `Config`, `ClassicGroupDescription`'s and `ConsumerGroupDescription`'s members, `MemberAssignment`, `NewPartitionReassignment`, `PartitionReassignment`, `ScramCredentialInfo`, `UserScramCredentialAlteration` and its subclasses, `UserScramCredentialsDescription`, `AccessControlEntry(Filter)`, `AclBinding(Filter)`, `ResourcePattern(Filter)`, `ClientQuotaFilterComponent`, `KafkaPrincipal`, `TopicPartitionReplica`, `TopicPartitionInfo`, `TopicCollection`, `RemoveMembersFromConsumerGroupOptions`, `ListGroupsOptions`, `ListTransactionsOptions` | their constructor's or setter's arguments | TS | NPE (or `requireNonNull`) | n/a | keep (1) |
    | `FeatureUpdate`, `GroupListing`, `MemberToRemove`, `DelegationToken`, `TokenInformation`, `AclBindingFilter`, `AccessControlEntryFilter`, `ResourcePatternFilter`, the enums' `valueOf` / `fromString` / `parse`, `Uuid.fromString` and `compareTo` | the method's argument or field | TS | NPE where Java dereferences it | n/a | keep (1) |
    | `ListOffsetsResult`, `DescribeConsumerGroupsResult`, `DescribeClassicGroupsResult`, `DeleteRecordsResult`, `AlterClientQuotasResult`, `AlterUserScramCredentialsResult` | null futures | TS | NPE where Java reads them | n/a | keep (1) |
    | `DescribeConsumerGroupsResult`, `DescribeClassicGroupsResult` constructors | a null key or a null future | TS | taken (`all()` NPEs on a null future) | n/a | drop (1): taken, as Java does |
    | `LogDirDescription` | `replicaInfos` | TS | the constructor takes it; `replicaInfos()` then throws NPE (`unmodifiableMap(null)`) | n/a | drop (1): taken; the field reads null, a deviation in the package doc (it is a field, set at construction) |
    | `NewTopic` | a null replica list | TS | taken | n/a | drop (1): taken; `createTopics` keeps its check |
    | `TopicDescription` | the partitions, a partition, an operation | TS | taken (stored as given; only `toString` dereferences the partitions, NPE) | n/a | drop (1): taken; `toString` throws `TypeError` where Java's throws NPE |
    | `ConsumerGroupDescription`, `ClassicGroupDescription` | an operation | TS | taken (the set is stored as given) | n/a | drop (1): taken |

    "AT" marks a null Java takes and then cannot serialize: its admin thread throws `NullPointerException` outside a
    `try` and exits, the call's futures never complete, and every later call fails with `TimeoutException` "The
    AdminClient thread has exited." (run against a fake broker; `MockClient` never serializes, so it hides this). "IE"
    is Java's "Internal error sending <call> to <node>." future. Corrected on 2026-11-30 after a review: the
    `createTopics` replica list and both `electLeaders` rows are AT, not "fails later"; four checks the C API can carry
    (the election type, a spec, an owner, a filter member) are dropped, the addon now passing their NULL; and the
    description classes store the nulls Java's constructors store.

    The admin module doc's null deviation is now short: it names the nulls the FFI refuses where Java takes them, and
    the checks the binding keeps.
    Run-time type checks (an element of another type, a string where an iterable belongs) are not null checks and
    stay, as the JS conventions list them (Implementation over the FFI).

## A send callback's mark (decided by the owner, 2026-11-30)

55. **Each send callback the core delivers runs under a binding-side mark** (numbered 36 until the admin client's
    entries were merged), as Python's asyncio producer does with
    its `ContextVar` (`_in_async_callback`), by the owner's decision of 2026-11-30 and the rule of `0927b761e` on the
    rules branch (the JS conventions' Q46 bullet of Threads and callbacks, and the mark among the binding's listed
    checks of Implementation over the FFI). This branch's `javascript/CLAUDE.md` is not merged with that rule, and
    the decision overrides its older lines (the Future improvement, the Threads and callbacks sentence, the listed
    checks and binding-notes rule 6); P9.md §7 holds the wording proposed for the notes.
    - `src/internal/callback_mark.ts` keeps the mark in an `AsyncLocalStorage`: `{ token, outer, pending }`, where
      `token` is a private object each `KafkaProducer` makes, never the producer itself, since the mark is copied
      onto every timer and Promise made under it and would otherwise keep a closed producer alive. Marks stack
      (`outer`), so a callback of producer B run from B's `send()` pump inside producer A's callback carries both.
      `onComplete` runs the user callback through `runMarked`, one wrap for the drain and for a callback that waited
      for its turn (`send_run_queued` calls the same `onComplete`); the mark ends when the callback returns or
      throws, or when its Promise settles. The callback a serializer's `ApiError` runs inside `send()` is not the
      core's and gets no mark, and `MockProducer` neither marks nor checks, as Java's mock doesn't.
    - Every client is built outside every mark: `KafkaProducer`, `MockProducer`, `KafkaConsumer`, `MockConsumer`,
      and since the merge of the admin base (2026-12-03) the admin client of `Admin.create` and `MockAdminClient`,
      whether built by its constructor or by its `Builder`'s `build()`, make their native client through
      `outsideMarks` (`marks.exit`), because on Node 22 the threadsafe function a construction makes takes the async
      context it is built in, and the client's drain runs its callbacks there; a client built inside a pending
      callback would otherwise run all its callbacks under that callback's mark.
    - Under its own mark, in the callback's synchronous part as after an `await` (the owner's choice 4(a)),
      `flush()` rejects with Java's `KafkaError`, before calling the core, and `close()`, and `close({ timeout })`
      with a timeout that isn't negative, emit Java's "Overriding close timeout" warning through
      `process.emitWarning` (no timeout naming `Long.MAX_VALUE`, 9223372036854775807; none for zero), start a close
      with a zero timeout and resolve at once, before the core's answer. After an `await`, or in a callback that
      waited for its turn, the core's close waits for every callback's report, this one's included, so its answer,
      which closes the serializers, comes once the callback has reported; in the drain's synchronous part the core
      sees the callback (`Client::in_callback`) and answers as soon as the close ends. An error in the answer
      goes to `warn()`. A negative timeout still goes to the FFI, which rejects it with Java's "The timeout cannot
      be negative." first. So the core's ERROR line for a refused `flush()` in the drain is gone, and `close()` there
      no longer waits for the core's close to end.
    - The rule linter learned the mark: `check-completion-order` counts a call of `runMarked`, resolved to its
      declaration, whose `callback` is a `Callback` as the run of the user callback, and
      `check-no-repeated-precondition` allows the flush message only at its one site, `src/producer/kafka_producer.ts`,
      a site that writes it no more being a finding.
    - Cost (P9.md, the spike's result; `tools/producer-measurements/measure.js`, 11 interleaved fresh-process runs of
      3 million records): with a callback returning `undefined` on every record, 2.58% by median on Node 22 and
      6.53% under `--experimental-async-context-frame`; with an `async` callback, 8.31%; with no callback, none
      (-0.94%). The owner accepted it on 2026-11-30. On Node 22, the first marked callback turns on a promise hook
      for the whole process, so every Promise the app makes afterwards costs a little more.
    - **Since the merge of the new producer base (2026-12-01)** the producer's mark is the base's (`a2e0c6356`),
      which makes the same answers: `{ name, outer, reported }`, run through the storage's own `run()` in
      `onComplete`, with `inSendCallback` in `src/producer/kafka_producer.ts`; `check-completion-order` reads that
      `run()`, and the flush message is no longer in `check-no-repeated-precondition`'s list. Its storage moved to
      `src/internal/callback_mark.ts`, beside `outsideMarks`, so that every client is still built outside every mark
      (the second bullet). The first and fourth bullets describe the code this branch had before.

## The transaction calls inside a send callback (decided by the owner, 2026-12-03)

56. **Inside a `KafkaProducer`'s send callback, under its mark, all five transaction calls reject at once**,
    before the core, with a `KafkaError` on the model of Java's `flush()` text, naming the call:
    "KafkaProducer.commitTransaction() invocation inside a callback is not permitted because it may lead to
    deadlock.". Nothing is sent and the transaction's state doesn't change, so the app makes the call once the
    callback has returned. The check uses the mark of entry 55 (`#refusal` in `src/producer/kafka_producer.ts`,
    over `src/internal/transaction_calls.ts`), in the callback's synchronous part as after an `await`, and runs
    after the form and argument checks. A `MockProducer` makes none, as Java's mock doesn't.
    - Why: the core's `_cb` commit and abort, after a successful commit or abort, wait for the reports of the
      callbacks registered before they ended, this one included, so an awaited one there never settles although
      the transaction ended. Probed on 2026-12-04 against a broker, with no binding check: an awaited
      `commitTransaction()` or `abortTransaction()` in a send callback did not settle within 20 s, while a
      `read_committed` reader saw the commit's records (and none after the abort); not awaited, each settled at
      once. The same awaited calls in a `MockProducer` callback did not settle within 5 s. Refusing all five gives
      one answer for every transaction call made from a send callback.
    - *(deviation: in Java, four of the calls block the I/O thread and time out after `max.block.ms`, and
      `beginTransaction()` succeeds. Goes when: never, because only JavaScript sees a callback's `await`s.)*
    - The JS conventions' Q46 bullet still lists the transaction calls as anti-patterns that the core runs
      without waiting for the callbacks' reports; the binding's notes mark it as a conventions conflict, with the
      wording proposed to the rules' owner.

## The transactions: the rest (decided by the owner, 2026-12-03)

57. **The broker tests check what happened with the client's own consumer, and with the admin client only where no
    reader can see it** (decided 2026-12-03). `test/integration/transactions.test.js` reads what a reader gets with
    a `KafkaConsumer` under `read_committed` and `read_uncommitted`, and the group's committed offsets with its
    `committed()`. Two admin calls check the rest: `describeTransactions` the coordinator's state after `close()`
    and `close({ timeout: 0 })` with a transaction open, and `fenceProducers` the fencing of a producer.
    - Why: the consumer tests the client end to end, and these two cases leave nothing a reader can see.
    - Not chosen: the consumer alone, which can't see the coordinator's state; and teaching `_fetch_records.js`
      `READ_COMMITTED`, aborted transactions and control batches, which only a test of a raw batch field would need.
58. **`MockProducerTest.shouldThrowOnNullConsumerGroupMetadataWhenSendOffsetsToTransaction` is left out**
    (decided 2026-12-03), with its reason in `test/unit/producer/mock_producer.test.js`, as Python and .NET leave it
    out. Its `NullPointerException` comes from Java's deprecated `new ConsumerGroupMetadata(null)`, before
    `sendOffsetsToTransaction` runs, and that constructor isn't offered. The FFI's answer to a `null` group metadata,
    `IllegalArgumentError` "Consumer group metadata could not be null", is tested instead; that the core's mock
    answers it where Java's mock throws `NullPointerException` is on the core list (the binding's notes,
    "Transactions").
    - Why: a test the client can't pass is left out and documented until its fix, by the owner's rule for failing
      tests, rather than made to assert the core's answer.
59. **`sendOffsetsToTransaction` registers the group metadata as a C implementation**
    (`kafka_consumer_ConsumerGroupMetadata_new_err`) over a copy of its four fields, made for each call (decided
    2026-12-03, .NET's route). The copy lives until the addon has destroyed the registration's handle, right after
    the call, and the call has completed, since the core reads it from its own thread until then (the binding's
    notes, "Transactions").
    - Why: `ConsumerGroupMetadata` is plain TypeScript, built from the consumer's fields, so there is never a core
      handle to pass, and keeping one would make a value class call the addon, which the rules don't allow. So any
      `ConsumerGroupMetadata` works with a real producer, a `MockConsumer`'s included, as in Java, where Python's
      producer refuses a mock consumer's. Probed on 2026-12-04: the four getters run on a core thread after the call
      has returned; a `MockConsumer`'s metadata is taken, and the broker answers `CommitFailedError` "Transaction
      offset Commit failed due to consumer group metadata mismatch: Specified group generation id is not valid.",
      after which the commit rejects with `KafkaError` "Cannot execute transactional method because we are in an
      error state".

## The transactions: settled by the rules, or found by a probe (2026-12-04)

60. **The scratch brokers' PLAINTEXT listener listens on the port it advertises** (2026-12-04), inside the container
    as outside (`KAFKA_LISTENERS=PLAINTEXT://:<port>`, `-p <port>:<port>`), in `test-integration`,
    `test-memory-mutation`, `test-stress`, the soak target and the SSL broker; the SASL broker already did.
    - Why: the broker published port 9092 as another port and advertised that port, so the transaction
      coordinator's `AddPartitionsToTxn` and its markers, sent inside the container to the advertised address,
      failed, and every transactional send hung. Found by a probe on 2026-12-04, with no client change.
    - The admin client's classic-group test no longer needs its port forward inside the container, which would now
      collide with the broker's own port.
61. **A send or a `beginTransaction()` not awaited before the next call gets docs, not a test** (2026-12-04). A
    `beginTransaction()` not awaited lets a send reach the producer before the transaction has begun, and a send
    still pending at `commitTransaction()` reaches it after the commit (Java can meet neither, as its calls block):
    either is then a send outside a transaction, which rejects with Java's `IllegalStateError` while, as in Java, its
    record is appended anyway and is committed with the first later transaction that writes to its partition; until
    then a commit that doesn't write there waits for it and rejects with `TimeoutError` after `max.block.ms`, an abort
    fails the record, and `close()` waits until it expires. The README ("Transactions") says to await both, the example
    awaits its sends with `Promise.all`, and the broker tests pin the send outside a transaction itself.
    - Why: a misuse without `await` is not a defect of the client and gets no test (the binding's notes, "How the
      client is used"); a missing doc is the item.
