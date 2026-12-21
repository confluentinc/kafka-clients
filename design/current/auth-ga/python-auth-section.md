Paste the text below as a bold bullet group `- **Auth**` in the root `CLAUDE.md`, section "Python Binding Conventions", beside `- **Configuration**`. In the same edit, amend the two sentences listed after it, which otherwise contradict its `[hidden]` sentence. Then delete this file.

```markdown
- **Auth**
  - The general auth rules in `.claude/rules/auth.md` govern the Rust core and C. They reach this binding only through the bullets below, which cite them (auth.md §6, §9, §10, §11); these conventions still decide the binding's questions. A contract change is marked *(deviation)*, as Rule 1 says (auth.md §10).
  - The auth keys reach the core as plain values under Java's names, in the client's `configs` (Configuration). The binding adds no auth key and no auth logic: the core checks the values and runs every handshake (Implementation over the FFI).
  - A password, client secret or token never appears in the binding's error messages, in a `repr()` or `str()` of one of its objects, or in a record on the `confluent_kafka.*` loggers (auth.md §6). A `ConfigError` for a `PASSWORD` key shows the value as `[hidden]`, the text of Java's `Password.toString()` *(deviation: Java's message prints the value. Why: a secret printed once is leaked)*.
  - The auth error classes come from the FFI enum through `cargo xtask generate-error-codes`, as every other error does (Errors). None is hand-written (auth.md §9).
  - Each mechanism's scenario runs through the gRPC servers (`python/grpc_server.py`, `python/grpc_server_async.py`; the `Python` and `PythonAsync` backends) and the binding's own suites (`python/test/unit`, `python/test/integration`), as auth.md §11 requires.
  - A security section in `python/README.md`, holding a map from librdkafka's keys, which confluent-kafka-python uses, to the Java keys.
  - Each auth task adds the binding's rules for it here, such as how it takes custom login and token handlers. Until a task decides one, an agent that reaches it stops and asks.
```

The two amendments:

1. Configuration, the bullet that starts "A client's configuration parameter": after "as Java's `parseType` checks the object's type", add "(its message showing a `PASSWORD` value as `[hidden]`, Auth)".
2. Implementation over the FFI, exception 2: change "(a wrong Python type raising `ConfigError` with Java's message)" to "(a wrong Python type raising `ConfigError` with Java's message, a `PASSWORD` value shown as `[hidden]` (Auth))".

Note for the owner: today `check_type` in `python/confluent_kafka/_config.py` prints a wrongly typed `PASSWORD` value in its `ConfigError` (NONJAVACLI-4570, item 4), so the `[hidden]` sentence is not yet true of the binding; a later code change makes it so. That change also updates `dotnet/CLAUDE.md` §4 **Config**, whose deviation says "Java and Python print the value's text".
