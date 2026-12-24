# Confluent Kafka Rust

Rust Kafka client implementation translated from the Java Kafka client (client only) with AI assistance. Keeps the same architecture, namespace, and names, adapted to Rust naming conventions.

Any change to this prompt is to be avoided by automatic agents.
Suggestions for changes are possible through the process highlighted in [agent-roles.md](.claude/rules/agent-roles.md).

**The public API in Rust is stable since version 1.0.0, C FFI is experimental and may change**

## Translation Rules
The Translation Rules are in [rust/CLAUDE.md](rust/CLAUDE.md), which loads when you work on a file under `rust/`. A citation `CLAUDE.md §N` outside `dotnet/` means section N of that file; read it before translating or changing Rust, C FFI or binding code.

## Python Binding Conventions
The Python Binding Conventions are in [python/CLAUDE.md](python/CLAUDE.md), which loads when you work on a file under `python/`; read it too before changing a binding whose rules cite it (`javascript/`, `dotnet/`) or code outside `python/` that generates Python bindings, such as `rust/xtask/src/admin_gen/`.

## Where rules go
- The root `CLAUDE.md` holds only what every task needs.
- Rules for one language go in that folder's `CLAUDE.md` (`rust/`, `python/`, `dotnet/`, `javascript/`), which loads when Claude works on a file there.
- Rules for one area go in `.claude/rules/` with a `paths:` frontmatter, so they load only for matching files.
- Long design notes go in a doc under that folder's `design/`, linked from a one-line pointer.

## Agent Role

Follow the role assigned to you as described in [agent-roles.md](.claude/rules/agent-roles.md).
Use LSP plugins when available and working, notify when it's not working, avoid grepping when unnecessary.

## Source Reference
Java source in `kafka/` directory (Apache Kafka 4.4.0)

The public-API and deprecation rules are checked against a later release: `@InterfaceAudience.Public`
(§2) against Kafka 4.4, and deprecations (§3) against 4.3.1 plus 4.4. The exact tags are
`AUDIENCE_REF` and `DEPRECATION_REFS` in `xtask/src/java.rs`; `cargo xtask fetch-java-refs` fetches them.

## Development Workflow
The Rust code lives in `rust/`, the bindings in `python/` and `c/`. Run the `cargo` commands below from `rust/`; run `make` targets from the repository root.
- **Build**: `cargo build`
- **Test**: `cargo test`, run the timeout tool with timeout 10s by default when checking if single tests are timing out.
- **Format**: `cargo xtask format`
- **Format Check**: `cargo xtask format-check` (CI-friendly)
- **Lint**: `cargo xtask lint` (runs clippy with warnings as errors)
- **Lint Fix**: `cargo xtask lint-fix` (automatically fix clippy warnings)
- **Check Generated**: `cargo xtask check-generated` (validates generated code formatting only)
- **Coverage (unit)**: `cargo xtask coverage` (report at rust/coverage/html/index.html)
- **Coverage (lcov)**: `cargo xtask coverage-lcov` (writes rust/coverage/lcov.info)
- **Coverage (all tests)**: `cargo xtask coverage-all` (requires a JDK)

## Definition of Done
Follow the DoD described in [definition-of-done.md](.claude/rules/definition-of-done.md).

## Permissions
Read from `.claude/settings.local.json` the auto approved commands and always use those
unless it's not possible.