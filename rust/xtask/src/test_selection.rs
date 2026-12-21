// Copyright 2025 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Test selection.
//!
//! `select-tests` gives an agent the changes from a base branch and writes the
//! tests they can affect to `test-selection/test-selection-<commit>.json`,
//! `<commit>` being the HEAD it was made at, to be committed with the branch
//! (or to the file `TEST_SELECTION` names, relative to the repository root,
//! when it names a `.json` file). Writing to the folder deletes every file in
//! it but the four most recent. `selected-cargo-test` and `selected-run`,
//! which the Makefiles' test recipes go through, apply a selection only when
//! `TEST_SELECTION` names one: a file, or the folder, of which they use the
//! file made for the working tree. CI names the folder on a pull request
//! build and `make verify-commit` the pre-commit hook's own file. Without it
//! they run everything.
//!
//! `pre-push`, which the pre-push hook runs, makes sure a pushed HEAD carries
//! a selection made for it: when its committed folder has none, it selects,
//! commits the folder, pushes that commit to the refs git was pushing HEAD to
//! (with `GIT_PUSH_COMMAND`, run by `sh`, or else `git push`), and fails the
//! push that ran it, which git cannot extend with a commit made by its hook.
//!
//! The file holds one section per suite. A section that is missing runs
//! nothing, `[]` runs the whole suite, and a list runs only what it names:
//!
//! - `rust`: test unit (`lib`, `doc`, an integration test target, another
//!   workspace package) -> libtest name filters;
//! - `c.unit`: ctest names, or `<name>:<function>` for one test function of a
//!   program (`c/tests/test_filter.h`); `c.integration`: filters of the
//!   `__grpc_c` tests;
//! - `python.<suite>`: pytest paths or node ids, relative to `python/`;
//!   `python.typecheck`: `[]` runs mypy; `python.grpc`: filters of the
//!   `__grpc_python` tests;
//! - `dotnet.<suite>`: fully qualified name prefixes of .NET tests (a namespace
//!   or a class), run as a `dotnet test --filter`; `dotnet.grpc`: filters of
//!   the `__grpc_dotnet` tests; `dotnet.examples`: filters of the
//!   `admin_examples_test` tests, run against the .NET admin examples;
//! - `javascript.<suite>`: Jest test files, or directories of them, relative
//!   to `javascript/`, in the suite's Jest project; `javascript.typecheck`:
//!   `[]` runs the type checks of the tests and the examples and the API
//!   report check; `javascript.package`: `[]` runs the package check;
//!   `javascript.grpc`: filters of the `__grpc_js` tests. The
//!   root Makefile reads these sections, not `javascript/Makefile`, where no
//!   recipe may run an xtask (`javascript/test/static/java_sources.test.js`).
//!
//! The file records the change it was made for: `merge_base`,
//! `changed_files`, `head`, `created` (Unix seconds), and `tree`, the git tree
//! of the working tree with the selection files and the folder left out. The
//! selection applies only while the working tree is still that tree; after any
//! edit every test runs again, so a commit is never checked against a
//! selection made for other content. Leaving the folder out makes the commit
//! that adds a selection still match it. On a Semaphore pull request build,
//! whose checkout is the pull request merged with its base branch, the tree
//! checked is the pull request head's (`SEMAPHORE_GIT_PR_SHA`): the selection
//! covers the pull request's own changes, and the base branch's were verified
//! by its own builds.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::ffi::OsString;
use std::fs;
use std::io::{BufRead as _, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, Context as _};
use serde_json::{Map, Value};

use crate::REPO_ROOT;

/// The committed selections' folder, relative to the repository root.
const SELECTION_DIR: &str = "test-selection";
/// A committed selection's file name: this prefix, the commit, `.json`.
const SELECTION_PREFIX: &str = "test-selection-";
/// How many selections the folder keeps.
const KEPT_SELECTIONS: usize = 4;
/// The length of the commit in a selection's file name.
const COMMIT_ABBREV: usize = 12;
const FORMAT_VERSION: u64 = 2;
const ROOT_PACKAGE: &str = "confluent-kafka";

const DEFAULT_BASE: &str = "origin/master";
pub(crate) const DEFAULT_AGENT: &str = "claude";
pub(crate) const DEFAULT_MODEL: &str = "opus";
/// Claude Code's `--tools`: the only built-in tools the agent has. With
/// `--restricted` the user, project and local settings files are ignored, so
/// their allow rules and default permission mode do not apply.
pub(crate) const AGENT_BUILTIN_TOOLS: &str = "Read,Grep,Glob,Bash";
/// Claude Code's `--allowedTools`: the agent reads the repository and the
/// history, and changes nothing.
pub(crate) const AGENT_TOOLS: &str = "Read,Grep,Glob,Bash(git diff:*),Bash(git log:*),Bash(git show:*),\
                           Bash(git status:*),Bash(git ls-files:*),Bash(ls:*)";
/// Claude Code's `--disallowedTools`: `git diff`, `git log` and `git show`
/// write a file with `--output`, which `AGENT_TOOLS` would otherwise allow.
pub(crate) const AGENT_DENIED_TOOLS: &str = "Bash(git * --output*)";
/// How long the agent may take by default before `select-tests` gives up, so
/// a stalled call cannot hang a commit.
const DEFAULT_AGENT_TIMEOUT_SECS: u64 = 600;
/// How `pre-push` pushes the selection commit it makes when
/// `GIT_PUSH_COMMAND` is not set; `sh` runs either, followed by the remote and
/// the refspecs.
const DEFAULT_PUSH_COMMAND: &str = "git push";
/// Above this size the changed-file list is left for the agent to read with git.
const MAX_INLINE_CHANGES: usize = 64 * 1024;

/// The pytest suites of `python/`: section name and the directory it runs.
const PYTHON_SUITES: &[(&str, &str)] = &[
    ("unit", "test/unit"),
    ("integration", "test/integration"),
    ("static", "test/static"),
    ("soak", "soak/test"),
    ("verifiable_clients", "verifiable_clients/test"),
    ("performance", "test/performance"),
];

/// The `dotnet test` suites of `dotnet/`: section name, what it runs, and the
/// namespaces its tests live in.
const DOTNET_SUITES: &[(&str, &str, &[&str])] = &[
    (
        "solution",
        "the tests of Confluent.Kafka.sln: dotnet/tests/Confluent.Kafka.UnitTests (the mock clients, no broker; \
         dotnet/tests/Confluent.Kafka.UnitTests.NetStandard runs the same tests against the library's netstandard2.0 \
         build) and dotnet/tests/Confluent.Kafka.IntegrationTests (a Testcontainers broker)",
        &["Confluent.Kafka.UnitTests", "Confluent.Kafka.IntegrationTests"],
    ),
    ("soak", "dotnet/soak/SoakClient.Tests", &["Confluent.Kafka.Soak.Tests"]),
    (
        "performance",
        "dotnet/tests/Performance/Confluent.Kafka.PerformanceTests",
        &["Confluent.Kafka.Performance.Tests"],
    ),
];

/// The Jest suites of `javascript/`: section name, the Jest project's test
/// directory (`javascript/jest.config.cjs`), whether the project also runs the
/// test files of its subdirectories, and what the section runs.
const JAVASCRIPT_SUITES: &[(&str, &str, bool, &str)] = &[
    (
        "static",
        "test/static",
        false,
        "the static tests (header conformance, the package layout, the release scripts)",
    ),
    ("unit", "test/unit", true, "the unit tests (no broker)"),
    (
        "memory",
        "test/memory",
        false,
        "the memory probes of the native addon (no broker)",
    ),
    (
        "typing",
        "test/typing",
        false,
        "the type tests, against the compiled declarations",
    ),
    (
        "verifiable_clients",
        "verifiable_clients/test",
        false,
        "the tests of the verifiable clients",
    ),
    (
        "grpc_server",
        "test/grpc_server",
        false,
        "the tests of the gRPC server (javascript/grpc-server)",
    ),
    (
        "integration",
        "test/integration",
        false,
        "the broker-backed tests, against a PLAINTEXT scratch broker",
    ),
    (
        "integration_ssl",
        "test/integration",
        false,
        "the broker-backed tests over SSL and mTLS, against a broker of their own; `[]` runs the files SSL_TESTS \
         lists in javascript/Makefile",
    ),
    (
        "integration_sasl",
        "test/integration",
        false,
        "the broker-backed tests over SASL_PLAINTEXT and SASL_SSL under the StandardAuthorizer, against a broker of \
         their own; `[]` runs the files SASL_TESTS lists in javascript/Makefile",
    ),
    (
        "stress",
        "test/stress",
        false,
        "the short stress tests, against a scratch broker",
    ),
];

/// The cargo test options that select targets. Without any, `cargo test` also
/// runs the doctests.
const TARGET_FLAGS: &[&str] = &[
    "--lib",
    "--bin",
    "--bins",
    "--test",
    "--tests",
    "--example",
    "--examples",
    "--bench",
    "--benches",
    "--all-targets",
    "--doc",
];

/// The libtest options that take a value.
const HARNESS_VALUE_FLAGS: &[&str] = &[
    "--skip",
    "--test-threads",
    "--format",
    "--color",
    "--logfile",
    "-Z",
    "--shuffle-seed",
];

/// What a section of the selection runs.
#[derive(Debug, PartialEq)]
enum Choice {
    Skip,
    All,
    Only(Vec<String>),
}

/// What `TEST_SELECTION` names: one selection file, or a folder of them.
#[derive(Debug, PartialEq)]
enum Target {
    File(PathBuf),
    Dir(PathBuf),
}

/// The target `TEST_SELECTION` names, `None` when it is not set.
fn named_target() -> Option<Target> {
    env::var_os("TEST_SELECTION").map(|name| target_of(Path::new(&name)))
}

/// `name`, relative to the repository root: a `.json` name is a file, any
/// other a folder.
fn target_of(name: &Path) -> Target {
    let path = Path::new(REPO_ROOT).join(name);
    if name.extension().is_some_and(|extension| extension == "json") {
        Target::File(path)
    } else {
        Target::Dir(path)
    }
}

/// The file, in the folder `dir`, of a selection made at `head`.
fn dir_file(dir: &Path, head: &str) -> PathBuf {
    let commit = head.get(..COMMIT_ABBREV).unwrap_or(head);
    dir.join(format!("{SELECTION_PREFIX}{commit}.json"))
}

/// Whether `name` is a selection's file name in the folder.
fn is_selection_name(name: &str) -> bool {
    name.strip_prefix(SELECTION_PREFIX)
        .and_then(|rest| rest.strip_suffix(".json"))
        .is_some_and(|commit| !commit.is_empty())
}

/// The selection to apply, `None` when there is none: `TEST_SELECTION` is not
/// set, or the file it names, or every file of the folder it names, is
/// missing or was made for another tree than [`applicable_tree`].
fn load() -> anyhow::Result<Option<Map<String, Value>>> {
    let Some(target) = named_target() else {
        return Ok(None);
    };
    let (current, what) = applicable_tree()?;
    let (path, selection) = match target {
        Target::File(path) => {
            let Some(selection) = read_selection(&path)? else {
                eprintln!("test-selection: there is no {}, so every test runs", path.display());
                return Ok(None);
            };
            if let Some(reason) = mismatch_with(&selection, &current) {
                eprintln!(
                    "test-selection: {} does not apply to {what} ({reason}), so every test runs; run `make \
                     select-tests` again",
                    path.display()
                );
                return Ok(None);
            }
            (path, selection)
        },
        Target::Dir(dir) => {
            let selections = dir_selections(&dir)?;
            if selections.is_empty() {
                eprintln!("test-selection: {} holds no selection, so every test runs", dir.display());
                return Ok(None);
            }
            let found = selections
                .into_iter()
                .find(|(_, selection)| mismatch_with(selection, &current).is_none());
            let Some(found) = found else {
                eprintln!(
                    "test-selection: no selection in {} was made for {what}, tree {current}, so every test runs; run \
                     `make select-tests` again",
                    dir.display()
                );
                return Ok(None);
            };
            found
        },
    };
    eprintln!(
        "test-selection: running only the tests {} selects, made for {what}",
        path.display()
    );
    Ok(Some(selection))
}

/// The tree a selection must have been made for to apply, without the
/// selection paths, with what it is the tree of. On a Semaphore pull request
/// build it is the tree of the pull request's head, `SEMAPHORE_GIT_PR_SHA`:
/// the checkout is that head merged with the base branch, whose own changes
/// the base branch's builds verified and the selection does not cover.
/// Elsewhere, or when that commit cannot be read, it is the working tree.
fn applicable_tree() -> anyhow::Result<(String, String)> {
    let repo = Path::new(REPO_ROOT);
    let excluded = selection_files();
    if let Some(head) = env::var("SEMAPHORE_GIT_PR_SHA").ok().filter(|sha| !sha.trim().is_empty()) {
        let head = head.trim();
        match commit_tree(repo, head, &excluded) {
            Ok(tree) => return Ok((tree, format!("the pull request's head {head}"))),
            Err(e) => eprintln!(
                "test-selection: cannot read the pull request's head {head} ({e:#}), so the selection is checked \
                 against the working tree"
            ),
        }
    }
    Ok((working_tree(repo, &excluded)?, "the working tree".to_string()))
}

/// The selections of the folder `dir`, the most recent first; none when it
/// does not exist. A file that cannot be read is reported and left out.
fn dir_selections(dir: &Path) -> anyhow::Result<Vec<(PathBuf, Map<String, Value>)>> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e).with_context(|| format!("reading {}", dir.display())),
    };
    let mut selections = Vec::new();
    for entry in entries {
        let path = entry.with_context(|| format!("reading {}", dir.display()))?.path();
        if !path.file_name().and_then(|n| n.to_str()).is_some_and(is_selection_name) {
            continue;
        }
        match read_selection(&path) {
            Ok(Some(selection)) => selections.push((path, selection)),
            Ok(None) => {},
            Err(e) => eprintln!("test-selection: leaving out {}: {e:#}", path.display()),
        }
    }
    selections.sort_by(|(a_path, a), (b_path, b)| (created(b), b_path).cmp(&(created(a), a_path)));
    Ok(selections)
}

/// When a selection was made, in Unix seconds; 0 when it does not say.
fn created(selection: &Map<String, Value>) -> u64 {
    selection.get("created").and_then(Value::as_u64).unwrap_or(0)
}

/// The names of the selections to delete from a folder holding `dated`
/// (creation time, file name): all but the `KEPT_SELECTIONS` most recent.
fn stale(mut dated: Vec<(u64, String)>) -> Vec<String> {
    dated.sort_by(|a, b| b.cmp(a));
    dated.into_iter().skip(KEPT_SELECTIONS).map(|(_, name)| name).collect()
}

/// Deletes every selection of the folder `dir` but the `KEPT_SELECTIONS`
/// most recent; a file that cannot be read counts as the oldest.
fn prune(dir: &Path) -> anyhow::Result<()> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).with_context(|| format!("reading {}", dir.display())),
    };
    let mut dated = Vec::new();
    for entry in entries {
        let Ok(name) = entry
            .with_context(|| format!("reading {}", dir.display()))?
            .file_name()
            .into_string()
        else {
            continue;
        };
        if is_selection_name(&name) {
            let made = read_selection(&dir.join(&name)).ok().flatten().map_or(0, |s| created(&s));
            dated.push((made, name));
        }
    }
    for name in stale(dated) {
        let path = dir.join(&name);
        fs::remove_file(&path).with_context(|| format!("removing {}", path.display()))?;
        eprintln!("select-tests: removed {}", path.display());
    }
    Ok(())
}

/// The selection file as written, `None` when there is none.
fn read_selection(path: &Path) -> anyhow::Result<Option<Map<String, Value>>> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    };
    let value: Value = serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
    let Value::Object(selection) = value else {
        bail!("{}: not a JSON object", path.display());
    };
    Ok(Some(selection))
}

/// Why the selection does not apply to the working tree, `None` when it does:
/// it has this format and was made for the current tree.
fn mismatch(selection: &Map<String, Value>) -> anyhow::Result<Option<String>> {
    let current = working_tree(Path::new(REPO_ROOT), &selection_files())?;
    Ok(mismatch_with(selection, &current))
}

/// Why the selection does not apply to the tree `current`, `None` when it
/// does.
fn mismatch_with(selection: &Map<String, Value>, current: &str) -> Option<String> {
    let version = selection.get("version").and_then(Value::as_u64);
    if version != Some(FORMAT_VERSION) {
        return Some(format!("its version is not {FORMAT_VERSION}"));
    }
    let Some(selected) = selection.get("tree").and_then(Value::as_str) else {
        return Some("it names no tree".into());
    };
    (selected != current).then(|| format!("it was made for tree {selected}, not {current}"))
}

/// Why the selection file cannot be kept for HEAD, `None` when it can: it was
/// made at HEAD for the current working tree.
fn reuse_obstacle(path: &Path, head: &str) -> Option<String> {
    let selection = match read_selection(path) {
        Ok(Some(selection)) => selection,
        Ok(None) => return Some("there is none".into()),
        Err(e) => return Some(format!("{e:#}")),
    };
    match selection.get("head").and_then(Value::as_str) {
        Some(selected) if selected == head => {},
        Some(selected) => return Some(format!("it was made at {selected}")),
        None => return Some("it names no commit".into()),
    }
    match mismatch(&selection) {
        Ok(reason) => reason,
        Err(e) => Some(format!("{e:#}")),
    }
}

/// The value of a dotted section (`python.unit`), `None` when it is missing.
fn section<'a>(selection: &'a Map<String, Value>, name: &str) -> Option<&'a Value> {
    let mut parts = name.split('.');
    let mut value = selection.get(parts.next()?)?;
    for part in parts {
        value = value.as_object()?.get(part)?;
    }
    Some(value)
}

fn choice(value: Option<&Value>, name: &str) -> anyhow::Result<Choice> {
    let Some(value) = value else {
        return Ok(Choice::Skip);
    };
    let entries = string_list(value, name)?;
    Ok(if entries.is_empty() {
        Choice::All
    } else {
        Choice::Only(entries)
    })
}

fn string_list(value: &Value, name: &str) -> anyhow::Result<Vec<String>> {
    let Value::Array(items) = value else {
        bail!("{name}: expected a list of strings, got {value}");
    };
    items
        .iter()
        .map(|item| match item.as_str() {
            Some(s) if s.trim().is_empty() => bail!("{name}: empty entry"),
            // An entry is passed as an argument, so it must not read as an option.
            Some(s) if s.starts_with('-') => bail!("{name}: entry {s:?} starts with '-'"),
            Some(s) => Ok(s.to_string()),
            None => bail!("{name}: expected a string, got {item}"),
        })
        .collect()
}

/// The selection paths, relative to the repository root: the committed
/// `test-selection/` folder and the file or folder `TEST_SELECTION` names.
/// Nothing in them is ever part of a change.
fn selection_files() -> Vec<String> {
    let mut files = vec![SELECTION_DIR.to_string()];
    if let Ok(file) = env::var("TEST_SELECTION") {
        if !files.iter().any(|known| Path::new(known) == Path::new(&file)) {
            files.push(file);
        }
    }
    files
}

/// Whether a `<status> <path>...` change touches only selection paths: a
/// selection file, or a file in a selection folder.
fn is_selection_change(change: &str, selection_files: &[String]) -> bool {
    let mut paths = change.split(' ').skip(1).peekable();
    paths.peek().is_some() && paths.all(|path| selection_files.iter().any(|file| Path::new(path).starts_with(file)))
}

/// The changes from `merge_base`, working tree and untracked files included,
/// one `<status> <path>...` entry each. The selection files are not part of
/// it.
fn changed_files(merge_base: &str) -> anyhow::Result<Vec<String>> {
    let selection_files = selection_files();
    let mut changes: Vec<String> = git(&["diff", "--name-status", merge_base])?
        .lines()
        .map(|line| line.replace('\t', " "))
        .collect();
    changes.extend(
        git(&["ls-files", "--others", "--exclude-standard"])?
            .lines()
            .map(|file| format!("A {file}")),
    );
    changes.retain(|change| !is_selection_change(change, &selection_files));
    Ok(changes)
}

/// The id of the git tree holding the working tree of `repo`, untracked files
/// included and ignored ones not, without the `excluded` paths. It is built
/// in a copy of the index, which keeps the index's file stat cache, so the
/// real index is left as it is.
fn working_tree(repo: &Path, excluded: &[String]) -> anyhow::Result<String> {
    tree_without(repo, None, excluded)
}

/// The id of the git tree of `commit` in `repo`, without the `excluded`
/// paths.
fn commit_tree(repo: &Path, commit: &str, excluded: &[String]) -> anyhow::Result<String> {
    tree_without(repo, Some(commit), excluded)
}

/// The tree of `commit`, or of the working tree when it is `None`, without
/// the `excluded` paths (a folder with everything in it). It is built in a
/// scratch index: for the working tree a copy of the index, which keeps the
/// index's file stat cache. The real index is left as it is.
fn tree_without(repo: &Path, commit: Option<&str>, excluded: &[String]) -> anyhow::Result<String> {
    // Absolute, because git reads GIT_INDEX_FILE relative to `-C repo`. Not
    // `fs::canonicalize`: on Windows it returns a verbatim `\\?\C:\...` path,
    // which git cannot create its index lock under.
    let repo = &std::path::absolute(repo).with_context(|| format!("resolving {}", repo.display()))?;
    let index = PathBuf::from(git_in(repo, &[], &["rev-parse", "--git-path", "index"])?);
    let index = if index.is_absolute() { index } else { repo.join(index) };
    let mut scratch = index.clone().into_os_string();
    scratch.push(format!(".test-selection-{}", std::process::id()));
    let scratch = PathBuf::from(scratch);
    if commit.is_none() && index.exists() {
        fs::copy(&index, &scratch).with_context(|| format!("copying {}", index.display()))?;
    }
    let envs = [("GIT_INDEX_FILE", scratch.as_os_str())];
    let tree = (|| {
        match commit {
            Some(commit) => git_in(repo, &envs, &["read-tree", commit])?,
            None => git_in(repo, &envs, &["add", "-A"])?,
        };
        let mut rm = vec!["rm", "--cached", "-r", "-q", "--ignore-unmatch", "--"];
        rm.extend(excluded.iter().map(String::as_str));
        git_in(repo, &envs, &rm)?;
        git_in(repo, &envs, &["write-tree"])
    })();
    let _ = fs::remove_file(&scratch);
    tree
}

fn git(args: &[&str]) -> anyhow::Result<String> {
    git_in(Path::new(REPO_ROOT), &[], args)
}

fn git_in(repo: &Path, envs: &[(&str, &std::ffi::OsStr)], args: &[&str]) -> anyhow::Result<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .envs(envs.iter().copied())
        .output()?;
    if !output.status.success() {
        bail!(
            "git {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(String::from_utf8(output.stdout)?.trim_end().to_string())
}

// ── Inventory ──────────────────────────────────────────────────────────────

/// The workspace packages and the tests the selection can name.
struct Inventory {
    /// Package name by manifest directory.
    packages: BTreeMap<PathBuf, String>,
    /// `rust` section keys, with a description for the agent.
    rust_units: BTreeMap<String, String>,
    /// The packages with doctests.
    doctest_packages: BTreeSet<String>,
    /// The ctest names of `c/CMakeLists.txt`, each with the test functions its
    /// program passes to `RUN_TEST`.
    ctests: BTreeMap<String, BTreeSet<String>>,
    /// The `python/` directory, which pytest entries are relative to.
    python_dir: PathBuf,
    /// The `javascript/` directory, which Jest entries are relative to.
    javascript_dir: PathBuf,
}

fn inventory() -> anyhow::Result<Inventory> {
    let cargo = env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let output = Command::new(&cargo)
        .args(["metadata", "--no-deps", "--format-version", "1"])
        .stderr(Stdio::inherit())
        .output()?;
    if !output.status.success() {
        bail!("cargo metadata failed");
    }
    let metadata: Value = serde_json::from_slice(&output.stdout)?;
    let mut packages = BTreeMap::new();
    let mut rust_units = BTreeMap::new();
    let mut doctest_packages = BTreeSet::new();
    for package in metadata["packages"].as_array().into_iter().flatten() {
        let name = package["name"].as_str().unwrap_or_default().to_string();
        let manifest = PathBuf::from(package["manifest_path"].as_str().unwrap_or_default());
        let dir = manifest.parent().map(Path::to_path_buf).unwrap_or_default();
        let targets = package["targets"].as_array().into_iter().flatten();
        if targets
            .clone()
            .any(|t| target_kind(&t["kind"]) == "lib" && t["doctest"].as_bool() == Some(true))
        {
            doctest_packages.insert(name.clone());
        }
        if name != ROOT_PACKAGE {
            let relative = dir.strip_prefix(env::current_dir()?).unwrap_or(&dir).display().to_string();
            rust_units.insert(name.clone(), format!("every test of the `{name}` package (rust/{relative})"));
            packages.insert(dir, name);
            continue;
        }
        for target in targets {
            let target_name = target["name"].as_str().unwrap_or_default();
            let src = target["src_path"].as_str().unwrap_or_default();
            let src = Path::new(src)
                .strip_prefix(&dir)
                .unwrap_or(Path::new(src))
                .display()
                .to_string();
            let test = target["test"].as_bool().unwrap_or(false);
            match target_kind(&target["kind"]) {
                "lib" => {
                    rust_units.insert(
                        "lib".into(),
                        "the unit tests in rust/src, named by module path (`producer::kafka_producer::tests::<name>`)"
                            .into(),
                    );
                    if target["doctest"].as_bool().unwrap_or(false) {
                        rust_units.insert("doc".into(), "the doctests of rust/src".into());
                    }
                },
                "test" => {
                    let note = if test {
                        ""
                    } else {
                        "; `test = false`, run only by its own make target"
                    };
                    rust_units.insert(target_name.into(), format!("the integration tests of rust/{src}{note}"));
                },
                kind @ ("bin" | "example" | "bench") if test => {
                    rust_units.insert(format!("{kind}:{target_name}"), format!("the tests of rust/{src}"));
                },
                _ => {},
            }
        }
        packages.insert(dir, name);
    }

    let c_dir = Path::new(REPO_ROOT).join("c");
    let ctests = ctests(&fs::read_to_string(c_dir.join("CMakeLists.txt"))?, |source| {
        fs::read_to_string(c_dir.join(source)).with_context(|| format!("reading c/{source}"))
    })?;

    Ok(Inventory {
        packages,
        rust_units,
        doctest_packages,
        ctests,
        python_dir: Path::new(REPO_ROOT).join("python"),
        javascript_dir: Path::new(REPO_ROOT).join("javascript"),
    })
}

/// The ctests of a `CMakeLists.txt`, each with the functions its program's
/// source, read by `read`, passes to `RUN_TEST`. `c/tests/test_filter.h` names
/// a program after its source file, so a ctest `<name>` must run the program
/// built from `test_<name>.c`.
fn ctests(
    cmake: &str,
    read: impl Fn(&str) -> anyhow::Result<String>,
) -> anyhow::Result<BTreeMap<String, BTreeSet<String>>> {
    // `add_executable(<exe> <source>)` and `add_test(NAME <name> COMMAND <exe>)`.
    let call = |line: &str, command: &str| {
        let rest = line.trim().strip_prefix(command)?.strip_prefix('(')?;
        let words: Vec<String> = rest.split(')').next()?.split_whitespace().map(str::to_string).collect();
        Some(words)
    };
    let sources: BTreeMap<String, String> = cmake
        .lines()
        .filter_map(|line| call(line, "add_executable"))
        .filter_map(|words| Some((words.first()?.clone(), words.get(1)?.clone())))
        .collect();
    let mut ctests = BTreeMap::new();
    for words in cmake.lines().filter_map(|line| call(line, "add_test")) {
        let (Some("NAME"), Some(name), Some("COMMAND"), Some(exe)) = (
            words.first().map(String::as_str),
            words.get(1),
            words.get(2).map(String::as_str),
            words.get(3),
        ) else {
            continue;
        };
        let source = sources
            .get(exe)
            .with_context(|| format!("ctest {name:?}: no add_executable for {exe:?}"))?;
        let file_name = Path::new(source).file_name().and_then(|n| n.to_str()).unwrap_or_default();
        if file_name != format!("test_{name}.c") {
            bail!("ctest {name:?} runs {source}, but its source must be test_{name}.c for C_TEST_FILTER");
        }
        let functions = read(source)?
            .lines()
            .filter_map(|line| line.trim().strip_prefix("RUN_TEST("))
            .filter_map(|rest| {
                let function: String = rest
                    .trim_start()
                    .chars()
                    .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                    .collect();
                (!function.is_empty()).then_some(function)
            })
            .collect();
        ctests.insert(name.clone(), functions);
    }
    Ok(ctests)
}

/// The kind of a cargo target: `lib` for every library crate type.
fn target_kind(kinds: &Value) -> &'static str {
    let kinds: Vec<&str> = kinds.as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    let has = |kind: &str| kinds.contains(&kind);
    if ["lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro"]
        .iter()
        .any(|k| has(k))
    {
        "lib"
    } else if has("test") {
        "test"
    } else if has("bin") {
        "bin"
    } else if has("example") {
        "example"
    } else if has("bench") {
        "bench"
    } else {
        "other"
    }
}

/// The `rust` section key of a test unit.
fn unit_key(package: &str, kind: &str, name: &str) -> String {
    match (package, kind) {
        (ROOT_PACKAGE, "lib") => "lib".into(),
        (ROOT_PACKAGE, "doc") => "doc".into(),
        (ROOT_PACKAGE, "test") => name.into(),
        (ROOT_PACKAGE, _) => format!("{kind}:{name}"),
        _ => package.into(),
    }
}

// ── select-tests ───────────────────────────────────────────────────────────

/// The options of `select-tests` and `pre-push`.
struct SelectOptions {
    base: String,
    agent: String,
    model: String,
    timeout: Duration,
    reuse: bool,
}

/// Parses `[--base <ref>] [--agent <command>] [--model <model>]
/// [--timeout <seconds>]`, and `[--reuse]` when `task` takes it.
fn select_options(task: &str, args: &[String], takes_reuse: bool) -> anyhow::Result<SelectOptions> {
    let mut options = SelectOptions {
        base: DEFAULT_BASE.to_string(),
        agent: DEFAULT_AGENT.to_string(),
        model: DEFAULT_MODEL.to_string(),
        timeout: Duration::from_secs(DEFAULT_AGENT_TIMEOUT_SECS),
        reuse: false,
    };
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        let mut value = || args.next().cloned().with_context(|| format!("{arg} needs a value"));
        match arg.as_str() {
            "--base" => options.base = value()?,
            "--agent" => options.agent = value()?,
            "--model" => options.model = value()?,
            "--timeout" => {
                let secs = value()?;
                let secs: u64 = secs
                    .parse()
                    .with_context(|| format!("--timeout: {secs:?} is not a number of seconds"))?;
                options.timeout = Duration::from_secs(secs);
            },
            "--reuse" if takes_reuse => options.reuse = true,
            other => bail!("{task}: unknown argument {other:?}"),
        }
    }
    Ok(options)
}

/// `select-tests [--base <ref>] [--agent <command>] [--model <model>]
/// [--timeout <seconds>] [--reuse]`.
pub fn select(args: &[String]) -> anyhow::Result<()> {
    let options = select_options("select-tests", args, true)?;
    let head = git(&["rev-parse", "HEAD"])?;
    let target = named_target().unwrap_or_else(|| target_of(Path::new(SELECTION_DIR)));
    select_into(&options, &head, &target)
}

/// Selects for the working tree at `head` and writes the selection to
/// `target`: the file it is, or the file for `head` in the folder it is, of
/// which every selection but the `KEPT_SELECTIONS` most recent is then
/// deleted.
fn select_into(options: &SelectOptions, head: &str, target: &Target) -> anyhow::Result<()> {
    let SelectOptions { base, agent, model, timeout, reuse } = options;
    let (timeout, reuse) = (*timeout, *reuse);
    let agent: Vec<&str> = agent.split_whitespace().collect();
    let Some((program, agent_args)) = agent.split_first() else {
        bail!("select-tests: --agent is empty");
    };

    let (path, dir) = match target {
        Target::File(path) => (path.clone(), None),
        Target::Dir(dir) => (dir_file(dir, head), Some(dir.as_path())),
    };
    let head = head.to_string();
    if reuse {
        match reuse_obstacle(&path, &head) {
            None => {
                eprintln!(
                    "select-tests: keeping {}, made at HEAD for the current working tree",
                    path.display()
                );
                return Ok(());
            },
            Some(reason) => eprintln!("select-tests: selecting again, {} cannot be kept: {reason}", path.display()),
        }
    }

    // A failed run must not leave the previous selection in force.
    if path.exists() {
        fs::remove_file(&path).with_context(|| format!("removing {}", path.display()))?;
    }

    let merge_base = git(&["merge-base", base, "HEAD"])?;
    let changes = changed_files(&merge_base)?;
    let tree = working_tree(Path::new(REPO_ROOT), &selection_files())?;
    let made = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());

    let mut selection = Map::new();
    selection.insert("version".into(), FORMAT_VERSION.into());
    selection.insert("base".into(), base.clone().into());
    selection.insert("merge_base".into(), merge_base.clone().into());
    selection.insert("head".into(), head.clone().into());
    selection.insert("created".into(), made.into());
    selection.insert("tree".into(), tree.into());
    selection.insert("changed_files".into(), changes.clone().into());

    if changes.is_empty() {
        eprintln!("select-tests: no change from {base}, so no test is selected");
    } else {
        let inventory = inventory()?;
        let prompt = prompt(base, &merge_base, &head, &changes, &inventory);
        eprintln!(
            "select-tests: asking `{}` ({} changed files)...",
            agent.join(" "),
            changes.len()
        );
        let mut command = Command::new(program);
        command
            .args(agent_args)
            .args(["--model", model])
            .args(["--restricted", "--strict-mcp-config", "--tools", AGENT_BUILTIN_TOOLS])
            .args(["--allowedTools", AGENT_TOOLS, "--disallowedTools", AGENT_DENIED_TOOLS])
            .args(["-p", &prompt])
            .current_dir(REPO_ROOT);
        let (status, answer) = run_with_deadline("select-tests", &mut command, timeout)?;
        if !status.success() {
            bail!("select-tests: the agent failed ({status}):\n{answer}");
        }
        let answer_json = extract_json(&answer).with_context(|| format!("the agent's answer:\n{answer}"))?;
        let chosen = validate(&answer_json, &inventory).with_context(|| format!("the agent's answer:\n{answer}"))?;
        selection.extend(chosen);
    }

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    }
    fs::write(&path, serde_json::to_string_pretty(&Value::Object(selection.clone()))? + "\n")
        .with_context(|| format!("writing {}", path.display()))?;
    eprintln!("select-tests: wrote {}", path.display());
    print_summary("select-tests", &selection);
    if let Some(dir) = dir {
        prune(dir)?;
    }
    Ok(())
}

// ── pre-push ───────────────────────────────────────────────────────────────

/// `pre-push [--base <ref>] [--agent <command>] [--model <model>]
/// [--timeout <seconds>]`, run by the pre-push hook with the hook's standard
/// input: one `<local ref> <local commit> <remote ref> <remote commit>` line
/// per pushed ref.
///
/// When HEAD is pushed to a branch and its committed `test-selection/` folder holds no
/// selection made for it, it selects for HEAD (keeping a selection already
/// made for it in the folder), commits the folder, and exits with 1: git has
/// chosen the commits it pushes before the hook runs, so the push stops, to
/// be repeated with the new commit. Otherwise the push goes on: when HEAD is
/// not pushed or already carries its selection, and, with no selection and so
/// every test running in CI, when the working tree holds changes HEAD does not
/// or the selection fails. A tag, or any ref outside `refs/heads/`, is never
/// given a selection commit: it keeps the commit it was pushed with.
pub fn pre_push(args: &[String]) -> anyhow::Result<()> {
    let (remote, args) = remote_option(args)?;
    let mut options = select_options("pre-push", &args, false)?;
    options.reuse = true;
    let mut refs = String::new();
    std::io::Read::read_to_string(&mut std::io::stdin(), &mut refs).context("reading the pushed refs")?;
    let head = git(&["rev-parse", "HEAD"])?;
    if !pushes(&refs, &head) {
        return Ok(());
    }
    let repo = Path::new(REPO_ROOT);
    let excluded = selection_files();
    let head_tree = commit_tree(repo, &head, &excluded)?;
    if let Some(path) = committed_selection(&head_tree)? {
        eprintln!("pre-push: HEAD carries {path}, made for it");
        return Ok(());
    }
    if working_tree(repo, &excluded)? != head_tree {
        eprintln!(
            "pre-push: the working tree holds changes HEAD does not, so no test selection is made for HEAD and CI \
             runs every test; commit or stash them and push again to make one"
        );
        return Ok(());
    }
    if let Err(e) = select_into(&options, &head, &target_of(Path::new(SELECTION_DIR))) {
        eprintln!("pre-push: the test selection failed, so the push goes on without one and CI runs every test: {e:#}");
        return Ok(());
    }
    git(&["add", "-A", "--", SELECTION_DIR])?;
    if git(&["status", "--porcelain", "--", SELECTION_DIR])?.is_empty() {
        return Ok(());
    }
    let made_at = head.get(..COMMIT_ABBREV).unwrap_or(&head);
    let message = format!("Test selection for {made_at}");
    git(&["commit", "--no-verify", "-q", "-m", &message, "--", SELECTION_DIR])?;
    let commit = git(&["rev-parse", "HEAD"])?;
    let short = commit.get(..COMMIT_ABBREV).unwrap_or(&commit);
    eprintln!("pre-push: committed {short} \"{message}\", which this push does not include");
    let others = refs.lines().count() - head_branch_refs(&refs, &head).count();
    if others > 0 {
        eprintln!("pre-push: this push also updates {others} other ref(s), which stop with it: push them again");
    }
    let Some(remote) = remote.filter(|remote| !remote.trim().is_empty()) else {
        eprintln!("pre-push: the hook was given no remote, so the push stops; push again");
        std::process::exit(1);
    };
    let command = env::var("GIT_PUSH_COMMAND")
        .ok()
        .filter(|command| !command.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_PUSH_COMMAND.to_string());
    let push_args = repush_args(&refs, &head, &commit, |ancestor| {
        Command::new("git")
            .arg("-C")
            .arg(REPO_ROOT)
            .args(["merge-base", "--is-ancestor", ancestor, &head])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    });
    eprintln!("pre-push: pushing it: {command} {remote} {}", push_args.join(" "));
    let status = Command::new("sh")
        .arg("-c")
        .arg(format!("{command} \"$@\""))
        .arg("sh")
        .arg(&remote)
        .args(&push_args)
        .current_dir(REPO_ROOT)
        .stdin(Stdio::null())
        .status()
        .with_context(|| format!("running {command}"))?;
    if status.success() {
        eprintln!(
            "pre-push: pushed {short} with its test selection; this push of {} stops with an error, as git chose its \
             commits before the hook ran, and needs no repeating",
            head.get(..COMMIT_ABBREV).unwrap_or(&head)
        );
    } else {
        eprintln!("pre-push: `{command}` failed ({status}), so the push stops; push again");
    }
    std::process::exit(1);
}

/// The hook's `--remote <remote>`, the remote git passes the hook, taken out
/// of `args`, which keeps the other options.
fn remote_option(args: &[String]) -> anyhow::Result<(Option<String>, Vec<String>)> {
    let mut remote = None;
    let mut rest = Vec::new();
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if arg == "--remote" {
            remote = Some(args.next().cloned().context("--remote needs a value")?);
        } else {
            rest.push(arg.clone());
        }
    }
    Ok((remote, rest))
}

/// The arguments, after the remote, that push `commit` to each remote ref the
/// hook's standard input `refs` pushes `head` to: `<commit>:<remote ref>`,
/// preceded by `--force-with-lease=<remote ref>:<remote commit>` when the ref
/// exists and its commit is not an ancestor of `head` (`is_ancestor`), so a
/// forced push stays forced but only over the commit git expected.
fn repush_args(refs: &str, head: &str, commit: &str, is_ancestor: impl Fn(&str) -> bool) -> Vec<String> {
    let mut leases = Vec::new();
    let mut refspecs = Vec::new();
    for (remote_ref, remote_commit) in head_branch_refs(refs, head) {
        if !remote_commit.bytes().all(|b| b == b'0') && !is_ancestor(remote_commit) {
            leases.push(format!("--force-with-lease={remote_ref}:{remote_commit}"));
        }
        refspecs.push(format!("{commit}:{remote_ref}"));
    }
    leases.into_iter().chain(refspecs).collect()
}

/// Whether the hook's standard input `refs` pushes the commit `head` to a
/// branch.
fn pushes(refs: &str, head: &str) -> bool {
    head_branch_refs(refs, head).next().is_some()
}

/// The `(remote ref, remote commit)` of each line of the hook's standard input
/// `refs` that pushes the commit `head` to a branch, a remote ref under
/// `refs/heads/`. A tag on HEAD is left out, so the hook never moves it to the
/// selection commit.
fn head_branch_refs<'a>(refs: &'a str, head: &'a str) -> impl Iterator<Item = (&'a str, &'a str)> + 'a {
    refs.lines().filter_map(move |line| {
        let fields: Vec<&str> = line.split_whitespace().collect();
        let [_, local, remote_ref, remote_commit] = fields[..] else {
            return None;
        };
        (local == head && remote_ref.starts_with("refs/heads/")).then_some((remote_ref, remote_commit))
    })
}

/// The selection HEAD's committed folder holds for the tree `tree`, `None`
/// when it holds none.
fn committed_selection(tree: &str) -> anyhow::Result<Option<String>> {
    let listing = git(&["ls-tree", "--name-only", "HEAD", &format!("{SELECTION_DIR}/")])?;
    for path in listing.lines() {
        if !Path::new(path)
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(is_selection_name)
        {
            continue;
        }
        let text = git(&["show", &format!("HEAD:{path}")])?;
        let Ok(Value::Object(selection)) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        if mismatch_with(&selection, tree).is_none() {
            return Ok(Some(path.to_string()));
        }
    }
    Ok(None)
}

fn prompt(base: &str, merge_base: &str, head: &str, changes: &[String], inventory: &Inventory) -> String {
    let joined = changes.join("\n");
    let changes = if joined.len() <= MAX_INLINE_CHANGES {
        format!("The changed files (git status letter, then the path):\n\n{joined}\n")
    } else {
        format!(
            "{} files changed, too many to list here: read them with `git diff --name-status {merge_base}` and `git \
             ls-files --others --exclude-standard`.\n",
            changes.len()
        )
    };
    let rust_units: String = inventory
        .rust_units
        .iter()
        .map(|(key, description)| format!("  - `{key}`: {description}\n"))
        .collect();
    let python_suites: String = PYTHON_SUITES
        .iter()
        .map(|(name, dir)| {
            format!(
                "  - `{name}`: pytest paths or node ids under python/{dir}, relative to python/ (`{dir}/<file>.py`, \
                 `{dir}/<file>.py::<test>`)\n"
            )
        })
        .collect();
    let ctest_names = inventory.ctests.keys().cloned().collect::<Vec<_>>().join(", ");
    let javascript_suites: String = JAVASCRIPT_SUITES
        .iter()
        .map(|(name, dir, _, what)| {
            format!(
                "  - \"{name}\": {what}; test files under javascript/{dir}, relative to javascript/ \
                 (`{dir}/<file>.test.js`, or `{dir}/<subdirectory>/` for every test file in it)\n"
            )
        })
        .collect();
    let dotnet_suites: String = DOTNET_SUITES
        .iter()
        .map(|(name, what, namespaces)| {
            let namespaces = namespaces.iter().map(|n| format!("`{n}`")).collect::<Vec<_>>().join(" or ");
            format!("  - `{name}`: {what}; each entry starts with {namespaces}\n")
        })
        .collect();
    format!(
        "You choose the tests to run for a change to this repository: a Kafka client in Rust (rust/) with C (c/), \
         Python (python/), .NET (dotnet/) and Node.js (javascript/) bindings; CLAUDE.md describes the layout. Read the change, the code it touches and the tests \
         that exercise that code, then answer with every test the change can affect and no other.

Rules:
- A test can be affected directly or through another language. The C tests run the Rust core through the C FFI \
         (rust/src/ffi). The Python tests run it through python/_confluentkafka.c and the FFI. The .NET tests run it through the \
         P/Invoke declarations of dotnet/src/Confluent.Kafka and the FFI. The JavaScript tests run it through the \
         TypeScript layer (javascript/src), the Node-API addon (javascript/native) and the FFI; the JavaScript side reads \
         Java only from the committed javascript/java-index.json. The gRPC arms (c.integration, python.grpc, \
         dotnet.grpc, javascript.grpc) run the Rust integration harness (rust/tests/integration) against the C, Python, \
         .NET and JavaScript bindings (the .NET gRPC server is dotnet/grpc-server, the JavaScript one \
         javascript/grpc-server). dotnet.examples runs the harness's admin examples test against \
         dotnet/examples/AdminApis, so through the .NET binding and the FFI.
- When in doubt, include the test. A change to build files (Cargo.toml, Cargo.lock, build.rs, Makefiles, CMakeLists.txt, \
         pyproject.toml, setup.py, *.csproj, *.sln, Directory.Build.props, package.json, package-lock.json, binding.gyp, \
         tsconfig*.json, jest.config.cjs), the code generator, shared test support, or anything you cannot trace includes \
         every suite it can reach.
- Leave out a suite no change can affect. A change only to documentation or comments affects no test, except a Rust \
         doc comment with a code block, which is a doctest (`rust.doc`).
- Do not build or run anything: read files and use git.

The change is `git diff {merge_base}` run in the repository root, working-tree changes included, plus the untracked files: \
         base `{base}`, merge base {merge_base}, HEAD {head}.
{changes}
Answer with one JSON object in a ```json block, and nothing after it. Every member is optional. In each list, `[]` runs \
         the whole suite, a missing member runs nothing, and an entry runs only what it names; prefer whole files or modules \
         to single tests.

- \"rust\": an object mapping test units to lists of libtest name filters (a filter selects the tests whose full name \
         contains it, such as `producer::` or `common::record::default_record_batch::`). The units:
{rust_units}- \"c\": an object with
  - \"unit\": ctest names, among: {ctest_names}; an entry `<name>:<function>` runs only that test function of \
         the program, one passed to `RUN_TEST` in c/tests/test_<name>.c
  - \"integration\": filters of the `__grpc_c` tests of the `integration` unit (names such as `producer::<case>__grpc_c`)
- \"python\": an object with
  - \"typecheck\": `[]` to run mypy --strict over python/confluent_kafka
{python_suites}  - \"grpc\": filters of the `__grpc_python` tests of the `integration` unit
- \"dotnet\": an object whose lists hold fully qualified name prefixes of .NET tests, a namespace or a class (such as \
         `Confluent.Kafka.UnitTests.ProducerRecordTests`), each running the tests whose full name contains it:
{dotnet_suites}  - \"grpc\": filters of the `__grpc_dotnet` tests of the `integration` unit (they also select the \
         `__grpc_dotnet_async` ones)
  - \"examples\": filters of the `admin_examples_test::` tests of the `integration` unit, run against the .NET admin \
         examples (dotnet/examples/AdminApis) instead of the Rust ones (rust/examples/admin)
- \"javascript\": an object with
{javascript_suites}  - \"typecheck\": `[]` to run the type checks of every test file and every example and the check of the \
         declarations and the exports map against the committed API report (javascript/Makefile's typecheck-tests, \
         typecheck-examples and check-api)
  - \"package\": `[]` to pack the npm packages with this machine's addon linked statically, install them into a \
         fresh project and run the smoke program there (javascript/Makefile's pack-check: binding.gyp, package.json, \
         .semaphore/pack-npm.sh, .semaphore/test-npm.sh, .semaphore/check-npm.py, and anything the packed files are \
         built from)
  - \"grpc\": filters of the `__grpc_js` tests of the `integration` unit
- \"reasons\": an object mapping each member you include (`rust.lib`, `c.unit`, `python.unit`, ...) to one sentence on why.
"
    )
}

/// The JSON object of the agent's answer: its last ```json block, or else the
/// text from its first `{` to its last `}`.
fn extract_json(answer: &str) -> anyhow::Result<Value> {
    let block = answer
        .rsplit_once("```json")
        .and_then(|(_, rest)| rest.split_once("```"))
        .map(|(block, _)| block);
    let text = match block {
        Some(block) => block,
        None => {
            let start = answer.find('{').context("no JSON object in the answer")?;
            let end = answer.rfind('}').context("no JSON object in the answer")?;
            answer.get(start..=end).context("no JSON object in the answer")?
        },
    };
    serde_json::from_str(text).context("the answer's JSON does not parse")
}

/// Runs `command` with no stdin and its stderr inherited, and returns its exit
/// status and stdout. Kills it and fails, naming `task`, when it has not
/// exited within `timeout`.
pub(crate) fn run_with_deadline(
    task: &str,
    command: &mut Command,
    timeout: Duration,
) -> anyhow::Result<(std::process::ExitStatus, String)> {
    let program = command.get_program().to_string_lossy().into_owned();
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .with_context(|| format!("running {program}"))?;
    // Read stdout on its own thread, so a full pipe cannot stall the child.
    let mut stdout = child.stdout.take().context("the child's stdout")?;
    let reader = std::thread::spawn(move || {
        let mut out = Vec::new();
        std::io::Read::read_to_end(&mut stdout, &mut out).map(|_| out)
    });
    let deadline = Instant::now() + timeout;
    let status = loop {
        if let Some(status) = child.try_wait().with_context(|| format!("waiting for {program}"))? {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            bail!("{task}: {program} did not answer within {} s", timeout.as_secs());
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let out = reader
        .join()
        .map_err(|_| anyhow::anyhow!("reading {program}'s output"))?
        .with_context(|| format!("reading {program}'s output"))?;
    Ok((status, String::from_utf8_lossy(&out).into_owned()))
}

/// The sections of the agent's answer, checked against the inventory.
fn validate(answer: &Value, inventory: &Inventory) -> anyhow::Result<Map<String, Value>> {
    let Value::Object(answer) = answer else {
        bail!("the answer is not a JSON object");
    };
    let mut checked = Map::new();
    for (name, value) in answer {
        match name.as_str() {
            "rust" => {
                for (key, filters) in object(value, "rust")? {
                    if !inventory.rust_units.contains_key(key) {
                        bail!("rust: unknown unit {key:?}");
                    }
                    string_list(filters, &format!("rust.{key}"))?;
                }
            },
            "c" => {
                for (key, entries) in object(value, "c")? {
                    let entries = string_list(entries, &format!("c.{key}"))?;
                    match key.as_str() {
                        "unit" => {
                            for entry in &entries {
                                let (name, function) = match entry.split_once(':') {
                                    Some((name, function)) => (name, Some(function)),
                                    None => (entry.as_str(), None),
                                };
                                let Some(functions) = inventory.ctests.get(name) else {
                                    bail!("c.unit: unknown ctest {name:?}");
                                };
                                if let Some(function) = function.filter(|f| !functions.contains(*f)) {
                                    bail!("c.unit: ctest {name:?} has no test {function:?}");
                                }
                            }
                        },
                        "integration" => {},
                        other => bail!("c: unknown suite {other:?}"),
                    }
                }
            },
            "python" => {
                let mut suites = Map::new();
                for (key, entries) in object(value, "python")? {
                    let entries = string_list(entries, &format!("python.{key}"))?;
                    let entries = match key.as_str() {
                        "typecheck" if entries.is_empty() => entries,
                        "typecheck" => bail!("python.typecheck: expected [], got {entries:?}"),
                        "grpc" => entries,
                        suite => check_python_entries(&inventory.python_dir, suite, &entries)?,
                    };
                    suites.insert(key.clone(), entries.into_iter().map(Value::String).collect());
                }
                checked.insert(name.clone(), Value::Object(suites));
                continue;
            },
            "javascript" => {
                let mut suites = Map::new();
                for (key, entries) in object(value, "javascript")? {
                    let entries = string_list(entries, &format!("javascript.{key}"))?;
                    let entries = match key.as_str() {
                        "typecheck" if entries.is_empty() => entries,
                        "typecheck" => bail!("javascript.typecheck: expected [], got {entries:?}"),
                        "package" if entries.is_empty() => entries,
                        "package" => bail!("javascript.package: expected [], got {entries:?}"),
                        "grpc" => entries,
                        suite => check_javascript_entries(&inventory.javascript_dir, suite, &entries)?,
                    };
                    suites.insert(key.clone(), entries.into_iter().map(Value::String).collect());
                }
                checked.insert(name.clone(), Value::Object(suites));
                continue;
            },
            "dotnet" => {
                for (key, entries) in object(value, "dotnet")? {
                    let entries = string_list(entries, &format!("dotnet.{key}"))?;
                    // `grpc` and `examples` hold libtest filters of the `integration` unit.
                    if key != "grpc" && key != "examples" {
                        check_dotnet_entries(key, &entries)?;
                    }
                }
            },
            "reasons" => {},
            other => bail!("unknown member {other:?}"),
        }
        checked.insert(name.clone(), value.clone());
    }
    Ok(checked)
}

fn object<'a>(value: &'a Value, name: &str) -> anyhow::Result<&'a Map<String, Value>> {
    value
        .as_object()
        .with_context(|| format!("{name}: expected an object, got {value}"))
}

/// Each entry of a pytest suite names a file or directory inside the suite,
/// relative to `python/`, where pytest runs, or to the repository root: the
/// entries, relative to `python/`.
fn check_python_entries(python_dir: &Path, suite: &str, entries: &[String]) -> anyhow::Result<Vec<String>> {
    let Some((_, dir)) = PYTHON_SUITES.iter().find(|(name, _)| *name == suite) else {
        bail!("python: unknown suite {suite:?}");
    };
    let mut relative = Vec::new();
    for entry in entries {
        let in_python = entry.strip_prefix("python/").unwrap_or(entry);
        let path = Path::new(in_python.split("::").next().unwrap_or(in_python));
        let inside = path.starts_with(dir) && path.components().all(|c| matches!(c, std::path::Component::Normal(_)));
        if !inside {
            bail!("python.{suite}: {entry:?} is not under python/{dir}");
        }
        if !python_dir.join(path).exists() {
            bail!("python.{suite}: python/{} does not exist", path.display());
        }
        relative.push(in_python.to_string());
    }
    Ok(relative)
}

/// Each entry of a Jest suite names a test file of the suite's Jest project, or
/// a directory holding some, relative to `javascript/`, where Jest runs, or to
/// the repository root: the entries, relative to `javascript/`, a directory
/// ending with `/`. Jest reads each as a regular expression matched against the
/// test files' paths, and the root Makefile passes them joined by spaces in
/// JEST_ARGS, so an entry holds only the characters of a plain path, and a
/// directory's trailing `/` keeps `test/unit/admin` from also running
/// `test/unit/admin_client.test.js`.
fn check_javascript_entries(javascript_dir: &Path, suite: &str, entries: &[String]) -> anyhow::Result<Vec<String>> {
    let Some((_, dir, recursive, _)) = JAVASCRIPT_SUITES.iter().find(|(name, ..)| *name == suite) else {
        bail!("javascript: unknown suite {suite:?}");
    };
    let mut relative = Vec::new();
    for entry in entries {
        let in_javascript = entry.strip_prefix("javascript/").unwrap_or(entry);
        if !in_javascript
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '/'))
        {
            bail!("javascript.{suite}: {entry:?} is not a plain path");
        }
        let path = Path::new(in_javascript);
        let inside = path.starts_with(dir) && path.components().all(|c| matches!(c, std::path::Component::Normal(_)));
        if !inside {
            bail!("javascript.{suite}: {entry:?} is not under javascript/{dir}");
        }
        let full = javascript_dir.join(path);
        if full.is_dir() {
            if !recursive && path != Path::new(dir) {
                bail!("javascript.{suite}: javascript/{dir} runs no test file of its subdirectories");
            }
            if !holds_test_file(&full, *recursive)? {
                bail!("javascript.{suite}: javascript/{} holds no test file", path.display());
            }
            relative.push(format!("{}/", in_javascript.trim_end_matches('/')));
        } else if full.is_file() {
            if !is_jest_test(path) || (!recursive && path.parent() != Some(Path::new(dir))) {
                bail!(
                    "javascript.{suite}: javascript/{} is not a test file of javascript/{dir}",
                    path.display()
                );
            }
            relative.push(in_javascript.to_string());
        } else {
            bail!("javascript.{suite}: javascript/{} does not exist", path.display());
        }
    }
    Ok(relative)
}

/// Whether `file` is a Jest test file, as `javascript/jest.config.cjs` matches them.
fn is_jest_test(file: &Path) -> bool {
    file.to_str().is_some_and(|name| name.ends_with(".test.js"))
}

/// Whether `dir`, or with `recursive` a directory under it, holds a test file.
fn holds_test_file(dir: &Path, recursive: bool) -> anyhow::Result<bool> {
    for entry in fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
        let path = entry?.path();
        if (path.is_file() && is_jest_test(&path)) || (recursive && path.is_dir() && holds_test_file(&path, true)?) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Each entry of a `dotnet test` suite is a name prefix inside the suite's
/// namespaces, made of the characters a .NET name can hold.
fn check_dotnet_entries(suite: &str, entries: &[String]) -> anyhow::Result<()> {
    let Some((_, _, namespaces)) = DOTNET_SUITES.iter().find(|(name, ..)| *name == suite) else {
        bail!("dotnet: unknown suite {suite:?}");
    };
    for entry in entries {
        if !entry.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.') {
            bail!("dotnet.{suite}: {entry:?} is not a namespace or class name");
        }
        let inside = namespaces.iter().any(|namespace| {
            entry
                .strip_prefix(namespace)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
        });
        if !inside {
            bail!("dotnet.{suite}: {entry:?} is not in {}", namespaces.join(" or "));
        }
    }
    Ok(())
}

/// The suites `selection` runs, two lines each: the suite with its entries
/// (`all` for the whole suite), then the agent's reason for it. Empty when it
/// selects no suite.
fn describe(selection: &Map<String, Value>) -> Vec<String> {
    let reasons = selection.get("reasons").and_then(Value::as_object);
    let mut lines = Vec::new();
    for language in ["rust", "c", "python", "dotnet", "javascript"] {
        let Some(Value::Object(sections)) = selection.get(language) else {
            continue;
        };
        for (name, entries) in sections {
            let key = format!("{language}.{name}");
            let entries: Vec<&str> = entries.as_array().into_iter().flatten().filter_map(Value::as_str).collect();
            let what = if entries.is_empty() {
                "all".to_string()
            } else {
                entries.join(", ")
            };
            lines.push(format!("  {key}: {what}"));
            let reason = reasons
                .and_then(|reasons| reasons.get(&key))
                .and_then(Value::as_str)
                .unwrap_or("(no reason given)");
            lines.push(format!("      why: {reason}"));
        }
    }
    lines
}

fn print_summary(prefix: &str, selection: &Map<String, Value>) {
    let lines = describe(selection);
    if lines.is_empty() {
        eprintln!("{prefix}: no test selected; only the builds and checks run");
    } else {
        eprintln!("{prefix}: selected (a suite not listed does not run):\n{}", lines.join("\n"));
    }
}

/// `show-test-selection`: whether the selection `TEST_SELECTION` names applies
/// to the working tree and, when it does, the suites it runs and why. CI runs
/// it first in each job, so the job log opens with what the selection trims.
pub fn show() -> anyhow::Result<()> {
    if env::var_os("TEST_SELECTION").is_none() {
        eprintln!("test-selection: TEST_SELECTION is not set, so every test runs");
        return Ok(());
    }
    if let Some(selection) = load()? {
        print_summary("test-selection", &selection);
    }
    Ok(())
}

// ── selected-cargo-test ────────────────────────────────────────────────────

/// One test executable `cargo test` would run.
struct Unit {
    key: String,
    executable: PathBuf,
    package_dir: PathBuf,
    package: String,
    order: (bool, u8, String),
}

/// `selected-cargo-test --section <section> -- <cargo test arguments>`: `cargo
/// test` restricted to the selection's `section`, which is either the `rust`
/// object of units or a list of filters applying to every unit.
pub fn cargo_test(args: &[String]) -> anyhow::Result<()> {
    let (options, cargo_args) = split_at_separator(args);
    let mut section_name = None;
    let mut options = options.iter();
    while let Some(option) = options.next() {
        match option.as_str() {
            "--section" => section_name = options.next().cloned(),
            other => bail!("selected-cargo-test: unknown argument {other:?}"),
        }
    }
    let section_name = section_name.context("selected-cargo-test: --section is required")?;
    let cargo = env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());

    let Some(selection) = load()? else {
        return run(Command::new(&cargo).arg("test").args(cargo_args));
    };
    let Some(selected) = section(&selection, &section_name) else {
        eprintln!(
            "test-selection: skipping `cargo test {}`: {section_name} is not selected",
            cargo_args.join(" ")
        );
        return Ok(());
    };

    let (cargo_options, harness) = split_at_separator(cargo_args);
    let has = |flag: &str| cargo_options.iter().any(|o| o == flag || o.starts_with(&format!("{flag}=")));
    let doc_only = has("--doc");
    let runs_doc = doc_only || !TARGET_FLAGS.iter().any(|flag| has(flag));
    let fail_fast = !has("--no-fail-fast");
    let inventory = inventory()?;

    let mut failed = Vec::new();
    let mut report = |key: &str, ok: bool| -> anyhow::Result<()> {
        if !ok {
            if fail_fast {
                bail!("test-selection: {key} failed");
            }
            failed.push(key.to_string());
        }
        Ok(())
    };

    if !doc_only {
        let (units, library_paths) = build_units(&cargo, cargo_options, &inventory)?;
        for unit in &units {
            match unit_choice(selected, &section_name, &unit.key)? {
                Choice::Skip => {
                    eprintln!(
                        "test-selection: skipping {} ({}): not selected",
                        unit.key,
                        unit.executable.display()
                    )
                },
                choice => report(&unit.key, run_unit(unit, harness, &choice, &library_paths)?)?,
            }
        }
    }

    if runs_doc {
        let packages = invocation_packages(cargo_options, &inventory);
        let choices = packages
            .iter()
            .filter(|package| inventory.doctest_packages.contains(*package))
            .map(|package| unit_choice(selected, &section_name, &unit_key(package, "doc", "")))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let filters = merge_choices(choices);
        match filters {
            Choice::Skip => eprintln!("test-selection: skipping the doctests (not selected)"),
            filters => {
                let mut command = Command::new(&cargo);
                command.arg("test").args(cargo_options);
                if !doc_only {
                    command.arg("--doc");
                }
                command.arg("--").args(harness);
                // Doctests run through cargo, so they cannot be listed and
                // intersected with filters the invocation already gives:
                // those alone select the superset.
                if let Choice::Only(filters) = filters {
                    if split_harness(harness).0.is_empty() {
                        command.args(filters);
                    }
                }
                report("doc", run(&mut command).is_ok())?;
            },
        }
    }

    if !failed.is_empty() {
        bail!("test-selection: failed: {}", failed.join(", "));
    }
    Ok(())
}

fn split_at_separator(args: &[String]) -> (&[String], &[String]) {
    match args.iter().position(|arg| arg == "--") {
        Some(at) => (&args[..at], &args[at + 1..]),
        None => (args, &[]),
    }
}

fn unit_choice(selected: &Value, section_name: &str, key: &str) -> anyhow::Result<Choice> {
    match selected {
        Value::Object(units) => choice(units.get(key), &format!("{section_name}.{key}")),
        list => choice(Some(list), section_name),
    }
}

/// One choice for units run together: everything if one runs everything, the
/// union of the filters otherwise.
fn merge_choices(choices: Vec<Choice>) -> Choice {
    let mut filters = BTreeSet::new();
    let mut any = false;
    for choice in choices {
        match choice {
            Choice::Skip => {},
            Choice::All => return Choice::All,
            Choice::Only(only) => {
                any = true;
                filters.extend(only);
            },
        }
    }
    if any {
        Choice::Only(filters.into_iter().collect())
    } else {
        Choice::Skip
    }
}

/// The packages a cargo invocation covers.
fn invocation_packages(cargo_options: &[String], inventory: &Inventory) -> Vec<String> {
    if cargo_options.iter().any(|o| o == "--workspace" || o == "--all") {
        return inventory.packages.values().cloned().collect();
    }
    let mut packages = Vec::new();
    let mut options = cargo_options.iter();
    while let Some(option) = options.next() {
        if option == "-p" || option == "--package" {
            packages.extend(options.next().cloned());
        } else if let Some(package) = option.strip_prefix("--package=") {
            packages.push(package.to_string());
        }
    }
    if packages.is_empty() {
        packages.push(ROOT_PACKAGE.to_string());
    }
    packages
}

/// Builds what `cargo test <cargo_options>` builds, and returns the test
/// executables it would run, in cargo's order, with the native library
/// directories the build scripts reported.
fn build_units(
    cargo: &str,
    cargo_options: &[String],
    inventory: &Inventory,
) -> anyhow::Result<(Vec<Unit>, Vec<PathBuf>)> {
    let mut child = Command::new(cargo)
        .arg("test")
        .args(cargo_options)
        .args(["--no-run", "--message-format=json-render-diagnostics"])
        .stdout(Stdio::piped())
        .spawn()?;
    let mut units: Vec<Unit> = Vec::new();
    let mut library_paths = Vec::new();
    for line in BufReader::new(child.stdout.take().context("cargo stdout")?).lines() {
        let Ok(message) = serde_json::from_str::<Value>(&line?) else {
            continue;
        };
        match message["reason"].as_str() {
            Some("compiler-artifact") if message["profile"]["test"].as_bool() == Some(true) => {
                let Some(executable) = message["executable"].as_str() else {
                    continue;
                };
                let manifest = Path::new(message["manifest_path"].as_str().unwrap_or_default());
                let package_dir = manifest.parent().map(Path::to_path_buf).unwrap_or_default();
                let package = inventory.packages.get(&package_dir).cloned().unwrap_or_default();
                let kind = target_kind(&message["target"]["kind"]);
                let name = message["target"]["name"].as_str().unwrap_or_default().to_string();
                let kind_order = ["lib", "bin", "test", "example", "bench"]
                    .iter()
                    .position(|k| *k == kind)
                    .unwrap_or(5);
                let executable = PathBuf::from(executable);
                if units.iter().any(|unit| unit.executable == executable) {
                    continue;
                }
                units.push(Unit {
                    key: unit_key(&package, kind, &name),
                    order: (package != ROOT_PACKAGE, kind_order as u8, format!("{package}/{name}")),
                    executable,
                    package_dir,
                    package,
                });
            },
            Some("build-script-executed") => {
                for path in message["linked_paths"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                {
                    // `native=/dir`, `dependency=/dir`, ... or a bare `/dir`.
                    let path = path.split_once('=').map(|(_, dir)| dir).unwrap_or(path);
                    library_paths.push(PathBuf::from(path));
                }
            },
            _ => {},
        }
    }
    if !child.wait()?.success() {
        bail!("`cargo test {} --no-run` failed", cargo_options.join(" "));
    }
    units.sort_by(|a, b| a.order.cmp(&b.order));
    Ok((units, library_paths))
}

/// The positional filters of libtest arguments, and the arguments without
/// them, without `--skip` and without `--exact`.
fn split_harness(harness: &[String]) -> (Vec<String>, Vec<String>) {
    let mut filters = Vec::new();
    let mut rest = Vec::new();
    let mut args = harness.iter();
    while let Some(arg) = args.next() {
        if !arg.starts_with('-') {
            filters.push(arg.clone());
        } else if arg == "--skip" {
            args.next();
        } else if arg.starts_with("--skip=") || arg == "--exact" {
        } else {
            rest.push(arg.clone());
            if HARNESS_VALUE_FLAGS.contains(&arg.as_str()) {
                rest.extend(args.next().cloned());
            }
        }
    }
    (filters, rest)
}

/// Runs one test executable as `cargo test` does, with only the selected tests.
fn run_unit(unit: &Unit, harness: &[String], choice: &Choice, library_paths: &[PathBuf]) -> anyhow::Result<bool> {
    let args: Vec<String> = match choice {
        Choice::Skip => return Ok(true),
        Choice::All => harness.to_vec(),
        Choice::Only(filters) => {
            let (given, rest) = split_harness(harness);
            if given.is_empty() {
                harness.iter().chain(filters).cloned().collect()
            } else {
                // libtest ORs its filters, so the intersection of the
                // invocation's filters and the selection's is listed first.
                let names: Vec<String> = list_tests(unit, harness, library_paths)?
                    .into_iter()
                    .filter(|name| filters.iter().any(|filter| name.contains(filter.as_str())))
                    .collect();
                if names.is_empty() {
                    eprintln!(
                        "test-selection: skipping {}: no selected test matches {}",
                        unit.key,
                        given.join(" ")
                    );
                    return Ok(true);
                }
                rest.into_iter().chain(["--exact".to_string()]).chain(names).collect()
            }
        },
    };
    eprintln!("     Running {} ({})", unit.key, unit.executable.display());
    Ok(unit_command(unit, library_paths).args(&args).status()?.success())
}

/// The names of the tests the executable runs with these libtest arguments.
fn list_tests(unit: &Unit, harness: &[String], library_paths: &[PathBuf]) -> anyhow::Result<Vec<String>> {
    let mut args = Vec::new();
    let mut harness = harness.iter();
    while let Some(arg) = harness.next() {
        if arg == "--format" {
            harness.next();
        } else if !arg.starts_with("--format=") {
            args.push(arg.clone());
        }
    }
    let output = unit_command(unit, library_paths)
        .args(["--list", "--format", "terse"])
        .args(&args)
        .stderr(Stdio::inherit())
        .output()?;
    if !output.status.success() {
        bail!("listing the tests of {} failed", unit.executable.display());
    }
    Ok(String::from_utf8(output.stdout)?
        .lines()
        .filter_map(|line| line.strip_suffix(": test"))
        .map(str::to_string)
        .collect())
}

/// The executable's command in the environment `cargo test` gives it: run from
/// its package directory, with the build's library directories searched.
fn unit_command(unit: &Unit, library_paths: &[PathBuf]) -> Command {
    let variable = library_path_variable();
    let deps = unit.executable.parent().map(Path::to_path_buf).unwrap_or_default();
    let profile = deps.parent().map(Path::to_path_buf).unwrap_or_default();
    let mut paths: Vec<PathBuf> = library_paths.iter().cloned().chain([deps, profile]).collect();
    paths.extend(env::var_os(variable).iter().flat_map(env::split_paths));
    let mut command = Command::new(&unit.executable);
    command
        .current_dir(&unit.package_dir)
        .env("CARGO_MANIFEST_DIR", &unit.package_dir)
        .env("CARGO_PKG_NAME", &unit.package)
        .env(variable, env::join_paths(paths).unwrap_or_default());
    command
}

/// The variable of the dynamic library search path that cargo sets for the
/// programs it runs.
fn library_path_variable() -> &'static str {
    if cfg!(target_os = "macos") {
        "DYLD_FALLBACK_LIBRARY_PATH"
    } else {
        "LD_LIBRARY_PATH"
    }
}

/// The library search path `paths` without the directories under
/// `build_dir`, `None` when nothing is left.
///
/// `cargo xtask` is `cargo run`, which puts the build directory of this
/// program (`target/debug`, its `deps` and the build scripts' outputs) at the
/// front of the library search path. A command `selected-run` starts must not
/// inherit them: `target/debug/libconfluent_kafka.so` is whatever the last
/// debug build left there, often without the `ffi` feature, and the library
/// path wins over the `RUNPATH` with which the Python extension and the C
/// tests find the library they were built against. The toolchain directories
/// cargo adds hold only Rust's own libraries and stay.
fn without_build_dirs(paths: &std::ffi::OsStr, build_dir: &Path) -> Option<OsString> {
    let kept: Vec<PathBuf> = env::split_paths(paths).filter(|path| !path.starts_with(build_dir)).collect();
    if kept.is_empty() {
        None
    } else {
        env::join_paths(kept).ok()
    }
}

fn run(command: &mut Command) -> anyhow::Result<()> {
    let status = command.status().with_context(|| format!("running {command:?}"))?;
    if !status.success() {
        bail!("{command:?} failed ({status})");
    }
    Ok(())
}

// ── selected-run ───────────────────────────────────────────────────────────

/// `selected-run --section <section>... [--default <arg>]... [--ctest]
/// [--dotnet [--dotnet-filter <expr>]] [-C <dir>] -- <command>`: runs the
/// command in `dir` when the selection selects the section, or one of the
/// sections when several are given, which then select the union of their
/// entries (or there is no selection). An argument `{}` stands for the selected entries, or the
/// `--default` arguments when the whole suite is selected; with `--ctest` it
/// stands for `-R <regex>` matching the selected programs, the entries going to
/// the programs in `C_TEST_FILTER` (`c/tests/test_filter.h`), or for nothing; with
/// `--dotnet` for `--filter <expr>` selecting the tests whose full name
/// contains an entry, and-ed with the `--dotnet-filter` expression (which may
/// be empty), or for that expression alone. Inside a longer argument
/// (`JEST_ARGS={}`), `{}` stands for the same arguments joined by spaces.
pub fn selected_run(args: &[String]) -> anyhow::Result<()> {
    let (options, command) = split_at_separator(args);
    let mut section_names = Vec::new();
    let mut defaults = Vec::new();
    let mut ctest = false;
    let mut dotnet = false;
    let mut dotnet_base = String::new();
    let mut dir = PathBuf::from(".");
    let mut options = options.iter();
    while let Some(option) = options.next() {
        let mut value = || options.next().cloned().with_context(|| format!("{option} needs a value"));
        match option.as_str() {
            "--section" => section_names.push(value()?),
            "--default" => defaults.push(value()?),
            "--ctest" => ctest = true,
            "--dotnet" => dotnet = true,
            "--dotnet-filter" => dotnet_base = value()?,
            // The last `-C` wins, so a Makefile can append its own.
            "-C" => dir = PathBuf::from(value()?),
            other => bail!("selected-run: unknown argument {other:?}"),
        }
    }
    if section_names.is_empty() {
        bail!("selected-run: --section is required");
    }
    let not_selected = match section_names.as_slice() {
        [name] => format!("{name} is not selected"),
        names => format!("none of {} is selected", names.join(", ")),
    };
    let Some((program, command_args)) = command.split_first() else {
        bail!("selected-run: no command after --");
    };

    let choice = match load()? {
        None => Choice::All,
        Some(selection) => merge_choices(
            section_names
                .iter()
                .map(|name| choice(section(&selection, name), name))
                .collect::<anyhow::Result<_>>()?,
        ),
    };
    let mut c_test_filter = None;
    let selected: Vec<String> = match choice {
        Choice::Skip => {
            eprintln!("test-selection: skipping `{}`: {not_selected}", command.join(" "));
            return Ok(());
        },
        Choice::All if ctest => Vec::new(),
        Choice::All if dotnet => dotnet_filter(&dotnet_base, None),
        Choice::All => defaults,
        Choice::Only(entries) if ctest => {
            let (args, filter) = ctest_args(&entries);
            c_test_filter = Some(filter);
            args
        },
        Choice::Only(names) if dotnet => dotnet_filter(&dotnet_base, Some(&names)),
        Choice::Only(entries) => entries,
    };
    let argv = expand_selected(command_args, &selected);
    let mut command = Command::new(program);
    command.args(argv).current_dir(dir);
    let variable = library_path_variable();
    let build_dir = env::current_exe()?.parent().map(Path::to_path_buf);
    if let (Some(paths), Some(build_dir)) = (env::var_os(variable), build_dir) {
        match without_build_dirs(&paths, &build_dir) {
            Some(kept) => command.env(variable, kept),
            None => command.env_remove(variable),
        };
    }
    if let Some(filter) = c_test_filter {
        command.env("C_TEST_FILTER", filter);
    }
    run(&mut command)
}

/// The command's arguments with `{}` standing for `selected`: an argument `{}`
/// for one argument each, and a `{}` inside a longer argument for them joined
/// by spaces.
fn expand_selected(command_args: &[String], selected: &[String]) -> Vec<String> {
    let mut argv = Vec::new();
    for arg in command_args {
        if arg == "{}" {
            argv.extend(selected.iter().cloned());
        } else {
            argv.push(arg.replace("{}", &selected.join(" ")));
        }
    }
    argv
}

/// The ctest arguments and the `C_TEST_FILTER` value (`c/tests/test_filter.h`)
/// running these `c.unit` entries: ctest names, or `<name>:<function>` for one
/// test function of a program.
fn ctest_args(entries: &[String]) -> (Vec<String>, String) {
    let mut names: Vec<String> = Vec::new();
    for entry in entries {
        let name = entry.split_once(':').map_or(entry.as_str(), |(name, _)| name);
        if !names.iter().any(|n| n == name) {
            names.push(name.to_string());
        }
    }
    (vec!["-R".into(), ctest_regex(&names)], entries.join(","))
}

/// A ctest `-R` regex matching exactly these test names.
fn ctest_regex(names: &[String]) -> String {
    let escape = |name: &String| {
        name.chars()
            .flat_map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' {
                    vec![c]
                } else {
                    vec!['\\', c]
                }
            })
            .collect::<String>()
    };
    format!("^({})$", names.iter().map(escape).collect::<Vec<_>>().join("|"))
}

/// The `dotnet test` arguments running the tests `base` (a `--filter`
/// expression, possibly empty) selects whose full name contains one of
/// `names`, or every test `base` selects.
fn dotnet_filter(base: &str, names: Option<&[String]>) -> Vec<String> {
    // The characters a `--filter` value gives a meaning to.
    let escape = |name: &String| {
        name.chars()
            .flat_map(|c| {
                if "\\()&|=!~".contains(c) {
                    vec!['\\', c]
                } else {
                    vec![c]
                }
            })
            .collect::<String>()
    };
    let selected = names.map(|names| {
        names
            .iter()
            .map(|name| format!("FullyQualifiedName~{}", escape(name)))
            .collect::<Vec<_>>()
            .join("|")
    });
    let base = base.trim();
    let expression = match (base.is_empty(), selected) {
        (true, None) => return Vec::new(),
        (true, Some(selected)) => selected,
        (false, None) => base.to_string(),
        (false, Some(selected)) => format!("({base})&({selected})"),
    };
    vec!["--filter".into(), expression]
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn test_choice() {
        assert_eq!(choice(None, "s").unwrap(), Choice::Skip);
        assert_eq!(choice(Some(&json!([])), "s").unwrap(), Choice::All);
        assert_eq!(
            choice(Some(&json!(["a", "b"])), "s").unwrap(),
            Choice::Only(strings(&["a", "b"]))
        );
        assert_eq!(
            choice(Some(&json!(["--skip"])), "s").unwrap_err().to_string(),
            "s: entry \"--skip\" starts with '-'"
        );
        assert!(choice(Some(&json!({})), "s").is_err());
    }

    #[test]
    fn test_section() {
        let selection = json!({"python": {"unit": ["test/unit/x.py"]}});
        let selection = selection.as_object().unwrap();
        assert_eq!(section(selection, "python.unit"), Some(&json!(["test/unit/x.py"])));
        assert_eq!(section(selection, "python.static"), None);
        assert_eq!(section(selection, "c.unit"), None);
    }

    #[test]
    fn test_unit_choice_object_and_list() {
        let units = json!({"lib": ["producer::"], "admin": []});
        assert_eq!(
            unit_choice(&units, "rust", "lib").unwrap(),
            Choice::Only(strings(&["producer::"]))
        );
        assert_eq!(unit_choice(&units, "rust", "admin").unwrap(), Choice::All);
        assert_eq!(unit_choice(&units, "rust", "consumer").unwrap(), Choice::Skip);
        let list = json!(["producer::"]);
        assert_eq!(
            unit_choice(&list, "c.integration", "integration").unwrap(),
            Choice::Only(strings(&["producer::"]))
        );
    }

    #[test]
    fn test_merge_choices() {
        assert_eq!(merge_choices(vec![Choice::Skip, Choice::Skip]), Choice::Skip);
        assert_eq!(merge_choices(vec![Choice::Only(strings(&["a"])), Choice::All]), Choice::All);
        assert_eq!(
            merge_choices(vec![
                Choice::Only(strings(&["b"])),
                Choice::Skip,
                Choice::Only(strings(&["a", "b"]))
            ]),
            Choice::Only(strings(&["a", "b"]))
        );
    }

    #[test]
    fn test_without_build_dirs() {
        let build_dir = Path::new("/repo/rust/target/debug");
        let paths = env::join_paths([
            "/repo/rust/target/debug",
            "/repo/rust/target/debug/deps",
            "/repo/rust/target/debug/build/zstd-sys-0123/out",
            "/toolchain/lib",
            "/usr/local/lib",
            "/repo/rust/target/release",
        ])
        .unwrap();
        let kept = without_build_dirs(&paths, build_dir).unwrap();
        assert_eq!(
            env::split_paths(&kept).collect::<Vec<_>>(),
            [
                PathBuf::from("/toolchain/lib"),
                PathBuf::from("/usr/local/lib"),
                PathBuf::from("/repo/rust/target/release"),
            ]
        );

        let only_build = env::join_paths(["/repo/rust/target/debug", "/repo/rust/target/debug/deps"]).unwrap();
        assert_eq!(without_build_dirs(&only_build, build_dir), None);
    }

    #[test]
    fn test_split_harness() {
        let (filters, rest) = split_harness(&strings(&[
            "--skip",
            "__grpc",
            "integration_tests::",
            "--test-threads",
            "2",
            "--exact",
            "--nocapture",
        ]));
        assert_eq!(filters, strings(&["integration_tests::"]));
        assert_eq!(rest, strings(&["--test-threads", "2", "--nocapture"]));
    }

    #[test]
    fn test_unit_key() {
        assert_eq!(unit_key(ROOT_PACKAGE, "lib", "confluent_kafka"), "lib");
        assert_eq!(unit_key(ROOT_PACKAGE, "doc", ""), "doc");
        assert_eq!(unit_key(ROOT_PACKAGE, "test", "admin"), "admin");
        assert_eq!(unit_key(ROOT_PACKAGE, "example", "x"), "example:x");
        assert_eq!(unit_key("generator", "bin", "message_generator"), "generator");
    }

    #[test]
    fn test_target_kind() {
        assert_eq!(target_kind(&json!(["lib", "staticlib", "cdylib"])), "lib");
        assert_eq!(target_kind(&json!(["proc-macro"])), "lib");
        assert_eq!(target_kind(&json!(["test"])), "test");
        assert_eq!(target_kind(&json!(["bin"])), "bin");
    }

    #[test]
    fn test_is_selection_change() {
        let files = strings(&["test-selection", ".test-selection-commit.json"]);
        assert!(is_selection_change("A test-selection/test-selection-0123456789ab.json", &files));
        assert!(is_selection_change("D test-selection/test-selection-ba9876543210.json", &files));
        assert!(is_selection_change("M .test-selection-commit.json", &files));
        assert!(is_selection_change(
            "R100 test-selection/test-selection-0123456789ab.json .test-selection-commit.json",
            &files
        ));
        assert!(!is_selection_change(
            "R100 test-selection/test-selection-0123456789ab.json rust/x.json",
            &files
        ));
        assert!(!is_selection_change("M rust/test-selection/x.json", &files));
        assert!(!is_selection_change("A test-selection-other/x.json", &files));
        assert!(!is_selection_change("M rust/src/lib.rs", &files));
        assert!(!is_selection_change("M", &files));
    }

    #[test]
    fn test_target_of_and_dir_file() {
        let root = Path::new(REPO_ROOT);
        assert_eq!(
            target_of(Path::new(".test-selection-commit.json")),
            Target::File(root.join(".test-selection-commit.json"))
        );
        assert_eq!(target_of(Path::new(SELECTION_DIR)), Target::Dir(root.join(SELECTION_DIR)));
        let head = "0123456789abcdef0123456789abcdef01234567";
        assert_eq!(
            dir_file(Path::new("d"), head),
            Path::new("d").join("test-selection-0123456789ab.json")
        );
        assert_eq!(dir_file(Path::new("d"), "abc"), Path::new("d").join("test-selection-abc.json"));
    }

    #[test]
    fn test_is_selection_name() {
        assert!(is_selection_name("test-selection-0123456789ab.json"));
        assert!(!is_selection_name("test-selection-.json"));
        assert!(!is_selection_name("test-selection-0123456789ab.json.tmp"));
        assert!(!is_selection_name("notes.json"));
    }

    #[test]
    fn test_stale_keeps_the_four_most_recent() {
        let dated = |entries: &[(u64, &str)]| entries.iter().map(|&(t, n)| (t, n.to_string())).collect::<Vec<_>>();
        assert!(stale(dated(&[(3, "c"), (1, "a"), (2, "b")])).is_empty());
        assert!(stale(dated(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")])).is_empty());
        let mut removed = stale(dated(&[(5, "e"), (1, "a"), (6, "f"), (3, "c"), (2, "b"), (4, "d")]));
        removed.sort();
        assert_eq!(removed, strings(&["a", "b"]));
        // A file that cannot be read is dated 0, so it goes first.
        assert_eq!(
            stale(dated(&[(0, "x"), (1, "a"), (2, "b"), (3, "c"), (4, "d")])),
            strings(&["x"])
        );
    }

    #[test]
    fn test_pushes() {
        let head = "0123456789abcdef0123456789abcdef01234567";
        let other = "89abcdef0123456789abcdef0123456789abcdef";
        let zero = "0000000000000000000000000000000000000000";
        assert!(pushes(&format!("refs/heads/b {head} refs/heads/b {other}\n"), head));
        assert!(pushes(
            &format!("refs/heads/a {other} refs/heads/a {zero}\nrefs/heads/b {head} refs/heads/b {zero}\n"),
            head
        ));
        assert!(!pushes(&format!("refs/heads/a {other} refs/heads/a {head}\n"), head));
        assert!(!pushes(&format!("(delete) {zero} refs/heads/b {head}\n"), head));
        assert!(
            !pushes(&format!("refs/tags/v1 {head} refs/tags/v1 {zero}\n"), head),
            "a tag on HEAD"
        );
        assert!(
            pushes(&format!("HEAD {head} refs/heads/b#confluentinc {zero}\n"), head),
            "an Airlock ref"
        );
        assert!(!pushes("", head));
    }

    #[test]
    fn test_repush_args() {
        let head = "0123456789abcdef0123456789abcdef01234567";
        let commit = "fedcba9876543210fedcba9876543210fedcba98";
        let base = "1111111111111111111111111111111111111111";
        let rewritten = "2222222222222222222222222222222222222222";
        let zero = "0000000000000000000000000000000000000000";
        let is_ancestor = |c: &str| c == base;
        assert_eq!(
            repush_args(&format!("refs/heads/b {head} refs/heads/b {base}\n"), head, commit, is_ancestor),
            strings(&[&format!("{commit}:refs/heads/b")]),
            "a fast-forward needs no lease"
        );
        assert_eq!(
            repush_args(&format!("refs/heads/b {head} refs/heads/b {zero}\n"), head, commit, is_ancestor),
            strings(&[&format!("{commit}:refs/heads/b")]),
            "a new ref needs no lease"
        );
        assert_eq!(
            repush_args(
                &format!("refs/heads/a {base} refs/heads/a {zero}\nrefs/heads/b {head} refs/heads/c {rewritten}\n"),
                head,
                commit,
                is_ancestor
            ),
            strings(&[
                &format!("--force-with-lease=refs/heads/c:{rewritten}"),
                &format!("{commit}:refs/heads/c")
            ]),
            "only HEAD's refs are pushed, and a forced one keeps its lease"
        );
        assert_eq!(
            repush_args(
                &format!("refs/tags/v1 {head} refs/tags/v1 {zero}\nrefs/heads/b {head} refs/heads/b {base}\n"),
                head,
                commit,
                is_ancestor
            ),
            strings(&[&format!("{commit}:refs/heads/b")]),
            "a tag on HEAD keeps its commit"
        );
        assert!(repush_args("", head, commit, is_ancestor).is_empty());
    }

    #[test]
    fn test_remote_option() {
        let (remote, rest) = remote_option(&strings(&["--base", "b", "--remote", "origin", "--model", "m"])).unwrap();
        assert_eq!(remote.as_deref(), Some("origin"));
        assert_eq!(rest, strings(&["--base", "b", "--model", "m"]));
        assert_eq!(remote_option(&strings(&["--base", "b"])).unwrap().0, None);
        assert_eq!(
            remote_option(&strings(&["--remote"])).unwrap_err().to_string(),
            "--remote needs a value"
        );
    }

    #[test]
    fn test_dir_selections_and_prune() {
        let dir = env::temp_dir().join(format!("xtask-test-selection-dir-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        assert!(dir_selections(&dir).unwrap().is_empty(), "a missing folder holds none");
        prune(&dir).unwrap();
        fs::create_dir_all(&dir).unwrap();
        for made in 1..=6u64 {
            let selection = json!({"version": FORMAT_VERSION, "tree": format!("t{made}"), "created": made});
            fs::write(dir.join(format!("test-selection-c{made}.json")), selection.to_string()).unwrap();
        }
        fs::write(dir.join("test-selection-bad.json"), "not json").unwrap();
        fs::write(dir.join("README.md"), "kept").unwrap();

        let trees: Vec<String> = dir_selections(&dir)
            .unwrap()
            .iter()
            .map(|(_, s)| s["tree"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(trees, strings(&["t6", "t5", "t4", "t3", "t2", "t1"]), "the most recent first");

        prune(&dir).unwrap();
        let mut left: Vec<String> = fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        assert_eq!(
            left,
            strings(&[
                "README.md",
                "test-selection-c3.json",
                "test-selection-c4.json",
                "test-selection-c5.json",
                "test-selection-c6.json",
            ])
        );
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_working_tree() {
        let repo = env::temp_dir().join(format!("xtask-test-selection-{}", std::process::id()));
        let _ = fs::remove_dir_all(&repo);
        fs::create_dir_all(&repo).unwrap();
        let git = |args: &[&str]| git_in(&repo, &[], args).unwrap();
        git(&["init", "-q"]);
        fs::write(repo.join(".gitignore"), "*.log\n").unwrap();
        fs::write(repo.join("a.txt"), "a\n").unwrap();
        git(&["add", "-A"]);
        git(&[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-q",
            "-m",
            "init",
        ]);
        let excluded = strings(&["test-selection", ".test-selection-commit.json"]);
        let tree = || working_tree(&repo, &excluded).unwrap();

        let clean = tree();
        assert_eq!(clean, git(&["rev-parse", "HEAD^{tree}"]));
        assert_eq!(commit_tree(&repo, "HEAD", &excluded).unwrap(), clean);
        fs::create_dir_all(repo.join("test-selection")).unwrap();
        fs::write(repo.join("test-selection").join("test-selection-0123.json"), "{}").unwrap();
        fs::write(repo.join(".test-selection-commit.json"), "{}").unwrap();
        fs::write(repo.join("x.log"), "ignored").unwrap();
        assert_eq!(tree(), clean, "the selection folder and file and ignored files are left out");
        fs::remove_file(repo.join(".test-selection-commit.json")).unwrap();
        git(&["add", "test-selection"]);
        git(&[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-q",
            "-m",
            "selection",
        ]);
        assert_eq!(tree(), clean, "a committed selection folder is left out");
        assert_eq!(
            commit_tree(&repo, "HEAD", &excluded).unwrap(),
            clean,
            "a commit adding a selection still matches it"
        );
        assert_ne!(git(&["rev-parse", "HEAD^{tree}"]), clean);

        fs::write(repo.join("a.txt"), "b\n").unwrap();
        let edited = tree();
        assert_ne!(edited, clean, "an edit to a tracked file");
        fs::write(repo.join("new.txt"), "n\n").unwrap();
        assert_ne!(tree(), edited, "an untracked file");
        fs::remove_file(repo.join("new.txt")).unwrap();
        fs::write(repo.join("a.txt"), "a\n").unwrap();
        assert_eq!(tree(), clean);
        assert_eq!(git(&["status", "--porcelain"]), "", "the real index is left as it is");
        fs::remove_dir_all(&repo).unwrap();
    }

    #[test]
    fn test_extract_json() {
        let answer = "Looking...\n```json\n{\"rust\": {}}\n```\nDone.";
        assert_eq!(extract_json(answer).unwrap(), json!({"rust": {}}));
        assert_eq!(
            extract_json("The answer: {\"c\": {\"unit\": []}}").unwrap(),
            json!({"c": {"unit": []}})
        );
        assert!(extract_json("no object").is_err());
    }

    #[test]
    fn test_ctest_regex() {
        assert_eq!(
            ctest_regex(&strings(&["mock_producer", "kafka_admin"])),
            "^(mock_producer|kafka_admin)$"
        );
        assert_eq!(ctest_regex(&strings(&["a.b"])), "^(a\\.b)$");
    }

    #[test]
    fn test_ctest_args() {
        assert_eq!(
            ctest_args(&strings(&["mock_producer:test_a", "kafka_future", "mock_producer:test_b"])),
            (
                strings(&["-R", "^(mock_producer|kafka_future)$"]),
                "mock_producer:test_a,kafka_future,mock_producer:test_b".to_string()
            )
        );
        assert_eq!(
            ctest_args(&strings(&["mock_producer"])),
            (strings(&["-R", "^(mock_producer)$"]), "mock_producer".to_string())
        );
    }

    #[test]
    fn test_ctests() {
        let cmake = "\
add_executable(test_mock_producer tests/test_mock_producer.c)
target_link_libraries(test_mock_producer unity)
add_test(NAME mock_producer COMMAND test_mock_producer)
";
        let source = "int main(void) {\n    RUN_TEST(test_a);\n    RUN_TEST( test_b );\n    RUN_TEST(test_c);\n}\n";
        let read = |path: &str| {
            assert_eq!(path, "tests/test_mock_producer.c");
            Ok(source.to_string())
        };
        let ctests = ctests(cmake, read).unwrap();
        assert_eq!(ctests.keys().collect::<Vec<_>>(), ["mock_producer"]);
        // `#func` drops the spaces of `RUN_TEST( test_b )`, as the parser does.
        assert_eq!(
            ctests["mock_producer"].iter().collect::<Vec<_>>(),
            ["test_a", "test_b", "test_c"]
        );

        let renamed = "add_executable(test_x tests/other.c)\nadd_test(NAME x COMMAND test_x)\n";
        assert_eq!(
            super::ctests(renamed, |_| Ok(String::new())).unwrap_err().to_string(),
            "ctest \"x\" runs tests/other.c, but its source must be test_x.c for C_TEST_FILTER"
        );
        assert_eq!(
            super::ctests("add_test(NAME x COMMAND test_x)\n", |_| Ok(String::new()))
                .unwrap_err()
                .to_string(),
            "ctest \"x\": no add_executable for \"test_x\""
        );
    }

    #[test]
    fn test_ctests_of_the_repository() {
        let c_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../c");
        let ctests = ctests(&fs::read_to_string(c_dir.join("CMakeLists.txt")).unwrap(), |source| {
            Ok(fs::read_to_string(c_dir.join(source))?)
        })
        .unwrap();
        assert!(ctests["mock_producer"].contains("test_destroy_null"));
        assert!(ctests.values().all(|functions| !functions.is_empty()));
    }

    #[test]
    fn test_dotnet_filter() {
        assert!(dotnet_filter("", None).is_empty());
        assert!(dotnet_filter("  ", None).is_empty());
        assert_eq!(dotnet_filter("A!~B", None), strings(&["--filter", "A!~B"]));
        assert_eq!(
            dotnet_filter("", Some(&strings(&["N.C", "N.D"]))),
            strings(&["--filter", "FullyQualifiedName~N.C|FullyQualifiedName~N.D"])
        );
        assert_eq!(
            dotnet_filter("FullyQualifiedName!~N.I", Some(&strings(&["N.C"]))),
            strings(&["--filter", "(FullyQualifiedName!~N.I)&(FullyQualifiedName~N.C)"])
        );
        assert_eq!(
            dotnet_filter("", Some(&strings(&["a(b)|c"]))),
            strings(&["--filter", "FullyQualifiedName~a\\(b\\)\\|c"])
        );
    }

    fn inventory_fixture() -> Inventory {
        Inventory {
            packages: BTreeMap::new(),
            rust_units: [("lib", ""), ("admin", "")]
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
            doctest_packages: BTreeSet::new(),
            ctests: [("mock_producer".to_string(), ["test_a".to_string()].into())].into(),
            python_dir: Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"),
            javascript_dir: Path::new(env!("CARGO_MANIFEST_DIR")).join("../../javascript"),
        }
    }

    #[test]
    fn test_validate() {
        let inventory = inventory_fixture();
        let answer = json!({
            "rust": {"lib": ["producer::"], "admin": []},
            "c": {"unit": ["mock_producer", "mock_producer:test_a"], "integration": []},
            "python": {"typecheck": [], "unit": ["test/unit"], "grpc": ["producer::"]},
            "dotnet": {
                "solution": ["Confluent.Kafka.UnitTests.ProducerRecordTests", "Confluent.Kafka.IntegrationTests"],
                "soak": [],
                "performance": ["Confluent.Kafka.Performance.Tests"],
                "grpc": ["producer::"],
                "examples": ["admin_examples_test::"],
            },
            "reasons": {"rust.lib": "the producer changed"},
        });
        assert_eq!(Value::Object(validate(&answer, &inventory).unwrap()), answer);

        let error = |answer: Value| validate(&answer, &inventory).unwrap_err().to_string();
        assert_eq!(error(json!({"rust": {"consumer": []}})), "rust: unknown unit \"consumer\"");
        assert_eq!(
            error(json!({"c": {"unit": ["kafka_admin"]}})),
            "c.unit: unknown ctest \"kafka_admin\""
        );
        assert_eq!(
            error(json!({"c": {"unit": ["kafka_admin:test_a"]}})),
            "c.unit: unknown ctest \"kafka_admin\""
        );
        assert_eq!(
            error(json!({"c": {"unit": ["mock_producer:test_b"]}})),
            "c.unit: ctest \"mock_producer\" has no test \"test_b\""
        );
        let from_root =
            json!({"python": {"unit": ["python/test/unit", "test/unit/conftest.py"], "grpc": ["python/x"]}});
        assert_eq!(
            Value::Object(validate(&from_root, &inventory).unwrap()),
            json!({"python": {"unit": ["test/unit", "test/unit/conftest.py"], "grpc": ["python/x"]}}),
            "an entry from the repository root is kept relative to python/; a gRPC filter is not a path"
        );
        assert_eq!(
            error(json!({"python": {"unit": ["python/test/static"]}})),
            "python.unit: \"python/test/static\" is not under python/test/unit"
        );
        assert_eq!(
            error(json!({"python": {"unit": ["test/static"]}})),
            "python.unit: \"test/static\" is not under python/test/unit"
        );
        assert_eq!(
            error(json!({"python": {"unit": ["test/unit/../static"]}})),
            "python.unit: \"test/unit/../static\" is not under python/test/unit"
        );
        assert_eq!(
            error(json!({"python": {"unit": ["test/unit/no_such_test.py::t"]}})),
            "python.unit: python/test/unit/no_such_test.py does not exist"
        );
        assert_eq!(
            error(json!({"python": {"typecheck": ["x"]}})),
            "python.typecheck: expected [], got [\"x\"]"
        );
        assert_eq!(error(json!({"dotnet": {"unit": []}})), "dotnet: unknown suite \"unit\"");
        assert_eq!(
            error(json!({"dotnet": {"soak": ["Confluent.Kafka.UnitTests"]}})),
            "dotnet.soak: \"Confluent.Kafka.UnitTests\" is not in Confluent.Kafka.Soak.Tests"
        );
        assert_eq!(
            error(json!({"dotnet": {"solution": ["Confluent.Kafka.UnitTestsX"]}})),
            "dotnet.solution: \"Confluent.Kafka.UnitTestsX\" is not in Confluent.Kafka.UnitTests or \
             Confluent.Kafka.IntegrationTests"
        );
        assert_eq!(
            error(json!({"dotnet": {"solution": ["Confluent.Kafka.UnitTests|x"]}})),
            "dotnet.solution: \"Confluent.Kafka.UnitTests|x\" is not a namespace or class name"
        );
        assert_eq!(error(json!({"java": {}})), "unknown member \"java\"");
    }

    #[test]
    fn test_validate_javascript() {
        let inventory = inventory_fixture();
        let answer = json!({
            "javascript": {
                "unit": ["test/unit/producer/", "javascript/test/unit/index.test.js", "test/unit/admin"],
                "integration_ssl": ["test/integration/admin_ssl.test.js"],
                "static": ["test/static"],
                "typecheck": [],
                "package": [],
                "grpc": ["producer::"],
            },
        });
        assert_eq!(
            Value::Object(validate(&answer, &inventory).unwrap()),
            json!({
                "javascript": {
                    "unit": ["test/unit/producer/", "test/unit/index.test.js", "test/unit/admin/"],
                    "integration_ssl": ["test/integration/admin_ssl.test.js"],
                    "static": ["test/static/"],
                    "typecheck": [],
                    "package": [],
                    "grpc": ["producer::"],
                },
            }),
            "an entry from the repository root is kept relative to javascript/, a directory ends with /, and a gRPC \
             filter is not a path"
        );

        let error = |answer: Value| validate(&answer, &inventory).unwrap_err().to_string();
        assert_eq!(error(json!({"javascript": {"lint": []}})), "javascript: unknown suite \"lint\"");
        assert_eq!(
            error(json!({"javascript": {"unit": ["test/integration/admin.test.js"]}})),
            "javascript.unit: \"test/integration/admin.test.js\" is not under javascript/test/unit"
        );
        assert_eq!(
            error(json!({"javascript": {"unit": ["test/unit/../static/x.test.js"]}})),
            "javascript.unit: \"test/unit/../static/x.test.js\" is not under javascript/test/unit"
        );
        assert_eq!(
            error(json!({"javascript": {"unit": ["test/unit/no_such.test.js"]}})),
            "javascript.unit: javascript/test/unit/no_such.test.js does not exist"
        );
        assert_eq!(
            error(json!({"javascript": {"unit": ["test/unit/a b.test.js"]}})),
            "javascript.unit: \"test/unit/a b.test.js\" is not a plain path"
        );
        assert_eq!(
            error(json!({"javascript": {"unit": ["test/unit/.*"]}})),
            "javascript.unit: \"test/unit/.*\" is not a plain path"
        );
        assert_eq!(
            error(json!({"javascript": {"integration": ["test/integration/_security.js"]}})),
            "javascript.integration: javascript/test/integration/_security.js is not a test file of \
             javascript/test/integration"
        );
        assert_eq!(
            error(json!({"javascript": {"typecheck": ["x"]}})),
            "javascript.typecheck: expected [], got [\"x\"]"
        );
        assert_eq!(
            error(json!({"javascript": {"package": ["x"]}})),
            "javascript.package: expected [], got [\"x\"]"
        );
    }

    #[test]
    fn test_expand_selected() {
        let command = strings(&["test-unit", "{}", "JEST_ARGS={}", "-v"]);
        assert_eq!(
            expand_selected(&command, &strings(&["a.test.js", "b/"])),
            strings(&["test-unit", "a.test.js", "b/", "JEST_ARGS=a.test.js b/", "-v"])
        );
        assert_eq!(expand_selected(&command, &[]), strings(&["test-unit", "JEST_ARGS=", "-v"]));
    }

    #[test]
    fn test_run_with_deadline() {
        let (status, out) = run_with_deadline(
            "select-tests",
            Command::new("sh").args(["-c", "echo answer"]),
            Duration::from_secs(10),
        )
        .unwrap();
        assert!(status.success());
        assert_eq!(out, "answer\n");

        let started = Instant::now();
        let error =
            run_with_deadline("select-tests", Command::new("sleep").arg("30"), Duration::from_secs(1)).unwrap_err();
        assert_eq!(error.to_string(), "select-tests: sleep did not answer within 1 s");
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn test_describe() {
        let selection = json!({
            "version": 2,
            "tree": "t",
            "rust": {"lib": ["producer::", "consumer::fetch"], "admin": []},
            "c": {"unit": ["mock_producer:test_a"]},
            "javascript": {"unit": ["test/unit/producer/"]},
            "reasons": {"rust.lib": "the producer changed", "c.unit": "the C producer binding changed"},
        });
        assert_eq!(
            describe(selection.as_object().unwrap()),
            strings(&[
                "  rust.admin: all",
                "      why: (no reason given)",
                "  rust.lib: producer::, consumer::fetch",
                "      why: the producer changed",
                "  c.unit: mock_producer:test_a",
                "      why: the C producer binding changed",
                "  javascript.unit: test/unit/producer/",
                "      why: (no reason given)",
            ])
        );
        assert!(describe(json!({"version": 2, "tree": "t"}).as_object().unwrap()).is_empty());
    }
}
