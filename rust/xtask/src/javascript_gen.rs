// Copyright 2026 Confluent Inc.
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

//! The generated files of the Node.js client (`javascript/src/`, TypeScript
//! sources that `make -C javascript build` compiles into `javascript/dist/`,
//! and `javascript/native/`, the addon's C sources), from the same Java
//! sources and FFI enum as the Python client's (`javascript/CLAUDE.md`,
//! "Generated files"):
//!
//!   - the error hierarchy ([`crate::error_hierarchy::js`]): one class per
//!     Python error class, in the folder of its Java package, plus
//!     `src/internal/error_registry.ts` and `native/error_payload.c`;
//!   - the config classes' constants ([`crate::config_consts::js`]);
//!   - the clients' configuration types ([`crate::config_types::js`]): the
//!     `ProducerConfigs` type, `src/producer/producer_configs.ts`, the
//!     consumer's `ConsumerConfigs` type, `src/consumer/consumer_configs.ts`,
//!     and the admin client's `AdminClientConfigs` type,
//!     `src/admin/admin_client_configs.ts`.
//!
//! Every generated file carries [`GENERATED_MARKER`]. A folder holding only
//! generated modules gets a generated `index.ts`; a folder that also holds
//! hand-written ones ([`MIXED_DIRS`]) keeps its hand-written `index.ts`, and the
//! generator owns the marked block in it ([`EXPORTS_BEGIN`]). A generated
//! module no generator produces any more (a `.ts`, or a `.js` left from the
//! JavaScript sources the client had before, or a `.c` / `.h` of the addon) is
//! removed by `generate` and reported by `check-generated`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

type Res<T> = anyhow::Result<T>;

/// The Node.js client's sources, relative to the repository root.
pub(crate) const JS_SRC: &str = "javascript/src";
/// The addon's C sources, where `native/error_payload.c` is generated.
const JS_NATIVE: &str = "javascript/native";

/// The marker of every generated module (in its leading comment block).
pub(crate) const GENERATED_MARKER: &str = "GENERATED, DO NOT EDIT";

/// The license header of a generated module.
pub(crate) const LICENSE: &str = "// Copyright 2026 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the \"License\");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an \"AS IS\" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
";

/// The header of a generated module: the license, then (after a blank line)
/// the marker naming what the module is generated from. tsc emits the strict
/// mode directive itself, so the module has none.
pub(crate) fn header(from: &str) -> String {
    format!(
        "{LICENSE}\n// {GENERATED_MARKER}. Produced by `cargo xtask generate-error-codes` from\n// {from};\n// `cargo xtask check-generated` checks it is up to date.\n"
    )
}

/// The src/ folders whose `index.ts` is hand-written (they also hold
/// hand-written modules); the generator owns only the marked block there.
/// `""` is `src/` itself.
const MIXED_DIRS: &[&str] = &[
    "",
    "admin",
    "common",
    "common/config",
    "common/metrics",
    "consumer",
    "producer",
];

/// The src/ folders whose `index.ts` is hand-written and which hold no
/// generated module: their parents' blocks do not export them.
const HAND_WRITTEN_DIRS: &[&str] = &["common/record", "common/security", "common/security/auth"];

pub(crate) const EXPORTS_BEGIN: &str = "// BEGIN GENERATED EXPORTS (cargo xtask generate-error-codes; do not edit)";
pub(crate) const EXPORTS_END: &str = "// END GENERATED EXPORTS";

/// The declaration every public `index.ts` carries (no JS is emitted for it):
/// tsc's CommonJS output sets `exports.__esModule`, so an interop default
/// import (`esModuleInterop`, Babel) reads a `default` that does not exist.
/// Declared, it makes TypeScript reject such an import (TS1192) instead of
/// letting it crash at run time; Node's own ESM default import still works.
pub(crate) const ES_MODULE_MARKER: &str = "export declare const __esModule: true;";

/// A generated file and its content.
pub(crate) type GeneratedFile = (PathBuf, String);

/// One generated public module: the class `name`, defined in
/// `src/<dir>/<stem>.ts` (`dir` is `""` for `src/` itself).
pub(crate) struct JsModule {
    pub dir: String,
    pub stem: String,
    pub name: String,
    pub content: String,
    /// What the module leaves out, each a sentence its header comment holds
    /// too, which a generated `index.ts` lists in its `@packageDocumentation`.
    pub notes: Vec<String>,
}

/// `import` path from a module in `from_dir` to `src/<to>` (`to` a path under
/// src/ without `.ts`).
pub(crate) fn rel_import(from_dir: &str, to: &str) -> String {
    let from: Vec<&str> = from_dir.split('/').filter(|s| !s.is_empty()).collect();
    let target: Vec<&str> = to.split('/').collect();
    let (dirs, file) = target.split_at(target.len() - 1);
    let common = from.iter().zip(dirs).take_while(|(a, b)| a == b).count();
    let up = from.len() - common;
    let mut parts: Vec<&str> = Vec::new();
    parts.extend(dirs[common..].iter().copied());
    parts.extend(file.iter().copied());
    let down = parts.join("/");
    if up == 0 {
        format!("./{down}")
    } else {
        format!("{}{down}", "../".repeat(up))
    }
}

/// `text` as the lines of a TSDoc block at `indent`, wrapped at 80 columns.
/// Python's reStructuredText ``code`` becomes Markdown `code`, outside a code fence.
///
/// Plain lines are re-flowed within their paragraph. A list item (a line
/// starting, after its indentation, with `- ` or `N. `) starts a block of its
/// own, wrapped with its continuation lines indented under its text; a code
/// fence and a table row are kept as they are. A wrap never starts a line
/// with a lone `-`, `+`, `*` or `N.`, which Markdown would read as a list
/// marker.
pub(crate) fn tsdoc(text: &str, indent: &str) -> String {
    // Python's reStructuredText code spans (` ``x`` `) become Markdown's, but
    // not on a Markdown fence line or inside a fence (the `javadoc` translator
    // writes a `<pre>` block as ```` ```java ````), which stays as it is.
    let mut in_fence = false;
    let text = text
        .lines()
        .map(|line| {
            let is_fence = line.trim_start().starts_with("```");
            let kept = is_fence || in_fence;
            if is_fence {
                in_fence = !in_fence;
            }
            let line = if kept {
                line.to_string()
            } else {
                line.replace("``", "`")
            };
            line.replace("*/", "*\\/")
        })
        .collect::<Vec<_>>()
        .join("\n");
    let width = 80usize.saturating_sub(indent.len() + 3);
    let mut out = vec![format!("{indent}/**")];
    // The block being filled: its first-line prefix, continuation prefix and words.
    let mut block: Option<(String, String, Vec<String>)> = None;
    let mut blank = false;
    let mut fence = false;
    let emit = |out: &mut Vec<String>, line: &str| {
        if line.is_empty() {
            out.push(format!("{indent} *"));
        } else {
            out.push(format!("{indent} * {line}"));
        }
    };
    let flush = |out: &mut Vec<String>, block: &mut Option<(String, String, Vec<String>)>| {
        let Some((first, cont, words)) = block.take() else {
            return;
        };
        let mut line = first.clone();
        let mut fresh = true;
        for w in words {
            let marker_like = w == "-" || w == "+" || w == "*" || is_ordinal(&w);
            if !fresh && line.len() + 1 + w.len() > width && !marker_like {
                emit(out, line.trim_end());
                line = cont.clone();
                fresh = true;
            }
            if !fresh {
                line.push(' ');
            }
            line.push_str(&w);
            fresh = false;
        }
        if !fresh {
            emit(out, line.trim_end());
        }
    };
    for raw in text.lines() {
        let trimmed = raw.trim_start();
        if fence || trimmed.starts_with("```") || trimmed.starts_with('|') {
            flush(&mut out, &mut block);
            if blank {
                emit(&mut out, "");
                blank = false;
            }
            if trimmed.starts_with("```") {
                fence = !fence;
            }
            emit(&mut out, raw.trim_end());
            continue;
        }
        if trimmed.is_empty() {
            flush(&mut out, &mut block);
            blank = out.len() > 1;
            continue;
        }
        let lead = &raw[..raw.len() - trimmed.len()];
        let marker = list_marker(trimmed);
        if blank {
            flush(&mut out, &mut block);
            emit(&mut out, "");
            blank = false;
        }
        if trimmed.starts_with('@') {
            // A TSDoc block tag (`@param`, `@returns`, ...) starts a block of
            // its own, its continuation lines indented by two.
            flush(&mut out, &mut block);
            let words = trimmed.split_whitespace().map(String::from).collect();
            block = Some((lead.to_string(), format!("{lead}  "), words));
        } else if let Some(m) = marker {
            flush(&mut out, &mut block);
            let first = format!("{lead}{m}");
            let cont = " ".repeat(first.len());
            let words = trimmed[m.len()..].split_whitespace().map(String::from).collect();
            block = Some((first, cont, words));
        } else {
            let words = trimmed.split_whitespace().map(String::from);
            match block.as_mut() {
                Some((_, _, w)) => w.extend(words),
                None => block = Some((String::new(), String::new(), words.collect())),
            }
        }
    }
    flush(&mut out, &mut block);
    out.push(format!("{indent} */"));
    out.join("\n")
}

/// The list marker `line` starts with: `- ` or `N. `.
fn list_marker(line: &str) -> Option<&str> {
    if line.starts_with("- ") {
        return Some(&line[..2]);
    }
    let digits = line.len() - line.trim_start_matches(|c: char| c.is_ascii_digit()).len();
    (digits > 0 && line[digits..].starts_with(". ")).then(|| &line[..digits + 2])
}

/// Whether `word` reads as an ordered-list marker (`3.`).
fn is_ordinal(word: &str) -> bool {
    word.strip_suffix('.')
        .is_some_and(|d| !d.is_empty() && d.chars().all(|c| c.is_ascii_digit()))
}

/// A TypeScript (JavaScript) single-quoted string literal.
pub(crate) fn js_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for c in s.chars() {
        match c {
            '\'' => out.push_str("\\'"),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}

fn parent_dir(dir: &str) -> Option<String> {
    if dir.is_empty() {
        None
    } else {
        Some(dir.rsplit_once('/').map(|(p, _)| p.to_string()).unwrap_or_default())
    }
}

/// The `export` lines of a folder's index for `members`: each class from its
/// module, by name. A child folder is never re-exported: each package has its
/// own import path, and an index re-exports only its own folder's classes
/// (javascript/CLAUDE.md, JavaScript Binding Conventions, Layout and modules).
fn export_lines(members: &[&JsModule]) -> Vec<String> {
    members
        .iter()
        .map(|m| format!("export {{ {} }} from './{}';", m.name, m.stem))
        .collect()
}

/// The marked block of a hand-written `index.ts` holding `lines`.
fn exports_block(lines: &[String]) -> String {
    let mut block = format!("{EXPORTS_BEGIN}\n");
    for l in lines {
        block.push_str(l);
        block.push('\n');
    }
    block.push_str(EXPORTS_END);
    block
}

/// The `index.ts` files and blocks for `modules`.
fn index_outputs(repo_root: &Path, modules: &[JsModule]) -> Res<Vec<(PathBuf, String)>> {
    let lib = repo_root.join(JS_SRC);
    let mut by_dir: BTreeMap<String, Vec<&JsModule>> = BTreeMap::new();
    for m in modules {
        by_dir.entry(m.dir.clone()).or_default().push(m);
    }
    // Folders the generator makes (with their generated parents up to a mixed one).
    let mut generated_dirs: BTreeSet<String> = BTreeSet::new();
    for dir in by_dir.keys() {
        let mut d = Some(dir.clone());
        while let Some(cur) = d {
            if MIXED_DIRS.contains(&cur.as_str()) {
                break;
            }
            if HAND_WRITTEN_DIRS.contains(&cur.as_str()) {
                anyhow::bail!("javascript: generated module in the hand-written folder src/{cur}");
            }
            generated_dirs.insert(cur.clone());
            d = parent_dir(&cur);
        }
    }
    let index_path = |dir: &str| -> PathBuf {
        if dir.is_empty() {
            lib.join("index.ts")
        } else {
            lib.join(dir).join("index.ts")
        }
    };
    let mut out = Vec::new();
    let all_dirs: BTreeSet<String> = by_dir.keys().cloned().chain(generated_dirs.iter().cloned()).collect();
    let mut mixed_seen: BTreeSet<String> = BTreeSet::new();
    for dir in &all_dirs {
        let mut members: Vec<&JsModule> = by_dir.get(dir).cloned().unwrap_or_default();
        members.sort_by(|a, b| a.name.cmp(&b.name));
        let lines = export_lines(&members);
        let path = index_path(dir);
        if MIXED_DIRS.contains(&dir.as_str()) {
            mixed_seen.insert(dir.clone());
            let current = fs::read_to_string(&path).map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
            out.push((
                path.clone(),
                splice(&current, EXPORTS_BEGIN, EXPORTS_END, &exports_block(&lines), &path)?,
            ));
            continue;
        }
        let what = if members.is_empty() {
            "a parent folder of generated modules".to_string()
        } else {
            format!("the generated modules of src/{dir}/")
        };
        let mut text = header(&format!("the Java sources ({what})"));
        text.push('\n');
        text.push_str(&format!(
            "// `{}`: {what}.\n\n",
            if dir.is_empty() {
                "src".to_string()
            } else {
                format!("src/{dir}")
            }
        ));
        // What the classes leave out, in the package's documentation
        // (javascript/CLAUDE.md, JavaScript Binding Conventions, Documentation, Q64).
        let noted: Vec<String> = members
            .iter()
            .flat_map(|m| m.notes.iter().map(move |n| format!("- `{}`: {n}", m.name)))
            .collect();
        if !noted.is_empty() {
            text.push_str(&tsdoc(
                &format!(
                    "The classes of the Java package this client has, generated from the Java sources.\n\n\
                     What they leave out:\n\n{}\n\n@packageDocumentation",
                    noted.join("\n")
                ),
                "",
            ));
            text.push_str("\n\n");
        }
        for l in &lines {
            text.push_str(l);
            text.push('\n');
        }
        if !lines.is_empty() {
            text.push('\n');
        }
        text.push_str(&format!(
            "// tsc's CommonJS output sets `exports.__esModule`: declared, a default import\n\
             // under `esModuleInterop` is a compile error rather than `undefined`.\n\
             {ES_MODULE_MARKER}\n"
        ));
        out.push((path, text));
    }
    // A mixed folder with nothing generated keeps an empty block.
    for dir in MIXED_DIRS {
        if mixed_seen.contains(*dir) {
            continue;
        }
        let path = index_path(dir);
        let current = fs::read_to_string(&path).map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
        let lines = export_lines(&[]);
        out.push((
            path.clone(),
            splice(&current, EXPORTS_BEGIN, EXPORTS_END, &exports_block(&lines), &path)?,
        ));
    }
    Ok(out)
}

/// `current` with the text from `begin` to `end` (both included) replaced by
/// `block`; the hand-written file must carry both markers.
fn splice(current: &str, begin: &str, end: &str, block: &str, path: &Path) -> Res<String> {
    match (current.find(begin), current.find(end)) {
        (Some(a), Some(b)) if a < b => Ok(format!("{}{}{}", &current[..a], block, &current[b + end.len()..])),
        _ => anyhow::bail!(
            "{}: the hand-written index.ts lacks the `{begin}` / `{end}` markers",
            path.display()
        ),
    }
}

/// Every generated file of the Node.js client: `(path, content)`.
pub fn outputs(repo_root: &Path) -> Res<Vec<(PathBuf, String)>> {
    let lib = repo_root.join(JS_SRC);
    let (mut modules, files) = crate::error_hierarchy::js::outputs(repo_root)?;
    let mut out = files;
    modules.extend(crate::config_consts::js::modules(repo_root)?);
    out.extend(crate::config_types::js::outputs(repo_root)?);
    let mut seen: BTreeSet<(String, String)> = BTreeSet::new();
    for m in &modules {
        if !seen.insert((m.dir.clone(), m.stem.clone())) {
            anyhow::bail!("javascript: two generated modules for src/{}/{}.ts", m.dir, m.stem);
        }
        let dir = if m.dir.is_empty() {
            lib.clone()
        } else {
            lib.join(&m.dir)
        };
        out.push((dir.join(format!("{}.ts", m.stem)), m.content.clone()));
    }
    out.extend(index_outputs(repo_root, &modules)?);
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

/// Generated files that no generator produces any more: a file carrying
/// [`GENERATED_MARKER`] that is not among `outputs`, a `.ts` (or a `.js`, of
/// the JavaScript sources the client had before its sources became
/// TypeScript) under src/, or a `.c` / `.h` of the addon under native/ (its
/// `build/` output left out).
fn orphaned(repo_root: &Path, outputs: &[(PathBuf, String)]) -> Res<Vec<PathBuf>> {
    let expected: BTreeSet<&PathBuf> = outputs.iter().map(|(p, _)| p).collect();
    let mut orphans = Vec::new();
    let roots: [(&str, &[&str]); 2] = [(JS_SRC, &[".ts", ".js"]), (JS_NATIVE, &[".c", ".h"])];
    for (root, kinds) in roots {
        let top = repo_root.join(root);
        if !top.is_dir() {
            continue;
        }
        let mut stack = vec![top.clone()];
        while let Some(dir) = stack.pop() {
            for entry in fs::read_dir(&dir)? {
                let path = entry?.path();
                if path.is_dir() {
                    if !(root == JS_NATIVE && path == top.join("build")) {
                        stack.push(path);
                    }
                    continue;
                }
                let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default();
                if !kinds.iter().any(|k| name.ends_with(k)) || expected.contains(&path) {
                    continue;
                }
                let text = fs::read_to_string(&path)?;
                if text.lines().take(20).any(|l| l.contains(GENERATED_MARKER)) {
                    orphans.push(path);
                }
            }
        }
    }
    orphans.sort();
    Ok(orphans)
}

/// Write every generated file and remove the orphaned ones. `make -C
/// javascript build` compiles them (tsc) into `javascript/dist/`.
pub fn generate(repo_root: &Path) -> Res<()> {
    let outputs = outputs(repo_root)?;
    for (path, content) in &outputs {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, content)?;
    }
    let orphans = orphaned(repo_root, &outputs)?;
    for path in &orphans {
        fs::remove_file(path)?;
    }
    println!(
        "✅ Wrote {} generated Node.js file(s), removed {} orphaned",
        outputs.len(),
        orphans.len()
    );
    Ok(())
}

/// The generated files that are stale, missing or orphaned.
pub fn check_up_to_date(repo_root: &Path) -> Res<Vec<PathBuf>> {
    let outputs = outputs(repo_root)?;
    let mut stale = Vec::new();
    for (path, expected) in &outputs {
        match fs::read_to_string(path) {
            Ok(actual) if &actual == expected => {},
            _ => stale.push(path.clone()),
        }
    }
    stale.extend(orphaned(repo_root, &outputs)?);
    Ok(stale)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rel_import() {
        assert_eq!(rel_import("", "_throwable"), "./_throwable");
        assert_eq!(rel_import("common/errors", "_throwable"), "../../_throwable");
        assert_eq!(rel_import("producer", "common/kafka_error"), "../common/kafka_error");
        assert_eq!(rel_import("common/errors", "common/kafka_error"), "../kafka_error");
        assert_eq!(rel_import("common/errors", "common/errors/api_error"), "./api_error");
    }

    #[test]
    fn test_tsdoc_keeps_list_items_and_never_starts_a_line_with_a_marker() {
        let long = "word ".repeat(20);
        let doc = tsdoc(
            &format!("Intro:\n\n- a {long}\n- b\n   1. nested\n   2. second\n\nAfter {long}- x."),
            "",
        );
        let lines: Vec<&str> = doc.lines().collect();
        assert_eq!(lines[1], " * Intro:");
        assert!(lines[3].starts_with(" * - a word"));
        // The item's continuation is indented under its text.
        assert!(lines[4].starts_with(" *   word"), "{doc}");
        assert!(lines.contains(&" * - b"));
        assert!(lines.contains(&" *    1. nested"));
        assert!(lines.contains(&" *    2. second"));
        for l in &lines {
            let t = l.trim_start_matches(" *").trim_start();
            assert!(!(t == "-" || t.starts_with("- x")), "{doc}");
        }
    }

    #[test]
    fn test_tsdoc_keeps_a_fence_as_it_is() {
        let doc = tsdoc(
            "Let:\n\n```java\nx = the current timestamp in seconds, on client\ny = the value of this configuration\nexp = x + y\n```\n\nA ``code`` span.",
            "",
        );
        assert_eq!(
            doc,
            "/**\n * Let:\n *\n * ```java\n * x = the current timestamp in seconds, on client\n * y = the value of this configuration\n * exp = x + y\n * ```\n *\n * A `code` span.\n */"
        );
    }

    #[test]
    fn test_tsdoc_wraps_and_escapes() {
        let doc = tsdoc("A ``code`` */ word.\n\nSecond paragraph.", "");
        assert_eq!(doc, "/**\n * A `code` *\\/ word.\n *\n * Second paragraph.\n */");
    }

    #[test]
    fn test_splice_needs_markers() {
        let p = Path::new("x/index.ts");
        let s = format!("a\n{EXPORTS_BEGIN}\nold\n{EXPORTS_END}\nb");
        let got = splice(&s, EXPORTS_BEGIN, EXPORTS_END, "NEW", p).unwrap();
        assert_eq!(got, "a\nNEW\nb");
        assert!(splice("a", EXPORTS_BEGIN, EXPORTS_END, "NEW", p).is_err());
    }

    #[test]
    fn test_export_lines_and_block() {
        let m = JsModule {
            dir: "producer".into(),
            stem: "x_error".into(),
            name: "XError".into(),
            content: String::new(),
            notes: Vec::new(),
        };
        let lines = export_lines(&[&m]);
        assert_eq!(lines, ["export { XError } from './x_error';"]);
        assert_eq!(exports_block(&lines), format!("{EXPORTS_BEGIN}\n{}\n{EXPORTS_END}", lines[0]));
        assert_eq!(exports_block(&[]), format!("{EXPORTS_BEGIN}\n{EXPORTS_END}"));
    }

    #[test]
    fn test_generated_index_declares_the_es_module_marker() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().and_then(Path::parent).unwrap();
        let all = outputs(root).unwrap();
        let errors = all
            .iter()
            .find(|(p, _)| p.ends_with("javascript/src/common/errors/index.ts"))
            .unwrap();
        assert!(errors.1.ends_with(&format!("{ES_MODULE_MARKER}\n")));
        assert!(errors.1.contains("export { ApiError } from './api_error';\n"));
    }

    #[test]
    fn test_orphaned_reports_stale_generated_sources_and_native_files() {
        let root = std::env::temp_dir().join(format!("javascript-gen-orphans-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let generated = format!("// {GENERATED_MARKER}\n");
        let files = [
            ("javascript/src/kept.ts", generated.as_str()),
            ("javascript/src/common/stale.ts", generated.as_str()),
            ("javascript/src/old.js", generated.as_str()),
            ("javascript/src/hand_written.ts", "// hand-written\n"),
            ("javascript/native/error_payload.c", generated.as_str()),
            ("javascript/native/stale_payload.c", generated.as_str()),
            ("javascript/native/stale.h", generated.as_str()),
            ("javascript/native/headers.c", "// hand-written\n"),
            ("javascript/native/build/Release/copy.c", generated.as_str()),
            ("javascript/native/binding.gyp", generated.as_str()),
        ];
        for (rel, text) in files {
            let path = root.join(rel);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, text).unwrap();
        }
        let outputs = [
            (root.join("javascript/src/kept.ts"), String::new()),
            (root.join("javascript/native/error_payload.c"), String::new()),
        ];
        let found = orphaned(&root, &outputs).unwrap();
        let _ = fs::remove_dir_all(&root);
        let rel: Vec<_> = found.iter().map(|p| p.strip_prefix(&root).unwrap().to_path_buf()).collect();
        assert_eq!(
            rel,
            [
                "javascript/native/stale.h",
                "javascript/native/stale_payload.c",
                "javascript/src/common/stale.ts",
                "javascript/src/old.js",
            ]
            .map(PathBuf::from)
        );
    }

    #[test]
    fn test_header_has_no_strict_directive() {
        let h = header("x");
        assert!(h.starts_with(LICENSE));
        assert!(h.contains(GENERATED_MARKER));
        assert!(!h.contains("use strict"));
    }
}
