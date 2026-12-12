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

//! `cargo xtask generate-debug-string`: the table of `c/examples/debug_string.h`, the code points
//! Rust's `{:?}` writes as `\u{<hex>}` in a `str`, and the expected strings of
//! `c/tests/test_debug_string.c`, both computed with the `{:?}` of the toolchain that compiles
//! the xtask, which `rust/rust-toolchain.toml` pins, as it pins the one that builds the Rust
//! examples. A bump of the pin changes the stamp in both files, so `check-generated` fails until
//! they are regenerated.

use std::fs;
use std::process::exit;

use anyhow::Context as _;

// From the xtask's own directory, so that the tests, which cargo runs there, find them too.
const HEADER: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../c/examples/debug_string.h");
const TEST: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../c/tests/test_debug_string.c");
const TOOLCHAIN: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../rust-toolchain.toml");
const BEGIN: &str = "generate-debug-string: begin";
const END: &str = "generate-debug-string: end";

/// The strings the C test prints, beside what Rust's `{:?}` prints for each.
const CASES: &[&str] = &[
    "orders",
    "say \"hi\"\\",
    "tab\tnew\nline\rend",
    "\u{1}\u{1f}\u{7f}",
    "café",
    "ünïcödé αβγ 日本",
    "❤\u{fe0f}",
    "👨\u{200d}👩\u{200d}👧",
    "e\u{301}",
    "\u{301}a",
    "\u{85}\u{80}\u{9f}",
    "a\u{a0}b",
    "soft\u{ad}hyphen",
    "\u{feff}bom",
    "zero\u{200b}width",
    "\u{200e}\u{200f}",
    "\u{2028}\u{2029}",
    "\u{2060}\u{2061}",
    "\u{e000}\u{f8ff}",
    "\u{10fffd}",
    "\u{e0041}",
    "👍🏽",
    "\u{20dd}\u{fe20}\u{ff9e}",
    "\u{1ab0}\u{1dc0}",
    "\u{61c}\u{6dd}\u{70f}",
    "\u{180e}",
    "\u{2003}",
    "\u{fffd}\u{fffc}",
    "\u{378}\u{3a2}",
    "x\u{36f}",
    "ｶﾞ:1:1:1",
    "\u{3000}\u{1680}",
    "\u{115f}\u{1160}\u{3164}\u{ffa0}",
    "\u{208f}\u{20c2}\u{20c5}",
    "\u{890}\u{8e2}\u{110bd}\u{13430}\u{1bca0}\u{1d173}",
    "\u{64b}\u{711}\u{1885}",
    "\u{e01ef}\u{f0000}",
];

/// What the generated blocks are stamped with: the pinned channel and the Unicode version of the
/// toolchain that runs this, which must be the pinned one.
fn stamp() -> anyhow::Result<String> {
    let toml = fs::read_to_string(TOOLCHAIN).with_context(|| format!("reading {TOOLCHAIN}"))?;
    let channel = toml
        .lines()
        .find_map(|line| {
            line.trim()
                .strip_prefix("channel = ")?
                .trim()
                .strip_prefix('"')?
                .strip_suffix('"')
        })
        .with_context(|| format!("no channel in {TOOLCHAIN}"))?;
    let (major, minor, patch) = char::UNICODE_VERSION;
    Ok(format!(
        "rustc {channel} of rust/rust-toolchain.toml, Unicode {major}.{minor}.{patch}"
    ))
}

/// Whether Rust's `{:?}` on a `str` writes `c` as `\u{<hex>}`: in the middle of a string, which
/// escapes the same characters as at its start.
fn escaped(c: char) -> bool {
    !matches!(c, '"' | '\\' | '\n' | '\r' | '\t') && format!("{:?}", format!("a{c}")) != format!("\"a{c}\"")
}

/// The escaped code points, as inclusive ranges in ascending order.
fn escaped_ranges() -> Vec<(u32, u32)> {
    let mut ranges: Vec<(u32, u32)> = Vec::new();
    for c in (0..=0x10FFFF).filter_map(char::from_u32).filter(|&c| escaped(c)) {
        let code_point = u32::from(c);
        match ranges.last_mut() {
            Some(last) if last.1 + 1 == code_point => last.1 = code_point,
            _ => ranges.push((code_point, code_point)),
        }
    }
    ranges
}

/// The table's lines, from its stamp to its closing brace.
fn table_block(stamp: &str) -> String {
    let ranges = escaped_ranges();
    let mut block = format!(
        "    /* {BEGIN} ({stamp}): {} ranges. */\n    static const uint32_t ranges[][2] = {{\n",
        ranges.len()
    );
    for line in ranges.chunks(5) {
        let entries: Vec<String> = line
            .iter()
            .map(|(low, high)| format!("{{0x{low:04X}, 0x{high:04X}}},"))
            .collect();
        block.push_str(&format!("        {}\n", entries.join(" ")));
    }
    block.push_str(&format!("    }};\n    /* {END} */\n"));
    block
}

/// `text` as a C string literal: printable ASCII as it is, everything else in octal.
fn c_literal(text: &str) -> String {
    let mut literal = String::from("\"");
    for byte in text.bytes() {
        match byte {
            b'"' => literal.push_str("\\\""),
            b'\\' => literal.push_str("\\\\"),
            b' '..=b'~' => literal.push(char::from(byte)),
            _ => literal.push_str(&format!("\\{byte:03o}")),
        }
    }
    literal.push('"');
    literal
}

/// The test's case lines, from its stamp to its closing brace.
fn cases_block(stamp: &str) -> String {
    let mut block = format!("// {BEGIN} ({stamp}).\nstatic const char *const RUST_CASES[][2] = {{\n");
    for case in CASES {
        block.push_str(&format!("    {{{}, {}}},\n", c_literal(case), c_literal(&format!("{case:?}"))));
    }
    block.push_str(&format!("}};\n// {END}\n"));
    block
}

/// `content` with the lines from the one holding `BEGIN` to the one holding `END` replaced by
/// `block`.
fn replace_block(path: &str, content: &str, block: &str) -> anyhow::Result<String> {
    let begin = content.find(BEGIN).with_context(|| format!("no `{BEGIN}` in {path}"))?;
    let begin = content[..begin].rfind('\n').map_or(0, |at| at + 1);
    let end = begin + content[begin..].find(END).with_context(|| format!("no `{END}` in {path}"))?;
    let end = content[end..].find('\n').map_or(content.len(), |at| end + at + 1);
    Ok(format!("{}{block}{}", &content[..begin], &content[end..]))
}

/// The two files as they should be.
fn expected() -> anyhow::Result<Vec<(&'static str, String)>> {
    let stamp = stamp()?;
    [(HEADER, table_block(&stamp)), (TEST, cases_block(&stamp))]
        .into_iter()
        .map(|(path, block)| {
            let actual = fs::read_to_string(path).with_context(|| format!("reading {path}"))?;
            Ok((path, replace_block(path, &actual, &block)?))
        })
        .collect()
}

/// Prints the table and the test's cases, or with `--write` rewrites them in both files.
pub fn generate(args: &[String]) -> anyhow::Result<()> {
    let write = args.iter().any(|arg| arg == "--write");
    let stamp = stamp()?;
    if !write {
        print!("{}\n{}", table_block(&stamp), cases_block(&stamp));
        return Ok(());
    }
    for (path, content) in expected()? {
        fs::write(path, content).with_context(|| format!("writing {path}"))?;
        println!("Wrote {path}");
    }
    Ok(())
}

/// Fails when `debug_string.h` or its test is not what `generate-debug-string --write` writes.
pub fn check_up_to_date() -> anyhow::Result<()> {
    println!("🔍 Checking the debug-string table of the C examples...");
    for (path, content) in expected()? {
        if fs::read_to_string(path)? != content {
            eprintln!("\n❌ Stale generated block: {path}");
            eprintln!("   Run: cargo xtask generate-debug-string --write");
            exit(1);
        }
    }
    println!("✅ The debug-string table is up to date");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A toolchain bump, or an edit by hand, fails here before the C test does.
    #[test]
    fn test_committed_files_are_generated() {
        for (path, content) in expected().unwrap() {
            assert!(
                fs::read_to_string(path).unwrap() == content,
                "{path} is stale: run cargo xtask generate-debug-string --write"
            );
        }
    }

    #[test]
    fn test_escaped_matches_debug() {
        assert!(escaped('\u{0}') && escaped('\u{ad}') && escaped('\u{301}') && escaped('\u{3000}'));
        assert!(!escaped('a') && !escaped('"') && !escaped('\n') && !escaped('é') && !escaped('\''));
    }

    #[test]
    fn test_c_literal() {
        assert_eq!(c_literal("a\"\\\té"), "\"a\\\"\\\\\\011\\303\\251\"");
    }

    #[test]
    fn test_replace_block_keeps_the_rest() {
        let content = format!("a\n  /* {BEGIN} x */\nold\n  /* {END} */\nb\n");
        assert_eq!(replace_block("f", &content, "new\n").unwrap(), "a\nnew\nb\n");
    }
}
