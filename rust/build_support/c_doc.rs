/*
 * Copyright 2026 Confluent Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! The doc comment of a C export, rewritten from the rustdoc layout of
//! `.claude/rules/documentation.md` into Doxygen commands
//! (`.claude/rules/documentation.md` §9).
//!
//! `build.rs` runs it on every item cbindgen writes into the C headers; the
//! Rust side keeps its own format. Everything here is a pure function of the
//! doc lines and the exported names, so the headers are deterministic. The
//! file is compiled into the build script and, for its tests, into `xtask`.

use std::collections::BTreeMap;

/// The characters Doxygen reads as the start of a command, an HTML tag, an
/// entity or a quoted section, escaped with a backslash outside code spans. A
/// raw `"` opens a quoted section, inside which Doxygen processes no escape,
/// command or Markdown, so the only raw quotes in the output are the ones of
/// a `@ref target "label"`.
const SPECIAL: &[char] = &['\\', '@', '<', '>', '&', '#', '%', '$', '"'];

/// One block of a doc comment.
#[derive(Debug)]
enum Block {
    /// A `# Heading` line, its text.
    Heading(String),
    /// A paragraph, its lines.
    Para(Vec<String>),
    /// A list, the lines of each item (marker included, continuation lines
    /// with their indentation).
    List(Vec<Vec<String>>),
    /// A fenced code block: the info string and the lines between the fences.
    Code(String, Vec<String>),
}

/// The doc lines `doc` (one per `///` line, each with its leading space, as
/// cbindgen's `Documentation::doc_comment` holds them) as Doxygen: the lines
/// cbindgen writes after each ` *`.
///
/// A code span naming a key of `links` (optionally followed by `()`) becomes
/// `@ref <value>`.
///
/// # Errors
///
/// A message when the doc cannot be written into a C comment: it contains
/// `*/`, a `# Parameters` (or `# Arguments`) entry is not shaped
/// `` - `name` - text ``, or a code fence is not closed.
pub fn to_doxygen(doc: &[String], links: &BTreeMap<String, String>) -> Result<Vec<String>, String> {
    if let Some(line) = doc.iter().find(|line| line.contains("*/")) {
        return Err(format!("the doc contains `*/`, which would end the C comment: {}", line.trim()));
    }
    let blocks = parse(doc)?;
    let mut sections: Vec<(Option<String>, Vec<Block>)> = vec![(None, Vec::new())];
    for block in blocks {
        match block {
            Block::Heading(title) => sections.push((Some(title), Vec::new())),
            other => sections.last_mut().expect("one section at least").1.push(other),
        }
    }
    let mut out: Vec<String> = Vec::new();
    for (title, blocks) in sections {
        if blocks.is_empty() && title.is_none() {
            continue;
        }
        let mut lines = match title.as_deref() {
            None => description(&blocks, links),
            Some("Parameters" | "Arguments") => parameters(&blocks, links)?,
            Some("Returns") => returns(&blocks, links),
            Some("See also") => see_also(&blocks, links),
            Some(title) => par(title, &blocks, links),
        };
        if lines.is_empty() {
            continue;
        }
        if !out.is_empty() {
            out.push(String::new());
        }
        out.append(&mut lines);
    }
    Ok(out
        .into_iter()
        .map(|line| if line.is_empty() { line } else { format!(" {line}") })
        .collect())
}

/// Adds `@param name text` to the translated doc `doc` when it does not
/// document `name` yet: before the first `@param` when `first`, else after the
/// last one, and without any before the first section command. An empty doc
/// stays empty, for Doxygen to report as undocumented.
pub fn add_param(doc: &mut Vec<String>, name: &str, text: &str, first: bool) {
    if doc.is_empty() || doc.iter().any(|line| is_param_of(line, name)) {
        return;
    }
    let entry = format!(" @param {name} {text}");
    let params: Vec<usize> = (0..doc.len()).filter(|&i| doc[i].starts_with(" @param ")).collect();
    match (params.first(), params.last()) {
        (Some(&start), Some(&last)) => {
            let at = if first {
                start
            } else {
                let mut end = last + 1;
                while end < doc.len() && !doc[end].is_empty() && !doc[end].starts_with(" @") {
                    end += 1;
                }
                end
            };
            doc.insert(at, entry);
        },
        _ => match doc.iter().position(|line| is_section(line)) {
            Some(at) => {
                doc.insert(at, String::new());
                doc.insert(at, entry);
            },
            None => {
                doc.push(String::new());
                doc.push(entry);
            },
        },
    }
}

/// Replaces, in the translated doc `doc`, every `@ref name` whose name is a key
/// of `renames` with its value, in the target and in a `"name"` label after
/// it. Escaped text and code spans are left alone, a code span possibly
/// crossing a line break.
pub fn rename_refs(doc: &mut [String], renames: &BTreeMap<String, String>) {
    let joined = doc.join("\n");
    let mut out = String::with_capacity(joined.len());
    let mut rest = joined.as_str();
    while let Some(at) = next_ref_or_span(rest) {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        if rest.starts_with('`') {
            let span = code_span_len(rest).unwrap_or(1);
            out.push_str(&rest[..span]);
            rest = &rest[span..];
            continue;
        }
        let name_start = "@ref ".len();
        let name_len = rest[name_start..]
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(rest.len() - name_start);
        let name = &rest[name_start..name_start + name_len];
        let new_name = renames.get(name).map_or(name, String::as_str);
        out.push_str("@ref ");
        out.push_str(new_name);
        rest = &rest[name_start + name_len..];
        let label = format!(" \"{name}\"");
        if rest.starts_with(&label) {
            out.push_str(&format!(" \"{new_name}\""));
            rest = &rest[label.len()..];
        }
    }
    out.push_str(rest);
    for (line, new) in doc.iter_mut().zip(out.split('\n')) {
        *line = new.to_owned();
    }
}

/// The note `confluent_kafka_bindings.h` appends to the doc of the `_err`
/// twin of `name`. `name` is a code span, not a `@ref`: that header does not
/// declare it.
pub fn twin_note(name: &str) -> String {
    format!(
        " @note The `_err` twin of `{name}`: on a caught panic, a NULL mandatory argument included, it stores the error in `*out_err` and returns the failure value of its return type, where `{name}` aborts the process; otherwise it returns what `{name}` returns and leaves `*out_err` untouched."
    )
}

/// The offset in `text` of the next unescaped `@ref ` or code span.
fn next_ref_or_span(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    (0..bytes.len()).find(|&i| {
        let escaped = i > 0 && bytes[i - 1] == b'\\';
        !escaped && (bytes[i] == b'`' || bytes[i..].starts_with(b"@ref "))
    })
}

/// Whether `line` is the `@param` entry of `name`.
fn is_param_of(line: &str, name: &str) -> bool {
    line.strip_prefix(" @param ")
        .and_then(|rest| rest.strip_prefix(name))
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(' '))
}

/// Whether `line` starts a section after the description.
fn is_section(line: &str) -> bool {
    ["@return", "@par ", "@see ", "@warning ", "@note ", "@param "]
        .iter()
        .any(|cmd| line.starts_with(&format!(" {cmd}")))
}

/// The blocks of `doc`.
fn parse(doc: &[String]) -> Result<Vec<Block>, String> {
    let mut blocks = Vec::new();
    let mut lines = doc.iter().map(|line| {
        let line = line.strip_prefix(' ').unwrap_or(line);
        line.trim_end().to_owned()
    });
    let mut current: Option<Block> = None;
    while let Some(line) = lines.next() {
        if line.is_empty() {
            blocks.extend(current.take());
            continue;
        }
        if let Some(info) = line.trim_start().strip_prefix("```") {
            blocks.extend(current.take());
            let mut code = Vec::new();
            loop {
                match lines.next() {
                    Some(line) if line.trim_start().starts_with("```") => break,
                    Some(line) => code.push(line),
                    None => return Err("a code fence is not closed".to_owned()),
                }
            }
            blocks.push(Block::Code(info.trim().to_owned(), code));
            continue;
        }
        if let Some(title) = heading(&line) {
            blocks.extend(current.take());
            blocks.push(Block::Heading(title));
            continue;
        }
        let item = is_item(&line);
        current = Some(match current.take() {
            Some(Block::List(mut items)) => {
                if item {
                    items.push(vec![line]);
                } else {
                    items.last_mut().expect("a list has an item").push(line);
                }
                Block::List(items)
            },
            Some(Block::Para(mut para)) if !item => {
                para.push(line);
                Block::Para(para)
            },
            previous => {
                blocks.extend(previous);
                if item {
                    Block::List(vec![vec![line]])
                } else {
                    Block::Para(vec![line])
                }
            },
        });
    }
    blocks.extend(current);
    Ok(blocks)
}

/// The title of a `# Heading` line.
fn heading(line: &str) -> Option<String> {
    let rest = line.trim_start_matches('#');
    (rest.len() < line.len() && rest.starts_with(' ')).then(|| rest.trim().to_owned())
}

/// Whether `line` starts a list item: `- `, `* ` or `N. ` at the margin.
fn is_item(line: &str) -> bool {
    if line.starts_with("- ") || line.starts_with("* ") {
        return true;
    }
    let digits = line.chars().take_while(char::is_ascii_digit).count();
    digits > 0 && line[digits..].starts_with(". ")
}

/// The text before the first heading: the first paragraph as `@brief`.
fn description(blocks: &[Block], links: &BTreeMap<String, String>) -> Vec<String> {
    let mut out = Vec::new();
    for (i, block) in blocks.iter().enumerate() {
        if !out.is_empty() {
            out.push(String::new());
        }
        match block {
            Block::Para(lines) if i == 0 && !lines[0].starts_with("WARNING:") => {
                out.extend(prefixed("@brief ", lines, links));
            },
            other => out.extend(body(other, links)),
        }
    }
    out
}

/// A `# Parameters` section: one `@param` per item.
fn parameters(blocks: &[Block], links: &BTreeMap<String, String>) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    for block in blocks {
        let Block::List(items) = block else {
            return Err(format!("a `# Parameters` paragraph is not a list item: {}", first_line(block)));
        };
        for item in items {
            let (name, text) = parameter(&item[0])
                .ok_or_else(|| format!("a `# Parameters` entry is not shaped \"- `name` - text\": {}", item[0]))?;
            let mut lines = vec![text.to_owned()];
            lines.extend(item[1..].iter().cloned());
            out.extend(prefixed(&format!("@param {name} "), &lines, links));
        }
    }
    Ok(out)
}

/// The name and text of a `` - `name` - text `` entry.
fn parameter(line: &str) -> Option<(&str, &str)> {
    let rest = line.strip_prefix("- `")?;
    let (name, rest) = rest.split_once('`')?;
    let valid = !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    let text = rest.strip_prefix(" - ").or_else(|| (rest == " -").then_some(""))?;
    valid.then_some((name, text))
}

/// A `# Returns` section: `@return`, in a `@parblock` past one paragraph.
fn returns(blocks: &[Block], links: &BTreeMap<String, String>) -> Vec<String> {
    match blocks {
        [] => Vec::new(),
        [Block::Para(lines)] => prefixed("@return ", lines, links),
        blocks => {
            let mut out = vec!["@return".to_owned()];
            out.extend(parblock(blocks, links));
            out
        },
    }
}

/// A `# See also` section: one `@see` per item.
fn see_also(blocks: &[Block], links: &BTreeMap<String, String>) -> Vec<String> {
    let mut out = Vec::new();
    for block in blocks {
        match block {
            Block::List(items) => {
                for item in items {
                    let mut lines = vec![strip_marker(&item[0]).to_owned()];
                    lines.extend(item[1..].iter().cloned());
                    out.extend(prefixed("@see ", &lines, links));
                }
            },
            Block::Para(lines) => out.extend(prefixed("@see ", lines, links)),
            other => out.extend(body(other, links)),
        }
    }
    out
}

/// Any other section: `@par <title>` and a `@parblock`.
fn par(title: &str, blocks: &[Block], links: &BTreeMap<String, String>) -> Vec<String> {
    let mut out = vec![format!("@par {}", inline(title, links))];
    out.extend(parblock(blocks, links));
    out
}

/// `blocks` between `@parblock` and `@endparblock`.
fn parblock(blocks: &[Block], links: &BTreeMap<String, String>) -> Vec<String> {
    let mut out = vec!["@parblock".to_owned()];
    for (i, block) in blocks.iter().enumerate() {
        if i > 0 {
            out.push(String::new());
        }
        out.extend(body(block, links));
    }
    out.push("@endparblock".to_owned());
    out
}

/// A block of running text.
fn body(block: &Block, links: &BTreeMap<String, String>) -> Vec<String> {
    match block {
        Block::Para(lines) => match lines[0].strip_prefix("WARNING:") {
            Some(rest) => {
                let mut lines = lines.clone();
                lines[0] = rest.trim_start().to_owned();
                prefixed("@warning ", &lines, links)
            },
            None => inline_lines(lines, links),
        },
        Block::List(items) => items.iter().flat_map(|item| inline_lines(item, links)).collect(),
        Block::Code(info, lines) => {
            let mut out = vec![if info.is_empty() || info == "text" {
                "@code".to_owned()
            } else {
                format!("@code{{.{info}}}")
            }];
            out.extend(lines.iter().cloned());
            out.push("@endcode".to_owned());
            out
        },
        Block::Heading(title) => vec![format!("@par {}", inline(title, links))],
    }
}

/// The first line of `block`, for an error message.
fn first_line(block: &Block) -> &str {
    match block {
        Block::Para(lines) => &lines[0],
        Block::List(items) => &items[0][0],
        Block::Code(..) => "```",
        Block::Heading(title) => title,
    }
}

/// `line` without its list marker.
fn strip_marker(line: &str) -> &str {
    if let Some(rest) = line.strip_prefix("- ").or_else(|| line.strip_prefix("* ")) {
        return rest;
    }
    let digits = line.chars().take_while(char::is_ascii_digit).count();
    line[digits..].strip_prefix(". ").unwrap_or(line)
}

/// `lines` through [`inline_lines`], the first one after `command`.
fn prefixed(command: &str, lines: &[String], links: &BTreeMap<String, String>) -> Vec<String> {
    let mut out = inline_lines(lines, links);
    out[0] = format!("{command}{}", out[0]).trim_end().to_owned();
    out
}

/// `lines` through [`inline`], as one text so that a link or a code span may
/// cross a line break.
fn inline_lines(lines: &[String], links: &BTreeMap<String, String>) -> Vec<String> {
    inline(&lines.join("\n"), links).split('\n').map(str::to_owned).collect()
}

/// The inline rules: intra-doc links reduced to their text, a code span naming
/// a key of `links` as `@ref`, and Doxygen's special characters escaped
/// outside code spans. Between two quotes of the text, any other code span is
/// written `<tt>...</tt>`, since Doxygen leaves its backticks literal next to
/// an escaped quote. So is a code span that holds a `'`: Doxygen 1.9 reads a
/// backtick and a later `'` as a pair of quotes, which ends the span there
/// and leaves the rest of it, an `<unknown tag>` included, as plain text.
fn inline(text: &str, links: &BTreeMap<String, String>) -> String {
    let text = reduce_links(text);
    let mut out = String::with_capacity(text.len());
    let mut rest = text.as_str();
    let mut quoted = false;
    while let Some(c) = rest.chars().next() {
        if c == '`' {
            if let Some(len) = code_span_len(rest) {
                let span = &rest[..len];
                rest = &rest[len..];
                let ticks = span.chars().take_while(|&c| c == '`').count();
                let content = span[ticks..span.len() - ticks].trim();
                let name = content.strip_suffix("()").unwrap_or(content);
                match links.get(name) {
                    // Doxygen extends the name over anything but the
                    // characters `ends_ref` accepts, so the name is quoted as
                    // the link text elsewhere.
                    Some(target) if ends_ref(rest) => {
                        out.push_str("@ref ");
                        out.push_str(target);
                    },
                    Some(target) => {
                        out.push_str(&format!("@ref {target} \"{name}\""));
                    },
                    None if quoted || content.contains('\'') => {
                        out.push_str("<tt>");
                        out.push_str(&escape(&span[ticks..span.len() - ticks]));
                        out.push_str("</tt>");
                    },
                    None => out.push_str(span),
                }
                continue;
            }
            let ticks = rest.chars().take_while(|&c| c == '`').count();
            out.push_str(&rest[..ticks]);
            rest = &rest[ticks..];
            continue;
        }
        if c == '"' {
            quoted = !quoted;
        }
        if SPECIAL.contains(&c) {
            out.push('\\');
        }
        out.push(c);
        rest = &rest[c.len_utf8()..];
    }
    out
}

/// `text` with Doxygen's special characters escaped.
fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if SPECIAL.contains(&c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// Whether `rest`, the text after a `@ref name`, ends the name for Doxygen:
/// the end of the text, an ASCII space, one of the characters Doxygen 1.15
/// was seen to stop at, or a `.` that ends a sentence. Doxygen reads a byte
/// above 0x7F, a no-break space included, as part of the name. Any other character may
/// extend the name (`-`, `+`, `=`, `~`, `&`, `#`, `@` do).
fn ends_ref(rest: &str) -> bool {
    let mut chars = rest.chars();
    match chars.next() {
        None => true,
        Some('.') => chars.next().is_none_or(|c| c.is_ascii_whitespace()),
        Some(c) => c.is_ascii_whitespace() || "/,;)'!?*|%$\"".contains(c),
    }
}

/// The length of the code span `text` starts with (a run of backticks, the
/// content, the same run), if it is closed.
fn code_span_len(text: &str) -> Option<usize> {
    let ticks = text.chars().take_while(|&c| c == '`').count();
    let mut at = ticks;
    while let Some(offset) = text[at..].find('`') {
        let start = at + offset;
        let run = text[start..].chars().take_while(|&c| c == '`').count();
        if run == ticks {
            return Some(start + run);
        }
        at = start + run;
    }
    None
}

/// `text` with every intra-doc link reduced to its text: `[text](target)`,
/// `[text][label]` and `` [`X`] `` (code spans themselves are left alone).
fn reduce_links(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(c) = rest.chars().next() {
        if c == '`' {
            let len = code_span_len(rest).unwrap_or_else(|| rest.chars().take_while(|&c| c == '`').count());
            out.push_str(&rest[..len]);
            rest = &rest[len..];
            continue;
        }
        // No `let` chain: `xtask`, which compiles this file for its tests, is
        // on edition 2021.
        if let Some((label, after)) = (c == '[').then(|| link(rest)).flatten() {
            out.push_str(label);
            rest = after;
            continue;
        }
        out.push(c);
        rest = &rest[c.len_utf8()..];
    }
    out
}

/// The text of the link `text` starts with, and what follows the link.
fn link(text: &str) -> Option<(&str, &str)> {
    // The label ends at the first `]` outside a code span.
    let mut at = 1;
    let close = loop {
        let c = text[at..].chars().next()?;
        match c {
            '`' => at += code_span_len(&text[at..])?,
            ']' => break at,
            '[' => return None,
            _ => at += c.len_utf8(),
        }
    };
    let label = &text[1..close];
    let after = &text[close + 1..];
    let target_end = |open: char, end: char| {
        after.strip_prefix(open).and_then(|target| {
            target
                .find(end)
                .filter(|&i| !target[..i].contains(char::is_whitespace))
                .map(|i| &target[i + 1..])
        })
    };
    if let Some(rest) = target_end('(', ')').or_else(|| target_end('[', ']')) {
        return Some((label, rest));
    }
    // `[`X`]` alone: a link only when the whole label is one code span.
    let is_span = label.starts_with('`') && code_span_len(label) == Some(label.len());
    is_span.then_some((label, after))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc(text: &str) -> Vec<String> {
        text.lines()
            .map(|line| {
                if line.is_empty() {
                    String::new()
                } else {
                    format!(" {line}")
                }
            })
            .collect()
    }

    fn links(names: &[&str]) -> BTreeMap<String, String> {
        names.iter().map(|&name| (name.to_owned(), name.to_owned())).collect()
    }

    fn translate(text: &str, names: &[&str]) -> String {
        to_doxygen(&doc(text), &links(names)).unwrap().join("\n")
    }

    #[test]
    fn test_first_paragraph_is_brief() {
        assert_eq!(translate("Closes the\nconsumer.", &[]), " @brief Closes the\n consumer.");
    }

    #[test]
    fn test_other_description_paragraphs_are_kept() {
        assert_eq!(translate("Brief.\n\nMore\ntext.", &[]), " @brief Brief.\n\n More\n text.");
    }

    #[test]
    fn test_description_starting_with_a_list_has_no_brief() {
        assert_eq!(translate("- a\n- b", &[]), " - a\n - b");
    }

    #[test]
    fn test_parameters_become_param() {
        let text = "Brief.\n\n# Parameters\n\n- `timeout` - The maximum time\n  to block\n- `x` - X.";
        assert_eq!(
            translate(text, &[]),
            " @brief Brief.\n\n @param timeout The maximum time\n   to block\n @param x X."
        );
    }

    #[test]
    fn test_arguments_become_param() {
        assert_eq!(translate("# Arguments\n\n- `_name` - N.", &[]), " @param _name N.");
    }

    #[test]
    fn test_parameter_with_empty_text() {
        assert_eq!(translate("# Parameters\n\n- `x` -", &[]), " @param x");
    }

    #[test]
    fn test_returns_one_paragraph() {
        assert_eq!(translate("# Returns\n\nThe records.", &[]), " @return The records.");
    }

    #[test]
    fn test_returns_several_paragraphs_use_parblock() {
        assert_eq!(
            translate("# Returns\n\nOne.\n\nTwo.", &[]),
            " @return\n @parblock\n One.\n\n Two.\n @endparblock"
        );
    }

    #[test]
    fn test_returns_list_uses_parblock() {
        assert_eq!(
            translate("# Returns\n\n- 1 yes\n- 0 no", &[]),
            " @return\n @parblock\n - 1 yes\n - 0 no\n @endparblock"
        );
    }

    #[test]
    fn test_errors_become_par_with_list() {
        let text = "# Errors\n\n- `kafka_common_Error_is_kafka_error` if it\n  fails";
        assert_eq!(
            translate(text, &["kafka_common_Error_is_kafka_error"]),
            " @par Errors\n @parblock\n - @ref kafka_common_Error_is_kafka_error if it\n   fails\n @endparblock"
        );
    }

    #[test]
    fn test_panics_safety_notes_and_other_headings_become_par() {
        for title in ["Panics", "Safety", "Translation notes", "Why this exists"] {
            assert_eq!(
                translate(&format!("# {title}\n\nText."), &[]),
                format!(" @par {title}\n @parblock\n Text.\n @endparblock")
            );
        }
    }

    #[test]
    fn test_warning_paragraph_becomes_warning() {
        let text = "# Translation notes\n\nWARNING: no `ArithmeticException`:\nit cannot.\n\nOther.";
        assert_eq!(
            translate(text, &[]),
            " @par Translation notes\n @parblock\n @warning no `ArithmeticException`:\n it cannot.\n\n Other.\n @endparblock"
        );
    }

    #[test]
    fn test_see_also_items_become_see() {
        assert_eq!(translate("# See also\n\n- `f`\n- `g`", &["f"]), " @see @ref f\n @see `g`");
    }

    #[test]
    fn test_fenced_code_becomes_code() {
        let text = "Brief.\n\n```c\nint x = a < b;\n```\n\n```\nplain\n```";
        assert_eq!(
            translate(text, &[]),
            " @brief Brief.\n\n @code{.c}\n int x = a < b;\n @endcode\n\n @code\n plain\n @endcode"
        );
    }

    #[test]
    fn test_sections_keep_rust_order() {
        let text = "B.\n\n# Safety\n\nS.\n\n# Returns\n\nR.";
        assert_eq!(
            translate(text, &[]),
            " @brief B.\n\n @par Safety\n @parblock\n S.\n @endparblock\n\n @return R."
        );
    }

    #[test]
    fn test_special_characters_are_escaped_outside_code_spans() {
        assert_eq!(
            translate(r"\ @ <parameter> & # % $ `<a> @b`", &[]),
            r" @brief \\ \@ \<parameter\> \& \# \% \$ `<a> @b`"
        );
    }

    #[test]
    fn test_code_span_naming_an_export_becomes_ref() {
        let names = ["kafka_consumer_Consumer_wakeup", "kafka_common_Error_t"];
        assert_eq!(
            translate(
                "Call `kafka_consumer_Consumer_wakeup()` or `kafka_common_Error_t`, not `*out_err`.",
                &names
            ),
            " @brief Call @ref kafka_consumer_Consumer_wakeup or @ref kafka_common_Error_t, not `*out_err`."
        );
    }

    #[test]
    fn test_ref_followed_by_a_name_character_is_quoted() {
        assert_eq!(
            translate("The `f`s, `f`: `f`.x `f`(1) `f`. `f`.", &["f"]),
            " @brief The @ref f \"f\"s, @ref f \"f\": @ref f \"f\".x @ref f \"f\"(1) @ref f. @ref f."
        );
    }

    #[test]
    fn test_ref_followed_by_a_character_that_extends_the_name_is_quoted() {
        for c in ["-", "+", "=", "~", "&", "#", "@"] {
            let escaped = if "&#@".contains(c) {
                format!("\\{c}")
            } else {
                c.to_owned()
            };
            assert_eq!(
                translate(&format!("A `f`{c}x call."), &["f"]),
                format!(" @brief A @ref f \"f\"{escaped}x call."),
                "follower {c}"
            );
        }
        assert_eq!(
            translate("`f`/`f`,`f`;(`f`)`f`'`f`!`f`?`f`*`f`|`f`%`f`$`f`\" `f` x", &["f"]),
            " @brief @ref f/@ref f,@ref f;(@ref f)@ref f'@ref f!@ref f?@ref f*@ref f|@ref f\\%@ref f\\$@ref f\\\" @ref f x"
        );
    }

    #[test]
    fn test_quotes_are_escaped() {
        assert_eq!(
            translate("Fails with \"Topic <name> did not exist.\"", &[]),
            r#" @brief Fails with \"Topic \<name\> did not exist.\""#
        );
    }

    #[test]
    fn test_unpaired_quote_is_escaped() {
        assert_eq!(
            translate("A 3.5\" disk.\n\nThen `f` and \"x\".", &["f"]),
            " @brief A 3.5\\\" disk.\n\n Then @ref f and \\\"x\\\"."
        );
    }

    #[test]
    fn test_quoted_ref_stays_a_ref() {
        assert_eq!(translate("\"see `f` now\"", &["f"]), r#" @brief \"see @ref f now\""#);
    }

    #[test]
    fn test_quoted_code_span_becomes_tt() {
        assert_eq!(
            translate("\"flush in `on<Revoked>`\" and `x`.", &[]),
            r#" @brief \"flush in <tt>on\<Revoked\></tt>\" and `x`."#
        );
    }

    #[test]
    fn test_code_span_holding_a_single_quote_becomes_tt() {
        assert_eq!(
            translate("Fails (`Unknown configuration '<key>'`) or `x`.", &[]),
            r" @brief Fails (<tt>Unknown configuration '\<key\>'</tt>) or `x`."
        );
    }

    #[test]
    fn test_code_span_holding_a_quote_is_left_alone() {
        assert_eq!(
            translate("The `\"` sign and `\"SCRAM-SHA-256\"`.", &[]),
            " @brief The `\"` sign and `\"SCRAM-SHA-256\"`."
        );
    }

    #[test]
    fn test_ref_followed_by_a_non_ascii_space_is_quoted() {
        assert_eq!(
            translate("A `f`\u{a0}now and `f`.\u{a0}x", &["f"]),
            " @brief A @ref f \"f\"\u{a0}now and @ref f \"f\".\u{a0}x"
        );
    }

    #[test]
    fn test_ref_target_comes_from_links() {
        let links = BTreeMap::from([("f".to_owned(), "f_err".to_owned())]);
        assert_eq!(
            to_doxygen(&doc("See `f`."), &links).unwrap(),
            vec![" @brief See @ref f_err.".to_owned()]
        );
    }

    #[test]
    fn test_double_backtick_code_span() {
        assert_eq!(translate("A `` `x` `` span.", &["x"]), " @brief A `` `x` `` span.");
    }

    #[test]
    fn test_intra_doc_links_are_reduced_to_their_text() {
        assert_eq!(
            translate(
                "[`f`] and [text](crate::x) and [`g`](y) and [t][label] and a[0] and [plain].",
                &["f", "g"]
            ),
            " @brief @ref f and text and @ref g and t and a[0] and [plain]."
        );
    }

    #[test]
    fn test_link_and_code_span_across_lines() {
        assert_eq!(translate("A [`f`\n`] b `x\ny`.", &[]), " @brief A [`f`\n `] b `x\n y`.");
        assert_eq!(translate("A [text\nhere](t) b.", &[]), " @brief A text\n here b.");
    }

    #[test]
    fn test_comment_end_is_an_error() {
        let err = to_doxygen(&doc("Reads `/proc/*/comm`, then */."), &BTreeMap::new()).unwrap_err();
        assert!(err.contains("`*/`"), "{err}");
    }

    #[test]
    fn test_malformed_parameter_is_an_error() {
        for text in [
            "# Parameters\n\n- timeout - x",
            "# Parameters\n\n- `a b` - x",
            "# Parameters\n\n- `x`: y",
            "# Parameters\n\nText.",
        ] {
            let err = to_doxygen(&doc(text), &BTreeMap::new()).unwrap_err();
            assert!(err.contains("`# Parameters`"), "{text}: {err}");
        }
    }

    #[test]
    fn test_unclosed_fence_is_an_error() {
        let err = to_doxygen(&doc("A.\n\n```\ncode"), &BTreeMap::new()).unwrap_err();
        assert_eq!(err, "a code fence is not closed");
    }

    #[test]
    fn test_empty_doc() {
        assert!(to_doxygen(&[], &BTreeMap::new()).unwrap().is_empty());
    }

    #[test]
    fn test_add_param_after_the_last_and_before_the_first() {
        let mut lines = doc("@brief B.\n\n@param a A\n  more\n@param b B\n  more\n\n@return R.");
        add_param(&mut lines, "out_err", "E.", false);
        add_param(&mut lines, "self_", "S.", true);
        assert_eq!(
            lines.join("\n"),
            " @brief B.\n\n @param self_ S.\n @param a A\n   more\n @param b B\n   more\n @param out_err E.\n\n @return R."
        );
    }

    #[test]
    fn test_add_param_without_params() {
        let mut lines = doc("@brief B.\n\n@return R.");
        add_param(&mut lines, "out_err", "E.", false);
        assert_eq!(lines.join("\n"), " @brief B.\n\n @param out_err E.\n\n @return R.");
        let mut lines = doc("@brief B.");
        add_param(&mut lines, "out_err", "E.", false);
        assert_eq!(lines.join("\n"), " @brief B.\n\n @param out_err E.");
    }

    #[test]
    fn test_add_param_keeps_an_existing_entry_and_an_empty_doc() {
        let mut lines = doc("@brief B.\n\n@param out_err Mine.");
        add_param(&mut lines, "out_err", "E.", false);
        assert_eq!(lines.join("\n"), " @brief B.\n\n @param out_err Mine.");
        let mut empty = Vec::new();
        add_param(&mut empty, "out_err", "E.", false);
        assert!(empty.is_empty());
    }

    #[test]
    fn test_rename_refs_for_the_bindings_header() {
        let renames = BTreeMap::from([("f".to_owned(), "f_err".to_owned())]);
        let mut lines = vec![
            " @brief Use @ref f, @ref f_cb or @ref fg.".to_owned(),
            " Not \\@ref f nor `@ref f`; @ref f".to_owned(),
        ];
        rename_refs(&mut lines, &renames);
        assert_eq!(
            lines,
            vec![
                " @brief Use @ref f_err, @ref f_cb or @ref fg.",
                " Not \\@ref f nor `@ref f`; @ref f_err"
            ]
        );
    }

    #[test]
    fn test_rename_refs_across_a_code_span_line_break_and_in_labels() {
        let renames = BTreeMap::from([("kafka_b".to_owned(), "kafka_b_err".to_owned())]);
        let mut lines = vec![
            " A span `multi".to_owned(),
            " line` then @ref kafka_b and `x` here, @ref kafka_b \"kafka_b\"s.".to_owned(),
        ];
        rename_refs(&mut lines, &renames);
        assert_eq!(
            lines,
            vec![
                " A span `multi",
                " line` then @ref kafka_b_err and `x` here, @ref kafka_b_err \"kafka_b_err\"s."
            ]
        );
    }

    #[test]
    fn test_twin_note_names_the_function_as_a_code_span() {
        let note = twin_note("kafka_consumer_Consumer_wakeup");
        assert!(
            note.starts_with(" @note The `_err` twin of `kafka_consumer_Consumer_wakeup`: "),
            "{note}"
        );
        assert!(!note.contains("@ref"), "{note}");
    }

    /// The doc of `kafka_consumer_Consumer_poll`, abridged to one of each kind
    /// of line it holds.
    #[test]
    fn test_golden_consumer_poll() {
        let text = "\
Blocking; on failure the error is stored in `*out_err`.

# Parameters

- `timeout` - The maximum time to block (must not be greater than `Long::MAX_VALUE`
  milliseconds)

# Returns

map of topic to records since the last fetch for the subscribed list of topics and partitions

# Errors

- `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
  while this function is called
- `kafka_common_Error_is_invalid_topic_error` if the current subscription contains any invalid
  topic (per `Topic::validate`)

# Translation notes

WARNING: no `ArithmeticException`: `timeout` is an `int64_t` of milliseconds, so it cannot
exceed `Long.MAX_VALUE` milliseconds.

# Safety

`self_` must be a live consumer handle and the other parameters valid for
their documented types. `out_err` must be a valid slot pointing at null.

The returned records are owned by the caller, freed with
`kafka_consumer_ConsumerRecords_destroy`.";
        let names = [
            "kafka_common_Error_is_wakeup_error",
            "kafka_common_Error_is_invalid_topic_error",
            "kafka_consumer_Consumer_wakeup",
            "kafka_consumer_ConsumerRecords_destroy",
        ];
        let expected = "
 @brief Blocking; on failure the error is stored in `*out_err`.

 @param timeout The maximum time to block (must not be greater than `Long::MAX_VALUE`
   milliseconds)

 @return map of topic to records since the last fetch for the subscribed list of topics and partitions

 @par Errors
 @parblock
 - @ref kafka_common_Error_is_wakeup_error if @ref kafka_consumer_Consumer_wakeup is called before or
   while this function is called
 - @ref kafka_common_Error_is_invalid_topic_error if the current subscription contains any invalid
   topic (per `Topic::validate`)
 @endparblock

 @par Translation notes
 @parblock
 @warning no `ArithmeticException`: `timeout` is an `int64_t` of milliseconds, so it cannot
 exceed `Long.MAX_VALUE` milliseconds.
 @endparblock

 @par Safety
 @parblock
 `self_` must be a live consumer handle and the other parameters valid for
 their documented types. `out_err` must be a valid slot pointing at null.

 The returned records are owned by the caller, freed with
 @ref kafka_consumer_ConsumerRecords_destroy.
 @endparblock";
        assert_eq!(translate(text, &names), expected[1..]);
    }
}
