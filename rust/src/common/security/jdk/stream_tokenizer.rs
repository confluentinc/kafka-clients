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

//! A stand-in for `java.io.StreamTokenizer`, configured as Kafka's `JaasConfig`
//! configures it.

use std::str::Chars;

/// Splits a string into tokens as `java.io.StreamTokenizer` does with the
/// settings of `org.apache.kafka.common.security.JaasConfig`: the default
/// syntax table, plus `slashSlashComments(true)`, `slashStarComments(true)` and
/// `-`, `_` and `$` as word characters.
///
/// It exists because `JaasConfig` parses `sasl.jaas.config` with that class,
/// which neither the Rust standard library nor the crate's dependencies have.
/// It is written from the JDK's documentation of the class and checked as a
/// black box against a JDK's tokens (the golden table in the tests), not
/// translated from OpenJDK. It holds only what `JaasConfig` reads: the token
/// type and the string value. With these settings the JDK's tokenizer:
///
/// - treats U+0000 to U+0020 as whitespace;
/// - makes a word of a letter (`A`-`Z`, `a`-`z`, U+00A0 to U+00FF and every
///   character from U+0100), `-`, `_` or `$`, followed by those, digits and
///   `.`;
/// - parses a number from a digit, a `.`, or a `-` followed by either: digits
///   and at most one `.`. A `-` not followed by a digit or `.` is a token of
///   its own;
/// - reads a string between `"` or `'`, decoding the usual escapes, and ends
///   it early at a raw line break or at the end of the input;
/// - skips `//` and `/* */` comments, and also a lone `/`, which starts a
///   comment to the end of the line;
/// - returns any other character as a token of its own.
pub(crate) struct StreamTokenizer<'a> {
    chars: Chars<'a>,
    /// A character read ahead and pushed back, Java's `peekc`.
    peeked: Option<char>,
    ttype: i32,
    sval: Option<String>,
}

impl<'a> StreamTokenizer<'a> {
    /// The end of the input was read.
    pub(crate) const TT_EOF: i32 = -1;
    /// A number token was read.
    pub(crate) const TT_NUMBER: i32 = -2;
    /// A word token was read.
    pub(crate) const TT_WORD: i32 = -3;
    /// No token was read yet.
    const TT_NOTHING: i32 = -4;

    /// A tokenizer over `input`, with `JaasConfig`'s settings.
    ///
    /// # Arguments
    ///
    /// - `input` - the text to tokenize
    pub(crate) fn new(input: &'a str) -> Self {
        StreamTokenizer { chars: input.chars(), peeked: None, ttype: Self::TT_NOTHING, sval: None }
    }

    /// Returns the type of the last token read: [`Self::TT_WORD`],
    /// [`Self::TT_NUMBER`], [`Self::TT_EOF`], the quote character of a string,
    /// or the character of an ordinary token.
    pub(crate) fn ttype(&self) -> i32 {
        self.ttype
    }

    /// Returns the text of the last token when it is a word or a string, else
    /// `None`.
    pub(crate) fn sval(&self) -> Option<&str> {
        self.sval.as_deref()
    }

    /// Reads the next token.
    ///
    /// # Returns
    ///
    /// The type of the token read, as [`Self::ttype`].
    pub(crate) fn next_token(&mut self) -> i32 {
        self.sval = None;
        self.ttype = self.scan();
        self.ttype
    }

    fn read(&mut self) -> Option<char> {
        self.peeked.take().or_else(|| self.chars.next())
    }

    fn push_back(&mut self, c: Option<char>) {
        self.peeked = c;
    }

    fn is_whitespace(c: char) -> bool {
        c <= ' '
    }

    fn is_numeric(c: char) -> bool {
        c.is_ascii_digit() || c == '.' || c == '-'
    }

    fn is_alphabetic(c: char) -> bool {
        c.is_ascii_alphabetic() || ('\u{a0}'..='\u{ff}').contains(&c) || c >= '\u{100}' || matches!(c, '-' | '_' | '$')
    }

    /// Scans one token, skipping whitespace and comments, and returns its type.
    fn scan(&mut self) -> i32 {
        loop {
            let mut c = self.read();
            while let Some(ch) = c
                && Self::is_whitespace(ch)
            {
                c = self.read();
            }
            let Some(ch) = c else {
                return Self::TT_EOF;
            };

            // `-` is both numeric and a word character; the number test comes
            // first, as in the JDK.
            if Self::is_numeric(ch) {
                return self.scan_number(ch);
            }
            if Self::is_alphabetic(ch) {
                self.scan_word(ch);
                return Self::TT_WORD;
            }
            if ch == '"' || ch == '\'' {
                self.scan_quoted(ch);
                return ch as i32;
            }
            if ch == '/' {
                match self.read() {
                    Some('*') => {
                        if !self.skip_slash_star_comment() {
                            return Self::TT_EOF;
                        }
                    },
                    // `//`, and also a lone `/`, which is a comment character:
                    // the rest of the line is a comment. The character after a
                    // lone `/` belongs to it even when it is a line break, so
                    // the comment then runs to the end of the next line.
                    Some(_) => self.skip_to_end_of_line(),
                    None => return Self::TT_EOF,
                }
                continue;
            }
            return ch as i32;
        }
    }

    fn scan_number(&mut self, first: char) -> i32 {
        let mut c = Some(first);
        if first == '-' {
            c = self.read();
            if !matches!(c, Some(n) if n == '.' || n.is_ascii_digit()) {
                self.push_back(c);
                return '-' as i32;
            }
        }
        let mut seen_dot = false;
        loop {
            match c {
                Some('.') if !seen_dot => seen_dot = true,
                Some(d) if d.is_ascii_digit() => {},
                _ => break,
            }
            c = self.read();
        }
        self.push_back(c);
        Self::TT_NUMBER
    }

    fn scan_word(&mut self, first: char) {
        let mut word = String::new();
        word.push(first);
        loop {
            let c = self.read();
            match c {
                Some(n) if Self::is_alphabetic(n) || Self::is_numeric(n) => word.push(n),
                _ => {
                    self.push_back(c);
                    break;
                },
            }
        }
        self.sval = Some(word);
    }

    fn scan_quoted(&mut self, quote: char) {
        let mut value = String::new();
        let mut d = self.read();
        while let Some(dc) = d {
            if dc == quote || dc == '\n' || dc == '\r' {
                break;
            }
            if dc != '\\' {
                value.push(dc);
                d = self.read();
                continue;
            }
            match self.read() {
                Some(first @ '0'..='7') => {
                    let mut code = first as u32 - '0' as u32;
                    let second = self.read();
                    d = second;
                    if let Some(s @ '0'..='7') = second {
                        code = code * 8 + (s as u32 - '0' as u32);
                        let third = self.read();
                        d = third;
                        if let Some(t @ '0'..='7') = third
                            && first <= '3'
                        {
                            code = code * 8 + (t as u32 - '0' as u32);
                            d = self.read();
                        }
                    }
                    // At most 0o377, a Latin-1 code point.
                    value.extend(char::from_u32(code));
                },
                escaped => {
                    value.push(match escaped {
                        Some('a') => '\u{7}',
                        Some('b') => '\u{8}',
                        Some('f') => '\u{c}',
                        Some('n') => '\n',
                        Some('r') => '\r',
                        Some('t') => '\t',
                        Some('v') => '\u{b}',
                        Some(other) => other,
                        // A backslash ending the input: the JDK stores the end
                        // of input marker as the character U+FFFF.
                        None => '\u{ffff}',
                    });
                    d = self.read();
                },
            }
        }
        // The closing quote is consumed; a line break is left for the next
        // token, where it is whitespace.
        if d != Some(quote) {
            self.push_back(d);
        }
        self.sval = Some(value);
    }

    /// Skips a `/* */` comment whose `/*` was read. Returns `false` when the
    /// input ends inside it.
    fn skip_slash_star_comment(&mut self) -> bool {
        let mut previous = None;
        loop {
            let mut c = self.read();
            if c == Some('/') && previous == Some('*') {
                return true;
            }
            // As in the JDK, the character after a line break is read in the
            // same step, so it cannot end the comment even when it is `/`.
            match c {
                Some('\r') => {
                    c = self.read();
                    if c == Some('\n') {
                        c = self.read();
                    }
                },
                Some('\n') => c = self.read(),
                _ => {},
            }
            if c.is_none() {
                return false;
            }
            previous = c;
        }
    }

    /// Skips to the next line break, which is left to be read.
    fn skip_to_end_of_line(&mut self) {
        loop {
            let c = self.read();
            match c {
                Some('\n' | '\r') => {
                    self.push_back(c);
                    return;
                },
                None => return,
                Some(_) => {},
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    enum Token {
        /// A word, with its text.
        W(&'static str),
        /// A number (its value is not kept).
        N,
        /// A string, with its quote and its decoded text.
        Q(char, &'static str),
        /// An ordinary character.
        C(char),
    }
    use Token::*;

    impl Token {
        /// The token as the tokenizer reports it: its type and its `sval`.
        fn reported(&self) -> (i32, Option<String>) {
            match *self {
                W(text) => (StreamTokenizer::TT_WORD, Some(text.to_owned())),
                N => (StreamTokenizer::TT_NUMBER, None),
                Q(quote, text) => (quote as i32, Some(text.to_owned())),
                C(c) => (c as i32, None),
            }
        }
    }

    fn tokens(input: &str) -> Vec<(i32, Option<String>)> {
        let mut tokenizer = StreamTokenizer::new(input);
        let mut out = Vec::new();
        while tokenizer.next_token() != StreamTokenizer::TT_EOF {
            out.push((tokenizer.ttype(), tokenizer.sval().map(str::to_owned)));
        }
        // The end of the input is sticky.
        assert_eq!(tokenizer.next_token(), StreamTokenizer::TT_EOF);
        out
    }

    /// Each row is what `java.io.StreamTokenizer`, set up as Kafka's
    /// `JaasConfig` sets it up, returns for the input on OpenJDK 17, token by
    /// token: a word with its `sval`, a number, a string with its quote and
    /// `sval`, or an ordinary character.
    #[test]
    fn test_tokens_match_the_jdk() {
        let cases: &[(&str, &[Token])] = &[
            (
                "a.b.C required k=v;",
                &[W("a.b.C"), W("required"), W("k"), C('='), W("v"), C(';')],
            ),
            // Numbers, and `-` / `.` at the start of a token.
            ("k=123;", &[W("k"), C('='), N, C(';')]),
            ("k=1.5.2", &[W("k"), C('='), N, N]),
            ("k=-5", &[W("k"), C('='), N]),
            ("k=-x", &[W("k"), C('='), C('-'), W("x")]),
            ("k=-.5", &[W("k"), C('='), N]),
            ("k=.", &[W("k"), C('='), N]),
            ("k=.a", &[W("k"), C('='), N, W("a")]),
            ("-", &[C('-')]),
            ("--", &[C('-'), C('-')]),
            ("a--b", &[W("a--b")]),
            ("x-1", &[W("x-1")]),
            ("-1x", &[N, W("x")]),
            ("3abc", &[N, W("abc")]),
            ("abc3", &[W("abc3")]),
            ("1e5", &[N, W("e5")]),
            ("-\u{e9}", &[C('-'), W("\u{e9}")]),
            // Comments, a lone `/` included.
            ("k=/etc/x;\nnext", &[W("k"), C('='), W("next")]),
            ("a//c\nb", &[W("a"), W("b")]),
            ("a//c\r\nb", &[W("a"), W("b")]),
            ("//x\rb", &[W("b")]),
            ("a/*c*/b", &[W("a"), W("b")]),
            ("a/*c\n*/b", &[W("a"), W("b")]),
            ("a/*unterminated", &[W("a")]),
            ("a/ b", &[W("a")]),
            ("a/", &[W("a")]),
            ("a//", &[W("a")]),
            ("abc/def", &[W("abc")]),
            ("k=v//c", &[W("k"), C('='), W("v")]),
            ("/*a*/", &[]),
            ("/**/b", &[W("b")]),
            ("/*/b*/c", &[W("c")]),
            ("/***/b", &[W("b")]),
            ("/*a**/b", &[W("b")]),
            ("/*\r*/b", &[W("b")]),
            ("/*\r\n*/b", &[W("b")]),
            ("/*\n*/b", &[W("b")]),
            ("/*x*\r/b", &[]),
            ("/*x*\n/b", &[]),
            ("/**\n/b", &[]),
            ("/*\n/b*/c", &[W("c")]),
            ("/x\nb", &[W("b")]),
            ("a/\nb", &[W("a")]),
            ("a/\n\nb", &[W("a"), W("b")]),
            ("/\rb", &[]),
            ("/\r\nb", &[W("b")]),
            ("a/*x*/\n/b", &[W("a")]),
            ("\"x\"/*c*/\"y\"", &[Q('"', "x"), Q('"', "y")]),
            ("\"a\"/", &[Q('"', "a")]),
            // Strings.
            ("\"abc\"", &[Q('"', "abc")]),
            ("'abc'", &[Q('\'', "abc")]),
            ("\"a'b\"", &[Q('"', "a'b")]),
            ("'a\"b'", &[Q('\'', "a\"b")]),
            ("\"unterminated", &[Q('"', "unterminated")]),
            ("\"ab\ncd\";", &[Q('"', "ab"), W("cd"), Q('"', ";")]),
            ("\"ab\rcd\"", &[Q('"', "ab"), W("cd"), Q('"', "")]),
            ("\"a\\\"b\"", &[Q('"', "a\"b")]),
            ("\"\\101\\0\\477\\8\\q\\08\\377\\400\"", &[Q('"', "A\u{0}'78q\u{0}8\u{ff} 0")]),
            ("\"\\a\\b\\f\\n\\r\\t\\v\"", &[Q('"', "\u{7}\u{8}\u{c}\n\r\t\u{b}")]),
            ("\"a\\\nb\"", &[Q('"', "a\nb")]),
            ("\"a\\\rb\"", &[Q('"', "a\rb")]),
            ("\"\\", &[Q('"', "\u{ffff}")]),
            ("\"a\\", &[Q('"', "a\u{ffff}")]),
            ("\"\"", &[Q('"', "")]),
            ("''", &[Q('\'', "")]),
            (
                "\"prop name\"=propValue;",
                &[Q('"', "prop name"), C('='), W("propValue"), C(';')],
            ),
            (
                "key='va lue' key2=\"x\"",
                &[W("key"), C('='), Q('\'', "va lue"), W("key2"), C('='), Q('"', "x")],
            ),
            // Word characters.
            ("_abc", &[W("_abc")]),
            ("$abc", &[W("$abc")]),
            ("abc$def_g", &[W("abc$def_g")]),
            ("\u{e9}t\u{e9}", &[W("\u{e9}t\u{e9}")]),
            ("\u{a0}x", &[W("\u{a0}x")]),
            ("\u{bf}x", &[W("\u{bf}x")]),
            ("\u{ad}", &[W("\u{ad}")]),
            ("\u{80}x", &[C('\u{80}'), W("x")]),
            ("x\u{80}", &[W("x"), C('\u{80}')]),
            ("\u{9f}x", &[C('\u{9f}'), W("x")]),
            ("\u{100}", &[W("\u{100}")]),
            ("\u{65e5}\u{672c}", &[W("\u{65e5}\u{672c}")]),
            ("\u{1f600}", &[W("\u{1f600}")]),
            ("abc\u{65e5}\u{672c}", &[W("abc\u{65e5}\u{672c}")]),
            ("a\u{2028}b", &[W("a\u{2028}b")]),
            // Ordinary characters and whitespace.
            ("#", &[C('#')]),
            ("{a}", &[C('{'), W("a"), C('}')]),
            ("@x", &[C('@'), W("x")]),
            ("\\", &[C('\\')]),
            ("a\\b", &[W("a"), C('\\'), W("b")]),
            ("\u{7f}", &[C('\u{7f}')]),
            ("\u{0}a", &[W("a")]),
            ("a\u{1f}b", &[W("a"), W("b")]),
            ("a b", &[W("a"), W("b")]),
            ("a\tb", &[W("a"), W("b")]),
            ("k = v ;", &[W("k"), C('='), W("v"), C(';')]),
            ("x;y", &[W("x"), C(';'), W("y")]),
            ("x=;", &[W("x"), C('='), C(';')]),
            ("", &[]),
        ];
        for (input, expected) in cases {
            let expected: Vec<_> = expected.iter().map(Token::reported).collect();
            assert_eq!(tokens(input), expected, "{input:?}");
        }
    }

    #[test]
    fn test_ttype_before_the_first_token() {
        let tokenizer = StreamTokenizer::new("a");
        assert_eq!(tokenizer.ttype(), StreamTokenizer::TT_NOTHING);
        assert_eq!(tokenizer.sval(), None);
    }
}
