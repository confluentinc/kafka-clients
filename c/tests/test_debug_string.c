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

// Tests examples/debug_string.h, which the C examples print strings with as
// the Rust examples' `{:?}` does: each case is a string and what the rustc
// rust/rust-toolchain.toml pins prints for it with `{:?}`, written as octal
// escapes. The header's table and these cases come from that toolchain
// (`cargo xtask generate-debug-string`), and `cargo xtask check-generated`
// fails when either no longer matches it.

#include <stdlib.h>
#include <string.h>

#include "debug_string.h"
#include "unity.h"
#include "test_filter.h"

void setUp(void) {}
void tearDown(void) {}

typedef struct {
    char *text;
    size_t len;
} buffer_t;

static void append(void *context, const char *piece, size_t len) {
    buffer_t *buffer = context;
    buffer->text = realloc(buffer->text, buffer->len + len + 1);
    TEST_ASSERT_NOT_NULL(buffer->text);
    memcpy(buffer->text + buffer->len, piece, len);
    buffer->len += len;
    buffer->text[buffer->len] = '\0';
}

static void assert_debug_string(const char *expected, const char *text) {
    buffer_t buffer = {NULL, 0};
    debug_string_write(text, append, &buffer);
    TEST_ASSERT_EQUAL_STRING(expected, buffer.text);
    free(buffer.text);
}

// What the pinned rustc prints with `{:?}` for each string, written by
// `cargo xtask generate-debug-string --write`.
// generate-debug-string: begin (rustc 1.100.0 of rust/rust-toolchain.toml, Unicode 18.0.0).
static const char *const RUST_CASES[][2] = {
    {"orders", "\"orders\""},
    {"say \"hi\"\\", "\"say \\\"hi\\\"\\\\\""},
    {"tab\011new\012line\015end", "\"tab\\tnew\\nline\\rend\""},
    {"\001\037\177", "\"\\u{1}\\u{1f}\\u{7f}\""},
    {"caf\303\251", "\"caf\303\251\""},
    {"\303\274n\303\257c\303\266d\303\251 \316\261\316\262\316\263 \346\227\245\346\234\254", "\"\303\274n\303\257c\303\266d\303\251 \316\261\316\262\316\263 \346\227\245\346\234\254\""},
    {"\342\235\244\357\270\217", "\"\342\235\244\\u{fe0f}\""},
    {"\360\237\221\250\342\200\215\360\237\221\251\342\200\215\360\237\221\247", "\"\360\237\221\250\\u{200d}\360\237\221\251\\u{200d}\360\237\221\247\""},
    {"e\314\201", "\"e\\u{301}\""},
    {"\314\201a", "\"\\u{301}a\""},
    {"\302\205\302\200\302\237", "\"\\u{85}\\u{80}\\u{9f}\""},
    {"a\302\240b", "\"a\\u{a0}b\""},
    {"soft\302\255hyphen", "\"soft\\u{ad}hyphen\""},
    {"\357\273\277bom", "\"\\u{feff}bom\""},
    {"zero\342\200\213width", "\"zero\\u{200b}width\""},
    {"\342\200\216\342\200\217", "\"\\u{200e}\\u{200f}\""},
    {"\342\200\250\342\200\251", "\"\\u{2028}\\u{2029}\""},
    {"\342\201\240\342\201\241", "\"\\u{2060}\\u{2061}\""},
    {"\356\200\200\357\243\277", "\"\\u{e000}\\u{f8ff}\""},
    {"\364\217\277\275", "\"\\u{10fffd}\""},
    {"\363\240\201\201", "\"\\u{e0041}\""},
    {"\360\237\221\215\360\237\217\275", "\"\360\237\221\215\360\237\217\275\""},
    {"\342\203\235\357\270\240\357\276\236", "\"\\u{20dd}\\u{fe20}\357\276\236\""},
    {"\341\252\260\341\267\200", "\"\\u{1ab0}\\u{1dc0}\""},
    {"\330\234\333\235\334\217", "\"\\u{61c}\\u{6dd}\\u{70f}\""},
    {"\341\240\216", "\"\\u{180e}\""},
    {"\342\200\203", "\"\\u{2003}\""},
    {"\357\277\275\357\277\274", "\"\357\277\275\357\277\274\""},
    {"\315\270\316\242", "\"\\u{378}\\u{3a2}\""},
    {"x\315\257", "\"x\\u{36f}\""},
    {"\357\275\266\357\276\236:1:1:1", "\"\357\275\266\357\276\236:1:1:1\""},
    {"\343\200\200\341\232\200", "\"\\u{3000}\\u{1680}\""},
    {"\341\205\237\341\205\240\343\205\244\357\276\240", "\"\\u{115f}\\u{1160}\\u{3164}\\u{ffa0}\""},
    {"\342\202\217\342\203\202\342\203\205", "\"\342\202\217\342\203\202\\u{20c5}\""},
    {"\340\242\220\340\243\242\360\221\202\275\360\223\220\260\360\233\262\240\360\235\205\263", "\"\\u{890}\\u{8e2}\\u{110bd}\\u{13430}\\u{1bca0}\\u{1d173}\""},
    {"\331\213\334\221\341\242\205", "\"\\u{64b}\\u{711}\\u{1885}\""},
    {"\363\240\207\257\363\260\200\200", "\"\\u{e01ef}\\u{f0000}\""},
};
// generate-debug-string: end

static void test_matches_rust_debug(void) {
    for (size_t i = 0; i < sizeof RUST_CASES / sizeof RUST_CASES[0]; i++) {
        assert_debug_string(RUST_CASES[i][1], RUST_CASES[i][0]);
    }
}

// A Rust `str` cannot hold invalid UTF-8; such a byte is printed as it is.
static void test_invalid_utf8_printed_as_is(void) {
    assert_debug_string("\"a\377b\"", "a\377b");
    assert_debug_string("\"\300\257\"", "\300\257");
    assert_debug_string("\"\355\240\200\"", "\355\240\200");
    assert_debug_string("\"\342\202\"", "\342\202");
}

int main(void) {
    UNITY_BEGIN();
    RUN_TEST(test_matches_rust_debug);
    RUN_TEST(test_invalid_utf8_printed_as_is);
    return UNITY_END();
}
