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

'use strict';

// check-encode-callers (javascript/CLAUDE.md, JavaScript Binding Conventions,
// Types: "`StringSerializer` and `UUIDSerializer` call it for keys and
// values, the headers code for header keys, and the config code once per
// client";
// Class family: a string key or value given without a serializer
// throws `TypeError`): `encodeLikeJava` of src/internal/encode.ts is used
// only by the modules of `CALLERS` (`encode-caller`), each reference found
// through the type checker, so an import under another name counts.
// check-string-encoding keeps every other encoder out of src/.

const { ENCODER, ENCODE_FUNCTION } = require('./string_encoding');

/** The modules, or folders (ending `/`), that turn strings into bytes, with what they encode. */
const CALLERS = [
  ['src/common/serialization/', "the String and UUID serdes' keys and values"],
  ['src/common/header/', 'header keys'],
  ['src/internal/config.ts', 'config keys and values, group IDs among them'],
  [
    'src/admin/user_scram_credential_upsertion.ts',
    "a SCRAM password given as a string, Java's UserScramCredentialUpsertion(String, ScramCredentialInfo, String) password.getBytes(UTF_8)",
  ],
  [
    'src/internal/transaction_calls.ts',
    "the group metadata's group ID, member ID and group instance ID sendOffsetsToTransaction sends, as Java's request writes them",
  ],
];

module.exports = {
  name: 'check-encode-callers',
  kinds: ['encode-caller'],
  needs: ['program'],
  CALLERS,
  hint:
    'Leave strings to the string serializer, the headers code, the config code, the SCRAM upsertion and the group metadata of ' +
    'sendOffsetsToTransaction: only they call ' +
    'encodeLikeJava ' +
    '(javascript/CLAUDE.md, JavaScript Binding Conventions, Types, Q24, and Class family, Q27).',
  check(ctx) {
    const { ts, checker, sourceFiles } = ctx.program();
    const encoder = sourceFiles.find((sf) => ctx.rel(sf.fileName) === ENCODER);
    let target = null;
    if (encoder) {
      for (const st of encoder.statements) {
        if (ts.isFunctionDeclaration(st) && st.name && st.name.text === ENCODE_FUNCTION) target = checker.getSymbolAtLocation(st.name);
      }
    }
    const findings = [];
    if (target === null) return { findings, checked: 0 };
    let checked = 0;
    const allowed = (rel) => CALLERS.some(([p]) => (p.endsWith('/') ? rel.startsWith(p) : rel === p));
    for (const sf of sourceFiles) {
      const rel = ctx.rel(sf.fileName);
      if (rel === ENCODER) continue;
      checked++;
      const visit = (n) => {
        if (ts.isIdentifier(n) && !ts.isImportSpecifier(n.parent) && !ts.isImportClause(n.parent)) {
          let symbol = checker.getSymbolAtLocation(n);
          if (symbol && symbol.flags & ts.SymbolFlags.Alias) symbol = checker.getAliasedSymbol(symbol);
          if (symbol === target && !allowed(rel)) {
            findings.push({
              kind: 'encode-caller',
              subject: `${rel}:${sf.getLineAndCharacterOfPosition(n.getStart(sf)).line + 1}`,
              message: `uses ${ENCODE_FUNCTION}: only the string serializer, the headers code, the config code, a SCRAM upsertion password and the group metadata of sendOffsetsToTransaction turn strings into bytes`,
            });
          }
        }
        ts.forEachChild(n, visit);
      };
      visit(sf);
    }
    return { findings, checked };
  },
};
