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

// check-exception-word (root CLAUDE.md §2, §4): no identifier of src/ or
// native/ contains the word "exception", in any case. Comments and string
// literals may name the Java classes, so only identifiers are read: the
// TypeScript sources through the TypeScript parser, the C sources through
// scripts/lint/c_source.js's tokenizer.
//
// Names the client does not choose are exempt: Node-API's own functions
// (`napi_` / `node_api_`), which the addon calls, and the Java member names
// the JavaScript rules keep, listed below with their reason and, where the
// name is exempt only in some positions, the positions. A listed name that no
// longer appears (in an exempt position) is a finding, so the list cannot
// grow stale.

const { scan } = require('../c_source');

const WORD = /exception/i;

/** The C prefixes of Node-API, whose names the addon calls but does not choose. */
const NODE_API_PREFIXES = ['napi_', 'node_api_'];

/**
 * Whether identifier `node` names a property of an object: a type-literal or
 * interface member, an object-literal key (a shorthand one included), a
 * property of an object binding pattern, or the name read by a property
 * access. A local variable, a parameter or a `catch` binding is not.
 */
function isPropertyName(ts, node) {
  const parent = node.parent;
  if (parent === undefined) return false;
  if (ts.isPropertySignature(parent) || ts.isPropertyAssignment(parent)) return parent.name === node;
  if (ts.isShorthandPropertyAssignment(parent)) return parent.name === node;
  if (ts.isPropertyAccessExpression(parent)) return parent.name === node;
  if (ts.isBindingElement(parent) && ts.isObjectBindingPattern(parent.parent)) {
    return parent.propertyName === node || (parent.propertyName === undefined && parent.name === node);
  }
  return false;
}

/**
 * Whether identifier `node` names a parameter of a method signature or
 * declaration whose name is one of `methods`.
 */
function isSetterParameter(ts, node, methods) {
  const parent = node.parent;
  if (parent === undefined || !ts.isParameter(parent) || parent.name !== node) return false;
  const fn = parent.parent;
  return fn !== undefined && ts.isMethodDeclaration(fn) && fn.name !== undefined && methods.includes(fn.name.getText());
}

/**
 * Whether `node` names the method `exception()` declared by the class
 * `FilterResult`, Java's DeleteAclsResult.FilterResult#exception().
 */
function isFilterResultGetter(ts, node) {
  const parent = node.parent;
  if (parent === undefined || !ts.isMethodDeclaration(parent) || parent.name !== node) return false;
  const cls = parent.parent;
  return cls !== undefined && ts.isClassDeclaration(cls) && cls.name !== undefined && cls.name.text === 'FilterResult';
}

/**
 * Whether `node` names the parameter of a constructor signature of the class
 * `TopicMetadataAndConfig`: the bare value of Java's
 * CreateTopicsResult.TopicMetadataAndConfig(ApiException exception) form,
 * named as Java names it (javascript/CLAUDE.md, JavaScript Binding
 * Conventions, Signatures).
 */
function isTopicMetadataAndConfigParameter(ts, node) {
  const parent = node.parent;
  if (parent === undefined || !ts.isParameter(parent) || parent.name !== node) return false;
  const ctor = parent.parent;
  if (ctor === undefined || !ts.isConstructorDeclaration(ctor)) return false;
  const cls = ctor.parent;
  return cls !== undefined && ts.isClassDeclaration(cls) && cls.name !== undefined && cls.name.text === 'TopicMetadataAndConfig';
}

/**
 * The TypeScript names kept from Java: why, and in which positions (`where`,
 * absent for every position).
 */
const JAVA_NAMES = new Map([
  [
    'isCompletedExceptionally',
    {
      reason: 'Java\'s KafkaFuture#isCompletedExceptionally, which javascript/CLAUDE.md keeps ("KafkaFuture is Java\'s")',
    },
  ],
  [
    'sendException',
    {
      reason: "Java's public field MockProducer#sendException, the parameter of its setter (plan §5 item 2; Python's set_send_exception)",
    },
  ],
  [
    'setSendException',
    {
      reason: "the setter of Java's public field MockProducer#sendException (plan §5 item 2: a Java public mutable field is a setter only)",
    },
  ],
  [
    'flushException',
    {
      reason: "Java's public field MockProducer#flushException, the parameter of its setter (plan §5 item 2; Python's set_flush_exception)",
    },
  ],
  [
    'setFlushException',
    {
      reason:
        "the setter of Java's public field MockProducer#flushException (plan §5 item 2: a Java public mutable field is a setter only)",
    },
  ],
  [
    'partitionsForException',
    {
      reason:
        "Java's public field MockProducer#partitionsForException, the parameter of its setter (plan §5 item 2; Python's set_partitions_for_exception)",
    },
  ],
  [
    'setPartitionsForException',
    {
      reason:
        "the setter of Java's public field MockProducer#partitionsForException (plan §5 item 2: a Java public mutable field is a setter only)",
    },
  ],
  [
    'closeException',
    {
      reason: "Java's public field MockProducer#closeException, the parameter of its setter (plan §5 item 2; Python's set_close_exception)",
    },
  ],
  [
    'setCloseException',
    {
      reason:
        "the setter of Java's public field MockProducer#closeException (plan §5 item 2: a Java public mutable field is a setter only)",
    },
  ],
  [
    'initTransactionException',
    {
      reason:
        "Java's public field MockProducer#initTransactionException, the parameter of its setter (a Java public mutable field is a setter only; Python's set_init_transaction_exception)",
    },
  ],
  [
    'setInitTransactionException',
    {
      reason: "the setter of Java's public field MockProducer#initTransactionException (a Java public mutable field is a setter only)",
    },
  ],
  [
    'beginTransactionException',
    {
      reason:
        "Java's public field MockProducer#beginTransactionException, the parameter of its setter (a Java public mutable field is a setter only; Python's set_begin_transaction_exception)",
    },
  ],
  [
    'setBeginTransactionException',
    {
      reason: "the setter of Java's public field MockProducer#beginTransactionException (a Java public mutable field is a setter only)",
    },
  ],
  [
    'sendOffsetsToTransactionException',
    {
      reason:
        "Java's public field MockProducer#sendOffsetsToTransactionException, the parameter of its setter (a Java public mutable field is a setter only; Python's set_send_offsets_to_transaction_exception)",
    },
  ],
  [
    'setSendOffsetsToTransactionException',
    {
      reason:
        "the setter of Java's public field MockProducer#sendOffsetsToTransactionException (a Java public mutable field is a setter only)",
    },
  ],
  [
    'commitTransactionException',
    {
      reason:
        "Java's public field MockProducer#commitTransactionException, the parameter of its setter (a Java public mutable field is a setter only; Python's set_commit_transaction_exception)",
    },
  ],
  [
    'setCommitTransactionException',
    {
      reason: "the setter of Java's public field MockProducer#commitTransactionException (a Java public mutable field is a setter only)",
    },
  ],
  [
    'abortTransactionException',
    {
      reason:
        "Java's public field MockProducer#abortTransactionException, the parameter of its setter (a Java public mutable field is a setter only; Python's set_abort_transaction_exception)",
    },
  ],
  [
    'setAbortTransactionException',
    {
      reason: "the setter of Java's public field MockProducer#abortTransactionException (a Java public mutable field is a setter only)",
    },
  ],
  [
    'DeserializationExceptionOrigin',
    {
      reason:
        "Java's nested enum RecordDeserializationException.DeserializationExceptionOrigin: only a class name's Exception " +
        'suffix becomes Error (javascript/CLAUDE.md, JavaScript Binding Conventions, Names), as the Python client keeps the name',
    },
  ],
  [
    'setPollException',
    {
      reason: "Java's MockConsumer#setPollException(KafkaException), as Python's set_poll_exception",
    },
  ],
  [
    'setOffsetsException',
    {
      reason: "Java's MockConsumer#setOffsetsException(KafkaException), as Python's set_offsets_exception",
    },
  ],
  [
    'exception',
    {
      reason:
        "the parameter of Java's Callback#onCompletion, a named parameter of the send callback's one object, and of " +
        "MockConsumer#setPollException and #setOffsetsException and Java's CreateTopicsResult.TopicMetadataAndConfig " +
        'constructor, an option key ' +
        '(javascript/CLAUDE.md "Java shape, JS idiom": parameters are named as Java names them, as the Python client\'s are), ' +
        "as a property name, as the parameter of those two setters' signatures, and as that constructor's bare value, " +
        "the name of its parameter; and Java's getter DeleteAclsResult.FilterResult#exception(), as the name of that method",
      where: (ts, node) =>
        isPropertyName(ts, node) ||
        isSetterParameter(ts, node, ['setPollException', 'setOffsetsException']) ||
        isTopicMetadataAndConfigParameter(ts, node) ||
        isFilterResultGetter(ts, node),
    },
  ],
]);

/** Every identifier node of a parsed TypeScript source, with its 1-based line. */
function tsIdentifiers(ts, sf) {
  const out = [];
  const visit = (node) => {
    if (ts.isIdentifier(node) || ts.isPrivateIdentifier(node)) {
      out.push({ name: node.text, node, line: sf.getLineAndCharacterOfPosition(node.getStart(sf)).line + 1 });
    }
    ts.forEachChild(node, visit);
  };
  visit(sf);
  return out;
}

module.exports = {
  name: 'check-exception-word',
  kinds: ['exception-word', 'unused-exemption'],
  /**
   * The sources this instance reads (PLAN.md §3): `all`, `ts` (src/'s
   * TypeScript, ESLint's `kafka/exception-word`, with the Java names) or `c`
   * (native/'s C, the runner's, with Node-API's prefixes).
   */
  PART: 'all',
  get needs() {
    return { all: ['typescript', 'src', 'native'], ts: ['typescript', 'src'], c: ['native'] }[this.PART];
  },
  hint:
    'Rename it after the Error: the word "exception" appears only in comments and strings about the Java ' +
    'client (root CLAUDE.md §2, §4).',
  check(ctx) {
    const readTs = this.PART !== 'c';
    const readC = this.PART !== 'ts';
    const findings = [];
    let checked = 0;
    const report = (rel, line, name) =>
      findings.push({
        kind: 'exception-word',
        subject: `${rel}:${line}`,
        message: `identifier \`${name}\` contains "exception"`,
      });
    const used = new Set();
    for (const rel of readTs ? ctx.files(['src'], ['.ts']) : []) {
      for (const id of tsIdentifiers(ctx.typescript(), ctx.sourceFile(rel))) {
        checked += 1;
        if (!WORD.test(id.name)) continue;
        const kept = JAVA_NAMES.get(id.name);
        if (kept !== undefined && (kept.where === undefined || kept.where(ctx.typescript(), id.node))) used.add(id.name);
        else report(rel, id.line, id.name);
      }
    }
    for (const rel of readC ? ctx.files(['native'], ['.c', '.h']) : []) {
      for (const token of scan(ctx.read(rel)).tokens) {
        if (token.type !== 'ident') continue;
        checked += 1;
        const nodeApi = NODE_API_PREFIXES.some((p) => token.value.startsWith(p));
        if (WORD.test(token.value) && !nodeApi) report(rel, token.line, token.value);
      }
    }
    for (const [name, { reason }] of readTs ? JAVA_NAMES : []) {
      if (!used.has(name)) {
        findings.push({
          kind: 'unused-exemption',
          subject: name,
          unusedEntry: name,
          message: `exempt as ${reason}, but no src/ identifier is named so: delete the exemption`,
        });
      }
    }
    return { findings, checked };
  },
};
