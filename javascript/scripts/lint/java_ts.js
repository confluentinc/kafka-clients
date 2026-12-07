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

// How the TypeScript library maps to the Java client
// (javascript/design/current/rule-linter/PLAN.md §3.4), shared by the J rules.
// JavaScript keeps Java's names, so the mapping is derived, not marked:
//   - a public module `src/<dir>/<file>.ts` exports types of the Java package
//     of `<dir>` (`producer` -> `clients.producer`, `common/config` ->
//     `common.config`; the root is Java's `java.*`, which the index does not
//     hold), each named as its Java class (an `...Error` class for a Java
//     `...Exception`);
//   - a method has its Java method's name; a property `x` is Java's getter
//     `x()`, `getX()`, `isX()` or `hasX()` (no parameters), or Java's field
//     `x`; a `static readonly X` is Java's `public static final X`; the
//     constructor is Java's constructors.
// Two lists of lint-mapping.json cover the exceptions, not TSDoc tags (the
// javascript/CLAUDE.md's JavaScript Binding Conventions allow only `@param`,
// `@returns`, `@throws`, `@defaultValue`, `@deprecated`, `@remarks` and, for
// library-only members, `@internal`): `invented`, the list of invented names,
// and `javaTargets`, where the convention does not find the Java one
// (check-invented-names reports an entry that matches nothing, is not needed
// or does not resolve).
//
// The error classes follow the generated hierarchy instead
// (javascript/CLAUDE.md "Errors"): one class per Java exception the FFI enum
// names, listed with its Java class in src/internal/error_registry.ts.

const { SCHEMA } = require('./java_index');
const path = require('node:path');

const PREFIX = 'org.apache.kafka.';

/**
 * The error classes javascript/CLAUDE.md "Errors" describes, which the Java
 * members rules do not map member by member: what they keep on every class
 * instead of Java's members (`getMessage()` and `getCause()` as `message` and
 * `cause`), besides Java's `public static final` instances (`INSTANCE`) and
 * the methods translating the payload (the getters, a static factory, a
 * `toString()` override), which check-java-members maps to the Java class.
 * No other public member: the FFI id is private, and an error is classified
 * with `instanceof`, so there is no `code`, `retriable` or `apiError`.
 */
const ERROR_ALLOWANCE = {
  members: new Set(['constructor', 'name', 'message', 'cause']),
  reason: 'an error class keeps the fields javascript/CLAUDE.md "Errors" lists (classify with instanceof), not Java\'s members',
};

/**
 * The client config classes, translated for their constants only
 * (javascript/CLAUDE.md "Generated files"; javascript/CLAUDE.md, JavaScript Binding
 * Conventions, Scope, as the Python client's Scope: their `ConfigDef`
 * machinery is not translated). The key-name classes (`SslConfigs`,
 * `SaslConfigs`, `SecurityConfig`) are translated in full, but a method that
 * takes a `ConfigDef`.
 */
const CONSTANTS_ONLY = new Set([
  'org.apache.kafka.clients.producer.ProducerConfig',
  'org.apache.kafka.clients.consumer.ConsumerConfig',
  'org.apache.kafka.clients.admin.AdminClientConfig',
]);

/**
 * The data classes (javascript/CLAUDE.md "Java shape, JS idiom"): the classes
 * whose Java getters are public `readonly` fields set once in the
 * constructor, so spread, `JSON.stringify` and `structuredClone` keep them.
 * A class belongs here when reading a getter twice always gives the same
 * answer, costs no work and cannot fail; a client, a future and every other
 * class keep Java's getters as methods. check-data-objects enforces both.
 * The list is javascript/CLAUDE.md's (JavaScript Binding Conventions, Class
 * family: the records, `TopicPartition`, `OffsetAndMetadata`,
 * `RecordMetadata`, `Node` and the admin description classes), limited to the
 * classes the client translates: `RecordHeader` is not on it, so it keeps
 * Java's `key()` and `value()`.
 */
const DATA_CLASSES = new Set([
  'org.apache.kafka.clients.producer.ProducerRecord',
  'org.apache.kafka.clients.producer.RecordMetadata',
  'org.apache.kafka.common.TopicPartition',
  'org.apache.kafka.common.Node',
  'org.apache.kafka.clients.consumer.OffsetAndMetadata',
  'org.apache.kafka.clients.consumer.ConsumerRecord',
  // The admin client's descriptions (the owner's decision of 2026-11-20).
  'org.apache.kafka.clients.admin.TopicDescription',
  'org.apache.kafka.clients.admin.LogDirDescription',
  'org.apache.kafka.clients.admin.ConsumerGroupDescription',
  'org.apache.kafka.clients.admin.ClassicGroupDescription',
  'org.apache.kafka.clients.admin.MemberDescription',
  'org.apache.kafka.clients.admin.UserScramCredentialsDescription',
  'org.apache.kafka.clients.admin.TransactionDescription',
]);

/**
 * The Java types the client does not translate, which a signature that cannot
 * be dropped takes or returns as a placeholder typed `unknown`
 * (javascript/CLAUDE.md, JavaScript Binding Conventions, Scope: `export type Partitioner =
 * unknown`): their members are not asked for.
 */
const PLACEHOLDERS = new Set(['Partitioner', 'MetricValueProvider', 'MetricConfig', 'Measurable']);

/**
 * The Java types that are not `@InterfaceAudience.Public`, which a public
 * signature types `unknown` (javascript/CLAUDE.md, JavaScript Binding Conventions,
 * Scope: "A type that Java doesn't make public, such as `Time`, is
 * `unknown`").
 */
const NOT_PUBLIC_TYPES = new Set(['Time']);

/**
 * The Java functional interfaces translated as a function type
 * (javascript/CLAUDE.md "Java shape, JS idiom": `Callback` is a function;
 * `KafkaFuture`'s nested `BaseFunction` and `BiConsumer` are type aliases on
 * the class's namespace, as Python's are `Callable` aliases): mapped, but their
 * members are not.
 */
const FUNCTION_TYPES = new Set([
  'org.apache.kafka.clients.producer.Callback',
  'org.apache.kafka.common.KafkaFuture$BaseFunction',
  'org.apache.kafka.common.KafkaFuture$BiConsumer',
  'org.apache.kafka.clients.consumer.OffsetCommitCallback',
]);

/** The members `java.lang.Enum` gives every Java enum. */
const ENUM_IMPLICIT = new Set(['values', 'valueOf', 'name', 'ordinal']);

/** `name` as snake_case, acronyms kept together (`KafkaProducer` -> `kafka_producer`). */
function snakeCase(name) {
  return name
    .replace(/([a-z0-9])([A-Z])/g, '$1_$2')
    .replace(/([A-Z]+)([A-Z][a-z])/g, '$1_$2')
    .toLowerCase();
}

/** The Java index (the committed java-index.json, scripts/lint/java_index.js), with lookups. */
class JavaIndex {
  constructor(json) {
    if (json.schema !== SCHEMA) throw new Error(`the Java index has schema ${json.schema}, not ${SCHEMA}`);
    if (!Array.isArray(json.classes) || json.classes.length === 0) throw new Error('the Java index lists no class');
    this.classes = json.classes;
    this.byFqn = new Map(json.classes.map((c) => [c.fqn, c]));
    this.packages = new Set(json.classes.map((c) => c.package));
  }

  /** The class of `fqn` (`org.apache.kafka.<package>.<Outer>$<Inner>`, `.` accepted for `$`), or undefined. */
  resolve(fqn) {
    if (this.byFqn.has(fqn)) return this.byFqn.get(fqn);
    const rest = fqn.startsWith(PREFIX) ? fqn.slice(PREFIX.length) : null;
    if (rest === null) return undefined;
    const parts = rest.split('.');
    for (let i = parts.length - 1; i > 0; i--) {
      const candidate = `${PREFIX}${parts.slice(0, i).join('.')}.${parts.slice(i).join('$')}`;
      if (this.byFqn.has(candidate)) return this.byFqn.get(candidate);
    }
    return undefined;
  }

  /** The Java package of src/ directory `dir` (`producer` -> `clients.producer`), or null for the root. */
  packageOf(dir) {
    if (dir === '') return null;
    const dotted = dir.split('/').join('.');
    return this.packages.has(`clients.${dotted}`) ? `clients.${dotted}` : dotted;
  }

  /** The class supertype `written` of `cls` names: same package, qualified, or the only class of that name. */
  supertype(cls, written) {
    const base = written.replace(/<.*$/, '');
    const local = this.byFqn.get(`${PREFIX}${cls.package}.${base.split('.').join('$')}`);
    if (local) return local;
    const qualified = this.resolve(base.startsWith(PREFIX) ? base : `${PREFIX}${base}`);
    if (qualified) return qualified;
    const simple = base.split('.').pop();
    const named = this.classes.filter((c) => c.path[c.path.length - 1] === simple);
    return named.length === 1 ? named[0] : undefined;
  }

  /** `cls` and the classes of its supertype tree the index holds, `cls` first, each once. */
  chain(cls) {
    const out = [];
    const seen = new Set();
    const work = [cls];
    while (work.length > 0) {
      const c = work.shift();
      if (seen.has(c.fqn)) continue;
      seen.add(c.fqn);
      out.push(c);
      for (const s of c.supertypes) {
        const sup = this.supertype(c, s);
        if (sup) work.push(sup);
      }
    }
    return out;
  }
}

/** The class's name as the lint prints it: its fqn below `org.apache.kafka.`. */
function shortName(cls) {
  return cls.fqn.startsWith(PREFIX) ? cls.fqn.slice(PREFIX.length) : cls.fqn;
}

/** The file of the mapping lists, at the client's root. */
const MAPPING_FILE = 'lint-mapping.json';

/**
 * The mapping lists of `ctx`'s client, read once from `lint-mapping.json`
 * (all empty when the file is missing): `{invented, javaTargets,
 * javaTargetReasons, nativeCallers}`, each a `Map` from a key to its text, the
 * order of the file kept.
 *   - `invented`: the names JavaScript invents (javascript/CLAUDE.md, JavaScript
 *     Binding Conventions, Scope and "Layout and modules": every addition
 *     Java lacks is *(js-only)* and on the list of invented names, which is
 *     kept once released), for the exported items and public members the
 *     lint reads, each with the reason it has no Java counterpart. An
 *     invented options type is named `...Args` (check-invented-names).
 *   - `javaTargets`: the Java class, or member, of an item the convention
 *     does not find, `<fqn>` or `<fqn>#<member>`; an entry that places a class
 *     outside its Java package's folder is `{ java, reason }`, its reason in
 *     `javaTargetReasons` (check-invented-names);
 *   - `nativeCallers`: the classes (exported or not) and exported functions
 *     outside the wrappers the JS conventions name that call the addon, each
 *     with the reason the rules give (check-native-wrappers).
 * An export is keyed `src/<module>.ts:<Name>`, a member `<Class>.<member>`,
 * one named by a well-known symbol `<Class>.[Symbol.asyncDispose]`.
 */
function mappingLists(ctx) {
  return ctx.once('mappingLists', () => {
    let text;
    try {
      text = ctx.read(MAPPING_FILE);
    } catch (e) {
      if (e.code === 'ENOENT') {
        return { invented: new Map(), javaTargets: new Map(), javaTargetReasons: new Map(), nativeCallers: new Map() };
      }
      throw e;
    }
    const json = JSON.parse(text);
    const javaTargets = new Map();
    const javaTargetReasons = new Map();
    for (const [key, value] of Object.entries(json.javaTargets || {})) {
      if (value !== null && typeof value === 'object') {
        javaTargets.set(key, String(value.java));
        javaTargetReasons.set(key, value.reason === undefined ? null : value.reason);
      } else {
        javaTargets.set(key, value);
      }
    }
    return {
      invented: new Map(Object.entries(json.invented || {})),
      javaTargets,
      javaTargetReasons,
      nativeCallers: new Map(Object.entries(json.nativeCallers || {})),
    };
  });
}

/**
 * The mapping of the item or member keyed `key` (declared at `node`):
 * `{jsOnly, java}`, each `{text, node}` or null, `text` the reason or the
 * Java name, from the lists of `mappingLists`; `java.reason` is the reason of
 * a `{ java, reason }` entry, null for one that is the Java name alone.
 */
function mappingOf(ctx, key, node) {
  const { invented, javaTargets, javaTargetReasons } = mappingLists(ctx);
  return {
    jsOnly: invented.has(key) ? { text: invented.get(key), node } : null,
    java: javaTargets.has(key) ? { text: javaTargets.get(key), reason: javaTargetReasons.get(key) ?? null, node } : null,
  };
}

/** The key of exported item `item` in the lists: `src/<module>.ts:<Name>`. */
function itemKey(item) {
  return `${item.rel}:${item.name}`;
}

/** The key of public member `m` of exported item `item` in the lists: `<Class>.<member>`. */
function memberKey(item, m) {
  return `${item.name}.${m.name}`;
}

/** The mapping of public member `m` of exported item `item` (`mappingOf`). */
function memberTags(ctx, item, m) {
  return mappingOf(ctx, memberKey(item, m), m.node);
}

/** Whether declaration `node`'s TSDoc carries `@internal`. */
function isInternal(ts, node) {
  return ts.getJSDocTags(node).some((t) => t.tagName.text === 'internal');
}

/** Whether `node` has modifier flag `flag`. */
function hasFlag(ts, node, flag) {
  return (ts.getCombinedModifierFlags(node) & flag) !== 0;
}

/**
 * The name of a member named `name`: its text for an identifier or a string,
 * `[Symbol.x]` for a computed name that is a well-known symbol
 * (`[Symbol.asyncDispose]`, `[Symbol.iterator]`), and null for any other
 * computed name.
 */
function memberName(ts, name) {
  if (ts.isIdentifier(name) || ts.isStringLiteral(name)) return name.text;
  if (
    ts.isComputedPropertyName(name) &&
    ts.isPropertyAccessExpression(name.expression) &&
    ts.isIdentifier(name.expression.expression) &&
    name.expression.expression.text === 'Symbol'
  ) {
    return `[Symbol.${name.expression.name.text}]`;
  }
  return null;
}

/**
 * The public members of class declaration `cls`: `{name, kind, isStatic,
 * isReadonly, node}`, `kind` one of `constructor`, `method`, `get`, `set` and
 * `property`. A `private` / `protected` member, an ES `#` member, a `_`
 * member and an `@internal` one (the library's own, which `stripInternal`
 * leaves out of the declarations) are not public.
 */
function publicMembers(ts, cls) {
  const out = [];
  for (const m of cls.members) {
    if (hasFlag(ts, m, ts.ModifierFlags.Private | ts.ModifierFlags.Protected)) continue;
    if (isInternal(ts, m)) continue;
    const isStatic = hasFlag(ts, m, ts.ModifierFlags.Static);
    const isReadonly = hasFlag(ts, m, ts.ModifierFlags.Readonly);
    if (ts.isConstructorDeclaration(m)) {
      // Overload signatures stand for the constructor: the first one (whose
      // TSDoc the declarations keep; an implementation's is not emitted), the
      // implementation only when there are none. The parameter properties are
      // the implementation's.
      const impl = m.body !== undefined;
      const overloads = cls.members.filter((o) => ts.isConstructorDeclaration(o) && o.body === undefined);
      if (overloads.length > 0 ? m !== overloads[0] && !impl : false) continue;
      if (overloads.length === 0 || m === overloads[0]) {
        out.push({ name: 'constructor', kind: 'constructor', isStatic: false, isReadonly: false, node: m });
      }
      for (const p of m.parameters) {
        const property = ts.getEffectiveModifierFlags(p) & ts.ModifierFlags.ParameterPropertyModifier;
        const hidden = hasFlag(ts, p, ts.ModifierFlags.Private | ts.ModifierFlags.Protected);
        if (property && !hidden && ts.isIdentifier(p.name) && !p.name.text.startsWith('_')) {
          out.push({
            name: p.name.text,
            kind: 'property',
            isStatic: false,
            isReadonly: hasFlag(ts, p, ts.ModifierFlags.Readonly),
            node: p,
          });
        }
      }
      continue;
    }
    if (!m.name || ts.isPrivateIdentifier(m.name)) continue;
    const name = memberName(ts, m.name);
    if (name === null || name.startsWith('_')) continue;
    let kind = null;
    if (ts.isMethodDeclaration(m)) kind = 'method';
    else if (ts.isGetAccessorDeclaration(m)) kind = 'get';
    else if (ts.isSetAccessorDeclaration(m)) kind = 'set';
    else if (ts.isPropertyDeclaration(m)) kind = 'property';
    if (kind === null) continue;
    // An overload signature of a method stands with its implementation.
    if (kind === 'method' && m.body === undefined && out.some((o) => o.name === name && o.kind === 'method')) continue;
    out.push({ name, kind, isStatic, isReadonly, node: m });
  }
  // One entry per method name (TypeScript overload signatures are one function).
  const seen = new Set();
  return out.filter((m) => {
    const k = `${m.kind}:${m.isStatic}:${m.name}`;
    if (m.kind !== 'method') return true;
    if (seen.has(k)) return false;
    seen.add(k);
    return true;
  });
}

/**
 * The signatures of the function `node` is the first declaration of: its
 * overload signatures (an interface's method signatures), or the
 * implementation when it has none.
 */
function signaturesOf(ts, node) {
  const members = node.parent && node.parent.members ? [...node.parent.members] : [node];
  const same = members.filter((o) =>
    ts.isConstructorDeclaration(node)
      ? ts.isConstructorDeclaration(o)
      : (ts.isMethodDeclaration(o) || ts.isMethodSignature(o)) &&
        o.name &&
        node.name &&
        o.name.getText() === node.name.getText() &&
        (ts.getCombinedModifierFlags(o) & ts.ModifierFlags.Static) === (ts.getCombinedModifierFlags(node) & ts.ModifierFlags.Static),
  );
  const overloads = same.filter((o) => o.body === undefined);
  return overloads.length > 0 ? overloads : same.length > 0 ? same : [node];
}

/**
 * The parameters of signature `sig` that translate Java's: all of them but a
 * trailing rest parameter typed `BareCheck<...>`, the type-level check a bare-value
 * overload makes of its value's type (KafkaFuture's
 * `completedFuture(value, ...check: BareCheck<U>)`), which no call gives.
 */
function formParameters(ts, sig) {
  // A function-valued property of an interface's runtime object: its function's.
  const fn = !sig.parameters && sig.initializer && sig.initializer.parameters ? sig.initializer : sig;
  const ps = [...(fn.parameters || [])];
  const last = ps[ps.length - 1];
  // Only the type-level check: a rest parameter typed `BareCheck<...>`, whatever
  // its name; any other trailing rest parameter, a Java parameter named `check`
  // included, is compared as written.
  if (
    last &&
    last.dotDotDotToken &&
    last.type &&
    ts.isTypeReferenceNode(last.type) &&
    ts.isIdentifier(last.type.typeName) &&
    last.type.typeName.text === 'BareCheck'
  ) {
    ps.pop();
  }
  return ps;
}

/** `getX` -> `x`; null when `name` is not `get` + an upper-case letter. */
function unGet(name) {
  return /^get[A-Z]/.test(name) ? name[3].toLowerCase() + name.slice(4) : null;
}

/** The member `java.lang.Enum` gives every Java enum that the index does not list: `toString()`. */
const ENUM_TO_STRING = {
  kind: 'methods',
  name: 'toString',
  owner: {
    fqn: 'java.lang.Enum',
    package: 'java.lang',
    path: ['Enum'],
    deprecated: false,
  },
  overloads: [{ name: 'toString', params: [], visibility: 'public', static: false, deprecated: false }],
};

/**
 * The Java member TypeScript member `m` maps to in `cls`'s supertype chain:
 * `{kind: 'methods' | 'field' | 'constructors', name, owner, overloads?,
 * field?}`, or null. A member maps only to Java members of its own
 * static-ness (`anyStatic` lifts that, to tell a mismatch from an absence).
 * A method maps by name; a property `x` to Java's getter `x()` or `getX()`,
 * then to a field `x` (an `isX` / `hasX` getter keeps its name:
 * javascript/CLAUDE.md "`is` / `has` stay"); a static property to a field,
 * then to a zero-argument static method. On an enum, `toString` is
 * `java.lang.Enum`'s when the enum declares none.
 */
function javaMember(index, cls, m, { anyStatic = false } = {}) {
  const chain = index.chain(cls);
  const fits = (isStatic) => anyStatic || isStatic === m.isStatic;
  // Java's overload set of a name: the class's own methods and those it
  // inherits (an interface's `default` forms, `Admin#deleteTopics(Collection)`
  // beside `KafkaAdminClient#deleteTopics(TopicCollection, DeleteTopicsOptions)`),
  // an override hiding the form it overrides; the owner is the first class
  // of the chain that declares the name.
  const methods = (name, arity) => {
    let owner = null;
    const found = [];
    const seen = new Set();
    const at = new Map();
    for (const c of chain) {
      for (const o of c.overloads) {
        if (
          o.name !== name ||
          o.name === c.path[c.path.length - 1] ||
          (arity !== undefined && o.params.length !== arity) ||
          !fits(o.static)
        )
          continue;
        // A static method is not inherited into another class's overload set
        // (`Admin.create(Properties)` is not `MockAdminClient.create()`'s).
        if (owner !== null && owner !== c && o.static) continue;
        const key = o.params.map((p) => (typeof p === 'string' ? p : JSON.stringify(p))).join(',');
        if (seen.has(key)) {
          // A parameter is named by the Java interface declaration when the
          // method is declared on one (javascript/CLAUDE.md, JavaScript Binding
          // Conventions, Signatures, as Python's): `Admin#describeConfigs`'
          // `resources`, not `KafkaAdminClient`'s `configResources`.
          if (c.kind === 'interface' && o.param_names.some((n) => n !== '')) {
            found[at.get(key)] = { ...found[at.get(key)], param_names: o.param_names };
          }
          continue;
        }
        seen.add(key);
        if (owner === null) owner = c;
        at.set(key, found.length);
        found.push(o);
      }
    }
    return owner === null ? null : { kind: 'methods', name, owner, overloads: found };
  };
  const field = (name) => {
    for (const c of chain) {
      const f = c.fields.find((x) => x.name === name && fits(x.static));
      if (f) return { kind: 'field', name, owner: c, field: f };
    }
    return null;
  };
  if (m.kind === 'constructor') {
    const own = cls.overloads.filter((o) => o.name === cls.path[cls.path.length - 1]);
    return own.length > 0 ? { kind: 'constructors', name: cls.path[cls.path.length - 1], owner: cls, overloads: own } : null;
  }
  if (m.kind === 'method') {
    const found = methods(m.name);
    if (found) return found;
    // A Java public mutable field is a setter only, `set<Field>` (plan §5
    // item 2; Python's `set_<field>`: `MockProducer.sendException` ->
    // `setSendException`).
    const setterOf = /^set([A-Z]\w*)$/.exec(m.name);
    if (setterOf !== null && !m.isStatic) {
      const name = setterOf[1][0].toLowerCase() + setterOf[1].slice(1);
      for (const c of chain) {
        const f = c.fields.find((x) => x.name === name && x.visibility === 'public' && !x.final && !x.static);
        if (f) return { kind: 'field', name, owner: c, field: f, setter: true };
      }
    }
    return cls.kind === 'enum' && m.name === 'toString' && fits(false) ? ENUM_TO_STRING : null;
  }
  if (m.isStatic) return field(m.name) || methods(m.name, 0);
  const upper = m.name[0].toUpperCase() + m.name.slice(1);
  for (const getter of [m.name, `get${upper}`]) {
    const found = methods(getter, 0);
    if (found) return found;
  }
  return field(m.name);
}

/**
 * The members of an exported interface, of a type alias of an object type,
 * or of an object type, in the shape `publicMembers` gives a class's:
 * property and method signatures (never static). Any other type alias has
 * none.
 */
function shapeMembers(ts, node) {
  let elements = null;
  if (ts.isInterfaceDeclaration(node) || ts.isTypeLiteralNode(node)) elements = node.members;
  else if (ts.isTypeAliasDeclaration(node) && ts.isTypeLiteralNode(node.type)) elements = node.type.members;
  if (elements === null) return [];
  const out = [];
  for (const e of elements) {
    if (!e.name || !(ts.isIdentifier(e.name) || ts.isStringLiteral(e.name))) continue;
    const name = e.name.text;
    if (name.startsWith('_')) continue;
    if (ts.isPropertySignature(e)) {
      out.push({ name, kind: 'property', isStatic: false, isReadonly: hasFlag(ts, e, ts.ModifierFlags.Readonly), node: e });
    } else if (ts.isMethodSignature(e) && !out.some((o) => o.name === name && o.kind === 'method')) {
      out.push({ name, kind: 'method', isStatic: false, isReadonly: false, node: e });
    }
  }
  return out;
}

/**
 * The runtime object beside exported interface `item` that holds its statics
 * (javascript/CLAUDE.md, JavaScript Binding Conventions, Names: `Admin.create`
 * is on a runtime object named after the interface): the object literal of
 * the const of its name in its module, or null.
 */
function staticsObject(ts, item) {
  const d = staticsDeclaration(ts, item);
  return d === null ? null : d.initializer;
}

/** The const declaration of `staticsObject`, or null. */
function staticsDeclaration(ts, item) {
  if (!ts.isInterfaceDeclaration(item.node)) return null;
  for (const st of item.node.getSourceFile().statements) {
    if (!ts.isVariableStatement(st)) continue;
    for (const d of st.declarationList.declarations) {
      if (ts.isIdentifier(d.name) && d.name.text === item.name && d.initializer && ts.isObjectLiteralExpression(d.initializer)) {
        return d;
      }
    }
  }
  return null;
}

/**
 * The members of the runtime object beside exported interface `item`
 * (`staticsObject`), in the shape `publicMembers` gives a class's, each
 * static: those of the object type the const is declared with, whose method
 * signatures are a static's overloads (`create(options)`, `create(configs)`),
 * else the object literal's: a method (a method or a function-valued
 * property), an accessor or a property. A spread has none.
 */
function staticsMembers(ts, item) {
  const d = staticsDeclaration(ts, item);
  if (d === null) return [];
  if (d.type && ts.isTypeLiteralNode(d.type)) return shapeMembers(ts, d.type).map((m) => ({ ...m, isStatic: true }));
  const object = d.initializer;
  const out = [];
  for (const p of object.properties) {
    const name = p.name ? memberName(ts, p.name) : null;
    if (name === null || name.startsWith('_')) continue;
    const fn = ts.isPropertyAssignment(p) && (ts.isArrowFunction(p.initializer) || ts.isFunctionExpression(p.initializer));
    if (ts.isMethodDeclaration(p) || fn) out.push({ name, kind: 'method', isStatic: true, isReadonly: false, node: p });
    else if (ts.isGetAccessorDeclaration(p)) out.push({ name, kind: 'get', isStatic: true, isReadonly: true, node: p });
    else if (ts.isPropertyAssignment(p) || ts.isShorthandPropertyAssignment(p)) {
      out.push({ name, kind: 'property', isStatic: true, isReadonly: false, node: p });
    }
  }
  return out;
}

/**
 * The public members of exported item `item`: a class's, or an interface's
 * or object type's, an interface's runtime object's included (its statics).
 */
function itemMembers(ts, item) {
  return item.kind === 'class' ? publicMembers(ts, item.node) : [...shapeMembers(ts, item.node), ...staticsMembers(ts, item)];
}

/** The kind of export declaration `d`, or null for one the rules do not read. */
function declarationKind(ts, d) {
  if (ts.isClassDeclaration(d)) return 'class';
  if (ts.isInterfaceDeclaration(d)) return 'interface';
  if (ts.isTypeAliasDeclaration(d)) return 'type';
  if (ts.isFunctionDeclaration(d)) return 'function';
  if (ts.isVariableDeclaration(d)) return 'variable';
  if (ts.isEnumDeclaration(d)) return 'enum';
  if (ts.isModuleDeclaration(d)) return 'namespace';
  return null;
}

/**
 * The exported items of the public modules of src/, as the type checker
 * lists each module's exports (an `export` declaration, an
 * `export { X }` / `export { X } from` re-export, an `export declare` one):
 * `{rel, dir, sf, name, node, kind, tags}` (`tags`: the lists' mapping,
 * `mappingOf`), `kind` one of `class`,
 * `interface`, `type`, `function`, `variable`, `enum` and `namespace`. A
 * public module is a src/ file outside src/internal/, other
 * than an `index.ts`. An exported symbol is one item (an overloaded
 * function's signatures included), listed under the public module that declares it when that
 * module exports it, else under the first public module exporting it.
 */
function exportedItems(ctx) {
  return ctx.once('exportedItems', () => {
    const { ts, checker, sourceFiles } = ctx.program();
    const modules = [];
    for (const sf of sourceFiles) {
      const rel = ctx.rel(sf.fileName);
      const inLib = rel.slice('src/'.length);
      if (inLib.split('/')[0] === 'internal' || path.posix.basename(rel) === 'index.ts') continue;
      const dir = path.posix.dirname(inLib) === '.' ? '' : path.posix.dirname(inLib);
      const symbol = checker.getSymbolAtLocation(sf);
      const exports = symbol ? checker.getExportsOfModule(symbol) : [];
      modules.push({ rel, dir, sf, exports });
    }
    // One item per exported symbol: its declarations (a function's overload
    // signatures and implementation) are one item, its mapping read from the
    // lists by the module and name it is listed under.
    const bySymbol = new Map();
    for (const { rel, dir, sf, exports } of modules) {
      for (const exported of exports) {
        const target = exported.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(exported) : exported;
        const declarations = (target.declarations || []).filter((d) => declarationKind(ts, d) !== null);
        if (declarations.length === 0) continue;
        const declaredHere = declarations.some((d) => d.getSourceFile() === sf);
        const known = bySymbol.get(target);
        if (known && (known.declaredHere || !declaredHere)) continue;
        // A type's own declaration first: an interface beside a constant of its
        // name holding its statics (`Admin` and `Admin.create`) is the interface.
        const node =
          declarations.find((d) => ts.isClassDeclaration(d) || ts.isInterfaceDeclaration(d) || ts.isTypeAliasDeclaration(d)) ||
          declarations.find((d) => !ts.isFunctionDeclaration(d) || d.body) ||
          declarations[0];
        const kind = declarationKind(ts, node);
        const tags = mappingOf(ctx, `${rel}:${exported.name}`, node);
        bySymbol.set(target, { rel, dir, sf, name: exported.name, node, kind, tags, declaredHere });
      }
    }
    return [...bySymbol.values()].sort((a, b) => (a.rel < b.rel ? -1 : a.rel > b.rel ? 1 : a.node.getStart() - b.node.getStart()));
  });
}

/** The rows of src/internal/error_registry.ts: a map from `src/<module>.ts` to `{name, java}`. */
function errorRegistry(ctx) {
  return ctx.once('errorRegistry', () => {
    const out = new Map();
    let text;
    try {
      text = ctx.read('src/internal/error_registry.ts');
    } catch (e) {
      if (e.code === 'ENOENT') return out;
      throw e;
    }
    for (const m of text.matchAll(/\[\s*'\.\.\/([\w/]+)',\s*'(\w+)',\s*'([\w.$]+)'\s*\]/g)) {
      out.set(`src/${m[1]}.ts`, { name: m[2], java: m[3] });
    }
    return out;
  });
}

/**
 * The Java class exported item `item` maps to by the convention: `{fqn, cls,
 * via}`, `cls` the index's class or undefined (a JDK class, or none), `via`
 * `registry` for an error class, `name` otherwise; null when the convention
 * names no Java class the index holds and no registry row covers it.
 */
function conventionClass(ctx, index, item) {
  const row = errorRegistry(ctx).get(item.rel);
  if (row && row.name === item.name) {
    return { fqn: row.java, cls: index.resolve(row.java), via: 'registry' };
  }
  const pkg = index.packageOf(item.dir);
  if (pkg === null) return null;
  const names = [item.name];
  if (item.name.endsWith('Error')) names.push(`${item.name.slice(0, -'Error'.length)}Exception`);
  for (const n of names) {
    const cls = index.byFqn.get(`${PREFIX}${pkg}.${n}`);
    if (cls) return { fqn: cls.fqn, cls, via: 'name' };
  }
  return null;
}

/**
 * The types nested in item `item`, of Java class `cls`: each class, interface
 * or type alias the namespace merged with it exports that Java's nested class
 * of its name translates (`<fqn>$<Name>`; javascript/CLAUDE.md, JavaScript
 * Binding Conventions, Names: a nested type is a member of the namespace of
 * its outer class's name), recursively, as items `{..., name: 'Outer.Inner',
 * outer}` of the outer's module, each with its Java class.
 */
function nestedItems(ctx, index, item, cls) {
  const { ts, checker } = ctx.program();
  const out = [];
  const symbol = item.node.name ? checker.getSymbolAtLocation(item.node.name) : undefined;
  for (const ns of ((symbol && symbol.declarations) || []).filter((d) => ts.isModuleDeclaration(d))) {
    if (!ns.body || !ts.isModuleBlock(ns.body)) continue;
    for (const st of ns.body.statements) {
      const isType = ts.isClassDeclaration(st) || ts.isInterfaceDeclaration(st) || ts.isTypeAliasDeclaration(st);
      if (!isType || !st.name || !(ts.getCombinedModifierFlags(st) & ts.ModifierFlags.Export)) continue;
      const nested = index.byFqn.get(`${cls.fqn}$${st.name.text}`);
      if (!nested) continue;
      const name = `${item.name}.${st.name.text}`;
      const kind = ts.isClassDeclaration(st) ? 'class' : ts.isInterfaceDeclaration(st) ? 'interface' : 'type';
      const inner = {
        rel: item.rel,
        dir: item.dir,
        sf: item.sf,
        name,
        node: st,
        kind,
        tags: mappingOf(ctx, `${item.rel}:${name}`, st),
        outer: item,
      };
      out.push({ item: inner, cls: nested }, ...nestedItems(ctx, index, inner, nested));
    }
  }
  return out;
}

/**
 * The Java class of every exported class, interface and type alias, and of
 * each type nested in one (`nestedItems`, after its outer), as the J rules see
 * it: `{item, java, isError, jsOnly}`, `java` the convention's class or
 * `javaTargets`' (`{fqn, cls, via: 'tag'}`), a nested type's its Java nested
 * class (`via: 'nested'`), null when none finds one. A nested item has
 * `outer`, the item it is nested in.
 */
function mappedItems(ctx) {
  return ctx.once('mappedItems', () => {
    const index = javaIndexOf(ctx);
    const out = [];
    for (const item of exportedItems(ctx)) {
      if (item.kind !== 'class' && item.kind !== 'interface' && item.kind !== 'type') continue;
      const convention = conventionClass(ctx, index, item);
      let java = convention;
      if (item.tags.java) {
        const target = item.tags.java.text.split('#')[0];
        const cls = index.resolve(target);
        java = cls ? { fqn: cls.fqn, cls, via: 'tag' } : convention;
      }
      out.push({ item, java, convention, isError: convention !== null && convention.via === 'registry' });
      if (java === null || !java.cls) continue;
      for (const { item: inner, cls } of nestedItems(ctx, index, item, java.cls)) {
        let nested = { fqn: cls.fqn, cls, via: 'nested' };
        if (inner.tags.java) {
          const target = index.resolve(inner.tags.java.text.split('#')[0]);
          if (target) nested = { fqn: target.fqn, cls: target, via: 'tag' };
        }
        out.push({ item: inner, java: nested, convention: nested, isError: false });
      }
    }
    return out;
  });
}

/** The Java index of `ctx`, built once. */
function javaIndexOf(ctx) {
  return ctx.once('javaIndex', () => new JavaIndex(ctx.javaIndex()));
}

/** Whether Java class `cls` is a config class translated for its constants only. */
function constantsOnly(cls) {
  return CONSTANTS_ONLY.has(cls.fqn);
}

/** Whether Java class `cls` is translated as a function type. */
function functionType(cls) {
  return FUNCTION_TYPES.has(cls.fqn);
}

module.exports = {
  PREFIX,
  ERROR_ALLOWANCE,
  DATA_CLASSES,
  PLACEHOLDERS,
  NOT_PUBLIC_TYPES,
  ENUM_IMPLICIT,
  JavaIndex,
  javaIndexOf,
  snakeCase,
  shortName,
  MAPPING_FILE,
  mappingLists,
  mappingOf,
  itemKey,
  memberKey,
  memberTags,
  publicMembers,
  memberName,
  isInternal,
  signaturesOf,
  formParameters,
  shapeMembers,
  staticsObject,
  staticsMembers,
  itemMembers,
  javaMember,
  unGet,
  exportedItems,
  errorRegistry,
  conventionClass,
  mappedItems,
  constantsOnly,
  functionType,
};
