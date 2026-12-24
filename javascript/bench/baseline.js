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

// Loads the baseline clients from baseline/node_modules (baseline/package.json),
// never from javascript/node_modules: the librdkafka-based
// @confluentinc/kafka-javascript 1.x has the npm name of the client under
// test, so it is installed apart and resolved from there. LIBRDKAFKA_JS_DIR
// points at another copy of the 1.x client instead (a built checkout of
// confluent-kafka-javascript), for a machine without the npm install. A
// process loads one client only.

const path = require('node:path');
const { createRequire } = require('node:module');

const BASELINE_DIR = path.join(__dirname, 'baseline');
const baselineRequire = createRequire(path.join(BASELINE_DIR, 'package.json'));
// The flag is for @kafkajs/zstd's addon, cppzst, which pins C++11 on Linux, too old for Node 22's headers.
const INSTALL_HINT = `run \`CXXFLAGS=-std=gnu++20 npm install --no-package-lock\` in ${BASELINE_DIR}`;

/**
 * The librdkafka-based @confluentinc/kafka-javascript 1.x module.
 *
 * @returns {any} the module
 */
function requireLibrdkafkaClient() {
  const dir = process.env.LIBRDKAFKA_JS_DIR;
  if (dir !== undefined && dir !== '') return require(path.resolve(dir));
  try {
    return baselineRequire('@confluentinc/kafka-javascript');
  } catch (e) {
    throw new Error(
      `the librdkafka client is not installed in ${BASELINE_DIR}/node_modules: ${INSTALL_HINT}, or set ` +
        `LIBRDKAFKA_JS_DIR to a built confluent-kafka-javascript 1.x checkout (${e instanceof Error ? e.message : e})`,
    );
  }
}

/**
 * A module of the baseline directory (kafkajs and its codecs).
 *
 * @param {string} name the package
 * @returns {any} the module
 */
function requireBaseline(name) {
  try {
    return baselineRequire(name);
  } catch (e) {
    throw new Error(`${name} is not installed in ${BASELINE_DIR}/node_modules: ${INSTALL_HINT} (${e instanceof Error ? e.message : e})`);
  }
}

/**
 * The version of a baseline package, or null.
 *
 * @param {string} name the package
 * @returns {string | null} its version
 */
function baselineVersion(name) {
  try {
    if (name === '@confluentinc/kafka-javascript' && process.env.LIBRDKAFKA_JS_DIR) {
      return require(path.join(path.resolve(process.env.LIBRDKAFKA_JS_DIR), 'package.json')).version;
    }
    return baselineRequire(`${name}/package.json`).version;
  } catch {
    return null;
  }
}

/**
 * KafkaJS's compression type for COMPRESSION_TYPE, its codec registered: gzip
 * is built in, snappy and zstd come from the codec packages KafkaJS's
 * documentation names, lz4 from lz4-napi (below). zstd compresses at level 3,
 * Java's and librdkafka's default (@kafkajs/zstd's own is 1).
 *
 * @param {any} kafkajs the KafkaJS module
 * @param {string} type none, gzip, snappy, lz4 or zstd
 * @returns {number} the CompressionTypes value
 */
function kafkajsCompression(kafkajs, type) {
  const { CompressionTypes, CompressionCodecs } = kafkajs;
  switch (type) {
    case 'none':
      return CompressionTypes.None;
    case 'gzip':
      return CompressionTypes.GZIP;
    case 'snappy':
      // kafkajs-snappy exports the codec factory.
      CompressionCodecs[CompressionTypes.Snappy] = requireBaseline('kafkajs-snappy');
      return CompressionTypes.Snappy;
    case 'lz4': {
      // The codec KafkaJS's documentation names, kafkajs-lz4, does not last a
      // run: 2.0.0-beta.0 (lz4-asm, WebAssembly) leaks about 32 bytes of its
      // fixed 32 MiB heap on every decompression and aborts the process after
      // about a million batches, and 1.2.1 (the lz4 package) reads about
      // 40 MB/s, its checksums in JavaScript. lz4-napi's frame functions
      // (lz4_flex) write and read the LZ4 frames Kafka uses, independent
      // 64 KiB blocks, on libuv's thread pool as Node's zlib and
      // @kafkajs/zstd do. Its synchronous ones are not used: their buffers
      // are not counted by V8's collector, and RSS grows without bound.
      const lz4 = requireBaseline('lz4-napi');
      CompressionCodecs[CompressionTypes.LZ4] = () => ({
        compress: (encoder) => lz4.compressFrame(encoder.buffer),
        decompress: (buffer) => lz4.decompressFrame(buffer),
      });
      return CompressionTypes.LZ4;
    }
    case 'zstd': {
      // @kafkajs/zstd exports (compressionParameters) => codec factory.
      const zstdCodec = requireBaseline('@kafkajs/zstd');
      CompressionCodecs[CompressionTypes.ZSTD] = zstdCodec({ level: 3 });
      return CompressionTypes.ZSTD;
    }
    default:
      throw new Error(`COMPRESSION_TYPE=${type} is not supported by KafkaJS`);
  }
}

/**
 * Registers every codec KafkaJS lacks (snappy, lz4, zstd): a KafkaJS
 * consumer fails on a batch compressed with a codec it has not registered,
 * and the load's codec is the test's.
 *
 * @param {any} kafkajs the KafkaJS module
 */
function registerKafkajsCodecs(kafkajs) {
  for (const type of ['snappy', 'lz4', 'zstd']) kafkajsCompression(kafkajs, type);
}

module.exports = { BASELINE_DIR, requireLibrdkafkaClient, requireBaseline, baselineVersion, kafkajsCompression, registerKafkajsCodecs };
