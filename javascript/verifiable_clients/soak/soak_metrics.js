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

// Metric primitives for the soak, the JavaScript twin of
// python/soak/soak_metrics.py and of the counters and gauges its SoakMetrics
// adds, with the OpenTelemetry export of its _OtelSink. The JSONL record
// schema is the Python soak's (and so the performance harness's): the rss /
// cpu / latency / bytes / messages blocks, the window timestamps, then
// prefix, tags, counters and gauges, every number of a bucket written as a
// string, so the soaks of the bindings are read by the same tooling. The
// export's instrument names, attributes, scope and resource are the Python
// soak's too, so its dashboards and alerts read this soak's series. Keep both
// identical, or say in the commit why they diverge.

const fs = require('node:fs');

/** @typedef {ReturnType<typeof import('../_common').logger>} Logger */
/** @typedef {import('@opentelemetry/sdk-metrics').MeterProvider} MeterProvider */
/** @typedef {import('@opentelemetry/sdk-metrics').PushMetricExporter} PushMetricExporter */

// The latency histogram's range, in 1 ms buckets (python's MAX_LATENCY_MS).
const MAX_LATENCY_MS = 10000;

/**
 * The smallest latency-ms bucket whose cumulative count reaches the p-th
 * percentile (0 < p <= 1); 0 for an empty histogram.
 */
function percentileFromHist(hist, p) {
  let total = 0;
  for (const count of hist) total += count;
  if (total === 0) return 0;
  const target = p * total;
  let cumulative = 0;
  for (let ms = 0; ms < hist.length; ms++) {
    cumulative += hist[ms];
    if (cumulative >= target) return ms;
  }
  return hist.length - 1;
}

/** Python's str() of a float or int, as the JSONL writes bucket numbers. */
function str(value) {
  if (value === -Infinity) return '-inf';
  if (value === Infinity) return 'inf';
  return String(value);
}

/** The values of one metric over a window: their total, count and maximum. */
class Bucket {
  constructor() {
    this.total = 0;
    this.count = 0;
    this.max = -Infinity;
  }

  addMeasurement(measurement) {
    this.total += measurement;
    this.count += 1;
    if (measurement > this.max) this.max = measurement;
  }

  /** @returns {Record<string, string>} the window's values, as strings */
  rollover() {
    const record = {
      average: str(this.count === 0 ? 0 : this.total / this.count),
      max: str(this.max),
      total: str(this.total),
      count: str(this.count),
    };
    this.total = 0;
    this.count = 0;
    this.max = -Infinity;
    return record;
  }
}

/** A Bucket that also reports p50/p90/p99/p999 from a 1 ms histogram. */
class LatencyBucket extends Bucket {
  constructor() {
    super();
    this.hist = new Uint32Array(MAX_LATENCY_MS + 2);
  }

  addMeasurement(measurement) {
    super.addMeasurement(measurement);
    this.hist[Math.min(Math.max(Math.trunc(measurement), 0), MAX_LATENCY_MS + 1)] += 1;
  }

  rollover() {
    const record = super.rollover();
    record.p50 = str(percentileFromHist(this.hist, 0.5));
    record.p90 = str(percentileFromHist(this.hist, 0.9));
    record.p99 = str(percentileFromHist(this.hist, 0.99));
    record.p999 = str(percentileFromHist(this.hist, 0.999));
    this.hist = new Uint32Array(MAX_LATENCY_MS + 2);
    return record;
  }
}

/**
 * An error's message, or its text.
 *
 * @param {unknown} error
 * @returns {string}
 */
function errorText(error) {
  return error instanceof Error ? error.message : String(error);
}

/**
 * A diagnostic of the OpenTelemetry SDK as one line: an error it reports,
 * such as a failed export, arrives as the error's JSON, stack included, of
 * which only the message is kept.
 *
 * @param {string} message
 * @param {unknown[]} args
 * @returns {string}
 */
function diagText(message, args) {
  let text = message;
  try {
    const parsed = JSON.parse(message);
    if (parsed !== null && typeof parsed === 'object' && typeof parsed.message === 'string') text = parsed.message;
  } catch {
    // Not JSON: the message as it is.
  }
  return [text, ...args.map(errorText)].join(' ');
}

/**
 * The last value of each gauge series, observed again at every collection,
 * as python's LastValueGauges: an observable gauge reports only what its
 * callback observes, so a gauge set once, such as `consumer.assignment_size`,
 * would drop out of every export after the first. A series is a metric and a
 * tag set, so the store is bounded as the JSONL's gauges are.
 */
class LastValueGauges {
  /** @type {Map<string, Map<string, { value: number, tags: Record<string, string> }>>} */
  #latest = new Map();

  /**
   * @param {string} name
   * @param {number} value
   * @param {Record<string, string>} tags
   */
  record(name, value, tags) {
    let series = this.#latest.get(name);
    if (series === undefined) {
      series = new Map();
      this.#latest.set(name, series);
    }
    const key = JSON.stringify(Object.entries(tags).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));
    series.set(key, { value, tags: { ...tags } });
  }

  /**
   * @param {string} name
   * @returns {{ value: number, tags: Record<string, string> }[]} every retained series of the metric, copied
   */
  snapshot(name) {
    const series = this.#latest.get(name);
    if (series === undefined) return [];
    return [...series.values()].map(({ value, tags }) => ({ value, tags: { ...tags } }));
  }

  /**
   * @param {string} name
   * @returns {number} how many series of the metric are retained
   */
  seriesCount(name) {
    return this.#latest.get(name)?.size ?? 0;
  }
}

/**
 * The soak's counters and gauges exported through an OpenTelemetry metrics
 * pipeline, python's _OtelSink. Only `create()` builds one, and it returns
 * null, saying why, unless the pipeline OTEL_METRICS_EXPORTER asks for was
 * installed: a meter with no exporting provider behind it discards every
 * measurement while the soak would claim telemetry. The SDK is loaded only
 * then, so a soak without telemetry neither needs it nor carries its memory.
 */
class OtelSink {
  /** The instrumentation scope, the Python and .NET soaks'. */
  static SCOPE = 'confluent.kafka.soak.rust';

  /** `service.name` when neither OTEL_SERVICE_NAME nor OTEL_RESOURCE_ATTRIBUTES names one. */
  static SERVICE_NAME = 'kafka-client-soak-rust';

  /** The export interval when OTEL_METRIC_EXPORT_INTERVAL is unset, the SDK's. */
  static DEFAULT_INTERVAL_MS = 60000;

  /** The SDK's export timeout, lowered to the interval when the interval is shorter. */
  static EXPORT_TIMEOUT_MS = 30000;

  /**
   * The cap on the final flush, python's: an unreachable collector would
   * otherwise hold the shutdown for the exporter's own timeout, against the
   * shutdown watchdog.
   */
  static SHUTDOWN_TIMEOUT_MS = 5000;

  /**
   * The OTLP exporter package of each OTEL_EXPORTER_OTLP_PROTOCOL. The
   * default is gRPC, as in the Python soak, whose collector receives gRPC
   * only, rather than the specification's http/protobuf.
   *
   * @type {Readonly<Record<string, string>>}
   */
  static OTLP_PACKAGES = Object.freeze({
    grpc: '@opentelemetry/exporter-metrics-otlp-grpc',
    'http/protobuf': '@opentelemetry/exporter-metrics-otlp-proto',
    'http/json': '@opentelemetry/exporter-metrics-otlp-http',
  });

  #provider;
  #meter;
  #baseTags;
  #logger;
  /** @type {Map<string, import('@opentelemetry/api').Counter>} */
  #counters = new Map();
  /** @type {Set<string>} */
  #gauges = new Set();
  #gaugeValues = new LastValueGauges();
  /** @type {Promise<void> | null} */
  #shutdown = null;

  /**
   * @param {MeterProvider} provider the provider the sink owns and shuts down
   * @param {Record<string, string>} baseTags the tags every series carries, over a measurement's own
   * @param {Logger} logger
   */
  constructor(provider, baseTags, logger) {
    this.#provider = provider;
    this.#meter = provider.getMeter(OtelSink.SCOPE);
    this.#baseTags = { ...baseTags };
    this.#logger = logger;
  }

  /**
   * OTEL_METRICS_EXPORTER as a list of exporter names, lowercased.
   *
   * @returns {string[]} the names, none when it is unset or `none`
   */
  static requestedExporters() {
    const raw = (process.env.OTEL_METRICS_EXPORTER ?? '').trim();
    if (raw === '' || raw.toLowerCase() === 'none') return [];
    return raw
      .split(',')
      .map((name) => name.trim().toLowerCase())
      .filter((name) => name !== '');
  }

  /**
   * OTEL_METRIC_EXPORT_INTERVAL, or the SDK's default.
   *
   * @returns {number} the interval in milliseconds
   */
  static exportIntervalMs() {
    const raw = (process.env.OTEL_METRIC_EXPORT_INTERVAL ?? '').trim();
    if (raw === '') return OtelSink.DEFAULT_INTERVAL_MS;
    if (!/^\d+$/.test(raw) || Number(raw) === 0) {
      throw new Error(`OTEL_METRIC_EXPORT_INTERVAL must be a positive whole number of milliseconds, not '${raw}'`);
    }
    return Number(raw);
  }

  /**
   * One exporter by its OTEL_METRICS_EXPORTER name: `console`, or `otlp` over
   * OTEL_EXPORTER_OTLP_METRICS_PROTOCOL, else OTEL_EXPORTER_OTLP_PROTOCOL,
   * else gRPC. The OTLP exporter reads its endpoint, headers, timeout and
   * certificates from the environment itself.
   *
   * @param {string} name
   * @param {typeof import('@opentelemetry/sdk-metrics')} sdk
   * @param {(id: string) => unknown} load
   * @returns {PushMetricExporter}
   */
  static buildExporter(name, sdk, load) {
    if (name === 'console') return new sdk.ConsoleMetricExporter();
    if (name !== 'otlp') throw new Error(`unsupported OTEL_METRICS_EXPORTER '${name}' (supported: otlp, console, none)`);
    const protocol = (process.env.OTEL_EXPORTER_OTLP_METRICS_PROTOCOL || process.env.OTEL_EXPORTER_OTLP_PROTOCOL || 'grpc')
      .trim()
      .toLowerCase();
    const id = OtelSink.OTLP_PACKAGES[protocol];
    if (id === undefined) throw new Error(`unsupported OTLP protocol '${protocol}' (supported: grpc, http/protobuf, http/json)`);
    const { OTLPMetricExporter } = /** @type {typeof import('@opentelemetry/exporter-metrics-otlp-grpc')} */ (load(id));
    return new OTLPMetricExporter();
  }

  /**
   * The export's resource: the SDK's, `service.name` SERVICE_NAME and a
   * `service.instance.id` of a UUID made once per process, under what
   * OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES set, which wins. A
   * restarted soak is a new instance, as in the other soaks.
   *
   * @param {typeof import('@opentelemetry/resources')} resources
   * @returns {import('@opentelemetry/resources').Resource}
   */
  static buildResource(resources) {
    return resources
      .defaultResource()
      .merge(resources.resourceFromAttributes({ 'service.name': OtelSink.SERVICE_NAME }))
      .merge(resources.detectResources({ detectors: [resources.serviceInstanceIdDetector, resources.envDetector] }));
  }

  /**
   * The sink of the pipeline OTEL_METRICS_EXPORTER asks for, or null with the
   * reason logged. Never throws: telemetry must not be able to stop the soak.
   *
   * @param {Record<string, string>} baseTags the tags every series carries
   * @param {Logger} logger
   * @param {(id: string) => unknown} [load] loads a package; the tests' stands in for a missing SDK
   * @returns {OtelSink | null}
   */
  static create(baseTags, logger, load = require) {
    const requested = OtelSink.requestedExporters();
    if (requested.length === 0) {
      logger.info("telemetry: OTEL_METRICS_EXPORTER is unset or 'none'; metrics go to the JSONL file only");
      return null;
    }
    const exporters = requested.join(',');
    let api;
    let sdk;
    let resources;
    try {
      api = /** @type {typeof import('@opentelemetry/api')} */ (load('@opentelemetry/api'));
      sdk = /** @type {typeof import('@opentelemetry/sdk-metrics')} */ (load('@opentelemetry/sdk-metrics'));
      resources = /** @type {typeof import('@opentelemetry/resources')} */ (load('@opentelemetry/resources'));
    } catch (error) {
      logger.warning(
        `telemetry: DISABLED — OTEL_METRICS_EXPORTER=${exporters} was requested but the OpenTelemetry SDK ` +
          `could not be loaded (${errorText(error)}). Install the client's development dependencies (npm ci). ` +
          'Metrics go to the JSONL file only.',
      );
      return null;
    }
    let sink;
    let intervalMs;
    try {
      intervalMs = OtelSink.exportIntervalMs();
      const readers = [];
      for (const name of requested) {
        readers.push(
          new sdk.PeriodicExportingMetricReader({
            exporter: OtelSink.buildExporter(name, sdk, load),
            exportIntervalMillis: intervalMs,
            exportTimeoutMillis: Math.min(OtelSink.EXPORT_TIMEOUT_MS, intervalMs),
          }),
        );
      }
      sink = new OtelSink(new sdk.MeterProvider({ resource: OtelSink.buildResource(resources), readers }), baseTags, logger);
    } catch (error) {
      logger.warning(
        `telemetry: DISABLED — could not build the ${exporters} exporter pipeline: ${errorText(error)}. ` +
          'Metrics go to the JSONL file only.',
      );
      return null;
    }
    // The SDK's own warnings, failed exports among them, go to the soak's
    // log, as the Python SDK's go to Python's logging.
    const forward = (/** @type {string} */ message, /** @type {unknown[]} */ ...args) =>
      logger.warning(`telemetry: ${diagText(message, args)}`);
    api.diag.setLogger(
      { error: forward, warn: forward, info: forward, debug: forward, verbose: forward },
      { logLevel: api.DiagLogLevel.WARN, suppressOverrideMessage: true },
    );
    const endpoint = process.env.OTEL_EXPORTER_OTLP_METRICS_ENDPOINT || process.env.OTEL_EXPORTER_OTLP_ENDPOINT || '<sdk default>';
    logger.info(
      `telemetry: OTLP pipeline installed (exporters=${exporters}, interval=${intervalMs}ms, endpoint=${endpoint}, scope=${OtelSink.SCOPE})`,
    );
    return sink;
  }

  /**
   * @param {string} fullName the metric's name, prefix included
   * @param {number} incrval
   * @param {Record<string, string>} tags
   */
  incrCounter(fullName, incrval, tags) {
    let counter = this.#counters.get(fullName);
    if (counter === undefined) {
      counter = this.#meter.createCounter(fullName, { description: fullName });
      this.#counters.set(fullName, counter);
    }
    counter.add(incrval, { ...tags, ...this.#baseTags });
  }

  /**
   * @param {string} fullName the metric's name, prefix included
   * @param {number} value
   * @param {Record<string, string>} tags
   */
  setGauge(fullName, value, tags) {
    this.#gaugeValues.record(fullName, value, { ...tags, ...this.#baseTags });
    if (this.#gauges.has(fullName)) return;
    this.#gauges.add(fullName);
    this.#meter.createObservableGauge(fullName, { description: fullName }).addCallback((result) => {
      for (const series of this.#gaugeValues.snapshot(fullName)) result.observe(series.value, series.tags);
    });
  }

  /**
   * Exports the last values and stops the pipeline, waiting at most
   * SHUTDOWN_TIMEOUT_MS. Safe to call twice, and never rejects: a collector
   * that is down at shutdown must not fail a clean run.
   *
   * @returns {Promise<void>}
   */
  shutdown() {
    if (this.#shutdown === null) {
      this.#shutdown = this.#provider
        .shutdown({ timeoutMillis: OtelSink.SHUTDOWN_TIMEOUT_MS })
        .catch((error) => this.#logger.debug(`telemetry: shutdown: ${errorText(error)}`));
    }
    return this.#shutdown;
  }
}

/**
 * The soak's counters and gauges on top of the per-window buckets, appended
 * to a JSONL file, one object per window (`rollover()`): counters as
 * `{total, delta}`, gauges as bucket rollups (latency gauges with
 * percentiles). The file is opened for appending, so a restarted soak adds to
 * the series, and each record is written synchronously, so a `kill -9` loses
 * no window already rolled. The file is always written; an OtelSink, when
 * there is one, gets every counter and gauge too.
 */
class SoakMetrics {
  /** Gauges recorded through the 1 ms histogram rather than a plain bucket, python's LATENCY_GAUGES. */
  static LATENCY_GAUGES = new Set(['producer.latency', 'consumer.e2e_latency', 'consumer.recovery_ms']);

  /**
   * Gauges exported in seconds but recorded in milliseconds, python's
   * SECONDS_ON_EXPORT: the other soaks export these in seconds, and the 1 ms
   * histogram puts every sub-second value given in seconds in bucket 0.
   * `consumer.recovery_ms` stays in milliseconds, as its name says.
   */
  static SECONDS_ON_EXPORT = new Set(['producer.latency', 'consumer.e2e_latency']);

  /**
   * @param {object} options
   * @param {string | null} options.path the JSONL file, or null for none
   * @param {Record<string, string>} options.baseTags the tags of every record
   * @param {string} options.prefix the metric names' prefix
   * @param {OtelSink | null} [options.otel] the export beside the file, `OtelSink.create()`'s
   */
  constructor({ path, baseTags, prefix, otel = null }) {
    this.prefix = prefix;
    this.baseTags = { ...baseTags };
    this.otel = otel;
    this.counters = new Map();
    this.countersAtLastRollover = new Map();
    this.gauges = new Map();
    this.rss = new Bucket();
    this.cpu = new Bucket();
    this.latency = new LatencyBucket();
    this.bytes = new Bucket();
    this.messages = new Bucket();
    this.windowStartMs = Date.now();
    this.lastCpu = process.cpuUsage();
    this.lastCpuAt = performance.now();
    this.fd = path === null ? null : fs.openSync(path, 'a');
  }

  static key(name, tags) {
    if (!tags || Object.keys(tags).length === 0) return name;
    const parts = Object.keys(tags)
      .sort()
      .map((k) => `${k}=${tags[k]}`);
    return `${name}{${parts.join(',')}}`;
  }

  /** Whether the counters and gauges are exported, not only written to the file. */
  get otelEnabled() {
    return this.otel !== null;
  }

  /**
   * @param {string} name
   * @param {number} incrval
   * @param {Record<string, string> | null} [tags]
   */
  incrCounter(name, incrval, tags = null) {
    const key = SoakMetrics.key(name, tags);
    this.counters.set(key, (this.counters.get(key) || 0) + incrval);
    if (this.otel !== null) this.otel.incrCounter(this.prefix + name, incrval, tags ?? {});
  }

  /** @param {Record<string, string> | null} [tags] */
  counter(name, tags = null) {
    return this.counters.get(SoakMetrics.key(name, tags)) || 0;
  }

  /**
   * @param {string} name
   * @param {number} value
   * @param {Record<string, string> | null} [tags]
   */
  setGauge(name, value, tags = null) {
    const key = SoakMetrics.key(name, tags);
    let bucket = this.gauges.get(key);
    if (bucket === undefined) {
      bucket = SoakMetrics.LATENCY_GAUGES.has(name) ? new LatencyBucket() : new Bucket();
      this.gauges.set(key, bucket);
    }
    bucket.addMeasurement(value);
    if (this.otel !== null) {
      const exported = SoakMetrics.SECONDS_ON_EXPORT.has(name) ? value / 1000 : value;
      this.otel.setGauge(this.prefix + name, exported, tags ?? {});
    }
  }

  /** One delivered record of `sizeBytes`, delivered `latencyMs` after its send. */
  observeMessage(sizeBytes, latencyMs) {
    this.messages.addMeasurement(1);
    this.bytes.addMeasurement(sizeBytes);
    if (latencyMs !== null) this.latency.addMeasurement(latencyMs);
  }

  /** Swaps out the window's buckets and returns the window's record. */
  rollover() {
    // The process's RSS and CPU, sampled once per window, as python's
    // MemoryBucket / CPUBucket (psutil's cpu_percent since the last sample).
    this.rss.addMeasurement(process.memoryUsage().rss);
    const now = performance.now();
    const cpu = process.cpuUsage(this.lastCpu);
    const elapsedUs = (now - this.lastCpuAt) * 1000;
    this.cpu.addMeasurement(elapsedUs > 0 ? (100 * (cpu.user + cpu.system)) / elapsedUs : 0);
    this.lastCpu = process.cpuUsage();
    this.lastCpuAt = now;

    const windowStartMs = this.windowStartMs;
    this.windowStartMs = Date.now();
    const latency = this.latency;
    const bytes = this.bytes;
    const messages = this.messages;
    this.latency = new LatencyBucket();
    this.bytes = new Bucket();
    this.messages = new Bucket();
    const counters = {};
    for (const [key, total] of this.counters) {
      counters[key] = { total, delta: total - (this.countersAtLastRollover.get(key) || 0) };
    }
    this.countersAtLastRollover = new Map(this.counters);
    const gauges = {};
    for (const [key, bucket] of this.gauges) gauges[key] = bucket.rollover();
    return {
      rss: this.rss.rollover(),
      cpu: this.cpu.rollover(),
      latency: latency.rollover(),
      bytes: bytes.rollover(),
      messages: messages.rollover(),
      window_start_ms: String(windowStartMs),
      window_end_ms: String(this.windowStartMs),
      measurement_start_ms: '-inf',
      measurement_end_ms: '-inf',
      prefix: this.prefix,
      tags: this.baseTags,
      counters,
      gauges,
    };
  }

  /** Appends one window's record to the file. */
  writeRecord(record) {
    if (this.fd === null) return;
    fs.writeSync(this.fd, `${JSON.stringify(record)}\n`);
  }

  /**
   * Writes the current window and closes the file, then exports the last
   * values and stops the export. Safe to call twice. The file comes first, and
   * before the first await: it is the durable record, and the export may wait
   * on a collector until the shutdown watchdog fires.
   *
   * @returns {Promise<void>}
   */
  async close() {
    if (this.fd !== null) {
      this.writeRecord(this.rollover());
      fs.closeSync(this.fd);
      this.fd = null;
    }
    if (this.otel !== null) await this.otel.shutdown();
  }
}

module.exports = { Bucket, LastValueGauges, LatencyBucket, MAX_LATENCY_MS, OtelSink, SoakMetrics, percentileFromHist };
