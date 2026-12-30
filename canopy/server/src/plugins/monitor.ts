/*
 * Licensed to Apache Software Foundation (ASF) under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Apache Software Foundation (ASF) licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import { request as undiciRequest } from 'undici';
import type { FastifyInstance } from 'fastify';
import { checkEndpointSafe, SsrfError } from '../lib/ssrf.js';
import { bucketsOf, parsePrometheusText, quantileBetween, sumOf, type Sample } from '../lib/prometheus.js';
import { requireMonitorRole } from '../lib/role.js';
import type { Config } from '../config.js';

// The response shape is MonitorSnapshot in canopy-shared; the server does not import shared code.
// The deadline covers reading the body too, so a target that streams forever cannot hold a request.
const SCRAPE_DEADLINE_MS = 5_000;
const MAX_METRICS_BYTES = 8 * 1024 * 1024;
// Viewers refreshing within this window share one scrape.
const REUSE_MS = 2_000;
const HISTORY_MS = 15 * 60_000;
// History keeps at most one sample per step, however many viewers poll.
const HISTORY_STEP_MS = 5_000;
const MAX_HISTORY = HISTORY_MS / HISTORY_STEP_MS + 1;
// Rates over a shorter window are mostly noise.
const MIN_WINDOW_MS = 1_000;
// FODC's own default agent limit; pods past it are not tracked, so retained history stays bounded.
const MAX_PODS = 1_000;

// query_latency_seconds observes each client query once, BydbQL under its own service only,
// so it gives both the query rate and its p99. It appears with the first query on a BanyanDB
// that has it; before that, and on older versions, the panel falls back to the counters below.
const QUERY_HISTOGRAM = 'banyandb_liaison_grpc_query_latency_seconds';
// Counter fallback: executions by the data services. BydbQL is left out: a BydbQL
// query runs through one of these services too, so counting both would count it twice.
const QUERY_SERVICES = ['measure', 'stream', 'trace', 'property'];

// The counters behind the rates, summed the same way as the Workload dashboard
// in docs/operation/observability/metrics.md. BanyanDB registers the write, query
// and error counters on first use, so a missing one counts as 0, like the
// dashboard's `or vector(0)`.
interface Counters {
  readonly t: number;
  readonly cpuSeconds?: number;
  readonly written?: number;
  readonly queryStarted?: number;
  readonly queryFinished?: number;
  readonly queryLatencySeconds?: number;
  readonly queryCount?: number;
  readonly queryBuckets: ReadonlyMap<number, number>;
  // A data node's queries always come with a latency histogram, so it never falls back to an average.
  readonly queryHistogramOnly?: boolean;
  readonly errors?: number;
}

type CounterKey = Exclude<keyof Counters, 't' | 'queryBuckets' | 'queryHistogramOnly'>;

function readCounters(samples: readonly Sample[], t: number): Counters {
  const total = (...names: string[]) => names.reduce((sum, name) => sum + (sumOf(samples, name) ?? 0), 0);
  const queries = (name: string) =>
    QUERY_SERVICES.reduce((sum, service) => sum + (sumOf(samples, name, { service, method: 'query' }) ?? 0), 0);
  return {
    t,
    cpuSeconds: sumOf(samples, 'process_cpu_seconds_total'),
    written: total('banyandb_measure_total_written', 'banyandb_stream_tst_total_written', 'banyandb_trace_tst_total_written'),
    queryStarted: queries('banyandb_liaison_grpc_total_started'),
    // Latency is added when a request finishes, so its average divides by finished requests.
    queryFinished: queries('banyandb_liaison_grpc_total_finished'),
    queryLatencySeconds: queries('banyandb_liaison_grpc_total_latency'),
    // Created with the first query, so missing means none yet, or a first scrape has no rate after it.
    queryCount: sumOf(samples, `${QUERY_HISTOGRAM}_count`) ?? 0,
    // The Workload dashboard's p99 leaves out canceled queries, whose latency is not the server's.
    queryBuckets: bucketsOf(samples, QUERY_HISTOGRAM, { status: 'canceled' }),
    errors: total(
      'banyandb_liaison_grpc_total_err',
      'banyandb_liaison_grpc_total_registry_err',
      'banyandb_liaison_grpc_total_stream_msg_received_err',
      'banyandb_queue_pub_total_err',
    ),
  };
}

// What a data node does for the liaisons, from its internal queue: points written and queries run.
function readDataCounters(samples: readonly Sample[], t: number): Counters {
  return {
    t,
    cpuSeconds: sumOf(samples, 'process_cpu_seconds_total'),
    written: sumOf(samples, 'banyandb_queue_sub_total_message_finished', { operation: 'batch-write' }) ?? 0,
    queryCount: sumOf(samples, 'banyandb_queue_sub_total_latency_count', { operation: 'query' }) ?? 0,
    queryBuckets: bucketsOf(samples, 'banyandb_queue_sub_total_latency', {}, { operation: 'query' }),
    queryHistogramOnly: true,
    errors: sumOf(samples, 'banyandb_queue_sub_total_err') ?? 0,
  };
}

const toMs = (seconds: number | undefined) => (seconds === undefined ? undefined : seconds * 1000);

// A missing counter or one that went backwards (process restart) has no rate.
function delta(prev: Counters, cur: Counters, key: CounterKey): number | undefined {
  const a = prev[key];
  const b = cur[key];
  return a === undefined || b === undefined || b < a ? undefined : b - a;
}

function perSecond(prev: Counters | undefined, cur: Counters, key: CounterKey): number | undefined {
  if (!prev) return undefined;
  const d = delta(prev, cur, key);
  return d === undefined ? undefined : d / ((cur.t - prev.t) / 1000);
}

// The p99 from the histogram, else the average from the counters of a BanyanDB without it.
function queryPanel(prev: Counters | undefined, cur: Counters) {
  if (cur.queryBuckets.size > 0 || cur.queryHistogramOnly) {
    // A previous sample without the histogram means every observation in it is new.
    const ms = prev ? toMs(quantileBetween(prev.queryBuckets, cur.queryBuckets, 0.99)) : undefined;
    return { perSecond: perSecond(prev, cur, 'queryCount'), latency: { stat: 'p99' as const, ms } };
  }
  const finished = prev && delta(prev, cur, 'queryFinished');
  const latencySeconds = prev && delta(prev, cur, 'queryLatencySeconds');
  return {
    perSecond: perSecond(prev, cur, 'queryStarted'),
    latency: { stat: 'avg' as const, ms: finished && latencySeconds !== undefined ? toMs(latencySeconds / finished) : undefined },
  };
}

interface NodeIdentity {
  readonly id: string;
  readonly role: 'standalone' | 'liaison' | 'data';
  readonly addr?: string;
  readonly tier?: string;
}

// history is oldest first and ends with cur, the counters read from samples.
function buildNode(samples: readonly Sample[], history: readonly Counters[], identity: NodeIdentity) {
  const cur = history[history.length - 1];
  const prev = history.slice(0, -1).reverse().find(h => cur.t - h.t >= MIN_WINDOW_MS);
  const errors = perSecond(prev, cur, 'errors');
  const paths = new Map<string, { used: number; total: number }>();
  for (const s of samples) {
    if (s.name !== 'banyandb_system_disk' || !s.labels.path) continue;
    const entry = paths.get(s.labels.path) ?? { used: 0, total: 0 };
    if (s.labels.kind === 'used') entry.used = s.value;
    if (s.labels.kind === 'total') entry.total = s.value;
    paths.set(s.labels.path, entry);
  }
  const cpuHistory: { t: number; v: number }[] = [];
  for (let i = 1; i < history.length; i++) {
    const v = perSecond(history[i - 1], history[i], 'cpuSeconds');
    if (v !== undefined) cpuHistory.push({ t: history[i].t, v });
  }
  return {
    ...identity,
    uptimeSeconds: sumOf(samples, 'banyandb_system_up_time'),
    cpuCores: sumOf(samples, 'banyandb_system_cpu_limit_cores'),
    cpuUsedCores: perSecond(prev, cur, 'cpuSeconds'),
    rssBytes: sumOf(samples, 'process_resident_memory_bytes'),
    memoryUsedRatio: sumOf(samples, 'banyandb_system_memory_state', { kind: 'used_percent' }),
    goroutines: sumOf(samples, 'go_goroutines'),
    heapInuseBytes: sumOf(samples, 'go_memstats_heap_inuse_bytes'),
    disk: [...paths].map(([path, d]) => ({ path, usedBytes: d.used, totalBytes: d.total })),
    write: { perSecond: perSecond(prev, cur, 'written') },
    query: queryPanel(prev, cur),
    errorsPerMinute: errors === undefined ? undefined : errors * 60,
    cpuHistory,
  };
}

interface Publish {
  readonly t: number;
  // Per data node address: sends started and their latency histogram.
  readonly targets: ReadonlyMap<string, { readonly started: number; readonly buckets: ReadonlyMap<number, number> }>;
  readonly errors: number;
}

// One liaison's tier-2 publish of writes to each data node.
function readPublish(samples: readonly Sample[], t: number): Publish {
  const match = { operation: 'batch-write', remote_role: 'data' };
  const targets = new Map<string, { started: number; buckets: ReadonlyMap<number, number> }>();
  for (const s of samples) {
    const node = s.labels.remote_node;
    if (s.name !== 'banyandb_queue_pub_total_started' || !node || targets.has(node) || !Object.entries(match).every(([k, v]) => s.labels[k] === v)) continue;
    targets.set(node, {
      started: sumOf(samples, s.name, { ...match, remote_node: node }) ?? 0,
      buckets: bucketsOf(samples, 'banyandb_queue_pub_total_latency', {}, { ...match, remote_node: node }),
    });
    if (targets.size >= MAX_PODS) break;
  }
  return { t, targets, errors: sumOf(samples, 'banyandb_queue_pub_total_err', { remote_role: 'data' }) ?? 0 };
}

interface PublishPair {
  readonly prev?: Publish;
  readonly cur: Publish;
}

function samplePublish(entry: { lastPublish?: Publish }, samples: readonly Sample[], t: number): PublishPair {
  const cur = readPublish(samples, t);
  const last = entry.lastPublish;
  const prev = last && t - last.t >= MIN_WINDOW_MS ? last : undefined;
  if (!last || t - last.t >= HISTORY_STEP_MS) entry.lastPublish = cur;
  return { prev, cur };
}

interface PublishRates {
  readonly errorsPerMinute?: number;
  // Per data node address. The buckets are per second as well, or a liaison with a longer interval
  // would weigh more in the p99.
  readonly targets: ReadonlyMap<string, { readonly perSecond: number; readonly buckets: ReadonlyMap<number, number> }>;
}

// What one liaison did between two of its own samples.
function publishRates(prev: Publish, cur: Publish): PublishRates {
  const seconds = (cur.t - prev.t) / 1000;
  // A counter that went backwards means the liaison has restarted, so it has no rate yet.
  const rate = (before: number, now: number) => (now < before ? undefined : (now - before) / seconds);
  const errors = rate(prev.errors, cur.errors);
  const targets = new Map<string, { perSecond: number; buckets: ReadonlyMap<number, number> }>();
  for (const [node, { started, buckets }] of cur.targets) {
    // The counters appear with the first send, so a previous sample without them means none yet.
    const before = prev.targets.get(node);
    const perSecond = rate(before?.started ?? 0, started);
    if (perSecond === undefined) continue;
    targets.set(node, {
      perSecond,
      buckets: new Map([...buckets].map(([le, count]) => [le, (count - (before?.buckets.get(le) ?? 0)) / seconds])),
    });
  }
  return { errorsPerMinute: errors === undefined ? undefined : errors * 60, targets };
}

// Undefined when no liaison has a rate, which is not the same as a rate of 0.
function addUp(rates: readonly (number | undefined)[]): number | undefined {
  const known = rates.filter(r => r !== undefined);
  return known.length ? known.reduce((sum, r) => sum + r, 0) : undefined;
}

// Adds up what each liaison did since its own previous sample. Adding up their counters first would
// make the sum drop when a liaison misses a scrape, and jump by its lifetime total when it returns.
// A liaison without a previous sample has no rates yet, but its data nodes are still listed.
function buildPublish(liaisons: readonly PublishPair[]) {
  const nodes = new Set(liaisons.flatMap(({ cur }) => [...cur.targets.keys()]));
  const rates = liaisons.flatMap(({ prev, cur }) => (prev ? [publishRates(prev, cur)] : []));
  return {
    targets: [...nodes].map(node => {
      const sends = rates.flatMap(r => r.targets.get(node) ?? []);
      const buckets = new Map<number, number>();
      for (const [le, count] of sends.flatMap(s => [...s.buckets])) buckets.set(le, (buckets.get(le) ?? 0) + count);
      return {
        node,
        perSecond: addUp(sends.map(s => s.perSecond)),
        latency: { stat: 'p99' as const, ms: toMs(quantileBetween(new Map(), buckets, 0.99)) },
      };
    }),
    errorsPerMinute: addUp(rates.map(r => r.errorsPerMinute)),
  };
}

const PART_BYTES = {
  banyandb_measure_total_file_part_bytes: 'measure',
  banyandb_stream_tst_total_file_part_bytes: 'stream',
  banyandb_trace_tst_total_file_part_bytes: 'trace',
} as const;

function groupSizes(samples: readonly Sample[]) {
  const sizes = new Map<string, { name: string; catalog: 'measure' | 'stream' | 'trace'; bytes: number }>();
  for (const s of samples) {
    const catalog = PART_BYTES[s.name as keyof typeof PART_BYTES];
    if (!catalog || !s.labels.group) continue;
    const key = `${catalog}/${s.labels.group}`;
    const entry = sizes.get(key) ?? { name: s.labels.group, catalog, bytes: 0 };
    entry.bytes += s.value;
    sizes.set(key, entry);
  }
  return [...sizes.values()];
}

type Mode = 'standalone' | 'cluster';

interface Failure {
  readonly status: number;
  // mode lets the page say what to check even before its first successful scrape.
  readonly body: { readonly error: string; readonly message: string; readonly path: string; readonly mode: Mode };
}

const upstreamError = (message: string, path: string, mode: Mode): Failure =>
  ({ status: 502, body: { error: 'upstream_error', message, path, mode } });

async function fetchBounded(base: string, path: string, mode: Mode, config: Config): Promise<string | Failure> {
  try {
    await checkEndpointSafe(base, config.blockRfc1918);
  } catch (err) {
    if (err instanceof SsrfError) return { status: 403, body: { error: 'ssrf_denied', message: err.message, path, mode } };
    throw err;
  }
  try {
    const res = await undiciRequest(`${base}${path}`, {
      method: 'GET',
      signal: AbortSignal.timeout(SCRAPE_DEADLINE_MS),
      reset: true,
    });
    if (res.statusCode !== 200) {
      await res.body.dump();
      return upstreamError(`GET ${path} returned ${res.statusCode}`, path, mode);
    }
    const chunks: Buffer[] = [];
    let size = 0;
    for await (const chunk of res.body) {
      const buf = Buffer.from(chunk as Uint8Array);
      size += buf.length;
      if (size > MAX_METRICS_BYTES) {
        res.body.destroy();
        return upstreamError(`GET ${path} returned more than ${MAX_METRICS_BYTES / 1024 / 1024} MiB`, path, mode);
      }
      chunks.push(buf);
    }
    return Buffer.concat(chunks).toString('utf-8');
  } catch (err: unknown) {
    const code = (err as NodeJS.ErrnoException).code ?? (err as Error).name;
    return upstreamError(`GET ${path} failed with ${code}`, path, mode);
  }
}

function appendTo(history: Counters[], cur: Counters): readonly Counters[] {
  while (history.length && cur.t - history[0].t > HISTORY_MS) history.shift();
  const last = history[history.length - 1];
  if (!last || cur.t - last.t >= HISTORY_STEP_MS) history.push(cur);
  if (history.length > MAX_HISTORY) history.shift();
  return history[history.length - 1] === cur ? history : [...history, cur];
}

interface TopologyNode {
  readonly grpc_address?: string;
  readonly roles?: readonly string[];
  readonly labels?: Readonly<Record<string, string>>;
}

// The pod behind a StatefulSet address such as `data-hot-0.data-hot-headless.ns:17912`; an IP or a
// bare host name says nothing about the pod.
function podOfAddress(address?: string): string | undefined {
  const host = address?.replace(/:\d+$/, '');
  if (!host || !host.includes('.') || /^[\d.]+$/.test(host)) return undefined;
  return host.slice(0, host.indexOf('.'));
}

function mergeTopology(prev: TopologyNode | undefined, next: TopologyNode): TopologyNode {
  if (!prev) return next;
  return {
    grpc_address: prev.grpc_address ?? next.grpc_address,
    roles: prev.roles?.length ? prev.roles : next.roles,
    labels: { ...next.labels, ...prev.labels },
  };
}

// Topology names a pod by its pod_name label, or, without one, by the first label of a Kubernetes
// pod address. One pod can appear twice (its node and its FODC agent), each with part of what is
// known about it, so the entries are merged.
function topologyByPod(placed: readonly TopologyNode[]): Map<string, TopologyNode> {
  const where = new Map<string, TopologyNode>();
  for (const n of placed) {
    const pod = n.labels?.pod_name ?? podOfAddress(n.grpc_address);
    if (pod) where.set(pod, mergeTopology(where.get(pod), n));
  }
  return where;
}

const ROLES: Readonly<Record<string, 'liaison' | 'data'>> = { ROLE_LIAISON: 'liaison', ROLE_DATA: 'data' };

export async function registerMonitor(app: FastifyInstance, config: Config): Promise<void> {
  const standaloneHistory: Counters[] = [];
  // Per pod, so a pod that stops reporting can still be shown as not reporting for HISTORY_MS.
  const pods = new Map<string, { role: 'liaison' | 'data'; history: Counters[]; lastPublish?: Publish }>();
  let latest: { readonly at: number; readonly result: Promise<{ failure?: Failure; snapshot?: object }> } | undefined;

  const standalone = async (): Promise<{ failure?: Failure; snapshot?: object }> => {
    const text = await fetchBounded(config.monitorTarget, '/metrics', 'standalone', config);
    if (typeof text !== 'string') return { failure: text };
    const samples = parsePrometheusText(text);
    // Every BanyanDB node registers its uptime, so a 200 without it is not a BanyanDB node.
    if (sumOf(samples, 'banyandb_system_up_time') === undefined) {
      return { failure: upstreamError('GET /metrics returned no BanyanDB metrics', '/metrics', 'standalone') };
    }
    const id = new URL(config.monitorTarget).host;
    const cur = readCounters(samples, Date.now());
    return {
      snapshot: {
        mode: 'standalone' as const,
        source: id,
        scrapedAt: cur.t,
        nodes: [buildNode(samples, appendTo(standaloneHistory, cur), { id, role: 'standalone' })],
        groups: groupSizes(samples),
      },
    };
  };

  const cluster = async (fodc: string): Promise<{ failure?: Failure; snapshot?: object }> => {
    const [metrics, topology] = await Promise.all([
      fetchBounded(fodc, '/metrics', 'cluster', config),
      fetchBounded(fodc, '/cluster/topology', 'cluster', config),
    ]);
    if (typeof metrics !== 'string') return { failure: metrics };
    if (typeof topology !== 'string') return { failure: topology };
    let placed: TopologyNode[];
    try {
      placed = (JSON.parse(topology) as { nodes?: TopologyNode[] }).nodes ?? [];
    } catch {
      return { failure: upstreamError('GET /cluster/topology returned something other than JSON', '/cluster/topology', 'cluster') };
    }
    const t = Date.now();
    const byPod = new Map<string, Sample[]>();
    for (const s of parsePrometheusText(metrics)) {
      const pod = s.labels.pod_name;
      if (!pod || !ROLES[s.labels.node_role]) continue;
      const list = byPod.get(pod);
      if (list) list.push(s);
      else if (byPod.size < MAX_PODS) byPod.set(pod, [s]);
    }
    // FODC drops an agent's metrics as soon as it disconnects, so an empty scrape can still be a
    // cluster with every node down; only no metrics and no topology at all is not a BanyanDB cluster.
    if (byPod.size === 0 && placed.length === 0) {
      return { failure: upstreamError('the FODC proxy reports no BanyanDB nodes', '/metrics', 'cluster') };
    }
    const where = topologyByPod(placed);
    const identity = (pod: string, role: 'liaison' | 'data') =>
      ({ id: pod, role, addr: where.get(pod)?.grpc_address, tier: where.get(pod)?.labels?.type });
    const notReporting = (pod: string, role: 'liaison' | 'data', sinceSeconds?: number) =>
      ({ ...identity(pod, role), down: { sinceSeconds }, disk: [], write: {}, query: {}, cpuHistory: [] });

    const nodes = [];
    const publishes: PublishPair[] = [];
    for (const [pod, samples] of byPod) {
      const role = ROLES[samples[0].labels.node_role];
      const entry = pods.get(pod) ?? { role, history: [] };
      pods.set(pod, entry);
      const counters = role === 'data' ? readDataCounters(samples, t) : readCounters(samples, t);
      nodes.push(buildNode(samples, appendTo(entry.history, counters), identity(pod, role)));
      if (role === 'liaison') publishes.push(samplePublish(entry, samples, t));
    }
    for (const [pod, entry] of pods) {
      if (byPod.has(pod)) continue;
      const lastSeen = entry.history[entry.history.length - 1]?.t ?? t;
      if (t - lastSeen > HISTORY_MS) pods.delete(pod);
      else nodes.push(notReporting(pod, entry.role, (t - lastSeen) / 1000));
    }
    // A node topology knows but that never reported since Canopy started.
    for (const [pod, node] of where) {
      const role = node.roles?.includes('ROLE_LIAISON') ? 'liaison' : 'data';
      if (!pods.has(pod)) nodes.push(notReporting(pod, role));
    }

    return {
      snapshot: {
        mode: 'cluster' as const,
        source: new URL(fodc).host,
        scrapedAt: t,
        nodes: nodes.sort((a, b) => a.role.localeCompare(b.role) || a.id.localeCompare(b.id)),
        groups: groupSizes([...byPod.values()].filter(list => list[0].labels.node_role === 'ROLE_DATA').flat()),
        publish: buildPublish(publishes),
      },
    };
  };

  app.get('/monitor/snapshot', { preHandler: [app.canopyAuth.requireAuth, requireMonitorRole(config.monitorRoles)] }, async (_request, reply) => {
    // Concurrent and back-to-back viewers share the scrape that is running or just finished.
    if (!latest || Date.now() - latest.at > REUSE_MS) {
      latest = { at: Date.now(), result: config.fodcTarget ? cluster(config.fodcTarget) : standalone() };
    }
    const { failure, snapshot } = await latest.result;
    return failure ? reply.status(failure.status).send(failure.body) : snapshot;
  });
}
