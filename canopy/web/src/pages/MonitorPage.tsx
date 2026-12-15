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

import React, { useCallback, useEffect, useRef, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import type { Group, MonitorNode, MonitorSnapshot } from 'canopy-shared';

import { apiDataSource } from '../data/api.js';
import { fetchMonitorSnapshot, MonitorError } from '../data/monitor.js';
import { useFocusTrap } from '../components/modal-utils.js';
import { formatInterval } from './meta-utils.js';

// Warn and danger thresholds from the Monitor design; disk danger matches STATUS_DISK_FULL at 95%.
const CPU = [70, 90] as const;
const MEMORY = [75, 90] as const;
const DISK = [85, 95] as const;
const SLOW_MS = 150;

const REFRESH = [
  { label: '10s', ms: 10_000 },
  { label: '30s', ms: 30_000 },
  { label: '1m', ms: 60_000 },
  { label: 'Off', ms: 0 },
] as const;

type Level = 'ok' | 'warn' | 'danger';
type Status = Level | 'unknown' | 'stale' | 'down';

const level = (pct: number | undefined, [warn, danger]: readonly [number, number]): Level =>
  pct === undefined ? 'ok' : pct >= danger ? 'danger' : pct >= warn ? 'warn' : 'ok';

const pct = (ratio: number | undefined) => (ratio === undefined ? undefined : Math.round(ratio * 100));

export function formatBytes(bytes: number | undefined): string {
  if (bytes === undefined) return '—';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  let v = bytes;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return `${v >= 100 || i === 0 ? Math.round(v) : v.toFixed(1)} ${units[i]}`;
}

export function formatRate(perSecond: number | undefined): string {
  if (perSecond === undefined) return '—';
  return perSecond >= 1000 ? `${(perSecond / 1000).toFixed(1)}k/s` : `${perSecond >= 10 ? Math.round(perSecond) : perSecond.toFixed(1)}/s`;
}

export function formatUptime(seconds: number | undefined): string {
  if (seconds === undefined) return '—';
  const d = Math.floor(seconds / 86400);
  const h = Math.floor((seconds % 86400) / 3600);
  const m = Math.floor((seconds % 3600) / 60);
  return d ? `${d}d ${h}h` : h ? `${h}h ${m}m` : `${m}m`;
}

// How long ago, for spans that can be seconds: uptime rounds those down to 0m.
export const formatSince = (seconds: number) => (seconds < 60 ? `${Math.round(seconds)}s` : formatUptime(seconds));

const formatMs = (ms: number | undefined) => (ms === undefined ? '—' : `${ms >= 10 ? Math.round(ms) : ms.toFixed(1)}ms`);

// Paths can share a filesystem and nothing in the metrics says which do, so sums over paths
// may count one disk more than once. Pressure comes from the fullest path, which is exact.
function diskUsage(node: MonitorNode) {
  const used = node.disk.reduce((a, d) => a + d.usedBytes, 0);
  const total = node.disk.reduce((a, d) => a + d.totalBytes, 0);
  const fullest = node.disk.length
    ? Math.max(...node.disk.map((d) => (d.totalBytes ? Math.round((d.usedBytes / d.totalBytes) * 100) : 0)))
    : undefined;
  return { used, total, fullest };
}

// The summed use and the fullest path over several nodes.
function diskOf(nodes: readonly MonitorNode[]) {
  const usage = nodes.map(diskUsage);
  return {
    used: usage.reduce((a, d) => a + d.used, 0),
    total: usage.reduce((a, d) => a + d.total, 0),
    fullest: usage.some((d) => d.fullest !== undefined) ? Math.max(...usage.map((d) => d.fullest ?? 0)) : undefined,
  };
}

const STATUS_LABELS: Record<Status, string> = {
  ok: 'Healthy', warn: 'Degraded', danger: 'Critical', unknown: 'Unknown', stale: 'Stale', down: 'Not reporting',
};

export function nodeHealth(node: MonitorNode) {
  const cpu = node.cpuCores && node.cpuUsedCores !== undefined ? Math.round((node.cpuUsedCores / node.cpuCores) * 100) : undefined;
  const memory = pct(node.memoryUsedRatio);
  const disk = diskUsage(node).fullest;
  const levels = [level(cpu, CPU), level(memory, MEMORY), level(disk, DISK), node.errorsPerMinute ? 'warn' : 'ok'];
  // Without CPU, memory and disk readings there is nothing to call healthy yet.
  const status: Status = cpu === undefined || memory === undefined || disk === undefined
    ? 'unknown'
    : levels.includes('danger') ? 'danger' : levels.includes('warn') ? 'warn' : 'ok';
  return { cpu, memory, disk, status };
}

const dotLevel = (status: Status) => (status === 'unknown' || status === 'stale' ? 'faint' : status === 'down' ? 'danger' : status);

const roleLabel = (node: MonitorNode) => (node.tier ? `${node.role} · ${node.tier}` : node.role);

function Bar({ label, value, title }: { label: string; value: number | undefined; title?: string }) {
  return (
    <>
      <span className="mon-bar-k" title={title}>{label}</span>
      <span className="mon-bar" aria-hidden="true">
        <span className="mon-bar-fill" data-level={level(value, label === 'cpu' ? CPU : label === 'disk' ? DISK : MEMORY)} style={{ width: `${Math.min(value ?? 0, 100)}%` }} />
      </span>
      <span className="mon-bar-v">{value === undefined ? '—' : `${value}%`}</span>
    </>
  );
}

// p99 when BanyanDB has its query latency histogram, otherwise the average; named either way.
function QueryLatency({ latency }: { latency: MonitorNode['query']['latency'] }) {
  const stat = latency?.stat ?? 'avg';
  const ms = latency?.ms;
  return <span data-level={(ms ?? 0) >= SLOW_MS ? 'warn' : undefined}>{stat} {ms === undefined ? 'n/a' : formatMs(ms)}</span>;
}

function Sparkline({ points, max }: { points: MonitorNode['cpuHistory']; max: number }) {
  if (points.length < 2) return <p className="mon-faint">Collecting samples…</p>;
  const w = 300;
  const h = 56;
  const t0 = points[0].t;
  const span = points[points.length - 1].t - t0 || 1;
  const xy = points.map((p) => `${(((p.t - t0) / span) * w).toFixed(1)} ${(h - 2 - (Math.min(p.v, max) / max) * (h - 4)).toFixed(1)}`);
  const line = `M${xy.join(' L')}`;
  return (
    <svg className="mon-spark" viewBox={`0 0 ${w} ${h}`} preserveAspectRatio="none" role="img" aria-label="CPU cores used, last 15 minutes">
      <path d={`${line} L${w} ${h} L0 ${h} Z`} className="mon-spark-area" />
      <path d={line} className="mon-spark-line" />
    </svg>
  );
}

// Data from the last successful scrape, kept on screen after a failed refresh.
interface Observed {
  readonly status: Status;
  readonly label: string;
}

function observed(node: MonitorNode, staleSince: number | undefined): Observed {
  if (staleSince !== undefined) return { status: 'stale', label: `Stale · as of ${new Date(staleSince).toLocaleTimeString()}` };
  if (node.down) {
    const since = node.down.sinceSeconds;
    return { status: 'down', label: since === undefined ? 'Not reporting since Canopy started' : `Not reporting for ${formatSince(since)}` };
  }
  const { status } = nodeHealth(node);
  return { status, label: STATUS_LABELS[status] };
}

function NodeDrawer({ node, seen, onClose }: { node: MonitorNode; seen: Observed; onClose: () => void }) {
  const health = nodeHealth(node);
  const disk = diskUsage(node);
  const trapRef = useFocusTrap(true, onClose);
  return (
    <aside ref={trapRef} className="mon-drawer" role="dialog" aria-modal="true" aria-label={`Node ${node.id}`}>
      <div className="mon-drawer-head">
        <div>
          <div className="mon-drawer-title"><span className="mon-dot" data-level={dotLevel(seen.status)} />{node.id}</div>
          <div className="mon-faint">{roleLabel(node)} · {seen.label}{node.addr ? ` · ${node.addr}` : ''}</div>
        </div>
        <button className="btn btn-ghost" onClick={onClose} aria-label="Close node details">✕</button>
      </div>
      <dl className="mon-stats">
        <div><dt>Uptime</dt><dd>{formatUptime(node.uptimeSeconds)}</dd></div>
        <div><dt>CPU</dt><dd>{node.cpuUsedCores === undefined ? '—' : node.cpuUsedCores.toFixed(1)} / {node.cpuCores ?? '—'} cores</dd></div>
        <div><dt>Memory</dt><dd>{formatBytes(node.rssBytes)} RSS · {health.memory ?? '—'}%</dd></div>
        <div><dt>Fullest path</dt><dd>{disk.fullest ?? '—'}%</dd></div>
        <div><dt>Goroutines</dt><dd>{node.goroutines?.toLocaleString('en-US') ?? '—'}</dd></div>
        <div><dt>Heap in use</dt><dd>{formatBytes(node.heapInuseBytes)}</dd></div>
      </dl>
      <h3 className="mon-h3">CPU cores · last 15m</h3>
      <Sparkline points={node.cpuHistory} max={node.cpuCores ?? 1} />
      <h3 className="mon-h3">Disk by path</h3>
      {node.disk.map((d) => {
        const p = d.totalBytes ? Math.round((d.usedBytes / d.totalBytes) * 100) : undefined;
        return (
          <div key={d.path} className="mon-path">
            <span className="mon-path-name" title={d.path}>{shortPath(d.path)}</span>
            <span className="mon-bar" aria-hidden="true"><span className="mon-bar-fill" data-level={level(p, DISK)} style={{ width: `${p ?? 0}%` }} /></span>
            <span className="mon-path-v">{formatBytes(d.usedBytes)} / {formatBytes(d.totalBytes)}</span>
          </div>
        );
      })}
      <p className="mon-faint">Each path reports the filesystem it is on, so paths on one disk show the same usage.</p>
    </aside>
  );
}

// Data moves to the next tier as its stage TTL passes. This only knows node state, not the
// lifecycle's own progress, so it names the down nodes there rather than calling the move blocked.
function Lifecycle({ next, stale }: { next: { label: string; nodes: readonly MonitorNode[] }; stale: boolean }) {
  const down = stale ? 0 : next.nodes.filter((n) => n.down).length;
  return (
    <div className="mon-lifecycle" data-level={down ? 'danger' : undefined}>
      <span>lifecycle</span>
      <span className="mon-lifecycle-line" aria-hidden="true" />
      {down > 0 && <span>{down} {next.label} {down === 1 ? 'node' : 'nodes'} down</span>}
    </div>
  );
}

// The tier columns of a staged cluster in lifecycle order, with the lifecycle between them.
function StagedTiers({ tiers, stale, card }: { tiers: ReturnType<typeof dataTiers>; stale: boolean; card: (node: MonitorNode) => React.ReactNode }) {
  return (
    <div className="mon-stages">
      {tiers.map((t, i) => (
        <React.Fragment key={t.labeled ? t.label : ''}>
          <div className="mon-tier">
            <div className="mon-tier-head" data-tier={t.label}>{t.label} <span className="mon-faint">· {t.nodes.length}</span></div>
            {t.nodes.map(card)}
          </div>
          {i < tiers.length - 1 && <Lifecycle next={tiers[i + 1]} stale={stale} />}
        </React.Fragment>
      ))}
    </div>
  );
}

const formatErrors = (perMinute: number | undefined) =>
  (perMinute === undefined ? '—' : `${perMinute.toFixed(perMinute >= 10 || perMinute === 0 ? 0 : 1)}/min`);

function NodeCard({ node, name, seen, stale, onOpen }: { node: MonitorNode; name: string; seen: Observed; stale: boolean; onOpen: (from: HTMLElement) => void }) {
  const health = nodeHealth(node);
  const dot = dotLevel(seen.status);
  return (
    <button className="mon-node" data-level={dot} data-stale={stale ? '' : undefined} data-down={node.down ? '' : undefined} onClick={(e) => onOpen(e.currentTarget)}>
      <span className="mon-node-id">
        <span className="mon-dot" data-level={dot} /><span className="mon-node-name" title={node.id}>{name}</span><span className="mon-role">{roleLabel(node)}</span>
        <span className="mon-faint">{seen.label}</span>
      </span>
      {!node.down && (
        <>
          <span className="mon-bars">
            <Bar label="cpu" value={health.cpu} />
            <Bar label="memory" value={health.memory} />
            <Bar label="disk" value={health.disk} title="Fullest path" />
          </span>
          <span className="mon-work">
            <span className="mon-k">write</span><span>{formatRate(node.write.perSecond)}</span>
            <span className="mon-k" title={node.role === 'data' ? 'Queries the liaisons ran on this node' : 'Queries this node served for clients'}>query</span>
            <span>{formatRate(node.query.perSecond)} · <QueryLatency latency={node.query.latency} /></span>
            <span className="mon-k">error</span><span data-level={node.errorsPerMinute ? 'danger' : undefined}>{formatErrors(node.errorsPerMinute)}</span>
          </span>
        </>
      )}
    </button>
  );
}

// Data paths share long prefixes, so keep the end, which is where they differ.
export function shortPath(path: string): string {
  const parts = path.split('/').filter(Boolean);
  return parts.length > 2 ? `…/${parts.slice(-2).join('/')}` : path;
}

const TIER_ORDER = ['hot', 'warm', 'cold'];

// Data nodes by their type label, in lifecycle order: hot, warm, cold, other labels, then the nodes
// without one in a tier of their own, which a real `data` label is never mistaken for.
export function dataTiers(nodes: readonly MonitorNode[]) {
  const tiers = new Map<string | undefined, MonitorNode[]>();
  for (const n of nodes) {
    if (n.role !== 'data') continue;
    tiers.set(n.tier, [...(tiers.get(n.tier) ?? []), n]);
  }
  const rank = (tier: string | undefined) => {
    if (tier === undefined) return TIER_ORDER.length + 1;
    return TIER_ORDER.includes(tier) ? TIER_ORDER.indexOf(tier) : TIER_ORDER.length;
  };
  return [...tiers]
    .sort(([a], [b]) => rank(a) - rank(b) || (a ?? '').localeCompare(b ?? ''))
    .map(([tier, members]) => ({ label: tier ?? 'data', labeled: tier !== undefined, nodes: members }));
}

// A bar per tier of a staged cluster, from the nodes that report, or one bar for the fullest path.
function storageRowsOf(tiers: ReturnType<typeof dataTiers> | undefined, disk: ReturnType<typeof diskOf>) {
  if (!tiers) return [{ key: 'fullest path', label: 'fullest path', ...disk }];
  return tiers.map((t) => ({ key: t.labeled ? t.label : '', label: t.label, ...diskOf(t.nodes.filter((n) => !n.down)) }));
}

// Each node id without the prefix they all share (a release name, say), cut at a dash. The full id
// stays in the drawer and the tooltip; one node keeps its whole id.
export function shortNames(ids: readonly string[]): Map<string, string> {
  let prefix = ids.length > 1 ? ids[0] : '';
  for (const id of ids) while (!id.startsWith(prefix)) prefix = prefix.slice(0, -1);
  prefix = prefix.slice(0, prefix.lastIndexOf('-') + 1);
  return new Map(ids.map((id) => [id, id.slice(prefix.length) || id]));
}

// The group's own TTL is its hot stage, then each stage the data moves to.
export function formatStages(opts: Group['resourceOpts']): string {
  if (!opts.stages?.length) return '—';
  const hot = formatInterval(opts.ttl);
  return [hot && `hot ${hot}`, ...opts.stages.map((s) => `${s.name} ${formatInterval(s.ttl)}`)].filter(Boolean).join(' · ');
}

function groupRows(snapshot: MonitorSnapshot, groups: readonly Group[]) {
  // Sizes come from data nodes only in a cluster; a group with replicas is counted once per copy.
  const sizes = new Map(snapshot.groups.map((g) => [g.name, g.bytes]));
  return groups
    .filter((g) => g.catalog !== 'CATALOG_PROPERTY')
    .map((g) => ({
      name: g.name,
      catalog: g.catalog.replace('CATALOG_', '').toLowerCase(),
      shards: g.resourceOpts.shardNum,
      replicas: g.resourceOpts.replicas ?? 0,
      stages: formatStages(g.resourceOpts),
      size: sizes.get(g.name),
    }));
}

const BADGE: Record<Status, string> = {
  ok: 'healthy', warn: 'degraded', danger: 'critical', unknown: 'unknown', stale: 'unknown', down: 'degraded',
};
const BADGE_ORDER: readonly Status[] = ['stale', 'danger', 'down', 'warn', 'unknown', 'ok'];

// The design's error banner names what to check for each source.
const SOURCES = {
  standalone: { kind: 'the node\'s metrics endpoint', env: 'MONITOR_TARGET and the BanyanDB process', title: 'Node monitor', crumb: 'Standalone' },
  cluster: { kind: 'the FODC proxy', env: 'CANOPY_FODC_TARGET and the proxy', title: 'Cluster monitor', crumb: 'Cluster' },
} as const;

export function MonitorPage() {
  const [refresh, setRefresh] = useState<(typeof REFRESH)[number]>(REFRESH[0]);
  const [selected, setSelected] = useState<string | null>(null);
  const [now, setNow] = useState(() => Date.now());
  const opener = useRef<HTMLElement | null>(null);
  const snapshot = useQuery<MonitorSnapshot, MonitorError>({
    queryKey: ['monitor-snapshot'],
    queryFn: fetchMonitorSnapshot,
    refetchInterval: (query) => (query.state.error?.status === 403 || !refresh.ms ? false : refresh.ms),
    retry: false,
  });
  const groups = useQuery({ queryKey: ['groups'], queryFn: () => apiDataSource.listGroups(), enabled: snapshot.isSuccess || !!snapshot.data });
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 1000);
    return () => window.clearInterval(timer);
  }, []);
  // Stable, so the page's one-second clock does not re-run the drawer's focus handling.
  const closeDrawer = useCallback(() => {
    setSelected(null);
    opener.current?.focus();
  }, []);
  const openDrawer = (id: string, from: HTMLElement) => {
    opener.current = from;
    setSelected(id);
  };

  const error = snapshot.error;
  const data = snapshot.data;
  const blocked = error?.status === 403;
  const unreachable = !!error && !blocked;
  const staleSince = unreachable && data ? snapshot.dataUpdatedAt : undefined;
  const source = SOURCES[data?.mode ?? error?.mode ?? 'standalone'];
  const nodes = data?.nodes ?? [];
  const seenById = new Map(nodes.map((n) => [n.id, observed(n, staleSince)]));
  const worst = BADGE_ORDER.find((status) => [...seenById.values()].some((seen) => seen.status === status));
  const badge = unreachable ? 'unknown' : worst ? BADGE[worst] : undefined;
  const up = nodes.filter((n) => !n.down);
  const storageNodes = data?.mode === 'cluster' ? up.filter((n) => n.role === 'data') : up;
  const disk = diskOf(storageNodes);
  const tiers = dataTiers(nodes);
  const staged = tiers.some((t) => t.labeled);
  const storageRows = storageRowsOf(staged ? tiers : undefined, disk);
  const paths = storageNodes.reduce((a, n) => a + n.disk.length, 0);
  const missingStorage = nodes.filter((n) => n.down && n.role !== 'liaison').length;
  const sum = (pick: (n: MonitorNode) => number | undefined) => up.reduce((a, n) => a + (pick(n) ?? 0), 0);
  const names = shortNames(nodes.map((n) => n.id));
  const byAddr = new Map(nodes.filter((n) => n.addr).map((n) => [n.addr, n.id]));
  const selectedNode = nodes.find((n) => n.id === selected);
  const ago = data ? Math.max(0, Math.round((now - snapshot.dataUpdatedAt) / 1000)) : undefined;
  const card = (n: MonitorNode) => (
    <NodeCard key={n.id} node={n} name={names.get(n.id)!} seen={seenById.get(n.id)!} stale={staleSince !== undefined} onOpen={(from) => openDrawer(n.id, from)} />
  );

  return (
    <div className="page-body mon-page">
      <header className="page-head">
        <div className="crumbs">
          <span className="crumb">Monitor</span>
          <span className="crumb-sep">/</span>
          <span className="crumb is-last">{source.crumb}</span>
        </div>
        <div className="page-title-row">
          <h1 className="page-title">
            {source.title}
            {badge && <span className="mon-badge" data-level={badge === 'healthy' ? 'ok' : badge === 'degraded' ? 'warn' : badge === 'critical' ? 'danger' : 'faint'}>{badge}</span>}
          </h1>
          {!blocked && (
            <div className="mon-refresh">
              {ago !== undefined && <span className="mon-faint">updated {ago}s ago</span>}
              <div className="mon-seg" role="group" aria-label="Auto refresh">
                {REFRESH.map((r) => (
                  <button key={r.label} className={r === refresh ? 'is-active' : ''} aria-pressed={r === refresh} onClick={() => setRefresh(r)}>{r.label}</button>
                ))}
              </div>
              <button className="btn btn-ghost" onClick={() => void snapshot.refetch()} disabled={snapshot.isFetching}>Refresh</button>
            </div>
          )}
        </div>
        <p className="page-meta">Node health and storage, scraped from {source.kind}{data && <> <span className="mon-mono">{data.source}</span></>}</p>
      </header>

      {snapshot.isPending && <p className="mon-faint" role="status">Loading metrics…</p>}

      {blocked && (
        <div className="mon-notice" role="alert">
          <div className="mon-notice-title">Monitor is limited to administrators</div>
          <p>Your account is read-only. An operator can open this page to read-only users by setting <span className="mon-mono">CANOPY_MONITOR_ROLES=admin,readonly</span> on the Canopy server.</p>
        </div>
      )}

      {unreachable && (
        <div className="mon-notice" data-level="danger" role="alert">
          <div>
            <div className="mon-notice-title">Cannot reach {source.kind}</div>
            <p>{error.message}. Schema and query pages are unaffected. Check <span className="mon-mono">{source.env}</span>.{refresh.ms ? ` Retrying every ${refresh.label}.` : ''}</p>
            {data && <p className="mon-faint">The values below are from the last successful scrape at {new Date(snapshot.dataUpdatedAt).toLocaleTimeString()}.</p>}
          </div>
          <button className="btn" onClick={() => void snapshot.refetch()}>Retry now</button>
        </div>
      )}

      {data && nodes.length > 0 && !blocked && (
        <>
          <div className="mon-fleet" data-stale={staleSince !== undefined ? '' : undefined}>
            <div><span className="mon-k">Reporting</span><span className="mon-v">{unreachable ? 0 : up.length} / {nodes.length}</span></div>
            {data.mode === 'standalone' ? (
              <div><span className="mon-k">Mode</span><span className="mon-v">standalone</span></div>
            ) : (
              <>
                <div><span className="mon-k">Liaison</span><span className="mon-v">{nodes.filter((n) => n.role === 'liaison').length}</span></div>
                <div>
                  <span className="mon-k">Data</span>
                  <span className="mon-v">{nodes.filter((n) => n.role === 'data').length}{staged && <small> {tiers.map((t) => `${t.nodes.length} ${t.label}`).join(' · ')}</small>}</span>
                </div>
              </>
            )}
            <div><span className="mon-k">CPU</span><span className="mon-v">{up.some((n) => n.cpuUsedCores !== undefined) ? sum((n) => n.cpuUsedCores).toFixed(1) : '—'}<small> / {sum((n) => n.cpuCores) || '—'} cores</small></span></div>
            <div><span className="mon-k">Memory (RSS)</span><span className="mon-v">{formatBytes(sum((n) => n.rssBytes))}</span></div>
            <div>
              <span className="mon-k" title="Paths on one filesystem are each counted, so this can overlap">Disk, sum of paths</span>
              <span className="mon-v">{formatBytes(disk.used)}<small> / {formatBytes(disk.total)}</small></span>
            </div>
          </div>

          <section className="mon-section">
            <div className="mon-section-head">
              <span className="mon-section-title">Topology <span className="mon-faint">· {data.mode === 'standalone' ? 'standalone' : staged ? 'liaison + staged data' : 'liaison + data'}</span></span>
              <span className="mon-faint">click a node for details</span>
            </div>
            {data.mode === 'standalone' ? (
              <>
                {card(nodes[0])}
                <p className="mon-faint">
                  Liaison and data roles run in one process. There is no tier-2 publish and no shard distribution to watch; storage and workload come from this node&apos;s own <span className="mon-mono">/metrics</span>. Uptime {formatUptime(nodes[0].uptimeSeconds)}.
                </p>
              </>
            ) : (
              <div className="mon-cluster" data-staged={staged ? '' : undefined}>
                <div className="mon-tier">
                  <div className="mon-tier-head">Liaison <span className="mon-faint">· {nodes.filter((n) => n.role === 'liaison').length}</span></div>
                  {nodes.filter((n) => n.role === 'liaison').map(card)}
                </div>
                {data.publish && (
                  // The publish panel sits between the tiers, where the liaisons send to the data nodes.
                  <div className="mon-publish-lane">
                    <div className="mon-publish" role="group" aria-label="Tier-2 publish" data-stale={staleSince !== undefined ? '' : undefined}>
                      <div className="mon-k" title="Writes the liaisons publish to each data node">tier-2 publish</div>
                      {data.publish.targets.map((p) => (
                        <div key={p.node} className="mon-publish-row">
                          <span className="mon-mono" title={p.node}>{names.get(byAddr.get(p.node) ?? '') ?? p.node}</span>
                          <span>{formatRate(p.perSecond)}</span>
                          <QueryLatency latency={p.latency} />
                        </div>
                      ))}
                      <div className="mon-publish-row"><span className="mon-k">error</span><span data-level={data.publish.errorsPerMinute ? 'danger' : undefined}>{formatErrors(data.publish.errorsPerMinute)}</span><span /></div>
                    </div>
                    <span className="mon-publish-arrow" aria-hidden="true" />
                  </div>
                )}
                {staged ? (
                  <StagedTiers tiers={tiers} stale={staleSince !== undefined} card={card} />
                ) : (
                  <div className="mon-tier">
                    <div className="mon-tier-head">Data <span className="mon-faint">· {nodes.filter((n) => n.role === 'data').length}</span></div>
                    <div className="mon-grid">{nodes.filter((n) => n.role === 'data').map(card)}</div>
                  </div>
                )}
              </div>
            )}
          </section>

          <section className="mon-section">
            <div className="mon-section-head">
              <span className="mon-section-title">Storage <span className="mon-faint">· {data.mode === 'standalone' ? 'single node' : staged ? 'by tier' : 'data nodes'}</span></span>
              <span className="mon-faint">writes are rejected with STATUS_DISK_FULL at 95%</span>
            </div>
            <div className="mon-storage">
              {storageRows.map((r) => (
                <React.Fragment key={r.key}>
                  <span data-tier={staged ? r.label : undefined} title={staged ? `Fullest path on the ${r.label} nodes, ${formatBytes(r.used)} of ${formatBytes(r.total)}` : undefined}>{r.label}</span>
                  <span className="mon-bar" aria-hidden="true"><span className="mon-bar-fill" data-level={level(r.fullest, DISK)} style={{ width: `${r.fullest ?? 0}%` }} /></span>
                  <span>{r.fullest === undefined ? '—' : `${r.fullest}%`}</span>
                </React.Fragment>
              ))}
            </div>
            <p className="mon-faint">
              {data.mode === 'cluster' && `${storageNodes.length} data ${storageNodes.length === 1 ? 'node' : 'nodes'}, `}
              {paths} {paths === 1 ? 'path' : 'paths'}, {formatBytes(disk.used)} of {formatBytes(disk.total)} summed; paths on one filesystem are each counted.
            </p>
            {missingStorage > 0 && (
              <p className="mon-faint" data-level="danger">
                {missingStorage === 1 ? '1 data node is not reporting, so its' : `${missingStorage} data nodes are not reporting, so their`} capacity and group data are missing from these numbers.
              </p>
            )}
            {groups.error && (
              <p className="mon-notice" data-level="warn" role="status">Group details are unavailable: {groups.error.message}. Node metrics above are unaffected.</p>
            )}
            {groups.data && (
              <table className="mon-table">
                <thead>
                  <tr>
                    <th>Group</th><th>Catalog</th><th>Shards</th>
                    {data.mode === 'cluster' && <th>Replicas</th>}
                    {staged && <th>Stages</th>}
                    <th className="num">{data.mode === 'cluster' ? 'Size, all copies' : 'Size'}</th>
                  </tr>
                </thead>
                <tbody>
                  {groupRows(data, groups.data.groups).map((g) => (
                    <tr key={g.name}>
                      <td>{g.name}</td><td>{g.catalog}</td><td>{g.shards}</td>
                      {data.mode === 'cluster' && <td>{g.replicas}</td>}
                      {staged && <td className="mon-mono">{g.stages}</td>}
                      <td className="num">{formatBytes(g.size)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </section>
        </>
      )}

      {selectedNode && <NodeDrawer node={selectedNode} seen={seenById.get(selectedNode.id)!} onClose={closeDrawer} />}
    </div>
  );
}
