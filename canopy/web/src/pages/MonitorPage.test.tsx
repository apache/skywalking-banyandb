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

import React from 'react';
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { Group, MonitorSnapshot } from 'canopy-shared';
import { apiDataSource } from '../data/api.js';
import { MonitorPage, dataTiers, formatBytes, formatStages, formatRate, formatSince, formatUptime, nodeHealth, shortNames, shortPath } from './MonitorPage.js';

vi.mock('../data/api.js', () => ({ apiDataSource: { listGroups: vi.fn() } }));

const GiB = 1024 ** 3;
const snapshot: MonitorSnapshot = {
  mode: 'standalone',
  source: 'banyandb-0:2121',
  scrapedAt: 0,
  nodes: [{
    id: 'banyandb-0:2121',
    role: 'standalone',
    uptimeSeconds: 2 * 86400 + 3 * 3600,
    cpuCores: 16,
    cpuUsedCores: 4,
    rssBytes: 8 * GiB,
    memoryUsedRatio: 0.52,
    goroutines: 2610,
    disk: [{ path: '/data/measure', usedBytes: 90 * GiB, totalBytes: 100 * GiB }],
    write: { perSecond: 48200 },
    query: { perSecond: 312, latency: { stat: 'p99', ms: 41 } },
    errorsPerMinute: 0,
    cpuHistory: [{ t: 1, v: 3 }, { t: 2, v: 4 }],
  }],
  groups: [{ name: 'sw_metric', catalog: 'measure', bytes: 2 * GiB }],
};
const groups: Group[] = [
  { name: 'sw_metric', catalog: 'CATALOG_MEASURE', resourceOpts: { shardNum: 2 } },
  { name: 'sw_props', catalog: 'CATALOG_PROPERTY', resourceOpts: { shardNum: 1 } },
];

function respond(status: number, body: unknown) {
  vi.spyOn(globalThis, 'fetch').mockResolvedValue(new Response(JSON.stringify(body), { status }));
}

function mount() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<QueryClientProvider client={client}><MonitorPage /></QueryClientProvider>);
}

// Braced: a function returned from beforeEach would run as a teardown.
beforeEach(() => {
  vi.mocked(apiDataSource.listGroups).mockResolvedValue({ groups });
});
afterEach(() => vi.restoreAllMocks());

it('shows the standalone node, its storage and group sizes', async () => {
  respond(200, snapshot);
  mount();
  const node = await screen.findByRole('button', { name: /banyandb-0:2121/ });
  expect(node).toHaveTextContent('25%'); // 4 of 16 cores
  expect(node).toHaveTextContent('90%');
  expect(node).toHaveTextContent('48.2k/s');
  expect(node).toHaveTextContent('p99 41ms');
  // The fullest path at 90% is past the 85% warning, so the node and the page read as degraded.
  expect(screen.getByRole('heading', { name: /Node monitor/ })).toHaveTextContent('degraded');
  const row = (await screen.findByRole('cell', { name: 'sw_metric' })).closest('tr')!;
  expect(row).toHaveTextContent('measure22.0 GiB');
  expect(screen.queryByRole('cell', { name: 'sw_props' })).not.toBeInTheDocument();
});

it('names the latency it shows: the average on a BanyanDB without the histogram', async () => {
  respond(200, { ...snapshot, nodes: [{ ...snapshot.nodes[0], query: { perSecond: 0, latency: { stat: 'avg' } } }] });
  mount();
  expect(await screen.findByRole('button', { name: /banyandb-0:2121/ })).toHaveTextContent('0.0/s · avg n/a');
});

it('tells a read-only user how to open the page instead of polling', async () => {
  respond(403, { error: 'forbidden', message: 'Monitor is limited to administrators.' });
  mount();
  expect(await screen.findByRole('alert')).toHaveTextContent('CANOPY_MONITOR_ROLES=admin,readonly');
  expect(screen.queryByRole('group', { name: 'Auto refresh' })).not.toBeInTheDocument();
});

it('names the failing scrape when the metrics endpoint is down', async () => {
  respond(502, { error: 'upstream_error', message: 'GET /metrics failed with ECONNREFUSED', path: '/metrics' });
  mount();
  const alert = await screen.findByRole('alert');
  expect(alert).toHaveTextContent('Cannot reach the node');
  expect(alert).toHaveTextContent('GET /metrics failed with ECONNREFUSED');
  expect(within(alert).getByRole('button', { name: 'Retry now' })).toBeInTheDocument();
});

it('judges health from the fullest path, CPU and missing readings, not just averages', () => {
  const base = snapshot.nodes[0];
  const paths = [{ path: '/a', usedBytes: 99, totalBytes: 100 }, { path: '/b', usedBytes: 0, totalBytes: 10_000 }];
  expect(nodeHealth({ ...base, cpuUsedCores: undefined, memoryUsedRatio: undefined, disk: [] }).status).toBe('unknown');
  expect(nodeHealth({ ...base, cpuUsedCores: 15, disk: [{ path: '/a', usedBytes: 1, totalBytes: 10 }] }).status).toBe('danger');
  expect(nodeHealth({ ...base, disk: paths })).toMatchObject({ disk: 99, status: 'danger' });
  expect(nodeHealth({ ...base, errorsPerMinute: 2, disk: [{ path: '/a', usedBytes: 1, totalBytes: 10 }] }).status).toBe('warn');
  expect(nodeHealth({ ...base, disk: [{ path: '/a', usedBytes: 1, totalBytes: 10 }] }).status).toBe('ok');
});

it('marks retained values stale after a failed refresh, on the card and in the drawer', async () => {
  vi.spyOn(globalThis, 'fetch')
    .mockResolvedValueOnce(new Response(JSON.stringify(snapshot), { status: 200 }))
    .mockResolvedValue(new Response(JSON.stringify({ error: 'upstream_error', message: 'GET /metrics failed with ECONNREFUSED', path: '/metrics' }), { status: 502 }));
  mount();
  const card = await screen.findByRole('button', { name: /banyandb-0:2121/ });
  expect(card).toHaveTextContent('Degraded');
  fireEvent.click(screen.getByRole('button', { name: 'Refresh' }));
  await waitFor(() => expect(card).toHaveTextContent(/Stale · as of/));
  expect(card).not.toHaveTextContent('Degraded');
  expect(screen.getByRole('heading', { name: /Node monitor/ })).toHaveTextContent('unknown');
  expect(screen.getByRole('alert')).toHaveTextContent('from the last successful scrape');
  fireEvent.click(card);
  expect(screen.getByRole('dialog')).toHaveTextContent(/standalone · Stale · as of/);
});

it('says why the group table is missing when group metadata fails', async () => {
  respond(200, snapshot);
  vi.mocked(apiDataSource.listGroups).mockRejectedValue(new Error('upstream timed out'));
  mount();
  expect(await screen.findByText(/Group details are unavailable: upstream timed out/)).toBeInTheDocument();
  expect(screen.getByRole('button', { name: /banyandb-0:2121/ })).toBeInTheDocument();
});

it('keeps focus in the drawer, survives the clock, and returns focus to the card on Escape', async () => {
  respond(200, snapshot);
  mount();
  const card = await screen.findByRole('button', { name: /banyandb-0:2121/ });
  card.focus();
  fireEvent.click(card);
  const drawer = screen.getByRole('dialog', { name: 'Node banyandb-0:2121' });
  const close = within(drawer).getByRole('button', { name: 'Close node details' });
  await waitFor(() => expect(close).toHaveFocus());
  expect(drawer).toHaveTextContent('/data/measure');
  expect(drawer).toHaveTextContent('90.0 GiB / 100 GiB');
  expect(drawer).toHaveTextContent('Fullest path90%');
  expect(within(drawer).getByRole('img', { name: /CPU cores used/ })).toBeInTheDocument();
  fireEvent.keyDown(document, { key: 'Tab' });
  expect(close).toHaveFocus();
  fireEvent.keyDown(document, { key: 'Tab', shiftKey: true });
  expect(close).toHaveFocus();
  // The page clock ticks every second; it must not refocus the drawer.
  const focus = vi.spyOn(HTMLElement.prototype, 'focus');
  await new Promise((r) => setTimeout(r, 1200));
  expect(focus).not.toHaveBeenCalled();
  fireEvent.keyDown(document, { key: 'Escape' });
  expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  expect(card).toHaveFocus();
});

it('formats bytes, rates, uptime and paths', () => {
  expect(shortPath('/var/lib/banyandb/measure/data')).toBe('…/measure/data');
  expect(shortPath('/data')).toBe('/data');
  expect(formatBytes(undefined)).toBe('—');
  expect(formatBytes(1536)).toBe('1.5 KiB');
  expect(formatBytes(3 * 1024 ** 4)).toBe('3.0 TiB');
  expect(formatRate(0)).toBe('0.0/s');
  expect(formatRate(1250)).toBe('1.3k/s');
  expect(formatUptime(90)).toBe('1m');
  expect(formatSince(36.4)).toBe('36s');
  expect(formatSince(252)).toBe('4m');
  expect(formatUptime(3 * 86400 + 7200)).toBe('3d 2h');
});

const clusterNode = (id: string, role: 'liaison' | 'data', addr: string, extra: Partial<MonitorSnapshot['nodes'][number]> = {}) => ({
  id, role, addr, cpuCores: 8, cpuUsedCores: 2, rssBytes: GiB, memoryUsedRatio: 0.4,
  disk: [{ path: '/data', usedBytes: 30 * GiB, totalBytes: 100 * GiB }],
  write: { perSecond: 1600 }, query: { perSecond: 100, latency: { stat: 'p99' as const, ms: 31 } }, errorsPerMinute: 0, cpuHistory: [], ...extra,
});
const cluster: MonitorSnapshot = {
  mode: 'cluster',
  source: 'banyandb-fodc:17914',
  scrapedAt: 0,
  nodes: [
    clusterNode('data-0', 'data', '10.0.5.21:17912'),
    clusterNode('data-1', 'data', '10.0.5.22:17912', { query: { perSecond: 105, latency: { stat: 'p99', ms: 162 } } }),
    clusterNode('data-2', 'data', '10.0.5.23:17912', { down: { sinceSeconds: 252 }, disk: [], write: {}, query: {} }),
    clusterNode('data-3', 'data', '10.0.5.24:17912', { down: {}, disk: [], write: {}, query: {} }),
    clusterNode('liaison-0', 'liaison', '10.0.4.11:18912', { query: { perSecond: 158, latency: { stat: 'p99', ms: 38 } } }),
  ],
  groups: [{ name: 'sw_metric', catalog: 'measure', bytes: 3 * GiB }],
  publish: {
    targets: [
      { node: '10.0.5.21:17912', perSecond: 16100, latency: { stat: 'p99', ms: 23 } },
      { node: '10.0.9.9:17912', perSecond: 5, latency: { stat: 'p99' } },
    ],
    errorsPerMinute: 0,
  },
};

it('lays out a cluster: liaisons with their publish rows, data nodes, and nodes not reporting', async () => {
  respond(200, cluster);
  mount();
  expect(await screen.findByRole('heading', { name: /Cluster monitor/ })).toHaveTextContent('degraded');
  expect(screen.getByText('Reporting').nextSibling).toHaveTextContent('3 / 5');
  const publish = screen.getByRole('group', { name: 'Tier-2 publish' });
  // Known data-node addresses show as their pod; an unknown one keeps its address.
  expect(publish).toHaveTextContent('data-016.1k/sp99 23ms');
  expect(publish).toHaveTextContent('10.0.9.9:17912');
  expect(screen.getByText(/liaison \+ data$/)).toBeInTheDocument();
  expect(screen.getByRole('button', { name: /data-1/ })).toHaveTextContent('p99 162ms');
  expect(screen.getByRole('button', { name: /liaison-0/ })).toHaveTextContent('p99 38ms');
  expect(screen.getByRole('button', { name: /data-2/ })).toHaveTextContent('Not reporting for 4m');
  expect(screen.getByRole('button', { name: /data-3/ })).toHaveTextContent('Not reporting since Canopy started');
  expect(screen.getByText(/2 data nodes are not reporting, so their capacity and group data are missing/)).toBeInTheDocument();
  expect((await screen.findByRole('cell', { name: 'sw_metric' })).closest('tr')).toHaveTextContent('measure203.0 GiB');
});

it('marks every cluster card stale after a failed refresh', async () => {
  vi.spyOn(globalThis, 'fetch')
    .mockResolvedValueOnce(new Response(JSON.stringify(cluster), { status: 200 }))
    .mockResolvedValue(new Response(JSON.stringify({ error: 'upstream_error', message: 'GET /metrics failed with ECONNREFUSED', path: '/metrics', mode: 'cluster' }), { status: 502 }));
  mount();
  const liaison = await screen.findByRole('button', { name: /liaison-0/ });
  fireEvent.click(screen.getByRole('button', { name: 'Refresh' }));
  await waitFor(() => expect(liaison).toHaveTextContent(/Stale · as of/));
  expect(screen.getByRole('button', { name: /data-2/ })).toHaveTextContent(/Stale · as of/);
  expect(screen.getByRole('alert')).toHaveTextContent('Cannot reach the FODC proxy');
});

it('points at CANOPY_FODC_TARGET when the proxy is down on the first load', async () => {
  respond(502, { error: 'upstream_error', message: 'GET /cluster/topology failed with ECONNREFUSED', path: '/cluster/topology', mode: 'cluster' });
  mount();
  const alert = await screen.findByRole('alert');
  expect(alert).toHaveTextContent('Cannot reach the FODC proxy');
  expect(alert).toHaveTextContent('CANOPY_FODC_TARGET');
});

const day = (num: number) => ({ unit: 'UNIT_DAY' as const, num });
const stagedCluster: MonitorSnapshot = {
  ...cluster,
  nodes: [
    clusterNode('cold-0', 'data', '10.0.7.21:17912', { tier: 'cold', disk: [{ path: '/data', usedBytes: 80 * GiB, totalBytes: 100 * GiB }] }),
    clusterNode('hot-0', 'data', '10.0.5.21:17912', { tier: 'hot' }),
    clusterNode('hot-1', 'data', '10.0.5.22:17912', { tier: 'hot', disk: [{ path: '/data', usedBytes: 60 * GiB, totalBytes: 100 * GiB }] }),
    clusterNode('warm-0', 'data', '10.0.6.21:17912', { tier: 'warm', down: { sinceSeconds: 30 }, disk: [], write: {}, query: {} }),
    clusterNode('liaison-0', 'liaison', '10.0.4.11:18912'),
  ],
};
const stagedGroup: Group = {
  name: 'sw_trace',
  catalog: 'CATALOG_TRACE',
  resourceOpts: {
    shardNum: 2,
    ttl: day(1),
    stages: [
      { name: 'warm', shardNum: 1, segmentInterval: day(1), ttl: day(3), nodeSelector: 'type=warm' },
      { name: 'cold', shardNum: 1, segmentInterval: day(1), ttl: day(7), nodeSelector: 'type=cold' },
    ],
  },
};

it('lays out a staged cluster by tier, with the lifecycle between tiers and storage per tier', async () => {
  vi.mocked(apiDataSource.listGroups).mockResolvedValue({ groups: [...groups, stagedGroup] });
  respond(200, stagedCluster);
  const { container } = mount();
  expect(await screen.findByText(/liaison \+ staged data/)).toBeInTheDocument();
  expect(screen.getByText('Data').nextSibling).toHaveTextContent('4 2 hot · 1 warm · 1 cold');
  const heads = [...container.querySelectorAll('.mon-tier-head[data-tier]')].map((h) => h.textContent);
  expect(heads).toEqual(['hot · 2', 'warm · 1', 'cold · 1']);
  // A card under its tier column still names its role and tier.
  expect(screen.getByRole('button', { name: /hot-1/ })).toHaveTextContent('data · hot');
  // warm-0 is down, so moving data into warm is held up; warm to cold still shows plain.
  const lifecycle = [...container.querySelectorAll('.mon-lifecycle')];
  expect(lifecycle.map((l) => l.textContent)).toEqual(['lifecycle1 warm node down', 'lifecycle']);
  const storage = container.querySelector('.mon-storage')!;
  expect(storage).toHaveTextContent('hot60%warm—cold80%');
  expect((await screen.findByRole('cell', { name: 'sw_trace' })).closest('tr')).toHaveTextContent('hot 1d · warm 3d · cold 7d');
  expect(screen.getByRole('cell', { name: 'sw_metric' }).closest('tr')).toHaveTextContent('—');
});

it('stops naming down nodes on the lifecycle once the page is stale', async () => {
  vi.spyOn(globalThis, 'fetch')
    .mockResolvedValueOnce(new Response(JSON.stringify(stagedCluster), { status: 200 }))
    .mockResolvedValue(new Response(JSON.stringify({ error: 'upstream_error', message: 'GET /metrics failed with ECONNREFUSED', path: '/metrics', mode: 'cluster' }), { status: 502 }));
  mount();
  expect(await screen.findByText('1 warm node down')).toBeInTheDocument();
  fireEvent.click(screen.getByRole('button', { name: 'Refresh' }));
  await waitFor(() => expect(screen.queryByText('1 warm node down')).not.toBeInTheDocument());
});

it('orders tiers hot, warm, cold, then other labels, then nodes without one', () => {
  const tiers = dataTiers([
    clusterNode('a', 'data', '1', { tier: 'archive' }),
    clusterNode('b', 'data', '2'),
    clusterNode('c', 'data', '3', { tier: 'cold' }),
    clusterNode('d', 'data', '4', { tier: 'hot' }),
    clusterNode('e', 'liaison', '5'),
  ]);
  expect(tiers.map((t) => `${t.label}:${t.nodes.map((n) => n.id).join()}`)).toEqual(['hot:d', 'cold:c', 'archive:a', 'data:b']);
  expect(formatStages({ shardNum: 1 })).toBe('—');
});

it('puts nodes without a type label after every labelled tier, and tells them from a tier called data', () => {
  const frozen = dataTiers([clusterNode('a', 'data', '1', { tier: 'frozen' }), clusterNode('b', 'data', '2'), clusterNode('c', 'data', '3', { tier: 'hot' })]);
  expect(frozen.map((t) => t.label)).toEqual(['hot', 'frozen', 'data']);
  const named = dataTiers([clusterNode('a', 'data', '1', { tier: 'data' }), clusterNode('b', 'data', '2')]);
  expect(named.map((t) => [t.label, t.labeled])).toEqual([['data', true], ['data', false]]);
  expect(dataTiers([clusterNode('b', 'data', '2')]).some((t) => t.labeled)).toBe(false);
});

it('shows each node by the part of its id that is not shared, and keeps a lone id whole', () => {
  const ids = ['demo-banyandb-data-hot-0', 'demo-banyandb-data-warm-1', 'demo-banyandb-liaison-0'];
  expect([...shortNames(ids).values()]).toEqual(['data-hot-0', 'data-warm-1', 'liaison-0']);
  expect([...shortNames(['data-0', 'data-1', 'liaison-0']).values()]).toEqual(['data-0', 'data-1', 'liaison-0']);
  expect([...shortNames(['banyandb-0']).values()]).toEqual(['banyandb-0']);
});
