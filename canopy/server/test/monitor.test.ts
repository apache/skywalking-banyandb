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

import { describe, it, expect } from 'vitest';
import { MAX_BUCKETS, bucketsOf, parsePrometheusText, quantileBetween, sumOf } from '../src/lib/prometheus.js';
import { parseMonitorRoles } from '../src/config.js';

describe('parsePrometheusText', () => {
  it('reads names, labels and values and skips comments', () => {
    const samples = parsePrometheusText([
      '# HELP go_goroutines Number of goroutines.',
      '# TYPE go_goroutines gauge',
      'go_goroutines 175',
      'banyandb_system_disk{kind="used",path="/data/a,b"} 3.39689472e+08',
      'weird{msg="say \\"hi\\"\\n",x="\\\\"} +Inf',
      'not a sample',
      '',
    ].join('\n'));
    expect(samples).toEqual([
      { name: 'go_goroutines', labels: {}, value: 175 },
      { name: 'banyandb_system_disk', labels: { kind: 'used', path: '/data/a,b' }, value: 339689472 },
      { name: 'weird', labels: { msg: 'say "hi"\n', x: '\\' }, value: Infinity },
    ]);
  });

  it('sums the samples whose labels match, and is undefined when none do', () => {
    const samples = parsePrometheusText('m{method="query"} 2\nm{method="query",g="b"} 3\nm{method="write"} 7\n');
    expect(sumOf(samples, 'm', { method: 'query' })).toBe(5);
    expect(sumOf(samples, 'm')).toBe(12);
    expect(sumOf(samples, 'missing')).toBeUndefined();
  });
});

describe('parseMonitorRoles', () => {
  it('defaults to admin and maps role aliases', () => {
    expect(parseMonitorRoles(undefined)).toEqual(['admin']);
    expect(parseMonitorRoles('admin, viewer')).toEqual(['admin', 'readonly']);
  });

  it('rejects unknown or empty role lists', () => {
    expect(() => parseMonitorRoles('root')).toThrow(/unknown role "root"/);
    expect(() => parseMonitorRoles(' , ')).toThrow(/at least one role/);
  });
});

describe('bucketsOf', () => {
  const text = (lines: string[]) => parsePrometheusText(lines.join('\n'));

  it('adds up the counts of every series, +Inf included', () => {
    const samples = text([
      'lat_bucket{le="0.1",group="a"} 3', 'lat_bucket{le="+Inf",group="a"} 5',
      'lat_bucket{le="0.1",group="b"} 4', 'lat_bucket{le="+Inf",group="b"} 6',
      'lat_bucket{le="bogus",group="a"} 9', 'other_bucket{le="0.1"} 100',
    ]);
    expect([...bucketsOf(samples, 'lat')]).toEqual([[0.1, 7], [Infinity, 11]]);
  });

  it('leaves out the series whose labels include all of `except`', () => {
    const samples = text([
      'lat_bucket{le="0.1",status="ok"} 3', 'lat_bucket{le="+Inf",status="ok"} 5',
      'lat_bucket{le="0.1",status="canceled"} 4', 'lat_bucket{le="+Inf",status="canceled"} 6',
    ]);
    expect([...bucketsOf(samples, 'lat', { status: 'canceled' })]).toEqual([[0.1, 3], [Infinity, 5]]);
  });

  it('can also keep only the series that match', () => {
    const samples = text([
      'q_bucket{operation="query",le="0.1"} 2', 'q_bucket{operation="query",le="+Inf"} 4',
      'q_bucket{operation="batch-write",le="0.1"} 9', 'q_bucket{operation="batch-write",le="+Inf"} 9',
    ]);
    expect([...bucketsOf(samples, 'q', {}, { operation: 'query' })]).toEqual([[0.1, 2], [Infinity, 4]]);
  });

  it('returns nothing for a histogram with more than MAX_BUCKETS bounds', () => {
    const lines = Array.from({ length: MAX_BUCKETS + 1 }, (_, i) => `lat_bucket{le="${i + 0.5}"} 1`);
    expect(bucketsOf(text(lines), 'lat').size).toBe(0);
    expect(bucketsOf(text(lines.slice(1)), 'lat').size).toBe(MAX_BUCKETS);
  });
});

describe('quantileBetween', () => {
  // Group b's counts are not zero, so a sum that keeps only one series changes the result.
  const histogram = (counts: Record<string, number>) => bucketsOf(parsePrometheusText(
    Object.entries(counts).map(([le, n]) => `lat_bucket{le="${le}",group="a"} ${n - Math.floor(n / 2)}\nlat_bucket{le="${le}",group="b"} ${Math.floor(n / 2)}`).join('\n'),
  ), 'lat');

  it('interpolates inside the bucket holding the rank, over the new observations only', () => {
    const prev = histogram({ '0.01': 10, '0.1': 10, '1': 10, '+Inf': 10 });
    const cur = histogram({ '0.01': 10, '0.1': 60, '1': 110, '+Inf': 110 });
    // 100 new observations: 50 in (0.01, 0.1], 50 in (0.1, 1]. p99 is rank 99, 98% into the second bucket.
    expect(quantileBetween(prev, cur, 0.99)).toBeCloseTo(0.1 + 0.9 * (49 / 50));
    expect(quantileBetween(prev, cur, 0.5)).toBeCloseTo(0.1);
  });

  it('is the highest finite bound when the rank falls in +Inf, like PromQL', () => {
    expect(quantileBetween(histogram({ '0.1': 0, '60': 0, '+Inf': 0 }), histogram({ '0.1': 0, '60': 0, '+Inf': 10 }), 0.99)).toBe(60);
    expect(quantileBetween(new Map(), new Map([[Infinity, 10]]), 0.99)).toBeUndefined();
  });

  it('is undefined with no new observations or a reset', () => {
    const h = histogram({ '0.1': 5, '+Inf': 5 });
    expect(quantileBetween(h, h, 0.99)).toBeUndefined();
    expect(quantileBetween(histogram({ '0.1': 9, '+Inf': 9 }), h, 0.99)).toBeUndefined();
  });
});
