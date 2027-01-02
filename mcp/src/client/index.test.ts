/**
 * Licensed to Apache Software Foundation (ASF) under one or more contributor
 * license agreements. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. Apache Software
 * Foundation (ASF) licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except in
 * compliance with the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { BanyanDBClient } from './index.js';
import type { QueryResponse } from './types.js';
import { log } from '../utils/logger.js';

describe('BanyanDBClient base URL', () => {
  const fetchMock = vi.fn<typeof fetch>();

  beforeEach(() => {
    fetchMock.mockResolvedValue(new Response(JSON.stringify({ group: [] }), { status: 200 }));
    vi.stubGlobal('fetch', fetchMock);
  });

  afterEach(() => {
    fetchMock.mockReset();
    vi.unstubAllGlobals();
  });

  it.each([
    ['[::1]:17900', 'http://[::1]:17913/api/v1/group/schema/lists'],
    ['http://[::1]:17913', 'http://[::1]:17913/api/v1/group/schema/lists'],
    ['http://[0:0:0:0:0:0:0:1]:17900/prefix/', 'http://[::1]:17913/prefix/api/v1/group/schema/lists'],
    ['https://[2001:db8::1]:8443/api', 'https://[2001:db8::1]:8443/api/v1/group/schema/lists'],
    ['http://[::ffff:127.0.0.1]:17900', 'http://[::ffff:7f00:1]:17913/api/v1/group/schema/lists'],
    ['localhost:17900', 'http://localhost:17913/api/v1/group/schema/lists'],
    ['127.0.0.1:8080/custom', 'http://127.0.0.1:8080/custom/api/v1/group/schema/lists'],
    [
      'https://banyandb.example.com:8443/prefix/api',
      'https://banyandb.example.com:8443/prefix/api/v1/group/schema/lists',
    ],
  ])('builds %s -> %s', async (address, expectedUrl) => {
    const client = new BanyanDBClient(address);
    await client.listGroups();

    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(fetchMock.mock.calls[0]?.[0]).toBe(expectedUrl);
  });

  it.each(['http://::1:17913', '::1'])('rejects unbracketed IPv6 address %s', (address) => {
    expect(() => new BanyanDBClient(address)).toThrow(/^Invalid BANYANDB_ADDRESS /);
  });
});

describe('BanyanDBClient measure scalar queries', () => {
  const client = new BanyanDBClient('localhost:17900');

  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it('preserves the projected timestamp tag and computed fields without inventing a row timestamp', async () => {
    const point = {
      tagFamilies: [{ name: '__ql', tags: [{ key: 'bucket', value: { timestamp: '2026-01-01T00:00:00Z' } }] }],
      fields: [{ name: 'mean_latency', value: { float: { value: 2.75 } } }],
    };
    const response: QueryResponse = { measureResult: { dataPoints: [point] } };
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(Response.json(response)));
    const result = await client.query(
      "SELECT DATE_TRUNC('hour', time) AS bucket, ROUND(AVG(latency), 2) AS mean_latency FROM g.m TIME > '-1d' GROUP BY 1",
    );
    expect(JSON.parse(result.slice(result.indexOf('[')))).toEqual([point]);
  });

  it('reports the binding error from the HTTP API', async () => {
    vi.spyOn(log, 'error').mockImplementation(() => {});
    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue(Response.json({ code: 3, message: 'invalid zone' }, { status: 400 })),
    );
    await expect(client.query("SELECT TZ(time, 'Invalid/Zone') FROM g.m TIME > '-1h'")).rejects.toThrow(
      /400[\s\S]*invalid zone/,
    );
  });
});
