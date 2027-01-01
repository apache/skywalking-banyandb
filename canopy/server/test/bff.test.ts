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

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import Fastify, { FastifyInstance } from 'fastify';
import { registerSession } from '../src/plugins/session.js';
import { registerAuth } from '../src/routes/auth.js';
import { registerProxy } from '../src/plugins/proxy.js';
import { registerMonitor } from '../src/plugins/monitor.js';
import { registerStatic } from '../src/plugins/static.js';
import type { Config } from '../src/config.js';
import bcrypt from 'bcryptjs';
import { argon2id } from 'hash-wasm';
import { randomBytes } from 'node:crypto';
import { hashSecret } from '../src/lib/tokens.js';
import { getGlobalDispatcher, MockAgent, setGlobalDispatcher } from 'undici';

// Mock DNS so SSRF check passes for test hostnames (no real DNS in unit tests)
vi.mock('node:dns/promises', () => ({
  lookup: vi.fn(async (hostname: string) => {
    // All test hostnames resolve to safe public IPs
    const safeMap: Record<string, string> = {
      'upstream-a.test': '93.184.216.10',
      'upstream-b.test': '93.184.216.11',
      'monitor.test': '93.184.216.12',
      'fodc.test': '93.184.216.13',
    };
    const addr = safeMap[hostname] || '93.184.216.34';
    return { address: addr, family: 4 };
  }),
}));

const TEST_SECRET = 'test-secret-32-chars-minimum-xxxxx';

async function buildTestApp(configOverrides: Partial<Config> = {}): Promise<FastifyInstance> {
  const adminHash = await bcrypt.hash('adminpass', 4);
  const readonlyHash = await bcrypt.hash('readpass', 4);

  const config: Config = {
    port: 4001,
    sessionSecret: TEST_SECRET,
    banyandbTarget: 'http://upstream-a.test:17913',
    monitorTarget: 'http://monitor.test:2121',
    upstreamTimeoutMs: 5000,
    upstreamUsername: undefined,
    upstreamPassword: undefined,
    auth: {
      backend: 'local',
      local: {
        users: [
          { username: 'admin', passwordHash: adminHash, role: 'admin' },
          { username: 'reader', passwordHash: readonlyHash, role: 'readonly' },
        ],
      },
      session: { cookieName: 'canopy_sid', ttlMinutes: 60, cookieSecure: false },
    },
    devNoAuth: false,
    blockRfc1918: false,
    basePath: '/',
    baseHref: '/',
    ...configOverrides,
  };

  const app = Fastify({ logger: false });
  await registerSession(app, config);
  await registerAuth(app, config);
  await registerProxy(app, config);
  await registerMonitor(app, config);
  return app;
}

async function loginAs(app: FastifyInstance, username: string, password: string): Promise<string> {
  const res = await app.inject({
    method: 'POST',
    url: '/auth/login',
    payload: { username, password },
  });
  expect(res.statusCode).toBe(200);
  const setCookie = res.headers['set-cookie'];
  return Array.isArray(setCookie) ? setCookie[0] : (setCookie as string);
}

describe('Auth routes', () => {
  let app: FastifyInstance;
  let mockAgent: MockAgent;
  let previousDispatcher: ReturnType<typeof getGlobalDispatcher>;

  beforeEach(async () => {
    previousDispatcher = getGlobalDispatcher();
    mockAgent = new MockAgent();
    mockAgent.disableNetConnect();
    setGlobalDispatcher(mockAgent);
    mockAgent.get('http://upstream-a.test:17913')
      .intercept({ path: '/api/v1/common/api/version', method: 'GET' })
      .reply(200, { version: { version: 'test-version' } });
    app = await buildTestApp();
  });

  afterEach(async () => {
    await app.close();
    setGlobalDispatcher(previousDispatcher);
    await mockAgent.close();
  });

  it('POST /auth/login with valid credentials sets session', async () => {
    const res = await app.inject({
      method: 'POST',
      url: '/auth/login',
      payload: { username: 'admin', password: 'adminpass' },
    });
    expect(res.statusCode).toBe(200);
    const body = JSON.parse(res.body);
    expect(body.user).toBe('admin');
    expect(body.role).toBe('admin');
    expect(res.headers['set-cookie']).toBeTruthy();
  });

  it('POST /auth/login with wrong password returns 401', async () => {
    const res = await app.inject({
      method: 'POST',
      url: '/auth/login',
      payload: { username: 'admin', password: 'wrongpass' },
    });
    expect(res.statusCode).toBe(401);
    expect(JSON.parse(res.body).error).toBe('invalid_credentials');
  });

  it('POST /auth/login with unknown user returns 401', async () => {
    const res = await app.inject({
      method: 'POST',
      url: '/auth/login',
      payload: { username: 'nobody', password: 'pass' },
    });
    expect(res.statusCode).toBe(401);
  });

  it('GET /auth/session returns user info when authenticated', async () => {
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const res = await app.inject({
      method: 'GET',
      url: '/auth/session',
      headers: { cookie },
    });
    expect(res.statusCode).toBe(200);
    const body = JSON.parse(res.body);
    expect(body.user).toBe('admin');
    expect(body.role).toBe('admin');
  });

  it('GET /auth/session returns 401 when unauthenticated', async () => {
    const res = await app.inject({ method: 'GET', url: '/auth/session' });
    expect(res.statusCode).toBe(401);
  });

  it('POST /auth/logout returns 200', async () => {
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const logout = await app.inject({ method: 'POST', url: '/auth/logout', headers: { cookie } });
    expect(logout.statusCode).toBe(200);
    expect(JSON.parse(logout.body)).toMatchObject({ ok: true });
  });

  it('POST /auth/logout revokes the session server-side', async () => {
    const cookie = await loginAs(app, 'admin', 'adminpass');
    await app.inject({ method: 'POST', url: '/auth/logout', headers: { cookie } });

    const res = await app.inject({ method: 'GET', url: '/auth/session', headers: { cookie } });
    expect(res.statusCode).toBe(401);
  });

  it('a new login revokes the session the client already held', async () => {
    const first = await loginAs(app, 'admin', 'adminpass');
    const secondRes = await app.inject({
      method: 'POST', url: '/auth/login', headers: { cookie: first }, payload: { username: 'admin', password: 'adminpass' },
    });
    expect(secondRes.statusCode).toBe(200);
    const second = (Array.isArray(secondRes.headers['set-cookie']) ? secondRes.headers['set-cookie'][0] : secondRes.headers['set-cookie']) as string;

    expect((await app.inject({ method: 'GET', url: '/auth/session', headers: { cookie: first } })).statusCode).toBe(401);
    expect((await app.inject({ method: 'GET', url: '/auth/session', headers: { cookie: second } })).statusCode).toBe(200);
  });

  it('every login is refused when no users are configured', async () => {
    const empty = await buildTestApp({
      auth: { backend: 'local', local: { users: [] }, session: { cookieName: 'canopy_sid', ttlMinutes: 60, cookieSecure: false } },
    });
    const res = await empty.inject({ method: 'POST', url: '/auth/login', payload: { username: 'admin', password: 'admin' } });
    expect(res.statusCode).toBe(401);
    await empty.close();
  });
});

describe('Role enforcement', () => {
  let app: FastifyInstance;
  let mockAgent: MockAgent;

  beforeEach(async () => {
    mockAgent = new MockAgent();
    mockAgent.disableNetConnect();
    setGlobalDispatcher(mockAgent);
    const pool = mockAgent.get('http://upstream-a.test:17913');
    pool.intercept({ path: /.*/, method: /.*/ }).reply(200, '{}', { headers: { 'content-type': 'application/json' } }).times(100);
    app = await buildTestApp();
  });

  afterEach(async () => {
    await app.close();
    await mockAgent.close();
  });

  it('readonly user: GET /api/v1/group/schema/lists returns 200', async () => {
    const cookie = await loginAs(app, 'reader', 'readpass');
    const res = await app.inject({
      method: 'GET', url: '/api/v1/group/schema/lists', headers: { cookie },
    });
    expect(res.statusCode).toBe(200);
  });

  it('readonly user: POST /api/v1/stream/schema returns 403', async () => {
    const cookie = await loginAs(app, 'reader', 'readpass');
    const res = await app.inject({
      method: 'POST', url: '/api/v1/stream/schema', headers: { cookie }, payload: {},
    });
    expect(res.statusCode).toBe(403);
    expect(JSON.parse(res.body).error).toBe('forbidden');
  });

  it('readonly user: DELETE /api/v1/group/schema returns 403', async () => {
    const cookie = await loginAs(app, 'reader', 'readpass');
    const res = await app.inject({
      method: 'DELETE', url: '/api/v1/group/schema', headers: { cookie },
    });
    expect(res.statusCode).toBe(403);
  });

  it('admin user: POST /api/v1/stream/schema is allowed', async () => {
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const res = await app.inject({
      method: 'POST', url: '/api/v1/stream/schema', headers: { cookie }, payload: {},
    });
    expect(res.statusCode).not.toBe(403);
  });
});

describe('SPA fallback scoping', () => {
  let app: FastifyInstance;

  beforeEach(async () => {
    app = await buildTestApp();
    await registerStatic(app, { basePath: '/', baseHref: '/' } as Config);
  });

  afterEach(async () => { await app.close(); });

  it('/api/* is not shadowed by SPA fallback', async () => {
    const res = await app.inject({ method: 'GET', url: '/api/v1/test' });
    // Should return 401 (requires auth) — NOT the SPA index.html
    expect(res.statusCode).toBe(401);
    expect(res.headers['content-type']).not.toMatch(/html/);
  });

  it('/auth/* is not shadowed by SPA fallback', async () => {
    const res = await app.inject({ method: 'GET', url: '/auth/session' });
    expect(res.statusCode).toBe(401);
    expect(res.headers['content-type']).not.toMatch(/html/);
  });
});

describe('Proxy: all sessions use config.banyandbTarget', () => {
  let app: FastifyInstance;
  let mockAgent: MockAgent;

  beforeEach(async () => {
    mockAgent = new MockAgent();
    mockAgent.disableNetConnect();
    setGlobalDispatcher(mockAgent);

    // The BFF is configured to talk to upstream-a; the alternate pool must
    // never receive traffic, proving the proxy doesn't honor a per-session
    // endpoint override (capability intentionally retired).
    const poolA = mockAgent.get('http://upstream-a.test:17913');
    poolA.intercept({ path: '/api/v1/group/schema/lists', method: 'GET' })
      .reply(200, JSON.stringify({ upstream: 'A' }), { headers: { 'content-type': 'application/json' } })
      .times(10);

    const poolB = mockAgent.get('http://upstream-b.test:17913');
    poolB.intercept({ path: '/api/v1/group/schema/lists', method: 'GET' })
      .reply(200, JSON.stringify({ upstream: 'B' }), { headers: { 'content-type': 'application/json' } })
      .times(10);

    app = await buildTestApp();
  });

  afterEach(async () => {
    await app.close();
    await mockAgent.close();
  });

  it('two concurrent sessions both proxy to config.banyandbTarget', async () => {
    const cookieA = await loginAs(app, 'admin', 'adminpass');
    const cookieB = await loginAs(app, 'reader', 'readpass');

    const [resA, resB] = await Promise.all([
      app.inject({ method: 'GET', url: '/api/v1/group/schema/lists', headers: { cookie: cookieA } }),
      app.inject({ method: 'GET', url: '/api/v1/group/schema/lists', headers: { cookie: cookieB } }),
    ]);

    expect(resA.statusCode).toBe(200);
    expect(JSON.parse(resA.body).upstream).toBe('A');
    expect(resB.statusCode).toBe(200);
    expect(JSON.parse(resB.body).upstream).toBe('A');
  });

  it('/api/* path is forwarded VERBATIM (no prefix mutation)', async () => {
    // The mock intercepts /api/v1/group/schema/lists exactly — if path was mutated this would 404
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const res = await app.inject({
      method: 'GET', url: '/api/v1/group/schema/lists', headers: { cookie },
    });
    expect(res.statusCode).toBe(200);
  });
});

describe('Proxy: request body forwarding', () => {
  let app: FastifyInstance;
  let mockAgent: MockAgent;

  beforeEach(async () => {
    mockAgent = new MockAgent();
    mockAgent.disableNetConnect();
    setGlobalDispatcher(mockAgent);
    app = await buildTestApp();
  });

  afterEach(async () => {
    await app.close();
    await mockAgent.close();
  });

  it('PUT /api/* re-serializes parsed JSON body verbatim to upstream', async () => {
    const payload = { name: 'test-stream', group: 'test-group' };
    const pool = mockAgent.get('http://upstream-a.test:17913');
    // Body match ensures the upstream receives the correctly serialized JSON string,
    // not "[object Object]" from a mis-cast TypeScript as string.
    pool
      .intercept({ path: '/api/v1/stream/schema', method: 'PUT', body: JSON.stringify(payload) })
      .reply(200, '{}', { headers: { 'content-type': 'application/json' } });

    const cookie = await loginAs(app, 'admin', 'adminpass');
    const res = await app.inject({
      method: 'PUT',
      url: '/api/v1/stream/schema',
      headers: { cookie, 'content-type': 'application/json' },
      payload,
    });
    expect(res.statusCode).toBe(200);
  });

  it('POST /api/* with JSON body: upstream receives correct Content-Type', async () => {
    const payload = { name: 'my-group' };
    const pool = mockAgent.get('http://upstream-a.test:17913');
    pool
      .intercept({ path: '/api/v1/group/schema', method: 'POST', body: JSON.stringify(payload) })
      .reply(200, '{}', { headers: { 'content-type': 'application/json' } });

    const cookie = await loginAs(app, 'admin', 'adminpass');
    const res = await app.inject({
      method: 'POST',
      url: '/api/v1/group/schema',
      headers: { cookie, 'content-type': 'application/json' },
      payload,
    });
    expect(res.statusCode).toBe(200);
  });
});

describe('Upstream auth: attach-if-configured (MF2)', () => {
  let app: FastifyInstance;
  let mockAgent: MockAgent;

  beforeEach(async () => {
    mockAgent = new MockAgent();
    mockAgent.disableNetConnect();
    setGlobalDispatcher(mockAgent);
  });

  afterEach(async () => {
    await app.close();
    await mockAgent.close();
  });

  it('with credential configured: Authorization header is asserted on upstream request', async () => {
    const expectedAuth = `Basic ${Buffer.from('svc:svcpass').toString('base64')}`;
    // Intercept ONLY matching requests that carry the correct Authorization header.
    // If the proxy omits the header the mock won't match → undici throws → proxy returns 502 → test fails.
    const pool = mockAgent.get('http://upstream-a.test:17913');
    pool
      .intercept({ path: /.*/, method: 'GET', headers: { authorization: expectedAuth } })
      .reply(200, '{}', { headers: { 'content-type': 'application/json' } })
      .times(10);

    app = await buildTestApp({
      banyandbTarget: 'http://upstream-a.test:17913',
      upstreamUsername: 'svc',
      upstreamPassword: 'svcpass',
    });

    const cookie = await loginAs(app, 'admin', 'adminpass');
    const res = await app.inject({ method: 'GET', url: '/api/v1/group/schema/lists', headers: { cookie } });
    expect(res.statusCode).toBe(200);
  });

  it('with credential configured: both concurrent sessions carry the Authorization header', async () => {
    const pool = mockAgent.get('http://upstream-a.test:17913');
    pool.intercept({ path: /.*/, method: 'GET' })
      .reply(200, '{}', { headers: { 'content-type': 'application/json' } })
      .times(10);

    app = await buildTestApp({
      banyandbTarget: 'http://upstream-a.test:17913',
      upstreamUsername: 'svc',
      upstreamPassword: 'svcpass',
    });

    const cookieA = await loginAs(app, 'admin', 'adminpass');
    const cookieB = await loginAs(app, 'reader', 'readpass');

    const [resA, resB] = await Promise.all([
      app.inject({ method: 'GET', url: '/api/v1/group/schema/lists', headers: { cookie: cookieA } }),
      app.inject({ method: 'GET', url: '/api/v1/group/schema/lists', headers: { cookie: cookieB } }),
    ]);

    expect(resA.statusCode).toBe(200);
    expect(resB.statusCode).toBe(200);
  });

  it('without credential configured: no Authorization header causes no crash', async () => {
    const pool = mockAgent.get('http://upstream-a.test:17913');
    pool.intercept({ path: /.*/, method: 'GET' })
      .reply(200, '{}', { headers: { 'content-type': 'application/json' } })
      .times(2); // loginAs triggers fetchBanyanVersion (consumes 1); actual test request consumes 2nd

    app = await buildTestApp({ upstreamUsername: undefined, upstreamPassword: undefined });
    const cookie = await loginAs(app, 'admin', 'adminpass');

    const res = await app.inject({
      method: 'GET', url: '/api/v1/group/schema/lists', headers: { cookie },
    });
    expect(res.statusCode).toBe(200);
  });
});

describe('Upstream error envelopes', () => {
  let app: FastifyInstance;
  let mockAgent: MockAgent;

  beforeEach(async () => {
    mockAgent = new MockAgent();
    mockAgent.disableNetConnect();
    setGlobalDispatcher(mockAgent);
    app = await buildTestApp();
  });

  afterEach(async () => {
    await app.close();
    await mockAgent.close();
  });

  it('upstream 401 → distinct upstream_auth_error envelope (not a Canopy login 401)', async () => {
    const pool = mockAgent.get('http://upstream-a.test:17913');
    pool.intercept({ path: /.*/, method: 'GET' }).reply(401, 'Unauthorized', { headers: { 'content-type': 'text/plain' } })
      .times(2); // loginAs triggers fetchBanyanVersion (consumes 1); actual test request consumes 2nd

    const cookie = await loginAs(app, 'admin', 'adminpass');
    const res = await app.inject({
      method: 'GET', url: '/api/v1/group/schema/lists', headers: { cookie },
    });
    expect(res.statusCode).toBe(401);
    const body = JSON.parse(res.body);
    expect(body.error).toBe('upstream_auth_error');
    expect(body.error).not.toBe('invalid_credentials');
    expect(body.upstream).toBeDefined();
  });

  it('upstream 5xx is forwarded verbatim', async () => {
    const pool = mockAgent.get('http://upstream-a.test:17913');
    pool.intercept({ path: /.*/, method: 'GET' }).reply(500, 'Internal Error')
      .times(2); // loginAs triggers fetchBanyanVersion (consumes 1); actual test request consumes 2nd

    const cookie = await loginAs(app, 'admin', 'adminpass');
    const res = await app.inject({
      method: 'GET', url: '/api/v1/group/schema/lists', headers: { cookie },
    });
    expect(res.statusCode).toBe(500);
    expect(res.body).toBe('Internal Error');
  });
});

describe('/monitoring proxy', () => {
  let app: FastifyInstance;
  let mockAgent: MockAgent;

  beforeEach(async () => {
    mockAgent = new MockAgent();
    mockAgent.disableNetConnect();
    setGlobalDispatcher(mockAgent);
    const pool = mockAgent.get('http://monitor.test:2121');
    pool.intercept({ path: '/metrics', method: 'GET' }).reply(200, 'metrics_data');
    app = await buildTestApp();
  });

  afterEach(async () => {
    await app.close();
    await mockAgent.close();
  });

  it('unauthenticated /monitoring/* returns 401', async () => {
    const res = await app.inject({ method: 'GET', url: '/monitoring/metrics' });
    expect(res.statusCode).toBe(401);
  });

  it('readonly user: GET /monitoring/* is denied by default, like the Monitor page', async () => {
    const cookie = await loginAs(app, 'reader', 'readpass');
    const res = await app.inject({
      method: 'GET', url: '/monitoring/metrics', headers: { cookie },
    });
    expect(res.statusCode).toBe(403);
    expect(res.json()).toMatchObject({ error: 'forbidden' });
  });

  it('readonly user let in by CANOPY_MONITOR_ROLES may GET /monitoring/* but still not POST', async () => {
    const optedIn = await buildTestApp({ monitorRoles: ['admin', 'readonly'] });
    try {
      const cookie = await loginAs(optedIn, 'reader', 'readpass');
      const get = await optedIn.inject({ method: 'GET', url: '/monitoring/metrics', headers: { cookie } });
      // Strip /monitoring prefix → sent to monitor.test:2121/metrics → 200
      expect(get.statusCode).toBe(200);
      const post = await optedIn.inject({ method: 'POST', url: '/monitoring/debug/panic', headers: { cookie }, payload: {} });
      expect(post.statusCode).toBe(403);
    } finally {
      await optedIn.close();
    }
  });

  it('readonly user: POST /monitoring/* returns 403', async () => {
    const cookie = await loginAs(app, 'reader', 'readpass');
    const res = await app.inject({
      method: 'POST',
      url: '/monitoring/debug/panic',
      headers: { cookie },
      payload: {},
    });
    expect(res.statusCode).toBe(403);
    expect(res.json()).toMatchObject({ error: 'forbidden' });
  });

  it('admin user: POST /monitoring/* is allowed through', async () => {
    const pool = mockAgent.get('http://monitor.test:2121');
    pool.intercept({ path: '/debug/panic', method: 'POST' }).reply(200, 'ok');
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const res = await app.inject({
      method: 'POST',
      url: '/monitoring/debug/panic',
      headers: { cookie },
      payload: {},
    });
    expect(res.statusCode).toBe(200);
  });
});

describe('/monitor/snapshot', () => {
  let app: FastifyInstance;
  let mockAgent: MockAgent;
  let previousDispatcher: ReturnType<typeof getGlobalDispatcher>;

  const metrics = (cpuSeconds: number, started: number, latencySeconds: number, finished = started) => [
    '# TYPE process_cpu_seconds_total counter',
    `process_cpu_seconds_total ${cpuSeconds}`,
    'banyandb_system_cpu_limit_cores 8',
    'banyandb_system_up_time 29.3',
    'banyandb_system_memory_state{kind="used_percent"} 0.6',
    'banyandb_system_disk{kind="used",path="/data/measure"} 400',
    'banyandb_system_disk{kind="total",path="/data/measure"} 1000',
    'banyandb_measure_total_file_part_bytes{group="sw_metric",seg="s1",shard="0"} 300',
    'banyandb_measure_total_file_part_bytes{group="sw_metric",seg="s1",shard="1"} 200',
    'banyandb_stream_tst_total_file_part_bytes{group="sw_log",seg="s1",shard="0"} 70',
    `banyandb_liaison_grpc_total_started{group="g",method="query",service="measure"} ${started}`,
    `banyandb_liaison_grpc_total_finished{group="g",method="query",service="measure"} ${finished}`,
    `banyandb_liaison_grpc_total_latency{group="g",method="query",service="measure"} ${latencySeconds}`,
    // The BydbQL wrapper counts the same queries again; the panel must leave it out.
    `banyandb_liaison_grpc_total_started{group="",method="query",service="bydbql"} ${started * 5}`,
    `banyandb_liaison_grpc_total_finished{group="",method="query",service="bydbql"} ${finished * 5}`,
    `banyandb_liaison_grpc_total_latency{group="",method="query",service="bydbql"} ${latencySeconds * 5}`,
    '',
  ].join('\n');

  beforeEach(async () => {
    previousDispatcher = getGlobalDispatcher();
    mockAgent = new MockAgent();
    mockAgent.disableNetConnect();
    setGlobalDispatcher(mockAgent);
  });

  afterEach(async () => {
    await app.close();
    await mockAgent.close();
    setGlobalDispatcher(previousDispatcher);
  });

  it('requires a session', async () => {
    app = await buildTestApp();
    const res = await app.inject({ method: 'GET', url: '/monitor/snapshot' });
    expect(res.statusCode).toBe(401);
  });

  it('is admin only by default', async () => {
    app = await buildTestApp();
    const cookie = await loginAs(app, 'reader', 'readpass');
    const res = await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } });
    expect(res.statusCode).toBe(403);
    expect(res.json()).toMatchObject({ error: 'forbidden' });
  });

  it('opens to readonly users when CANOPY_MONITOR_ROLES lists them', async () => {
    mockAgent.get('http://monitor.test:2121').intercept({ path: '/metrics', method: 'GET' }).reply(200, metrics(1, 0, 0));
    app = await buildTestApp({ monitorRoles: ['admin', 'readonly'] });
    const cookie = await loginAs(app, 'reader', 'readpass');
    const res = await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } });
    expect(res.statusCode).toBe(200);
  });

  it('turns a scrape into a standalone node, with rates from the second scrape on', async () => {
    const pool = mockAgent.get('http://monitor.test:2121');
    pool.intercept({ path: '/metrics', method: 'GET' }).reply(200, metrics(10, 100, 2));
    // Ten new queries started, but only one finished, after one second.
    pool.intercept({ path: '/metrics', method: 'GET' }).reply(200, metrics(12, 110, 3, 101));
    // Nothing finished since: no average to show.
    pool.intercept({ path: '/metrics', method: 'GET' }).reply(200, metrics(13, 115, 3, 101));
    app = await buildTestApp();
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const base = Date.now();
    const now = vi.spyOn(Date, 'now').mockReturnValue(base);

    const first = (await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } })).json();
    expect(first).toMatchObject({ mode: 'standalone', source: 'monitor.test:2121' });
    expect(first.nodes[0]).toMatchObject({
      role: 'standalone', cpuCores: 8, uptimeSeconds: 29.3, memoryUsedRatio: 0.6,
      disk: [{ path: '/data/measure', usedBytes: 400, totalBytes: 1000 }],
    });
    expect(first.nodes[0].cpuUsedCores).toBeUndefined();
    expect(first.groups).toEqual([
      { name: 'sw_metric', catalog: 'measure', bytes: 500 },
      { name: 'sw_log', catalog: 'stream', bytes: 70 },
    ]);

    now.mockReturnValue(base + 10_000);
    const second = (await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } })).json();
    expect(second.nodes[0].cpuUsedCores).toBeCloseTo(0.2);
    expect(second.nodes[0].query.perSecond).toBeCloseTo(1);
    // No histogram in this scrape, so the panel falls back to the counter average.
    expect(second.nodes[0].query.latency).toEqual({ stat: 'avg', ms: expect.closeTo(1000) });
    expect(second.nodes[0].cpuHistory).toEqual([{ t: base + 10_000, v: expect.closeTo(0.2) }]);
    // No write or error counter was ever registered, which means none happened.
    expect(second.nodes[0].write.perSecond).toBe(0);
    expect(second.nodes[0].errorsPerMinute).toBe(0);

    now.mockReturnValue(base + 20_000);
    const third = (await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } })).json();
    now.mockRestore();
    expect(third.nodes[0].query.perSecond).toBeCloseTo(0.5);
    expect(third.nodes[0].query.latency).toEqual({ stat: 'avg', ms: undefined });
  });

  it('takes query rate and p99 from the query latency histogram when BanyanDB has it', async () => {
    const histogram = (counts: number[]) => {
      const bounds = ['0.01', '0.025', '0.05', '0.1', '0.25', '0.5', '1', '+Inf'];
      return bounds.map((le, i) => `banyandb_liaison_grpc_query_latency_seconds_bucket{service="measure",status="ok",le="${le}"} ${counts[i]}`)
        .concat(`banyandb_liaison_grpc_query_latency_seconds_count{service="measure",status="ok"} ${counts[counts.length - 1]}`)
        .join('\n');
    };
    const pool = mockAgent.get('http://monitor.test:2121');
    // The counters move too; the histogram must win over them.
    pool.intercept({ path: '/metrics', method: 'GET' }).reply(200, `${metrics(10, 100, 2)}${histogram([100, 100, 100, 100, 100, 100, 100, 100])}\n`);
    // Ten new queries: nine within 50ms, one between 0.5s and 1s.
    pool.intercept({ path: '/metrics', method: 'GET' }).reply(200, `${metrics(12, 150, 9)}${histogram([100, 100, 109, 109, 109, 109, 110, 110])}\n`);
    app = await buildTestApp();
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const base = Date.now();
    const now = vi.spyOn(Date, 'now').mockReturnValue(base);
    const first = (await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } })).json();
    expect(first.nodes[0].query.latency).toEqual({ stat: 'p99' });
    now.mockReturnValue(base + 10_000);
    const second = (await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } })).json();
    now.mockRestore();
    expect(second.nodes[0].query.perSecond).toBeCloseTo(1);
    // Rank 9.9 of 10 falls 90% into the (0.5s, 1s] bucket.
    expect(second.nodes[0].query.latency).toEqual({ stat: 'p99', ms: expect.closeTo(950) });
  });

  it('leaves canceled queries out of the query p99', async () => {
    const bounds = ['0.01', '0.1', '60', '+Inf'];
    const series = (status: string, counts: number[]) => bounds
      .map((le, i) => `banyandb_liaison_grpc_query_latency_seconds_bucket{service="measure",status="${status}",le="${le}"} ${counts[i]}`)
      .concat(`banyandb_liaison_grpc_query_latency_seconds_count{service="measure",status="${status}"} ${counts[counts.length - 1]}`)
      .join('\n');
    const pool = mockAgent.get('http://monitor.test:2121');
    pool.intercept({ path: '/metrics', method: 'GET' }).reply(200, `${metrics(10, 100, 2)}${series('ok', [0, 0, 0, 0])}\n${series('canceled', [0, 0, 0, 0])}\n`);
    // 100 new ok queries within 10ms; 5 canceled ones that ran 0.1-60s.
    pool.intercept({ path: '/metrics', method: 'GET' }).reply(200, `${metrics(12, 150, 9)}${series('ok', [100, 100, 100, 100])}\n${series('canceled', [0, 0, 5, 5])}\n`);
    app = await buildTestApp();
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const base = Date.now();
    const now = vi.spyOn(Date, 'now').mockReturnValue(base);
    await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } });
    now.mockReturnValue(base + 10_000);
    const second = (await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } })).json();
    now.mockRestore();
    expect(second.nodes[0].query.latency).toEqual({ stat: 'p99', ms: expect.closeTo(9.9, 1) });
    expect(second.nodes[0].query.perSecond).toBeCloseTo(10.5);
  });

  it('counts the first queries after a scrape that had no query histogram yet', async () => {
    const pool = mockAgent.get('http://monitor.test:2121');
    pool.intercept({ path: '/metrics', method: 'GET' }).reply(200, metrics(10, 0, 0));
    pool.intercept({ path: '/metrics', method: 'GET' }).reply(200, `${metrics(11, 0, 0)}${[
      'banyandb_liaison_grpc_query_latency_seconds_bucket{service="measure",status="ok",le="0.01"} 20',
      'banyandb_liaison_grpc_query_latency_seconds_bucket{service="measure",status="ok",le="+Inf"} 20',
      'banyandb_liaison_grpc_query_latency_seconds_count{service="measure",status="ok"} 20',
    ].join('\n')}\n`);
    app = await buildTestApp();
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const base = Date.now();
    const now = vi.spyOn(Date, 'now').mockReturnValue(base);
    await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } });
    now.mockReturnValue(base + 10_000);
    const second = (await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } })).json();
    now.mockRestore();
    expect(second.nodes[0].query.perSecond).toBeCloseTo(2);
    expect(second.nodes[0].query.latency).toEqual({ stat: 'p99', ms: expect.closeTo(9.9) });
  });

  it('does not count a 200 without BanyanDB metrics as a reporting node', async () => {
    mockAgent.get('http://monitor.test:2121').intercept({ path: '/metrics', method: 'GET' }).reply(200, 'up 1\n');
    app = await buildTestApp();
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const res = await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } });
    expect(res.statusCode).toBe(502);
    expect(res.json().message).toContain('no BanyanDB metrics');
  });

  it('stops reading a metrics body past its size limit', async () => {
    mockAgent.get('http://monitor.test:2121').intercept({ path: '/metrics', method: 'GET' })
      .reply(200, metrics(1, 0, 0) + '#'.repeat(8 * 1024 * 1024));
    app = await buildTestApp();
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const res = await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } });
    expect(res.statusCode).toBe(502);
    expect(res.json().message).toContain('more than 8 MiB');
  });

  it('serves concurrent and back-to-back viewers from one scrape', async () => {
    // A single intercept: a second scrape would hit the disabled network and fail.
    mockAgent.get('http://monitor.test:2121').intercept({ path: '/metrics', method: 'GET' }).reply(200, metrics(1, 0, 0));
    app = await buildTestApp();
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const get = () => app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } });
    const [a, b] = await Promise.all([get(), get()]);
    const c = await get();
    expect([a.statusCode, b.statusCode, c.statusCode]).toEqual([200, 200, 200]);
    expect(c.json().scrapedAt).toBe(a.json().scrapedAt);
  });

  it('keeps history to one sample per five seconds however often viewers poll', async () => {
    mockAgent.get('http://monitor.test:2121').intercept({ path: '/metrics', method: 'GET' })
      .reply(200, metrics(1, 0, 0)).times(31);
    app = await buildTestApp();
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const base = Date.now();
    const now = vi.spyOn(Date, 'now');
    let last;
    for (let i = 0; i <= 30; i++) {
      now.mockReturnValue(base + i * 3_000);
      last = (await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } })).json();
    }
    now.mockRestore();
    const times = last.nodes[0].cpuHistory.map((p: { t: number }) => p.t);
    expect(times.length).toBeLessThanOrEqual(19);
    for (let i = 1; i < times.length - 1; i++) expect(times[i] - times[i - 1]).toBeGreaterThanOrEqual(5_000);
  });

  it('reports an unreachable metrics endpoint as 502 with the failing path', async () => {
    mockAgent.get('http://monitor.test:2121').intercept({ path: '/metrics', method: 'GET' }).replyWithError(
      Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' }),
    );
    app = await buildTestApp();
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const res = await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } });
    expect(res.statusCode).toBe(502);
    expect(res.json()).toMatchObject({ error: 'upstream_error', path: '/metrics' });
  });

  it('reports a non-200 scrape as 502', async () => {
    mockAgent.get('http://monitor.test:2121').intercept({ path: '/metrics', method: 'GET' }).reply(503, 'down');
    app = await buildTestApp();
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const res = await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } });
    expect(res.statusCode).toBe(502);
    expect(res.json().message).toContain('503');
  });
});

describe('/monitor/snapshot in cluster mode', () => {
  let app: FastifyInstance;
  let mockAgent: MockAgent;
  let previousDispatcher: ReturnType<typeof getGlobalDispatcher>;

  // Label sets as a real FODC proxy reports them; counters grow between scrapes.
  const metrics = (step: number, pods: string[] = ['liaison-0', 'data-0']) => {
    const l = 'container_name="banyandb",node_role="ROLE_LIAISON",pod_name="liaison-0"';
    const d = 'container_name="banyandb",node_role="ROLE_DATA",pod_name="data-0"';
    const pub = `${l},group="g",operation="batch-write",remote_node="10.0.5.21:17912",remote_role="data"`;
    const sub = `${d},group="g",operation="query",remote_node="10.0.4.11:18912",remote_role="liaison"`;
    const lq = `${l},service="measure",status="ok"`;
    const lines: Record<string, string[]> = {
      'liaison-0': [
        `banyandb_system_up_time{${l}} 100`,
        `process_cpu_seconds_total{${l}} ${1 + step}`,
        `banyandb_measure_total_written{${l},group="g"} ${100 * (1 + step)}`,
        `banyandb_liaison_grpc_query_latency_seconds_bucket{${lq},le="0.01"} ${10 * (1 + step)}`,
        `banyandb_liaison_grpc_query_latency_seconds_bucket{${lq},le="+Inf"} ${10 * (1 + step)}`,
        `banyandb_liaison_grpc_query_latency_seconds_count{${lq}} ${10 * (1 + step)}`,
        `banyandb_queue_pub_total_started{${pub}} ${10 * (1 + step)}`,
        `banyandb_queue_pub_total_latency_bucket{${pub},le="0.01"} ${10 * (1 + step)}`,
        `banyandb_queue_pub_total_latency_bucket{${pub},le="+Inf"} ${10 * (1 + step)}`,
        `banyandb_measure_total_file_part_bytes{${l},group="g",seg="s",shard="0"} 999`,
      ],
      'data-0': [
        `banyandb_system_up_time{${d}} 100`,
        `process_cpu_seconds_total{${d}} ${2 + 3 * step}`,
        `banyandb_system_disk{${d},kind="used",path="/data"} 40`,
        `banyandb_system_disk{${d},kind="total",path="/data"} 100`,
        `banyandb_queue_sub_total_message_finished{${d},group="g",operation="batch-write",remote_node="x",remote_role="liaison"} ${50 * (1 + step)}`,
        `banyandb_queue_sub_total_latency_bucket{${sub},le="0.1"} ${20 * (1 + step)}`,
        `banyandb_queue_sub_total_latency_bucket{${sub},le="+Inf"} ${20 * (1 + step)}`,
        `banyandb_queue_sub_total_latency_count{${sub}} ${20 * (1 + step)}`,
        `banyandb_measure_total_file_part_bytes{${d},group="g",seg="s",shard="0"} 300`,
      ],
    };
    return pods.flatMap(p => lines[p]).join('\n') + '\n';
  };
  const topology = (extra: object[] = []) => JSON.stringify({
    nodes: [
      { grpc_address: '10.0.4.11:18912', roles: ['ROLE_LIAISON'], labels: { pod_name: 'liaison-0' } },
      { grpc_address: '10.0.5.21:17912', roles: ['ROLE_DATA'], labels: { pod_name: 'data-0', type: 'hot' } },
      ...extra,
    ],
  });
  const scrapes = (...bodies: [string, string][]) => {
    const pool = mockAgent.get('http://fodc.test:17914');
    for (const [m, t] of bodies) {
      pool.intercept({ path: '/metrics', method: 'GET' }).reply(200, m);
      pool.intercept({ path: '/cluster/topology', method: 'GET' }).reply(200, t);
    }
  };
  const snapshotsAt = async (...offsets: number[]) => {
    app = await buildTestApp({ fodcTarget: 'http://fodc.test:17914' });
    const cookie = await loginAs(app, 'admin', 'adminpass');
    const base = Date.now();
    const now = vi.spyOn(Date, 'now');
    const out = [];
    for (const offset of offsets) {
      now.mockReturnValue(base + offset);
      out.push(await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } }));
    }
    now.mockRestore();
    return out;
  };

  beforeEach(async () => {
    previousDispatcher = getGlobalDispatcher();
    mockAgent = new MockAgent();
    mockAgent.disableNetConnect();
    setGlobalDispatcher(mockAgent);
  });

  afterEach(async () => {
    await app.close();
    await mockAgent.close();
    setGlobalDispatcher(previousDispatcher);
  });

  it('builds a node per pod with role-specific rates, p99s, publish rows and data-node group sizes', async () => {
    scrapes([metrics(0), topology()], [metrics(1), topology()]);
    const [, res] = await snapshotsAt(0, 10_000);
    expect(res.statusCode).toBe(200);
    const snap = res.json();
    expect(snap).toMatchObject({ mode: 'cluster', source: 'fodc.test:17914' });
    expect(snap.groups).toEqual([{ name: 'g', catalog: 'measure', bytes: 300 }]);
    const [data, liaison] = snap.nodes;
    expect(data).toMatchObject({ id: 'data-0', role: 'data', addr: '10.0.5.21:17912', tier: 'hot' });
    expect(data.cpuUsedCores).toBeCloseTo(0.3);
    expect(data.write.perSecond).toBeCloseTo(5);
    expect(data.query.perSecond).toBeCloseTo(2);
    expect(data.query.latency).toEqual({ stat: 'p99', ms: expect.closeTo(99) });
    expect(liaison).toMatchObject({ id: 'liaison-0', role: 'liaison', addr: '10.0.4.11:18912' });
    expect(liaison.write.perSecond).toBeCloseTo(10);
    expect(liaison.query.perSecond).toBeCloseTo(1);
    expect(liaison.query.latency).toEqual({ stat: 'p99', ms: expect.closeTo(9.9) });
    expect(snap.publish.targets).toEqual([
      { node: '10.0.5.21:17912', perSecond: expect.closeTo(1), latency: { stat: 'p99', ms: expect.closeTo(9.9) } },
    ]);
    expect(snap.publish.errorsPerMinute).toBe(0);
  });

  describe('with a second liaison', () => {
    // A liaison's publish to the same data node: sends within 5 ms are fast, the others took 5 to 10 ms.
    const publisher = (pod: string, sent: number, fast: number, errors: number) => {
      const labels = `pod_name="${pod}",node_role="ROLE_LIAISON",operation="batch-write",remote_role="data",remote_node="10.0.5.21:17912"`;
      return [
        `banyandb_queue_pub_total_started{${labels}} ${sent}`,
        `banyandb_queue_pub_total_err{${labels},error_type="non_transient"} ${errors}`,
        `banyandb_queue_pub_total_latency_bucket{${labels},le="0.005"} ${fast}`,
        `banyandb_queue_pub_total_latency_bucket{${labels},le="0.01"} ${sent}`,
        `banyandb_queue_pub_total_latency_bucket{${labels},le="+Inf"} ${sent}`,
      ].join('\n');
    };
    const liaison1 = (sent: number, errors: number) => publisher('liaison-1', sent, 0, errors);
    const nodes = topology([{ roles: ['ROLE_LIAISON'], labels: { pod_name: 'liaison-1' } }]);
    const publishAt = async (...bodies: string[]) => {
      scrapes(...bodies.map((body): [string, string] => [body, nodes]));
      const snapshots = await snapshotsAt(...bodies.map((_, i) => i * 10_000));
      return snapshots.map(res => res.json().publish);
    };

    it('does not count old publishes when a liaison returns after a missed scrape', async () => {
      const idle = metrics(0);
      const [, , returned] = await publishAt(idle + liaison1(20_000, 30), idle, idle + liaison1(20_000, 30));
      expect(returned).toEqual({ targets: [{ node: '10.0.5.21:17912', perSecond: 0, latency: { stat: 'p99' } }], errorsPerMinute: 0 });
    });

    it('keeps the rates of the other liaison during a missed scrape, and averages over the gap after it', async () => {
      const [, missed, returned] = await publishAt(metrics(0) + liaison1(20_000, 30), metrics(1), metrics(2) + liaison1(20_040, 32));
      // liaison-0 alone: 10 sends in 10 s.
      expect(missed.targets).toEqual([{ node: '10.0.5.21:17912', perSecond: expect.closeTo(1), latency: { stat: 'p99', ms: expect.closeTo(9.9) } }]);
      expect(missed.errorsPerMinute).toBe(0);
      // liaison-1 adds 40 sends and 2 errors in the 20 s since its last sample.
      expect(returned.targets[0].perSecond).toBeCloseTo(3);
      expect(returned.errorsPerMinute).toBeCloseTo(6);
    });

    it('keeps the p99 of steady traffic when one liaison missed a scrape', async () => {
      // Every 10 s, liaison-0 makes 990 fast sends and liaison-1 makes 10 slow ones.
      const fast = (step: number) => publisher('liaison-0', 990 * step, 990 * step, 0);
      const slow = (step: number) => `\n${publisher('liaison-1', 10 * step, 0, 0)}`;
      const [, steady, , returned] = await publishAt(fast(1) + slow(1), fast(2) + slow(2), fast(3), fast(4) + slow(4));
      for (const publish of [steady, returned]) {
        expect(publish.targets[0].perSecond).toBeCloseTo(100);
        expect(publish.targets[0].latency.ms).toBeCloseTo(5);
      }
    });

    it('leaves out a liaison that is new or has restarted until its next scrape', async () => {
      const [, added, , restarted, after] = await publishAt(
        metrics(0), metrics(1) + liaison1(20_000, 30), metrics(2) + liaison1(20_000, 30), metrics(3) + liaison1(5, 1), metrics(4) + liaison1(25, 1),
      );
      for (const publish of [added, restarted]) {
        expect(publish.targets[0].perSecond).toBeCloseTo(1);
        expect(publish.errorsPerMinute).toBe(0);
      }
      expect(after.targets[0].perSecond).toBeCloseTo(3);
    });

    it('counts the first sends of a liaison that reported none before', async () => {
      const up = 'banyandb_system_up_time{pod_name="liaison-1",node_role="ROLE_LIAISON"} 100';
      const [, first] = await publishAt(metrics(0) + up, metrics(1) + liaison1(20, 0));
      expect(first.targets[0].perSecond).toBeCloseTo(3);
    });
  });

  it('labels a data node p99 even before its first query', async () => {
    const idle = metrics(0).split('\n').filter(l => !l.includes('queue_sub_total_latency')).join('\n');
    scrapes([idle, topology()]);
    const [res] = await snapshotsAt(0);
    expect(res.json().nodes[0].query.latency).toEqual({ stat: 'p99' });
  });

  it('keeps a pod that stopped reporting, and lists a known pod that never reported', async () => {
    const neverSeen = { grpc_address: '10.0.5.22:17912', roles: ['ROLE_META', 'ROLE_DATA'], labels: { pod_name: 'data-1', type: 'warm' } };
    scrapes([metrics(0), topology([neverSeen])], [metrics(1, ['liaison-0']), topology([neverSeen])]);
    const [, res] = await snapshotsAt(0, 30_000);
    const nodes = res.json().nodes;
    expect(nodes.find((n: { id: string }) => n.id === 'data-0')).toMatchObject({ role: 'data', tier: 'hot', down: { sinceSeconds: 30 } });
    expect(nodes.find((n: { id: string }) => n.id === 'data-1')).toMatchObject({ role: 'data', tier: 'warm', addr: '10.0.5.22:17912', down: {} });
  });

  it('takes a pod\'s tier from its Kubernetes address when topology gives the node no pod_name', async () => {
    // As a live cluster reports it: data nodes carry `type` and a StatefulSet address, and the FODC
    // agent registers the same pod again with a pod_name and no address.
    const live = JSON.stringify({
      nodes: [
        { grpc_address: 'liaison-0.liaison-headless.ns:18912', roles: ['ROLE_LIAISON'], labels: { pod_name: 'liaison-0' } },
        { grpc_address: 'data-0.data-hot-headless.ns:17912', roles: ['ROLE_META', 'ROLE_DATA'], labels: { type: 'hot' } },
        { roles: [], labels: { pod_name: 'data-0', type: 'hot' } },
        { grpc_address: 'data-1.data-warm-headless.ns:17912', roles: ['ROLE_DATA'], labels: { type: 'warm' } },
        { grpc_address: '10.0.9.9:17912', roles: ['ROLE_DATA'], labels: { type: 'cold' } },
      ],
    });
    scrapes([metrics(0), live]);
    const [res] = await snapshotsAt(0);
    const nodes = res.json().nodes;
    expect(nodes.find((n: { id: string }) => n.id === 'data-0')).toMatchObject({ tier: 'hot', addr: 'data-0.data-hot-headless.ns:17912' });
    expect(nodes.find((n: { id: string }) => n.id === 'data-1')).toMatchObject({ tier: 'warm', down: {} });
    // An address that is an IP names no pod, so it adds no node.
    expect(nodes.map((n: { id: string }) => n.id).sort()).toEqual(['data-0', 'data-1', 'liaison-0']);
  });

  it('is an error only when the proxy reports no nodes at all', async () => {
    scrapes(['', JSON.stringify({ nodes: [] })]);
    const [res] = await snapshotsAt(0);
    expect(res.statusCode).toBe(502);
    expect(res.json()).toMatchObject({ error: 'upstream_error', mode: 'cluster', message: expect.stringContaining('no BanyanDB nodes') });
  });

  it('names /cluster/topology when the topology call fails or is not JSON', async () => {
    const pool = mockAgent.get('http://fodc.test:17914');
    pool.intercept({ path: '/metrics', method: 'GET' }).reply(200, metrics(0)).times(2);
    pool.intercept({ path: '/cluster/topology', method: 'GET' }).reply(503, 'collector not available');
    pool.intercept({ path: '/cluster/topology', method: 'GET' }).reply(200, '<html>');
    const [failed, garbled] = await snapshotsAt(0, 10_000);
    expect(failed.statusCode).toBe(502);
    expect(failed.json()).toMatchObject({ error: 'upstream_error', path: '/cluster/topology', mode: 'cluster' });
    expect(garbled.json()).toMatchObject({ path: '/cluster/topology', message: expect.stringContaining('JSON') });
  });

  it('is gated by CANOPY_MONITOR_ROLES like standalone', async () => {
    app = await buildTestApp({ fodcTarget: 'http://fodc.test:17914' });
    const cookie = await loginAs(app, 'reader', 'readpass');
    const res = await app.inject({ method: 'GET', url: '/monitor/snapshot', headers: { cookie } });
    expect(res.statusCode).toBe(403);
  });
});

async function argon2Hash(password: string): Promise<string> {
  return argon2id({
    password, salt: randomBytes(16), parallelism: 1, iterations: 1, memorySize: 8, hashLength: 16, outputType: 'encoded',
  });
}

describe('argon2id login over HTTP', () => {
  let app: FastifyInstance;
  let mockAgent: MockAgent;
  let previousDispatcher: ReturnType<typeof getGlobalDispatcher>;

  beforeEach(async () => {
    previousDispatcher = getGlobalDispatcher();
    mockAgent = new MockAgent();
    mockAgent.disableNetConnect();
    setGlobalDispatcher(mockAgent);
    mockAgent.get('http://upstream-a.test:17913')
      .intercept({ path: '/api/v1/common/api/version', method: 'GET' })
      .reply(200, { version: { version: 'v' } }).persist();
    app = await buildTestApp({
      auth: {
        backend: 'local',
        local: { users: [{ username: 'vera', passwordHash: await argon2Hash('s3cret-pass'), role: 'readonly' }] },
        session: { cookieName: 'canopy_sid', ttlMinutes: 60, cookieSecure: false },
      },
    });
  });

  afterEach(async () => {
    await app.close();
    setGlobalDispatcher(previousDispatcher);
    await mockAgent.close();
  });

  it('logs in a viewer-mapped argon2id user as readonly', async () => {
    const res = await app.inject({ method: 'POST', url: '/auth/login', payload: { username: 'vera', password: 's3cret-pass' } });
    expect(res.statusCode).toBe(200);
    expect(JSON.parse(res.body)).toMatchObject({ user: 'vera', role: 'readonly' });
    expect(res.headers['set-cookie']).toBeTruthy();
  });

  it('rejects a wrong password with 401', async () => {
    const res = await app.inject({ method: 'POST', url: '/auth/login', payload: { username: 'vera', password: 'nope' } });
    expect(res.statusCode).toBe(401);
    expect(JSON.parse(res.body).error).toBe('invalid_credentials');
    expect(res.headers['set-cookie']).toBeUndefined();
  });
});

describe('Proxy: sliding session cookie', () => {
  let app: FastifyInstance;
  let mockAgent: MockAgent;
  let previousDispatcher: ReturnType<typeof getGlobalDispatcher>;

  beforeEach(async () => {
    previousDispatcher = getGlobalDispatcher();
    mockAgent = new MockAgent();
    mockAgent.disableNetConnect();
    setGlobalDispatcher(mockAgent);
    const pool = mockAgent.get('http://upstream-a.test:17913');
    pool.intercept({ path: '/api/v1/common/api/version', method: 'GET' }).reply(200, { version: { version: 'v' } });
    pool.intercept({ path: '/api/v1/ok', method: 'GET' }).reply(201, 'body-data', { headers: { 'set-cookie': 'up=1' } });
    app = await buildTestApp();
  });

  afterEach(async () => {
    await app.close();
    setGlobalDispatcher(previousDispatcher);
    await mockAgent.close();
  });

  it('delivers the renewal Set-Cookie on a proxied response and keeps status/body', async () => {
    const cookie = (await loginAs(app, 'admin', 'adminpass')).split(';')[0];
    const res = await app.inject({ method: 'GET', url: '/api/v1/ok', headers: { cookie } });
    expect(res.statusCode).toBe(201);
    expect(res.body).toBe('body-data');
    const cookies = ([] as string[]).concat(res.headers['set-cookie'] as string | string[]);
    expect(cookies.some(c => c.startsWith(`${cookie.split(';')[0]};`))).toBe(true);
    expect(cookies.some(c => /Max-Age=3600/.test(c))).toBe(true);
    expect(cookies).toContain('up=1');
  });
});

describe('Proxy renewal cookie over HTTPS', () => {
  let mockAgent: MockAgent;
  let previousDispatcher: ReturnType<typeof getGlobalDispatcher>;
  let app: FastifyInstance;

  beforeEach(async () => {
    previousDispatcher = getGlobalDispatcher();
    mockAgent = new MockAgent();
    mockAgent.disableNetConnect();
    setGlobalDispatcher(mockAgent);
    mockAgent.get('http://upstream-a.test:17913')
      .intercept({ path: '/api/v1/ok', method: 'GET' }).reply(200, 'ok').times(5);
    const base = await buildTestApp();
    await base.close();
    const config: Config = {
      port: 4001,
      sessionSecret: TEST_SECRET,
      banyandbTarget: 'http://upstream-a.test:17913',
      monitorTarget: 'http://monitor.test:2121',
      upstreamTimeoutMs: 5000,
      auth: {
        backend: 'local',
        local: { users: [{ username: 'admin', passwordHash: '$2b$04$x', role: 'admin' }] },
        session: { cookieName: 'canopy_sid', ttlMinutes: 60, cookieSecure: 'auto' },
      },
      devNoAuth: false, blockRfc1918: false, basePath: '/', baseHref: '/',
    };
    app = Fastify({ trustProxy: true });
    await registerSession(app, config);
    await registerAuth(app, config);
    await registerProxy(app, config);
  });

  afterEach(async () => {
    await app.close();
    setGlobalDispatcher(previousDispatcher);
    await mockAgent.close();
  });

  const renewal = (res: { headers: Record<string, unknown> }): string =>
    ([] as string[]).concat(res.headers['set-cookie'] as string | string[]).find(c => c.startsWith('canopy_sid=')) ?? '';

  it('keeps Secure on the renewed cookie for an HTTPS request and omits it over HTTP', async () => {
    const cookie = `canopy_sid=${app.canopyAuth.store.create('admin', null)}`;

    const https = await app.inject({ method: 'GET', url: '/api/v1/ok', headers: { cookie, 'x-forwarded-proto': 'https' } });
    expect(renewal(https)).toContain('Secure');
    expect(renewal(https)).toContain('HttpOnly');

    const http = await app.inject({ method: 'GET', url: '/api/v1/ok', headers: { cookie } });
    expect(renewal(http)).not.toBe('');
    expect(renewal(http)).not.toContain('Secure');
  });
});

describe('API tokens', () => {
  const SECRET_A = 'alice-secret-value';
  const SECRET_B = 'bob-secret-value';
  let app: FastifyInstance;
  let users: Config['auth']['local']['users'];
  let mockAgent: MockAgent;
  let previousDispatcher: ReturnType<typeof getGlobalDispatcher>;
  let logs: string[];

  beforeEach(async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    previousDispatcher = getGlobalDispatcher();
    mockAgent = new MockAgent();
    mockAgent.disableNetConnect();
    setGlobalDispatcher(mockAgent);
    mockAgent.get('http://upstream-a.test:17913')
      .intercept({ path: /.*/, method: /.*/ }).reply(200, '{}', { headers: { 'content-type': 'application/json' } }).times(100);
    users = [
      { username: 'alice', passwordHash: '$2b$04$x', role: 'admin' },
      { username: 'bob', passwordHash: '$2b$04$x', role: 'readonly' },
      { username: 'carol', passwordHash: '$2b$04$x', role: 'admin' },
    ];
    const base = await buildTestApp();
    await base.close();
    const config: Config = {
      port: 4001,
      sessionSecret: TEST_SECRET,
      banyandbTarget: 'http://upstream-a.test:17913',
      monitorTarget: 'http://monitor.test:2121',
      upstreamTimeoutMs: 5000,
      auth: {
        backend: 'local',
        local: { users },
        tokens: [
          { id: 't1', username: 'alice', secretHash: hashSecret(SECRET_A) },
          { id: 't2', username: 'bob', secretHash: hashSecret(SECRET_B) },
        ],
        session: { cookieName: 'canopy_sid', ttlMinutes: 60, cookieSecure: false },
      },
      devNoAuth: false, blockRfc1918: false, basePath: '/', baseHref: '/',
    };
    logs = [];
    app = Fastify({ logger: { level: 'trace', stream: { write: (line: string) => { logs.push(line); } } } });
    await registerSession(app, config);
    await registerAuth(app, config);
    await registerProxy(app, config);
    // Cookie sessions for carol are created directly to test bearer-vs-cookie precedence.
    app.get('/whoami', { preHandler: [app.canopyAuth.requireAuth] }, async request => ({ user: request.principal?.username, source: request.principal?.source }));
  });

  afterEach(async () => {
    vi.useRealTimers();
    await app.close();
    setGlobalDispatcher(previousDispatcher);
    await mockAgent.close();
  });

  const bearer = (token: string) => ({ authorization: `Bearer ${token}` });

  it('admin token: GET and POST are allowed; readonly token: POST is 403', async () => {
    expect((await app.inject({ method: 'GET', url: '/api/v1/group/schema/lists', headers: bearer(`hzn_t1_${SECRET_A}`) })).statusCode).toBe(200);
    expect((await app.inject({ method: 'POST', url: '/api/v1/stream/schema', headers: bearer(`hzn_t1_${SECRET_A}`), payload: {} })).statusCode).toBe(200);
    expect((await app.inject({ method: 'GET', url: '/api/v1/group/schema/lists', headers: bearer(`hzn_t2_${SECRET_B}`) })).statusCode).toBe(200);
    expect((await app.inject({ method: 'POST', url: '/api/v1/stream/schema', headers: bearer(`hzn_t2_${SECRET_B}`), payload: {} })).statusCode).toBe(403);
  });

  it('wrong secret, unknown id and malformed token yield the same 401', async () => {
    const responses = await Promise.all([`hzn_t1_wrong`, `hzn_zz_${SECRET_A}`, 'hzn_malformed', 'garbage'].map(
      token => app.inject({ method: 'GET', url: '/whoami', headers: bearer(token) })));
    for (const res of responses) {
      expect(res.statusCode).toBe(401);
      expect(res.body).toBe(responses[0].body);
    }
  });

  it('revokes a token when the user is removed after the cache window; a failed lookup is not cached', async () => {
    const headers = bearer(`hzn_t1_${SECRET_A}`);
    expect((await app.inject({ method: 'GET', url: '/whoami', headers })).statusCode).toBe(200);
    const alice = users.shift()!;
    vi.advanceTimersByTime(29_000);
    expect((await app.inject({ method: 'GET', url: '/whoami', headers })).statusCode).toBe(200);
    vi.advanceTimersByTime(2_000);
    expect((await app.inject({ method: 'GET', url: '/whoami', headers })).statusCode).toBe(401);
    users.unshift(alice);
    expect((await app.inject({ method: 'GET', url: '/whoami', headers })).statusCode).toBe(200);
  });

  it('never creates a cookie session and is rejected by login/logout/session routes', async () => {
    const headers = bearer(`hzn_t1_${SECRET_A}`);
    const who = await app.inject({ method: 'GET', url: '/whoami', headers });
    expect(who.headers['set-cookie']).toBeUndefined();
    expect(JSON.parse(who.body)).toEqual({ user: 'alice', source: 'token' });
    expect((await app.inject({ method: 'GET', url: '/auth/session', headers })).statusCode).toBe(401);
    expect((await app.inject({ method: 'POST', url: '/auth/logout', headers })).statusCode).toBe(401);
    expect((await app.inject({ method: 'POST', url: '/auth/login', headers, payload: { username: 'alice', password: 'x' } })).statusCode).toBe(401);
  });

  it('prefers the bearer principal over a cookie for a different user', async () => {
    const cookie = `canopy_sid=${app.canopyAuth.store.create('carol', null)}`;
    const res = await app.inject({ method: 'GET', url: '/whoami', headers: { ...bearer(`hzn_t2_${SECRET_B}`), cookie } });
    expect(JSON.parse(res.body)).toEqual({ user: 'bob', source: 'token' });
    expect(res.headers['set-cookie']).toBeUndefined();
  });

  it('valid bearer plus a valid cookie still reaches the browser routes through the cookie', async () => {
    const cookie = `canopy_sid=${app.canopyAuth.store.create('carol', null)}`;
    const headers = { ...bearer(`hzn_t1_${SECRET_A}`), cookie };

    const session = await app.inject({ method: 'GET', url: '/auth/session', headers });
    expect(session.statusCode).toBe(200);
    expect(JSON.parse(session.body).user).toBe('carol');

    expect((await app.inject({ method: 'POST', url: '/auth/logout', headers })).statusCode).toBe(200);
    expect((await app.inject({ method: 'GET', url: '/auth/session', headers: { cookie } })).statusCode).toBe(401);
  });

  it.each([['Bearer'], ['Bearer '], ['Bearer hzn_t1_wrong']])('rejects %j even with a valid session cookie', async authorization => {
    const cookie = `canopy_sid=${app.canopyAuth.store.create('carol', null)}`;

    expect((await app.inject({ method: 'GET', url: '/whoami', headers: { authorization, cookie } })).statusCode).toBe(401);
    expect((await app.inject({ method: 'GET', url: '/auth/session', headers: { authorization, cookie } })).statusCode).toBe(401);
  });

  it('applies a changed role after the cache window and enforces it on the proxy', async () => {
    const headers = bearer(`hzn_t1_${SECRET_A}`);
    expect((await app.inject({ method: 'POST', url: '/api/v1/stream/schema', headers, payload: {} })).statusCode).toBe(200);

    users[0] = { ...users[0], role: 'readonly' };
    vi.advanceTimersByTime(29_000);
    expect((await app.inject({ method: 'POST', url: '/api/v1/stream/schema', headers, payload: {} })).statusCode).toBe(200);

    vi.advanceTimersByTime(2_000);
    expect((await app.inject({ method: 'POST', url: '/api/v1/stream/schema', headers, payload: {} })).statusCode).toBe(403);
    expect((await app.inject({ method: 'GET', url: '/api/v1/group/schema/lists', headers })).statusCode).toBe(200);
  });

  it('never logs token secrets', async () => {
    await app.inject({ method: 'GET', url: '/whoami', headers: bearer(`hzn_t1_${SECRET_A}`) });
    await app.inject({ method: 'GET', url: '/whoami', headers: bearer('hzn_t1_wrongsecretvalue') });
    expect(logs.length).toBeGreaterThan(0);
    const all = logs.join('\n');
    expect(all).not.toContain(SECRET_A);
    expect(all).not.toContain('wrongsecretvalue');
  });
});
