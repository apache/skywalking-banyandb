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

import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { CallToolResultSchema } from '@modelcontextprotocol/sdk/types.js';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { BanyanDBClient } from '../client/index.js';
import { validateBydbQLSyntax } from '../query/parse-validator.js';
import { createMcpServer } from './mcp.js';

vi.mock('../query/parse-validator.js', () => ({ validateBydbQLSyntax: vi.fn() }));

describe('BydbQL tools and prompt', () => {
  const db = new BanyanDBClient('localhost:17900');
  let client: Client;

  beforeEach(async () => {
    const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
    client = new Client({ name: 'test', version: '1' });
    await createMcpServer(db).connect(serverTransport);
    await client.connect(clientTransport);
  });

  afterEach(async () => {
    await client.close();
    vi.restoreAllMocks();
    vi.resetAllMocks();
  });

  async function callTool(name: string, args: Record<string, unknown>) {
    const result = CallToolResultSchema.parse(await client.callTool({ name, arguments: args }));
    const first = result.content[0];
    if (first.type !== 'text') throw new Error('Expected a text tool response');
    return first.text;
  }

  it('serves the same scalar guidance through both prompt entry points', async () => {
    vi.spyOn(db, 'listGroups').mockResolvedValue([]);
    const args = { description: 'Round average latency by hour', resource_type: 'measure' };
    const toolPrompt = await callTool('get_generate_bydbql_prompt', args);
    const prompt = await client.getPrompt({ name: 'generate_BydbQL', arguments: args });
    expect(prompt.messages[0].content).toEqual({ type: 'text', text: toolPrompt });
    expect(toolPrompt).toContain('DATE_TRUNC');
  });

  it('returns parse-only results for calls that require binding without executing the query', async () => {
    const query = vi.spyOn(db, 'query').mockResolvedValue('');
    const BydbQL = "SELECT ABS() FROM g.m TIME > '-1h'";
    const parsed = { valid: true, syntaxOnly: true, queryType: 'MEASURE', message: 'valid BydbQL syntax' };
    vi.mocked(validateBydbQLSyntax).mockResolvedValue(parsed);
    expect(JSON.parse(await callTool('validate_bydbql', { BydbQL }))).toEqual(parsed);
    expect(validateBydbQLSyntax).toHaveBeenCalledWith(BydbQL);
    expect(query).not.toHaveBeenCalled();
  });

  it('rejects multiple statements before invoking the parser', async () => {
    const BydbQL = 'SELECT ABS(v) FROM g.m; SELECT v FROM g.m';
    expect(JSON.parse(await callTool('validate_bydbql', { BydbQL }))).toMatchObject({ valid: false, syntaxOnly: true });
    expect(validateBydbQLSyntax).not.toHaveBeenCalled();
  });

  it('passes scalar options and time bounds to the server in textual order', async () => {
    const query = vi.spyOn(db, 'query').mockResolvedValue('results');
    const BydbQL = 'SELECT DATE_TRUNC(?, time, ?) AS bucket, ROUND(v, ?) AS value FROM g.m TIME > ?';
    const params = [
      { type: 'str', value: 'hour' },
      { type: 'str', value: 'Asia/Shanghai' },
      { type: 'int', value: 2 },
      { type: 'str', value: '-1d' },
    ];
    await callTool('list_resources_bydbql', { BydbQL, params });
    expect(query).toHaveBeenCalledWith(BydbQL, [
      { str: { value: 'hour' } },
      { str: { value: 'Asia/Shanghai' } },
      { int: { value: '2' } },
      { str: { value: '-1d' } },
    ]);
    expect(validateBydbQLSyntax).not.toHaveBeenCalled();
  });
});
