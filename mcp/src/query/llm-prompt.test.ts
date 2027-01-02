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

import { describe, expect, it } from 'vitest';

import { generateBydbQL } from './llm-prompt.js';

describe('Measure SELECT prompt', () => {
  const prompt = generateBydbQL('Group latency by hour', { resource_type: 'measure' });

  it('lists all scalar functions and their aliases', () => {
    const names = [
      'ABS',
      'CEIL',
      'CEILING',
      'FLOOR',
      'ROUND',
      'POWER',
      'POW',
      'SQRT',
      'LOWER',
      'UPPER',
      'LENGTH',
      'TRIM',
      'SUBSTR',
      'CONCAT',
      'DATE_TRUNC',
      'DATE_PART',
      'TZ',
    ];
    for (const name of names) {
      expect(prompt).toMatch(new RegExp(`\\b${name}\\b`));
    }
  });

  it('keeps computed ordering independent of indexes and separates SHOW TOP aggregation', () => {
    expect(prompt).toContain('AGGREGATE BY only with SHOW TOP');
    expect(prompt).toContain('GROUP BY 1 ORDER BY mean_latency DESC');
    expect(prompt).toContain('keep requested output aliases and expressions even without an index');
    expect(prompt).not.toContain('[AGGREGATE BY clause]');
  });

  it('shows bounded time queries and positional scalar options', () => {
    expect(prompt).toContain('TIME clause or direct WHERE time bounds');
    expect(prompt).toContain('bound scalar string parameters or NULL');
    expect(prompt).toContain("DATE_TRUNC('hour', time, ?) AS bucket");
    expect(prompt).toContain('TIME > ? GROUP BY 1 ORDER BY bucket');
  });
});
