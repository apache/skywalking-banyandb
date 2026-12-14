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

export interface Sample {
  readonly name: string;
  readonly labels: Readonly<Record<string, string>>;
  readonly value: number;
}

const SAMPLE = /^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+(\S+)/;
const LABEL = /([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"/g;
const UNESCAPE: Readonly<Record<string, string>> = { n: '\n', '\\': '\\', '"': '"' };

/** Parses the Prometheus text exposition format, skipping comments and lines it cannot read. */
export function parsePrometheusText(text: string): Sample[] {
  const samples: Sample[] = [];
  for (const raw of text.split('\n')) {
    const line = raw.trim();
    if (line === '' || line.startsWith('#')) continue;
    const match = SAMPLE.exec(line);
    if (!match) continue;
    const value = Number(match[3].replace(/^\+?Inf$/, 'Infinity').replace(/^-Inf$/, '-Infinity'));
    if (Number.isNaN(value) && match[3] !== 'NaN') continue;
    const labels: Record<string, string> = {};
    for (const [, key, val] of (match[2] ?? '').matchAll(LABEL)) {
      labels[key] = val.replace(/\\(.)/g, (_, c: string) => UNESCAPE[c] ?? c);
    }
    samples.push({ name: match[1], labels, value });
  }
  return samples;
}

/** Sums every sample of a metric whose labels include all of `match`; undefined when none exist. */
export function sumOf(samples: readonly Sample[], name: string, match: Readonly<Record<string, string>> = {}): number | undefined {
  let total: number | undefined;
  for (const s of samples) {
    if (s.name !== name || !matches(s, match)) continue;
    total = (total ?? 0) + s.value;
  }
  return total;
}

/** The most distinct upper bounds bucketsOf keeps; BanyanDB's histograms have about a dozen. */
export const MAX_BUCKETS = 64;

const matches = (s: Sample, match: Readonly<Record<string, string>>) => Object.entries(match).every(([k, v]) => s.labels[k] === v);

/**
 * Cumulative bucket counts by upper bound, summed over every series of `name`_bucket whose labels
 * include all of `match`, except those whose labels include all of `except`. A histogram with more
 * than MAX_BUCKETS distinct bounds is not one BanyanDB exposes and comes back empty, so a scrape
 * cannot grow what is retained.
 */
export function bucketsOf(
  samples: readonly Sample[],
  name: string,
  except: Readonly<Record<string, string>> = {},
  match: Readonly<Record<string, string>> = {},
): Map<number, number> {
  const buckets = new Map<number, number>();
  const hasExcept = Object.keys(except).length > 0;
  for (const s of samples) {
    if (s.name !== `${name}_bucket` || !matches(s, match) || (hasExcept && matches(s, except))) continue;
    const le = Number(s.labels.le === '+Inf' ? Infinity : s.labels.le);
    if (Number.isNaN(le)) continue;
    buckets.set(le, (buckets.get(le) ?? 0) + s.value);
    if (buckets.size > MAX_BUCKETS) return new Map();
  }
  return buckets;
}

/**
 * The q-quantile of the observations made between two scrapes of a histogram, interpolated
 * inside the bucket like PromQL's histogram_quantile. A quantile in the +Inf bucket is the
 * highest finite bound, as in PromQL. Undefined when nothing was observed or the histogram was reset.
 */
export function quantileBetween(prev: ReadonlyMap<number, number>, cur: ReadonlyMap<number, number>, q: number): number | undefined {
  const bounds = [...cur.keys()].sort((a, b) => a - b);
  const counts = bounds.map(le => cur.get(le)! - (prev.get(le) ?? 0));
  const total = counts[counts.length - 1];
  if (!bounds.length || bounds[bounds.length - 1] !== Infinity || !(total > 0) || counts.some(c => c < 0)) return undefined;
  const rank = q * total;
  const i = counts.findIndex(c => c >= rank);
  if (bounds[i] === Infinity) return bounds.length > 1 ? bounds[bounds.length - 2] : undefined;
  const lower = i === 0 ? 0 : bounds[i - 1];
  const below = i === 0 ? 0 : counts[i - 1];
  return lower + (bounds[i] - lower) * ((rank - below) / (counts[i] - below || 1));
}
