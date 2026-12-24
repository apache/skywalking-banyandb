# Unary and streamed measure queries

go1.27.5, revision v0.11.0-264-ge4d60a093-dirty, 4 CPUs and 6g memory for all processes, 10 repetitions.

| Data points | Case | Mode | OK/failed/wrong | Rows | First p50/p95 ms | Completion p50/p95/p99 ms | Queries/s | Rows/s | Chunks | Payload MiB |
| ---: | --- | --- | --- | ---: | --- | --- | ---: | ---: | ---: | ---: |
| 1000000 | full_memory | streaming | 30/0/0 | 1000000 | 42.53/54.03 | 4102.97/5324.19/n/a | 0.2 | 245658 | 977 | 107.3 |
| 1000000 | window_100 | unary | 3704/0/0 | 100 | 27.01/31.88 | 27.20/32.08/34.84 | 37.0 | 3697 | 1 | 0.0 |
| 1000000 | window_100 | streaming | 3707/0/0 | 100 | 26.93/32.06 | 27.09/32.21/35.06 | 36.8 | 3684 | 1 | 0.0 |
| 1000000 | full | unary | 0/1625/0 | 1000000 | NaN/NaN | NaN/NaN/n/a | 0.0 | 0 | 0 | 0.0 |
| 1000000 | full | streaming | 30/0/0 | 1000000 | 41.07/49.81 | 4165.37/4378.00/n/a | 0.2 | 240651 | 977 | 107.3 |
| 1000000 | buckets | unary | 305/0/0 | 1600 | 325.83/406.26 | 327.18/407.42/n/a | 3.0 | 4845 | 1 | 0.1 |
| 1000000 | buckets | streaming | 302/0/0 | 1600 | 133.46/144.25 | 328.49/435.22/n/a | 3.1 | 4887 | 3 | 0.1 |
| 1000000 | buckets_slow_node | unary | 73/0/0 | 1600 | 1459.57/1623.83 | 1461.19/1626.15/n/a | 0.7 | 1106 | 1 | 0.1 |
| 1000000 | buckets_slow_node | streaming | 74/0/0 | 1600 | 222.41/261.59 | 1423.84/1661.66/n/a | 0.7 | 1115 | 11 | 0.1 |

## Paired ratios, streamed over unary

Geometric mean of the repetitions [95% confidence interval]. The completion gate is at most 1.10 and the throughput gate at least 0.90, both for the whole interval.

| Data points | Case | First result | Completion | Gate | Throughput | Gate |
| ---: | --- | --- | --- | --- | --- | --- |
| 1000000 | window_100 | 1.00 [0.98, 1.02] | 1.00 [0.97, 1.02] | pass | 1.00 [0.98, 1.03] | pass |
| 1000000 | full | no pair: unary failed with `ResourceExhausted: rpc error: code = ResourceExhausted desc = fail to execute query: query memory pool exhausted: per_query_limit (limit 50331648 bytes, used 49285504, requested 2` | | | | |
| 1000000 | buckets | 0.40 [0.39, 0.42] | 1.00 [0.98, 1.03] | pass | 0.99 [0.96, 1.02] | pass |
| 1000000 | buckets_slow_node | 0.16 [0.15, 0.16] | 0.99 [0.97, 1.01] | pass | 1.00 [0.98, 1.02] | pass |

## Resources by role

Median of the repetitions. Memory is the peak RSS, with its growth over the RSS before the first query in brackets. Allocated is what the Go heap of the role allocated per query: both data nodes together, the liaison and the client.

| Data points | Case | Mode | Data node CPU ms/query | Liaison CPU ms/query | Client CPU ms/query | Largest data node MiB | Liaison MiB | Client MiB | Allocated MiB/query data/liaison/client |
| ---: | --- | --- | ---: | ---: | ---: | --- | --- | --- | --- |
| 1000000 | full_memory | streaming | 1736.7 | 6290.0 | 6006.7 | 113 (+44) | 125 (+36) | 72 (+11) | 232.4/1713.4/1517.4 |
| 1000000 | window_100 | unary | 72.5 | 3.1 | 1.5 | 107 (+39) | 96 (+10) | 72 (+11) | 18.2/0.3/0.2 |
| 1000000 | window_100 | streaming | 72.7 | 3.6 | 1.7 | 108 (+39) | 94 (+8) | 72 (+11) | 18.2/0.3/0.2 |
| 1000000 | full | streaming | 1806.7 | 6353.3 | 6186.7 | 115 (+45) | 124 (+32) | 74 (+13) | 223.3/1712.9/1515.6 |
| 1000000 | buckets | unary | 740.6 | 66.0 | 10.6 | 102 (+34) | 93 (+4) | 78 (+17) | 69.2/7.0/2.7 |
| 1000000 | buckets | streaming | 748.1 | 73.4 | 13.0 | 104 (+35) | 89 (+5) | 74 (+13) | 69.2/6.7/2.4 |
| 1000000 | buckets_slow_node | unary | 837.1 | 82.9 | 41.2 | 103 (+35) | 91 (+2) | 77 (+16) | 69.4/7.2/6.3 |
| 1000000 | buckets_slow_node | streaming | 835.7 | 92.5 | 46.3 | 101 (+33) | 89 (+0) | 74 (+14) | 70.3/6.8/5.9 |

## Memory growth of a full streamed scan

Peak RSS of the first query of the servers over their RSS before it, as a ratio to the same at 100000 data points [95% confidence interval]. It is not a gate; the large scan is. The last column compares the whole interval with 1.20, its earlier limit.

| Data points | Role | Growth MiB at 100000 | Growth MiB | Ratio | At most 1.20 |
| ---: | --- | ---: | ---: | --- | --- |
| 1000000 | data-0 | NaN | NaN | NaN [NaN, NaN] | inconclusive |
| 1000000 | data-1 | NaN | NaN | NaN [NaN, NaN] | inconclusive |
| 1000000 | liaison | NaN | NaN | NaN [NaN, NaN] | inconclusive |
| 1000000 | client | NaN | NaN | NaN [NaN, NaN] | inconclusive |
