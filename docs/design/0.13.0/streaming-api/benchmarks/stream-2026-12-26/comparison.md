# Unary and streamed stream queries

go1.27.5, revision c309059c556ce0a469c32f08fa3f8f118c2166d8, 4 CPUs and 6g memory for all processes, 3 repetitions.

| Elements | Case | Mode | OK/failed/wrong | Rows | First p50/p95 ms | Completion p50/p95/p99 ms | Queries/s | Rows/s | Chunks | Payload MiB |
| ---: | --- | --- | --- | ---: | --- | --- | ---: | ---: | ---: | ---: |
| 10000 | full_memory | streaming | 125/0/0 | 10000 | 75.31/92.61 | 120.20/143.62/n/a | 8.6 | 85918 | 3 | 1.2 |
| 10000 | window_100 | unary | 1200/0/0 | 100 | 6.41/10.09 | 6.62/10.32/11.87 | 147.1 | 14715 | 1 | 0.0 |
| 10000 | window_100 | streaming | 1200/0/0 | 100 | 6.57/10.03 | 6.82/10.32/11.55 | 136.8 | 13681 | 1 | 0.0 |
| 10000 | full | unary | 105/0/0 | 10000 | 125.36/152.51 | 142.60/173.41/n/a | 6.9 | 69375 | 1 | 1.2 |
| 10000 | full | streaming | 128/0/0 | 10000 | 74.21/86.97 | 117.83/136.40/n/a | 8.2 | 81554 | 3 | 1.2 |
| 10000 | dedup_window | unary | 101/0/0 | 10000 | 133.05/152.20 | 150.38/171.80/n/a | 6.6 | 65692 | 1 | 1.2 |
| 10000 | dedup_window | streaming | 132/0/0 | 10000 | 70.49/83.75 | 113.41/132.23/n/a | 8.7 | 87050 | 3 | 1.2 |
| 10000 | index_filter_SORT_ASC | unary | 153/0/0 | 2500 | 93.89/107.92 | 98.70/112.99/n/a | 10.1 | 25212 | 1 | 0.3 |
| 10000 | index_filter_SORT_ASC | streaming | 135/0/0 | 2500 | 105.69/125.32 | 110.56/130.12/n/a | 8.9 | 22360 | 1 | 0.3 |
| 10000 | index_filter_SORT_DESC | unary | 142/0/0 | 2500 | 99.73/122.41 | 104.42/126.14/n/a | 9.6 | 24050 | 1 | 0.3 |
| 10000 | index_filter_SORT_DESC | streaming | 145/0/0 | 2500 | 96.81/115.95 | 101.40/120.46/n/a | 9.6 | 23942 | 1 | 0.3 |
| 100000 | full_memory | streaming | 12/0/0 | 100000 | 125.80/165.31 | 1373.60/1477.60/n/a | 0.7 | 71691 | 25 | 12.3 |
| 100000 | window_100 | unary | 595/0/0 | 100 | 24.81/30.48 | 24.98/30.79/n/a | 39.4 | 3944 | 1 | 0.0 |
| 100000 | window_100 | streaming | 592/0/0 | 100 | 24.89/30.83 | 25.10/31.05/n/a | 40.0 | 3998 | 1 | 0.0 |
| 100000 | full | unary | 9/0/0 | 100000 | 1900.61/1926.06 | 2062.15/2085.97/n/a | 0.5 | 48750 | 1 | 12.3 |
| 100000 | full | streaming | 12/0/0 | 100000 | 118.64/134.35 | 1391.00/1529.83/n/a | 0.7 | 68436 | 25 | 12.3 |
| 100000 | dedup_window | unary | 9/0/0 | 100000 | 1919.77/2004.01 | 2080.41/2163.80/n/a | 0.5 | 48824 | 1 | 12.3 |
| 100000 | dedup_window | streaming | 12/0/0 | 100000 | 122.33/147.85 | 1389.35/1517.75/n/a | 0.7 | 71744 | 25 | 12.3 |
| 100000 | index_filter_SORT_ASC | unary | 15/0/0 | 25000 | 1134.48/1221.90 | 1175.55/1272.14/n/a | 0.9 | 21379 | 1 | 3.1 |
| 100000 | index_filter_SORT_ASC | streaming | 15/0/0 | 25000 | 405.59/436.95 | 1018.82/1066.63/n/a | 1.0 | 24738 | 7 | 3.1 |
| 100000 | index_filter_SORT_DESC | unary | 15/0/0 | 25000 | 1175.64/1200.26 | 1216.30/1241.86/n/a | 0.8 | 20745 | 1 | 3.1 |
| 100000 | index_filter_SORT_DESC | streaming | 16/0/0 | 25000 | 339.96/372.97 | 999.34/1053.85/n/a | 1.0 | 24999 | 7 | 3.1 |

## Paired ratios, streamed over unary

Geometric mean of the repetitions [95% confidence interval]. The completion gate is at most 1.10 and the throughput gate at least 0.90, both for the whole interval.

| Elements | Case | First result | Completion | Gate | Throughput | Gate |
| ---: | --- | --- | --- | --- | --- | --- |
| 10000 | window_100 | 1.02 [0.90, 1.14] | 1.02 [0.90, 1.15] | inconclusive | 0.99 [0.87, 1.12] | inconclusive |
| 10000 | full | 0.59 [0.50, 0.69] | 0.83 [0.70, 0.98] | pass | 1.23 [1.03, 1.46] | pass |
| 10000 | dedup_window | 0.53 [0.45, 0.64] | 0.76 [0.64, 0.90] | pass | 1.32 [1.13, 1.54] | pass |
| 10000 | index_filter_SORT_ASC | 1.14 [0.99, 1.31] | 1.13 [0.98, 1.31] | inconclusive | 0.89 [0.78, 1.01] | inconclusive |
| 10000 | index_filter_SORT_DESC | 0.97 [0.86, 1.09] | 0.97 [0.86, 1.10] | pass | 1.03 [0.89, 1.18] | inconclusive |
| 100000 | window_100 | 1.01 [0.91, 1.11] | 1.01 [0.91, 1.12] | inconclusive | 0.99 [0.89, 1.11] | inconclusive |
| 100000 | full | 0.06 [0.05, 0.07] | 0.70 [0.54, 0.90] | pass | 1.44 [1.18, 1.77] | pass |
| 100000 | dedup_window | 0.06 [0.06, 0.07] | 0.67 [0.54, 0.83] | pass | 1.48 [1.24, 1.78] | pass |
| 100000 | index_filter_SORT_ASC | 0.36 [0.29, 0.43] | 0.86 [0.73, 1.02] | pass | 1.16 [1.05, 1.30] | pass |
| 100000 | index_filter_SORT_DESC | 0.29 [0.26, 0.33] | 0.82 [0.74, 0.91] | pass | 1.21 [1.14, 1.29] | pass |

## Resources by role

Median of the repetitions. Memory is the peak RSS, with its growth over the RSS before the first query in brackets. Allocated is what the Go heap of the role allocated per query: both data nodes together, the liaison and the client.

| Elements | Case | Mode | Data node CPU ms/query | Liaison CPU ms/query | Client CPU ms/query | Largest data node MiB | Liaison MiB | Client MiB | Allocated MiB/query data/liaison/client |
| ---: | --- | --- | ---: | ---: | ---: | --- | --- | --- | --- |
| 10000 | full_memory | streaming | 139.3 | 133.6 | 69.5 | 80 (+17) | 85 (+27) | 64 (+13) | 31.4/19.4/11.4 |
| 10000 | window_100 | unary | 13.8 | 4.0 | 1.8 | 74 (+11) | 78 (+20) | 65 (+9) | 3.1/0.2/0.1 |
| 10000 | window_100 | streaming | 14.3 | 4.6 | 2.3 | 73 (+10) | 67 (+9) | 64 (+11) | 3.1/0.2/0.1 |
| 10000 | full | unary | 137.9 | 103.4 | 62.5 | 79 (+16) | 100 (+43) | 75 (+23) | 31.7/19.2/11.3 |
| 10000 | full | streaming | 133.9 | 139.3 | 72.9 | 80 (+15) | 86 (+28) | 70 (+15) | 31.4/19.4/11.5 |
| 10000 | dedup_window | unary | 139.7 | 107.3 | 67.3 | 80 (+15) | 101 (+43) | 77 (+24) | 31.4/19.2/11.3 |
| 10000 | dedup_window | streaming | 120.7 | 129.8 | 70.7 | 80 (+15) | 87 (+30) | 68 (+15) | 29.9/18.8/11.7 |
| 10000 | index_filter_SORT_ASC | unary | 167.9 | 28.0 | 19.0 | 75 (+11) | 78 (+21) | 69 (+17) | 22.3/4.9/3.4 |
| 10000 | index_filter_SORT_ASC | streaming | 183.3 | 37.6 | 20.9 | 75 (+12) | 79 (+21) | 72 (+21) | 22.2/5.1/3.4 |
| 10000 | index_filter_SORT_DESC | unary | 175.7 | 28.6 | 20.2 | 75 (+12) | 79 (+21) | 69 (+20) | 22.4/4.9/3.5 |
| 10000 | index_filter_SORT_DESC | streaming | 171.9 | 34.8 | 19.8 | 75 (+12) | 78 (+21) | 70 (+16) | 22.4/5.0/3.5 |
| 100000 | full_memory | streaming | 3420.0 | 1265.0 | 707.5 | 128 (+53) | 90 (+32) | 76 (+19) | 1963.3/191.4/117.7 |
| 100000 | window_100 | unary | 60.4 | 4.1 | 2.4 | 112 (+40) | 86 (+28) | 73 (+14) | 33.8/0.2/0.3 |
| 100000 | window_100 | streaming | 59.3 | 4.6 | 2.7 | 110 (+38) | 68 (+8) | 74 (+19) | 33.9/0.2/0.3 |
| 100000 | full | unary | 3296.7 | 1010.0 | 603.3 | 125 (+53) | 353 (+295) | 222 (+167) | 1964.8/196.7/129.3 |
| 100000 | full | streaming | 3467.5 | 1355.0 | 740.0 | 124 (+54) | 100 (+42) | 78 (+20) | 1962.4/190.3/118.9 |
| 100000 | dedup_window | unary | 3273.3 | 1023.3 | 600.0 | 126 (+51) | 353 (+295) | 225 (+170) | 1961.2/196.7/129.6 |
| 100000 | dedup_window | streaming | 3432.5 | 1297.5 | 742.5 | 126 (+52) | 94 (+35) | 81 (+25) | 1955.1/186.3/120.6 |
| 100000 | index_filter_SORT_ASC | unary | 2136.0 | 276.0 | 194.0 | 103 (+31) | 146 (+87) | 106 (+51) | 399.7/51.6/36.6 |
| 100000 | index_filter_SORT_ASC | streaming | 2164.0 | 342.0 | 212.0 | 103 (+33) | 88 (+29) | 94 (+36) | 401.7/50.3/36.0 |
| 100000 | index_filter_SORT_DESC | unary | 2206.0 | 300.0 | 186.0 | 103 (+32) | 145 (+87) | 133 (+75) | 403.1/51.9/37.0 |
| 100000 | index_filter_SORT_DESC | streaming | 2146.0 | 335.0 | 202.0 | 104 (+34) | 89 (+29) | 87 (+29) | 402.2/50.8/36.0 |

## Memory growth of a full streamed scan

Peak RSS of the first query of the servers over their RSS before it, as a ratio to the same at 100000 elements [95% confidence interval]. It is not a gate; the large scan is. The last column compares the whole interval with 1.20, its earlier limit.

| Elements | Role | Growth MiB at 100000 | Growth MiB | Ratio | At most 1.20 |
| ---: | --- | ---: | ---: | --- | --- |
