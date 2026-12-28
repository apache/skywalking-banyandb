# Unary and streamed stream queries

go1.27.5, revision 0ff6bfdd77fba54866a4c5afd7ddb99bd7b46993, 4 CPUs and 6g memory for all processes, 3 repetitions.

| Elements | Case | Mode | OK/failed/wrong | Rows | First p50/p95 ms | Completion p50/p95/p99 ms | Queries/s | Rows/s | Chunks | Payload MiB |
| ---: | --- | --- | --- | ---: | --- | --- | ---: | ---: | ---: | ---: |
| 10000 | full_memory | streaming | 122/0/0 | 10000 | 77.00/90.15 | 124.96/141.95/n/a | 8.1 | 80870 | 3 | 1.2 |
| 10000 | window_100 | unary | 1200/0/0 | 100 | 6.63/12.06 | 6.86/12.35/14.21 | 123.8 | 12381 | 1 | 0.0 |
| 10000 | window_100 | streaming | 1200/0/0 | 100 | 7.06/13.17 | 7.36/13.46/14.96 | 115.1 | 11506 | 1 | 0.0 |
| 10000 | full | unary | 94/0/0 | 10000 | 138.86/177.82 | 158.12/208.76/n/a | 6.2 | 62381 | 1 | 1.2 |
| 10000 | full | streaming | 117/0/0 | 10000 | 78.85/102.25 | 127.39/163.24/n/a | 7.7 | 77396 | 3 | 1.2 |
| 10000 | dedup_window | unary | 100/0/0 | 10000 | 130.88/163.58 | 152.02/182.83/n/a | 6.7 | 67197 | 1 | 1.2 |
| 10000 | dedup_window | streaming | 114/0/0 | 10000 | 80.72/98.78 | 129.85/160.24/n/a | 7.7 | 77005 | 3 | 1.2 |
| 10000 | index_filter_SORT_ASC | unary | 133/0/0 | 2500 | 107.23/125.99 | 112.19/132.10/n/a | 8.7 | 21784 | 1 | 0.3 |
| 10000 | index_filter_SORT_ASC | streaming | 132/0/0 | 2500 | 109.11/129.55 | 114.10/134.59/n/a | 8.6 | 21398 | 1 | 0.3 |
| 10000 | index_filter_SORT_DESC | unary | 137/0/0 | 2500 | 103.02/133.31 | 108.19/140.43/n/a | 9.0 | 22609 | 1 | 0.3 |
| 10000 | index_filter_SORT_DESC | streaming | 124/0/0 | 2500 | 115.17/138.32 | 120.07/145.18/n/a | 8.3 | 20697 | 1 | 0.3 |
| 100000 | full_memory | streaming | 16/0/0 | 100000 | 103.35/183.13 | 982.20/1231.56/n/a | 1.0 | 98971 | 25 | 12.3 |
| 100000 | window_100 | unary | 616/0/0 | 100 | 24.97/33.05 | 25.22/33.23/n/a | 41.6 | 4156 | 1 | 0.0 |
| 100000 | window_100 | streaming | 605/0/0 | 100 | 24.91/34.14 | 25.16/34.47/n/a | 40.6 | 4064 | 1 | 0.0 |
| 100000 | full | unary | 11/0/0 | 100000 | 1265.94/2292.29 | 1445.86/2595.00/n/a | 0.7 | 68334 | 1 | 12.3 |
| 100000 | full | streaming | 17/0/0 | 100000 | 98.93/192.10 | 972.81/1522.78/n/a | 1.0 | 102563 | 25 | 12.3 |
| 100000 | dedup_window | unary | 12/0/0 | 100000 | 1206.15/1434.62 | 1382.05/1612.30/n/a | 0.7 | 70191 | 1 | 12.3 |
| 100000 | dedup_window | streaming | 18/0/0 | 100000 | 101.54/116.80 | 875.49/992.41/n/a | 1.1 | 114090 | 25 | 12.3 |
| 100000 | index_filter_SORT_ASC | unary | 12/0/0 | 25000 | 1238.19/1351.08 | 1286.09/1396.82/n/a | 0.8 | 19432 | 1 | 3.1 |
| 100000 | index_filter_SORT_ASC | streaming | 15/0/0 | 25000 | 447.37/530.14 | 1116.85/1261.82/n/a | 0.9 | 22269 | 7 | 3.1 |
| 100000 | index_filter_SORT_DESC | unary | 13/0/0 | 25000 | 1211.54/1349.07 | 1254.96/1392.64/n/a | 0.8 | 19734 | 1 | 3.1 |
| 100000 | index_filter_SORT_DESC | streaming | 15/0/0 | 25000 | 378.47/398.30 | 1068.48/1178.63/n/a | 0.9 | 22599 | 7 | 3.1 |

## Paired ratios, streamed over unary

Geometric mean of the repetitions [95% confidence interval]. The completion gate is at most 1.10 and the throughput gate at least 0.90, both for the whole interval.

| Elements | Case | First result | Completion | Gate | Throughput | Gate |
| ---: | --- | --- | --- | --- | --- | --- |
| 10000 | window_100 | 1.05 [0.95, 1.16] | 1.06 [0.95, 1.18] | inconclusive | 0.92 [0.86, 0.98] | inconclusive |
| 10000 | full | 0.56 [0.45, 0.71] | 0.79 [0.61, 1.02] | pass | 1.26 [0.94, 1.69] | pass |
| 10000 | dedup_window | 0.60 [0.54, 0.66] | 0.86 [0.82, 0.91] | pass | 1.16 [1.09, 1.22] | pass |
| 10000 | index_filter_SORT_ASC | 1.02 [0.91, 1.16] | 1.03 [0.93, 1.14] | inconclusive | 0.99 [0.90, 1.10] | pass |
| 10000 | index_filter_SORT_DESC | 1.11 [1.00, 1.22] | 1.12 [1.01, 1.24] | inconclusive | 0.91 [0.82, 1.00] | inconclusive |
| 100000 | window_100 | 1.01 [0.87, 1.16] | 1.01 [0.87, 1.16] | inconclusive | 0.98 [0.82, 1.18] | inconclusive |
| 100000 | full | 0.08 [0.07, 0.08] | 0.64 [0.56, 0.73] | pass | 1.57 [1.36, 1.81] | pass |
| 100000 | dedup_window | 0.09 [0.07, 0.11] | 0.66 [0.52, 0.82] | pass | 1.56 [1.25, 1.95] | pass |
| 100000 | index_filter_SORT_ASC | 0.37 [0.29, 0.47] | 0.88 [0.73, 1.06] | pass | 1.15 [0.93, 1.41] | pass |
| 100000 | index_filter_SORT_DESC | 0.31 [0.28, 0.35] | 0.84 [0.76, 0.93] | pass | 1.19 [1.03, 1.36] | pass |

## Resources by role

Median of the repetitions. Memory is the peak RSS, with its growth over the RSS before the first query in brackets. Allocated is what the Go heap of the role allocated per query: both data nodes together, the liaison and the client.

| Elements | Case | Mode | Data node CPU ms/query | Liaison CPU ms/query | Client CPU ms/query | Largest data node MiB | Liaison MiB | Client MiB | Allocated MiB/query data/liaison/client |
| ---: | --- | --- | ---: | ---: | ---: | --- | --- | --- | --- |
| 10000 | full_memory | streaming | 132.0 | 142.7 | 72.4 | 81 (+17) | 86 (+29) | 67 (+13) | 29.0/19.4/11.4 |
| 10000 | window_100 | unary | 15.9 | 4.2 | 1.8 | 75 (+11) | 79 (+21) | 62 (+10) | 3.4/0.2/0.1 |
| 10000 | window_100 | streaming | 16.4 | 5.1 | 2.4 | 74 (+11) | 66 (+9) | 63 (+8) | 3.4/0.2/0.1 |
| 10000 | full | unary | 141.9 | 117.2 | 69.1 | 81 (+16) | 101 (+43) | 77 (+27) | 28.7/19.3/11.2 |
| 10000 | full | streaming | 135.9 | 148.7 | 74.4 | 81 (+17) | 87 (+29) | 67 (+18) | 29.0/19.4/11.6 |
| 10000 | dedup_window | unary | 131.2 | 107.4 | 64.7 | 82 (+18) | 101 (+43) | 76 (+22) | 29.1/19.2/11.3 |
| 10000 | dedup_window | streaming | 130.5 | 151.5 | 78.7 | 81 (+16) | 87 (+30) | 67 (+12) | 27.7/18.9/11.7 |
| 10000 | index_filter_SORT_ASC | unary | 193.2 | 30.9 | 22.5 | 76 (+12) | 78 (+21) | 70 (+15) | 22.2/4.9/3.5 |
| 10000 | index_filter_SORT_ASC | streaming | 188.4 | 40.0 | 21.7 | 75 (+12) | 77 (+19) | 67 (+17) | 22.2/5.1/3.5 |
| 10000 | index_filter_SORT_DESC | unary | 190.9 | 30.9 | 21.1 | 75 (+11) | 78 (+21) | 66 (+15) | 22.6/4.9/3.5 |
| 10000 | index_filter_SORT_DESC | streaming | 199.0 | 42.4 | 22.9 | 75 (+11) | 77 (+19) | 70 (+21) | 22.6/5.1/3.6 |
| 100000 | full_memory | streaming | 1274.0 | 1532.0 | 866.0 | 124 (+48) | 93 (+34) | 74 (+15) | 277.1/190.1/116.5 |
| 100000 | window_100 | unary | 48.6 | 4.9 | 2.5 | 125 (+53) | 89 (+30) | 70 (+14) | 22.5/0.2/0.2 |
| 100000 | window_100 | streaming | 51.5 | 5.6 | 3.0 | 123 (+51) | 68 (+9) | 74 (+16) | 22.5/0.2/0.2 |
| 100000 | full | unary | 1097.5 | 1155.0 | 680.0 | 124 (+45) | 354 (+295) | 244 (+184) | 274.9/196.7/125.2 |
| 100000 | full | streaming | 1171.7 | 1521.7 | 825.0 | 125 (+48) | 103 (+44) | 82 (+22) | 276.9/190.0/115.3 |
| 100000 | dedup_window | unary | 1082.5 | 1130.0 | 652.5 | 125 (+47) | 358 (+300) | 244 (+190) | 273.8/196.6/125.1 |
| 100000 | dedup_window | streaming | 1061.7 | 1380.0 | 801.7 | 125 (+48) | 99 (+39) | 77 (+22) | 267.9/185.6/116.8 |
| 100000 | index_filter_SORT_ASC | unary | 2297.5 | 307.5 | 217.5 | 111 (+32) | 145 (+85) | 108 (+52) | 365.4/51.8/38.2 |
| 100000 | index_filter_SORT_ASC | streaming | 2330.0 | 430.0 | 244.0 | 111 (+32) | 90 (+31) | 82 (+24) | 360.8/50.3/36.1 |
| 100000 | index_filter_SORT_DESC | unary | 2260.0 | 327.5 | 210.0 | 110 (+31) | 150 (+91) | 107 (+51) | 362.9/52.0/38.5 |
| 100000 | index_filter_SORT_DESC | streaming | 2370.0 | 418.0 | 234.0 | 110 (+31) | 89 (+30) | 79 (+24) | 365.2/50.3/35.5 |

## Memory growth of a full streamed scan

Peak RSS of the first query of the servers over their RSS before it, as a ratio to the same at 100000 elements [95% confidence interval]. It is not a gate; the large scan is. The last column compares the whole interval with 1.20, its earlier limit.

| Elements | Role | Growth MiB at 100000 | Growth MiB | Ratio | At most 1.20 |
| ---: | --- | ---: | ---: | --- | --- |
