## Intra Shard
```sh
Generating workload...
Workload generated successfully: data/load.csv
  - Total transactions: 30000
  - Read-only: 0%, Write: 100%
  - Cross-shard: 0%, Intra-shard: 100%
  - Hotspot size: 1800 clients
  - Hotspot percentage: 0.00

Enter test duration in seconds (default: 30): 40

Starting performance benchmark for 40s...
2025/12/10 02:44:41 Shard mapping pre-loaded into cache
2025/12/10 02:44:41 Loaded 30000 transactions from CSV
2025/12/10 02:44:41 Starting benchmark test for 40s...
2025/12/10 02:45:18 Test duration expired, stopping new transaction submissions...
2025/12/10 02:45:18 Test duration expired. Waiting for in-flight transactions to complete...

============================================================
BENCHMARK RESULTS
============================================================
Test Duration:          40s
Completed Requests:     36588
Total Submitted:        36588
Successful:             36588
Failed:                 0
Average Latency:        7.935496ms
Throughput:             914.69 requests/second
============================================================
```

## Cross Shard

```sh
Generating workload...
Workload generated successfully: data/load.csv
  - Total transactions: 1000
  - Read-only: 0%, Write: 100%
  - Cross-shard: 100%, Intra-shard: 0%
  - Hotspot size: 1800 clients
  - Hotspot percentage: 0.00

Enter test duration in seconds (default: 30): 20

Starting performance benchmark for 20s...
2025/12/10 02:46:49 Shard mapping pre-loaded into cache
2025/12/10 02:46:49 Loaded 1000 transactions from CSV
2025/12/10 02:46:49 Starting benchmark test for 20s...
2025/12/10 02:47:09 Test duration expired, stopping new transaction submissions...
2025/12/10 02:47:09 Test duration expired. Waiting for in-flight transactions to complete...

============================================================
BENCHMARK RESULTS
============================================================
Test Duration:          20s
Completed Requests:     951
Total Submitted:        2450
Successful:             951
Failed:                 1499
Average Latency:        1.195529924s
Throughput:             47.54 requests/second
============================================================
```
