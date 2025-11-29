```sh
Generating workload...
Workload generated successfully: data/load.csv
  - Total transactions: 1000
  - Read-only: 0%, Write: 100%
  - Cross-shard: 0%, Intra-shard: 100%
  - Hotspot size: 500 clients
  - Hotspot percentage: 0.60

Enter test duration in seconds (default: 30): 20

Starting performance benchmark for 20s...
2025/11/29 02:08:20 Loaded 1000 transactions from CSV
2025/11/29 02:08:20 Starting benchmark test for 20s...
2025/11/29 02:08:38 Test duration expired, stopping new transaction submissions...
2025/11/29 02:08:38 Test duration expired. Waiting for in-flight transactions to complete...

============================================================
BENCHMARK RESULTS
============================================================
Test Duration:          20s
Completed Requests:     14096
Total Submitted:        14096
Successful:             14096
Failed:                 0
Average Latency:        4.993517ms
Throughput:             704.66 requests/second
============================================================
```

```sh
Workload generated successfully: data/load.csv
  - Total transactions: 1000
  - Read-only: 0%, Write: 100%
  - Cross-shard: 90%, Intra-shard: 10%
  - Hotspot size: 500 clients
  - Hotspot percentage: 0.60
============================================================
BENCHMARK RESULTS
============================================================
Test Duration:          20s
Completed Requests:     1046
Total Submitted:        5381
Successful:             1046
Failed:                 4335
Average Latency:        529.900563ms
Throughput:             52.25 requests/second
============================================================
```
