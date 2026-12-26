# Rotator traffic

The decision is [ADR 0020](../adr/0020-record-rotator-traffic-in-merged-time-buckets.md).

| Added operation | Per proxy check | Per request through a rotating proxy |
| --- | --- | --- |
| Cryptographic operations | 0 | 0 |
| JSON encodes | 0 | 0 |
| Redis commands | 0 | 0 |
| Database queries | 0 | 0 |

`BenchmarkRecordRequest` records an outcome and its bytes in 0.45 µs without an
allocation. That is the worst case: 20 threads use the same rotating proxy at
once.

## Table size and speed

Measured on 26 December 2026 with PostgreSQL 17 in a local container. The load
is 5,000 rotating proxies in 500 workspaces, all carrying traffic in every
bucket, 30 % of them both requests and tunnels.

| Measure | Result |
| --- | --- |
| Rows of one day without merging | 624,000 (148 MB) |
| Rows with merging, at the most | 435,500 (102 MB) |
| The same after a merge and 60 writes, before a vacuum | 364,000 (128 MB) |
| Merging one hour (26,000 rows) | 1.4 s |
| Writing all 6,500 current rows | 0.18 s, every 15 s |
| Reading 24 hours of a workspace with 10 rotating proxies | 2.4 ms |
| Reading seven days of it | 3.3 ms |

The size grows with the number of rotating proxies in use, not with the number
of requests or proxy routes: about 25 KB each.

```bash
MAGLANE_TRAFFIC_SCALE=1 go test ./internal/rotatortraffic -run TestRotatorTrafficScalePostgres -v -count=1
go test ./internal/rotatortraffic -run '^$' -bench BenchmarkRecordRequest
```

The first command needs `MAGLANE_TEST_POSTGRES_DSN`.
