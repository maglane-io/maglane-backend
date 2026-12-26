# Incremental rolling-window reputation refresh

Previously, `loadReputationSamples` in
[database_proxy_reputation.go](../../internal/database/database_proxy_reputation.go)
scanned every retained `proxy_statistics` row for a batch of routes, joined
`protocols` and `anonymity_levels` across the full history, sorted all rows,
and applied `ROW_NUMBER() OVER (PARTITION BY proxy_id, protocol_id ORDER BY
created_at DESC) WHERE rn <= 20`. Refresh latency therefore scaled linearly (and
spilled sorts to disk) as check history grew.

An earlier prototype added a covering composite index on `proxy_statistics`,
which slowed 5,000-row inserts by 27% (+49% WAL), slowed 50,000-row
response-body pruning by 39% (+17% WAL), added ~1 GB per 15M rows, and required
a write-blocking `CREATE INDEX` on `proxy_statistics` at startup. That index was
removed in favor of an incremental per-route rolling window.

## Changes

- **Zero new indexes on `proxy_statistics`**:
  `proxy_statistics` retains its exact existing index set (`pkey`,
  `idx_proxy_statistics_created_at_id`,
  `idx_proxy_statistics_proxy_created_id`). Startup migration adds no index or
  write lock on `proxy_statistics`.
- **Per-route rolling window (`proxy_reputation_windows`)**:
  [proxy_reputation_window_model.go](../../internal/domain/proxy_reputation_window_model.go)
  stores one row per active route (`proxy_id` primary key only, `fillfactor = 70`
  for HOT updates) holding the route's `(watermark_created_at, watermark_stat_id)`
  and a compact 19-byte-per-sample binary `bytea` window of at most 20 checks per
  protocol (~770 bytes for 2 protocols, ~1.5 KB for 4 protocols).
- **Incremental delta reads on PostgreSQL**:
  - **Steady-state (warm) refreshes**: `loadWarmReputationDeltaPostgres` scans
    only newly arrived checks `(ps.created_at, ps.id) > (since_at, since_id)`
    using `proxy_statistics`' existing `idx_proxy_statistics_proxy_created_id`
    (`(proxy_id, created_at DESC, id DESC)`) with plan-time partition pruning
    (`ps.created_at >= batchMinSinceAt`), folds them into the stored 20-sample
    window, and advances the watermark monotonically after `proxy_reputations`
    commits.
  - **Delayed out-of-order checks**: `proxy_reputation_refreshes` records a
    nullable `min_created_at` inside the existing `queueProxyReputationRefresh`
    upsert (zero extra statements or locks in `InsertProxyStatistics`). When
    `RecalculateProxyReputationsForRefreshes` sees `min_created_at < watermark`,
    it rewinds the incremental scan for that route to `min_created_at` and
    deduplicates by `stat_id`.
  - **One-time cold bootstrap**: routes without a window row yet bootstrap once
    from `proxy_statistics` (without pre-window joins or GORM row reflection)
    and persist their window for all subsequent refreshes.
  - **Retention-aware expiry**: remembered checks older than
    `PROXY_STATISTICS_RETENTION_DAYS` (default 30; disabled when `<= 0`) are
    ignored and pruned from `proxy_reputation_windows` unless their
    `statistic_id` is still referenced by `proxy_latest_statistics` (the exact
    latest checks preserved by `DeleteOldProxyStatistics`). Routes whose window
    samples are all within retention take zero extra queries; expired samples
    probe `proxy_latest_statistics` in one batched scan via the existing
    `idx_proxy_latest_statistics_statistic_id` index.
- **Preserved production scores**:
  `response_time` is captured and stored in `proxy_reputation_windows`, while
  kept excluded from `reputation.Metrics` in this change so existing production
  scores and labels stay unchanged until latency scoring is enabled explicitly.
- **Zero-allocation scoring and `proxy_reputations` write path**:
  [scorer.go](../../internal/support/reputation/scorer.go) adds `ScoreCompact`
  with typed `SignalValues` and stack-buffered median sorting.
  [migrations.go](../../internal/platform/schema/migrations.go) drops the two
  unused legacy GIN trigram indexes on `proxy_reputations`
  (`idx_proxy_reputations_kind_search_trgm`,
  `idx_proxy_reputations_label_search_trgm`; search reads
  `user_proxy_filter_indexes.reputation_label`),
  [reputation_schema.go](../../internal/platform/schema/reputation_schema.go)
  sets `fillfactor = 70` on `proxy_reputations` and `proxy_reputation_windows`,
  `upsertProxyReputationsChunkPostgres` uses an `UPDATE`-first
  `jsonb_to_recordset` CTE in deterministic `(proxy_id, kind)` order, and
  `CompleteProxyReputationRefreshes` skips the redundant `UPDATE` when `DELETE`
  already removed every claimed job in the chunk.

No hot-path checker or proxy-queue package is touched (`+0` cryptographic ops,
`+0` JSON encodes, `+0` Redis commands, `+0` checker DB queries).

## PostgreSQL 17 measurements

Measured on 2026-12-26 against disposable PostgreSQL 17 containers
(`MAGLANE_TEST_REPUTATION_PERF=1`), refreshing 1,000 routes per batch (5 warm
rounds median with fresh checks inserted before every round, plus 3-round
end-to-end claim + recalculate + complete median). Base is `3a0ac52`.

| Scenario (1,000-route batch) | Before warm total | After warm (with new checks) | Speedup | Reduction | After warm (no new checks) | After cold (one-time) | Before E2E | After E2E |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Partitioned, 2k routes, 2 protos, 20 checks/proto (80k rows) | 416.9 ms | 107.0 ms | 3.9x | -74.3% | 63.1 ms | 321 ms | 449.1 ms | 136.4 ms |
| Partitioned, 2k routes, 2 protos, 100 checks/proto (400k rows) | 553.9 ms | 113.1 ms | 4.9x | -79.6% | 72.7 ms | 317 ms | 507.3 ms | 133.2 ms |
| Partitioned, 2k routes, 2 protos, 250 checks/proto (1M rows) | 841.7 ms | 116.4 ms | 7.2x | -86.2% | 76.1 ms | 733 ms | 735.1 ms | 145.1 ms |
| Partitioned, 2k routes, 4 protos, 250 checks/proto (2M rows) | 2,102.6 ms | 191.9 ms | 11.0x | -90.9% | 126.1 ms | 838 ms | 2,101.9 ms | 272.7 ms |
| Partitioned, 5k routes, 2 protos, 100 checks/proto (1M rows) | 1,033.3 ms | 105.6 ms | 9.8x | -89.8% | 71.6 ms | 502 ms | 994.6 ms | 132.1 ms |
| Unpartitioned, 2k routes, 2 protos, 250 checks/proto (1M rows) | 604.7 ms | 109.9 ms | 5.5x | -81.8% | 108.9 ms | 427 ms | 748.0 ms | 194.6 ms |

### `proxy_statistics` write verification (750k rows)

`TestProxyStatisticsWriteImpactPostgres` confirmed `proxy_statistics` keeps only
its existing three indexes (`pkey`, `idx_proxy_statistics_created_at_id`,
`idx_proxy_statistics_proxy_created_id`), adding zero write overhead or WAL to
`proxy_statistics`:

- Insert 5,000 results: `125.4 ms`, `2.69 MB` WAL
- Clear 50,000 old response bodies: `578.4 ms`, `38.04 MB` WAL
- Delete 50,000 old rows: `222.6 ms`, `5.49 MB` WAL
- `TestCheckerEvidencePersistenceOperationBudgetPostgres`: statement counts
  unchanged (`6` for 1 workspace attributed, `9` for 8 workspaces attributed);
  `15,578 events/s` (1 workspace) and `3,489 events/s` (8 workspaces) vs
  `6,604 events/s` and `1,456 events/s` with the discarded `proxy_statistics`
  index.

### Cost on route deletion and expired checks

Deleting a route now also cascades to its `proxy_reputation_windows` row, which
makes orphan route cleanup slower. Measured separately on 2026-12-26 with 8,000
synthetic routes against `3f889ca`, after retention-aware expiry was added (two
runs per version, range of the run medians):

| Operation | Before | After | WAL before | WAL after |
| --- | ---: | ---: | ---: | ---: |
| Delete 1,000 routes | 91-92 ms | 103-108 ms | 5.65 MB | 6.50 MB |
| Save 4,000 results | 287-304 ms | 285-288 ms | 5.98 MB | 6.00 MB |
| Refresh 2,000 routes | 956-975 ms | 257-258 ms | 8.87-8.88 MB | 6.00 MB |
| Refresh 2,000 routes that also have an expired protocol | 1,044-1,073 ms | 285-313 ms | 8.18-8.54 MB | 6.49-6.50 MB |

Reproduce with disposable PostgreSQL and Redis containers:

```sh
go test ./internal/database -run '^Test(RecalculateProxyReputationsExactTop20AndParityPostgres|RecalculateProxyReputationsPrunesExpiredWindowChecksPostgres|ReputationRefreshUsesExistingIndexWithoutExtraStatisticsIndexPostgres|UpsertProxyReputationsMissingUniqueIndexFallbackPostgres)$' -count=1 -v
MAGLANE_TEST_REPUTATION_PERF=1 go test ./internal/database -run '^Test(ReputationRefreshPerfProfilePostgres|ProxyStatisticsWriteImpactPostgres)$' -count=1 -v -timeout=6m
```
