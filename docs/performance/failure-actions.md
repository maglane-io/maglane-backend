# Proxy failure-action operation budget

The workspace failure action travels through the existing checker-settings
cache and failure event. Adding the field adds no query to workspace refresh
and does not change the Redis payload format, which contains workspace IDs.

| Added operation per ordinary proxy check | Count |
| --- | --- |
| Cryptographic operations, including route hashes | 0 |
| JSON encodes | 0 |
| Redis commands | 0 |
| Database queries | 0 |

Normal requeues still update scheduling only. A failure action changes active
ownership, so the existing ownership-change path may rewrite a shared route's
payload or remove an inactive route from the queue. That work already occurs
for Pause and is required for Delete as well.

Automatic deletion replaces the active-row update with an active-row delete
and replaces the filter-index upsert with a filter-index delete. Tag assignments
cascade in the database. Both actions refresh the same source statistics and
active-route usage, then check for remaining active management. Deletion does
not load managed credentials, calculate a route hash, or introduce another
database query into that lifecycle transition. Its transaction preserves the
workspace boundary and rolls back if read-model or usage updates fail.

## PostgreSQL validation

On 2026-10-03, `TestFailureActionsPostgresLifecycleAndOperationBudget` ran
against local PostgreSQL 17. Each action used an isolated schema with 10,000
managed routes, a scrape source, filter indexes, usage records, and tag
assignments. The test applied 32 lifecycle transitions per action.

| Action | Traced SQL statements | Statements per transition | Mean time per transition |
| --- | --- | --- | --- |
| Pause | 384 | 12 | 32.14 ms |
| Delete | 384 | 12 | 30.53 ms |

Statement counts include table-existence checks and exclude transaction
boundaries. Each transition uses one transaction. These local timings describe
lifecycle cleanup with source-statistics aggregation, rather than overall
checker throughput. The measured query count is identical for both actions.

The test also verifies source counts, filter indexes, tag cascades, capacity
usage, and reimport behavior. Run it with `MAGLANE_TEST_POSTGRES_DSN` set:

```sh
go test ./internal/database -run '^TestFailureActionsPostgresLifecycleAndOperationBudget$' -count=1 -v
```

The existing queue tests remain required. A current plaintext payload must
reuse its stored hash without a cipher, and an ordinary requeue must leave the
payload untouched.

## 2026-12-24 batched checker failure actions

Executing single-route `PauseManagedProxy` and `DeleteActiveManagedProxy`
transactions serially inside `failureTracker.processBatch` caused every
threshold-triggered route to open its own transaction, scan/recount the whole
workspace's active routes, run a full LATERAL proxy-filter upsert on pause, and
recompute full scrape-source health aggregates across every route in affected
scrape sources—blocking all checker workers in the batch (including healthy and
sub-threshold checks).

The checker's failure tracker now:

- Responds immediately to healthy and sub-threshold requests right after
  `applyFailureResets` and `applyFailureIncrements`, handing only triggered
  actions to a dedicated coalescing action stage (`runActions`).
- Calls `database.ApplyManagedProxyFailureActions`, which executes lock-ordered
  multi-workspace PostgreSQL batches (`unnest(bigint[], bigint[])`, chunked at
  5,000 pairs):
  - **Pause**: bulk-updates active `user_proxies` (`RETURNING`), updates
    `user_proxy_filter_indexes` directly in primary-key order (falling back to
    the full projection query only for missing index rows), decrements
    `workspace_usage_periods.active_routes` in O(1), and skips
    `user_scrape_source_stats` (which does not depend on `user_proxies.state`).
  - **Delete**: locks affected workspaces in `id` order and active `user_proxies`
    rows in primary-key order (re-verifying `state = 'active'` under EvalPlanQual
    so concurrent manual pauses never lose tags or write deleted tombstones),
    pre-deletes `proxy_tag_assignments` and `proxy_checker_plans` in bulk,
    deletes `user_proxies` and `user_proxy_filter_indexes`, decrements
    `workspace_usage_periods.active_routes` in O(1), notifies `checkerconfig`
    once per affected workspace, and enqueues affected `(workspace_id,
    scrape_site_id)` pairs into `readmodel`'s coalesced asynchronous source-stats
    queue (`QueueWorkspaceScrapeSourceStatsForWorkspaceProxyPairs`).
  - Runs one batched inactive-route hash lookup per action batch.
- Skips the redundant `verifyProxyOwnership` wait and duplicate `RemoveFromQueue`
  call in `thread_handler.go` when `RemoveFromQueue(orphaned)` has already
  removed the current route under its lease.

Measured on 2026-12-24 against local disposable PostgreSQL 17 and Redis 7
containers (`TestFailureActionCheckerThroughputPostgres` and
`TestApplyManagedProxyFailureActionsLargeScaleBudgetPostgres`):

| Workload | Before (`6b98f66`) | After | Change |
| --- | ---: | ---: | ---: |
| 10,000 routes, 32 workers, 1,000 checks (50% failing, 25 ms check delay), **Disabled** | 4.241 s (236.0 checks/s, 95 SQL) | 4.257 s (235.2 checks/s, 95 SQL) | unchanged |
| Same, **Auto-Pause** | 35.213 s (28.5 checks/s, 6,095 SQL) | 2.939 s (340.3 checks/s, 254 SQL) | 12.0x faster (-95.8% SQL) |
| Same, **Auto-Delete** | 35.035 s (28.7 checks/s, 6,095 SQL) | 2.855 s (350.2 checks/s, 286 SQL) | 12.3x faster (-95.3% SQL) |
| Multi-workspace burst (100 workspaces × 10 shared routes = 1,000 pairs), **Pause** | 11.019 s (12,005 SQL) | 157 ms (10 SQL) | 70.2x faster (-99.9% SQL) |
| Multi-workspace burst (100 workspaces × 10 shared routes = 1,000 pairs), **Delete** | 10.029 s (12,005 SQL) | 122 ms (11 SQL) | 82.2x faster (-99.9% SQL) |
| 10,000 routes, 250-route batch (`TestApplyManagedProxyFailureActionsLargeScaleBudgetPostgres`), **Pause** | — (37.91 ms/transition single-row) | 29.45 ms total (0.118 ms/transition, 5 SQL) | 321x faster per transition |
| 10,000 routes, 250-route batch (`TestApplyManagedProxyFailureActionsLargeScaleBudgetPostgres`), **Delete** | — (39.21 ms/transition single-row) | 27.56 ms total (0.110 ms/transition, 6 SQL) | 356x faster per transition |

Reproduce with disposable PostgreSQL and Redis containers:

```sh
go test ./internal/database -run '^TestApplyManagedProxyFailureActions' -count=1 -v
MAGLANE_TEST_FAILURE_ACTION_PERF=1 go test ./internal/jobs/checker -run '^TestFailureActionCheckerThroughputPostgres$' -count=1 -v -timeout=5m
```
