---
status: accepted
---

# Record rotator traffic in merged time buckets

Maglane knew how its proxy routes did in checks, and how many requests and
bytes a workspace sent through rotating proxies in a month. It did not know
whether those requests got through. A rotating proxy could fail every request
while the dashboard showed a healthy pool.

## Decision

- **What is recorded:** every request that a listener tries to serve gets
  exactly one outcome.

  | Outcome | Meaning |
  | --- | --- |
  | succeeded | Response headers arrived, or the tunnel was opened. Answers with a 4xx or 5xx status are counted within this. |
  | no proxy | No route in the pool qualified, including while checker settings are applied. |
  | upstream failed | The upstream route refused or broke the connection. |
  | timed out | The upstream route did not answer in time. |
  | internal failed | Maglane could not process the request. |
  | cancelled | The client left, or the listener stopped first. |

  Successes also count into one of eight latency bands. Failed logins, broken
  handshakes and requests whose own body was too large or unreadable are not
  recorded.
- **What it is called:** the interface shows the *failed share*, never a
  success rate. An upstream route that answers every request with 407 has a
  failed share of zero, and "100 % successful" would be wrong.
- **What is not recorded:** target hosts, client addresses and upstream
  routes.
- **Recording:** `internal/rotatortraffic` counts in memory and writes every
  15 seconds. Each write carries the full counts of its bucket and a version.
  A row accepts only a newer version, so a repeated or late write changes
  nothing. Two counters for the same bucket, for example before and after a
  restart, write separate rows.
- **Storage:** one table, `rotator_traffic`, holds three bucket lengths.
  Readers need 15 minutes of detail only for the current state, one hour for
  the 24-hour view and six hours for the seven-day view:

  | Bucket | Kept |
  | --- | --- |
  | 15 minutes | until one hour after its hour ended |
  | 1 hour | until 25 hours after its six-hour bucket ended |
  | 6 hours | 8 days |

  One instance merges the rows every ten minutes. It adds up the rows its own
  statement deleted, in one transaction, so every request is in exactly one
  row at any time. Readers add up whatever rows their range has.
- **Late writes:** a listener gives up counts that it could not write within
  45 minutes after their bucket. The merge waits an hour, so it cannot meet a
  late write of a bucket it already merged.
- **Alive history:** the ten-minute sampler no longer stores an alive count
  for a workspace whose checker settings are still being applied. The count is
  unknown then, and it used to be stored as zero. Real zeros are still stored.
  Old false zeros cannot be told apart and leave with the 30-day retention.

## Considered

- **15-minute rows for all eight days:** the same load needs about twelve
  times as many rows, for detail no view shows.
- **Minute rows, or hourly rows only:** minutes multiply the rows again, and
  an hour hides a rotating proxy that started to fail ten minutes ago.
- **A database write per request:** each request already costs one selection
  transaction; a second write would double that.

## Consequences

- A proxy check does no additional work. A request through a rotating proxy
  costs a map lookup and two short locks, and no database call. See
  [the measurements](../performance/rotator-traffic.md).
- A crash loses up to 15 seconds of counts. So does a transfer that outlives
  the five-second listener shutdown. The figures are for operation, not for
  billing; the monthly usage counters are unchanged.
- When merging does not run, for example without Redis, the rows stay longer
  and reads stay correct.
- The table starts empty after the upgrade. There is nothing to migrate.
