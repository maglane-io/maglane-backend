# Maglane Backend

The Go backend for [Maglane](https://maglane.io/), a self-hosted proxy manager
that collects, checks, and rotates proxies. It provides the REST and GraphQL
APIs, background jobs, proxy checking, scraping, reputation calculation, and
rotating proxy listeners.

Installation, the local demo, issues, and discussions are in the main
repository, [maglane-io/maglane](https://github.com/maglane-io/maglane).

## Requirements

- Go `1.27.5` or newer
- PostgreSQL `17`
- Redis `7`

For an upgrade from Magpie, deploy every backend instance together. See
[the Redis migration runbook](RUNBOOK.md#redis-namespace-upgrade).

The complete local stack is maintained by the main Maglane distribution
repository. For backend-only development, start PostgreSQL and Redis, configure
the required environment variables, and run:

```bash
go run ./cmd/maglane
```

The API listens on `http://localhost:5656` by default.

## Understanding the backend

Start with the [architecture walkthrough](docs/architecture.md). It follows one
proxy route through import, storage, scheduling, checking, result persistence,
and rotation, with a reading order and tests for each stage. The
[domain glossary](CONTEXT.md) defines the terms used in the walkthrough, and
[decision records](docs/adr/) explain the storage and checker tradeoffs.

## Development test data

Stop all backends connected to the development database, then preview or reset
three test accounts:

```bash
go run ./cmd/seed-dev-data --dry-run
go run ./cmd/seed-dev-data --reset
DEVELOPMENT_FIXTURES=true go run ./cmd/maglane
```

The default accounts are `username@gmx.at`, `username2@gmx.at`, and
`username3@gmx.at`. Existing IDs, password hashes, and administrator roles are
preserved. For a fresh database, migrate first and set `MAGLANE_DEV_PASSWORD` to
the password for the new accounts. Use `--accounts` to supply three other email
addresses. A workspace shared with any unselected user blocks the reset.

The default dataset has five workspaces, 5,000 routes, 30 days of check history,
tags and checker rules, source health, rotating proxy configurations, alerts,
incidents, usage, and pending invitations. Set `--proxies-per-workspace`,
`--history-days`, and `--seed` to change its size or deterministic values.
Rerun `--reset` to restore the dataset with dates relative to today. Each reset
uses one PostgreSQL transaction and reconciles only affected Redis queue
entries. It never flushes Redis. Back up data you want to keep before resetting.

Fixtures use documentation IP ranges and `.invalid` URLs. Alert destinations
are disabled. `DEVELOPMENT_FIXTURES=true` keeps the API and dashboard snapshots
running while skipping background jobs and rotating listeners, so synthetic
results survive restarts. Set it in the backend's local `.env` to keep using
fixtures. API-created rotators are saved without opening TCP or UDP listeners.
Restart with fixture mode disabled to activate them. Production mode rejects
both seeding and fixture startup.

See the [local development guide](https://maglane.io/docs/getting-started/local-development/)
for the reset workflow and account permissions.

## Database migrations

Run migrations as a one-off command before starting a new production backend:

```bash
go run ./cmd/maglane --migrate-only
```

`DB_AUTO_MIGRATE=false` now prevents every startup schema change. The migration
command overrides that setting, applies the schema and data backfills, then
exits.

Canonical proxy hosts, including provider gateway hostnames, remain visible to
a database reader. Literal IP hosts also use a nullable PostgreSQL `inet`
projection for indexed subnet operations. Proxy usernames and passwords are
encrypted on each user's proxy access row. Redis queue payloads keep hosts and
credentials in plaintext by default because proxy checking is a high-volume hot
path. Protect Redis as trusted infrastructure. Set
`PROXY_QUEUE_ENCRYPT_CREDENTIALS=true` only when the added per-check decryption
cost is acceptable.

## Validation

Proxy export regression tests cover batching, request cancellation, response
deadlines, and interrupted transfers. To also exercise the frontend nginx
template on Linux with Docker and the frontend repository cloned alongside this
one, run:

```bash
MAGLANE_EXPORT_NGINX_IMAGE=nginx:alpine go test ./internal/app/server -run TestProxyExportThroughNginx -count=1 -v
```

This starts an isolated nginx container and a test backend, waits 31 seconds
before sending an export batch, and checks timeout errors and client
disconnects. It removes the test container afterward.

```bash
go test ./... -count=1
go test -race ./... -count=1
go vet ./...
go build ./cmd/maglane
go run golang.org/x/vuln/cmd/govulncheck@v1.8.0 ./...
```

Set `MAGLANE_TEST_POSTGRES_DSN` to an isolated PostgreSQL test database to run
the storage and migration integration checks. CI supplies that database.
The [Go 1.27.1 upgrade report](docs/performance/go-1.27.1.md) records validation
and queue/checker benchmark results. The [Go 1.27.2 security update](docs/performance/go-1.27.2.md)
records the follow-up fixes and validation.
The [Go 1.27.3 security update](docs/performance/go-1.27.3.md) covers the
subsequent certificate-validation advisory and toolchain checks.
Go 1.27.4 fixes [GO-2026-6859](https://pkg.go.dev/vuln/GO-2026-6859),
an HTTP/1 server header race reported by the CI vulnerability scan.
Go 1.27.5 and `golang.org/x/net` 0.65.0 fix six more reachable advisories in
`net/http`, `mime/multipart`, `encoding/json` and IDNA processing.

## Container image

Build the backend image from this repository root:

```bash
docker build -t maglane/backend:dev .
```

After authenticating to the target registry, publish the default multi-platform
image with:

```bash
./scripts/push-docker-image.sh <tag>
```

Set `MAGLANE_BACKEND_IMAGE` to publish under another image name,
`DOCKER_PLATFORMS` to change target platforms, or `PUSH_LATEST=0` to avoid
updating the `latest` tag.

## Related repositories

- [Distribution and deployment](https://github.com/maglane-io/maglane)
- [Frontend](https://github.com/maglane-io/maglane-frontend)
- [Website](https://github.com/maglane-io/maglane-website)
- [Documentation](https://github.com/maglane-io/maglane-docs)

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for local checks and pull request
guidelines.

## License

Maglane is distributed under the GNU Affero General Public License v3.0.
