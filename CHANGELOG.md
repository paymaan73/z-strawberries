# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added
- Command line tool in the same binary: `z-strawberries jobs`, `job`, `watch` (live
  timeline), `enqueue` (with `--delay`, `--at`, `--every`, `--cron`), `stop`, `interrupt`,
  `delete`, `queues`, `topics`, `publish`, `scheduled`, `handlers`, `cluster`; `--json` for
  scripts. Job ids can be shortened.
- Library logs that use SLF4J now go to the server's log output.
- Cluster mode for high availability (`ZSTRAWBERRIES_CLUSTER`, `ZSTRAWBERRIES_NODE_ID`):
  Raft via Apache Ratis replicates every change to a majority; only the leader runs jobs;
  a new leader recovers the old leader's running jobs; followers forward the API and serve
  `/events` from their own copy; `GET /cluster` shows the node's role.
- API keys: `ZSTRAWBERRIES_API_KEYS` / `ZSTRAWBERRIES_API_KEYS_FILE`. The API, `/events` and
  `/metrics` then require `Authorization: Bearer <key>`; the dashboard has a sign-in form.
  The Ruby, Python and Go clients send `ZSTRAWBERRIES_API_KEY`.
- Python client (`clients/python`) and Go client (`clients/go`), standard library only.

## [0.1.0] - 2026-12-14

### Added
- Bounded and unbounded queues with `BackPressure`, `Dropping` and `Sliding` strategies.
- Partitioned queues: ordered per key, parallel across keys, optional key from payload.
- Side effect tracking for HTTP calls and SQL queries with undo.
- Stop (with revert), interrupt and protected delete for running jobs.
- Retries with exponential backoff and per-queue timeouts.
- Hub topics with fan-out to several subscribers.
- Races between two jobs.
- Delayed, `runAt`, interval and cron schedules.
- Parent and child job flows.
- Append-only log store with group commit, snapshots, compaction, retention and crash
  recovery.
- HTTP API with OpenAPI and Swagger UI.
- Job timelines, Prometheus metrics and Server-Sent Events.
- Laminar dashboard.
- Ruby client and `webhook` handler for Rails applications.
- Dockerfile and k6 load test.
