# Contributing

## Development setup

Requirements: Java 21, sbt 1.11.

```bash
sbt test                  # all tests
sbt dashboard/fastLinkJS  # compile the dashboard
sbt server/run            # run locally on :8080
scripts/demo.sh           # exercise every feature against the running server (needs jq)
```

## Guidelines

- Keep files small and focused: one concept per file, a short comment at the top saying
  what it does.
- Lines are at most 100 characters.
- Prefer plain ZIO building blocks (`Ref`, `Queue`, `Hub`, `Promise`, `ZStream`, `ZLayer`)
  over abstractions.
- Every behavior change needs a test. Use `InMemoryStore` for engine tests and a temporary
  directory for `LogStore` tests.
- Model changes go in `shared/` so the server and the dashboard stay in sync. New fields
  need defaults so existing log files still replay.
- A new kind of log entry (a new `LogEntry` or meta `Change` case, or a new value of an
  enum inside one) needs a new cluster protocol version and may only be written once the
  cluster version has reached it, so old nodes in a rolling upgrade never meet it; see
  `server/src/main/scala/zstrawberries/cluster/Protocol.scala`.

## Where to start

Issues labelled `good first issue` are small and described well enough to start without
knowing the whole code base; `help wanted` marks larger ones. Questions are welcome in
GitHub Discussions. Before a large change, open an issue first so we can agree on the
design.

## Branches and pull requests

`main` holds released versions and `develop` the next one.

1. Fork the repository and create a branch from `develop`, named after the change
   (`feature/queue-pause`, `fix/cron-dst`, `docs/clients`).
2. Make your change with tests and docs.
3. Update `CHANGELOG.md` under "Unreleased".
4. Open a pull request against `develop` and fill in the template. CI must pass.

## Code of conduct

Everyone taking part is expected to follow the [code of conduct](CODE_OF_CONDUCT.md).

## License of contributions

By sending a pull request you agree that your contribution is licensed under the
[Apache License, Version 2.0](LICENSE), like the rest of the project.
