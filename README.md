# Nabedra

Nabedra is a database server written in Rust, with ORMs for Python and
TypeScript. You pick one of three engines when you build the server:

- **OLAP** keeps each table as immutable Parquet snapshots in S3. It suits
  analytical queries.
- **OLTP** keeps indexed tables on a local disk, using `nabedra-kv`, our own
  storage engine. It suits many small reads and writes, and it doesn't need S3.
- **Cache** is an in-memory key-value store that speaks RESP2, the Redis wire
  protocol.

New here? Start with [your first query](docs/guides/first-query.md). The
other [guides](docs/guides/README.md) go on from there, also for people who
come from PySpark. To run the database for others, read the [server guide](server/README.md). For
client code, see the [Python guide](orm/python/README.md) or the
[TypeScript guide](orm/typescript/README.md). If you'd rather learn by
building something, the [task tracker tutorial](server/TUTORIAL.md) walks
through the server and the Python client.

See the [OLAP 0.3.0 release notes](docs/releases/v0.3.0.md) for what ships,
installation, and known problems.

## Repository layout

```text
server/          Rust database server, plus its setup and operations docs
  kv/            nabedra-kv, the OLTP storage engine
  events/        Nabedra Events, the replicated event log
orm/
  python/        Python ORM, the nabedra CLI and the application gateway
  typescript/    TypeScript ORM and CLI
  cache-contract/  Behavior both Cache clients must share, with its test runner
scripts/         Installer and acceptance runners that span components
docs/product/    Use cases, journeys and architecture, in plain words
docs/testing/    Test contracts, audits and recorded test runs
plans/           Design plans and requirements
```

Each component documents its own setup in its folder. Run commands from the
repository root unless a guide says otherwise.

## Cache

Build `nabedra-db` with the `cache` Cargo feature to get the Cache engine.
Standalone servers and private clusters accept the same commands, and the same
ORM code works against both.

- [Standalone setup and TLS](docs/cache/standalone.md)
- [Private cluster on EC2](docs/cache/ec2.md)
- [Reproducing the benchmarks](docs/testing/cache-benchmark.md)

## Testing

Focused checks run locally, usually through Codex or Claude Code agents with
fixed CPU and memory limits. They use the scripts in `scripts/` and the
contracts in `docs/testing/`. Maintainers manually dispatch GitHub Actions
for Rust builds, test suites, Docker images, crash campaigns, and acceptance
checks against a specific commit.

## Contributing

We only accept bug fixes from outside contributors. Read
[CONTRIBUTING.md](CONTRIBUTING.md) before you open an issue or a pull request.

## License

Nabedra is licensed under the Functional Source License, Version 1.1, with Apache 2.0 as the future
license (FSL-1.1-ALv2). You may use, copy, modify and redistribute it for any purpose, including
internal and commercial use, except offering it as a product or service that competes with it. Each
version becomes available under the Apache License, Version 2.0 two years after its release. See
[LICENSE](LICENSE) for the full terms. Versions up to 0.5.1 were published under the MIT License and stay
under it.
