# Contributing

Bug reports and pull requests are welcome. For a large change, please open an issue first so we can agree on the approach.

## Checks

CI runs these on every pull request. Run them locally before you push:

```bash
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

A few benchmarks are ignored by default because they need a release build:

```bash
cargo test --release --locked -- --ignored --nocapture
```

## Guidelines

- Add a test for each behavior change. HTTP-level tests live in `tests/`.
- Return an error for request options the server does not support instead of ignoring them.
- Update [docs/architecture.md](docs/architecture.md) when you change API behavior or limits.

Contributions are licensed under the [Apache License 2.0](LICENSE).
