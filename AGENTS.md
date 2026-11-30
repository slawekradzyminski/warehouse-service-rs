# warehouse-service-rs contributor guide

A Rust port of `warehouse-service` (Java 25 / Spring Boot). `PORTING.md` is the contract:
what the stack observes, how the port reproduces it, the deliberate differences and the
parity results.

## Communication language

Use English for everything in this repository: responses, plans, docs, code comments, test
names and commit messages, unless the user asks otherwise for a specific artifact.

## Verification

Run all three checks after every code change, before reporting work as done and before
every commit. CI runs the same commands and fails on any of them.

```bash
cargo fmt --all
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
```

- Run them with the toolchain pinned in `rust-toolchain.toml` (rustup). Homebrew's `rust`
  formula ignores that file and its older clippy misses lints that fail CI; on macOS run
  cargo with `PATH=/opt/homebrew/opt/rustup/bin:$PATH`.
- The integration tests use `TEST_DATABASE_URL` (`postgres://user:password@host:port`; the older
  `WAREHOUSE_TEST_POSTGRES_PORT` still works) or else start a disposable container of the
  production `postgres:16.14-bookworm` image through `docker`, removed when the test process
  exits. Without Docker each test prints `SKIPPED <name>` to stderr and passes; with `CI` (set
  by GitHub Actions) or `WAREHOUSE_TESTS_REQUIRE_DB` set it fails instead, so CI never passes
  without running them.
- Silence a lint per item with `#[expect(..., reason = "...")]`. Use `#[allow(...)]` only where
  the lint does not fire on every build (cfg-dependent, macro-generated), with a comment saying why.
- When the Dockerfile, the migrations or runtime config change, also build the image and run
  `scripts/native-smoke.sh warehouse-service-rs:local`, as CI does.

## Behaviour contract

- Paths, status codes, JSON field names and order, number and date formats must match the
  Java service (`PORTING.md`, sections 2-4). Record any intentional difference in
  `PORTING.md` section 11 and in a test.
- `migrations/` holds the Java service's Flyway scripts byte for byte. Never edit an applied
  migration: the checksums are validated against `flyway_schema_history`.
- Keep the write order "validate locally, call the backend, then persist", and the lock order
  `order_locks` row, then the parcel row, then stock items in product id order.
- Never call the backend while a transaction or a pooled connection is held. Writes that move
  the backend go through `fulfilment::deferred::run` under the order's guard
  (`state.order_guards`); take a guard only while holding no connection and no other guard.
- Do not change what other services see (the backend's internal API calls, the broker queue
  and its failure semantics, the Compose healthcheck contract) without updating `PORTING.md`.
