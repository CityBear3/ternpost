# Repository Development Guide

## Scope and Sources of Truth

This repository implements a local prototype of a self-hosted notification
platform. The canonical requirements are
`docs/requirements/notification-system.md`, and the canonical design is
`docs/design-doc/local-prototype.md`. Their `.ja.md` counterparts are Japanese
reference translations; if a translation conflicts with its English canonical
document, the English document controls. This guide does not redefine the
design. Review both canonical documents before implementation, and do not add
unapproved architecture, public APIs, schemas, or state transitions.

## Workspace, Crates, and Processes

- Use a virtual Cargo workspace, and place every first-party crate directly
  under `crates/`. Prefix crate names with `ternpost-`, and set every package to
  `publish = false`.
- Split the workspace only into `ternpost-core`, `ternpost-ports`,
  `ternpost-application`, `ternpost-proto`, `ternpost-api-grpc`,
  `ternpost-adapter-scylla`, `ternpost-adapter-rabbitmq`,
  `ternpost-adapter-postgres`, `ternpost-adapter-redis`,
  `ternpost-adapter-webhook`, and `ternpost-runtime`.
- Provide exactly one executable, in `ternpost-runtime`, and run each startup
  mode as a separate process. Adapter crates are library boundaries; do not
  create a separate process or binary for each Adapter.
- Separate Adapter crates by external technology. If one technology implements
  multiple Ports, keep those implementations in the same crate. For example,
  ScyllaDB implementations of `EventStore`, `PayloadStore`, and `RetrySchedule`
  belong in `ternpost-adapter-scylla`; Webhook implementations of
  `ChannelDelivery` and `ResultSink` belong in `ternpost-adapter-webhook`.
- Keep small local implementations, such as the system clock, pass-through
  cipher, and static API-key authentication, in private modules of
  `ternpost-runtime` until they justify independent Adapter crates.

## Dependency Direction and Public Surface

- `ternpost-core` owns only pure types, invariants, state transitions, domain
  events, and their concrete errors. It does not depend on any other
  first-party crate.
- `ternpost-ports` depends on `ternpost-core` and defines operation-specific
  Port contracts and errors.
- `ternpost-application` depends on `ternpost-core` and `ternpost-ports` and
  implements Use Cases.
- `ternpost-proto` owns wire schemas and code generation.
- `ternpost-api-grpc` connects `ternpost-proto` to `ternpost-application`.
- `ternpost-adapter-*` crates depend on `ternpost-core` and `ternpost-ports` and
  isolate vendor SDKs, protocols, and errors within each Adapter crate.
- Only `ternpost-runtime` is the composition root; it assembles the crates
  required by each startup mode.
- New Adapters must not introduce reverse dependencies into Ports or other
  first-party crates, or create dependency cycles. Do not create generic
  `common`, `shared`, or `prelude` crates.
- Keep public APIs to the minimum required for inter-crate contracts. Modules
  and implementation details are private by default.

## Rust Toolchain and Standard Gates

- Pin stable Rust `1.97.1` exactly in `rust-toolchain.toml`, with the `minimal`
  profile and the `rustfmt` and `clippy` components. Do not use nightly Rust.
- Use edition 2024, resolver `3` for the virtual workspace, and
  `rust-version = "1.97.1"`.
- Centralize dependency versions in the workspace root and commit `Cargo.lock`.
  Use standard rustfmt, and do not enable the entire Clippy pedantic lint group.
- After implementation, all of the following are standard gates:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
```

## Project and Dependency Licenses

- The project is dual-licensed under `MIT OR Apache-2.0`.
- Prefer dependencies under permissive licenses by default.
- GPL or AGPL dependencies require an explicit design and licensing decision.
- Evaluate LGPL, MPL, and EPL dependencies case by case before adoption.
- Evaluate external services separately from software dependency licenses.
- Defer a `cargo-deny` license allowlist until dependencies exist; do not add an
  empty policy before the Cargo workspace is implemented.

## `unsafe` and Panics

- Set `unsafe_code = "forbid"` for every first-party crate. This does not claim
  that dependency crates contain no `unsafe` code.
- If first-party code needs `unsafe`, do not proceed with a local allow. Obtain
  renewed approval as a design decision, then define the smallest boundary, its
  `SAFETY` invariants, dedicated tests, and Miri and focused review as needed.
- In workspace Clippy configuration, deny `clippy::unwrap_used` and
  `clippy::expect_used`, and allow them only for test code through
  `clippy.toml`. An exceptional production use requires
  `#[allow(..., reason = "...")]` whose reason states the supporting invariant.
- Do not blanket-deny `panic!`, `unreachable!`, or indexing. However, do not turn
  recoverable failures involving external input, I/O, configuration, or
  concurrency into panics. Do not leave `todo!` or `unimplemented!` on any
  reachable production path.

## Error Design

- In first-party code, do not use `anyhow`, `eyre`, or a casual
  `Box<dyn Error>` catch-all. Define a concrete error type at each fallible
  function or trait-method boundary, and do not create a crate-wide generic
  `Result` alias. `thiserror` may be used to support derives.
- Map Core errors to Use Case errors according to the action the caller can
  take, using exhaustive matches. Do not create a catch-all wrapper around
  Domain or Core errors.
- Ports own operation-specific errors. Do not expose vendor errors outside an
  Adapter; map them to Port errors at the boundary. Represent retryability with
  a type or explicit classification, not string comparisons or downcasts.
- Represent expected absence, ordinary outcomes, and suppression as normal
  values such as `Option` or a dedicated Outcome type, not as errors.
- At vendor-error conversion points, emit structured diagnostics with secrets
  removed. Record at least the operation, Adapter, safe resource ID, trace ID,
  vendor code, and retry classification.

## Async Ports and Use Cases

- Do not use `async-trait` for async Ports. Use native RPITIT (return-position
  `impl Trait` in traits), require returned Futures to be `Send`, and require
  Port traits to be `Send + Sync`.
- Parameterize each Use Case only by the Ports it needs. Do not build one giant
  generic container for all Ports.
- If runtime implementation selection is required, use enum Adapters.
  Reconsider type erasure at the composition boundary only when a concrete
  requirement such as dynamic plugins arises.

## Testing

- Make production behavior changes with a red-green-refactor TDD cycle, first
  observing that the behavioral test fails for the intended reason.
- Keep unit tests in nearby `#[cfg(test)]` modules and limit them to pure rules,
  invariants, state transitions, and error mappings. Use handwritten fakes for
  Port substitutes; do not introduce a mock framework initially.
- Put Adapter Contract tests in each `ternpost-adapter-*/tests/` directory and
  use Testcontainers to verify behavior against a product-compatible service.
- Put black-box E2E tests in `ternpost-runtime/tests/e2e/`, exercising the
  Docker Compose topology externally. Keep Recovery/System tests in
  `ternpost-runtime/tests/recovery/`, using deterministic failpoints and process
  crashes. Do not create a test-only workspace crate.
- Do not add a regression test unconditionally for every bug. Prove the missing
  stable contract or invariant once, at the lowest layer that owns it.
- Do not use fixed sleeps. Use deadline-bounded `eventually` or `consistently`
  helpers, and do not add test retries that hide flakes.
- Each test must make one behavioral claim and contain a clear assertion that
  directly proves it. Do not add tests that merely check for the existence of
  static definitions such as constants, crate lists, or lint settings.

## Security and Observability

- Do not place payloads, template variables, recipient endpoints, or credentials
  in logs, metrics, or errors. Treat API keys, secret headers, bodies, and
  destinations the same way.
- Correlate using only IDs allowed by the Design Doc. Do not casually record a
  hash or truncated form as a substitute for a sensitive value.
- When adding observability fields or error context, verify that vendor details
  and PII cannot cross an Adapter boundary.
