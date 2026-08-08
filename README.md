# Ternpost

Ternpost is a design-first, self-hosted notification-platform project. The
current work defines a local prototype that will validate multi-channel delivery
semantics, recovery, retries, idempotency, and operator-visible outcomes before
the broader system is implemented.

> **Project status:** Ternpost does not have a runnable implementation yet. The
> repository currently contains the canonical requirements, an approved local
> prototype Design Doc, and contributor guidance. No Cargo workspace has been
> scaffolded. The project is not production-ready.

## Intended Users

Ternpost is intended for small teams whose members share development and
operations responsibilities. It is aimed at teams that need a notification
platform but cannot justify building one from scratch, and that already have
some experience with containers, API integration, and messaging infrastructure.

## Planned Architecture

The approved local-prototype design treats Ternpost as an independent service
with a unary gRPC boundary. Its Rust implementation will follow Core, Ports, and
Adapters boundaries. ScyllaDB is the event source of record, RabbitMQ carries
dispatch and result work, Redis provides the 24-hour synchronous idempotency
guard, PostgreSQL stores recipient configuration, and an application-owned
retry scheduler separates business retries from broker redelivery. The first
vertical slice will exercise Webhook delivery locally.

These are approved design decisions, not claims about software that already
exists in this repository.

## Documentation

- [Documentation index](./docs/README.md)
- [Canonical behavioral specification](./docs/requirements/notification-system.md)
- [Canonical local-prototype Design Doc](./docs/design-doc/local-prototype.md)
- [Japanese requirements reference translation](./docs/requirements/notification-system.ja.md)
- [Japanese Design Doc reference translation](./docs/design-doc/local-prototype.ja.md)

English documents are canonical. The Japanese documents are reference
translations; if they conflict, the canonical English documents control.

## License

Ternpost is licensed under `MIT OR Apache-2.0`, at your option. See the
[MIT License](./LICENSE-MIT) and [Apache License 2.0](./LICENSE-APACHE).
