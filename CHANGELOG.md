# Changelog

## 2.1.0 - 2026-12-22

### Added

- **`queue_type: Option<QueueType>` for a service's queues.** On
  `MessageServiceOptions`, or process-wide through `PROTOBUS_QUEUE_TYPE`
  (the option wins). Set, every durable named queue the service declares
  (`<Service>`, `<Service>.Events`, and the `.Retry` / `.DLQ` of each,
  including the redeclares after a reconnection) is declared with that
  `x-queue-type`. Without it, a service could not restart against quorum
  queues on a vhost whose default type is classic: RabbitMQ compares a
  type-less declare with the vhost default and refuses it with 406
  "inequivalent arg 'x-queue-type'". Anonymous (exclusive) queues never carry
  it. Unset, the declarations are byte-identical to 2.0.0. Quorum together
  with `max_priority` is the new `ErrorKind::InvalidQueueType`
  (`InvalidQueueTypeError`) at construction (quorum queues have no
  `x-max-priority`; their built-in high level is priority >= 5), as is an
  unknown `PROTOBUS_QUEUE_TYPE` or an unknown string parsed into a
  `QueueType`. `MessageListener::with_queue_type` and
  `EventListener::with_queue_type` take it for listeners built directly. See
  [Queue Type](docs/queue-type.md).
- `MemoryBroker` compares `x-queue-type` as RabbitMQ does: a declare without
  it means the vhost's default type (`set_default_queue_type`, classic unless
  set), a different type is a 406 "inequivalent arg 'x-queue-type'", and a
  quorum queue refuses `x-max-priority`, exclusivity and non-durability.
  `queue_type(name)` reports the type a queue was created with.

### Security

- Dependencies upgraded in `Cargo.lock` past every `cargo audit` finding:
  rustls 0.23.49 (RUSTSEC-2026-0346, -0347, -0348, -0349), rustls-webpki
  0.103.17 (RUSTSEC-2026-0382), webpki-root-certs 1.0.12 (RUSTSEC-2026-0383),
  serde_json 1.0.157 (RUSTSEC-2026-0649, -0650, -0659), url 2.5.9
  (RUSTSEC-2026-0592), tokio 1.55.0 (RUSTSEC-2026-0386, unsound) and rustix
  1.1.6 (RUSTSEC-2026-0486, unsound); the yanked async-executor,
  pin-project-lite and serde releases replaced. The protobuf runtime moves to
  prost 0.14.6 (no advisory against it). Every pick stays on Rust 1.89.

## 2.0.0

The first release of the Rust port. The version matches the protobus wire
protocol it speaks (TypeScript protobus 2.5 and the 2.0 ports).

- `protobus`: the runtime. Contexts, services, proxies, server streaming with
  cancellation, events with opt-in retry, retries and dead-lettering,
  reconnection with coordinated restoration, confirmed publishing, the custom
  types `bigint` and `timestamp`, and an in-memory broker for tests.
- `protobus-build`: code generation in `build.rs` or from the `protobus-rs`
  CLI, in pure Rust.
- `protobus-schema`: the schema compiler the two share.
