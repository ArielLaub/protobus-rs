//! `queue_type` decides the `x-queue-type` argument of every DURABLE NAMED
//! queue a service declares: the request queue, `<Svc>.Events`, and the retry
//! ladder of each (`.Retry`, `.DLQ`).
//!
//! The guarantees under test:
//!  - unset, every declaration is byte-identical to 2.0.0 (no `x-queue-type`
//!    key at all), so an upgrade alone never meets a 406 on an existing queue;
//!  - set, EVERY durable named queue carries it: a service whose main queue is
//!    quorum but whose `.Retry` is still declared without a type restarts into
//!    exactly the 406 this option exists to prevent;
//!  - anonymous queues never carry it: they are exclusive, and a quorum queue
//!    cannot be exclusive.
//!
//! `PROTOBUS_QUEUE_TYPE` is process-wide, so every test here holds one lock.

use std::sync::OnceLock;

use protobus::amqp::{FieldTable, FieldValue};
use protobus::testing::MemoryBroker;
use protobus::{config, ErrorKind, EventListener, EventRetryOptions, MessageServiceOptions, QueueType, RetryOptions};
use protobus_tests::*;

const DURABLE: [&str; 6] = [
    "suite.Calc",
    "suite.Calc.Retry",
    "suite.Calc.DLQ",
    "suite.Calc.Events",
    "suite.Calc.Events.Retry",
    "suite.Calc.Events.DLQ",
];

fn lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// Every durable queue protobus can declare: request and event retry on.
fn every_queue(queue_type: Option<QueueType>) -> MessageServiceOptions {
    MessageServiceOptions {
        queue_type,
        event_retry: EventRetryOptions {
            max_retries: 2,
            retry_delay_ms: 20,
        },
        ..fast_retry(3)
    }
}

fn queue_type_of(broker: &MemoryBroker, queue: &str) -> Option<String> {
    broker
        .queue_arguments(queue)
        .unwrap_or_else(|| panic!("{queue} was never declared"))
        .get("x-queue-type")
        .and_then(FieldValue::as_text)
        .map(|t| t.to_string())
}

fn keys(table: &FieldTable) -> Vec<&str> {
    table.keys().map(String::as_str).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn unset_every_declaration_is_unchanged() {
    let _env = lock().lock().await;
    config::unset("PROTOBUS_QUEUE_TYPE");
    let bus = Bus::with_options(every_queue(None)).await;
    let b = &bus.broker;
    for queue in [
        "suite.Calc",
        "suite.Calc.DLQ",
        "suite.Calc.Events",
        "suite.Calc.Events.DLQ",
    ] {
        assert!(b.queue_arguments(queue).unwrap().is_empty(), "{queue}");
    }
    let retry = b.queue_arguments("suite.Calc.Retry").unwrap();
    assert_eq!(keys(&retry), ["x-dead-letter-exchange", "x-message-ttl"]);
    assert_eq!(retry["x-message-ttl"].as_int(), Some(20));
    assert_eq!(retry["x-dead-letter-exchange"].as_text().as_deref(), Some("proto.bus"));
    let events_retry = b.queue_arguments("suite.Calc.Events.Retry").unwrap();
    assert_eq!(keys(&events_retry), ["x-dead-letter-exchange", "x-message-ttl"]);
    bus.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_or_off_environment_is_unset() {
    let _env = lock().lock().await;
    for raw in ["", "  ", "off", "OFF"] {
        config::set("PROTOBUS_QUEUE_TYPE", raw);
        let bus = Bus::with_options(every_queue(None)).await;
        for queue in DURABLE {
            assert_eq!(queue_type_of(&bus.broker, queue), None, "{raw:?} {queue}");
        }
        bus.close().await;
    }
    config::unset("PROTOBUS_QUEUE_TYPE");
}

#[tokio::test(flavor = "multi_thread")]
async fn set_every_durable_named_queue_carries_the_type() {
    let _env = lock().lock().await;
    config::unset("PROTOBUS_QUEUE_TYPE");
    for (queue_type, name) in [(QueueType::Quorum, "quorum"), (QueueType::Classic, "classic")] {
        let bus = Bus::with_options(every_queue(Some(queue_type))).await;
        for queue in DURABLE {
            assert_eq!(queue_type_of(&bus.broker, queue).as_deref(), Some(name), "{queue}");
        }
        // And the service works on them.
        assert_eq!(bus.calc.add(AddRequest { a: 2, b: 3 }).await.unwrap().result, 5);
        bus.close().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_other_arguments_of_each_queue_are_kept() {
    let _env = lock().lock().await;
    config::unset("PROTOBUS_QUEUE_TYPE");
    for queue_type in [QueueType::Quorum, QueueType::Classic] {
        let options = MessageServiceOptions {
            queue_type: Some(queue_type),
            retry: RetryOptions {
                max_retries: 3,
                retry_delay_ms: 5000,
                message_ttl_ms: Some(60_000),
            },
            ..Default::default()
        };
        let bus = Bus::with_options(options).await;
        let main = bus.broker.queue_arguments("suite.Calc").unwrap();
        assert_eq!(keys(&main), ["x-message-ttl", "x-queue-type"]);
        assert_eq!(main["x-message-ttl"].as_int(), Some(60_000));
        assert_eq!(main["x-queue-type"].as_text().as_deref(), Some(queue_type.as_str()));
        let retry = bus.broker.queue_arguments("suite.Calc.Retry").unwrap();
        assert_eq!(
            keys(&retry),
            ["x-dead-letter-exchange", "x-message-ttl", "x-queue-type"]
        );
        assert_eq!(retry["x-message-ttl"].as_int(), Some(5000));
        assert_eq!(retry["x-dead-letter-exchange"].as_text().as_deref(), Some("proto.bus"));
        bus.close().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_environment_sets_the_process_wide_default() {
    let _env = lock().lock().await;
    for (raw, name) in [("QUORUM", "quorum"), (" classic ", "classic")] {
        config::set("PROTOBUS_QUEUE_TYPE", raw);
        let bus = Bus::with_options(every_queue(None)).await;
        for queue in DURABLE {
            assert_eq!(queue_type_of(&bus.broker, queue).as_deref(), Some(name), "{queue}");
        }
        bus.close().await;
    }
    config::unset("PROTOBUS_QUEUE_TYPE");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_service_option_wins_over_the_environment() {
    let _env = lock().lock().await;
    config::set("PROTOBUS_QUEUE_TYPE", "quorum");
    let bus = Bus::with_options(every_queue(Some(QueueType::Classic))).await;
    for queue in DURABLE {
        assert_eq!(queue_type_of(&bus.broker, queue).as_deref(), Some("classic"), "{queue}");
    }
    bus.close().await;
    config::unset("PROTOBUS_QUEUE_TYPE");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reconnection_redeclares_every_queue_with_the_type() {
    let _env = lock().lock().await;
    config::unset("PROTOBUS_QUEUE_TYPE");
    let bus = Bus::build(
        MemoryBroker::new(),
        every_queue(Some(QueueType::Quorum)),
        Some(fast_reconnect(0)),
    )
    .await;
    // Gone while the service is away: the restoration declares them afresh,
    // so what they carry now is what the redeclare sent.
    for queue in DURABLE {
        bus.broker.delete_queue(queue);
    }
    bus.broker.kill_connections("connection reset by peer");
    let broker = bus.broker.clone();
    assert!(
        eventually(|| DURABLE.iter().all(|q| broker.queue_exists(q))).await,
        "never restored"
    );
    for queue in DURABLE {
        assert_eq!(queue_type_of(&bus.broker, queue).as_deref(), Some("quorum"), "{queue}");
    }
    let (server, client) = (bus.server.clone(), bus.client.clone());
    assert!(eventually(|| server.connection().is_ready() && client.connection().is_ready()).await);
    assert_eq!(bus.calc.add(AddRequest { a: 1, b: 1 }).await.unwrap().result, 2);
    bus.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_anonymous_queue_never_carries_the_type() {
    let _env = lock().lock().await;
    config::unset("PROTOBUS_QUEUE_TYPE");
    for queue_type in [QueueType::Quorum, QueueType::Classic] {
        // The service's own reply and cancel queues are anonymous, and so is
        // an event listener without a queue name.
        let bus = Bus::with_options(every_queue(Some(queue_type))).await;
        let events =
            EventListener::with_queue_type(bus.client.connection(), bus.client.factory(), None, Some(queue_type));
        events.init(None).await.unwrap();
        let anonymous: Vec<String> = bus
            .broker
            .queue_names()
            .into_iter()
            .filter(|q| q.starts_with("amq.gen-"))
            .collect();
        assert!(anonymous.len() >= 3, "{anonymous:?}");
        for queue in &anonymous {
            assert_eq!(queue_type_of(&bus.broker, queue), None, "{queue}");
        }
        events.close().await;
        bus.close().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn quorum_with_a_max_priority_is_refused_before_any_broker_io() {
    let _env = lock().lock().await;
    config::unset("PROTOBUS_QUEUE_TYPE");
    let broker = MemoryBroker::new();
    let ctx = connect(&broker).await;
    let build = |options| CalcService::with_options(&ctx, CalcService::NAME, Calc::default(), options);
    let e = build(MessageServiceOptions {
        queue_type: Some(QueueType::Quorum),
        max_priority: Some(2),
        ..Default::default()
    })
    .err()
    .expect("refused");
    assert_eq!(e.kind(), ErrorKind::InvalidQueueType, "{e}");
    assert_eq!(e.name(), "InvalidQueueTypeError");
    assert!(
        e.message().contains("quorum") && e.message().contains("maxPriority"),
        "{e}"
    );
    assert!(!broker.queue_exists("suite.Calc"));

    // From the environment too.
    config::set("PROTOBUS_QUEUE_TYPE", "quorum");
    let e = build(MessageServiceOptions {
        max_priority: Some(2),
        ..Default::default()
    })
    .err()
    .expect("refused");
    assert_eq!(e.kind(), ErrorKind::InvalidQueueType, "{e}");
    config::unset("PROTOBUS_QUEUE_TYPE");

    // Classic keeps its priority.
    let service = build(MessageServiceOptions {
        queue_type: Some(QueueType::Classic),
        max_priority: Some(2),
        ..Default::default()
    })
    .unwrap();
    service.init().await.unwrap();
    let main = broker.queue_arguments("suite.Calc").unwrap();
    assert_eq!(main["x-max-priority"].as_int(), Some(2));
    assert_eq!(main["x-queue-type"].as_text().as_deref(), Some("classic"));
    service.close().await;
    ctx.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_queue_type_is_refused() {
    let _env = lock().lock().await;
    let broker = MemoryBroker::new();
    let ctx = connect(&broker).await;
    config::set("PROTOBUS_QUEUE_TYPE", "quorom");
    let e = CalcService::with_options(&ctx, CalcService::NAME, Calc::default(), Default::default())
        .err()
        .expect("refused");
    config::unset("PROTOBUS_QUEUE_TYPE");
    assert_eq!(e.kind(), ErrorKind::InvalidQueueType, "{e}");
    assert!(e.message().contains("PROTOBUS_QUEUE_TYPE"), "{e}");
    assert!(!broker.queue_exists("suite.Calc"));

    // A configured string goes through the same check.
    assert_eq!("quorum".parse::<QueueType>().unwrap(), QueueType::Quorum);
    assert_eq!("classic".parse::<QueueType>().unwrap(), QueueType::Classic);
    let e = "stream".parse::<QueueType>().unwrap_err();
    assert_eq!(e.kind(), ErrorKind::InvalidQueueType, "{e}");
    ctx.close().await;
}

/// A declare on a channel of its own: a refused one closes its channel.
async fn declare(
    ctx: &protobus::Context,
    name: &str,
    durable: bool,
    exclusive: bool,
    args: &FieldTable,
) -> Result<String, protobus::amqp::AmqpError> {
    let channel = ctx.connection().open_channel().await.unwrap();
    channel
        .raw()
        .declare_queue(name, durable, exclusive, exclusive, args)
        .await
}

fn typed(t: &str) -> FieldTable {
    let mut args = FieldTable::new();
    args.insert("x-queue-type".into(), FieldValue::from(t.to_string()));
    args
}

/// The in-memory broker compares `x-queue-type` as RabbitMQ does: a declare
/// without it means the vhost's default type.
#[tokio::test(flavor = "multi_thread")]
async fn the_memory_broker_models_the_queue_type_equivalence_check() {
    let _env = lock().lock().await;
    let broker = MemoryBroker::new();
    let ctx = connect(&broker).await;
    let none = FieldTable::new();

    // Created quorum; a type-less redeclare is compared with the default (classic).
    declare(&ctx, "q.quorum", true, false, &typed("quorum")).await.unwrap();
    let e = declare(&ctx, "q.quorum", true, false, &none).await.unwrap_err();
    assert!(e.precondition_failed(), "{e}");
    assert!(e.to_string().contains("inequivalent arg 'x-queue-type'"), "{e}");
    let e = declare(&ctx, "q.quorum", true, false, &typed("classic"))
        .await
        .unwrap_err();
    assert!(e.precondition_failed(), "{e}");
    declare(&ctx, "q.quorum", true, false, &typed("quorum")).await.unwrap();
    assert_eq!(broker.queue_type("q.quorum").as_deref(), Some("quorum"));

    // Created type-less: classic, and naming classic is equivalent.
    declare(&ctx, "q.plain", true, false, &none).await.unwrap();
    declare(&ctx, "q.plain", true, false, &typed("classic")).await.unwrap();
    declare(&ctx, "q.plain", true, false, &none).await.unwrap();
    assert_eq!(broker.queue_type("q.plain").as_deref(), Some("classic"));

    // A quorum queue has no x-max-priority, and is never exclusive or transient.
    let mut prioritised = typed("quorum");
    prioritised.insert("x-max-priority".into(), FieldValue::I32(2));
    let e = declare(&ctx, "q.prio", true, false, &prioritised).await.unwrap_err();
    assert!(e.precondition_failed(), "{e}");
    assert!(e.to_string().contains("x-max-priority"), "{e}");
    assert!(!broker.queue_exists("q.prio"));
    let e = declare(&ctx, "", false, true, &typed("quorum")).await.unwrap_err();
    assert!(e.precondition_failed(), "{e}");
    let e = declare(&ctx, "q.transient", false, false, &typed("quorum"))
        .await
        .unwrap_err();
    assert!(e.precondition_failed(), "{e}");

    // A vhost whose default is quorum: a type-less declare means quorum.
    let quorum_default = MemoryBroker::new();
    quorum_default.set_default_queue_type("quorum");
    let ctx2 = connect(&quorum_default).await;
    declare(&ctx2, "q.default", true, false, &typed("quorum"))
        .await
        .unwrap();
    declare(&ctx2, "q.default", true, false, &none).await.unwrap();
    assert_eq!(quorum_default.queue_type("q.default").as_deref(), Some("quorum"));
    ctx2.close().await;
    ctx.close().await;
}
