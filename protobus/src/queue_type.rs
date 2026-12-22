//! The RabbitMQ queue type a service declares its durable queues with.
//!
//! RabbitMQ fixes a queue's type at declare time, and a redeclare whose
//! `x-queue-type` differs from the existing queue's is a 406
//! PRECONDITION_FAILED ("inequivalent arg 'x-queue-type'"). A declare WITHOUT
//! the argument is compared against the vhost's default queue type, so a
//! service that never names a type cannot start against a quorum queue on a
//! vhost whose default is classic. Naming the type removes that dependency on
//! the vhost.
//!
//! Applies to every durable NAMED queue protobus declares for a service: the
//! request queue `<Svc>`, the event queue `<Svc>.Events`, and the retry ladder
//! of each (`.Retry`, `.DLQ`). Anonymous queues (RPC replies, stream cancels)
//! are exclusive and auto-delete, which a quorum queue cannot be, so they never
//! carry it.
//!
//! Left unset (the default), no `x-queue-type` argument is sent at all, which
//! is byte-identical to every version before 2.1.0.

use std::fmt;
use std::str::FromStr;

use crate::errors::{Error, ErrorKind, Result};

/// `x-queue-type` for a service's durable named queues.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum QueueType {
    /// A replicated quorum queue. No `x-max-priority`: two built-in priority
    /// levels instead (a message priority of 5 or more is high).
    Quorum,
    /// A classic queue, RabbitMQ's default unless the vhost says otherwise.
    Classic,
}

impl QueueType {
    /// The value sent as `x-queue-type`.
    pub fn as_str(self) -> &'static str {
        match self {
            QueueType::Quorum => "quorum",
            QueueType::Classic => "classic",
        }
    }
}

impl fmt::Display for QueueType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for QueueType {
    type Err = Error;

    /// `quorum` or `classic`, exactly; anything else is
    /// [`ErrorKind::InvalidQueueType`].
    fn from_str(value: &str) -> Result<Self> {
        parse(value, "queueType")
    }
}

fn parse(value: &str, label: &str) -> Result<QueueType> {
    match value {
        "quorum" => Ok(QueueType::Quorum),
        "classic" => Ok(QueueType::Classic),
        _ => Err(Error::new(
            ErrorKind::InvalidQueueType,
            format!("{label} must be one of 'quorum', 'classic' or unset, got {value:?}"),
        )),
    }
}

/// Parse `PROTOBUS_QUEUE_TYPE`. Unset, empty and `off` mean "no
/// x-queue-type"; `quorum` / `classic` (any case) name the type; anything else
/// is refused, so a typo fails the service at startup instead of quietly
/// declaring the vhost's default type.
pub(crate) fn parse_env(raw: Option<&str>) -> Result<Option<QueueType>> {
    let Some(raw) = raw else { return Ok(None) };
    let v = raw.trim().to_ascii_lowercase();
    if v.is_empty() || v == "off" {
        return Ok(None);
    }
    parse(&v, "PROTOBUS_QUEUE_TYPE").map(Some)
}

/// Quorum queues have no `x-max-priority`: they carry two built-in levels (a
/// message priority of 5 or more is high, anything else normal). Asking for
/// both is refused rather than resolved silently either way: dropping the
/// priority changes ordering the service asked for, and sending it fails the
/// declare.
pub(crate) fn check_max_priority(queue_type: Option<QueueType>, max_priority: Option<u8>) -> Result<()> {
    match (queue_type, max_priority) {
        (Some(QueueType::Quorum), Some(max)) => Err(Error::new(
            ErrorKind::InvalidQueueType,
            format!(
                "queueType 'quorum' cannot be combined with maxPriority ({max}): a quorum queue does not accept \
                 x-max-priority. Quorum queues have two built-in priority levels (message priority >= 5 is high). \
                 Drop maxPriority, or use queueType 'classic'."
            ),
        )),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_environment_value_is_parsed_strictly() {
        for raw in [None, Some(""), Some("  "), Some("off"), Some("OFF")] {
            assert_eq!(parse_env(raw).unwrap(), None, "{raw:?}");
        }
        assert_eq!(parse_env(Some("QUORUM")).unwrap(), Some(QueueType::Quorum));
        assert_eq!(parse_env(Some(" classic ")).unwrap(), Some(QueueType::Classic));
        for bad in ["quorom", "stream", "1", "true"] {
            let e = parse_env(Some(bad)).unwrap_err();
            assert_eq!(e.kind(), ErrorKind::InvalidQueueType);
            assert!(e.message().contains("PROTOBUS_QUEUE_TYPE"), "{e}");
        }
    }

    #[test]
    fn an_option_string_is_exact() {
        assert_eq!("quorum".parse::<QueueType>().unwrap(), QueueType::Quorum);
        assert_eq!(QueueType::Classic.to_string(), "classic");
        for bad in ["Quorum", " quorum", "stream", ""] {
            assert_eq!(
                bad.parse::<QueueType>().unwrap_err().kind(),
                ErrorKind::InvalidQueueType,
                "{bad:?}"
            );
        }
    }

    #[test]
    fn quorum_refuses_a_max_priority() {
        let e = check_max_priority(Some(QueueType::Quorum), Some(2)).unwrap_err();
        assert_eq!(e.kind(), ErrorKind::InvalidQueueType);
        assert_eq!(e.name(), "InvalidQueueTypeError");
        assert!(check_max_priority(Some(QueueType::Quorum), None).is_ok());
        assert!(check_max_priority(Some(QueueType::Classic), Some(2)).is_ok());
        assert!(check_max_priority(None, Some(2)).is_ok());
    }
}
