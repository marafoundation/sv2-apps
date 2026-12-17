use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use stratum_apps::stratum_core::parsers_sv2::AnyMessageOwned;

use crate::types::MsgType;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageDirection {
    ToDownstream,
    ToUpstream,
}

impl fmt::Display for MessageDirection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MessageDirection::ToDownstream => write!(f, "downstream"),
            MessageDirection::ToUpstream => write!(f, "upstream"),
        }
    }
}

/// Represents an action that [`crate::sniffer::Sniffer`] can take on intercepted messages.
#[derive(Debug, Clone)]
pub enum InterceptAction {
    /// Prevents a message from being forwarded and stored into the message aggregator.
    IgnoreMessage(IgnoreMessage),
    /// Intercepts and modifies a message before forwarding it.
    ReplaceMessage(Box<ReplaceMessage>),
}

impl InterceptAction {
    /// Returns the action if it is `IgnoreMessage` or `ReplaceMessage`
    /// with the specified message type.
    pub fn find_matching_action(
        &self,
        msg_type: MsgType,
        direction: MessageDirection,
    ) -> Option<&Self> {
        match self {
            InterceptAction::IgnoreMessage(bm)
                if bm.direction == direction
                    && bm.expected_message_type == msg_type
                    && bm.is_active() =>
            {
                Some(self)
            }

            InterceptAction::ReplaceMessage(im)
                if im.direction == direction && im.expected_message_type == msg_type =>
            {
                Some(self)
            }

            _ => None,
        }
    }
}
/// Defines an action that prevents a message from being forwarded.
///
/// When a message matching the specified type and direction is intercepted,
/// it will not be added to the message aggregator for inspection and will not be
/// forwarded to the destination. All other messages will continue to be forwarded normally.
///
/// An action created with [`IgnoreMessage::new`] ignores every matching message. One created
/// with [`IgnoreMessage::gated`] ignores only as many matching messages as its [`IgnoreGate`] has
/// been armed with, and lets the others through.
#[derive(Debug, Clone)]
pub struct IgnoreMessage {
    direction: MessageDirection,
    expected_message_type: MsgType,
    gate: Option<IgnoreGate>,
}

impl IgnoreMessage {
    /// Creates a new [`IgnoreMessage`] action.
    ///
    /// - `direction`: The direction of the message to be ignored.
    /// - `expected_message_type`: The type of message to be ignored.
    pub fn new(direction: MessageDirection, expected_message_type: MsgType) -> Self {
        IgnoreMessage {
            direction,
            expected_message_type,
            gate: None,
        }
    }

    /// Creates an [`IgnoreMessage`] action that starts disarmed, together with the
    /// [`IgnoreGate`] that arms it.
    ///
    /// Matching messages are forwarded until [`IgnoreGate::arm`] is called. Then, the next
    /// `count` matching messages are ignored, and the ones after those are forwarded again.
    pub fn gated(
        direction: MessageDirection,
        expected_message_type: MsgType,
    ) -> (Self, IgnoreGate) {
        let gate = IgnoreGate::default();
        let action = IgnoreMessage {
            direction,
            expected_message_type,
            gate: Some(gate.clone()),
        };
        (action, gate)
    }

    fn is_active(&self) -> bool {
        self.gate.as_ref().is_none_or(|gate| gate.remaining() > 0)
    }

    /// Accounts for one message that is being ignored.
    pub(crate) fn consume(&self) {
        if let Some(gate) = &self.gate {
            gate.consume();
        }
    }
}

/// Controls how many messages a gated [`IgnoreMessage`] ignores. See [`IgnoreMessage::gated`].
#[derive(Debug, Clone, Default)]
pub struct IgnoreGate {
    remaining: Arc<AtomicUsize>,
}

impl IgnoreGate {
    /// Makes the action ignore the next `count` matching messages.
    pub fn arm(&self, count: usize) {
        self.remaining.store(count, Ordering::SeqCst);
    }

    /// Stops the action from ignoring any further messages.
    pub fn disarm(&self) {
        self.remaining.store(0, Ordering::SeqCst);
    }

    /// Number of matching messages the action will still ignore.
    pub fn remaining(&self) -> usize {
        self.remaining.load(Ordering::SeqCst)
    }

    /// Waits until the armed count has been used up, panicking after `timeout`.
    pub async fn wait_until_consumed(&self, timeout: Duration) {
        let start = Instant::now();
        while self.remaining() > 0 {
            assert!(
                start.elapsed() < timeout,
                "timeout while waiting for the gated IgnoreMessage to ignore {} more message(s)",
                self.remaining()
            );
            tokio::time::sleep(crate::utils::POLL_INTERVAL).await;
        }
    }

    fn consume(&self) {
        // an armed count only ever goes down here, so a concurrent `arm` can't be underflowed
        let _ = self
            .remaining
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
    }
}

impl From<IgnoreMessage> for InterceptAction {
    fn from(value: IgnoreMessage) -> Self {
        InterceptAction::IgnoreMessage(value)
    }
}

/// Allows [`crate::sniffer::Sniffer`] to replace some intercepted message before forwarding it.
#[derive(Debug, Clone)]
pub struct ReplaceMessage {
    direction: MessageDirection,
    expected_message_type: MsgType,
    pub(crate) replacement_message: AnyMessageOwned,
}

impl ReplaceMessage {
    /// Constructor of `ReplaceMessage`
    /// - `direction`: direction of message to be intercepted and replaced
    /// - `expected_message_type`: type of message to be intercepted and replaced
    /// - `replacement_message`: message to replace the intercepted one
    /// - `replacement_message_type`: type of message to replace the intercepted one
    pub fn new(
        direction: MessageDirection,
        expected_message_type: MsgType,
        replacement_message: AnyMessageOwned,
    ) -> Self {
        Self {
            direction,
            expected_message_type,
            replacement_message,
        }
    }
}

impl From<ReplaceMessage> for InterceptAction {
    fn from(value: ReplaceMessage) -> Self {
        InterceptAction::ReplaceMessage(Box::new(value))
    }
}
