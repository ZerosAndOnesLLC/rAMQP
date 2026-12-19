//! Session flow-control windows (WP-3.2).
//!
//! Tracks the outgoing/incoming transfer-id counters and both peers' windows so
//! the link layer can gate transfers and replenish credit via `flow`.

use crate::config::SessionConfig;
use crate::types::performatives::{Begin, Flow};

/// Per-session flow-control state.
#[derive(Debug, Clone, Copy)]
pub struct SessionWindows {
    /// The transfer-id we will assign to our next outgoing transfer.
    pub next_outgoing_id: u32,
    /// Our outgoing-window (advertised capacity to send).
    pub outgoing_window: u32,
    /// How many transfers we may still send before the peer's incoming-window
    /// is exhausted.
    pub remote_incoming_window: u32,
    /// Our incoming-window (how many more transfers we will accept).
    pub incoming_window: u32,
    /// The configured incoming-window we replenish back to (never mutated after
    /// construction).
    initial_incoming_window: u32,
    /// The transfer-id we expect on the peer's next transfer.
    pub next_incoming_id: u32,
    /// The peer's advertised outgoing-window.
    pub remote_outgoing_window: u32,
    /// The transfer-id our `begin` advertised as its next-outgoing-id: the
    /// base for the peer's window while its flows carry no next-incoming-id.
    initial_outgoing_id: u32,
    /// Whether the incoming side has been initialized by the peer's `begin`.
    initialized: bool,
}

impl SessionWindows {
    /// Initialize from session config (before the peer's `begin`).
    pub fn new(config: &SessionConfig) -> Self {
        SessionWindows {
            next_outgoing_id: 0,
            outgoing_window: config.outgoing_window,
            remote_incoming_window: 0,
            incoming_window: config.incoming_window,
            initial_incoming_window: config.incoming_window,
            next_incoming_id: 0,
            remote_outgoing_window: 0,
            initial_outgoing_id: 0,
            initialized: false,
        }
    }

    /// Set the first transfer-id we send (our `begin`'s next-outgoing-id).
    pub fn set_initial_outgoing_id(&mut self, id: u32) {
        self.next_outgoing_id = id;
        self.initial_outgoing_id = id;
    }

    /// Apply the peer's `begin` (learn its windows + initial transfer-id).
    pub fn on_peer_begin(&mut self, begin: &Begin) {
        self.next_incoming_id = begin.next_outgoing_id;
        self.remote_incoming_window = begin.incoming_window;
        self.remote_outgoing_window = begin.outgoing_window;
        self.initialized = true;
    }

    /// Whether we may send another transfer right now.
    pub fn can_send(&self) -> bool {
        self.remote_incoming_window > 0
    }

    /// Record that we sent a transfer.
    pub fn record_outgoing(&mut self) {
        self.next_outgoing_id = self.next_outgoing_id.wrapping_add(1);
        self.remote_incoming_window = self.remote_incoming_window.saturating_sub(1);
    }

    /// Record that we received a transfer with `transfer_id`. Returns `true` if
    /// our incoming-window is now low enough to warrant replenishing via `flow`:
    /// at half the configured window, so the sender's grant arrives while it
    /// still has room and a stream larger than the window never stops for a
    /// round trip per window.
    pub fn record_incoming(&mut self, _transfer_id: u32) -> bool {
        self.next_incoming_id = self.next_incoming_id.wrapping_add(1);
        self.incoming_window = self.incoming_window.saturating_sub(1);
        self.incoming_window <= self.initial_incoming_window / 2
    }

    /// Reset our incoming-window to the configured value (after sending a
    /// replenishing flow). Uses the session's own configured incoming-window —
    /// never the outgoing-window, which is an unrelated (send-side) bound.
    pub fn replenish_incoming(&mut self) {
        self.incoming_window = self.initial_incoming_window.max(1);
    }

    /// Apply a peer `flow`, recomputing how much we may send.
    pub fn on_peer_flow(&mut self, flow: &Flow) {
        // remote-incoming-window = peer.next-incoming-id + peer.incoming-window
        //                          - our next-outgoing-id   (§2.5.6)
        // computed as incoming-window minus the transfers still in flight
        // (sent, but not yet seen by the peer when it wrote this flow). With
        // no next-incoming-id the peer has seen nothing since our `begin`.
        // Saturating, never wrapping: a peer that shrinks its window while
        // our frames are in flight yields 0, not ~4 billion.
        let seen = flow.next_incoming_id.unwrap_or(self.initial_outgoing_id);
        let in_flight = self.next_outgoing_id.wrapping_sub(seen);
        // A peer claiming to have seen transfers we never sent is out of
        // spec; count nothing in flight rather than a near-u32::MAX backlog.
        let in_flight = if in_flight > i32::MAX as u32 {
            0
        } else {
            in_flight
        };
        self.remote_incoming_window = flow.incoming_window.saturating_sub(in_flight);
        self.next_incoming_id = self.next_incoming_id.max(flow.next_outgoing_id);
        self.remote_outgoing_window = flow.outgoing_window;
    }

    /// Build a `flow` performative advertising our current windows (link fields
    /// left unset; the caller fills them for a link-level flow).
    pub fn build_flow(&self) -> Flow {
        Flow {
            next_incoming_id: self.initialized.then_some(self.next_incoming_id),
            incoming_window: self.incoming_window,
            next_outgoing_id: self.next_outgoing_id,
            outgoing_window: self.outgoing_window,
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn windows() -> SessionWindows {
        SessionWindows::new(&SessionConfig {
            incoming_window: 10,
            outgoing_window: 10,
            handle_max: 100,
        })
    }

    #[test]
    fn outgoing_gated_by_peer_window() {
        let mut w = windows();
        assert!(!w.can_send()); // peer window unknown until begin

        let begin = Begin {
            next_outgoing_id: 5,
            incoming_window: 2,
            outgoing_window: 8,
            ..Default::default()
        };
        w.on_peer_begin(&begin);

        assert!(w.can_send());
        w.record_outgoing();
        assert_eq!(w.next_outgoing_id, 1);
        assert_eq!(w.remote_incoming_window, 1);
        w.record_outgoing();
        assert!(!w.can_send()); // exhausted
        assert_eq!(w.next_incoming_id, 5);
    }

    #[test]
    fn flow_reopens_window() {
        let mut w = windows();
        let begin = Begin {
            incoming_window: 0,
            ..Default::default()
        };
        w.on_peer_begin(&begin);
        assert!(!w.can_send());

        let flow = Flow {
            next_incoming_id: Some(0),
            incoming_window: 4,
            next_outgoing_id: 0,
            outgoing_window: 10,
            ..Default::default()
        };
        w.on_peer_flow(&flow);
        assert_eq!(w.remote_incoming_window, 4);
        assert!(w.can_send());
    }

    #[test]
    fn flow_behind_our_sends_shrinks_window_without_wrapping() {
        let mut w = windows();
        w.on_peer_begin(&Begin {
            incoming_window: 10,
            ..Default::default()
        });
        for _ in 0..6 {
            w.record_outgoing();
        }
        // The peer has seen 2 of our 6 transfers and shrinks its window to 3:
        // 4 are still in flight, so nothing more may be sent.
        w.on_peer_flow(&Flow {
            next_incoming_id: Some(2),
            incoming_window: 3,
            ..Default::default()
        });
        assert_eq!(w.remote_incoming_window, 0);
        assert!(!w.can_send());
        // It catches up: 1 in flight, window 5 → 4 more may be sent.
        w.on_peer_flow(&Flow {
            next_incoming_id: Some(5),
            incoming_window: 5,
            ..Default::default()
        });
        assert_eq!(w.remote_incoming_window, 4);
    }

    #[test]
    fn flow_window_survives_id_wraparound_and_max_window() {
        let mut w = windows();
        w.set_initial_outgoing_id(u32::MAX - 1);
        w.on_peer_begin(&Begin {
            incoming_window: 10,
            ..Default::default()
        });
        for _ in 0..4 {
            w.record_outgoing(); // ids MAX-1, MAX, 0, 1 → next is 2
        }
        w.on_peer_flow(&Flow {
            next_incoming_id: Some(u32::MAX),
            incoming_window: 10,
            ..Default::default()
        });
        assert_eq!(w.remote_incoming_window, 7, "3 in flight across the wrap");

        // Before the peer has seen anything, the base is our initial id.
        w.on_peer_flow(&Flow {
            next_incoming_id: None,
            incoming_window: 10,
            ..Default::default()
        });
        assert_eq!(w.remote_incoming_window, 6, "4 in flight since begin");

        // A u32::MAX window is legitimate and must not be clamped.
        w.on_peer_flow(&Flow {
            next_incoming_id: Some(2),
            incoming_window: u32::MAX,
            ..Default::default()
        });
        assert_eq!(w.remote_incoming_window, u32::MAX);

        // A peer claiming to be ahead of us counts as nothing in flight.
        w.on_peer_flow(&Flow {
            next_incoming_id: Some(100),
            incoming_window: 8,
            ..Default::default()
        });
        assert_eq!(w.remote_incoming_window, 8);
    }

    #[test]
    fn replenish_is_due_at_half_the_window() {
        let mut w = windows(); // incoming window 10
        w.on_peer_begin(&Begin::default());
        for i in 1..=4 {
            assert!(!w.record_incoming(0), "{i} of 10 received: not yet");
        }
        assert!(w.record_incoming(0), "half the window used: grant more now");
        w.replenish_incoming();
        assert_eq!(w.incoming_window, 10);
    }

    #[test]
    fn incoming_window_replenish() {
        let mut w = windows();
        let begin = Begin {
            incoming_window: 1,
            ..Default::default()
        };
        w.on_peer_begin(&begin);
        for _ in 0..9 {
            w.record_incoming(0);
        }
        assert_eq!(w.incoming_window, 1);
        assert!(w.record_incoming(0)); // hits zero → replenish
        w.replenish_incoming(); // back to the configured incoming-window (10)
        assert_eq!(w.incoming_window, 10);
    }

    #[test]
    fn replenish_uses_incoming_not_outgoing_window() {
        // Asymmetric config: a big receive window, a small send window. Replenish
        // must restore the *incoming* window, not collapse it to outgoing_window.
        let mut w = SessionWindows::new(&SessionConfig {
            incoming_window: 2048,
            outgoing_window: 16,
            handle_max: 100,
        });
        w.on_peer_begin(&Begin::default());
        for _ in 0..2048 {
            w.record_incoming(0);
        }
        assert_eq!(w.incoming_window, 0);
        w.replenish_incoming();
        assert_eq!(
            w.incoming_window, 2048,
            "restored to incoming, not outgoing(16)"
        );
    }
}
