//! Session state machine (WP-3.1) and link orchestration (Phase 4).
//!
//! A [`Session`] lives inside the connection driver (single-owner, no locks). It
//! owns the begin/end lifecycle, the flow-control windows, the link registry,
//! and all per-link state, and drives sends/receives by queueing frames onto the
//! driver's transport (the driver flushes once per event-loop iteration).

use std::collections::HashMap;

use bytes::Bytes;
use tokio::sync::mpsc;

use crate::config::{CreditMode, SessionConfig};
use crate::error::{ConnectError, ErrorKind, LinkError, RemoteError, SessionError};
use crate::ids::{ChannelId, DeliveryId, Handle, SessionId};
use crate::link::Link;
use crate::link::credit::LinkCredit;
use crate::link::delivery::PartialDelivery;
use crate::link::receiver::ReceiverLink;
use crate::link::sender::{PendingSend, SendProgress, SenderLink};
use crate::observe::SharedMetrics;
use crate::proto::{IncomingDelivery, LinkAttached, LinkEvent, Reply, SessionEvent, SessionOpened};
use crate::session::registry::{HandleAllocator, RemoteHandleMap};
use crate::session::window::SessionWindows;
use crate::transport::IoStream;
use crate::transport::frame::FramedTransport;
use crate::types::definitions::{Error as AmqpError, ReceiverSettleMode, Role};
use crate::types::messaging::{Accepted, DeliveryState};
use crate::types::performatives::{
    Attach, Begin, Detach, Disposition, End, Flow, Performative, Transfer,
};

/// The lifecycle phase of a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionPhase {
    /// `begin` sent, awaiting the peer's `begin`.
    BeginSent,
    /// Mapped (both `begin`s exchanged).
    Mapped,
    /// `end` sent, awaiting the peer's `end`.
    EndSent,
    /// Fully ended.
    Ended,
}

/// The outcome of accepting a peer-initiated attach: the local endpoint the
/// session created to mirror it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcceptedLink {
    /// Our local handle for the link.
    pub handle: Handle,
    /// The role *we* play on the link (mirror of the peer's).
    pub role: Role,
}

/// Diagnostics snapshot of one sender link's backlog (see
/// [`Session::sender_backlog`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SenderBacklog {
    /// The link's local handle.
    pub handle: u32,
    /// Messages queued locally, not yet sent (credit/window-gated).
    pub outbox: usize,
    /// Sent deliveries the peer has not settled.
    pub unsettled: usize,
    /// Send futures awaiting a terminal outcome.
    pub pending: usize,
    /// The (min, max) unsettled delivery ids, when any.
    pub unsettled_ids: Option<(u32, u32)>,
}

/// Per-session protocol state owned by the driver.
pub struct Session {
    /// Process-local logical id (stable across reconnects).
    pub session_id: SessionId,
    /// Our outgoing channel for this session.
    pub local_channel: u16,
    /// The peer's channel (learned from its `begin`).
    pub remote_channel: Option<u16>,
    phase: SessionPhase,
    windows: SessionWindows,
    handles: HandleAllocator,
    remote_handles: RemoteHandleMap,
    links: HashMap<u32, Link>,
    /// Local handles of links WE detached (or refused) whose peer detach has
    /// not arrived yet. AMQP 1.0 §2.6: a handle stays in use until both
    /// sides have detached, so these are neither reused nor unmapped until
    /// the peer's answering detach (which we then do not answer again).
    half_closed: std::collections::HashSet<u32>,
    /// Links we attached naming the terminus the peer must resolve (`source`
    /// for our receiver, `target` for our sender), awaiting the peer's
    /// attach. Only for these does a null terminus in the answer mean a
    /// refusal (§2.6.3): a caller attaching with that terminus null gets it
    /// echoed back null by a peer that accepts.
    expects_terminus: std::collections::HashSet<u32>,
    /// Index of (link name, our local role) -> local handle, so a peer `attach`
    /// response binds in O(1) instead of scanning every link. Keyed by role as
    /// well as name because AMQP 1.0 §2.6.1 identifies a link by container-id +
    /// name + *role*: a sender and a receiver may legitimately share a name on
    /// one session (e.g. a Qpid Proton client opening both to the same address).
    /// Kept in lockstep with `links` via [`Session::forget_link`].
    link_handles: HashMap<(String, Role), u32>,
    events: mpsc::UnboundedSender<SessionEvent>,
    pending_begin: Option<Reply<SessionOpened, SessionError>>,
    pending_end: Option<Reply<(), SessionError>>,
    metrics: SharedMetrics,
    /// Rotates which stalled sender a reopened window flushes first, so one
    /// link streaming a large delivery cannot keep the others waiting.
    flush_cursor: usize,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("session_id", &self.session_id)
            .field("local_channel", &self.local_channel)
            .field("phase", &self.phase)
            .field("links", &self.links.len())
            .finish_non_exhaustive()
    }
}

impl Session {
    /// Create a session (in [`SessionPhase::BeginSent`]) from our outgoing
    /// `begin`, holding the begin reply until the peer responds.
    pub fn new(
        session_id: SessionId,
        local_channel: u16,
        begin: &Begin,
        events: mpsc::UnboundedSender<SessionEvent>,
        pending_begin: Reply<SessionOpened, SessionError>,
        metrics: SharedMetrics,
    ) -> Self {
        let mut windows = SessionWindows::new(&SessionConfig {
            incoming_window: begin.incoming_window,
            outgoing_window: begin.outgoing_window,
            handle_max: begin.handle_max,
        });
        windows.set_initial_outgoing_id(begin.next_outgoing_id);
        Session {
            session_id,
            local_channel,
            remote_channel: None,
            phase: SessionPhase::BeginSent,
            windows,
            handles: HandleAllocator::new(begin.handle_max),
            remote_handles: RemoteHandleMap::default(),
            links: HashMap::new(),
            half_closed: std::collections::HashSet::new(),
            expects_terminus: std::collections::HashSet::new(),
            link_handles: HashMap::new(),
            events,
            pending_begin: Some(pending_begin),
            pending_end: None,
            metrics,
            flush_cursor: 0,
        }
    }

    /// The current lifecycle phase.
    pub fn phase(&self) -> SessionPhase {
        self.phase
    }

    /// Whether we initiated the end (and are awaiting the peer's `end`).
    pub fn is_ending(&self) -> bool {
        self.phase == SessionPhase::EndSent
    }

    /// Apply the peer's `begin`: bind its channel, learn its windows, become
    /// mapped, and complete the begin reply.
    ///
    /// Only a session that sent `begin` and is awaiting the peer's may map; a
    /// duplicate or out-of-phase begin is ignored rather than clobbering live
    /// flow-control state (the driver also rejects it as a connection error).
    pub fn on_peer_begin(&mut self, remote_channel: u16, begin: &Begin) {
        if self.phase != SessionPhase::BeginSent {
            return;
        }
        self.remote_channel = Some(remote_channel);
        self.windows.on_peer_begin(begin);
        self.phase = SessionPhase::Mapped;
        if let Some(reply) = self.pending_begin.take() {
            let _ = reply.send(Ok(SessionOpened {
                channel: ChannelId(self.local_channel),
                session_id: self.session_id,
            }));
        }
    }

    /// Accept a peer-initiated `begin` (server polarity): the peer opened the
    /// session, so its `begin` has no `remote-channel` and there is no local
    /// begin future awaiting it. The session is created directly in
    /// [`SessionPhase::Mapped`], and the returned `begin` is our response —
    /// the caller queues it on `local_channel` (its `remote-channel` names the
    /// peer's `remote_channel` per spec §2.7.2).
    #[allow(clippy::too_many_arguments)]
    pub fn accept_peer_begin(
        session_id: SessionId,
        local_channel: u16,
        remote_channel: u16,
        peer_begin: &Begin,
        config: &SessionConfig,
        events: mpsc::UnboundedSender<SessionEvent>,
        metrics: SharedMetrics,
    ) -> (Self, Begin) {
        let mut windows = SessionWindows::new(config);
        windows.on_peer_begin(peer_begin);
        // Our outbound handles must satisfy both bounds: what the peer accepts
        // (its handle-max) and what we advertise back (ours).
        let handle_max = config.handle_max.min(peer_begin.handle_max);
        let session = Session {
            session_id,
            local_channel,
            remote_channel: Some(remote_channel),
            phase: SessionPhase::Mapped,
            windows,
            handles: HandleAllocator::new(handle_max),
            remote_handles: RemoteHandleMap::default(),
            links: HashMap::new(),
            half_closed: std::collections::HashSet::new(),
            expects_terminus: std::collections::HashSet::new(),
            link_handles: HashMap::new(),
            events,
            pending_begin: None,
            pending_end: None,
            metrics,
            flush_cursor: 0,
        };
        let response = Begin {
            remote_channel: Some(remote_channel),
            next_outgoing_id: session.windows.next_outgoing_id,
            incoming_window: config.incoming_window,
            outgoing_window: config.outgoing_window,
            handle_max: config.handle_max,
            ..Default::default()
        };
        (session, response)
    }

    /// Mark that we have sent `end` and are awaiting the peer's.
    pub fn begin_end(&mut self, reply: Reply<(), SessionError>) {
        self.phase = SessionPhase::EndSent;
        self.pending_end = Some(reply);
    }

    /// Apply the peer's `end`: complete a pending end reply, or surface the end
    /// as a [`SessionEvent`] when the peer initiated it.
    pub fn on_peer_end(&mut self, error: Option<AmqpError>) {
        self.phase = SessionPhase::Ended;
        // Attaches still awaiting an answer fail with the session's reason
        // (a peer may refuse by ending the session instead of detaching).
        self.fail_pending_attaches(|| match &error {
            Some(e) => LinkError::from_remote(ErrorKind::PeerClosed, RemoteError::new(e.clone())),
            None => LinkError::msg(ErrorKind::PeerClosed, "session ended by peer"),
        });
        let result = match &error {
            Some(e) => Err(SessionError::from_remote(
                ErrorKind::PeerClosed,
                RemoteError::new(e.clone()),
            )),
            None => Ok(()),
        };
        if let Some(reply) = self.pending_end.take() {
            let _ = reply.send(result);
        } else {
            let _ = self.events.send(SessionEvent::Ended { error });
        }
    }

    /// Fail every attach still awaiting the peer's answer with `error()` —
    /// when the session or connection goes away under it, so callers see why
    /// instead of a dropped reply.
    pub fn fail_pending_attaches(&mut self, error: impl Fn() -> LinkError) {
        for link in self.links.values_mut() {
            if let Some(reply) = link.take_pending_attach() {
                let _ = reply.send(Err(error()));
            }
        }
    }

    /// Build an `end` performative.
    pub fn build_end(error: Option<AmqpError>) -> End {
        End { error }
    }

    // -----------------------------------------------------------------------
    // Link orchestration (Phase 4)
    // -----------------------------------------------------------------------

    /// Attach a link: allocate a handle, build the sender/receiver state, and
    /// queue the `attach`.
    pub fn attach_link<S: IoStream>(
        &mut self,
        mut attach: Attach,
        credit_mode: CreditMode,
        events: mpsc::Sender<LinkEvent>,
        reply: Reply<LinkAttached, LinkError>,
        transport: &mut FramedTransport<S>,
    ) {
        let handle = match self.handles.allocate() {
            Some(h) => h,
            None => {
                let _ = reply.send(Err(LinkError::msg(
                    ErrorKind::Capacity,
                    "handle-max exhausted",
                )));
                return;
            }
        };
        attach.handle = handle;
        let names_terminus = match attach.role {
            Role::Receiver => attach.source.is_some(),
            Role::Sender => attach.target.is_some(),
        };
        if names_terminus {
            self.expects_terminus.insert(handle);
        }
        let name = attach.name.clone();
        // Our local role for a self-initiated attach is `attach.role`.
        self.link_handles
            .insert((name.clone(), attach.role), handle);
        let link = match attach.role {
            Role::Sender => {
                if attach.initial_delivery_count.is_none() {
                    attach.initial_delivery_count = Some(0);
                }
                Link::Sender(SenderLink::new(
                    handle,
                    name,
                    events,
                    reply,
                    attach.snd_settle_mode,
                    credit_mode,
                ))
            }
            Role::Receiver => Link::Receiver(ReceiverLink::new(
                handle,
                name,
                events,
                reply,
                attach.rcv_settle_mode,
                credit_mode,
                attach.max_message_size,
            )),
        };
        transport.queue_amqp(self.local_channel, &Performative::Attach(attach), None);
        self.links.insert(handle, link);
    }

    /// Handle the peer's responding `attach`: bind handles, mark attached, grant
    /// initial receiver credit, and complete the attach reply.
    pub fn on_peer_attach<S: IoStream>(
        &mut self,
        attach: Attach,
        transport: &mut FramedTransport<S>,
    ) {
        // This is the peer's *response* to a link we initiated: the frame's role
        // is the peer's, so our local endpoint plays the opposite role.
        let Some(&local) = self
            .link_handles
            .get(&(attach.name.clone(), attach.role.opposite()))
        else {
            return;
        };
        // Only bind a link still awaiting its peer attach (ignore a duplicate
        // attach for an already-bound link).
        if self
            .links
            .get(&local)
            .is_none_or(|l| l.remote_handle().is_some())
        {
            return;
        }
        self.remote_handles.bind(attach.handle, local);
        let expected_terminus = self.expects_terminus.remove(&local);

        let windows = self.windows;
        let local_channel = self.local_channel;
        let mut flow_to_send = None;

        if let Some(link) = self.links.get_mut(&local) {
            link.set_remote_handle(attach.handle);
            // A refusal (§2.6.3): the peer answers with a null terminus on the
            // side it was asked to resolve — `source` for a receiver we
            // opened, `target` for a sender — and follows with a `detach`
            // carrying the reason. Leave the attach pending:
            // `on_peer_detach` fails it with that error, so the caller never
            // gets a handle to a link that doesn't exist. (Only when our
            // attach named that terminus: a null one is echoed back null.)
            let refused = expected_terminus
                && match link {
                    Link::Receiver(_) => attach.source.is_none(),
                    Link::Sender(_) => attach.target.is_none(),
                };
            if refused {
                return;
            }
            // The caller stopped waiting (its attach timed out): nobody owns
            // this link, so close it rather than leave it attached.
            if attach_abandoned(link) {
                transport.queue_amqp(
                    local_channel,
                    &Performative::Detach(Detach {
                        handle: local,
                        closed: true,
                        error: None,
                    }),
                    None,
                );
                // Like our own detach: the handle stays reserved until the
                // peer's answering detach.
                self.forget_link_keep_handle(local);
                self.half_closed.insert(local);
                return;
            }
            link.mark_attached();
            if let Link::Receiver(r) = link {
                // Adopt the peer's agreed receiver settle mode (first vs second).
                r.settle_mode = attach.rcv_settle_mode;
                if let Some(idc) = attach.initial_delivery_count {
                    r.credit.delivery_count = idc;
                }
                let grant = r.initial_credit();
                if grant > 0 {
                    r.credit.set_credit(grant);
                    self.metrics.on_credit(r.handle, r.credit.link_credit);
                    flow_to_send = Some(link_flow(r.handle, &r.credit, &windows));
                }
            }
            if let Some(reply) = link.take_pending_attach() {
                let _ = reply.send(Ok(LinkAttached {
                    handle: Handle(local),
                    remote: Box::new(attach),
                }));
            }
        }

        if let Some(flow) = flow_to_send {
            transport.queue_amqp(local_channel, &Performative::Flow(flow), None);
        }
    }

    /// Whether the link an inbound `attach` (carrying `remote_role`) refers to
    /// was initiated locally — i.e. this attach is the peer's *response*,
    /// handled by [`Session::on_peer_attach`]. Matched by name **and** role
    /// (our local endpoint plays `remote_role.opposite()`), so a peer opening a
    /// same-named link in the *other* direction is correctly seen as a new
    /// peer-initiated attach for [`Session::accept_peer_attach`], not a response.
    pub fn knows_link(&self, name: &str, remote_role: Role) -> bool {
        self.link_handles
            .contains_key(&(name.to_string(), remote_role.opposite()))
    }

    /// Diagnostics: per sender link, what is still queued locally, what the
    /// peer has not settled, and how many send futures await an outcome.
    pub fn sender_backlog(&self) -> Vec<SenderBacklog> {
        self.links
            .iter()
            .filter_map(|(h, link)| match link {
                Link::Sender(s) => Some(SenderBacklog {
                    handle: *h,
                    outbox: s.outbox.len(),
                    unsettled: s.unsettled.len(),
                    pending: s.pending.len(),
                    unsettled_ids: s.unsettled.id_range(),
                }),
                _ => None,
            })
            .collect()
    }

    /// Accept a peer-initiated `attach` (server polarity): create the mirror
    /// endpoint (peer sender → our receiver; peer receiver → our sender),
    /// queue our responding `attach`, and — when we are the receiver —
    /// optionally grant `initial_credit` via a `flow`.
    ///
    /// The responding `attach` echoes the peer's `source`/`target` verbatim;
    /// a broker resolves/rewrites the address on `attach` *before* calling
    /// this (mutating the passed-in value), so what it passes is what the
    /// peer sees confirmed.
    ///
    /// `max_message_size` is our per-delivery cap when we mirror as receiver.
    pub fn accept_peer_attach<S: IoStream>(
        &mut self,
        attach: Attach,
        credit_mode: CreditMode,
        initial_credit: u32,
        max_message_size: Option<u64>,
        events: mpsc::Sender<LinkEvent>,
        transport: &mut FramedTransport<S>,
    ) -> Result<AcceptedLink, LinkError> {
        // We take the mirror role of the peer's.
        let our_role = attach.role.opposite();
        // Reject only a duplicate of the *same* link (name + our role); a
        // same-named link in the other direction is a distinct link (§2.6.1).
        if self
            .link_handles
            .contains_key(&(attach.name.clone(), our_role))
        {
            return Err(LinkError::msg(
                ErrorKind::ProtocolViolation,
                format!(
                    "duplicate attach for link name {:?} (role {:?})",
                    attach.name, our_role
                ),
            ));
        }
        let local = self.handles.allocate().ok_or_else(|| {
            LinkError::msg(ErrorKind::Capacity, "handle-max exhausted accepting attach")
        })?;

        let mut response = Attach {
            name: attach.name.clone(),
            handle: local,
            role: our_role,
            snd_settle_mode: attach.snd_settle_mode,
            rcv_settle_mode: attach.rcv_settle_mode,
            source: attach.source.clone(),
            target: attach.target.clone(),
            ..Default::default()
        };

        let mut flow_to_send = None;
        let link = match our_role {
            Role::Receiver => {
                let mut r = ReceiverLink::accepted(
                    local,
                    attach.name.clone(),
                    events,
                    attach.rcv_settle_mode,
                    credit_mode,
                    max_message_size,
                );
                // Adopt the peer sender's initial delivery-count so credit
                // accounting starts aligned (spec §2.6.7).
                if let Some(idc) = attach.initial_delivery_count {
                    r.credit.delivery_count = idc;
                }
                response.max_message_size = max_message_size;
                if initial_credit > 0 {
                    r.credit.set_credit(initial_credit);
                    self.metrics.on_credit(local, r.credit.link_credit);
                    flow_to_send = Some(link_flow(local, &r.credit, &self.windows));
                }
                Link::Receiver(r)
            }
            Role::Sender => {
                // As the sender we declare our initial delivery-count (spec:
                // the sender MUST set it); credit arrives via the peer's flow.
                response.initial_delivery_count = Some(0);
                Link::Sender(SenderLink::accepted(
                    local,
                    attach.name.clone(),
                    events,
                    attach.snd_settle_mode,
                    credit_mode,
                ))
            }
        };

        let mut link = link;
        link.set_remote_handle(attach.handle);
        link.mark_attached();
        self.link_handles
            .insert((attach.name.clone(), our_role), local);
        self.remote_handles.bind(attach.handle, local);
        self.links.insert(local, link);

        transport.queue_amqp(self.local_channel, &Performative::Attach(response), None);
        if let Some(flow) = flow_to_send {
            transport.queue_amqp(self.local_channel, &Performative::Flow(flow), None);
        }
        Ok(AcceptedLink {
            handle: Handle(local),
            role: our_role,
        })
    }

    /// Refuse a peer-initiated attach we cannot honor (e.g. an unresolvable
    /// address), scoped to just that link. Per AMQP 1.0 §2.6.3 the responder
    /// completes the attach with the offending terminus set to null, then
    /// immediately detaches (closed) with the error. No link state is retained,
    /// and the session and its sibling links stay up — a bad address on one
    /// link must not tear the whole session down.
    pub fn refuse_peer_attach<S: IoStream>(
        &mut self,
        attach: &Attach,
        error: AmqpError,
        transport: &mut FramedTransport<S>,
    ) {
        let our_role = match attach.role {
            Role::Sender => Role::Receiver,
            Role::Receiver => Role::Sender,
        };
        // Name the link with a throwaway handle so the attach/detach pair is
        // well-formed; release it right back since we retain no link.
        let handle = self.handles.allocate();
        let local = handle.unwrap_or(0);
        // Null source AND target: the unambiguous "terminus refused" signal
        // regardless of which side the peer asked us to resolve.
        let response = Attach {
            name: attach.name.clone(),
            handle: local,
            role: our_role,
            snd_settle_mode: attach.snd_settle_mode,
            rcv_settle_mode: attach.rcv_settle_mode,
            source: None,
            target: None,
            ..Default::default()
        };
        transport.queue_amqp(self.local_channel, &Performative::Attach(response), None);
        transport.queue_amqp(
            self.local_channel,
            &Performative::Detach(Detach {
                handle: local,
                closed: true,
                error: Some(error),
            }),
            None,
        );
        // Keep the handle (and the peer's mapping) until the peer answers
        // with its own detach — reusing it earlier lets the next link's
        // attach collide with the refused one on the peer's side.
        if handle.is_some() {
            self.remote_handles.bind(attach.handle, local);
            self.half_closed.insert(local);
        }
    }

    /// Enqueue an outbound message on a sender link and try to flush it.
    #[allow(clippy::too_many_arguments)]
    pub fn send_transfer<S: IoStream>(
        &mut self,
        handle: u32,
        body: Bytes,
        settled: bool,
        message_format: u32,
        state: Option<DeliveryState>,
        reply: Option<Reply<DeliveryState, crate::error::SendError>>,
        transport: &mut FramedTransport<S>,
        max_frame_size: usize,
    ) {
        match self.links.get_mut(&handle) {
            Some(Link::Sender(s)) => s.outbox.push_back(PendingSend {
                body,
                settled,
                message_format,
                state,
                reply,
            }),
            _ => {
                if let Some(reply) = reply {
                    let _ = reply.send(Err(crate::error::SendError::msg(
                        ErrorKind::Detached,
                        "no such sender link",
                    )));
                }
                return;
            }
        }
        self.flush_sender(handle, transport, max_frame_size);
    }

    fn flush_sender<S: IoStream>(
        &mut self,
        handle: u32,
        transport: &mut FramedTransport<S>,
        max_frame_size: usize,
    ) {
        self.flush_sender_inner(handle, transport, max_frame_size);
        // Work held back because the connection's write backlog is full is
        // resumed by the owner on `IoEvent::Drained` (`resume_senders`).
        if transport.send_backlogged()
            && let Some(Link::Sender(s)) = self.links.get(&handle)
            && !s.outbox.is_empty()
        {
            transport.note_send_throttled();
        }
    }

    fn flush_sender_inner<S: IoStream>(
        &mut self,
        handle: u32,
        transport: &mut FramedTransport<S>,
        max_frame_size: usize,
    ) {
        let local_channel = self.local_channel;
        let windows = &mut self.windows;
        let Some(Link::Sender(sender)) = self.links.get_mut(&handle) else {
            return;
        };
        let max_payload = max_payload_per_frame(max_frame_size);

        // Finish a partially sent delivery before anything else: its frames
        // must stay contiguous on this link (other links may interleave).
        if sender.in_progress.is_some()
            && !resume_delivery(
                sender,
                transport,
                local_channel,
                handle,
                max_payload,
                windows,
            )
        {
            return;
        }

        while !sender.outbox.is_empty()
            && sender.attached
            && sender.credit.can_send()
            && !transport.send_backlogged()
        {
            // Bound outstanding unsettled deliveries: if the broker grants credit
            // but withholds dispositions, pause unsettled sends (leaving them
            // queued) rather than growing the unsettled/pending maps without
            // limit. Pre-settled sends never accumulate, so they are not gated.
            let front = sender.outbox.front().expect("non-empty");
            if !front.settled
                && sender.unsettled.len() >= crate::link::sender::MAX_UNSETTLED_PER_LINK
            {
                break;
            }
            // One frame of session window is enough to start a delivery: the
            // rest of a multi-frame one follow as the peer's flows reopen the
            // window. Waiting for room for the whole message never ends once
            // the message is larger than the peer's entire window (#57).
            if !windows.can_send() {
                break;
            }
            if front.body.len() > max_payload {
                if start_large_delivery(
                    sender,
                    transport,
                    local_channel,
                    handle,
                    max_payload,
                    windows,
                    &self.metrics,
                ) {
                    continue;
                }
                break;
            }

            // Single-frame fast path: build the transfer here and move the
            // body into the frame (no extra refcount, no out-of-line call).
            let pending = sender.outbox.pop_front().expect("non-empty");
            let delivery_id = windows.next_outgoing_id;
            let tag = sender.next_delivery_tag();
            // Clone the tag for the unsettled map only when the delivery is
            // tracked; the pre-settled fast path moves the single allocation
            // straight into the frame with no extra refcount traffic.
            let tag_for_map = (!pending.settled).then(|| tag.clone());
            let transfer = Transfer {
                handle,
                delivery_id: Some(delivery_id),
                delivery_tag: Some(tag),
                message_format: Some(pending.message_format),
                settled: Some(pending.settled),
                more: false,
                state: pending.state,
                ..Default::default()
            };
            transport.queue_transfer(
                local_channel,
                &Performative::Transfer(transfer),
                pending.body,
            );
            windows.record_outgoing();
            sender.credit.record_sent();
            if pending.settled {
                if let Some(reply) = pending.reply {
                    let _ = reply.send(Ok(DeliveryState::Accepted(Accepted::default())));
                }
            } else {
                sender.unsettled.insert(
                    delivery_id,
                    tag_for_map.expect("unsettled delivery has a tag"),
                    None,
                );
                self.metrics.on_inflight(1);
                if let Some(reply) = pending.reply {
                    sender
                        .pending
                        .insert(delivery_id, (reply, std::time::Instant::now()));
                }
            }
        }

        // Drain completion: if a drain is in progress and we have nothing more to
        // send, consume the remaining credit and echo a flow reporting it.
        if sender.credit.drain && sender.outbox.is_empty() && sender.credit.link_credit > 0 {
            sender.credit.delivery_count = sender
                .credit
                .delivery_count
                .wrapping_add(sender.credit.link_credit);
            sender.credit.link_credit = 0;
            let flow = link_flow(handle, &sender.credit, windows);
            transport.queue_amqp(local_channel, &Performative::Flow(flow), None);
            sender.credit.drain = false;
        }
    }

    /// Handle an inbound transfer (assemble, account, emit, refill credit).
    pub async fn on_transfer<S: IoStream>(
        &mut self,
        transfer: Transfer,
        payload: Option<Bytes>,
        transport: &mut FramedTransport<S>,
    ) -> Result<(), ConnectError> {
        // Session-level accounting first: every transfer frame consumes the
        // session window, including one for a link we already detached
        // (pipelined behind our detach). Skipping it would drift
        // next-incoming-id and eventually stall the peer's whole session.
        let need_session_flow = self
            .windows
            .record_incoming(transfer.delivery_id.unwrap_or(0));
        let Some(local) = self.remote_handles.resolve(transfer.handle) else {
            if need_session_flow {
                self.windows.replenish_incoming();
                let flow = self.windows.build_flow();
                transport.queue_amqp(self.local_channel, &Performative::Flow(flow), None);
            }
            return Ok(());
        };

        let local_channel = self.local_channel;

        // Synchronous assembly + state updates; collect what to emit/queue.
        // Credit is consumer-driven (the Consumer replenishes as it reads), so
        // the driver never grants credit here — that decoupling is what caused a
        // slow consumer to back-pressure (and deadlock) the whole connection.
        let mut emit: Option<(LinkEvent, mpsc::Sender<LinkEvent>)> = None;
        let mut size_exceeded = false;

        if let Some(Link::Receiver(r)) = self.links.get_mut(&local) {
            if transfer.aborted {
                // Abandoned delivery: drop any partial, account the credit, emit nothing.
                r.partial = None;
                r.credit.record_received();
            } else {
                // A continuation transfer must carry the same delivery-id (or none).
                if let (Some(partial), Some(did)) = (r.partial.as_ref(), transfer.delivery_id)
                    && partial.delivery_id().value() != did
                {
                    return Err(ConnectError::msg(
                        ErrorKind::ProtocolViolation,
                        "interleaved delivery-id during multi-frame transfer",
                    ));
                }
                let payload = payload.unwrap_or_default();
                let cap = r.size_cap();
                if r.partial.is_none() && !transfer.more {
                    // Fast path: a single self-contained frame (nothing is being
                    // assembled and this transfer is not continued). The frame's
                    // payload `Bytes` becomes the message body directly — no copy
                    // into an assembly buffer.
                    if payload.len() as u64 > cap {
                        size_exceeded = true;
                    } else {
                        let delivery_id = DeliveryId(transfer.delivery_id.unwrap_or(0));
                        let tag = transfer.delivery_tag.clone().unwrap_or_default();
                        let settled = transfer.settled.unwrap_or(false);
                        r.credit.record_received();
                        if !settled {
                            r.unsettled.insert(delivery_id.value(), tag.clone(), None);
                            self.metrics.on_inflight(1);
                        }
                        let event = LinkEvent::Delivery(IncomingDelivery {
                            handle: Handle(r.handle),
                            delivery_id,
                            delivery_tag: tag,
                            settled,
                            state: transfer.state.clone(),
                            message: payload,
                        });
                        emit = Some((event, r.events.clone()));
                    }
                } else {
                    // Slow path: multi-frame assembly accumulates into a buffer.
                    let complete = if let Some(partial) = r.partial.as_mut() {
                        partial.append(&payload);
                        !transfer.more
                    } else {
                        let delivery_id = DeliveryId(transfer.delivery_id.unwrap_or(0));
                        let tag = transfer.delivery_tag.clone().unwrap_or_default();
                        let settled = transfer.settled.unwrap_or(false);
                        r.partial = Some(PartialDelivery::new(
                            delivery_id,
                            tag,
                            settled,
                            transfer.state.clone(),
                            &payload,
                        ));
                        !transfer.more
                    };

                    if r.partial.as_ref().map(|p| p.len() as u64).unwrap_or(0) > cap {
                        // Refuse oversized deliveries rather than assembling unbounded.
                        r.partial = None;
                        size_exceeded = true;
                    } else if complete {
                        let delivery = r.partial.take().expect("partial present").complete();
                        r.credit.record_received();
                        if !delivery.settled {
                            r.unsettled.insert(
                                delivery.delivery_id.value(),
                                delivery.delivery_tag.clone(),
                                None,
                            );
                            self.metrics.on_inflight(1);
                        }
                        let event = LinkEvent::Delivery(IncomingDelivery {
                            handle: Handle(r.handle),
                            delivery_id: delivery.delivery_id,
                            delivery_tag: delivery.delivery_tag.clone(),
                            settled: delivery.settled,
                            state: delivery.state().cloned(),
                            message: delivery.into_raw(),
                        });
                        emit = Some((event, r.events.clone()));
                    }
                }
            }
        }

        // Replenish the session incoming-window if exhausted.
        if need_session_flow {
            self.windows.replenish_incoming();
            let flow = self.windows.build_flow();
            transport.queue_amqp(local_channel, &Performative::Flow(flow), None);
        }
        if let Some((event, sender)) = emit {
            // Consumer-driven credit guarantees the channel has room, so this is
            // non-blocking on the common path; the awaited fallback is a safety
            // net that never blocks indefinitely under correct credit accounting.
            match sender.try_send(event) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(event)) => {
                    let _ = sender.send(event).await;
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {}
            }
        }
        if size_exceeded {
            self.detach_with_error(
                local,
                transport,
                crate::types::definitions::LinkError::MessageSizeExceeded,
                "assembled message exceeds max-message-size",
            );
        }
        Ok(())
    }

    /// Remove a link from the links table, its name index, and free its local
    /// handle. Centralized so `link_handles` can never drift out of sync with
    /// `links` across the (three) detach paths.
    fn forget_link(&mut self, local: u32) {
        self.forget_link_keep_handle(local);
        self.handles.release(local);
    }

    /// Drop a link's state but keep its handle allocated (half-closed).
    fn forget_link_keep_handle(&mut self, local: u32) {
        self.expects_terminus.remove(&local);
        if let Some(link) = self.links.remove(&local) {
            let key = match &link {
                Link::Sender(s) => (s.name.clone(), Role::Sender),
                Link::Receiver(r) => (r.name.clone(), Role::Receiver),
            };
            self.link_handles.remove(&key);
        }
    }

    /// Detach a link with a peer-facing error and notify the user handle.
    fn detach_with_error<S: IoStream>(
        &mut self,
        local: u32,
        transport: &mut FramedTransport<S>,
        condition: crate::types::definitions::LinkError,
        description: &str,
    ) {
        let error = AmqpError::new(condition, Some(description.to_owned()));
        let remote = self.links.get(&local).and_then(|l| l.remote_handle());
        let events = self.links.get(&local).map(|l| l.events().clone());
        transport.queue_amqp(
            self.local_channel,
            &Performative::Detach(Detach {
                handle: local,
                closed: true,
                error: Some(error.clone()),
            }),
            None,
        );
        if let Some(events) = events {
            let _ = events.try_send(LinkEvent::Detached {
                handle: Handle(local),
                error: Some(error),
            });
        }
        if let Some(r) = remote {
            self.remote_handles.unbind(r);
        }
        self.forget_link(local);
    }

    /// Handle an inbound disposition (resolve our sends or update our receives).
    pub fn on_disposition(&mut self, disposition: Disposition) {
        let first = disposition.first;
        let last = disposition.last.unwrap_or(first);
        let settled = disposition.settled;
        let state = disposition.state;

        match disposition.role {
            // Peer (receiver) is settling deliveries WE sent.
            Role::Receiver => {
                for link in self.links.values_mut() {
                    if let Link::Sender(s) = link {
                        if s.unsettled.is_empty() {
                            continue; // disposition can't reference this link's deliveries
                        }
                        let affected =
                            s.unsettled
                                .apply_disposition(first, last, state.as_ref(), settled);
                        for id in affected {
                            // Complete the send future only on a TERMINAL outcome
                            // (or once the delivery is settled).
                            let resolve = match &state {
                                Some(st) if st.is_terminal() => Some(st.clone()),
                                _ if settled => Some(DeliveryState::Accepted(Accepted::default())),
                                _ => None,
                            };
                            if let Some(rs) = resolve
                                && let Some((reply, sent_at)) = s.pending.remove(&id)
                            {
                                let _ = reply.send(Ok(rs));
                                self.metrics.on_send_to_settle(sent_at.elapsed());
                            }
                            if settled {
                                self.metrics.on_inflight(-1);
                            }
                            if let Some(st) = &state {
                                let _ = s.events.try_send(LinkEvent::Disposition {
                                    handle: Handle(s.handle),
                                    delivery_id: DeliveryId(id),
                                    state: st.clone(),
                                    settled,
                                });
                            }
                        }
                    }
                }
            }
            // Peer (sender) is settling deliveries we received.
            Role::Sender => {
                for link in self.links.values_mut() {
                    if let Link::Receiver(r) = link
                        && !r.unsettled.is_empty()
                    {
                        r.unsettled
                            .apply_disposition(first, last, state.as_ref(), settled);
                    }
                }
            }
        }
    }

    /// Emit a disposition for received deliveries (consumer settle), honoring the
    /// link's settle mode.
    pub fn send_disposition<S: IoStream>(
        &mut self,
        handle: u32,
        first: DeliveryId,
        last: Option<DeliveryId>,
        state: DeliveryState,
        settled: bool,
        transport: &mut FramedTransport<S>,
    ) {
        let f = first.value();
        let l = last.map(|x| x.value()).unwrap_or(f);

        // A `second` receiver proposes the outcome unsettled first; the local
        // settle happens when the sender confirms (handled in `on_disposition`).
        let second_mode = matches!(
            self.links.get(&handle),
            Some(Link::Receiver(r)) if r.settle_mode == ReceiverSettleMode::Second
        );
        let wire_settled = settled && !second_mode;

        let disposition = Disposition {
            role: Role::Receiver,
            first: f,
            last: last.map(|x| x.value()),
            settled: wire_settled,
            state: Some(state.clone()),
            batchable: false,
        };
        transport.queue_amqp(
            self.local_channel,
            &Performative::Disposition(disposition),
            None,
        );

        // Apply only to the owning link (no full-table scan).
        if let Some(Link::Receiver(r)) = self.links.get_mut(&handle)
            && !r.unsettled.is_empty()
        {
            let affected = r
                .unsettled
                .apply_disposition(f, l, Some(&state), wire_settled);
            if wire_settled {
                self.metrics.on_inflight(-(affected.len() as i64));
            }
        }
    }

    /// Grant *additional* receiver credit and advertise it (consumer-driven
    /// auto-replenish; keeps outstanding credit ≈ the channel window).
    pub fn grant_credit<S: IoStream>(
        &mut self,
        handle: u32,
        credit: u32,
        transport: &mut FramedTransport<S>,
    ) {
        let windows = self.windows;
        let local_channel = self.local_channel;
        if let Some(Link::Receiver(r)) = self.links.get_mut(&handle) {
            r.credit.grant(credit);
            self.metrics.on_credit(handle, r.credit.link_credit);
            let flow = link_flow(handle, &r.credit, &windows);
            transport.queue_amqp(local_channel, &Performative::Flow(flow), None);
        }
    }

    /// Resume senders held back by the connection's write backlog: call on
    /// [`IoEvent::Drained`](crate::transport::frame::IoEvent::Drained). Each
    /// is still gated by its credit, the session window and the backlog.
    pub fn resume_senders<S: IoStream>(
        &mut self,
        transport: &mut FramedTransport<S>,
        max_frame_size: usize,
    ) {
        self.flush_stalled(transport, max_frame_size);
    }

    /// Flush every sender with queued work, rotating which goes first so one
    /// link streaming a large delivery cannot keep the others waiting.
    fn flush_stalled<S: IoStream>(
        &mut self,
        transport: &mut FramedTransport<S>,
        max_frame_size: usize,
    ) {
        let mut stalled: Vec<u32> = self
            .links
            .iter()
            .filter_map(|(&h, l)| match l {
                Link::Sender(s) if !s.outbox.is_empty() => Some(h),
                _ => None,
            })
            .collect();
        if stalled.len() > 1 {
            let start = self.flush_cursor % stalled.len();
            stalled.rotate_left(start);
            self.flush_cursor = self.flush_cursor.wrapping_add(1);
        }
        for handle in stalled {
            self.flush_sender(handle, transport, max_frame_size);
        }
    }

    /// Handle an inbound flow (session window + link credit).
    pub fn on_flow<S: IoStream>(
        &mut self,
        flow: Flow,
        transport: &mut FramedTransport<S>,
        max_frame_size: usize,
    ) {
        // Every inbound flow carries the peer's session-window fields; apply
        // them first — this is what reopens our remote-incoming-window.
        self.windows.on_peer_flow(&flow);
        // Apply the link-level credit for a handle-carrying flow...
        if let Some(peer_handle) = flow.handle
            && let Some(local) = self.remote_handles.resolve(peer_handle)
            && let Some(Link::Sender(s)) = self.links.get_mut(&local)
        {
            s.credit
                .apply_flow_as_sender(flow.delivery_count, flow.link_credit, flow.drain);
            self.metrics.on_credit(local, s.credit.link_credit);
            let _ = s.events.try_send(LinkEvent::Credit {
                handle: Handle(local),
                credit: s.credit.link_credit,
                drain: s.credit.drain,
            });
        }
        // ...then flush *every* sender with queued work. The reopened session
        // window is a shared resource: a flow carrying link B's handle still
        // advances the window that link A is stalled on, so flushing only the
        // named link would leave other senders' outboxes stuck indefinitely
        // (a dispatch-driven peer — a broker — never gets a second nudge).
        // Each flush is still gated by that link's own credit + the window, so
        // this neither double-sends nor sends without credit.
        self.flush_stalled(transport, max_frame_size);

        // Respond to an echo request with our current flow state.
        if flow.echo {
            let mut response = self.windows.build_flow();
            if let Some(peer_handle) = flow.handle
                && let Some(local) = self.remote_handles.resolve(peer_handle)
            {
                match self.links.get(&local) {
                    Some(Link::Sender(s)) => {
                        response.handle = Some(local);
                        response.delivery_count = Some(s.credit.delivery_count);
                        response.link_credit = Some(s.credit.link_credit);
                    }
                    Some(Link::Receiver(r)) => {
                        response.handle = Some(local);
                        response.delivery_count = Some(r.credit.delivery_count);
                        response.link_credit = Some(r.credit.link_credit);
                    }
                    None => {}
                }
            }
            transport.queue_amqp(self.local_channel, &Performative::Flow(response), None);
        }
    }

    /// Issue link/session flow (e.g. manual consumer credit).
    pub fn send_flow<S: IoStream>(&mut self, flow: Flow, transport: &mut FramedTransport<S>) {
        // Apply credit locally for receiver links so accounting stays consistent.
        if let Some(peer_handle) = flow.handle
            && let Some(Link::Receiver(r)) = self.links.get_mut(&peer_handle)
            && let Some(lc) = flow.link_credit
        {
            r.credit.set_credit(lc);
        }
        let mut flow = flow;
        let win = self.windows.build_flow();
        flow.next_incoming_id = win.next_incoming_id;
        flow.incoming_window = win.incoming_window;
        flow.next_outgoing_id = win.next_outgoing_id;
        flow.outgoing_window = win.outgoing_window;
        transport.queue_amqp(self.local_channel, &Performative::Flow(flow), None);
    }

    /// Detach a link.
    pub fn detach_link<S: IoStream>(
        &mut self,
        handle: u32,
        closed: bool,
        error: Option<AmqpError>,
        reply: Reply<(), LinkError>,
        transport: &mut FramedTransport<S>,
    ) {
        let remote = self.links.get(&handle).and_then(|l| l.remote_handle());
        if self.links.contains_key(&handle) {
            transport.queue_amqp(
                self.local_channel,
                &Performative::Detach(Detach {
                    handle,
                    closed,
                    error,
                }),
                None,
            );
            match remote {
                // Attached both ways: the handle stays reserved (and the
                // peer's mapping kept) until the peer's answering detach.
                Some(_) => {
                    self.forget_link_keep_handle(handle);
                    self.half_closed.insert(handle);
                }
                None => self.forget_link(handle),
            }
        }
        let _ = reply.send(Ok(()));
    }

    /// Handle the peer's `detach`.
    pub fn on_peer_detach<S: IoStream>(
        &mut self,
        detach: Detach,
        transport: &mut FramedTransport<S>,
    ) {
        let Some(local) = self.remote_handles.resolve(detach.handle) else {
            return;
        };
        // The answer to a detach we sent (or to a refusal): both sides are
        // now detached — release the handle, and do not answer again.
        if self.half_closed.remove(&local) {
            self.remote_handles.unbind(detach.handle);
            self.handles.release(local);
            return;
        }
        // A detach while our attach is still pending is a refusal: fail the
        // attach with the peer's reason instead of handing out a dead link.
        let pending = self
            .links
            .get_mut(&local)
            .and_then(|l| l.take_pending_attach());
        if let Some(reply) = pending {
            let _ = reply.send(Err(refused_attach_error(detach.error.clone())));
        } else if let Some(events) = self.links.get(&local).map(|l| l.events().clone()) {
            let _ = events.try_send(LinkEvent::Detached {
                handle: Handle(local),
                error: detach.error.clone(),
            });
        }
        // Acknowledge the peer's detach.
        transport.queue_amqp(
            self.local_channel,
            &Performative::Detach(Detach {
                handle: local,
                closed: detach.closed,
                error: None,
            }),
            None,
        );
        self.remote_handles.unbind(detach.handle);
        self.forget_link(local);
    }

    /// Dispatch an inbound link performative.
    pub async fn handle_link_frame<S: IoStream>(
        &mut self,
        performative: Performative,
        payload: Option<Bytes>,
        transport: &mut FramedTransport<S>,
        max_frame_size: usize,
    ) -> Result<(), ConnectError> {
        match performative {
            Performative::Attach(a) => self.on_peer_attach(a, transport),
            Performative::Transfer(t) => self.on_transfer(t, payload, transport).await?,
            Performative::Disposition(d) => self.on_disposition(d),
            Performative::Flow(f) => self.on_flow(f, transport, max_frame_size),
            Performative::Detach(d) => self.on_peer_detach(d, transport),
            _ => {}
        }
        Ok(())
    }
}

/// Whether the caller awaiting this link's attach has given up (its reply
/// receiver is gone, e.g. after an attach timeout).
fn attach_abandoned(link: &Link) -> bool {
    let pending = match link {
        Link::Sender(l) => l.pending_attach.as_ref(),
        Link::Receiver(l) => l.pending_attach.as_ref(),
    };
    pending.is_some_and(|reply| reply.is_closed())
}

/// The error a refused attach fails with, classified by the peer's `detach`
/// condition:
/// - a condition retrying won't change (`unauthorized-access`,
///   `not-allowed`, …) → [`ErrorKind::Refused`] (not retryable);
/// - `amqp:link:redirect` → [`ErrorKind::LinkRedirect`];
/// - anything else (`not-found`, `resource-locked`, …, or no error at all,
///   e.g. a queue still recovering) → [`ErrorKind::Detached`] (retryable).
fn refused_attach_error(error: Option<AmqpError>) -> LinkError {
    use crate::types::definitions::{AmqpError as Amqp, ErrorCondition, LinkError as Link};
    let Some(e) = error else {
        return LinkError::msg(ErrorKind::Detached, "terminus refused by peer");
    };
    let kind = match &e.condition {
        ErrorCondition::Amqp(
            Amqp::UnauthorizedAccess
            | Amqp::NotAllowed
            | Amqp::NotImplemented
            | Amqp::InvalidField
            | Amqp::DecodeError
            | Amqp::PreconditionFailed,
        ) => ErrorKind::Refused,
        ErrorCondition::Link(Link::Redirect) => ErrorKind::LinkRedirect,
        _ => ErrorKind::Detached,
    };
    LinkError::from_remote(kind, RemoteError::new(e))
}

/// Build a link-level `flow` from the link credit + session windows.
fn link_flow(handle: u32, credit: &LinkCredit, windows: &SessionWindows) -> Flow {
    let mut flow = windows.build_flow();
    flow.handle = Some(handle);
    flow.delivery_count = Some(credit.delivery_count);
    flow.link_credit = Some(credit.link_credit);
    flow.available = Some(credit.available);
    flow.drain = credit.drain;
    flow
}

/// A conservative upper bound on a `transfer` performative's encoded size
/// (described header + list + every field + an 8-byte delivery-tag), so the
/// payload split can be computed without trial-serializing the performative.
const TRANSFER_PERF_BOUND: usize = 72;

/// Max payload bytes per frame given the negotiated frame size (single-pass:
/// derived from a size bound, never by re-encoding the performative).
fn max_payload_per_frame(max_frame_size: usize) -> usize {
    max_frame_size
        .saturating_sub(8 + TRANSFER_PERF_BOUND)
        .max(1)
}

/// Start a delivery whose body needs more than one transfer frame: queue its
/// first frame and as many continuation frames as the peer's session window
/// allows. Credit and settlement bookkeeping happen here, at the first frame,
/// so a peer flow arriving mid-delivery accounts for it. Returns `true` when
/// the last frame was queued; otherwise the delivery stays at the outbox
/// front with its resume point in `in_progress`.
#[cold]
#[allow(clippy::too_many_arguments)]
fn start_large_delivery<S: IoStream>(
    sender: &mut SenderLink,
    transport: &mut FramedTransport<S>,
    channel: u16,
    handle: u32,
    max_payload: usize,
    windows: &mut SessionWindows,
    metrics: &SharedMetrics,
) -> bool {
    let settled = sender.outbox.front().expect("non-empty").settled;
    let delivery_id = windows.next_outgoing_id;
    let tag = sender.next_delivery_tag();
    let tag_for_map = (!settled).then(|| tag.clone());
    let front = sender.outbox.front_mut().expect("non-empty");
    // An unsettled send's reply waits on the disposition; a pre-settled one
    // stays with the delivery until its last frame is queued.
    let reply = if settled { None } else { front.reply.take() };
    let offset = send_first_frame(
        transport,
        channel,
        handle,
        delivery_id,
        tag,
        settled,
        front.message_format,
        front.state.take(),
        &front.body,
        max_payload,
        windows,
    );
    let offset = send_continuation_frames(
        transport,
        channel,
        handle,
        &front.body,
        offset,
        max_payload,
        windows,
    );
    let complete = offset == front.body.len();
    sender.credit.record_sent();
    if let Some(tag) = tag_for_map {
        sender.unsettled.insert(delivery_id, tag, None);
        metrics.on_inflight(1);
        if let Some(reply) = reply {
            sender
                .pending
                .insert(delivery_id, (reply, std::time::Instant::now()));
        }
    }
    if complete {
        complete_delivery(sender.outbox.pop_front().expect("non-empty"));
    } else {
        sender.in_progress = Some(SendProgress {
            delivery_id,
            offset,
        });
    }
    complete
}

/// Continue the partially sent delivery at the outbox front. It already
/// holds its credit, so only attachment and the session window gate it.
/// Returns `true` once it is finished (fully sent or aborted) and the link
/// may start its next delivery.
#[cold]
fn resume_delivery<S: IoStream>(
    sender: &mut SenderLink,
    transport: &mut FramedTransport<S>,
    channel: u16,
    handle: u32,
    max_payload: usize,
    windows: &mut SessionWindows,
) -> bool {
    let Some(progress) = sender.in_progress else {
        return true;
    };
    if !sender.attached {
        return false;
    }
    let front = sender
        .outbox
        .front()
        .expect("an in-progress delivery stays at the outbox front");
    if !front.settled && !sender.unsettled.contains(progress.delivery_id) {
        // The peer settled it before the last frame (e.g. rejected it early):
        // abort the rest instead of streaming dead bytes.
        if !windows.can_send() {
            return false;
        }
        let abort = Transfer {
            handle,
            aborted: true,
            ..Default::default()
        };
        transport.queue_amqp(channel, &Performative::Transfer(abort), None);
        windows.record_outgoing();
        sender.in_progress = None;
        sender.outbox.pop_front();
        return true;
    }
    let offset = send_continuation_frames(
        transport,
        channel,
        handle,
        &front.body,
        progress.offset,
        max_payload,
        windows,
    );
    if offset < front.body.len() {
        sender.in_progress = Some(SendProgress { offset, ..progress });
        return false;
    }
    sender.in_progress = None;
    complete_delivery(sender.outbox.pop_front().expect("non-empty"));
    true
}

/// Queue the first transfer frame of a delivery (it alone carries the
/// delivery-id, tag, format, settled flag and state) and return how many
/// body bytes it carried. The caller has checked the session window. The
/// performative is serialized exactly once — never re-encoded to probe its
/// size.
#[allow(clippy::too_many_arguments)]
fn send_first_frame<S: IoStream>(
    transport: &mut FramedTransport<S>,
    channel: u16,
    handle: u32,
    delivery_id: u32,
    tag: Bytes,
    settled: bool,
    message_format: u32,
    state: Option<DeliveryState>,
    body: &Bytes,
    max_payload: usize,
    windows: &mut SessionWindows,
) -> usize {
    let end = body.len().min(max_payload);
    let more = end < body.len();
    let chunk = if more {
        body.slice(..end)
    } else {
        body.clone()
    };
    let first = Transfer {
        handle,
        delivery_id: Some(delivery_id),
        delivery_tag: Some(tag),
        message_format: Some(message_format),
        settled: Some(settled),
        more,
        state,
        ..Default::default()
    };
    transport.queue_transfer(channel, &Performative::Transfer(first), chunk);
    windows.record_outgoing();
    end
}

/// Queue continuation frames of a delivery from `offset` while the peer's
/// session window has room, advancing the outgoing-id once per frame; return
/// the new offset (`body.len()` once the last frame is queued).
fn send_continuation_frames<S: IoStream>(
    transport: &mut FramedTransport<S>,
    channel: u16,
    handle: u32,
    body: &Bytes,
    mut offset: usize,
    max_payload: usize,
    windows: &mut SessionWindows,
) -> usize {
    while offset < body.len() && windows.can_send() && !transport.send_backlogged() {
        let end = (offset + max_payload).min(body.len());
        let transfer = Transfer {
            handle,
            more: end < body.len(),
            ..Default::default()
        };
        transport.queue_transfer(
            channel,
            &Performative::Transfer(transfer),
            body.slice(offset..end),
        );
        windows.record_outgoing();
        offset = end;
    }
    offset
}

/// A delivery's last frame is queued: a pre-settled send is done now (an
/// unsettled one's reply already moved to `pending`, awaiting disposition).
fn complete_delivery(done: PendingSend) {
    if let Some(reply) = done.reply {
        let _ = reply.send(Ok(DeliveryState::Accepted(Accepted::default())));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observe::noop_metrics;
    use crate::transport::frame::FrameBody;
    use tokio::io::DuplexStream;

    fn server_session(
        peer_begin: &Begin,
    ) -> (
        Session,
        Begin,
        mpsc::UnboundedReceiver<SessionEvent>,
        FramedTransport<DuplexStream>,
        FramedTransport<DuplexStream>,
    ) {
        let (near, far) = tokio::io::duplex(1 << 16);
        let transport = FramedTransport::new(near, 1 << 16);
        let far = FramedTransport::new(far, 1 << 16);
        let (evt_tx, evt_rx) = mpsc::unbounded_channel();
        let config = SessionConfig {
            incoming_window: 32,
            outgoing_window: 16,
            handle_max: 64,
        };
        let (session, response) = Session::accept_peer_begin(
            SessionId(1),
            0,
            5,
            peer_begin,
            &config,
            evt_tx,
            noop_metrics(),
        );
        (session, response, evt_rx, transport, far)
    }

    fn peer_begin() -> Begin {
        Begin {
            remote_channel: None,
            next_outgoing_id: 7,
            incoming_window: 100,
            outgoing_window: 50,
            handle_max: 8,
            ..Default::default()
        }
    }

    #[test]
    fn accept_peer_begin_maps_immediately_and_responds() {
        let (session, response, _evt, _t, _far) = server_session(&peer_begin());
        assert_eq!(session.phase(), SessionPhase::Mapped);
        assert_eq!(session.remote_channel, Some(5));
        // Windows learned from the peer's begin.
        assert_eq!(session.windows.next_incoming_id, 7);
        assert_eq!(session.windows.remote_incoming_window, 100);
        // Our response names the peer's channel and advertises our config.
        assert_eq!(response.remote_channel, Some(5));
        assert_eq!(response.incoming_window, 32);
        assert_eq!(response.outgoing_window, 16);
        assert_eq!(response.handle_max, 64);
        assert_eq!(response.next_outgoing_id, 0);
    }

    /// AMQP 1.0 §2.6: a refused link's handle stays reserved until the peer
    /// answers with its detach — then it is released, and not answered again.
    #[tokio::test]
    async fn refused_link_handle_is_held_until_the_peer_detaches() {
        let (mut session, _resp, _evt, mut transport, _far) = server_session(&peer_begin());
        let attach = Attach {
            name: "refused".into(),
            handle: 9,
            role: Role::Sender,
            ..Default::default()
        };
        session.refuse_peer_attach(
            &attach,
            AmqpError::new(crate::types::definitions::AmqpError::NotFound, None),
            &mut transport,
        );
        let held = session
            .remote_handles
            .resolve(9)
            .expect("peer handle still mapped");
        assert!(session.half_closed.contains(&held));
        // Not reusable yet: the next allocation picks another handle.
        let next = session.handles.allocate().unwrap();
        assert_ne!(next, held);
        session.handles.release(next);
        // The peer's answering detach releases it (and is not answered).
        let queued = transport.pending_bytes();
        session.on_peer_detach(
            Detach {
                handle: 9,
                closed: true,
                error: None,
            },
            &mut transport,
        );
        assert!(!session.half_closed.contains(&held));
        assert_eq!(session.remote_handles.resolve(9), None);
        assert_eq!(session.handles.allocate(), Some(held), "released for reuse");
        assert_eq!(
            transport.pending_bytes(),
            queued,
            "no second detach was queued"
        );
    }

    /// A transfer for a link we no longer have (pipelined behind our
    /// detach) still consumes the session window, so next-incoming-id stays
    /// in step with the peer.
    #[tokio::test]
    async fn transfer_on_unmapped_handle_still_advances_the_session_window() {
        let (mut session, _resp, _evt, mut transport, _far) = server_session(&peer_begin());
        let before = session.windows.next_incoming_id;
        let transfer = Transfer {
            handle: 42,
            delivery_id: Some(0),
            ..Default::default()
        };
        session
            .on_transfer(transfer, Some(Bytes::from_static(b"x")), &mut transport)
            .await
            .expect("ignored, not an error");
        assert_eq!(session.windows.next_incoming_id, before.wrapping_add(1));
    }

    #[tokio::test]
    async fn accept_peer_attach_as_receiver_grants_credit_and_delivers() {
        let (mut session, _resp, _evt, mut transport, mut far) = server_session(&peer_begin());
        let (link_tx, mut link_rx) = mpsc::channel(16);

        // Peer attaches as SENDER (a producer publishing to us).
        let attach = Attach {
            name: "up".into(),
            handle: 3,
            role: Role::Sender,
            initial_delivery_count: Some(5),
            ..Default::default()
        };
        let accepted = session
            .accept_peer_attach(
                attach,
                CreditMode::Manual,
                10,
                Some(1 << 20),
                link_tx,
                &mut transport,
            )
            .expect("accepted");
        assert_eq!(accepted.role, Role::Receiver);
        transport.flush().await.unwrap();

        // The peer sees our responding attach (mirror role), then the credit flow.
        let frame = far.read_frame().await.unwrap();
        match frame.body {
            FrameBody::Amqp(Performative::Attach(a), _) => {
                assert_eq!(a.name, "up");
                assert_eq!(a.role, Role::Receiver);
                assert_eq!(a.handle, accepted.handle.0);
                assert_eq!(a.max_message_size, Some(1 << 20));
            }
            other => panic!("expected attach, got {other:?}"),
        }
        let frame = far.read_frame().await.unwrap();
        match frame.body {
            FrameBody::Amqp(Performative::Flow(f), _) => {
                assert_eq!(f.handle, Some(accepted.handle.0));
                assert_eq!(f.link_credit, Some(10));
                // Credit accounting starts from the peer's initial-delivery-count.
                assert_eq!(f.delivery_count, Some(5));
            }
            other => panic!("expected flow, got {other:?}"),
        }

        // An inbound transfer on the peer's handle routes to our mirror link.
        let transfer = Transfer {
            handle: 3,
            delivery_id: Some(0),
            delivery_tag: Some(Bytes::from_static(b"t0")),
            settled: Some(true),
            ..Default::default()
        };
        session
            .on_transfer(
                transfer,
                Some(Bytes::from_static(b"payload")),
                &mut transport,
            )
            .await
            .unwrap();
        match link_rx.try_recv().expect("delivery emitted") {
            LinkEvent::Delivery(d) => {
                assert_eq!(&d.message[..], b"payload");
                assert!(d.settled);
            }
            other => panic!("expected delivery, got {other:?}"),
        }
    }

    /// Refusing an attach (unresolvable address) completes the attach with a
    /// null source/target then immediately detaches (closed) with the error —
    /// a link-scoped refusal that leaves the session and its handles intact.
    #[tokio::test]
    async fn refuse_peer_attach_responds_null_terminus_then_detaches() {
        let (mut session, _resp, _evt, mut transport, mut far) = server_session(&peer_begin());
        let attach = Attach {
            name: "bad".into(),
            handle: 4,
            role: Role::Receiver, // peer wants to consume from an address we can't resolve
            source: Some(crate::types::messaging::Source::new("/nope")),
            ..Default::default()
        };
        let err = AmqpError::new(
            crate::types::definitions::AmqpError::NotFound,
            Some("no queue".into()),
        );
        session.refuse_peer_attach(&attach, err, &mut transport);
        transport.flush().await.unwrap();

        // Attach response first: our (mirror) role, null source AND target.
        match far.read_frame().await.unwrap().body {
            FrameBody::Amqp(Performative::Attach(a), _) => {
                assert_eq!(a.name, "bad");
                assert_eq!(a.role, Role::Sender);
                assert!(a.source.is_none(), "refused source must be null");
                assert!(a.target.is_none(), "refused target must be null");
            }
            other => panic!("expected attach, got {other:?}"),
        }
        // ...then a closed detach carrying the error.
        match far.read_frame().await.unwrap().body {
            FrameBody::Amqp(Performative::Detach(d), _) => {
                assert!(d.closed);
                assert!(d.error.is_some(), "detach carries the refusal error");
            }
            other => panic!("expected detach, got {other:?}"),
        }
        // The throwaway handle was released: the session can still attach links.
        assert!(!session.knows_link("bad", Role::Sender));
    }

    /// Our side of a refusal (#47): a receiver we attach is answered with a
    /// null `source` then a `detach` carrying the reason. The attach must fail
    /// with that reason, not resolve as attached.
    #[tokio::test]
    async fn refused_receiver_attach_fails_with_detach_error() {
        let (mut session, _resp, _evt, mut transport, mut far) = server_session(&peer_begin());
        let (link_tx, _link_rx) = mpsc::channel(16);
        let (reply_tx, mut reply_rx) = tokio::sync::oneshot::channel();
        session.attach_link(
            Attach {
                name: "r".into(),
                role: Role::Receiver,
                source: Some(crate::types::messaging::Source::new("/queues/b")),
                ..Default::default()
            },
            CreditMode::Manual,
            link_tx,
            reply_tx,
            &mut transport,
        );
        transport.flush().await.unwrap();
        let _ = far.read_frame().await.unwrap(); // our attach

        // Peer refuses: null source and target...
        session.on_peer_attach(
            Attach {
                name: "r".into(),
                handle: 7,
                role: Role::Sender,
                ..Default::default()
            },
            &mut transport,
        );
        assert!(
            reply_rx.try_recv().is_err(),
            "a null-terminus attach must not resolve the pending attach"
        );

        // ...then detaches with the reason.
        session.on_peer_detach(
            Detach {
                handle: 7,
                closed: true,
                error: Some(AmqpError::new(
                    crate::types::definitions::AmqpError::UnauthorizedAccess,
                    Some("no receive grant".into()),
                )),
            },
            &mut transport,
        );
        let err = reply_rx
            .try_recv()
            .expect("attach resolved by the detach")
            .expect_err("a refused attach is an error");
        assert_eq!(err.kind(), ErrorKind::Refused);
        assert!(!err.is_retryable(), "a permission refusal isn't retryable");
        assert_eq!(
            err.remote()
                .expect("peer error carried")
                .condition()
                .as_str(),
            "amqp:unauthorized-access"
        );
        // The detach is acknowledged and the link forgotten.
        transport.flush().await.unwrap();
        match far.read_frame().await.unwrap().body {
            FrameBody::Amqp(Performative::Detach(d), _) => assert!(d.error.is_none()),
            other => panic!("expected detach ack, got {other:?}"),
        }
        assert!(!session.knows_link("r", Role::Sender));
    }

    /// A refused sender (null `target`) whose detach carries no error still
    /// fails, with a generic refusal.
    #[tokio::test]
    async fn refused_sender_attach_without_error_fails_generically() {
        let (mut session, _resp, _evt, mut transport, _far) = server_session(&peer_begin());
        let (link_tx, _link_rx) = mpsc::channel(16);
        let (reply_tx, mut reply_rx) = tokio::sync::oneshot::channel();
        session.attach_link(
            Attach {
                name: "s".into(),
                role: Role::Sender,
                target: Some(crate::types::messaging::TargetArchetype::Target(Box::new(
                    crate::types::messaging::Target::new("/queues/b"),
                ))),
                ..Default::default()
            },
            CreditMode::Manual,
            link_tx,
            reply_tx,
            &mut transport,
        );
        session.on_peer_attach(
            Attach {
                name: "s".into(),
                handle: 3,
                role: Role::Receiver,
                // A refusing peer may still echo our source; only the target
                // it was asked to resolve matters.
                source: Some(crate::types::messaging::Source::new("me")),
                ..Default::default()
            },
            &mut transport,
        );
        assert!(reply_rx.try_recv().is_err());
        session.on_peer_detach(
            Detach {
                handle: 3,
                closed: true,
                error: None,
            },
            &mut transport,
        );
        let err = reply_rx
            .try_recv()
            .expect("attach resolved by the detach")
            .expect_err("a refused attach is an error");
        assert_eq!(err.kind(), ErrorKind::Detached);
        assert!(err.remote().is_none());
        assert!(err.to_string().contains("terminus refused"));
    }

    /// Attach a receiver named `name` and return its pending reply.
    fn pending_receiver<S: IoStream>(
        session: &mut Session,
        name: &str,
        source: Option<&str>,
        transport: &mut FramedTransport<S>,
    ) -> tokio::sync::oneshot::Receiver<Result<LinkAttached, LinkError>> {
        let (link_tx, _link_rx) = mpsc::channel(16);
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        session.attach_link(
            Attach {
                name: name.into(),
                role: Role::Receiver,
                source: source.map(crate::types::messaging::Source::new),
                ..Default::default()
            },
            CreditMode::Manual,
            link_tx,
            reply_tx,
            transport,
        );
        reply_rx
    }

    /// Answer `name` with a null terminus (peer handle `peer`), detach with
    /// `error`, and return the attach's error.
    fn refuse<S: IoStream>(
        session: &mut Session,
        name: &str,
        peer: u32,
        error: Option<AmqpError>,
        mut reply: tokio::sync::oneshot::Receiver<Result<LinkAttached, LinkError>>,
        transport: &mut FramedTransport<S>,
    ) -> LinkError {
        session.on_peer_attach(
            Attach {
                name: name.into(),
                handle: peer,
                role: Role::Sender,
                ..Default::default()
            },
            transport,
        );
        session.on_peer_detach(
            Detach {
                handle: peer,
                closed: true,
                error,
            },
            transport,
        );
        reply.try_recv().expect("resolved").expect_err("refused")
    }

    /// A refusal is classified by its condition: one that may clear stays
    /// retryable (`Detached`), a permanent one is `Refused`, a redirect is a
    /// `LinkRedirect`.
    #[tokio::test]
    async fn refused_attach_kind_follows_the_condition() {
        use crate::types::definitions::{AmqpError as Amqp, ErrorCondition, LinkError as LinkCond};
        let (mut session, _resp, _evt, mut transport, _far) = server_session(&peer_begin());
        let cases = [
            (ErrorCondition::Amqp(Amqp::NotFound), ErrorKind::Detached),
            (
                ErrorCondition::Amqp(Amqp::ResourceLocked),
                ErrorKind::Detached,
            ),
            (ErrorCondition::Amqp(Amqp::NotAllowed), ErrorKind::Refused),
            (
                ErrorCondition::Link(LinkCond::Redirect),
                ErrorKind::LinkRedirect,
            ),
        ];
        for (i, (condition, kind)) in cases.into_iter().enumerate() {
            let name = format!("c{i}");
            let reply = pending_receiver(&mut session, &name, Some("/q"), &mut transport);
            let err = refuse(
                &mut session,
                &name,
                10 + i as u32,
                Some(AmqpError {
                    condition,
                    description: None,
                    info: None,
                }),
                reply,
                &mut transport,
            );
            assert_eq!(err.kind(), kind, "{name}");
            assert!(err.remote().is_some(), "{name}");
        }
    }

    /// A caller that attaches with the terminus null gets it echoed back null
    /// by an accepting peer: that's not a refusal.
    #[tokio::test]
    async fn null_terminus_we_sent_is_not_a_refusal() {
        let (mut session, _resp, _evt, mut transport, _far) = server_session(&peer_begin());
        let mut reply = pending_receiver(&mut session, "bare", None, &mut transport);
        session.on_peer_attach(
            Attach {
                name: "bare".into(),
                handle: 2,
                role: Role::Sender,
                ..Default::default()
            },
            &mut transport,
        );
        reply
            .try_recv()
            .expect("resolved at once")
            .expect("accepted, not refused");
    }

    /// The caller gave up waiting (attach timeout): when the peer's answer
    /// arrives, the orphaned link is detached, and its handle is freed once
    /// the peer answers that detach.
    #[tokio::test]
    async fn abandoned_attach_is_detached_when_answered() {
        let (mut session, _resp, _evt, mut transport, mut far) = server_session(&peer_begin());
        let reply = pending_receiver(&mut session, "late", Some("/q"), &mut transport);
        transport.flush().await.unwrap();
        let _ = far.read_frame().await.unwrap(); // our attach
        drop(reply);
        session.on_peer_attach(
            Attach {
                name: "late".into(),
                handle: 5,
                role: Role::Sender,
                source: Some(crate::types::messaging::Source::new("/q")),
                ..Default::default()
            },
            &mut transport,
        );
        transport.flush().await.unwrap();
        match far.read_frame().await.unwrap().body {
            FrameBody::Amqp(Performative::Detach(d), _) => {
                assert_eq!(d.handle, 0);
                assert!(d.closed);
            }
            other => panic!("expected our detach, got {other:?}"),
        }
        assert!(!session.knows_link("late", Role::Sender), "link forgotten");
        assert!(
            session.half_closed.contains(&0),
            "handle held until answered"
        );
        session.on_peer_detach(
            Detach {
                handle: 5,
                closed: true,
                error: None,
            },
            &mut transport,
        );
        assert!(!session.half_closed.contains(&0), "handle released");
    }

    /// A peer that ends the session instead of answering an attach fails the
    /// attach with the session's reason.
    #[tokio::test]
    async fn session_end_fails_pending_attaches() {
        let (mut session, _resp, _evt, mut transport, _far) = server_session(&peer_begin());
        let mut reply = pending_receiver(&mut session, "e", Some("/q"), &mut transport);
        session.on_peer_end(Some(AmqpError::new(
            crate::types::definitions::AmqpError::UnauthorizedAccess,
            None,
        )));
        let err = reply
            .try_recv()
            .expect("resolved")
            .expect_err("failed by the end");
        assert_eq!(err.kind(), ErrorKind::PeerClosed);
        assert_eq!(
            err.remote().unwrap().condition().as_str(),
            "amqp:unauthorized-access"
        );
    }

    /// The accepted case is unchanged: a receiver answered with a source
    /// resolves as attached.
    #[tokio::test]
    async fn accepted_receiver_attach_resolves_ok() {
        let (mut session, _resp, _evt, mut transport, _far) = server_session(&peer_begin());
        let (link_tx, _link_rx) = mpsc::channel(16);
        let (reply_tx, mut reply_rx) = tokio::sync::oneshot::channel();
        session.attach_link(
            Attach {
                name: "ok".into(),
                role: Role::Receiver,
                source: Some(crate::types::messaging::Source::new("/queues/a")),
                ..Default::default()
            },
            CreditMode::Manual,
            link_tx,
            reply_tx,
            &mut transport,
        );
        session.on_peer_attach(
            Attach {
                name: "ok".into(),
                handle: 1,
                role: Role::Sender,
                source: Some(crate::types::messaging::Source::new("/queues/a")),
                ..Default::default()
            },
            &mut transport,
        );
        let attached = reply_rx
            .try_recv()
            .expect("resolved")
            .expect("an accepted attach is Ok");
        assert_eq!(attached.handle, Handle(0));
    }

    #[tokio::test]
    async fn accept_peer_attach_as_sender_sends_once_credited() {
        let (mut session, _resp, _evt, mut transport, mut far) = server_session(&peer_begin());
        let (link_tx, _link_rx) = mpsc::channel(16);

        // Peer attaches as RECEIVER (a consumer subscribing from us).
        let attach = Attach {
            name: "down".into(),
            handle: 9,
            role: Role::Receiver,
            ..Default::default()
        };
        let accepted = session
            .accept_peer_attach(attach, CreditMode::Manual, 0, None, link_tx, &mut transport)
            .expect("accepted");
        assert_eq!(accepted.role, Role::Sender);
        transport.flush().await.unwrap();
        let frame = far.read_frame().await.unwrap();
        match frame.body {
            FrameBody::Amqp(Performative::Attach(a), _) => {
                assert_eq!(a.role, Role::Sender);
                // A sender MUST declare its initial delivery-count.
                assert_eq!(a.initial_delivery_count, Some(0));
            }
            other => panic!("expected attach, got {other:?}"),
        }

        // Consumer grants credit via flow (identifying the link by ITS handle).
        let flow = Flow {
            next_incoming_id: Some(0),
            incoming_window: 100,
            next_outgoing_id: 0,
            outgoing_window: 100,
            handle: Some(9),
            link_credit: Some(5),
            delivery_count: Some(0),
            ..Default::default()
        };
        session.on_flow(flow, &mut transport, 1 << 16);

        // Now a queued message flushes as a transfer.
        session.send_transfer(
            accepted.handle.0,
            Bytes::from_static(b"queued message"),
            true,
            0,
            None,
            None,
            &mut transport,
            1 << 16,
        );
        transport.flush().await.unwrap();
        let frame = far.read_frame().await.unwrap();
        match frame.body {
            FrameBody::Amqp(Performative::Transfer(t), payload) => {
                assert_eq!(t.handle, accepted.handle.0);
                assert_eq!(payload.as_deref(), Some(&b"queued message"[..]));
            }
            other => panic!("expected transfer, got {other:?}"),
        }
    }

    /// A peer may open a sender and a receiver that SHARE a link name on one
    /// session — AMQP 1.0 §2.6.1 identifies a link by name AND role. Both must
    /// attach. Regression: the broker once keyed links by name alone, so the
    /// second same-named attach was misrouted/dropped, breaking Qpid Proton's
    /// default link naming (`<container>-<address>` for both directions).
    #[tokio::test]
    async fn same_name_sender_and_receiver_both_attach() {
        let begin = peer_begin();
        let (mut session, _resp, _evt, mut transport, _far) = server_session(&begin);

        // Peer's sender named "shared" (we mirror as receiver).
        let (tx1, _rx1) = mpsc::channel(16);
        let s = session
            .accept_peer_attach(
                Attach {
                    name: "shared".into(),
                    handle: 0,
                    role: Role::Sender,
                    ..Default::default()
                },
                CreditMode::Manual,
                0,
                None,
                tx1,
                &mut transport,
            )
            .expect("sender attach accepted");

        // Peer's receiver with the SAME name (we mirror as sender).
        let (tx2, _rx2) = mpsc::channel(16);
        let r = session
            .accept_peer_attach(
                Attach {
                    name: "shared".into(),
                    handle: 1,
                    role: Role::Receiver,
                    ..Default::default()
                },
                CreditMode::Manual,
                0,
                None,
                tx2,
                &mut transport,
            )
            .expect("same-name receiver attach accepted");

        assert_ne!(
            s.handle, r.handle,
            "the two links get distinct local handles"
        );

        // A genuine duplicate (same name AND same role) is still refused.
        let (tx3, _rx3) = mpsc::channel(16);
        let dup = session.accept_peer_attach(
            Attach {
                name: "shared".into(),
                handle: 2,
                role: Role::Sender,
                ..Default::default()
            },
            CreditMode::Manual,
            0,
            None,
            tx3,
            &mut transport,
        );
        assert!(
            dup.is_err(),
            "a same-name same-role duplicate is still rejected"
        );
    }

    #[tokio::test]
    async fn session_flow_without_handle_resumes_stalled_senders() {
        // Peer advertises a 2-transfer incoming window; we have credit for 3.
        let begin = Begin {
            incoming_window: 2,
            ..peer_begin()
        };
        let (mut session, _resp, _evt, mut transport, mut far) = server_session(&begin);
        let (link_tx, _link_rx) = mpsc::channel(16);
        let attach = Attach {
            name: "down".into(),
            handle: 9,
            role: Role::Receiver,
            ..Default::default()
        };
        let accepted = session
            .accept_peer_attach(attach, CreditMode::Manual, 0, None, link_tx, &mut transport)
            .expect("accepted");
        // Grant link credit 3 via a handle flow.
        session.on_flow(
            Flow {
                next_incoming_id: Some(0),
                incoming_window: 2,
                next_outgoing_id: 0,
                outgoing_window: 100,
                handle: Some(9),
                link_credit: Some(3),
                delivery_count: Some(0),
                ..Default::default()
            },
            &mut transport,
            1 << 16,
        );
        for _ in 0..3 {
            session.send_transfer(
                accepted.handle.0,
                Bytes::from_static(b"m"),
                true,
                0,
                None,
                None,
                &mut transport,
                1 << 16,
            );
        }
        transport.flush().await.unwrap();
        // Attach response + exactly 2 transfers (window-limited); the third is
        // stalled in the outbox.
        let mut transfers = 0;
        for _ in 0..3 {
            match far.read_frame().await.unwrap().body {
                FrameBody::Amqp(Performative::Transfer(_), _) => transfers += 1,
                FrameBody::Amqp(Performative::Attach(_), _) => {}
                other => panic!("unexpected frame {other:?}"),
            }
        }
        assert_eq!(transfers, 2, "third transfer must be window-stalled");

        // A pure SESSION flow (no handle) reopens the window: the stalled
        // transfer must flush without any link-level flow or new send.
        session.on_flow(
            Flow {
                next_incoming_id: Some(2),
                incoming_window: 100,
                next_outgoing_id: 0,
                outgoing_window: 100,
                ..Default::default()
            },
            &mut transport,
            1 << 16,
        );
        transport.flush().await.unwrap();
        match far.read_frame().await.unwrap().body {
            FrameBody::Amqp(Performative::Transfer(_), _) => {}
            other => panic!("expected the stalled transfer, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn flow_carrying_one_handle_still_unstalls_other_senders() {
        // Two consumer links (broker is sender to each) share a session whose
        // remote-incoming-window is tiny. Link A fills the window and stalls
        // with a message still queued. A flow carrying link B's handle reopens
        // the shared session window — link A's stalled message must flush.
        let begin = Begin {
            incoming_window: 1, // peer will accept only 1 transfer before flow
            ..peer_begin()
        };
        let (mut session, _resp, _evt, mut transport, mut far) = server_session(&begin);
        let (tx, _rx) = mpsc::channel(16);

        let attach = |name: &str, handle: u32| Attach {
            name: name.into(),
            handle,
            role: Role::Receiver,
            ..Default::default()
        };
        let a = session
            .accept_peer_attach(
                attach("A", 1),
                CreditMode::Manual,
                0,
                None,
                tx.clone(),
                &mut transport,
            )
            .expect("A");
        let b = session
            .accept_peer_attach(
                attach("B", 2),
                CreditMode::Manual,
                0,
                None,
                tx,
                &mut transport,
            )
            .expect("B");

        // Credit both links generously (link credit is not the bottleneck here).
        for peer_h in [1u32, 2] {
            session.on_flow(
                Flow {
                    next_incoming_id: Some(0),
                    incoming_window: 1,
                    next_outgoing_id: 0,
                    outgoing_window: 100,
                    handle: Some(peer_h),
                    link_credit: Some(10),
                    delivery_count: Some(0),
                    ..Default::default()
                },
                &mut transport,
                1 << 16,
            );
        }

        // Queue two messages on A: the first consumes the 1-frame window, the
        // second is stuck.
        for body in [&b"a1"[..], &b"a2"[..]] {
            session.send_transfer(
                a.handle.0,
                Bytes::copy_from_slice(body),
                true,
                0,
                None,
                None,
                &mut transport,
                1 << 16,
            );
        }
        transport.flush().await.unwrap();
        // Drain frames emitted so far; exactly one A transfer got out.
        let mut a_transfers = 0;
        while let Ok(Ok(f)) =
            tokio::time::timeout(std::time::Duration::from_millis(50), far.read_frame()).await
        {
            if let FrameBody::Amqp(Performative::Transfer(_), _) = f.body {
                a_transfers += 1;
            }
        }
        assert_eq!(a_transfers, 1, "window allowed only the first transfer");

        // A flow that names link B reopens the shared session window. The fix:
        // A's stalled second message must now flush even though the flow was
        // "for" B.
        session.on_flow(
            Flow {
                next_incoming_id: Some(1),
                incoming_window: 100,
                next_outgoing_id: 0,
                outgoing_window: 100,
                handle: Some(2), // link B's handle — NOT the stalled link A
                link_credit: Some(10),
                delivery_count: Some(0),
                ..Default::default()
            },
            &mut transport,
            1 << 16,
        );
        transport.flush().await.unwrap();
        let f = tokio::time::timeout(std::time::Duration::from_millis(200), far.read_frame())
            .await
            .expect("A's stalled transfer must flush")
            .unwrap();
        match f.body {
            FrameBody::Amqp(Performative::Transfer(_), payload) => {
                assert_eq!(payload.as_deref(), Some(&b"a2"[..]));
            }
            other => panic!("expected A's stalled transfer, got {other:?}"),
        }
        let _ = b;
    }

    #[tokio::test]
    async fn accept_peer_attach_rejects_duplicates_and_exhaustion() {
        let (mut session, _resp, _evt, mut transport, _far) = server_session(&peer_begin());
        let (link_tx, _link_rx) = mpsc::channel(16);

        let attach = Attach {
            name: "dup".into(),
            handle: 1,
            role: Role::Sender,
            ..Default::default()
        };
        session
            .accept_peer_attach(
                attach.clone(),
                CreditMode::Manual,
                0,
                None,
                link_tx.clone(),
                &mut transport,
            )
            .expect("first attach accepted");
        let err = session
            .accept_peer_attach(attach, CreditMode::Manual, 0, None, link_tx, &mut transport)
            .expect_err("duplicate rejected");
        assert_eq!(err.kind(), ErrorKind::ProtocolViolation);
    }

    #[tokio::test]
    async fn accept_peer_attach_respects_handle_max() {
        // Peer advertises handle-max 0: exactly one handle is available.
        let begin = Begin {
            handle_max: 0,
            ..peer_begin()
        };
        let (mut session, _resp, _evt, mut transport, _far) = server_session(&begin);
        let (link_tx, _link_rx) = mpsc::channel(16);

        let attach = |name: &str, handle: u32| Attach {
            name: name.into(),
            handle,
            role: Role::Sender,
            ..Default::default()
        };
        session
            .accept_peer_attach(
                attach("a", 0),
                CreditMode::Manual,
                0,
                None,
                link_tx.clone(),
                &mut transport,
            )
            .expect("first fits under handle-max");
        let err = session
            .accept_peer_attach(
                attach("b", 1),
                CreditMode::Manual,
                0,
                None,
                link_tx,
                &mut transport,
            )
            .expect_err("second exceeds handle-max");
        assert_eq!(err.kind(), ErrorKind::Capacity);
    }

    // ---- large deliveries spanning session-window updates (#57) ----

    /// A frame size that leaves exactly 10 body bytes per transfer frame.
    const SMALL_FRAME: usize = 8 + TRANSFER_PERF_BOUND + 10;
    /// The peer's handle for our sender link in [`sender_with_window`].
    const PEER_HANDLE: u32 = 9;

    /// A mapped server session with one accepted sender link: the peer
    /// advertises a `window`-frame incoming window and grants `credit`.
    async fn sender_with_window(
        window: u32,
        credit: u32,
    ) -> (
        Session,
        FramedTransport<DuplexStream>,
        FramedTransport<DuplexStream>,
        u32,
        mpsc::Receiver<LinkEvent>,
    ) {
        let begin = Begin {
            incoming_window: window,
            ..peer_begin()
        };
        let (mut session, _resp, _evt, mut transport, mut far) = server_session(&begin);
        let (link_tx, link_rx) = mpsc::channel(16);
        let accepted = session
            .accept_peer_attach(
                Attach {
                    name: "big".into(),
                    handle: PEER_HANDLE,
                    role: Role::Receiver,
                    ..Default::default()
                },
                CreditMode::Manual,
                0,
                None,
                link_tx,
                &mut transport,
            )
            .expect("accepted");
        session.on_flow(
            Flow {
                next_incoming_id: Some(0),
                incoming_window: window,
                outgoing_window: 100,
                handle: Some(PEER_HANDLE),
                link_credit: Some(credit),
                delivery_count: Some(0),
                ..Default::default()
            },
            &mut transport,
            SMALL_FRAME,
        );
        transport.flush().await.unwrap();
        match far.read_frame().await.unwrap().body {
            FrameBody::Amqp(Performative::Attach(_), _) => {}
            other => panic!("expected our attach, got {other:?}"),
        }
        (session, transport, far, accepted.handle.0, link_rx)
    }

    /// The peer has seen `seen` of our transfers and reopens its window to
    /// `window`.
    fn reopen(
        session: &mut Session,
        transport: &mut FramedTransport<DuplexStream>,
        seen: u32,
        window: u32,
    ) {
        session.on_flow(
            Flow {
                next_incoming_id: Some(seen),
                incoming_window: window,
                outgoing_window: 100,
                ..Default::default()
            },
            transport,
            SMALL_FRAME,
        );
    }

    /// Flush and read exactly `n` frames, which must all be transfers; then
    /// check that nothing else was sent.
    async fn transfers(
        transport: &mut FramedTransport<DuplexStream>,
        far: &mut FramedTransport<DuplexStream>,
        n: usize,
    ) -> Vec<(Transfer, Bytes)> {
        transport.flush().await.unwrap();
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(1), far.read_frame())
                .await
                .unwrap_or_else(|_| panic!("only {i} of {n} expected transfers were sent"));
            match frame.unwrap().body {
                FrameBody::Amqp(Performative::Transfer(t), payload) => {
                    out.push((t, payload.unwrap_or_default()))
                }
                other => panic!("expected a transfer, got {other:?}"),
            }
        }
        assert_quiet(far).await;
        out
    }

    async fn assert_quiet(far: &mut FramedTransport<DuplexStream>) {
        let next =
            tokio::time::timeout(std::time::Duration::from_millis(20), far.read_frame()).await;
        assert!(
            next.is_err(),
            "unexpected extra frame: {:?}",
            next.map(|f| f.map(|f| f.body))
        );
    }

    fn body(len: usize) -> Bytes {
        (0..len).map(|i| i as u8).collect::<Vec<u8>>().into()
    }

    fn send(
        session: &mut Session,
        transport: &mut FramedTransport<DuplexStream>,
        handle: u32,
        payload: Bytes,
        settled: bool,
    ) -> tokio::sync::oneshot::Receiver<Result<DeliveryState, crate::error::SendError>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        session.send_transfer(
            handle,
            payload,
            settled,
            0,
            None,
            Some(tx),
            transport,
            SMALL_FRAME,
        );
        rx
    }

    #[tokio::test]
    async fn delivery_larger_than_the_peer_window_streams_across_flows() {
        // A 5-frame message against a 2-frame window: before #57 nothing was
        // ever sent, because the whole message had to fit the window.
        let (mut session, mut transport, mut far, handle, _events) =
            sender_with_window(2, 10).await;
        let message = body(50);
        let mut reply = send(&mut session, &mut transport, handle, message.clone(), false);

        let mut got = transfers(&mut transport, &mut far, 2).await;
        let (first, _) = &got[0];
        assert_eq!(first.delivery_id, Some(0));
        assert!(first.delivery_tag.is_some());
        assert_eq!(first.settled, Some(false));
        assert!(first.more);
        assert!(got[1].0.delivery_id.is_none() && got[1].0.delivery_tag.is_none());
        assert!(got[1].0.more);

        reopen(&mut session, &mut transport, 2, 2);
        got.extend(transfers(&mut transport, &mut far, 2).await);
        reopen(&mut session, &mut transport, 4, 2);
        got.extend(transfers(&mut transport, &mut far, 1).await);
        assert!(!got[4].0.more, "last frame ends the delivery");
        assert!(
            got[2..4]
                .iter()
                .all(|(t, _)| t.more && t.delivery_id.is_none())
        );
        let wire: Vec<u8> = got.iter().flat_map(|(_, b)| b.iter().copied()).collect();
        assert_eq!(wire, message, "body arrives intact and in order");

        assert!(
            reply.try_recv().is_err(),
            "unsettled send waits for the disposition"
        );
        session.on_disposition(Disposition {
            role: Role::Receiver,
            first: 0,
            settled: true,
            state: Some(DeliveryState::Accepted(Accepted::default())),
            ..Default::default()
        });
        assert!(matches!(
            reply.try_recv(),
            Ok(Ok(DeliveryState::Accepted(_)))
        ));
    }

    #[tokio::test]
    async fn presettled_large_delivery_completes_only_after_its_last_frame() {
        let (mut session, mut transport, mut far, handle, _events) =
            sender_with_window(3, 10).await;
        let mut reply = send(&mut session, &mut transport, handle, body(45), true);
        let got = transfers(&mut transport, &mut far, 3).await;
        assert_eq!(got[0].0.settled, Some(true));
        assert!(reply.try_recv().is_err(), "2 frames still to go");

        reopen(&mut session, &mut transport, 3, 3);
        let rest = transfers(&mut transport, &mut far, 2).await;
        assert!(!rest[1].0.more);
        assert!(matches!(
            reply.try_recv(),
            Ok(Ok(DeliveryState::Accepted(_)))
        ));
    }

    #[tokio::test]
    async fn in_progress_delivery_resumes_without_credit_and_blocks_the_next() {
        // One credit: the first message spends it on its first frame, keeps
        // streaming with credit 0, and the second message waits for credit.
        let (mut session, mut transport, mut far, handle, _events) = sender_with_window(2, 1).await;
        let _a = send(&mut session, &mut transport, handle, body(30), true);
        let _b = send(&mut session, &mut transport, handle, body(5), true);
        transfers(&mut transport, &mut far, 2).await;

        reopen(&mut session, &mut transport, 2, 10);
        let rest = transfers(&mut transport, &mut far, 1).await;
        assert!(
            !rest[0].0.more,
            "first delivery finishes; the second has no credit"
        );

        session.on_flow(
            Flow {
                next_incoming_id: Some(3),
                incoming_window: 10,
                outgoing_window: 100,
                handle: Some(PEER_HANDLE),
                link_credit: Some(1),
                delivery_count: Some(1),
                ..Default::default()
            },
            &mut transport,
            SMALL_FRAME,
        );
        let second = transfers(&mut transport, &mut far, 1).await;
        assert_eq!(second[0].0.delivery_id, Some(3));
        assert!(second[0].0.delivery_tag.is_some() && !second[0].0.more);
    }

    #[tokio::test]
    async fn other_links_interleave_while_one_delivery_is_in_progress() {
        let (mut session, mut transport, mut far, big, _events) = sender_with_window(3, 10).await;
        let (link_tx, _small_events) = mpsc::channel(16);
        let small = session
            .accept_peer_attach(
                Attach {
                    name: "small".into(),
                    handle: 10,
                    role: Role::Receiver,
                    ..Default::default()
                },
                CreditMode::Manual,
                0,
                None,
                link_tx,
                &mut transport,
            )
            .expect("accepted")
            .handle
            .0;
        session.on_flow(
            Flow {
                next_incoming_id: Some(0),
                incoming_window: 3,
                outgoing_window: 100,
                handle: Some(10),
                link_credit: Some(10),
                delivery_count: Some(0),
                ..Default::default()
            },
            &mut transport,
            SMALL_FRAME,
        );
        transport.flush().await.unwrap();
        assert!(matches!(
            far.read_frame().await.unwrap().body,
            FrameBody::Amqp(Performative::Attach(_), _)
        ));

        let _a = send(&mut session, &mut transport, big, body(60), true);
        let _b = send(&mut session, &mut transport, small, body(4), true);
        let mut got = transfers(&mut transport, &mut far, 3).await;
        assert!(
            got.iter().all(|(t, _)| t.handle == big),
            "window full of the big delivery"
        );

        reopen(&mut session, &mut transport, 3, 10);
        got.extend(transfers(&mut transport, &mut far, 4).await);
        // Which link a reopened window flushes first rotates, so the small
        // delivery may land before or after the rest of the big one; either
        // way its delivery-id is the transfer-id of its own frame.
        let small_at: Vec<usize> = (0..got.len())
            .filter(|&i| got[i].0.handle == small)
            .collect();
        assert_eq!(small_at.len(), 1);
        assert_eq!(got[small_at[0]].0.delivery_id, Some(small_at[0] as u32));
        let big_frames: Vec<_> = got.iter().filter(|(t, _)| t.handle == big).collect();
        assert_eq!(big_frames.len(), 6);
        assert!(big_frames[1..].iter().all(|(t, _)| t.delivery_id.is_none()));
        assert!(!big_frames[5].0.more);
    }

    #[tokio::test]
    async fn peer_detach_mid_delivery_stops_sending_and_fails_the_send() {
        let (mut session, mut transport, mut far, handle, _events) =
            sender_with_window(2, 10).await;
        let reply = send(&mut session, &mut transport, handle, body(50), false);
        transfers(&mut transport, &mut far, 2).await;

        session.on_peer_detach(
            Detach {
                handle: PEER_HANDLE,
                closed: true,
                error: None,
            },
            &mut transport,
        );
        reopen(&mut session, &mut transport, 2, 10);
        transport.flush().await.unwrap();
        assert!(matches!(
            far.read_frame().await.unwrap().body,
            FrameBody::Amqp(Performative::Detach(_), _)
        ));
        assert_quiet(&mut far).await;
        assert!(
            reply.await.is_err(),
            "the send's reply is dropped, not left pending"
        );
    }

    #[tokio::test]
    async fn drain_waits_for_the_in_progress_delivery() {
        let (mut session, mut transport, mut far, handle, _events) = sender_with_window(2, 1).await;
        let _a = send(&mut session, &mut transport, handle, body(30), true);
        transfers(&mut transport, &mut far, 2).await;

        // The peer asks to drain 4 more credits while the delivery is half sent.
        session.on_flow(
            Flow {
                next_incoming_id: Some(2),
                incoming_window: 0,
                outgoing_window: 100,
                handle: Some(PEER_HANDLE),
                link_credit: Some(4),
                delivery_count: Some(1),
                drain: true,
                ..Default::default()
            },
            &mut transport,
            SMALL_FRAME,
        );
        transport.flush().await.unwrap();
        assert_quiet(&mut far).await;

        reopen(&mut session, &mut transport, 2, 10);
        transport.flush().await.unwrap();
        match far.read_frame().await.unwrap().body {
            FrameBody::Amqp(Performative::Transfer(t), _) => assert!(!t.more),
            other => panic!("expected the last frame, got {other:?}"),
        }
        match far.read_frame().await.unwrap().body {
            FrameBody::Amqp(Performative::Flow(f), _) => {
                assert_eq!(f.link_credit, Some(0));
                assert_eq!(f.delivery_count, Some(5));
            }
            other => panic!("expected the drain echo, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn delivery_settled_early_by_the_peer_is_aborted() {
        let (mut session, mut transport, mut far, handle, _events) =
            sender_with_window(2, 10).await;
        let mut reply = send(&mut session, &mut transport, handle, body(50), false);
        transfers(&mut transport, &mut far, 2).await;

        session.on_disposition(Disposition {
            role: Role::Receiver,
            first: 0,
            settled: true,
            state: Some(DeliveryState::Rejected(Default::default())),
            ..Default::default()
        });
        assert!(matches!(
            reply.try_recv(),
            Ok(Ok(DeliveryState::Rejected(_)))
        ));

        reopen(&mut session, &mut transport, 2, 10);
        let got = transfers(&mut transport, &mut far, 1).await;
        assert!(got[0].0.aborted && got[0].1.is_empty());

        // The link is free for the next delivery.
        let _next = send(&mut session, &mut transport, handle, body(5), true);
        let next = transfers(&mut transport, &mut far, 1).await;
        assert!(next[0].0.delivery_tag.is_some() && !next[0].0.aborted);
    }

    #[tokio::test]
    async fn empty_body_is_one_final_frame() {
        let (mut session, mut transport, mut far, handle, _events) =
            sender_with_window(1, 10).await;
        let mut reply = send(&mut session, &mut transport, handle, Bytes::new(), true);
        let got = transfers(&mut transport, &mut far, 1).await;
        assert!(!got[0].0.more && got[0].1.is_empty());
        assert!(matches!(
            reply.try_recv(),
            Ok(Ok(DeliveryState::Accepted(_)))
        ));
    }

    #[tokio::test]
    async fn senders_pause_at_the_write_backlog_and_resume_when_it_drains() {
        use crate::transport::frame::{IoEvent, SEND_HIGH_WATER};
        const FRAME: usize = 64 * 1024;
        let begin = Begin {
            incoming_window: 10_000,
            ..peer_begin()
        };
        let (mut session, _resp, _evt, mut transport, mut far) = server_session(&begin);
        let (link_tx, _events) = mpsc::channel(16);
        let handle = session
            .accept_peer_attach(
                Attach {
                    name: "bulk".into(),
                    handle: PEER_HANDLE,
                    role: Role::Receiver,
                    ..Default::default()
                },
                CreditMode::Manual,
                0,
                None,
                link_tx,
                &mut transport,
            )
            .expect("accepted")
            .handle
            .0;
        session.on_flow(
            Flow {
                next_incoming_id: Some(0),
                incoming_window: 10_000,
                outgoing_window: 100,
                handle: Some(PEER_HANDLE),
                link_credit: Some(10),
                delivery_count: Some(0),
                ..Default::default()
            },
            &mut transport,
            FRAME,
        );
        // Three 3 MiB messages: plenty of credit and window, so only the
        // connection's write backlog can hold them back.
        let mut replies = Vec::new();
        for _ in 0..3 {
            let (tx, rx) = tokio::sync::oneshot::channel();
            session.send_transfer(
                handle,
                body(3 << 20),
                true,
                0,
                None,
                Some(tx),
                &mut transport,
                FRAME,
            );
            replies.push(rx);
        }
        assert!(transport.send_backlogged());
        assert!(
            transport.pending_bytes() < SEND_HIGH_WATER + FRAME,
            "stopped at the mark"
        );
        assert_eq!(
            session.sender_backlog()[0].outbox,
            2,
            "one in progress, one queued"
        );

        let reader = tokio::spawn(async move {
            let mut bytes = 0;
            let mut last = 0;
            while last < 3 {
                match far.read_frame().await.unwrap().body {
                    FrameBody::Amqp(Performative::Transfer(t), payload) => {
                        bytes += payload.map_or(0, |p| p.len());
                        if !t.more {
                            last += 1;
                        }
                    }
                    FrameBody::Amqp(Performative::Attach(_), _) => {}
                    other => panic!("unexpected {other:?}"),
                }
            }
            bytes
        });
        while session.sender_backlog()[0].outbox > 0 {
            if let IoEvent::Drained = transport.next_event().await.unwrap() {
                session.resume_senders(&mut transport, FRAME);
            }
        }
        transport.flush().await.unwrap();
        assert_eq!(
            reader.await.unwrap(),
            9 << 20,
            "every byte of all three messages"
        );
        for rx in replies {
            assert!(matches!(rx.await, Ok(Ok(DeliveryState::Accepted(_)))));
        }
    }
}
