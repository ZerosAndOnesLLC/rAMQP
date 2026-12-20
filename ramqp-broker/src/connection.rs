//! The per-connection driver: server-order handshake (header → SASL → `open`)
//! and the frame-routing event loop, wired to the queue layer.
//!
//! One owning task per connection (the same lock-free actor model as the
//! client): all protocol state lives here, nothing is shared, and writes are
//! coalesced into one flush per loop iteration. Queues are actors too; the
//! only cross-task traffic is bounded channels — deliveries stay `Bytes`
//! (refcount clones) end to end.

use std::collections::HashMap;
use std::sync::Arc;

use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use tokio::sync::{mpsc, oneshot, watch};

use ramqp_core::codec::Symbol;
use ramqp_core::config::CreditMode;
use ramqp_core::connection::heartbeat::{Heartbeat, HeartbeatAction};
use ramqp_core::connection::mux::{ChannelAllocator, RemoteChannelMap};
use ramqp_core::connection::negotiate::{MIN_MAX_FRAME_SIZE, build_open, reconcile};
use ramqp_core::error::{ConnectError, ErrorKind};
use ramqp_core::ids::{DeliveryId, SessionId};
use ramqp_core::observe::{SharedMetrics, noop_metrics};
use ramqp_core::proto::{LinkEvent, SessionEvent};
use ramqp_core::sasl::scram::ScramMechanism;
use ramqp_core::sasl::server::{ScramServer, ScramVerifier, parse_plain_response};
use ramqp_core::session::state::Session;
use ramqp_core::transport::IoStream;
use ramqp_core::transport::frame::{Frame, FrameBody, FramedTransport, IoEvent};
use ramqp_core::transport::header::{ProtocolHeader, accept as accept_header};
use ramqp_core::types::definitions::{
    AmqpError as AmqpCondition, ConnectionError, Error as AmqpError, ErrorCondition, Role,
    TransactionError,
};
use ramqp_core::types::messaging::{Accepted, DeliveryState, Rejected, Released, TargetArchetype};
use ramqp_core::types::performatives::{Attach, Begin, Close, End, Performative};
use ramqp_core::types::sasl::{SaslCode, SaslFrame, SaslMechanisms, SaslOutcome};

use ramqp_core::txn::{declared_state, transactional_state, txn_state};

use crate::auth::{Authenticator, Credentials, Operation};
use crate::config::BrokerConfig;
use crate::exchange::ExchangeKind;
use crate::queue::{ConnCmd, PublishAck, QueueHandle, QueueMsg, SettleOutcome, SubId};
use crate::registry::QueueRegistry;
use crate::txn::{
    DischargeOutcome, StagedPublish, StagedSettle, TxnControl, TxnManager, decode_control,
};

/// How many queue commands to coalesce under one flush (mirrors the client
/// driver's batching; bounds per-wakeup work so reads aren't starved).
const CMD_BATCH_MAX: usize = 64;

/// How long a closing connection waits to write its `close` and read the
/// peer's, so a peer that stopped reading cannot hold the task forever.
const CLOSE_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Serve one accepted byte stream to completion (handshake + event loop).
pub(crate) async fn serve<S: IoStream>(
    stream: S,
    config: Arc<BrokerConfig>,
    auth: Arc<dyn Authenticator>,
    registry: Arc<QueueRegistry>,
    shutdown: watch::Receiver<bool>,
) -> Result<(), ConnectError> {
    // Bound the whole inbound handshake (header + SASL + open) so a client
    // that connects then stalls cannot pin this task (slow-loris guard).
    let handshake = handshake(stream, &config, auth, registry);
    let mut conn = match config.connection.connect_timeout {
        Some(t) => tokio::time::timeout(t, handshake)
            .await
            .map_err(|_| ConnectError::msg(ErrorKind::Timeout, "inbound handshake timed out"))??,
        None => handshake.await?,
    };
    conn.shutdown = Some(shutdown);
    let result = conn.run().await;
    // On a fatal error, tell the peer why with a close{error} before the socket
    // drops (AMQP requires the condition; a bare TCP reset leaves the peer to
    // guess). Clean completion (peer close / shutdown) returns Ok and skips this.
    if let Err(err) = &result {
        conn.close_with_error(err).await;
    }
    conn.cleanup().await;
    result
}

/// Run the server-order handshake, returning the established connection.
async fn handshake<S: IoStream>(
    mut stream: S,
    config: &Arc<BrokerConfig>,
    auth_arc: Arc<dyn Authenticator>,
    registry: Arc<QueueRegistry>,
) -> Result<BrokerConnection<S>, ConnectError> {
    let auth = auth_arc.as_ref();
    // 1. Protocol header, read-first. Offer SASL and (if permitted) bare AMQP.
    let supported: &[ProtocolHeader] = if auth.allow_unauthenticated() {
        &[ProtocolHeader::SASL, ProtocolHeader::AMQP]
    } else {
        &[ProtocolHeader::SASL]
    };
    let chosen = accept_header(&mut stream, supported).await?;

    let mut transport = FramedTransport::new(stream, config.connection.max_frame_size);

    // 2. SASL layer (when chosen): mechanisms → init → outcome → AMQP header.
    let mut identity = None;
    if chosen == ProtocolHeader::SASL {
        identity = server_sasl(&mut transport, &auth_arc).await?;
        let after = accept_header(transport.stream_mut(), &[ProtocolHeader::AMQP]).await?;
        debug_assert_eq!(after, ProtocolHeader::AMQP);
    }

    // 3. `open` exchange, read-first, mirroring the client's validation.
    let peer_open = loop {
        match transport.read_frame().await?.body {
            FrameBody::Amqp(Performative::Open(o), _) => break o,
            FrameBody::Empty => continue,
            other => {
                return Err(ConnectError::msg(
                    ErrorKind::ProtocolViolation,
                    format!("expected open, got {other:?}"),
                ));
            }
        }
    };
    if peer_open.max_frame_size < MIN_MAX_FRAME_SIZE {
        return Err(ConnectError::msg(
            ErrorKind::ProtocolViolation,
            format!(
                "peer advertised max-frame-size {} below the {MIN_MAX_FRAME_SIZE}-octet minimum",
                peer_open.max_frame_size
            ),
        ));
    }
    // Tenant namespace: a hostname of `vhost:<name>` scopes every queue this
    // connection touches (queues, policies, permissions) to that vhost. A
    // vhost is one component of the storage key (`<vhost>/<name>`): a
    // separator inside it would let `vhost:a` + queue `b/c` collide with
    // `vhost:a/b` + queue `c` — cross-tenant reads/writes below the authz
    // layer. Control characters are refused for log/metrics hygiene.
    // Validated BEFORE our own `open` goes out, so the peer's connect fails.
    let vhost = peer_open
        .hostname
        .as_deref()
        .and_then(|h| h.strip_prefix("vhost:"))
        // RabbitMQ's default vhost is named `/`, and its clients send
        // `vhost:/` when none is configured: that is our default vhost.
        .map(|v| if v == "/" { "" } else { v })
        .unwrap_or("")
        .to_owned();
    if vhost.contains('/') || vhost.chars().any(char::is_control) {
        return Err(ConnectError::msg(
            ErrorKind::ProtocolViolation,
            format!("invalid vhost {vhost:?}: '/' and control characters are not allowed"),
        ));
    }
    let local_open = build_open(&config.connection);
    let negotiated = reconcile(&local_open, &peer_open);
    // max-frame-size is DIRECTIONAL (spec §2.7.1): our advertised value bounds
    // the frames the peer sends US, independent of its own (possibly smaller)
    // receive limit. So inbound decode stays at OUR advertised max; only the
    // OUTBOUND framing below uses the negotiated min (peer's advertised size).
    // A memory-constrained client that advertises 4 KiB may still legally send
    // us a 32 KiB transfer — rejecting it (via the min) would kill a valid link.
    let our_max_frame_size = local_open.max_frame_size;
    transport
        .send_amqp(0, &Performative::Open(local_open), None)
        .await?;
    transport.set_max_frame_size(our_max_frame_size);

    let heartbeat = Heartbeat::new(negotiated.send_interval, negotiated.recv_timeout);
    let (link_events_tx, link_events_rx) = mpsc::channel(1024);
    let (session_events_tx, session_events_rx) = mpsc::unbounded_channel();
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();

    tracing::debug!(container = %peer_open.container_id, identity = ?identity, vhost = %vhost, "connection open");
    Ok(BrokerConnection {
        transport,
        identity,
        vhost,
        auth: auth_arc,
        config: config.clone(),
        registry,
        max_frame_size: negotiated.max_frame_size as usize,
        heartbeat,
        channels: ChannelAllocator::new(negotiated.channel_max),
        remote_channels: RemoteChannelMap::default(),
        sessions: HashMap::new(),
        discarding: std::collections::HashSet::new(),
        bindings: HashMap::new(),
        next_gen: 0,
        settlements: FuturesUnordered::new(),
        txns: TxnManager::default(),
        fanout_acks: FuturesUnordered::new(),
        txn_results: FuturesUnordered::new(),
        next_session_id: 0,
        metrics: noop_metrics(),
        link_events_tx,
        link_events_rx,
        session_events_tx,
        session_events_rx,
        cmd_tx,
        cmd_rx,
        shutdown: None,
    })
}

/// Server side of SASL: advertise, read `init`, verify, send the outcome.
/// Returns the authenticated identity (`None` for ANONYMOUS).
async fn server_sasl<S: IoStream>(
    transport: &mut FramedTransport<S>,
    auth_arc: &Arc<dyn Authenticator>,
) -> Result<Option<String>, ConnectError> {
    let auth = auth_arc.as_ref();
    transport
        .send_sasl(&SaslFrame::Mechanisms(SaslMechanisms {
            sasl_server_mechanisms: auth.mechanisms().iter().map(|m| Symbol::new(*m)).collect(),
        }))
        .await?;

    let init = match transport.read_frame().await?.body {
        FrameBody::Sasl(SaslFrame::Init(init)) => init,
        other => {
            return Err(ConnectError::msg(
                ErrorKind::Sasl,
                format!("expected sasl-init, got {other:?}"),
            ));
        }
    };

    let mechanism = init.mechanism.as_str().to_ascii_uppercase();
    let scram = match mechanism.as_str() {
        "SCRAM-SHA-1" => Some(ScramMechanism::Sha1),
        "SCRAM-SHA-256" => Some(ScramMechanism::Sha256),
        "SCRAM-SHA-512" => Some(ScramMechanism::Sha512),
        _ => None,
    };
    let verified: Option<Option<String>> = match mechanism.as_str() {
        "ANONYMOUS" if auth.mechanisms().contains(&"ANONYMOUS") => {
            auth.verify(Credentials::Anonymous).then_some(None)
        }
        "PLAIN" if auth.mechanisms().contains(&"PLAIN") => {
            match init
                .initial_response
                .as_deref()
                .and_then(parse_plain_response)
            {
                Some((_authzid, authcid, passwd)) => {
                    let (authcid, passwd) = (authcid.to_owned(), passwd.to_owned());
                    // Verifier-backed PLAIN runs PBKDF2: keep it off the
                    // async workers (and bounded) so login floods cannot
                    // stall the message path.
                    let auth = auth_arc.clone();
                    let ok = crate::auth::run_password_check(move || {
                        auth.verify(Credentials::Plain {
                            authcid: &authcid,
                            passwd: &passwd,
                        })
                        .then_some(authcid)
                    })
                    .await;
                    ok.map(Some)
                }
                None => None,
            }
        }
        _ if scram.is_some() && auth.mechanisms().contains(&mechanism.as_str()) => {
            // RFC 5802 server flow: client-first → challenge → client-final
            // → outcome carrying the server-final signature.
            match server_scram(transport, auth, scram.expect("checked"), &init).await? {
                Some(identity) => {
                    // The outcome (with additional-data) was already sent.
                    return Ok(Some(identity));
                }
                None => None,
            }
        }
        _ => None,
    };

    let code = if verified.is_some() {
        SaslCode::Ok
    } else {
        SaslCode::Auth
    };
    transport
        .send_sasl(&SaslFrame::Outcome(SaslOutcome {
            code,
            additional_data: None,
        }))
        .await?;
    match verified {
        Some(identity) => Ok(identity),
        None => Err(ConnectError::msg(
            ErrorKind::Sasl,
            format!("authentication failed (mechanism {mechanism})"),
        )),
    }
}

/// Run the SCRAM server exchange. On success the outcome (Ok + server-final
/// in `additional-data`) is sent here and the identity returned; on failure
/// `None` is returned and the caller sends the auth-failure outcome.
async fn server_scram<S: IoStream>(
    transport: &mut FramedTransport<S>,
    auth: &dyn Authenticator,
    mechanism: ScramMechanism,
    init: &ramqp_core::types::sasl::SaslInit,
) -> Result<Option<String>, ConnectError> {
    use ramqp_core::types::sasl::{SaslChallenge, SaslResponse};

    let mut server = ScramServer::new(mechanism);
    let Some(client_first) = init.initial_response.as_deref() else {
        return Ok(None);
    };
    let Ok(username) = server.on_client_first(client_first) else {
        return Ok(None);
    };
    let username = username.to_owned();
    // Unknown user: proceed with a FAKE verifier (deterministic per
    // username, so a repeated probe sees a stable salt) instead of failing
    // immediately. Both the unknown-user and wrong-password paths now send a
    // server-first challenge and fail at client-final — closing the
    // username-enumeration oracle (RFC 5802 §7). MED-16.
    let verifier = auth
        .scram_verifier(mechanism, &username)
        .unwrap_or_else(|| fake_scram_verifier(mechanism, &username));
    let challenge = server.server_first(verifier);
    transport
        .send_sasl(&SaslFrame::Challenge(SaslChallenge {
            challenge: challenge.to_vec().into(),
        }))
        .await?;
    let response = match transport.read_frame().await?.body {
        FrameBody::Sasl(SaslFrame::Response(SaslResponse { response })) => response,
        other => {
            return Err(ConnectError::msg(
                ErrorKind::Sasl,
                format!("expected sasl-response, got {other:?}"),
            ));
        }
    };
    match server.on_client_final(&response) {
        Ok(server_final) => {
            transport
                .send_sasl(&SaslFrame::Outcome(SaslOutcome {
                    code: SaslCode::Ok,
                    additional_data: Some(server_final.to_vec().into()),
                }))
                .await?;
            Ok(Some(username))
        }
        Err(_) => Ok(None),
    }
}

/// A deterministic decoy SCRAM verifier for an unknown user: a real client
/// proof can never match its keys (derived from a per-process secret), but
/// the exchange is indistinguishable from a known user's until client-final
/// fails — no username-existence oracle. The salt is stable per username so
/// a repeated probe cannot detect a fake from a changing salt.
fn fake_scram_verifier(mechanism: ScramMechanism, username: &str) -> ScramVerifier {
    use std::sync::OnceLock;
    static SECRET: OnceLock<[u8; 32]> = OnceLock::new();
    let secret = SECRET.get_or_init(|| {
        // Process-lifetime secret; unknowable to a client, so the derived
        // salt/keys cannot be predicted or replayed.
        let nonce = ramqp_core::sasl::scram::gen_nonce();
        let mut seed = [0u8; 32];
        let bytes = nonce.as_bytes();
        for (i, slot) in seed.iter_mut().enumerate() {
            *slot = bytes[i % bytes.len()] ^ (i as u8).wrapping_mul(31);
        }
        seed
    });
    let salt = mechanism.hmac(secret, format!("salt:{username}").as_bytes());
    let fake_pw = mechanism.hmac(secret, format!("pw:{username}").as_bytes());
    let salted = mechanism.pbkdf2(&fake_pw, &salt[..16], StaticScramIterations::VALUE);
    let client_key = mechanism.hmac(&salted, b"Client Key");
    ScramVerifier {
        salt: salt[..16].to_vec(),
        iterations: StaticScramIterations::VALUE,
        stored_key: mechanism.h(&client_key),
        server_key: mechanism.hmac(&salted, b"Server Key"),
    }
}

/// The iteration count decoy verifiers advertise (matches the shipped
/// `StaticScram` default so a decoy is indistinguishable from a real user).
struct StaticScramIterations;
impl StaticScramIterations {
    const VALUE: u32 = 8192;
}

/// A link's queue binding.
enum Binding {
    /// Peer sender → our receiver → publishes into `queue`.
    Producer {
        queue: QueueHandle,
        /// This binding's generation (see [`Binding::epoch`]).
        epoch: u64,
        /// Publish acks received since the last credit top-up. Producer credit
        /// is replenished from the *ack* path (not the publish path), so the
        /// in-flight publish window — and thus the unbounded queue→connection
        /// command backlog — is bounded by the granted credit: a producer whose
        /// acks are not draining runs out of credit and stops (backpressure).
        acked_since_grant: u32,
    },
    /// Peer sender → an exchange: each message routes to the bound queues.
    ExchangeProducer {
        route: Box<ExchangeRoute>,
        /// This binding's generation.
        epoch: u64,
        /// As for [`Binding::Producer`].
        acked_since_grant: u32,
    },
    /// Peer sender → the transaction coordinator (declare/discharge).
    Coordinator,
    /// Peer sender → RabbitMQ's `/management` node. RabbitMQ's own AMQP 1.0
    /// client libraries open this (and [`Binding::ManagementReplies`]) at
    /// connect; each topology request is answered with a `501` reply
    /// pointing at the config file / admin API.
    ManagementRequests,
    /// Peer receiver ← the `/management` node: where `501` replies go.
    ManagementReplies,
    /// Peer receiver → our sender → subscribed to `queue` as `sub`.
    Consumer {
        queue: QueueHandle,
        sub: SubId,
        /// This binding's generation.
        epoch: u64,
        /// Demand already handed to the queue that has not yet produced a
        /// `Deliver` back (queue-side demand plus dispatches still in `cmd_rx`).
        /// Credit grants forward only the delta above this, so a restated flow
        /// cannot re-arm demand that in-flight deliveries already cover.
        granted: u32,
    },
}

/// A producer link's view of its exchange: the routing key (fixed by the
/// address, or per message from `properties.subject`) and the resolved
/// destination queues, cached while the exchange definitions are unchanged.
struct ExchangeRoute {
    exchange: String,
    /// Fixed routing key from `/exchanges/<name>/<key>`; `None` = keyless.
    key: Option<String>,
    /// The definitions version the caches below reflect.
    version: u64,
    /// The exchange's kind at `version` (`None` = it no longer exists).
    kind: Option<ExchangeKind>,
    /// Fixed-key (or fanout) destinations, once resolved at `version`.
    fixed: Option<Arc<[QueueHandle]>>,
    /// Keyless: destinations per routing key (bounded; cleared on change).
    by_key: HashMap<String, Arc<[QueueHandle]>>,
}

/// Why a RabbitMQ `/management` request is rejected.
const MANAGEMENT_UNSUPPORTED: &str = "RabbitMQ's AMQP management protocol is not supported: \
     declare queues, exchanges and bindings in the ramqp-brokerd config file or through its \
     admin API";

/// Bound on a keyless route's per-key cache (cleared when exceeded).
const ROUTE_CACHE_MAX: usize = 1024;

impl ExchangeRoute {
    fn new(exchange: String, key: Option<String>) -> Self {
        ExchangeRoute {
            exchange,
            key,
            version: u64::MAX,
            kind: None,
            fixed: None,
            by_key: HashMap::new(),
        }
    }
}

/// Where one message from an exchange producer goes.
enum Routed {
    /// These queues (empty = unroutable: settled `released`).
    Targets(Arc<[QueueHandle]>),
    /// The exchange no longer exists: the producer link is detached.
    ExchangeGone,
    /// A destination queue could not be resolved right now (cluster
    /// election, queue cap, store not openable). Nothing is published and
    /// nothing is cached; the message is rejected so the producer retries —
    /// accepting it would silently skip that queue.
    Unavailable(String),
}

/// Resolve `message`'s destinations through `route`: one atomic version
/// check per message while the cached route is current; recomputed (and the
/// destination queues resolved, declaring them on first use) after any
/// topology change or when a cached queue actor has died. Only a COMPLETE
/// resolution is cached.
async fn resolve_route(
    registry: &QueueRegistry,
    vhost: &str,
    route: &mut ExchangeRoute,
    message: &bytes::Bytes,
) -> Routed {
    for _ in 0..2 {
        let version = registry.exchanges().version();
        if version != route.version {
            route.version = version;
            route.kind =
                crate::exchange::lookup(&registry.exchanges().snapshot(), vhost, &route.exchange)
                    .map(|d| d.kind);
            route.fixed = None;
            route.by_key.clear();
        }
        let Some(kind) = route.kind else {
            return Routed::ExchangeGone;
        };
        let keyed = route.key.is_some() || kind == ExchangeKind::Fanout;
        let routing_key = if keyed {
            if let Some(t) = &route.fixed {
                if t.iter().all(|q| !q.tx.is_closed()) {
                    return Routed::Targets(t.clone());
                }
                route.fixed = None;
                continue;
            }
            route.key.clone().unwrap_or_default()
        } else {
            let subject = crate::exchange::message_subject(message).unwrap_or_default();
            // Routing keys are bounded (as in AMQP 0-9-1/RabbitMQ): an
            // oversized subject is unroutable — never matched or cached.
            if subject.len() > crate::exchange::MAX_KEY_LEN {
                return Routed::Targets(Arc::from([]));
            }
            if let Some(t) = route.by_key.get(&subject) {
                if t.iter().all(|q| !q.tx.is_closed()) {
                    return Routed::Targets(t.clone());
                }
                route.by_key.remove(&subject);
                continue;
            }
            subject
        };
        let destinations: Vec<String> = {
            let defs = registry.exchanges().snapshot();
            match crate::exchange::lookup(&defs, vhost, &route.exchange) {
                Some(def) => {
                    let hits = def.route(&routing_key);
                    if hits.is_empty() {
                        def.alternate.iter().cloned().collect()
                    } else {
                        hits.into_iter().map(str::to_owned).collect()
                    }
                }
                None => return Routed::ExchangeGone,
            }
        };
        let mut handles = Vec::with_capacity(destinations.len());
        for dest in &destinations {
            match registry.resolve_in(vhost, dest).await {
                Some(h) => handles.push(h),
                None => {
                    tracing::warn!(
                        exchange = %route.exchange,
                        destination = %dest,
                        "exchange destination unavailable; rejecting the publish"
                    );
                    return Routed::Unavailable(format!(
                        "destination {dest} of exchange {} is unavailable; retry",
                        route.exchange
                    ));
                }
            }
        }
        let handles: Arc<[QueueHandle]> = handles.into();
        if keyed {
            route.fixed = Some(handles.clone());
        } else {
            if route.by_key.len() >= ROUTE_CACHE_MAX {
                route.by_key.clear();
            }
            route.by_key.insert(routing_key, handles.clone());
        }
        return Routed::Targets(handles);
    }
    Routed::Unavailable(format!(
        "destinations of exchange {} keep stopping; retry",
        route.exchange
    ))
}

/// The disposition for a transactional publish's staging result.
fn staged_publish_state(
    staged: crate::txn::PublishStage,
    txn_id: ramqp_core::txn::TxnId,
) -> DeliveryState {
    use crate::txn::PublishStage;
    match staged {
        PublishStage::Staged => transactional_state(
            txn_id,
            Some(ramqp_core::types::messaging::Outcome::Accepted(
                Accepted::default(),
            )),
        ),
        PublishStage::UnknownTxn => DeliveryState::Rejected(Rejected {
            error: Some(AmqpError::new(
                TransactionError::UnknownId,
                Some("unknown transaction".to_owned()),
            )),
        }),
        PublishStage::Capped => DeliveryState::Rejected(Rejected {
            error: Some(AmqpError::new(
                AmqpCondition::ResourceLimitExceeded,
                Some("transaction staging cap reached".to_owned()),
            )),
        }),
    }
}

/// How a consumer's terminal state resolves a dispatched message: applied
/// immediately, or staged under a transaction until discharge.
enum SettleAction {
    /// Apply now.
    Now(SettleOutcome),
    /// Stage under this transaction (`transactional-state` disposition).
    Txn(ramqp_core::txn::TxnId, SettleOutcome),
}

/// The resolution of one dispatched delivery: which queue/sub/message it was
/// and how the consumer settled it.
type SettlementResult = (mpsc::Sender<QueueMsg>, SubId, u64, SettleAction);

/// The async half of a transaction discharge (commit): where to report the
/// outcome once every staged operation lands.
struct TxnDone {
    channel: u16,
    /// The identity of the session the discharge arrived on. Channels are
    /// reused after end/begin, so the outcome is delivered only if the
    /// session at `channel` is still THIS one — without the check a slow
    /// commit's disposition would settle an unrelated delivery on whatever
    /// new session inherited the channel.
    session_id: SessionId,
    handle: u32,
    delivery_id: u32,
    outcome: DischargeOutcome,
}

/// An established broker-side connection (post-handshake).
struct BrokerConnection<S: IoStream> {
    transport: FramedTransport<S>,
    /// The authenticated identity (`None` = anonymous).
    identity: Option<String>,
    /// The tenant namespace (empty = default vhost).
    vhost: String,
    /// Authorization decisions at attach time.
    auth: Arc<dyn Authenticator>,
    config: Arc<BrokerConfig>,
    registry: Arc<QueueRegistry>,
    max_frame_size: usize,
    heartbeat: Heartbeat,
    channels: ChannelAllocator,
    remote_channels: RemoteChannelMap,
    /// Sessions keyed by OUR channel.
    sessions: HashMap<u16, Session>,
    /// Remote channels whose session we ended locally (e.g. a rejected attach)
    /// but whose peer `End` we have not yet seen. Frames pipelined behind our
    /// `End` land here and are silently discarded rather than treated as
    /// frames on an unknown channel (which would kill the whole connection).
    discarding: std::collections::HashSet<u16>,
    /// Link → queue bindings, keyed by (our channel, our link handle).
    bindings: HashMap<(u16, u32), Binding>,
    /// Monotonic binding-generation counter (never reused within a connection),
    /// stamped onto each binding and echoed by queue commands so a command for a
    /// since-replaced `(channel, handle)` is dropped instead of misrouted.
    next_gen: u64,
    /// In-flight consumer dispatches awaiting a terminal outcome.
    settlements: FuturesUnordered<std::pin::Pin<Box<dyn Future<Output = SettlementResult> + Send>>>,
    /// Open transactions (staged work; dropped = rolled back).
    txns: TxnManager,
    /// Fan-out publishes awaiting every destination's confirm; each resolves
    /// to the single settlement for its delivery.
    fanout_acks: FuturesUnordered<std::pin::Pin<Box<dyn Future<Output = ConnCmd> + Send>>>,
    /// In-flight transaction commits awaiting their staged work.
    txn_results: FuturesUnordered<std::pin::Pin<Box<dyn Future<Output = TxnDone> + Send>>>,
    next_session_id: u64,
    metrics: SharedMetrics,
    /// Shared event channel for all accepted links; drained synchronously
    /// after every routed frame (emissions only happen inside our own calls,
    /// so the channel never accumulates across frames).
    link_events_tx: mpsc::Sender<LinkEvent>,
    link_events_rx: mpsc::Receiver<LinkEvent>,
    session_events_tx: mpsc::UnboundedSender<SessionEvent>,
    session_events_rx: mpsc::UnboundedReceiver<SessionEvent>,
    /// Commands from queue actors (deliveries to dispatch, publish acks).
    /// Unbounded at the channel, bounded by protocol (see `queue.rs` docs on
    /// channel orientation): queues must never await this connection.
    cmd_tx: mpsc::UnboundedSender<ConnCmd>,
    cmd_rx: mpsc::UnboundedReceiver<ConnCmd>,
    shutdown: Option<watch::Receiver<bool>>,
}

impl<S: IoStream> BrokerConnection<S> {
    async fn run(&mut self) -> Result<(), ConnectError> {
        // A shutdown receiver that is inert (pending forever) when absent.
        let mut shutdown = self.shutdown.take();
        // An authenticated user is disconnected when it is deleted (checked
        // now too: it may have been deleted during the handshake).
        let users = self
            .identity
            .as_ref()
            .and_then(|_| self.registry.runtime_users().cloned());
        let mut revoked = users.as_ref().map(|u| u.revocations());
        if let (Some(u), Some(me)) = (&users, self.identity.as_deref())
            && !u.has_user(me)
        {
            return Err(ConnectError::msg(ErrorKind::Sasl, "the user was deleted"));
        }
        loop {
            let revocation = async {
                match revoked.as_mut() {
                    Some(rx) => {
                        if rx.changed().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    }
                    None => std::future::pending().await,
                }
            };
            let shutdown_changed = async {
                match shutdown.as_mut() {
                    Some(rx) => {
                        let _ = rx.changed().await;
                    }
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;

                () = revocation => {
                    if let Some(rx) = revoked.as_mut() {
                        rx.borrow_and_update();
                    }
                    let gone = match (&users, self.identity.as_deref()) {
                        (Some(u), Some(me)) => !u.has_user(me),
                        _ => false,
                    };
                    if gone {
                        return Err(ConnectError::msg(
                            ErrorKind::Sasl,
                            "the user was deleted",
                        ));
                    }
                }

                // `next_event` also writes queued output as the socket accepts
                // it, so a client that is itself blocked writing to us keeps
                // being read (whole-burst flushes with reads suspended
                // deadlocked a connection exchanging large messages both ways).
                event = self.transport.next_event() => {
                    match event? {
                        IoEvent::Frame(frame) => {
                            self.heartbeat.record_recv();
                            let done = self.handle_frame(frame).await?;
                            self.note_queued();
                            if done {
                                self.transport.flush().await?;
                                return Ok(());
                            }
                        }
                        // The write backlog drained: let held-back senders go on.
                        IoEvent::Drained => {
                            for session in self.sessions.values_mut() {
                                session.resume_senders(&mut self.transport, self.max_frame_size);
                            }
                            self.note_queued();
                        }
                    }
                }

                Some(cmd) = self.cmd_rx.recv() => {
                    self.handle_cmd(cmd);
                    // Coalesce a burst of queue commands under one flush.
                    let mut drained = 0;
                    while drained < CMD_BATCH_MAX {
                        match self.cmd_rx.try_recv() {
                            Ok(next) => { self.handle_cmd(next); drained += 1; }
                            Err(_) => break,
                        }
                    }
                    self.note_queued();
                }

                Some(cmd) = self.fanout_acks.next() => {
                    self.handle_cmd(cmd);
                    while let Some(Some(next)) = self.fanout_acks.next().now_or_never() {
                        self.handle_cmd(next);
                    }
                    self.note_queued();
                }

                Some(done) = self.txn_results.next() => {
                    self.report_txn_done(done);
                    // Drain every other already-resolved discharge outcome:
                    // the biased, read-preferring loop would otherwise defer
                    // them behind a saturating producer (MED-15). Commit
                    // EXECUTION already runs on its own task (see
                    // handle_txn_control), so only the outcome reporting
                    // rides this arm.
                    while let Some(Some(next)) = self.txn_results.next().now_or_never() {
                        self.report_txn_done(next);
                    }
                    self.note_queued();
                }

                Some(result) = self.settlements.next() => {
                    self.forward_settlement(result).await;
                    // Drain everything else already resolved: a burst of
                    // ranged dispositions resolves thousands of settlement
                    // futures at once, and forwarding one per wakeup lets the
                    // (biased, read-preferring) loop starve them — the queue
                    // then thinks acked messages are still in flight, and a
                    // close would requeue them all as duplicates.
                    while let Some(Some(next)) = self.settlements.next().now_or_never() {
                        self.forward_settlement(next).await;
                    }
                }

                Some(event) = self.session_events_rx.recv() => {
                    tracing::trace!(?event, "session event");
                }

                action = self.heartbeat.tick() => {
                    match action {
                        HeartbeatAction::SendEmpty => {
                            self.transport.queue_empty(0);
                            self.note_queued();
                        }
                        HeartbeatAction::PeerTimedOut => {
                            return Err(ConnectError::msg(
                                ErrorKind::Timeout,
                                "peer exceeded idle-timeout",
                            ));
                        }
                        HeartbeatAction::Idle => {}
                    }
                }

                _ = shutdown_changed => {
                    // Graceful server shutdown: close the connection. The close
                    // is written (behind any backlog) while awaiting the peer's.
                    self.transport
                        .queue_amqp(0, &Performative::Close(Close { error: None }), None);
                    self.await_peer_close().await;
                    return Ok(());
                }
            }
        }
    }

    /// Best-effort teardown: unsubscribe every consumer binding so its
    /// unacked messages requeue immediately (rather than on the queue's next
    /// failed dispatch).
    async fn cleanup(&mut self) {
        // First forward every settlement outcome that already resolved (the
        // dispositions a client pipelines right before `close`) — dropping
        // them would requeue acked messages and redeliver them to the next
        // consumer as duplicates. Two traps here:
        // - `now_or_never` is unusable: the settlement futures await tokio
        //   oneshots, whose polls consult the task's cooperative budget.
        //   Right after a busy close the budget is exhausted, every poll
        //   reports `Pending` regardless of actual readiness, and a
        //   ready-only drain silently forwards nothing (hundreds of acked
        //   messages requeued per close). `unconstrained` bypasses the
        //   budget.
        // - Some futures may be genuinely unresolved (the peer closed
        //   without settling): the per-item timeout stops the drain there;
        //   whatever remains requeues via the unsubscribes below
        //   (at-least-once, as before).
        // Dropping the sessions first fails every delivery the peer still
        // held, so it is forwarded as a failed attempt (counted in its
        // `delivery-count`) before the unsubscribes below requeue anything
        // (#54).
        self.sessions.clear();
        self.drain_ready_settlements().await;
        for ((_, _), binding) in self.bindings.drain() {
            if let Binding::Consumer { queue, sub, .. } = binding {
                let _ = queue.tx.send(QueueMsg::Unsubscribe { sub }).await;
            }
        }
    }

    /// Forward every settlement whose outcome has already resolved (see the
    /// cleanup notes on the tokio-coop trap; `unconstrained` + a per-item
    /// timeout so genuinely pending futures stop the drain).
    async fn drain_ready_settlements(&mut self) {
        loop {
            let next = tokio::time::timeout(
                std::time::Duration::from_millis(20),
                tokio::task::unconstrained(self.settlements.next()),
            );
            match next.await {
                Ok(Some(result)) => self.forward_settlement(result).await,
                Ok(None) | Err(_) => break,
            }
        }
    }

    /// Forward only settlements that are resolved RIGHT NOW — no wait. Used
    /// where the peer's dispositions were already processed synchronously by
    /// the session in an earlier frame, so their settlement futures are
    /// ready (or never will be): on the coordinator control path, and before
    /// a consumer's `Unsubscribe` on detach or session end (#50).
    /// `unconstrained` bypasses the tokio-coop budget so a ready oneshot
    /// isn't misread as pending; unlike the 20 ms
    /// cleanup drain this adds no per-control-message latency (MED-13: every
    /// declare/discharge previously stalled the whole connection ~20 ms).
    async fn drain_ready_settlements_now(&mut self) {
        loop {
            let polled = tokio::task::unconstrained(self.settlements.next()).now_or_never();
            match polled {
                Some(Some(result)) => self.forward_settlement(result).await,
                // Empty stream, or pending (nothing more is ready): stop.
                Some(None) | None => break,
            }
        }
    }

    /// Report one discharge outcome to the coordinator link's client — only
    /// if the session it arrived on is still the same one (channels are
    /// reused; see [`TxnDone::session_id`]).
    fn report_txn_done(&mut self, done: TxnDone) {
        let Some(session) = self
            .sessions
            .get_mut(&done.channel)
            .filter(|s| s.session_id == done.session_id)
        else {
            tracing::debug!(
                channel = done.channel,
                "discharge outcome dropped: its session is gone (channel reused or ended)"
            );
            return;
        };
        let state = match done.outcome {
            DischargeOutcome::Complete => DeliveryState::Accepted(Accepted::default()),
            DischargeOutcome::RolledBack => DeliveryState::Rejected(Rejected {
                error: Some(AmqpError::new(
                    AmqpCondition::InternalError,
                    Some("transaction failed; rolled back (nothing was applied)".to_owned()),
                )),
            }),
            // Atomicity broke mid-apply (fsync/Raft/actor failure after the
            // reserve phase): tell the truth — a retry may duplicate what
            // landed.
            DischargeOutcome::Partial { applied, total } => DeliveryState::Rejected(Rejected {
                error: Some(AmqpError::new(
                    AmqpCondition::InternalError,
                    Some(format!(
                        "transaction failed after partial application: {applied} of {total} \
                         staged publishes were committed; retrying may duplicate them"
                    )),
                )),
            }),
            DischargeOutcome::Unknown => DeliveryState::Rejected(Rejected {
                error: Some(AmqpError::new(
                    AmqpCondition::InternalError,
                    Some("transaction outcome unknown (coordinator failed)".to_owned()),
                )),
            }),
        };
        session.send_disposition(
            done.handle,
            DeliveryId(done.delivery_id),
            None,
            state,
            true,
            &mut self.transport,
        );
    }

    /// Hand one resolved dispatch outcome to its queue.
    async fn forward_settlement(&mut self, result: SettlementResult) {
        let (queue, sub, msg_id, action) = result;
        match action {
            SettleAction::Now(outcome) => {
                let _ = queue
                    .send(QueueMsg::Settle {
                        sub,
                        msg_id,
                        outcome,
                    })
                    .await;
            }
            SettleAction::Txn(txn_id, outcome) => {
                let staged = self.txns.stage_settle(
                    &txn_id,
                    StagedSettle {
                        queue,
                        sub,
                        msg_id,
                        outcome,
                    },
                );
                if let crate::txn::SettleStage::Refused { settle, known_txn } = staged {
                    // The settle cannot ride the transaction: the txn is at
                    // its cap (now rollback-only — its discharge will fail)
                    // or was already discharged (the disposition raced the
                    // discharge frame). Requeue instead of leaving the
                    // message stranded in flight with no redelivery path —
                    // a duplicate is recoverable (at-least-once), an
                    // invisible message is not.
                    tracing::warn!(
                        msg_id,
                        known_txn,
                        "transactional settle refused; requeueing the message"
                    );
                    let _ = settle
                        .queue
                        .send(QueueMsg::Settle {
                            sub: settle.sub,
                            msg_id: settle.msg_id,
                            outcome: SettleOutcome::Requeue,
                        })
                        .await;
                }
            }
        }
    }

    /// Output queued while handling an event is written by the next
    /// `next_event` poll; record it for the heartbeat now.
    fn note_queued(&mut self) {
        if self.transport.take_queued() > 0 {
            self.heartbeat.record_send();
        }
    }

    /// Handle one command from a queue actor. Both commands carry the
    /// generation of the binding they were issued for; a command whose
    /// generation no longer matches the live binding at `(channel, handle)` is
    /// dropped (the `(channel, handle)` was reused by a different link — routing
    /// the stale command would deliver/settle against the wrong queue).
    fn handle_cmd(&mut self, cmd: ConnCmd) {
        match cmd {
            ConnCmd::QueueDeleted {
                channel,
                handle,
                binding_gen,
            } => {
                let live = matches!(
                    self.bindings.get(&(channel, handle)),
                    Some(Binding::Consumer { epoch, .. }) if *epoch == binding_gen
                );
                if live {
                    self.detach_with_error(
                        channel,
                        handle,
                        AmqpError::new(
                            AmqpCondition::ResourceDeleted,
                            Some("the queue was deleted".to_owned()),
                        ),
                    );
                }
            }
            ConnCmd::Deliver {
                channel,
                handle,
                binding_gen,
                msg_id,
                body,
            } => {
                // Validate against the live binding; capture its queue+sub and
                // account this delivery against the demand we handed the queue.
                let (queue_tx, sub) = match self.bindings.get_mut(&(channel, handle)) {
                    Some(Binding::Consumer {
                        queue,
                        sub,
                        epoch,
                        granted,
                    }) if *epoch == binding_gen => {
                        *granted = granted.saturating_sub(1);
                        (queue.tx.clone(), *sub)
                    }
                    // Link detached / reused / gone: the old subscriber's
                    // Unsubscribe already requeued this message on its queue.
                    _ => return,
                };
                let Some(session) = self.sessions.get_mut(&channel) else {
                    // Session raced away: requeue on the validated queue.
                    self.settlements.push(Box::pin(async move {
                        (
                            queue_tx,
                            sub,
                            msg_id,
                            SettleAction::Now(SettleOutcome::Requeue),
                        )
                    }));
                    return;
                };
                let (reply_tx, reply_rx) = oneshot::channel();
                session.send_transfer(
                    handle,
                    body,
                    false,
                    0,
                    None,
                    Some(reply_tx),
                    &mut self.transport,
                    self.max_frame_size,
                );
                // Unconstrained: polled while the task's coop budget is spent,
                // a tokio oneshot returns `Pending` without registering its
                // waker (the wake is deferred until the runtime next polls its
                // driver). The future then sits outside `FuturesUnordered`'s
                // ready queue even after the peer's accept resolves it, so a
                // detach's settlement drain misses it, sends `Unsubscribe`
                // first, and the accepted message is redelivered. These
                // futures only await one oneshot, so exempting them from the
                // budget cannot starve anything.
                self.settlements
                    .push(Box::pin(tokio::task::unconstrained(async move {
                        let action = match reply_rx.await {
                            Ok(Ok(state)) => match txn_state(&state) {
                                // A transactional settlement: stage it under the
                                // transaction (applied/undone at discharge).
                                Some(ts) => SettleAction::Txn(
                                    ts.txn_id,
                                    ts.outcome
                                        .as_ref()
                                        .map(outcome_to_settle)
                                        .unwrap_or(SettleOutcome::Ack),
                                ),
                                None => SettleAction::Now(state_to_outcome(&state)),
                            },
                            // Link/connection died with the delivery unsettled:
                            // requeue it as a failed attempt, as RabbitMQ 4.x
                            // does (AMQP 1.0 §3.2.1 `delivery-count` counts
                            // unsuccessful attempts; #54). It counts towards a
                            // delivery limit too. A no-op if an unsubscribe
                            // already requeued it.
                            Ok(Err(_)) | Err(_) => SettleAction::Now(SettleOutcome::RequeueFailed),
                        };
                        (queue_tx, sub, msg_id, action)
                    })));
            }
            ConnCmd::ReleaseIncoming {
                channel,
                handle,
                binding_gen,
                delivery_id,
            } => {
                let live = matches!(
                    self.bindings.get(&(channel, handle)),
                    Some(Binding::ExchangeProducer { epoch, .. }) if *epoch == binding_gen
                );
                if !live {
                    return;
                }
                if let Some(session) = self.sessions.get_mut(&channel) {
                    session.send_disposition(
                        handle,
                        DeliveryId(delivery_id),
                        None,
                        DeliveryState::Released(Released::default()),
                        true,
                        &mut self.transport,
                    );
                }
                self.replenish_producer_credit(channel, handle);
            }
            ConnCmd::SettleIncoming {
                channel,
                handle,
                binding_gen,
                delivery_id,
                accepted,
            } => {
                // Drop a stale ack for a since-reused producer handle (else it
                // would settle an unrelated delivery-id on the new link).
                let live = matches!(
                    self.bindings.get(&(channel, handle)),
                    Some(Binding::Producer { epoch, .. } | Binding::ExchangeProducer { epoch, .. })
                        if *epoch == binding_gen
                );
                if !live {
                    return;
                }
                if let Some(session) = self.sessions.get_mut(&channel) {
                    let state = if accepted {
                        DeliveryState::Accepted(Accepted::default())
                    } else {
                        DeliveryState::Rejected(Rejected {
                            error: Some(AmqpError::new(
                                AmqpCondition::ResourceLimitExceeded,
                                Some("queue is full".to_owned()),
                            )),
                        })
                    };
                    session.send_disposition(
                        handle,
                        DeliveryId(delivery_id),
                        None,
                        state,
                        true,
                        &mut self.transport,
                    );
                }
                // Replenish producer credit from the ack path — this bounds the
                // in-flight publish window and the queue→connection backlog.
                self.replenish_producer_credit(channel, handle);
            }
        }
    }

    /// Detach one of our links with an error (its queue went away) and drop
    /// its binding. Unsettled consumer deliveries resolve as requeues via
    /// their settlement futures — moot for a deleted queue.
    fn detach_with_error(&mut self, channel: u16, handle: u32, error: AmqpError) {
        self.bindings.remove(&(channel, handle));
        if let Some(session) = self.sessions.get_mut(&channel) {
            let (reply, _) = oneshot::channel();
            session.detach_link(handle, true, Some(error), reply, &mut self.transport);
        }
    }

    /// Batched producer-credit replenishment: count one consumed credit against
    /// the producer link and, once half the window is consumed, grant that much
    /// back via a `flow`. Called once per settled/acked publish so credit tracks
    /// throughput without a flow per message.
    fn replenish_producer_credit(&mut self, channel: u16, handle: u32) {
        let threshold = (self.config.initial_credit / 2).max(1);
        let grant = match self.bindings.get_mut(&(channel, handle)) {
            Some(
                Binding::Producer {
                    acked_since_grant, ..
                }
                | Binding::ExchangeProducer {
                    acked_since_grant, ..
                },
            ) => {
                *acked_since_grant += 1;
                if *acked_since_grant >= threshold {
                    std::mem::take(acked_since_grant)
                } else {
                    0
                }
            }
            _ => 0,
        };
        if grant > 0
            && let Some(session) = self.sessions.get_mut(&channel)
        {
            session.grant_credit(handle, grant, &mut self.transport);
        }
    }

    /// Handle one coordinator control message (`declare` / `discharge`).
    ///
    /// Declares and rollbacks answer synchronously. A commit resolves
    /// asynchronously through `txn_results`: every staged enqueue must be
    /// accepted by its queue (Raft-committed / fsynced for replicated and
    /// durable queues — the coordinator inherits cluster-awareness from the
    /// queue layer) before the discharge is answered `accepted`.
    fn handle_txn_control(
        &mut self,
        channel: u16,
        handle: u32,
        d: ramqp_core::proto::IncomingDelivery,
    ) {
        let delivery_id = d.delivery_id;
        let control = decode_control(&d.message);
        match control {
            Some(TxnControl::Declare { global_id }) => {
                // Confirm the session is live FIRST: declaring before that
                // would allocate a MAX_TXNS slot that leaks until connection
                // close if the session is already gone (LOW-14).
                if !self.sessions.contains_key(&channel) {
                    return;
                }
                let state = if global_id {
                    // A global-id declare requests a DISTRIBUTED transaction;
                    // this coordinator advertises local transactions only —
                    // reject it instead of silently making a local txn
                    // (LOW-15).
                    DeliveryState::Rejected(Rejected {
                        error: Some(AmqpError::new(
                            AmqpCondition::NotImplemented,
                            Some(
                                "distributed transactions (global-id) are not supported".to_owned(),
                            ),
                        )),
                    })
                } else {
                    match self.txns.declare() {
                        Some(txn_id) => declared_state(txn_id),
                        None => DeliveryState::Rejected(Rejected {
                            error: Some(AmqpError::new(
                                AmqpCondition::ResourceLimitExceeded,
                                Some("too many open transactions".to_owned()),
                            )),
                        }),
                    }
                };
                if let Some(session) = self.sessions.get_mut(&channel) {
                    session.send_disposition(
                        handle,
                        delivery_id,
                        None,
                        state,
                        true,
                        &mut self.transport,
                    );
                    session.grant_credit(handle, 1, &mut self.transport);
                }
            }
            Some(TxnControl::Discharge { txn_id, fail }) => {
                let Some(txn) = self.txns.take(&txn_id) else {
                    if let Some(session) = self.sessions.get_mut(&channel) {
                        session.send_disposition(
                            handle,
                            delivery_id,
                            None,
                            DeliveryState::Rejected(Rejected {
                                error: Some(AmqpError::new(
                                    // Spec part 4: an unknown txn-id is
                                    // amqp:transaction:unknown-id, not the
                                    // generic amqp:not-found (LOW-15).
                                    TransactionError::UnknownId,
                                    Some("unknown transaction".to_owned()),
                                )),
                            }),
                            true,
                            &mut self.transport,
                        );
                        session.grant_credit(handle, 1, &mut self.transport);
                    }
                    return;
                };
                let done = TxnDone {
                    channel,
                    session_id: self
                        .sessions
                        .get(&channel)
                        .map(|s| s.session_id)
                        // No live session: stamp an id that can never match,
                        // so the outcome is silently dropped (nothing to
                        // answer) while the discharge still executes.
                        .unwrap_or(SessionId(u64::MAX)),
                    handle,
                    delivery_id: delivery_id.value(),
                    outcome: DischargeOutcome::Complete,
                };
                // Detached execution: the commit/rollback runs to completion
                // even if this connection dies mid-way — dropping it with the
                // connection would strand a half-applied transaction (some
                // enqueues landed, settlements never processed, no outcome).
                let (done_tx, done_rx) = oneshot::channel();
                tokio::spawn(async move {
                    let outcome = if fail {
                        // Roll back: staged enqueues drop; staged settlements
                        // requeue their (still in-flight) messages.
                        crate::txn::execute_rollback(txn).await;
                        DischargeOutcome::Complete
                    } else if txn.rollback_only {
                        // A staged operation was refused (staging cap): the
                        // transaction's work is incomplete, so committing it
                        // would be silently partial. Roll back and tell the
                        // client the commit failed.
                        crate::txn::execute_rollback(txn).await;
                        DischargeOutcome::RolledBack
                    } else {
                        // Commit: reserve on every queue, then land every
                        // staged enqueue (its queue's own durability confirm)
                        // before the settlements apply (see txn.rs).
                        crate::txn::execute_commit(txn).await
                    };
                    let _ = done_tx.send(outcome);
                });
                self.txn_results.push(Box::pin(async move {
                    let outcome = done_rx.await.unwrap_or(DischargeOutcome::Unknown);
                    TxnDone { outcome, ..done }
                }));
                if let Some(session) = self.sessions.get_mut(&channel) {
                    session.grant_credit(handle, 1, &mut self.transport);
                }
            }
            None => {
                tracing::warn!("undecodable coordinator control message");
                if let Some(session) = self.sessions.get_mut(&channel) {
                    session.send_disposition(
                        handle,
                        delivery_id,
                        None,
                        DeliveryState::Rejected(Rejected {
                            error: Some(AmqpError::new(
                                AmqpCondition::DecodeError,
                                Some("expected declare or discharge".to_owned()),
                            )),
                        }),
                        true,
                        &mut self.transport,
                    );
                    session.grant_credit(handle, 1, &mut self.transport);
                }
            }
        }
    }

    /// Resolve a peer channel to our local channel for an inbound link frame.
    /// `Ok(Some(local))` — process it; `Ok(None)` — silently ignore (a frame
    /// pipelined behind an `End` we already sent for a session we ended);
    /// `Err` — fail the connection (a frame on a channel we never mapped).
    fn resolve_active(&self, remote_channel: u16) -> Result<Option<u16>, ConnectError> {
        match self.remote_channels.resolve(remote_channel) {
            Some(local) => Ok(Some(local)),
            None if self.discarding.contains(&remote_channel) => Ok(None),
            None => Err(unknown_channel(remote_channel)),
        }
    }

    /// Route one inbound frame. Returns `Ok(true)` when the connection is done.
    async fn handle_frame(&mut self, frame: Frame) -> Result<bool, ConnectError> {
        let channel = frame.channel;
        let (performative, payload) = match frame.body {
            FrameBody::Empty => return Ok(false),
            FrameBody::Sasl(_) => {
                return Err(ConnectError::msg(
                    ErrorKind::ProtocolViolation,
                    "SASL frame after the SASL layer completed",
                ));
            }
            FrameBody::Amqp(p, payload) => (p, payload),
        };

        match performative {
            Performative::Open(_) => Err(ConnectError::msg(
                ErrorKind::ProtocolViolation,
                "duplicate open",
            )),
            Performative::Close(close) => {
                if let Some(err) = &close.error {
                    tracing::debug!(%err, "peer closed with error");
                }
                self.transport
                    .queue_amqp(0, &Performative::Close(Close { error: None }), None);
                Ok(true)
            }
            Performative::Begin(begin) => {
                self.accept_begin(channel, begin)?;
                Ok(false)
            }
            Performative::End(end) => {
                self.handle_end(channel, end).await;
                Ok(false)
            }
            Performative::Attach(attach) => {
                let Some(local) = self.resolve_active(channel)? else {
                    return Ok(false); // pipelined behind our End — ignore
                };
                if self
                    .sessions
                    .get(&local)
                    .expect("bound channel")
                    .knows_link(&attach.name, attach.role)
                {
                    // A response to a link WE initiated — of which there are
                    // none today (the broker never initiates links), so this
                    // branch is unreachable for peer attaches. It routes to
                    // handle_link_frame, which does NOT call authorize(): the
                    // one attach path that skips authz. It stays safe only
                    // because a "known" link is already bound (no new binding
                    // or queue resolution happens here) — if the broker ever
                    // initiates links, re-verify that invariant (LOW-13).
                    let session = self.sessions.get_mut(&local).expect("bound channel");
                    session
                        .handle_link_frame(
                            Performative::Attach(attach),
                            payload,
                            &mut self.transport,
                            self.max_frame_size,
                        )
                        .await?;
                } else {
                    self.accept_attach(local, channel, attach).await;
                }
                self.drain_link_events(local).await;
                Ok(false)
            }
            p @ (Performative::Transfer(_)
            | Performative::Flow(_)
            | Performative::Disposition(_)
            | Performative::Detach(_)) => {
                let Some(local) = self.resolve_active(channel)? else {
                    return Ok(false); // pipelined behind our End — ignore
                };
                let session = self.sessions.get_mut(&local).expect("bound channel");
                session
                    .handle_link_frame(p, payload, &mut self.transport, self.max_frame_size)
                    .await?;
                self.drain_link_events(local).await;
                Ok(false)
            }
        }
    }

    /// Accept a peer-initiated attach: resolve its address to a queue, mirror
    /// the endpoint, and bind it.
    async fn accept_attach(&mut self, local: u16, remote_channel: u16, attach: Attach) {
        // A sender targeting a COORDINATOR is a transaction control link
        // (spec part 4) — no queue behind it; declare/discharge control
        // messages arrive as deliveries.
        if attach.role == Role::Sender
            && matches!(&attach.target, Some(TargetArchetype::Coordinator(_)))
        {
            if !self.auth.authorize(
                self.identity.as_deref(),
                &self.vhost,
                "$coordinator",
                Operation::Send,
            ) {
                let session = self.sessions.get_mut(&local).expect("bound channel");
                session.refuse_peer_attach(
                    &attach,
                    AmqpError::new(
                        AmqpCondition::UnauthorizedAccess,
                        Some("not authorized to use transactions".to_owned()),
                    ),
                    &mut self.transport,
                );
                return;
            }
            let session = self.sessions.get_mut(&local).expect("bound channel");
            let accepted = session.accept_peer_attach(
                attach,
                CreditMode::Manual,
                self.config.initial_credit,
                self.config.max_message_size,
                self.link_events_tx.clone(),
                &mut self.transport,
            );
            match accepted {
                Ok(a) => {
                    self.bindings
                        .insert((local, a.handle.0), Binding::Coordinator);
                    tracing::debug!(handle = a.handle.0, "coordinator link bound");
                }
                Err(e) => {
                    tracing::warn!(error = %e, "coordinator attach rejected; ending session");
                    self.end_session_with_error(
                        local,
                        remote_channel,
                        AmqpError::new(AmqpCondition::ResourceLimitExceeded, Some(e.to_string())),
                    )
                    .await;
                }
            }
            return;
        }
        // Producer (peer sender) targets a queue; consumer (peer receiver)
        // sources from one.
        let address = match attach.role {
            Role::Sender => match &attach.target {
                Some(TargetArchetype::Target(t)) => t.address.clone(),
                _ => None,
            },
            Role::Receiver => attach.source.as_ref().and_then(|s| s.address.clone()),
        };
        // RabbitMQ's `/management` node exposes nothing (every request is
        // rejected), so it needs no grant — RabbitMQ client libraries open
        // it at connect, whatever the user's permissions.
        if address.as_deref() == Some("/management") {
            self.accept_management_attach(local, remote_channel, attach)
                .await;
            return;
        }
        // Authorize before resolving (an unauthorized attach must not even
        // auto-declare the queue).
        let operation = match attach.role {
            Role::Sender => Operation::Send,
            Role::Receiver => Operation::Receive,
        };
        if let Some(a) = address.as_deref()
            && !self
                .auth
                .authorize(self.identity.as_deref(), &self.vhost, a, operation)
        {
            tracing::debug!(identity = ?self.identity, address = %a, ?operation, "attach denied");
            let session = self.sessions.get_mut(&local).expect("bound channel");
            session.refuse_peer_attach(
                &attach,
                AmqpError::new(
                    AmqpCondition::UnauthorizedAccess,
                    Some(format!("not authorized to {operation:?} on {a}")),
                ),
                &mut self.transport,
            );
            return;
        }
        // Strict grants: reaching a durable/quorum queue through its
        // `/queues/` alias also needs a grant on its explicit address.
        if self.config.strict_queue_grants
            && let Some(a) = address.as_deref()
            && let Some(explicit) = self.registry.explicit_address_of(&self.vhost, a).await
            && !self
                .auth
                .authorize(self.identity.as_deref(), &self.vhost, &explicit, operation)
        {
            tracing::debug!(identity = ?self.identity, address = %a, %explicit, ?operation, "attach denied (strict queue grants)");
            let session = self.sessions.get_mut(&local).expect("bound channel");
            session.refuse_peer_attach(
                &attach,
                AmqpError::new(
                    AmqpCondition::UnauthorizedAccess,
                    Some(format!(
                        "not authorized to {operation:?} on {explicit} (reached through {a})"
                    )),
                ),
                &mut self.transport,
            );
            return;
        }
        if let Some(a) = address.as_deref()
            && a.starts_with("/exchanges/")
        {
            let a = a.to_owned();
            self.accept_exchange_attach(local, remote_channel, attach, &a)
                .await;
            return;
        }
        let queue = match address.as_deref() {
            Some(a) => self.registry.resolve_client(&self.vhost, a).await,
            None => Err(crate::registry::ResolveError::Invalid),
        };
        let queue = match queue {
            Ok(q) => q,
            Err(why) => {
                tracing::debug!(name = %attach.name, ?address, ?why, "attach to unresolvable address");
                let (condition, text) = match why {
                    crate::registry::ResolveError::Ambiguous(kinds) => (
                        AmqpCondition::NotAllowed,
                        format!(
                            "several queues share the name in {address:?} ({kinds:?}): \
                             address one explicitly as /quorum/<name> or /durable/<name>"
                        ),
                    ),
                    crate::registry::ResolveError::OtherKind(kind) => (
                        AmqpCondition::NotAllowed,
                        format!(
                            "{address:?}: a {kind:?} queue already uses that name \
                             (use /queues/<name> to reach it)"
                        ),
                    ),
                    _ => (
                        AmqpCondition::NotFound,
                        format!("no queue for address {address:?}"),
                    ),
                };
                // Refuse just this link (attach null-terminus + detach);
                // sibling links and the session stay up.
                let session = self.sessions.get_mut(&local).expect("bound channel");
                session.refuse_peer_attach(
                    &attach,
                    AmqpError::new(condition, Some(text)),
                    &mut self.transport,
                );
                return;
            }
        };

        let peer_role = attach.role;
        let initial_credit = match peer_role {
            Role::Sender => self.config.initial_credit,
            Role::Receiver => 0,
        };
        let session = self.sessions.get_mut(&local).expect("bound channel");
        let accepted = session.accept_peer_attach(
            attach,
            CreditMode::Manual,
            initial_credit,
            self.config.max_message_size,
            self.link_events_tx.clone(),
            &mut self.transport,
        );
        let accepted = match accepted {
            Ok(a) => a,
            Err(e) => {
                tracing::warn!(error = %e, "attach rejected; ending session");
                self.end_session_with_error(
                    local,
                    remote_channel,
                    AmqpError::new(AmqpCondition::ResourceLimitExceeded, Some(e.to_string())),
                )
                .await;
                return;
            }
        };

        let epoch = self.next_gen;
        self.next_gen += 1;
        let binding = match peer_role {
            Role::Sender => Binding::Producer {
                queue,
                epoch,
                acked_since_grant: 0,
            },
            Role::Receiver => {
                let (reply_tx, reply_rx) = oneshot::channel();
                let subscribed = queue
                    .tx
                    .send(QueueMsg::Subscribe {
                        conn: self.cmd_tx.clone(),
                        channel: local,
                        handle: accepted.handle.0,
                        binding_gen: epoch,
                        reply: reply_tx,
                    })
                    .await
                    .is_ok();
                let Ok(sub) = reply_rx.await else {
                    debug_assert!(!subscribed, "queue died between send and reply");
                    // The actor died after we accepted the attach: end the
                    // session with an error so the consumer learns its link
                    // is dead instead of waiting forever on a zombie link
                    // that ignores flow/drain (LOW-8).
                    tracing::warn!(queue = %queue.name, "queue actor unavailable; ending session");
                    self.end_session_with_error(
                        local,
                        remote_channel,
                        AmqpError::new(
                            AmqpCondition::InternalError,
                            Some(format!("queue {} became unavailable", queue.name)),
                        ),
                    )
                    .await;
                    return;
                };
                Binding::Consumer {
                    queue,
                    sub,
                    epoch,
                    granted: 0,
                }
            }
        };
        self.bindings.insert((local, accepted.handle.0), binding);
        tracing::debug!(handle = accepted.handle.0, role = ?accepted.role, "link bound");
    }

    /// Answer one RabbitMQ management request with a `501` reply on the
    /// session's `/management` reply link (correlated by the request's
    /// message-id, status code in `subject`, explanation as the body) — so a
    /// RabbitMQ client fails fast with a clear error instead of timing out.
    fn answer_management_request(
        &mut self,
        channel: u16,
        handle: u32,
        d: ramqp_core::proto::IncomingDelivery,
    ) {
        use ramqp_core::codec::{Decode, Encode, Value};
        use ramqp_core::types::messaging::{Body, Message, Properties};
        let Some(session) = self.sessions.get_mut(&channel) else {
            return;
        };
        if !d.settled {
            session.send_disposition(
                handle,
                d.delivery_id,
                None,
                DeliveryState::Accepted(Accepted::default()),
                true,
                &mut self.transport,
            );
        }
        session.grant_credit(handle, 1, &mut self.transport);
        let request_id = Message::decode(&mut d.message.clone())
            .ok()
            .and_then(|m| m.properties)
            .and_then(|p| p.message_id);
        let reply_link = self.bindings.iter().find_map(|((ch, h), b)| {
            (*ch == channel && matches!(b, Binding::ManagementReplies)).then_some(*h)
        });
        let (Some(request_id), Some(reply_link)) = (request_id, reply_link) else {
            return;
        };
        let reply = Message {
            properties: Some(Properties {
                correlation_id: Some(request_id),
                subject: Some("501".to_owned()),
                ..Default::default()
            }),
            body: Body::Value(Value::String(MANAGEMENT_UNSUPPORTED.to_owned())),
            ..Default::default()
        };
        let mut buf = bytes::BytesMut::new();
        reply.encode(&mut buf);
        session.send_transfer(
            reply_link,
            buf.freeze(),
            true,
            0,
            None,
            None,
            &mut self.transport,
            self.max_frame_size,
        );
    }

    /// Accept a link on RabbitMQ's `/management` node (see
    /// [`Binding::Management`]). Accepting — rather than refusing — keeps
    /// RabbitMQ's client libraries able to connect, publish, and consume.
    async fn accept_management_attach(&mut self, local: u16, remote_channel: u16, attach: Attach) {
        let session = self.sessions.get_mut(&local).expect("bound channel");
        let credit = match attach.role {
            Role::Sender => 1,
            Role::Receiver => 0,
        };
        match session.accept_peer_attach(
            attach,
            CreditMode::Manual,
            credit,
            self.config.max_message_size,
            self.link_events_tx.clone(),
            &mut self.transport,
        ) {
            Ok(a) => {
                let binding = match a.role {
                    // `a.role` is OUR role: we receive the peer's requests.
                    Role::Receiver => Binding::ManagementRequests,
                    Role::Sender => Binding::ManagementReplies,
                };
                self.bindings.insert((local, a.handle.0), binding);
            }
            Err(e) => {
                self.end_session_with_error(
                    local,
                    remote_channel,
                    AmqpError::new(AmqpCondition::ResourceLimitExceeded, Some(e.to_string())),
                )
                .await;
            }
        }
    }

    /// Accept a producer attach to an exchange (`/exchanges/<name>[/<key>]`).
    /// Consumers are refused: they consume from the queues bound to it.
    async fn accept_exchange_attach(
        &mut self,
        local: u16,
        remote_channel: u16,
        attach: Attach,
        address: &str,
    ) {
        let refusal = if attach.role == Role::Receiver {
            Some(AmqpError::new(
                AmqpCondition::NotAllowed,
                Some(format!(
                    "cannot consume from exchange address {address}; consume from a queue bound to it"
                )),
            ))
        } else {
            match crate::exchange::parse_exchange_address(address) {
                None => Some(AmqpError::new(
                    AmqpCondition::InvalidField,
                    Some(format!("malformed exchange address {address}")),
                )),
                Some(_) if !self.registry.ensure_exchanges_loaded().await => Some(AmqpError::new(
                    AmqpCondition::InternalError,
                    Some("exchange definitions not loaded yet; retry".to_owned()),
                )),
                Some((name, key)) => {
                    let exists = crate::exchange::lookup(
                        &self.registry.exchanges().snapshot(),
                        &self.vhost,
                        &name,
                    )
                    .is_some();
                    if exists && crate::registry::QueueRegistry::valid_vhost(&self.vhost) {
                        let session = self.sessions.get_mut(&local).expect("bound channel");
                        match session.accept_peer_attach(
                            attach,
                            CreditMode::Manual,
                            self.config.initial_credit,
                            self.config.max_message_size,
                            self.link_events_tx.clone(),
                            &mut self.transport,
                        ) {
                            Ok(a) => {
                                let epoch = self.next_gen;
                                self.next_gen += 1;
                                self.bindings.insert(
                                    (local, a.handle.0),
                                    Binding::ExchangeProducer {
                                        route: Box::new(ExchangeRoute::new(name, key)),
                                        epoch,
                                        acked_since_grant: 0,
                                    },
                                );
                                tracing::debug!(handle = a.handle.0, %address, "exchange producer bound");
                            }
                            Err(e) => {
                                tracing::warn!(error = %e, "attach rejected; ending session");
                                self.end_session_with_error(
                                    local,
                                    remote_channel,
                                    AmqpError::new(
                                        AmqpCondition::ResourceLimitExceeded,
                                        Some(e.to_string()),
                                    ),
                                )
                                .await;
                            }
                        }
                        return;
                    }
                    Some(AmqpError::new(
                        AmqpCondition::NotFound,
                        Some(format!("no exchange {name:?}")),
                    ))
                }
            }
        };
        if let Some(error) = refusal {
            let session = self.sessions.get_mut(&local).expect("bound channel");
            session.refuse_peer_attach(&attach, error, &mut self.transport);
        }
    }

    /// Route one delivery from an exchange producer to its destinations.
    ///
    /// Confirms are aggregated: an unsettled publish is accepted only once
    /// EVERY destination queue has confirmed it (each its own durability
    /// confirm — Raft commit, fsync), and rejected if any refused it. Like
    /// RabbitMQ, a rejection does not undo the copies other queues already
    /// took: a retry may duplicate there. A message routed nowhere (and
    /// without an alternate) is settled `released`, as RabbitMQ 4.x does (in
    /// a transaction: a transactional state with outcome `released`). If a
    /// destination cannot
    /// be resolved the message goes nowhere and is rejected; if the exchange
    /// was deleted the link is detached (`amqp:resource-deleted`).
    async fn publish_via_exchange(&mut self, channel: u16, d: ramqp_core::proto::IncomingDelivery) {
        let handle = d.handle.0;
        let Some(Binding::ExchangeProducer { route, epoch, .. }) =
            self.bindings.get_mut(&(channel, handle))
        else {
            return;
        };
        let epoch = *epoch;
        let targets = match resolve_route(&self.registry, &self.vhost, route, &d.message).await {
            Routed::Targets(t) => t,
            Routed::ExchangeGone => {
                self.detach_with_error(
                    channel,
                    handle,
                    AmqpError::new(
                        AmqpCondition::ResourceDeleted,
                        Some("the exchange was deleted".to_owned()),
                    ),
                );
                return;
            }
            Routed::Unavailable(why) => {
                if !d.settled
                    && let Some(session) = self.sessions.get_mut(&channel)
                {
                    session.send_disposition(
                        handle,
                        d.delivery_id,
                        None,
                        DeliveryState::Rejected(Rejected {
                            error: Some(AmqpError::new(AmqpCondition::InternalError, Some(why))),
                        }),
                        true,
                        &mut self.transport,
                    );
                }
                self.replenish_producer_credit(channel, handle);
                return;
            }
        };

        if let Some(ts) = d.state.as_ref().and_then(txn_state) {
            // Routed nowhere: nothing to stage — say so (`released`), as
            // outside a transaction.
            if targets.is_empty() {
                if let Some(session) = self.sessions.get_mut(&channel) {
                    session.send_disposition(
                        handle,
                        d.delivery_id,
                        None,
                        transactional_state(
                            ts.txn_id,
                            Some(ramqp_core::types::messaging::Outcome::Released(
                                Released::default(),
                            )),
                        ),
                        true,
                        &mut self.transport,
                    );
                }
                self.replenish_producer_credit(channel, handle);
                return;
            }
            // All destinations stage, or none do.
            let staged = self.txns.stage_publishes(
                &ts.txn_id,
                targets
                    .iter()
                    .map(|q| StagedPublish {
                        queue: q.tx.clone(),
                        queue_name: q.name.clone(),
                        body: d.message.clone(),
                    })
                    .collect(),
            );
            if let Some(session) = self.sessions.get_mut(&channel) {
                session.send_disposition(
                    handle,
                    d.delivery_id,
                    None,
                    staged_publish_state(staged, ts.txn_id),
                    true,
                    &mut self.transport,
                );
            }
            self.replenish_producer_credit(channel, handle);
            return;
        }

        let delivery_id = d.delivery_id.value();
        let settle = |accepted| ConnCmd::SettleIncoming {
            channel,
            handle,
            binding_gen: epoch,
            delivery_id,
            accepted,
        };
        if d.settled {
            for q in targets.iter() {
                let _ =
                    q.tx.send(QueueMsg::Publish {
                        body: d.message.clone(),
                        ack: None,
                    })
                    .await;
            }
            self.replenish_producer_credit(channel, handle);
            return;
        }
        match targets.len() {
            // Unroutable: settled `released`, as RabbitMQ 4.x does, so the
            // producer knows it reached no queue (through the ack path so
            // credit replenishes in order with real confirms).
            0 => {
                let _ = self.cmd_tx.send(ConnCmd::ReleaseIncoming {
                    channel,
                    handle,
                    binding_gen: epoch,
                    delivery_id,
                });
            }
            // One destination: the queue confirms straight to us.
            1 => {
                let ack = PublishAck {
                    conn: self.cmd_tx.clone(),
                    channel,
                    handle,
                    binding_gen: epoch,
                    delivery_id,
                };
                let sent = targets[0]
                    .tx
                    .send(QueueMsg::Publish {
                        body: d.message,
                        ack: Some(ack),
                    })
                    .await
                    .is_ok();
                if !sent {
                    let _ = self.cmd_tx.send(settle(false));
                }
            }
            // Fan-out: collect every destination's confirm, then settle once
            // (awaited in the connection's own future set — no task per
            // message).
            n => {
                let (ack_tx, mut ack_rx) = mpsc::unbounded_channel::<ConnCmd>();
                let mut sent = 0usize;
                for q in targets.iter() {
                    let ok =
                        q.tx.send(QueueMsg::Publish {
                            body: d.message.clone(),
                            ack: Some(PublishAck {
                                conn: ack_tx.clone(),
                                channel,
                                handle,
                                binding_gen: epoch,
                                delivery_id,
                            }),
                        })
                        .await
                        .is_ok();
                    sent += usize::from(ok);
                }
                drop(ack_tx);
                let mut accepted = sent == n;
                self.fanout_acks.push(Box::pin(async move {
                    for _ in 0..sent {
                        match ack_rx.recv().await {
                            Some(ConnCmd::SettleIncoming { accepted: a, .. }) => accepted &= a,
                            // A queue stopped before confirming.
                            _ => {
                                accepted = false;
                                break;
                            }
                        }
                    }
                    ConnCmd::SettleIncoming {
                        channel,
                        handle,
                        binding_gen: epoch,
                        delivery_id,
                        accepted,
                    }
                }));
            }
        }
    }

    /// Drain the link events emitted synchronously by the session call we just
    /// made, routing them to queues. `channel` is the session they came from.
    async fn drain_link_events(&mut self, channel: u16) {
        while let Ok(event) = self.link_events_rx.try_recv() {
            match event {
                LinkEvent::Delivery(d) => {
                    let handle = d.handle.0;
                    if matches!(
                        self.bindings.get(&(channel, handle)),
                        Some(Binding::ExchangeProducer { .. })
                    ) {
                        self.publish_via_exchange(channel, d).await;
                        continue;
                    }
                    // Clone the sender + epoch out so the bindings borrow is
                    // released before the await / the credit replenishment.
                    let (queue_tx, queue_name, epoch) = match self.bindings.get(&(channel, handle))
                    {
                        Some(Binding::Producer { queue, epoch, .. }) => {
                            (queue.tx.clone(), queue.name.clone(), *epoch)
                        }
                        Some(Binding::ManagementRequests) => {
                            self.answer_management_request(channel, handle, d);
                            continue;
                        }
                        Some(Binding::Coordinator) => {
                            // The client pipelines transactional dispositions
                            // ahead of its discharge; their settlement
                            // futures are resolved but may not be staged yet.
                            // Drain the ready ones first or a discharge could
                            // take an incomplete transaction — the zero-wait
                            // variant so a control message adds no latency.
                            self.drain_ready_settlements_now().await;
                            self.handle_txn_control(channel, handle, d);
                            continue;
                        }
                        _ => continue, // link vanished mid-flight
                    };
                    // A transfer carrying `transactional-state` stages its
                    // enqueue under the transaction instead of publishing.
                    if let Some(ts) = d.state.as_ref().and_then(txn_state) {
                        let staged = self.txns.stage_publish(
                            &ts.txn_id,
                            StagedPublish {
                                queue: queue_tx,
                                queue_name,
                                body: d.message,
                            },
                        );
                        if let Some(session) = self.sessions.get_mut(&channel) {
                            let state = staged_publish_state(staged, ts.txn_id);
                            session.send_disposition(
                                handle,
                                d.delivery_id,
                                None,
                                state,
                                true,
                                &mut self.transport,
                            );
                        }
                        self.replenish_producer_credit(channel, handle);
                        continue;
                    }
                    let settled = d.settled;
                    let ack = (!settled).then(|| PublishAck {
                        conn: self.cmd_tx.clone(),
                        channel,
                        handle,
                        binding_gen: epoch,
                        delivery_id: d.delivery_id.value(),
                    });
                    // Bounded queue mailbox: a full queue back-pressures this
                    // connection (and thus the producer) — never unbounded.
                    if queue_tx
                        .send(QueueMsg::Publish {
                            body: d.message,
                            ack,
                        })
                        .await
                        .is_err()
                    {
                        // The queue actor is gone (deleted): detach the
                        // producer so it learns instead of waiting on a
                        // settlement that can never come.
                        tracing::debug!(
                            channel,
                            handle,
                            "publish to a stopped queue; detaching producer"
                        );
                        self.detach_with_error(
                            channel,
                            handle,
                            AmqpError::new(
                                AmqpCondition::ResourceDeleted,
                                Some("the queue was deleted".to_owned()),
                            ),
                        );
                        continue;
                    }
                    // A pre-settled publish gets NO ack (no SettleIncoming), so
                    // its credit is replenished here. Unsettled publishes are
                    // replenished on the ack path (handle_cmd), which is what
                    // bounds their in-flight window / command backlog.
                    if settled {
                        self.replenish_producer_credit(channel, handle);
                    }
                }
                LinkEvent::Credit {
                    handle,
                    credit,
                    drain,
                } => {
                    // `credit` is the session's absolute remaining link-credit,
                    // which cannot see Delivers still in `cmd_rx` or parked in the
                    // sender outbox. Grant the queue only the delta above what we
                    // have already handed out (`granted`); a restated flow then
                    // adds nothing, so those in-flight deliveries aren't
                    // double-counted into an over-dispatch that strands messages.
                    let forward = match self.bindings.get_mut(&(channel, handle.0)) {
                        Some(Binding::Consumer {
                            queue,
                            sub,
                            granted,
                            ..
                        }) => {
                            let delta = credit.saturating_sub(*granted);
                            // On drain, core has consumed the link-credit; reset
                            // our view so the post-drain grant re-arms cleanly.
                            *granted = if drain { 0 } else { credit.max(*granted) };
                            (delta > 0 || drain).then(|| (queue.tx.clone(), *sub, delta))
                        }
                        _ => None,
                    };
                    if let Some((tx, sub, delta)) = forward {
                        let _ = tx
                            .send(QueueMsg::Demand {
                                sub,
                                credit: delta,
                                drain,
                            })
                            .await;
                    }
                }
                LinkEvent::Detached { handle, .. } => {
                    match self.bindings.remove(&(channel, handle.0)) {
                        Some(Binding::Consumer { queue, sub, .. }) => {
                            // Settlements the peer sent before this detach
                            // (#50) go to the queue first: `Unsubscribe`
                            // requeues whatever the subscriber still holds,
                            // so an accept forwarded after it matches nothing
                            // and the message is redelivered. The session has
                            // already processed those dispositions, so their
                            // settlement futures are ready; the queue's
                            // mailbox keeps the order.
                            self.drain_ready_settlements_now().await;
                            let _ = queue.tx.send(QueueMsg::Unsubscribe { sub }).await;
                        }
                        // A coordinator link detaching orphans this
                        // connection's transactions: roll them all back so
                        // staged settles requeue, staged publish bytes free,
                        // and the MAX_TXNS slots are reclaimed (MED-14) —
                        // otherwise a client that re-attaches its coordinator
                        // on error leaks slots until the connection closes.
                        Some(Binding::Coordinator) => {
                            for txn in self.txns.take_all() {
                                tokio::spawn(crate::txn::execute_rollback(txn));
                            }
                        }
                        _ => {}
                    }
                }
                // Consumer settlements arrive via the per-dispatch replies in
                // `settlements`, not via Disposition events.
                LinkEvent::Disposition { .. } => {}
            }
        }
    }

    /// Accept a peer-initiated `begin`.
    fn accept_begin(&mut self, remote_channel: u16, begin: Begin) -> Result<(), ConnectError> {
        if begin.remote_channel.is_some() {
            // A begin *response* — but this broker never initiates sessions.
            return Err(ConnectError::msg(
                ErrorKind::ProtocolViolation,
                "begin response for a session we never initiated",
            ));
        }
        if self.remote_channels.resolve(remote_channel).is_some() {
            return Err(ConnectError::msg(
                ErrorKind::ProtocolViolation,
                format!("duplicate begin on channel {remote_channel}"),
            ));
        }
        // The peer is reusing this channel for a fresh session; drop any stale
        // discarding marker so its later `End` tears down the *new* session
        // rather than being swallowed as an echo of the old one.
        self.discarding.remove(&remote_channel);
        let Some(local) = self.channels.allocate() else {
            return Err(ConnectError::msg(
                ErrorKind::Capacity,
                "channel-max exhausted",
            ));
        };
        self.next_session_id += 1;
        let (session, response) = Session::accept_peer_begin(
            SessionId(self.next_session_id),
            local,
            remote_channel,
            &begin,
            &self.config.session,
            self.session_events_tx.clone(),
            self.metrics.clone(),
        );
        self.remote_channels.bind(remote_channel, local);
        self.sessions.insert(local, session);
        self.transport
            .queue_amqp(local, &Performative::Begin(response), None);
        tracing::debug!(remote_channel, local_channel = local, "session begun");
        Ok(())
    }

    /// Handle a peer `end`: acknowledge and tear the session down.
    async fn handle_end(&mut self, remote_channel: u16, end: End) {
        if self.discarding.remove(&remote_channel) {
            // The peer's echo of an `End` we already sent (e.g. after we
            // refused an attach by ending the session). Teardown is complete;
            // just drop the discarding marker — do not re-send `End`.
            return;
        }
        let Some(local) = self.remote_channels.resolve(remote_channel) else {
            return; // already gone — end/end race, ignore
        };
        if let Some(mut session) = self.sessions.remove(&local) {
            session.on_peer_end(end.error);
        }
        self.transport
            .queue_amqp(local, &Performative::End(End { error: None }), None);
        self.remote_channels.unbind(remote_channel);
        self.channels.release(local);
        self.release_session_bindings(local).await;
        tracing::debug!(remote_channel, local_channel = local, "session ended");
    }

    /// End a session server-side with an error (e.g. a rejected attach). We are
    /// the initiator here, so the peer has not yet seen our `End`: mark the
    /// remote channel `discarding` so frames it already pipelined behind the
    /// rejected attach are ignored (not treated as fatal) until its `End` echo.
    async fn end_session_with_error(&mut self, local: u16, remote_channel: u16, error: AmqpError) {
        self.sessions.remove(&local);
        self.transport
            .queue_amqp(local, &Performative::End(End { error: Some(error) }), None);
        self.remote_channels.unbind(remote_channel);
        self.channels.release(local);
        self.discarding.insert(remote_channel);
        self.release_session_bindings(local).await;
    }

    /// Unbind every link on a session, unsubscribing its consumers — after
    /// forwarding the settlements the peer sent before its `end` (#50; see
    /// the detach path).
    async fn release_session_bindings(&mut self, local: u16) {
        self.drain_ready_settlements_now().await;
        let keys: Vec<_> = self
            .bindings
            .keys()
            .filter(|(ch, _)| *ch == local)
            .copied()
            .collect();
        for key in keys {
            if let Some(Binding::Consumer { queue, sub, .. }) = self.bindings.remove(&key) {
                let _ = queue.tx.send(QueueMsg::Unsubscribe { sub }).await;
            }
        }
    }

    /// Best-effort `close{error}` sent to the peer when the connection fails,
    /// so the peer learns the condition instead of only seeing a TCP reset.
    /// Errors that mean the socket is already gone (I/O, peer-closed) or a
    /// clean local cancellation are skipped — there is no one to tell.
    async fn close_with_error(&mut self, err: &ConnectError) {
        let condition: ErrorCondition = match err.kind() {
            ErrorKind::ProtocolViolation => ConnectionError::FramingError.into(),
            ErrorKind::Timeout => ConnectionError::ConnectionForced.into(),
            ErrorKind::Sasl => AmqpCondition::UnauthorizedAccess.into(),
            ErrorKind::Capacity => AmqpCondition::ResourceLimitExceeded.into(),
            ErrorKind::Settlement | ErrorKind::Encode => AmqpCondition::InternalError.into(),
            // Socket already gone or a clean local stop: nothing to send.
            ErrorKind::Io
            | ErrorKind::Tls
            | ErrorKind::PeerClosed
            | ErrorKind::NotConnected
            | ErrorKind::Cancelled => return,
            _ => AmqpCondition::InternalError.into(),
        };
        let error = AmqpError::new(condition, Some(err.to_string()));
        // Bounded: a peer that stopped reading must not hold the task forever.
        let _ = tokio::time::timeout(
            CLOSE_WRITE_TIMEOUT,
            self.transport
                .send_amqp(0, &Performative::Close(Close { error: Some(error) }), None),
        )
        .await;
    }

    /// After we initiate `close`, write it and wait briefly for the peer's.
    async fn await_peer_close(&mut self) {
        let _ = tokio::time::timeout(CLOSE_WRITE_TIMEOUT, async {
            loop {
                match self.transport.next_event().await {
                    Ok(IoEvent::Frame(Frame {
                        body: FrameBody::Amqp(Performative::Close(_), _),
                        ..
                    })) => break,
                    Ok(_) => continue,
                    Err(_) => break,
                }
            }
        })
        .await;
    }
}

/// Map a transactional provisional outcome onto a queue settlement.
fn outcome_to_settle(outcome: &ramqp_core::types::messaging::Outcome) -> SettleOutcome {
    use ramqp_core::types::messaging::Outcome;
    match outcome {
        Outcome::Accepted(_) => SettleOutcome::Ack,
        Outcome::Released(_) => SettleOutcome::Requeue,
        Outcome::Modified(m) => modified_to_settle(
            m.delivery_failed.unwrap_or(false),
            m.undeliverable_here.unwrap_or(false),
        ),
        Outcome::Rejected(_) => SettleOutcome::Reject,
    }
}

/// Map a `modified` outcome onto a queue settlement. As in RabbitMQ 4.x,
/// `undeliverable-here` means the message can't go back to this queue: it is
/// dead-lettered like `rejected` (or dropped without a target), whatever
/// `delivery-failed` says. Otherwise `delivery-failed` requeues with a
/// failure counted, and a bare `modified` requeues like `released`.
fn modified_to_settle(delivery_failed: bool, undeliverable_here: bool) -> SettleOutcome {
    if undeliverable_here {
        SettleOutcome::Reject
    } else if delivery_failed {
        SettleOutcome::RequeueFailed
    } else {
        SettleOutcome::Requeue
    }
}

/// Map a consumer's terminal delivery state onto a queue settlement.
fn state_to_outcome(state: &DeliveryState) -> SettleOutcome {
    match state {
        DeliveryState::Accepted(_) => SettleOutcome::Ack,
        DeliveryState::Released(_) => SettleOutcome::Requeue,
        DeliveryState::Modified(m) => modified_to_settle(
            m.delivery_failed.unwrap_or(false),
            m.undeliverable_here.unwrap_or(false),
        ),
        DeliveryState::Rejected(_) => SettleOutcome::Reject,
        // Non-terminal or unknown states shouldn't complete a settlement;
        // requeue is the safe default (at-least-once).
        _ => SettleOutcome::Requeue,
    }
}

fn unknown_channel(channel: u16) -> ConnectError {
    ConnectError::msg(
        ErrorKind::ProtocolViolation,
        format!("frame on unmapped channel {channel}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// MED-16 (issue #19): the decoy verifier for an unknown user must be
    /// stable per username (a changing salt across probes would itself be an
    /// enumeration oracle) and differ between usernames.
    #[test]
    fn fake_scram_verifier_is_deterministic_per_username() {
        let m = ScramMechanism::Sha256;
        let a1 = fake_scram_verifier(m, "mallory");
        let a2 = fake_scram_verifier(m, "mallory");
        assert_eq!(a1.salt, a2.salt, "same user → same salt");
        assert_eq!(a1.stored_key, a2.stored_key);
        assert_eq!(a1.iterations, 8192, "matches the StaticScram default");

        let b = fake_scram_verifier(m, "trudy");
        assert_ne!(a1.salt, b.salt, "different users → different salts");
    }
}
