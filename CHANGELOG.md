# Changelog

All notable changes to ramqp will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.8.5] - 2026-12-19

`ramqp` 0.8.5, `ramqp-core` 0.2.9 and `ramqp-broker` 0.14.0. This release
fixes large messages that never sent (#57) and a connection that hung when
large messages went both ways. It also bounds send buffering and moves TLS to
post-quantum key exchange. The client changes are fixes plus additive API, so
`ramqp = "0.8"` picks them up.

**Upgrade note (TLS backend):** the `ramqp` `rustls` feature and the broker's
`tls` feature now use rustls's `aws-lc-rs` provider instead of `ring`. The
API is unchanged, but these builds now compile `aws-lc-sys`, which needs a C
compiler, and CMake on some targets (see the aws-lc-rs platform notes).
Builds without those TLS features are unaffected.

**Upgrade note (settled sends):** `send_settled()` now completes when its
frames are handed to the socket, not when they are buffered in memory. A
pipelined producer therefore measures real transmission, and at most about
4 MiB of output is buffered per connection.

### Fixed
- **Large messages no longer stall forever (#57).** A message needing more
  transfer frames than the peer's whole session incoming-window never
  started: the sender waited for room for the entire message, and the
  window only reopens after the peer receives frames. With RabbitMQ 4.x
  (a 400-frame window, 128 KiB frames) every `send()` above about 52 MB hung.
  A delivery now starts as soon as one frame fits and streams the rest as
  the peer's flows reopen the window, keeping its frames together on its
  link while other links interleave. If the peer settles a delivery before
  its last frame arrives (e.g. rejects it early), the rest is aborted. The
  fix is in `ramqp-core`, so it covers both `ramqp` producers and
  `ramqp-broker` delivering to consumers.
- When the session window reopens, the stalled sender that flushes first
  now rotates, so one link streaming a large message cannot hold back the
  others.
- `ramqp-core`: the peer's session window is computed without wrapping.
  A flow that shrank the window while our transfers were still in flight
  produced a window of about 4 billion frames. It now saturates at 0, and
  the base before the peer has received anything is our `begin`'s
  next-outgoing-id rather than 0.
- **A connection exchanging large messages both ways no longer hangs.**
  The client driver and the broker connection task each wrote a whole
  window of frames and waited for the write to finish without reading. When
  both ends had more to send than the socket buffers hold (for example a
  connection that both produces and consumes 8 MiB messages, well inside
  the broker's 16 MiB default limit), neither read again. The connection
  hung for good, and its heartbeat and idle-timeout stopped running. Writes
  are now resumable: the transport writes as much as the socket accepts and
  keeps reading in the same loop (`FramedTransport::next_event`).
  Transfer frames stop queueing once 4 MiB is waiting to be written, and
  resume when the backlog drains to 1 MiB (`IoEvent::Drained`). While the
  backlog is full the client driver takes no new commands, so callers wait
  instead of growing buffers. Closing writes the `close` frame while
  reading, and the broker gives up on a peer that won't take its `close`
  after 5 seconds.
- `ramqp-broker`: an accepted message could be redelivered after its
  consumer detached. The broker's per-delivery settlement futures await a
  tokio oneshot. When polled after the connection task's cooperative budget
  was spent, a oneshot returns `Pending` without registering its waker, so
  the future dropped out of the ready queue even after the client's accept
  resolved it. The detach's settlement drain then missed the accept and sent
  `Unsubscribe` first, which requeued the message. The faster connection
  loop above made this common (about 8% of runs of
  `transient_churn_never_redelivers_accepted`). Settlement futures now run
  unconstrained: 0 failures in 100 runs.

### Changed
- **Bounded send buffering, less memory for large messages.** Because
  queued output is capped, the client no longer buffers whole batches of
  large messages before writing them. In a 40 × 8 MiB loopback run, peak
  client memory fell from about 630 MB to about 440 MB, and end-to-end
  throughput rose 3–8% (64 KiB to 8 MiB messages). A write buffer that grew
  past 1 MiB for one burst is released once written. Note that
  `send_settled()` now completes when its frames are handed to the socket
  rather than when they are buffered, so a pipelined producer's own timing
  reflects real transmission.
- `ramqp`: the client transport passes vectored writes through, so on plain
  TCP and rustls, message bodies of 4 KiB or more go to the socket without
  being copied into the write buffer (the broker already did this).
- The receiver now replenishes its session window at half the configured
  size instead of when it reaches zero, so a stream larger than the window
  never pauses for a round trip per window.
- Single-frame sends build their transfer inline and move the body into
  the frame, restoring `main`'s hot-path shape after #57.
- **Dependency refresh.** `redb` 4 → 5 (store-redb feature). The broker's
  tables use no `Option<&str|String|bool|char>` columns and no custom
  `Value` impls, so redb 5's encoding change does not touch them: existing
  data directories open unchanged, with no code changes needed. redb 5 locks
  the file with byte-range locks only, so do not open a data directory that
  a redb-5 broker has open with a build on redb 4.2 or earlier. Also:
  openraft 0.9.26, clap 4.6.10, and patch updates across `Cargo.lock`.
  openraft stays on 0.9: 0.10 changes the positional Raft RPC wire layout
  (`VoteRequest`, `ForwardToLeader`, `StorageError`), so it needs its own
  migration and a planned cluster upgrade path.
- `ramqp`: dropped the unused `tracing` dependency (flagged by cargo's
  unused-dependency lint; nothing in the client used it).
- **TLS on AWS-LC, with post-quantum key exchange.** rustls 0.23.49
  deprecates its `ring` provider, which has no post-quantum algorithms. The
  `ramqp` `rustls` feature and the broker's `tls` feature now build on
  rustls's `aws-lc-rs` provider, and both offer the hybrid
  X25519MLKEM768 key exchange first (X25519, P-256 and P-384 remain as
  fallbacks). Peers without ML-KEM support still negotiate the classical
  groups. `ring` is no longer in the dependency tree, test-only
  dependencies included (`rcgen` now uses `aws_lc_rs`). The FIPS build is
  unchanged.
- Second dependency refresh (2026-12-18): `tikv-jemallocator` 0.7 → 0.8
  (jemalloc feature), `aws-lc-rs` 1.20, rustls 0.23.49, tokio 1.54.2,
  serde 1.0.230, serde_json 1.0.157, and patch updates across `Cargo.lock`.
  openraft is still held at 0.9.26 (see above).

## [ramqp-broker 0.13.0] - 2026-11-13

Broker-only release: fixes for the pre-release QA harness's findings
(issue #54). `ramqp` (0.8.4) and `ramqp-core` (0.2.8) are unchanged.

**Upgrade note (delivery limits):** a delivery lost with its consumer (the
link or connection closed before it was settled) now counts as a failed
attempt, as in RabbitMQ 4.x: it raises `header.delivery-count` and counts
towards `max_delivery_attempts`. A queue with a delivery limit now
dead-letters a message whose consumers keep crashing on it (a poison
message), where before it was redelivered forever.

### Fixed
- **Accepted messages are no longer redelivered when a consumer leaves**
  (#54). When a dispatch found a subscriber's connection gone, the queue
  requeued everything that subscriber held at once — ahead of the accepts
  its connection had already queued — so those accepted messages were
  delivered again. It now requeues them only after the mailbox entries
  queued at that moment are processed. Transient, durable and quorum
  queues, and the cluster proxy (which also dropped such accepts).
- **`delivery-count`** counts a delivery lost with its consumer (see the
  upgrade note).
- **Per-message TTL** (`header.ttl`, AMQP 1.0 §3.2.1) is honoured: a
  message whose own TTL ran out by the time it would be dispatched is
  dead-lettered (reason `expired`) or dropped, on every queue kind. A dead
  letter loses its `header.ttl`, so it can't expire again in the
  dead-letter queue (as in RabbitMQ).
- **`first-acquirer`** is set on a message's first delivery and cleared on
  any later one. (Leader-local: after a restart or failover a message counts
  as unacquired again.)

### Changed
- **Quorum queues write a turn's publishes, acks and failure counts in one
  log entry** (one fsync). On a real disk a single-producer quorum queue
  went from about 390 to about 13,900 msg/s (21,800 with four producers):
  openraft 0.9 appends one client write at a time, so one entry per message
  meant one fsync per message. Clustered, batching starts once every node
  supports it (a new capability), so mixed-version clusters keep working.

## [ramqp-broker 0.12.1] - 2026-11-12

Broker-only release: fixes for issue #50. `ramqp` (0.8.4) and `ramqp-core`
(0.2.8) are unchanged.

### Fixed
- **Accepts sent right before a consumer leaves are no longer lost** (#50).
  When a consumer accepted messages and then detached (or was dropped, or
  its session ended) straight away, the broker could tell the queue the
  consumer was gone before passing on the accepts. The queue put those
  messages back and redelivered them. It happened on every queue kind,
  every time the frames arrived together (a proxy, `kubectl
  port-forward`), and often even over loopback. The broker now passes on
  every settlement it has already received before releasing the consumer.
  Closing the connection was already handled. A transient queue also puts
  messages coming back to it (released, or held by a departing consumer)
  at their place by id, so redelivery stays in publish order.
- **The admin API and `/metrics` see queues on disk right after a
  restart** (#50). A standalone quorum queue nobody had attached to since
  the restart returned `404` from `GET /queues/<vhost>/<name>`, and both
  quorum and durable queues were missing from `GET /queues` and `/metrics`
  until something touched them. An autoscaler reading the backlog would
  never start a consumer for it. The broker now starts every queue on disk
  once its definitions are loaded (a few at a time, in the background;
  clustered, once the node has caught up with the metadata group, so a
  queue never starts with a stale policy), and the single-queue lookup also
  recovers a standalone quorum queue on demand.
- **A `GET` racing a `DELETE` no longer brings the queue back.** A delete
  now holds the name's declaration lock until the queue is gone from disk,
  and recovering a queue from disk (by a lookup or at startup) re-checks
  it under the same lock.

## [0.8.4] - 2026-11-11

`ramqp` 0.8.4, `ramqp-core` 0.2.8 and `ramqp-broker` 0.12.0: RabbitMQ 4.x
parity (issue #45), and its follow-ups (issue #47). The client changes are
fixes plus additive API (`ErrorKind` is `#[non_exhaustive]`), so `ramqp =
"0.8"` picks them up; see the client upgrade note below for the one
behaviour change.

**Upgrade note (access control):** `/queues/<name>` now reaches durable and
quorum queues, and authorization matches the address as written — so an
existing grant on `/queues/*` (or `/queues/<name>`) now also covers the
durable and quorum queues under those names. Review `[[permissions]]` before
upgrading, or set `strict_queue_grants = true` to keep `/queues/` grants to
transient queues.

**Upgrade note (`modified{undeliverable-here}`, #47):** a consumer settling
`modified` with `undeliverable-here: true` used to requeue the message; it
is now dead-lettered like `rejected`, or **deleted when the queue has no
dead-letter target** (RabbitMQ 4.x semantics). Clients that send it on
giving up on a message (Qpid JMS, for one, may do so when its redelivery
policy is exhausted) now lose those messages unless the queue has a
`dead_letter`. Configure one before upgrading if you relied on the requeue.

**Upgrade note (client, #47):** `create_consumer`/`create_producer` now
fail when the peer refuses the link, where they returned `Ok` before; and
they fail with `ErrorKind::Timeout` if the attach isn't answered within
`connect_timeout`.

### Changed
- **`/queues/<name>` reaches the queue declared under `<name>`, whatever
  its kind.** It used to always mean a transient queue, so a client
  addressing a durable or quorum queue the RabbitMQ 4.x way silently got a
  separate in-memory queue (and lost messages on restart). A transient
  queue is auto-declared only when nothing is declared. `/quorum/` and
  `/durable/` still declare their kind on first use, and the config file
  and `PUT /queues/...` still declare exactly the kind they name.
- **A queue name holds one kind.** Attaching `/quorum/<name>` or
  `/durable/<name>` when the name already holds another kind is refused
  (`amqp:not-allowed`), as the admin API already did (`409`); declarations
  of one name are serialized. A declared quorum or durable queue takes
  precedence over an auto-declared transient one; a quorum and a durable
  queue sharing a name (left by an older version) make `/queues/<name>`
  refuse to guess. On-disk queues not yet attached since a restart are
  found too (an in-memory index loaded at startup — no store read per
  attach).
- **Unroutable transactional publishes** report a transactional state with
  outcome `released`.
- **Dead letters are never dropped for want of the exact kind**: a target
  whose name holds another kind of queue reaches that queue.
- **Unroutable exchange publishes settle `released`** (was `accepted`), as
  RabbitMQ 4.x does. With an `alternate` queue they are still `accepted`.

### Fixed
- **`header.delivery-count` on redelivery** (AMQP 1.0 §3.2.1, §3.4.5): a
  redelivery after `modified{delivery-failed}` carries the number of failed
  attempts (added to any count the publisher set; `first-acquirer` is
  cleared), on transient, durable and quorum queues. Consumers budgeting
  retries on it saw every redelivery as the first attempt. A plain
  `released` does not count.
- **A consumer's `rejected` is dead-lettered** (#47). It used to drop the
  message even when the queue's policy (its own or a prefix policy) had a
  `dead_letter` target. It now goes to that target, and is dropped only
  when there is none, as RabbitMQ 4.x does. The same goes for
  `modified{undeliverable-here}`, which RabbitMQ 4.x treats like `rejected`
  (it used to requeue; see the upgrade note). On transient, durable and
  quorum queues, transactional settlements included (applied on commit).
  (The dead letter isn't annotated with a reason; `rejected` appears only
  in the broker's log.)
- **Quorum queues remove a dead-lettered message only after its copy is
  stored** — for `rejected`, `delivery-limit`, `maxlen` and `expired`
  alike, as durable queues already did. A crash in between leaves the
  message in the source queue to be delivered again (and possibly
  dead-lettered twice), never lost from both. A body that can't be read is
  left in the log rather than removed undelivered, and a removal that fails
  to commit is proposed again instead of leaving the message invisible.
  As before, a dead-letter queue that refuses the copy (full) still counts
  as resolved.
- **Client: a refused attach fails the attach** (#47, `ramqp-core` /
  `ramqp`). When the peer refuses a link (AMQP 1.0 §2.6.3: an `attach`
  with a null source/target, then a `detach` with the reason),
  `create_consumer`/`create_producer` returned `Ok` with a link that didn't
  exist, and the refusal showed only on the first `recv`/`send`. They now
  return a `LinkError` carrying the peer's error, classified by condition:
  `ErrorKind::Refused` (new, not retryable) for `unauthorized-access`,
  `not-allowed` and the like; `LinkRedirect` for `amqp:link:redirect`;
  `Detached` (retryable) for anything that may clear, such as `not-found`,
  or a refusal with no error. A null terminus counts as a refusal only when
  our attach named one. An attach the peer answers with `end` or `close`
  instead fails with that reason, not "driver dropped".
- **Client: attaches are bounded by `connect_timeout`** (#47). A peer that
  never answers an attach fails it with `ErrorKind::Timeout`; if it answers
  later, the orphaned link is detached.
- **Client: transparent reconnect and refused links** (#47). A link the
  peer refuses on re-attach for a reason that may clear (a queue still
  recovering after a broker restart) is retried with the reconnect backoff
  for up to 30 s. A link refused for good (or past that) ends for its
  handle while the rest of the topology is restored: a consumer's `recv`
  and a producer's `send` both return the peer's reason.

### Added
- **Per-queue policies**: `PUT /queues/...` and `[[queues]]` accept the
  policy fields (`dead_letter`, `max_delivery_attempts`, `message_ttl_ms`,
  `max_length`, `max_length_bytes`, `overflow`), overriding prefix policies
  for that queue (its `dead_letter` relative to the queue's vhost); a
  re-declare with a different policy is `409`. `GET /queues/<vhost>/<name>`
  shows the queue's own policy from either source.
- **`{queue}` in a policy's `dead_letter`** expands to each queue's name
  (`/quorum/{queue}.dlq`); the companions are not dead-lettered again.
- **Runtime users and permissions** (`GET`/`PUT`/`DELETE /users/<name>`,
  `GET`/`PUT`/`DELETE /permissions/<vhost>/<user>`), admin-only and never
  public. Passwords become SCRAM verifiers on arrival and are never stored;
  deleting a user closes its connections (re-checked whenever any user is
  removed, and once after the handshake); configuration users stay
  read-only, and runtime grants apply to runtime users only. `Broker::with_runtime_users` enables them when embedding; the
  daemon uses it whenever `[[users]]` are configured.
- Runtime definitions (users, permissions, per-queue policies) persist in
  the store standalone and replicate through a new metadata command when
  clustered, gated on every node supporting it. Metadata snapshots keep the
  0.11.0 encoding until one is written, and a declaration or delete without
  a policy writes nothing (so it works mid-rolling-upgrade). Standalone,
  queues are declared only once the persisted definitions are loaded.
- `strict_queue_grants` (config file and `BrokerConfig`): see the upgrade
  note above.

## [ramqp-broker 0.11.0] - 2026-11-11

Broker-only release: quorum-queue deletion. `ramqp` (0.8.3) and
`ramqp-core` (0.2.7) are unchanged.

### Added
- **Quorum-queue deletion** (`DELETE /queues/<vhost>/<name>?kind=quorum`),
  standalone and clustered. Each quorum queue name now has an
  *incarnation* in the metadata group, bumped by a delete; the queue's
  Raft group id — its fabric address and on-disk storage — is the name for
  incarnation 0 (so every existing queue is unchanged) and `<name>//<n>`
  after a delete. A re-declared queue therefore never shares a log, a
  snapshot, spill files, or Raft traffic with the deleted one.
  - Clustered: the delete commits through the metadata group; every node
    then stops its member of the old group, detaches the consumers and
    producers attached through it (`amqp:resource-deleted`), and purges
    the group's Raft log, snapshot, and spill/snapshot files. A node that
    was down does the same when it catches up; a straggling Raft RPC for
    a deleted group never resurrects it.
  - Standalone: the next incarnation is recorded durably *before* the old
    group is purged, so a crash mid-delete can never revive the queue; a
    startup pass finishes any interrupted purge.
  - The deleted queue's bindings are removed.
  - Gated like exchanges: refused (`503`) until every cluster node supports
    it. Metadata snapshots keep the 0.10.0 encoding until a queue is
    deleted. New fabric request `StartGroupAt` (sent only for re-declared
    queues); existing request tags are unchanged.

## [ramqp-broker 0.10.0] - 2026-11-11

`ramqp-broker` **0.10.0** + `ramqp-core` **0.2.7** (issue #37: replace
RabbitMQ 4.x on FIPS-mode Kubernetes). `ramqp` stays at 0.8.3 — no client
code changed; it picks up `ramqp-core` 0.2.7 through its `^0.2` range (the
session-window fix below). Breaking daemon/feature changes are listed under
**Changed**.

### Added
- **Server TLS** (issue #37 §4; features `tls` — rustls/ring — or `fips`): an
  `amqps` listener (`BrokerConfig::tls_listen` + `TlsServerConfig`), the
  management endpoint over TLS (`management_tls`), optional client-certificate
  verification (mTLS), and certificate **hot reload** from disk (a failed
  reload keeps the old certificate). Optional **mutual TLS on the cluster
  fabric** (`ClusterMemberConfig::tls`). `[tls]` config section and
  `--tls-*` flags.
- **FIPS build** (`fips`): rustls on AWS-LC's FIPS 140-3 provider and SCRAM
  hashing on the same module via the new `ramqp-core` feature **`scram-fips`**
  (SHA/HMAC/PBKDF2 and nonce randomness on AWS-LC; no RustCrypto, no ring).
  `ramqp_broker::fips_enabled()`; the daemon refuses to start a `fips` build
  whose module is inactive. A FIPS CI job runs both crates' suites. RFC 7677
  SCRAM-SHA-256 known-answer test added (runs on both backends).
- **Admin API** on the management listener (issue #37 §3): `PUT`/`DELETE`
  for queues, exchanges, and bindings (idempotent: `201` created, `204`
  already so, `409` different arguments), `GET /queues/<vhost>/<name>` for
  one queue's ready/unacked/consumers (KEDA `metrics-api`), and
  `GET /exchanges[/<vhost>/<name>]`. Writes need a bearer token
  (`BrokerConfig::management_token`, `management_token_file`,
  `--management-token-file`) or Basic credentials of an admin user
  (`Authenticator::management_login`); `management_auth_reads` protects
  reads too. Bounded request bodies, still no HTTP dependency.
- **Queue deletion** for transient and durable queues: consumers are
  detached with `amqp:resource-deleted`, producers on their next publish,
  and a durable queue's rows (and name) are purged. Quorum-queue deletion
  answers `501` for now.
- `SecretString` (redacted `Debug`) for secrets in `BrokerConfig`.
- **Exchange routing** (issue #37 §1) with RabbitMQ 4.x AMQP 1.0 addressing:
  producers publish to `/exchanges/<name>/<routing-key>` or `/exchanges/<name>`
  (routing key from `properties.subject`). Kinds: fanout, direct, topic
  (`*`/`#`); `amq.direct`/`amq.fanout`/`amq.topic` built in per vhost.
  Bindings route to transient, quorum, or durable queues; a queue matched by
  several bindings gets one copy. Unroutable messages are accepted and
  dropped, or routed to an optional `alternate` queue. Unsettled publishes
  are confirmed after every destination confirms (rejected if any refuses).
  Transactional publishes stage one enqueue per destination. Definitions
  persist in redb (standalone) or the metadata Raft group (clustered, synced
  to every node's routing view), and changes apply to attached producers.
  `Broker::declare_exchange` / `delete_exchange` / `bind_queue` /
  `unbind_queue`; `[[exchanges]]` and `[[bindings]]` config-file sections.
- **`ramqp-brokerd` config file** (`--config` / `RAMQP_CONFIG`, TOML; issue
  #37 §2): listeners, data dir, management listener, limits, cluster
  membership, **users** (RFC 5803 SCRAM verifiers from a file or inline, or
  a password file derived into a verifier at load — never plaintext at
  rest), **permissions** (user × vhost × address glob × send/receive,
  deny-by-default), **policies** per vhost + name prefix (every
  `QueuePolicy` field), and **pre-declared queues** (idempotent across
  restarts). Flags and env vars override the file.
- `StaticUsers` authenticator (the config-file backend): SCRAM-SHA-1/256/512
  per stored verifier, PLAIN checked against the same verifier, opt-in
  ANONYMOUS, admin flag, `Permission` grants. `auth::parse_scram_verifier` /
  `format_scram_verifier` / `derive_scram_verifier` helpers.
- `ramqp-brokerd hash-password` prints a verifier line from a password on
  stdin.
- `ramqp-brokerd --management-listen` flag (previously env-only) and
  `--allow-anonymous`; the daemon now also shuts down gracefully on
  `SIGTERM`.
- `Broker::declare_queue` and `BoundBroker::broker`.

### Client interoperability (before release)
- **Feature interop matrix** in the release gate: Qpid JMS, Qpid Proton,
  rhea, Azure go-amqp and RabbitMQ's own AMQP 1.0 Go client against a broker
  with logins, exchanges and TLS; fe2o3-amqp covers the same in-process.
- SCRAM mechanisms are offered only when every user has a verifier for them
  (strongest-first clients such as Qpid JMS could otherwise lock a user out);
  password users get SCRAM-SHA-256 and SCRAM-SHA-512 verifiers.
- TLS: the spec's negotiated `AMQP 2.1.0.0` header is accepted on the amqps
  listener and as an upgrade on the plain listener (fe2o3-amqp's default).
- RabbitMQ clients: `vhost:/` maps to the default vhost; `/management` links
  are accepted and every request gets a correlated `501` reply (declare via
  the config file or admin API) instead of a timeout.
- `ramqp-core`: a link we detach or refuse keeps its handle until the peer's
  answering detach (AMQP 1.0 §2.6), instead of reusing it at once.

### Fixed (review of the issue #37 work, before release)
- Exchange publishes whose destination queue cannot be resolved are now
  **rejected** (nothing published, nothing cached) instead of accepted while
  silently skipping that queue; a deleted exchange **detaches** its producers
  (`amqp:resource-deleted`) instead of accepting and dropping.
- Deleting a queue also removes the bindings to it, and answers everything
  queued behind the delete (publishes refused, racing subscribes detached)
  so no producer waits forever or leaks credit.
- `GET /queues/<vhost>/<name>` follows a clustered queue to its leader and
  returns `503` (never zeros) when stats are unknowable; node-local
  `/metrics` and `/queues` omit queues another node leads.
- Fabric mutual TLS has its own `[cluster.tls]` section and CA (refused if
  it equals the amqps client CA), checks that a peer certificate names a
  seed host, and management TLS never demands client certificates.
- Client CA and cluster CA bundles reload on change, like certificates.
- Startup topology from the config file is declared before the listener
  accepts; configuration conflicts stop the daemon instead of retrying
  forever.
- Exchange metadata commands are proposed only once every cluster node
  reports support (new fabric capability probe); metadata snapshots keep
  the 0.9.x encoding until exchanges are used.
- PLAIN and management Basic password checks (PBKDF2) run on the blocking
  pool, bounded to one per CPU; verifier iterations are capped at 1,000,000;
  the unknown-user decoy matches real users' parameters; failed management
  logins are slowed.
- Management requests: 3 s head deadline, TLS handshake bound, admin writes
  run to completion even if the request times out, and the connection is
  drained after the response so early `401`/`413` replies are not reset.
- Exchange definitions persist one row per exchange; an unreadable row is
  moved aside (`corrupt:`) instead of blocking every exchange.
- Fan-out confirms are awaited in the connection (no task per message);
  routing keys over 255 bytes are unroutable; multi-destination
  transactional staging is all-or-nothing; `$`-prefixed queue names are
  reserved.
- `ramqp-core`: a transfer for an already-detached link still consumes the
  session window (no next-incoming-id drift).
- TLS-only mode: an empty plain listen address (`listen = ""`,
  `--listen none`) binds only the amqps listener.
- docs.rs builds without the `fips` feature (it needs CMake and Go).

### Changed
- `ramqp-broker`'s SCRAM backend is now a feature: **`rustcrypto`** (on by
  default) or `fips`. Builds using `--no-default-features` must add
  `rustcrypto` (or `fips`); a build with neither fails with a clear error.
  Publishing needs `ramqp-core` released first (the `scram-fips` feature).
- The metadata group's state gains exchange definitions; snapshots written
  by 0.9.x still restore. **Upgrade every cluster node before declaring
  exchanges** — an older node cannot apply the new metadata command.
- **Breaking (daemon):** `ramqp-brokerd` refuses to start on a non-loopback
  listener with no users configured unless `--allow-anonymous`
  (`RAMQP_ALLOW_ANONYMOUS=1`, `allow_anonymous = true`) is given. It used to
  log a warning and run open.

## [ramqp-broker 0.9.5] - 2026-10-05

Broker-only patch release; `ramqp` (0.8.3) and `ramqp-core` (0.2.6) are
unchanged (their dependency ranges are already at the latest stable majors,
so republishing them would ship identical packages).

### Changed
- **Dependency refresh.** Regenerated `Cargo.lock` with the latest compatible
  releases (tokio 1.53.2, uuid 1.27.0, mio 1.2.4, libc 0.2.190, cc 1.6.0,
  lazy_static 1.5.1, and other patch updates). The lockfile ships inside the
  `ramqp-broker` package, so `cargo install ramqp-broker --locked` now builds
  the daemon against these versions. No manifest, code, or API changes.
- Verified live on the refreshed lockfile: full workspace suite
  (271 tests), RabbitMQ 4.x + ActiveMQ Artemis client interop (6/6 each),
  TLS + WebSocket round-trips, and the Qpid JMS, Qpid Proton, and
  fe2o3-amqp third-party interop legs against the broker.
- Dev-only: the unpublished `bench-compare` harness picks up
  `fe2o3-amqp` 0.18.2.

## [ramqp-broker 0.9.4] - 2026-09-26

Broker-only patch release; `ramqp` (0.8.3) and `ramqp-core` (0.2.6) are
unchanged (their dependency ranges are already at the latest stable majors,
so republishing them would ship identical packages).

### Changed
- **Dependency refresh.** Regenerated `Cargo.lock` with the latest compatible
  releases (redb 4.3.0, uuid 1.26.1, thiserror 2.0.21, rust_decimal 1.43.0,
  smallvec 1.16.2, clap 4.6.7, zerocopy 0.8.59, and other patch updates). The
  lockfile ships inside the `ramqp-broker` package, so
  `cargo install ramqp-broker --locked` now builds the daemon against these
  versions. No manifest, code, or API changes.
- Verified live on the refreshed lockfile: full workspace suite
  (274 tests), RabbitMQ 4.x + ActiveMQ Artemis client interop (7/7 each),
  TLS + WebSocket round-trips, and the Qpid JMS, Qpid Proton, and
  fe2o3-amqp third-party interop legs against the broker.
- Dev-only: the unpublished `bench-compare` harness moved to
  `fe2o3-amqp` 0.18 (its interop leg passes against the broker unchanged).

## [ramqp-broker 0.9.3] - 2026-08-26

Broker-only patch release; `ramqp` (0.8.3) and `ramqp-core` (0.2.6) are
unchanged (their dependency ranges are already at the latest stable majors,
so republishing them would ship identical packages).

### Changed
- **Dependency refresh.** Regenerated `Cargo.lock` with the latest compatible
  releases (redb 4.2.0, thiserror 2.0.20, uuid 1.25.0, ordered-float 5.5.0,
  futures 0.3.34, clap 4.6.6, zerocopy 0.8.56, and other patch updates). The
  lockfile ships inside the `ramqp-broker` package, so
  `cargo install ramqp-broker --locked` now builds the daemon against these
  versions. No manifest, code, or API changes.
- Verified live on the refreshed lockfile: full workspace suite
  (274 tests), RabbitMQ 4.3.1 + ActiveMQ Artemis client interop (6/6 each),
  TLS + WebSocket round-trips, and the Qpid JMS, Qpid Proton, and
  fe2o3-amqp third-party interop legs against the broker.
- Dev-only: the unpublished `bench-compare` harness moved to
  `fe2o3-amqp` 0.17 (its interop leg passes against the broker unchanged).

## [0.8.3] - 2026-07-31

Client-side dependency-range refresh: `ramqp` 0.8.3 + `ramqp-core` 0.2.6.
No code or API changes; the public API remains compile-locked by
`tests/public_api.rs`. `ramqp-broker` (0.9.2) is unchanged apart from
syncing its `ramqp-core` pin.

### Changed
- **`base64` 0.22 → 0.23** in both `ramqp` (scram feature) and `ramqp-core`
  (scram feature).
- **`tokio-tungstenite` 0.29 → 0.30** in `ramqp` (ws feature). This also
  drops the duplicate `sha1 0.10` that tungstenite 0.29 pulled alongside
  the SCRAM stack's `sha1 0.11`.
- Verified live against RabbitMQ 4.3.1: 6/6 broker interop tests and the
  WebSocket bridge round-trip on the new tungstenite.

## [ramqp-broker 0.9.2] - 2026-07-31

Broker-only patch release; `ramqp` (0.8.2) and `ramqp-core` (0.2.5) are
unchanged.

### Changed
- **Dependency refresh.** Regenerated `Cargo.lock` with the latest compatible
  releases (clap 4.6.5, clap_builder 4.6.5, displaydoc 0.2.7, hybrid-array
  0.4.14, tokio-macros 2.7.2). The lockfile ships inside the `ramqp-broker`
  package, so `cargo install ramqp-broker --locked` now builds the daemon
  against these versions. No manifest, code, or API changes.

## [ramqp-broker 0.9.1] - 2026-07-28

Broker-only patch release; `ramqp` (0.8.2) and `ramqp-core` (0.2.5) are
unchanged.

### Changed
- **Dependency refresh.** Raised the broker's minimums to `openraft` 0.9.25,
  `serde` 1.0.229, and `serde_json` 1.0.151, and regenerated `Cargo.lock`
  (tokio 1.53.1, futures 0.3.33, thiserror 2.0.19, and other patch updates).
  The lockfile ships inside the `ramqp-broker` package, so
  `cargo install ramqp-broker --locked` now builds the daemon against these
  versions. No code or API changes.

## [0.8.2] - 2026-07-17

### Added
- **`ramqp-broker` publishes to crates.io, first release 0.9.0.** The broker
  (transient + Raft-replicated quorum + redb-durable queues, clustering with
  leader routing, policies, transactions, management endpoint) ships as a
  library crate and the `ramqp-brokerd` daemon (`cargo install ramqp-broker`).
  Its config types (`BrokerConfig`, `QueuePolicy`, `OverflowBehavior`,
  `ClusterMemberConfig`) are now `#[non_exhaustive]` — construct via
  `Default`/`new` and set fields — so future knobs arrive without build
  breaks. Pre-1.0: the Rust API may still change additively across 0.x.

### Fixed
- **`ramqp-core` (0.2.5): a session now keys links by (name, role), not name
  alone.** AMQP 1.0 §2.6.1 identifies a link by container-id + name + *role*, so
  a peer may open a sender and a receiver that share a link name on one session.
  The engine previously keyed by name only, so the second same-named attach was
  misrouted and dropped — breaking Apache Qpid Proton, whose default link names
  are derived from the address (identical for both directions). Found by the new
  broker↔proton interop leg; regression-tested in `ramqp-core`. The `ramqp`
  client is unaffected in practice (it generates unique link names), but ships
  the corrected engine.

## [0.8.1] - 2026-07-13

### Security
- Replaced the unmaintained `rustls-pemfile` crate (RUSTSEC-2025-0134) with the
  PEM parsing built into `rustls-pki-types` (already present via `rustls`, and
  the crate that owns the `CertificateDer`/`PrivateKeyDer` types we return). No
  public API or behavior change; the `rustls` feature no longer pulls
  `rustls-pemfile`. (#21)

## [0.8.0] - 2026-07-13

**No `Cargo.toml` or code changes needed to upgrade**: `ramqp = "0.8"` is a
drop-in replacement for 0.7 — every public path, feature name, and type is
unchanged (compile-time-locked by `tests/public_api.rs`). `ramqp-core` arrives
as an ordinary transitive dependency. See `RELEASING.md` for the maintainer
side (publish order: `ramqp-core` first).

### Changed
- **Workspace restructure: the role-agnostic engine moved into `ramqp-core`.**
  The codec, wire types, ids, config, errors, observability, framing/header
  transport layer, session/link state machines, open-negotiation/mux/heartbeat,
  transaction wire types, and the SCRAM math now live in the new `ramqp-core`
  crate (0.2.1), shared with the new `ramqp-broker`. `ramqp` re-exports
  everything, so **all existing `ramqp::...` paths keep working**.
- The `scram` and `transaction` features now delegate to the corresponding
  `ramqp-core` features; the SCRAM crypto dependencies moved to `ramqp-core`.
- `proto::LinkEvent` variants and `proto::IncomingDelivery` now carry the
  link's local `handle` (attribution for multi-link consumers of the internal
  event vocabulary, e.g. a broker). Only affects code that pattern-matches
  these low-level internals exhaustively; the `Consumer`/`Producer` API is
  untouched.
- The `produce_consume` example accepts `RAMQP_URL` / `RAMQP_ADDRESS`
  overrides (the URL was hardcoded).

### Fixed
- **Senders stalled by session-window exhaustion now resume on a handleless
  (session-level) `flow`.** Previously only flows carrying a link handle
  re-ran the send path; a peer replenishing just its incoming-window could
  leave queued messages sitting in the outbox until an unrelated event
  flushed them. Found by driving 50k-message bursts through `ramqp-broker`;
  regression-tested at both the session and end-to-end level.

### Added (workspace)
- **`ramqp-core` 0.2.1** — the engine as its own crate, including net-new
  server polarity: `Session::accept_peer_begin`/`accept_peer_attach`,
  read-first `header::accept`, and a SASL server side (PLAIN parsing + an
  RFC 5802 `ScramServer` with verifier-based credential storage, validated
  byte-for-byte against the RFC vectors and against `ramqp`'s own client).
- **`ramqp-broker` 0.2.0 (unpublished)** — the broker: transient + quorum
  (Raft-replicated) queues, and **clustering with leader routing**: a
  multiplexed inter-node fabric (shared per-peer TCP for all Raft groups +
  the forwarded data plane), catalog-driven quorum declaration with
  rendezvous placement, leader-following proxies so any node serves any
  queue, and zero accepted-message loss across a mid-stream leader kill
  (tested e2e with the unmodified client). Daemon grows
  `--node-id/--cluster-listen/--seed`. See the README and `broker.md`.

## [0.7.1] - 2026-06-24

### Changed (performance)
- **Zero-copy receive for single-frame deliveries.** A self-contained transfer
  (the common case) is now turned into a delivery directly from the frame's
  `Bytes` slice, eliminating the per-message body memcpy through the multi-frame
  assembly buffer. Multi-frame deliveries are unchanged.
- **Gathered (vectored) writes for large transfer bodies.** On vectored-capable
  streams (plain TCP) a transfer body ≥ 4 KiB is held out of the write buffer and
  written zero-copy via `writev` interleaved with the frame headers, avoiding the
  body copy on send. TLS and WebSocket streams (non-vectored) are byte-identical
  to before — small bodies are always inlined.

## [0.7.0] - 2026-06-24

### Security
- **Bound array decoding against a malformed-frame DoS.** A `Value` array whose
  elements share a zero-width constructor (e.g. `null`, `boolean-true`) consumed
  no body bytes per element, so a few-byte frame could declare a count up to
  `u32::MAX` and drive unbounded allocation / OOM in the connection driver. The
  element count is now bounded by the available body (and a small ceiling for the
  degenerate zero-width case).
- Maps with an odd element count are now rejected instead of silently dropping a
  dangling key.
- Documented that `danger_accept_invalid_certs` also disables hostname
  verification on both TLS backends.

### Added
- `Consumer::accept_through(&delivery)` — accept every delivery from the oldest
  unsettled one through `delivery` in a single ranged `first..last` disposition,
  for cheap batched acknowledgement.

### Changed (performance — closes the issue #3 receive-throughput gap)
- **Fire-and-forget settlement.** `accept`/`reject`/`release`/`modify`/`settle`
  no longer await a per-message driver round-trip (the reply only ever confirmed
  the frame was queued, never a broker ack), so a `recv → settle` loop pipelines
  instead of stalling on an actor hop per message.
- **Driver write-batching.** The connection driver drains queued commands and
  writes them under a single flush, collapsing a burst of settlements/sends into
  one socket write instead of one per command.
- **Transport read buffer** reserves a read chunk before each socket read,
  avoiding repeated small reallocations under sustained receive.
- Delivery tag is moved into the transfer instead of cloned; links are indexed
  by name for O(1) attach binding; compound/described array encoding reuses one
  scratch buffer; send delivery-state is moved rather than cloned.

## [0.5.4] - 2026-06-03

### Changed
- Repository hygiene: community health files (`CONTRIBUTING`, `SECURITY`,
  `CODE_OF_CONDUCT`, `SUPPORT`, this changelog, issue/PR templates), GitHub
  Actions CI (check / test / fmt / clippy `-D warnings` / docs) and a
  tag-driven crates.io release workflow.
- The tree is now `cargo clippy -D warnings` and `cargo fmt` clean.

No library or public-API changes from 0.5.3.

## [0.5.3] - 2026-06-03

First release published to [crates.io](https://crates.io/crates/ramqp).

### Added
- **Clean-room AMQP 1.0 type system + wire codec** — the entire OASIS AMQP 1.0
  encoding layer implemented from scratch, with no external AMQP dependencies.
  Single-pass, zero-copy framing (`bytes::Bytes`); golden byte-vector tests.
- **Async runtime** on Tokio — a lock-free actor driver per connection; cheap,
  cloneable `Connection` / `Session` / `Producer` / `Consumer` handles.
- **Transports** — TCP, TLS (`amqps`, `rustls` default or `native-tls`), and
  AMQP-over-WebSocket (`ws` / `wss`).
- **TLS configuration** — custom root CAs, mutual TLS (client certificate), SNI
  override, and a test-only verification-bypass, via `TlsConfig` and the
  `ConnectionBuilder` helpers.
- **SASL** — `ANONYMOUS` / `PLAIN` / `EXTERNAL` always available;
  `SCRAM-SHA-1/256/512` under the `scram` feature.
- **Messaging** — credit/window-gated send with multi-frame splitting, delivery
  reassembly, first- and second-stage settlement, and all terminal outcomes
  (accept / reject / release / modify).
- **Transparent mid-stream reconnect** (opt in via
  `ConnectionBuilder::reconnecting(true)`) — handles survive a connection drop:
  sessions and links are re-established with backoff and in-flight sends are
  replayed.
- **Resilience** — jittered reconnect backoff, resilient connect, a health-aware
  connection pool, and a bounded fire-and-forget outbox (`LinkConfig.max_outbox`).
- **Observability** — a `Metrics` trait and a connection-event stream, usable
  without `tracing`.
- **Transactions** — a clean-room transaction coordinator under the
  `transaction` feature.

### Security
- `#![forbid(unsafe_code)]` throughout.
- Decoder allocation hints are clamped to the remaining input; reassembled
  message size is bounded; internal channels and the send outbox are bounded.

### Verified
- Live interop against RabbitMQ 4.x and ActiveMQ Artemis (produce/consume,
  outcomes, 100-message bulk), live `amqps` (custom-CA TLS) and
  AMQP-over-WebSocket, and a 45-second soak (~170k messages, flat memory).
- `cargo audit` clean.
