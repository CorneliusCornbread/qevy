# Stream churn: findings and ECS lifecycle design

Updated Nov 10, 2026. Live, editable version: [Claude Doc](https://claude.ai/artifact/3BXXTesEDcgb8P8qA3p9vR)

## Summary

Stream churn hasn't been benchmarked yet, and on the ECS side the fix is a message API, user-managed streams and a typestate, event-driven stream lifecycle, not entity pooling.

- The `perf` branch has no stream-churn results. Every benchmark scenario opens its streams once and keeps them.
- quinn-proto handles churn well. The limits are the peer's concurrent-stream credit and extra latency for many sub-MTU streams.
- In the ECS, one stream costs a spawn, two table moves, about four observers or hooks, a log line and a despawn. Pooling with `Disabled` doesn't remove that cost and fights aeronet.
- One-shot messages skip streams entirely through a connection-level message API.
- Streams that live a few frames are user-managed: attempts and streams are owned values the user can store anywhere, on an entity or not.
- Attempts stay separate types to keep type invariance. `poll(self)` consumes an attempt and returns the stream, the attempt again, or the error. Peer streams skip the attempt.
- Failures are propagating entity events, after which the library cleans up, with an opt-out marker for user-owned entities. Streams without an entity report on their connection's entity.

## Perf branch benchmarks

The `perf` branch has no stream-churn results: "churn" appears nowhere, and no benchmark opens and closes streams repeatedly.

- `docs/perf-baseline.md` and `docs/phase-g-multicore.md` cover the `active`, `idle`, `broadcast`, `datagram`, `download` and `upload` scenarios of `examples/quic_concurrency_stress.rs`. Each client opens its stream during ramp-up and keeps it for the whole run.
- The closest coverage is the correctness test `stream_opens_wait_for_the_peers_limit` in `src/driver/tests.rs`. It requests 150 uni streams against quinn's default limit of 100. The first 100 open, and the other 50 open in order once the first 100 are finished and read by the peer.
- The `CHANGELOG.md` notes that matter for churn: an opened stream is usable from the next frame, dropping `QuicSendStream` finishes the stream, and dropping `QuicReceiveStream` asks the peer to stop sending.

The branch is a vibe-coded proof of concept that will be reimplemented by hand, so its structure is a reference, not a commitment.

## How quinn-proto handles stream churn

quinn treats streams as cheap and disposable, and even suggests a new stream per message for datagram-style apps ([quinn docs](https://docs.rs/iroh-quinn/0.16.1/src/iroh_quinn/lib.rs.html)).

- **Concurrency credit is the main cap.** A peer can only open streams up to the limit the other side grants, and that limit is raised as old streams finish and are read. Churn rate is bounded by the limit, how fast the receiver drains streams, and round-trip time. Raise the limit in the transport config if more streams need to be in flight.
- **Many sub-MTU streams add latency.** quinn tends to split small streams across two packets, which raises their worst-case latency ([issue #2135](https://github.lhy31512.workers.dev/quinn-rs/quinn/issues/2135), [PR #2002](https://github.com/quinn-rs/quinn/pull/2002)).
- **It works at scale in production.** Solana ingests transactions over quinn using many short uni streams.
- **Pin quinn-proto 0.11.15 or later.** Earlier versions are open to remote memory exhaustion through out-of-order stream reassembly ([CVE-2026-25800](https://cvefeed.io/vuln/detail/CVE-2026-25800)).

## ECS cost of one stream today

On the `perf` branch (Bevy 0.19.1, aeronet_io 0.21), an accepted peer stream in aeronet stream mode goes through four steps:

1. **Spawn.** The acceptor spawns a child of the connection with a `QuicPeerStreamAttempt`. An observer inserts `SessionEndpoint`.
2. **Resolve.** `handle_attempts` removes the attempt and inserts the stream components plus `QuicSession`: one table move. The router's `on_insert` hook binds the stream, and an `info!` line is logged.
3. **Session setup.** The `On<Add, QuicSession>` observer inserts `Session` and `FrameDecoder`: a second table move. aeronet's `On<Add, Session>` observer runs too.
4. **Close.** `fire_stream_disconnect_events` triggers `Disconnected`, aeronet despawns the entity, the router unbinds it, and the parent's `Children` list is updated.

Total per stream: one spawn, two table moves, about four observer or hook runs, a log line and a despawn. Latency adds to it: a peer stream's already-resolved attempt can wait a frame as a placeholder, and a locally opened stream is usable only from the frame after the request.

## Why `Disabled` pooling doesn't fit

Pooling stream entities with `Disabled` saves only the spawn and despawn, and it adds bugs, so the library shouldn't do it.

- **The stream component can't be reused.** A `QuicSendStream` is tied to one quinn stream, and quinn never reuses stream IDs, so acquiring still replaces the stream components.
- **Toggling costs about as much as it saves.** Inserting and removing `Disabled` is two table moves per cycle. A sparse-set disabling marker would slow every query in the app.
- **A pooled entity holding a stream does harm.** It keeps one of the peer's ~100 concurrent slots, so new opens queue. An unread `QuicReceiveStream` stalls the peer. Release must remove the stream components anyway.
- **State goes stale.** Re-inserting `QuicSession` fires `Insert` but not `Add`, so `open_stream_session` doesn't reset `Session`, leaving old buffers and stats.
- **It fights aeronet,** which despawns stream sessions itself in `on_disconnected`.

Pooling can still make sense in an app, for heavy gameplay entities tied to a stream, as long as the network components are removed on release. Streams that live only a few frames are covered by user-managed streams instead (see below).

## Message API for stream-per-message traffic

Short-lived streams should never become entities: send and receive them as whole messages on the connection entity, the way datagrams already work.

- **Send:** `send_message(bytes)` is one driver command that opens a uni stream, writes it and finishes it on the network thread. It returns `Full` when the send budget is used up.
- **Receive:** the driver reads each incoming uni stream to its end and delivers it whole. `recv_messages(&mut Vec)` mirrors `recv_datagrams`.
- **Where it lives:** a separate component on the connection entity, for example `QuicMessages`, not `QuicConnection` itself. Message systems then don't need `&mut QuicConnection` and don't block connection or stream systems.
- **Effects:** no entities, observers or extra frame of latency. Stream credit returns as soon as the driver has read a stream, so the concurrency limit no longer depends on the frame rate.
- **Failures** are per connection: `Full` on send, and connection loss through the connection's own event.
- **aeronet:** a reliable channel inside the connection's session, not a new session per message.

## Attempts: typestate API

Attempts stay separate types from the connected connection and the open stream, so the compiler rules out opening a stream on a connecting connection or sending on an unopened stream. Keep attempts where a pending state can actually happen, and drop them for peer streams.

| Entity | Can hang? | Can fail before it exists? | Attempt step? |
| --- | --- | --- | --- |
| Connection | Yes, handshake | Yes | Keep. `On<Add, QuicConnection>` serves "when established, open a stream" |
| Locally opened stream | Yes, waiting for the peer's stream credit | Yes, connection lost first | Keep |
| Peer-opened stream | No | No | Drop. Spawn in final form; `On<Add, QuicReceiveStream>` serves "on new stream" |

Resolving an attempt consumes it: `poll(self)` returns the result, the pending attempt, or the error. A cheap `&self` status check comes first, so nothing moves until the attempt has finished.

```rust
#[must_use = "dropping a pending attempt cancels it"]
pub enum AttemptPoll<A: Attempt> {
    Ready(A::Output),
    Pending(A),
    Failed(A::Error),
}
 
pub trait Attempt: Sized {
    type Output;
    type Error;
    /// Cheap check that changes nothing: Pending { since } | Ready | Failed.
    fn status(&self) -> AttemptStatus;
    /// Consumes the attempt.
    fn poll(self) -> AttemptPoll<Self>;
}
```

- **Three variants, not `Result`:** a pending attempt inside `Err` is dropped silently by `.ok()` or `?`, and dropping it cancels the open. `#[must_use]` makes discarding the enum a warning.
- **One trait** covers connections and every kind of stream, so one generic `handle_attempts` system resolves them all.
- **Check, then consume:** `status(&self)` runs every frame, and `poll(self)` only runs once the attempt has finished. Driver state changes only in `IoSystems::Poll`, so it can't change between the two.
- **ECS path:** the component privately wraps `Option<SendStreamAttempt>`. The library takes the inner attempt (no archetype change), polls it, removes the `SparseSet` attempt (no table move) and inserts the stream, for one table move. Entity users query by type: `With<QuicSendStreamAttempt>` for pending, `&QuicSendStream` for open. A `take()` on the component hands the owned attempt to anyone who wants to manage it.
- **Hung opens:** `since` gives the age. A hung local open means the peer's concurrency limit was hit. Dropping or despawning the attempt cancels the open, and an optional timeout turns a hang into `Failed`.
- **`QuicActionError::Consumed` goes away,** because ownership makes polling twice impossible to write.
- **"When established, open a stream"** stays an `On<Add, QuicConnection>` observer.
- **Rejected alternative:** one handle type with the attempt as a runtime state (`Opening`, `Connecting`). It would let streams open on a connecting connection, but it gives up the type guarantees that keep querying and logic simple.
- **Success-path fixes:** make `Session` and `FrameDecoder` required components of `QuicSession` so success is one move, resolve right after the driver poll so a stream is usable the frame it opens, and lower the per-stream `info!` lines to `debug!` or `trace!`.

## User-managed streams

Streams that live only a few frames don't need entities: attempts and streams are owned values that the user can store anywhere, and they can still be inserted as components.

```rust
for attempt in pending.drain(..) {
    match attempt.poll() {
        AttemptPoll::Ready(stream) => live.push(stream),
        AttemptPoll::Pending(a) => still_pending.push(a),
        AttemptPoll::Failed(err) => handle(err),
    }
}
```

- **Shared state:** each attempt and stream reads an `Arc` slot that the router fills during `IoSystems::Poll`, instead of the router pushing into a bound entity. The `on_insert` bind/unbind hooks and the `pending` queue go away.
- **Storage is the user's choice:** a `Vec` on their own component, a `HashMap`, a `Local`, or an entity. Access follows the owner, so streams stay independently accessible. A central resource keyed by handle was rejected, because every access would contend on it.
- **Lifetime is `Drop`:** dropping a stream finishes or stops it wherever it lives. A stream that lasts a few frames costs one `Arc` plus the driver commands, with no spawn or archetype move.
- **Peer streams:** `accept_stream()` returns the stream directly. The acceptor plugin becomes optional, and a per-connection `AcceptStreams::Spawn | Manual` component stops the plugin and user code racing for the same streams.
- **Outliving the connection:** the `Arc` keeps a stream valid after its connection entity is gone, and it reports the connection as lost.
- **Caveats:** a stream kept but never dropped holds one of the peer's concurrent stream slots, like a forgotten entity. `Changed<>` only works on entities.

| Traffic | Use |
| --- | --- |
| One-shot messages | Message API: no stream object at all |
| Streams that live a few frames and send more than once | User-managed attempts and streams |
| Long-lived streams you want to query | Entities |

## Errors as events

Failures are reported as entity events, and the library always cleans up afterwards, whether or not anyone listens.

Proposed stream lifecycle (drawn as a diagram in the live doc):

- Local open → attempt (awaits peer credit) → live stream → finished → kept until read, then despawned.
- Peer stream accepted → spawned in final form as a live stream.
- Attempt dropped or despawned → cancelled, no event.
- Attempt failed or timed out, or live stream reset or stopped → error event (propagates up `ChildOf`) → cleanup after listeners run: despawn by default, or strip components with `QuicKeepOnError`.

A stream ends one of three ways: cancelled with no event, finished and then read, or an error event followed by cleanup.

- **Mechanism:** an `EntityEvent` handled by observers, triggered before the despawn in the same command order, so listeners can still read the entity. A buffered `Message` can be added later for pull-based metrics, but it must carry its data by value.
- **Propagation:** `#[entity_event(propagate)]` walks up `ChildOf`. One observer on a connection catches its streams' errors, a global observer catches everything, and a stream observer can stop propagation.
- **One event per cause:** a lost connection fires one event on the connection, and its streams despawn with it silently (`linked_spawn`). Stream events are only for reset, stopped, failed opens and timeouts.
- **Errors only:** a normally finished stream stays until its data is read (`finished_receive_stream_is_kept_until_its_data_is_read`). A peer reset discards unread data under QUIC anyway, so immediate cleanup loses nothing.
- **Cleanup scope:** despawn by default. An opt-out marker such as `QuicKeepOnError` strips only the library's components, so a user entity like a `Player` survives and can retry or reconnect.
- **Payload:** the entity, `ConnectionId`/`StreamId`, the phase (attempt or live), a reason enum (open failed, reset with code, stopped, connection lost with the quinn error, timed out) and the age from the request time.
- **Listeners** use `try_*` commands on the event's entity, since it's despawned right after the trigger.
- **aeronet:** the aeronet plugin maps the event to `Disconnected` and lets aeronet despawn, so there is one cleanup path.
- **Fixes a current bug:** today a failed attempt without the `stream-errors` feature is left as an orphan entity. In aeronet mode it keeps `SessionEndpoint` and looks like it's connecting forever.

**Streams without an entity:** the `Failed` variant hands the error straight to the caller. The library also fires the error event on the connection's entity, carrying the `StreamId`, so one connection-level observer sees every failure however the stream is stored. A stream that later closes with an error reports it through its own state and the same connection event. There's nothing to clean up: the owner drops it.

## Next steps

- [ ] Add a `churn` scenario to `quic_concurrency_stress.rs`: open a stream, send one message, finish, repeat. Report opens per second, open-to-usable latency, frame time and CPU.
- [ ] Measure entity streams, user-managed streams and the message API with that scenario.
- [ ] Prototype the `Attempt` trait and `AttemptPoll` enum for connections and locally opened streams.
- [ ] Move stream state into a shared slot the router fills, and drop the bind/unbind hooks.
- [ ] Make `accept_stream()` return streams directly, and add the `AcceptStreams` policy component.
- [ ] Design the message API component and driver command.
- [ ] Write the stream lifecycle and event rules into the hand-written rewrite.
- [ ] Check the quinn-proto version is 0.11.15 or later.

## Sources

- `CorneliusCornbread/bevy-quic-networking`, `perf` branch: `docs/perf-baseline.md`, `docs/phase-g-multicore.md`, `src/driver/tests.rs`, `src/common/stream/`, `src/common/plugin.rs`, `src/server/acceptor.rs`
- `bevy_ecs` 0.19.1 and `aeronet_io` 0.21.0 sources
- Attached notes: object/entity pooling in Bevy (as of 0.18)
- [iroh-quinn crate docs](https://docs.rs/iroh-quinn/0.16.1/src/iroh_quinn/lib.rs.html)
- [quinn issue #2135](https://github.lhy31512.workers.dev/quinn-rs/quinn/issues/2135)
- [quinn PR #2002](https://github.com/quinn-rs/quinn/pull/2002)
- [CVE-2026-25800](https://cvefeed.io/vuln/detail/CVE-2026-25800)
 
