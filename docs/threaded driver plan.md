# Threaded driver: build plan

Updated Dec 14, 2026. Builds on `docs/driver handoff congestion.md` and `docs/stream churn design.md`, using the `perf` branch of `bevy-s2n-quic` (`0acae6d`) as the reference.

## Summary

The qevy driver is a hand-written rewrite of the `perf` branch driver. It keeps that driver's structure and fixes the gaps the two design docs found.

- **Keep from `perf`:** one mio loop per thread, a core that's generic over I/O so a simulated network can drive it, a command channel that's woken once per frame, byte budgets, the `WouldBlock` transmit queue and the timer heap.
- **Change:**
  - Events carry an `Arc` to their target, so the router map, bind hooks and notice channel all go away.
  - Every hop is bounded, including datagrams and stats.
  - Latest-wins datagrams.
  - A message API.
  - Stream priorities.
  - Game-sized flow-control windows.
- **Decided:**
  - Use `quinn-proto` 0.11.19.
  - Add multiple drivers after the Bevy boundary works (M8).
  - Target aeronet_io 0.22 (Bevy 0.20).
  - Put nothing qevy-specific on the wire. qevy speaks plain QUIC, so it can talk to quinn, s2n-quic or any other QUIC library.
  - A per-connection `PeerUniStreams` setting decides whether uni streams the peer opens are read as streams (the default) or as messages. See [Telling messages from streams](#telling-messages-from-streams).
  - The ALPN is set by the app, not hard-coded.

## Where things stand

- **qevy** (`main`) is a skeleton:
  - `common/socket.rs` has `SocketHandle`, which wraps `Arc<{std UdpSocket, UdpSocketState}>`.
  - `driver.rs` has empty `Driver` and `Worker` structs.
  - `QuicDriverPlugin::build` is `todo!()`.
- **`Cargo.toml` uses `quic-proto` 0.12.2.** That's a fork by 0x676e67, not upstream. Replace it with `quinn-proto = { version = "0.11.19", default-features = false, features = ["rustls-ring", "bloom"] }`, which is what `perf` uses. 0.11.19 includes the CVE-2026-25800 fix (0.11.15 and later).
- **The handoff doc says quinn-proto 0.11.14, but `perf` is already on 0.11.19.** The defaults that matter are the same in both: a 1.25 MB stream receive window, a 10 MB send window, a 1 MiB datagram send buffer (`perf` lowers it to 256 KiB) and a 1.25 MB datagram receive buffer.

## Design rules

1. **Every hop is bounded.**
   - Outbound buffers in the driver hold only bytes Bevy reserved first.
   - Every inbound event kind is capped by a byte budget or a QUIC limit, such as stream credit.
2. **The driver runs on its own thread**, sleeps until its next timer or a wake, and is woken at most once per frame from `Last`, which runs after aeronet's `IoSystems::Flush`.
3. **On `WouldBlock`, keep the transmit,** ask for writability, and stop calling `poll_transmit` until the socket is writable again.
4. **Latest-wins data is never queued.** It goes in one slot per channel, sent with `send(_, false)` and refilled on `DatagramsUnblocked`.
5. **State Bevy sees changes only in the Poll system** (`IoSystems::Poll`), so an attempt can't change between `status(&self)` and `poll(self)`. Stats are the exception: they go in a latest-value slot.
6. **All quinn-proto and quinn-udp calls stay inside `driver/`.**
7. **Plain QUIC on the wire.** Local settings decide how qevy reads what arrives. They never add bytes to streams or datagrams, so a peer using another QUIC library sees ordinary QUIC.

## Events carry their targets

On `perf`, the router looks up `(ConnId, StreamId)` in a `HashMap`, entities are bound through `on_insert` and `on_discard` hooks, and drops are reported on a separate `Notice` channel. qevy replaces all of that with shared `Arc` state, which is what the churn doc asks for:

- **Shared state per stream.** Each stream half has an `Arc<StreamShared>`, which holds the budget atomics and a `Mutex<BevyState>`. The driver keeps a clone but never locks the mutex.
- **Events name their target.** For example, `Event::StreamData { target: Arc<RecvShared>, chunks }`. The Poll system runs `target.apply(..)`, with no lookup.
- **Opens.** Bevy creates an `Arc<OpenSlot>` and sends `Command::OpenStream { slot, dir, priority }`. The Poll system fills the slot when `StreamOpened` arrives.
- **Cancellation.** If `Arc::strong_count(&slot) == 1` when the driver gets stream credit, the attempt was dropped, so the driver skips the open and uses no stream ID. If the attempt is dropped just after the open, Poll drops the new stream objects, and their `Drop` resets the stream.
- **Drops.** `Drop` on a stream sends `Finish`, `Stop` or `Reset` straight to the driver. The driver removes a stream's state once both halves have reached a terminal state.
- **Tradeoff:** writes through an `Arc` don't trigger `Changed<>`, as the churn doc already accepts.

This also makes user-managed streams (stored outside entities) work without extra code.

## Telling messages from streams

### What QUIC defines

QUIC defines what a stream does, not what it's for. A "message" isn't a QUIC concept: here it means a uni stream that's opened, written, finished and read to its FIN. That's ordinary QUIC, so any QUIC library can send or receive one.

| Layer | Defines |
| --- | --- |
| QUIC (RFC 9000) | Streams, flow control, FIN and reset, datagrams |
| Application protocol, picked by ALPN (RFC 7301) | What each stream means, for example HTTP/3's stream-type byte or WebTransport's session ID |

### What other libraries do

Neither quinn nor s2n-quic has a message API or any notion of stream kinds. They hand the app a stream, and the app decides how to read it.

- **quinn:** the sender calls `open_uni`, writes and calls `finish`. The receiver calls `accept_uni`, then `read_to_end(size_limit)` to read the whole stream as one message.
- **s2n-quic:** the sender calls `open_send_stream`, writes and calls `finish`. The receiver calls `accept_receive_stream`, then `receive()` until it returns `None`.
- **Protocols built on top**, like HTTP/3 and WebTransport, write a stream-type value at the start of each stream. That's their own wire format, not QUIC's.

### Why qevy has to choose early

In quinn, the app awaits `accept_uni` and then chooses for each stream how to read it. qevy's message API exists to skip that step: the driver thread reads a message to its end and gives the stream credit back without waiting for a Bevy frame. So the driver has to choose before the app has seen the stream.

That's a choice about how qevy reads, not something either side signals on the wire. A wrong choice shows up like this:

- **A message read as a stream** becomes a `QuicReceiveStream`. It holds one of the peer's concurrent stream slots until the app reads it.
- **A stream read as a message** is buffered up to `max_message_size`, then stopped.

### Decision: a per-connection setting

```rust
pub enum PeerUniStreams {
    /// Peer uni streams become QuicReceiveStreams. The default, and what
    /// quinn and s2n-quic do.
    Streams,
    /// The driver reads each peer uni stream to its end and delivers it as
    /// one message. Long-lived one-way streams from the peer must be bidi.
    Messages,
}

// EndpointOptions { peer_uni_streams: PeerUniStreams::Streams, .. }
// ConnectOptions  { peer_uni_streams: Some(PeerUniStreams::Messages), .. }

// receiving driver, on StreamEvent::Opened { dir: Dir::Uni }
match c.peer_uni_streams {
    PeerUniStreams::Streams => emit(Event::StreamAccepted { .. }),
    PeerUniStreams::Messages => c.messages.track(id),
}
```

**Where it's set:** `EndpointOptions` sets the default for an endpoint, and `ConnectOptions` can override it per outgoing connection. Accepted connections use the endpoint's default.

**What it changes:**

| | `Streams` (default) | `Messages` |
| --- | --- | --- |
| Uni streams the peer opens | `QuicReceiveStream`s | Read whole by the driver, delivered through `QuicMessages` |
| `recv_messages` | Always empty | Returns messages |
| Sending messages | Allowed | Allowed |
| Opening uni streams locally | Allowed | Allowed |
| Bidi streams | Unaffected | Unaffected |

- **Sending doesn't depend on the local setting.** `send_message` always opens a uni stream, writes it and finishes it. The peer's own setting, or its own code if it isn't qevy, decides how it's read.
- **In `Streams` mode a peer's message is still readable.** The app gets it as a `QuicReceiveStream` and can read it to its end, at frame rate.

**Talking to other QUIC libraries:**

- A quinn peer reads qevy's messages with `accept_uni` and `read_to_end`. An s2n-quic peer uses `accept_receive_stream` and `receive()`.
- A qevy connection in `Messages` mode reads a quinn peer's `open_uni`, `write_all`, `finish` as one message.
- Nothing about the setting appears on the wire, so the peer doesn't need to know about it.

**Mismatched qevy apps:** if one side opens long-lived uni streams and the other reads them as messages, the long-lived streams are stopped at `max_message_size`. The app's ALPN is where this gets caught: an app that uses messages should name its protocol accordingly (for example `mygame/1`), and both sides must offer it to connect. quinn-proto has no custom transport parameters, so ALPN is the only handshake-time check available.

### Rejected: a stream-type header

The earlier draft (Solution A) wrote one byte at the start of every uni stream: `0x00` for a stream, `0x01` for a message, the way HTTP/3 marks its uni streams (RFC 9114 §6.2).

It's rejected because it breaks interop. A peer that doesn't write the byte has its first data byte read as a stream type, and every stream qevy sends starts with a byte the peer doesn't expect. It only works between qevy apps under their own ALPN.

| | Stream-type header | Per-connection setting |
| --- | --- | --- |
| Works with other QUIC libraries | No | Yes |
| Wire cost | 1 byte per uni stream | None |
| Messages and uni streams from the peer on one connection | Yes | No: one or the other (bidi is unaffected) |
| Mismatched qevy apps | Unknown kind is stopped with an error code | Caught by ALPN, if the app names its protocol |
| Driver complexity | An `Unknown` receive state and a header on send | One branch on `Opened` |

### Later: a classifier hook

If an app needs messages and long-lived uni streams from the peer on the same connection, add a third setting that runs app code on the driver thread:

```rust
pub enum PeerUniStreams {
    Streams,
    Messages,
    /// Looks at the first bytes of each peer uni stream.
    Classify(Arc<dyn Fn(&[u8]) -> Classified + Send + Sync>),
}

pub enum Classified {
    /// Not enough bytes yet. Ask again when more arrive.
    NeedMore,
    /// Strip `consume` bytes, then treat the rest as a stream.
    Stream { consume: usize },
    /// Strip `consume` bytes, then read the rest as a message.
    Message { consume: usize },
    /// Stop the stream with this error code.
    Reject(VarInt),
}
```

- The app matches whatever its protocol already uses, for example HTTP/3-style varint stream types. qevy decides nothing about the wire format.
- qevy could ship the old header byte as one ready-made classifier for qevy-to-qevy apps.
- The driver needs the `Unknown` receive state from the rejected design: a new peer uni stream waits there until the classifier decides.
- It's additive, so it's left out of M0 to M9 unless an app needs it.

## Module layout (`src/driver/`)

| File | Contents |
| --- | --- |
| `mod.rs` | `Driver` (thread; join on drop), `DriverHandle` (command sender, mio `Waker`, `pending` flag, `flush()`), the `run` loop |
| `io.rs` | `Socket`, `SocketSender` and `Io` traits; `UdpSocket` (a mio socket for receiving and readiness, plus `SocketHandle` turned into the shared sender); `MioIo` |
| `core.rs` | Endpoints, connections, timer heap, dirty list, receive and transmit, command dispatch |
| `stream.rs` | Send and receive halves, `write_queue`, `read_stream`, pending opens |
| `datagram.rs` | Unreliable queue, latest-wins slots, inbound budget |
| `message.rs` | Message send and receive, the `PeerUniStreams` branch |
| `shared.rs` | `SendBudget`, `RecvBudget`, `OpenSlot`, `StreamShared`, `ConnShared` (with the stats slot and maximum datagram size) |
| `protocol.rs` | `Command`, `Event`, IDs |
| `config.rs` | `EndpointOptions` and `ConnectOptions` (including ALPN and `PeerUniStreams`), `Game` and `Bulk` transport profiles, conversions to and from quinn-proto |
| `sim.rs`, `tests.rs` | Deterministic simulated network and fake clock, plus tests |

- `SocketHandle` must set the socket non-blocking and grow its buffers to 4 MiB.
- The separate `mio::net::UdpSocket` in `driver.rs` merges into `io::UdpSocket`.
- **Dependencies:** swap `quic-proto` for `quinn-proto` 0.11.19, and add `bytes`, `slab`, `tracing`, `rustls`, `rustls-platform-verifier` and `aeronet_io` 0.22.
- **Dev-dependencies:** `quinn` and `tokio`, for the interop test in M6.

## Milestones

Each milestone ends with passing simulated-network tests. Most of the tests can be ported from `perf`'s `src/driver/tests.rs`.

### M0: Scaffolding

- Fix the dependencies, create the modules, and port `sim.rs`.
- Extend the simulator's `LinkConfig` with a **bandwidth limit and a bottleneck queue**. M4 and M5 need them to measure latency under congestion.

### M1: I/O layer

- `UdpSocket`: non-blocking, 4 MiB socket buffers, GRO receive buffers, GSO capped at 10 segments and 65,507 bytes per send.
- `MioIo`: writable interest toggles on and off.
- The `Io` trait already includes `perf`'s group methods (`driver_index`, `send_to`, `wake`, `load`), implemented for one driver, so M8 only adds to it.
- Tests: sim sanity checks and a loopback bind.

### M2: Core with one driver, connections only

- **Turn order:** drain commands → receive (at most 4,096 datagrams per endpoint per turn) → expire timers → drive dirty connections → reap endpoints.
- **Transmit:** at most 64 datagrams per connection per turn, and the blocked queue for `WouldBlock` (endpoint responses capped at 1,024).
- **Connections:** connect, accept and refuse; `max_connections`; `Close`, `CloseEndpoint` and `ReleaseEndpoint`.
- **ALPN:** taken from `EndpointOptions::alpn_protocols` and passed to rustls. qevy doesn't add one of its own.
- **New: graceful shutdown.** `Shutdown { linger }` closes every connection, flushes the close packets and exits. On `perf`, `Drop` leaves peers waiting for the idle timeout.
- **Ported tests:** handshake, connect timeout, idle timeout and keep-alive, close drain, endpoint close, refusal over the limit, blocked socket.
- **New test:** mismatched ALPNs fail the handshake.

### M3: Streams

- `OpenStream { slot, dir, priority }` → `set_priority` (handoff doc gap 3). Also add a `SetPriority` command.
- Pending opens for each direction, retried on every drive, because quinn doesn't fire `Available` for the limit the handshake sets. Cancel through `strong_count`.
- Commands: `Write`, `Finish`, `Reset`, `Stop`, `ResumeRead`.
- `write_queue`: write until `Blocked`, then wait for `Writable`.
- `read_stream`: reads with `chunks.next(room)` and uses the `RecvBudget` pause/resume protocol.
- Peer uni streams always become streams here. The `PeerUniStreams` branch arrives in M6.
- **Ported tests:** in-order delivery under loss and reordering, receive backpressure, send budget release, reset and stop, opens waiting for the peer's limit.
- **New test:** a cancelled open uses no stream ID.

### M4: Datagrams (handoff doc gaps 1 and 4)

| Path | Mechanism |
| --- | --- |
| Unreliable send | Bevy reserves bytes in a per-connection budget and gets `Full` straight away. The driver keeps a short `VecDeque` and calls `send(_, false)`, retrying on `DatagramsUnblocked`. quinn's own buffer is set to about 8 KiB. |
| Latest-wins send | `Command::SetLatest { conn, channel, data }` overwrites one slot per channel. It's sent only when there's room. |
| Receive | A `RecvBudget` per connection. When it's full, datagrams stay in quinn's receive buffer, which drops the oldest. Bevy resumes reading with `ResumeDatagrams`. |
| Size | The maximum datagram size is published in `ConnShared`, so a send that's too large fails at once with `TooLarge`. |

- `perf`'s `DatagramQueue` mirror goes away: the driver decides what to drop, so drop counts are exact.
- Latest-wins channels are local: each channel is a slot in the sending driver, and the datagram on the wire is just its payload.
- **Tests on a throttled simulated link:**
  - The age of a latest-wins datagram stays within about one RTT plus pacing.
  - `Full` shows up.
  - While Bevy is stalled, memory for inbound datagrams stays flat.

### M5: Configuration and stats (handoff doc gaps 2 and 4)

- `EndpointOptions` exposes `stream_receive_window`, `receive_window`, `send_window`, `max_concurrent_{bi,uni}_streams` and the datagram buffer sizes, with a `Game` profile (small windows) and a `Bulk` profile.
- Document the rule: bytes queued before `Full` ≈ `send_budget` + min(peer's `stream_receive_window`, `send_window`). The peer's window is the peer's setting, so it only applies if the peer uses the same profile.
- Stats go to a `Mutex<ConnectionStats>` latest-value slot in `ConnShared`, written every 50 ms. `Event::Stats` is removed.
- **Test:** on a 1 Mbit/s simulated link, `Full` arrives within a target latency with the `Game` profile.

### M6: Message API (churn doc)

- **Setting:** `PeerUniStreams` on `EndpointOptions`, with an override on `ConnectOptions`. Defaults to `Streams`.
- **Send:** `SendMessage { conn, data }`, with a per-connection byte budget. The driver opens a uni stream, writes the data, finishes it and forgets it. Works in either mode.
- **Receive (`Messages` mode):** read each peer uni stream to its end, up to a per-connection budget and `max_message_size` (larger ones are stopped), and deliver them as `Event::Messages`.
- Stream credit comes back as soon as the driver has read a message, so it doesn't depend on the frame rate.
- **Tests:**
  - 10,000 messages against a limit of 100 concurrent streams, with Bevy stalled.
  - In `Messages` mode, bidi streams still work alongside messages.
  - In `Streams` mode, a peer's message arrives as a `QuicReceiveStream` with the full payload.
  - A message larger than `max_message_size` is stopped and the connection survives.
- **Interop test (loopback, real sockets):** a `quinn` peer reads qevy messages with `accept_uni` and `read_to_end`, and qevy in `Messages` mode reads a `quinn` peer's `open_uni`, write, `finish` as messages.

### M7: Bevy boundary (thin layer)

- A `QuicRuntime` resource.
- A Poll system in aeronet_io 0.22's `IoSystems::Poll` (`PreUpdate`) that applies events to the shared slots.
- `flush` in `Last`, after `IoSystems::Flush`.
- The `Attempt` trait and `AttemptPoll` for connections and locally opened streams; `accept_stream()`; `QuicMessages` on the connection entity.
- Entity lifecycle, error events and the aeronet session mapping get their own plan on top of this.
- **Test:** loopback integration between two `App`s.

### M8: Multiple drivers (port of Phase G)

- `DriverGroup` placement by load, `Route::Remote`, `Adopt`, `ConnEvents`, `EndpointEvents`, `WatchWritable`, and batched outboxes for each driver.
- **Ported tests:** spreading, the limit counting remote connections, a blocked socket holding remote transmits, surviving NAT rebinding.

### M9: Benchmarks

- Port `quic_concurrency_stress.rs` and add `churn` and congestion (`tc netem`) scenarios.
- Compare with `perf`'s `docs/perf-baseline.md`.
- Batched `Write { Vec<Bytes> }` (handoff doc gap 5) only if this shows it's needed.

### Later, if an app needs it

- The `PeerUniStreams::Classify` hook, with the old header byte as an optional ready-made classifier.
- Choosing `PeerUniStreams` on the server by negotiated ALPN, so one endpoint can serve apps with different settings.

## Next steps

- [ ] Review this plan.
- [ ] M0: swap `quic-proto` for `quinn-proto` 0.11.19, add dependencies, port `sim.rs` with a bandwidth model.
- [ ] M1–M3: I/O, core, streams.
- [ ] M4–M6: datagrams, configuration and stats, messages (with the quinn interop test).
- [ ] M7: Bevy boundary on aeronet_io 0.22.
- [ ] M8: multiple drivers.
- [ ] M9: benchmarks against the `perf` baselines.

## Sources

- `CorneliusCornbread/bevy-quic-networking`, `perf` branch at `0acae6d`: `src/driver/{mod,core,protocol,datagram,config,io,sim,tests}.rs`, `src/common/{router,runtime}.rs`, `src/common/stream/{send,receive}.rs`, `docs/phase-g-multicore.md`
- `quinn-proto` 0.11.19: `src/config/transport.rs` (defaults), `src/connection/datagrams.rs` (`send(_, drop)`), `src/connection/streams/mod.rs` (`set_priority`)
- `quinn` docs: `Connection::open_uni` and `accept_uni`, `SendStream::finish`, `RecvStream::read_to_end`
- `s2n-quic` 1.91.0: `connection/handle.rs` (`open_send_stream`), `connection/acceptor.rs` (`accept_receive_stream`), `stream/receive.rs` (`receive`)
- `aeronet_io` 0.22.0: `IoSystems::{Poll, Flush}`, built on Bevy 0.20
- RFC 9000 (QUIC streams), RFC 7301 (ALPN), RFC 9114 §6.2 (HTTP/3 unidirectional stream types)
- `docs/driver handoff congestion.md`, `docs/stream churn design.md`
