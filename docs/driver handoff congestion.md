# Driver handoff and congestion: perf branch review

Updated Nov 19, 2026. Live, editable version: [Claude Doc](https://claude.ai/artifact/JCSk4iA15MTLPyjvd4z6W5)

## Summary

The `perf` branch (commit `0acae6d`, "Phase G") keeps QUIC congestion control intact. Its handoff between Bevy and the driver thread is already the design we'd want, and in places it's better than the alternative of per-stream ring buffers plus a ready queue.

The gaps are about how much data piles up, not about congestion control being broken:

- **Stale datagrams:** a 256 KiB drop-oldest datagram buffer lets old state updates go out long after newer ones exist.
- **Deep stream buffers:** with quinn's default windows, about 2.25 MB can queue per stream before Bevy's `send` returns `Full`. That's roughly 18 s at 1 Mbit/s.
- **Smaller items:** no stream priorities, inbound datagrams and stats aren't capped while Bevy stalls, and each `send_many_drain` item is its own command.

## Design principles

Every hop between a Bevy system and the socket must be bounded, so backpressure carries all the way back to the game. A single unbounded queue anywhere hides congestion: QUIC slows down correctly, but the app keeps queueing behind it, so memory and latency grow.

- **Driver thread, not a Bevy system.** The sans-io state machine runs on its own thread and sleeps until its next timer. Driving it from the frame loop ties ACK delay, loss timers and pacing to frame rate, and a long frame can trigger spurious loss detection.
- **Outbound:** take data from Bevy only as fast as quinn accepts it. Any buffer the driver keeps must be bounded by bytes Bevy reserved up front.
- **Inbound:** read a stream only while Bevy has room. Withholding `finalize()` withholds flow-control credit, which slows the peer.
- **Latest-wins data** (snapshots, transforms) goes through a single overwritable slot, sent only when there's room. Then the congestion controller sets the snapshot rate and nothing goes stale in a queue.
- **Wake the driver once per frame,** after all systems have sent. That batches the frame's data into fuller packets and costs one syscall.
- **Transmits:** on `WouldBlock`, keep the packet, wait for the socket to become writable, and stop calling `poll_transmit`. quinn already counted that packet as sent, so dropping it looks like loss.

Outbound path (drawn as a diagram in the live doc):

- **Streams:** Bevy system (`QuicSendStream::send` reserves `SendBudget`, returns `Full` when over budget) → command channel (one per driver, woken once a frame) → driver queue (`VecDeque` per stream, up to the 1 MiB budget) → quinn send buffer (1.25 MB per stream, 10 MB per connection; `Blocked`, then `Writable`) → congestion control and pacing (`poll_transmit`) → UDP socket (quinn-udp, GSO; on `WouldBlock` the packet waits in `ep.blocked`).
- **Datagrams:** command channel → quinn datagram buffer (256 KiB, drops oldest) → congestion control → socket. This is gap 1.

Stream data passes through three bounded buffers, so when quinn returns `Blocked`, Bevy's `send` eventually returns `Full`. Datagrams skip the driver queue and wait in quinn's 256 KiB buffer, where old updates go out before new ones.

## What the perf branch already does right

The driver already follows every principle above except the latest-wins datagram path.

| Area | Where | What it does |
| --- | --- | --- |
| Driver loop | `src/driver/mod.rs` `run` | One mio loop per driver thread. Sleeps until the earliest quinn timer, which includes pacing, or until the `Waker` fires. |
| Wake once per frame | `flush_driver_commands` in `Last`, `Shared::pending` | `send()` queues without waking. `flush()` wakes at most once per frame, however many commands were sent. |
| Transmits | `Core::transmit`, `flush_blocked` | A packet that hits `WouldBlock` goes to `ep.blocked`; the driver asks for writability and stops polling transmits. GSO through quinn-udp. Each connection sends at most 64 datagrams per turn, so one can't starve the rest. |
| Writes | `write_queue` | `write_chunks` until `Blocked`, then waits for `StreamEvent::Writable`. `Finish` waits until the queue is empty. |
| Inbound backpressure | `RecvBudget`, `read_stream` | Counts bytes. Reads with `chunks.next(room)`, so it never takes more than Bevy has room for. Sets `paused` before stopping; Bevy sends `ResumeRead` only if the driver had paused. |
| Stream opens | `open_pending` | Waits for `StreamEvent::Available`, and also retries on every drive because quinn doesn't fire `Available` for the initial limit set by the handshake. |
| Stats | `report_stats` | Sends each active connection's stats to Bevy every 50 ms. |

## Command channel vs per-stream queues

Keep the `perf` model: one command channel per driver, with byte budgets per stream. It makes a ready queue unnecessary.

The alternative we considered gives each stream its own bounded SPSC ring (for example `rtrb` or `ArrayQueue`). It adds a shared ready queue of stream handles, with a per-stream flag so each handle is queued at most once, so the driver can find streams with new data without scanning them all.

In `perf`, `QuicSendStream::send` reserves bytes in an `Arc<SendBudget>`, then sends `Command::Write { conn, stream, data }`. The driver appends the data to that stream's `VecDeque` and writes it into quinn straight away.

| | `perf` command channel | Per-stream rings + ready queue |
| --- | --- | --- |
| Finding streams with data | Free: each command names its stream | Ready queue and flag, or a scan of every stream |
| Bound | Bytes, through `SendBudget` | Messages, unless a byte counter is added |
| Order of write, finish, reset and stop | Kept, because they share one channel | Needs a separate `closed` flag and drain-then-finish logic |
| Driver-side buffer | Bounded: holds only bytes Bevy reserved | None beyond one partly written message |
| Per-write cost | One channel node and two `HashMap` lookups | One ring push and an atomic swap |
| Allocation per stream | Two small `Arc`s | A ring buffer at the full capacity |

The driver-side `VecDeque` doesn't break the rule against draining into a hidden buffer, because it can never hold more than the budget Bevy reserved.

## Gaps

The first two gaps add seconds of latency on slow links. The rest are small.

### 1. Datagrams for state updates go stale under congestion

`DatagramQueue::send` calls quinn's `send(data, true)`. That drops the oldest queued datagram only once the buffer is over its limit, and the default `datagram_send_buffer` is 256 KiB. When congestion lowers the send rate, up to 256 KiB of old snapshots go out before anything new. The driver also ignores `DatagramsUnblocked`.

- **Fix:** add a latest-wins slot per datagram channel on the driver, for example `Command::SetLatest { conn, channel, data }`, which replaces any unsent value. Send it with `send(_, false)` and retry on `DatagramsUnblocked`.
- **At minimum:** lower the default `datagram_send_buffer` to a few datagrams' worth, such as 4–16 KiB.

### 2. About 2.25 MB per stream queues before Bevy sees `Full`

`transport_config` leaves quinn's flow-control windows at their defaults. In quinn-proto 0.11.14 those are a 1.25 MB per-stream receive window and a 10 MB connection send window. `QuicSendStream::send` returns `Full` only once both of these are full:

- the 1 MiB `send_budget`
- the data quinn has already accepted, up to the 1.25 MB stream window

Congestion control still works and quinn still paces correctly, but at 1 Mbit/s that much queued data is about 18 s of latency before the game is told to back off.

- **Fix:** expose `stream_receive_window` and `send_window` in `EndpointOptions`. Use small defaults for game traffic and large ones only for bulk-transfer streams.

### 3. Stream priorities aren't used

Nothing calls `send_stream(id).set_priority(..)`, so every stream gets an equal round-robin share of each packet. Bulk data can then delay chat and RPCs.

- **Fix:** accept a priority on `OpenStream` and pass it to quinn when the stream opens.

### 4. Inbound datagrams and stats aren't bounded while Bevy stalls

The driver moves every received datagram out of quinn into the unbounded `Event` channel. The cap on `QuicConnection` only applies after Bevy reads them, so during a loading hitch memory grows with link rate times stall time. Stats events build up the same way: with 600 connections, about 24,000 per two-second stall.

- **Fix:** add a `RecvBudget`-style byte counter per connection for datagrams. When it's full, leave datagrams in quinn's 1 MiB receive buffer, which already drops the oldest.
- **Fix:** publish stats to a latest-value slot per connection instead of sending events.

### 5. One command per item in `send_many_drain`

Each item becomes its own `Command::Write`, which costs a channel node and two `HashMap` lookups on the driver. A batched `Write { data: Vec<Bytes> }` would remove that, but it isn't worth doing until a benchmark shows it matters.

## Next steps

- [ ] Add a latest-wins datagram channel (`Command::SetLatest`), sent with `send(_, false)` and refilled on `DatagramsUnblocked`.
- [ ] Lower the default `datagram_send_buffer` from 256 KiB.
- [ ] Expose `stream_receive_window` and `send_window` in `EndpointOptions`, with game-sized defaults.
- [ ] Accept a stream priority at open and call `set_priority`.
- [ ] Add a per-connection byte budget for inbound datagrams, and move stats to a latest-value slot.
- [ ] Add a congestion scenario to `quic_concurrency_stress.rs`: a throttled link (for example with `tc netem`), measuring send-to-receive latency for streams and datagrams before and after these changes.
- [ ] Carry the handoff rules above into the hand-written rewrite.

## Sources

- `CorneliusCornbread/bevy-quic-networking`, `perf` branch at `0acae6d`: `src/driver/mod.rs`, `src/driver/core.rs`, `src/driver/protocol.rs`, `src/driver/datagram.rs`, `src/driver/config.rs`, `src/common/stream/send.rs`, `src/common/stream/receive.rs`, `src/common/router.rs`
- `quinn-proto` 0.11.14 source: `src/config/transport.rs` (default windows) and `src/connection/datagrams.rs` (`send` drop behaviour)
- Related: `docs/stream-churn-design.md` in this project
 
