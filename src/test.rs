//! A minimal, self-contained quinn-proto example.
//!
//! quinn-proto is "sans-IO": it never touches sockets, clocks or threads.
//! You feed it incoming datagrams and the current time, and it hands you
//! datagrams to send and events to react to. To show that clearly, this
//! example runs a client and a server in one process and moves packets
//! between them through an in-memory queue instead of a real network.
//!
//! Flow: handshake -> client opens a unidirectional stream and sends
//! "hello, quic!" -> server reads it and closes the connection.

use std::{
    collections::VecDeque,
    net::SocketAddr,
    sync::Arc,
    time::Instant,
};

use bytes::{Bytes, BytesMut};
use quinn_proto::{
    ClientConfig, Connection, ConnectionHandle, DatagramEvent, Dir, Endpoint, EndpointConfig,
    Event, ReadError, ServerConfig, StreamEvent, StreamId, VarInt,
};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};

/// A datagram "in flight" on our fake network: (to, from, payload).
type Packet = (SocketAddr, SocketAddr, Vec<u8>);

/// One side of the conversation: an endpoint plus (at most) one connection.
struct Node {
    name: &'static str,
    addr: SocketAddr,
    endpoint: Endpoint,
    conn: Option<(ConnectionHandle, Connection)>,
}

impl Node {
    fn new(name: &'static str, addr: SocketAddr, server: Option<ServerConfig>) -> Self {
        let endpoint = Endpoint::new(
            Arc::new(EndpointConfig::default()),
            server.map(Arc::new),
            true, // allow path MTU discovery
            None, // RNG seed (None = random)
        );
        Self { name, addr, endpoint, conn: None }
    }

    /// The core sans-IO loop: feed in packets addressed to us, then collect
    /// everything quinn-proto wants to send back out.
    fn drive(&mut self, now: Instant, network: &mut VecDeque<Packet>) {
        // 1. Deliver incoming datagrams to the endpoint.
        let (mine, others): (Vec<_>, Vec<_>) =
            network.drain(..).partition(|(to, _, _)| *to == self.addr);
        network.extend(others);

        for (_, from, data) in mine {
            let mut buf = Vec::new();
            match self.endpoint.handle(now, from, None, None, BytesMut::from(&data[..]), &mut buf) {
                // A client is trying to connect to us (server side only).
                Some(DatagramEvent::NewConnection(incoming)) => {
                    match self.endpoint.accept(incoming, now, &mut buf, None) {
                        Ok((ch, conn)) => self.conn = Some((ch, conn)),
                        Err(e) => {
                            if let Some(t) = e.response {
                                network.push_back((t.destination, self.addr, buf[..t.size].to_vec()));
                            }
                        }
                    }
                }
                // A packet for an existing connection: hand it over.
                Some(DatagramEvent::ConnectionEvent(ch, event)) => {
                    if let Some((handle, conn)) = &mut self.conn {
                        if *handle == ch {
                            conn.handle_event(event);
                        }
                    }
                }
                // The endpoint wants to reply directly (e.g. version negotiation, retry).
                Some(DatagramEvent::Response(t)) => {
                    network.push_back((t.destination, self.addr, buf[..t.size].to_vec()));
                }
                None => {}
            }
        }

        let Some((ch, conn)) = &mut self.conn else { return };

        // 2. Fire any timers that have expired (loss detection, idle timeout, ...).
        if let Some(deadline) = conn.poll_timeout() {
            if deadline <= now {
                conn.handle_timeout(now);
            }
        }

        // 3. Let the connection and endpoint exchange bookkeeping events
        //    (connection ID changes, connection drained, ...).
        while let Some(ev) = conn.poll_endpoint_events() {
            if let Some(conn_ev) = self.endpoint.handle_event(*ch, ev) {
                conn.handle_event(conn_ev);
            }
        }

        // 4. Collect outgoing datagrams. In a real app you'd send these on a UdpSocket.
        loop {
            let mut buf = Vec::new();
            match conn.poll_transmit(now, 1, &mut buf) {
                Some(t) => network.push_back((t.destination, self.addr, buf[..t.size].to_vec())),
                None => break,
            }
        }
    }
}

/// Read everything currently available on a stream. Returns true once the
/// sender has finished the stream.
fn read_stream(conn: &mut Connection, id: StreamId, out: &mut Vec<u8>) -> bool {
    let mut recv = conn.recv_stream(id);
    let mut chunks = match recv.read(true) {
        Ok(chunks) => chunks,
        Err(_) => return false, // stream already closed/unknown
    };
    let finished = loop {
        match chunks.next(usize::MAX) {
            Ok(Some(chunk)) => out.extend_from_slice(&chunk.bytes),
            Ok(None) => break true,                  // sender called finish()
            Err(ReadError::Blocked) => break false,  // no more data right now
            Err(e) => panic!("read error: {e}"),
        }
    };
    // Must be called so quinn-proto can issue flow-control credit.
    let _ = chunks.finalize();
    finished
}

#[test]
fn test() -> Result<(), Box<dyn std::error::Error>> {
    // --- TLS setup: a self-signed cert for "localhost" that the client trusts ---
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let cert_der: CertificateDer<'static> = cert.der().clone();
    let key_der = PrivatePkcs8KeyDer::from(signing_key.serialize_der());

    let server_config = ServerConfig::with_single_cert(vec![cert_der.clone()], key_der.into())?;

    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert_der)?;
    let client_config = ClientConfig::with_root_certificates(Arc::new(roots))?;

    // --- Two endpoints on a fake network ---
    let server_addr: SocketAddr = "127.0.0.1:4433".parse()?;
    let client_addr: SocketAddr = "127.0.0.1:50000".parse()?;
    let mut server = Node::new("server", server_addr, Some(server_config));
    let mut client = Node::new("client", client_addr, None);
    let mut network: VecDeque<Packet> = VecDeque::new();

    // Start the handshake. Nothing is sent until we call poll_transmit (in drive()).
    client.conn = Some(client.endpoint.connect(Instant::now(), client_config, server_addr, "localhost")?);

    let mut received = Vec::new();
    let mut server_stream: Option<StreamId> = None;

    for _round in 0..100 {
        let now = Instant::now();
        client.drive(now, &mut network);
        server.drive(now, &mut network);

        // --- Client application logic ---
        if let Some((_, conn)) = &mut client.conn {
            while let Some(event) = conn.poll() {
                match event {
                    Event::Connected => {
                        println!("[client] connected to {}", conn.remote_address());
                        let id = conn.streams().open(Dir::Uni).expect("stream limit reached");
                        let mut send = conn.send_stream(id);
                        send.write(b"hello, quic!")?;
                        send.finish()?;
                        println!("[client] sent message on stream {id}");
                    }
                    Event::ConnectionLost { reason } => {
                        println!("[client] connection closed: {reason}");
                        return Ok(());
                    }
                    other => println!("[{}] event: {other:?}", client.name),
                }
            }
        }

        // --- Server application logic ---
        if let Some((_, conn)) = &mut server.conn {
            while let Some(event) = conn.poll() {
                match event {
                    Event::Connected => println!("[server] accepted connection from {}", conn.remote_address()),
                    Event::Stream(StreamEvent::Opened { dir: Dir::Uni }) => {
                        server_stream = conn.streams().accept(Dir::Uni);
                    }
                    Event::ConnectionLost { reason } => println!("[server] connection lost: {reason}"),
                    other => println!("[{}] event: {other:?}", server.name),
                }
            }
            // Try reading whenever we have a stream (covers both the
            // Opened and Readable cases).
            if let Some(id) = server_stream {
                if read_stream(conn, id, &mut received) {
                    println!("[server] received: {:?}", String::from_utf8_lossy(&received));
                    conn.close(Instant::now(), VarInt::from_u32(0), Bytes::from_static(b"bye"));
                    server_stream = None;
                }
            }
        }
    }

    Err("example did not finish within 100 rounds".into())
}