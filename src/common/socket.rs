use mio::net::UdpSocket;
use quinn_udp::UdpSocketState;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct QuicSocket {
    socket: UdpSocket,
    state: Arc<UdpSocketState>,
}

impl QuicSocket {
    pub fn from_std(socket: std::net::UdpSocket, state: Arc<UdpSocketState>) -> Self {
        let socket = UdpSocket::from_std(socket);

        Self { socket, state }
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }
}
