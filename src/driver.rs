use crate::common::socket::QuicSocket;
use quinn_udp::UdpSocketState;
use std::io;
use std::net::UdpSocket;
use std::sync::Arc;

pub(crate) struct Driver {
    socket: UdpSocket,
    quic_state: Arc<UdpSocketState>,
}

impl Driver {
    pub fn new(socket: UdpSocket) -> io::Result<Self> {
        let quic_state = Arc::new(
            UdpSocketState::new((&socket).into())?
        );

        Ok(Self {
            socket,
            quic_state,
        })
    }
    
    pub fn try_clone_socket(&self) -> io::Result<QuicSocket> {
        let socket = self.socket.try_clone()?;

        Ok(QuicSocket::from_std(socket, self.quic_state.clone()))
    }
}

struct Worker;
