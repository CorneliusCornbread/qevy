use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::sync::Arc;
use quinn_udp::UdpSocketState;

#[derive(Clone, Debug)]
pub(crate) struct SocketHandle {
    inner: Arc<SocketInner>
}

#[derive(Debug)]
struct SocketInner {
    socket: UdpSocket,
    state: UdpSocketState
}

impl SocketHandle {
    pub fn bind(addr: SocketAddr) -> io::Result<Self> {
        let socket = UdpSocket::bind(addr)?;
        let state = UdpSocketState::new((&socket).into())?;

        let inner = SocketInner {
            socket,
            state,
        };

        Ok(Self {
            inner: Arc::new(inner)
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.socket.local_addr()
    }
}
