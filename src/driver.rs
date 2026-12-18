use crate::common::socket::QuicSocket;
use quinn_udp::UdpSocketState;
use std::io;
use std::net::UdpSocket;
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::thread::JoinHandle;

pub enum DriverCommand {
    OpenConnection {
        // Some struct here for receiving connection state and data
    },
}

pub struct Driver {
    cmd_sender: Sender<DriverCommand>,
}

pub(crate) struct DriverTask {
    socket: UdpSocket,
    quic_state: Arc<UdpSocketState>,
}

impl DriverTask {
    pub fn new(socket: UdpSocket) -> io::Result<Self> {
        let quic_state = Arc::new(UdpSocketState::new((&socket).into())?);

        Ok(Self { socket, quic_state })
    }

    pub fn try_clone_socket(&self) -> io::Result<QuicSocket> {
        let socket = self.socket.try_clone()?;

        Ok(QuicSocket::from_std(socket, self.quic_state.clone()))
    }

    pub fn socket_state_ref(&self) -> &Arc<UdpSocketState> {
        &self.quic_state
    }

    pub fn start(&self) -> JoinHandle<()> {
        todo!()
    }
}

struct Worker;
