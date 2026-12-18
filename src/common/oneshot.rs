/// stopgap until std::sync::oneshot stabilizes.
/// TODO: When oneshot stabilizes, rip this out or change impl to std::sync::oneshot
pub use std::sync::mpsc::{RecvError, SendError};
use tokio::sync::oneshot as backend;


pub(crate) struct Sender<T>(backend::Sender<T>);
pub(crate) struct Receiver<T>(backend::Receiver<T>);

pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
    let (tx, rx) = backend::channel();
    (Sender(tx), Receiver(rx))
}

impl<T> Sender<T> {
    pub fn send(self, value: T) -> Result<(), SendError<T>> {
        self.0.send(value).map_err(SendError)
    }
}

impl<T> Receiver<T> {
    /// Blocks the current thread. Panics if called from inside an async runtime.
    pub fn recv(self) -> Result<T, RecvError> {
        self.0.blocking_recv().map_err(|_| RecvError)
    }
}
