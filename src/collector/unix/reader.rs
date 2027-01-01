use std::sync::{Arc, Mutex, PoisonError};

use tokio::task::JoinHandle;

use crate::error::{Error, Result};

type Read<T> = dyn FnMut() -> Result<T> + Send;

/// A function that reads files of the host, and is called on a thread of its
/// own, as a read can block for as long as a device doesn't answer. It has
/// one call at most in flight, which outlives a collection that doesn't wait
/// for it, so a read that hangs holds one thread and no more.
pub struct Reader<T> {
    read: Arc<Mutex<Read<T>>>,
    call: Option<JoinHandle<Result<T>>>,
}

impl<T: Send + 'static> Reader<T> {
    pub fn new(read: impl FnMut() -> Result<T> + Send + 'static) -> Self {
        Self {
            read: Arc::new(Mutex::new(read)),
            call: None,
        }
    }

    /// Whether no call is in flight. What a call has given that nothing
    /// waited for is dropped.
    pub fn is_free(&mut self) -> bool {
        self.call.take_if(|call| call.is_finished());
        self.call.is_none()
    }

    /// What the call in flight gives, or a new call if there is none. The
    /// call goes on if this is dropped, and the next wait is for the same one.
    pub async fn read(&mut self) -> Result<T> {
        let call = self.call.get_or_insert_with(|| {
            let read = self.read.clone();
            tokio::task::spawn_blocking(move || {
                let mut read = read.lock().unwrap_or_else(PoisonError::into_inner);
                read()
            })
        });
        let result = call.await;
        self.call = None;
        result.unwrap_or_else(|e| Err(Error::Collector(e.to_string())))
    }
}
