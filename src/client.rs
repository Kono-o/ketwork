use crate::{ClientConfig, ConfigError, Event, Protocol};
use futures_util::{SinkExt, StreamExt};
use prost::Message as _;
use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

/// A background WebSocket connection.
///
/// Dropping the client closes the connection and stops the background task.
pub struct Client<P: Protocol> {
   sender: ClientSender<P>,
   events: mpsc::Receiver<Event<P>>,
}

/// A cloneable handle for sending from other tasks or threads.
pub struct ClientSender<P: Protocol> {
   tx: mpsc::Sender<P::Send>,
   shared: Arc<Shared>,
}

impl<P: Protocol> Clone for ClientSender<P> {
   fn clone(&self) -> Self {
      ClientSender {
         tx: self.tx.clone(),
         shared: Arc::clone(&self.shared),
      }
   }
}

/// State shared between the handles and the background task.
#[derive(Default)]
struct Shared {
   connected: AtomicBool,
   shutdown: Notify,
}

/// Why a message could not be queued. The message is handed back.
#[derive(PartialEq, Eq)]
pub enum SendError<T> {
   /// The outgoing queue is full (the connection is slow or down).
   Full(T),
   /// The client has shut down.
   Closed(T),
}

impl<T> SendError<T> {
   /// The message that was not sent.
   pub fn into_inner(self) -> T {
      match self {
         SendError::Full(t) | SendError::Closed(t) => t,
      }
   }
}

impl<T> fmt::Debug for SendError<T> {
   fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      match self {
         SendError::Full(_) => f.write_str("Full(..)"),
         SendError::Closed(_) => f.write_str("Closed(..)"),
      }
   }
}

impl<T> fmt::Display for SendError<T> {
   fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      match self {
         SendError::Full(_) => f.write_str("outgoing queue is full"),
         SendError::Closed(_) => f.write_str("client is closed"),
      }
   }
}

impl<T> std::error::Error for SendError<T> {}

impl<P: Protocol> Client<P> {
   /// Start connecting in the background.
   ///
   /// Inside a Tokio runtime the connection task is spawned onto it;
   /// otherwise a dedicated thread with its own runtime is started, so this
   /// also works from synchronous code.
   pub fn connect(config: ClientConfig) -> Result<Self, ConfigError> {
      config.validate()?;
      let (out_tx, out_rx) = mpsc::channel(config.capacity);
      let (ev_tx, ev_rx) = mpsc::channel(config.capacity);
      let shared = Arc::new(Shared::default());
      let task = run::<P>(config, out_rx, ev_tx, Arc::clone(&shared));

      match tokio::runtime::Handle::try_current() {
         Ok(handle) => {
            handle.spawn(task);
         }
         Err(_) => {
            let rt = tokio::runtime::Builder::new_current_thread()
               .enable_all()
               .build()
               .map_err(|e| ConfigError::Runtime(e.to_string()))?;
            std::thread::Builder::new()
               .name("ketwork".into())
               .spawn(move || rt.block_on(task))
               .map_err(|e| ConfigError::Runtime(e.to_string()))?;
         }
      }

      Ok(Client {
         sender: ClientSender { tx: out_tx, shared },
         events: ev_rx,
      })
   }

   /// Queue a message without waiting. While disconnected, messages are
   /// held (up to the queue capacity, oldest dropped first) and sent after
   /// the next successful connection.
   pub fn send(&self, msg: P::Send) -> Result<(), SendError<P::Send>> {
      self.sender.send(msg)
   }

   /// Queue a message, waiting for room in the queue.
   pub async fn send_async(&self, msg: P::Send) -> Result<(), SendError<P::Send>> {
      self.sender.send_async(msg).await
   }

   /// A cloneable sending handle.
   pub fn sender(&self) -> ClientSender<P> {
      self.sender.clone()
   }

   /// Wait for the next event. `None` once the client has shut down and
   /// every event was received.
   pub async fn recv(&mut self) -> Option<Event<P>> {
      self.events.recv().await
   }

   /// The next event if one is ready.
   pub fn try_recv(&mut self) -> Option<Event<P>> {
      self.events.try_recv().ok()
   }

   /// Drain the events that are ready right now, without blocking.
   pub fn try_iter(&mut self) -> impl Iterator<Item = Event<P>> + '_ {
      std::iter::from_fn(|| self.try_recv())
   }

   /// `true` while a connection is established.
   pub fn is_connected(&self) -> bool {
      self.sender.shared.connected.load(Ordering::SeqCst)
   }

   /// Close the connection and stop reconnecting. Further sends fail with
   /// [`SendError::Closed`] once the background task has stopped.
   pub fn close(&self) {
      self.sender.shared.shutdown.notify_one();
   }
}

impl<P: Protocol> Drop for Client<P> {
   fn drop(&mut self) {
      self.close();
   }
}

impl<P: Protocol> ClientSender<P> {
   /// See [`Client::send`].
   pub fn send(&self, msg: P::Send) -> Result<(), SendError<P::Send>> {
      self.tx.try_send(msg).map_err(|e| match e {
         mpsc::error::TrySendError::Full(m) => SendError::Full(m),
         mpsc::error::TrySendError::Closed(m) => SendError::Closed(m),
      })
   }

   /// See [`Client::send_async`].
   pub async fn send_async(&self, msg: P::Send) -> Result<(), SendError<P::Send>> {
      self.tx.send(msg).await.map_err(|e| SendError::Closed(e.0))
   }

   /// `true` while a connection is established.
   pub fn is_connected(&self) -> bool {
      self.shared.connected.load(Ordering::SeqCst)
   }
}

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// How a session ended.
enum End {
   /// Shut down on request, or nobody is listening any more.
   Stop,
   /// The server closed cleanly.
   Closed,
   /// The connection broke.
   Lost(String),
}

struct Task<P: Protocol> {
   config: ClientConfig,
   outgoing: mpsc::Receiver<P::Send>,
   outgoing_open: bool,
   events: mpsc::Sender<Event<P>>,
   shared: Arc<Shared>,
   /// Messages queued while disconnected.
   pending: VecDeque<P::Send>,
}

async fn run<P: Protocol>(
   config: ClientConfig,
   outgoing: mpsc::Receiver<P::Send>,
   events: mpsc::Sender<Event<P>>,
   shared: Arc<Shared>,
) {
   let mut task = Task::<P> {
      config,
      outgoing,
      outgoing_open: true,
      events,
      shared,
      pending: VecDeque::new(),
   };
   task.run().await;
   task.shared.connected.store(false, Ordering::SeqCst);
}

impl<P: Protocol> Task<P> {
   /// Send an event; `false` if the client was dropped.
   async fn emit(&self, event: Event<P>) -> bool {
      self.events.send(event).await.is_ok()
   }

   fn hold(&mut self, msg: P::Send) {
      if self.pending.len() >= self.config.capacity {
         self.pending.pop_front();
      }
      self.pending.push_back(msg);
   }

   async fn run(&mut self) {
      let mut failures = 0u32;
      let mut attempt = 0u32;
      loop {
         attempt = attempt.saturating_add(1);
         if !self.emit(Event::Connecting { attempt }).await {
            return;
         }

         let connect = tokio::time::timeout(
            self.config.connect_timeout,
            connect_async(self.config.url.trim()),
         );
         let result = tokio::select! {
            r = connect => r,
            () = self.shared.shutdown.notified() => return,
         };

         match result {
            Ok(Ok((ws, _response))) => {
               failures = 0;
               attempt = 0;
               self.shared.connected.store(true, Ordering::SeqCst);
               if !self.emit(Event::Connected).await {
                  return;
               }
               let end = self.session(ws).await;
               self.shared.connected.store(false, Ordering::SeqCst);
               match end {
                  End::Stop => return,
                  End::Closed => {
                     if !self.emit(Event::Closed).await || !self.config.reconnect_on_close {
                        return;
                     }
                  }
                  End::Lost(why) => {
                     if !self.emit(Event::ConnectionLost(why)).await {
                        return;
                     }
                  }
               }
            }
            Ok(Err(e)) => {
               if !self.emit(Event::ConnectFailed(e.to_string())).await {
                  return;
               }
            }
            Err(_) => {
               let why = format!("timed out after {:?}", self.config.connect_timeout);
               if !self.emit(Event::ConnectFailed(why)).await {
                  return;
               }
            }
         }

         let delay = self.config.backoff.delay(failures);
         failures = failures.saturating_add(1);
         if !self.emit(Event::Reconnecting { delay }).await {
            return;
         }
         if !self.wait(delay).await {
            return;
         }
      }
   }

   /// Sleep before reconnecting, holding outgoing messages meanwhile.
   /// `false` if the client shut down.
   async fn wait(&mut self, delay: std::time::Duration) -> bool {
      let sleep = tokio::time::sleep(delay);
      tokio::pin!(sleep);
      loop {
         tokio::select! {
            () = &mut sleep => return true,
            () = self.shared.shutdown.notified() => return false,
            msg = self.outgoing.recv(), if self.outgoing_open => match msg {
               Some(m) => self.hold(m),
               None => self.outgoing_open = false,
            },
         }
      }
   }

   async fn session(&mut self, ws: Ws) -> End {
      let (mut sink, mut stream) = ws.split();

      while let Some(m) = self.pending.pop_front() {
         if let Err(e) = sink.send(Message::Binary(m.encode_to_vec().into())).await {
            return End::Lost(e.to_string());
         }
      }

      loop {
         tokio::select! {
            () = self.shared.shutdown.notified() => {
               let _ = sink.send(Message::Close(None)).await;
               let _ = sink.close().await;
               return End::Stop;
            }
            frame = stream.next() => match frame {
               Some(Ok(Message::Binary(data))) => {
                  let event = match P::Receive::decode(data) {
                     Ok(packet) => Event::Packet(packet),
                     Err(e) => Event::Malformed(e),
                  };
                  if !self.emit(event).await {
                     return End::Stop;
                  }
               }
               Some(Ok(Message::Close(_))) => return End::Closed,
               // Text frames are not part of the protocol; pings are
               // answered by tungstenite itself.
               Some(Ok(_)) => {}
               Some(Err(e)) => return End::Lost(e.to_string()),
               None => return End::Lost("connection ended without a close frame".into()),
            },
            msg = self.outgoing.recv(), if self.outgoing_open => match msg {
               Some(m) => {
                  if let Err(e) = sink.send(Message::Binary(m.encode_to_vec().into())).await {
                     return End::Lost(e.to_string());
                  }
               }
               None => self.outgoing_open = false,
            },
         }
      }
   }
}
