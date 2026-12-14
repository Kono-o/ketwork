use crate::Protocol;
use std::fmt;
use std::time::Duration;

/// Something that happened on the connection.
#[non_exhaustive]
pub enum Event<P: Protocol> {
   /// A connection attempt started. `attempt` counts from 1 and resets
   /// after a successful connection.
   Connecting {
      /// Attempt number since the last successful connection.
      attempt: u32,
   },
   /// The WebSocket handshake succeeded.
   Connected,
   /// The server closed the connection cleanly. Unless
   /// [`reconnect_on_close`](crate::ClientConfig::reconnect_on_close) is
   /// set, this is the last event.
   Closed,
   /// An established connection dropped. A reconnect follows.
   ConnectionLost(String),
   /// A connection attempt failed. A retry follows.
   ConnectFailed(String),
   /// Waiting `delay` before the next attempt.
   Reconnecting {
      /// Time until the next attempt.
      delay: Duration,
   },
   /// A message from the server.
   Packet(P::Receive),
   /// A binary frame that did not decode as `P::Receive`. The connection
   /// stays open.
   Malformed(prost::DecodeError),
}

impl<P: Protocol> fmt::Debug for Event<P> {
   fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      match self {
         Event::Connecting { attempt } => f
            .debug_struct("Connecting")
            .field("attempt", attempt)
            .finish(),
         Event::Connected => f.write_str("Connected"),
         Event::Closed => f.write_str("Closed"),
         Event::ConnectionLost(e) => f.debug_tuple("ConnectionLost").field(e).finish(),
         Event::ConnectFailed(e) => f.debug_tuple("ConnectFailed").field(e).finish(),
         Event::Reconnecting { delay } => f
            .debug_struct("Reconnecting")
            .field("delay", delay)
            .finish(),
         Event::Packet(p) => f.debug_tuple("Packet").field(p).finish(),
         Event::Malformed(e) => f.debug_tuple("Malformed").field(e).finish(),
      }
   }
}
