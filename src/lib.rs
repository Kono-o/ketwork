//! Kono's networking: an auto-reconnecting WebSocket client that speaks
//! protobuf.
//!
//! Describe your messages with a [`Protocol`], then [`Client::connect`].
//! The client runs in the background, reconnects with exponential backoff
//! when the connection drops, and reports everything as [`Event`]s.
//!
//! It works from async code (it spawns onto the current Tokio runtime) and
//! from plain sync code such as a katatui `tick` (it then starts its own
//! single-threaded runtime on a background thread). Use
//! [`Client::try_recv`] / [`Client::try_iter`] to poll without blocking.
//!
//! ```no_run
//! use ketwork::{Client, ClientConfig, Event, Protocol};
//!
//! #[derive(Clone, PartialEq, prost::Message)]
//! struct Ping { #[prost(uint64, tag = "1")] n: u64 }
//!
//! struct Game;
//! impl Protocol for Game {
//!    type Send = Ping;
//!    type Receive = Ping;
//! }
//!
//! let mut client = Client::<Game>::connect(ClientConfig::localhost(8080))?;
//! client.send(Ping { n: 1 }).ok();
//! for event in client.try_iter() {
//!    match event {
//!       Event::Packet(ping) => println!("got {}", ping.n),
//!       other => println!("{other:?}"),
//!    }
//! }
//! # Ok::<(), ketwork::ConfigError>(())
//! ```

mod client;
mod config;
mod event;

pub use client::{Client, ClientSender, SendError};
pub use config::{Backoff, ClientConfig, ConfigError};
pub use event::Event;

pub use prost;

/// The message types a connection exchanges.
pub trait Protocol: Send + 'static {
   /// Messages the client sends.
   type Send: prost::Message + Default + Send + 'static;
   /// Messages the server sends.
   type Receive: prost::Message + Default + Send + std::fmt::Debug + 'static;
}
