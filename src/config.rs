use std::fmt;
use std::time::Duration;

/// How long to wait between reconnect attempts: starts at `initial`,
/// multiplies by `factor` after each failed attempt, never exceeds `max`.
#[derive(Clone, Debug, PartialEq)]
pub struct Backoff {
   /// First delay. Default 400 ms.
   pub initial: Duration,
   /// Upper bound. Default 5 s.
   pub max: Duration,
   /// Growth per failed attempt (values below 1 are treated as 1).
   /// Default 2.
   pub factor: f32,
}

impl Default for Backoff {
   fn default() -> Self {
      Backoff {
         initial: Duration::from_millis(400),
         max: Duration::from_secs(5),
         factor: 2.0,
      }
   }
}

impl Backoff {
   /// Always wait the same `delay`.
   pub fn fixed(delay: Duration) -> Self {
      Backoff {
         initial: delay,
         max: delay,
         factor: 1.0,
      }
   }

   /// The delay before reconnect attempt number `failures` (0-based).
   pub fn delay(&self, failures: u32) -> Duration {
      let factor = if self.factor.is_finite() {
         f64::from(self.factor.max(1.0))
      } else {
         1.0
      };
      let scale = factor.powi(failures.min(64) as i32);
      // Compare in f64 first: `mul_f64` panics on overflow.
      if self.initial.as_secs_f64() * scale >= self.max.as_secs_f64() {
         self.max
      } else {
         self.initial.mul_f64(scale)
      }
   }
}

/// Connection settings.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ClientConfig {
   /// The `ws://` URL to connect to.
   pub url: String,
   /// Reconnect timing.
   pub backoff: Backoff,
   /// Reconnect after the server closes the connection cleanly. Default
   /// `false`: a clean close ends the client with [`Event::Closed`](crate::Event::Closed).
   pub reconnect_on_close: bool,
   /// Give up on a connection attempt after this long. Default 5 s.
   pub connect_timeout: Duration,
   /// Capacity of the outgoing and incoming queues. Default 256.
   pub capacity: usize,
}

impl ClientConfig {
   /// Settings for `url` with default timing.
   pub fn new(url: impl Into<String>) -> Self {
      ClientConfig {
         url: url.into(),
         backoff: Backoff::default(),
         reconnect_on_close: false,
         connect_timeout: Duration::from_secs(5),
         capacity: 256,
      }
   }

   /// `ws://localhost:<port>/ws`.
   pub fn localhost(port: u16) -> Self {
      ClientConfig::new(format!("ws://localhost:{port}/ws"))
   }

   /// Set [`backoff`](ClientConfig::backoff).
   pub fn backoff(mut self, backoff: Backoff) -> Self {
      self.backoff = backoff;
      self
   }

   /// Set [`reconnect_on_close`](ClientConfig::reconnect_on_close).
   pub fn reconnect_on_close(mut self, on: bool) -> Self {
      self.reconnect_on_close = on;
      self
   }

   /// Set [`connect_timeout`](ClientConfig::connect_timeout).
   pub fn connect_timeout(mut self, timeout: Duration) -> Self {
      self.connect_timeout = timeout;
      self
   }

   /// Set [`capacity`](ClientConfig::capacity).
   pub fn capacity(mut self, capacity: usize) -> Self {
      self.capacity = capacity;
      self
   }

   pub(crate) fn validate(&self) -> Result<(), ConfigError> {
      let url = self.url.trim();
      let Some((scheme, rest)) = url.split_once("://") else {
         return Err(ConfigError::InvalidUrl(self.url.clone()));
      };
      if rest.is_empty() || rest.starts_with('/') {
         return Err(ConfigError::InvalidUrl(self.url.clone()));
      }
      if scheme.eq_ignore_ascii_case("wss") {
         return Err(ConfigError::TlsUnsupported(self.url.clone()));
      }
      if !scheme.eq_ignore_ascii_case("ws") {
         return Err(ConfigError::InvalidUrl(self.url.clone()));
      }
      if self.capacity == 0 {
         return Err(ConfigError::ZeroCapacity);
      }
      Ok(())
   }
}

/// A [`ClientConfig`] that cannot work.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConfigError {
   /// Not a `ws://host...` URL.
   InvalidUrl(String),
   /// `wss://` needs TLS, which ketwork does not bundle.
   TlsUnsupported(String),
   /// Queues need room for at least one message.
   ZeroCapacity,
   /// The background runtime or thread could not be started.
   Runtime(String),
}

impl fmt::Display for ConfigError {
   fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      match self {
         ConfigError::InvalidUrl(u) => write!(
            f,
            "invalid websocket url {u:?} (expected ws://host[:port][/path])"
         ),
         ConfigError::TlsUnsupported(u) => {
            write!(f, "{u:?}: wss:// (TLS) is not supported; use ws://")
         }
         ConfigError::ZeroCapacity => f.write_str("queue capacity must be at least 1"),
         ConfigError::Runtime(e) => write!(f, "could not start the network task: {e}"),
      }
   }
}

impl std::error::Error for ConfigError {}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn backoff_grows_and_caps() {
      let b = Backoff::default();
      assert_eq!(b.delay(0), Duration::from_millis(400));
      assert_eq!(b.delay(1), Duration::from_millis(800));
      assert_eq!(b.delay(10), Duration::from_secs(5));
      assert_eq!(b.delay(u32::MAX), Duration::from_secs(5));
      let weird = Backoff {
         factor: f32::NAN,
         ..Backoff::default()
      };
      assert_eq!(weird.delay(3), Duration::from_millis(400));
      assert_eq!(
         Backoff::fixed(Duration::from_millis(7)).delay(9),
         Duration::from_millis(7)
      );
   }

   #[test]
   fn url_validation() {
      assert!(ClientConfig::localhost(1).validate().is_ok());
      assert!(ClientConfig::new("WS://host").validate().is_ok());
      for bad in ["", "localhost:80", "http://x", "ws://", "ws:///path"] {
         assert!(
            matches!(
               ClientConfig::new(bad).validate(),
               Err(ConfigError::InvalidUrl(_))
            ),
            "{bad}"
         );
      }
      assert!(matches!(
         ClientConfig::new("wss://x").validate(),
         Err(ConfigError::TlsUnsupported(_))
      ));
      assert_eq!(
         ClientConfig::localhost(1).capacity(0).validate(),
         Err(ConfigError::ZeroCapacity)
      );
   }
}
