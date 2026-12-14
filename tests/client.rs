//! ketwork integration tests against a local WebSocket server.
use futures_util::{SinkExt, StreamExt};
use ketwork::{Backoff, Client, ClientConfig, Event, Protocol, SendError};
use prost::Message as _;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
   #[prost(uint64, tag = "1")]
   n: u64,
}

struct P;
impl Protocol for P {
   type Send = Num;
   type Receive = Num;
}

const T: Duration = Duration::from_secs(5);

fn fast(port: u16) -> ClientConfig {
   ClientConfig::new(format!("ws://127.0.0.1:{port}/ws"))
      .backoff(Backoff::fixed(Duration::from_millis(50)))
}

/// Accept one connection and echo every binary frame with n + 1.
/// After `close_after` messages, close cleanly.
async fn echo_server(listener: TcpListener, close_after: usize) {
   let (tcp, _) = listener.accept().await.unwrap();
   let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
   let mut seen = 0;
   while let Some(Ok(msg)) = ws.next().await {
      if let Message::Binary(b) = msg {
         let n = Num::decode(b).unwrap().n;
         ws.send(Message::Binary(Num { n: n + 1 }.encode_to_vec().into()))
            .await
            .unwrap();
         // Also send garbage once, which must surface as Malformed.
         if seen == 0 {
            ws.send(Message::Binary(vec![0xff, 0xff, 0xff].into()))
               .await
               .unwrap();
         }
         seen += 1;
         if seen == close_after {
            ws.close(None).await.unwrap();
            // Drain until the client acknowledges.
            while let Some(Ok(_)) = ws.next().await {}
            return;
         }
      }
   }
}

async fn next_packet(client: &mut Client<P>) -> Vec<Event<P>> {
   let mut seen = Vec::new();
   loop {
      let ev = tokio::time::timeout(T, client.recv())
         .await
         .expect("timed out")
         .expect("closed");
      let done = matches!(ev, Event::Packet(_));
      seen.push(ev);
      if done {
         return seen;
      }
   }
}

#[tokio::test]
async fn round_trip_malformed_and_clean_close() {
   let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
   let port = listener.local_addr().unwrap().port();
   let server = tokio::spawn(echo_server(listener, 2));

   let mut client = Client::<P>::connect(fast(port)).unwrap();
   client.send(Num { n: 41 }).unwrap();
   let evs = next_packet(&mut client).await;
   assert!(evs.iter().any(|e| matches!(e, Event::Connected)), "{evs:?}");
   assert!(matches!(evs.last(), Some(Event::Packet(Num { n: 42 }))));
   assert!(client.is_connected());

   let ev = tokio::time::timeout(T, client.recv())
      .await
      .unwrap()
      .unwrap();
   assert!(matches!(ev, Event::Malformed(_)), "{ev:?}");

   client.send(Num { n: 1 }).unwrap();
   let evs = next_packet(&mut client).await;
   assert!(matches!(evs.last(), Some(Event::Packet(Num { n: 2 }))));

   // Clean close ends the client (reconnect_on_close is off).
   let ev = tokio::time::timeout(T, client.recv())
      .await
      .unwrap()
      .unwrap();
   assert!(matches!(ev, Event::Closed), "{ev:?}");
   assert!(
      tokio::time::timeout(T, client.recv())
         .await
         .unwrap()
         .is_none()
   );
   assert!(!client.is_connected());
   assert!(matches!(
      client.send(Num { n: 0 }),
      Err(SendError::Closed(_))
   ));
   server.await.unwrap();
}

#[tokio::test]
async fn messages_sent_while_offline_are_delivered_after_connecting() {
   // Reserve a port, then free it so the first attempts fail.
   let port = TcpListener::bind("127.0.0.1:0")
      .await
      .unwrap()
      .local_addr()
      .unwrap()
      .port();
   let mut client = Client::<P>::connect(fast(port)).unwrap();
   client.send(Num { n: 9 }).unwrap();

   let mut failed = false;
   while !failed {
      let ev = tokio::time::timeout(T, client.recv())
         .await
         .unwrap()
         .unwrap();
      failed = matches!(ev, Event::ConnectFailed(_));
   }

   let listener = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
   let server = tokio::spawn(echo_server(listener, 1));
   let evs = next_packet(&mut client).await;
   assert!(
      matches!(evs.last(), Some(Event::Packet(Num { n: 10 }))),
      "{evs:?}"
   );
   drop(client);
   server.await.unwrap();
}

#[tokio::test]
async fn dropped_connection_reconnects() {
   let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
   let port = listener.local_addr().unwrap().port();
   // First server: accept then drop without a close frame.
   let first = tokio::spawn(async move {
      let (tcp, _) = listener.accept().await.unwrap();
      let ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
      drop(ws);
      listener
   });
   let mut client = Client::<P>::connect(fast(port)).unwrap();
   let listener = first.await.unwrap();
   let mut lost = false;
   while !lost {
      let ev = tokio::time::timeout(T, client.recv())
         .await
         .unwrap()
         .unwrap();
      lost = matches!(ev, Event::ConnectionLost(_));
   }
   let server = tokio::spawn(echo_server(listener, 1));
   client.send(Num { n: 1 }).unwrap();
   let evs = next_packet(&mut client).await;
   assert!(
      matches!(evs.last(), Some(Event::Packet(Num { n: 2 }))),
      "{evs:?}"
   );
   drop(client);
   server.await.unwrap();
}

#[test]
fn works_without_a_runtime_and_stops_on_drop() {
   // Nothing listens here; the client must keep retrying on its own thread
   // and stop once dropped.
   let port = std::net::TcpListener::bind("127.0.0.1:0")
      .unwrap()
      .local_addr()
      .unwrap()
      .port();
   let mut client = Client::<P>::connect(fast(port)).unwrap();
   let sender = client.sender();
   let start = std::time::Instant::now();
   let mut retried = false;
   while !retried && start.elapsed() < T {
      for ev in client.try_iter() {
         retried |= matches!(ev, Event::Reconnecting { .. });
      }
      std::thread::sleep(Duration::from_millis(10));
   }
   assert!(retried);
   drop(client);
   // The task notices the shutdown and drops its receiver.
   let start = std::time::Instant::now();
   loop {
      match sender.send(Num { n: 0 }) {
         Err(SendError::Closed(_)) => break,
         _ if start.elapsed() > T => panic!("background task did not stop"),
         _ => std::thread::sleep(Duration::from_millis(10)),
      }
   }
}

#[test]
fn rejects_bad_configs() {
   assert!(Client::<P>::connect(ClientConfig::new("http://x")).is_err());
   assert!(Client::<P>::connect(ClientConfig::new("wss://x")).is_err());
}
