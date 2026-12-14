# ketwork

An auto-reconnecting WebSocket client that sends and receives protobuf messages ([prost](https://docs.rs/prost)).

```rust
use ketwork::{Client, ClientConfig, Event, Protocol};

struct Game;
impl Protocol for Game { type Send = Input; type Receive = State; }

let mut client = Client::<Game>::connect(ClientConfig::localhost(8080))?;
client.send(Input::default()).ok();

// async:  while let Some(ev) = client.recv().await { ... }
// sync:   for ev in client.try_iter() { ... }   // e.g. inside katatui's App::tick
```

* Works inside a Tokio runtime or without one (it then runs on its own thread).
* Exponential backoff (`Backoff`), connect timeout, optional reconnect after a clean close.
* Messages sent while offline are held (up to the queue capacity) and delivered after reconnecting.
* Undecodable frames surface as `Event::Malformed` instead of vanishing.
* Dropping the `Client` closes the connection and stops the task.
* `ws://` only; `wss://` is rejected up front.
