# Clients

Clients reach a cluster through a session. Usually the client is a gateway: a process that
speaks the outside world's protocol (FIX, HTTP, a feed) on one side and holds a session with the
cluster on the other. `ClusterClient` keeps that session open across failovers; `client::Client`
is the same logic without tokio, for a caller that does its own IO.

## A session

```rust,no_run
use std::time::Duration;

use turbofan::ClusterClient;
use turbofan::client::Event;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let members = ["10.0.0.1:7101", "10.0.0.2:7101", "10.0.0.3:7101"];
    let mut session = ClusterClient::connect(members, 1, b"desk1:secret", Duration::from_millis(500))?;
    session.send(b"hello".to_vec()).await?;
    while let Some(event) = session.recv().await {
        match event {
            Event::Opened(id) => println!("session {id} open"),
            Event::Message(response) => println!("{} bytes", response.len()),
            Event::Lost { from, to, .. } => println!("missed responses {from} to {}", to - 1),
            Event::Closed { reason, unapplied, .. } => {
                println!("closed: {reason:?}, {unapplied} messages never applied");
                break;
            }
            // A later version may tell a client more.
            _ => {}
        }
    }
    Ok(())
}
```

`connect` takes every member's client address, the cluster's service ID, the credentials the
service's `authenticate` checks, and how often to send a keepalive while idle: well under the
cluster's session timeout (10 s by default), or the leader closes the session as gone.

It returns at once. A task of its own connects to the members in turn until one answers; a
follower redirects it to the leader, and with no leader yet it tries the next member after a
pause. Dropping the `ClusterClient` stops the task; `close` ends the session first, so the
service sees `CloseReason::Client` at once rather than `Timeout` later.

## What it guarantees

While a session lasts, through any number of failovers and dropped connections:

- **Every message is applied exactly once, in the order sent.** `send` returns the message's
  `client_seq`, and the client holds it until the cluster says it's applied. After a failover it
  reattaches to the same session on the new leader and resends what's held; the cluster drops
  any it has already applied.
- **Every response arrives exactly once, in order.** The cluster numbers each session's
  responses, and keeps the latest for a client that reattaches, which tells it the last it saw.
  The client drops any it has seen.

`Event::Opened` comes again after each failover, with the same session ID.

`applied()` is a `tokio::sync::watch` of the highest `client_seq` the cluster has applied: every
message up to it is in the log, committed and applied, whether or not the service answered it. A
gateway that forwards messages from elsewhere uses it to know when to let go of one: acknowledge
it upstream, or drop it from a journal of its own.

```rust,no_run
# use std::time::Duration;
# use turbofan::ClusterClient;
# async fn forward(session: &ClusterClient) -> Result<(), Box<dyn std::error::Error>> {
let seq = session.send(b"order".to_vec()).await?;
let mut applied = session.applied();
applied.wait_for(|&done| done >= seq).await?;
// The order is in the cluster: tell whoever sent it.
# Ok(())
# }
```

## Whether it's connected

`status()` is a `watch` too, of whether the session is open on a connection to the leader. While it
isn't, `send` goes on taking messages, up to the limit below, and holds them: they're applied once
the client is back, which may be later than whoever sent them wants. A gateway watches it to stop
taking orders, say, or raise an alert:

```rust,no_run
# use turbofan::ClusterClient;
# async fn watch(session: &ClusterClient) {
let mut status = session.status();
// An error is the session over.
while status.changed().await.is_ok() {
    let connected = status.borrow_and_update().connected;
    println!("{}", if connected { "open for orders" } else { "the cluster can't be reached" });
}
# }
```

A failover shows as a moment disconnected, so wait a little before raising an alert. The watch has
the latest only: a drop too short to see is still an `Event::Opened` again. And connected isn't
applied: `applied()` says what the cluster has. A leader that vanishes without closing the
connection, as on losing power, is noticed once it has left three keepalives unanswered, which the
keepalive given to `connect` sets.

## Many at once

A gateway with many to send hands them over together: `send_batch` sends each, in order, and
returns their `client_seq`s, a range. It's one call to the client's task, not one a message, and
they're written to the connection together. It sends all of them or none: refused as `send`
would refuse any one of them, it sends nothing, so a batch is never half sent. And `recv_many`
takes the responses that have arrived, up to a limit, waiting for one if there are none: a
gateway answering as they come reads them, then sends what they call for in a batch.

```rust,no_run
# use turbofan::ClusterClient;
# use turbofan::client::Event;
# async fn gateway(session: &mut ClusterClient) -> Result<(), Box<dyn std::error::Error>> {
let mut events = Vec::new();
while session.recv_many(&mut events, 256).await > 0 {
    let mut orders = Vec::new();
    for event in events.drain(..) {
        if let Event::Message(response) = event {
            orders.push(response); // Whatever the responses call for.
        }
    }
    session.send_batch(orders).await?;
}
# Ok(())
# }
```

## Queries

A query reads the state without logging anything, if the service answers queries (see
[Services][services]): `query` sends one and waits for its answer. Queries go beside messages,
not in their order, and any number up to `client::MAX_QUERIES` (4096) may be in flight at once,
from tasks of their own.

```rust,no_run
# use turbofan::ClusterClient;
# async fn price(session: &ClusterClient) -> Result<(), Box<dyn std::error::Error>> {
let answer = session.query(b"AAPL".to_vec()).await?;
# Ok(())
# }
```

The answer reflects every message the cluster had applied when the query was sent, any client's,
as of one moment between then and the answer. A message this client sent but the cluster hasn't
yet applied may be missing: to read its own, a client waits for `applied()` to pass its
`client_seq` first. A query is never logged, so it's never kept for a failover either: one in
flight as the leader changes is asked again of the new one, and answered once.

`QueryError` says why there's no answer:

- **`Busy`**: the leader had too many waiting. Ask again.
- **`Unsupported`**: the service doesn't take this one. Asking again won't help.
- **`Closed`**: the session closed first.
- **`Full`** or **`TooLong`**: refused before it was sent, as `send` refuses a message.

## Credentials that expire

The client sends its credentials each time it connects, not only the first: after a failover, or a
dropped connection, the leader checks them again. `connect` sends the same ones every time, so if
they've expired, or been rotated, they're refused, and the session is over. For those, give
`connect_with` a function that it asks for them as it connects:

```rust,no_run
# use std::time::Duration;
# use turbofan::ClusterClient;
# async fn fetch_token() -> Result<Vec<u8>, std::io::Error> { Ok(Vec::new()) }
# fn connect() -> Result<(), Box<dyn std::error::Error>> {
let members = ["10.0.0.1:7101", "10.0.0.2:7101", "10.0.0.3:7101"];
let credentials = || async { fetch_token().await.ok() };
let session = ClusterClient::connect_with(members, 1, credentials, Duration::from_millis(500), None)?;
# Ok(())
# }
```

Here a failover waits for the token to be fetched, and can't end while it can't be. To avoid both,
fetch it ahead of time, and hand over the latest:

```rust,no_run
# use std::time::Duration;
# use turbofan::ClusterClient;
# fn connect(token: tokio::sync::watch::Receiver<Vec<u8>>) -> Result<(), Box<dyn std::error::Error>> {
# let members = ["10.0.0.1:7101"];
// `token`: a `watch::Receiver` of what a task of your own fetches before the last one expires.
let credentials = move || std::future::ready(Some(token.borrow().clone()));
let session = ClusterClient::connect_with(members, 1, credentials, Duration::from_millis(500), None)?;
# Ok(())
# }
```

It's asked once a second at most, and what it gave serves any connection made meanwhile, so don't
give a token about to expire. If it gives `None`, or nothing within five seconds, it's asked again a
second later; it's the caller's to log why. Until it gives some the client stays disconnected, and
the cluster closes the session at its session timeout, as it would any client that's gone.

The service must give them all the same principal: a client that reattaches as anyone else is
refused, which closes the session. The last argument is the `ClientTls`, for a cluster with TLS.

## When it doesn't hold

A session is the unit of the guarantee. It ends when:

- **The client closes it**, or the process holding it stops. Messages it held but the cluster
  hadn't applied are gone: `Event::Closed` counts them as `unapplied`. A gateway that restarts
  opens a new session, and must find out what the cluster has (by asking the service) before it
  sends again. Keep what outlives a session by principal, not session, in the service, so the
  new session can see it.
- **The leader hears nothing from it for the session timeout**, a client cut off too long: the
  session closes with `CloseReason::Timeout`.
- **The service closes it**: `CloseReason::Service`.
- **The service refuses its credentials**: `CloseReason::Refused`, with no session opened, or,
  refused as the client reattaches, with the one it had over (see
  [Credentials that expire](#credentials-that-expire)). A
  cluster at `MAX_SESSIONS` refuses with `CloseReason::NoSession`, which is also the answer to
  reattaching to a session that has since closed, or to one a promoted or restored cluster
  opened under the same ID after it split from the client's (the client names the epoch it was
  opened in).
- **The client reattaches to a cluster that has less of the session than it saw**: messages it
  knew applied, or responses, that a standby promoted without all of it lost (see
  [Members][membership]). It's judged by what the session had as the new cluster began, not by
  what it has since, which may make up the number with responses of the new cluster's own. It can't resend messages it had let go of, nor the cluster the
  responses again, so it closes the session, with `CloseReason::Diverged`; `unapplied` counts
  the messages the new cluster never applied.

And within a session, responses can be lost: the cluster keeps `egress_ring_entries` (8192 by
default) for each session, so a client away while more were sent misses some. It gets
`Event::Lost { from, to }`: responses `from` up to `to`, not including `to`, never arrive. Size
the ring for a gateway's messages in flight times the responses each can cause, and have the
service answer a request for what was missed (an order's state, say) if it matters.

## Backpressure

- `send` refuses past `client::MAX_UNACKED` (4096) messages held but not yet applied:
  `SendError::Full`. Read responses and try again. `send_batch` refuses a batch that doesn't fit
  whole, so one of more than 4096 is always refused.
- The client queues 4096 events for `recv`; past that, it stops reading the connection until
  they're taken. Keep reading.
- `query` refuses past `client::MAX_QUERIES` (4096) waiting: `QueryError::Full`. A leader with
  too many waiting from every client refuses one as `QueryError::Busy`.
- A leader with 64 MiB of proposals not yet committed (`max_uncommitted_bytes`) takes nothing
  more from clients until they commit. Clients see this as latency, not an error.
- A client too slow to read what the leader sends it is disconnected. It reconnects, and the
  responses it missed are sent again from the ring.

A message is at most `codec::MAX_PAYLOAD_BYTES` (64 KiB): `send` refuses a longer one with
`SendError::TooLong`.

## TLS

A cluster with TLS (see [Running a cluster][running]) takes `ClusterClient::connect_tls`, with a
`tls::ClientTls` loaded from the CA that signed the nodes' certificates. Clients present no
certificate: they're who their credentials say.

```rust,no_run
# use std::path::Path;
# use std::time::Duration;
# use turbofan::ClusterClient;
use turbofan::tls::ClientTls;
# async fn tls() -> Result<(), Box<dyn std::error::Error>> {
let tls = ClientTls::load(Path::new("ca.pem"), None)?;
let session = ClusterClient::connect_tls(["10.0.0.1:7101"], 1, b"desk1:secret", Duration::from_millis(500), tls)?;
# Ok(())
# }
```

## Doing your own IO

`client::Client` is the session logic alone, sans-IO, as the cluster's core is: for a gateway on
another runtime, or one that polls its sockets itself. The caller:

1. connects to `Client::target()`, and calls `on_connected`;
2. feeds it every frame read with `on_frame`, and writes what `take_frames` returns;
3. calls `on_tick` by `next_deadline`, for keepalives;
4. drops the connection and connects to the new target when `take_reconnect` says so (at once,
   or after a pause), and calls `on_disconnected` when a connection fails or drops;
5. takes what the cluster said with `poll_event`, and queries' answers with `poll_answer`.

`set_credentials` replaces what the next connection sends. `send`, `applied` and `close` are as on
`ClusterClient`; `query` returns the query's ID, which
its `client::Answer` has; `status` is as it stands now. The task behind `ClusterClient`, `run`
in `src/remote.rs`, is this loop on tokio, and the place to start.

[membership]: membership.md
[running]: running.md
[services]: services.md
