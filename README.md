# traderspost-rust-relay

**A Rust crate for the server of a trading app on [TradersPost](https://traderspost.io).** It stands between your app and TradersPost. To the app it looks like TradersPost, so the app uses a
[TradersPost SDK](https://docs.traderspost.io) as always, with your address as its base URL. Your server holds the tokens and the live connections, decides
which calls the app may make, and runs your own code. You do not need it for an app that talks to TradersPost by itself.

You need [Rust](https://rustup.rs) 1.89 or newer. The crate is not on crates.io yet, so say where it is:

```toml
[dependencies]
traderspost-relay = { git = "https://github.com/TradersPost/traderspost-rust-relay", branch = "main" }
```

[`examples/server.rs`](examples/server.rs) is a whole server. It is a router of [axum](https://docs.rs/axum), so your own calls, pages and layers go next to it.

**To start an app, copy the template** [traderspost-rust-server](https://github.com/TradersPost/traderspost-rust-server): `tp new my-app --server rust` of the
[TradersPost command line](https://github.com/TradersPost/traderspost-cli) does that.

**The public API is not open to everyone yet.** The [documentation](https://docs.traderspost.io) has the news.

- **It can sleep.** It connects to TradersPost when a device connects, and disconnects half a minute after the last one left. Then it holds nothing open, and
  the next device wakes it. With `always_on` your own code runs for everybody who is signed in, with no device connected and again after a restart. That needs
  a host that never sleeps.
- **You decide where sign-ins are kept.** Without a `Store` they are in memory and end with the process. Write the five functions of
  [`Store`](src/store.rs) for your database, and set a `secret` of 32 characters or more: what the store gets is encrypted with it.
- **More than one process can run,** behind any load balancer, with the same store and secret. One of them renews a token at a time, and your own code runs for a
  person in one of them. When that process dies, another goes on with it within two minutes.
- **`Changes::before` sees every change before it is sent,** and can change it or refuse it. `after` gets the answer. A call is never sent twice.
- **`OwnCode::happened` can hear a thing twice, and miss one.** After an interruption there is a new snapshot: compare it with what you knew, and look at the
  open orders before you send one.
- The devices of a person share one connection for each kind of data in a process, and with it the
  [limits of a connection](https://docs.traderspost.io/docs/developer-resources/public-api-streaming).

Everybody trades only in accounts of their own: never use the sign-in of one person for another.

## On a real server

- **Your own code must not block.** It runs on [Tokio](https://tokio.rs), where a `std::thread::sleep` or a blocking database library stops others too. Use
  libraries for Tokio, or `tokio::task::spawn_blocking`.
- **Call `relay.stop()` at the end.** Another process then goes on with your own code at once, and not after a minute.
- **Put a proxy in front of it, or a host that has one.** That gives you HTTPS. It also cuts off who sends the head of a request very slowly, which `axum::serve`
  does not do.
- **Each device takes a file descriptor.** The system allows a process a number of them (`ulimit -n`). When they run out the others go on, and new ones wait.
- What goes wrong is written with [tracing](https://docs.rs/tracing). You see it with `tracing_subscriber::fmt::init()` or another subscriber.

## What it is made of

| Crate | What for |
| ----- | -------- |
| `traderspost` | The TradersPost SDK. It does the sign-in at TradersPost, and keeps the live connections |
| `tokio`, `tokio-util`, `futures-util` | Much at the same time, and stopping it in order |
| `axum`, `tower-http` | The web server and its WebSockets, and the headers that let a page of another address ask |
| `aes-gcm`, `hkdf`, `sha2` | The encryption of what goes into the store. They have no C code |
| `serde`, `serde_json`, `form_urlencoded`, `humantime` | JSON, forms and times |
| `tracing` | The log |

`reqwest` sends the calls. It comes with the SDK. There is no `unsafe` code in this crate.

## Work on it

```bash
cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test
```

The tests need no account and no network: they start a pretend TradersPost on this computer.

| File | What is in it |
| ---- | ------------- |
| `src/relay.rs`, `config.rs`, `people.rs`, `refused.rs` | What you call, and who is signed in |
| `src/store.rs`, `vault.rs` | What is kept, and its encryption |
| `src/sign_in.rs`, `sessions.rs` | The sign-in, and the renewal of tokens |
| `src/calls.rs` | The calls |
| `src/line.rs`, `tap.rs` | The live data, shared by the devices of a person |
| `src/tickets.rs`, `device.rs` | The connections of the devices |
| `src/own_code.rs` | Runs your own code, in one process at a time |

## License

[Apache 2.0](LICENSE)
