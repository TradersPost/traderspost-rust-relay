# Rules for working on this package

For AI coding agents and for people. To build an app, use the template [traderspost-rust-server](https://github.com/TradersPost/traderspost-rust-server) instead. It does
the same as [traderspost-go-relay](https://github.com/TradersPost/traderspost-go-relay): a change of what it does belongs in both.

`cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test` has to pass before a change is done. The README says what is in which file.

1. **A token or ticket of TradersPost never leaves the server.** Not in an answer, a log or an error, and into the store only encrypted.
2. **A call is sent once.** `src/tests/calls.rs` has a test that the HTTP client does not repeat one by itself. Keep it.
3. **One renewal of a token at a time,** in all processes together. A refresh token works once.
4. **An outage signs nobody out.** Neither TradersPost nor the store may be down and cost somebody their sign-in.
5. **Your own code runs for a person in one process at a time.** The claim is given back only when the code has stopped.
6. **A future can be dropped at any `await`.** What must be finished, such as a renewal, runs in a task of its own.
7. **Locks are taken in one order:** sign-in, people, person, your own code, line. A `std` lock is never held over an `await`.
8. **One slow device holds up nobody.** What is written to a device goes into its own queue.
9. **The app is told when data is old.** When the connection to TradersPost is lost, the devices are disconnected.
10. No `unsafe` code. A change of what it does comes with a test, and the tests use no account and no network.
