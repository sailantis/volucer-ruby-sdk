# Changelog

All notable changes to `volucer-worker` (the Ruby gem) are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[semantic versioning](https://semver.org/spec/v2.0.0.html).

Versions are also tagged in git, and the tag is what publishes to RubyGems — a change listed here
as unreleased is not installed by anyone until the tag exists.

## [Unreleased]

Nothing yet.

## [0.5.0] - 2026-12-30

Installed by `gem install volucer-worker` from this tag. A **minor** release: requests and
WebSocket events expose the authenticated user (`REMOTE_USER`) and the verified client
certificate from mutual TLS. A server without either sends nothing and nothing changes. The Rack
adapter also stops converting an already-normalised header list twice; no wire change.

### Added

- `Request#remote_user`, and `REMOTE_USER` and `AUTH_TYPE` in the Rack environment, for a request
  that volucer's `basic_auth` authenticated. A server without it sends nothing and nothing changes.
- `WebSocket#remote_user`, the same name on every event of an authenticated connection.
- `Request#client_cert_subject` and `Request#client_cert_cn`, read from the request head's
  `client_cert` object, and `SSL_CLIENT_VERIFY`, `SSL_CLIENT_S_DN` and `SSL_CLIENT_S_DN_CN` in the
  Rack environment for a connection volucer verified with mutual TLS. A server without it sends
  nothing and nothing changes.
- `WebSocket#client_cert_subject` and `WebSocket#client_cert_cn`, the same on every event of a
  connection that presented a verified client certificate.

### Changed

- **A response's headers are no longer converted twice.** `Rack.handler` normalised a Rack
  response into `[[name, value], ...]` String pairs, and `Worker#respond` then mapped that list
  again — one array allocation and two `to_s` calls per field, on a list that could not have
  changed. `Worker#wire_headers` now recognises a list already in wire shape and hands it over as
  it is, falling back to the map for a `Response` an application built itself. No wire change: the
  frames are byte-identical, which the existing suite's 201 tests confirm.

## [0.4.0] - 2026-12-09

Installed by `gem install volucer-worker` from this tag. A **minor** release: an `attach`
pool can now be deployed by handing its relay to a successor master, and the supervisor no
longer deletes a relay that is not its own.

### Added

- **Master hand-over for the `attach` supervisor.** `Supervisor.serve` publishes a `unix:` relay
  by binding a temporary name and atomically renaming it to the configured path. This lets a
  successor master take over while the predecessor continues serving; existing connections remain
  with the predecessor. At its next accept-loop wake, the predecessor detects the replacement and
  begins draining. On exit, it removes the path only if it still owns it, preserving the
  successor's socket. `USR2` requests the same drain. `HUP` and `USR1` produce a line identifying
  the process that received them.

- **`boot_id`, and a `Supervisor.boot_id` that stamps it.** A master stamps a unix-millisecond
  timestamp before its first fork, and every child inherits it and reports it as `boot_id` in
  `HELLO_ACK`. `Worker#boot_id=` is what the supervisor uses; a worker with no master honestly
  reports `0`. The value is ordered rather than opaque on purpose: a pid changes on every recycle
  whether or not the code did, so a pool mid-hand-over is visible as two `boot_id`s, and
  `volucer workers restart` can tell "a new master answered" from "the same one did again".

### Fixed

- **The `attach` supervisor could delete a live relay, and could not be handed over.** `listen`
  unlinked the configured path before binding, which deleted the socket a *running* predecessor was
  serving from, and `serve`'s `ensure` block unlinked it unconditionally, which deleted a
  *successor's* socket on a drained master's way out. Both are fixed by binding a temporary name and
  renaming it into place, and by removing the path only while it is still ours. `USR2` and `USR1`
  on a master are now handled too: the first drains, the second is answered rather than terminating
  a process whose access log volucer owns.

## [0.3.0] - 2026-12-09

Installed by `gem install volucer-worker` from this tag. A **minor** release: gRPC services
over the worker protocol, and server-owned WebSockets.

### Added

- **gRPC services.** `Volucer::Grpc::ServiceDispatcher` registers services by their gRPC name and
  answers calls: it unframes the request, decodes it into the message class the schema names, frames the
  reply, and maps a failure to a status code. A handler is an ordinary class with one method per RPC,
  named after it in snake_case; it implements no interface, because `protoc --ruby_out` emits messages
  only and there is no generated service class to implement.

  **The schema comes from the descriptor, not the method signature.** Ruby cannot answer "what class is
  this parameter" -- `Method#parameters` carries no types and `Method#return_type` does not exist -- so
  the method table is read from the `ServiceDescriptor` the generated file registers. The `.proto` stays
  the single source of truth, and a method the schema does not declare is caught at registration rather
  than at the first call. Implementing a subset is allowed; the rest answer `UNIMPLEMENTED` by name.

  `Volucer::Grpc::Context` carries call metadata (client headers without the HTTP envelope), the peer
  address, cookies, the TLS state, and a values bag for wrappers. `Volucer::Grpc::GrpcStatusException`
  raises any of the 17 codes by name. Handlers are resolved once, at registration, through a `resolver`,
  so a framework integration can pass its container.

  `google-protobuf` is required for this and nothing else; it is not a runtime dependency of the gem.

- **`Volucer::Grpc.load()` reads `grpc_services.rb`.** Registering services is the one part of a gRPC
  worker that has nothing to do with a framework, so the loader lives in the gem rather than being
  copied into each integration. A project with no file gets its dispatcher back unchanged; a file that
  exists but does not evaluate to a callable is refused at startup.

- **`Volucer::Grpc.frame` and `Volucer::Grpc.unframe`** are the wire framing, for a handler that builds
  its own replies.

- **`Worker#grpc(dispatcher)`** serves a dispatcher and nothing else, the counterpart of `on_grpc` plus
  `run` for a worker that also serves pages.

- **`Request#grpc_method` and `Request#cookies`.** The first validates a call path
  (`/pkg.Service/Method`, two dot-separated protobuf identifiers) before any query text is stripped, so
  a query string cannot make an invalid path look valid. The second is what a handler reads a session
  from, since a worker has no CGI environment.

- **`examples/grpc.proto`, `examples/serve_grpc.rb` and `examples/grpc_client.rb`** are the whole path:
  `protoc` output, a real service, and a client that reads the status out of the trailer section where
  gRPC puts it.

- **`test/test_grpc_end_to_end.rb`** drives a real gRPC call against the real server with a
  `protoc`-generated message, and asserts the status arrives in the trailers.
### Fixed

- **`GrpcResponse` is accepted as a handler's return value.** `on_grpc` was registering a block whose
  result the normaliser rejected, so the README's example raised `ProtocolError` on the first call.
  A call now has its own normaliser: `GrpcResponse` is taken as given, a `String` is the framed payload,
  and `nil` is a **successful** call with no message -- the opposite of what `nil` means for a page.

- **A failed gRPC call is no longer an HTTP 500.** The loop's exception path answered
  `Internal Server Error` for every request, including a call whose outcome belongs in the trailers and
  must be 200. A gRPC failure is now `INTERNAL` with the reason withheld; only an HTTP request still
  gets a 500.

- **A gRPC call never falls through to the HTTP block.** A page handler that happened to answer 200
  would have answered a call with a page the client cannot decode, which the server reports as
  `INTERNAL` -- an application bug disguised as a transport failure.

- **`base64` is no longer required.** It stopped being a default gem in Ruby 3.4, so `require 'base64'`
  failed under bundler on a modern Ruby and the suite could not run at all. The two call sites use
  `Array#pack('m0')`, which is what `services.rb` already did for the same reason.

- **Server-owned WebSockets.** `Worker#serve_websocket { }` serves sockets on `worker` and `attach`
  backends; `Worker#on_websocket { }` registers a block so a worker can serve pages and sockets. Events
  provide a `Volucer::WebSocket` with the connection ID, event type, message, and handshake URI and
  headers on `open`, allowing authentication at connection time. The return value sends the reply
  frame; block errors are reported without closing the connection.

  Volucer owns the socket and parses RFC 6455 frames, so idle connections use no worker slot. Each
  message is handled as an ordinary request, and the handshake advertises the `websocket` capability so
  only compatible workers receive events.

  `send`, `send_to`, and `publish` send to connections or channels; `join`, `leave`, and `channels`
  manage membership. `close` closes with a code, and the connection count reports the number of
  connections. `publish` reaches all channel members in one round trip; its `closed` result identifies
  slow clients disconnected with `1011`.

- **`Rpc#websocket` and `Volucer::WebSocketClient`** let cron jobs, queue consumers, and CLI tools use
  the same `websocket.*` namespace over `[rpc]`, targeting connections or channels without a worker slot.

## [0.2.0] - 2026-11-16

Installed by `gem install volucer-worker` from this tag. A **minor** release: the wire protocol
gains a capability the server opts into, and nothing a worker application does changes.

### Added

- **A request body whose length was not declared is read to `LAST`.** The gem now sets
  `stream_request_body` in its `HELLO_ACK`, which lets the server forward a body as the client
  produces it instead of buffering it first. The server only omits `body_len` from a `REQUEST` for
  a worker that advertised this, because an SDK that predates the field would read an absent
  length as `0` and take the first `BODY` frame for its own response — so an older worker is never
  sent a streamed body, and this cannot break one.

  `read_body` therefore accepts a `nil` length. `nil` means streamed, with `LAST` the only end
  signal; an explicit `0` stays a correctly empty body, and the two are not folded together. A
  declared length is still authoritative, so a body that ends early is still refused.

  A handler never sees the difference: `request.body` is one `String` either way. The saving is
  the server's, which no longer holds every concurrent upload in memory at once.

- **A note on where a job consumer lives.** `Volucer::Worker.connect.consume { }` is a separate
  process started through `[jobs.pool]`; the attach supervisor that `Worker#run` serves does not
  consume jobs. The README now says so, with the configuration that starts one.

### Fixed

- **The documented job outcomes were wrong.** `consume` said `nil` acknowledges, but the code
  acknowledges on any value that is not `false` and not a `String` — so a block returning its own
  result is done with the job either way. The old wording sent an operator looking for a bug that
  was not there. The doc comment and README table now match the code, which is what the protocol
  specification already said.

## [0.1.0] - 2026-10-23

First release: the worker protocol, the request/response exchange, the call plane, the Rack
adapter, and the attach supervisor.

[Unreleased]: https://github.com/sailantis/volucer-ruby-sdk/compare/v0.5.0...main
[0.5.0]: https://github.com/sailantis/volucer-ruby-sdk/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/sailantis/volucer-ruby-sdk/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/sailantis/volucer-ruby-sdk/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/sailantis/volucer-ruby-sdk/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/sailantis/volucer-ruby-sdk/releases/tag/v0.1.0
