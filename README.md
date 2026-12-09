# volucer-ruby-sdk

Ruby bindings for [volucer](https://github.com/sailantis/volucer): the `kv`, `lock` and
`jobs` services, and the worker protocol.

The specification is [`docs/worker-protocol.md`](https://github.com/sailantis/volucer/blob/main/docs/worker-protocol.md)
in the server repository. This gem is the other end of it, beside the PHP one in
[`sailantis/volucer-php-sdk`](https://github.com/sailantis/volucer-php-sdk) and the Python
one in [`sailantis/volucer-python-sdk`](https://github.com/sailantis/volucer-python-sdk). All
four implement the same document rather than each other, and the wire-format tests in each
assert the same frozen bytes.

## Which half you want

There are two ways to reach volucer from Ruby, and most deployments want the first.

**`Rpc` — the services, without changing how your app is served.** You keep Puma, Falcon or
Thin, keep your container, keep your process model. Your app gains volucer's `kv`, `lock` and
`jobs` by dialling a socket volucer gives every request:

```ruby
rpc = Volucer::Rpc.connect(env: env)      # `env` is the Rack environment
rpc.kv('cache').set('greeting', 'hello')
```

That is the whole setup, and it is what the rest of this gem is arranged around. See
[Reaching `kv`, `lock` and `jobs` without being a worker](#reaching-kv-lock-and-jobs-without-being-a-worker).

**`Worker` — let volucer serve the app instead of Puma.** The application boots once and volucer
sends it requests over the child's stdin/stdout, so a framework's bootstrap cost stops being
charged per request — a Rails boot is milliseconds, and on a small route it is most of the
request. This is worth it only if you want the channel itself: recycling on RSS, no HTTP framing
on the hot path, one process per slot. If you are happy with Puma, **use the `upstream` backend
instead** — volucer supervises Puma over HTTP, needs no gem at all, and is what the plan
recommends first.

## Reaching `kv`, `lock` and `jobs` without being a worker

Everything above needs a worker's channel. A **Rack application served by FastCGI has no such
channel** — it exists for one request and can only answer the frame it was handed — so volucer
serves the same namespaces on a socket the application *dials*, `[rpc]`, and this gem provides the
client:

```toml
[backends.app]
kind     = "external"
socket   = "unix:/run/php/php8.3-fpm.sock"
services = ["kv.cache", "lock", "jobs"]

[kv.cache]
driver = "memory"

[rpc]
listen = "unix:/run/volucer/rpc.sock"
```

```ruby
rpc = Volucer::Rpc.connect(env: env)      # `env` is the Rack environment

rpc.kv('cache').set('greeting', 'hello')
rpc.kv('cache').get('greeting')           # => "hello"

holder = rpc.lock.acquire('pdf:create')   # => an id, or nil for contention
rpc.lock.release('pdf:create', holder)

rpc.jobs('mail').push('SendEmail', payload: '{"to":"a@b"}')
```

**Pass `env:` and volucer does the configuring.** It writes `VOLUCER_RPC` and `VOLUCER_RPC_TOKEN`
into every request the backend serves — as CGI parameters under FastCGI, or as `X-Volucer-Rpc`
headers for an `upstream` origin, which Rack presents as `HTTP_X_VOLUCER_RPC`. One deployment
states the address once, in one file, and both sides read it. The process's own `ENV` is *not*
where those arrive, which is why the `env:` argument exists; a CLI script or a queue consumer
omits it and gets `ENV`, which is correct there.

Nothing is dialled by `connect` — a request that never touches a store pays for neither a socket
nor a failed connect — and a backend whose `services` list is empty still gets a plane: the *call*
fails, with the missing variable named, so a request that never touches a store keeps working and
the one that does gets an error pointing at the deployment.

### What is different from a worker's channel

| | A worker's channel | `[rpc]` |
| --- | --- | --- |
| Handshake | `HELLO`/`HELLO_ACK` once | none — version and checksum policy are settled by the frames |
| Identity | the connection | a `token` on every `CALL` |
| Deadline | the protocol guarantees an answer | the client's, default **10 s** |
| Undecided calls | impossible | `ProtocolError#unknown?` |

The deadline is the one thing to plan for: it has to cover a `lock.acquire` that was asked to
**wait**, or the call is abandoned mid-wait and the lock's state is unknown. Ask for a longer one —
`Volucer::Rpc.connect(timeout: 30)` — rather than treating a timeout as contention.

### Bytes, and where they are base64

The server stores opaque bytes, and the JSON codec cannot carry a byte above `0x7f`, so every field
it treats as bytes is base64 on the wire: a KV key, a KV value, a job payload. A lock's `resource`
is the exception, because a name is a name. `Kv` and `Jobs` do this encoding for you; it matters
when you read the wire or write to the same storage from another language.

A KV value is JSON by default, so `set('k', { 'a' => 1 })` returns the Hash it was given. A value
that is a **binary** `String` is sent as given rather than JSON-wrapped — the opt-out a caller who
compressed or encrypted it needs. `Kv#serializer(encode, decode)` replaces the pair entirely.

### Two units, and one of them is easy to get wrong

A KV `ttl` is **seconds**; a lock's `ttl` and `wait` are **microseconds**. Copying one into the
other produces a lock held for a month, or a cache entry that expires before the response is
written.

```ruby
rpc.kv('cache').set('session', data, ttl: 3600)          # an hour
rpc.lock.acquire('pdf:create', ttl: 30_000_000)          # thirty seconds
```

## What a worker is

Worker mode boots an application once and serves many requests from that process, instead of
booting it per request. It is the RoadRunner/Swoole/FrankenPHP value proposition, and it is
why a real framework's bootstrap cost stops being charged on every request — a Rails boot is
milliseconds, and on a small route it is most of the request.

A Ruby application already has servers that do this — Puma, Falcon, Thin. The reason to use
this SDK instead is the channel rather than the model: it runs over the child's stdin/stdout
(or a loopback socket on Windows), so the application keeps its own process, its own
container and its own warm caches, and volucer supervises it without wrapping it in a
protocol library first.

## Install

```console
gem install volucer-worker
```

Or, in a Gemfile:

```ruby
gem 'volucer-worker'
```

No runtime dependencies beyond the standard library, deliberately: a worker SDK is loaded
before an application's own gems are known to work, and a dependency here is a failure mode
unrelated to the protocol.

The one exception is opt-in and never loaded unless you use it: **gRPC needs `google-protobuf`**,
because a dispatcher reads its schema from the descriptor the generated file registers. A worker that
serves pages only needs nothing beyond the standard library, and the suite passes with the gem absent.

## A worker, in three lines

Any Rack application works, including a Rails app:

```ruby
require 'volucer'
require 'my_app'

Volucer::Worker.connect.run(&Volucer::Rack.handler(MyApp.new))
```

`Volucer::Worker.connect` honours `VOLUCER_WORKER_SOCKET` and falls back to stdio. It is the
call a worker file should make; `Volucer::Worker.create` is the explicit-streams form, used
when you are binding streams yourself — including when the connection was opened by somebody
else, which is what the `attach` backend needs.

The variable carries either form, and `connect` decides from its prefix:

| value | transport |
| --- | --- |
| `127.0.0.1:34567` | loopback TCP — the ephemeral port the server bound |
| `unix:/run/volucer/worker.0.sock` | a unix socket, from `socket = "unix:/run/volucer/worker"` |

`Volucer.unix_path` is the whole of the decision and returns `nil` for a TCP address, so the
connection code has one branch. `unix:` is the same convention the server's configuration uses for
`external`, `attach` and the worker `socket` key, so there is one spelling rather than a fourth.

## Attaching instead of spawning

The `worker` backend starts your process. The `attach` backend does not: it *dials* a relay
that a supervisor in your own process listens on, and holds one connection per slot. That is
the shape that lets a supervisor fork its workers after booting the application once, so every
child inherits the interpreter, the loaded classes and Rails' initialisation instead of paying
for them again.

The split matters: **volucer cannot own the fork.** It has to happen in the application's
process, because the side that owns the listening socket has to be the side that owns the fork
— and because `fork` in a process that already has threads is not something a library can
decide safely. So the fork lives in `Volucer::Supervisor`, and you call it:

```ruby
# supervisor.rb — boot once, then fork
require "volucer"
require_relative "config/environment"     # Rails' own boot

# Boot before the fork: whatever this closes over is inherited by every child.
handler = Volucer::Rack.handler(Rails.application)

Volucer::Supervisor.serve(nil, handler)      # or "unix:/run/app/workers.sock"
```

```toml
[backends.rails]
kind    = "attach"
workers = 16
```

**The address can be written once.** With `nil` as the first argument the supervisor reads
`VOLUCER_RELAY_SOCKET`, and so does the server when `relay` is omitted:

```ini
# the unit file, or a container's environment
Environment=VOLUCER_RELAY_SOCKET=unix:/run/app/workers.sock
```

That is the counterpart of `VOLUCER_WORKER_SOCKET`, for the mirror-image reason: that one is set
*by* the server on a child it spawned, so a supervisor cannot read it — no child was spawned. This
one is set by the operator, and both sides read it. A value passed to `serve`, or a `relay` key in
the file, still wins, so a stale variable cannot move a deployment. `Supervisor.relay` is that
resolution on its own.

`children` caps how many workers may run at once, and omitting it means **no cap**, which is
what an `attach` deployment wants: volucer dials `workers` times at startup and holds one
connection per slot, so the live children are already bounded by that number. A cap **below**
`workers` is not a queue — the surplus dials sit unaccepted in the listen backlog while the pool
waits for a handshake no child is there to send.

Each child serves exactly one connection and exits. That is what makes recycling cheap — when
`max_requests` is reached volucer closes the slot, the child sees end-of-file, exits, and the
supervisor forks a replacement for the next connection. The supervisor reaps its children, so
a long-lived one does not fill the process table with zombies.

**Unix only.** `Process.fork` does not exist on Windows, and `serve` raises there rather than
silently running a single process. Use `kind = "worker"` or `kind = "upstream"` on Windows.

**Boot before the fork, connect after it.** The application and its loaded classes are
inherited by every child, which is the saving. An *open connection* must not be: every child
would inherit the socket and they would take turns reading from it. Rails is safe here because
ActiveRecord checks connections out lazily, per request, and `ActionDispatch::Executor` returns
them to the pool afterwards — which is why `Volucer::Rack.handler` is the right wrapper for a
Rails app and a bare `proc` is not.

### Deploying: a master hand-over

Workers inherit the loaded classes and process state from their master. Restarting workers therefore
runs the same code; deploying new code requires starting a successor master on the same relay.

`Supervisor.listen` publishes a Unix socket path by binding a temporary name and renaming it to the
configured path with `File.rename`. The rename is atomic, so clients can connect to either the
predecessor or the successor without an interval when the path is absent. Connections already held
by the predecessor remain with it, allowing established requests to finish there.

The predecessor then:

* detects the path replacement at its next accept-loop wake and begins draining;
* removes the path on exit only if it still owns it, preserving the successor's socket.

No signal is required for this hand-over. A service manager can send `USR2` to request the same
drain. `HUP` and `USR1` produce a line identifying the process that received them; the master does
not reload configuration or maintain an access log.

```sh
# 1. atomically place the new code on disk
# 2. start the successor (in its own unit or with `command =` under attach)
# 3. roll the pool by re-dialing idle slots to the successor
volucer workers restart --config /etc/volucer/volucer.toml
# 4. the predecessor drains after the pool has moved to the successor
```

`Supervisor.boot_id` returns the Unix-millisecond timestamp the master sets before its first fork.
Each child inherits this value and reports it as `boot_id` in the handshake. Because the value is
shared by a master's children, it distinguishes masters even as worker PIDs change during
recycling. During a hand-over, the pool can report both masters' `boot_id` values.

This hand-over requires a `unix:` relay; a `host:port` relay has no path to rename. Windows does not
support `Process.fork` or renaming a socket path, so deploy there by restarting the master.

### Writing a supervisor yourself

`Volucer::Supervisor.serve` is a convenience, not the contract. What `attach` needs from any
supervisor is that it serves a connection **it** opened, which is `Worker.create`:

```ruby
require "socket"

listener = TCPServer.new("127.0.0.1", 9700)

loop do
  connection = listener.accept
  child = fork do
    listener.close
    Volucer::Worker.create(connection, connection).run(&handler)
    exit!(0)
  end
  connection.close    # the master must drop its copy
end
```

No wrapper is needed here, unlike Python: a `TCPSocket` already responds to `read` and `write`,
which is what the worker calls on its streams. `exit!` rather than `exit` skips the master's
`at_exit` handlers and buffer flushing, which every child would otherwise run again.

### Consuming jobs

The attach supervisor above serves HTTP with `Worker#run`; it does not consume jobs. A job
consumer is a separate process started by Volucer through `[jobs.pool]`. Its entry point uses
`Volucer::Worker.connect.consume { |job, worker| ... }`, not `Volucer::Supervisor.serve`:

```toml
[jobs]
consume = ["emails"]

[jobs.pool]
command = "ruby consumer.rb"
workers = 4
```

See the Volucer [job-pool configuration](https://github.com/sailantis/volucer/blob/main/docs/08-SERVICES.md#configuring-the-server-side).

## Rails

Rails' `Application` object is already a Rack app, so there is nothing to adapt:

```ruby
# worker.rb
require "volucer"
require_relative "config/environment"   # Rails' own boot

Volucer::Worker.connect.run(&Volucer::Rack.handler(Rails.application))
```

```toml
[backends.rails]
kind    = "worker"
command = "ruby worker.rb"
workers = 4

[server]
script_extensions = ["rb"]   # else /worker.rb is PATH_INFO, not a routed script
```

That is the whole integration. **You do not need `Rails.application.executor.wrap`**:
`ActionDispatch::Executor` is in `Rails::Application`'s default middleware stack, so
`Rails.application.call(env)` is already wrapped and ActiveRecord connections return to the
pool after each request. In development `Rails.application.reloader` is likewise already in
the stack, so code reload keeps working.

Verified against Rails 8.1.4 and a real `volucer` binary: routing, `request.original_url`,
`request.host`, sessions in both directions, Active Record across consecutive requests, the
pool's checked-out count returning to zero, and a 404 staying a 404.

## Sinatra and other Rack apps

Identical, with your app in place of `Rails.application`. A bare Rack app that holds a
connection pool should wrap `call` itself with its own executor — that is the one case where
the wrapping is yours rather than the framework's.

Point a backend at it:

```toml
[backends.ruby]
kind = "worker"
command = "ruby worker.rb"
workers = 4
memory_limit_mb = 256
script_extensions = ["rb"]
```

Two configuration keys are not optional for a non-PHP worker:

- `script_extensions` must name the extension your entry point has, or `/app.rb` arrives at
  the front controller as `PATH_INFO` instead of being routed. A list naming `rb` *replaces*
  the default rather than adding to it, so a site serving Ruby stops treating `.php` as a
  script — which is what "this tree is Ruby" means.
- `workers` is the concurrency, because the protocol carries **one request in flight per
  worker process**. Puma with threads is what a Ruby deployment normally uses; this channel
  is the opposite trade, and it is deliberate rather than a gap.

## The two Ruby-specific answers

Everything else in this gem is a transliteration of the specification. These two are not.

### The request body may arrive in pieces, and that is a feature

This gem advertises `stream_request_body` in its `HELLO_ACK`, so a server that supports it forwards
the body frame by frame as the client produces it instead of buffering the whole thing first. The
handler still sees `request.body` as one `String`, so nothing changes on your side — what changes is
that a 256 MiB upload costs the *server* a few hundred kilobytes rather than 256 MiB.

The cost is on this side, and it is unavoidable: Rack's `rack.input` is a file-like object, and this
SDK hands it `StringIO.new(request.body)`, so the application's own copy is still the full body. The
saving is the server's, which is the process that was previously holding every concurrent upload at
once.

### stdout is the channel, so the SDK takes it

The protocol uses the child's stdout as its channel. PHP solves this with an output buffer
around `echo`, the Python SDK rebinds `sys.stdout`, and Ruby's answer is that **requiring
`volucer` reassigns `$stdout`** to a stream that writes to `$stderr`, keeping the real channel
in `Volucer::CHANNEL_OUT`.

The consequence is worth stating plainly: `puts` still reaches a human (through stderr, which
the supervisor drains), but it will not appear on the process's own stdout. A worker that did
not do this would corrupt its framing the first time somebody left a `puts` in, and the
symptom would be a killed worker rather than a stray line.

`Rails.logger` goes wherever it is configured to go, and the Rails default in a worker
process is not stdout — but a `puts` in a controller is exactly the case this protects
against.

### RSS has no exact per-request answer in Ruby

The server recycles a worker whose reported `peak_memory_bytes` exceeds `memory_limit_mb`,
and the protocol wants that figure **per request, not per process**: a high-water mark that
never falls would turn a leak detector into a per-request application boot.

PHP has `memory_get_peak_usage()` plus `memory_reset_peak_usage()`, which is the right shape.
Ruby does not: `GC.stat` reports heap slots rather than resident bytes, and neither it nor
`ObjectSpace` answers "how much memory did that request cost". So this gem reports the
process's **resident set size** — `K32GetProcessMemoryInfo` on Windows, `/proc/self/statm`
elsewhere — and that number is cumulative by nature.

| Reported | Behaviour |
| --- | --- |
| The process RSS | Cheap, and **cannot fall**, so a peak that once exceeded `memory_limit_mb` recycles the worker after every request |

The practical advice is the same as for Python: report what you can, and treat
`memory_limit_mb` as a ceiling rather than a per-request budget. A worker that reports `0`
("this runtime does not report it") is also accepted by the server, and one that does not
report is never recycled on memory. Override `Worker#peak_memory_bytes` — it is a private
method on a class you control — if you want to feed it `jemalloc`'s numbers or a
`GC.stat(:heap_allocated_pages)`-derived estimate instead.

## The parts of the protocol a handler sees

| Frame | Handler surface |
| --- | --- |
| `REQUEST` / `RESPONSE` / `BODY` / `END` | `Worker#run { }`; the block returns a `Response`, a `String`, a Rack `[status, headers, body]` array, or `nil` |
| `JOB` / `ACK` | `Worker#consume { }`; anything except `false` or a `String` acknowledges, `false` requeues, a `String` rejects with a reason, and a raise requeues |
| `CALL` / `RETURN` | `Worker#call(name, params)` from inside a block; `Worker#on_call { }` answers the server's calls. Outside a worker, `Volucer::Rpc` does the same over `[rpc]` |
| `LOG` / `METRIC` | `Worker#emit_log`, `Worker#emit_metric` |
| `CONTROL` | Answered by the SDK; `drain` and `shutdown` stop the loop |
| `PING` / `PONG` | Answered by the SDK |
| A WebSocket event | `Worker#on_websocket { }`, or `Worker#serve_websocket { }` for a worker serving only sockets; see below |
| A gRPC call (a `REQUEST` by content type) | `Worker#on_grpc { }`, or `Worker#grpc(dispatcher)` for a worker serving only calls; see below |

`Worker#recycle` asks to be replaced after the current request, reported as
`keep_alive = false` in `END`.

## WebSockets

With a `worker` or `attach` backend, Volucer owns the WebSocket connection and calls your block for
events and messages. It handles the handshake, RFC 6455 frames, pings, and close codes. Each message
arrives as an ordinary request whose body is the message, preserving the pool's one-request-at-a-time
model. Idle connections use no worker slot or Ruby process.

Configure the endpoint in the server's `volucer.toml`:

```toml
[sites.example.websockets]
path    = "/ws"
backend = "app"          # must be a `worker` or `attach` backend
```

and serve it:

```ruby
worker = Volucer::Worker.connect
worker.on_websocket do |socket, _worker|
  case socket.event
  when Volucer::WebSocket::OPEN
    socket.join('lobby')            # membership lives in the server's registry
    nil
  when Volucer::WebSocket::MESSAGE
    socket.json['text']             # the return value becomes the reply frame
  else
    nil                             # CLOSE: free per-connection state here
  end
end
worker.run(&Volucer::Rack.call(application))   # one worker, one loop, pages and sockets
```

The return value determines the reply: a `String` sends a frame matching the incoming type; other values
send nothing. `CLOSE` events cannot be answered. If a block raises, the error is reported and an empty
response is sent without closing the connection. Close it deliberately with `socket.close(1008)`.

| `WebSocket` member | Purpose |
| --- | --- |
| `event` | `WebSocket::OPEN`, `.MESSAGE` or `.CLOSE` |
| `connection` | This connection's ID, used by `send_to` and `except:` |
| `payload`, `binary?`, `json`, `text` | Message bytes, frame type, and decoded forms |
| `uri`, `query`, `header(name)` | Handshake request target, query, and client headers |
| `protocol`, `site` | Negotiated subprotocol and owning site |
| `send(payload, binary = nil)` | Send a frame on this connection |
| `send_to(connection, payload)` | Send to another connection by ID |
| `publish(channel, payload, except: nil)` | Send to every connection in a channel |
| `join`, `leave`, `channels` | Manage membership in the server registry |
| `close(code)`, `APPLICATION_CLOSE_CODES` | Close with a code; list the codes applications may send |

`publish` returns `{'delivered' => n, 'closed' => [...]}`. The `closed` list identifies slow clients
disconnected with `1011`.

> **Ruby handles events; it does not poll sockets.** Between requests, the worker waits for work. A block
> can send through the `WebSocket` helpers, while a cron job or queue consumer can publish through
> `Rpc#websocket`. Volucer delivers to each recipient without a separate Ruby call.

### From a process that serves no requests

Use `Rpc#websocket` to get a `Volucer::WebSocketClient` for the same namespace over `[rpc]`. Since it has
no connection of its own, it targets connections or channels explicitly:

```ruby
rpc = Volucer::Rpc.connect
sent = rpc.websocket.publish('lobby', '{"text": "the market opened"}')
puts "reached #{sent['delivered']}, closed #{sent['closed'].length}"
```

Available methods are `publish(channel, ?)`, `send_to(connection, ?)`, `close(connection, code)`,
`connections(channel = nil)`, and `channels`. They use the same `websocket.*` calls as worker blocks.
The backend's `services` must include `websocket` to grant access.

## gRPC

A gRPC call arrives as a `REQUEST` with a `content-type` beginning with `application/grpc`. Its status
is returned in the response trailers rather than the HTTP status. Volucer routes the
`/pkg.Service/Method` path and passes the framed message to the worker, then places the worker's
`grpc-status` header in the response trailers. The application defines the schema; the gem provides the
transport.

### Where the schema comes from

**The descriptor, not the method signature.** Ruby cannot answer "what class is this parameter":
`Method#parameters` returns names and no types, `Method#return_type` does not exist, and reading the
AST raises on Ruby 4. That is not a problem here, because `protoc --ruby_out` emits **messages only** --
there is no `--grpc-ruby_out`, no generated service class and no client stub. The one place Ruby keeps
the service contract is the `ServiceDescriptor` the generated file registers in the global pool:

```ruby
pool.lookup('greeter.v1.Greeter')
  # SayHello : greeter.v1.HelloRequest -> greeter.v1.HelloReply
```

So registration names the service and the schema supplies the method types. The `.proto` stays the
single source of truth, and a method the schema does not declare -- or a misspelling -- is caught at
registration rather than at the first call it receives.

### Registering services

A service is an ordinary class with one method per RPC, named after it in **snake_case**: `SayHello`
is `say_hello`. Nothing is declared twice:

```ruby
require 'google/protobuf'
require_relative 'greeter_pb'

class GreeterService
  def say_hello(ctx, request)
    raise Volucer::Grpc::GrpcStatusException.invalid_argument('name required') if request.name.empty?

    trace = ctx.metadata_value('x-trace-id') || 'none'
    Greeter::V1::HelloReply.new(message: "Hello #{request.name} (trace=#{trace})")
  end

  # Not in the `.proto`, so never dispatched -- a method the schema does not declare is not an RPC.
  def helper = :ignored
end

dispatcher = Volucer::Grpc::ServiceDispatcher.new(resolver: ->(klass) { klass.new })
dispatcher.service('greeter.v1.Greeter', GreeterService)

Volucer::Worker.connect.grpc(dispatcher)
```

`ServiceDispatcher` takes two seams, and they are the reason it lives in the gem rather than in each
framework integration:

- **`resolver`** builds a handler instance from a class, so an integration passes its container and gets
  injection exactly like a controller. Handlers are resolved once, at registration.
- **`report`** receives unexpected failures, with `(message, exception)`. A gRPC client reads only a
  status code, so without it a failure would leave no trace anywhere.

Implementing a subset of the schema is allowed: a method the handler does not define answers
`UNIMPLEMENTED` by name.

**`google-protobuf` is required for gRPC, and only for gRPC.** The gem declares no runtime dependency,
because a worker that serves pages needs no codec -- but a dispatcher reads its schema from the
descriptor, so an application without the library cannot register services. It raises at registration
and says so, rather than failing at the first call.

### Registration from a file

`grpc_services.rb` in the project root can hold the registrations instead, which is what a framework
integration uses. The file evaluates to a callable:

```ruby
# grpc_services.rb
require_relative 'greeter_service'

->(rpc) { rpc.service('greeter.v1.Greeter', GreeterService) }
```

```ruby
dispatcher = Volucer::Grpc.load(
  Volucer::Grpc::ServiceDispatcher.new(resolver: ->(klass) { klass.new }),
  project_root
)
```

If the file is absent, `load` returns the dispatcher unchanged; calls to unregistered services then
receive `UNIMPLEMENTED`. This lets a worker serving both protocols run without a registration file. If
the file exists but does not evaluate to a callable, loading fails at startup.

### Outcomes

A handler sets the status returned to the client by raising `Volucer::Grpc::GrpcStatusException`. Other
exceptions are reported through `report` and mapped to `INTERNAL`; their messages are not included in
the response:

```ruby
raise Volucer::Grpc::GrpcStatusException.permission_denied('not your tenant')
raise Volucer::Grpc::GrpcStatusException.not_found('no such key')
```

Each of the 17 status codes has a constructor, and the constants are on `Volucer::Grpc` when building a
`GrpcResponse` directly. The dispatcher answers unregistered services or methods with `UNIMPLEMENTED`
(including the registered names) and bodies that are not exactly one framed message with
`INVALID_ARGUMENT`. A failed call still uses HTTP 200; its outcome is in the trailers.

### Serving calls by hand

Use `Worker#on_grpc` when a block builds its own replies. Here the application frames the reply and
passes the bytes to `GrpcResponse`:

```ruby
worker = Volucer::Worker.connect
worker.on_grpc { |request, _worker| Volucer::GrpcResponse.message(Volucer::Grpc.frame(reply.to_proto)) }
worker.run(&serve_page)
```

`Grpc.frame` and `Grpc.unframe` are the framing: one compression-flag byte and a big-endian length.

### A complete example

`examples/grpc.proto`, `examples/serve_grpc.rb` and `examples/grpc_client.rb` are the whole path with
nothing invented: `protoc` output, a real service, and a client that reads the status out of the trailer
section where gRPC puts it. The backend TOML is in `examples/serve_grpc.rb`.

## Tests

```console
rake test
```

The wire-format tests assert the same frozen bytes as
`crates/volucer-worker/tests/wire_format.rs`, `volucer-php-sdk/tests/WireFormatTest.php` and
`volucer-python-sdk/tests/test_wire_format.py`, so all four cannot drift apart silently.

The end-to-end test drives a real `volucer` binary and is skipped unless one is found:

```console
VOLUCER_BIN=/path/to/volucer rake test
```

It looks for `../volucer/target/debug/volucer` when `VOLUCER_BIN` is unset, so a developer
working in the sibling checkout needs no environment at all. `VOLUCER_E2E=1` turns a skip
into a failure, which is what CI sets — a skipped end-to-end test and a passing one are the
same green.

## What this gem does not do

- **Falcon/async or thread-per-request concurrency inside one worker.** The channel carries
  one request at a time, so that is a protocol change rather than an adapter.
- **Streaming responses.** `RESPONSE` declares `body_len` before the body, so a response is
  complete before it starts. A protocol property, not a missing feature here.
- **Per-request state reset for your framework.** The Rack environment is rebuilt by the gem,
  so that much is reset; a framework that keeps module-level state or a cached connection has
  to deal with it itself. **Rails does not need anything extra**: `ActionDispatch::Executor` is
  in `Rails::Application`'s default middleware stack, so `Rails.application.call(env)` is
  already wrapped and ActiveRecord connections go back to the pool on their own — verified by
  driving two requests through a real `volucer` binary and seeing the pool's checked-out count
  return to zero. `Rails.application.executor.wrap` is the answer for a **bare Rack app** that
  shares a connection pool, or for a caller driving the app outside Rack, not for this gem's
  Rails path. The check that matters is two consecutive requests that must not see each other's
  state, and `test/test_end_to_end.rb` asserts exactly that for the gem's own surface.
- **Forking on Windows.** `Volucer::Supervisor.serve` needs `Process.fork`. The platform without
  it is served by `kind = "worker"` or `kind = "upstream"`, and the end-to-end suite proves the
  `attach` contract on Windows with a threaded supervisor instead.
- **A job consumer over `[rpc]`.** `[rpc]` is the *producer* side: `jobs.push`, `jobs.push_batch`,
  `jobs.size`, `jobs.pipelines`. Reserving a job is what a consumer's own channel is for, because a
  reserved job's lease starts ticking — so a Rack application enqueues, and a `Volucer::Worker`
  consumes.

`Rpc` is the one part that does not need the worker channel at all — see
[Reaching `kv`, `lock` and `jobs` without being a worker](#reaching-kv-lock-and-jobs-without-being-a-worker),
which is the option to reach for when `upstream` is the right deployment shape but the application
still needs a cache and a lock.
