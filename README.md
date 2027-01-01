# apic

`apic` turns a single YAML contract into a working Go HTTP server: request/response
types, route registration, JSON binding, and a gRPC-style error envelope — all
generated code, with your handler logic living in a plain Go interface you implement
by hand.

## Why

Wiring up a REST endpoint by hand means repeating the same boilerplate every time:
define a request struct, decode the body/query/path/headers into it, validate
required fields, call your handler, encode the response or map the error to the
right HTTP status. `apic` generates all of that from one YAML file, so the contract
is the single source of truth for your API's shape, and adding a route is a few
lines of YAML instead of a few files of plumbing.

## How it works

1. **Describe your API in `apic.yaml`** — routes, request/response fields, shared
   types, and middleware, e.g.:

   ```yaml
   version: 1
   service: Service

   groups:
     - prefix: /
       use: []
       routes:
         - GET /health:
             resp:
               status: str!
         - GET /posts/{id}:
             resp: Post
   ```

2. **Run `apic`**. With no subcommand it bootstraps (`apic init`, if `apic.yaml`
   doesn't exist yet) and generates (`apic generate`) in one go — so a brand new
   project just needs `apic` run twice: once to create the starter contract, once
   (after you edit it) to generate code.

3. **Generated output** lands in the contract's `out:` directory (`gen/` by
   default): request/response structs, a `RegisterRoutes` function wiring them to
   `net/http`, and a `Service` interface with one method per route — the only part
   you implement yourself.

4. **Implement `Service`** in your own `service.go` (or scaffold it instantly with
   `apic generate --stubs`, which stubs every method to return
   `apic.Unimplemented`) and pass it to `RegisterRoutes`.

5. **Keep contract and code in sync** with `apic diff`, which regenerates in memory
   and exits non-zero if the checked-in `gen/` package (and, if declared, the `ts:`
   and `blood:` files) has drifted from `apic.yaml` — useful as a CI check.

6. **Optionally generate a TypeScript client** by adding `ts: path/to/api.ts` to
   `apic.yaml`. This writes one dependency-free `.ts` file: an interface per type
   and per route's request/response, an `ApiError` class for the error envelope,
   and `createClient({ baseUrl, headers, onError })` returning one method per
   route (`getProfile`, `putProfile`, ...) that builds the URL/query/headers,
   sends the JSON body, and throws `ApiError` on a non-2xx response.

7. **Optionally generate Blood** by adding `blood: server/api.blood` to `apic.yaml`.
   This writes one file, whose name is its namespace (`api`), with:
   - a `@derive(std.Json)` struct per type and inline response. A request becomes
     `<Name>Body`, `<Name>Query` and `<Name>Header`, as far as the route has them;
   - `enum Operation`, one variant per route. A `match` on it without `_` does not
     compile until every route has a handler;
   - `routes()`, with the operation, method, path and middleware names of each route.

   Binding, the error envelope and the handlers are yours to write; the file needs
   Blood's `http` package. With `blood:` set, Go is only generated when `out:` is set
   too. `crons:` and `mqtt:` have Go output only, and are refused without it.

### Generated runtime

`apic generate` writes six runtime files (`bind.go`, `codes.go`, `envelope.go`,
`options.go`, `status.go`, `stream.go`) into the output package alongside `types.go`,
`service.go`, `middleware.go`, `routes.go`, `crons.go`, and `mqtt.go`. A contract
with an `mqtt:` block also gets a `mqtt/` subpackage (`gen/mqtt/`: an MQTT 5
broker and client, see **MQTT** under the contract reference). The generated package is
self-contained — it imports only the standard library, never `apic` itself —
so handlers call `gen.Error` / `gen.Errorf` and reference codes like
`gen.NotFound` directly:

- `gen.Bind` — decodes `path:`, `query:`, `header:`, and `json:` struct tags out
  of an `*http.Request`, failing with `InvalidArgument` and a list of missing
  fields when a required field is absent.
- `gen.Code` / `gen.Status` — gRPC-style error codes (`NotFound`,
  `InvalidArgument`, `Unimplemented`, ...) mapped to HTTP status codes, so
  handlers return typed errors instead of picking status codes by hand.
- `gen.WriteSuccess` / `gen.WriteError` — encode responses (or errors) into a
  consistent JSON envelope (`{code, status, data|message, details}`).
- `gen.Option`s (`gen.WithEncoder`, `gen.WithLogger`) — customize the envelope
  shape or where unexpected errors get logged, passed into generated
  `RegisterRoutes`.

Every middleware declaring `provides` also gets a `With<Name>` helper (e.g.
`gen.WithAuth(ctx, principal)`) so middleware defined in another package can
legally inject the context value the generated routes read.

## Contract reference

Top-level keys in `apic.yaml`:

| Key | Required | Meaning |
|---|---|---|
| `version` | yes | Contract format version (currently `1`). |
| `service` | yes | Name of the generated `Service` interface. |
| `out` | no | Output directory for generated Go files (default `gen/`). CLI-only, ignored by the parser itself. |
| `ts` | no | Path to a single generated TypeScript client file (e.g. `web/src/lib/gen/api.ts`). CLI-only; omit to skip TS generation entirely — no default. |
| `middlewares` | no | Named middlewares routes can `use`/`skip`. |
| `crons` | no | Periodic jobs, run in-process by the generated `RunCrons`. |
| `mqtt` | no | MQTT topics to subscribe to and publish, run by the generated `OpenMQTT` / `RunMQTT` against an embedded or external MQTT 5 broker. |
| `types` | no | Named, reusable field sets. |
| `groups` | yes | Route groups, each with a path `prefix` and its own `routes`. |

**Field types** (used in `body`, `query`, `header`, `resp`, and `types` blocks):

| Expr | Go type |
|---|---|
| `str` | `string` |
| `num` | `float64` |
| `int` | `int64` |
| `bool` | `bool` |
| `Name` | a named type from `types:` |
| `[]Name` | slice of any of the above (`[]str`, `[]Post`, ...) |

Append `!` to make a field required (`str!`, `[]Post!`); without it the generated
field is a pointer (`*string`) so its absence is distinguishable from the zero
value. A slice is never a pointer either way — see the `ponytail:` note on
`Bind` in `bind.go` for the one gap this leaves (a required slice can't be told
apart from an optional one at bind time).

`extends: Name` inside any fields block inlines every field of the named type
in place — used both to give a type its own fields via inheritance (`Post`
extending `Page`) and to reuse a type's fields directly in a route's `query`
block without a wrapper type.

**Middlewares:**

```yaml
middlewares:
  auth:
    provides: User   # injects `User` into the request struct as a ctx-sourced field
  ratelimit:          # no `provides` — runs, but adds nothing to the request
```

A group applies middlewares via `use: [auth, ratelimit]`; an individual route can
add more with its own `use:` or opt out of a group-level one with `skip: [auth]`
(only valid for middlewares the group already `use`s).

**Crons:**

```yaml
crons:
  - cleanup-sessions:
      every: 1h
      on_start: true
  - sync-inventory:
      every: 30s
      name: SyncStock
```

Each entry is a job name followed by its keys, same shape as a route line:

| Key | Meaning |
|---|---|
| `every` | Required. Interval as a Go duration (`30s`, `5m`, `1h`, `1h30m`). Must be greater than zero. |
| `on_start` | Run the job once when `RunCrons` starts, without waiting for the first tick. Default `false`. |
| `name` | Overrides the generated method name (default: PascalCase of the job name, `cleanup-sessions` → `CleanupSessions`). |

Jobs become extra methods on the same `Service` interface your routes use —
`CleanupSessions(ctx context.Context) error` — so one implementation carries both,
and `apic generate --stubs` scaffolds them too. Run them alongside the routes:

```go
go gen.RunCrons(ctx, svc)
gen.RegisterRoutes(mux, svc, mw)
```

`RunCrons` blocks until `ctx` is cancelled, then waits for jobs still in flight.
Each job gets its own goroutine and ticker, so a job slower than its own interval
delays its next tick rather than overlapping with itself. Errors are logged
through the same `gen.WithLogger` option `RegisterRoutes` takes.

Scheduling is per process, with no coordination between them: **every replica runs
every job**. A job that must run once globally needs a lock of your own (a database
advisory lock, a leader election) inside the handler.

**Routes** are `"METHOD /path":` entries (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`)
under a group's `routes:` list, each with:

| Key | Meaning |
|---|---|
| `name` | Overrides the generated method name (default: derived from method + path). |
| `body` | JSON body fields. |
| `query` | Query-string fields. |
| `header` | Header fields (`X-Client-Id: str`). |
| `resp` | Response fields, or a bare type name (`resp: Post`) to reuse a named type. Omit `resp` entirely for a 204 No Content response. |
| `stream` | Makes the route a Server-Sent Events stream instead of a JSON response: event fields, or a bare type name (`stream: Post`). Can't be combined with `resp`. See below. |
| `use` / `skip` | Per-route middleware additions/exclusions. |

Path parameters (`/posts/{id}`) are picked up automatically as required
string fields — no need to declare `id` under `body`/`query`.

**Streaming (Server-Sent Events):**

```yaml
- GET /posts/{id}/events:
    stream: Post
```

The Service method gets a `send` callback instead of returning a response:

```go
func (s *svc) GetPostsByIDEvents(ctx context.Context, req *gen.GetPostsByIDEventsRequest, send func(*gen.Post) error) error {
	for post := range s.updates(ctx, req.ID) {
		if err := send(post); err != nil {
			return err // client went away
		}
	}
	return nil
}
```

Binding and middleware work exactly like any other route. Each `send` writes one
`data:` frame holding the usual success envelope (`{"code":0,"status":"OK","data":...}`,
or your `WithEncoder` shape) and flushes it. Headers go out on the first `send`, so
an error returned *before* any event is a normal HTTP error response (404, 403, ...);
an error *after* it becomes a final `event: error` frame carrying the error envelope.
When the client disconnects, `ctx` is cancelled and the return value is ignored.
`send` is safe to call from several goroutines.

Things to know:
- A middleware that wraps the `http.ResponseWriter` must implement
  `Unwrap() http.ResponseWriter` (or `Flush()`), otherwise `send` returns an error
  instead of silently buffering.
- `http.Server.WriteTimeout` applies to the whole stream; set it to `0` (or clear
  it per request with `http.ResponseController.SetWriteDeadline` in a middleware)
  for long-lived streams.
- Headers are only sent with the first event, so a stream that stays quiet for a
  long time may hit a proxy's response timeout before it starts.
- No heartbeats, event `id`s or `retry:` are sent. If a proxy closes idle
  connections, send events often enough to keep it open.

In the TypeScript client a stream route is an async generator, and `ApiError`
is thrown both for a non-2xx response and for an `event: error` frame:

```ts
const ac = new AbortController();
for await (const post of client.getPostsByIDEvents({ id: "42" }, { signal: ac.signal })) {
  render(post);
  if (done) break; // closes the connection once this event is handled
}
// ac.abort() stops it at any time, even while no events are arriving (e.g. on unmount).
```

It uses `fetch` rather than `EventSource`, so `headers` (auth) work and any
HTTP method can stream.

**MQTT:**

```yaml
mqtt:
  subscribe:
    - devices/{id}/telemetry:
        payload: Telemetry
        qos: 1
    - devices/{id}/status:
        payload:
          online: bool!
        name: DeviceStatus
  publish:
    - devices/{id}/command:
        payload:
          cmd: str!
          args: "[]str"
        qos: 1
```

`subscribe:` and `publish:` are both optional lists with the same shape as
`routes:`/`crons:`: each entry is a topic followed by its keys.

| Key | Applies to | Meaning |
|---|---|---|
| `payload` | both | Required. A fields block (may use `extends:`) or a bare type name. Encoded as JSON. |
| `qos` | both | `0`, `1` or `2`. Default `0`. |
| `retain` | publish | Publish as a retained message. Default `false`. |
| `name` | both | Overrides the base name (default: the topic named like a route path, `devices/{id}/command` → `DevicesByIDCommand`). |

A `{param}` must be a whole topic level. It is subscribed as the `+` wildcard
and bound as a required string field, like an HTTP path parameter. Literal `+`
and `#` are not allowed in a contract topic, and topics starting with `$` are
rejected (`$SYS`, `$share` are reserved). Two topics in the same list that only
differ in parameter names (`a/{x}` and `a/{y}`) are the same broker filter, so
they are rejected: merge them into one entry.

Each topic gets a message struct, `<Base>Message` (`DevicesByIDTelemetryMessage`),
holding the topic parameters (`ID`) and the payload fields. A subscribed topic
becomes a method on the same `Service` interface as your routes and crons (and
`apic generate --stubs` scaffolds it):

```go
func (s *svc) DevicesByIDTelemetry(ctx context.Context, msg *gen.DevicesByIDTelemetryMessage) error {
	return s.store.SaveTemp(ctx, msg.ID, msg.Temp)
}
```

A published topic becomes a method on `*gen.MQTT`, `Publish<Base>`:

```go
err := m.PublishDevicesByIDCommand(ctx, &gen.DevicesByIDCommandMessage{ID: "42", Cmd: "reboot"})
```

It fills the topic from the message (an empty parameter or one containing `/`,
`+` or `#` fails with `InvalidArgument`) and returns at QoS 0 once the packet is
written, and at QoS ≥1 once the external broker has acknowledged it (embedded
mode: once the broker has routed it). While an external
connection is down it waits for the reconnect until `ctx` ends; nothing is
queued silently.

`gen/mqtt.go` also has:

| Name | What it is |
|---|---|
| `MQTTConfig` | Mode and settings, see below. |
| `OpenMQTT(ctx, cfg, opts...)` | Starts the embedded broker or connects to the external one. Errors go to the `gen.WithLogger` logger. |
| `RunMQTT(ctx, m, svc, opts...)` | Subscribes `svc` to every `subscribe:` topic and blocks until `ctx` is done. Call it once per `*MQTT`, right after `OpenMQTT`. A refused subscription is logged and returned. |
| `(*MQTT).Close()` | Stops the embedded broker (saving `DataDir`) or disconnects from the external one. It waits for running handlers to return; their `ctx` is not cancelled, so a handler can't observe the shutdown and should not block for long. |
| `MQTTUser`, `MQTTACLRule` | Static user ledger for the embedded broker: `{Username, Password, Rules: []MQTTACLRule{{Filter, Read, Write}}}`; no rules = all topics. |
| `MQTTWill` | The app's will message in external mode: `{Topic, Payload, QoS, Retain, Delay}`. |

`MQTTConfig.URL` picks the mode: `""` runs an embedded broker inside the app,
anything else (`tcp://`, `mqtt://`, `tls://`, `mqtts://`) connects to an
external broker as a client.

| Field | Mode | Meaning |
|---|---|---|
| `Listen` | embedded | TCP listen address. Default `127.0.0.1:1883`; `""` with `Unix` set = unix socket only. |
| `Unix` | embedded | Unix socket path, optional. |
| `TLS` | both | Listener TLS (embedded) or connection TLS (external; needs a `tls://` or `mqtts://` URL, `OpenMQTT` fails with `tcp://`). |
| `Auth` | embedded | `func(clientID, username string, password []byte) bool`. |
| `ACL` | embedded | `func(clientID, username, topic string, write bool) bool`, checked on top of any `Users` rules; nil = no extra check. |
| `Users` | embedded | `[]MQTTUser`, an alternative to `Auth`/`ACL`. |
| `AllowAll` | embedded | Required to listen on a non-loopback address without `Auth` or `Users`. |
| `DataDir` | embedded | `""` = in memory; set = persist sessions and retained messages. |
| `ClientID`, `Username`, `Password` | external | `ClientID` `""` = `<service>-<8 hex>` with a clean start. |
| `SessionExpiry` | external | `0` = clean start. With a fixed `ClientID`, a persistent session: the broker queues QoS ≥1 messages while the app restarts. They are held, unacknowledged, until `RunMQTT` subscribes (and 5 s more for its other subscriptions), so start `RunMQTT` right after `OpenMQTT`: while they wait they hold up other messages. Ignored when `ClientID` is `""`. Give each replica its own `ClientID`. |
| `Will` | external | `*MQTTWill`, optional. |

Switching between the modes is one environment variable:

```go
m, err := gen.OpenMQTT(ctx, gen.MQTTConfig{URL: os.Getenv("MQTT_URL")}, gen.WithLogger(logger))
if err != nil {
	log.Fatal(err)
}
defer m.Close()
go gen.RunMQTT(ctx, m, svc)
```

With `MQTT_URL` unset the app is the broker and devices connect to it; with
`MQTT_URL=tcp://mosquitto:1883` it is a client of that broker. In embedded mode
the app's own handlers run in-process (no socket), and other clients (devices,
other services) connect through the listener.

Delivery:
- A payload that is not valid JSON or misses a required field, or a handler
  that returns an error, is logged and the message is dropped. It is still
  acknowledged, so one bad message never blocks its topic.
- At QoS ≥1 the ack is sent after the handler returns: at-least-once to your
  `Service`. A message can arrive twice (also at QoS 2, after an embedded
  broker crash, see `DataDir` below), so make handlers idempotent.
- Messages on one concrete topic (`devices/42/telemetry`) are handled in order;
  different topics run in parallel on a fixed worker pool. Handlers that fall
  behind lose QoS 0 messages, never QoS ≥1 ones: beyond 64 queued per worker
  (external mode) or 64 MiB queued in all (embedded mode), QoS 0 messages are
  dropped, logged once per episode, rather than slowing the connection.
- **Every replica receives every message**, like crons. `RunMQTT` does not use
  shared subscriptions, so with several replicas behind one external broker,
  each one handles each message. Deduplicate in the handler if that matters.
  (Several embedded replicas are separate brokers, not a cluster: scale out with
  an external broker.)
- Cancelling `RunMQTT`'s `ctx` makes it return but does not unsubscribe:
  subscriptions and handlers stay active until `Close`.
- An external connection reconnects with backoff and resubscribes on its own.

**MQTT 5 only.** The broker and the client speak MQTT 5 and nothing else. The
embedded broker refuses MQTT 3.1/3.1.1 clients ("unacceptable protocol
version"), so a device library that only does 3.1.1, such as Arduino's
PubSubClient, can't connect; ESP-IDF `esp-mqtt`, MQTT.js, Paho and Mosquitto
all support 5. An external broker must support MQTT 5: Mosquitto ≥1.6, EMQX,
HiveMQ, AWS IoT Core and Azure Event Grid do, Azure IoT Hub does not. There is
no WebSocket listener (browsers can't connect to the embedded broker directly),
no MQTT 5 enhanced authentication (`AUTH`), and no TypeScript output for MQTT.

Embedded security defaults:
- Listens on `127.0.0.1:1883` unless `Listen` says otherwise.
- `OpenMQTT` refuses a non-loopback `Listen` without `Auth` or `Users` unless
  `AllowAll: true`.
- Packets are limited to 1 MiB, clients to 10,000, each client's outbound
  queue to 1,000 messages, sessions (connected or offline) to 10,000 (a new
  persistent session over that is refused), and retained topics to 100,000
  (over that a new retained topic is still delivered live but not stored).
  These limits are not configurable through `MQTTConfig`.

With `DataDir`, sessions, subscriptions, in-flight QoS ≥1 messages and retained
messages are saved as JSON snapshots (atomic write + rename), at most once per
second. A crash can lose the last second of changes; a graceful `Close` saves
everything. An inbound QoS 2 message is recorded as received only after its
in-process handlers return, so after a crash (not a graceful `Close`) a copy
resent by its publisher can reach the app's handler again: delivery to your
`Service` is at-least-once across crashes, even at QoS 2.

`gen/mqtt/` belongs to apic: it is about 5,300 lines of generated, stdlib-only
Go, and `apic generate` deletes its generated files (and the directory, if
nothing else is in it) when you remove the `mqtt:` block; `apic diff` checks it
too. Because `gen/mqtt.go` imports `<module>/gen/mqtt`, a contract with `mqtt:`
must live inside a Go module (`go.mod`). The MQTT code is a clean-room
implementation written from the OASIS MQTT 5.0 specification.

After upgrading apic, run `apic generate`: `gen/mqtt.go` and `gen/bind.go` change
(contracts without `mqtt:` get a `mqtt.go` that holds only the package clause),
and `apic diff` reports the drift until you do.

See `internal/gen/testdata/example.yaml` for a complete contract, and
`docs/superpowers/specs/2026-09-10-apic-parser-generator-design.md` for the
full design/validation rules (§5.6).

## Commands

| Command | What it does |
|---|---|
| `apic` | Bootstrap + generate in one step (init if `apic.yaml` is missing, then generate). |
| `apic init` | Write a starter `apic.yaml` (`--force` to overwrite). |
| `apic generate` | Parse, validate, and regenerate the `gen/` package and the `ts:` and `blood:` files (`--stubs` to also scaffold `service.go`). |
| `apic diff` | Check whether `gen/` (and the `ts:` and `blood:` files, if declared) is up to date with `apic.yaml`; non-zero exit on drift. |

## License

MIT — see [LICENSE](LICENSE).
