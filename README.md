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
   client file) has drifted from `apic.yaml` — useful as a CI check.

6. **Optionally generate a TypeScript client** by adding `ts: path/to/api.ts` to
   `apic.yaml`. This writes one dependency-free `.ts` file: an interface per type
   and per route's request/response, an `ApiError` class for the error envelope,
   and `createClient({ baseUrl, headers, onError })` returning one method per
   route (`getProfile`, `putProfile`, ...) that builds the URL/query/headers,
   sends the JSON body, and throws `ApiError` on a non-2xx response.

### Generated runtime

`apic generate` writes six runtime files (`bind.go`, `codes.go`, `envelope.go`,
`options.go`, `status.go`, `stream.go`) into the output package alongside `types.go`,
`service.go`, `middleware.go`, `routes.go`, and `crons.go`. The generated package is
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

See `internal/gen/testdata/example.yaml` for a complete contract, and
`docs/superpowers/specs/2026-09-10-apic-parser-generator-design.md` for the
full design/validation rules (§5.6).

## Commands

| Command | What it does |
|---|---|
| `apic` | Bootstrap + generate in one step (init if `apic.yaml` is missing, then generate). |
| `apic init` | Write a starter `apic.yaml` (`--force` to overwrite). |
| `apic generate` | Parse, validate, and regenerate the `gen/` package (`--stubs` to also scaffold `service.go`). |
| `apic diff` | Check whether `gen/` (and the `ts:` file, if declared) is up to date with `apic.yaml`; non-zero exit on drift. |

## License

MIT — see [LICENSE](LICENSE).
