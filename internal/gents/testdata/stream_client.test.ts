// Runs against the generated example client (copied next to it as api.ts)
// by TestGenerate_StreamClient, with fetch replaced by canned responses.
import assert from "node:assert/strict";
import { ApiError, createClient } from "./api.ts";

const enc = new TextEncoder();
const frame = (data: object, event?: string) => (event ? `event: ${event}\n` : "") + `data: ${JSON.stringify(data)}\n\n`;
const body = (chunks: string[], onCancel?: () => void) =>
  new ReadableStream({
    start(c) {
      for (const ch of chunks) c.enqueue(enc.encode(ch));
      if (!onCancel) c.close();
    },
    cancel: onCancel,
  });

let next: Response;
const urls: string[] = [];
const inits: RequestInit[] = [];
globalThis.fetch = (async (url: string, init: RequestInit) => {
  urls.push(url);
  inits.push(init);
  return next;
}) as typeof fetch;
const client = createClient({ baseUrl: "http://x" });

// Events arrive split at arbitrary chunk boundaries.
const whole = frame({ code: 0, status: "OK", data: { id: "1" } }) + frame({ code: 0, status: "OK", data: { id: "2" } });
next = new Response(body([whole.slice(0, 7), whole.slice(7, 50), whole.slice(50)]));
const ids: string[] = [];
for await (const p of client.getPostsByIDEvents({ id: "p 1" })) ids.push(p.id);
assert.deepEqual(ids, ["1", "2"]);
assert.equal(urls[0], "http://x/posts/p%201/events");

// An `event: error` frame mid-stream throws ApiError.
next = new Response(body([frame({ code: 0, status: "OK", data: { id: "1" } }), frame({ code: 10, status: "ABORTED", message: "stopped" }, "error")]));
await assert.rejects(
  async () => {
    for await (const _ of client.getPostsByIDEvents({ id: "1" }));
  },
  (e: unknown) => e instanceof ApiError && e.code === "ABORTED" && e.message === "stopped",
);

// A non-2xx response throws before any event.
next = new Response(JSON.stringify({ code: 5, status: "NOT_FOUND", message: "nope" }), { status: 404 });
await assert.rejects(
  async () => {
    for await (const _ of client.getPostsByIDEvents({ id: "1" }));
  },
  (e: unknown) => e instanceof ApiError && e.code === "NOT_FOUND" && e.httpStatus === 404,
);

// Breaking out of the loop closes the connection.
let cancelled = false;
next = new Response(body([frame({ code: 0, status: "OK", data: { id: "1" } })], () => { cancelled = true; }));
for await (const _ of client.getPostsByIDEvents({ id: "1" })) break;
assert.ok(cancelled, "breaking out of the loop must cancel the response body");

// An AbortSignal reaches fetch, so an idle stream can be stopped.
const ac = new AbortController();
next = new Response(body([]));
for await (const _ of client.getPostsByIDEvents({ id: "1" }, { signal: ac.signal }));
assert.equal(inits.at(-1)?.signal, ac.signal);

console.log("ok");
