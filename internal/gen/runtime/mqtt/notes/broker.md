# Broker behaviour notes (MQTT 5.0)

Reference-team notes for the broker writers. Section numbers refer to the OASIS
MQTT 5.0 specification; `[MQTT-x.y.z-n]` are its conformance statements.
**Pitfall** marks a mistake that real implementations make. **Judgement** marks
a choice the spec leaves open, with our recommendation. Read `codec.md` first
for wire-level validation.

Vocabulary used below:

- **session**: the state that outlives a connection (§4.1);
- **connection**: one network connection that is attached to a session at a
  time;
- **pending queue**: messages waiting to be sent to a session;
- **in-flight**: QoS > 0 messages that have been sent but not completely
  acknowledged.

---

## 1. Connection lifecycle

### 1.1 Before CONNECT

- Put a deadline on the TLS handshake and on the arrival of the first packet.
  The spec says the server SHOULD close if CONNECT doesn't arrive "within a
  reasonable amount of time" (§3.1.4 step 1). **Pitfall:** without that
  deadline, an idle socket that never sends anything stays open forever, which
  is a trivial resource exhaustion. A few seconds to a few tens of seconds is
  reasonable.
- The first packet MUST be CONNECT [MQTT-3.1.0-1]. Anything else: close without
  a reply (a CONNACK error is allowed, but nothing has been negotiated yet).
- The CONNECT is bounded by our Maximum Packet Size like any other packet
  (codec.md §2.3).
- Enforce the client limit as early as possible: before authentication, and
  before allocating any per-client structures. Over the limit: CONNACK 0x97
  Quota exceeded (or 0x89 Server busy), then close (§3.2.2.2).

### 1.2 CONNECT validation and refusals (§3.1.4)

- **Protocol level 3 or 4**: write the 3.1.1 bytes `20 02 00 01` and close
  (product decision). Never answer them with a v5-format CONNACK; they can't
  parse it.
- Malformed CONNECT: optionally CONNACK 0x81/0x82, then close [MQTT-3.1.4-1].
- Authentication failure: CONNACK 0x86 Bad User Name or Password, or 0x87 Not
  authorized, then close [MQTT-3.1.4-2]. The spec also allows closing silently
  to avoid helping a password-guessing attacker (non-normative comment in
  §3.1.4).
- Authentication Method present in CONNECT: enhanced auth is not supported
  (design §2). Reply CONNACK 0x8C Bad authentication method, then close.
- A later AUTH packet from a client whose CONNECT had no Authentication Method is
  a Protocol Error (§3.15). The design chose DISCONNECT 0x8C; either way, close.
- Will QoS above our maximum: CONNACK 0x9B [MQTT-3.2.2-12]. Will Retain when
  retain is unsupported: 0x9A [MQTT-3.2.2-13]. We support both, so these never
  trigger, but keep them in mind if limits become configurable.
- Will Topic must be a valid Topic Name: non-empty and no wildcards. If it isn't:
  CONNACK 0x90.
- Check the will's ACL (write permission) at publish time, with the identity
  from the CONNECT (see §8 below).
- **Client Identifier** (§3.1.3.1):
  - the server MUST accept 1–23 bytes of `[0-9a-zA-Z]` [MQTT-3.1.3-5] and MAY
    accept more. Cap the length (a few hundred bytes) so client IDs can't be
    used to inflate memory;
  - zero-length client ID: allowed. Assign a fresh unique ID that collides with
    no existing session [MQTT-3.2.2-16], process the CONNECT as if the client had
    sent it, and return it as Assigned Client Identifier in CONNACK
    [MQTT-3.1.3-6/7];
  - **Pitfall (3.1.1 habit):** MQTT 5 has no rule rejecting "empty ID with Clean
    Start = 0". It is just a new session under an assigned ID.
- If the server rejects the CONNECT, it MUST NOT process any data the client
  sent after it [MQTT-3.1.4-6]. Stop reading and close.
- A second CONNECT on the same connection is a Protocol Error: close
  [MQTT-3.1.0-2]. This counts as an abnormal close, so the will is published.

### 1.3 CONNACK contents (§3.2.2.3)

The CONNACK MUST be the first packet the server sends (other than AUTH), and
only one per connection ([MQTT-3.2.0-1/2]). Properties worth sending:

- **Receive Maximum**: our inbound QoS > 0 limit for this client. Choose a
  modest value (tens to low hundreds). It bounds how much one publisher can have
  outstanding (§4).
- **Maximum Packet Size**: the configured limit (default 1 MiB).
- **Topic Alias Maximum**: how many inbound aliases we will hold for this
  connection. **Judgement:** a small number such as 10–20. The default 0 (absent)
  disables inbound aliases entirely. Each alias holds a topic string of up to
  64 KiB, so a large maximum multiplied by the number of clients is real memory.
- **Assigned Client Identifier**: only when we generated the ID.
- **Session Expiry Interval**: only if we override the client's value (for
  example, capping it). If absent, the client's value applies (§3.2.2.3.2).
- **Server Keep Alive**: only if we override the client's Keep Alive. The client
  then MUST use it [MQTT-3.2.2-21]. Without it the server MUST use the client's
  value [MQTT-3.2.2-22].
- Maximum QoS, Retain Available, and Wildcard / Subscription Identifier / Shared
  Subscription Available can all be **omitted**, which means "fully supported".
  Only send them to restrict.
- Response Information: only if the client asked with Request Response
  Information = 1, and even then it is optional. If the client sent 0, the
  server MUST NOT send it [MQTT-3.1.2-28]. Simplest: never send it.
- Session Present: see §2.
- A CONNACK with any reason code ≥ 0x80 MUST have Session Present 0
  [MQTT-3.2.2-6] and MUST be followed by close [MQTT-3.2.2-7].

### 1.4 Keep Alive: the 1.5× rule (§3.1.2.10)

- If Keep Alive (or our Server Keep Alive override) is non-zero and **no control
  packet of any kind** arrives within 1.5 × Keep Alive, the server MUST close the
  connection "as if the network had failed" [MQTT-3.1.2-22]. Because it is an
  abnormal close, the will is published. The server may first send DISCONNECT
  0x8D Keep Alive timeout.
- Implement it as a **read** deadline, refreshed after every packet read (any
  packet counts, not only PINGREQ). Do the 1.5× multiplication in time-duration
  arithmetic. **Pitfall:** whole-second integer arithmetic rounds the half
  second away, so a 1-second Keep Alive gets a 1-second timeout instead of 1.5
  seconds.
- Don't use one combined read+write deadline for keepalive. A write deadline is
  a separate concern (§9: slow consumer).
- Keep Alive 0 disables the mechanism. **Judgement:** the broker may impose a
  maximum by returning Server Keep Alive (for example, when a client sends 0 or a
  very large value). The spec allows it; it is optional.
- PINGREQ MUST be answered with PINGRESP [MQTT-3.12.4-1].

### 1.5 DISCONNECT from the client (§3.14)

- Reason 0x00: discard the will without publishing [MQTT-3.14.4-3],
  [MQTT-3.1.2-10].
- Reason 0x04 (Disconnect with Will Message): keep the will. It is published as
  for an abnormal close, after Will Delay (§3.1.2.5).
- Any other reason, or a close without DISCONNECT: abnormal, so the will is
  published.
- The client may change Session Expiry Interval in DISCONNECT (§3.14.2.2.2):
  - if the CONNECT value was 0 and DISCONNECT sets a non-zero value, that is a
    Protocol Error. Don't treat the packet as a valid DISCONNECT; send
    DISCONNECT 0x82 and close. The will is therefore published;
  - otherwise the new value replaces the old one, and the will's effective delay
    must be recomputed (§3).
- The server MUST NOT put Session Expiry Interval into a DISCONNECT it sends
  [MQTT-3.14.2-2].

### 1.6 DISCONNECT from the server

- Allowed only after a successful CONNACK [MQTT-3.14.0-1]. After sending it the
  server MUST NOT send anything else on that connection and MUST close it
  [MQTT-3.14.4-1/2].
- Use the specific codes:
  - 0x8E Session taken over;
  - 0x8B Server shutting down (on broker close);
  - 0x8D Keep Alive timeout;
  - 0x93 Receive Maximum exceeded;
  - 0x94 Topic Alias invalid;
  - 0x95 Packet too large;
  - 0x97 Quota exceeded;
  - 0x81 / 0x82 for codec errors.
- A broker-initiated close is "the server closes the connection without first
  receiving DISCONNECT 0x00", so the will is published (§3.1.2.5 list).

---

## 2. Sessions, Clean Start, takeover

### 2.1 Clean Start and Session Present (§3.1.2.4, §3.2.2.1.1)

- Clean Start = 1: discard any existing session and create a new one
  [MQTT-3.1.2-4]. Session Present = 0 [MQTT-3.2.2-2].
- Clean Start = 0 with an existing session: resume it, Session Present = 1
  [MQTT-3.1.2-5], [MQTT-3.2.2-3]. Without one: create a new session, Session
  Present = 0 [MQTT-3.1.2-6].
- What a server session holds (§4.1):
  - the fact that it exists;
  - subscriptions, including Subscription Identifiers;
  - in-flight outbound QoS 1/2 messages;
  - pending outbound QoS 1/2 messages (QoS 0 optionally);
  - inbound QoS 2 packet identifiers awaiting PUBREL;
  - the will and its delay;
  - the time the session will end, when disconnected.
- **Not** part of the session: retained messages (§4.1), topic aliases, send and
  receive quota (§4.9), Keep Alive. Those reset with every connection.

### 2.2 Session expiry (§3.1.2.11.2, §4.1.1)

- Absent or 0: the session ends when the connection closes. 0xFFFFFFFF: the
  session never expires.
- The server MUST keep the session after close if the interval is > 0
  [MQTT-3.1.2-23], and MUST discard it once the connection is closed **and** the
  interval has passed [MQTT-4.1.0-2]. Never discard while connected
  [MQTT-4.1.0-1].
- The expiry clock starts at **disconnect**, not at connect.
- Use one shared scheduler, for example a time-ordered set of deadlines, for
  session expiry and will delay. One timer per session is also fine; scanning
  every session every second doesn't scale to the client limit.
- With `DataDir`, persist the disconnect time (or the absolute expiry deadline).
  After a restart, a session whose deadline passed while the broker was down
  expires immediately. The spec explicitly tolerates late deletion caused by a
  stopped clock (non-normative comment, §3.1.2.11.2).
- **Judgement:** cap Session Expiry at a broker maximum to bound memory for
  abandoned sessions. If you cap, return the effective value in CONNACK.

### 2.3 Session takeover (§3.1.4 step 1; Review Focus 2)

When a CONNECT arrives for a Client ID whose session currently has a live
connection:

1. Validate and authenticate the new CONNECT first. A failed newcomer must not
   kick the existing client off.
2. Serialize on the Client ID, using a per-ID lock or a single owner goroutine
   per session. Two simultaneous CONNECTs for the same ID must be handled one
   after the other.
3. Send DISCONNECT **0x8E Session taken over** to the old connection and close
   it [MQTT-3.1.4-3].
4. Handle the old connection's will (non-normative comment after
   [MQTT-3.1.4-3]):
   - if the old session ends now (new CONNECT has Clean Start = 1, or the old
     Session Expiry was 0): publish the old will **now**, ignoring its delay,
     because "the session ends";
   - else, if the old Will Delay is 0: publish now, because the connection
     closed;
   - else (delay > 0, session continues): **do not** publish. A new connection
     arrived before the delay elapsed [MQTT-3.1.3-9].
5. Apply Clean Start to the session (§2.1).
6. Attach the session to the new connection. Re-initialize everything that is
   per connection: inbound and outbound alias tables, send quota from the new
   CONNECT's Receive Maximum, our receive quota, keepalive deadline, and the
   client's Maximum Packet Size.
7. Write CONNACK **before** anything else, then resume delivery (§2.4).

Concurrency hazards:

- **Pitfall:** the old connection's teardown path, which runs asynchronously
  when its socket closes, typically does things like "publish the will", "start
  the expiry timer" and "drop the session if expiry is 0". If it runs after the
  takeover, it destroys the session the new connection now owns. Give every
  attachment a generation number, or compare connection identity. Teardown only
  touches session state if it is still the current owner.
- **Pitfall:** messages routed to the session while the takeover is in progress
  must land in the **session's** pending queue, not in a buffer that belongs to
  the dying connection. The queue belongs to the session. A connection only
  drains it.
- Nothing may reach the new socket before its CONNACK [MQTT-3.2.0-1]. Start the
  new connection's writer only after CONNACK has been written, or make CONNACK
  the first item in its outbound path.

### 2.4 Resume ordering (§4.4, §4.6)

With Session Present = 1, after CONNACK, in this order:

1. **Retransmit in-flight outbound messages**, in the order they were originally
   sent. [MQTT-4.4.0-1] requires the resend. Ordering follows from the
   server's Ordered Topic rule [MQTT-4.6.0-5/6]; [MQTT-4.6.0-1] states the same
   rule for clients.
   - a QoS 1 PUBLISH not yet PUBACKed, and a QoS 2 PUBLISH not yet PUBRECed: the
     same packet identifier, **DUP = 1** [MQTT-3.3.1-1];
   - a QoS 2 message that already got PUBREC: resend **PUBREL**, never the
     PUBLISH [MQTT-4.3.3-6].
2. Then the **pending queue** (never sent; DUP = 0; new packet identifiers
   assigned when they are sent).
3. Then live traffic.

Details:

- Keep in-flight entries in send order with a **per-session sequence number**.
  **Pitfall:** sorting by packet identifier breaks at wrap-around (65535 → 1).
  Sorting by a timestamp with one-second resolution reorders messages sent in
  the same second. Both break ordering (§4.6).
- Store messages in a **connection-neutral** form: full topic name, original
  QoS, payload, properties, and the time received (for expiry). Apply the
  per-connection pieces only when writing to the wire: topic alias, remaining
  Message Expiry, DUP flag, and Subscription Identifiers. **Pitfall:** caching
  the encoded bytes of the first transmission and resending them after
  reconnect sends a topic alias that no longer exists on the new connection
  [MQTT-3.3.2-7].
- **Judgement:** count retransmitted PUBLISHes against the new connection's
  send quota. The spec doesn't say whether resends count; this is the
  conservative reading of §4.9. If the client's new Receive Maximum is smaller
  than the number of unacknowledged messages, resend the oldest ones up to the
  quota and the rest as acks come back. This keeps the order. PUBRELs are not
  PUBLISHes, so they don't consume quota.
- **No other retransmission.** MQTT 5 forbids resending at any other time
  (timeouts, timers) [MQTT-4.4.0-1]. **Pitfall:** the 3.1.1-era "retry unacked
  after N seconds" loop is a spec violation in v5.
- If a PUBACK or PUBREC comes back with a reason code ≥ 0x80, the message counts
  as acknowledged. Never retransmit it [MQTT-4.4.0-2].

---

## 3. Will message and Will Delay (§3.1.2.5, §3.1.3.2.2)

- The will is published when the connection closes abnormally (I/O error,
  keepalive timeout, client close without DISCONNECT 0x00, server-initiated
  close, protocol error) **and** either the Will Delay has elapsed or the session
  has ended, **whichever comes first** [MQTT-3.1.2-8], [MQTT-3.1.3-9].
- Effective delay = min(Will Delay Interval, Session Expiry Interval). Session
  Expiry 0 or absent means the session ends at close, so the will goes out
  immediately.
- If DISCONNECT changes Session Expiry, recompute. A client can use this
  deliberately: Will Delay larger than Session Expiry plus DISCONNECT 0x04 means
  "tell everyone when my session expires" (non-normative comment, §3.1.2.5).
- A new connection for the same Client ID before the delay elapses cancels the
  pending will [MQTT-3.1.3-9]. But a Clean Start = 1 reconnect ends the old
  session, which triggers the will (§2.3 step 4).
- Once published, or discarded via DISCONNECT 0x00, remove the will from the
  session [MQTT-3.1.2-10] so it can never fire twice. Typical double-fire cases:
  takeover plus teardown, or a timer plus session expiry.
- The will is an ordinary application message once published:
  - it goes through ACL (write), retained handling (Will Retain = 1 means it is
    stored as retained [MQTT-3.1.2-15]), and normal fan-out;
  - its Will Properties are carried as the message's properties: Payload Format,
    Message Expiry, Content Type, Response Topic, Correlation Data, and User
    Properties in order [MQTT-3.1.3-10]. Will Delay is consumed by the broker and
    not forwarded.
- **Broker shutdown:** closing every client with 0x8B is a server-initiated
  close, so wills would fire. The spec lets a server defer wills across a
  shutdown or failure until restart (§3.1.2.5). **Judgement:** either publish
  them before the final store flush (retained wills then survive in the
  snapshot), or persist the pending wills and fire them after restart. Pick one
  deliberately. Don't let it happen as a side effect of teardown ordering.

---

## 4. Flow control: Receive Maximum and in-flight (§4.9, §3.3.4)

There are two independent quotas per connection.

**Inbound (client → broker): the Receive Maximum we advertised.**

- Count QoS 1 and QoS 2 PUBLISHes we received and haven't finished
  acknowledging. A QoS 1 is finished when we send PUBACK; a QoS 2 when we send
  PUBCOMP, or when we send PUBREC with ≥ 0x80.
- If the client exceeds the limit: DISCONNECT 0x93 (§3.3.4 after
  [MQTT-3.3.4-7]).
- Spec baseline: the broker acks a publisher as soon as it has taken ownership.
  That means the message is in the queue of every matching session
  ([MQTT-4.3.2-4], [MQTT-4.5.0-1]; see §5.2). Routing never waits for a
  subscriber (§9), so this limit mainly protects the broker from publishers
  that pipeline too much. It is **not** a way to slow publishers down to the
  speed of a slow subscriber; that is what the bounded queues in §9 are for.

**Outbound (broker → client): the client's Receive Maximum from CONNECT.**

- If absent, it is 65,535.
- The send quota starts at that value [MQTT-4.9.0-1]. Decrement on every QoS > 0
  PUBLISH sent. At zero, send no more QoS > 0 PUBLISHes [MQTT-4.9.0-2]; QoS 0 MAY
  continue.
- Increment on PUBACK, on PUBCOMP (even with an error code), and on PUBREC with
  ≥ 0x80 (§4.9).
- **Never above the initial value.** A PUBCOMP for a PUBREL resent after
  reconnect could otherwise inflate it (§4.9).
- The quota is per connection, not per session: it resets on reconnect (§4.9
  last paragraph).
- Messages that can't be sent because the quota is 0 stay in the session's
  pending queue. They are not dropped.
- Other packets (acks, SUBACK, PINGRESP) are never delayed by the quota
  [MQTT-3.3.4-10], [MQTT-4.9.0-3].
- **Pitfall:** sharing a single counter between inbound and outbound, or
  counting QoS 0, leads to deadlocks or spurious 0x93 disconnects.

---

## 5. Inbound PUBLISH handling (§3.3.4, §4.3)

### 5.1 Checks, in order

1. Topic alias resolution (§6). Do this even for a duplicate QoS 2 that will be
   suppressed (step 5): the packet may be the one that establishes the alias.
2. Topic Name validity: non-empty, no wildcards (codec.md §5.3).
   **Judgement:** refuse client publishes to topics starting with `$` (the server
   SHOULD prevent clients from using them, §4.7.2). This keeps `$SYS` clean.
3. QoS above our maximum: DISCONNECT 0x9B. RETAIN when retain is unsupported:
   DISCONNECT 0x9A. Neither applies if we support everything.
4. ACL write check (§8).
5. Packet-identifier state (QoS 2), described below.

**Refused publish (ACL, `$` topic, quota):**

- QoS 0: drop silently.
- QoS 1 / 2: **must still be answered**, with PUBACK or PUBREC carrying 0x87 Not
  authorized, 0x90 Topic Name invalid or 0x97 Quota exceeded (§3.4.2.1,
  §3.5.2.1).
- **Pitfall:** returning early without any ack leaves the client's packet
  identifier and send quota stuck until it reconnects, and the resend then gets
  dropped again. Every QoS > 0 PUBLISH gets an ack.

### 5.2 QoS 1 (§4.3.2)

- The receiver accepts ownership, routes the message, and sends PUBACK with the
  same identifier [MQTT-4.3.2-4].
- After the PUBACK, a new PUBLISH with that identifier is a **new** message, even
  if DUP = 1 [MQTT-4.3.2-5]. At-least-once, so duplicates are expected.
- "Routes the message" means it has been appended to each matching session's
  queue, including the queue of the in-process application subscription. It
  does **not** mean waiting until any subscriber has processed it. The Handler
  contract in common.md ("acks only after the Handler returns") governs the
  in-process subscription's own queue: an entry is removed only after its
  Handler returns, which is the in-process equivalent of a subscriber's PUBACK.
  Whether an external publisher's PUBACK should also wait for the in-process
  Handler is a coordinator decision, because design §5 can be read either way.
  If it does wait, it must not block the publisher's read loop (§9) and it must
  keep PUBACKs in receipt order.

### 5.3 QoS 2 (§4.3.3), the most error-prone part

- On the first PUBLISH with identifier N:
  - route it, which takes ownership: the message is added to every matching
    session's queue [MQTT-4.5.0-1];
  - record "N awaiting PUBREL" in the publisher's session;
  - send PUBREC 0x00 [MQTT-4.3.3-8].
- Any further PUBLISH with identifier N **before the PUBREL**, whether DUP is set
  or not: answer **PUBREC 0x00 again** and **do not route again**
  [MQTT-4.3.3-10].
  - **Pitfall:** answering this with PUBREC 0x91 "Packet Identifier in use" is
    wrong. 0x91 makes a compliant client abandon the message, and this is
    exactly the retransmission a client does after reconnect. Some
    implementations also treat a PUBLISH without DUP as new here. The spec
    doesn't make that distinction.
- On PUBREL N:
  - forget N;
  - send PUBCOMP 0x00 [MQTT-4.3.3-11];
  - after that, identifier N is free for a new message [MQTT-4.3.3-12].
- PUBREL for an unknown identifier: PUBCOMP **0x92** Packet Identifier not
  found. Don't disconnect. This is normal after a broker restart that lost
  state, or after a duplicate PUBREL.
- If we sent PUBREC ≥ 0x80 (refused), the identifier is not held. The next
  PUBLISH with it is new [MQTT-4.3.3-9].
- Delivery timing: the flow above forwards on receipt of the PUBLISH. That is
  what the "store Packet Identifier, then initiate onward delivery" example in
  §4.4 (Figure 4.3) shows. Holding the message back until PUBREL is also
  possible, but it adds state for no benefit here.

### 5.4 Restart in the middle of a QoS 2 flow (Review Focus 4)

What must be in the `DataDir` snapshot so that an inbound QoS 2 message reaches
the application handler exactly once across a graceful restart:

- **Publisher side:** the set of identifiers awaiting PUBREL, per session. After
  restart the publisher resends PUBREL (not PUBLISH, [MQTT-4.3.3-6]). We find the
  identifier, answer PUBCOMP 0x00 and route nothing. If the set were lost we
  would answer 0x92, which is harmless, but a resent PUBLISH (if PUBREC never
  reached the client) would be routed **again**. That is why the set matters.
- **Subscriber side:** the routed message, in every subscriber session's pending
  or in-flight state. That includes the in-process application subscription,
  which must be persisted like any other session.
- **Ordering rule:** a state change must be in memory, and therefore in the next
  snapshot, **before** the ack that depends on it leaves the socket:
  - route and record N before sending PUBREC;
  - remove the message from the in-process queue only after its Handler
    returned.
  With a debounced snapshot, a crash can lose up to the debounce window (design
  §6.4). The forced flush on `Close` makes a graceful restart exact.
- **Outbound QoS 2 to a client:** persist whether each in-flight message is
  "PUBLISH sent, awaiting PUBREC" (keep the full message) or "PUBREL sent,
  awaiting PUBCOMP" (the identifier is enough). After restart, resend the right
  packet per §2.4.

---

## 6. Topic aliases (§3.3.2.3.4, §3.3.4)

- Aliases exist **per connection, per direction**, and never carry over to
  another connection [MQTT-3.3.2-7]. Reset both tables on every new
  connection, including a takeover of the same session.
- Inbound (client → broker), checked against the Topic Alias Maximum *we*
  advertised:
  - alias 0, or above our maximum: DISCONNECT 0x94;
  - alias plus a non-empty topic: set or replace the mapping, use the topic;
  - alias plus an empty topic: use the mapping. If there is none: DISCONNECT
    0x82;
  - no alias and an empty topic: DISCONNECT 0x82.
  - **Pitfall:** returning an empty topic for an unknown alias and continuing
    routes a message to "".
- Outbound (broker → client): the broker may **choose never to send aliases**.
  That is fully compliant and the simplest option (Judgement: recommended). If
  you do send them:
  - respect the client's Topic Alias Maximum; absent or 0 means none
    [MQTT-3.1.2-26/27];
  - keep the table per connection;
  - always send the full topic on retransmissions after reconnect (see §2.4).
- Topic Alias is a per-hop property. Never forward the publisher's alias to
  subscribers.

---

## 7. Routing and fan-out

### 7.1 Matching (§4.7)

- `+` matches exactly one level and must occupy a whole level. `#` matches the
  parent level and every level below it, must be the last character, and must
  follow `/` or stand alone [MQTT-4.7.1-1/2]. Filters like `sport/tennis#` or
  `a+/b` are invalid: SUBACK 0x8F. **Pitfall:** checking only that `#` is the
  last character accepts `a/b#`.
- Matching is case-sensitive and byte-exact, with no normalization
  [MQTT-4.7.3-4].
  - Empty levels are real levels: `/finance` matches `+/+` and `/+`, but not
    `+`.
  - `sport/+` matches `sport/` but not `sport`.
  - `sport/#` also matches `sport`.
- **`$` rule:** a filter starting with `+` or `#` never matches a topic starting
  with `$` [MQTT-4.7.2-1]. This also applies to **retained** messages sent on
  subscribe.
  - **Pitfall:** excluding only the literal `$SYS` prefix, or applying the rule
    only to live traffic and not to retained delivery.
- `$share` is a literal, case-sensitive prefix (§4.8.2). **Pitfall:** comparing
  it case-insensitively turns `$SHARE/x/y` into a shared subscription.

### 7.2 What a forwarded PUBLISH carries

- QoS = min(published QoS, granted QoS of the subscription) [MQTT-3.8.4-8].
- RETAIN:
  - 0 unless the subscription has Retain As Published = 1, in which case it is
    copied [MQTT-3.3.1-12/13];
  - for retained messages sent **because of a new subscription**, RETAIN is
    always 1 (§3.3.1.3).
- DUP: decided by our own retransmission only. Never copied from the publisher
  [MQTT-3.3.1-3].
- Forwarded unchanged:
  - Payload Format Indicator, Content Type, Response Topic and Correlation
    Data ([MQTT-3.3.2-4], [MQTT-3.3.2-15/16/20]);
  - all User Properties, in their original order ([MQTT-3.3.2-17/18]).
  - **Pitfall:** when the subscriber set Request Problem Information = 0,
    some implementations strip User Properties from forwarded PUBLISHes too.
    The restriction covers every packet *except* PUBLISH, CONNACK and
    DISCONNECT [MQTT-3.1.2-29]. Keep them on PUBLISH; strip them (and Reason
    String) from PUBACK, PUBREC, PUBREL, PUBCOMP, SUBACK and UNSUBACK.
- Message Expiry Interval: the received value minus the time spent waiting in
  the broker [MQTT-3.3.2-6]. Round so that a message which hasn't expired never
  goes out with 0. Omit the property if the original had none.
- Subscription Identifiers: those of **this subscriber's** matching
  subscriptions only (§3.3.4).
- No Local: never deliver to the session whose Client ID published the message,
  when the subscription has No Local = 1 [MQTT-3.8.3-3].
- **Overlapping subscriptions** of one session (§3.3.4): either one copy at the
  **highest** granted QoS, carrying **all** matching Subscription Identifiers
  [MQTT-3.3.4-2/4], or one copy per subscription, each with its own identifier
  [MQTT-3.3.4-5]. **Judgement:** one merged copy is friendlier to clients.
- Check the outgoing size against the client's Maximum Packet Size **before**
  assigning a packet identifier or consuming quota. If the message is too large,
  discard it for that client and behave as if it had been delivered
  [MQTT-3.1.2-24/25]. Count it in `$SYS` dropped.

### 7.3 Ordering (§4.6)

- Every topic is an Ordered Topic for non-shared subscriptions by default
  [MQTT-4.6.0-6]. For each (publisher, topic, QoS), subscribers must receive
  messages in the order the publisher sent them [MQTT-4.6.0-5].
- Practical consequence: route a publisher's messages **in receipt order**,
  synchronously from its read path, or through a per-publisher FIFO, into each
  subscriber's queue. Each subscriber's writer drains its queue in FIFO order.
  **Pitfall:** spawning one goroutine per incoming PUBLISH to do fan-out
  reorders messages under load.
- **Pitfall (subscribe race):** a retained message delivered for a new
  subscription can overtake, or be overtaken by, a live publish on the same
  topic. Enqueue the retained messages into the session's queue under the same
  lock or ordering domain as live routing, right after the subscription becomes
  visible to routing.

---

## 8. Subscriptions, ACL, retained

### 8.1 SUBSCRIBE (§3.8.4)

- Process each filter as if it came in its own SUBSCRIBE, then answer with one
  SUBACK. It has the same packet identifier and one reason code per filter, in
  order ([MQTT-3.8.4-1/2/5/6], [MQTT-3.9.3-1]).
- Per-filter results:
  - granted QoS 0/1/2;
  - 0x8F for an invalid filter;
  - 0x87 Not authorized;
  - 0x97 Quota exceeded, when the subscription cap per session is reached;
  - 0x9E / 0xA1 / 0xA2 only if those features were advertised as unsupported.
- An identical filter in the same session **replaces** the subscription (new
  options, new Subscription Identifier or none) without losing messages
  [MQTT-3.8.4-3/4]. "Did it already exist?" is the input for Retain Handling 1.
- The server may begin sending matching PUBLISHes before the SUBACK (§3.8.4).
- ACL: check `read` permission on the filter at subscribe time; if refused,
  0x87. **Security:** also re-check `read` permission **per delivered topic**. A
  subscription to `#` must not leak topics the ACL would refuse individually.
  The subscribe-time check is only early feedback.

### 8.2 Retained messages (§3.3.1.3)

- RETAIN = 1 on an incoming PUBLISH replaces the retained message for that exact
  topic [MQTT-3.3.1-5]. The message is still forwarded normally to current
  subscribers.
- An empty payload with RETAIN = 1 deletes the retained message
  [MQTT-3.3.1-6]. It is never stored as one [MQTT-3.3.1-7], but it is still
  delivered to current subscribers as a normal message.
- RETAIN = 0 never touches the retained store [MQTT-3.3.1-8].
- QoS 0 retained messages SHOULD be stored too (§3.3.1.3).
- Store topic, QoS, payload, all forwardable properties, and the arrival time,
  so that remaining expiry can be computed on delivery. An expired retained
  message is discarded (§3.3.1.3). Messages without an expiry never expire.
- Delivery on subscribe follows the subscription's Retain Handling:
  - 0: always send matching retained messages [MQTT-3.3.1-9];
  - 1: send only if the subscription did not already exist [MQTT-3.3.1-10];
  - 2: never send [MQTT-3.3.1-11].
  - Shared subscriptions **never** get retained messages (§4.8.2, §3.8.4).
- Retained messages are not part of any session and survive session expiry
  (§4.1). With `DataDir` they get their own bucket.
- Resource limit: count and bytes of retained messages. **Judgement:** add a
  global cap, because otherwise one client can fill memory with unique topics.

### 8.3 UNSUBSCRIBE (§3.10.4)

- Byte-exact comparison against the session's filters, including the full
  `$share/name/filter` string [MQTT-3.10.4-1].
- Stop adding new matching messages [MQTT-3.10.4-2], but finish delivering QoS 1
  and QoS 2 messages that were already started [MQTT-3.10.4-3].
- Always answer UNSUBACK, one code per filter: 0x00 or 0x11 No subscription
  existed [MQTT-3.10.4-4/5], [MQTT-3.11.3-1].

---

## 9. Pending queue limits: slow and offline subscribers (Review Focus 3)

- Every session has one bounded pending queue (`MaxQueued`), whether connected
  or not. Routing **never blocks** on a subscriber. One stuck subscriber must not
  slow the publisher or other subscribers.
- Policy: once the queue holds `MaxQueued` messages,
  - drop new **QoS 0** messages for that session;
  - **hold QoS ≥ 1**: keep appending up to a hard cap above `MaxQueued`
    (Judgement: a small multiple, or better a byte budget);
  - beyond the hard cap, drop the newest QoS ≥ 1 message for that session, count
    it, and log (rate-limited).
  - The spec allows a server to discard state for resource reasons
    (non-normative comment, §4.1.1). It just must not happen silently: count it
    in `$SYS` dropped.
  - Alternative for a *connected* subscriber stuck at the hard cap: DISCONNECT
    0x97 Quota exceeded. The session survives if its expiry is > 0, and
    delivery resumes on reconnect.
- **Pitfall:** a "try to put it on the connection's outgoing buffer, else drop"
  scheme drops QoS 1/2 too, and then rolls back the in-flight entry, quietly
  turning QoS 1 into QoS 0.
- **Bound bytes, not just counts.** 1000 messages × 1 MiB is 1 GiB per session.
- **Message expiry on queued messages:**
  - expired pending messages (never sent) are discarded instead of being sent
    [MQTT-3.3.2-5];
  - a message already **sent** (in-flight) is **not** expired. QoS 2 keeps going
    through PUBREL/PUBCOMP even if its expiry passed ([MQTT-4.3.3-7],
    [MQTT-4.3.3-13]).
  - **Pitfall:** a periodic sweep that deletes expired in-flight entries breaks
    the QoS 2 handshake and the resend rules.
  - Expiry can be checked lazily when a message is dequeued; no timer per
    message is needed. A periodic sweep of the pending queues of *offline*
    sessions is still useful to free memory.
- **Slow writer:** use a per-write deadline on the socket. A client that stops
  reading fills the TCP buffer, the write blocks, and without a deadline the
  writer goroutine is stuck forever. When a write times out, treat the
  connection as failed: close it, publish the will, and keep the session.

---

## 10. Shared subscriptions (§4.8.2)

- Filter form `$share/{ShareName}/{filter}`:
  - the ShareName is at least one character and contains none of `/`, `+`,
    `#`;
  - it must be followed by `/` and a non-empty valid filter [MQTT-4.8.2-1/2];
  - otherwise SUBACK 0x8F.
- Identity: the subscription is the whole string, so share name and filter
  together. The same share name with different filters are different groups,
  and `$share/a/x` and `$share/b/x` are independent groups.
- Each matching message goes to **exactly one** session of each group, in
  addition to all non-shared subscribers. A session holding both a shared and a
  non-shared matching subscription may legitimately get two copies (§4.8.2
  notes).
- **Selection (Judgement):** round-robin over the group's members, skipping
  members that are offline or whose pending queue is at its limit. Fall back to
  any member if all are busy. Selection must be deterministic enough to test,
  for example strict round-robin when all members are idle. **Pitfall:**
  "whatever comes first when iterating a hash map" is neither fair nor
  testable.
- Granted QoS is per member. Use the chosen member's own QoS and Subscription
  Identifiers [MQTT-4.8.2-3].
- Connection loss mid-delivery:
  - QoS 2 already started to a member: finish with that member when it
    reconnects. If its session ends, the message is **not** given to another
    member [MQTT-4.8.2-4/5];
  - QoS 1: you MAY wait for the member, and SHOULD redeliver to another member if
    its session ends (§4.8.2 notes).
- A member answering PUBACK/PUBREC ≥ 0x80: discard the message. Don't try
  another member [MQTT-4.8.2-6].
- No Local on a shared filter: Protocol Error, DISCONNECT 0x82 [MQTT-3.8.3-4].
- The design states `RunMQTT` doesn't use shared subscriptions; this exists for
  external clients.

---

## 11. Packet identifiers (broker → client)

- Per session, one space of non-zero 16-bit values, used for outbound QoS > 0
  PUBLISH [MQTT-2.2.1-4]. Independent of the identifiers the client uses towards
  us (§2.2.1).
- An identifier is busy from the PUBLISH until:
  - PUBACK (QoS 1);
  - PUBCOMP (QoS 2);
  - PUBREC ≥ 0x80 (QoS 2 refused).
- Assign the identifier when the message leaves the pending queue for the wire,
  not when it is routed. A session with a large offline queue must not exhaust
  the 65,535 values.
- Allocate by scanning forward from the last value used, skipping busy ones.
  This keeps just-released values out of reuse for a while, which helps
  debugging and keeps late duplicates unambiguous.
- PUBACK/PUBREC/PUBCOMP for an identifier we don't consider in-flight:
  - unknown PUBREC: answer PUBREL 0x92;
  - unknown PUBACK or PUBCOMP: ignore.
  Never disconnect for these.

---

## 12. `$SYS` topics (§4.7.2)

Publish a small set of broker statistics under `$SYS/broker/…`, as **retained**
messages refreshed on a timer (Judgement: every 10–30 s; only republish values
that changed). The names below follow the long-standing community convention
that monitoring tools expect:

| Topic | Payload (decimal text) |
|---|---|
| `$SYS/broker/version` | broker / apic version string |
| `$SYS/broker/uptime` | seconds since start |
| `$SYS/broker/clients/connected` | currently connected |
| `$SYS/broker/clients/disconnected` | sessions alive but offline |
| `$SYS/broker/clients/total` | connected + disconnected |
| `$SYS/broker/clients/maximum` | peak connected since start |
| `$SYS/broker/messages/received` | application messages received |
| `$SYS/broker/messages/sent` | application messages sent |
| `$SYS/broker/messages/dropped` | dropped by queue limits, size or expiry |
| `$SYS/broker/subscriptions/count` | active subscriptions |
| `$SYS/broker/retained messages/count` | retained store size |
| `$SYS/broker/load/bytes/received` | bytes read |
| `$SYS/broker/load/bytes/sent` | bytes written |

- Matching: `#` and `+/…` never see these [MQTT-4.7.2-1]. Only filters starting
  with `$SYS/` do.
- Clients must not be able to publish under `$` (see §5.1). The ACL also applies
  to reading `$SYS`.
- Don't persist `$SYS` retained messages to `DataDir`; they are regenerated.
- Counters are read concurrently: use atomic counters.

---

## 13. Security and resource checklist

- Non-loopback listener without Auth/Users: refuse to start unless `AllowAll`
  (design §6.5).
- Deadlines: pre-CONNECT, TLS handshake, keepalive read deadline, per-write
  deadline.
- Limits:
  - packet size (checked before allocation);
  - clients;
  - pending queue (count and bytes) per session;
  - subscriptions per session;
  - filters per SUBSCRIBE;
  - inbound topic aliases (small);
  - client ID length;
  - retained store;
  - User Properties per packet.
- Never trust the client's identifiers or quotas: validate every packet
  identifier against our own state.
- Password comparison for the static user list: constant-time.
- Logging: never log passwords or payloads by default.
- One writer per connection. Every packet goes through it: CONNACK, acks, PINGRESP,
  DISCONNECT and PUBLISH. Encode each packet completely, then do one write.
