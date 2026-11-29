# Client behaviour notes (MQTT 5.0)

Reference-team notes for the client writer. Section numbers refer to the OASIS
MQTT 5.0 specification; `[MQTT-x.y.z-n]` are its conformance statements.
**Pitfall** marks a mistake that real implementations make. **Judgement** marks
a choice the spec leaves open, with our recommendation. Read `codec.md` for
wire-level validation. The client must apply the same strictness to what the
*server* sends.

Scope (design §2, §5):

- the client is used in "external broker" mode;
- QoS 0/1/2, TLS, keepalive, automatic reconnect with backoff, resubscribe, and
  persistent sessions held in memory only (no client-side disk store);
- `Dial` returns after the first successful CONNACK and reconnects in the
  background after that;
- Handlers ack after they return;
- publishes wait across reconnects until their context ends.

---

## 1. CONNECT we send (§3.1)

- Protocol name `MQTT`, level 5. We never fall back to 3.1.1.
- Client ID and Clean Start, derived from the config:
  - `ClientID` empty: generate a random ID locally, made of `[0-9a-zA-Z]` and at
    most 23 characters so that every server must accept it [MQTT-3.1.3-5]. Use
    **Clean Start = 1** and Session Expiry 0 (design §5). Keep the same
    generated ID for the life of the client object; with expiry 0 it doesn't
    matter much, but it makes logs readable.
  - `ClientID` set and `SessionExpiry > 0`: **Clean Start = 0 on every connect,
    including the first one**, so the broker's stored session (queued QoS ≥ 1
    messages) from the previous process run is picked up. Send Session Expiry
    Interval in seconds, rounded up, capped at 0xFFFFFFFE unless "forever" is
    really intended.
  - `ClientID` set and `SessionExpiry` is 0: Clean Start = 1, expiry 0.
- Keep Alive in seconds, from the config (0 maps to 60 s per design). Round up;
  never send 0 by accident.
- Properties worth sending:
  - **Receive Maximum**: how many unacknowledged QoS > 0 messages the server may
    push at us. Set it to what the dispatcher can buffer (§6). That turns the
    server's flow control into our backpressure.
  - **Maximum Packet Size**: the same 1 MiB default as the broker. The server
    then MUST NOT send us anything bigger [MQTT-3.1.2-24]. It also discards such
    messages for us, so we never see them.
  - **Topic Alias Maximum**: **Judgement:** 0 (absent) is simplest; the server
    then may not send aliases [MQTT-3.1.2-27]. If non-zero, implement inbound
    alias resolution (§7).
  - Request Problem Information: leave absent (= 1) so error acks carry Reason
    Strings, which are useful in logs.
- Will (§3.1.2.5, §3.1.3):
  - Will Topic, Will Payload (may be empty), Will QoS, Will Retain;
  - Will Delay Interval in seconds, as a Will Property;
  - a will is published on any abnormal disconnect, so `Close` must send
    DISCONNECT 0x00 to suppress it (§9).
- Credentials: Username (UTF-8 string) and Password (binary). In v5 a password
  may be sent without a username (§3.1.2.9).
- Don't send an Authentication Method: enhanced auth is not supported.

---

## 2. CONNACK handling (§3.2)

- The first packet from the server must be CONNACK. AUTH is impossible here
  because we sent no Authentication Method (Protocol Error, §3.15). Put a
  deadline on waiting for it; **Judgement:** around 15–30 s.
- Reason ≥ 0x80: the server closes the connection; we treat it as a failed
  attempt (§3.2.2.2).
  - Permanent failures: 0x84, 0x85, 0x86, 0x87, 0x8A Banned, 0x8C. The first
    `Dial` should return these to the caller immediately, not retry forever.
  - Transient failures: 0x88 Server unavailable, 0x89 Server busy, 0x97 Quota
    exceeded, 0x9F Connection rate exceeded. Retry with backoff.
  - Redirection: 0x9C Use another server, 0x9D Server moved, with a Server
    Reference. Optional to follow. **Judgement:** log and treat as transient.
- **Session Present** (§3.2.2.1.1):
  - We sent Clean Start = 1 but got Session Present = 1: Protocol Error. Close
    [MQTT-3.2.2-4].
  - We sent Clean Start = 0 and got Session Present = 0: the server has no
    session. We MUST discard our session state if we continue
    [MQTT-3.2.2-5]: in-flight outbound messages and inbound QoS 2 identifiers.
    See §4 for what happens to callers still waiting on those publishes.
  - We sent Clean Start = 0 and got Session Present = 1: resume (§4).
  - **Fresh process, persistent session:** a newly started process has no local
    state, but the broker has a session. **Judgement:** treat "no local state"
    as an empty session state and accept Session Present = 1. That is what an
    in-memory client must do if it wants broker-side queuing across restarts.
    The broker then resends its unacknowledged PUBLISHes (DUP = 1) and PUBRELs:
    - unknown PUBREL: answer PUBCOMP 0x92 Packet Identifier not found
      (§3.7.2.1);
    - re-sent QoS 1 or QoS 2 PUBLISHes are processed as new messages.
- **Server limits to adopt from CONNACK.** Defaults apply when a property is
  absent; store them per connection, because they can change on reconnect.

  | Property | Absent means | What we do |
  |---|---|---|
  | Receive Maximum | 65,535 | our outbound send quota (§3) |
  | Maximum QoS | 2 | never publish above it [MQTT-3.2.2-11]: return an error to the caller rather than silently downgrade (Judgement) |
  | Retain Available | 1 | if 0, publishing with retain is an error [MQTT-3.2.2-14] |
  | Maximum Packet Size | unlimited | check every outgoing packet before allocating a packet identifier; too big means an error to the caller [MQTT-3.2.2-15] |
  | Topic Alias Maximum | 0 | we may send aliases up to this; simplest is never to send any |
  | Server Keep Alive | our value | **must** replace our Keep Alive [MQTT-3.2.2-21] |
  | Session Expiry Interval | our value | the effective expiry, if the server overrides ours |
  | Assigned Client Identifier | — | only if we sent an empty ID; we never do |
  | Wildcard / Subscription Identifier / Shared Subscription Available | 1 | if 0, refuse such subscriptions locally |

- Don't send any packet other than CONNECT before CONNACK arrives. The spec
  allows pipelining (§3.1.4), but then we wouldn't know the limits above. It is
  simpler, and `Dial` waits anyway.

---

## 3. Outbound publishing (§4.3, §4.9)

- QoS 0: write the packet and return. No packet identifier; DUP = 0
  [MQTT-4.3.1-1].
- QoS 1 and QoS 2:
  1. Wait until connected, bounded by the caller's context (design §5: no
     silent queueing that returns nil).
  2. Wait for **send quota** (the server's Receive Maximum): at most that many
     unacknowledged QoS > 0 PUBLISHes [MQTT-3.3.4-7]. The quota is replenished
     by PUBACK, by PUBCOMP, and by PUBREC ≥ 0x80. It never goes above its initial
     value and resets on every new connection (§4.9).
  3. Allocate a packet identifier (§5) and record the message in the session as
     in-flight, with a send-order sequence number.
  4. Write PUBLISH (DUP = 0).
  5. Complete the caller:
     - QoS 1 on PUBACK;
     - QoS 2 on PUBCOMP, or on PUBREC ≥ 0x80. On PUBREC < 0x80, send PUBREL with
       the same identifier [MQTT-4.3.3-4] and keep waiting for PUBCOMP.
     - A final reason code ≥ 0x80 is returned to the caller as an error
       (including its Reason String).
     - PUBCOMP 0x92 is not an error (it shows up during recovery).
- The client MUST NOT delay non-PUBLISH packets (acks, PINGREQ, SUBSCRIBE)
  because the quota is exhausted [MQTT-3.3.4-8]. Waiting for quota must not hold
  the connection's write lock.
- **Context cancelled after the PUBLISH went out:** return the context error,
  but **leave the message in the session**. It may still be delivered, and its
  packet identifier stays busy until the real ack arrives. **Pitfall:** freeing
  the identifier when the caller gives up lets it be reused while the server
  still has it in a QoS 2 exchange. The server then answers the new PUBLISH with
  PUBREC, never delivers it, and the publisher thinks it succeeded. That is
  silent message loss.
- PUBREL ordering: send PUBRELs in the order the PUBRECs arrived
  [MQTT-4.6.0-4]. Doing it inline, as each PUBREC is read, satisfies this
  naturally.

---

## 4. Reconnect: resend, resubscribe, session state

### 4.1 Resend after reconnect (§4.4, §4.6)

- With Session Present = 1, right after CONNACK and **before any new message**:
  - resend every in-flight QoS 1 PUBLISH, and every QoS 2 PUBLISH still awaiting
    PUBREC, with the **same packet identifier and DUP = 1** [MQTT-4.4.0-1],
    [MQTT-3.3.1-1];
  - for every QoS 2 message that already got PUBREC, resend **PUBREL**, not the
    PUBLISH [MQTT-4.3.3-6];
  - do both in **original send order** [MQTT-4.6.0-1]. Use the session's
    sequence number, not packet-identifier order (identifiers wrap).
- **Judgement:** count resent PUBLISHes against the new connection's send
  quota. The spec doesn't say whether resends count; this is the conservative
  reading of §4.9. If the server's new Receive Maximum is smaller than what is
  outstanding, send the oldest ones first, up to the quota, and the rest as acks
  arrive.
- **Encode afresh**; never replay cached bytes. Any topic alias in them belongs to
  the dead connection [MQTT-3.3.2-7].
- Callers blocked in `Publish` keep waiting and complete when the ack arrives
  on the new connection.
- With Session Present = 0, the server lost the session. Spec: discard the
  session state [MQTT-3.2.2-5]. Callers still waiting on those publishes would
  otherwise hang until their context ends. **Judgement:** re-publish them as
  **new** messages (fresh identifiers, DUP = 0). This keeps the design's
  at-least-once promise; a message the server had in fact received may then
  arrive twice. Alternatively, fail them with a clear error. Either way, never
  resend them with their old identifiers into a new session.
- No retransmission at any other time: no ack timeouts, no retry timers
  [MQTT-4.4.0-1]. **Pitfall:** a 3.1.1-style "resend unacked after 20 s" loop is
  forbidden in v5.
- SUBSCRIBE and UNSUBSCRIBE are **not** session state and are never resent by the
  protocol. If the connection drops before SUBACK or UNSUBACK, release their
  identifiers (no reply can come on another connection) and redo the operation
  through the resubscribe logic.

### 4.2 Resubscribe vs Session Present

- Keep the **desired subscription set** on the client: filter, requested QoS,
  options, Handler. It is the source of truth, independent of the server.
- After each successful (re)connect:
  - Session Present = 0: the server has no subscriptions for us. Resubscribe
    everything. Batch filters into as few SUBSCRIBE packets as the server's
    Maximum Packet Size allows.
  - Session Present = 1: the subscriptions still exist on the server. Resending
    them is not required.
- **Judgement (recommended):** always resubscribe, but with **Retain Handling = 1**
  ("send retained only if the subscription did not exist", [MQTT-3.3.1-10]).
  - With Session Present = 1 this is a no-op that also heals drift; no retained
    replay.
  - With Session Present = 0 the application gets the current retained state
    after the gap, which is what it wants.
  - **Pitfall:** resubscribing with Retain Handling 0 replays every retained
    message to the Handlers on every reconnect, and the application sees
    duplicates.
- The first `Subscribe` call by the application uses whatever Retain Handling it
  asked for (default 0).
- SUBACK handling:
  - one reason code per filter, in order. A count mismatch is a Protocol Error;
  - a code ≥ 0x80 means that filter failed: return the error to the caller and
    drop it from the desired set;
  - a granted QoS lower than requested is fine; log it at debug level.
- `Subscribe` while disconnected: add to the desired set, then wait (bounded by
  the context) for the next connect, where it is sent.

### 4.3 Messages that arrive before their Handler is registered

- With a persistent session, the broker starts sending queued messages
  immediately after CONNACK. That is before `RunMQTT` has called `Subscribe` for
  each topic, because `Dial` returns first.
- **Pitfall:** acking and dropping a QoS ≥ 1 message because no Handler matches
  "yet" loses exactly the messages the persistent session was meant to keep.
- **Judgement:** keep a small bounded holding area for unmatched QoS ≥ 1
  messages, without acking them.
  - Release a message to a Handler as soon as a matching `Subscribe` registers.
  - After a grace period, or when the holding area is full, ack and log the
    message as unhandled. The client MUST eventually ack every PUBLISH it
    receives [MQTT-4.5.0-2].
  - Unmatched QoS 0 messages can be dropped right away.

---

## 5. Packet identifiers (client → server, §2.2.1)

- One space of non-zero 16-bit values, shared by PUBLISH (QoS > 0), SUBSCRIBE and
  UNSUBSCRIBE [MQTT-2.2.1-3]. It is separate from the identifiers the server uses
  for messages it sends us; those are the server's space.
- An identifier is busy until its exchange completes:
  - QoS 1: PUBACK;
  - QoS 2: PUBCOMP, or PUBREC ≥ 0x80;
  - SUBSCRIBE: SUBACK;
  - UNSUBSCRIBE: UNSUBACK;
  - SUBSCRIBE/UNSUBSCRIBE also end on connection loss (see §4.1).
  - **Never** release one on a caller timeout or context cancellation (§3).
- Allocate by scanning forward from the last value issued and wrapping, skipping
  busy values. Recently freed values are then reused last, which helps
  debugging.
- All 65,535 busy: block the caller (bounded by its context) until one frees up.
  Don't fail spuriously, and never reuse a busy value.
- Acks for identifiers we don't have in flight:
  - PUBACK or PUBCOMP: ignore (log at debug level);
  - PUBREC: answer PUBREL 0x92 [§3.6.2.1].
  - This is not a reason to disconnect.

---

## 6. Inbound messages, acks and backpressure

- QoS 0: hand to the dispatcher; no ack.
- QoS 1: hand to the dispatcher. Send PUBACK **after the Handler returns**
  (design §5), whether it returned an error or not.
- QoS 2:
  - First PUBLISH with identifier N: hand to the dispatcher. After the Handler
    returns, record "N awaiting PUBREL" and send PUBREC 0x00.
  - Any further PUBLISH with N before PUBREL (DUP or not): **don't** run the
    Handler again. If its PUBREC was already sent, re-send PUBREC. If the
    Handler is still running, wait; the eventual PUBREC covers both
    [MQTT-4.3.3-10].
  - PUBREL N: forget N and send PUBCOMP 0x00 [MQTT-4.3.3-11]. PUBREL for an
    unknown N: PUBCOMP 0x92.
  - These identifiers are part of the client session [§4.1]. Discard them when
    the CONNACK says Session Present = 0.
- **Ack ordering** [MQTT-4.6.0-2/3]: PUBACKs, and PUBRECs, must go out in the
  order the PUBLISHes arrived. With a per-topic worker pool (design §5), Handlers
  for different topics finish out of order.
  - Keep an in-order release list: record each QoS > 0 PUBLISH at arrival, mark
    it complete when its Handler returns, and send acks only from the head of
    the list while the head is complete.
  - Cost: a slow Handler on one topic delays acks for the others behind it. The
    server's send quota (our Receive Maximum) then fills and it pauses. That is
    still correct backpressure, and it is the price of the spec rule.
  - **Pitfall:** acking straight from each worker as it finishes breaks
    [MQTT-4.6.0-2/3]. Many brokers tolerate it, which is why it goes unnoticed,
    but it is still non-compliant.
- **Backpressure without stalling the connection:**
  - The design says that a full dispatcher queue *blocks* intake instead of
    dropping. If that block happens inside the network read loop, the client
    also stops reading PINGRESP, acks and DISCONNECT. Its own keepalive check
    then fires and it reconnects for no reason. Worse, a server waiting for our
    acks waits forever.
  - Mitigation 1: advertise a **Receive Maximum not larger than the dispatcher's
    capacity**. The server can then never send more QoS ≥ 1 messages than we can
    queue, and the reader never blocks on them.
  - Mitigation 2: QoS 0 is not flow-controlled by the server, so a QoS 0 flood
    can still fill the queue. While the reader is blocked handing a message to
    the dispatcher, count that time as "alive". The keepalive monitor should
    only declare the server dead if nothing was read **and** the reader is not
    busy delivering.
- If the server ever exceeds our Receive Maximum (counting unacked QoS > 0 as
  in broker notes §4): DISCONNECT 0x93 (§3.3.4, text after [MQTT-3.3.4-9]).
- A PUBLISH larger than our advertised Maximum Packet Size: DISCONNECT 0x95
  (§3.1.2.11.4). The codec enforces the limit before allocation.
- An unsolicited PUBLISH with a QoS above anything we subscribed to may, per the
  spec, be answered with 0x9B (§3.3.4). **Judgement:** just process it at the QoS
  it arrived with.
- **Dispatch to Handlers:** match the incoming topic against the local desired
  set. If several filters match, run each matching Handler once and ack after
  all of them have returned. The broker may send one copy or several for
  overlapping subscriptions (§3.3.4), so the application can see duplicates in
  that case. Subscription Identifiers could route copies exactly, but local
  matching works with every broker and is simpler (Judgement).

---

## 7. Inbound topic aliases (§3.3.4)

Only relevant if we advertise Topic Alias Maximum > 0.

- The mapping lives only for one connection. Clear it on every reconnect
  [MQTT-3.3.2-7].
- Alias 0, or above our maximum: DISCONNECT 0x94.
- Alias with a non-empty topic: set the mapping. Alias with an empty topic: look
  it up; if missing, DISCONNECT 0x82. No alias and an empty topic: 0x82.
- Resolve the alias **before** the QoS 2 duplicate check. A suppressed duplicate
  can still be the packet that sets the mapping for later packets.

---

## 8. Keepalive (§3.1.2.10, §3.12)

- The effective interval is the Server Keep Alive if the CONNACK had one;
  otherwise ours [MQTT-3.1.2-21].
- The rule is about **sending**: if nothing has been sent for one interval, send
  PINGREQ [MQTT-3.1.2-20]. Track "last packet sent" across every write path,
  including acks and PUBLISH.
- Liveness is about **receiving**: if a PINGRESP doesn't arrive "within a
  reasonable amount of time", close the connection (§3.1.2.10). **Judgement:**
  allow about half the interval, with a floor of a few seconds.
  - Any received packet proves the connection is alive, not only PINGRESP.
  - **Pitfall:** a client that publishes QoS 0 constantly never pings, because
    it is always sending, and never notices a half-open TCP connection. Also
    track "last packet received". If nothing has arrived for 1.5 intervals,
    send a PINGREQ even though we have been sending.
- Server Keep Alive = 0 switches the obligation off. **Judgement:** keep probing
  with PINGREQ at our configured interval anyway. A client MAY ping at any time
  (§3.1.2.10), and without probing a dead connection goes unnoticed.
- One timer per connection, driven from the connection's own goroutine. Don't
  start a goroutine per ping.
- PINGREQ goes through the **same serialized writer** as everything else. A
  ping written concurrently with a large PUBLISH must not interleave bytes.

---

## 9. DISCONNECT handling (§3.14)

**Sent by the server:**

- Read the reason, Reason String and Server Reference; log them.
- Don't send anything further on that connection. Close the socket, mark the
  connection down, keep the session state, and enter reconnect (§10).
- A Session Expiry Interval property in a server DISCONNECT is not allowed
  [MQTT-3.14.2-2]. Log it and ignore it.
- Reasons that need specific behaviour:
  - **0x8E Session taken over**: another connection is using our Client ID. With
    several replicas sharing a configured ID, this becomes a loop where each
    reconnect kicks the other. Log it loudly as a configuration error
    (Client IDs must be unique per replica, design §5), and make sure the backoff
    *doesn't* reset (§10).
  - 0x8B Server shutting down, 0x89 Server busy, 0x97 Quota exceeded, 0x9F
    Connection rate exceeded, 0xA0 Maximum connect time: transient; reconnect
    with backoff.
  - 0x8D Keep Alive timeout: the server didn't hear from us in time. Check that
    our PINGREQ timer uses the *effective* interval.
  - 0x81, 0x82, 0x93, 0x94, 0x95: we sent something wrong. Log at error level,
    reconnect with backoff, and expect the bug to repeat.
  - 0x9C / 0x9D with Server Reference: optional redirect; see §2.

**Sent by us** (on `Close`):

- Stop accepting new publishes and subscribes. Let running Handlers finish so
  their acks can be sent; anything not acked will be redelivered by a persistent
  session.
- Send DISCONNECT 0x00, which suppresses our will [MQTT-3.14.4-3], then close the
  socket [MQTT-3.14.4-2].
- With a persistent session we may lower the expiry in DISCONNECT (for example,
  0 to end the session on purpose). We may not raise it from 0 (§3.14.2.2.2).
- Callers still waiting on publishes get an error once the client is closed.

---

## 10. Reconnect backoff

Shape (Judgement, our values):

- **Exponential with a cap and jitter.**
  - First retry after about 1 s.
  - Double after each failed attempt, up to a cap of about 60 s.
  - Randomize each delay, for example uniformly between half the computed delay
    and the full delay, so that many replicas restarted together don't stampede
    the broker in lockstep.
- **Reset the backoff only after a connection has stayed up** for a while (for
  example 30–60 s), not as soon as CONNACK arrives.
  - **Pitfall:** resetting on CONNACK makes "connect, immediately get
    DISCONNECT 0x8E or 0x97, reconnect at once" a tight loop that hammers the
    broker. Two clients sharing an ID kick each other off many times per second.
- Every attempt has its own timeout covering TCP dial, TLS handshake and
  CONNACK.
- Context cancellation, or `Close`, interrupts the wait at once.
- Permanent CONNACK failures (§2):
  - on the first `Dial`: return the error to the caller;
  - in background reconnect (for example, credentials revoked): keep retrying at
    the cap, and log each failure at error level.
- While disconnected:
  - QoS 0 publishes block until connected or the context ends. Don't drop them
    silently and return nil (design §5).
  - QoS ≥ 1 publishes wait the same way. Messages already in-flight stay in the
    session and are resent on reconnect (§4.1).

---

## 11. Concurrency checklist

- **One serialized writer per connection.** Every packet goes through it:
  PUBLISH, acks, PUBREL, SUBSCRIBE, UNSUBSCRIBE, PINGREQ and DISCONNECT. Each
  packet is fully encoded, then written once.
- **One reader goroutine per connection.** It is the only place that reads the
  socket and updates "last received". It must not block on anything that waits
  for the writer while the writer waits for it.
- Session state is shared by the reader (acks), the writer (resends) and
  publishers (allocation): in-flight entries, identifier allocation, the QoS 2
  inbound set and the send quota. Guard it with one lock. Never hold that lock
  across a network write or a Handler call.
- Connection identity: callbacks from a dead connection (its reader exiting
  late) must not mark the *new* connection down. Compare a connection generation
  before acting.
- `Close` is idempotent and safe to call concurrently with reconnect.
