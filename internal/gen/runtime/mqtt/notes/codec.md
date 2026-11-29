# Codec behaviour notes (MQTT 5.0)

Reference-team notes for the codec writer. Everything here is stated in terms of
the OASIS MQTT 5.0 specification; section numbers refer to that document
(conformance statements are written `[MQTT-x.y.z-n]`). Items marked
**Pitfall** are mistakes that real implementations make. Items marked
**Judgement** are places where the spec leaves a choice; the recommendation is
ours, not the spec's.

The codec is shared by broker and client, so it decodes both directions. It
should not decide whether a packet type is *allowed* in a direction (that is
the caller's job), but it must reject anything that is malformed in itself.

---

## 1. Two error classes and how they surface

- **Malformed Packet (0x81)**: the bytes cannot be parsed according to the
  spec (bad lengths, bad UTF-8, wrong reserved bits, unknown property
  identifier, a property that is not valid for this packet type). §1.2, §2.2.2.2,
  §4.13.1.
- **Protocol Error (0x82)**: the bytes parse, but the content breaks a rule
  (duplicate property, property value out of range, packet identifier 0 where a
  non-zero one is required, empty SUBSCRIBE). §1.2, §4.13.1.
- Some rules have a **more specific code** that should be used instead of
  0x81/0x82: 0x93 Receive Maximum exceeded, 0x94 Topic Alias invalid, 0x95 Packet
  too large, 0x9A Retain not supported, 0x9B QoS not supported, 0x9E/0xA1/0xA2
  feature not supported (§4.13.1 list). Topic Name invalid is 0x90 (§2.4 table).
- Server side: after detecting either class the server MUST close the network
  connection [MQTT-4.13.1-1]. For a bad CONNECT it MAY send a CONNACK with the
  code first; for any other packet it SHOULD send DISCONNECT with the code first
  (§4.13.1). A DISCONNECT may only be sent after a successful CONNACK
  [MQTT-3.14.0-1], so errors inside CONNECT always go out as CONNACK (or nothing).
- Client side: SHOULD send DISCONNECT with the code and close (§4.13.1).
- Design idea: the decoder returns a typed error that carries the reason code
  and a short human message; the connection layer turns it into CONNACK or
  DISCONNECT. The decoder itself never writes to the network.
- After a reason code ≥ 0x80 in CONNACK or DISCONNECT the connection MUST be
  closed whether or not the packet could actually be sent [MQTT-4.13.2-1].

---

## 2. Framing: fixed header and Remaining Length

### 2.1 First byte (§2.1.2, §2.1.3)

- High nibble is the packet type 1..15. Type 0 is reserved/forbidden: Malformed.
- Low nibble flags are fixed for every type except PUBLISH [MQTT-2.1.3-1]:
  - PUBREL, SUBSCRIBE, UNSUBSCRIBE: must be binary 0010 [MQTT-3.6.1-1],
    [MQTT-3.8.1-1], [MQTT-3.10.1-1].
  - Every other non-PUBLISH type (CONNECT, CONNACK, PUBACK, PUBREC, PUBCOMP,
    SUBACK, UNSUBACK, PINGREQ, PINGRESP, DISCONNECT, AUTH): must be 0000
    [MQTT-3.14.1-1], [MQTT-3.15.1-1].
  - Wrong flags are Malformed (0x81) (§2.1.3).
  - **Pitfall:** some decoders only validate the flags for PUBLISH and quietly
    accept garbage flags elsewhere. Validate all of them, on both the broker and
    the client side.
- PUBLISH flags: bit 3 DUP, bits 2–1 QoS, bit 0 RETAIN (§3.3.1).
  - QoS bits both set (QoS 3): Malformed, DISCONNECT 0x81 [MQTT-3.3.1-4].
  - DUP set on a QoS 0 PUBLISH breaks [MQTT-3.3.1-2]. Because it is a fixed-header
    flag problem, treat it as Malformed (0x81). **Judgement:** the spec doesn't
    name a code for this case. Some implementations use 0x82.

### 2.2 Variable Byte Integer (§1.5.5)

- Seven data bits per byte, high bit means "more bytes follow", least
  significant group first. The largest value is 268,435,455.
- **At most four bytes.** If the fourth byte still has the continuation bit set,
  that is Malformed. **Pitfall:** a loop that stops only when the accumulated
  *value* gets too large never catches `80 80 80 80 80 …`, because every
  continuation byte adds zero. Count the bytes, not the value.
- The encoder MUST use the minimum number of bytes [MQTT-1.5.5-1].
  **Judgement:** we recommend that the decoder also reject non-minimal encodings
  (for example `80 00` for zero) as Malformed. The spec only binds the sender,
  but a strict decoder makes the fuzz target's round-trip property ("decode then
  encode gives the same bytes") hold.
- The same rules apply everywhere a VBI appears: Remaining Length, Property
  Length, the Subscription Identifier value, and the property identifier itself
  (§2.2.2.2: the identifier is a VBI, even though every v5 identifier fits in one
  byte).

### 2.3 Size limits checked *before* allocation

- "Packet size" means the **whole** packet: 1 type byte, plus the bytes of the
  Remaining Length VBI, plus Remaining Length (§2.1.4). Maximum Packet Size
  (§3.1.2.11.4, §3.2.2.3.6) is compared with this total. **Pitfall:** comparing
  only Remaining Length + 1 ignores the 1–4 length bytes and lets a packet
  through that is up to 4 bytes too large.
- Order of operations when reading: read the first byte, then the VBI one byte at
  a time (at most 4), compute the total size, and compare it with the configured
  maximum. **Only then** allocate exactly Remaining Length bytes and read them
  with a full read. Never allocate from an unchecked length. Without a limit,
  one 5-byte header can make the reader allocate 256 MiB.
- Over the limit:
  - broker, while reading CONNECT: optionally CONNACK 0x95, then close;
  - broker, after CONNECT: DISCONNECT 0x95, then close (§3.2.2.3.6 text after
    [MQTT-3.2.2-15]);
  - client: DISCONNECT 0x95 (§3.1.2.11.4 text after [MQTT-3.1.2-24]).
- Once the remaining bytes are buffered, every inner length prefix (strings,
  binary, property length) is a bounds check against that buffer. None of them
  needs its own allocation decision, and none may read past the end. If any
  field would go past the end of the packet, the packet is Malformed.
- **Trailing bytes:** for packets with a fixed shape (CONNACK, the four
  publish-acks, PINGREQ, PINGRESP, DISCONNECT, AUTH, and CONNECT after its last
  flagged field), bytes left over after the last field are Malformed.
  PINGREQ and PINGRESP must have Remaining Length 0.
- **Resource caps that the spec doesn't impose but a hostile peer exploits**
  (Judgement, our recommendation):
  - Number of User Properties per packet: a 1 MiB packet can hold about 200,000
    empty pairs. Cap the count (low thousands at most), or the property slice
    becomes an amplification vector.
  - Number of Topic Filters in one SUBSCRIBE or UNSUBSCRIBE: the minimum entry is
    3–4 bytes, so a 1 MiB packet can hold more than 250,000 filters. Either cap
    the count in the decoder (treat it as a resource error at the session layer,
    SUBACK 0x97 Quota exceeded per filter) or make sure the session layer caps
    subscriptions per session.
  - Topic depth: a topic made only of `/` characters has as many levels as it has
    bytes. Matching code must be iterative, or the level count must be capped, so
    that it cannot recurse a million times.
- **Buffer ownership:** if the reader reuses its read buffer between packets,
  every string or payload that outlives the read call must be copied. The broker
  queues payloads for other sessions, so a decoded message that still points
  into a recycled buffer gets corrupted silently. The simplest safe rule is one
  fresh buffer per packet, owned by the decoded packet.

---

## 3. Primitive data types (§1.5)

- **Two Byte / Four Byte Integer**: big-endian (§1.5.2, §1.5.3).
- **UTF-8 Encoded String** (§1.5.4): a two-byte length, then that many bytes.
  - Ill-formed UTF-8, including encoded surrogates U+D800..U+DFFF, is Malformed
    [MQTT-1.5.4-1].
  - U+0000 anywhere in the string is Malformed [MQTT-1.5.4-2].
  - The byte sequence EF BB BF is U+FEFF and MUST NOT be stripped
    [MQTT-1.5.4-3].
  - "Disallowed" code points (controls, non-characters) MAY be treated as
    Malformed. Recommend: accept them (§1.5.4, §5.4.9).
  - This applies to every string: topic names and filters, client ID, user
    name, will topic, every string property, and both halves of a User Property
    pair [MQTT-1.5.7-1].
- **Binary Data** (§1.5.6): a two-byte length, then the bytes. No content rules.
- **Encoder side:** a string or binary value longer than 65,535 bytes cannot be
  represented. The encoder must return an error. **Pitfall:** converting the
  length to 16 bits without checking silently truncates the prefix and produces
  a frame the peer will mis-parse. The same applies to a total Remaining Length
  above 268,435,455.
- Password (§3.1.3.6) and Will Payload (§3.1.3.4) are **Binary Data**, not
  strings. A zero-length value is legal when its flag is set. **Pitfall:**
  rejecting a zero-length password or will payload as "flag set but no value" is
  stricter than the spec. "Present" means the field is there, even with length 0
  ([MQTT-3.1.2-9], [MQTT-3.1.2-19]).
- In MQTT 5 a password may be sent without a user name (the Password Flag
  doesn't depend on the User Name Flag, §3.1.2.9). That was forbidden in 3.1.1.
  Don't carry the old rule over.

---

## 4. Properties (§2.2.2)

### 4.1 Structure

- Property Length (VBI), then a sequence of (identifier VBI, value). If there are
  no properties, the length MUST be present and set to 0 [MQTT-2.2.2-1], except
  in the short forms listed in §6 below.
- Parse the property block as an **exact sub-range** of length Property Length:
  - if the declared length goes past the end of the packet: Malformed;
  - if a value straddles the end of the declared block: Malformed;
  - after the last property, the cursor must sit exactly on the block end.
  - **Pitfall:** parsing properties against the whole remaining buffer, and
    stopping when the cursor passes the declared length, lets a property value
    read into the payload bytes.
- Order of properties carries no meaning, except that **User Properties keep
  their order**. The server MUST forward them in the same order
  [MQTT-3.3.2-18], [MQTT-3.1.3-10]. Store them as an ordered list, never a map.

### 4.2 Which property is valid in which packet (Table 2-4)

| Id | Property | Type | Valid in |
|---|---|---|---|
| 0x01 | Payload Format Indicator | Byte | PUBLISH, Will |
| 0x02 | Message Expiry Interval | 4-byte | PUBLISH, Will |
| 0x03 | Content Type | String | PUBLISH, Will |
| 0x08 | Response Topic | String | PUBLISH, Will |
| 0x09 | Correlation Data | Binary | PUBLISH, Will |
| 0x0B | Subscription Identifier | VBI | PUBLISH, SUBSCRIBE |
| 0x11 | Session Expiry Interval | 4-byte | CONNECT, CONNACK, DISCONNECT |
| 0x12 | Assigned Client Identifier | String | CONNACK |
| 0x13 | Server Keep Alive | 2-byte | CONNACK |
| 0x15 | Authentication Method | String | CONNECT, CONNACK, AUTH |
| 0x16 | Authentication Data | Binary | CONNECT, CONNACK, AUTH |
| 0x17 | Request Problem Information | Byte | CONNECT |
| 0x18 | Will Delay Interval | 4-byte | Will |
| 0x19 | Request Response Information | Byte | CONNECT |
| 0x1A | Response Information | String | CONNACK |
| 0x1C | Server Reference | String | CONNACK, DISCONNECT |
| 0x1F | Reason String | String | CONNACK, PUBACK, PUBREC, PUBREL, PUBCOMP, SUBACK, UNSUBACK, DISCONNECT, AUTH |
| 0x21 | Receive Maximum | 2-byte | CONNECT, CONNACK |
| 0x22 | Topic Alias Maximum | 2-byte | CONNECT, CONNACK |
| 0x23 | Topic Alias | 2-byte | PUBLISH |
| 0x24 | Maximum QoS | Byte | CONNACK |
| 0x25 | Retain Available | Byte | CONNACK |
| 0x26 | User Property | String pair | every packet that has properties, and Will |
| 0x27 | Maximum Packet Size | 4-byte | CONNECT, CONNACK |
| 0x28 | Wildcard Subscription Available | Byte | CONNACK |
| 0x29 | Subscription Identifier Available | Byte | CONNACK |
| 0x2A | Shared Subscription Available | Byte | CONNACK |

- "Will" means the Will Properties block inside the CONNECT payload. It has its
  own allowed set, separate from the CONNECT variable-header set. Will Delay
  Interval is valid **only** there; Session Expiry Interval is **not** valid
  there.
- The packets that carry no properties at all are PINGREQ and PINGRESP.
- An identifier that is unknown, or that is not valid for this packet type, is
  **Malformed (0x81)** (§2.2.2.2). **Pitfall:** some implementations answer
  0x82 here. The spec says Malformed.

### 4.3 Multiplicity and value rules

- Every property may appear **at most once**, except:
  - User Property: any number of times, and the same name may repeat;
  - Subscription Identifier: any number of times in a **server-to-client**
    PUBLISH (one per matching subscription, §3.3.4), but at most once in
    SUBSCRIBE (§3.8.2.1.2).
- A duplicate of a once-only property is a **Protocol Error (0x82)**. Each
  property's own subsection says so ("It is a Protocol Error to include … more
  than once"). **Pitfall:** a decoder that simply overwrites on a repeat (last
  one wins) accepts packets the spec requires us to reject.
- Value ranges (each is Protocol Error 0x82 unless noted):
  - Receive Maximum = 0 (§3.1.2.11.3, §3.2.2.3.3).
  - Maximum Packet Size = 0 (§3.1.2.11.4, §3.2.2.3.6).
  - Request Problem Information and Request Response Information: only 0 or 1
    (§3.1.2.11.6–7).
  - Maximum QoS: only 0 or 1. It is never sent as 2; absent means 2
    (§3.2.2.3.4).
  - Retain / Wildcard Subscription / Subscription Identifier / Shared
    Subscription Available: only 0 or 1 (§3.2.2.3.5, .11–.13).
  - Subscription Identifier = 0 (§3.3.2.3.8, §3.8.2.1.2). The upper bound
    268,435,455 is guaranteed by the 4-byte VBI rule.
  - Topic Alias = 0, or above the receiver's maximum: **0x94** Topic Alias
    invalid, not 0x82 (§3.3.4 numbered list, [MQTT-3.3.2-8]).
  - Authentication Data present without Authentication Method (§3.1.2.11.10).
  - Payload Format Indicator: only values 0 and 1 are defined (§3.3.2.3.2).
    **Judgement:** treat other values as Protocol Error.
  - Response Topic must not contain wildcards [MQTT-3.3.2-14]. Treat a wildcard
    as Protocol Error.
- Some rules depend on direction or context, so the caller must apply them (the
  codec can expose the raw values):
  - a client-to-server PUBLISH carrying any Subscription Identifier is a Protocol
    Error [MQTT-3.3.4-6];
  - a server-sent DISCONNECT carrying Session Expiry Interval is forbidden
    [MQTT-3.14.2-2];
  - a client DISCONNECT that sets a non-zero Session Expiry Interval when CONNECT
    had 0 is a Protocol Error (§3.14.2.2.2).
- **Optional integers need "absent" distinct from "zero"**: absent Receive
  Maximum means 65,535; absent Maximum QoS means 2; absent Retain Available means
  1; absent Topic Alias Maximum means 0; absent Session Expiry means 0; absent
  Request Problem Information means 1. A plain integer field with zero as
  "unset" loses those distinctions. Hence the pointer-typed optional fields in
  the shared interface.

---

## 5. Per-packet decoding rules

### 5.1 CONNECT (§3.1)

1. Protocol Name (string) and Protocol Version (byte) come first. **Version
   detection must happen before any v5-specific parsing**, because 3.1.1 and
   3.1 CONNECTs have no properties and the rest of the layout differs.
   - Name `MQTT` + level 5: continue.
   - Name `MQTT` + level 4 (3.1.1), or name `MQIsdp` + level 3 (3.1): stop
     parsing and report "unsupported version". Per the product decision the
     broker answers with the 3.1.1-format CONNACK bytes `20 02 00 01` (return
     code 0x01 "unacceptable protocol version", MQTT 3.1.1 §3.2.2.3) and closes.
   - Name `MQTT` with any other level: the spec allows a v5 CONNACK 0x84
     Unsupported Protocol Version, then close [MQTT-3.1.2-2]. Closing without a
     reply is also acceptable.
   - Any other protocol name: not MQTT. Close without a reply (a CONNACK 0x84 is
     allowed but reveals the server) [MQTT-3.1.2-1].
   - Note that the 3.1 name is 6 bytes long while `MQTT` is 4. Parse the length
     prefix; don't assume a fixed offset.
2. Connect Flags (§3.1.2.3):
   - bit 0 reserved, must be 0, otherwise Malformed [MQTT-3.1.2-3];
   - bit 1 Clean Start;
   - bit 2 Will Flag;
   - bits 3–4 Will QoS: value 3 is Malformed [MQTT-3.1.2-12]; if Will Flag is 0,
     Will QoS must be 0 [MQTT-3.1.2-11] and Will Retain must be 0
     [MQTT-3.1.2-13], otherwise treat as Malformed;
   - bit 5 Will Retain;
   - bit 6 Password Flag;
   - bit 7 User Name Flag.
3. Keep Alive (2 bytes), then the CONNECT properties block.
4. Payload, strictly in this order [MQTT-3.1.3-1]:
   - Client Identifier: always present, may be zero-length [MQTT-3.1.3-3];
   - if Will Flag: Will Properties (own block, own allowed set), Will Topic
     (string), Will Payload (binary);
   - if User Name Flag: User Name (string);
   - if Password Flag: Password (binary).
   - A field whose flag is set but which is missing (end of packet): Malformed
     [MQTT-3.1.2-17], [MQTT-3.1.2-19].
   - Bytes left over after the last flagged field: Malformed (that is the
     "present without its flag" case, [MQTT-3.1.2-16], [MQTT-3.1.2-18]).
5. Things that are *not* decoder errors (the broker decides, with CONNACK codes):
   - Client ID policy: 0x85 Client Identifier not valid (§3.1.3.1);
   - credentials: 0x86;
   - Will Topic validity (wildcards, empty): 0x90 Topic Name invalid;
   - an Authentication Method we don't support: 0x8C Bad authentication method.

### 5.2 CONNACK (§3.2), decoded by the client

- Acknowledge Flags: bits 7–1 reserved, must be 0 [MQTT-3.2.2-1], otherwise
  Malformed. Bit 0 is Session Present.
- A Reason Code ≥ 0x80 together with Session Present = 1 breaks
  [MQTT-3.2.2-6]. Treat it as Protocol Error.
- Reason code must be from the CONNACK column of the §2.4 table.
- Encoding side (broker): Session Present and the reason code are mandatory;
  then the properties block.

### 5.3 PUBLISH (§3.3)

- Topic Name (string), then a Packet Identifier **only if QoS > 0**, then the
  properties, then the payload (all remaining bytes, may be empty).
- QoS > 0 with Packet Identifier 0: Protocol Error (identifiers are non-zero,
  [MQTT-2.2.1-3], [MQTT-2.2.1-4]).
- A Topic Name containing `+` or `#` breaks [MQTT-3.3.2-2]. **Judgement:**
  report it as 0x90 Topic Name invalid, the most specific code the spec offers
  for DISCONNECT.
- Zero-length Topic Name is legal **only** together with a Topic Alias property.
  Without one it is Protocol Error (§3.3.2.1). Alias resolution is per
  connection, so the codec just reports both values and the connection layer
  resolves them.

### 5.4 PUBACK, PUBREC, PUBREL, PUBCOMP (§3.4–§3.7): short forms

- Remaining Length 2: Packet Identifier only. Reason = 0x00, no properties.
- Remaining Length 3: Packet Identifier + Reason Code, no Property Length
  ("if the Remaining Length is less than 4 there is no Property Length and the
  value of 0 is used", §3.4.2.2.1 and the equivalent in each of the four).
- Remaining Length ≥ 4: Packet Identifier, Reason Code, Property Length,
  properties.
- Encoder: use the 2-byte form when the reason is 0x00 and there are no
  properties. That is the most compatible form.
- Allowed reason codes per type (§2.4, §3.4.2.1, §3.5.2.1, §3.6.2.1, §3.7.2.1):
  - PUBACK / PUBREC: 0x00, 0x10, 0x80, 0x83, 0x87, 0x90, 0x91, 0x97, 0x99;
  - PUBREL / PUBCOMP: 0x00, 0x92.
  - Anything else: Protocol Error.
- Packet Identifier 0: Protocol Error.

### 5.5 SUBSCRIBE (§3.8)

- Packet Identifier (non-zero), properties (Subscription Identifier at most
  once, User Properties), then one or more pairs of Topic Filter (string) and
  Subscription Options (byte).
- Empty payload (no pairs): Protocol Error [MQTT-3.8.3-2].
- **A filter string without its options byte (packet ends right after the
  filter): Malformed.** **Pitfall:** reading the options byte without a bounds
  check is a crash on a truncated packet. This is exactly the case the fuzz
  target must hit.
- Options byte (§3.8.3.1):
  - bits 0–1 Maximum QoS: value 3 is Protocol Error;
  - bit 2 No Local;
  - bit 3 Retain As Published;
  - bits 4–5 Retain Handling: value 3 is Protocol Error;
  - bits 6–7 reserved, must be 0, otherwise **Malformed** [MQTT-3.8.3-5].
- A syntactically invalid filter (bad wildcard placement, bad `$share` form) is
  **not** a decoding error. The broker answers it per filter with SUBACK 0x8F
  Topic Filter invalid. Only bad UTF-8 / U+0000 in the filter makes the whole
  packet Malformed.
- No Local = 1 on a `$share/…` filter is a Protocol Error for the whole packet
  [MQTT-3.8.3-4]: DISCONNECT 0x82, **not** a SUBACK code. **Pitfall:** putting
  0x82 into the SUBACK list is wrong, because 0x82 is not a legal SUBACK code
  (§3.9.3).

### 5.6 SUBACK (§3.9) and UNSUBACK (§3.11), decoded by the client

- Packet Identifier, properties, then one reason code per filter. The count must
  match the request [MQTT-3.8.4-6], [MQTT-3.11.3-1]. The codec can't check the
  count; the client session layer must.
- SUBACK codes: 0x00–0x02, 0x80, 0x83, 0x87, 0x8F, 0x91, 0x97, 0x9E, 0xA1, 0xA2.
- UNSUBACK codes: 0x00, 0x11, 0x80, 0x83, 0x87, 0x8F, 0x91.

### 5.7 UNSUBSCRIBE (§3.10)

- Packet Identifier (non-zero), properties (User Property only), one or more
  filters. Empty payload: Protocol Error [MQTT-3.10.3-2].

### 5.8 PINGREQ / PINGRESP (§3.12, §3.13)

- Remaining Length must be 0. No properties.

### 5.9 DISCONNECT (§3.14)

- Remaining Length 0: reason 0x00, no properties.
- Remaining Length 1: reason only.
- Remaining Length ≥ 2: reason + Property Length + properties ("if the Remaining
  Length is less than 2, a value of 0 is used", §3.14.2.2.1).
- Reason must be one of the DISCONNECT codes (§2.4 table; Table 3-10 in
  §3.14.2.1). Table 3-10 also has a "Sent by" column: 0x04 is client-only, and
  many codes (0x87, 0x89, 0x8B, 0x8D, 0x8E, 0x8F, 0x9A–0xA2, …) are server-only.
  The direction check belongs in the caller.

### 5.10 AUTH (§3.15)

- Remaining Length 0 means reason 0x00 with no properties. Otherwise: reason +
  properties.
- Reason must be one of 0x00, 0x18, 0x19 [MQTT-3.15.2-1]. Authentication Method
  is required when properties are present (§3.15.2.2.2).
- This product does not implement enhanced authentication (design §2). The codec
  still has to decode AUTH so the broker can reject it cleanly.

---

## 6. Encoder rules worth stating explicitly

- Compute the full encoded size first, then emit the packet as **one contiguous
  write**. Two goroutines that each write half a packet to the same socket
  produce corrupted framing. All writers to one connection must be serialized
  (one writer, or one lock around encode-and-write).
- Never emit a property in a packet type where it is not valid. If the
  in-memory structure has a field set that the target packet cannot carry, either
  drop it deliberately or return an error. Don't emit it silently: the peer will
  treat it as Malformed.
- Optional properties are emitted only when set ("absent" ≠ "zero"). Receive
  Maximum 0, Maximum Packet Size 0 and Topic Alias 0 must never be emitted.
- When the peer advertised a Maximum Packet Size: Reason String and User
  Properties on acks, SUBACK, UNSUBACK, DISCONNECT and CONNACK MUST be left out if
  including them would exceed that size ([MQTT-3.2.2-19/20], [MQTT-3.4.2-2/3],
  [MQTT-3.9.2-1/2] and the equivalents). This needs the size *with* and *without*
  those properties, so the encoder should be able to report the size before
  writing.
- `WriteConnackUnsupportedV311` is just the fixed bytes `20 02 00 01` (type 2,
  remaining length 2, flags 0, return code 1).

---

## 7. Fuzzing targets (design §8)

- The decoder must not panic, read out of bounds, or allocate more than the max
  packet size, for any input. Seed the corpus with valid examples of every
  packet type, plus:
  - truncated variants (cut at every byte position);
  - VBIs with 5+ continuation bytes;
  - a Property Length larger than the packet;
  - a property straddling the end of the property block;
  - duplicate properties;
  - unknown property id 0x00 and 0x7F;
  - a SUBSCRIBE ending right after a filter;
  - invalid UTF-8 (`C3 28`, `ED A0 80` surrogate, `00`);
  - a 3.1.1 CONNECT and a 3.1 (`MQIsdp`) CONNECT.
- A useful property for well-formed inputs: decode → encode → decode gives an
  equal structure. With strict minimal-VBI checking, decode → encode gives
  identical bytes too.
