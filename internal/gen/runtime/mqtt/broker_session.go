package mqtt

import (
	"sync"
	"time"
)

const (
	topicAliasMax    = 10  // inbound Topic Aliases held per connection, advertised in CONNACK (notes §1.3)
	brokerReceiveMax = 100 // inbound QoS > 0 PUBLISHes awaiting our ack, advertised in CONNACK (§4.9)
	heldPerQueued    = 100 // QoS > 0 messages a session holds per MaxQueued before dropping the newest (notes §9)
)

// timeNow is the clock for Message Expiry; tests replace it.
var timeNow = time.Now

// message is a routed PUBLISH in connection-neutral form (notes §2.4). The
// per-delivery pieces (QoS, RETAIN, packet id, Subscription Identifiers,
// remaining expiry) are applied when it is written. It is never modified
// once routed.
type message struct {
	topic   string
	payload []byte
	qos     byte
	retain  bool
	props   Properties // forwardable properties only (§3.3.2.3)
	expiry  time.Time  // zero: never expires
	from    string     // publisher's Client ID, for No Local
}

func (m *message) expired() bool { return !m.expiry.IsZero() && !timeNow().Before(m.expiry) }

// delivery is one message on its way to one session.
type delivery struct {
	m      *message
	qos    byte
	retain bool
	subIDs []uint32
}

// flight is an outbound QoS > 0 PUBLISH sent and not yet fully acknowledged.
type flight struct {
	seq      uint64   // send order: resend in this order on resume (§4.6), never by packet id
	pub      *Publish // as first sent; resend a copy with DUP = 1 [MQTT-3.3.1-1]
	released bool     // QoS 2: PUBREC received and PUBREL sent; resend PUBREL, not PUBLISH [MQTT-4.3.3-6]
}

// session is the MQTT session of one Client ID (§4.1): its subscriptions,
// outbound QoS > 0 messages (held and in flight) and inbound QoS 2 packet ids.
// Everything that must survive the connection lives here, not in brokerConn,
// whose writer drops what is still queued when it closes.
//
// For now a session lives exactly as long as its connection; Task 6 adds
// Session Expiry, resume (resend inflight in seq order, then pump) and an
// in-process subscriber, which delivers through the same deliver/pump path
// with a Handler in place of conn.
type session struct {
	b    *Broker
	id   string
	conn *brokerConn // attached connection

	// Guarded by b.routeMu.
	filters map[string]struct{} // this session's subscriptions in b.subs
	ended   bool                // removed from routing; takes no new subscriptions

	mu       sync.Mutex
	pending  []delivery         // QoS > 0 waiting for send quota, FIFO
	inflight map[uint16]*flight // outbound, by packet id
	seq      uint64
	lastID   uint16
	quota    int                 // send quota left: Receive Maximum [MQTT-4.9.0-1], capped by MaxQueued
	dropped  int                 // messages discarded for lack of room or size
	inbound  map[uint16]struct{} // inbound QoS 2 ids awaiting PUBREL (§4.3.3)
}

func newSession(b *Broker, c *brokerConn) *session {
	quota := 65535 // absent Receive Maximum (§3.1.2.11.3)
	if rm := c.connect.Properties.ReceiveMaximum; rm != nil {
		quota = int(*rm)
	}
	return &session{
		b: b, id: c.id, conn: c,
		filters:  map[string]struct{}{},
		inflight: map[uint16]*flight{},
		inbound:  map[uint16]struct{}{},
		// Unacknowledged messages sit on the socket queue or in the client;
		// bounding them by MaxQueued too keeps a non-reading client's socket
		// queue at MaxQueued QoS > 0 PUBLISHes. The rest wait in pending.
		quota: min(quota, b.cfg.MaxQueued),
	}
}

// deliver queues d for the client without blocking. QoS 0 goes straight to
// the connection and is dropped when its queue is full; QoS > 0 waits in
// pending until the send quota allows it.
func (s *session) deliver(d delivery) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d.qos == 0 {
		if p := s.packet(d, 0); p != nil && !s.conn.enqueue(p) {
			s.dropped++
		}
		return
	}
	// shortcut: a count cap, not a byte budget (notes §9); a stuck connection
	// is dropped by writeTimeout anyway. Revisit for offline sessions (Task 6).
	if len(s.pending) >= s.b.cfg.MaxQueued*heldPerQueued {
		if s.dropped++; s.dropped == 1 {
			s.b.log.Printf("mqtt: client %q: %d messages held, dropping new ones", s.id, len(s.pending))
		}
		return
	}
	s.pending = append(s.pending, d)
	s.pump()
}

// pump sends pending messages while there is send quota [MQTT-4.9.0-2].
// Packet ids are assigned here, not when routed (notes §11). s.mu is held.
func (s *session) pump() {
	for s.quota > 0 && len(s.pending) > 0 {
		d := s.pending[0]
		s.pending[0] = delivery{}
		s.pending = s.pending[1:]
		p := s.packet(d, s.newID())
		if p == nil {
			continue
		}
		s.seq++
		s.inflight[p.PacketID] = &flight{seq: s.seq, pub: p}
		s.quota--
		s.conn.enqueue(p) // if the connection is closing, it stays in flight for resume
	}
}

// packet builds the PUBLISH for d, or returns nil when d must be discarded:
// expired before sending [MQTT-3.3.2-5], or larger than the client's Maximum
// Packet Size, which counts as delivered [MQTT-3.1.2-24/25].
func (s *session) packet(d delivery, id uint16) *Publish {
	if d.m.expired() {
		return nil
	}
	p := &Publish{QoS: d.qos, Retain: d.retain, Topic: d.m.topic, PacketID: id, Payload: d.m.payload, Properties: d.m.props}
	p.Properties.SubscriptionIdentifier = d.subIDs
	if !d.m.expiry.IsZero() {
		left := uint32((d.m.expiry.Sub(timeNow()) + time.Second - 1) / time.Second) // rounded up: never 0 before expiry
		p.Properties.MessageExpiryInterval = &left                                  // [MQTT-3.3.2-6]
	}
	if limit := s.conn.connect.Properties.MaximumPacketSize; limit != nil {
		var n byteCounter
		if WritePacket(&n, p); n > byteCounter(*limit) {
			s.dropped++
			return nil
		}
	}
	return p
}

type byteCounter int

func (n *byteCounter) Write(b []byte) (int, error) { *n += byteCounter(len(b)); return len(b), nil }

// newID returns the next free outbound packet id, scanning forward from the
// last one (notes §11). Inflight never exceeds 65535, so one is free.
func (s *session) newID() uint16 {
	for {
		s.lastID++
		if _, busy := s.inflight[s.lastID]; s.lastID != 0 && !busy {
			return s.lastID
		}
	}
}

// acked handles the client's PUBACK, PUBREC or PUBCOMP for an outbound
// message. A finished message frees its packet id and send quota (§4.9).
func (s *session) acked(p Packet) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var id uint16
	var qos byte
	switch p := p.(type) {
	case *Puback:
		id, qos = p.PacketID, 1
	case *Pubrec:
		f := s.inflight[p.PacketID]
		switch {
		case f == nil || f.pub.QoS != 2:
			s.conn.enqueue(&Pubrel{PacketID: p.PacketID, ReasonCode: PacketIdentifierNotFound})
			return
		case p.ReasonCode < 0x80:
			f.released = true
			s.conn.enqueue(&Pubrel{PacketID: p.PacketID}) // [MQTT-4.3.3-4]
			return
		}
		id, qos = p.PacketID, 2 // refused: acknowledged, never resent [MQTT-4.4.0-2]
	case *Pubcomp:
		if f := s.inflight[p.PacketID]; f == nil || !f.released {
			return
		}
		id, qos = p.PacketID, 2
	}
	if f := s.inflight[id]; f == nil || f.pub.QoS != qos {
		return // unknown PUBACK or PUBCOMP: ignore (notes §11)
	}
	delete(s.inflight, id)
	s.quota++
	s.pump()
}
