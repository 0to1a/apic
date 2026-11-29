package mqtt

import (
	"cmp"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	topicAliasMax    = 10  // inbound Topic Aliases held per connection, advertised in CONNACK (notes §1.3)
	brokerReceiveMax = 100 // inbound QoS > 0 PUBLISHes awaiting our ack, advertised in CONNACK (§4.9)
	// Unacknowledged QoS > 0 messages (held and in flight) one session may
	// accumulate, by count per MaxQueued and by bytes per Maximum Packet Size
	// (default 16 MiB). A connected client over either limit is disconnected
	// with 0x97 (notes §9): one that reads but never acks would otherwise
	// grow its session without bound.
	heldPerQueued    = 100
	heldPerMaxPacket = 16
)

// timeNow is the clock for Message Expiry; tests replace it.
var timeNow = time.Now

// intervalUnit is one second of Session Expiry and Will Delay; tests shorten it.
var intervalUnit = time.Second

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
	replay bool // a retained message sent on subscribe
}

// flight is an outbound QoS > 0 PUBLISH sent and not yet fully acknowledged.
type flight struct {
	seq      uint64   // send order: resend in this order on resume (§4.6), never by packet id
	pub      *Publish // as first sent; resend a copy with DUP = 1 [MQTT-3.3.1-1]
	released bool     // QoS 2: PUBREC received and PUBREL sent; resend PUBREL, not PUBLISH [MQTT-4.3.3-6]
	size     int      // counted in session.held
}

// size is what a held message counts against the session's byte budget:
// everything it carries, forwarded properties included (they can make up
// almost all of a packet).
func (d delivery) size() int {
	m := d.m
	n := len(m.topic) + len(m.payload) + len(m.props.ContentType) + len(m.props.ResponseTopic) + len(m.props.CorrelationData)
	for _, u := range m.props.UserProperty {
		n += len(u.Key) + len(u.Value)
	}
	return n
}

// session is the MQTT session of one Client ID (§4.1): its subscriptions,
// outbound QoS > 0 messages (held and in flight) and inbound QoS 2 packet ids.
// Everything that must survive the connection lives here, not in brokerConn,
// whose writer drops what is still queued when it closes. A session outlives
// its connection while Session Expiry allows (attach, detach); its state is
// plain data, for DataDir snapshots.
type session struct {
	b     *Broker
	id    string
	stamp uint64 // tells this session from an earlier one with the same Client ID in DataDir
	// Attached connection, nil while offline. Written with b.routeMu and
	// s.mu held, so either lock is enough to read it.
	conn *brokerConn

	// Guarded by b.mu.
	expiry  uint32        // Session Expiry Interval, seconds (§3.1.2.11.2)
	will    *Publish      // Will Message not yet published or discarded (§3.1.2.5)
	offline time.Time     // when the last connection ended; the timers count from here
	gen     uint64        // bumped on attach and detach; older timers do nothing
	timers  []*time.Timer // will delay and expiry while offline

	// Guarded by b.routeMu.
	filters map[string]subscription // this session's subscriptions in b.subs
	ended   bool                    // removed from routing; takes no new subscriptions

	mu       sync.Mutex
	who      ident      // ACL identity of the last connection
	inbox    []delivery // routed, read permission not yet checked; see drain
	inboxLen int        // bytes in inbox, by delivery.size
	draining bool       // a goroutine is in drain
	// QoS 0 waiting for room in the connection's queue, FIFO: retained replay,
	// and any QoS 0 routed while some is waiting (so it can't overtake it).
	backlog     []delivery
	backlogLen  int                // bytes in backlog
	backlogDrop bool               // a backlog drop was logged since the backlog last emptied
	pending     []delivery         // QoS > 0 waiting for send quota, FIFO
	held        int                // bytes of QoS > 0 messages pending or in flight
	inflight    map[uint16]*flight // outbound, by packet id
	seq         uint64
	lastID      uint16
	resend      []uint16              // in-flight ids to resend with DUP on resume, in seq order, as quota allows
	quota       int                   // send quota left: Receive Maximum [MQTT-4.9.0-1], capped by MaxQueued
	maxQuota    int                   // the connection's initial send quota; quota never exceeds it
	dropped     int                   // messages discarded for lack of room or size
	overflow    bool                  // offline drops already logged since the last attach
	inbound     map[uint16]*ackTicket // inbound QoS 2 ids awaiting PUBREL (§4.3.3), with their PUBREC's ticket (nil once restored)
}

func newSession(b *Broker, c *brokerConn) *session {
	s := &session{
		b: b, id: c.id, conn: c, who: c.ident(),
		filters:  map[string]subscription{},
		inflight: map[uint16]*flight{},
		inbound:  map[uint16]*ackTicket{},
		stamp:    rand.Uint64(),
	}
	s.maxQuota = sendQuota(c)
	s.quota = s.maxQuota
	return s
}

// sendQuota is c's initial send quota: its Receive Maximum, capped by
// MaxQueued. Unacknowledged messages sit on the socket queue or in the
// client; the cap keeps a non-reading client's socket queue at MaxQueued
// QoS > 0 PUBLISHes. The rest wait in pending.
func sendQuota(c *brokerConn) int {
	quota := 65535 // absent Receive Maximum (§3.1.2.11.3)
	if rm := c.connect.Properties.ReceiveMaximum; rm != nil {
		quota = int(*rm)
	}
	return min(quota, c.b.cfg.MaxQueued)
}

// allowed reports whether the session may read topic (see Broker.allowed).
func (s *session) allowed(topic string) bool {
	s.mu.Lock()
	who := s.who
	s.mu.Unlock()
	return s.b.allowed(who, topic, false)
}

// push appends ds to the inbox. Routing calls it under b.routeMu, which fixes
// the delivery order, and calls drain once the lock is released.
func (s *session) push(ds ...delivery) {
	s.mu.Lock()
	s.inbox = append(s.inbox, ds...)
	for _, d := range ds {
		s.inboxLen += d.size()
	}
	s.mu.Unlock()
}

// room returns how many more messages, and bytes, s can take before its held
// limits (see heldPerQueued), counting what waits in the inbox and the
// backlog besides the QoS > 0 messages.
func (s *session) room() (n, bytes int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.cfg.MaxQueued*heldPerQueued - len(s.inbox) - len(s.backlog) - len(s.pending),
		heldPerMaxPacket*int(s.b.cfg.MaxPacketSize) - s.held - s.backlogLen - s.inboxLen
}

// drain checks read permission for each inbox entry, in order and with no
// lock held (the ACL is user code), and delivers the permitted ones. Read
// permission is re-checked per delivered topic because the subscribe-time
// check lets rule "a/+" admit filter "a/#" (notes §8.1). One goroutine drains
// at a time; others only push, and the drainer picks up what they pushed.
func (s *session) drain() {
	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		return
	}
	s.draining = true
	var notes []string
	for len(s.inbox) > 0 {
		d := s.inbox[0]
		s.inbox[0] = delivery{}
		s.inbox = s.inbox[1:]
		s.inboxLen -= d.size()
		who := s.who
		s.mu.Unlock()
		ok := s.b.allowed(who, d.m.topic, false)
		s.mu.Lock()
		if ok {
			if _, note := s.deliverLocked(d); note != "" && !slices.Contains(notes, note) {
				notes = append(notes, note)
			}
		}
	}
	s.draining = false
	s.mu.Unlock()
	for _, note := range notes {
		s.logNote(note)
	}
}

// deliver queues d for the client without blocking and reports whether it
// was accepted (see deliverLocked). An offline session refuses: it is for a
// shared subscription's pick, which skips offline members.
func (s *session) deliver(d delivery) bool {
	s.mu.Lock()
	ok, note := s.conn != nil, ""
	if ok {
		ok, note = s.deliverLocked(d)
	}
	s.mu.Unlock()
	s.logNote(note)
	return ok
}

// deliverLocked queues d with s.mu held and returns what to log once s.mu is
// released. QoS 0 goes straight to the connection and is refused when its
// queue is full or the session is offline; retained replay instead waits in
// the backlog, paced as the client reads, and so does any QoS 0 behind it,
// within the same limits as the held messages. QoS > 0 waits in pending until
// the send quota allows it. Over the held limits, a connected client is
// disconnected with 0x97 and d refused; an offline session, with nobody to disconnect,
// drops its oldest pending messages to make room (notes §9). Retained replay
// over the limits is dropped instead, never a reason to disconnect.
func (s *session) deliverLocked(d delivery) (ok bool, note string) {
	maxN, maxBytes := s.b.cfg.MaxQueued*heldPerQueued, heldPerMaxPacket*int(s.b.cfg.MaxPacketSize)
	over := func() bool { // unacknowledged QoS > 0 only: the backlog is not the client's to ack
		return len(s.pending) >= maxN || s.held+d.size() > maxBytes
	}
	if d.qos == 0 {
		if s.conn == nil {
			return false, ""
		}
		if !d.replay && len(s.backlog) == 0 {
			if p := s.packet(d, 0); p != nil && !s.conn.enqueue(p) {
				s.dropped++
				return false, ""
			}
			return true, ""
		}
		if len(s.backlog) >= maxN || s.backlogLen+d.size() > maxBytes {
			s.dropped++
			if !s.backlogDrop {
				s.backlogDrop = true
				note = "QoS 0 backlog over the queue limits, dropping retained and QoS 0 messages"
			}
			return false, note
		}
		s.backlog = append(s.backlog, d)
		s.backlogLen += d.size()
		s.feed()
		return true, ""
	}
	s.b.touch()
	if d.replay && over() {
		s.dropped++
		return false, "retained messages over the session's queue limits, not all sent"
	}
	if s.conn == nil && over() {
		for len(s.pending) > 0 && over() {
			s.held -= s.pending[0].size()
			s.pending[0] = delivery{}
			s.pending = s.pending[1:]
			s.dropped++
		}
		if !s.overflow {
			s.overflow = true
			note = "offline queue full, dropping the oldest messages"
		}
	}
	if over() { // online, or in-flight messages alone fill the budget
		s.dropped++
		if s.conn != nil && s.conn.enqueue(&Disconnect{ReasonCode: QuotaExceeded}) { // true only for the first
			note = "too many unacknowledged messages, disconnecting with 0x97"
		}
		return false, note
	}
	s.held += d.size()
	s.pending = append(s.pending, d)
	s.pump()
	return true, note
}

// feed hands the backlog to the connection while its queue has room; once it
// is full, the writer calls refill when the client has read half of it.
// s.mu is held.
func (s *session) feed() {
	for len(s.backlog) > 0 && s.conn != nil {
		d := s.backlog[0]
		if p := s.packet(d, 0); p != nil && !s.conn.offer(p) {
			return
		}
		s.backlog[0] = delivery{}
		s.backlog = s.backlog[1:]
		s.backlogLen -= d.size()
	}
	if len(s.backlog) == 0 {
		s.backlogDrop = false
	}
}

// refill feeds the backlog to c, called by c's writer with no lock held.
func (s *session) refill(c *brokerConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn == c {
		s.feed()
	}
}

// logNote logs note unless empty; called without s.mu (Logger is user code).
func (s *session) logNote(note string) {
	if note != "" {
		s.b.log.Printf("mqtt: client %q: %s", s.id, note)
	}
}

// pump sends what waits while there is send quota [MQTT-4.9.0-2]: first the
// in-flight messages to resend after resume, then pending ones. Packet ids
// are assigned here, not when routed (notes §11). s.mu is held.
func (s *session) pump() {
	if s.conn == nil {
		return
	}
	for s.quota > 0 && len(s.resend) > 0 {
		id := s.resend[0]
		s.resend = s.resend[1:]
		if f := s.inflight[id]; f != nil && !f.released { // else acknowledged meanwhile
			s.resendFlight(id, f)
		}
	}
	for s.quota > 0 && len(s.resend) == 0 && len(s.pending) > 0 {
		d := s.pending[0]
		s.pending[0] = delivery{}
		s.pending = s.pending[1:]
		p := s.packet(d, s.newID())
		if p == nil {
			s.held -= d.size()
			continue
		}
		s.seq++
		s.inflight[p.PacketID] = &flight{seq: s.seq, pub: p, size: d.size()}
		s.quota--
		s.conn.enqueue(p) // if the connection is closing, it stays in flight for resume
	}
}

// resendFlight resends in-flight message id with DUP [MQTT-3.3.1-1], taking
// send quota. One now larger than the client's Maximum Packet Size counts as
// delivered and is dropped [MQTT-3.1.2-24/25]. s.mu is held and s.conn is set.
func (s *session) resendFlight(id uint16, f *flight) {
	if !s.fits(f.pub) {
		s.held -= f.size
		delete(s.inflight, id)
		return
	}
	p := *f.pub // a copy: a dead connection's writer may still hold the old one
	p.Dup = true
	f.pub = &p
	s.quota--
	s.conn.enqueue(&p)
}

// fits reports whether p is within the client's Maximum Packet Size,
// counting it as dropped if not. s.conn is set.
func (s *session) fits(p *Publish) bool {
	if limit := s.conn.connect.Properties.MaximumPacketSize; limit != nil {
		var n byteCounter
		if WritePacket(&n, p); n > byteCounter(*limit) {
			s.dropped++
			return false
		}
	}
	return true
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
	if !s.fits(p) {
		return nil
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

// acked handles the client's PUBACK, PUBREC or PUBCOMP, read from c, for an
// outbound message. A finished message frees its packet id and send quota
// (§4.9).
func (s *session) acked(c *brokerConn, p Packet) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != c {
		return // taken over: the session is the new connection's
	}
	s.b.touch()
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
	f := s.inflight[id]
	if f == nil || f.pub.QoS != qos {
		return // unknown PUBACK or PUBCOMP: ignore (notes §11)
	}
	s.held -= f.size
	delete(s.inflight, id)
	s.quota = min(s.quota+1, s.maxQuota) // a resumed PUBREL's PUBCOMP had no quota taken (§4.9)
	s.pump()
}

// attach registers c under its Client ID once its CONNECT is accepted, taking
// over any connection already using that ID [MQTT-3.1.4-3], and queues ack as
// the connection's first packet [MQTT-3.2.0-1]. Clean Start 0 resumes an
// existing session (Session Present 1, [MQTT-3.1.2-5]); otherwise any old
// session ends and a new one starts. It returns the CONNACK reason code to
// refuse with, or Success.
//
// The old session's will (notes §2.3 step 4) is published if that session
// ends now, or if its connection was live and the will has no delay; a will
// still waiting for its delay is cancelled [MQTT-3.1.3-9]. It is published
// after b.mu is released, as publishing runs the user ACL callback.
func (b *Broker) attach(c *brokerConn, ack *Connack) ReasonCode {
	b.mu.Lock()
	old := b.conns[c.id]
	switch {
	case b.closed:
		b.mu.Unlock()
		return ServerUnavailable
	case old == nil && len(b.conns) >= b.cfg.MaxClients,
		b.sessions[c.id] == nil && sessionExpiry(c.connect) > 0 && len(b.sessions) >= b.cfg.MaxSessions:
		b.mu.Unlock()
		return QuotaExceeded
	}
	if old != nil {
		old.shutdown(SessionTakenOver)
	}
	var will *Publish
	var who ident
	s := b.sessions[c.id]
	if s != nil {
		s.gen++
		s.stopTimers()
		ends := c.connect.CleanStart || s.expiry == 0 // expiry 0 here: old is live
		if ends || old != nil && willDelay(s.will) == 0 {
			will, who = s.will, s.who
		}
		s.will = nil
		if ends {
			b.endSession(s)
			s = nil
		}
	}
	ack.SessionPresent = s != nil
	c.enqueue(ack) // before the session can reach c
	if s == nil {
		s = newSession(b, c)
		b.sessions[c.id] = s
	} else {
		s.resume(c)
	}
	s.expiry = sessionExpiry(c.connect)
	s.will = willOf(c.connect)
	c.sess = s
	b.conns[c.id] = c
	delete(b.pending, c.nc)
	b.touch()
	b.mu.Unlock()
	b.publishWill(who, will)
	return Success
}

// resume attaches the session to c and resends what c's predecessor left
// unacknowledged (notes §2.4): PUBREL for released QoS 2 messages, then the
// in-flight PUBLISHes with DUP in their original order as c's send quota
// allows, then pending messages [MQTT-4.4.0-1]. b.mu is held.
func (s *session) resume(c *brokerConn) {
	s.b.routeMu.Lock()
	defer s.b.routeMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conn, s.who, s.overflow = c, c.ident(), false
	s.maxQuota = sendQuota(c)
	s.quota = s.maxQuota
	ids := make([]uint16, 0, len(s.inflight))
	for id := range s.inflight {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b uint16) int { return cmp.Compare(s.inflight[a].seq, s.inflight[b].seq) })
	s.resend = nil
	for _, id := range ids {
		switch f := s.inflight[id]; {
		case f.released:
			c.enqueue(&Pubrel{PacketID: id}) // [MQTT-4.3.3-6]; not a PUBLISH, takes no quota
		case s.quota > 0 && len(s.resend) == 0:
			s.resendFlight(id, f)
		default:
			s.resend = append(s.resend, id) // when acks free quota, still before pending
		}
	}
	s.pump()
	s.feed()
}

// detach unregisters c unless another connection has taken its Client ID
// over. A session with Session Expiry 0 ends now; any other stays, offline,
// until it expires or a connection resumes it. The will is published now if
// the session ends or it has no delay, otherwise by a timer after
// min(Will Delay, Session Expiry) [MQTT-3.1.3-9].
func (b *Broker) detach(c *brokerConn) {
	b.mu.Lock()
	if b.conns[c.id] != c {
		b.mu.Unlock()
		return
	}
	delete(b.conns, c.id)
	b.touch()
	s := c.sess
	s.gen++
	s.offline = time.Now()
	if s.expiry == 0 {
		b.endSession(s)
	} else {
		b.routeMu.Lock()
		s.mu.Lock()
		s.conn = nil
		s.backlog, s.backlogLen, s.backlogDrop = nil, 0, false // QoS 0 is not kept for an offline session
		s.mu.Unlock()
		b.routeMu.Unlock()
	}
	var will *Publish
	who := s.who
	if !b.closed { // on shutdown, wills are not published and a kept session keeps its will
		if s.expiry == 0 || willDelay(s.will) == 0 {
			will, s.will = s.will, nil
		}
		if s.expiry != 0 {
			b.schedule(s)
		}
	}
	b.mu.Unlock()
	b.publishWill(who, will)
}

// schedule starts the timers of an offline session: the will after its
// delay, unless the session ends first, and the end of the session.
// 0xFFFFFFFF never expires (§3.1.2.11.2). b.mu is held.
func (b *Broker) schedule(s *session) {
	gen := s.gen
	after := func(seconds uint32, end bool) {
		at := s.offline.Add(time.Duration(seconds) * intervalUnit) // restored sessions: may have passed
		s.timers = append(s.timers, time.AfterFunc(time.Until(at), func() { b.offlineTimer(s, gen, end) }))
	}
	if d := willDelay(s.will); s.will != nil && d < s.expiry {
		after(d, false)
	}
	if s.expiry != math.MaxUint32 {
		after(s.expiry, true)
	}
}

// offlineTimer publishes the will of a session still offline since gen and,
// with end, ends the session [MQTT-4.1.0-2]. It counts in b.wg, so Close
// waits for a will it is routing.
func (b *Broker) offlineTimer(s *session, gen uint64, end bool) {
	b.mu.Lock()
	if b.closed || s.gen != gen || b.sessions[s.id] != s {
		b.mu.Unlock()
		return
	}
	b.wg.Add(1) // under b.mu while not closed: before Close can Wait
	defer b.wg.Done()
	b.touch()
	will, who := s.will, s.who
	s.will = nil
	if end {
		b.endSession(s)
	}
	b.mu.Unlock()
	b.publishWill(who, will)
}

func (s *session) stopTimers() {
	for _, t := range s.timers {
		t.Stop()
	}
	s.timers = nil
}

// endSession removes s from routing and from the broker: when its connection
// closes with Session Expiry 0, when it expires, or when Clean Start or a
// takeover replaces it (before the new session can subscribe). b.mu is held.
func (b *Broker) endSession(s *session) {
	s.stopTimers()
	if b.sessions[s.id] == s {
		delete(b.sessions, s.id)
	}
	b.routeMu.Lock()
	defer b.routeMu.Unlock()
	s.ended = true
	for f := range s.filters {
		b.removeSub(s, f)
	}
}

// publishWill publishes will (nil: nothing) as an ordinary message from who:
// through the write ACL, retained handling and routing (notes §3). No lock
// may be held.
func (b *Broker) publishWill(who ident, will *Publish) {
	if will == nil {
		return
	}
	if strings.HasPrefix(will.Topic, "$") || !b.allowed(who, will.Topic, true) {
		b.log.Printf("mqtt: client %q: will on %q not authorized, discarded", who.id, will.Topic)
		return
	}
	b.publish(newMessage(will, who.id), nil) // Will Delay is not forwarded; expiry counts from now
}

// disconnect applies a DISCONNECT from the client (§3.14.4): 0x00 discards
// the will [MQTT-3.1.2-10] (0x04 and the rest keep it), and a Session Expiry
// Interval replaces the session's, except that a CONNECT value of 0 cannot
// become non-zero: that is a Protocol Error, so the will is published.
func (c *brokerConn) disconnect(p *Disconnect) {
	e := p.Properties.SessionExpiryInterval
	if e != nil && *e != 0 && sessionExpiry(c.connect) == 0 {
		c.fail(ProtocolErrorCode, errors.New("DISCONNECT sets Session Expiry Interval after 0 in CONNECT")) // §3.14.2.2.2
		return
	}
	b := c.b
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.conns[c.id] != c {
		return // taken over
	}
	b.touch()
	if e != nil {
		c.sess.expiry = *e
	}
	if p.ReasonCode == Success {
		c.sess.will = nil
	}
}

func sessionExpiry(cp *Connect) uint32 {
	if e := cp.Properties.SessionExpiryInterval; e != nil {
		return *e
	}
	return 0
}

// willOf returns the will of cp as a PUBLISH, or nil.
func willOf(cp *Connect) *Publish {
	if !cp.WillFlag {
		return nil
	}
	return &Publish{Topic: cp.WillTopic, Payload: cp.WillPayload, QoS: cp.WillQoS, Retain: cp.WillRetain, Properties: cp.WillProperties}
}

func willDelay(will *Publish) uint32 {
	if will != nil && will.Properties.WillDelayInterval != nil {
		return *will.Properties.WillDelayInterval
	}
	return 0
}
