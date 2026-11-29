package mqtt

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"
)

// Reconnect backoff (notes §10): the first retry after about clientReconnectMin,
// doubling up to clientReconnectMax, each delay randomized to [d/2, d]. Variables
// so tests can shorten them.
var (
	clientReconnectMin = time.Second
	clientReconnectMax = 30 * time.Second
)

// clientSession is the client's session state (§4.1), kept in memory across
// reconnects and guarded by Client.mu.
type clientSession struct {
	subs     map[string]*clientSub // desired subscriptions by filter, the source of truth for resubscribing
	inflight map[uint16]*clientOp  // our packet identifiers in use [MQTT-2.2.1-3]
	order    []*clientOp           // QoS > 0 publishes in send order [MQTT-4.6.0-1]
	lastID   uint16
	sending  int                  // publishes sent on this connection without their final ack: the send quota (§4.9)
	inbound  map[uint16]*clientIn // the server's QoS 2 identifiers, from PUBLISH to PUBREL
	resub    bool                 // a resubscribe is due: the last one was skipped, lost or refused
	firstSub time.Time            // when Subscribe was first called; zero before
}

type clientSub struct {
	qos   byte
	h     Handler
	match string // the filter without its $share/{group}/ prefix
}

// clientOp is one exchange holding a packet identifier: a QoS > 0 PUBLISH or
// a SUBSCRIBE.
type clientOp struct {
	id    uint16
	pub   *Publish // nil for a SUBSCRIBE
	sub   *Subscribe
	size  int
	sent  bool // PUBLISH (or, once rec, PUBREL) sent on the current connection
	dup   bool // PUBLISH sent before: a resend sets DUP [MQTT-3.3.1-1]
	rec   bool // QoS 2: PUBREC received, waiting for PUBCOMP
	resub bool // the SUBSCRIBE restores c.subs
	done  chan struct{}
	err   error
}

type clientIn struct{ acked bool } // the Handler returned and PUBREC was sent

// newID allocates a free packet identifier, scanning forward from the last
// one so freed values are reused last. c.mu is held and c.idFree() is true.
func (c *Client) newID() uint16 {
	for {
		c.lastID++
		if c.lastID != 0 && c.inflight[c.lastID] == nil {
			return c.lastID
		}
	}
}

func (c *Client) idFree() bool { return len(c.inflight) < 0xFFFF }

// publishAcked runs a QoS 1 or 2 exchange (notes §3).
func (c *Client) publishAcked(ctx context.Context, p *Publish, size int) error {
	op := &clientOp{pub: p, size: size, done: make(chan struct{})}
	if err := c.await(ctx, func() bool {
		if !c.idFree() {
			return false
		}
		op.id = c.newID()
		c.inflight[op.id] = op
		c.order = append(c.order, op)
		c.pump()
		return true
	}); err != nil {
		return err
	}
	select {
	case <-op.done:
		return op.err
	case <-ctx.Done():
	case <-c.ctx.Done():
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-op.done:
		return op.err
	default:
	}
	if !op.dup {
		c.complete(op, nil) // never sent: free the identifier
	} // a sent one keeps its identifier until the real ack (notes §3 pitfall)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return ErrClientClosed
}

// subscribe runs one SUBSCRIBE exchange, again on the next connection if
// the current one is lost before the SUBACK.
func (c *Client) subscribe(ctx context.Context, s *Subscribe) error {
	for {
		op := &clientOp{sub: s, done: make(chan struct{})}
		if err := c.await(ctx, func() bool {
			cc := c.conn
			if cc == nil || cc.isClosing() || !c.idFree() {
				return false
			}
			c.send(cc, op)
			return true
		}); err != nil {
			return err
		}
		select {
		case <-op.done:
		case <-ctx.Done():
			return ctx.Err()
		case <-c.ctx.Done():
			return ErrClientClosed
		}
		if op.err != errClientConnLost {
			return op.err
		}
	}
}

// send allocates an identifier for the SUBSCRIBE op and queues it on cc.
// c.mu is held.
func (c *Client) send(cc *clientConn, op *clientOp) {
	op.id = c.newID()
	c.inflight[op.id] = op
	p := *op.sub
	p.PacketID = op.id
	cc.enqueue(&p, nil)
}

// complete ends op with err and frees its identifier. c.mu is held.
func (c *Client) complete(op *clientOp, err error) {
	op.err = err
	close(op.done)
	delete(c.inflight, op.id)
	if op.pub != nil {
		c.order = slices.DeleteFunc(c.order, func(o *clientOp) bool { return o == op })
		if op.sent {
			c.sending--
		}
	}
	c.notify()
}

// pump sends, in send order, every PUBREL due and the unsent PUBLISHes the
// server's Receive Maximum allows [MQTT-3.3.4-7]; PUBRELs are never held
// back by the quota [MQTT-3.3.4-8]. c.mu is held.
func (c *Client) pump() {
	cc := c.conn
	if cc == nil {
		return
	}
	for _, op := range slices.Clone(c.order) {
		if op.sent {
			continue
		}
		var p Packet = &Pubrel{PacketID: op.id}
		if !op.rec {
			if c.sending >= cc.recvMax {
				continue
			}
			if err := cc.allows(op.pub, op.size); err != nil { // limits can change on reconnect
				c.complete(op, err)
				continue
			}
			pub := *op.pub // encoded afresh, never cached bytes (notes §4.1)
			pub.PacketID, pub.Dup = op.id, op.dup
			p = &pub
		}
		cc.enqueue(p, nil)
		op.sent, op.dup = true, true
		c.sending++
	}
}

// install makes cc the current connection and restores the session on it,
// before any new message can be sent. It reports false once closed.
func (c *Client) install(cc *clientConn, present bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	c.conn = cc
	if !present {
		// The server has no session: discard ours [MQTT-3.2.2-5]. Waiting
		// publishes go out again as new messages (notes §4.1 Judgement); a
		// QoS 2 message past PUBREC was already accepted, so it is done.
		clear(c.inbound)
		for _, op := range slices.Clone(c.order) {
			if op.rec {
				c.complete(op, nil)
				continue
			}
			delete(c.inflight, op.id)
			op.id, op.dup = c.newID(), false
			c.inflight[op.id] = op
		}
	}
	if !present || c.resub {
		c.resubscribe(cc)
	}
	// With Session Present the server keeps our subscriptions, and pump
	// resends in-flight messages in order: PUBLISH with DUP=1, or PUBREL
	// [MQTT-4.4.0-1]. R6: a restarted process has no local state yet accepts
	// Session Present as an empty session, deliberately deviating from
	// [MQTT-3.2.2-4], so messages the broker queued for it are delivered.
	c.pump()
	c.notify()
	return true
}

// resubscribe restores every desired subscription in one SUBSCRIBE. Retain
// Handling 1 sends retained messages only for subscriptions the server did
// not have: after Session Present 0 Handlers get the current retained state,
// while a repeat into a session that kept them replays nothing (notes §4.2).
// c.resub stays set until a SUBACK accepts every filter. c.mu is held.
// shortcut: one packet for all filters; split it if a server's Maximum
// Packet Size can't hold them all.
func (c *Client) resubscribe(cc *clientConn) {
	c.resub = len(c.subs) > 0
	if !c.resub || !c.idFree() {
		return
	}
	s := &Subscribe{}
	for f, sub := range c.subs {
		s.Filters = append(s.Filters, SubscribeFilter{Filter: f, MaximumQoS: sub.qos, RetainHandling: 1})
	}
	c.send(cc, &clientOp{sub: s, resub: true, done: make(chan struct{})})
}

// lost detaches cc after its goroutines exit. In-flight publishes stay in
// the session for the next connection; pending SUBSCRIBEs end with
// errClientConnLost, since no SUBACK can come on another connection.
func (c *Client) lost(cc *clientConn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != cc {
		return
	}
	c.conn = nil
	c.sending = 0
	for _, op := range c.inflight {
		if op.sub != nil {
			c.complete(op, errClientConnLost)
		} else {
			op.sent = false
		}
	}
	c.notify()
}

// run reconnects with backoff each time the connection ends, until Close.
func (c *Client) run(cc *clientConn) {
	defer close(c.exited)
	delay := clientReconnectMin
	for {
		up := time.Now()
		<-cc.readDone
		<-cc.done
		c.lost(cc)
		if time.Since(up) >= clientReconnectMax {
			delay = clientReconnectMin // reset only after the connection stayed up, so 0x8E or 0x97 kicks don't loop fast (notes §10)
		}
		for cc = nil; cc == nil; {
			wait := delay/2 + rand.N(delay/2+1)
			delay = min(2*delay, clientReconnectMax)
			select {
			case <-time.After(wait):
			case <-c.ctx.Done():
				return
			}
			var err error
			if cc, err = c.dial(c.ctx); err != nil {
				if c.ctx.Err() != nil {
					return
				}
				c.log.Printf("mqtt: reconnect to %s: %v", c.addr, err)
			}
		}
	}
}

// handle processes one packet from the server and reports whether to keep
// reading.
func (c *Client) handle(cc *clientConn, p Packet) bool {
	switch p := p.(type) {
	case *Publish:
		return c.received(cc, p)
	case *Puback:
		c.acked(cc, TypePuback, p)
	case *Pubrec:
		c.acked(cc, TypePubrec, (*Puback)(p))
	case *Pubcomp:
		c.acked(cc, TypePubcomp, (*Puback)(p))
	case *Pubrel:
		c.mu.Lock()
		_, ok := c.inbound[p.PacketID]
		delete(c.inbound, p.PacketID)
		c.mu.Unlock()
		code := Success
		if !ok {
			code = PacketIdentifierNotFound // §3.7.2.1
		}
		cc.enqueue(&Pubcomp{PacketID: p.PacketID, ReasonCode: code}, nil) // [MQTT-4.3.3-11]
	case *Suback:
		if err := c.subacked(p); err != nil {
			if errors.Is(err, errClientSubackCount) {
				cc.fail(ProtocolErrorCode, err)
				return false
			}
			c.log.Printf("%v", err)
		}
	case *Pingresp:
	case *Disconnect:
		c.log.Printf("mqtt: server %s disconnected: reason code 0x%02X %s %s", c.addr, byte(p.ReasonCode), p.Properties.ReasonString, p.Properties.ServerReference)
		return false
	default:
		cc.fail(ProtocolErrorCode, fmt.Errorf("unexpected %T from the server", p))
		return false
	}
	return true
}

var errClientSubackCount = errors.New("mqtt: SUBACK reason code count differs from the SUBSCRIBE")

// acked handles PUBACK, PUBREC and PUBCOMP for our publishes (notes §3, §5).
func (c *Client) acked(cc *clientConn, t PacketType, a *Puback) {
	c.mu.Lock()
	defer c.mu.Unlock()
	op := c.inflight[a.PacketID]
	var qos byte
	if op != nil && op.pub != nil {
		qos = op.pub.QoS
	}
	var err error
	if a.ReasonCode >= 0x80 && t != TypePubcomp { // PUBCOMP 0x92 in recovery: the server already completed the flow
		err = &ReasonError{Op: "publish", Code: a.ReasonCode, Reason: a.Properties.ReasonString}
	}
	switch {
	case t == TypePubrec && qos != 2:
		cc.enqueue(&Pubrel{PacketID: a.PacketID, ReasonCode: PacketIdentifierNotFound}, nil) // §3.6.2.1
	case t == TypePubrec && err == nil:
		op.rec = true
		cc.enqueue(&Pubrel{PacketID: a.PacketID}, nil) // inline, so in PUBREC order [MQTT-4.3.3-4], [MQTT-4.6.0-4]
	case t == TypePuback && qos == 1, t == TypePubrec, t == TypePubcomp && op != nil && op.rec:
		c.complete(op, err)
		c.pump()
	} // other acks for identifiers not in flight are ignored
}

// subacked completes the SUBSCRIBE that p answers.
func (c *Client) subacked(p *Suback) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	op := c.inflight[p.PacketID]
	if op == nil || op.sub == nil {
		return nil
	}
	if len(p.ReasonCodes) != len(op.sub.Filters) {
		return errClientSubackCount
	}
	var errs []error
	for i, code := range p.ReasonCodes {
		if code >= 0x80 {
			errs = append(errs, &ReasonError{Op: "subscribe " + op.sub.Filters[i].Filter, Code: code, Reason: p.Properties.ReasonString})
		}
	}
	err := errors.Join(errs...)
	if op.resub && err == nil {
		c.resub = false
	}
	c.complete(op, err)
	return err
}

// received hands an inbound PUBLISH to the dispatcher. Its PUBACK or PUBREC
// is queued by the done callback, after the Handler returns and in receipt
// order [MQTT-4.6.0-2/3].
func (c *Client) received(cc *clientConn, p *Publish) bool {
	if p.Properties.TopicAlias != nil {
		cc.fail(TopicAliasInvalid, errors.New("Topic Alias, but our Topic Alias Maximum is 0")) // [MQTT-3.1.2-27]
		return false
	}
	m := &Message{Topic: p.Topic, Payload: p.Payload, QoS: p.QoS, Retain: p.Retain}
	id := p.PacketID
	var done func()
	var in *clientIn
	switch p.QoS {
	case 1:
		done = func() { // lost with cc: the server resends
			if !m.unacked {
				cc.enqueue(&Puback{PacketID: id}, nil)
			}
		}
	case 2:
		c.mu.Lock()
		in = c.inbound[id]
		seen := in != nil
		if !seen {
			in = &clientIn{} // recorded on receipt, so a resend while the Handler runs is a duplicate
			c.inbound[id] = in
		}
		acked := in.acked
		c.mu.Unlock()
		if seen {
			// Resent before PUBREL: don't run the Handler again [MQTT-4.3.3-10];
			// a pending PUBREC covers this copy too.
			if acked {
				cc.enqueue(&Pubrec{PacketID: id}, nil)
			}
			return true
		}
		done = func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.inbound[id] != in || m.unacked {
				return // the session was discarded meanwhile, or the client closed first
			}
			in.acked = true
			if c.conn != nil {
				c.conn.enqueue(&Pubrec{PacketID: id}, nil)
			}
		}
	}
	// submit never blocks: a Handler may be waiting in Publish for an ack
	// only this loop can read. A full queue drops QoS 0 (logged); QoS > 0 has
	// reserved room for our Receive Maximum, so overrunning it means the server
	// sent more than that, or the queue still holds a lost connection's messages.
	err := c.d.submit(cc.ctx, m, done)
	if err != nil && in != nil {
		c.mu.Lock()
		if c.inbound[id] == in {
			delete(c.inbound, id) // unhandled: let the resend run it
		}
		c.mu.Unlock()
	}
	if errors.Is(err, errDispatcherFull) && p.QoS > 0 {
		cc.fail(ReceiveMaximumExceeded, errors.New("more unacknowledged QoS > 0 PUBLISHes than our Receive Maximum"))
		return false // unacked: the server resends it
	}
	return true // closing (errDispatcherClosed): unacked, keep reading until DISCONNECT
}
