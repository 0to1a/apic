package mqtt

import (
	"errors"
	"strings"
	"time"
)

// subscription is one session's subscription to one topic filter, stored in
// Broker.subs under (filter, Client ID).
type subscription struct {
	s     *session
	opts  SubscribeFilter
	id    uint32        // Subscription Identifier, 0 for none
	local []localTarget // in-process handlers (s is b.local); never modified once stored
}

// shareGroup is the round-robin state of one $share/{group}/{filter}.
type shareGroup struct{ members, next int }

// route handles PUBLISH, the QoS acknowledgements and UNSUBSCRIBE, and
// reports whether to keep reading.
func (c *brokerConn) route(p Packet) bool {
	switch p := p.(type) {
	case *Publish:
		return c.publish(p)
	case *Pubrel:
		s := c.sess
		s.mu.Lock()
		_, ok := s.inbound[p.PacketID]
		if s.conn == c { // a taken-over connection leaves the session alone
			delete(s.inbound, p.PacketID) // the id is free again [MQTT-4.3.3-12]
			c.b.touch()
		}
		s.mu.Unlock()
		code := Success
		if !ok {
			code = PacketIdentifierNotFound
		}
		c.enqueue(&Pubcomp{PacketID: p.PacketID, ReasonCode: code}) // [MQTT-4.3.3-11]
	case *Puback, *Pubrec, *Pubcomp:
		c.sess.acked(c, p)
	case *Unsubscribe:
		c.unsubscribe(p)
	}
	return true
}

// publish handles a PUBLISH from the client (notes §5.1): topic alias, Receive
// Maximum, the write ACL, routing, then the ack. Every QoS > 0 PUBLISH gets an
// ack, refused ones too (§3.4.2.1, §3.5.2.1).
func (c *brokerConn) publish(p *Publish) bool {
	if a := p.Properties.TopicAlias; a != nil { // 0 is rejected by the codec
		switch {
		case *a > topicAliasMax:
			c.fail(TopicAliasInvalid, errors.New("Topic Alias above Topic Alias Maximum"))
			return false
		case p.Topic != "":
			c.aliases[*a] = p.Topic
		case c.aliases[*a] == "":
			c.fail(ProtocolErrorCode, errors.New("unknown Topic Alias")) // §3.3.2.3.4
			return false
		default:
			p.Topic = c.aliases[*a]
		}
	}
	if len(p.Properties.SubscriptionIdentifier) > 0 {
		c.fail(ProtocolErrorCode, errors.New("Subscription Identifier on PUBLISH from client")) // [MQTT-3.3.4-6]
		return false
	}
	s := c.sess
	s.mu.Lock()
	_, dup := s.inbound[p.PacketID]
	dup = dup && p.QoS == 2
	full := len(s.inbound)
	s.mu.Unlock()
	queued, again := c.queuedAcks(p.PacketID)
	if dup && again {
		return true // its PUBREC is still queued and answers this one too: DUPs can't grow the ack FIFO
	}
	if p.QoS > 0 && !dup && full+queued >= brokerReceiveMax {
		c.fail(ReceiveMaximumExceeded, errors.New("more unacknowledged QoS > 0 PUBLISHes than our Receive Maximum"))
		return false
	}
	code := Success
	var t *ackTicket
	if p.QoS > 0 {
		t = &ackTicket{c: c, hold: 1}
	}
	switch {
	case dup: // resent before PUBREL: ack again, don't route again [MQTT-4.3.3-10]
	case strings.HasPrefix(p.Topic, "$"):
		code = TopicNameInvalid // reserved for the server (§4.7.2, notes §5.1)
	case !c.allowed(p.Topic, true):
		code = NotAuthorized
	default:
		c.b.received.Add(1)
		if c.b.publish(newMessage(p, c.id), t) == 0 {
			code = NoMatchingSubscribers
		}
	}
	var ack Packet
	switch p.QoS {
	case 1:
		ack = &Puback{PacketID: p.PacketID, ReasonCode: code} // [MQTT-4.3.2-4]
	case 2:
		if code < 0x80 {
			s.mu.Lock()
			if s.conn == c && !dup { // a DUP keeps the original's ticket: it settles with the original handlers (R30)
				s.inbound[p.PacketID] = t // recorded before routing finishes and PUBREC leaves (notes §5.4)
				c.b.touch()
			}
			s.mu.Unlock()
		}
		ack = &Pubrec{PacketID: p.PacketID, ReasonCode: code} // [MQTT-4.3.3-8]
	}
	if t != nil {
		c.queueAck(t, ack) // sent after the in-process handlers return (R5)
	}
	return true
}

// newMessage converts a PUBLISH from client from into its routed form,
// keeping only the properties that are forwarded (§3.3.2.3, notes §7.2).
func newMessage(p *Publish, from string) *message {
	m := &message{topic: p.Topic, payload: p.Payload, qos: p.QoS, retain: p.Retain, from: from, props: Properties{
		PayloadFormatIndicator: p.Properties.PayloadFormatIndicator,
		ContentType:            p.Properties.ContentType,
		ResponseTopic:          p.Properties.ResponseTopic,
		CorrelationData:        p.Properties.CorrelationData,
		UserProperty:           p.Properties.UserProperty,
	}}
	// An interval of 0 is taken literally: the message has expired on arrival,
	// so it is never sent to anyone (it still replaces or clears a retained one).
	if e := p.Properties.MessageExpiryInterval; e != nil {
		m.expiry = timeNow().Add(time.Duration(*e) * time.Second)
	}
	return m
}

// publish routes m to every matching subscription and returns how many
// sessions it was given to (a session refusing it on the read re-check still
// counts; the in-process subscriptions count as one). ack, if not nil, is the
// publisher's ack, held until the in-process handlers return.
// Matching, merging and the shared-member order are decided under routeMu,
// and non-shared deliveries are appended to their sessions' inboxes and to
// the in-process queue there, which fixes their order: each publisher's in
// sequence [MQTT-4.6.0-5], retained-on-subscribe before later live ones
// (notes §7.3). The read ACL check and network delivery run after routeMu is
// released, so no user callback runs under a broker lock and nothing blocks
// on a client or a handler (R21).
func (b *Broker) publish(m *message, ack *ackTicket) (n int) {
	var local []localTarget
	retainFull := false
	b.routeMu.Lock()
	if m.retain {
		if !strings.HasPrefix(m.topic, "$") { // $SYS is not stored
			b.touchRetained()
		}
		_, stored := b.retained[m.topic]
		switch {
		case len(m.payload) == 0:
			delete(b.retained, m.topic) // [MQTT-3.3.1-6/7]
			b.retainFull.Store(false)
		case stored || len(b.retained) < b.cfg.MaxRetained || strings.HasPrefix(m.topic, "$"): // $SYS counts, but is never refused
			b.retained[m.topic] = m // [MQTT-3.3.1-5]
		default:
			retainFull = b.retainFull.CompareAndSwap(false, true)
		}
	}
	match := b.subs.match(m.topic)
	// One copy per session for overlapping subscriptions: highest QoS, every
	// Subscription Identifier [MQTT-3.3.4-2/4].
	merged := map[*session]*delivery{}
	for _, e := range match.subs {
		sub := e.val
		if sub.local != nil {
			local = append(local, sub.local...)
			continue
		}
		if sub.opts.NoLocal && sub.s.id == m.from {
			continue // [MQTT-3.8.3-3]
		}
		d := merged[sub.s]
		if d == nil {
			d = &delivery{m: m}
			merged[sub.s] = d
		}
		d.qos = max(d.qos, min(m.qos, sub.opts.MaximumQoS)) // [MQTT-3.8.4-8]
		d.retain = d.retain || sub.opts.RetainAsPublished && m.retain
		if sub.id != 0 {
			d.subIDs = append(d.subIDs, sub.id)
		}
	}
	for s, d := range merged {
		s.push(*d)
	}
	dropping := false
	if local != nil {
		dropping = b.postLocal(m, false, local, ack)
	}
	// Shared groups: members in round-robin order from this message's turn.
	groups := make([][]subscription, len(match.shared))
	for i, g := range match.shared {
		sg := b.shares[sharePrefix+g.group+"/"+g.filter]
		for j := range g.members {
			groups[i] = append(groups[i], g.members[(sg.next+j)%len(g.members)].val)
		}
		sg.next++
	}
	b.routeMu.Unlock()
	b.logLocalDrop(dropping)
	if retainFull {
		b.log.Printf("mqtt: %d retained topics (MaxRetained): new retained topics are routed but not stored", b.cfg.MaxRetained)
	}

	for s := range merged {
		s.drain()
	}
	n = len(merged)
	if local != nil {
		n++
	}
	for _, members := range groups {
		// Exactly one member: the first that is online, may read it and accepts it (§4.8.2).
		for _, sub := range members {
			if sub.s.allowed(m.topic) && sub.s.deliver(sub.delivery(m, m.retain)) {
				n++
				break
			}
		}
	}
	return n
}

// delivery is m as this subscription receives it; retain is the RETAIN flag
// before Retain As Published applies.
func (sub subscription) delivery(m *message, retain bool) delivery {
	d := delivery{m: m, qos: min(m.qos, sub.opts.MaximumQoS), retain: retain && sub.opts.RetainAsPublished}
	if sub.id != 0 {
		d.subIDs = []uint32{sub.id}
	}
	return d
}

// subscribe handles SUBSCRIBE: one reason code per filter, in order
// [MQTT-3.8.4-6], then the retained messages each new subscription gets per
// its Retain Handling (§3.3.1.3).
func (c *brokerConn) subscribe(p *Subscribe) {
	var subID uint32
	if ids := p.Properties.SubscriptionIdentifier; len(ids) > 0 {
		subID = ids[0]
	}
	codes := make([]ReasonCode, len(p.Filters))
	for i, f := range p.Filters { // the user ACL callback runs outside routeMu
		switch {
		case !validTopicFilter(f.Filter):
			codes[i] = TopicFilterInvalid
		case !c.allowed(f.Filter, false):
			codes[i] = NotAuthorized
		default:
			codes[i] = ReasonCode(f.MaximumQoS)
		}
	}
	b := c.b
	b.routeMu.Lock()
	last := make(map[string]int, len(p.Filters))
	for i, f := range p.Filters {
		last[f.Filter] = i
	}
	var want subtree[subscription] // the new subscriptions that get retained messages, by filter
	wanted := false
	for i, f := range p.Filters {
		if codes[i] >= 0x80 || last[f.Filter] != i || !c.owns() {
			continue // a filter repeated in one SUBSCRIBE: the last one wins
		}
		sub := subscription{s: c.sess, opts: f, id: subID}
		existed := b.addSub(f.Filter, sub) // replaces an identical filter's options [MQTT-3.8.4-3]
		if _, _, shared := splitShare(f.Filter); shared || f.RetainHandling == 2 || f.RetainHandling == 1 && existed {
			continue // [MQTT-3.3.1-10/11]; shared subscriptions get none (§4.8.2)
		}
		want.add(f.Filter, f.Filter, sub)
		wanted = true
	}
	// One pass over the retained messages for all filters, up to what the
	// session's budget can hold: a SUBSCRIBE can't multiply the store.
	var retained []delivery
	over := false
	if wanted {
		room, bytes := c.sess.room()
	scan:
		for topic, m := range b.retained {
			if m.expired() {
				delete(b.retained, topic)
				continue
			}
			for _, e := range want.match(topic).subs {
				d := e.val.delivery(m, true)
				d.retain, d.replay = true, true // RETAIN always set on subscribe (§3.3.1.3)
				if room--; room < 0 || bytes < d.size() {
					over = true
					break scan
				}
				bytes -= d.size()
				retained = append(retained, d)
			}
		}
	}
	// SUBACK first, then the retained messages: queued under routeMu, before
	// any live message can match the new subscriptions; read permission is
	// checked by drain, after the lock.
	c.enqueue(&Suback{PacketID: p.PacketID, ReasonCodes: codes})
	c.sess.push(retained...)
	b.routeMu.Unlock()
	if over {
		c.sess.logNote("retained messages over the session's queue limits, not all sent")
	}
	c.sess.drain()
}

// unsubscribe handles UNSUBSCRIBE: one reason code per filter [MQTT-3.11.3-1].
// Messages already in flight are still completed [MQTT-3.10.4-3].
func (c *brokerConn) unsubscribe(p *Unsubscribe) {
	codes := make([]ReasonCode, len(p.Filters))
	c.b.routeMu.Lock()
	for i, f := range p.Filters {
		switch {
		case !validTopicFilter(f):
			codes[i] = TopicFilterInvalid
		case !c.owns() || !c.b.removeSub(c.sess, f): // taken over: the ID's entries are the new owner's
			codes[i] = NoSubscriptionExisted
		}
	}
	c.b.routeMu.Unlock()
	c.enqueue(&Unsuback{PacketID: p.PacketID, ReasonCodes: codes})
}

// addSub stores sub under filter and reports whether it replaced one.
// b.routeMu is held.
func (b *Broker) addSub(filter string, sub subscription) (existed bool) {
	b.touch()
	existed = b.subs.add(filter, sub.s.id, sub)
	sub.s.filters[filter] = sub // the options, for DataDir
	if existed {
		return true
	}
	if _, _, shared := splitShare(filter); shared {
		sg := b.shares[filter]
		if sg == nil {
			sg = &shareGroup{}
			b.shares[filter] = sg
		}
		sg.members++
	}
	return false
}

// removeSub removes s's subscription to filter and reports whether it
// existed. b.routeMu is held.
func (b *Broker) removeSub(s *session, filter string) bool {
	if !b.subs.remove(filter, s.id) {
		return false
	}
	delete(s.filters, filter)
	b.touch()
	if sg := b.shares[filter]; sg != nil {
		if sg.members--; sg.members == 0 {
			delete(b.shares, filter)
		}
	}
	return true
}

// owns reports whether c is still the connection of its session, which a
// taken-over connection still handling a packet is not. b.routeMu is held.
func (c *brokerConn) owns() bool { return !c.sess.ended && c.sess.conn == c }
