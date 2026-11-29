package mqtt

import (
	"errors"
	"strings"
	"time"
)

// subscription is one session's subscription to one topic filter, stored in
// Broker.subs under (filter, Client ID).
type subscription struct {
	s    *session
	opts SubscribeFilter
	id   uint32 // Subscription Identifier, 0 for none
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
		delete(s.inbound, p.PacketID) // the id is free again [MQTT-4.3.3-12]
		s.mu.Unlock()
		code := Success
		if !ok {
			code = PacketIdentifierNotFound
		}
		c.enqueue(&Pubcomp{PacketID: p.PacketID, ReasonCode: code}) // [MQTT-4.3.3-11]
	case *Puback, *Pubrec, *Pubcomp:
		c.sess.acked(p)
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
	full := len(s.inbound) >= brokerReceiveMax
	s.mu.Unlock()
	if p.QoS > 0 && !dup && full {
		c.fail(ReceiveMaximumExceeded, errors.New("more unacknowledged QoS > 0 PUBLISHes than our Receive Maximum"))
		return false
	}
	code := Success
	switch {
	case dup: // resent before PUBREL: ack again, don't route again [MQTT-4.3.3-10]
	case strings.HasPrefix(p.Topic, "$"):
		code = TopicNameInvalid // reserved for the server (§4.7.2, notes §5.1)
	case !c.allowed(p.Topic, true):
		code = NotAuthorized
	case c.b.publish(newMessage(p, c.id)) == 0:
		code = NoMatchingSubscribers
	}
	switch p.QoS {
	case 1:
		c.enqueue(&Puback{PacketID: p.PacketID, ReasonCode: code}) // [MQTT-4.3.2-4]
	case 2:
		if code < 0x80 {
			s.mu.Lock()
			s.inbound[p.PacketID] = struct{}{} // recorded before PUBREC leaves (notes §5.4)
			s.mu.Unlock()
		}
		c.enqueue(&Pubrec{PacketID: p.PacketID, ReasonCode: code}) // [MQTT-4.3.3-8]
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
	if e := p.Properties.MessageExpiryInterval; e != nil {
		m.expiry = timeNow().Add(time.Duration(*e) * time.Second)
	}
	return m
}

// publish routes m to every matching subscription and returns how many
// sessions it was given to. It never blocks on a client: deliver only appends
// to session state and enqueues. Holding routeMu across delivery keeps each
// publisher's messages in order [MQTT-4.6.0-5] and orders retained messages
// sent on subscribe before later live ones (notes §7.3).
func (b *Broker) publish(m *message) int {
	b.routeMu.Lock()
	defer b.routeMu.Unlock()
	if m.retain {
		if len(m.payload) == 0 {
			delete(b.retained, m.topic) // [MQTT-3.3.1-6/7]
		} else {
			b.retained[m.topic] = m // [MQTT-3.3.1-5]
		}
	}
	match := b.subs.match(m.topic)
	// One copy per session for overlapping subscriptions: highest QoS, every
	// Subscription Identifier [MQTT-3.3.4-2/4].
	merged := map[*session]*delivery{}
	for _, e := range match.subs {
		sub := e.val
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
	n := 0
	for s, d := range merged {
		n += s.offer(*d)
	}
	for _, g := range match.shared { // one member per group, round-robin (§4.8.2)
		sg := b.shares[sharePrefix+g.group+"/"+g.filter]
		sub := g.members[sg.next%len(g.members)].val
		sg.next++
		n += sub.s.offer(sub.delivery(m, m.retain))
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

// offer delivers d if the session may read its topic and reports 1 if so.
// Read permission is checked per delivered topic: the subscribe-time check
// alone would let rule "a/+" admit filter "a/#" (notes §8.1).
func (s *session) offer(d delivery) int {
	if !s.conn.allowed(d.m.topic, false) {
		return 0
	}
	s.deliver(d)
	return 1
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
	for i, f := range p.Filters { // user ACL callbacks run outside routeMu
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
	defer b.routeMu.Unlock()
	var retained []delivery
	for i, f := range p.Filters {
		if codes[i] >= 0x80 || c.sess.ended {
			continue
		}
		sub := subscription{s: c.sess, opts: f, id: subID}
		existed := b.addSub(f.Filter, sub) // replaces an identical filter's options [MQTT-3.8.4-3]
		_, inner, shared := splitShare(f.Filter)
		if shared || f.RetainHandling == 2 || f.RetainHandling == 1 && existed {
			continue // [MQTT-3.3.1-10/11]; shared subscriptions get none (§4.8.2)
		}
		for topic, m := range b.retained {
			if m.expired() {
				delete(b.retained, topic)
			} else if matchTopic(inner, topic) {
				d := sub.delivery(m, true)
				d.retain = true // always set on subscribe (§3.3.1.3)
				retained = append(retained, d)
			}
		}
	}
	c.enqueue(&Suback{PacketID: p.PacketID, ReasonCodes: codes})
	for _, d := range retained {
		c.sess.offer(d)
	}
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
		case c.sess.ended || !c.b.removeSub(c.sess, f): // ended: taken over, the ID's entries are the new session's
			codes[i] = NoSubscriptionExisted
		}
	}
	c.b.routeMu.Unlock()
	c.enqueue(&Unsuback{PacketID: p.PacketID, ReasonCodes: codes})
}

// addSub stores sub under filter and reports whether it replaced one.
// b.routeMu is held.
func (b *Broker) addSub(filter string, sub subscription) (existed bool) {
	if existed = b.subs.add(filter, sub.s.id, sub); existed {
		return true
	}
	sub.s.filters[filter] = struct{}{}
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
	if sg := b.shares[filter]; sg != nil {
		if sg.members--; sg.members == 0 {
			delete(b.shares, filter)
		}
	}
	return true
}

// endSession removes s from routing. Called when the session ends: for now
// with its connection (detach) or when another connection takes its Client
// ID over (attach), before the new session can subscribe.
func (b *Broker) endSession(s *session) {
	b.routeMu.Lock()
	defer b.routeMu.Unlock()
	s.ended = true
	for f := range s.filters {
		b.removeSub(s, f)
	}
}
