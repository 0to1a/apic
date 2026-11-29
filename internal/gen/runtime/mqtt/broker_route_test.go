package mqtt

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// joinAs connects a clean-start client with the given CONNECT properties.
func joinAs(t *testing.T, b *Broker, id string, props Properties) net.Conn {
	t.Helper()
	nc := dialBroker(t, b)
	if ack := connect(t, nc, &Connect{CleanStart: true, ClientID: id, Properties: props}); ack.ReasonCode != Success {
		t.Fatalf("CONNACK 0x%02X, want success", byte(ack.ReasonCode))
	}
	return nc
}

// sub subscribes and returns the SUBACK reason codes. Retained messages for
// the new subscription follow the SUBACK.
func sub(t *testing.T, nc net.Conn, props Properties, filters ...SubscribeFilter) []ReasonCode {
	t.Helper()
	send(t, nc, &Subscribe{PacketID: 1, Properties: props, Filters: filters})
	sa := recvType[*Suback](t, nc)
	if len(sa.ReasonCodes) != len(filters) {
		t.Fatalf("SUBACK %+v for %d filters", sa, len(filters))
	}
	return sa.ReasonCodes
}

// pub publishes p and completes the publisher's side of its QoS flow,
// returning the PUBACK or PUBREC reason code (Success for QoS 0).
func pub(t *testing.T, nc net.Conn, p *Publish) ReasonCode {
	t.Helper()
	if p.QoS > 0 && p.PacketID == 0 {
		p.PacketID = 1
	}
	send(t, nc, p)
	switch p.QoS {
	case 1:
		a := recvType[*Puback](t, nc)
		if a.PacketID != p.PacketID {
			t.Fatalf("PUBACK id %d, want %d", a.PacketID, p.PacketID)
		}
		return a.ReasonCode
	case 2:
		r := recvType[*Pubrec](t, nc)
		if r.PacketID != p.PacketID {
			t.Fatalf("PUBREC id %d, want %d", r.PacketID, p.PacketID)
		}
		if r.ReasonCode >= 0x80 {
			return r.ReasonCode
		}
		send(t, nc, &Pubrel{PacketID: p.PacketID})
		if c := recvType[*Pubcomp](t, nc); c.PacketID != p.PacketID || c.ReasonCode != Success {
			t.Fatalf("PUBCOMP %+v", c)
		}
		return r.ReasonCode
	}
	return Success
}

// recvPub reads one PUBLISH and completes the subscriber's side of its QoS flow.
func recvPub(t *testing.T, nc net.Conn) *Publish {
	t.Helper()
	p := recvType[*Publish](t, nc)
	ackPub(t, nc, p)
	return p
}

func ackPub(t *testing.T, nc net.Conn, p *Publish) {
	t.Helper()
	switch p.QoS {
	case 1:
		send(t, nc, &Puback{PacketID: p.PacketID})
	case 2:
		send(t, nc, &Pubrec{PacketID: p.PacketID})
		if r := recvType[*Pubrel](t, nc); r.PacketID != p.PacketID || r.ReasonCode != Success {
			t.Fatalf("PUBREL %+v, want id %d", r, p.PacketID)
		}
		send(t, nc, &Pubcomp{PacketID: p.PacketID})
	}
}

// expectPub reads the next PUBLISH (acking it) and checks its topic and payload.
func expectPub(t *testing.T, nc net.Conn, topic, payload string) *Publish {
	t.Helper()
	p := recvPub(t, nc)
	if p.Topic != topic || string(p.Payload) != payload {
		t.Fatalf("got PUBLISH %q %q, want %q %q", p.Topic, p.Payload, topic, payload)
	}
	return p
}

func msg(topic, payload string) *Publish {
	return &Publish{Topic: topic, Payload: []byte(payload)}
}

func testRouteQoS(t *testing.T, qos byte) {
	b := startBroker(t, BrokerConfig{})
	subs := make([]net.Conn, 3)
	for g := range subs {
		subs[g] = joinAs(t, b, "sub"+strconv.Itoa(g), Properties{})
		if codes := sub(t, subs[g], Properties{}, SubscribeFilter{Filter: "q/+", MaximumQoS: byte(g)}); codes[0] != ReasonCode(g) {
			t.Fatalf("SUBACK 0x%02X, want granted QoS %d", byte(codes[0]), g)
		}
	}
	pubc := joinAs(t, b, "pub", Properties{})
	for i := range 3 {
		p := &Publish{Topic: "q/x", QoS: qos, PacketID: uint16(10 + i), Payload: []byte{byte(i)}}
		if code := pub(t, pubc, p); code != Success {
			t.Fatalf("publish ack 0x%02X", byte(code))
		}
	}
	for g, nc := range subs {
		var ids []uint16
		var got []*Publish
		for range 3 {
			got = append(got, recvType[*Publish](t, nc))
		}
		for i, p := range got {
			ackPub(t, nc, p)
			if want := min(qos, byte(g)); p.QoS != want || !bytes.Equal(p.Payload, []byte{byte(i)}) || p.Dup || p.Retain {
				t.Fatalf("sub QoS %d got %+v, want QoS %d payload %d", g, p, want, i)
			}
			if (p.PacketID != 0) != (p.QoS > 0) || slices.Contains(ids, p.PacketID) && p.QoS > 0 {
				t.Fatalf("packet id %d (QoS %d, earlier %v)", p.PacketID, p.QoS, ids)
			}
			ids = append(ids, p.PacketID)
		}
	}
	if qos != 2 {
		return
	}
	// A repeated PUBLISH before PUBREL is acknowledged again but not routed
	// again [MQTT-4.3.3-10]; PUBREL for an unknown id gets 0x92.
	send(t, pubc, &Publish{Topic: "q/x", QoS: 2, PacketID: 5, Payload: []byte("once")})
	recvType[*Pubrec](t, pubc)
	send(t, pubc, &Publish{Topic: "q/x", QoS: 2, PacketID: 5, Dup: true, Payload: []byte("once")})
	if r := recvType[*Pubrec](t, pubc); r.PacketID != 5 || r.ReasonCode != Success {
		t.Fatalf("PUBREC for duplicate %+v", r)
	}
	send(t, pubc, &Pubrel{PacketID: 5})
	recvType[*Pubcomp](t, pubc)
	send(t, pubc, &Pubrel{PacketID: 5})
	if c := recvType[*Pubcomp](t, pubc); c.ReasonCode != PacketIdentifierNotFound {
		t.Fatalf("PUBCOMP for unknown id 0x%02X, want 0x92", byte(c.ReasonCode))
	}
	pub(t, pubc, msg("q/x", "marker"))
	once := recvType[*Publish](t, subs[2])
	if m := recvType[*Publish](t, subs[2]); string(once.Payload) != "once" || string(m.Payload) != "marker" {
		t.Fatalf("got %q then %q, want once then marker", once.Payload, m.Payload)
	}
	ackPub(t, subs[2], once)
}

func TestRoute_QoS0(t *testing.T) { testRouteQoS(t, 0) }
func TestRoute_QoS1(t *testing.T) { testRouteQoS(t, 1) }
func TestRoute_QoS2(t *testing.T) { testRouteQoS(t, 2) }

func TestRoute_NoMatchingSubscribersAndUnsubscribe(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	s := joinAs(t, b, "s", Properties{})
	sub(t, s, Properties{}, SubscribeFilter{Filter: "u/a"}, SubscribeFilter{Filter: "u/b"})
	p := joinAs(t, b, "p", Properties{})
	if code := pub(t, p, &Publish{Topic: "none", QoS: 1}); code != NoMatchingSubscribers {
		t.Fatalf("PUBACK 0x%02X, want 0x10", byte(code))
	}
	send(t, s, &Unsubscribe{PacketID: 3, Filters: []string{"u/a", "u/zzz"}})
	if u := recvType[*Unsuback](t, s); u.PacketID != 3 || !slices.Equal(u.ReasonCodes, []ReasonCode{Success, NoSubscriptionExisted}) {
		t.Fatalf("UNSUBACK %+v", u)
	}
	pub(t, p, msg("u/a", "gone"))
	pub(t, p, msg("u/b", "marker"))
	expectPub(t, s, "u/b", "marker")
}

func TestRoute_Retained(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	p := joinAs(t, b, "p", Properties{})
	pub(t, p, &Publish{Topic: "r/1", QoS: 1, Retain: true, Payload: []byte("v1")})
	pub(t, p, &Publish{Topic: "r/2", Retain: true, Payload: []byte("v2")})

	a := joinAs(t, b, "a", Properties{})
	sub(t, a, Properties{}, SubscribeFilter{Filter: "r/#", MaximumQoS: 1})
	got := map[string]string{}
	for range 2 {
		m := recvPub(t, a)
		if !m.Retain {
			t.Fatalf("retained message on subscribe without RETAIN: %+v", m)
		}
		got[m.Topic] = string(m.Payload)
	}
	if got["r/1"] != "v1" || got["r/2"] != "v2" {
		t.Fatalf("retained on subscribe: %v", got)
	}

	// Retain Handling 1 on an existing subscription, 2 always: nothing sent.
	sub(t, a, Properties{}, SubscribeFilter{Filter: "r/#", MaximumQoS: 1, RetainHandling: 1})
	nb := joinAs(t, b, "b", Properties{})
	sub(t, nb, Properties{}, SubscribeFilter{Filter: "r/#", RetainHandling: 2})
	// Shared subscriptions never get retained messages (§4.8.2).
	sh := joinAs(t, b, "sh", Properties{})
	sub(t, sh, Properties{}, SubscribeFilter{Filter: "$share/g/r/#"})
	pub(t, p, msg("r/m", "marker"))
	for _, nc := range []net.Conn{a, nb, sh} {
		if m := expectPub(t, nc, "r/m", "marker"); m.Retain {
			t.Fatal("live message forwarded with RETAIN without Retain As Published")
		}
	}

	// Retain Handling 1 on a new subscription sends them.
	c := joinAs(t, b, "c", Properties{})
	sub(t, c, Properties{}, SubscribeFilter{Filter: "r/1", RetainHandling: 1})
	expectPub(t, c, "r/1", "v1")

	// An empty retained payload clears the topic but is still delivered.
	pub(t, p, &Publish{Topic: "r/1", Retain: true})
	expectPub(t, a, "r/1", "")
	d := joinAs(t, b, "d", Properties{})
	sub(t, d, Properties{}, SubscribeFilter{Filter: "r/#"})
	expectPub(t, d, "r/2", "v2")
	pub(t, p, msg("r/m", "marker"))
	expectPub(t, d, "r/m", "marker")
}

func TestRoute_NoLocal(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	x := joinAs(t, b, "x", Properties{})
	sub(t, x, Properties{}, SubscribeFilter{Filter: "n", NoLocal: true})
	y := joinAs(t, b, "y", Properties{})
	sub(t, y, Properties{}, SubscribeFilter{Filter: "n"})
	pub(t, x, &Publish{Topic: "n", QoS: 1, Payload: []byte("from x")}) // PUBACK: routed before y publishes
	pub(t, y, msg("n", "from y"))
	expectPub(t, x, "n", "from y")
	if m := expectPub(t, y, "n", "from x"); m.QoS != 0 {
		t.Fatalf("QoS %d, want granted 0", m.QoS)
	}
	expectPub(t, y, "n", "from y")
}

func TestRoute_RetainAsPublished(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	keep := joinAs(t, b, "keep", Properties{})
	sub(t, keep, Properties{}, SubscribeFilter{Filter: "p", RetainAsPublished: true})
	clear := joinAs(t, b, "clear", Properties{})
	sub(t, clear, Properties{}, SubscribeFilter{Filter: "p"})
	p := joinAs(t, b, "p", Properties{})
	pub(t, p, &Publish{Topic: "p", Retain: true, Payload: []byte("r")})
	pub(t, p, msg("p", "n"))
	if m := expectPub(t, keep, "p", "r"); !m.Retain {
		t.Fatal("Retain As Published: RETAIN not kept")
	}
	if m := expectPub(t, keep, "p", "n"); m.Retain {
		t.Fatal("Retain As Published: RETAIN set on a non-retained message")
	}
	if m := expectPub(t, clear, "p", "r"); m.Retain {
		t.Fatal("RETAIN forwarded without Retain As Published")
	}
}

func TestRoute_SubscriptionIdentifier(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	s := joinAs(t, b, "s", Properties{})
	sub(t, s, Properties{SubscriptionIdentifier: []uint32{7}}, SubscribeFilter{Filter: "s/+"})
	sub(t, s, Properties{SubscriptionIdentifier: []uint32{9}}, SubscribeFilter{Filter: "s/#", MaximumQoS: 1})
	plain := joinAs(t, b, "plain", Properties{})
	sub(t, plain, Properties{}, SubscribeFilter{Filter: "s/#"})
	p := joinAs(t, b, "p", Properties{})
	pub(t, p, &Publish{Topic: "s/a", QoS: 1, Payload: []byte("1"),
		Properties: Properties{ContentType: "text/plain", UserProperty: []UserProperty{{"k", "v"}, {"k", "w"}}}})

	// Overlapping subscriptions: one copy, highest QoS, every identifier.
	m := expectPub(t, s, "s/a", "1")
	ids := slices.Clone(m.Properties.SubscriptionIdentifier)
	slices.Sort(ids)
	if m.QoS != 1 || !slices.Equal(ids, []uint32{7, 9}) {
		t.Fatalf("QoS %d ids %v, want QoS 1 ids [7 9]", m.QoS, ids)
	}
	if m.Properties.ContentType != "text/plain" || !slices.Equal(m.Properties.UserProperty, []UserProperty{{"k", "v"}, {"k", "w"}}) {
		t.Fatalf("forwarded properties %+v", m.Properties)
	}
	if m := expectPub(t, plain, "s/a", "1"); len(m.Properties.SubscriptionIdentifier) != 0 {
		t.Fatalf("identifiers %v on a subscription without one", m.Properties.SubscriptionIdentifier)
	}

	// Re-subscribing replaces the options, including dropping the identifier.
	sub(t, s, Properties{}, SubscribeFilter{Filter: "s/+"})
	pub(t, p, msg("s/b", "2"))
	if m := expectPub(t, s, "s/b", "2"); !slices.Equal(m.Properties.SubscriptionIdentifier, []uint32{9}) {
		t.Fatalf("ids %v after re-subscribe, want [9]", m.Properties.SubscriptionIdentifier)
	}
	// A client must not send one on PUBLISH [MQTT-3.3.4-6].
	send(t, p, &Publish{Topic: "s/c", Properties: Properties{SubscriptionIdentifier: []uint32{1}}})
	expectDisconnect(t, p, ProtocolErrorCode)
}

func TestRoute_TopicAlias(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	s := joinAs(t, b, "s", Properties{})
	sub(t, s, Properties{}, SubscribeFilter{Filter: "a/#"})

	p := dialBroker(t, b)
	ack := connect(t, p, &Connect{CleanStart: true, ClientID: "p"})
	if m := ack.Properties.TopicAliasMaximum; m == nil || *m != topicAliasMax {
		t.Fatalf("CONNACK Topic Alias Maximum %v, want %d", m, topicAliasMax)
	}
	one := ptrTo[uint16](1)
	pub(t, p, &Publish{Topic: "a/b", Payload: []byte("1"), Properties: Properties{TopicAlias: one}})
	pub(t, p, &Publish{Payload: []byte("2"), Properties: Properties{TopicAlias: one}})
	pub(t, p, &Publish{Topic: "a/c", Payload: []byte("3"), Properties: Properties{TopicAlias: one}})
	pub(t, p, &Publish{Payload: []byte("4"), Properties: Properties{TopicAlias: one}})
	for _, w := range [][2]string{{"a/b", "1"}, {"a/b", "2"}, {"a/c", "3"}, {"a/c", "4"}} {
		if m := expectPub(t, s, w[0], w[1]); m.Properties.TopicAlias != nil {
			t.Fatal("publisher's Topic Alias forwarded")
		}
	}

	send(t, p, &Publish{Topic: "a/b", Properties: Properties{TopicAlias: ptrTo[uint16](topicAliasMax + 1)}})
	expectDisconnect(t, p, TopicAliasInvalid)

	p = joinAs(t, b, "p", Properties{}) // aliases never carry over [MQTT-3.3.2-7]
	send(t, p, &Publish{Properties: Properties{TopicAlias: one}})
	expectDisconnect(t, p, ProtocolErrorCode)

	p = joinAs(t, b, "p", Properties{})
	p.Write([]byte{0x30, 0x07, 0x00, 0x01, 'a', 0x03, 0x23, 0x00, 0x00}) // Topic Alias 0
	expectDisconnect(t, p, TopicAliasInvalid)
}

// fakeClock offsets timeNow by the returned duration until the test ends.
func fakeClock(t *testing.T) *atomic.Int64 {
	var off atomic.Int64
	timeNow = func() time.Time { return time.Now().Add(time.Duration(off.Load())) }
	t.Cleanup(func() { timeNow = time.Now })
	return &off
}

func TestRoute_MessageExpiry(t *testing.T) {
	clock := fakeClock(t)
	b := startBroker(t, BrokerConfig{})
	s := joinAs(t, b, "s", Properties{ReceiveMaximum: ptrTo[uint16](1)})
	sub(t, s, Properties{}, SubscribeFilter{Filter: "e", MaximumQoS: 1})
	p := joinAs(t, b, "p", Properties{})
	expiring := func(payload string, secs uint32) *Publish {
		return &Publish{Topic: "e", QoS: 1, Payload: []byte(payload), Properties: Properties{MessageExpiryInterval: ptrTo(secs)}}
	}
	pub(t, p, &Publish{Topic: "e", QoS: 1, Payload: []byte("first")})
	pub(t, p, expiring("short", 5))
	pub(t, p, expiring("long", 100))
	first := recvType[*Publish](t, s) // in flight; the others wait for the quota
	if string(first.Payload) != "first" || first.Properties.MessageExpiryInterval != nil {
		t.Fatalf("got %+v", first)
	}
	clock.Store(int64(10 * time.Second))
	ackPub(t, s, first)
	m := expectPub(t, s, "e", "long")
	if e := m.Properties.MessageExpiryInterval; e == nil || *e != 90 {
		t.Fatalf("Message Expiry Interval %v, want 90", e)
	}
	pub(t, p, expiring("fresh", 30))
	if m := expectPub(t, s, "e", "fresh"); *m.Properties.MessageExpiryInterval != 30 {
		t.Fatalf("Message Expiry Interval %d, want 30", *m.Properties.MessageExpiryInterval)
	}
}

func TestRoute_SharedSub(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	type got struct {
		member int
		n      int
		err    error
	}
	ch := make(chan got, 200)
	for i := range 2 {
		nc := joinAs(t, b, "m"+strconv.Itoa(i), Properties{})
		sub(t, nc, Properties{}, SubscribeFilter{Filter: "$share/g/t", MaximumQoS: 1})
		go func() {
			for {
				p, err := ReadPacket(nc, 0)
				if err != nil {
					ch <- got{err: err}
					return
				}
				pp := p.(*Publish)
				WritePacket(nc, &Puback{PacketID: pp.PacketID})
				n, _ := strconv.Atoi(string(pp.Payload))
				ch <- got{member: i, n: n}
			}
		}()
	}
	p := joinAs(t, b, "p", Properties{})
	for i := range 100 {
		pub(t, p, &Publish{Topic: "t", QoS: 1, PacketID: uint16(i + 1), Payload: []byte(strconv.Itoa(i))})
	}
	seen := map[int]bool{}
	var per [2]int
	for range 100 {
		g := <-ch
		if g.err != nil {
			t.Fatalf("member read: %v", g.err)
		}
		if seen[g.n] {
			t.Fatalf("message %d delivered twice", g.n)
		}
		seen[g.n] = true
		per[g.member]++
	}
	if per[0] == 0 || per[1] == 0 {
		t.Fatalf("deliveries per member %v, want both > 0", per)
	}
}

func TestRoute_ReceiveMaximum(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	s := joinAs(t, b, "s", Properties{ReceiveMaximum: ptrTo[uint16](2)})
	sub(t, s, Properties{}, SubscribeFilter{Filter: "q", MaximumQoS: 1})
	p := joinAs(t, b, "p", Properties{})
	for i := range 10 {
		pub(t, p, &Publish{Topic: "q", QoS: 1, Payload: []byte(strconv.Itoa(i))})
	}
	pub(t, p, msg("q", "qos0")) // QoS 0 is not limited by the quota [MQTT-4.9.0-2]
	var held []*Publish
	for range 2 {
		held = append(held, recvType[*Publish](t, s))
	}
	if m := recvType[*Publish](t, s); m.QoS != 0 {
		t.Fatalf("third QoS 1 message %q sent with 2 unacknowledged", m.Payload)
	}
	for i := range 10 {
		if want := strconv.Itoa(i); string(held[0].Payload) != want {
			t.Fatalf("got %q, want %q", held[0].Payload, want)
		}
		ackPub(t, s, held[0])
		held = held[1:]
		if i < 8 {
			held = append(held, recvType[*Publish](t, s))
		}
	}

	// Inbound: our advertised Receive Maximum is enforced [MQTT-3.3.4-7].
	q := dialBroker(t, b)
	ack := connect(t, q, &Connect{CleanStart: true, ClientID: "q"})
	if r := ack.Properties.ReceiveMaximum; r == nil || *r != brokerReceiveMax {
		t.Fatalf("CONNACK Receive Maximum %v, want %d", r, brokerReceiveMax)
	}
	for i := range brokerReceiveMax {
		send(t, q, &Publish{Topic: "in", QoS: 2, PacketID: uint16(i + 1)})
	}
	for range brokerReceiveMax {
		recvType[*Pubrec](t, q)
	}
	send(t, q, &Publish{Topic: "in", QoS: 1, PacketID: 1000})
	expectDisconnect(t, q, ReceiveMaximumExceeded)
}

func TestRoute_SlowSubscriber(t *testing.T) {
	b := startBroker(t, BrokerConfig{MaxQueued: 10})
	slow := joinAs(t, b, "slow", Properties{})
	sub(t, slow, Properties{}, SubscribeFilter{Filter: "t/#", MaximumQoS: 1})
	fast := joinAs(t, b, "fast", Properties{})
	sub(t, fast, Properties{}, SubscribeFilter{Filter: "t/1", MaximumQoS: 1})

	// fast acks everything and reports the QoS 1 messages it received.
	fastGot := make(chan string, 1000)
	go func() {
		defer close(fastGot)
		for {
			p, err := ReadPacket(fast, 0)
			if err != nil {
				return
			}
			pp := p.(*Publish)
			WritePacket(fast, &Puback{PacketID: pp.PacketID})
			fastGot <- string(pp.Payload)
		}
	}()

	p := joinAs(t, b, "p", Properties{})
	p.SetDeadline(time.Now().Add(20 * time.Second))
	big := make([]byte, 64<<10)
	const flood = 200 // 12.8 MB of QoS 0: more than the kernel buffers hold
	for range flood {
		pub(t, p, &Publish{Topic: "t/0", Payload: big})
	}
	for i := range 1000 {
		pub(t, p, &Publish{Topic: "t/1", QoS: 1, PacketID: uint16(i%60000 + 1), Payload: []byte(strconv.Itoa(i))})
	}
	for i := range 1000 {
		select {
		case got, ok := <-fastGot:
			if want := strconv.Itoa(i); !ok || got != want {
				t.Fatalf("fast subscriber got %q (open %v), want %q", got, ok, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("fast subscriber stalled after %d messages", i)
		}
	}

	b.mu.Lock()
	s := b.conns["slow"].sess
	b.mu.Unlock()
	s.mu.Lock()
	pending, dropped := len(s.pending), s.dropped
	s.mu.Unlock()
	if dropped == 0 || pending < 1000-10 {
		t.Fatalf("slow subscriber: %d QoS 1 held, %d QoS 0 dropped; want ≥ 990 held and some dropped", pending, dropped)
	}

	// Once it reads again, every QoS 1 message arrives in order; QoS 0 was lost.
	slow.SetDeadline(time.Now().Add(20 * time.Second))
	var qos0, next int
	for next < 1000 {
		m := recvPub(t, slow)
		if m.QoS == 0 {
			qos0++
			continue
		}
		if want := strconv.Itoa(next); string(m.Payload) != want {
			t.Fatalf("slow subscriber got %q, want %q", m.Payload, want)
		}
		next++
	}
	if qos0 >= flood {
		t.Fatalf("slow subscriber got all %d QoS 0 messages", qos0)
	}
}

func TestRoute_ACL(t *testing.T) {
	b := startBroker(t, BrokerConfig{Users: []User{
		{Username: "r", Password: "pw", Rules: []ACLRule{{Filter: "a/+", Read: true}}},
		{Username: "w", Password: "pw", Rules: []ACLRule{{Filter: "a/#", Write: true}}},
	}})
	login := func(user string) net.Conn {
		nc := dialBroker(t, b)
		if ack := connect(t, nc, &Connect{CleanStart: true, ClientID: user, UsernameFlag: true, Username: user, PasswordFlag: true, Password: []byte("pw")}); ack.ReasonCode != Success {
			t.Fatalf("CONNACK 0x%02X", byte(ack.ReasonCode))
		}
		return nc
	}
	r := login("r")
	if codes := sub(t, r, Properties{}, SubscribeFilter{Filter: "a/#"}); codes[0] != GrantedQoS0 {
		t.Fatalf("SUBACK 0x%02X", byte(codes[0]))
	}
	w := login("w")
	pub(t, w, msg("a/b/c", "denied by read rule")) // read permission is per delivered topic
	for q := byte(1); q <= 2; q++ {
		if code := pub(t, w, &Publish{Topic: "x", QoS: q}); code != NotAuthorized {
			t.Fatalf("QoS %d publish without write permission: 0x%02X, want 0x87", q, byte(code))
		}
	}
	pub(t, w, msg("x", "dropped"))
	if code := pub(t, w, &Publish{Topic: "$x", QoS: 1}); code != TopicNameInvalid {
		t.Fatalf("publish to $ topic: 0x%02X, want 0x90", byte(code))
	}
	pub(t, w, msg("a/b", "ok"))
	expectPub(t, r, "a/b", "ok")
}

func TestRoute_ClientMaximumPacketSize(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	s := joinAs(t, b, "s", Properties{MaximumPacketSize: ptrTo[uint32](64)})
	sub(t, s, Properties{}, SubscribeFilter{Filter: "m", MaximumQoS: 1})
	p := joinAs(t, b, "p", Properties{})
	pub(t, p, &Publish{Topic: "m", QoS: 1, Payload: make([]byte, 100)})
	pub(t, p, &Publish{Topic: "m", QoS: 1, Payload: []byte("small")})
	expectPub(t, s, "m", "small")
}

func TestRoute_TakeoverKeepsNewSubscriptions(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	old := joinAs(t, b, "dup", Properties{})
	sub(t, old, Properties{}, SubscribeFilter{Filter: "k"})
	b.mu.Lock()
	oldConn := b.conns["dup"]
	b.mu.Unlock()
	nc := joinAs(t, b, "dup", Properties{})
	sub(t, nc, Properties{}, SubscribeFilter{Filter: "k"})
	expectDisconnect(t, old, SessionTakenOver)
	// A packet the old connection was still handling must not touch the new
	// session's subscriptions, which share its Client ID.
	oldConn.subscribe(&Subscribe{Filters: []SubscribeFilter{{Filter: "k", NoLocal: true}}})
	oldConn.unsubscribe(&Unsubscribe{Filters: []string{"k"}})
	p := joinAs(t, b, "p", Properties{})
	for i := range 3 {
		pub(t, p, msg("k", fmt.Sprint(i)))
		expectPub(t, nc, "k", fmt.Sprint(i))
	}
}

func TestRoute_HeldLimitDisconnects(t *testing.T) {
	// Held budget: heldPerMaxPacket × 64 KiB = 1 MiB of unacknowledged messages.
	b := startBroker(t, BrokerConfig{MaxPacketSize: 64 << 10})
	greedy := joinAs(t, b, "greedy", Properties{}) // reads but never acks
	sub(t, greedy, Properties{}, SubscribeFilter{Filter: "h", MaximumQoS: 1})
	good := joinAs(t, b, "good", Properties{})
	sub(t, good, Properties{}, SubscribeFilter{Filter: "h", MaximumQoS: 1})
	goodGot := make(chan byte, 100)
	go func() { // acks as it reads
		for {
			pk, err := ReadPacket(good, 0)
			if err != nil {
				close(goodGot)
				return
			}
			m := pk.(*Publish)
			WritePacket(good, &Puback{PacketID: m.PacketID})
			goodGot <- m.Payload[0]
		}
	}()
	p := joinAs(t, b, "p", Properties{})
	payload := make([]byte, 60000)
	const n = 20
	for i := range n {
		payload[0] = byte(i)
		pub(t, p, &Publish{Topic: "h", QoS: 1, Payload: bytes.Clone(payload)})
	}
	got := 0
	for {
		pk := recv(t, greedy)
		if _, ok := pk.(*Publish); ok {
			got++
			continue
		}
		if d, ok := pk.(*Disconnect); !ok || d.ReasonCode != QuotaExceeded {
			t.Fatalf("got %#v after %d messages, want DISCONNECT 0x97", pk, got)
		}
		break
	}
	// Packets still queued behind the DISCONNECT are not written, so fewer may arrive.
	if limit := heldPerMaxPacket * (64 << 10) / 60001; got == 0 || got > limit {
		t.Fatalf("greedy got %d messages before 0x97, want 1..%d", got, limit)
	}
	for i := range n {
		if m, ok := <-goodGot; !ok || m != byte(i) {
			t.Fatalf("good subscriber got message %d (open %v), want %d", m, ok, i)
		}
	}
}

func TestRoute_SharedSubSkipsRefusingMember(t *testing.T) {
	b := startBroker(t, BrokerConfig{ACL: func(clientID, username, topic string, write bool) bool {
		return write || clientID != "m0" || topic != "t/secret" // m0 may subscribe to t/+ but not read t/secret
	}})
	m0 := joinAs(t, b, "m0", Properties{})
	sub(t, m0, Properties{}, SubscribeFilter{Filter: "$share/g/t/+"})
	m1 := joinAs(t, b, "m1", Properties{})
	sub(t, m1, Properties{}, SubscribeFilter{Filter: "$share/g/t/+"})
	p := joinAs(t, b, "p", Properties{})
	for i := range 4 {
		pub(t, p, msg("t/secret", strconv.Itoa(i)))
	}
	for i := range 4 {
		expectPub(t, m1, "t/secret", strconv.Itoa(i))
	}
}

func TestRoute_ACLRunsUnlocked(t *testing.T) {
	sysInterval = time.Hour // $SYS routing would hold routeMu concurrently
	t.Cleanup(func() { sysInterval = 10 * time.Second })
	var b *Broker
	var calls, locked atomic.Int32
	b = startBroker(t, BrokerConfig{ACL: func(clientID, username, topic string, write bool) bool {
		calls.Add(1)
		// No other client is active while this test's ACL runs, so a held lock is ours.
		if !b.routeMu.TryLock() {
			locked.Add(1)
			return true
		}
		b.routeMu.Unlock()
		b.mu.Lock()
		c := b.conns[clientID]
		b.mu.Unlock()
		if c != nil && c.sess != nil {
			if !c.sess.mu.TryLock() {
				locked.Add(1)
				return true
			}
			c.sess.mu.Unlock()
		}
		return true
	}})
	waitFor(t, "the first $SYS round", func() bool {
		b.routeMu.Lock()
		defer b.routeMu.Unlock()
		return b.retained["$SYS/broker/messages/sent"] != nil // the last of the round
	})
	p := joinAs(t, b, "p", Properties{})
	pub(t, p, &Publish{Topic: "l/r", QoS: 1, Retain: true, Payload: []byte("r")})
	s := joinAs(t, b, "s", Properties{})
	sub(t, s, Properties{}, SubscribeFilter{Filter: "l/#", MaximumQoS: 1}, SubscribeFilter{Filter: "$share/g/l/#"})
	expectPub(t, s, "l/r", "r") // retained, read check
	// The TryLocks can't tell whose lock is held: let s's read loop finish
	// handling that PUBACK (session.mu) before p's publish runs ACL calls.
	send(t, s, &Pingreq{})
	recvType[*Pingresp](t, s)
	// Its ACL calls are done once acked; then read the copy and the shared copy.
	pub(t, p, &Publish{Topic: "l/x", QoS: 1, Payload: []byte("x")})
	for range 2 {
		if x := recvPub(t, s); x.Topic != "l/x" {
			t.Fatalf("got %q, want l/x", x.Topic)
		}
	}
	if calls.Load() == 0 || locked.Load() != 0 {
		t.Fatalf("%d of %d ACL calls ran under routeMu or session.mu", locked.Load(), calls.Load())
	}
}

func TestRoute_HeldLimitCountsProperties(t *testing.T) {
	// 1 MiB budget; each message is ~50 kB of User Property and a 1-byte payload.
	b := startBroker(t, BrokerConfig{MaxPacketSize: 64 << 10})
	greedy := joinAs(t, b, "greedy", Properties{}) // reads but never acks
	sub(t, greedy, Properties{}, SubscribeFilter{Filter: "h", MaximumQoS: 1})
	p := joinAs(t, b, "p", Properties{})
	big := strings.Repeat("x", 50000)
	for range 40 {
		pub(t, p, &Publish{Topic: "h", QoS: 1, Payload: []byte{1}, Properties: Properties{UserProperty: []UserProperty{{"k", big}}}})
	}
	for got := 0; ; got++ {
		switch pk := recv(t, greedy).(type) {
		case *Publish:
			continue
		case *Disconnect:
			if pk.ReasonCode != QuotaExceeded || got > 21 {
				t.Fatalf("DISCONNECT 0x%02X after %d messages, want 0x97 within the 1 MiB budget", byte(pk.ReasonCode), got)
			}
			return
		default:
			t.Fatalf("got %#v", pk)
		}
	}
}

// Final review #2: one SUBSCRIBE can't multiply the retained store. Repeated
// filters count once (the last wins) and many distinct filters cost one pass
// over the retained messages, not one each.
func TestRoute_SubscribeAmplificationBounded(t *testing.T) {
	var reads atomic.Int64
	b := startBroker(t, BrokerConfig{ACL: func(_, _, topic string, write bool) bool {
		if !write && strings.HasPrefix(topic, "r/") {
			return reads.Add(1) <= 10000 // one call per delivery queued; deny beyond, so a regression stays cheap
		}
		return true
	}})
	const n = 5000
	for i := range n {
		b.Publish(context.Background(), "r/"+strconv.Itoa(i), []byte("x"), 0, true)
	}
	c := joinAs(t, b, "c", Properties{})
	same := make([]SubscribeFilter, 4000)
	for i := range same {
		same[i] = SubscribeFilter{Filter: "#"}
	}
	start := time.Now()
	sub(t, c, Properties{}, same...)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("SUBACK after %v", d)
	} else {
		t.Logf("SUBACK for 4000 copies of # over %d retained after %v", n, d)
	}
	waitFor(t, "retained deliveries", func() bool { return reads.Load() >= n })
	time.Sleep(50 * time.Millisecond)
	if got := reads.Load(); got != n {
		t.Fatalf("%d retained deliveries queued for 4000 copies of #, want %d", got, n)
	}

	distinct := make([]SubscribeFilter, 4000)
	for i := range distinct {
		distinct[i] = SubscribeFilter{Filter: "x/" + strconv.Itoa(i) + "/#"}
	}
	start = time.Now()
	c2 := joinAs(t, b, "c2", Properties{})
	sub(t, c2, Properties{}, distinct...)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("SUBACK for 4000 distinct filters after %v", d)
	} else {
		t.Logf("SUBACK for 4000 distinct filters after %v", d)
	}
}

// Final review #4: retained QoS 0 replay is paced as the client reads, not
// cut at the socket queue's MaxQueued; a live QoS 0 message queues behind it.
func TestRoute_RetainedReplayPaced(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	const n = 5000
	for i := range n {
		b.Publish(context.Background(), "r/"+strconv.Itoa(i), []byte("old"), 0, true)
	}
	c := joinAs(t, b, "c", Properties{})
	sub(t, c, Properties{}, SubscribeFilter{Filter: "r/#"})
	time.Sleep(50 * time.Millisecond) // the client isn't reading yet: most of the replay waits
	b.Publish(context.Background(), "r/7", []byte("new"), 0, false)
	c.SetDeadline(time.Now().Add(20 * time.Second))
	seen := map[string]bool{}
	for len(seen) < n || !seen["new"] {
		p := recvType[*Publish](t, c)
		if string(p.Payload) == "new" {
			if !seen["r/7"] {
				t.Fatal("live message overtook its retained copy")
			}
			seen["new"] = true
			continue
		}
		seen[p.Topic] = true
	}
}

// Final review #2: over MaxRetained a new retained topic is not stored (but
// still routed live, logged once); replacing or clearing a stored one works.
func TestBroker_MaxRetained(t *testing.T) {
	l := &countLogger{t: t}
	b, err := NewBroker(BrokerConfig{Listen: "127.0.0.1:0", MaxRetained: 6, Logger: l}) // 4 $SYS + 2
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	retained := func() int {
		b.routeMu.Lock()
		defer b.routeMu.Unlock()
		return len(b.retained)
	}
	waitFor(t, "$SYS", func() bool { return retained() == 4 })
	live := joinAs(t, b, "live", Properties{})
	sub(t, live, Properties{}, SubscribeFilter{Filter: "r/#"})
	ctx := context.Background()
	for _, topic := range []string{"r/a", "r/b", "r/c", "r/d"} {
		b.Publish(ctx, topic, []byte("1"), 0, true)
		expectPub(t, live, topic, "1") // routed live either way
	}
	b.Publish(ctx, "r/a", []byte("2"), 0, true) // replacing at the cap works
	expectPub(t, live, "r/a", "2")
	if n := retained(); n != 6 {
		t.Fatalf("%d retained, want 6", n)
	}
	c := joinAs(t, b, "c", Properties{})
	sub(t, c, Properties{}, SubscribeFilter{Filter: "r/#"})
	got := map[string]string{}
	for range 2 {
		p := recvPub(t, c)
		got[p.Topic] = string(p.Payload)
	}
	if got["r/a"] != "2" || got["r/b"] != "1" {
		t.Fatalf("retained = %v, want r/a=2 r/b=1", got)
	}
	if n := l.retained.Load(); n != 1 {
		t.Fatalf("MaxRetained logged %d times, want once", n)
	}
	b.Publish(ctx, "r/b", nil, 0, true) // clearing frees a slot
	b.Publish(ctx, "r/e", []byte("1"), 0, true)
	b.routeMu.Lock()
	_, ok := b.retained["r/e"]
	b.routeMu.Unlock()
	if !ok {
		t.Fatal("r/e not stored after r/b was cleared")
	}
}

// Final review #2: over MaxSessions a new persistent session is refused with
// 0x97; resuming one, or a clean session, still connects.
func TestBroker_MaxSessions(t *testing.T) {
	b := startBroker(t, BrokerConfig{MaxSessions: 2})
	for _, id := range []string{"p1", "p2"} {
		nc, _ := joinSession(t, b, id, true, 60)
		nc.Close()
		waitFor(t, id+" offline", offline(b, id))
	}
	nc := dialBroker(t, b)
	if ack := connect(t, nc, &Connect{CleanStart: true, ClientID: "p3", Properties: expiryProps(60)}); ack.ReasonCode != QuotaExceeded {
		t.Fatalf("CONNACK 0x%02X, want 0x97", byte(ack.ReasonCode))
	}
	if _, ack := joinSession(t, b, "p1", false, 60); !ack.SessionPresent {
		t.Fatal("resume: no session present")
	}
	joinSession(t, b, "clean", true, 0)
}

// A client that doesn't read stalls the replay in the backlog: a live QoS 0
// message waits behind it, and retained messages past the session's limits
// are dropped and logged once, without disconnecting the client.
func TestRoute_RetainedReplayBacklog(t *testing.T) {
	log := &dispatchTestLog{}
	b, err := NewBroker(BrokerConfig{Listen: "127.0.0.1:0", MaxQueued: 10, Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	ctx := context.Background()
	big := make([]byte, 64<<10)
	const n = 300 // 19 MiB: more than the session's 16 MiB and the kernel buffers
	for i := range n {
		b.Publish(ctx, "r/"+strconv.Itoa(i), big, 0, true)
	}
	c := joinAs(t, b, "c", Properties{})
	sub(t, c, Properties{}, SubscribeFilter{Filter: "r/#"})
	s := sessionOf(b, "c")
	backlog := func() int {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.backlog)
	}
	waitFor(t, "a backlog", func() bool { return backlog() > 0 })
	b.Publish(ctx, "r/live", []byte("live"), 0, false)
	c.SetDeadline(time.Now().Add(20 * time.Second))
	retained := 0
	for {
		p := recvType[*Publish](t, c)
		if p.Topic == "r/live" {
			break
		}
		if !p.Retain {
			t.Fatalf("unexpected %q", p.Topic)
		}
		retained++
	}
	if backlog() != 0 {
		t.Fatal("live message overtook the backlog")
	}
	if retained >= n || retained < n*3/4 {
		t.Fatalf("%d retained received, want the 16 MiB budget's worth of %d", retained, n)
	}
	if got := log.count("not all sent"); got != 1 {
		t.Fatalf("budget stop logged %d times, want once: %q", got, log.lines)
	}
	send(t, c, &Pingreq{}) // still connected: no 0x97
	recvType[*Pingresp](t, c)
}
