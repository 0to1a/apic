package mqtt

import (
	"fmt"
	"net"
	"testing"
	"time"
)

// shortIntervals makes one second of Session Expiry and Will Delay last d
// until the test ends. Call it before startBroker, so the broker is closed
// before the unit is restored.
func shortIntervals(t *testing.T, d time.Duration) {
	intervalUnit = d
	t.Cleanup(func() { intervalUnit = time.Second })
}

func expiryProps(seconds uint32) Properties { return Properties{SessionExpiryInterval: &seconds} }

// joinSession connects id with the given Clean Start and Session Expiry and
// returns the connection and its CONNACK.
func joinSession(t *testing.T, b *Broker, id string, clean bool, expiry uint32) (net.Conn, *Connack) {
	t.Helper()
	nc := dialBroker(t, b)
	ack := connect(t, nc, &Connect{CleanStart: clean, ClientID: id, Properties: expiryProps(expiry)})
	if ack.ReasonCode != Success {
		t.Fatalf("CONNACK 0x%02X, want success", byte(ack.ReasonCode))
	}
	return nc, ack
}

// waitFor polls cond until it holds, failing the test after 5s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// offline reports whether the broker has detached id's connection.
func offline(b *Broker, id string) func() bool {
	return func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		_, on := b.conns[id]
		return !on
	}
}

func TestSession_Resume(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	s, ack := joinSession(t, b, "s", true, 60)
	if ack.SessionPresent {
		t.Fatal("Session Present on a clean start")
	}
	sub(t, s, Properties{}, SubscribeFilter{Filter: "r/#", MaximumQoS: 2})
	p := joinAs(t, b, "p", Properties{})
	pub(t, p, &Publish{Topic: "r/1", QoS: 1, Payload: []byte("a")})
	pub(t, p, &Publish{Topic: "r/2", QoS: 2, Payload: []byte("b")})
	pub(t, p, &Publish{Topic: "r/3", QoS: 2, Payload: []byte("c")})
	a := recvType[*Publish](t, s) // never acked
	rel := recvType[*Publish](t, s)
	c := recvType[*Publish](t, s)               // never acked
	send(t, s, &Pubrec{PacketID: rel.PacketID}) // released: PUBCOMP never sent
	recvType[*Pubrel](t, s)
	s.Close()
	waitFor(t, "s to go offline", offline(b, "s"))

	pub(t, p, &Publish{Topic: "r/0", Payload: []byte("qos0")})      // QoS 0 is not queued offline
	pub(t, p, &Publish{Topic: "r/4", QoS: 1, Payload: []byte("d")}) // while away; its PUBACK means r/0 was routed too

	s, ack = joinSession(t, b, "s", false, 60)
	if !ack.SessionPresent {
		t.Fatal("Session Present 0 on resume")
	}
	// In-flight first, in original order: unacked PUBLISH with DUP, PUBREL
	// for the released one, then what was queued while away.
	for _, want := range []*Publish{a, c} {
		if want == c {
			if r := recvType[*Pubrel](t, s); r.PacketID != rel.PacketID {
				t.Fatalf("PUBREL id %d, want %d", r.PacketID, rel.PacketID)
			}
		}
		got := recvType[*Publish](t, s)
		if !got.Dup || got.PacketID != want.PacketID || string(got.Payload) != string(want.Payload) {
			t.Fatalf("resent %+v, want DUP of %+v", got, want)
		}
	}
	d := recvType[*Publish](t, s)
	if d.Dup || string(d.Payload) != "d" {
		t.Fatalf("queued message %+v, want new %q", d, "d")
	}
	send(t, s, &Puback{PacketID: a.PacketID})
	send(t, s, &Pubcomp{PacketID: rel.PacketID})
	ackPub(t, s, c)
	ackPub(t, s, d)

	pub(t, p, msg("r/5", "live"))
	expectPub(t, s, "r/5", "live")

	// Clean Start 1 discards the session.
	s.Close()
	waitFor(t, "s to go offline", offline(b, "s"))
	if _, ack = joinSession(t, b, "s", true, 60); ack.SessionPresent {
		t.Fatal("Session Present on a clean start over an existing session")
	}
}

func TestSession_Expiry(t *testing.T) {
	shortIntervals(t, 100*time.Millisecond)
	b := startBroker(t, BrokerConfig{})

	s, _ := joinSession(t, b, "e", true, 1)
	send(t, s, &Disconnect{})
	expectClosed(t, s)
	waitFor(t, "e to expire", func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.sessions["e"] == nil
	})
	if _, ack := joinSession(t, b, "e", false, 1); ack.SessionPresent {
		t.Fatal("Session Present after the session expired")
	}

	// Expiry 0: the session ends with the connection.
	z, _ := joinSession(t, b, "z", true, 0)
	z.Close()
	waitFor(t, "z to go offline", offline(b, "z"))
	if _, ack := joinSession(t, b, "z", false, 0); ack.SessionPresent {
		t.Fatal("Session Present for an expiry-0 session")
	}

	// DISCONNECT may shorten the interval to 0.
	k, _ := joinSession(t, b, "k", true, 60)
	send(t, k, &Disconnect{Properties: expiryProps(0)})
	expectClosed(t, k)
	waitFor(t, "k to go offline", offline(b, "k"))
	if _, ack := joinSession(t, b, "k", false, 0); ack.SessionPresent {
		t.Fatal("Session Present after DISCONNECT set expiry 0")
	}
}

func TestSession_OfflineQueueDropsOldest(t *testing.T) {
	b := startBroker(t, BrokerConfig{MaxQueued: 1}) // count cap: heldPerQueued × 1 = 100
	s, _ := joinSession(t, b, "q", true, 60)
	sub(t, s, Properties{}, SubscribeFilter{Filter: "q", MaximumQoS: 1})
	s.Close()
	waitFor(t, "q to go offline", offline(b, "q"))
	p := joinAs(t, b, "p", Properties{})
	for i := range 105 {
		pub(t, p, &Publish{Topic: "q", QoS: 1, Payload: []byte(fmt.Sprint(i))})
	}
	s, _ = joinSession(t, b, "q", false, 60)
	for i := 5; i < 105; i++ {
		expectPub(t, s, "q", fmt.Sprint(i))
	}
	pub(t, p, msg("q", "live"))
	expectPub(t, s, "q", "live")
}

func TestSession_SharedSkipsOffline(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	gone, _ := joinSession(t, b, "m0", true, 60)
	sub(t, gone, Properties{}, SubscribeFilter{Filter: "$share/g/t", MaximumQoS: 1})
	gone.Close()
	waitFor(t, "m0 to go offline", offline(b, "m0"))
	m1 := joinAs(t, b, "m1", Properties{})
	sub(t, m1, Properties{}, SubscribeFilter{Filter: "$share/g/t", MaximumQoS: 1})
	p := joinAs(t, b, "p", Properties{})
	for i := range 4 {
		pub(t, p, &Publish{Topic: "t", QoS: 1, Payload: []byte(fmt.Sprint(i))})
		expectPub(t, m1, "t", fmt.Sprint(i))
	}
}

func TestSession_TakeoverResumeGuard(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	old, _ := joinSession(t, b, "dup", true, 60)
	sub(t, old, Properties{}, SubscribeFilter{Filter: "k"})
	b.mu.Lock()
	oldConn := b.conns["dup"]
	b.mu.Unlock()
	nc, ack := joinSession(t, b, "dup", false, 60)
	if !ack.SessionPresent {
		t.Fatal("Session Present 0 on takeover resume")
	}
	expectDisconnect(t, old, SessionTakenOver)
	// Packets the old connection was still handling must not touch the
	// session the new connection now owns.
	oldConn.subscribe(&Subscribe{Filters: []SubscribeFilter{{Filter: "x"}}})
	oldConn.unsubscribe(&Unsubscribe{Filters: []string{"k"}})
	p := joinAs(t, b, "p", Properties{})
	pub(t, p, msg("x", "no"))
	pub(t, p, msg("k", "yes"))
	expectPub(t, nc, "k", "yes")
}

func TestSession_ResendWithinQuota(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	s, _ := joinSession(t, b, "s", true, 60)
	sub(t, s, Properties{}, SubscribeFilter{Filter: "t", MaximumQoS: 1})
	p := joinAs(t, b, "p", Properties{})
	pub(t, p, &Publish{Topic: "t", QoS: 1, Payload: []byte("1")})
	pub(t, p, &Publish{Topic: "t", QoS: 1, Payload: []byte("2")})
	first, second := recvType[*Publish](t, s), recvType[*Publish](t, s) // never acked
	s.Close()
	waitFor(t, "s to go offline", offline(b, "s"))
	pub(t, p, &Publish{Topic: "t", QoS: 1, Payload: []byte("3")})

	// Receive Maximum 1: one resend at a time, in order, then the queued one.
	s = dialBroker(t, b)
	rm := uint16(1)
	props := expiryProps(60)
	props.ReceiveMaximum = &rm
	if ack := connect(t, s, &Connect{ClientID: "s", Properties: props}); !ack.SessionPresent {
		t.Fatal("Session Present 0 on resume")
	}
	for _, want := range []*Publish{first, second} {
		got := recvType[*Publish](t, s)
		send(t, s, &Pingreq{}) // nothing else may come before this ack frees the quota
		recvType[*Pingresp](t, s)
		ackPub(t, s, got)
		if !got.Dup || got.PacketID != want.PacketID || string(got.Payload) != string(want.Payload) {
			t.Fatalf("resent %+v, want DUP of %+v", got, want)
		}
	}
	if got := expectPub(t, s, "t", "3"); got.Dup {
		t.Fatalf("queued message %+v sent with DUP", got)
	}
}

func TestSession_ResendSkipsOversized(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	s, _ := joinSession(t, b, "s", true, 60)
	sub(t, s, Properties{}, SubscribeFilter{Filter: "t", MaximumQoS: 1})
	p := joinAs(t, b, "p", Properties{})
	pub(t, p, &Publish{Topic: "t", QoS: 1, Payload: make([]byte, 500)})
	pub(t, p, &Publish{Topic: "t", QoS: 1, Payload: []byte("small")})
	recvType[*Publish](t, s) // both never acked
	recvType[*Publish](t, s)
	s.Close()
	waitFor(t, "s to go offline", offline(b, "s"))

	// Reconnecting with a smaller Maximum Packet Size: the large one counts
	// as delivered [MQTT-3.1.2-24/25], the small one is resent.
	s = dialBroker(t, b)
	limit := uint32(100)
	props := expiryProps(60)
	props.MaximumPacketSize = &limit
	if ack := connect(t, s, &Connect{ClientID: "s", Properties: props}); !ack.SessionPresent {
		t.Fatal("Session Present 0 on resume")
	}
	if got := expectPub(t, s, "t", "small"); !got.Dup {
		t.Fatalf("%+v not resent with DUP", got)
	}
}
