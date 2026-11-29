package mqtt

import (
	"context"
	"fmt"
	"testing"
	"time"
)

var _ Conn = (*Broker)(nil)

// collect returns a Handler that sends every message to the returned channel.
func collect() (Handler, chan *Message) {
	ch := make(chan *Message, 256)
	return func(_ context.Context, m *Message) error { ch <- m; return nil }, ch
}

func expectLocal(t *testing.T, ch chan *Message, topic, payload string) *Message {
	t.Helper()
	select {
	case m := <-ch:
		if m.Topic != topic || string(m.Payload) != payload {
			t.Fatalf("handler got %q %q, want %q %q", m.Topic, m.Payload, topic, payload)
		}
		return m
	case <-time.After(5 * time.Second):
		t.Fatalf("handler never got %q", topic)
		return nil
	}
}

func TestLocal_PublishSubscribe(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	ctx := context.Background()
	release, started := make(chan struct{}), make(chan struct{})
	h, got := collect()
	if err := b.Subscribe(ctx, "l/#", 1, func(ctx context.Context, m *Message) error {
		if m.Topic == "l/block" {
			close(started)
			<-release
		}
		return h(ctx, m)
	}); err != nil {
		t.Fatal(err)
	}

	// b.Publish reaches network subscribers and local handlers.
	s := joinAs(t, b, "s", Properties{})
	sub(t, s, Properties{}, SubscribeFilter{Filter: "n/#", MaximumQoS: 1})
	if err := b.Publish(ctx, "n/x", []byte("hi"), 1, false); err != nil {
		t.Fatal(err)
	}
	if p := expectPub(t, s, "n/x", "hi"); p.QoS != 1 {
		t.Fatalf("QoS %d, want 1", p.QoS)
	}
	if err := b.Publish(ctx, "l/self", []byte("me"), 0, false); err != nil {
		t.Fatal(err)
	}
	expectLocal(t, got, "l/self", "me")

	// Network publishes reach the handler, QoS = min(publish, subscribe).
	p := joinAs(t, b, "p", Properties{})
	if code := pub(t, p, &Publish{Topic: "l/a", QoS: 2, Payload: []byte("x")}); code != Success {
		t.Fatalf("PUBREC 0x%02X", byte(code))
	}
	if m := expectLocal(t, got, "l/a", "x"); m.QoS != 1 {
		t.Fatalf("QoS %d, want 1", m.QoS)
	}

	// The QoS 1 PUBACK waits for the handler (R5): PINGRESP overtakes it.
	send(t, p, &Publish{Topic: "l/block", QoS: 1, PacketID: 7, Payload: []byte("y")})
	<-started
	send(t, p, &Pingreq{})
	recvType[*Pingresp](t, p)
	close(release)
	if a := recvType[*Puback](t, p); a.PacketID != 7 || a.ReasonCode != Success {
		t.Fatalf("PUBACK %+v", a)
	}
	expectLocal(t, got, "l/block", "y")

	// Retained messages reach a new subscription.
	if err := b.Publish(ctx, "r/1", []byte("kept"), 1, true); err != nil {
		t.Fatal(err)
	}
	h2, got2 := collect()
	if err := b.Subscribe(ctx, "r/+", 0, h2); err != nil {
		t.Fatal(err)
	}
	if m := expectLocal(t, got2, "r/1", "kept"); !m.Retain || m.QoS != 0 {
		t.Fatalf("retained %+v, want Retain, QoS 0", m)
	}

	for _, bad := range []string{"a/#/b", "$share/g/a", ""} {
		if err := b.Subscribe(ctx, bad, 0, h); err == nil {
			t.Fatalf("Subscribe(%q) accepted", bad)
		}
	}
	if err := b.Publish(ctx, "a/+", nil, 0, false); err == nil {
		t.Fatal("Publish to a wildcard topic accepted")
	}
	if err := b.Publish(ctx, "a", nil, 3, false); err == nil {
		t.Fatal("Publish with QoS 3 accepted")
	}
}

func TestLocal_AckOrder(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	release := make(chan struct{})
	b.Subscribe(context.Background(), "slow", 1, func(context.Context, *Message) error { <-release; return nil })
	p := joinAs(t, b, "p", Properties{})
	send(t, p, &Publish{Topic: "slow", QoS: 1, PacketID: 1})
	send(t, p, &Publish{Topic: "nobody", QoS: 1, PacketID: 2}) // no handler, but must not overtake 1 [MQTT-4.6.0-2]
	send(t, p, &Pingreq{})
	recvType[*Pingresp](t, p)
	close(release)
	for _, id := range []uint16{1, 2} {
		if a := recvType[*Puback](t, p); a.PacketID != id {
			t.Fatalf("PUBACK %d, want %d", a.PacketID, id)
		}
	}
}

func TestLocal_ReentrantHandler(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	ctx := context.Background()
	h, got := collect()
	b.Subscribe(ctx, "resp", 1, h)
	if err := b.Subscribe(ctx, "req", 1, func(ctx context.Context, m *Message) error {
		if err := b.Subscribe(ctx, "other", 0, h); err != nil {
			return err
		}
		return b.Publish(ctx, "resp", m.Payload, 1, false)
	}); err != nil {
		t.Fatal(err)
	}
	s := joinAs(t, b, "s", Properties{})
	sub(t, s, Properties{}, SubscribeFilter{Filter: "resp", MaximumQoS: 1})
	p := joinAs(t, b, "p", Properties{})
	for i := range 3 {
		pub(t, p, &Publish{Topic: "req", QoS: 1, Payload: []byte(fmt.Sprint(i))})
		expectPub(t, s, "resp", fmt.Sprint(i))
		expectLocal(t, got, "resp", fmt.Sprint(i))
	}
	pub(t, p, msg("other", "o"))
	expectLocal(t, got, "other", "o")
}

// TestLocal_BlockedReaderKeepsAlive pins R8: a publisher whose read loop is
// blocked on a full in-process queue is not dropped by Keep Alive.
func TestLocal_BlockedReaderKeepsAlive(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	release, started := make(chan struct{}), make(chan struct{}, 1)
	b.Subscribe(context.Background(), "busy", 0, func(context.Context, *Message) error {
		select {
		case started <- struct{}{}:
			<-release
		default:
		}
		return nil
	})
	p := dialBroker(t, b)
	if ack := connect(t, p, &Connect{CleanStart: true, ClientID: "p", KeepAlive: 1}); ack.ReasonCode != Success {
		t.Fatalf("CONNACK %+v", ack)
	}
	send(t, p, &Publish{Topic: "busy"})
	<-started
	for range localQueue + 1 { // fills the worker's queue; the last one blocks the read loop
		send(t, p, &Publish{Topic: "busy"})
	}
	send(t, p, &Publish{Topic: "busy", QoS: 1, PacketID: 9})
	time.Sleep(2 * time.Second) // > 1.5 × Keep Alive while the reader is blocked
	close(release)
	if a := recvType[*Puback](t, p); a.PacketID != 9 {
		t.Fatalf("PUBACK %+v", a)
	}
	send(t, p, &Pingreq{})
	recvType[*Pingresp](t, p)
}

func TestSys_Topics(t *testing.T) {
	sysInterval = 50 * time.Millisecond
	t.Cleanup(func() { sysInterval = 10 * time.Second })
	b := startBroker(t, BrokerConfig{})
	all := joinAs(t, b, "all", Properties{})
	sub(t, all, Properties{}, SubscribeFilter{Filter: "#"})
	s := joinAs(t, b, "sys", Properties{})
	sub(t, s, Properties{}, SubscribeFilter{Filter: "$SYS/#"})
	want := map[string]bool{
		"$SYS/broker/clients/connected": true, "$SYS/broker/uptime": true,
		"$SYS/broker/messages/received": true, "$SYS/broker/messages/sent": true,
	}
	for connected := ""; len(want) > 0 || connected != "2"; {
		p := recvType[*Publish](t, s)
		delete(want, p.Topic)
		if p.Topic == "$SYS/broker/clients/connected" {
			connected = string(p.Payload)
		}
	}
	// "#" never matches $SYS [MQTT-4.7.2-1], and clients cannot publish there.
	if code := pub(t, all, &Publish{Topic: "$SYS/broker/uptime", QoS: 1}); code != TopicNameInvalid {
		t.Fatalf("publish to $SYS: 0x%02X, want 0x90", byte(code))
	}
	p := joinAs(t, b, "p", Properties{})
	pub(t, p, msg("plain", "x"))
	expectPub(t, all, "plain", "x")
	// Published retained: a new subscription gets the last value.
	sub(t, p, Properties{}, SubscribeFilter{Filter: "$SYS/broker/clients/connected"})
	if r := recvType[*Publish](t, p); !r.Retain {
		t.Fatalf("%+v not retained", r)
	}
}
