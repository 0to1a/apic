package mqtt

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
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

// TestLocal_BlockedReaderKeepsAlive pins R8/R21: a publisher whose
// messages wait on a blocked handler keeps being read (its PINGREQs answered),
// so Keep Alive never drops it; its PUBACK comes only after the handler.
func TestLocal_BlockedReaderKeepsAlive(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	release, started := make(chan struct{}), make(chan struct{}, 1)
	b.Subscribe(context.Background(), "busy", 1, func(context.Context, *Message) error {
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
	for range 200 { // well past any fixed queue size
		send(t, p, &Publish{Topic: "busy"})
	}
	send(t, p, &Publish{Topic: "busy", QoS: 1, PacketID: 9})
	for range 4 { // 2s > 1.5 × Keep Alive, all while the handler is blocked
		time.Sleep(500 * time.Millisecond)
		send(t, p, &Pingreq{})
		recvType[*Pingresp](t, p) // not the PUBACK
	}
	close(release)
	if a := recvType[*Puback](t, p); a.PacketID != 9 {
		t.Fatalf("PUBACK %+v", a)
	}
}

// TestLocal_HandlerPublishesToOwnTopic: a handler publishing to its own
// topic (its own worker) while a backlog waits must not deadlock (R21).
func TestLocal_HandlerPublishesToOwnTopic(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	release, done := make(chan struct{}), make(chan struct{})
	var n int // handlers of one topic run one at a time
	b.Subscribe(context.Background(), "loop", 1, func(ctx context.Context, m *Message) error {
		<-release
		if n++; n == 300 {
			close(done)
		}
		if string(m.Payload) == "again" {
			return nil
		}
		return b.Publish(ctx, "loop", []byte("again"), 1, false)
	})
	for range 150 { // a backlog past any fixed queue size
		if err := b.Publish(context.Background(), "loop", []byte("first"), 1, false); err != nil {
			t.Fatal(err)
		}
	}
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handlers stuck")
	}
}

// TestLocal_RetainedBeforeLive: a new local subscription sees the retained
// value first, then only newer live messages (notes §7.3).
func TestLocal_RetainedBeforeLive(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	ctx := context.Background()
	b.Publish(ctx, "r", []byte("0"), 1, true)
	stop := make(chan struct{})
	go func() {
		for i := 1; ; i++ {
			select {
			case <-stop:
				return
			default:
				b.Publish(ctx, "r", []byte(fmt.Sprint(i)), 1, true)
			}
		}
	}()
	defer close(stop)
	for range 20 {
		got := make(chan *Message, 20)
		b.Subscribe(ctx, "r", 1, func(_ context.Context, m *Message) error {
			select { // keeps only the first 20: the worker must never block
			case got <- m:
			default:
			}
			return nil
		})
		last := -1
		for k := range 20 {
			m := <-got
			v, _ := strconv.Atoi(string(m.Payload))
			if (k == 0) != m.Retain || v <= last {
				t.Fatalf("message %d: %q retain=%v after %d", k, m.Payload, m.Retain, last)
			}
			last = v
		}
	}
}

// TestLocal_SlowHandlerOnlyDelaysOwnConnection: acks are ordered per
// connection, not across connections [MQTT-4.6.0-2/3].
func TestLocal_SlowHandlerOnlyDelaysOwnConnection(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	if len(b.workers) < 2 {
		t.Skip("needs two workers (GOMAXPROCS ≥ 2)")
	}
	fast := "y"
	for i := 0; dispatchWorker(fast, len(b.workers)) == dispatchWorker("x", len(b.workers)); i++ {
		fast = fmt.Sprint("y", i)
	}
	release := make(chan struct{})
	defer close(release)
	ctx := context.Background()
	b.Subscribe(ctx, "x", 1, func(context.Context, *Message) error { <-release; return nil })
	h, got := collect()
	b.Subscribe(ctx, fast, 1, h)
	slow := joinAs(t, b, "slow", Properties{})
	send(t, slow, &Publish{Topic: "x", QoS: 1, PacketID: 1})
	p := joinAs(t, b, "p", Properties{})
	if code := pub(t, p, &Publish{Topic: fast, QoS: 1, Payload: []byte("f")}); code != Success {
		t.Fatalf("PUBACK 0x%02X", byte(code))
	}
	expectLocal(t, got, fast, "f")
}

// TestLocal_DropsQoS0OverBudget: over localMaxBytes, QoS 0 local deliveries
// are dropped while QoS 1 are all kept (R21).
func TestLocal_DropsQoS0OverBudget(t *testing.T) {
	localMaxBytes = 1000
	t.Cleanup(func() { localMaxBytes = 64 << 20 })
	b := startBroker(t, BrokerConfig{})
	ctx := context.Background()
	release := make(chan struct{})
	var q0, q1 atomic.Int32
	b.Subscribe(ctx, "d/#", 1, func(_ context.Context, m *Message) error {
		<-release
		if m.QoS == 0 {
			q0.Add(1)
		} else {
			q1.Add(1)
		}
		return nil
	})
	payload := make([]byte, 100)
	for range 50 {
		b.Publish(ctx, "d/0", payload, 0, false)
		b.Publish(ctx, "d/1", payload, 1, false)
	}
	close(release)
	waitFor(t, "the local queue to drain", func() bool { return b.localBytes.Load() == 0 })
	if n := q1.Load(); n != 50 {
		t.Fatalf("%d QoS 1 deliveries, want 50", n)
	}
	if n := q0.Load(); n == 0 || n >= 50 {
		t.Fatalf("%d QoS 0 deliveries, want some dropped", n)
	}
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

// TestLocal_HeldAcksBounded: while an ack waits on a slow handler, refused
// QoS 2 PUBLISHes still count against our Receive Maximum (§4.9) and
// repeated DUPs of one id queue at most one ack, so the ack FIFO stays bounded.
func TestLocal_HeldAcksBounded(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) }) // before the broker closes: Close waits for handlers
	b.Subscribe(context.Background(), "slow", 1, func(context.Context, *Message) error { <-release; return nil })

	// Repeated DUPs of one accepted QoS 2 id.
	p := joinAs(t, b, "dups", Properties{})
	send(t, p, &Publish{Topic: "slow", QoS: 1, PacketID: 1}) // holds the head of the FIFO
	for range 500 {
		send(t, p, &Publish{Topic: "t", QoS: 2, PacketID: 5, Dup: true})
	}
	send(t, p, &Pingreq{})
	recvType[*Pingresp](t, p) // every PUBLISH above has been handled
	b.mu.Lock()
	c := b.conns["dups"]
	b.mu.Unlock()
	if n, _ := c.queuedAcks(0); n > 1 {
		t.Fatalf("%d quota-holding acks queued", n)
	}
	c.mu.Lock()
	n := len(c.acks)
	c.mu.Unlock()
	if n > 2 {
		t.Fatalf("%d acks queued after 500 DUPs, want at most 2", n)
	}

	// A flood of refused QoS 2 PUBLISHes.
	p = joinAs(t, b, "flood", Properties{})
	send(t, p, &Publish{Topic: "slow", QoS: 1, PacketID: 1})
	for id := range uint16(150) {
		if WritePacket(p, &Publish{Topic: "$x", QoS: 2, PacketID: id + 2}) != nil {
			break // closed after the 0x93
		}
	}
	// Not expectDisconnect: writes after the close may turn EOF into a reset.
	if d := recvType[*Disconnect](t, p); d.ReasonCode != ReceiveMaximumExceeded {
		t.Fatalf("DISCONNECT 0x%02X, want 0x93", byte(d.ReasonCode))
	}
}

type countLogger struct {
	t        *testing.T
	n        atomic.Int32 // QoS 0 drop episodes
	retained atomic.Int32 // MaxRetained reached
}

func (l *countLogger) Printf(format string, args ...any) {
	if strings.Contains(format, "dropping QoS 0") {
		l.n.Add(1)
	}
	if strings.Contains(format, "MaxRetained") {
		l.retained.Add(1)
	}
	l.t.Logf(format, args...)
}

// TestLocal_DropLoggedOncePerEpisode: under sustained overload, handlers
// finishing one at a time don't start a new drop episode each time.
func TestLocal_DropLoggedOncePerEpisode(t *testing.T) {
	localMaxBytes = 1000
	t.Cleanup(func() { localMaxBytes = 64 << 20 })
	l := &countLogger{t: t}
	b, err := NewBroker(BrokerConfig{Listen: "127.0.0.1:0", Logger: l})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	ctx := context.Background()
	step, done := make(chan struct{}), make(chan struct{}, 100)
	t.Cleanup(func() { close(step) })
	b.Subscribe(ctx, "d", 0, func(context.Context, *Message) error { <-step; done <- struct{}{}; return nil })
	payload := make([]byte, 100)
	for range 15 { // about 9 queued, the rest dropped
		b.Publish(ctx, "d", payload, 0, false)
	}
	for range 5 { // one finishes, two more arrive: still overloaded
		step <- struct{}{}
		<-done
		b.Publish(ctx, "d", payload, 0, false)
		b.Publish(ctx, "d", payload, 0, false)
	}
	if n := l.n.Load(); n != 1 {
		t.Fatalf("drop logged %d times, want once", n)
	}
}

// Final review #8: b.Publish refuses a message whose PUBLISH would exceed
// MaxPacketSize, like a network client's.
func TestLocal_PublishTooLarge(t *testing.T) {
	b := startBroker(t, BrokerConfig{MaxPacketSize: 1000})
	ctx := context.Background()
	h, got := collect()
	b.Subscribe(ctx, "big", 0, h)
	if err := b.Publish(ctx, "big", make([]byte, 1000), 1, false); err == nil {
		t.Fatal("oversized publish accepted")
	}
	if err := b.Publish(ctx, "big", make([]byte, 900), 1, false); err != nil {
		t.Fatalf("publish within the limit: %v", err)
	}
	if m := <-got; len(m.Payload) != 900 {
		t.Fatalf("got %d bytes", len(m.Payload))
	}
}
