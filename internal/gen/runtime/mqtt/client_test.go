package mqtt

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func clientTestCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// clientFastReconnect shortens the reconnect backoff for one test. Call it
// before dialing so the restore runs after the clients' Close (cleanups are
// LIFO) and no reconnect goroutine still reads the variables.
func clientFastReconnect(t *testing.T) {
	minD, maxD := clientReconnectMin, clientReconnectMax
	clientReconnectMin, clientReconnectMax = 10*time.Millisecond, 100*time.Millisecond
	t.Cleanup(func() { clientReconnectMin, clientReconnectMax = minD, maxD })
}

func clientTestDial(t *testing.T, cfg ClientConfig) *Client {
	t.Helper()
	if cfg.Logger == nil {
		cfg.Logger = testLogger{t}
	}
	c, err := Dial(clientTestCtx(t), cfg)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func clientBrokerURL(b *Broker) string { return "tcp://" + b.Addr().String() }

// clientCollect returns a Handler that forwards each message to the channel.
func clientCollect() (Handler, chan *Message) {
	ch := make(chan *Message, 64)
	return func(_ context.Context, m *Message) error { ch <- m; return nil }, ch
}

func clientNext(t *testing.T, ch chan *Message) *Message {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("no message")
		return nil
	}
}

func clientErr(t *testing.T, ch chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("call did not return")
		return nil
	}
}

// clientBlocked asserts that nothing arrives on ch for a short while.
func clientBlocked(t *testing.T, ch chan error, what string) {
	t.Helper()
	select {
	case err := <-ch:
		t.Fatalf("%s returned early: %v", what, err)
	case <-time.After(150 * time.Millisecond):
	}
}

// clientQuiet asserts that the client sends nothing on nc for a short while.
func clientQuiet(t *testing.T, nc net.Conn) {
	t.Helper()
	nc.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	p, err := ReadPacket(nc, 0)
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("unexpected packet %#v (err %v)", p, err)
	}
	nc.SetDeadline(time.Now().Add(5 * time.Second))
}

// clientWaitConn waits until c is connected (up) or disconnected (!up).
func clientWaitConn(t *testing.T, c *Client, up bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.await(ctx, func() bool { return (c.conn != nil) == up }); err != nil {
		t.Fatalf("waiting for connected=%t: %v", up, err)
	}
}

// clientFake is a scripted server: the test reads and writes raw packets.
type clientFake struct{ ln *net.TCPListener }

func newClientFake(t *testing.T) *clientFake {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	return &clientFake{ln.(*net.TCPListener)}
}

func (f *clientFake) url() string { return "tcp://" + f.ln.Addr().String() }

// accept takes the next connection, reads its CONNECT and answers with ack.
func (f *clientFake) accept(t *testing.T, ack *Connack) (net.Conn, *Connect) {
	t.Helper()
	f.ln.SetDeadline(time.Now().Add(5 * time.Second))
	nc, err := f.ln.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	setupConn(t, nc)
	cp := recvType[*Connect](t, nc)
	send(t, nc, ack)
	return nc, cp
}

// dial connects a client to the fake and returns both ends.
func (f *clientFake) dial(t *testing.T, cfg ClientConfig, ack *Connack) (*Client, net.Conn, *Connect) {
	t.Helper()
	cfg.URL = f.url()
	res := make(chan *Client, 1)
	go func() {
		if cfg.Logger == nil {
			cfg.Logger = testLogger{t}
		}
		c, err := Dial(context.Background(), cfg)
		if err != nil {
			t.Errorf("Dial: %v", err)
		}
		res <- c
	}()
	nc, cp := f.accept(t, ack)
	c := <-res
	if c == nil {
		t.FailNow()
	}
	t.Cleanup(func() { c.Close() })
	return c, nc, cp
}

// subscribe runs c.Subscribe against the fake, granting the requested QoS.
func (f *clientFake) subscribe(t *testing.T, c *Client, nc net.Conn, filter string, qos byte, h Handler) {
	t.Helper()
	res := make(chan error, 1)
	go func() { res <- c.Subscribe(context.Background(), filter, qos, h) }()
	s := recvType[*Subscribe](t, nc)
	send(t, nc, &Suback{PacketID: s.PacketID, ReasonCodes: []ReasonCode{ReasonCode(qos)}})
	if err := clientErr(t, res); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
}

// subscribeHeld is subscribe for a filter that releases held QoS 1 message
// id: its PUBACK can come before or after the SUBSCRIBE, since the filter is
// registered before the SUBSCRIBE is sent.
func (f *clientFake) subscribeHeld(t *testing.T, c *Client, nc net.Conn, filter string, h Handler, id uint16) {
	t.Helper()
	res := make(chan error, 1)
	go func() { res <- c.Subscribe(context.Background(), filter, 1, h) }()
	for subscribed, acked := false, false; !subscribed || !acked; {
		switch p := recv(t, nc).(type) {
		case *Subscribe:
			send(t, nc, &Suback{PacketID: p.PacketID, ReasonCodes: []ReasonCode{1}})
			subscribed = true
		case *Puback:
			if p.PacketID != id {
				t.Fatalf("PUBACK %d, want %d", p.PacketID, id)
			}
			acked = true
		default:
			t.Fatalf("got %#v", p)
		}
	}
	if err := clientErr(t, res); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
}

func testClientPubSub(t *testing.T, qos byte) {
	ctx := clientTestCtx(t)
	b := startBroker(t, BrokerConfig{})
	sub := clientTestDial(t, ClientConfig{URL: clientBrokerURL(b)})
	h, got := clientCollect()
	if err := sub.Subscribe(ctx, "t/+", qos, h); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	pub := clientTestDial(t, ClientConfig{URL: clientBrokerURL(b)})
	for _, payload := range []string{"one", "two"} {
		if err := pub.Publish(ctx, "t/1", []byte(payload), qos, false); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		// The second message following the first proves no duplicate came between.
		m := clientNext(t, got)
		if m.Topic != "t/1" || string(m.Payload) != payload || m.QoS != qos || m.Retain {
			t.Fatalf("got %+v, want t/1 %q QoS %d", m, payload, qos)
		}
	}
}

func TestClient_PubSubQoS0(t *testing.T) { testClientPubSub(t, 0) }
func TestClient_PubSubQoS1(t *testing.T) { testClientPubSub(t, 1) }
func TestClient_PubSubQoS2(t *testing.T) { testClientPubSub(t, 2) }

func TestClient_PublishWaitsForAck(t *testing.T) {
	f := newClientFake(t)
	c, nc, _ := f.dial(t, ClientConfig{}, &Connack{})
	publish := func(ctx context.Context) chan error {
		res := make(chan error, 1)
		go func() { res <- c.Publish(ctx, "a/b", []byte("x"), 1, false) }()
		return res
	}

	res := publish(context.Background())
	p := recvType[*Publish](t, nc)
	if p.QoS != 1 || p.Dup || p.PacketID == 0 {
		t.Fatalf("PUBLISH %+v", p)
	}
	clientBlocked(t, res, "Publish before PUBACK")
	send(t, nc, &Puback{PacketID: p.PacketID})
	if err := clientErr(t, res); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	res = publish(context.Background())
	p = recvType[*Publish](t, nc)
	send(t, nc, &Puback{PacketID: p.PacketID, ReasonCode: NotAuthorized, Properties: Properties{ReasonString: "no"}})
	var re *ReasonError
	if err := clientErr(t, res); !errors.As(err, &re) || re.Code != NotAuthorized {
		t.Fatalf("Publish with PUBACK 0x87: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	res = publish(ctx)
	recvType[*Publish](t, nc) // the broker withholds the ack
	cancel()
	if err := clientErr(t, res); !errors.Is(err, context.Canceled) {
		t.Fatalf("Publish after cancel: %v", err)
	}
}

func TestClient_HandlerAckOrder(t *testing.T) {
	f := newClientFake(t)
	c, nc, _ := f.dial(t, ClientConfig{}, &Connack{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock) // runs before Close, which waits for the Handler
	slowStarted := make(chan struct{})
	f.subscribe(t, c, nc, "#", 1, func(_ context.Context, m *Message) error {
		if m.Topic == "slow" {
			close(slowStarted)
			<-release
		}
		return nil
	})
	send(t, nc, &Publish{QoS: 1, PacketID: 1, Topic: "slow"})
	send(t, nc, &Publish{QoS: 1, PacketID: 2, Topic: "fast"})
	<-slowStarted
	clientQuiet(t, nc) // no PUBACK while "slow" runs, not even the one for "fast"
	unblock()
	for _, id := range []uint16{1, 2} {
		if a := recvType[*Puback](t, nc); a.PacketID != id {
			t.Fatalf("PUBACK %d, want %d", a.PacketID, id)
		}
	}
}

func TestClient_HeldUntilSubscribe(t *testing.T) {
	f := newClientFake(t)
	c, nc, _ := f.dial(t, ClientConfig{}, &Connack{})
	// A queued session message can arrive before the application subscribes.
	send(t, nc, &Publish{QoS: 1, PacketID: 7, Topic: "early", Payload: []byte("x")})
	h, got := clientCollect()
	f.subscribe(t, c, nc, "other", 1, h) // its SUBACK is read after the PUBLISH
	clientQuiet(t, nc)                   // held, not acked
	f.subscribeHeld(t, c, nc, "early", h, 7)
	if m := clientNext(t, got); m.Topic != "early" {
		t.Fatalf("got %+v", m)
	}
}

func TestClient_Reconnect(t *testing.T) {
	clientFastReconnect(t)
	ctx := clientTestCtx(t)
	b1 := startBroker(t, BrokerConfig{})
	addr := b1.Addr().String()
	sub := clientTestDial(t, ClientConfig{URL: "tcp://" + addr})
	h, got := clientCollect()
	if err := sub.Subscribe(ctx, "r/#", 1, h); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	pub := clientTestDial(t, ClientConfig{URL: "tcp://" + addr})
	if err := pub.Publish(ctx, "r/1", []byte("before"), 1, false); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	clientNext(t, got)

	b1.Close()
	clientWaitConn(t, pub, false)
	res := make(chan error, 1)
	go func() { res <- pub.Publish(ctx, "r/1", []byte("during"), 1, false) }()
	clientBlocked(t, res, "Publish during outage")

	startBroker(t, BrokerConfig{Listen: addr})
	if err := clientErr(t, res); err != nil {
		t.Fatalf("Publish across restart: %v", err)
	}
	// The subscriber resubscribes on its own; publish until it sees a new message.
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		if err := pub.Publish(ctx, "r/1", []byte("after"), 1, false); err != nil {
			t.Fatalf("Publish after restart: %v", err)
		}
		select {
		case m := <-got:
			if string(m.Payload) == "after" {
				return
			}
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("subscriber did not resubscribe")
		}
	}
}

func TestClient_ResendOnSessionPresent(t *testing.T) {
	clientFastReconnect(t)
	f := newClientFake(t)
	// R6: Session Present on the first connect of a fresh process is accepted.
	c, nc, cp := f.dial(t, ClientConfig{ClientID: "keep", SessionExpiry: time.Hour}, &Connack{SessionPresent: true})
	if cp.CleanStart || cp.Properties.SessionExpiryInterval == nil || *cp.Properties.SessionExpiryInterval != 3600 {
		t.Fatalf("CONNECT %+v", cp)
	}
	res1, res2 := make(chan error, 1), make(chan error, 1)
	go func() { res1 <- c.Publish(context.Background(), "q", []byte("1"), 1, false) }()
	p1 := recvType[*Publish](t, nc)
	go func() { res2 <- c.Publish(context.Background(), "q", []byte("2"), 2, false) }()
	p2 := recvType[*Publish](t, nc)
	send(t, nc, &Pubrec{PacketID: p2.PacketID})
	if r := recvType[*Pubrel](t, nc); r.PacketID != p2.PacketID {
		t.Fatalf("PUBREL %d", r.PacketID)
	}
	nc.Close()

	nc, cp = f.accept(t, &Connack{SessionPresent: true})
	if cp.CleanStart || cp.ClientID != "keep" {
		t.Fatalf("reconnect CONNECT %+v", cp)
	}
	if p := recvType[*Publish](t, nc); !p.Dup || p.PacketID != p1.PacketID || string(p.Payload) != "1" {
		t.Fatalf("resent PUBLISH %+v", p)
	}
	if r := recvType[*Pubrel](t, nc); r.PacketID != p2.PacketID {
		t.Fatalf("resent PUBREL %d", r.PacketID)
	}
	send(t, nc, &Puback{PacketID: p1.PacketID})
	// The server had completed the flow before the drop: 0x92 is still success.
	send(t, nc, &Pubcomp{PacketID: p2.PacketID, ReasonCode: PacketIdentifierNotFound})
	for _, res := range []chan error{res1, res2} {
		if err := clientErr(t, res); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
}

func TestClient_ReissueOnSessionLost(t *testing.T) {
	clientFastReconnect(t)
	f := newClientFake(t)
	c, nc, _ := f.dial(t, ClientConfig{ClientID: "lost", SessionExpiry: time.Hour}, &Connack{})
	res1, res2 := make(chan error, 1), make(chan error, 1)
	go func() { res1 <- c.Publish(context.Background(), "q", []byte("1"), 1, false) }()
	p1 := recvType[*Publish](t, nc)
	go func() { res2 <- c.Publish(context.Background(), "q", []byte("2"), 2, false) }()
	p2 := recvType[*Publish](t, nc)
	send(t, nc, &Pubrec{PacketID: p2.PacketID})
	recvType[*Pubrel](t, nc)
	nc.Close()

	// No session on the server: QoS 2 past PUBREC is done, QoS 1 goes out as new.
	nc, _ = f.accept(t, &Connack{})
	if err := clientErr(t, res2); err != nil {
		t.Fatalf("QoS 2 Publish past PUBREC: %v", err)
	}
	p := recvType[*Publish](t, nc)
	if p.Dup || p.PacketID == p1.PacketID || string(p.Payload) != "1" {
		t.Fatalf("re-issued PUBLISH %+v, old id %d", p, p1.PacketID)
	}
	send(t, nc, &Puback{PacketID: p.PacketID})
	if err := clientErr(t, res1); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

func TestClient_InboundQoS2DupAcrossReconnect(t *testing.T) {
	clientFastReconnect(t)
	f := newClientFake(t)
	c, nc, _ := f.dial(t, ClientConfig{ClientID: "dup", SessionExpiry: time.Hour}, &Connack{})
	h, got := clientCollect()
	f.subscribe(t, c, nc, "q", 2, h)
	send(t, nc, &Publish{QoS: 2, PacketID: 5, Topic: "q", Payload: []byte("x")})
	clientNext(t, got)
	recvType[*Pubrec](t, nc)
	nc.Close() // before PUBREL

	nc, _ = f.accept(t, &Connack{SessionPresent: true})
	send(t, nc, &Publish{Dup: true, QoS: 2, PacketID: 5, Topic: "q", Payload: []byte("x")})
	if r := recvType[*Pubrec](t, nc); r.PacketID != 5 {
		t.Fatalf("PUBREC %d", r.PacketID)
	}
	send(t, nc, &Pubrel{PacketID: 5})
	if pc := recvType[*Pubcomp](t, nc); pc.PacketID != 5 || pc.ReasonCode != Success {
		t.Fatalf("PUBCOMP %+v", pc)
	}
	select { // a second Handler run would have finished before its PUBREC
	case m := <-got:
		t.Fatalf("duplicate delivered: %+v", m)
	default:
	}
}

// A resubscribe lost before its SUBACK is redone even when the next
// CONNACK says Session Present.
func TestClient_ResubscribeRetried(t *testing.T) {
	clientFastReconnect(t)
	f := newClientFake(t)
	c, nc, _ := f.dial(t, ClientConfig{ClientID: "resub", SessionExpiry: time.Hour}, &Connack{})
	h, _ := clientCollect()
	f.subscribe(t, c, nc, "s", 1, h)
	nc.Close()

	nc, _ = f.accept(t, &Connack{}) // session lost: resubscribe
	if s := recvType[*Subscribe](t, nc); len(s.Filters) != 1 || s.Filters[0].Filter != "s" || s.Filters[0].RetainHandling != 1 {
		t.Fatalf("resubscribe %+v", s)
	}
	nc.Close() // before SUBACK

	nc, _ = f.accept(t, &Connack{SessionPresent: true})
	s := recvType[*Subscribe](t, nc)
	if len(s.Filters) != 1 || s.Filters[0].Filter != "s" {
		t.Fatalf("resubscribe %+v", s)
	}
	send(t, nc, &Suback{PacketID: s.PacketID, ReasonCodes: []ReasonCode{GrantedQoS1}})
	clientQuiet(t, nc)
	nc.Close()

	nc, _ = f.accept(t, &Connack{SessionPresent: true}) // restored: nothing to redo
	clientQuiet(t, nc)
}

func TestClient_SessionResume(t *testing.T) {
	ctx := clientTestCtx(t)
	b := startBroker(t, BrokerConfig{})
	cfg := ClientConfig{URL: clientBrokerURL(b), ClientID: "resume", SessionExpiry: time.Hour, Logger: testLogger{t}}
	c1, err := Dial(ctx, cfg)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	if err := c1.Subscribe(ctx, "s/#", 2, func(context.Context, *Message) error { return nil }); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	c1.Close()

	pub := clientTestDial(t, ClientConfig{URL: clientBrokerURL(b)})
	for i, qos := range []byte{1, 2} {
		if err := pub.Publish(ctx, "s/"+string(rune('a'+i)), []byte("queued"), qos, false); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	// A new process: no local state, the broker's session holds the messages.
	c2 := clientTestDial(t, cfg)
	h, got := clientCollect()
	if err := c2.Subscribe(ctx, "s/#", 2, h); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if err := pub.Publish(ctx, "s/end", []byte("marker"), 2, false); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	seen := map[string]int{}
	for seen["s/end"] == 0 {
		seen[clientNext(t, got).Topic]++
	}
	if seen["s/a"] != 1 || seen["s/b"] != 1 {
		t.Fatalf("delivered %v, want s/a and s/b once each", seen)
	}
}

func TestClient_ServerLimits(t *testing.T) {
	f := newClientFake(t)
	c, nc, _ := f.dial(t, ClientConfig{}, &Connack{Properties: Properties{
		ReceiveMaximum:    ptrTo[uint16](1),
		MaximumPacketSize: ptrTo[uint32](128),
	}})
	res1, res2 := make(chan error, 1), make(chan error, 1)
	go func() { res1 <- c.Publish(context.Background(), "a", []byte("1"), 1, false) }()
	go func() { res2 <- c.Publish(context.Background(), "a", []byte("2"), 1, false) }()
	p := recvType[*Publish](t, nc)
	clientQuiet(t, nc) // the second PUBLISH waits for the only send slot
	send(t, nc, &Puback{PacketID: p.PacketID})
	p = recvType[*Publish](t, nc)
	send(t, nc, &Puback{PacketID: p.PacketID})
	for _, res := range []chan error{res1, res2} {
		if err := clientErr(t, res); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}

	for _, qos := range []byte{0, 1} {
		if err := c.Publish(context.Background(), "a", make([]byte, 200), qos, false); err == nil {
			t.Fatalf("oversized QoS %d publish: no error", qos)
		}
	}
	clientQuiet(t, nc)
}

func TestClient_KeepAlive(t *testing.T) {
	clientFastReconnect(t)
	f := newClientFake(t)
	_, nc, _ := f.dial(t, ClientConfig{}, &Connack{Properties: Properties{ServerKeepAlive: ptrTo[uint16](1)}})
	recvType[*Pingreq](t, nc) // Server Keep Alive replaces our 60 s
	// No PINGRESP: the client gives up on the connection and reconnects.
	f.accept(t, &Connack{})
}

// R8: a full dispatcher keeps the connection: the reader drops the QoS 0
// overflow instead of blocking, PINGREQs still go out and no read deadline
// fires.
func TestClient_KeepAliveWhileBlocked(t *testing.T) {
	f := newClientFake(t)
	c, nc, _ := f.dial(t, ClientConfig{}, &Connack{Properties: Properties{ServerKeepAlive: ptrTo[uint16](1)}})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	f.subscribe(t, c, nc, "t", 1, func(context.Context, *Message) error { <-release; return nil })
	for range clientQueue + 6 { // one topic, one worker: the queue overflows
		send(t, nc, &Publish{Topic: "t"})
	}
	for range 2 {
		recvType[*Pingreq](t, nc)
		send(t, nc, &Pingresp{})
	}
	unblock()
	send(t, nc, &Publish{QoS: 1, PacketID: 9, Topic: "t"})
	for {
		switch p := recv(t, nc).(type) {
		case *Pingreq:
		case *Puback:
			if p.PacketID != 9 {
				t.Fatalf("PUBACK %d", p.PacketID)
			}
			return
		default:
			t.Fatalf("got %#v", p)
		}
	}
}

func TestClient_Close(t *testing.T) {
	f := newClientFake(t)
	c, nc, _ := f.dial(t, ClientConfig{}, &Connack{})
	res := make(chan error, 1)
	go func() { res <- c.Publish(context.Background(), "a", nil, 1, false) }()
	recvType[*Publish](t, nc) // the ack is withheld
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	if d := recvType[*Disconnect](t, nc); d.ReasonCode != NormalDisconnection {
		t.Fatalf("DISCONNECT 0x%02X", byte(d.ReasonCode))
	}
	if _, err := ReadPacket(nc, 0); err == nil {
		t.Fatal("socket still open after DISCONNECT")
	}
	if err := clientErr(t, closed); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := clientErr(t, res); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("waiting Publish: %v", err)
	}
	if err := c.Publish(context.Background(), "a", nil, 0, false); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("Publish after Close: %v", err)
	}
}

func TestClient_Will(t *testing.T) {
	ctx := clientTestCtx(t)
	b := startBroker(t, BrokerConfig{})
	watcher := clientTestDial(t, ClientConfig{URL: clientBrokerURL(b)})
	h, got := clientCollect()
	if err := watcher.Subscribe(ctx, "will/#", 1, h); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// A clean Close sends DISCONNECT 0x00: no will.
	quiet := clientTestDial(t, ClientConfig{URL: clientBrokerURL(b), Will: &Will{Topic: "will/quiet", Payload: []byte("x"), QoS: 1}})
	quiet.Close()

	c := clientTestDial(t, ClientConfig{URL: clientBrokerURL(b), Will: &Will{Topic: "will/c", Payload: []byte("gone"), QoS: 1}})
	c.mu.Lock()
	c.conn.nc.Close() // abnormal loss
	c.mu.Unlock()
	if m := clientNext(t, got); m.Topic != "will/c" || string(m.Payload) != "gone" || m.QoS != 1 {
		t.Fatalf("got %+v, want the will of c", m)
	}
}

func TestClient_TLS(t *testing.T) {
	ctx := clientTestCtx(t)
	cert, pool := selfSignedCert(t)
	b := startBroker(t, BrokerConfig{TLS: &tls.Config{Certificates: []tls.Certificate{cert}}})
	for _, scheme := range []string{"tls://", "mqtts://"} {
		c := clientTestDial(t, ClientConfig{URL: scheme + b.Addr().String(), TLS: &tls.Config{RootCAs: pool}})
		h, got := clientCollect()
		if err := c.Subscribe(ctx, "tls", 1, h); err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		if err := c.Publish(ctx, "tls", []byte(scheme), 1, false); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if m := clientNext(t, got); string(m.Payload) != scheme {
			t.Fatalf("got %+v", m)
		}
	}
	// The default tls.Config verifies the certificate.
	if _, err := Dial(ctx, ClientConfig{URL: "tls://" + b.Addr().String()}); err == nil {
		t.Fatal("Dial accepted an untrusted certificate")
	}
}

func TestDial_FailsFast(t *testing.T) {
	ctx := clientTestCtx(t)
	for _, u := range []string{"ftp://127.0.0.1:1", "ws://127.0.0.1:1", "127.0.0.1:1883", "tcp://"} {
		if _, err := Dial(ctx, ClientConfig{URL: u}); err == nil {
			t.Fatalf("Dial(%q): no error", u)
		}
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	start := time.Now()
	if _, err := Dial(ctx, ClientConfig{URL: "tcp://" + addr}); err == nil {
		t.Fatal("Dial to a closed port: no error")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Dial to a closed port took %v", d)
	}

	b := startBroker(t, BrokerConfig{Users: []User{{Username: "u", Password: "p"}}})
	_, err = Dial(ctx, ClientConfig{URL: clientBrokerURL(b), Username: "u", Password: "wrong"})
	var re *ReasonError
	if !errors.As(err, &re) || re.Code != BadUserNameOrPassword {
		t.Fatalf("Dial with a bad password: %v", err)
	}
}

// Final review #1: a Handler that publishes at QoS 1 needs the read loop for
// its PUBACK, so a QoS 0 burst on its topic must never block the read loop:
// the overflow is dropped (logged once) and the client keeps going.
func TestClient_HandlerPublishesDuringBurst(t *testing.T) {
	ctx := clientTestCtx(t)
	b := startBroker(t, BrokerConfig{})
	l := &countLogger{t: t}
	c := clientTestDial(t, ClientConfig{URL: clientBrokerURL(b), Logger: l})
	var handled atomic.Int64
	probed := make(chan struct{}, 1)
	if err := c.Subscribe(ctx, "t/#", 0, func(ctx context.Context, m *Message) error {
		if err := c.Publish(ctx, "out", m.Payload, 1, false); err != nil {
			return err
		}
		handled.Add(1)
		if string(m.Payload) == "probe" {
			select {
			case probed <- struct{}{}:
			default:
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		b.Publish(ctx, "t/a", []byte(strconv.Itoa(i)), 0, false)
	}
	// No stall: a later message on the same topic is still handled.
	deadline := time.After(5 * time.Second)
	for done := false; !done; {
		b.Publish(ctx, "t/a", []byte("probe"), 0, false)
		select {
		case <-probed:
			done = true
		case <-time.After(50 * time.Millisecond):
		case <-deadline:
			t.Fatalf("stalled: %d/100 handled", handled.Load())
		}
	}
	if n := l.n.Load(); n > 1 {
		t.Fatalf("drop logged %d times, want at most once", n)
	}
	t.Logf("handled %d of the burst, drop logged %d times", handled.Load(), l.n.Load())

	// At QoS 1 nothing is dropped: Receive Maximum bounds what is queued.
	got := make(chan struct{}, 200)
	if err := c.Subscribe(ctx, "q/#", 1, func(ctx context.Context, m *Message) error {
		if err := c.Publish(ctx, "out", m.Payload, 1, false); err != nil {
			return err
		}
		got <- struct{}{}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for i := range 150 {
		if err := b.Publish(ctx, "q/a", []byte(strconv.Itoa(i)), 1, false); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 150 {
		select {
		case <-got:
		case <-time.After(5 * time.Second):
			t.Fatalf("QoS 1: stalled after %d/150", i)
		}
	}
}

// A server overrunning our Receive Maximum (beyond the dispatcher's reserved
// room) gets DISCONNECT 0x93 instead of blocking the reader or growing the
// queue.
func TestClient_ReceiveMaximumExceeded(t *testing.T) {
	f := newClientFake(t)
	c, nc, _ := f.dial(t, ClientConfig{}, &Connack{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	f.subscribe(t, c, nc, "t", 1, func(context.Context, *Message) error { <-release; return nil })
	for i := range 2*clientQueue + 2 { // one in the Handler, 2*clientQueue queued, one too many
		send(t, nc, &Publish{Topic: "t", QoS: 1, PacketID: uint16(i + 1)})
	}
	if d := recvType[*Disconnect](t, nc); d.ReasonCode != ReceiveMaximumExceeded {
		t.Fatalf("DISCONNECT 0x%02X, want 0x93", byte(d.ReasonCode))
	}
}

// clientShortHold shortens the unmatched-message window for one test. Call
// it before dialing, like clientFastReconnect.
func clientShortHold(t *testing.T, d time.Duration) {
	hold := clientHoldUnmatched
	clientHoldUnmatched = d
	t.Cleanup(func() { clientHoldUnmatched = hold })
}

// Final review #5: a persistent session's queued messages wait for the first
// Subscribe, however late it comes after Dial (RunMQTT started late).
func TestClient_HeldUntilFirstSubscribe(t *testing.T) {
	clientShortHold(t, 100*time.Millisecond)
	f := newClientFake(t)
	c, nc, _ := f.dial(t, ClientConfig{ClientID: "app", SessionExpiry: time.Hour}, &Connack{SessionPresent: true})
	send(t, nc, &Publish{QoS: 1, PacketID: 7, Topic: "early", Payload: []byte("x")})
	time.Sleep(3 * clientHoldUnmatched) // well past the window, counted from Dial
	clientQuiet(t, nc)                  // still held, not acked
	h, got := clientCollect()
	f.subscribeHeld(t, c, nc, "early", h, 7)
	if m := clientNext(t, got); m.Topic != "early" {
		t.Fatalf("got %+v", m)
	}
	// After the first Subscribe plus the window, unmatched ones are acked and dropped.
	time.Sleep(2 * clientHoldUnmatched)
	send(t, nc, &Publish{QoS: 1, PacketID: 8, Topic: "late"})
	if a := recvType[*Puback](t, nc); a.PacketID != 8 {
		t.Fatalf("PUBACK %d", a.PacketID)
	}
}

// A held message that Close ends unhandled is not acked: the broker keeps it
// for the session's next connection.
func TestClient_HeldNotAckedOnClose(t *testing.T) {
	f := newClientFake(t)
	c, nc, _ := f.dial(t, ClientConfig{ClientID: "app", SessionExpiry: time.Hour}, &Connack{SessionPresent: true})
	send(t, nc, &Publish{QoS: 1, PacketID: 7, Topic: "early"})
	send(t, nc, &Publish{QoS: 2, PacketID: 8, Topic: "early2"})
	clientQuiet(t, nc) // both reached the dispatcher and wait there
	go c.Close()
	if p := recv(t, nc); p.Type() != TypeDisconnect {
		t.Fatalf("got %#v, want DISCONNECT and no ack", p)
	}
}

// Final review #9: a TLS config with a plain-TCP URL is a mistake, not a
// silent downgrade.
func TestDial_TLSConfigNeedsTLSScheme(t *testing.T) {
	for _, u := range []string{"tcp://127.0.0.1:1", "mqtt://127.0.0.1:1"} {
		_, err := Dial(clientTestCtx(t), ClientConfig{URL: u, TLS: &tls.Config{}})
		if err == nil || !strings.Contains(err.Error(), "TLS config set") {
			t.Fatalf("Dial(%q) with TLS = %v, want the TLS config error", u, err)
		}
	}
}
