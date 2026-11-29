package mqtt_test

// Black-box interop tests (design spec §8): our broker and client, used only
// through their exported API, against the reference implementations
// paho.golang (client) and mochi-mqtt (broker), and mosquitto when installed.
// Expectations cite the OASIS MQTT 5.0 specification.

import (
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/0to1a/apic/internal/gen/runtime/mqtt"
)

const waitTimeout = 5 * time.Second

var discard = log.New(io.Discard, "", 0)

// ---------------------------------------------------------------- helpers

// recorder collects deliveries as "topic|payload|qN|rB" strings.
type recorder struct {
	mu sync.Mutex
	ev []string
}

func ev(topic string, payload []byte, qos byte, retain bool) string {
	return fmt.Sprintf("%s|%s|q%d|r%v", topic, payload, qos, retain)
}

func (r *recorder) add(s string) {
	r.mu.Lock()
	r.ev = append(r.ev, s)
	r.mu.Unlock()
}

func (r *recorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.ev...)
}

// wait returns the events once at least n have arrived, failing after waitTimeout.
func (r *recorder) wait(t *testing.T, n int) []string {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for {
		s := r.snapshot()
		if len(s) >= n {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d deliveries, got %d: %q", n, len(s), s)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitFor returns the events once one equals want.
func (r *recorder) waitFor(t *testing.T, want string) []string {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for {
		s := r.snapshot()
		for _, e := range s {
			if e == want {
				return s
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %q, got %q", want, s)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (r *recorder) handler() mqtt.Handler {
	return func(_ context.Context, m *mqtt.Message) error {
		r.add(ev(m.Topic, m.Payload, m.QoS, m.Retain))
		return nil
	}
}

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	t.Cleanup(cancel)
	return ctx
}

func startOurBroker(t *testing.T) (*mqtt.Broker, string) {
	t.Helper()
	b, err := mqtt.NewBroker(mqtt.BrokerConfig{Listen: "127.0.0.1:0", Logger: discard})
	require.NoError(t, err)
	require.NoError(t, b.Start())
	t.Cleanup(func() { _ = b.Close() })
	return b, b.Addr().String()
}

func startMochi(t *testing.T) (*mochi.Server, string) {
	t.Helper()
	s := mochi.New(&mochi.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, s.AddHook(new(auth.AllowHook), nil))
	l := listeners.NewTCP(listeners.Config{ID: "t", Address: "127.0.0.1:0"})
	require.NoError(t, s.AddListener(l))
	require.NoError(t, s.Serve())
	t.Cleanup(func() { _ = s.Close() })
	return s, l.Address()
}

// mochiClientGone waits until mochi no longer has a live connection for id.
func mochiClientGone(t *testing.T, s *mochi.Server, id string) {
	t.Helper()
	require.Eventually(t, func() bool {
		cl, ok := s.Clients.Get(id)
		return !ok || cl.Closed()
	}, waitTimeout, 5*time.Millisecond, "broker did not notice %s disconnecting", id)
}

func dialOurs(t *testing.T, addr string, cfg mqtt.ClientConfig) *mqtt.Client {
	t.Helper()
	cfg.URL = "tcp://" + addr
	cfg.Logger = discard
	c, err := mqtt.Dial(ctxT(t), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// pahoConnect dials addr with a paho client whose deliveries go to r (may be nil).
func pahoConnect(t *testing.T, addr string, cp paho.Connect, r *recorder) (*paho.Client, *paho.Connack) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	cfg := paho.ClientConfig{ClientID: cp.ClientID, Conn: conn}
	if r != nil {
		cfg.OnPublishReceived = []func(paho.PublishReceived) (bool, error){func(pr paho.PublishReceived) (bool, error) {
			p := pr.Packet
			r.add(ev(p.Topic, p.Payload, p.QoS, p.Retain))
			return true, nil
		}}
	}
	c := paho.NewClient(cfg)
	if cp.KeepAlive == 0 {
		cp.KeepAlive = 30
	}
	ca, err := c.Connect(ctxT(t), &cp)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Disconnect(&paho.Disconnect{}) })
	return c, ca
}

func pahoSub(t *testing.T, c *paho.Client, opts ...paho.SubscribeOptions) []byte {
	t.Helper()
	sa, err := c.Subscribe(ctxT(t), &paho.Subscribe{Subscriptions: opts})
	require.NoError(t, err)
	return sa.Reasons
}

func pahoPub(t *testing.T, c *paho.Client, topic, payload string, qos byte, retain bool) {
	t.Helper()
	pr, err := c.Publish(ctxT(t), &paho.Publish{Topic: topic, Payload: []byte(payload), QoS: qos, Retain: retain})
	require.NoError(t, err)
	if qos > 0 {
		require.Less(t, pr.ReasonCode, byte(0x80), "publish %s refused", topic)
	}
}

func u32(v uint32) *uint32 { return &v }

// proxy is a TCP relay used to cut a client's connection without a
// DISCONNECT (network failure, §3.1.2.5 / §4.1) and to hold reconnects
// back while the client is offline.
type proxy struct {
	ln     net.Listener
	target string

	mu     sync.Mutex
	conns  []net.Conn
	paused bool
	parked []net.Conn
}

func newProxy(t *testing.T, target string) *proxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &proxy{ln: ln, target: target}
	t.Cleanup(func() { _ = ln.Close(); p.drop() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.mu.Lock()
			if p.paused {
				p.parked = append(p.parked, c)
				p.mu.Unlock()
				continue
			}
			p.mu.Unlock()
			p.relay(c)
		}
	}()
	return p
}

func (p *proxy) addr() string { return p.ln.Addr().String() }

func (p *proxy) relay(c net.Conn) {
	s, err := net.Dial("tcp", p.target)
	if err != nil {
		_ = c.Close()
		return
	}
	p.mu.Lock()
	p.conns = append(p.conns, c, s)
	p.mu.Unlock()
	go func() { _, _ = io.Copy(s, c); _ = s.Close(); _ = c.Close() }()
	go func() { _, _ = io.Copy(c, s); _ = s.Close(); _ = c.Close() }()
}

// drop closes every relayed connection on both sides.
func (p *proxy) drop() {
	p.mu.Lock()
	cs := p.conns
	p.conns = nil
	p.mu.Unlock()
	for _, c := range cs {
		_ = c.Close()
	}
}

// pause parks new connections until resume.
func (p *proxy) pause() {
	p.mu.Lock()
	p.paused = true
	p.mu.Unlock()
}

func (p *proxy) resume() {
	p.mu.Lock()
	p.paused = false
	parked := p.parked
	p.parked = nil
	p.mu.Unlock()
	for _, c := range parked {
		p.relay(c)
	}
}

// firstSeen removes duplicates (QoS 1 is at least once, §4.3.2) keeping first-arrival order.
func firstSeen(evs []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, e := range evs {
		if !seen[e] {
			seen[e] = true
			out = append(out, e)
		}
	}
	return out
}

func filterTopic(evs []string, topic string) []string {
	var out []string
	for _, e := range evs {
		if strings.HasPrefix(e, topic+"|") {
			out = append(out, e)
		}
	}
	return out
}

// ------------------------------------------- paho client ↔ our broker

func TestInterop_PahoClientAgainstOurBroker(t *testing.T) {
	b, addr := startOurBroker(t)

	t.Run("connect", func(t *testing.T) {
		_, ca := pahoConnect(t, addr, paho.Connect{ClientID: "p-connect", CleanStart: true}, nil)
		assert.Equal(t, byte(0), ca.ReasonCode)
		assert.False(t, ca.SessionPresent, "§3.2.2.1.1: Clean Start 1 → Session Present 0")
	})

	t.Run("rejects MQTT 3.1.1", func(t *testing.T) {
		// §3.1.2.2 + MQTT 3.1.1 §3.2.2.3: CONNACK 0x01 (unacceptable protocol version), then close.
		c, err := net.Dial("tcp", addr)
		require.NoError(t, err)
		defer c.Close()
		_, err = c.Write([]byte{0x10, 0x0c, 0, 4, 'M', 'Q', 'T', 'T', 4, 0x02, 0, 60, 0, 0})
		require.NoError(t, err)
		require.NoError(t, c.SetReadDeadline(time.Now().Add(waitTimeout)))
		got, err := io.ReadAll(c)
		require.NoError(t, err)
		assert.Equal(t, []byte{0x20, 0x02, 0x00, 0x01}, got)
	})

	t.Run("pubsub QoS 0/1/2", func(t *testing.T) {
		var r, local recorder
		sub, _ := pahoConnect(t, addr, paho.Connect{ClientID: "p-sub", CleanStart: true}, &r)
		codes := pahoSub(t, sub,
			paho.SubscribeOptions{Topic: "p/q/0", QoS: 0},
			paho.SubscribeOptions{Topic: "p/q/1", QoS: 1},
			paho.SubscribeOptions{Topic: "p/q/2", QoS: 2},
			paho.SubscribeOptions{Topic: "p/down/+", QoS: 0})
		assert.Equal(t, []byte{0, 1, 2, 0}, codes, "§3.9.3: SUBACK grants the requested QoS")
		require.NoError(t, b.Subscribe(ctxT(t), "p/q/+", 2, local.handler()))
		pub, _ := pahoConnect(t, addr, paho.Connect{ClientID: "p-pub", CleanStart: true}, nil)
		for q := byte(0); q <= 2; q++ {
			pahoPub(t, pub, fmt.Sprintf("p/q/%d", q), fmt.Sprintf("m%d", q), q, false)
		}
		pahoPub(t, pub, "p/down/x", "d", 2, false)
		want := []string{"p/q/0|m0|q0|rfalse", "p/q/1|m1|q1|rfalse", "p/q/2|m2|q2|rfalse", "p/down/x|d|q0|rfalse"}
		got := r.wait(t, 4)
		assert.ElementsMatch(t, want, got, "§3.8.4: delivered QoS = min(publish QoS, granted QoS)")
		assert.ElementsMatch(t, want[:3], local.wait(t, 3), "in-process subscriber sees network publishes")
	})

	t.Run("retained", func(t *testing.T) {
		pub, _ := pahoConnect(t, addr, paho.Connect{ClientID: "p-rpub", CleanStart: true}, nil)
		pahoPub(t, pub, "p/ret", "kept", 1, true)

		var r1 recorder
		s1, _ := pahoConnect(t, addr, paho.Connect{ClientID: "p-rs1", CleanStart: true}, &r1)
		pahoSub(t, s1, paho.SubscribeOptions{Topic: "p/ret", QoS: 1})
		assert.Equal(t, []string{"p/ret|kept|q1|rtrue"}, r1.wait(t, 1), "§3.3.1.3: retained message sent on subscribe with RETAIN 1")

		pahoPub(t, pub, "p/ret", "", 1, true) // §3.3.1.3: zero-byte retained clears it
		pahoPub(t, pub, "p/ret", "live", 1, false)
		r1.waitFor(t, "p/ret|live|q1|rfalse")

		var r2 recorder
		s2, _ := pahoConnect(t, addr, paho.Connect{ClientID: "p-rs2", CleanStart: true}, &r2)
		pahoSub(t, s2, paho.SubscribeOptions{Topic: "p/ret", QoS: 1})
		pahoPub(t, pub, "p/ret", "sentinel", 1, false)
		assert.Equal(t, []string{"p/ret|sentinel|q1|rfalse"}, r2.wait(t, 1), "cleared retained message must not be delivered")
	})

	t.Run("will", func(t *testing.T) {
		var r recorder
		w, _ := pahoConnect(t, addr, paho.Connect{ClientID: "p-wwatch", CleanStart: true}, &r)
		pahoSub(t, w, paho.SubscribeOptions{Topic: "p/will/#", QoS: 1})

		// Abnormal close → will published (§3.1.2.5).
		c1, _ := pahoConnect(t, addr, paho.Connect{ClientID: "p-w1", CleanStart: true,
			WillMessage: &paho.WillMessage{Topic: "p/will/1", Payload: []byte("gone"), QoS: 1}}, nil)
		c1.TerminateConnectionForTest()
		r.waitFor(t, "p/will/1|gone|q1|rfalse")

		// DISCONNECT 0x00 → will discarded (§3.14.4).
		c2, _ := pahoConnect(t, addr, paho.Connect{ClientID: "p-w2", CleanStart: true,
			WillMessage: &paho.WillMessage{Topic: "p/will/2", Payload: []byte("gone"), QoS: 1}}, nil)
		require.NoError(t, c2.Disconnect(&paho.Disconnect{ReasonCode: 0}))
		pub, _ := pahoConnect(t, addr, paho.Connect{ClientID: "p-wpub", CleanStart: true}, nil)
		time.Sleep(100 * time.Millisecond) // let the broker finish the DISCONNECT
		pahoPub(t, pub, "p/will/2", "sentinel", 1, false)
		got := r.waitFor(t, "p/will/2|sentinel|q1|rfalse")
		assert.Equal(t, []string{"p/will/1|gone|q1|rfalse", "p/will/2|sentinel|q1|rfalse"}, got)

		// Will Delay Interval (§3.1.3.2.2): published only after the delay.
		c3, _ := pahoConnect(t, addr, paho.Connect{ClientID: "p-w3", CleanStart: true,
			Properties:     &paho.ConnectProperties{SessionExpiryInterval: u32(60)},
			WillMessage:    &paho.WillMessage{Topic: "p/will/3", Payload: []byte("late"), QoS: 1},
			WillProperties: &paho.WillProperties{WillDelayInterval: u32(1)}}, nil)
		cut := time.Now()
		c3.TerminateConnectionForTest()
		r.waitFor(t, "p/will/3|late|q1|rfalse")
		assert.GreaterOrEqual(t, time.Since(cut), 900*time.Millisecond, "will sent before its delay")
	})

	t.Run("session resume", func(t *testing.T) {
		connect := paho.Connect{ClientID: "p-sess", CleanStart: false,
			Properties: &paho.ConnectProperties{SessionExpiryInterval: u32(60)}}
		var r0 recorder
		s, ca := pahoConnect(t, addr, connect, &r0)
		assert.False(t, ca.SessionPresent)
		pahoSub(t, s, paho.SubscribeOptions{Topic: "p/s/1", QoS: 1}, paho.SubscribeOptions{Topic: "p/s/2", QoS: 2})
		require.NoError(t, s.Disconnect(&paho.Disconnect{ReasonCode: 0}))

		pub, _ := pahoConnect(t, addr, paho.Connect{ClientID: "p-spub", CleanStart: true}, nil)
		for i := 1; i <= 3; i++ {
			pahoPub(t, pub, "p/s/1", fmt.Sprintf("a%d", i), 1, false)
			pahoPub(t, pub, "p/s/2", fmt.Sprintf("b%d", i), 2, false)
		}

		var r recorder
		_, ca = pahoConnect(t, addr, connect, &r)
		assert.True(t, ca.SessionPresent, "§3.2.2.1.1: session kept for Session Expiry Interval")
		r.wait(t, 6)
		time.Sleep(100 * time.Millisecond) // catch duplicates of QoS 2
		got := r.snapshot()
		assert.Equal(t, []string{"p/s/1|a1|q1|rfalse", "p/s/1|a2|q1|rfalse", "p/s/1|a3|q1|rfalse"},
			firstSeen(filterTopic(got, "p/s/1")), "§4.6: queued QoS 1 messages delivered in order")
		assert.Equal(t, []string{"p/s/2|b1|q2|rfalse", "p/s/2|b2|q2|rfalse", "p/s/2|b3|q2|rfalse"},
			filterTopic(got, "p/s/2"), "§4.3.3: QoS 2 exactly once, in order")
	})
}

// ------------------------------------------- our client ↔ mochi broker

func TestInterop_OurClientAgainstMochi(t *testing.T) {
	srv, addr := startMochi(t)

	t.Run("connect", func(t *testing.T) {
		dialOurs(t, addr, mqtt.ClientConfig{ClientID: "o-connect"})
	})

	t.Run("pubsub QoS 0/1/2", func(t *testing.T) {
		var r recorder
		sub := dialOurs(t, addr, mqtt.ClientConfig{ClientID: "o-sub"})
		for q := byte(0); q <= 2; q++ {
			require.NoError(t, sub.Subscribe(ctxT(t), fmt.Sprintf("o/q/%d", q), q, r.handler()))
		}
		require.NoError(t, sub.Subscribe(ctxT(t), "o/down/+", 0, r.handler()))
		pub := dialOurs(t, addr, mqtt.ClientConfig{ClientID: "o-pub"})
		for q := byte(0); q <= 2; q++ {
			require.NoError(t, pub.Publish(ctxT(t), fmt.Sprintf("o/q/%d", q), []byte(fmt.Sprintf("m%d", q)), q, false))
		}
		require.NoError(t, pub.Publish(ctxT(t), "o/down/x", []byte("d"), 2, false))
		assert.ElementsMatch(t,
			[]string{"o/q/0|m0|q0|rfalse", "o/q/1|m1|q1|rfalse", "o/q/2|m2|q2|rfalse", "o/down/x|d|q0|rfalse"},
			r.wait(t, 4), "§3.8.4: delivered QoS = min(publish QoS, granted QoS)")
	})

	t.Run("paho publisher to our subscriber", func(t *testing.T) {
		var r recorder
		sub := dialOurs(t, addr, mqtt.ClientConfig{ClientID: "o-psub"})
		require.NoError(t, sub.Subscribe(ctxT(t), "o/p/#", 2, r.handler()))
		pub, _ := pahoConnect(t, addr, paho.Connect{ClientID: "o-ppub", CleanStart: true}, nil)
		for i := 0; i < 5; i++ {
			pahoPub(t, pub, "o/p/x", strconv.Itoa(i), 2, false)
		}
		want := []string{"o/p/x|0|q2|rfalse", "o/p/x|1|q2|rfalse", "o/p/x|2|q2|rfalse", "o/p/x|3|q2|rfalse", "o/p/x|4|q2|rfalse"}
		r.wait(t, 5)
		time.Sleep(100 * time.Millisecond)
		assert.Equal(t, want, r.snapshot(), "§4.6 order, §4.3.3 exactly once")
	})

	t.Run("retained", func(t *testing.T) {
		pub := dialOurs(t, addr, mqtt.ClientConfig{ClientID: "o-rpub"})
		require.NoError(t, pub.Publish(ctxT(t), "o/ret", []byte("kept"), 1, true))

		var r1 recorder
		s1 := dialOurs(t, addr, mqtt.ClientConfig{ClientID: "o-rs1"})
		require.NoError(t, s1.Subscribe(ctxT(t), "o/ret", 1, r1.handler()))
		assert.Equal(t, []string{"o/ret|kept|q1|rtrue"}, r1.wait(t, 1), "§3.3.1.3")

		require.NoError(t, pub.Publish(ctxT(t), "o/ret", nil, 1, true))
		var r2 recorder
		s2 := dialOurs(t, addr, mqtt.ClientConfig{ClientID: "o-rs2"})
		require.NoError(t, s2.Subscribe(ctxT(t), "o/ret", 1, r2.handler()))
		require.NoError(t, pub.Publish(ctxT(t), "o/ret", []byte("sentinel"), 1, false))
		assert.Equal(t, []string{"o/ret|sentinel|q1|rfalse"}, r2.wait(t, 1), "cleared retained message must not be delivered")
	})

	t.Run("will", func(t *testing.T) {
		var r recorder
		w := dialOurs(t, addr, mqtt.ClientConfig{ClientID: "o-wwatch"})
		require.NoError(t, w.Subscribe(ctxT(t), "o/will/#", 1, r.handler()))

		// Network failure → will published (§3.1.2.5).
		p := newProxy(t, addr)
		dialOurs(t, p.addr(), mqtt.ClientConfig{ClientID: "o-w1",
			Will: &mqtt.Will{Topic: "o/will/1", Payload: []byte("gone"), QoS: 1}})
		p.drop()
		r.waitFor(t, "o/will/1|gone|q1|rfalse")

		// Close sends DISCONNECT 0x00 → will discarded (§3.14.4).
		c2 := dialOurs(t, addr, mqtt.ClientConfig{ClientID: "o-w2",
			Will: &mqtt.Will{Topic: "o/will/2", Payload: []byte("gone"), QoS: 1}})
		require.NoError(t, c2.Close())
		mochiClientGone(t, srv, "o-w2")
		require.NoError(t, w.Publish(ctxT(t), "o/will/2", []byte("sentinel"), 1, false))
		got := r.waitFor(t, "o/will/2|sentinel|q1|rfalse")
		assert.Equal(t, []string{"o/will/1|gone|q1|rfalse", "o/will/2|sentinel|q1|rfalse"}, firstSeen(got))
	})

	t.Run("session resume", func(t *testing.T) {
		p := newProxy(t, addr)
		var r recorder
		s := dialOurs(t, p.addr(), mqtt.ClientConfig{ClientID: "o-sess", SessionExpiry: time.Minute})
		require.NoError(t, s.Subscribe(ctxT(t), "o/s/1", 1, r.handler()))
		require.NoError(t, s.Subscribe(ctxT(t), "o/s/2", 2, r.handler()))

		p.pause()
		p.drop()
		mochiClientGone(t, srv, "o-sess")
		pub := dialOurs(t, addr, mqtt.ClientConfig{ClientID: "o-spub"})
		for i := 1; i <= 3; i++ {
			require.NoError(t, pub.Publish(ctxT(t), "o/s/1", []byte(fmt.Sprintf("a%d", i)), 1, false))
			require.NoError(t, pub.Publish(ctxT(t), "o/s/2", []byte(fmt.Sprintf("b%d", i)), 2, false))
		}
		p.resume()

		r.wait(t, 6)
		time.Sleep(100 * time.Millisecond) // catch duplicates of QoS 2
		got := r.snapshot()
		// Order is not asserted here: the reference broker re-sends a resumed
		// session's queued messages in arbitrary order (a paho subscriber sees
		// the same), which breaks §4.6 on its side. Order after resume is
		// asserted against our broker in TestInterop_PahoClientAgainstOurBroker.
		assert.ElementsMatch(t, []string{"o/s/1|a1|q1|rfalse", "o/s/1|a2|q1|rfalse", "o/s/1|a3|q1|rfalse"},
			firstSeen(filterTopic(got, "o/s/1")), "§4.3.2: queued QoS 1 messages delivered after resume")
		assert.ElementsMatch(t, []string{"o/s/2|b1|q2|rfalse", "o/s/2|b2|q2|rfalse", "o/s/2|b3|q2|rfalse"},
			filterTopic(got, "o/s/2"), "§4.3.3: QoS 2 exactly once")

		// The resumed connection still works for new traffic.
		require.NoError(t, s.Publish(ctxT(t), "o/s/1", []byte("after"), 1, false))
		r.waitFor(t, "o/s/1|after|q1|rfalse")
	})
}

// ------------------------------------- same scenario, both brokers

// scenarioResult is what one scripted run observed.
type scenarioResult struct {
	Subacks [][]byte
	Events  []string
}

// runScenario drives a fixed script with two paho clients (the neutral
// reference client) and returns the subscriber's deliveries. Every step that
// expects nothing is followed by a sentinel on the same topic, so the
// sentinel being the next delivery proves nothing else was sent (§4.6 orders
// messages per topic).
func runScenario(t *testing.T, addr string) scenarioResult {
	var r recorder
	var res scenarioResult
	pub, _ := pahoConnect(t, addr, paho.Connect{ClientID: "sc-pub", CleanStart: true}, nil)
	sub, _ := pahoConnect(t, addr, paho.Connect{ClientID: "sc-sub", CleanStart: true}, &r)
	subscribe := func(o paho.SubscribeOptions) { res.Subacks = append(res.Subacks, pahoSub(t, sub, o)) }
	n := 0
	expect := func(k int) { n += k; r.wait(t, n) }

	// 1. Retained message reaches a new subscription (§3.3.1.3, §3.8.4).
	pahoPub(t, pub, "sc/ret", "r1", 1, true)
	subscribe(paho.SubscribeOptions{Topic: "sc/ret", QoS: 1})
	expect(1)

	// 2. QoS downgrade to the granted QoS (§3.8.4).
	subscribe(paho.SubscribeOptions{Topic: "sc/q/+", QoS: 1})
	pahoPub(t, pub, "sc/q/a", "a0", 0, false)
	pahoPub(t, pub, "sc/q/a", "a1", 1, false)
	pahoPub(t, pub, "sc/q/a", "a2", 2, false)
	expect(3)

	// 3. Retain As Published (§3.8.3.1): RAP=1 keeps RETAIN, RAP=0 clears it on live delivery.
	subscribe(paho.SubscribeOptions{Topic: "sc/rap", QoS: 2, RetainAsPublished: true})
	pahoPub(t, pub, "sc/rap", "x", 2, true)
	expect(1)
	pahoPub(t, pub, "sc/q/b", "b", 1, true)
	expect(1)

	// 4. Retain Handling (§3.8.3.1): 1 = only for a new subscription, 2 = never, 0 = always.
	subscribe(paho.SubscribeOptions{Topic: "sc/ret", QoS: 1, RetainHandling: 1})
	pahoPub(t, pub, "sc/ret", "live1", 1, false)
	expect(1)
	subscribe(paho.SubscribeOptions{Topic: "sc/q/+", QoS: 1, RetainHandling: 2})
	pahoPub(t, pub, "sc/q/b", "live2", 1, false)
	expect(1)
	subscribe(paho.SubscribeOptions{Topic: "sc/rap", QoS: 2, RetainAsPublished: true, RetainHandling: 0})
	expect(1)

	// 5. No Local (§3.8.3.1).
	subscribe(paho.SubscribeOptions{Topic: "sc/nl", QoS: 1, NoLocal: true})
	pahoPub(t, sub, "sc/nl", "self", 1, false)
	pahoPub(t, pub, "sc/nl", "other", 1, false)
	expect(1)

	// 6. Unsubscribe stops delivery (§3.10.4).
	ua, err := sub.Unsubscribe(ctxT(t), &paho.Unsubscribe{Topics: []string{"sc/q/+"}})
	require.NoError(t, err)
	res.Subacks = append(res.Subacks, ua.Reasons)
	pahoPub(t, pub, "sc/q/a", "gone", 1, false)
	pahoPub(t, pub, "sc/nl", "after-unsub", 1, false)
	expect(1)

	// 7. Zero-byte retained is delivered normally and clears the retained message (§3.3.1.3).
	pahoPub(t, pub, "sc/ret", "", 1, true)
	expect(1)
	ua, err = sub.Unsubscribe(ctxT(t), &paho.Unsubscribe{Topics: []string{"sc/ret"}})
	require.NoError(t, err)
	res.Subacks = append(res.Subacks, ua.Reasons)
	subscribe(paho.SubscribeOptions{Topic: "sc/ret", QoS: 1})
	pahoPub(t, pub, "sc/ret", "end", 1, false)
	expect(1)

	time.Sleep(100 * time.Millisecond) // anything late would show up now
	res.Events = r.snapshot()
	return res
}

func TestInterop_SameScenarioBothBrokers(t *testing.T) {
	var ours, ref scenarioResult
	t.Run("ours", func(t *testing.T) {
		_, addr := startOurBroker(t)
		ours = runScenario(t, addr)
	})
	t.Run("mochi", func(t *testing.T) {
		_, addr := startMochi(t)
		ref = runScenario(t, addr)
	})
	if t.Failed() {
		return
	}
	want := []string{
		"sc/ret|r1|q1|rtrue",
		"sc/q/a|a0|q0|rfalse", "sc/q/a|a1|q1|rfalse", "sc/q/a|a2|q1|rfalse",
		"sc/rap|x|q2|rtrue",
		"sc/q/b|b|q1|rfalse",
		"sc/ret|live1|q1|rfalse",
		"sc/q/b|live2|q1|rfalse",
		"sc/rap|x|q2|rtrue",
		"sc/nl|other|q1|rfalse",
		"sc/nl|after-unsub|q1|rfalse",
		"sc/ret||q1|rfalse",
		"sc/ret|end|q1|rfalse",
	}
	assert.Equal(t, want, ref.Events, "reference broker deviates from the spec-derived script")
	assert.Equal(t, ref.Events, ours.Events, "delivery sequence differs from the reference broker")
	assert.Equal(t, ref.Subacks, ours.Subacks, "SUBACK/UNSUBACK reason codes differ from the reference broker")
}

// ------------------------------------------------------------ mosquitto

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func TestInterop_Mosquitto(t *testing.T) {
	bin, err := exec.LookPath("mosquitto")
	if err != nil {
		t.Skip("mosquitto not in PATH")
	}

	t.Run("our client against mosquitto", func(t *testing.T) {
		port := freePort(t)
		conf := filepath.Join(t.TempDir(), "mosquitto.conf")
		require.NoError(t, os.WriteFile(conf, []byte(fmt.Sprintf("listener %d 127.0.0.1\nallow_anonymous true\n", port)), 0o600))
		cmd := exec.Command(bin, "-c", conf)
		require.NoError(t, cmd.Start())
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		addr := fmt.Sprintf("127.0.0.1:%d", port)
		require.Eventually(t, func() bool {
			c, err := net.Dial("tcp", addr)
			if err == nil {
				_ = c.Close()
			}
			return err == nil
		}, waitTimeout, 20*time.Millisecond, "mosquitto did not start")

		var r recorder
		sub := dialOurs(t, addr, mqtt.ClientConfig{ClientID: "m-sub"})
		require.NoError(t, sub.Subscribe(ctxT(t), "m/#", 2, r.handler()))
		pub := dialOurs(t, addr, mqtt.ClientConfig{ClientID: "m-pub"})
		for q := byte(0); q <= 2; q++ {
			require.NoError(t, pub.Publish(ctxT(t), fmt.Sprintf("m/%d", q), []byte("x"), q, false))
		}
		require.NoError(t, pub.Publish(ctxT(t), "m/ret", []byte("kept"), 1, true))
		assert.ElementsMatch(t, []string{"m/0|x|q0|rfalse", "m/1|x|q1|rfalse", "m/2|x|q2|rfalse", "m/ret|kept|q1|rfalse"}, r.wait(t, 4))

		var r2 recorder
		s2 := dialOurs(t, addr, mqtt.ClientConfig{ClientID: "m-sub2"})
		require.NoError(t, s2.Subscribe(ctxT(t), "m/ret", 1, r2.handler()))
		assert.Equal(t, []string{"m/ret|kept|q1|rtrue"}, r2.wait(t, 1), "§3.3.1.3")
	})

	t.Run("mosquitto clients against our broker", func(t *testing.T) {
		pubBin, err := exec.LookPath("mosquitto_pub")
		if err != nil {
			t.Skip("mosquitto_pub not in PATH")
		}
		b, addr := startOurBroker(t)
		host, port, _ := net.SplitHostPort(addr)
		var r recorder
		require.NoError(t, b.Subscribe(ctxT(t), "mq/#", 2, r.handler()))
		for q := 0; q <= 2; q++ {
			out, err := exec.Command(pubBin, "-V", "mqttv5", "-h", host, "-p", port,
				"-t", fmt.Sprintf("mq/%d", q), "-m", "hi", "-q", strconv.Itoa(q)).CombinedOutput()
			require.NoError(t, err, "%s", out)
		}
		assert.ElementsMatch(t, []string{"mq/0|hi|q0|rfalse", "mq/1|hi|q1|rfalse", "mq/2|hi|q2|rfalse"}, r.wait(t, 3))

		subBin, err := exec.LookPath("mosquitto_sub")
		if err != nil {
			return
		}
		require.NoError(t, b.Publish(ctxT(t), "mq/ret", []byte("kept"), 1, true))
		out, err := exec.Command(subBin, "-V", "mqttv5", "-h", host, "-p", port,
			"-t", "mq/ret", "-q", "1", "-C", "1", "-W", "5").CombinedOutput()
		require.NoError(t, err, "%s", out)
		assert.Equal(t, "kept", strings.TrimSpace(string(out)))
	})
}
