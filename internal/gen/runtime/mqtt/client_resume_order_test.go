package mqtt

import (
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"
)

// cutProxy forwards TCP connections to target until cut, then refuses them
// until restore: a network outage the client cannot see coming.
type cutProxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	down   bool
	conns  []net.Conn
}

func newCutProxy(t *testing.T, target string) *cutProxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	p := &cutProxy{ln: ln, target: target}
	t.Cleanup(func() { ln.Close(); p.cut() })
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			p.mu.Lock()
			if p.down {
				p.mu.Unlock()
				nc.Close()
				continue
			}
			up, err := net.Dial("tcp", target)
			if err != nil {
				p.mu.Unlock()
				nc.Close()
				continue
			}
			p.conns = append(p.conns, nc, up)
			p.mu.Unlock()
			go func() { io.Copy(up, nc); up.Close() }()
			go func() { io.Copy(nc, up); nc.Close() }()
		}
	}()
	return p
}

func (p *cutProxy) url() string { return "tcp://" + p.ln.Addr().String() }

func (p *cutProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = true
	for _, c := range p.conns {
		c.Close()
	}
	p.conns = nil
}

func (p *cutProxy) restore() {
	p.mu.Lock()
	p.down = false
	p.mu.Unlock()
}

// resumeLog records "<topic> <seq>" deliveries in arrival order.
type resumeLog struct {
	mu  sync.Mutex
	got map[string][]int // topic → seqs in arrival order
}

func (l *resumeLog) handler(_ context.Context, m *Message) error {
	seq, err := strconv.Atoi(string(m.Payload))
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.got[m.Topic] = append(l.got[m.Topic], seq)
	l.mu.Unlock()
	return nil
}

// distinct reports how many different seqs arrived on topic.
func (l *resumeLog) distinct(topic string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	seen := map[int]bool{}
	for _, s := range l.got[topic] {
		seen[s] = true
	}
	return len(seen)
}

// TestClient_ResumeDeliversInOrder (R32): messages our broker queues for our
// offline client reach its Handler after the resume in publish order per
// topic [MQTT-4.6.0-6]: QoS 2 exactly once, QoS 1 at least once with the
// first-seen order intact. "cut": the same Client loses its connection and
// reconnects on its own. "close": the Client closes and a new one (a
// restarted process) resumes the session.
func TestClient_ResumeDeliversInOrder(t *testing.T) {
	for _, mode := range []string{"cut", "close"} {
		t.Run(mode, func(t *testing.T) { testResumeOrder(t, mode) })
	}
}

func testResumeOrder(t *testing.T, mode string) {
	const n = 50
	const id = "resume-order"
	topics := map[byte]string{1: "resume/q1", 2: "resume/q2"}
	clientFastReconnect(t)
	ctx := clientTestCtx(t)
	b := startBroker(t, BrokerConfig{})
	proxy := newCutProxy(t, b.Addr().String())
	log := &resumeLog{got: map[string][]int{}}
	cfg := ClientConfig{URL: proxy.url(), ClientID: id, SessionExpiry: time.Hour}
	subscribe := func(c *Client) {
		for qos, topic := range topics {
			if err := c.Subscribe(ctx, topic, qos, log.handler); err != nil {
				t.Fatalf("Subscribe: %v", err)
			}
		}
	}

	c := clientTestDial(t, cfg)
	subscribe(c)
	if mode == "cut" {
		proxy.cut()
	} else {
		c.Close()
	}
	waitFor(t, "the client to go offline", offline(b, id))

	pub := clientTestDial(t, ClientConfig{URL: clientBrokerURL(b)})
	for i := 0; i < n; i++ {
		for _, qos := range []byte{1, 2} {
			if err := pub.Publish(ctx, topics[qos], []byte(strconv.Itoa(i)), qos, false); err != nil {
				t.Fatalf("Publish: %v", err)
			}
		}
	}

	proxy.restore()
	if mode == "close" {
		subscribe(clientTestDial(t, cfg)) // R28: queued messages wait for the Subscribe
	}

	deadline := time.Now().Add(10 * time.Second)
	for log.distinct(topics[1]) < n || log.distinct(topics[2]) < n {
		if time.Now().After(deadline) {
			t.Fatalf("got %d QoS 1 and %d QoS 2 of %d", log.distinct(topics[1]), log.distinct(topics[2]), n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond) // let late duplicates show up

	log.mu.Lock()
	defer log.mu.Unlock()
	var first []int
	seen := map[int]bool{}
	for _, s := range log.got[topics[1]] {
		if !seen[s] {
			seen[s] = true
			first = append(first, s)
		}
	}
	want := make([]int, n)
	for i := range want {
		want[i] = i
	}
	if fmt.Sprint(first) != fmt.Sprint(want) {
		t.Errorf("QoS 1 first-seen order %v, want %v", first, want)
	}
	if got := log.got[topics[2]]; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("QoS 2 deliveries %v, want %v exactly once, in order", got, want)
	}
}
