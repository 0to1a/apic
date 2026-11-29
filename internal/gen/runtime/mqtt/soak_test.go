package mqtt

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Soak size: soakClients clients, each publishing soakMessages messages.
const (
	soakClients  = 20
	soakMessages = 500
)

// TestSoak runs our clients against our broker in a ring (client i publishes
// to client i+1's topic, QoS seq%3) and restarts the broker on the same
// address and DataDir midway. Every QoS 1 message must arrive at least once,
// every QoS 2 message exactly once, QoS 0 at most once, and no goroutine may
// outlive Close.
func TestSoak(t *testing.T) {
	if testing.Short() {
		t.Skip("soak test skipped with -short")
	}
	// Let goroutines of earlier tests wind down, so the baseline stays strict.
	base := runtime.NumGoroutine()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		time.Sleep(50 * time.Millisecond)
		n := runtime.NumGoroutine()
		if n >= base {
			break
		}
		base = n
	}
	clientFastReconnect(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dir := t.TempDir()

	b1, err := NewBroker(BrokerConfig{Listen: "127.0.0.1:0", DataDir: dir, Logger: testLogger{t}})
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	t.Cleanup(func() { b1.Close() }) // on Fatal paths; Close is idempotent
	if err := b1.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	addr := b1.Addr().String()

	var mu sync.Mutex
	got := map[string]int{} // "<publisher> <seq>" → deliveries
	clients := make([]*Client, soakClients)
	for i := range clients {
		// Fixed IDs with a session for publishers too: a clean-start client
		// would reissue its in-flight QoS 2 as new messages after the restart.
		c, err := Dial(ctx, ClientConfig{URL: "tcp://" + addr, ClientID: fmt.Sprintf("soak-%d", i), SessionExpiry: time.Hour, Logger: testLogger{t}})
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		clients[i] = c
		t.Cleanup(func() { c.Close() })
		if err := c.Subscribe(ctx, fmt.Sprintf("soak/%d", i), 2, func(_ context.Context, m *Message) error {
			mu.Lock()
			got[string(m.Payload)]++
			mu.Unlock()
			return nil
		}); err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
	}

	var sent atomic.Int64
	errs := make(chan error, soakClients)
	var wg sync.WaitGroup
	for i, c := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			topic := fmt.Sprintf("soak/%d", (i+1)%soakClients)
			for seq := 0; seq < soakMessages; seq++ {
				if err := c.Publish(ctx, topic, []byte(fmt.Sprintf("%d %d", i, seq)), byte(seq%3), false); err != nil {
					errs <- fmt.Errorf("client %d message %d: %w", i, seq, err)
					return
				}
				sent.Add(1)
			}
		}()
	}

	start := time.Now()
	for sent.Load() < soakClients*soakMessages/2 && time.Since(start) < time.Minute {
		time.Sleep(time.Millisecond)
	}
	if err := b1.Close(); err != nil {
		t.Errorf("broker Close: %v", err)
	}
	restartedAt := sent.Load()
	var b2 *Broker
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if b2, err = NewBroker(BrokerConfig{Listen: addr, DataDir: dir, Logger: testLogger{t}}); err != nil {
			t.Fatalf("NewBroker: %v", err)
		}
		if err = b2.Start(); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restart on %s: %v", addr, err)
		}
	}
	t.Cleanup(func() { b2.Close() })

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	published := time.Since(start)

	missing := func() []string {
		mu.Lock()
		defer mu.Unlock()
		var out []string
		for i := 0; i < soakClients; i++ {
			for seq := 0; seq < soakMessages; seq++ {
				if k := fmt.Sprintf("%d %d", i, seq); seq%3 != 0 && got[k] == 0 {
					out = append(out, k)
				}
			}
		}
		return out
	}
	for deadline := time.Now().Add(30 * time.Second); len(missing()) > 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			m := missing()
			t.Errorf("%d QoS ≥1 messages never delivered, e.g. %v", len(m), m[:min(len(m), 10)])
			break
		}
	}

	for _, c := range clients {
		c.Close() // drains running Handlers, so late duplicates are counted
	}
	if err := b2.Close(); err != nil {
		t.Errorf("broker Close: %v", err)
	}

	var dups []string
	qos0 := 0
	for k, n := range got {
		var i, seq int
		fmt.Sscanf(k, "%d %d", &i, &seq)
		if seq%3 == 0 {
			qos0++
		}
		if n > 1 && seq%3 != 1 {
			dups = append(dups, fmt.Sprintf("%s (QoS %d) ×%d", k, seq%3, n))
		}
	}
	if len(dups) > 0 {
		t.Errorf("%d QoS 0/2 messages delivered more than once, e.g. %v", len(dups), dups[:min(len(dups), 10)])
	}

	// Goroutines exit asynchronously after Close; poll before calling it a leak.
	const tolerance = 2
	n := runtime.NumGoroutine()
	for deadline := time.Now().Add(5 * time.Second); n > base+tolerance && time.Now().Before(deadline); n = runtime.NumGoroutine() {
		time.Sleep(20 * time.Millisecond)
	}
	t.Logf("%d clients × %d messages, broker restarted after %d publishes, all published in %v, %d of %d QoS 0 delivered, goroutines %d (baseline %d)",
		soakClients, soakMessages, restartedAt, published.Round(time.Millisecond), qos0, soakClients*((soakMessages+2)/3), n, base)
	if n > base+tolerance {
		buf := make([]byte, 1<<20)
		t.Errorf("%d goroutines after Close, baseline %d:\n%s", n, base, buf[:runtime.Stack(buf, true)])
	}
}
