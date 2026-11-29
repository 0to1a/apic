package mqtt

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// sessionOf returns the broker's session for id, or nil.
func sessionOf(b *Broker, id string) *session {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sessions[id]
}

func TestStore_RestartKeepsRetainedAndSessions(t *testing.T) {
	shortStoreDelay(t, time.Millisecond) // snapshots run during the traffic too
	dir := t.TempDir()
	b := startBroker(t, BrokerConfig{DataDir: dir})
	p := joinAs(t, b, "p", Properties{})
	pub(t, p, &Publish{Topic: "r/kept", QoS: 1, Retain: true, Payload: []byte("retained"), Properties: Properties{ContentType: "text/plain"}})
	s, _ := joinSession(t, b, "s", true, 3600)
	sub(t, s, Properties{}, SubscribeFilter{Filter: "q/#"}) // replaced: the new options are stored
	sub(t, s, Properties{SubscriptionIdentifier: []uint32{7}}, SubscribeFilter{Filter: "q/#", MaximumQoS: 2, NoLocal: true})
	pub(t, p, &Publish{Topic: "q/1", QoS: 1, Payload: []byte("inflight")})
	inflight := recvType[*Publish](t, s) // never acked: in flight at shutdown
	s.Close()
	waitFor(t, "s to go offline", offline(b, "s"))
	pub(t, p, &Publish{Topic: "q/2", QoS: 1, Payload: []byte("queued")})
	b.Close()

	b = startBroker(t, BrokerConfig{DataDir: dir})
	ss := sessionOf(b, "s")
	if ss == nil {
		t.Fatal("session s not restored")
	}
	ss.mu.Lock()
	held := ss.held
	ss.mu.Unlock()
	if want := len("q/1inflightq/2queued"); held != want {
		t.Fatalf("held %d bytes after restart, want %d", held, want)
	}

	s, ack := joinSession(t, b, "s", false, 3600)
	if !ack.SessionPresent {
		t.Fatal("Session Present 0 after restart")
	}
	got := recvType[*Publish](t, s)
	if !got.Dup || got.PacketID != inflight.PacketID || string(got.Payload) != "inflight" || !slices.Equal(got.Properties.SubscriptionIdentifier, []uint32{7}) {
		t.Fatalf("resent %+v, want DUP of %+v", got, inflight)
	}
	queued := recvType[*Publish](t, s)
	if queued.Dup || string(queued.Payload) != "queued" || queued.QoS != 1 || queued.PacketID == inflight.PacketID || !slices.Equal(queued.Properties.SubscriptionIdentifier, []uint32{7}) {
		t.Fatalf("queued message %+v", queued)
	}
	send(t, s, &Puback{PacketID: got.PacketID})
	send(t, s, &Puback{PacketID: queued.PacketID})

	// The restored subscription keeps its options: No Local and the identifier.
	pub(t, s, &Publish{Topic: "q/self", QoS: 1, Payload: []byte("self")})
	p = joinAs(t, b, "p", Properties{})
	pub(t, p, &Publish{Topic: "q/3", QoS: 1, Payload: []byte("live")})
	if live := expectPub(t, s, "q/3", "live"); !slices.Equal(live.Properties.SubscriptionIdentifier, []uint32{7}) {
		t.Fatalf("live message identifiers %v, want [7]", live.Properties.SubscriptionIdentifier)
	}

	w := joinAs(t, b, "w", Properties{})
	sub(t, w, Properties{}, SubscribeFilter{Filter: "r/#", MaximumQoS: 1})
	if r := expectPub(t, w, "r/kept", "retained"); !r.Retain || r.Properties.ContentType != "text/plain" {
		t.Fatalf("retained message %+v", r)
	}
}

// TestStore_QoS2MidFlight is Review Focus 4: a restart in the middle of QoS 2
// flows, in both directions, completes them without delivering twice.
func TestStore_QoS2MidFlight(t *testing.T) {
	shortStoreDelay(t, time.Millisecond)
	ctx := context.Background()
	dir := t.TempDir()
	b := startBroker(t, BrokerConfig{DataDir: dir})
	h, handled := collect()
	if err := b.Subscribe(ctx, "q", 2, h); err != nil {
		t.Fatal(err)
	}
	s, _ := joinSession(t, b, "s", true, 3600)
	sub(t, s, Properties{}, SubscribeFilter{Filter: "q", MaximumQoS: 2})
	p, _ := joinSession(t, b, "p", true, 3600)
	send(t, p, &Publish{Topic: "q", QoS: 2, PacketID: 7, Payload: []byte("once")})
	if r := recvType[*Pubrec](t, p); r.PacketID != 7 || r.ReasonCode != Success {
		t.Fatalf("PUBREC %+v", r)
	}
	expectLocal(t, handled, "q", "once")
	out := recvType[*Publish](t, s)
	send(t, s, &Pubrec{PacketID: out.PacketID})
	recvType[*Pubrel](t, s) // the broker has the PUBREC; PUBCOMP is withheld
	b.Close()

	b = startBroker(t, BrokerConfig{DataDir: dir})
	h, handled = collect()
	if err := b.Subscribe(ctx, "q", 2, h); err != nil {
		t.Fatal(err)
	}
	// Publisher: a DUP of the PUBLISH is acknowledged and not routed again
	// [MQTT-4.3.3-10]; PUBREL finds the id.
	p, ack := joinSession(t, b, "p", false, 3600)
	if !ack.SessionPresent {
		t.Fatal("publisher: Session Present 0 after restart")
	}
	send(t, p, &Publish{Dup: true, Topic: "q", QoS: 2, PacketID: 7, Payload: []byte("once")})
	if r := recvType[*Pubrec](t, p); r.PacketID != 7 || r.ReasonCode != Success {
		t.Fatalf("PUBREC for the DUP %+v", r)
	}
	send(t, p, &Pubrel{PacketID: 7})
	if c := recvType[*Pubcomp](t, p); c.PacketID != 7 || c.ReasonCode != Success {
		t.Fatalf("PUBCOMP %+v, want success", c)
	}

	// Subscriber: PUBREL is resent, not the PUBLISH [MQTT-4.3.3-6].
	s, ack = joinSession(t, b, "s", false, 3600)
	if !ack.SessionPresent {
		t.Fatal("subscriber: Session Present 0 after restart")
	}
	if r := recvType[*Pubrel](t, s); r.PacketID != out.PacketID {
		t.Fatalf("PUBREL id %d, want %d", r.PacketID, out.PacketID)
	}
	send(t, s, &Pubcomp{PacketID: out.PacketID})
	send(t, s, &Pingreq{})
	recvType[*Pingresp](t, s) // no PUBLISH before it: nothing redelivered

	// The in-process handler saw the message once: a marker is next.
	if err := b.Publish(ctx, "q", []byte("marker"), 0, false); err != nil {
		t.Fatal(err)
	}
	expectLocal(t, handled, "q", "marker")
}

// shortStoreDelay makes the debounced snapshot run every d until the test
// ends. Call it before startBroker.
func shortStoreDelay(t *testing.T, d time.Duration) {
	storeDelay = d
	t.Cleanup(func() { storeDelay = time.Second })
}

func TestStore_AtomicWrite(t *testing.T) {
	shortStoreDelay(t, 10*time.Millisecond)
	dir := t.TempDir()
	b := startBroker(t, BrokerConfig{DataDir: dir})
	p := joinAs(t, b, "p", Properties{})
	pub(t, p, &Publish{Topic: "a", Retain: true, Payload: []byte("x")})
	retained := filepath.Join(dir, "retained.json")
	waitFor(t, "the debounced snapshot", func() bool { // without Close
		data, _ := os.ReadFile(retained)
		return bytes.Contains(data, []byte(`"Topic":"a"`))
	})
	b.Close()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if want := []string{"inflight.json", "retained.json", "sessions.json"}; !slices.Equal(names, want) {
		t.Fatalf("DataDir holds %v, want %v", names, want)
	}

	for _, bad := range []string{"{not json", `{"Version":2}`} {
		if err := os.WriteFile(retained, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := NewBroker(BrokerConfig{Listen: "127.0.0.1:0", DataDir: dir}); err == nil || !strings.Contains(err.Error(), retained) {
			t.Fatalf("NewBroker with bucket %s: %v, want an error naming %s", bad, err, retained)
		}
	}
}

// TestStore_DeadlinesSurviveRestart: Session Expiry and Will Delay count from
// the disconnect (here the shutdown), not from the restart (R25).
func TestStore_DeadlinesSurviveRestart(t *testing.T) {
	shortIntervals(t, 500*time.Millisecond)
	dir := t.TempDir()
	b := startBroker(t, BrokerConfig{DataDir: dir})
	one := uint32(1)
	nc := dialBroker(t, b)
	if ack := connect(t, nc, &Connect{
		CleanStart: true, ClientID: "gone", Properties: expiryProps(1),
		WillFlag: true, WillTopic: "w/gone", WillPayload: []byte("bye"), WillQoS: 1, WillRetain: true,
		WillProperties: Properties{WillDelayInterval: &one},
	}); ack.ReasonCode != Success {
		t.Fatalf("CONNACK 0x%02X", byte(ack.ReasonCode))
	}
	joinSession(t, b, "kept", true, 3600)
	b.Close()
	time.Sleep(600 * time.Millisecond) // past both deadlines of "gone"

	b = startBroker(t, BrokerConfig{DataDir: dir})
	for deadline := time.Now().Add(250 * time.Millisecond); sessionOf(b, "gone") != nil; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("expired session not ended at restart: its timer counts from the restart")
		}
	}
	w := joinAs(t, b, "w", Properties{})
	sub(t, w, Properties{}, SubscribeFilter{Filter: "w/#", MaximumQoS: 1})
	expectPub(t, w, "w/gone", "bye") // the will, retained
	if _, ack := joinSession(t, b, "kept", false, 3600); !ack.SessionPresent {
		t.Fatal("Session Present 0 for a session that has not expired")
	}
}
