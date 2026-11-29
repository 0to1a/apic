package mqtt

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strconv"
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

	for _, bad := range []struct{ file, data string }{
		{"retained.json", "{not json"},
		{"retained.json", `{"Version":2}`},
		{"sessions.json", `{"Version":1,"Items":[{"ID":"a"},{"ID":"a"}]}`},
		{"sessions.json", `{"Version":1,"Items":[{"ID":"a","Subs":[{"Filter":"x","MaximumQoS":3}]}]}`},
		{"sessions.json", `{"Version":1,"Items":[{"ID":"a","Subs":[{"Filter":"x","RetainHandling":3}]}]}`},
	} {
		empty := t.TempDir()
		path := filepath.Join(empty, bad.file)
		if err := os.WriteFile(path, []byte(bad.data), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := NewBroker(BrokerConfig{Listen: "127.0.0.1:0", DataDir: empty}); err == nil || !strings.Contains(err.Error(), path) {
			t.Fatalf("NewBroker with %s %s: %v, want an error naming %s", bad.file, bad.data, err, path)
		}
	}
}

// TestStore_CrashWhileHandlerRuns (R30): a snapshot taken while an
// in-process handler still runs for an inbound QoS 2 message must not store
// its id, or after a crash the resent PUBLISH would be acknowledged without
// the handler ever seeing it.
func TestStore_CrashWhileHandlerRuns(t *testing.T) {
	shortStoreDelay(t, time.Hour) // snapshots only when the test takes one
	ctx := context.Background()
	dir := t.TempDir()
	b := startBroker(t, BrokerConfig{DataDir: dir})
	entered, release := make(chan struct{}, 1), make(chan struct{})
	if err := b.Subscribe(ctx, "q", 2, func(context.Context, *Message) error {
		entered <- struct{}{}
		<-release
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	p, _ := joinSession(t, b, "p", true, 3600)
	send(t, p, &Publish{Topic: "q", QoS: 2, PacketID: 7, Payload: []byte("once")})
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not called")
	}
	sub(t, p, Properties{}, SubscribeFilter{Filter: "z"}) // its SUBACK: the read loop is past the PUBLISH
	if err := b.save(true); err != nil {
		t.Fatal(err)
	}
	crashed := t.TempDir() // the DataDir as a crash now would leave it
	for _, name := range []string{"sessions.json", "inflight.json", "retained.json"} {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(crashed, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	close(release)
	b.Close()

	b = startBroker(t, BrokerConfig{DataDir: crashed})
	h, handled := collect()
	if err := b.Subscribe(ctx, "q", 2, h); err != nil {
		t.Fatal(err)
	}
	p, ack := joinSession(t, b, "p", false, 3600)
	if !ack.SessionPresent {
		t.Fatal("Session Present 0 after the crash")
	}
	send(t, p, &Publish{Dup: true, Topic: "q", QoS: 2, PacketID: 7, Payload: []byte("once")})
	expectLocal(t, handled, "q", "once") // routed again: a duplicate at worst, never a loss
	if r := recvType[*Pubrec](t, p); r.PacketID != 7 || r.ReasonCode != Success {
		t.Fatalf("PUBREC %+v", r)
	}
}

// TestStore_StaleQueueSkipped: the queue bucket written by an earlier
// session with the same Client ID (only sessions.json was replaced, as a
// crash between the two renames leaves it) is not given to the new session.
func TestStore_StaleQueueSkipped(t *testing.T) {
	dir := t.TempDir()
	inflight := filepath.Join(dir, "inflight.json")
	b := startBroker(t, BrokerConfig{DataDir: dir})
	s, _ := joinSession(t, b, "s", true, 3600)
	sub(t, s, Properties{}, SubscribeFilter{Filter: "q", MaximumQoS: 1})
	s.Close()
	waitFor(t, "s to go offline", offline(b, "s"))
	pub(t, joinAs(t, b, "p", Properties{}), &Publish{Topic: "q", QoS: 1, Payload: []byte("stale")})
	b.Close()
	old, err := os.ReadFile(inflight)
	if err != nil {
		t.Fatal(err)
	}

	b = startBroker(t, BrokerConfig{DataDir: dir})
	joinSession(t, b, "s", true, 3600) // Clean Start: the queued message is discarded
	b.Close()
	if err := os.WriteFile(inflight, old, 0o600); err != nil {
		t.Fatal(err)
	}

	b = startBroker(t, BrokerConfig{DataDir: dir})
	s, ack := joinSession(t, b, "s", false, 3600)
	if !ack.SessionPresent {
		t.Fatal("Session Present 0 after restart")
	}
	send(t, s, &Pingreq{})
	recvType[*Pingresp](t, s) // not the discarded message
}

// TestStore_DataDirWithGlobChars: the stale temporary file sweep only
// touches DataDir itself, whatever characters its path holds.
func TestStore_DataDirWithGlobChars(t *testing.T) {
	base := t.TempDir()
	dir, lookalike := filepath.Join(base, "data[x]"), filepath.Join(base, "datax")
	for _, d := range []string{dir, lookalike} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(d, "sessions.json.1.tmp"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	b, err := NewBroker(BrokerConfig{Listen: "127.0.0.1:0", DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	b.Close()
	if _, err := os.Stat(filepath.Join(lookalike, "sessions.json.1.tmp")); err != nil {
		t.Fatalf("file outside DataDir: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "sessions.json.1.tmp")); err == nil {
		t.Fatal("stale temporary file in DataDir not removed")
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

// TestStore_PublishRacingClose: every application Publish that returned nil
// is in the final snapshot; later ones fail.
func TestStore_PublishRacingClose(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	b := startBroker(t, BrokerConfig{DataDir: dir})
	last := make(chan int)
	go func() {
		n := 0
		for b.Publish(ctx, "r", []byte(strconv.Itoa(n+1)), 1, true) == nil {
			n++
		}
		last <- n
	}()
	time.Sleep(20 * time.Millisecond)
	b.Close()
	n := <-last
	if n == 0 {
		t.Fatal("no Publish before Close")
	}
	b = startBroker(t, BrokerConfig{DataDir: dir})
	h, got := collect()
	if err := b.Subscribe(ctx, "r", 1, h); err != nil {
		t.Fatal(err)
	}
	expectLocal(t, got, "r", strconv.Itoa(n))
}

// blockQ subscribes a handler to "q" that blocks until release is closed and
// returns a channel signalled on each call.
func blockQ(t *testing.T, b *Broker, release chan struct{}) chan struct{} {
	t.Helper()
	entered := make(chan struct{}, 4)
	if err := b.Subscribe(context.Background(), "q", 2, func(context.Context, *Message) error {
		entered <- struct{}{}
		<-release
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return entered
}

func waitEntered(t *testing.T, entered chan struct{}) {
	t.Helper()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not called")
	}
}

// TestStore_DupOnNewConnectionMidHandler (R30): a DUP resent on a resumed
// connection while the original handler still runs does not make the id
// storable.
func TestStore_DupOnNewConnectionMidHandler(t *testing.T) {
	shortStoreDelay(t, time.Hour)
	dir := t.TempDir()
	b := startBroker(t, BrokerConfig{DataDir: dir})
	release := make(chan struct{})
	entered := blockQ(t, b, release)
	p, _ := joinSession(t, b, "p", true, 3600)
	send(t, p, &Publish{Topic: "q", QoS: 2, PacketID: 7, Payload: []byte("once")})
	waitEntered(t, entered)
	p, _ = joinSession(t, b, "p", false, 3600) // takes the session over
	send(t, p, &Publish{Dup: true, Topic: "q", QoS: 2, PacketID: 7, Payload: []byte("once")})
	recvType[*Pubrec](t, p) // sent at once on the new connection (R23)
	if err := b.save(true); err != nil {
		t.Fatal(err)
	}
	crashed := t.TempDir()
	for _, name := range []string{"sessions.json", "inflight.json", "retained.json"} {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(crashed, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	close(release)
	b.Close()

	b = startBroker(t, BrokerConfig{DataDir: crashed})
	h, handled := collect()
	if err := b.Subscribe(context.Background(), "q", 2, h); err != nil {
		t.Fatal(err)
	}
	p, _ = joinSession(t, b, "p", false, 3600)
	send(t, p, &Publish{Dup: true, Topic: "q", QoS: 2, PacketID: 7, Payload: []byte("once")})
	expectLocal(t, handled, "q", "once")
}

// TestStore_SettledIdIsSaved: once the handler returns, the id is saved
// without any other change prompting a snapshot.
func TestStore_SettledIdIsSaved(t *testing.T) {
	shortStoreDelay(t, 5*time.Millisecond)
	dir := t.TempDir()
	b := startBroker(t, BrokerConfig{DataDir: dir})
	release := make(chan struct{})
	entered := blockQ(t, b, release)
	p, _ := joinSession(t, b, "p", true, 3600)
	send(t, p, &Publish{Topic: "q", QoS: 2, PacketID: 7, Payload: []byte("once")})
	waitEntered(t, entered)
	time.Sleep(50 * time.Millisecond) // snapshots exclude the id meanwhile
	close(release)
	recvType[*Pubrec](t, p)
	waitFor(t, "the id in inflight.json", func() bool {
		data, _ := os.ReadFile(filepath.Join(dir, "inflight.json"))
		return bytes.Contains(data, []byte(`"Inbound":[7]`))
	})
}
