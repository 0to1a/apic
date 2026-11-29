package mqtt

import (
	"net"
	"testing"
	"time"
)

// joinWithWill connects id with a will on topic and the given Session Expiry
// and Will Delay (in intervalUnit seconds).
func joinWithWill(t *testing.T, b *Broker, id string, clean bool, keepAlive uint16, expiry, delay uint32, topic string) net.Conn {
	t.Helper()
	nc := dialBroker(t, b)
	ack := connect(t, nc, &Connect{
		CleanStart: clean, ClientID: id, KeepAlive: keepAlive, Properties: expiryProps(expiry),
		WillFlag: true, WillTopic: topic, WillPayload: []byte("bye " + id), WillQoS: 1,
		WillProperties: Properties{WillDelayInterval: &delay},
	})
	if ack.ReasonCode != Success {
		t.Fatalf("CONNACK 0x%02X, want success", byte(ack.ReasonCode))
	}
	return nc
}

// watch subscribes a fresh client to filter.
func watch(t *testing.T, b *Broker, filter string) net.Conn {
	t.Helper()
	w := joinAs(t, b, "watcher-"+filter, Properties{})
	sub(t, w, Properties{}, SubscribeFilter{Filter: filter, MaximumQoS: 1})
	return w
}

// expectNoWill publishes a marker on topic and expects it to be the next
// message the watcher gets, so no will came before it.
func expectNoWill(t *testing.T, b *Broker, w net.Conn, topic string) {
	t.Helper()
	p := joinAs(t, b, "marker", Properties{})
	pub(t, p, msg(topic, "marker"))
	expectPub(t, w, topic, "marker")
}

func TestWill_OnUngracefulClose(t *testing.T) {
	b := startBroker(t, BrokerConfig{Users: []User{
		{Username: "limited", Rules: []ACLRule{{Filter: "w/allowed", Write: true}}},
		{Username: "any"},
	}})
	join := func(nc net.Conn, c *Connect) {
		t.Helper()
		c.UsernameFlag, c.Username = true, "any"
		if ack := connect(t, nc, c); ack.ReasonCode != Success {
			t.Fatalf("CONNACK 0x%02X", byte(ack.ReasonCode))
		}
	}
	w := dialBroker(t, b)
	join(w, &Connect{CleanStart: true, ClientID: "watcher"})
	sub(t, w, Properties{}, SubscribeFilter{Filter: "w/#", MaximumQoS: 1})
	withWill := func(id string, keepAlive uint16) net.Conn {
		nc := dialBroker(t, b)
		join(nc, &Connect{CleanStart: true, ClientID: id, KeepAlive: keepAlive, WillFlag: true, WillTopic: "w/" + id, WillPayload: []byte("bye")})
		return nc
	}

	withWill("closed", 0).Close()
	expectPub(t, w, "w/closed", "bye")

	nc := withWill("explicit", 0)
	send(t, nc, &Disconnect{ReasonCode: DisconnectWithWillMessage})
	expectPub(t, w, "w/explicit", "bye")

	withWill("keepalive", 1) // silent: closed after 1.5s
	expectPub(t, w, "w/keepalive", "bye")

	withWill("taken", 0)
	join(dialBroker(t, b), &Connect{CleanStart: true, ClientID: "taken"}) // takeover ends the expiry-0 session
	expectPub(t, w, "w/taken", "bye")

	nc = withWill("badexpiry", 0) // 0 on CONNECT cannot become non-zero
	send(t, nc, &Disconnect{Properties: expiryProps(5)})
	expectDisconnect(t, nc, ProtocolErrorCode)
	expectPub(t, w, "w/badexpiry", "bye")

	// The will goes through the write ACL of its client.
	nc = dialBroker(t, b)
	if ack := connect(t, nc, &Connect{CleanStart: true, ClientID: "lim", UsernameFlag: true, Username: "limited", WillFlag: true, WillTopic: "w/denied", WillPayload: []byte("bye")}); ack.ReasonCode != Success {
		t.Fatalf("CONNACK 0x%02X", byte(ack.ReasonCode))
	}
	nc.Close()
	waitFor(t, "lim to go offline", offline(b, "lim"))
	p := dialBroker(t, b)
	join(p, &Connect{CleanStart: true, ClientID: "marker"})
	pub(t, p, msg("w/marker", "marker"))
	expectPub(t, w, "w/marker", "marker")
}

func TestWill_NotOnNormalDisconnect(t *testing.T) {
	shortIntervals(t, 100*time.Millisecond)
	b := startBroker(t, BrokerConfig{})
	w := watch(t, b, "w/#")
	nc := joinWithWill(t, b, "c", true, 0, 0, 0, "w/c")
	send(t, nc, &Disconnect{})
	expectClosed(t, nc)
	waitFor(t, "c to go offline", offline(b, "c"))
	expectNoWill(t, b, w, "w/m")

	// A persistent session's will is discarded too, and never fires at expiry.
	nc = joinWithWill(t, b, "p", true, 0, 1, 0, "w/p")
	send(t, nc, &Disconnect{})
	expectClosed(t, nc)
	waitFor(t, "p to go offline", offline(b, "p"))
	time.Sleep(2 * intervalUnit)
	expectNoWill(t, b, w, "w/m")
}

func TestWill_Delay(t *testing.T) {
	shortIntervals(t, 100*time.Millisecond)
	b := startBroker(t, BrokerConfig{})
	w := watch(t, b, "w/#")

	// Reconnecting before the delay cancels the will [MQTT-3.1.3-9].
	joinWithWill(t, b, "back", true, 0, 60, 3, "w/back").Close()
	waitFor(t, "back to go offline", offline(b, "back"))
	time.Sleep(intervalUnit)
	joinSession(t, b, "back", false, 60)
	time.Sleep(3 * intervalUnit)
	expectNoWill(t, b, w, "w/m")

	// Not reconnecting: the will comes after the delay.
	start := time.Now()
	joinWithWill(t, b, "gone", true, 0, 60, 2, "w/gone").Close()
	expectPub(t, w, "w/gone", "bye gone")
	if d := time.Since(start); d < 2*intervalUnit {
		t.Fatalf("will after %v, want at least %v", d, 2*intervalUnit)
	}

	// The session ending first fires the will at expiry.
	start = time.Now()
	joinWithWill(t, b, "short", true, 0, 2, 50, "w/short").Close()
	expectPub(t, w, "w/short", "bye short")
	if d := time.Since(start); d < 2*intervalUnit || d > 20*intervalUnit {
		t.Fatalf("will after %v, want about %v", d, 2*intervalUnit)
	}

	// Takeover of a live connection whose session continues: delay 0 fires
	// now, a delayed will is cancelled.
	joinWithWill(t, b, "now", true, 0, 60, 0, "w/now")
	joinSession(t, b, "now", false, 60)
	expectPub(t, w, "w/now", "bye now")
	joinWithWill(t, b, "later", true, 0, 60, 2, "w/later")
	joinSession(t, b, "later", false, 60)
	time.Sleep(3 * intervalUnit)
	expectNoWill(t, b, w, "w/m")
}
