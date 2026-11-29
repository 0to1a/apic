package mqtt

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type testLogger struct{ t *testing.T }

func (l testLogger) Printf(format string, args ...any) { l.t.Logf(format, args...) }

// startBroker starts a broker on 127.0.0.1:0 (unless cfg names a listener)
// and closes it when the test ends.
func startBroker(t *testing.T, cfg BrokerConfig) *Broker {
	t.Helper()
	if cfg.Listen == "" && cfg.Unix == "" {
		cfg.Listen = "127.0.0.1:0"
	}
	cfg.Logger = testLogger{t}
	b, err := NewBroker(cfg)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	if err := b.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

func dialBroker(t *testing.T, b *Broker) net.Conn {
	t.Helper()
	nc, err := net.Dial("tcp", b.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return setupConn(t, nc)
}

func setupConn(t *testing.T, nc net.Conn) net.Conn {
	nc.SetDeadline(time.Now().Add(5 * time.Second))
	t.Cleanup(func() { nc.Close() })
	return nc
}

func send(t *testing.T, nc net.Conn, p Packet) {
	t.Helper()
	if err := WritePacket(nc, p); err != nil {
		t.Fatalf("write %T: %v", p, err)
	}
}

func recv(t *testing.T, nc net.Conn) Packet {
	t.Helper()
	p, err := ReadPacket(nc, 0)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return p
}

func recvType[P Packet](t *testing.T, nc net.Conn) P {
	t.Helper()
	p := recv(t, nc)
	v, ok := p.(P)
	if !ok {
		t.Fatalf("got %#v, want %T", p, v)
	}
	return v
}

func connect(t *testing.T, nc net.Conn, c *Connect) *Connack {
	t.Helper()
	send(t, nc, c)
	return recvType[*Connack](t, nc)
}

func mustConnect(t *testing.T, nc net.Conn, id string) {
	t.Helper()
	if ack := connect(t, nc, &Connect{CleanStart: true, ClientID: id}); ack.ReasonCode != Success {
		t.Fatalf("CONNACK 0x%02X, want success", byte(ack.ReasonCode))
	}
}

func expectClosed(t *testing.T, nc net.Conn) {
	t.Helper()
	if p, err := ReadPacket(nc, 0); !errors.Is(err, io.EOF) {
		t.Fatalf("got %#v, %v; want EOF", p, err)
	}
}

func expectDisconnect(t *testing.T, nc net.Conn, code ReasonCode) {
	t.Helper()
	if d := recvType[*Disconnect](t, nc); d.ReasonCode != code {
		t.Fatalf("DISCONNECT 0x%02X, want 0x%02X", byte(d.ReasonCode), byte(code))
	}
	expectClosed(t, nc)
}

func TestBroker_ConnectV5(t *testing.T) {
	b := startBroker(t, BrokerConfig{})

	nc := dialBroker(t, b)
	ack := connect(t, nc, &Connect{CleanStart: true})
	if ack.ReasonCode != Success || ack.SessionPresent {
		t.Fatalf("CONNACK %+v", ack)
	}
	if id := ack.Properties.AssignedClientIdentifier; !strings.HasPrefix(id, "auto-") || len(id) != len("auto-")+16 {
		t.Fatalf("Assigned Client Identifier %q", id)
	}
	if m := ack.Properties.MaximumPacketSize; m == nil || *m != 1<<20 {
		t.Fatalf("Maximum Packet Size %v, want %d", m, 1<<20)
	}
	send(t, nc, &Pingreq{})
	recvType[*Pingresp](t, nc)

	nc2 := dialBroker(t, b)
	ack = connect(t, nc2, &Connect{CleanStart: true, ClientID: "c1"})
	if ack.ReasonCode != Success || ack.Properties.AssignedClientIdentifier != "" {
		t.Fatalf("CONNACK %+v", ack)
	}
	send(t, nc2, &Disconnect{})
	expectClosed(t, nc2)
}

func TestBroker_RejectsV311(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	nc := dialBroker(t, b)
	// 3.1.1 CONNECT: "MQTT", level 4, clean session, keepalive 60, empty client ID.
	nc.Write([]byte{0x10, 0x0c, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0x02, 0x00, 0x3c, 0x00, 0x00})
	got, err := io.ReadAll(nc)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(got) != "\x20\x02\x00\x01" {
		t.Fatalf("reply % x, want 20 02 00 01", got)
	}
}

func TestBroker_Takeover(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	first := dialBroker(t, b)
	mustConnect(t, first, "dup")
	second := dialBroker(t, b)
	mustConnect(t, second, "dup")
	expectDisconnect(t, first, SessionTakenOver)

	// The first connection's teardown must not have unregistered the second.
	third := dialBroker(t, b)
	mustConnect(t, third, "dup")
	expectDisconnect(t, second, SessionTakenOver)
	send(t, third, &Pingreq{})
	recvType[*Pingresp](t, third)
}

func TestBroker_KeepAlive(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	nc := dialBroker(t, b)
	if ack := connect(t, nc, &Connect{CleanStart: true, ClientID: "ka", KeepAlive: 1}); ack.ReasonCode != Success {
		t.Fatalf("CONNACK %+v", ack)
	}
	start := time.Now()
	expectDisconnect(t, nc, KeepAliveTimeout)
	if d := time.Since(start); d < 1400*time.Millisecond || d > 2500*time.Millisecond {
		t.Fatalf("closed after %v, want about 1.5s", d)
	}
}

func TestBroker_Auth(t *testing.T) {
	b := startBroker(t, BrokerConfig{
		Users: []User{{Username: "alice", Password: "secret", Rules: []ACLRule{{Filter: "a/#", Read: true}}}},
		ACL: func(clientID, username, topic string, write bool) bool {
			return topic != "a/forbidden"
		},
	})

	nc := dialBroker(t, b)
	ack := connect(t, nc, &Connect{CleanStart: true, ClientID: "x", UsernameFlag: true, Username: "alice", PasswordFlag: true, Password: []byte("wrong")})
	if ack.ReasonCode != BadUserNameOrPassword {
		t.Fatalf("CONNACK 0x%02X, want 0x86", byte(ack.ReasonCode))
	}
	expectClosed(t, nc)

	nc = dialBroker(t, b)
	if ack := connect(t, nc, &Connect{CleanStart: true, ClientID: "x"}); ack.ReasonCode != BadUserNameOrPassword {
		t.Fatalf("anonymous CONNACK 0x%02X, want 0x86", byte(ack.ReasonCode))
	}

	nc = dialBroker(t, b)
	ack = connect(t, nc, &Connect{CleanStart: true, ClientID: "x", UsernameFlag: true, Username: "alice", PasswordFlag: true, Password: []byte("secret")})
	if ack.ReasonCode != Success {
		t.Fatalf("CONNACK 0x%02X, want success", byte(ack.ReasonCode))
	}
	send(t, nc, &Subscribe{PacketID: 7, Filters: []SubscribeFilter{
		{Filter: "a/b", MaximumQoS: 1},
		{Filter: "b/c"},          // outside the user's rules
		{Filter: "a/forbidden"},  // refused by the ACL func
		{Filter: "$share/g/b/#"}, // shared: checked on the inner filter
		{Filter: "$share/g/a/+", MaximumQoS: 2},
	}})
	sa := recvType[*Suback](t, nc)
	want := []ReasonCode{GrantedQoS1, NotAuthorized, NotAuthorized, NotAuthorized, GrantedQoS2}
	if sa.PacketID != 7 || len(sa.ReasonCodes) != len(want) {
		t.Fatalf("SUBACK %+v", sa)
	}
	for i := range want {
		if sa.ReasonCodes[i] != want[i] {
			t.Fatalf("SUBACK codes % x, want % x", sa.ReasonCodes, want)
		}
	}
}

func TestBroker_AuthFunc(t *testing.T) {
	b := startBroker(t, BrokerConfig{
		Auth:  func(clientID, username string, password []byte) bool { return username == "svc" },
		Users: []User{{Username: "bob", Password: "pw"}},
	})
	for _, c := range []struct {
		user, pass string
		want       ReasonCode
	}{{"svc", "", Success}, {"bob", "pw", Success}, {"bob", "nope", BadUserNameOrPassword}} {
		nc := dialBroker(t, b)
		ack := connect(t, nc, &Connect{CleanStart: true, UsernameFlag: true, Username: c.user, PasswordFlag: true, Password: []byte(c.pass)})
		if ack.ReasonCode != c.want {
			t.Errorf("%s/%s: CONNACK 0x%02X, want 0x%02X", c.user, c.pass, byte(ack.ReasonCode), byte(c.want))
		}
	}
}

func TestBroker_CallbackPanicsDeny(t *testing.T) {
	b := startBroker(t, BrokerConfig{
		Auth: func(clientID, username string, password []byte) bool {
			if username == "boom" {
				panic("auth bug")
			}
			return true
		},
		ACL: func(clientID, username, topic string, write bool) bool { panic("acl bug") },
	})
	nc := dialBroker(t, b)
	if ack := connect(t, nc, &Connect{CleanStart: true, UsernameFlag: true, Username: "boom"}); ack.ReasonCode != BadUserNameOrPassword {
		t.Fatalf("CONNACK 0x%02X, want 0x86", byte(ack.ReasonCode))
	}
	nc = dialBroker(t, b)
	mustConnect(t, nc, "ok")
	send(t, nc, &Subscribe{PacketID: 1, Filters: []SubscribeFilter{{Filter: "a"}}})
	if sa := recvType[*Suback](t, nc); len(sa.ReasonCodes) != 1 || sa.ReasonCodes[0] != NotAuthorized {
		t.Fatalf("SUBACK %+v, want 0x87", sa)
	}
	send(t, nc, &Pingreq{})
	recvType[*Pingresp](t, nc)
}

func TestBroker_MalformedClosesConn(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	nc := dialBroker(t, b)
	mustConnect(t, nc, "bad")
	nc.Write([]byte{0xC1, 0x00}) // PINGREQ with reserved flags set: a complete but malformed frame
	expectDisconnect(t, nc, MalformedPacket)

	nc = dialBroker(t, b)
	mustConnect(t, nc, "good")
	send(t, nc, &Pingreq{})
	recvType[*Pingresp](t, nc)
}

func TestBroker_ProtocolErrors(t *testing.T) {
	b := startBroker(t, BrokerConfig{MaxPacketSize: 1024})
	for _, c := range []struct {
		name string
		p    Packet
		raw  []byte
		want ReasonCode
	}{
		{name: "second CONNECT", p: &Connect{CleanStart: true, ClientID: "p"}, want: ProtocolErrorCode},
		{name: "CONNACK from client", p: &Connack{}, want: ProtocolErrorCode},
		{name: "SUBACK from client", p: &Suback{PacketID: 1, ReasonCodes: []ReasonCode{0}}, want: ProtocolErrorCode},
		{name: "PINGRESP from client", p: &Pingresp{}, want: ProtocolErrorCode},
		{name: "AUTH without method", p: &Auth{}, want: BadAuthenticationMethod},
		{name: "too large", raw: []byte{0x30, 0x80, 0x10}, want: PacketTooLarge}, // PUBLISH header declaring 2048 bytes
	} {
		t.Run(c.name, func(t *testing.T) {
			nc := dialBroker(t, b)
			mustConnect(t, nc, "p")
			if c.raw != nil {
				nc.Write(c.raw)
			} else {
				send(t, nc, c.p)
			}
			expectDisconnect(t, nc, c.want)
		})
	}
}

func TestBroker_MaxClients(t *testing.T) {
	b := startBroker(t, BrokerConfig{MaxClients: 1})
	first := dialBroker(t, b)
	mustConnect(t, first, "one")
	nc := dialBroker(t, b)
	if ack := connect(t, nc, &Connect{CleanStart: true, ClientID: "two"}); ack.ReasonCode != QuotaExceeded {
		t.Fatalf("CONNACK 0x%02X, want 0x97", byte(ack.ReasonCode))
	}
	expectClosed(t, nc)
	// Taking over an existing Client ID does not count as a new client.
	nc = dialBroker(t, b)
	mustConnect(t, nc, "one")
	expectDisconnect(t, first, SessionTakenOver)
}

func TestBroker_CloseDisconnectsClients(t *testing.T) {
	cfg := BrokerConfig{Listen: "127.0.0.1:0", Logger: testLogger{t}}
	b, err := NewBroker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	nc := dialBroker(t, b)
	mustConnect(t, nc, "c")
	idle := dialBroker(t, b) // no CONNECT yet
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	expectDisconnect(t, nc, ServerShuttingDown)
	// EOF if the socket was accepted before Close, a reset if it was still in the listen backlog.
	var ne net.Error
	if _, err := ReadPacket(idle, 0); err == nil || errors.As(err, &ne) && ne.Timeout() {
		t.Fatalf("idle connection: %v, want closed", err)
	}
}

// A client that floods PINGREQ and then reads slowly, never stalling a single
// write for writeTimeout, must not hold Close up until its backlog drains.
func TestBroker_CloseBoundedWithSlowReader(t *testing.T) {
	old := writeTimeout
	writeTimeout = time.Second
	t.Cleanup(func() { writeTimeout = old })
	b, err := NewBroker(BrokerConfig{Listen: "127.0.0.1:0", Logger: testLogger{t}})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	nc := dialBroker(t, b)
	nc.SetDeadline(time.Time{})
	mustConnect(t, nc, "flood")
	flood := bytes.Repeat([]byte{0xC0, 0x00}, 2000000) // 2M PINGREQ → 4 MB of PINGRESP, more than the socket buffers hold
	if _, err := nc.Write(flood); err != nil {
		t.Fatal(err)
	}
	go func() { // drains about 400 KB/s (~10s for the backlog); every write completes well within writeTimeout
		buf := make([]byte, 16<<10)
		for {
			if _, err := nc.Read(buf); err != nil {
				return
			}
			time.Sleep(40 * time.Millisecond)
		}
	}()
	time.Sleep(200 * time.Millisecond) // let the broker queue the backlog
	start := time.Now()
	closed := make(chan struct{})
	go func() { b.Close(); close(closed) }()
	select {
	case <-closed:
		if d := time.Since(start); d > 3*time.Second {
			t.Fatalf("Close took %v", d)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Close did not return within 30s")
	}
}

func TestBroker_ConcurrentCloseWaits(t *testing.T) {
	old := writeTimeout
	writeTimeout = 300 * time.Millisecond
	t.Cleanup(func() { writeTimeout = old })
	b, err := NewBroker(BrokerConfig{Listen: "127.0.0.1:0", Logger: testLogger{t}})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	nc := dialBroker(t, b)
	mustConnect(t, nc, "stuck")
	// Never read: the broker's writer blocks, so the first Close waits ~writeTimeout.
	nc.Write(bytes.Repeat([]byte{0xC0, 0x00}, 500000))
	go b.Close()
	for closing := false; !closing; {
		b.mu.Lock()
		closing = b.closed
		b.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
	b.Close()
	b.mu.Lock()
	n := len(b.conns)
	b.mu.Unlock()
	if n != 0 {
		t.Fatalf("second Close returned with %d connections still open", n)
	}
}

func TestNewBroker_PublicWithoutAuth(t *testing.T) {
	auth := func(string, string, []byte) bool { return true }
	for _, c := range []struct {
		name    string
		cfg     BrokerConfig
		wantErr bool
	}{
		{"public no auth", BrokerConfig{Listen: "0.0.0.0:0"}, true},
		{"empty host no auth", BrokerConfig{Listen: ":0"}, true},
		{"ipv6 any no auth", BrokerConfig{Listen: "[::]:0"}, true},
		{"public AllowAll", BrokerConfig{Listen: "0.0.0.0:0", AllowAll: true}, false},
		{"public Auth", BrokerConfig{Listen: "0.0.0.0:0", Auth: auth}, false},
		{"public Users", BrokerConfig{Listen: "0.0.0.0:0", Users: []User{{Username: "u", Password: "p"}}}, false},
		{"loopback", BrokerConfig{Listen: "127.0.0.1:0"}, false},
		{"localhost", BrokerConfig{Listen: "localhost:0"}, false},
		{"ipv6 loopback", BrokerConfig{Listen: "[::1]:0"}, false},
		{"unix only", BrokerConfig{Unix: "/tmp/x.sock"}, false},
		{"defaults", BrokerConfig{}, false},
		{"bad rule filter", BrokerConfig{Users: []User{{Username: "u", Rules: []ACLRule{{Filter: "a/#/b"}}}}}, true},
	} {
		_, err := NewBroker(c.cfg)
		if (err != nil) != c.wantErr {
			t.Errorf("%s: err = %v, wantErr %v", c.name, err, c.wantErr)
		}
		if err != nil && c.wantErr && strings.HasSuffix(c.name, "no auth") && !strings.Contains(err.Error(), "AllowAll") {
			t.Errorf("%s: error %q does not mention AllowAll", c.name, err)
		}
	}
}

func TestBroker_AuthPacketRejected(t *testing.T) {
	b := startBroker(t, BrokerConfig{})
	nc := dialBroker(t, b)
	ack := connect(t, nc, &Connect{CleanStart: true, ClientID: "x", Properties: Properties{AuthenticationMethod: "SCRAM-SHA-256"}})
	if ack.ReasonCode != BadAuthenticationMethod {
		t.Fatalf("CONNACK 0x%02X, want 0x8C", byte(ack.ReasonCode))
	}
	expectClosed(t, nc)
}

func TestBroker_TLSAndUnix(t *testing.T) {
	cert, pool := selfSignedCert(t)
	dir, err := os.MkdirTemp("", "mq") // short path: unix socket paths are limited to ~104 bytes on macOS
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "b.sock")
	b := startBroker(t, BrokerConfig{
		Listen: "127.0.0.1:0",
		Unix:   sock,
		TLS:    &tls.Config{Certificates: []tls.Certificate{cert}},
	})

	tc, err := tls.Dial("tcp", b.Addr().String(), &tls.Config{RootCAs: pool, ServerName: "127.0.0.1"})
	if err != nil {
		t.Fatalf("tls dial: %v", err)
	}
	mustConnect(t, setupConn(t, tc), "tls")

	uc, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("unix dial: %v", err)
	}
	mustConnect(t, setupConn(t, uc), "unix")
}

func selfSignedCert(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, pool
}

// Final review #3: a socket file left by a crash doesn't stop a restart, but
// a live broker's socket or a regular file at the path is never removed.
func TestBroker_UnixStaleSocket(t *testing.T) {
	dir, err := os.MkdirTemp("", "mq") // short path: unix socket paths are limited to ~104 bytes on macOS
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "b.sock")
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	ln.SetUnlinkOnClose(false)
	ln.Close() // as after a crash: the file stays, nobody listens
	startBroker(t, BrokerConfig{Unix: sock})
	mustConnect(t, setupConn(t, dialUnix(t, sock)), "after-restart")

	if b2, err := NewBroker(BrokerConfig{Unix: sock}); err != nil {
		t.Fatal(err)
	} else if err := b2.Start(); err == nil {
		b2.Close()
		t.Fatal("second broker took over a live socket")
	}
	mustConnect(t, setupConn(t, dialUnix(t, sock)), "still-served")

	file := filepath.Join(dir, "f")
	if err := os.WriteFile(file, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	if b3, err := NewBroker(BrokerConfig{Unix: file}); err != nil {
		t.Fatal(err)
	} else if err := b3.Start(); err == nil {
		b3.Close()
		t.Fatal("Start over a regular file succeeded")
	}
	if data, err := os.ReadFile(file); err != nil || string(data) != "keep" {
		t.Fatalf("regular file changed: %q, %v", data, err)
	}
}

func dialUnix(t *testing.T, path string) net.Conn {
	t.Helper()
	nc, err := net.Dial("unix", path)
	if err != nil {
		t.Fatalf("unix dial: %v", err)
	}
	return nc
}
