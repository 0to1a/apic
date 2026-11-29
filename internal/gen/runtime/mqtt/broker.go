package mqtt

import (
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"time"
)

// BrokerConfig configures an embedded MQTT 5 broker.
type BrokerConfig struct {
	Listen string      // "" with Unix != "" → unix only; default "127.0.0.1:1883" when both empty
	Unix   string      // unix socket path, optional
	TLS    *tls.Config // non-nil → TCP listener speaks TLS
	// Auth and ACL are called from connection goroutines, ACL once per
	// subscriber per delivered message (the read re-check). They must be
	// fast, safe for concurrent use and must not call Broker methods; no
	// broker lock is held while they run. A panic counts as a refusal.
	Auth          func(clientID, username string, password []byte) bool
	ACL           func(clientID, username, topic string, write bool) bool
	Users         []User
	AllowAll      bool // required to serve a non-loopback TCP listener without Auth or Users
	DataDir       string
	MaxPacketSize uint32 // 0 → 1 << 20
	MaxClients    int    // 0 → 10000
	MaxQueued     int    // per-client outbound queue; 0 → 1000
	Logger        Logger // nil → log.Default()
}

// User is one entry of the static user ledger.
type User struct {
	Username, Password string
	Rules              []ACLRule // empty → allow all topics
}

// ACLRule grants read (subscribe) and/or write (publish) access to the topics
// matching Filter.
type ACLRule struct {
	Filter      string
	Read, Write bool
}

// Broker is an embedded MQTT 5 broker.
type Broker struct {
	cfg BrokerConfig
	log Logger

	mu      sync.Mutex
	started bool
	closed  bool
	tcp     net.Listener
	lns     []net.Listener
	pending map[net.Conn]struct{}  // accepted sockets whose CONNECT is not yet accepted
	conns   map[string]*brokerConn // connected clients by Client ID
	wg      sync.WaitGroup         // accept loops and connection goroutines
	down    chan struct{}          // closed when Close has finished

	// Routing state. Lock order: b.mu, then routeMu, then session.mu, then
	// brokerConn.mu. Nothing under routeMu or session.mu blocks on a client
	// or calls user code (Auth, ACL, Logger).
	routeMu  sync.Mutex
	subs     subtree[subscription]
	retained map[string]*message    // by topic
	shares   map[string]*shareGroup // by "$share/{group}/{filter}"
}

// NewBroker validates cfg, applies defaults and returns a broker that is not
// yet listening. It refuses a non-loopback TCP listener without Auth or Users
// unless AllowAll is set (design §6.5).
func NewBroker(cfg BrokerConfig) (*Broker, error) {
	if cfg.Listen == "" && cfg.Unix == "" {
		cfg.Listen = "127.0.0.1:1883"
	}
	if cfg.Listen != "" && cfg.Auth == nil && len(cfg.Users) == 0 && !cfg.AllowAll {
		host, _, err := net.SplitHostPort(cfg.Listen)
		if err != nil {
			return nil, fmt.Errorf("mqtt: Listen %q: %w", cfg.Listen, err)
		}
		if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return nil, fmt.Errorf("mqtt: listener %q is not loopback and has no Auth or Users; set AllowAll to accept anonymous clients", cfg.Listen)
		}
	}
	for _, u := range cfg.Users {
		for _, r := range u.Rules {
			if !validTopicFilter(r.Filter) {
				return nil, fmt.Errorf("mqtt: user %q: invalid ACL filter %q", u.Username, r.Filter)
			}
		}
	}
	if cfg.MaxPacketSize == 0 {
		cfg.MaxPacketSize = 1 << 20
	}
	if cfg.MaxClients <= 0 {
		cfg.MaxClients = 10000
	}
	if cfg.MaxQueued <= 0 {
		cfg.MaxQueued = 1000
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	return &Broker{
		cfg:      cfg,
		log:      cfg.Logger,
		pending:  map[net.Conn]struct{}{},
		conns:    map[string]*brokerConn{},
		down:     make(chan struct{}),
		retained: map[string]*message{},
		shares:   map[string]*shareGroup{},
	}, nil
}

// Start binds the listeners and returns once they accept connections.
func (b *Broker) Start() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.started || b.closed {
		return errors.New("mqtt: broker already started or closed")
	}
	if b.cfg.Listen != "" {
		ln, err := net.Listen("tcp", b.cfg.Listen)
		if err != nil {
			return err
		}
		if b.cfg.TLS != nil {
			ln = tls.NewListener(ln, b.cfg.TLS)
		}
		b.tcp = ln
		b.lns = append(b.lns, ln)
	}
	if b.cfg.Unix != "" {
		ln, err := net.Listen("unix", b.cfg.Unix)
		if err != nil {
			for _, l := range b.lns {
				l.Close()
			}
			b.lns, b.tcp = nil, nil
			return err
		}
		b.lns = append(b.lns, ln)
	}
	b.started = true
	for _, ln := range b.lns {
		b.wg.Add(1)
		go b.accept(ln)
	}
	return nil
}

// Addr returns the TCP listener's address, or nil without one.
func (b *Broker) Addr() net.Addr {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tcp == nil {
		return nil
	}
	return b.tcp.Addr()
}

// Close stops the listeners, sends DISCONNECT 0x8B (Server shutting down) to
// every connected client and returns once all connections are closed, also
// when called again or concurrently. Each connection gets at most writeTimeout
// to flush its DISCONNECT.
func (b *Broker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		<-b.down
		return nil
	}
	b.closed = true
	for _, ln := range b.lns {
		ln.Close()
	}
	for nc := range b.pending {
		nc.Close()
	}
	for _, c := range b.conns {
		c.shutdown(ServerShuttingDown)
	}
	b.mu.Unlock()
	b.wg.Wait()
	close(b.down)
	return nil
}

func (b *Broker) accept(ln net.Listener) {
	defer b.wg.Done()
	for {
		nc, err := ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			b.log.Printf("mqtt: accept: %v", err)
			time.Sleep(50 * time.Millisecond) // e.g. out of file descriptors: don't spin
			continue
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			nc.Close()
			return
		}
		b.pending[nc] = struct{}{}
		b.wg.Add(1)
		b.mu.Unlock()
		go b.serve(nc)
	}
}

// attach registers c under its Client ID once its CONNECT is accepted, taking
// over any connection already using that ID [MQTT-3.1.4-3], and queues ack as
// the connection's first packet [MQTT-3.2.0-1]. It returns the CONNACK reason
// code to refuse with, or Success.
//
// Task 6 hooks session lookup (Clean Start, Session Present) in here; the old
// connection's teardown runs asynchronously and detach ignores it once
// replaced.
func (b *Broker) attach(c *brokerConn, ack *Connack) ReasonCode {
	b.mu.Lock()
	defer b.mu.Unlock()
	old := b.conns[c.id]
	switch {
	case b.closed:
		return ServerUnavailable
	case old == nil && len(b.conns) >= b.cfg.MaxClients:
		return QuotaExceeded
	}
	if old != nil {
		old.shutdown(SessionTakenOver)
		b.endSession(old.sess)
	}
	c.sess = newSession(b, c)
	c.enqueue(ack)
	b.conns[c.id] = c
	delete(b.pending, c.nc)
	return Success
}

// detach unregisters c unless another connection has taken its Client ID over.
func (b *Broker) detach(c *brokerConn) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.conns[c.id] == c {
		delete(b.conns, c.id)
		b.endSession(c.sess)
	}
}
