package mqtt

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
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
	MaxRetained   int    // retained topics ($SYS included); 0 → 100000. Over it a new retained topic is routed but not stored
	MaxSessions   int    // sessions, connected or not; 0 → 10000. Over it a new persistent session is refused (0x97)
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

	mu       sync.Mutex
	started  bool
	closed   bool
	tcp      net.Listener
	lns      []net.Listener
	pending  map[net.Conn]struct{}  // accepted sockets whose CONNECT is not yet accepted
	conns    map[string]*brokerConn // connected clients by Client ID
	sessions map[string]*session    // every session, connected or not, by Client ID
	wg       sync.WaitGroup         // accept loops, connection goroutines, $SYS
	down     chan struct{}          // closed when Close has finished
	since    time.Time              // Start time, for $SYS uptime

	ctx    context.Context // cancelled when Close starts
	cancel context.CancelFunc

	// In-process side (broker_local.go): one worker pool for every local
	// subscription (R13), started by Start; b.local is their session in b.subs.
	local      *session
	workers    []*localWorker
	localWG    sync.WaitGroup
	localStop  chan struct{} // closed by Close: workers finish their queues and exit
	localBytes atomic.Int64  // queued for workers
	localOver  atomic.Bool   // QoS 0 local deliveries are being dropped
	retainFull atomic.Bool   // MaxRetained reached: logged once until a retained topic is cleared

	received, sent atomic.Int64 // application messages, for $SYS

	dirty, retainedDirty atomic.Bool // DataDir buckets changed since the last save (store.go)

	// Routing state. Lock order: b.mu, then routeMu, then session.mu, then
	// brokerConn.mu. Nothing under routeMu or session.mu blocks on a client
	// or calls user code (Auth, ACL, Logger).
	routeMu  sync.Mutex
	subs     subtree[subscription]
	retained map[string]*message    // by topic
	shares   map[string]*shareGroup // by "$share/{group}/{filter}"
	// In-process subscriptions by filter; the same values are in subs.
	localSubs map[string]subscription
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
	if cfg.MaxRetained <= 0 {
		cfg.MaxRetained = 100000
	}
	if cfg.MaxSessions <= 0 {
		cfg.MaxSessions = 10000
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	b := &Broker{
		cfg:       cfg,
		log:       cfg.Logger,
		pending:   map[net.Conn]struct{}{},
		conns:     map[string]*brokerConn{},
		sessions:  map[string]*session{},
		down:      make(chan struct{}),
		retained:  map[string]*message{},
		shares:    map[string]*shareGroup{},
		localSubs: map[string]subscription{},
	}
	b.ctx, b.cancel = context.WithCancel(context.Background())
	b.localStop = make(chan struct{})
	for range runtime.GOMAXPROCS(0) {
		b.workers = append(b.workers, &localWorker{wake: make(chan struct{}, 1)})
	}
	b.local = &session{b: b, filters: map[string]subscription{}} // ID "": never a network Client ID (an empty one is assigned)
	if cfg.DataDir != "" {
		if err := b.load(); err != nil {
			return nil, err
		}
	}
	return b, nil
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
		removeStaleSocket(b.cfg.Unix)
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
	b.since = time.Now()
	for _, ln := range b.lns {
		b.wg.Add(1)
		go b.accept(ln)
	}
	for _, w := range b.workers {
		b.localWG.Add(1)
		go b.localWork(w)
	}
	b.wg.Add(1)
	go b.sysLoop()
	for _, s := range b.sessions { // restored from DataDir, all offline
		b.schedule(s)
	}
	if b.cfg.DataDir != "" {
		b.wg.Add(1)
		go b.storeLoop()
	}
	return nil
}

// removeStaleSocket removes the unix socket at path if nobody accepts on it,
// as after a crash, so Start can bind again. Anything that is not a socket is
// left alone: Listen then fails.
func removeStaleSocket(path string) {
	if fi, err := os.Lstat(path); err != nil || fi.Mode()&os.ModeSocket == 0 {
		return
	}
	if nc, err := net.DialTimeout("unix", path, time.Second); err == nil {
		nc.Close() // a live listener: Listen reports the conflict
		return
	}
	os.Remove(path)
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
// every connected client and returns once all connections are closed and the
// in-process handlers have finished, also when called again or concurrently.
// Each connection gets at most writeTimeout to flush its DISCONNECT. Wills are
// not published on shutdown (§3.1.2.5 allows deferring them); sessions keep
// theirs. With DataDir, everything is then saved; the error is the save's.
func (b *Broker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		<-b.down
		return nil
	}
	b.closed = true
	b.cancel()
	for _, s := range b.sessions {
		s.stopTimers()
	}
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
	close(b.localStop)
	b.localWG.Wait()
	var err error
	if b.cfg.DataDir != "" {
		err = b.save(true)
	}
	close(b.down)
	return err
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
