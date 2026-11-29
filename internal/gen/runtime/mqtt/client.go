package mqtt

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// ClientConfig configures Dial.
type ClientConfig struct {
	URL                          string        // tcp:// mqtt:// (port 1883), tls:// mqtts:// (port 8883)
	ClientID, Username, Password string        // ClientID "" → random, clean start
	TLS                          *tls.Config   // for tls:// and mqtts://; nil → defaults, ServerName from the URL
	KeepAlive                    time.Duration // 0 → 60s
	SessionExpiry                time.Duration // 0 → clean start, no session
	Will                         *Will
	Logger                       Logger // nil → log.Default()
}

// Will is the message the server publishes if the client disconnects
// abnormally (§3.1.2.5). Close suppresses it.
type Will struct {
	Topic   string
	Payload []byte
	QoS     byte
	Retain  bool
	Delay   time.Duration
}

// ReasonError is a failure reason code (≥ 0x80) sent by the server.
type ReasonError struct {
	Op     string // "connect", "publish" or "subscribe"
	Code   ReasonCode
	Reason string // the server's Reason String, if any
}

func (e *ReasonError) Error() string {
	s := fmt.Sprintf("mqtt: %s refused: reason code 0x%02X", e.Op, byte(e.Code))
	if e.Reason != "" {
		s += ": " + e.Reason
	}
	return s
}

// ErrClientClosed is returned by calls on, or waiting in, a closed Client.
var ErrClientClosed = errors.New("mqtt: client closed")

var errClientConnLost = errors.New("mqtt: connection lost")

var _ Conn = (*Client)(nil)

const (
	clientQueue      = 64          // dispatcher queue per worker
	clientReceiveMax = clientQueue // the dispatcher's room reserved for QoS > 0 PUBLISHes (R8, final review #1)
	clientMaxPacket  = 1 << 20     // our Maximum Packet Size, as the broker's default
)

var (
	clientConnectTimeout = 10 * time.Second // TCP dial, TLS handshake and CONNACK of one attempt
	// An unmatched QoS > 0 message waits, unacked, for the first Subscribe
	// and then up to clientHoldUnmatched more for a matching one (notes §4.3):
	// a persistent session delivers queued messages before the application
	// subscribes, however late that is.
	clientHoldUnmatched = 5 * time.Second
)

// Client is an MQTT 5 client connected to an external broker. It reconnects
// in the background and keeps its session state (in memory) across
// reconnects. It implements Conn.
type Client struct {
	log     Logger
	network string // "tcp" or "tls"
	addr    string
	tls     *tls.Config
	connect *Connect // CONNECT template; connects are sequential, so no lock
	d       *dispatcher
	ctx     context.Context // cancelled by Close
	cancel  context.CancelFunc
	exited  chan struct{} // closed when the reconnect loop has returned

	mu      sync.Mutex
	closed  bool
	conn    *clientConn   // nil while disconnected
	changed chan struct{} // closed and replaced on every change of the state below
	clientSession
}

// Dial connects to the broker at cfg.URL and returns after the first
// successful CONNACK; a refused CONNACK is returned as *ReasonError. After
// that the client reconnects in the background until Close.
func Dial(ctx context.Context, cfg ClientConfig) (*Client, error) {
	c, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	cc, err := c.dial(ctx)
	if err != nil {
		c.cancel()
		c.d.close()
		return nil, err
	}
	go c.run(cc)
	return c, nil
}

func newClient(cfg ClientConfig) (*Client, error) {
	u, err := url.Parse(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("mqtt: URL %q: %w", cfg.URL, err)
	}
	c := &Client{log: cfg.Logger, tls: cfg.TLS, exited: make(chan struct{}), changed: make(chan struct{})}
	port := u.Port()
	switch u.Scheme {
	case "tcp", "mqtt":
		c.network = "tcp"
		if port == "" {
			port = "1883"
		}
	case "tls", "mqtts":
		c.network = "tls"
		if port == "" {
			port = "8883"
		}
	default:
		return nil, fmt.Errorf("mqtt: URL %q: scheme must be tcp, mqtt, tls or mqtts", cfg.URL)
	}
	if c.network == "tcp" && cfg.TLS != nil {
		return nil, fmt.Errorf("mqtt: URL %q: TLS config set but URL scheme is %s://; use tls:// or mqtts://", cfg.URL, u.Scheme)
	}
	if u.Hostname() == "" {
		return nil, fmt.Errorf("mqtt: URL %q: no host", cfg.URL)
	}
	c.addr = net.JoinHostPort(u.Hostname(), port)
	if c.log == nil {
		c.log = log.Default()
	}

	ka := cfg.KeepAlive
	if ka <= 0 {
		ka = 60 * time.Second
	}
	cp := &Connect{
		CleanStart: true,
		KeepAlive:  uint16(clientSeconds(ka, 0xFFFF)),
		ClientID:   cfg.ClientID,
		Properties: Properties{
			ReceiveMaximum:    ptrTo[uint16](clientReceiveMax),
			MaximumPacketSize: ptrTo[uint32](clientMaxPacket),
		},
		UsernameFlag: cfg.Username != "",
		Username:     cfg.Username,
		PasswordFlag: cfg.Password != "",
		Password:     []byte(cfg.Password),
	}
	switch {
	case cp.ClientID == "":
		cp.ClientID = clientRandomID()
	case cfg.SessionExpiry > 0:
		// Clean Start 0 on every connect, the first one too, so a restarted
		// process picks up the session the broker kept (R6, notes §1).
		cp.CleanStart = false
		cp.Properties.SessionExpiryInterval = ptrTo(uint32(clientSeconds(cfg.SessionExpiry, 0xFFFFFFFE)))
	}
	if w := cfg.Will; w != nil {
		if !validTopicName(w.Topic) || w.QoS > 2 {
			return nil, fmt.Errorf("mqtt: invalid will topic %q or QoS %d", w.Topic, w.QoS)
		}
		cp.WillFlag, cp.WillTopic, cp.WillPayload, cp.WillQoS, cp.WillRetain = true, w.Topic, w.Payload, w.QoS, w.Retain
		if w.Delay > 0 {
			cp.WillProperties.WillDelayInterval = ptrTo(uint32(clientSeconds(w.Delay, 0xFFFFFFFF)))
		}
	}
	c.connect = cp
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.d = newDispatcher(runtime.GOMAXPROCS(0), clientQueue, c.route, c.log)
	c.subs = map[string]*clientSub{}
	c.inflight = map[uint16]*clientOp{}
	c.inbound = map[uint16]*clientIn{}
	return c, nil
}

// clientSeconds rounds d up to whole seconds, at most limit.
func clientSeconds(d time.Duration, limit uint64) uint64 {
	return min(uint64((d+time.Second-1)/time.Second), limit)
}

// clientRandomID returns 23 characters from [0-9a-zA-Z], which every server
// must accept [MQTT-3.1.3-5].
func clientRandomID() string {
	const alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	b := make([]byte, 23)
	rand.Read(b)
	for i := range b {
		b[i] = alphabet[int(b[i])%len(alphabet)]
	}
	return string(b)
}

// Publish sends a message. QoS 0 returns once the packet is written, QoS 1
// and 2 once the PUBACK or PUBCOMP arrives (a *ReasonError for a failure
// code). While disconnected it waits for the reconnect, until ctx ends.
func (c *Client) Publish(ctx context.Context, topic string, payload []byte, qos byte, retain bool) error {
	if qos > 2 || !validTopicName(topic) {
		return fmt.Errorf("mqtt: invalid publish topic %q or QoS %d", topic, qos)
	}
	// A copy: the packet can sit in the write queue, or be resent, after Publish returns.
	p := &Publish{Topic: topic, Payload: bytes.Clone(payload), QoS: qos, Retain: retain}
	if qos > 0 {
		p.PacketID = 1 // only to measure the size
	}
	b, err := encode(p)
	if err != nil {
		return err
	}
	for {
		var cc *clientConn
		if err := c.await(ctx, func() bool { cc = c.conn; return cc != nil && !cc.isClosing() }); err != nil {
			return err
		}
		if err := cc.allows(p, len(b)); err != nil {
			return err
		}
		if qos > 0 {
			return c.publishAcked(ctx, p, len(b))
		}
		written := make(chan error, 1)
		if cc.enqueue(p, written) {
			select {
			case err := <-written:
				if err == nil {
					return nil
				}
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		// The connection went down before the write: wait for the next one.
	}
}

// Subscribe registers h for filter and subscribes at the broker, returning
// after the SUBACK (a *ReasonError if refused). Subscribing to a filter
// again replaces its Handler. Subscriptions are restored after reconnects.
func (c *Client) Subscribe(ctx context.Context, filter string, qos byte, h Handler) error {
	if qos > 2 || h == nil || !validTopicFilter(filter) {
		return fmt.Errorf("mqtt: invalid subscription %q QoS %d", filter, qos)
	}
	_, inner, _ := splitShare(filter)
	sub := &clientSub{qos: qos, h: h, match: inner}
	c.mu.Lock()
	prev := c.subs[filter]
	c.subs[filter] = sub // registered first so messages arriving with the SUBACK find it
	if c.firstSub.IsZero() {
		c.firstSub = time.Now()
	}
	c.notify()
	c.mu.Unlock()
	err := c.subscribe(ctx, &Subscribe{Filters: []SubscribeFilter{{Filter: filter, MaximumQoS: qos}}})
	if err != nil {
		c.mu.Lock()
		if c.subs[filter] == sub {
			if prev != nil {
				c.subs[filter] = prev // a failed re-Subscribe keeps the working Handler
			} else {
				delete(c.subs, filter)
			}
		}
		c.mu.Unlock()
	}
	return err
}

// Close sends DISCONNECT 0x00 (suppressing the will), stops reconnecting and
// returns after running Handlers have finished, so it must not be called
// from a Handler. Waiting calls return ErrClientClosed.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		<-c.exited
		return nil
	}
	c.closed = true
	c.cancel()
	c.notify()
	c.mu.Unlock()
	c.d.close() // queued Handlers run and queue their acks [notes §9]
	c.mu.Lock()
	cc := c.conn
	c.mu.Unlock()
	if cc != nil {
		cc.enqueue(&Disconnect{ReasonCode: NormalDisconnection}, nil) // [MQTT-3.14.4-3]
	}
	<-c.exited
	return nil
}

// await calls f under c.mu until it returns true, waiting for a state change
// in between. It fails when the client closes or ctx ends.
func (c *Client) await(ctx context.Context, f func() bool) error {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return ErrClientClosed
		}
		if f() {
			c.mu.Unlock()
			return nil
		}
		ch := c.changed
		c.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// notify wakes every await. c.mu is held.
func (c *Client) notify() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// route is the dispatcher's Handler: it runs every matching subscription's
// Handler. An unmatched QoS > 0 message before, or shortly after, the first
// Subscribe waits for its Subscribe; later ones are acked and dropped. One
// still waiting when the client closes is marked so it is not acked.
func (c *Client) route(ctx context.Context, m *Message) error {
	var hs []Handler
	match := func() bool {
		hs = hs[:0]
		for _, s := range c.subs {
			if matchTopic(s.match, m.Topic) {
				hs = append(hs, s.h)
			}
		}
		return len(hs) > 0
	}
	c.mu.Lock()
	match()
	c.mu.Unlock()
	if len(hs) == 0 && m.QoS > 0 {
		var first time.Time
		err := c.await(ctx, func() bool { first = c.firstSub; return match() || !first.IsZero() })
		if err == nil && len(hs) == 0 {
			hold, cancel := context.WithDeadline(ctx, first.Add(clientHoldUnmatched))
			err = c.await(hold, match)
			cancel()
		}
		if errors.Is(err, ErrClientClosed) {
			m.unacked = true // the broker keeps it for the session's next connection
			return nil
		}
		if len(hs) == 0 {
			c.log.Printf("mqtt: no subscription for topic %q: message dropped", m.Topic)
		}
	}
	var errs []error
	for _, h := range hs {
		if err := h(ctx, m); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// clientConn is one network connection. The reader goroutine is the only
// one reading the socket; the writer goroutine owns all writes and the
// keepalive, and everyone else hands it packets with enqueue, which never
// blocks.
type clientConn struct {
	c         *Client
	nc        net.Conn
	br        *bufio.Reader
	keepAlive time.Duration
	recvMax   int    // server's Receive Maximum: our send quota
	maxPacket uint32 // server's Maximum Packet Size, 0 = no limit
	maxQoS    byte
	retain    bool
	ctx       context.Context // cancelled when the connection ends
	cancel    context.CancelFunc
	lastRecv  atomic.Int64 // unix nanoseconds
	readDone  chan struct{}
	done      chan struct{} // writer exited, socket closed

	mu      sync.Mutex
	queue   []clientOut
	closing bool
	wake    chan struct{}
}

type clientOut struct {
	p       Packet       // nil: close without DISCONNECT
	written chan<- error // optional, buffered
}

// dial makes one connection attempt and installs the connection.
func (c *Client) dial(ctx context.Context) (*clientConn, error) {
	ctx, cancel := context.WithTimeout(ctx, clientConnectTimeout)
	defer cancel()
	var nc net.Conn
	var err error
	if c.network == "tls" {
		nc, err = (&tls.Dialer{Config: c.tls}).DialContext(ctx, "tcp", c.addr)
	} else {
		nc, err = (&net.Dialer{}).DialContext(ctx, "tcp", c.addr)
	}
	if err != nil {
		return nil, err
	}
	// quit ends a connection whose CONNACK was accepted but which is not
	// used, with DISCONNECT 0x00 so the server does not publish the will.
	quit := func(err error) (*clientConn, error) {
		nc.SetWriteDeadline(time.Now().Add(time.Second))
		WritePacket(nc, &Disconnect{ReasonCode: NormalDisconnection})
		nc.Close()
		return nil, err
	}
	dl, _ := ctx.Deadline()
	nc.SetDeadline(dl)
	stop := context.AfterFunc(ctx, func() { nc.SetReadDeadline(time.Unix(1, 0)) })
	ack, br, err := c.handshake(nc)
	if !stop() && err == nil {
		return quit(ctx.Err())
	}
	if err != nil {
		nc.Close()
		return nil, err
	}
	nc.SetDeadline(time.Time{})

	cc := &clientConn{c: c, nc: nc, br: br, recvMax: 65535, maxQoS: 2, retain: true,
		keepAlive: time.Duration(c.connect.KeepAlive) * time.Second,
		readDone:  make(chan struct{}), done: make(chan struct{}), wake: make(chan struct{}, 1)}
	cc.ctx, cc.cancel = context.WithCancel(context.Background())
	cc.lastRecv.Store(time.Now().UnixNano())
	pr := &ack.Properties
	if v := pr.ReceiveMaximum; v != nil {
		cc.recvMax = int(*v)
	}
	if v := pr.MaximumPacketSize; v != nil {
		cc.maxPacket = *v
	}
	if v := pr.MaximumQoS; v != nil {
		cc.maxQoS = *v
	}
	if v := pr.RetainAvailable; v != nil {
		cc.retain = *v == 1
	}
	if v := pr.ServerKeepAlive; v != nil && *v > 0 {
		cc.keepAlive = time.Duration(*v) * time.Second // [MQTT-3.2.2-21]; with 0 we keep probing at ours
	}
	if pr.AssignedClientIdentifier != "" {
		c.connect.ClientID = pr.AssignedClientIdentifier
	}
	if !c.install(cc, ack.SessionPresent) {
		return quit(ErrClientClosed)
	}
	go cc.writeLoop()
	go cc.readLoop()
	return cc, nil
}

// handshake sends CONNECT and reads the CONNACK.
func (c *Client) handshake(nc net.Conn) (*Connack, *bufio.Reader, error) {
	if err := WritePacket(nc, c.connect); err != nil {
		return nil, nil, err
	}
	br := bufio.NewReader(nc)
	p, err := ReadPacket(br, clientMaxPacket)
	if err != nil {
		return nil, nil, err
	}
	ack, ok := p.(*Connack)
	switch {
	case !ok:
		return nil, nil, fmt.Errorf("mqtt: got %T instead of CONNACK", p)
	case ack.ReasonCode >= 0x80:
		return nil, nil, &ReasonError{Op: "connect", Code: ack.ReasonCode, Reason: ack.Properties.ReasonString}
	case ack.SessionPresent && c.connect.CleanStart:
		WritePacket(nc, &Disconnect{ReasonCode: ProtocolErrorCode})
		return nil, nil, errors.New("mqtt: Session Present after Clean Start") // [MQTT-3.2.2-4]
	}
	return ack, br, nil
}

// allows checks p (of size bytes) against the server's limits.
func (cc *clientConn) allows(p *Publish, size int) error {
	switch {
	case cc.maxPacket > 0 && size > int(cc.maxPacket):
		return fmt.Errorf("mqtt: PUBLISH of %d bytes exceeds the server's Maximum Packet Size %d", size, cc.maxPacket) // [MQTT-3.2.2-15]
	case p.QoS > cc.maxQoS:
		return fmt.Errorf("mqtt: QoS %d exceeds the server's Maximum QoS %d", p.QoS, cc.maxQoS) // [MQTT-3.2.2-11]
	case p.Retain && !cc.retain:
		return errors.New("mqtt: the server does not support retained messages") // [MQTT-3.2.2-14]
	}
	return nil
}

// enqueue hands p to the writer and reports whether it was accepted. A
// *Disconnect or nil is the final packet; later ones are refused.
func (cc *clientConn) enqueue(p Packet, written chan<- error) bool {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if cc.closing {
		return false
	}
	if _, final := p.(*Disconnect); final || p == nil {
		cc.closing = true
	}
	cc.queue = append(cc.queue, clientOut{p, written})
	select {
	case cc.wake <- struct{}{}:
	default:
	}
	return true
}

func (cc *clientConn) isClosing() bool {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return cc.closing
}

// writeLoop writes queued packets in order and sends PINGREQ when nothing
// was sent, or nothing received, for one Keep Alive interval
// [MQTT-3.1.2-20]. It closes the socket on the final packet or an error.
func (cc *clientConn) writeLoop() {
	var rest []clientOut
	defer func() {
		cc.cancel()
		cc.nc.Close()
		cc.mu.Lock()
		cc.closing = true
		rest = append(rest, cc.queue...)
		cc.queue = nil
		cc.mu.Unlock()
		for _, o := range rest {
			if o.written != nil {
				o.written <- errClientConnLost
			}
		}
		close(cc.done)
	}()
	tick := time.NewTicker(cc.keepAlive / 4)
	defer tick.Stop()
	lastSent := time.Now()
	var pingAt int64
	for {
		select {
		case <-cc.wake:
			cc.mu.Lock()
			batch := cc.queue
			cc.queue = nil
			cc.mu.Unlock()
			for i, o := range batch {
				if o.p == nil {
					rest = batch[i:]
					return
				}
				cc.nc.SetWriteDeadline(time.Now().Add(writeTimeout))
				err := WritePacket(cc.nc, o.p)
				if o.written != nil {
					o.written <- err
				}
				_, final := o.p.(*Disconnect)
				if err != nil || final {
					if err != nil {
						cc.c.log.Printf("mqtt: write %T: %v", o.p, err)
					}
					rest = batch[i+1:]
					return
				}
				lastSent = time.Now()
			}
		case now := <-tick.C:
			// Probe a silent server once per PINGREQ (the reader's deadline
			// decides), but always ping when we sent nothing: a blocked reader
			// stops lastRecv, not our obligation [MQTT-3.1.2-20].
			recv := cc.lastRecv.Load()
			silent := now.Sub(time.Unix(0, recv)) >= cc.keepAlive && (pingAt == 0 || recv >= pingAt)
			// At 3/4 of the interval: with the KA/4 tick, a PINGREQ then always
			// leaves within one interval of the last packet sent [MQTT-3.1.2-20].
			if now.Sub(lastSent) >= cc.keepAlive*3/4 || silent {
				pingAt = now.UnixNano()
				cc.enqueue(&Pingreq{}, nil)
			}
		}
	}
}

// readLoop reads packets until the connection ends. The read deadline is
// set before each read, so time spent blocked handing a message to a full
// dispatcher never counts as silence (R8).
func (cc *clientConn) readLoop() {
	defer close(cc.readDone)
	defer cc.enqueue(nil, nil)
	for {
		cc.nc.SetReadDeadline(time.Now().Add(2 * cc.keepAlive))
		p, err := ReadPacket(cc.br, clientMaxPacket)
		if err != nil {
			var pe *ProtocolError
			if errors.As(err, &pe) {
				if !validReason(TypeDisconnect, pe.Code) {
					pe.Code = ProtocolErrorCode
				}
				cc.fail(pe.Code, err)
			} else if cc.c.ctx.Err() == nil {
				cc.c.log.Printf("mqtt: connection to %s lost: %v", cc.c.addr, err)
			}
			return
		}
		cc.lastRecv.Store(time.Now().UnixNano())
		if !cc.c.handle(cc, p) {
			return
		}
	}
}

// fail logs err and closes the connection with DISCONNECT code.
func (cc *clientConn) fail(code ReasonCode, err error) {
	cc.c.log.Printf("mqtt: closing connection to %s with 0x%02X: %v", cc.c.addr, byte(code), err)
	cc.enqueue(&Disconnect{ReasonCode: code}, nil)
}
