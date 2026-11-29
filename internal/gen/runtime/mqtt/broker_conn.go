package mqtt

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net"
	"sync"
	"time"
)

const (
	connectTimeout = 10 * time.Second // TLS handshake + CONNECT must arrive within this (§3.1.4)
	maxClientIDLen = 256              // bytes; more than the spec's 23 [MQTT-3.1.3-5], bounded against abuse
)

// writeTimeout bounds each packet write and, once closing, the whole shutdown;
// a client that stops reading is dropped. A variable so tests can shorten it.
var writeTimeout = 10 * time.Second

// brokerConn is one network connection after its CONNECT was accepted. The
// read loop runs on the serve goroutine; one writer goroutine owns all socket
// writes, and everything else (other connections, Close, in-process
// workers) hands it packets with enqueue, which never blocks.
type brokerConn struct {
	b       *Broker
	nc      net.Conn
	connect *Connect                  // as received: will, Receive Maximum, Maximum Packet Size, Session Expiry for Tasks 5–6
	id      string                    // Client ID, assigned if the CONNECT had none
	user    *User                     // ledger user whose Rules apply, or nil
	sess    *session                  // set by attach
	aliases [topicAliasMax + 1]string // inbound Topic Aliases by number (§3.3.2.3.4); read loop only

	mu        sync.Mutex
	queue     []Packet     // nil entry: close without sending DISCONNECT
	acks      []*ackTicket // QoS > 0 acks in PUBLISH order, waiting to be queued (broker_local.go)
	publishes int          // PUBLISH packets queued and not yet taken by the writer
	closing   bool         // final packet queued; later packets are discarded
	starved   bool         // offer found the queue full: refill the session's backlog once it drains
	wake      chan struct{}
	done      chan struct{} // closed when the writer has exited and closed the socket
}

// serve runs one accepted socket from CONNECT to close.
func (b *Broker) serve(nc net.Conn) {
	defer b.wg.Done()
	defer func() {
		b.mu.Lock()
		delete(b.pending, nc)
		b.mu.Unlock()
		nc.Close()
	}()
	br := bufio.NewReader(nc)
	c := b.handshake(nc, br)
	if c == nil {
		return
	}
	go c.writeLoop()
	c.readLoop(br)
	c.enqueue(nil)
	<-c.done
	b.detach(c)
}

// handshake reads and checks the CONNECT and attaches the connection. On
// refusal it writes the CONNACK itself (no writer exists yet) and returns nil;
// the caller then closes without reading further [MQTT-3.1.4-6].
func (b *Broker) handshake(nc net.Conn, br *bufio.Reader) *brokerConn {
	nc.SetDeadline(time.Now().Add(connectTimeout))
	refuse := func(code ReasonCode) *brokerConn {
		b.log.Printf("mqtt: %s: CONNECT refused: 0x%02X", nc.RemoteAddr(), byte(code))
		WritePacket(nc, &Connack{ReasonCode: code})
		return nil
	}
	p, err := ReadPacket(br, b.cfg.MaxPacketSize)
	var pe *ProtocolError
	switch {
	case errors.Is(err, ErrUnsupportedVersion):
		WriteConnackUnsupportedV311(nc)
		return nil
	case errors.As(err, &pe):
		if !validReason(TypeConnack, pe.Code) {
			pe.Code = ProtocolErrorCode
		}
		return refuse(pe.Code)
	case err != nil:
		return nil
	}
	cp, ok := p.(*Connect)
	switch {
	case !ok:
		return nil // first packet must be CONNECT [MQTT-3.1.0-1]; nothing negotiated, so no reply
	case cp.Properties.AuthenticationMethod != "":
		return refuse(BadAuthenticationMethod) // enhanced auth is not supported
	case len(cp.ClientID) > maxClientIDLen:
		return refuse(ClientIdentifierNotValid)
	case cp.WillFlag && !validTopicName(cp.WillTopic):
		return refuse(TopicNameInvalid)
	}
	c := &brokerConn{b: b, nc: nc, connect: cp, id: cp.ClientID, wake: make(chan struct{}, 1), done: make(chan struct{})}
	maxSize := b.cfg.MaxPacketSize
	ack := &Connack{Properties: Properties{
		MaximumPacketSize: &maxSize,
		ReceiveMaximum:    ptrTo[uint16](brokerReceiveMax),
		TopicAliasMaximum: ptrTo[uint16](topicAliasMax),
	}}
	if c.id == "" {
		c.id = newClientID()
		ack.Properties.AssignedClientIdentifier = c.id // [MQTT-3.2.2-16]
	}
	if ok, c.user = b.login(c.id, cp.Username, cp.Password); !ok {
		return refuse(BadUserNameOrPassword)
	}
	if code := b.attach(c, ack); code != Success {
		return refuse(code)
	}
	return c
}

// newClientID returns a random Assigned Client Identifier.
func newClientID() string {
	var r [8]byte
	rand.Read(r[:])
	return "auto-" + hex.EncodeToString(r[:])
}

// readLoop reads packets until the client disconnects, the connection fails
// or a packet requires closing it. Keep Alive is a read deadline set before
// each read [MQTT-3.1.2-22], so time spent handling a packet (e.g. blocked on
// a full queue) never counts against it.
func (c *brokerConn) readLoop(br *bufio.Reader) {
	keepAlive := time.Duration(c.connect.KeepAlive) * time.Second * 3 / 2
	for {
		var deadline time.Time
		if keepAlive > 0 {
			deadline = time.Now().Add(keepAlive)
		}
		c.nc.SetReadDeadline(deadline)
		p, err := ReadPacket(br, c.b.cfg.MaxPacketSize)
		var pe *ProtocolError
		var ne net.Error
		switch {
		case err == nil:
			if c.isClosing() || !c.handle(p) {
				return // a closing connection (taken over, broker closing) handles nothing more
			}
			continue
		case errors.As(err, &pe):
			if !validReason(TypeDisconnect, pe.Code) {
				pe.Code = ProtocolErrorCode // e.g. 0x84 from a second CONNECT naming another protocol
			}
			c.fail(pe.Code, err)
		case errors.Is(err, ErrUnsupportedVersion):
			c.fail(ProtocolErrorCode, err) // a second CONNECT [MQTT-3.1.0-2]
		case errors.As(err, &ne) && ne.Timeout():
			c.fail(KeepAliveTimeout, err)
		}
		return
	}
}

// handle processes one packet from the client and reports whether to keep
// reading.
func (c *brokerConn) handle(p Packet) bool {
	switch p := p.(type) {
	case *Pingreq:
		c.enqueue(&Pingresp{}) // [MQTT-3.12.4-1]
	case *Subscribe:
		c.subscribe(p)
	case *Disconnect:
		c.disconnect(p)
		return false
	case *Auth:
		c.fail(BadAuthenticationMethod, errors.New("AUTH without enhanced authentication")) // §3.15
		return false
	case *Connect, *Connack, *Suback, *Unsuback, *Pingresp:
		c.fail(ProtocolErrorCode, errors.New("server-to-client or repeated packet from client")) // [MQTT-3.1.0-2], R16
		return false
	default:
		return c.route(p)
	}
	return true
}

// fail logs why the connection is being closed and sends DISCONNECT code.
func (c *brokerConn) fail(code ReasonCode, err error) {
	c.b.log.Printf("mqtt: client %q: closing with 0x%02X: %v", c.id, byte(code), err)
	c.shutdown(code)
}

// enqueue hands p to the writer without blocking and reports whether it was
// accepted. A *Disconnect or nil (close silently) is the final packet: later
// packets are discarded, packets still queued are skipped (except CONNACK),
// and the socket gets one absolute write deadline, so the whole shutdown
// takes at most writeTimeout however large the backlog.
// A QoS 0 PUBLISH is refused once MaxQueued PUBLISHes are queued (QoS > 0
// ones are bounded by the session's send quota); other packets are never
// refused while open.
func (c *brokerConn) enqueue(p Packet) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.enqueueLocked(p)
}

// enqueueLocked is enqueue with c.mu held.
func (c *brokerConn) enqueueLocked(p Packet) bool {
	if c.closing {
		return false
	}
	if pub, ok := p.(*Publish); ok {
		if pub.QoS == 0 && c.publishes >= c.b.cfg.MaxQueued {
			return false
		}
		c.publishes++
	}
	if _, final := p.(*Disconnect); final || p == nil {
		c.closing = true
		c.nc.SetWriteDeadline(time.Now().Add(writeTimeout))
	}
	c.queue = append(c.queue, p)
	select {
	case c.wake <- struct{}{}:
	default:
	}
	return true
}

// offer queues QoS 0 p if fewer than MaxQueued PUBLISHes are queued and
// otherwise marks the connection starved, so the writer refills the session's
// backlog once half of the queue is written.
func (c *brokerConn) offer(p *Publish) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.publishes >= c.b.cfg.MaxQueued {
		c.starved = true
		return false
	}
	return c.enqueueLocked(p)
}

func (c *brokerConn) isClosing() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closing
}

// shutdown closes the connection after sending DISCONNECT code. It is safe
// from any goroutine and a no-op once the connection is closing.
func (c *brokerConn) shutdown(code ReasonCode) {
	c.enqueue(&Disconnect{ReasonCode: code})
}

// writeLoop writes queued packets in order, each complete in one write with
// its own deadline, and closes the socket (unblocking the reader) on the final
// packet or a write error.
func (c *brokerConn) writeLoop() {
	defer close(c.done)
	defer c.nc.Close()
	for range c.wake {
		c.mu.Lock()
		batch := c.queue
		c.queue = nil
		c.mu.Unlock()
		for _, p := range batch {
			if p == nil {
				return
			}
			if !c.arm(p) {
				continue
			}
			if err := WritePacket(c.nc, p); err != nil {
				c.b.log.Printf("mqtt: client %q: write %T: %v", c.id, p, err)
				c.mu.Lock()
				c.closing = true
				c.mu.Unlock()
				return
			}
			switch p.(type) {
			case *Publish:
				c.b.sent.Add(1)
			case *Disconnect:
				return
			}
		}
		c.mu.Lock()
		refill := c.starved && c.publishes <= c.b.cfg.MaxQueued/2 // else more was queued meanwhile: c.wake is set
		c.starved = c.starved && !refill
		c.mu.Unlock()
		if refill {
			c.sess.refill(c)
		}
	}
}

// arm reports whether to write p and, while the connection is open, gives the
// write its own deadline. Once closing, only CONNACK (always first) and the
// final DISCONNECT are written, under the deadline set by enqueue. Checking
// and setting under c.mu means enqueue's deadline is never overwritten.
func (c *brokerConn) arm(p Packet) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := p.(*Publish); ok {
		c.publishes--
	}
	if c.closing {
		switch p.(type) {
		case *Connack, *Disconnect:
			return true
		}
		return false
	}
	c.nc.SetWriteDeadline(time.Now().Add(writeTimeout))
	return true
}
