package mqtt

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
)

// localMaxBytes bounds the payload and topic bytes queued for in-process
// handlers before QoS 0 deliveries are dropped (R21); QoS ≥ 1 is always
// queued. A variable so tests can shrink it.
var localMaxBytes int64 = 64 << 20

var errBrokerClosed = errors.New("mqtt: broker closed")

// localTarget is one in-process subscription: b.Subscribe's handler and QoS.
type localTarget struct {
	h   Handler
	qos byte
}

// localJob is one message for the in-process handlers it matched.
type localJob struct {
	m       *Message
	targets []localTarget
	ack     *ackTicket // released once the targets have returned; nil for none
	size    int64      // counted in Broker.localBytes
}

// localWorker is one worker of the broker's single in-process pool (R13):
// an unbounded FIFO, so queueing never blocks (R21), drained by one
// goroutine. A topic always maps to the same worker, which keeps its
// messages in order while different topics run in parallel.
type localWorker struct {
	mu   sync.Mutex
	jobs []localJob
	wake chan struct{} // 1-buffered
}

// enter counts an application call in b.wg unless the broker is closed, so
// Close saves DataDir only once the call has finished.
func (b *Broker) enter() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return false
	}
	b.wg.Add(1)
	return true
}

// Publish routes a message from the application to network and in-process
// subscribers. It is not subject to ACL and may publish under $SYS. It never
// blocks on subscribers; with QoS ≥ 1 it returns once the broker has routed
// the message. ctx is not used: nothing waits.
func (b *Broker) Publish(_ context.Context, topic string, payload []byte, qos byte, retain bool) error {
	if !validTopicName(topic) || qos > 2 {
		return fmt.Errorf("mqtt: publish: invalid topic %q or QoS %d", topic, qos)
	}
	// As a network client's: no subscriber could be sent a larger one.
	p := &Publish{Topic: topic, Payload: payload, QoS: qos, PacketID: uint16(min(qos, 1))}
	var n byteCounter
	if len(payload) > int(b.cfg.MaxPacketSize) || WritePacket(&n, p) != nil || n > byteCounter(b.cfg.MaxPacketSize) {
		return fmt.Errorf("mqtt: publish %q: message larger than the maximum packet size (%d bytes)", topic, b.cfg.MaxPacketSize)
	}
	if !b.enter() {
		return errBrokerClosed
	}
	defer b.wg.Done()
	// The payload is kept (retained, queued for sessions): don't share the caller's buffer.
	b.publish(&message{topic: topic, payload: bytes.Clone(payload), qos: qos, retain: retain}, nil)
	return nil
}

// Subscribe registers h for messages matching filter, delivered at QoS
// min(publish, qos), starting with the matching retained messages, which
// come before any later live message. Handlers run on the broker's worker
// pool: in order per topic, in parallel across topics; a network publisher's
// QoS ≥ 1 ack waits until they return (R5). Local subscriptions are not
// subject to ACL and are not network clients. Shared subscriptions are not
// supported in process. It never blocks on handlers.
func (b *Broker) Subscribe(_ context.Context, filter string, qos byte, h Handler) error {
	if _, _, shared := splitShare(filter); shared || !validTopicFilter(filter) || qos > 2 || h == nil {
		return fmt.Errorf("mqtt: subscribe: invalid filter %q, QoS %d or nil handler", filter, qos)
	}
	if !b.enter() {
		return errBrokerClosed
	}
	defer b.wg.Done()
	t := []localTarget{{h, qos}}
	b.routeMu.Lock()
	sub := b.localSubs[filter]
	sub.s = b.local
	sub.opts.Filter = filter
	sub.local = append(slices.Clip(sub.local), t[0]) // copy on write: routed copies of the old slice stay valid
	b.localSubs[filter] = sub
	b.addSub(filter, sub)
	dropping := false
	for topic, m := range b.retained {
		if m.expired() {
			delete(b.retained, topic)
		} else if matchTopic(filter, topic) {
			dropping = b.postLocal(m, true, t, nil) || dropping // under routeMu: before live messages
		}
	}
	b.routeMu.Unlock()
	b.logLocalDrop(dropping)
	return nil
}

// postLocal queues m for targets without blocking; ack (may be nil) gets a
// hold released once they have returned. Over localMaxBytes, a delivery that
// is QoS 0 for every target is dropped instead; postLocal reports whether
// that starts a drop episode, for the caller to log once no lock is held.
// Routing calls it under routeMu, which fixes the order of local deliveries.
func (b *Broker) postLocal(m *message, retain bool, targets []localTarget, ack *ackTicket) (startsDropping bool) {
	var qos byte
	for _, t := range targets {
		qos = max(qos, min(m.qos, t.qos))
	}
	size := int64(len(m.topic) + len(m.payload))
	if qos == 0 && b.localBytes.Load()+size > localMaxBytes {
		return b.localOver.CompareAndSwap(false, true)
	}
	b.localBytes.Add(size)
	if ack != nil {
		ack.hold++ // the ticket is not shared yet: postLocal runs on the publisher's read loop
	}
	w := b.workers[dispatchWorker(m.topic, len(b.workers))]
	w.mu.Lock()
	w.jobs = append(w.jobs, localJob{m: &Message{Topic: m.topic, Payload: m.payload, QoS: m.qos, Retain: retain}, targets: targets, ack: ack, size: size})
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
	return false
}

func (b *Broker) logLocalDrop(start bool) {
	if start {
		b.log.Printf("mqtt: in-process queue over %d bytes, dropping QoS 0 messages for local subscriptions", localMaxBytes)
	}
}

// localWork runs w's jobs in order until Close, finishing what is queued.
func (b *Broker) localWork(w *localWorker) {
	defer b.localWG.Done()
	for {
		w.mu.Lock()
		if len(w.jobs) == 0 {
			w.mu.Unlock()
			select {
			case <-w.wake:
				continue
			case <-b.localStop:
			}
			w.mu.Lock()
			if len(w.jobs) == 0 {
				w.mu.Unlock()
				return
			}
		}
		j := w.jobs[0]
		w.jobs[0] = localJob{}
		w.jobs = w.jobs[1:]
		w.mu.Unlock()
		b.runLocal(j)
	}
}

// runLocal calls each target of j with no lock held, then releases its ack.
func (b *Broker) runLocal(j localJob) {
	for _, t := range j.targets {
		m := *j.m
		m.QoS = min(m.QoS, t.qos)
		if err := callHandler(context.Background(), t.h, &m); err != nil {
			b.log.Printf("mqtt: handler for topic %q: %v", m.Topic, err)
		}
	}
	if b.localBytes.Add(-j.size) <= localMaxBytes/2 {
		b.localOver.Store(false) // well below the limit again: the next drop starts a new episode
	}
	j.ack.release()
}

// callHandler runs h, turning a panic into an error so the worker and the
// other targets of the message survive (R12).
func callHandler(ctx context.Context, h Handler, m *Message) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return h(ctx, m)
}

// ackTicket is a QoS > 0 PUBLISH's ack waiting on its connection's ack FIFO
// (brokerConn.acks): sent once nothing holds it and every earlier ack is
// sent, so acks leave in PUBLISH order per connection [MQTT-4.6.0-2/3] and
// after the in-process handlers return (R5). Holds: one for routing, one per
// queued local job. Guarded by c.mu once queued.
type ackTicket struct {
	c    *brokerConn
	p    Packet // set when routing is done
	hold int
}

// queueAck queues t with its ack p and drops the routing hold. Called from
// the read loop after routing.
func (c *brokerConn) queueAck(t *ackTicket, p Packet) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t.p = p
	t.dropHold()
	c.acks = append(c.acks, t)
	c.flushAcksLocked()
}

// release drops a hold on t, sending what is ready. Never blocks.
func (t *ackTicket) release() {
	if t == nil {
		return
	}
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	t.dropHold()
	t.c.flushAcksLocked()
}

// dropHold drops a hold with c.mu held. At zero the handlers are done, so
// a QoS 2 id waiting on them can now be saved (settled).
func (t *ackTicket) dropHold() {
	if t.hold--; t.hold == 0 {
		t.c.b.touch()
	}
}

// settled reports whether every in-process handler t waits for has returned
// (nil: a restored id, settled). Its id is stored in DataDir only then: a
// crash before that must not leave a stored id without the handler having
// seen the message (R30). Called with the session's mu held, which orders it
// after the routing that added holds without c.mu.
func (t *ackTicket) settled() bool {
	if t == nil {
		return true
	}
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	return t.hold == 0
}

// flushAcksLocked sends the acks at the head of the FIFO that nothing holds.
// c.mu is held.
func (c *brokerConn) flushAcksLocked() {
	for len(c.acks) > 0 && c.acks[0].hold == 0 {
		c.enqueueLocked(c.acks[0].p)
		c.acks[0] = nil
		c.acks = c.acks[1:]
	}
}

// queuedAcks counts the acks queued and not yet sent that hold the client's
// send quota (§4.9) without being in s.inbound: PUBACKs and refused PUBRECs
// (an accepted PUBREC's id is already counted in s.inbound). It also reports
// whether an ack for id is queued.
func (c *brokerConn) queuedAcks(id uint16) (n int, queued bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, t := range c.acks {
		switch p := t.p.(type) {
		case *Puback:
			n++
			queued = queued || p.PacketID == id
		case *Pubrec:
			if p.ReasonCode >= 0x80 {
				n++
			}
			queued = queued || p.PacketID == id
		}
	}
	return n, queued
}
