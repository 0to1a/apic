package mqtt

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
)

// localQueue is the per-worker queue of the broker's in-process dispatcher
// (R13: one dispatcher, GOMAXPROCS workers, for every local subscription).
const localQueue = 64

var errBrokerClosed = errors.New("mqtt: broker closed")

// localTarget is one in-process subscription: b.Subscribe's handler and QoS.
type localTarget struct {
	h   Handler
	qos byte
}

// localKey carries a message's []localTarget through the dispatcher.
type localKey struct{}

// Publish routes a message from the application to network and in-process
// subscribers. It is not subject to ACL and may publish under $SYS. With QoS
// ≥ 1 it returns once the broker has routed the message; it blocks while the
// in-process queue for the topic is full, until ctx ends.
func (b *Broker) Publish(ctx context.Context, topic string, payload []byte, qos byte, retain bool) error {
	if !validTopicName(topic) || qos > 2 {
		return fmt.Errorf("mqtt: publish: invalid topic %q or QoS %d", topic, qos)
	}
	if b.ctx.Err() != nil {
		return errBrokerClosed
	}
	// The payload is kept (retained, queued for sessions): don't share the caller's buffer.
	return b.publishAll(ctx, &message{topic: topic, payload: bytes.Clone(payload), qos: qos, retain: retain})
}

// Subscribe registers h for messages matching filter, delivered at QoS
// min(publish, qos), starting with the matching retained messages. Handlers
// run on the broker's dispatcher: in order per topic, in parallel across
// topics; a network publisher's QoS ≥ 1 ack waits until they return (R5).
// Local subscriptions are not subject to ACL and are not network clients.
// Shared subscriptions are not supported in process.
func (b *Broker) Subscribe(ctx context.Context, filter string, qos byte, h Handler) error {
	if _, _, shared := splitShare(filter); shared || !validTopicFilter(filter) || qos > 2 || h == nil {
		return fmt.Errorf("mqtt: subscribe: invalid filter %q, QoS %d or nil handler", filter, qos)
	}
	if b.ctx.Err() != nil {
		return errBrokerClosed
	}
	t := localTarget{h, qos}
	b.routeMu.Lock()
	sub := b.localSubs[filter]
	sub.s = b.local
	sub.opts.Filter = filter
	sub.local = append(slices.Clip(sub.local), t) // copy on write: routed copies of the old slice stay valid
	b.localSubs[filter] = sub
	b.addSub(filter, sub)
	var retained []*message
	for topic, m := range b.retained {
		if m.expired() {
			delete(b.retained, topic)
		} else if matchTopic(filter, topic) {
			retained = append(retained, m)
		}
	}
	b.routeMu.Unlock()
	for _, m := range retained {
		if err := b.deliverLocal(ctx, localMessage(m, true), []localTarget{t}, nil); err != nil {
			return err
		}
	}
	return nil
}

// publishAll routes m to network sessions and in-process subscriptions,
// blocking while the in-process queue is full. No lock may be held.
func (b *Broker) publishAll(ctx context.Context, m *message) error {
	if _, local := b.publish(m); len(local) > 0 {
		return b.deliverLocal(ctx, localMessage(m, false), local, nil)
	}
	return nil
}

func localMessage(m *message, retain bool) *Message {
	return &Message{Topic: m.topic, Payload: m.payload, QoS: m.qos, Retain: retain}
}

// deliverLocal submits m for targets to the dispatcher; done (may be nil)
// runs once they have returned, in submission order. It blocks while the
// topic's queue is full, until ctx ends or the broker closes, so it must be
// called with no lock held.
func (b *Broker) deliverLocal(ctx context.Context, m *Message, targets []localTarget, done func()) error {
	ctx, cancel := context.WithCancel(context.WithValue(ctx, localKey{}, targets))
	defer cancel()
	defer context.AfterFunc(b.ctx, cancel)()
	return b.disp.submit(ctx, m, done)
}

// runLocal is the dispatcher's Handler: it calls each target of m.
func (b *Broker) runLocal(ctx context.Context, m *Message) error {
	targets, _ := ctx.Value(localKey{}).([]localTarget)
	var errs []error
	for _, t := range targets {
		mm := *m
		mm.QoS = min(m.QoS, t.qos)
		if err := callHandler(ctx, t.h, &mm); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// callHandler runs h, turning a panic into an error so the other targets of
// the message still run (R12).
func callHandler(ctx context.Context, h Handler, m *Message) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return h(ctx, m)
}

// ackAfter sends ack (nil for QoS 0) for a PUBLISH from c once the in-process
// handlers in local have returned (R5). While an earlier ack still waits,
// later ones go through the dispatcher too, so acks leave in PUBLISH order
// [MQTT-4.6.0-2/3]. Called from the read loop, which blocks while the
// dispatcher queue is full; Keep Alive is paused meanwhile (R8).
func (c *brokerConn) ackAfter(topic string, m *message, local []localTarget, ack Packet) {
	if len(local) == 0 && (ack == nil || c.waiting.Load() == 0) {
		if ack != nil {
			c.enqueue(ack)
		}
		return
	}
	var done func()
	if ack != nil {
		c.waiting.Add(1)
		done = func() {
			c.enqueue(ack) // before the decrement: a later direct ack must not overtake it
			c.waiting.Add(-1)
		}
	}
	lm := &Message{Topic: topic}
	if m != nil {
		lm = localMessage(m, false)
	}
	c.b.deliverLocal(c.b.ctx, lm, local, done) // fails only when the broker closes
}
