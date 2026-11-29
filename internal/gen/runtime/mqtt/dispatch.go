package mqtt

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"sync"
	"sync/atomic"
)

var (
	errDispatcherClosed = errors.New("mqtt: dispatcher closed")
	errDispatcherFull   = errors.New("mqtt: dispatcher queue full")
)

// dispatcher runs a Handler on a fixed pool of workers. Each message goes to
// the worker chosen by the FNV-1a hash of its concrete topic, so messages on
// one topic are handled sequentially in submission order while different
// topics run in parallel.
//
// done callbacks fire strictly in submission order: done for message N runs
// only after the Handler of N and of every earlier submitted message has
// returned, so acks leave in receipt order [MQTT-4.6.0-2/3]. Messages
// submitted with a nil done are not tracked and do not hold back later dones.
// done callbacks run one at a time, usually on a worker goroutine (or on a
// submitter whose submit was refused), and must not call back into the
// dispatcher.
//
// submit never blocks (the client's read loop calls it, and a Handler may be
// waiting for an ack only that loop can read). Each worker's queue holds
// queue untracked messages; the same room again is reserved for tracked ones
// (QoS > 0, bounded by our Receive Maximum), which untracked ones can't use.
type dispatcher struct {
	h      Handler
	log    Logger
	queue  int // untracked messages a worker's queue admits
	queues []chan dispatchJob
	over   []atomic.Bool  // per worker: untracked messages are being dropped
	wg     sync.WaitGroup // workers

	mu      sync.Mutex
	closed  bool
	sending sync.WaitGroup    // submits between the closed check and the queue send
	pending []*dispatchTicket // done callbacks not yet called, in submission order

	release   sync.Mutex // serializes popping and calling done callbacks
	closeOnce sync.Once
}

type dispatchJob struct {
	ctx    context.Context
	m      *Message
	ticket *dispatchTicket
}

type dispatchTicket struct {
	done     func() // nil when the submit was abandoned
	finished bool
}

// newDispatcher starts workers goroutines (at least one), each with a queue of
// queue untracked messages plus as many tracked ones (a negative queue counts
// as 0). A nil log uses log.Default(). A Handler panic is recovered and
// logged like a returned error.
func newDispatcher(workers, queue int, h Handler, l Logger) *dispatcher {
	if l == nil {
		l = log.Default()
	}
	n := max(workers, 1)
	d := &dispatcher{h: h, log: l, queue: max(queue, 0), queues: make([]chan dispatchJob, n), over: make([]atomic.Bool, n)}
	for i := range d.queues {
		d.queues[i] = make(chan dispatchJob, max(2*d.queue, 1))
		d.wg.Add(1)
		go d.work(i)
	}
	return d
}

// dispatchWorker picks the worker index for topic.
func dispatchWorker(topic string, workers int) int {
	h := fnv.New32a()
	io.WriteString(h, topic)
	return int(h.Sum32() % uint32(workers))
}

// submit queues m for its topic's worker without blocking. A message with a
// nil done is untracked: with the worker's untracked room used up it is
// dropped (logged once per episode). It returns errDispatcherFull when m does
// not fit and errDispatcherClosed after close; done is then never called.
// Otherwise done (which may be nil) is called once after the Handler returns,
// in submission order. The Handler receives ctx's values but not its
// cancellation, because the message outlives the submit call.
func (d *dispatcher) submit(ctx context.Context, m *Message, done func()) error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return errDispatcherClosed
	}
	var t *dispatchTicket
	if done != nil {
		t = &dispatchTicket{done: done}
		d.pending = append(d.pending, t)
	}
	d.sending.Add(1)
	d.mu.Unlock()
	defer d.sending.Done()

	w := dispatchWorker(m.Topic, len(d.queues))
	q := d.queues[w]
	if t == nil && len(q) >= d.queue {
		if d.over[w].CompareAndSwap(false, true) {
			d.log.Printf("mqtt: handler queue full, dropping QoS 0 messages (topic %q)", m.Topic)
		}
		return errDispatcherFull
	}
	select { // full only when tracked messages overrun the reserved room
	case q <- dispatchJob{context.WithoutCancel(ctx), m, t}:
		return nil
	default:
		d.finish(t, false)
		return errDispatcherFull
	}
}

// close stops accepting messages, runs the Handler for every queued message,
// calls the remaining done callbacks in order and returns once all workers have
// exited. It is safe to call more than once.
func (d *dispatcher) close() {
	d.closeOnce.Do(func() {
		d.mu.Lock()
		d.closed = true
		d.mu.Unlock()
		d.sending.Wait() // no submit can send on a queue after this
		for _, q := range d.queues {
			close(q)
		}
		d.wg.Wait()
	})
}

func (d *dispatcher) work(w int) {
	defer d.wg.Done()
	q := d.queues[w]
	for j := range q {
		if len(q) <= d.queue/2 {
			d.over[w].Store(false) // well below the limit again: the next drop starts a new episode
		}
		if err := d.handle(j); err != nil {
			d.log.Printf("mqtt: handler for topic %q: %v", j.m.Topic, err)
		}
		d.finish(j.ticket, true)
	}
}

// handle runs the Handler for one message, turning a panic into an error so
// the worker, its queue and the pending done callbacks survive.
func (d *dispatcher) handle(j dispatchJob) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return d.h(j.ctx, j.m)
}

// finish marks t finished and calls every done callback at the head of the
// pending list whose message is finished. call=false drops t's callback.
func (d *dispatcher) finish(t *dispatchTicket, call bool) {
	if t == nil {
		return
	}
	d.release.Lock()
	defer d.release.Unlock()

	d.mu.Lock()
	t.finished = true
	if !call {
		t.done = nil
	}
	n := 0
	for n < len(d.pending) && d.pending[n].finished {
		n++
	}
	ready := append([]*dispatchTicket(nil), d.pending[:n]...)
	clear(d.pending[:n])
	d.pending = d.pending[n:]
	d.mu.Unlock()

	for _, r := range ready {
		if r.done != nil {
			r.done()
		}
	}
}
