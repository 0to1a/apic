package mqtt

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"sync"
)

var errDispatcherClosed = errors.New("mqtt: dispatcher closed")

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
// submitter whose submit was cancelled), and must not call back into the
// dispatcher.
type dispatcher struct {
	h      Handler
	log    Logger
	queues []chan dispatchJob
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
// queue messages (a negative queue counts as 0). A nil log uses log.Default().
// A Handler panic is recovered and logged like a returned error.
func newDispatcher(workers, queue int, h Handler, l Logger) *dispatcher {
	if l == nil {
		l = log.Default()
	}
	d := &dispatcher{h: h, log: l, queues: make([]chan dispatchJob, max(workers, 1))}
	for i := range d.queues {
		d.queues[i] = make(chan dispatchJob, max(queue, 0))
		d.wg.Add(1)
		go d.work(d.queues[i])
	}
	return d
}

// dispatchWorker picks the worker index for topic.
func dispatchWorker(topic string, workers int) int {
	h := fnv.New32a()
	io.WriteString(h, topic)
	return int(h.Sum32() % uint32(workers))
}

// submit queues m for its topic's worker, blocking while that worker's queue
// is full. It returns ctx.Err() if ctx ends while blocked, and
// errDispatcherClosed after close; done is then never called. Otherwise done
// (which may be nil) is called once after the Handler returns, in submission
// order. The Handler receives ctx's values but not its cancellation, because
// the message outlives the submit call.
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

	select {
	case d.queues[dispatchWorker(m.Topic, len(d.queues))] <- dispatchJob{context.WithoutCancel(ctx), m, t}:
		return nil
	case <-ctx.Done():
		d.finish(t, false)
		return ctx.Err()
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

func (d *dispatcher) work(q chan dispatchJob) {
	defer d.wg.Done()
	for j := range q {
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
