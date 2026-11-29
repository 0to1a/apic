package mqtt

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

type dispatchTestLog struct {
	mu    sync.Mutex
	lines []string
}

func (l *dispatchTestLog) Printf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

// dispatchDoneOrder records the order in which done callbacks fire.
type dispatchDoneOrder struct {
	mu  sync.Mutex
	ids []int
}

func (o *dispatchDoneOrder) done(id int) func() {
	return func() {
		o.mu.Lock()
		o.ids = append(o.ids, id)
		o.mu.Unlock()
	}
}

func (o *dispatchDoneOrder) get() []int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]int(nil), o.ids...)
}

// dispatchTopicsOnDistinctWorkers returns two topics that hash to different workers.
func dispatchTopicsOnDistinctWorkers(t *testing.T, workers int) (string, string) {
	t.Helper()
	for i := 1; i < 100; i++ {
		a, b := "t0", fmt.Sprintf("t%d", i)
		if dispatchWorker(a, workers) != dispatchWorker(b, workers) {
			return a, b
		}
	}
	t.Fatal("no two topics on distinct workers")
	return "", ""
}

func TestDispatch_OrderPerTopic(t *testing.T) {
	const workers, topics, total = 4, 10, 1000
	ta, tb := dispatchTopicsOnDistinctWorkers(t, workers)

	var mu sync.Mutex
	got := map[string][]int{}
	bothStarted := make(chan struct{})
	var startOnce sync.Once
	var started sync.WaitGroup
	started.Add(2)
	firstSeen := map[string]bool{}

	h := func(ctx context.Context, m *Message) error {
		var n int
		fmt.Sscanf(string(m.Payload), "%d", &n)
		mu.Lock()
		first := (m.Topic == ta || m.Topic == tb) && !firstSeen[m.Topic]
		if first {
			firstSeen[m.Topic] = true
		}
		got[m.Topic] = append(got[m.Topic], n)
		mu.Unlock()
		if first {
			// Both first handlers must be running at the same time.
			started.Done()
			startOnce.Do(func() { go func() { started.Wait(); close(bothStarted) }() })
			select {
			case <-bothStarted:
			case <-time.After(5 * time.Second):
				t.Errorf("topics %s and %s never ran concurrently", ta, tb)
			}
		}
		return nil
	}
	d := newDispatcher(workers, 64, h, &dispatchTestLog{})
	var order dispatchDoneOrder
	topicName := func(i int) string {
		switch i % topics {
		case 0:
			return ta
		case 1:
			return tb
		}
		return fmt.Sprintf("topic-%d", i%topics)
	}
	for i := 0; i < total; i++ {
		m := &Message{Topic: topicName(i), Payload: []byte(fmt.Sprint(i))}
		if err := d.submit(context.Background(), m, order.done(i)); err != nil {
			t.Fatal(err)
		}
	}
	d.close()

	count := 0
	for topic, ns := range got {
		for i := 1; i < len(ns); i++ {
			if ns[i] <= ns[i-1] {
				t.Fatalf("topic %s out of order: %v", topic, ns)
			}
		}
		count += len(ns)
	}
	if count != total {
		t.Fatalf("handled %d messages, want %d", count, total)
	}
	ids := order.get()
	if len(ids) != total {
		t.Fatalf("done called %d times, want %d", len(ids), total)
	}
	for i, id := range ids {
		if id != i {
			t.Fatalf("done order[%d] = %d, want %d", i, id, i)
		}
	}
}

func TestDispatch_DoneInSubmissionOrder(t *testing.T) {
	const workers = 4
	ta, tb := dispatchTopicsOnDistinctWorkers(t, workers)
	releaseA := make(chan struct{})
	bHandled := make(chan struct{})
	h := func(ctx context.Context, m *Message) error {
		if m.Topic == ta {
			<-releaseA
		} else {
			close(bHandled)
		}
		return nil
	}
	d := newDispatcher(workers, 4, h, &dispatchTestLog{})
	var order dispatchDoneOrder
	if err := d.submit(context.Background(), &Message{Topic: ta}, order.done(1)); err != nil {
		t.Fatal(err)
	}
	if err := d.submit(context.Background(), &Message{Topic: tb}, order.done(2)); err != nil {
		t.Fatal(err)
	}
	<-bHandled
	time.Sleep(20 * time.Millisecond)
	if ids := order.get(); len(ids) != 0 {
		t.Fatalf("done fired before earlier message finished: %v", ids)
	}
	close(releaseA)
	d.close()
	if ids := order.get(); len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
		t.Fatalf("done order = %v, want [1 2]", ids)
	}
}

func TestDispatch_BlocksWhenFull(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 10)
	h := func(ctx context.Context, m *Message) error {
		started <- struct{}{}
		<-release
		return nil
	}
	d := newDispatcher(1, 1, h, &dispatchTestLog{})
	ctx := context.Background()
	if err := d.submit(ctx, &Message{Topic: "a"}, nil); err != nil {
		t.Fatal(err)
	}
	<-started // message 1 left the queue and is in the handler
	if err := d.submit(ctx, &Message{Topic: "a"}, nil); err != nil {
		t.Fatal(err)
	}
	third := make(chan error, 1)
	go func() { third <- d.submit(ctx, &Message{Topic: "a"}, nil) }()
	select {
	case err := <-third:
		t.Fatalf("third submit returned early: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	release <- struct{}{} // finish message 1; message 2 starts, freeing the queue slot
	select {
	case err := <-third:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("third submit still blocked after handler released")
	}
	close(release)
	d.close()
}

func TestDispatch_SubmitCancelled(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 10)
	h := func(ctx context.Context, m *Message) error {
		started <- struct{}{}
		<-release
		return nil
	}
	d := newDispatcher(1, 1, h, &dispatchTestLog{})
	var order dispatchDoneOrder
	bg := context.Background()
	if err := d.submit(bg, &Message{Topic: "a"}, order.done(1)); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := d.submit(bg, &Message{Topic: "a"}, order.done(2)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(bg)
	res := make(chan error, 1)
	go func() { res <- d.submit(ctx, &Message{Topic: "a"}, order.done(3)) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	if err := <-res; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled submit = %v, want context.Canceled", err)
	}
	close(release)
	if err := d.submit(bg, &Message{Topic: "a"}, order.done(4)); err != nil {
		t.Fatal(err)
	}
	d.close()
	if ids := order.get(); fmt.Sprint(ids) != "[1 2 4]" {
		t.Fatalf("done order = %v, want [1 2 4]", ids)
	}
}

func TestDispatch_ErrorLoggedAndDone(t *testing.T) {
	log := &dispatchTestLog{}
	h := func(ctx context.Context, m *Message) error { return errors.New("boom") }
	d := newDispatcher(2, 4, h, log)
	done := make(chan struct{})
	if err := d.submit(context.Background(), &Message{Topic: "x/y"}, func() { close(done) }); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("done not called after handler error")
	}
	d.close()
	log.mu.Lock()
	defer log.mu.Unlock()
	if len(log.lines) != 1 || !strings.Contains(log.lines[0], "boom") || !strings.Contains(log.lines[0], "x/y") {
		t.Fatalf("log = %q, want one line with topic and error", log.lines)
	}
}

func TestDispatch_CloseDrains(t *testing.T) {
	release := make(chan struct{})
	var mu sync.Mutex
	handled := 0
	h := func(ctx context.Context, m *Message) error {
		<-release
		mu.Lock()
		handled++
		mu.Unlock()
		return nil
	}
	d := newDispatcher(2, 8, h, &dispatchTestLog{})
	var order dispatchDoneOrder
	for i := 0; i < 6; i++ {
		if err := d.submit(context.Background(), &Message{Topic: fmt.Sprint(i % 3)}, order.done(i)); err != nil {
			t.Fatal(err)
		}
	}
	closed := make(chan struct{})
	go func() { d.close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("close returned before handlers finished")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	<-closed
	d.close() // idempotent
	if handled != 6 {
		t.Fatalf("handled %d, want 6", handled)
	}
	if ids := order.get(); fmt.Sprint(ids) != "[0 1 2 3 4 5]" {
		t.Fatalf("done order = %v", ids)
	}
	if err := d.submit(context.Background(), &Message{Topic: "a"}, nil); err == nil {
		t.Fatal("submit after close succeeded")
	}
}

func TestDispatch_HandlerPanicRecovered(t *testing.T) {
	log := &dispatchTestLog{}
	var mu sync.Mutex
	var handled []string
	h := func(ctx context.Context, m *Message) error {
		if string(m.Payload) == "panic" {
			panic("kaboom")
		}
		mu.Lock()
		handled = append(handled, string(m.Payload))
		mu.Unlock()
		return nil
	}
	d := newDispatcher(1, 4, h, log)
	var order dispatchDoneOrder
	for i, p := range []string{"ok1", "panic", "ok2"} {
		if err := d.submit(context.Background(), &Message{Topic: "a", Payload: []byte(p)}, order.done(i)); err != nil {
			t.Fatal(err)
		}
	}
	d.close()
	if ids := order.get(); fmt.Sprint(ids) != "[0 1 2]" {
		t.Fatalf("done order = %v, want [0 1 2]", ids)
	}
	if fmt.Sprint(handled) != "[ok1 ok2]" {
		t.Fatalf("handled = %v, want [ok1 ok2]", handled)
	}
	log.mu.Lock()
	defer log.mu.Unlock()
	if len(log.lines) != 1 || !strings.Contains(log.lines[0], "kaboom") || !strings.Contains(log.lines[0], `"a"`) {
		t.Fatalf("log = %q, want one line with topic and panic value", log.lines)
	}
}

func TestDispatch_MixedNilDone(t *testing.T) {
	const workers = 4
	ta, tb := dispatchTopicsOnDistinctWorkers(t, workers)
	releaseA := make(chan struct{})
	h := func(ctx context.Context, m *Message) error {
		if m.Topic == ta {
			<-releaseA
		}
		return nil
	}
	d := newDispatcher(workers, 8, h, &dispatchTestLog{})
	var order dispatchDoneOrder
	submit := func(topic string, done func()) {
		if err := d.submit(context.Background(), &Message{Topic: topic}, done); err != nil {
			t.Fatal(err)
		}
	}
	submit(tb, nil) // untracked
	submit(ta, order.done(1))
	submit(tb, nil) // untracked, behind a pending done
	submit(tb, order.done(2))
	time.Sleep(20 * time.Millisecond)
	if ids := order.get(); len(ids) != 0 {
		t.Fatalf("done fired before earlier tracked message finished: %v", ids)
	}
	close(releaseA)
	d.close()
	if ids := order.get(); fmt.Sprint(ids) != "[1 2]" {
		t.Fatalf("done order = %v, want [1 2]", ids)
	}
}

func TestDispatch_NegativeQueue(t *testing.T) {
	d := newDispatcher(-1, -5, func(ctx context.Context, m *Message) error { return nil }, nil)
	done := make(chan struct{})
	if err := d.submit(context.Background(), &Message{Topic: "a"}, func() { close(done) }); err != nil {
		t.Fatal(err)
	}
	<-done
	d.close()
}
