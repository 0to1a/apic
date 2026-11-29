package runtime

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync"
)

// sseWriter is one Server-Sent Events response. Generated `stream:` routes
// hand its send method to the service and call finish with whatever the
// service returns. Headers go out lazily on the first event, so an error
// returned before any event still gets a normal HTTP status and envelope.
type sseWriter struct {
	w       http.ResponseWriter
	r       *http.Request
	rc      *http.ResponseController
	cfg     *Config
	mu      sync.Mutex // send may be called from several goroutines
	started bool
}

func newSSEWriter(w http.ResponseWriter, r *http.Request, cfg *Config) *sseWriter {
	return &sseWriter{w: w, r: r, rc: http.NewResponseController(w), cfg: cfg}
}

func (s *sseWriter) start() {
	if s.started {
		return
	}
	s.started = true
	h := s.w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no") // stop nginx from buffering the stream
	s.w.WriteHeader(http.StatusOK)
}

// writeEvent writes one SSE frame. Every line of the encoded payload gets
// its own "data: " prefix, so a custom Encoder that emits newlines can't
// split the frame.
func (s *sseWriter) writeEvent(event string, encode func(*bytes.Buffer) error) error {
	var buf bytes.Buffer
	if err := encode(&buf); err != nil {
		return err
	}
	var frame bytes.Buffer
	if event != "" {
		frame.WriteString("event: " + event + "\n")
	}
	for _, line := range bytes.Split(bytes.TrimRight(buf.Bytes(), "\n"), []byte("\n")) {
		frame.WriteString("data: ")
		frame.Write(line)
		frame.WriteByte('\n')
	}
	frame.WriteByte('\n')
	if _, err := s.w.Write(frame.Bytes()); err != nil {
		return err
	}
	// Fails with http.ErrNotSupported when a middleware wraps the
	// ResponseWriter without Flush or Unwrap — events would sit in a buffer.
	return s.rc.Flush()
}

func (s *sseWriter) send(data any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.start()
	return s.writeEvent("", func(b *bytes.Buffer) error { return s.cfg.Encoder.Success(b, data) })
}

// finish ends the stream with the service's return value: nothing more on
// success, a plain error response if no event was sent yet, otherwise an
// `event: error` frame. A client that went away is not an error; a deadline
// (e.g. a timeout middleware) is.
func (s *sseWriter) finish(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if errors.Is(s.r.Context().Err(), context.Canceled) {
		return
	}
	if err == nil {
		s.start()
		return
	}
	if !s.started {
		WriteError(s.w, s.cfg, err)
		return
	}
	st := ResolveError(err)
	if _, ok := err.(*Status); !ok {
		s.cfg.Logger.Printf("internal error: %v", err)
	}
	_ = s.writeEvent("error", func(b *bytes.Buffer) error { return s.cfg.Encoder.Error(b, st) })
}
