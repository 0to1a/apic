package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type captureLogger struct{ lines []string }

func (l *captureLogger) Printf(format string, args ...any) {
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func newTestSSE(t *testing.T, opts ...Option) (*httptest.ResponseRecorder, *sseWriter, *captureLogger) {
	t.Helper()
	logger := &captureLogger{}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/events", nil)
	return rec, newSSEWriter(rec, req, NewConfig(append([]Option{WithLogger(logger)}, opts...)...)), logger
}

func TestSSE_SendWritesEnvelopeFramesAndFlushes(t *testing.T) {
	rec, s, _ := newTestSSE(t)
	if err := s.send(map[string]string{"id": "1"}); err != nil {
		t.Fatal(err)
	}
	if err := s.send(map[string]string{"id": "2"}); err != nil {
		t.Fatal(err)
	}
	s.finish(nil)

	if got := rec.Header().Get("Content-Type"); got != "text/event-stream" {
		t.Errorf("Content-Type = %q, want text/event-stream", got)
	}
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
	if !rec.Flushed {
		t.Error("expected the response to be flushed after send")
	}
	want := `data: {"code":0,"status":"OK","data":{"id":"1"}}` + "\n\n" +
		`data: {"code":0,"status":"OK","data":{"id":"2"}}` + "\n\n"
	if rec.Body.String() != want {
		t.Errorf("body =\n%q\nwant\n%q", rec.Body.String(), want)
	}
}

func TestSSE_NoEventsStillOpensStream(t *testing.T) {
	rec, s, _ := newTestSSE(t)
	s.finish(nil)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "text/event-stream" {
		t.Fatalf("got %d %q, want 200 text/event-stream", rec.Code, rec.Header().Get("Content-Type"))
	}
}

func TestSSE_ErrorBeforeFirstEventIsPlainErrorResponse(t *testing.T) {
	rec, s, _ := newTestSSE(t)
	s.finish(Error(NotFound, "post not found"))

	if rec.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if !strings.Contains(rec.Body.String(), `"status":"NOT_FOUND"`) {
		t.Errorf("body = %s, want a NOT_FOUND envelope", rec.Body.String())
	}
}

func TestSSE_ErrorAfterFirstEventIsErrorEvent(t *testing.T) {
	rec, s, _ := newTestSSE(t)
	if err := s.send("x"); err != nil {
		t.Fatal(err)
	}
	s.finish(Error(NotFound, "gone"))

	want := "event: error\n" + `data: {"code":5,"status":"NOT_FOUND","message":"gone"}` + "\n\n"
	if !strings.HasSuffix(rec.Body.String(), want) {
		t.Errorf("body =\n%q\nwant suffix\n%q", rec.Body.String(), want)
	}
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200 (headers were already sent)", rec.Code)
	}
}

func TestSSE_UnexpectedErrorIsLogged(t *testing.T) {
	_, s, logger := newTestSSE(t)
	_ = s.send("x")
	s.finish(errors.New("db down"))
	if len(logger.lines) != 1 || !strings.Contains(logger.lines[0], "db down") {
		t.Fatalf("logger lines = %v, want one mentioning the original error", logger.lines)
	}
}

func TestSSE_MultiLineEncoderOutputIsPrefixedPerLine(t *testing.T) {
	enc := Encoder{
		Success: func(w io.Writer, data any) error { _, err := fmt.Fprintf(w, "{\n  %q\n}\n", data); return err },
		Error:   EncodeStatus,
	}
	rec, s, _ := newTestSSE(t, WithEncoder(enc))
	if err := s.send("x"); err != nil {
		t.Fatal(err)
	}
	want := "data: {\ndata:   \"x\"\ndata: }\n\n"
	if rec.Body.String() != want {
		t.Errorf("body = %q, want %q", rec.Body.String(), want)
	}
}

func TestSSE_ClientGoneIsNotAnError(t *testing.T) {
	logger := &captureLogger{}
	rec := httptest.NewRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest("GET", "/events", nil).WithContext(ctx)
	s := newSSEWriter(rec, req, NewConfig(WithLogger(logger)))

	s.finish(ctx.Err())

	if rec.Body.Len() != 0 || len(logger.lines) != 0 {
		t.Fatalf("expected nothing written or logged after the client left, got body %q, logs %v", rec.Body.String(), logger.lines)
	}
}

// noFlushWriter hides httptest.ResponseRecorder's Flush method.
type noFlushWriter struct{ http.ResponseWriter }

func TestSSE_SendFailsWithoutFlushSupport(t *testing.T) {
	rec := httptest.NewRecorder()
	s := newSSEWriter(noFlushWriter{rec}, httptest.NewRequest("GET", "/events", nil), NewConfig(WithLogger(&captureLogger{})))
	if err := s.send("x"); err == nil {
		t.Fatal("expected send to fail when the ResponseWriter cannot flush")
	}
}

func TestSSE_DeadlineIsAnErrorNotADisconnect(t *testing.T) {
	rec := httptest.NewRecorder()
	ctx, cancel := context.WithTimeout(context.Background(), 0)
	defer cancel()
	<-ctx.Done()
	req := httptest.NewRequest("GET", "/events", nil).WithContext(ctx)
	s := newSSEWriter(rec, req, NewConfig(WithLogger(&captureLogger{})))

	s.finish(ctx.Err())

	if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "INTERNAL") {
		t.Fatalf("got %d %q, want a 500 error envelope for a timed-out stream", rec.Code, rec.Body.String())
	}
}
