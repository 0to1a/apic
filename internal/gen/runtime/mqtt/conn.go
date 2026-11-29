package mqtt

import "context"

type Logger interface {
	Printf(format string, args ...any)
}

type Message struct {
	Topic   string
	Payload []byte
	QoS     byte
	Retain  bool

	unacked bool // client: not handled before Close, so not acked
}

// Handler returns when the message is processed; QoS ≥1 acks are sent only after it returns.
// A non-nil error is logged and the message is still acked.
type Handler func(ctx context.Context, m *Message) error

type Conn interface {
	Publish(ctx context.Context, topic string, payload []byte, qos byte, retain bool) error
	Subscribe(ctx context.Context, filter string, qos byte, h Handler) error
	Close() error
}
