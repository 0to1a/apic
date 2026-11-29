package mqtt

import (
	"encoding/binary"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

// maxVBI is the largest Variable Byte Integer, and so the largest Remaining Length (§1.5.5).
const maxVBI = 268435455

// decodeVBI reads a Variable Byte Integer (§1.5.5) one byte at a time from next.
// It rejects a fifth byte and non-minimal encodings as Malformed; errors from next
// are returned unchanged. n is the number of bytes consumed.
func decodeVBI(next func() (byte, error)) (v uint32, n int, err error) {
	for shift := 0; ; shift += 7 {
		c, err := next()
		if err != nil {
			return 0, n, err
		}
		n++
		v |= uint32(c&0x7F) << shift
		if c&0x80 == 0 {
			if c == 0 && n > 1 {
				return 0, n, &ProtocolError{MalformedPacket, "non-minimal variable byte integer"}
			}
			return v, n, nil
		}
		if n == 4 {
			return 0, n, &ProtocolError{MalformedPacket, "variable byte integer longer than 4 bytes"}
		}
	}
}

func appendVBI(b []byte, v uint32) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

// reader decodes the data types of §1.5 from one packet body. The first failure
// sticks in err and every later read returns a zero value, so decoders can read
// a whole packet and check err once.
type reader struct {
	b   []byte
	err error
}

func (r *reader) fail(code ReasonCode, msg string) {
	if r.err == nil {
		r.err = &ProtocolError{code, msg}
	}
}

// take returns the next n bytes; the full slice expression stops appends from
// overwriting the bytes that follow in the packet buffer.
func (r *reader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n > len(r.b) {
		r.fail(MalformedPacket, "packet shorter than its fields")
		return nil
	}
	v := r.b[:n:n]
	r.b = r.b[n:]
	return v
}

// rest returns the remaining bytes, or nil when there are none.
func (r *reader) rest() []byte {
	if len(r.b) == 0 {
		return nil
	}
	return r.take(len(r.b))
}

func (r *reader) u8() byte {
	if v := r.take(1); v != nil {
		return v[0]
	}
	return 0
}

func (r *reader) u16() uint16 {
	if v := r.take(2); v != nil {
		return binary.BigEndian.Uint16(v)
	}
	return 0
}

func (r *reader) u32() uint32 {
	if v := r.take(4); v != nil {
		return binary.BigEndian.Uint32(v)
	}
	return 0
}

func (r *reader) vbi() uint32 {
	if r.err != nil {
		return 0
	}
	v, _, err := decodeVBI(func() (byte, error) {
		if len(r.b) == 0 {
			return 0, io.ErrUnexpectedEOF
		}
		c := r.b[0]
		r.b = r.b[1:]
		return c, nil
	})
	if err == io.ErrUnexpectedEOF {
		r.fail(MalformedPacket, "packet shorter than its fields")
	} else if err != nil {
		r.err = err
	}
	return v
}

// binary reads Binary Data (§1.5.6). A present zero-length value is non-nil.
func (r *reader) binary() []byte {
	return r.take(int(r.u16()))
}

// str reads a UTF-8 Encoded String (§1.5.4): ill-formed UTF-8 (including
// surrogates) and U+0000 are Malformed [MQTT-1.5.4-1], [MQTT-1.5.4-2].
func (r *reader) str() string {
	s := string(r.binary())
	if r.err == nil && !validString(s) {
		r.fail(MalformedPacket, "invalid UTF-8 string")
	}
	return s
}

func validString(s string) bool {
	return utf8.ValidString(s) && strings.IndexByte(s, 0) < 0
}

// writer appends the data types of §1.5; the first error sticks in err.
type writer struct {
	b   []byte
	err error
}

func (w *writer) failf(format string, args ...any) {
	if w.err == nil {
		w.err = fmt.Errorf("mqtt: "+format, args...)
	}
}

func (w *writer) u8(v byte)    { w.b = append(w.b, v) }
func (w *writer) u16(v uint16) { w.b = binary.BigEndian.AppendUint16(w.b, v) }
func (w *writer) u32(v uint32) { w.b = binary.BigEndian.AppendUint32(w.b, v) }

func (w *writer) vbi(v uint32) {
	if v > maxVBI {
		w.failf("variable byte integer %d exceeds %d", v, maxVBI)
	}
	w.b = appendVBI(w.b, v)
}

func (w *writer) binary(v []byte) {
	if len(v) > 0xFFFF {
		w.failf("binary data of %d bytes exceeds 65535", len(v))
	}
	w.u16(uint16(len(v)))
	w.b = append(w.b, v...)
}

func (w *writer) str(v string) {
	if len(v) > 0xFFFF {
		w.failf("string of %d bytes exceeds 65535", len(v))
	}
	if !validString(v) {
		w.failf("string %q is not valid MQTT UTF-8", v)
	}
	w.u16(uint16(len(v)))
	w.b = append(w.b, v...)
}
