package mqtt

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
)

// PacketType is the MQTT Control Packet type from the fixed header (§2.1.2).
type PacketType byte

const (
	TypeConnect PacketType = iota + 1
	TypeConnack
	TypePublish
	TypePuback
	TypePubrec
	TypePubrel
	TypePubcomp
	TypeSubscribe
	TypeSuback
	TypeUnsubscribe
	TypeUnsuback
	TypePingreq
	TypePingresp
	TypeDisconnect
	TypeAuth
)

// Packet is one decoded MQTT 5 control packet. Every implementation is a
// pointer to one of the packet structs below.
type Packet interface{ Type() PacketType }

// ErrUnsupportedVersion is returned by ReadPacket for a CONNECT whose protocol
// level is not 5 (MQTT 3.1 or 3.1.1). The broker answers with
// WriteConnackUnsupportedV311 and closes.
var ErrUnsupportedVersion = errors.New("mqtt: unsupported protocol version")

// Connect is the CONNECT packet (§3.1). The Will fields are used only when
// WillFlag is set; Username and Password only when their flags are set, and a
// zero-length value with its flag set is legal.
type Connect struct {
	CleanStart     bool
	KeepAlive      uint16 // seconds
	Properties     Properties
	ClientID       string
	WillFlag       bool
	WillQoS        byte
	WillRetain     bool
	WillProperties Properties
	WillTopic      string
	WillPayload    []byte
	UsernameFlag   bool
	Username       string
	PasswordFlag   bool
	Password       []byte
}

// Connack is the CONNACK packet (§3.2).
type Connack struct {
	SessionPresent bool
	ReasonCode     ReasonCode
	Properties     Properties
}

// Publish is the PUBLISH packet (§3.3). PacketID is present only when QoS > 0.
// Topic may be empty when Properties.TopicAlias is set.
type Publish struct {
	Dup        bool
	QoS        byte
	Retain     bool
	Topic      string
	PacketID   uint16
	Properties Properties
	Payload    []byte
}

// Puback is the PUBACK packet (§3.4); Pubrec, Pubrel and Pubcomp share its shape.
type Puback struct {
	PacketID   uint16
	ReasonCode ReasonCode
	Properties Properties
}

// Pubrec is the PUBREC packet (§3.5).
type Pubrec Puback

// Pubrel is the PUBREL packet (§3.6).
type Pubrel Puback

// Pubcomp is the PUBCOMP packet (§3.7).
type Pubcomp Puback

// SubscribeFilter is one Topic Filter with its Subscription Options (§3.8.3.1).
type SubscribeFilter struct {
	Filter            string
	MaximumQoS        byte
	NoLocal           bool
	RetainAsPublished bool
	RetainHandling    byte // 0 send at subscribe, 1 only if new, 2 never
}

// Subscribe is the SUBSCRIBE packet (§3.8).
type Subscribe struct {
	PacketID   uint16
	Properties Properties
	Filters    []SubscribeFilter
}

// Suback is the SUBACK packet (§3.9), one reason code per requested filter.
type Suback struct {
	PacketID    uint16
	Properties  Properties
	ReasonCodes []ReasonCode
}

// Unsubscribe is the UNSUBSCRIBE packet (§3.10).
type Unsubscribe struct {
	PacketID   uint16
	Properties Properties
	Filters    []string
}

// Unsuback is the UNSUBACK packet (§3.11), one reason code per requested filter.
type Unsuback struct {
	PacketID    uint16
	Properties  Properties
	ReasonCodes []ReasonCode
}

// Pingreq is the PINGREQ packet (§3.12).
type Pingreq struct{}

// Pingresp is the PINGRESP packet (§3.13).
type Pingresp struct{}

// Disconnect is the DISCONNECT packet (§3.14).
type Disconnect struct {
	ReasonCode ReasonCode
	Properties Properties
}

// Auth is the AUTH packet (§3.15).
type Auth struct {
	ReasonCode ReasonCode
	Properties Properties
}

func (*Connect) Type() PacketType     { return TypeConnect }
func (*Connack) Type() PacketType     { return TypeConnack }
func (*Publish) Type() PacketType     { return TypePublish }
func (*Puback) Type() PacketType      { return TypePuback }
func (*Pubrec) Type() PacketType      { return TypePubrec }
func (*Pubrel) Type() PacketType      { return TypePubrel }
func (*Pubcomp) Type() PacketType     { return TypePubcomp }
func (*Subscribe) Type() PacketType   { return TypeSubscribe }
func (*Suback) Type() PacketType      { return TypeSuback }
func (*Unsubscribe) Type() PacketType { return TypeUnsubscribe }
func (*Unsuback) Type() PacketType    { return TypeUnsuback }
func (*Pingreq) Type() PacketType     { return TypePingreq }
func (*Pingresp) Type() PacketType    { return TypePingresp }
func (*Disconnect) Type() PacketType  { return TypeDisconnect }
func (*Auth) Type() PacketType        { return TypeAuth }

// fixedFlags is the required low nibble of the first byte for every type except PUBLISH (§2.1.3).
func fixedFlags(t PacketType) byte {
	if t == TypePubrel || t == TypeSubscribe || t == TypeUnsubscribe {
		return 0x02
	}
	return 0
}

// ReadPacket reads one packet from r. It reads the fixed header a byte at a
// time and never reads past the end of the packet. maxSize limits the whole
// packet (fixed header included, §2.1.4) and is checked before the body is
// read; 0 means only the protocol limit of a 268,435,455-byte Remaining Length.
//
// Errors: io.EOF if r ends before the first byte; io.ErrUnexpectedEOF (or the
// reader's error) if it ends mid-packet; *ProtocolError for malformed or
// invalid content; ErrUnsupportedVersion for a pre-v5 CONNECT.
func ReadPacket(r io.Reader, maxSize uint32) (Packet, error) {
	var one [1]byte
	if _, err := io.ReadFull(r, one[:]); err != nil {
		return nil, err
	}
	first := one[0]
	length, n, err := decodeVBI(func() (byte, error) {
		_, err := io.ReadFull(r, one[:])
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return one[0], err
	})
	if err != nil {
		return nil, err
	}
	if size := uint64(1+n) + uint64(length); maxSize != 0 && size > uint64(maxSize) {
		return nil, &ProtocolError{PacketTooLarge, fmt.Sprintf("packet of %d bytes exceeds maximum %d", size, maxSize)}
	}
	body, err := readBody(r, length)
	if err != nil {
		return nil, err
	}
	return decode(PacketType(first>>4), first&0x0F, body)
}

// readBody reads exactly n bytes. Bodies over 64 KiB grow as data arrives, so a
// large declared length costs memory only once the peer actually sends it.
func readBody(r io.Reader, n uint32) ([]byte, error) {
	if n <= 64<<10 {
		b := make([]byte, n)
		_, err := io.ReadFull(r, b)
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return b, err
	}
	var buf bytes.Buffer
	_, err := io.CopyN(&buf, r, int64(n))
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return buf.Bytes(), err
}

// decode parses one packet body. The decoded packet owns body.
func decode(t PacketType, flags byte, body []byte) (Packet, error) {
	r := &reader{b: body}
	if t != TypePublish && flags != fixedFlags(t) {
		r.fail(MalformedPacket, fmt.Sprintf("reserved fixed header flags 0x%X for packet type %d", flags, t))
	}
	var p Packet
	switch t {
	case TypeConnect:
		p = decodeConnect(r)
	case TypeConnack:
		p = decodeConnack(r)
	case TypePublish:
		p = decodePublish(r, flags)
	case TypePuback:
		p = decodeAck(r, t)
	case TypePubrec:
		p = (*Pubrec)(decodeAck(r, t))
	case TypePubrel:
		p = (*Pubrel)(decodeAck(r, t))
	case TypePubcomp:
		p = (*Pubcomp)(decodeAck(r, t))
	case TypeSubscribe:
		p = decodeSubscribe(r)
	case TypeSuback:
		s := &Suback{PacketID: r.packetID(), Properties: r.properties(t)}
		s.ReasonCodes = r.reasons(t)
		p = s
	case TypeUnsubscribe:
		p = decodeUnsubscribe(r)
	case TypeUnsuback:
		u := &Unsuback{PacketID: r.packetID(), Properties: r.properties(t)}
		u.ReasonCodes = r.reasons(t)
		p = u
	case TypePingreq:
		p = &Pingreq{}
	case TypePingresp:
		p = &Pingresp{}
	case TypeDisconnect:
		d := &Disconnect{}
		if len(r.b) > 0 { // Remaining Length 0: Normal disconnection; 1: reason only (§3.14.2.2.1)
			d.ReasonCode = r.reason(t)
			if len(r.b) > 0 {
				d.Properties = r.properties(t)
			}
		}
		p = d
	case TypeAuth:
		a := &Auth{}
		if len(r.b) > 0 { // Remaining Length 0: Success, no properties (§3.15.2.1)
			a.ReasonCode = r.reason(t)
			a.Properties = r.properties(t)
			if r.err == nil && a.Properties.AuthenticationMethod == "" {
				r.fail(ProtocolErrorCode, "AUTH without Authentication Method") // §3.15.2.2.2
			}
		}
		p = a
	default:
		r.fail(MalformedPacket, "reserved packet type 0")
	}
	if r.err == nil && len(r.b) > 0 {
		r.fail(MalformedPacket, fmt.Sprintf("%d unexpected bytes after packet type %d", len(r.b), t))
	}
	if r.err != nil {
		return nil, r.err
	}
	return p, nil
}

// packetID reads a Packet Identifier, which must be non-zero [MQTT-2.2.1-3], [MQTT-2.2.1-4].
func (r *reader) packetID() uint16 {
	v := r.u16()
	if v == 0 {
		r.fail(ProtocolErrorCode, "Packet Identifier is 0")
	}
	return v
}

// reason reads one reason code and checks it is defined for packet type t.
func (r *reader) reason(t PacketType) ReasonCode {
	c := ReasonCode(r.u8())
	if r.err == nil && !validReason(t, c) {
		r.fail(ProtocolErrorCode, fmt.Sprintf("reason code 0x%02X not valid in packet type %d", byte(c), t))
	}
	return c
}

// reasons reads the rest of a SUBACK or UNSUBACK payload as reason codes.
func (r *reader) reasons(t PacketType) (cs []ReasonCode) {
	for r.err == nil && len(r.b) > 0 {
		cs = append(cs, r.reason(t))
	}
	return cs
}

func decodeConnect(r *reader) *Connect {
	name, level := r.str(), r.u8()
	switch {
	case r.err != nil:
	case name == "MQTT" && level == 5:
	case name == "MQTT" || name == "MQIsdp":
		r.err = ErrUnsupportedVersion
	default:
		r.fail(UnsupportedProtocolVersion, fmt.Sprintf("unknown protocol name %q", name)) // [MQTT-3.1.2-1]
	}
	flags := r.u8()
	c := &Connect{
		CleanStart:   flags&0x02 != 0,
		WillFlag:     flags&0x04 != 0,
		WillQoS:      flags >> 3 & 0x03,
		WillRetain:   flags&0x20 != 0,
		PasswordFlag: flags&0x40 != 0,
		UsernameFlag: flags&0x80 != 0,
	}
	switch {
	case flags&0x01 != 0:
		r.fail(MalformedPacket, "reserved Connect Flags bit set") // [MQTT-3.1.2-3]
	case c.WillQoS == 3:
		r.fail(MalformedPacket, "Will QoS 3") // [MQTT-3.1.2-12]
	case !c.WillFlag && (c.WillQoS != 0 || c.WillRetain):
		r.fail(MalformedPacket, "Will QoS or Will Retain set without Will Flag") // [MQTT-3.1.2-11], [MQTT-3.1.2-13]
	}
	c.KeepAlive = r.u16()
	c.Properties = r.properties(TypeConnect)
	c.ClientID = r.str()
	if c.WillFlag {
		c.WillProperties = r.properties(willProperties)
		c.WillTopic = r.str()
		c.WillPayload = r.binary()
	}
	if c.UsernameFlag {
		c.Username = r.str()
	}
	if c.PasswordFlag {
		c.Password = r.binary()
	}
	return c
}

func decodeConnack(r *reader) *Connack {
	flags := r.u8()
	if flags&0xFE != 0 {
		r.fail(MalformedPacket, "reserved Connect Acknowledge Flags set") // [MQTT-3.2.2-1]
	}
	c := &Connack{SessionPresent: flags&0x01 != 0, ReasonCode: r.reason(TypeConnack)}
	if c.SessionPresent && c.ReasonCode >= 0x80 {
		r.fail(ProtocolErrorCode, "Session Present with an error reason code") // [MQTT-3.2.2-6]
	}
	c.Properties = r.properties(TypeConnack)
	return c
}

func decodePublish(r *reader, flags byte) *Publish {
	p := &Publish{Dup: flags&0x08 != 0, QoS: flags >> 1 & 0x03, Retain: flags&0x01 != 0}
	switch {
	case p.QoS == 3:
		r.fail(MalformedPacket, "PUBLISH QoS 3") // [MQTT-3.3.1-4]
	case p.Dup && p.QoS == 0:
		r.fail(MalformedPacket, "DUP set on a QoS 0 PUBLISH") // [MQTT-3.3.1-2]
	}
	p.Topic = r.str()
	if p.QoS > 0 {
		p.PacketID = r.packetID()
	}
	p.Properties = r.properties(TypePublish)
	switch {
	case r.err != nil:
	case strings.ContainsAny(p.Topic, "+#"):
		r.fail(TopicNameInvalid, "wildcard in Topic Name") // [MQTT-3.3.2-2]
	case p.Topic == "" && p.Properties.TopicAlias == nil:
		r.fail(ProtocolErrorCode, "empty Topic Name without Topic Alias") // §3.3.2.1
	}
	p.Payload = r.rest()
	return p
}

func decodeAck(r *reader, t PacketType) *Puback {
	a := &Puback{PacketID: r.packetID()}
	// Remaining Length 2: Success; 3: reason only, no Property Length (§3.4.2.2.1).
	if len(r.b) > 0 {
		a.ReasonCode = r.reason(t)
		if len(r.b) > 0 {
			a.Properties = r.properties(t)
		}
	}
	return a
}

func decodeSubscribe(r *reader) *Subscribe {
	s := &Subscribe{PacketID: r.packetID(), Properties: r.properties(TypeSubscribe)}
	for r.err == nil && len(r.b) > 0 {
		if len(s.Filters) == maxEntries {
			r.fail(QuotaExceeded, fmt.Sprintf("more than %d Topic Filters", maxEntries))
		}
		f := SubscribeFilter{Filter: r.str()}
		o := r.u8()
		f.MaximumQoS, f.NoLocal, f.RetainAsPublished, f.RetainHandling = o&0x03, o&0x04 != 0, o&0x08 != 0, o>>4&0x03
		switch {
		case o&0xC0 != 0:
			r.fail(MalformedPacket, "reserved Subscription Options bits set") // [MQTT-3.8.3-5]
		case f.MaximumQoS == 3:
			r.fail(ProtocolErrorCode, "Subscription Options Maximum QoS 3")
		case f.RetainHandling == 3:
			r.fail(ProtocolErrorCode, "Subscription Options Retain Handling 3")
		case f.NoLocal && strings.HasPrefix(f.Filter, "$share/"):
			r.fail(ProtocolErrorCode, "No Local on a Shared Subscription") // [MQTT-3.8.3-4]
		}
		s.Filters = append(s.Filters, f)
	}
	if r.err == nil && len(s.Filters) == 0 {
		r.fail(ProtocolErrorCode, "SUBSCRIBE without Topic Filters") // [MQTT-3.8.3-2]
	}
	return s
}

func decodeUnsubscribe(r *reader) *Unsubscribe {
	u := &Unsubscribe{PacketID: r.packetID(), Properties: r.properties(TypeUnsubscribe)}
	for r.err == nil && len(r.b) > 0 {
		if len(u.Filters) == maxEntries {
			r.fail(QuotaExceeded, fmt.Sprintf("more than %d Topic Filters", maxEntries))
		}
		u.Filters = append(u.Filters, r.str())
	}
	if r.err == nil && len(u.Filters) == 0 {
		r.fail(ProtocolErrorCode, "UNSUBSCRIBE without Topic Filters") // [MQTT-3.10.3-2]
	}
	return u
}

// WritePacket encodes p and writes it with a single Write call. Callers sharing
// one connection must still serialize their calls. It returns an error, and
// writes nothing, if p cannot be encoded (a string over 65,535 bytes, a property
// p's type cannot carry, an out-of-range QoS, ...).
func WritePacket(w io.Writer, p Packet) error {
	b, err := encode(p)
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}

// WriteConnackUnsupportedV311 writes the MQTT 3.1.1 CONNACK refusing the
// protocol version (3.1.1 §3.2.2.3 return code 0x01).
func WriteConnackUnsupportedV311(w io.Writer) error {
	_, err := w.Write([]byte{0x20, 0x02, 0x00, 0x01})
	return err
}

// headroom is reserved at the front of the buffer for the fixed header (1 type
// byte + up to 4 length bytes) so the body is not copied a second time.
const headroom = 5

func encode(p Packet) ([]byte, error) {
	e := &writer{b: make([]byte, headroom, 64)}
	t := p.Type()
	flags := fixedFlags(t)
	switch p := p.(type) {
	case *Connect:
		e.connect(p)
	case *Connack:
		var f byte
		if p.SessionPresent {
			f = 0x01
		}
		e.u8(f)
		e.u8(byte(p.ReasonCode))
		e.properties(&p.Properties, t)
	case *Publish:
		if p.QoS > 2 || p.Dup && p.QoS == 0 {
			e.failf("PUBLISH QoS %d with DUP %t", p.QoS, p.Dup)
		}
		flags = p.QoS << 1 & 0x06
		if p.Dup {
			flags |= 0x08
		}
		if p.Retain {
			flags |= 0x01
		}
		e.str(p.Topic)
		if p.QoS > 0 {
			e.u16(p.PacketID)
		}
		e.properties(&p.Properties, t)
		e.b = append(e.b, p.Payload...)
	case *Puback:
		e.ack(t, p)
	case *Pubrec:
		e.ack(t, (*Puback)(p))
	case *Pubrel:
		e.ack(t, (*Puback)(p))
	case *Pubcomp:
		e.ack(t, (*Puback)(p))
	case *Subscribe:
		e.u16(p.PacketID)
		e.properties(&p.Properties, t)
		for _, f := range p.Filters {
			if f.MaximumQoS > 2 || f.RetainHandling > 2 {
				e.failf("subscription options for %q out of range", f.Filter)
			}
			o := f.MaximumQoS&0x03 | f.RetainHandling&0x03<<4
			if f.NoLocal {
				o |= 0x04
			}
			if f.RetainAsPublished {
				o |= 0x08
			}
			e.str(f.Filter)
			e.u8(o)
		}
	case *Suback:
		e.u16(p.PacketID)
		e.properties(&p.Properties, t)
		for _, c := range p.ReasonCodes {
			e.u8(byte(c))
		}
	case *Unsubscribe:
		e.u16(p.PacketID)
		e.properties(&p.Properties, t)
		for _, f := range p.Filters {
			e.str(f)
		}
	case *Unsuback:
		e.u16(p.PacketID)
		e.properties(&p.Properties, t)
		for _, c := range p.ReasonCodes {
			e.u8(byte(c))
		}
	case *Pingreq, *Pingresp:
	case *Disconnect:
		e.reasonAndProperties(p.ReasonCode, &p.Properties, t, true)
	case *Auth:
		e.reasonAndProperties(p.ReasonCode, &p.Properties, t, false)
	default:
		return nil, fmt.Errorf("mqtt: cannot encode packet %T", p)
	}
	if e.err != nil {
		return nil, e.err
	}
	length := len(e.b) - headroom
	if length > maxVBI {
		return nil, fmt.Errorf("mqtt: packet body of %d bytes exceeds %d", length, maxVBI)
	}
	hdr := appendVBI([]byte{byte(t)<<4 | flags}, uint32(length))
	start := headroom - len(hdr)
	copy(e.b[start:], hdr)
	return e.b[start:], nil
}

func (e *writer) connect(p *Connect) {
	e.str("MQTT")
	e.u8(5)
	var f byte
	if p.CleanStart {
		f |= 0x02
	}
	if p.WillFlag {
		if p.WillQoS > 2 {
			e.failf("Will QoS %d", p.WillQoS)
		}
		f |= 0x04 | p.WillQoS&0x03<<3
		if p.WillRetain {
			f |= 0x20
		}
	}
	if p.PasswordFlag {
		f |= 0x40
	}
	if p.UsernameFlag {
		f |= 0x80
	}
	e.u8(f)
	e.u16(p.KeepAlive)
	e.properties(&p.Properties, TypeConnect)
	e.str(p.ClientID)
	if p.WillFlag {
		e.properties(&p.WillProperties, willProperties)
		e.str(p.WillTopic)
		e.binary(p.WillPayload)
	}
	if p.UsernameFlag {
		e.str(p.Username)
	}
	if p.PasswordFlag {
		e.binary(p.Password)
	}
}

func (e *writer) ack(t PacketType, a *Puback) {
	e.u16(a.PacketID)
	e.reasonAndProperties(a.ReasonCode, &a.Properties, t, true)
}

// reasonAndProperties writes a reason code and property block using the
// shortest form the packet allows: both omitted for Success with no
// properties, and (if reasonOnly) the empty Property Length omitted otherwise
// (§3.4.2.2.1, §3.14.2.2.1, §3.15.2.1).
func (e *writer) reasonAndProperties(c ReasonCode, p *Properties, t PacketType, reasonOnly bool) {
	mark := len(e.b)
	e.u8(byte(c))
	e.properties(p, t)
	if len(e.b) == mark+2 { // reason + zero Property Length
		switch {
		case c == Success:
			e.b = e.b[:mark]
		case reasonOnly:
			e.b = e.b[:mark+1]
		}
	}
}
