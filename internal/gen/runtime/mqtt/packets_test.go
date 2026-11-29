package mqtt

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"testing"
)

func ptr[T any](v T) *T { return &v }

// samplePackets covers every packet type, the short ack/disconnect forms and
// every property in at least one packet where it is allowed.
func samplePackets() []Packet {
	users := []UserProperty{{"a", "b"}, {"a", "c"}, {"", ""}}
	return []Packet{
		&Connect{
			CleanStart: true,
			KeepAlive:  30,
			Properties: Properties{
				SessionExpiryInterval:      ptr(uint32(3600)),
				ReceiveMaximum:             ptr(uint16(10)),
				MaximumPacketSize:          ptr(uint32(1 << 20)),
				TopicAliasMaximum:          ptr(uint16(5)),
				RequestProblemInformation:  ptr(byte(0)),
				RequestResponseInformation: ptr(byte(1)),
				AuthenticationMethod:       "SCRAM-SHA-1",
				AuthenticationData:         []byte{1, 2},
				UserProperty:               users,
			},
			ClientID:   "client-1",
			WillFlag:   true,
			WillQoS:    1,
			WillRetain: true,
			WillProperties: Properties{
				WillDelayInterval:      ptr(uint32(5)),
				PayloadFormatIndicator: ptr(byte(1)),
				MessageExpiryInterval:  ptr(uint32(60)),
				ContentType:            "text/plain",
				ResponseTopic:          "reply/to",
				CorrelationData:        []byte{9},
				UserProperty:           users,
			},
			WillTopic:    "will/topic",
			WillPayload:  []byte("bye"),
			UsernameFlag: true,
			Username:     "user",
			PasswordFlag: true,
			Password:     []byte{}, // present but empty is legal (§3.1.3.6)
		},
		&Connect{ClientID: "", PasswordFlag: true, Password: []byte("pw")},
		&Connack{
			SessionPresent: true,
			ReasonCode:     Success,
			Properties: Properties{
				SessionExpiryInterval:           ptr(uint32(0)),
				ReceiveMaximum:                  ptr(uint16(100)),
				MaximumQoS:                      ptr(byte(1)),
				RetainAvailable:                 ptr(byte(0)),
				MaximumPacketSize:               ptr(uint32(1 << 20)),
				AssignedClientIdentifier:        "auto-1",
				TopicAliasMaximum:               ptr(uint16(0)),
				ReasonString:                    "ok",
				UserProperty:                    users,
				WildcardSubscriptionAvailable:   ptr(byte(1)),
				SubscriptionIdentifierAvailable: ptr(byte(1)),
				SharedSubscriptionAvailable:     ptr(byte(0)),
				ServerKeepAlive:                 ptr(uint16(20)),
				ResponseInformation:             "resp/",
				ServerReference:                 "other:1883",
				AuthenticationMethod:            "SCRAM-SHA-1",
				AuthenticationData:              []byte{3},
			},
		},
		&Connack{ReasonCode: NotAuthorized},
		&Publish{Topic: "a/b"},
		&Publish{
			Dup:      true,
			QoS:      1,
			Topic:    "sensors/temp",
			PacketID: 1,
			Properties: Properties{
				PayloadFormatIndicator: ptr(byte(1)),
				MessageExpiryInterval:  ptr(uint32(30)),
				TopicAlias:             ptr(uint16(3)),
				ResponseTopic:          "reply",
				CorrelationData:        []byte{},
				SubscriptionIdentifier: []uint32{1, 268435455},
				ContentType:            "application/json",
				UserProperty:           users,
			},
			Payload: []byte(`{"c":21.5}`),
		},
		&Publish{QoS: 2, Retain: true, PacketID: 65535, Properties: Properties{TopicAlias: ptr(uint16(1))}, Payload: []byte{0}},
		&Puback{PacketID: 1},
		&Puback{PacketID: 2, ReasonCode: NoMatchingSubscribers},
		&Pubrec{PacketID: 3, ReasonCode: QuotaExceeded, Properties: Properties{ReasonString: "full", UserProperty: users}},
		&Pubrel{PacketID: 4, ReasonCode: PacketIdentifierNotFound},
		&Pubcomp{PacketID: 5},
		&Subscribe{
			PacketID:   6,
			Properties: Properties{SubscriptionIdentifier: []uint32{7}, UserProperty: users},
			Filters: []SubscribeFilter{
				{Filter: "a/+", MaximumQoS: 1, NoLocal: true, RetainAsPublished: true, RetainHandling: 2},
				{Filter: "$share/g/b/#", MaximumQoS: 2, RetainHandling: 1},
				{Filter: "#"},
			},
		},
		&Suback{PacketID: 6, Properties: Properties{ReasonString: "partial"}, ReasonCodes: []ReasonCode{GrantedQoS1, TopicFilterInvalid, GrantedQoS0}},
		&Unsubscribe{PacketID: 8, Properties: Properties{UserProperty: users}, Filters: []string{"a/+", "b"}},
		&Unsuback{PacketID: 8, Properties: Properties{ReasonString: "x"}, ReasonCodes: []ReasonCode{Success, NoSubscriptionExisted}},
		&Pingreq{},
		&Pingresp{},
		&Disconnect{},
		&Disconnect{ReasonCode: DisconnectWithWillMessage},
		&Disconnect{ReasonCode: ServerShuttingDown, Properties: Properties{
			SessionExpiryInterval: ptr(uint32(10)), ReasonString: "bye", ServerReference: "b:1883", UserProperty: users,
		}},
		&Auth{},
		&Auth{ReasonCode: ContinueAuthentication, Properties: Properties{
			AuthenticationMethod: "SCRAM-SHA-1", AuthenticationData: []byte("abc"), ReasonString: "more", UserProperty: users,
		}},
	}
}

func mustEncode(t testing.TB, p Packet) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := WritePacket(&buf, p); err != nil {
		t.Fatalf("WritePacket(%T): %v", p, err)
	}
	return buf.Bytes()
}

func wantCode(t *testing.T, err error, code ReasonCode) {
	t.Helper()
	var pe *ProtocolError
	if !errors.As(err, &pe) {
		t.Fatalf("err = %v, want *ProtocolError with code 0x%02X", err, byte(code))
	}
	if pe.Code != code {
		t.Fatalf("code = 0x%02X (%s), want 0x%02X", byte(pe.Code), pe.Msg, byte(code))
	}
}

func TestRoundTrip_AllPacketTypes(t *testing.T) {
	seen := map[PacketType]bool{}
	for _, p := range samplePackets() {
		b := mustEncode(t, p)
		got, err := ReadPacket(bytes.NewReader(b), 1<<20)
		if err != nil {
			t.Fatalf("ReadPacket(%T % X): %v", p, b, err)
		}
		if !reflect.DeepEqual(got, p) {
			t.Errorf("round trip %T:\n got  %#v\n want %#v", p, got, p)
		}
		seen[p.Type()] = true
	}
	if len(seen) != 15 {
		t.Errorf("covered %d packet types, want 15", len(seen))
	}
}

func TestWritePacket_ShortForms(t *testing.T) {
	cases := []struct {
		p    Packet
		want []byte
	}{
		{&Puback{PacketID: 1}, []byte{0x40, 0x02, 0x00, 0x01}},
		{&Puback{PacketID: 1, ReasonCode: NoMatchingSubscribers}, []byte{0x40, 0x03, 0x00, 0x01, 0x10}},
		{&Pubrel{PacketID: 1}, []byte{0x62, 0x02, 0x00, 0x01}},
		{&Disconnect{}, []byte{0xE0, 0x00}},
		{&Disconnect{ReasonCode: SessionTakenOver}, []byte{0xE0, 0x01, 0x8E}},
		{&Auth{}, []byte{0xF0, 0x00}},
		{&Pingreq{}, []byte{0xC0, 0x00}},
		{&Publish{Topic: "a", QoS: 1, PacketID: 2, Retain: true, Dup: true}, []byte{0x3B, 0x06, 0x00, 0x01, 'a', 0x00, 0x02, 0x00}},
	}
	for _, c := range cases {
		if got := mustEncode(t, c.p); !bytes.Equal(got, c.want) {
			t.Errorf("%T: got % X, want % X", c.p, got, c.want)
		}
	}
}

func TestWritePacket_Rejects(t *testing.T) {
	long := string(bytes.Repeat([]byte("r"), 65536))
	cases := []Packet{
		&Publish{Topic: string(bytes.Repeat([]byte("a"), 65536))},
		&Publish{Topic: "a", QoS: 3},
		&Publish{Topic: "a", Dup: true},
		&Publish{Topic: "a\x00b"},
		&Publish{Topic: "\xC3\x28"},
		&Puback{PacketID: 1, Properties: Properties{TopicAlias: ptr(uint16(1))}}, // not valid in PUBACK
		&Connect{Properties: Properties{WillDelayInterval: ptr(uint32(1))}},      // Will-only property
		&Connect{WillFlag: true, WillQoS: 3},
		&Subscribe{PacketID: 1, Filters: []SubscribeFilter{{Filter: "a", RetainHandling: 3}}},
		&Disconnect{Properties: Properties{ReasonString: long}},
		&Connect{Properties: Properties{ReceiveMaximum: ptr(uint16(0))}},
		&Connack{Properties: Properties{MaximumPacketSize: ptr(uint32(0))}},
		&Publish{Topic: "a", Properties: Properties{TopicAlias: ptr(uint16(0))}},
		&Publish{Topic: "a", Properties: Properties{SubscriptionIdentifier: []uint32{0}}},
	}
	for _, p := range cases {
		if err := WritePacket(io.Discard, p); err == nil {
			t.Errorf("WritePacket(%#v) succeeded, want error", p)
		}
	}
}

func TestReadPacket_SpecExamples(t *testing.T) {
	// §1.5.5 Table 1-1 boundaries, encode and decode.
	vbis := []struct {
		v uint32
		b []byte
	}{
		{0, []byte{0x00}},
		{127, []byte{0x7F}},
		{128, []byte{0x80, 0x01}},
		{16383, []byte{0xFF, 0x7F}},
		{16384, []byte{0x80, 0x80, 0x01}},
		{2097151, []byte{0xFF, 0xFF, 0x7F}},
		{2097152, []byte{0x80, 0x80, 0x80, 0x01}},
		{268435455, []byte{0xFF, 0xFF, 0xFF, 0x7F}},
	}
	for _, c := range vbis {
		if got := appendVBI(nil, c.v); !bytes.Equal(got, c.b) {
			t.Errorf("appendVBI(%d) = % X, want % X", c.v, got, c.b)
		}
		r := &reader{b: c.b}
		if got := r.vbi(); r.err != nil || got != c.v || len(r.b) != 0 {
			t.Errorf("vbi(% X) = %d, %v", c.b, got, r.err)
		}
	}

	// Remaining length 127 and 128 through ReadPacket: QoS 0 PUBLISH, topic "a", no properties.
	for _, rl := range []int{127, 128} {
		payload := bytes.Repeat([]byte{'x'}, rl-4)
		raw := append([]byte{0x30}, appendVBI(nil, uint32(rl))...)
		raw = append(raw, 0x00, 0x01, 'a', 0x00)
		raw = append(raw, payload...)
		p, err := ReadPacket(bytes.NewReader(raw), 0)
		if err != nil {
			t.Fatalf("rl %d: %v", rl, err)
		}
		if got := p.(*Publish); !bytes.Equal(got.Payload, payload) || got.Topic != "a" {
			t.Errorf("rl %d: got %#v", rl, got)
		}
	}

	// 268435455 is a legal length; with maxSize 0 the reader then hits EOF
	// instead of failing the length or allocating 256 MiB up front.
	_, err := ReadPacket(bytes.NewReader([]byte{0x30, 0xFF, 0xFF, 0xFF, 0x7F, 0x00, 0x01, 'a'}), 0)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("max length: err = %v, want io.ErrUnexpectedEOF", err)
	}

	// A fifth length byte is Malformed.
	_, err = ReadPacket(bytes.NewReader([]byte{0x30, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F}), 0)
	wantCode(t, err, MalformedPacket)

	// Clean close before the first byte is io.EOF.
	if _, err := ReadPacket(bytes.NewReader(nil), 0); err != io.EOF {
		t.Errorf("empty stream: err = %v, want io.EOF", err)
	}
}

func TestRoundTrip_LargeBody(t *testing.T) {
	// 70 KiB body: 3-byte Remaining Length and the incremental read path.
	p := &Publish{QoS: 1, PacketID: 9, Topic: "big", Payload: bytes.Repeat([]byte{0xAB}, 70<<10)}
	b := mustEncode(t, p)
	if b[1]&0x80 == 0 || b[2]&0x80 == 0 || b[3]&0x80 != 0 {
		t.Fatalf("header % X, want a 3-byte Remaining Length", b[:4])
	}
	got, err := ReadPacket(bytes.NewReader(b), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, p) {
		t.Errorf("large publish did not round-trip")
	}
}

func TestReadPacket_EntryCaps(t *testing.T) {
	over := maxEntries + 1
	user := Properties{UserProperty: make([]UserProperty, over)}
	filters := make([]SubscribeFilter, over)
	names := make([]string, over)
	for i := range filters {
		filters[i].Filter = "a"
		names[i] = "a"
	}
	for _, p := range []Packet{
		&Disconnect{ReasonCode: UnspecifiedError, Properties: user},
		&Subscribe{PacketID: 1, Filters: filters},
		&Unsubscribe{PacketID: 1, Filters: names},
	} {
		_, err := ReadPacket(bytes.NewReader(mustEncode(t, p)), 1<<20)
		wantCode(t, err, QuotaExceeded)
	}
	// Exactly maxEntries is accepted.
	ok := &Subscribe{PacketID: 1, Filters: filters[:maxEntries]}
	if _, err := ReadPacket(bytes.NewReader(mustEncode(t, ok)), 1<<20); err != nil {
		t.Errorf("maxEntries filters: %v", err)
	}
}

func TestReadPacket_TooLarge(t *testing.T) {
	// PUBLISH with remaining length 2 MiB (0x80 0x80 0x80 0x01), followed by junk.
	raw := append([]byte{0x30, 0x80, 0x80, 0x80, 0x01}, bytes.Repeat([]byte{'x'}, 100)...)
	r := bytes.NewReader(raw)
	_, err := ReadPacket(r, 1<<20)
	wantCode(t, err, PacketTooLarge)
	if r.Len() != 100 {
		t.Errorf("reader consumed %d bytes, want only the 5-byte fixed header", len(raw)-r.Len())
	}

	// The limit counts the whole packet: 1 type byte + length bytes + body (§2.1.4).
	ok := mustEncode(t, &Publish{Topic: "a", Payload: []byte("hello")})
	if _, err := ReadPacket(bytes.NewReader(ok), uint32(len(ok))); err != nil {
		t.Errorf("exact size: %v", err)
	}
	_, err = ReadPacket(bytes.NewReader(ok), uint32(len(ok)-1))
	wantCode(t, err, PacketTooLarge)
}

type rejectCase struct {
	name string
	raw  []byte
	code ReasonCode
}

var rejectCases = []rejectCase{
	// UTF-8 (§1.5.4)
	{"invalid utf8", []byte{0x30, 0x05, 0x00, 0x02, 0xC3, 0x28, 0x00}, MalformedPacket},
	{"surrogate", []byte{0x30, 0x06, 0x00, 0x03, 0xED, 0xA0, 0x80, 0x00}, MalformedPacket},
	{"U+0000 in topic", []byte{0x30, 0x05, 0x00, 0x02, 'a', 0x00, 0x00}, MalformedPacket},
	{"U+0000 in user property", []byte{0x40, 0x0B, 0x00, 0x01, 0x00, 0x07, 0x26, 0x00, 0x01, 0x00, 0x00, 0x01, 'v'}, MalformedPacket},
	// Properties (§2.2.2)
	{"duplicate reason string", []byte{0x40, 0x0C, 0x00, 0x01, 0x00, 0x08, 0x1F, 0x00, 0x01, 'x', 0x1F, 0x00, 0x01, 'y'}, ProtocolErrorCode},
	{"duplicate empty reason string", []byte{0x40, 0x0A, 0x00, 0x01, 0x00, 0x06, 0x1F, 0x00, 0x00, 0x1F, 0x00, 0x00}, ProtocolErrorCode},
	{"duplicate sub id in subscribe", []byte{0x82, 0x0B, 0x00, 0x01, 0x04, 0x0B, 0x01, 0x0B, 0x02, 0x00, 0x01, 'a', 0x00}, ProtocolErrorCode},
	{"topic alias in puback", []byte{0x40, 0x07, 0x00, 0x01, 0x00, 0x03, 0x23, 0x00, 0x01}, MalformedPacket},
	{"session expiry in will", []byte{0x10, 0x17, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x05, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, 0x11, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00}, MalformedPacket},
	{"unknown property 0x00", []byte{0x40, 0x06, 0x00, 0x01, 0x00, 0x02, 0x00, 0x00}, MalformedPacket},
	{"unknown property 0x7F", []byte{0x40, 0x06, 0x00, 0x01, 0x00, 0x02, 0x7F, 0x00}, MalformedPacket},
	{"property length past end", []byte{0x40, 0x04, 0x00, 0x01, 0x00, 0x05}, MalformedPacket},
	{"property straddles block", []byte{0x30, 0x07, 0x00, 0x01, 'a', 0x02, 0x23, 0x00, 0x05}, MalformedPacket},
	{"receive maximum 0", []byte{0x20, 0x06, 0x00, 0x00, 0x03, 0x21, 0x00, 0x00}, ProtocolErrorCode},
	{"maximum qos 2", []byte{0x20, 0x05, 0x00, 0x00, 0x02, 0x24, 0x02}, ProtocolErrorCode},
	{"auth data without method", []byte{0xF0, 0x06, 0x18, 0x04, 0x16, 0x00, 0x01, 'x'}, ProtocolErrorCode},
	{"topic alias 0", []byte{0x30, 0x07, 0x00, 0x01, 'a', 0x03, 0x23, 0x00, 0x00}, TopicAliasInvalid},
	{"response topic wildcard", []byte{0x30, 0x08, 0x00, 0x01, 'a', 0x04, 0x08, 0x00, 0x01, '#'}, ProtocolErrorCode},
	{"subscription id 0", []byte{0x30, 0x06, 0x00, 0x01, 'a', 0x02, 0x0B, 0x00}, ProtocolErrorCode},
	// Fixed header (§2.1.3)
	{"reserved packet type 0", []byte{0x00, 0x00}, MalformedPacket},
	{"puback flags", []byte{0x41, 0x02, 0x00, 0x01}, MalformedPacket},
	{"pubrel flags", []byte{0x60, 0x02, 0x00, 0x01}, MalformedPacket},
	{"subscribe flags", []byte{0x80, 0x06, 0x00, 0x01, 0x00, 0x00, 0x01, 'a', 0x00}, MalformedPacket},
	{"pingreq flags", []byte{0xC1, 0x00}, MalformedPacket},
	{"connect flags", []byte{0x18, 0x0D, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x05, 0x02, 0x00, 0x3C, 0x00, 0x00, 0x00}, MalformedPacket},
	{"publish qos 3", []byte{0x36, 0x04, 0x00, 0x01, 'a', 0x00}, MalformedPacket},
	{"publish dup qos 0", []byte{0x38, 0x04, 0x00, 0x01, 'a', 0x00}, MalformedPacket},
	{"non-minimal length", []byte{0xC0, 0x80, 0x00}, MalformedPacket},
	// Packet bodies (§3)
	{"pingreq with body", []byte{0xC0, 0x01, 0x00}, MalformedPacket},
	{"puback trailing byte", []byte{0x40, 0x05, 0x00, 0x01, 0x00, 0x00, 0xFF}, MalformedPacket},
	{"puback packet id 0", []byte{0x40, 0x02, 0x00, 0x00}, ProtocolErrorCode},
	{"puback bad reason", []byte{0x40, 0x03, 0x00, 0x01, 0x81}, ProtocolErrorCode},
	{"pubrel bad reason", []byte{0x62, 0x03, 0x00, 0x01, 0x10}, ProtocolErrorCode},
	{"connack reserved flags", []byte{0x20, 0x03, 0x02, 0x00, 0x00}, MalformedPacket},
	{"connack session present with error", []byte{0x20, 0x03, 0x01, 0x80, 0x00}, ProtocolErrorCode},
	{"connect reserved flag", []byte{0x10, 0x0D, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x05, 0x01, 0x00, 0x3C, 0x00, 0x00, 0x00}, MalformedPacket},
	{"connect will qos without will", []byte{0x10, 0x0D, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x05, 0x08, 0x00, 0x3C, 0x00, 0x00, 0x00}, MalformedPacket},
	{"connect missing password", []byte{0x10, 0x0D, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x05, 0x40, 0x00, 0x3C, 0x00, 0x00, 0x00}, MalformedPacket},
	{"connect trailing bytes", []byte{0x10, 0x0F, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x05, 0x02, 0x00, 0x3C, 0x00, 0x00, 0x00, 0x00, 0x00}, MalformedPacket},
	{"connect unknown protocol", []byte{0x10, 0x0D, 0x00, 0x04, 'H', 'T', 'T', 'P', 0x05, 0x02, 0x00, 0x3C, 0x00, 0x00, 0x00}, UnsupportedProtocolVersion},
	{"publish packet id 0", []byte{0x32, 0x06, 0x00, 0x01, 'a', 0x00, 0x00, 0x00}, ProtocolErrorCode},
	{"publish wildcard topic", []byte{0x30, 0x04, 0x00, 0x01, '#', 0x00}, TopicNameInvalid},
	{"publish empty topic without alias", []byte{0x30, 0x03, 0x00, 0x00, 0x00}, ProtocolErrorCode},
	{"subscribe ends after filter", []byte{0x82, 0x06, 0x00, 0x01, 0x00, 0x00, 0x01, 'a'}, MalformedPacket},
	{"subscribe no filters", []byte{0x82, 0x03, 0x00, 0x01, 0x00}, ProtocolErrorCode},
	{"subscribe reserved option bits", []byte{0x82, 0x07, 0x00, 0x01, 0x00, 0x00, 0x01, 'a', 0xC0}, MalformedPacket},
	{"subscribe qos 3", []byte{0x82, 0x07, 0x00, 0x01, 0x00, 0x00, 0x01, 'a', 0x03}, ProtocolErrorCode},
	{"subscribe retain handling 3", []byte{0x82, 0x07, 0x00, 0x01, 0x00, 0x00, 0x01, 'a', 0x30}, ProtocolErrorCode},
	{"subscribe no local on shared", []byte{0x82, 0x0D, 0x00, 0x01, 0x00, 0x00, 0x07, '$', 's', 'h', 'a', 'r', 'e', '/', 0x04}, ProtocolErrorCode},
	{"unsubscribe no filters", []byte{0xA2, 0x03, 0x00, 0x01, 0x00}, ProtocolErrorCode},
	{"suback bad reason", []byte{0x90, 0x04, 0x00, 0x01, 0x00, 0x82}, ProtocolErrorCode},
	{"unsuback bad reason", []byte{0xB0, 0x04, 0x00, 0x01, 0x00, 0x01}, ProtocolErrorCode},
	{"disconnect bad reason", []byte{0xE0, 0x01, 0x01}, ProtocolErrorCode},
	{"auth bad reason", []byte{0xF0, 0x02, 0x01, 0x00}, ProtocolErrorCode},
	{"auth without method", []byte{0xF0, 0x02, 0x18, 0x00}, ProtocolErrorCode},
}

func TestReadPacket_Rejects(t *testing.T) {
	for _, c := range rejectCases {
		t.Run(c.name, func(t *testing.T) {
			_, err := ReadPacket(bytes.NewReader(c.raw), 1<<20)
			wantCode(t, err, c.code)
		})
	}
}

func TestReadPacket_Truncated(t *testing.T) {
	// Every proper prefix of a valid packet fails cleanly: I/O error while
	// framing, never a panic or a decoded packet.
	for _, p := range samplePackets() {
		b := mustEncode(t, p)
		for i := 0; i < len(b); i++ {
			if _, err := ReadPacket(bytes.NewReader(b[:i]), 0); err == nil {
				t.Fatalf("%T cut at %d/%d decoded without error", p, i, len(b))
			}
		}
	}
}

func TestReadPacket_OldVersion(t *testing.T) {
	v311 := []byte{0x10, 0x0C, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x00}
	v31 := []byte{0x10, 0x0E, 0x00, 0x06, 'M', 'Q', 'I', 's', 'd', 'p', 0x03, 0x02, 0x00, 0x3C, 0x00, 0x00}
	for _, raw := range [][]byte{v311, v31} {
		if _, err := ReadPacket(bytes.NewReader(raw), 0); !errors.Is(err, ErrUnsupportedVersion) {
			t.Errorf("% X: err = %v, want ErrUnsupportedVersion", raw, err)
		}
	}

	var buf bytes.Buffer
	if err := WriteConnackUnsupportedV311(&buf); err != nil {
		t.Fatal(err)
	}
	if want := []byte{0x20, 0x02, 0x00, 0x01}; !bytes.Equal(buf.Bytes(), want) {
		t.Errorf("got % X, want % X", buf.Bytes(), want)
	}
}

func TestReadPacket_SequentialStream(t *testing.T) {
	// ReadPacket must not read ahead: consecutive packets on one stream decode in turn.
	var stream bytes.Buffer
	samples := samplePackets()
	for _, p := range samples {
		stream.Write(mustEncode(t, p))
	}
	for i := range samples {
		if _, err := ReadPacket(&stream, 0); err != nil {
			t.Fatalf("packet %d: %v", i, err)
		}
	}
	if _, err := ReadPacket(&stream, 0); err != io.EOF {
		t.Errorf("after last packet: err = %v, want io.EOF", err)
	}
}

// FuzzReadPacket: no input may panic, and any packet that decodes must
// re-encode and decode to an equal value.
func FuzzReadPacket(f *testing.F) {
	for _, p := range samplePackets() {
		b := mustEncode(f, p)
		for i := 1; i <= len(b); i++ { // every truncation plus the full packet
			f.Add(b[:i])
		}
	}
	for _, c := range rejectCases {
		f.Add(c.raw)
	}
	f.Add([]byte{0x10, 0x0C, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0x02, 0x00, 0x3C, 0x00, 0x00})
	f.Add([]byte{0x10, 0x0E, 0x00, 0x06, 'M', 'Q', 'I', 's', 'd', 'p', 0x03, 0x02, 0x00, 0x3C, 0x00, 0x00})
	f.Add([]byte{0x30, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01})
	f.Fuzz(func(t *testing.T, data []byte) {
		p, err := ReadPacket(bytes.NewReader(data), 1<<20)
		if err != nil {
			return
		}
		b, err := encode(p)
		if err != nil {
			t.Fatalf("re-encode %#v: %v", p, err)
		}
		q, err := ReadPacket(bytes.NewReader(b), 0)
		if err != nil {
			t.Fatalf("decode re-encoded % X: %v", b, err)
		}
		if !reflect.DeepEqual(p, q) {
			t.Fatalf("decode/encode/decode differs:\n first  %#v\n second %#v", p, q)
		}
	})
}
