package mqtt

import (
	"fmt"
	"slices"
	"strings"
)

// UserProperty is one User Property name/value pair (§3.1.2.11.8). Order is
// significant and repeats are allowed, so Properties keeps a slice.
type UserProperty struct{ Key, Value string }

// Properties holds the properties of one packet (§2.2.2). Optional integers are
// pointers so that absent differs from zero. Strings are absent when empty;
// binary values are absent when nil (a present empty value decodes as []byte{}).
type Properties struct {
	PayloadFormatIndicator          *byte
	MessageExpiryInterval           *uint32
	ContentType                     string
	ResponseTopic                   string
	CorrelationData                 []byte
	SubscriptionIdentifier          []uint32
	SessionExpiryInterval           *uint32
	AssignedClientIdentifier        string
	ServerKeepAlive                 *uint16
	AuthenticationMethod            string
	AuthenticationData              []byte
	RequestProblemInformation       *byte
	WillDelayInterval               *uint32
	RequestResponseInformation      *byte
	ResponseInformation             string
	ServerReference                 string
	ReasonString                    string
	ReceiveMaximum                  *uint16
	TopicAliasMaximum               *uint16
	TopicAlias                      *uint16
	MaximumQoS                      *byte
	RetainAvailable                 *byte
	UserProperty                    []UserProperty
	MaximumPacketSize               *uint32
	WildcardSubscriptionAvailable   *byte
	SubscriptionIdentifierAvailable *byte
	SharedSubscriptionAvailable     *byte
}

// willProperties stands for the Will Properties block of the CONNECT payload,
// which has its own allowed set (§3.1.3.2). Packet type 0 is otherwise reserved.
const willProperties PacketType = 0

func in(ts ...PacketType) (m uint16) {
	for _, t := range ts {
		m |= 1 << t
	}
	return m
}

// propAllowed[id] is the set of packet types (bit n = PacketType n) that may
// carry property id (§2.2.2.2 Table 2-4). Unknown identifiers have no bits.
var propAllowed = [...]uint16{
	0x01: in(TypePublish, willProperties),
	0x02: in(TypePublish, willProperties),
	0x03: in(TypePublish, willProperties),
	0x08: in(TypePublish, willProperties),
	0x09: in(TypePublish, willProperties),
	0x0B: in(TypePublish, TypeSubscribe),
	0x11: in(TypeConnect, TypeConnack, TypeDisconnect),
	0x12: in(TypeConnack),
	0x13: in(TypeConnack),
	0x15: in(TypeConnect, TypeConnack, TypeAuth),
	0x16: in(TypeConnect, TypeConnack, TypeAuth),
	0x17: in(TypeConnect),
	0x18: in(willProperties),
	0x19: in(TypeConnect),
	0x1A: in(TypeConnack),
	0x1C: in(TypeConnack, TypeDisconnect),
	0x1F: in(TypeConnack, TypePuback, TypePubrec, TypePubrel, TypePubcomp, TypeSuback, TypeUnsuback, TypeDisconnect, TypeAuth),
	0x21: in(TypeConnect, TypeConnack),
	0x22: in(TypeConnect, TypeConnack),
	0x23: in(TypePublish),
	0x24: in(TypeConnack),
	0x25: in(TypeConnack),
	0x26: in(TypeConnect, TypeConnack, TypePublish, TypePuback, TypePubrec, TypePubrel, TypePubcomp,
		TypeSubscribe, TypeSuback, TypeUnsubscribe, TypeUnsuback, TypeDisconnect, TypeAuth, willProperties),
	0x27: in(TypeConnect, TypeConnack),
	0x28: in(TypeConnack),
	0x29: in(TypeConnack),
	0x2A: in(TypeConnack),
}

func propOK(id uint32, t PacketType) bool {
	return id < uint32(len(propAllowed)) && propAllowed[id]&(1<<t) != 0
}

// properties reads a Property Length and exactly that many bytes of properties
// for packet type t (§2.2.2).
func (r *reader) properties(t PacketType) (p Properties) {
	blk := reader{b: r.take(int(r.vbi()))}
	if r.err != nil {
		return p
	}
	flag := func(name string) *byte { // Byte properties whose only legal values are 0 and 1
		v := blk.u8()
		if v > 1 {
			blk.fail(ProtocolErrorCode, name+" must be 0 or 1")
		}
		return &v
	}
	var seen uint64
	for blk.err == nil && len(blk.b) > 0 {
		id := blk.vbi()
		if blk.err != nil {
			break
		}
		if !propOK(id, t) {
			blk.fail(MalformedPacket, fmt.Sprintf("property 0x%02X not valid in packet type %d", id, t))
			break
		}
		// User Property repeats freely; Subscription Identifier repeats only in PUBLISH (§3.3.4).
		if id != 0x26 && (id != 0x0B || t != TypePublish) {
			if seen&(1<<id) != 0 {
				blk.fail(ProtocolErrorCode, fmt.Sprintf("property 0x%02X included more than once", id))
				break
			}
			seen |= 1 << id
		}
		switch id {
		case 0x01:
			p.PayloadFormatIndicator = flag("Payload Format Indicator")
		case 0x02:
			p.MessageExpiryInterval = ptrTo(blk.u32())
		case 0x03:
			p.ContentType = blk.str()
		case 0x08:
			p.ResponseTopic = blk.str()
			if strings.ContainsAny(p.ResponseTopic, "+#") {
				blk.fail(ProtocolErrorCode, "Response Topic contains a wildcard") // [MQTT-3.3.2-14]
			}
		case 0x09:
			p.CorrelationData = blk.binary()
		case 0x0B:
			v := blk.vbi()
			if v == 0 {
				blk.fail(ProtocolErrorCode, "Subscription Identifier is 0")
			}
			p.SubscriptionIdentifier = append(p.SubscriptionIdentifier, v)
		case 0x11:
			p.SessionExpiryInterval = ptrTo(blk.u32())
		case 0x12:
			p.AssignedClientIdentifier = blk.str()
		case 0x13:
			p.ServerKeepAlive = ptrTo(blk.u16())
		case 0x15:
			p.AuthenticationMethod = blk.str()
		case 0x16:
			p.AuthenticationData = blk.binary()
		case 0x17:
			p.RequestProblemInformation = flag("Request Problem Information")
		case 0x18:
			p.WillDelayInterval = ptrTo(blk.u32())
		case 0x19:
			p.RequestResponseInformation = flag("Request Response Information")
		case 0x1A:
			p.ResponseInformation = blk.str()
		case 0x1C:
			p.ServerReference = blk.str()
		case 0x1F:
			p.ReasonString = blk.str()
		case 0x21:
			if p.ReceiveMaximum = ptrTo(blk.u16()); *p.ReceiveMaximum == 0 {
				blk.fail(ProtocolErrorCode, "Receive Maximum is 0")
			}
		case 0x22:
			p.TopicAliasMaximum = ptrTo(blk.u16())
		case 0x23:
			if p.TopicAlias = ptrTo(blk.u16()); *p.TopicAlias == 0 {
				blk.fail(TopicAliasInvalid, "Topic Alias is 0") // [MQTT-3.3.2-8]
			}
		case 0x24:
			p.MaximumQoS = flag("Maximum QoS")
		case 0x25:
			p.RetainAvailable = flag("Retain Available")
		case 0x26:
			if len(p.UserProperty) == maxEntries {
				blk.fail(QuotaExceeded, fmt.Sprintf("more than %d User Properties", maxEntries))
			}
			k, v := blk.str(), blk.str()
			p.UserProperty = append(p.UserProperty, UserProperty{k, v})
		case 0x27:
			if p.MaximumPacketSize = ptrTo(blk.u32()); *p.MaximumPacketSize == 0 {
				blk.fail(ProtocolErrorCode, "Maximum Packet Size is 0")
			}
		case 0x28:
			p.WildcardSubscriptionAvailable = flag("Wildcard Subscription Available")
		case 0x29:
			p.SubscriptionIdentifierAvailable = flag("Subscription Identifier Available")
		case 0x2A:
			p.SharedSubscriptionAvailable = flag("Shared Subscription Available")
		}
	}
	if blk.err == nil && seen&(1<<0x16) != 0 && seen&(1<<0x15) == 0 {
		blk.fail(ProtocolErrorCode, "Authentication Data without Authentication Method") // §3.1.2.11.10
	}
	r.err = blk.err
	return p
}

func ptrTo[T any](v T) *T { return &v }

func zero[T uint16 | uint32](v *T) bool { return v != nil && *v == 0 }

// maxEntries caps User Properties per property block and Topic Filters per
// SUBSCRIBE/UNSUBSCRIBE. The spec sets no limit, but without one a 1 MiB packet
// of empty entries decodes into several MiB of structs (notes §2.3).
const maxEntries = 4096

// properties writes p as a property block for packet type t. Setting a property
// that t cannot carry is an error rather than a packet the peer would reject.
func (w *writer) properties(p *Properties, t PacketType) {
	e := writer{}
	if zero(p.ReceiveMaximum) || zero(p.MaximumPacketSize) || zero(p.TopicAlias) || slices.Contains(p.SubscriptionIdentifier, 0) {
		e.failf("Receive Maximum, Maximum Packet Size, Topic Alias and Subscription Identifier must not be 0")
	}
	id := func(id uint32) {
		if !propOK(id, t) {
			e.failf("property 0x%02X not valid in packet type %d", id, t)
		}
		e.vbi(id)
	}
	if p.PayloadFormatIndicator != nil {
		id(0x01)
		e.u8(*p.PayloadFormatIndicator)
	}
	if p.MessageExpiryInterval != nil {
		id(0x02)
		e.u32(*p.MessageExpiryInterval)
	}
	if p.ContentType != "" {
		id(0x03)
		e.str(p.ContentType)
	}
	if p.ResponseTopic != "" {
		id(0x08)
		e.str(p.ResponseTopic)
	}
	if p.CorrelationData != nil {
		id(0x09)
		e.binary(p.CorrelationData)
	}
	for _, v := range p.SubscriptionIdentifier {
		id(0x0B)
		e.vbi(v)
	}
	if p.SessionExpiryInterval != nil {
		id(0x11)
		e.u32(*p.SessionExpiryInterval)
	}
	if p.AssignedClientIdentifier != "" {
		id(0x12)
		e.str(p.AssignedClientIdentifier)
	}
	if p.ServerKeepAlive != nil {
		id(0x13)
		e.u16(*p.ServerKeepAlive)
	}
	// Authentication Data requires the method, so an empty method is still sent alongside data.
	if p.AuthenticationMethod != "" || p.AuthenticationData != nil {
		id(0x15)
		e.str(p.AuthenticationMethod)
	}
	if p.AuthenticationData != nil {
		id(0x16)
		e.binary(p.AuthenticationData)
	}
	if p.RequestProblemInformation != nil {
		id(0x17)
		e.u8(*p.RequestProblemInformation)
	}
	if p.WillDelayInterval != nil {
		id(0x18)
		e.u32(*p.WillDelayInterval)
	}
	if p.RequestResponseInformation != nil {
		id(0x19)
		e.u8(*p.RequestResponseInformation)
	}
	if p.ResponseInformation != "" {
		id(0x1A)
		e.str(p.ResponseInformation)
	}
	if p.ServerReference != "" {
		id(0x1C)
		e.str(p.ServerReference)
	}
	if p.ReasonString != "" {
		id(0x1F)
		e.str(p.ReasonString)
	}
	if p.ReceiveMaximum != nil {
		id(0x21)
		e.u16(*p.ReceiveMaximum)
	}
	if p.TopicAliasMaximum != nil {
		id(0x22)
		e.u16(*p.TopicAliasMaximum)
	}
	if p.TopicAlias != nil {
		id(0x23)
		e.u16(*p.TopicAlias)
	}
	if p.MaximumQoS != nil {
		id(0x24)
		e.u8(*p.MaximumQoS)
	}
	if p.RetainAvailable != nil {
		id(0x25)
		e.u8(*p.RetainAvailable)
	}
	for _, u := range p.UserProperty {
		id(0x26)
		e.str(u.Key)
		e.str(u.Value)
	}
	if p.MaximumPacketSize != nil {
		id(0x27)
		e.u32(*p.MaximumPacketSize)
	}
	if p.WildcardSubscriptionAvailable != nil {
		id(0x28)
		e.u8(*p.WildcardSubscriptionAvailable)
	}
	if p.SubscriptionIdentifierAvailable != nil {
		id(0x29)
		e.u8(*p.SubscriptionIdentifierAvailable)
	}
	if p.SharedSubscriptionAvailable != nil {
		id(0x2A)
		e.u8(*p.SharedSubscriptionAvailable)
	}
	if w.err == nil {
		w.err = e.err
	}
	w.vbi(uint32(len(e.b)))
	w.b = append(w.b, e.b...)
}
