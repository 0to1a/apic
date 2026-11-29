package mqtt

import (
	"fmt"
	"strings"
)

// ReasonCode is an MQTT 5 reason code (§2.4).
type ReasonCode byte

// Reason codes from §2.4 Table 2-6. Names are the spec's names in PascalCase;
// 0x82 is ProtocolErrorCode because ProtocolError is the error type.
const (
	Success                             ReasonCode = 0x00
	NormalDisconnection                 ReasonCode = 0x00
	GrantedQoS0                         ReasonCode = 0x00
	GrantedQoS1                         ReasonCode = 0x01
	GrantedQoS2                         ReasonCode = 0x02
	DisconnectWithWillMessage           ReasonCode = 0x04
	NoMatchingSubscribers               ReasonCode = 0x10
	NoSubscriptionExisted               ReasonCode = 0x11
	ContinueAuthentication              ReasonCode = 0x18
	ReAuthenticate                      ReasonCode = 0x19
	UnspecifiedError                    ReasonCode = 0x80
	MalformedPacket                     ReasonCode = 0x81
	ProtocolErrorCode                   ReasonCode = 0x82
	ImplementationSpecificError         ReasonCode = 0x83
	UnsupportedProtocolVersion          ReasonCode = 0x84
	ClientIdentifierNotValid            ReasonCode = 0x85
	BadUserNameOrPassword               ReasonCode = 0x86
	NotAuthorized                       ReasonCode = 0x87
	ServerUnavailable                   ReasonCode = 0x88
	ServerBusy                          ReasonCode = 0x89
	Banned                              ReasonCode = 0x8A
	ServerShuttingDown                  ReasonCode = 0x8B
	BadAuthenticationMethod             ReasonCode = 0x8C
	KeepAliveTimeout                    ReasonCode = 0x8D
	SessionTakenOver                    ReasonCode = 0x8E
	TopicFilterInvalid                  ReasonCode = 0x8F
	TopicNameInvalid                    ReasonCode = 0x90
	PacketIdentifierInUse               ReasonCode = 0x91
	PacketIdentifierNotFound            ReasonCode = 0x92
	ReceiveMaximumExceeded              ReasonCode = 0x93
	TopicAliasInvalid                   ReasonCode = 0x94
	PacketTooLarge                      ReasonCode = 0x95
	MessageRateTooHigh                  ReasonCode = 0x96
	QuotaExceeded                       ReasonCode = 0x97
	AdministrativeAction                ReasonCode = 0x98
	PayloadFormatInvalid                ReasonCode = 0x99
	RetainNotSupported                  ReasonCode = 0x9A
	QoSNotSupported                     ReasonCode = 0x9B
	UseAnotherServer                    ReasonCode = 0x9C
	ServerMoved                         ReasonCode = 0x9D
	SharedSubscriptionsNotSupported     ReasonCode = 0x9E
	ConnectionRateExceeded              ReasonCode = 0x9F
	MaximumConnectTime                  ReasonCode = 0xA0
	SubscriptionIdentifiersNotSupported ReasonCode = 0xA1
	WildcardSubscriptionsNotSupported   ReasonCode = 0xA2
)

// validReasons lists the reason codes each packet type may carry
// (§3.2.2.2, §3.4.2.1–§3.7.2.1, §3.9.3, §3.11.3, §3.14.2.1, §3.15.2.1).
// DISCONNECT also accepts 0x8C, which Table 2-6 lists for DISCONNECT although Table 3-10 omits it.
var validReasons = [16]string{
	TypeConnack:    "\x00\x80\x81\x82\x83\x84\x85\x86\x87\x88\x89\x8A\x8C\x90\x95\x97\x99\x9A\x9B\x9C\x9D\x9F",
	TypePuback:     "\x00\x10\x80\x83\x87\x90\x91\x97\x99",
	TypePubrec:     "\x00\x10\x80\x83\x87\x90\x91\x97\x99",
	TypePubrel:     "\x00\x92",
	TypePubcomp:    "\x00\x92",
	TypeSuback:     "\x00\x01\x02\x80\x83\x87\x8F\x91\x97\x9E\xA1\xA2",
	TypeUnsuback:   "\x00\x11\x80\x83\x87\x8F\x91",
	TypeDisconnect: "\x00\x04\x80\x81\x82\x83\x87\x89\x8B\x8C\x8D\x8E\x8F\x90\x93\x94\x95\x96\x97\x98\x99\x9A\x9B\x9C\x9D\x9E\x9F\xA0\xA1\xA2",
	TypeAuth:       "\x00\x18\x19",
}

func validReason(t PacketType, c ReasonCode) bool {
	return strings.IndexByte(validReasons[t], byte(c)) >= 0
}

// ProtocolError is returned (as *ProtocolError) by ReadPacket for input that is
// malformed or breaks a protocol rule. Code is the reason code to send in the
// CONNACK or DISCONNECT before closing the connection (§4.13).
type ProtocolError struct {
	Code ReasonCode
	Msg  string
}

func (e *ProtocolError) Error() string {
	return fmt.Sprintf("mqtt: %s (reason code 0x%02X)", e.Msg, byte(e.Code))
}
