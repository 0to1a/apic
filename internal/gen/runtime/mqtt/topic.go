package mqtt

import (
	"strings"
	"unicode/utf8"
)

// sharePrefix is the literal, case-sensitive prefix of a shared subscription (§4.8.2).
const sharePrefix = "$share/"

// validTopicString reports whether s is a non-empty UTF-8 string without U+0000
// that fits in an MQTT string (§1.5.4, §4.7.3).
func validTopicString(s string) bool {
	return s != "" && len(s) <= 65535 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

// validTopicName reports whether topic may be used as a PUBLISH Topic Name:
// a valid topic string with no wildcard characters (§4.7.3, [MQTT-3.3.2-2]).
func validTopicName(topic string) bool {
	return validTopicString(topic) && !strings.ContainsAny(topic, "+#")
}

// validTopicFilter reports whether filter may be used in SUBSCRIBE or
// UNSUBSCRIBE (§4.7.1, §4.7.3), including the $share/{ShareName}/{filter}
// form (§4.8.2): ShareName is non-empty without '/', '+' or '#', and is
// followed by a non-empty valid filter.
func validTopicFilter(filter string) bool {
	if !validTopicString(filter) {
		return false
	}
	if group, inner, shared := splitShare(filter); shared {
		if group == "" || strings.ContainsAny(group, "+#") || inner == "" {
			return false
		}
		filter = inner
	}
	levels := strings.Split(filter, "/")
	for i, l := range levels {
		switch {
		case l == "#" && i != len(levels)-1:
			return false // '#' must be the last level [MQTT-4.7.1-1]
		case l != "+" && l != "#" && strings.ContainsAny(l, "+#"):
			return false // wildcards must occupy a whole level [MQTT-4.7.1-2]
		}
	}
	return true
}

// splitShare splits a $share/{ShareName}/{filter} subscription into its group
// name and inner filter. shared is false, and filter is returned unchanged,
// when filter does not start with the $share/ prefix. It does not validate;
// see validTopicFilter.
func splitShare(filter string) (group, inner string, shared bool) {
	rest, ok := strings.CutPrefix(filter, sharePrefix)
	if !ok {
		return "", filter, false
	}
	group, inner, _ = strings.Cut(rest, "/")
	return group, inner, true
}

// matchTopic reports whether the non-shared topic filter matches the topic
// name (§4.7). Both must already be valid. Matching is byte-exact; a filter
// starting with a wildcard never matches a topic starting with '$' [MQTT-4.7.2-1].
func matchTopic(filter, topic string) bool {
	if strings.HasPrefix(topic, "$") && (strings.HasPrefix(filter, "+") || strings.HasPrefix(filter, "#")) {
		return false
	}
	for {
		fl, frest, fmore := strings.Cut(filter, "/")
		if fl == "#" {
			return true // matches the parent level and everything below it
		}
		tl, trest, tmore := strings.Cut(topic, "/")
		if fl != "+" && fl != tl {
			return false
		}
		switch {
		case fmore && tmore:
			filter, topic = frest, trest
		case !fmore && !tmore:
			return true
		default:
			return fmore && frest == "#" // "a/#" matches "a"
		}
	}
}
