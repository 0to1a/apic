package mqtt

import "testing"

func TestMatch(t *testing.T) {
	tests := []struct {
		filter, topic string
		want          bool
	}{
		// §4.7.1.2 multi-level wildcard
		{"sport/tennis/player1/#", "sport/tennis/player1", true},
		{"sport/tennis/player1/#", "sport/tennis/player1/ranking", true},
		{"sport/tennis/player1/#", "sport/tennis/player1/score/wimbledon", true},
		{"sport/tennis/#", "sport/tennis", true},
		{"sport/tennis/#", "sport/tennis/player1/ranking", true},
		{"sport/#", "sport", true},
		{"#", "sport/tennis", true},
		{"#", "/", true},
		// §4.7.1.3 single-level wildcard
		{"sport/tennis/+", "sport/tennis/player1", true},
		{"sport/tennis/+", "sport/tennis/player2", true},
		{"sport/tennis/+", "sport/tennis/player1/ranking", false},
		{"sport/+", "sport", false},
		{"sport/+", "sport/", true},
		{"+", "sport", true},
		{"+/+", "/finance", true},
		{"/+", "/finance", true},
		{"+", "/finance", false},
		{"+/tennis/#", "sport/tennis/x", true},
		// exact, case-sensitive
		{"a/b", "a/b", true},
		{"a/b", "A/b", false},
		{"a/b", "a/b/c", false},
		{"a/b/c", "a/b", false},
		// §4.7.2 topics beginning with $
		{"#", "$SYS/x", false},
		{"+/x", "$SYS/x", false},
		{"+", "$SYS", false},
		{"$SYS/#", "$SYS/x", true},
		{"$SYS/+", "$SYS/x", true},
		{"$SYS/x", "$SYS/x", true},
		{"a/#", "a/$x", true},
	}
	for _, tt := range tests {
		if got := matchTopic(tt.filter, tt.topic); got != tt.want {
			t.Errorf("matchTopic(%q, %q) = %v, want %v", tt.filter, tt.topic, got, tt.want)
		}
	}
}

func TestValidFilter(t *testing.T) {
	tests := []struct {
		filter string
		want   bool
	}{
		{"sport/tennis/#", true},
		{"#", true},
		{"+", true},
		{"+/tennis/#", true},
		{"sport/+/player1", true},
		{"/", true},
		{"a//b", true},
		{"$SYS/#", true},
		{"$SHARE/x/y", true}, // $share is case-sensitive: plain filter
		{"$share/g/a/+", true},
		{"$share/g/#", true},
		{"", false},
		{"sport/tennis#", false},
		{"sport/#/x", false},
		{"a/b#", false},
		{"a+/b", false},
		{"sport+", false},
		{"a/\x00", false},
		{"\xff", false},
		{"$share/g", false},
		{"$share/g/", false},
		{"$share//a", false},
		{"$share/a+/x", false},
		{"$share/a#/x", false},
		{"$share/g/a#", false},
	}
	for _, tt := range tests {
		if got := validTopicFilter(tt.filter); got != tt.want {
			t.Errorf("validTopicFilter(%q) = %v, want %v", tt.filter, got, tt.want)
		}
	}
}

func TestValidTopicName(t *testing.T) {
	tests := []struct {
		topic string
		want  bool
	}{
		{"sport/tennis", true},
		{"/", true},
		{"$SYS/x", true},
		{"a b", true},
		{"", false},
		{"a/+", false},
		{"a/#", false},
		{"a\x00", false},
		{"\xff", false},
	}
	for _, tt := range tests {
		if got := validTopicName(tt.topic); got != tt.want {
			t.Errorf("validTopicName(%q) = %v, want %v", tt.topic, got, tt.want)
		}
	}
}

func TestShareName(t *testing.T) {
	tests := []struct {
		in            string
		group, filter string
		shared        bool
	}{
		{"$share/g/a/+", "g", "a/+", true},
		{"$share/group1/#", "group1", "#", true},
		{"$share/g//", "g", "/", true},
		{"a/+", "", "a/+", false},
		{"$SHARE/g/a", "", "$SHARE/g/a", false},
		{"$sharex/g/a", "", "$sharex/g/a", false},
	}
	for _, tt := range tests {
		group, filter, shared := splitShare(tt.in)
		if group != tt.group || filter != tt.filter || shared != tt.shared {
			t.Errorf("splitShare(%q) = %q, %q, %v; want %q, %q, %v",
				tt.in, group, filter, shared, tt.group, tt.filter, tt.shared)
		}
	}
}
