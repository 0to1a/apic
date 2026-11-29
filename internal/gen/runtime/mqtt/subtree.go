package mqtt

import (
	"sort"
	"strings"
)

// subtree indexes subscriptions by topic filter. Each subscription is
// identified by (filter, subscriber ID); V is the per-subscription value the
// owner stores with it (granted QoS, options, Subscription Identifier, ...).
// Shared subscriptions ($share/{group}/{filter}, §4.8.2) are indexed under
// their inner filter and grouped by group name.
//
// The zero value is ready to use. A subtree is not safe for concurrent use;
// the owner guards it with its own lock (e.g. the broker's routing lock).
type subtree[V any] struct {
	root subtreeNode[V]
}

type subtreeNode[V any] struct {
	filter   string // inner filter of the subscriptions stored here
	children map[string]*subtreeNode[V]
	subs     map[string]V            // subscriber ID → value
	shared   map[string]map[string]V // group name → subscriber ID → value
}

// subEntry is one matching subscription.
type subEntry[V any] struct {
	id  string
	val V
}

// sharedMatch is one shared subscription group whose filter matched. The
// group's identity is (group, filter): the same group name with different
// filters is a different group. members is sorted by subscriber ID; picking
// one member per message is the caller's job.
type sharedMatch[V any] struct {
	group, filter string
	members       []subEntry[V]
}

// subMatches is the result of subtree.match. subs holds one entry per
// matching non-shared subscription, so a subscriber with overlapping filters
// appears once per filter (§3.3.4: the caller merges QoS and identifiers).
// The slices are fresh copies the caller may keep.
type subMatches[V any] struct {
	subs   []subEntry[V]
	shared []sharedMatch[V]
}

// add stores v for subscriber id under filter, which must satisfy
// validTopicFilter. An existing subscription with the same filter and id is
// replaced [MQTT-3.8.4-3]; existed reports whether there was one (Retain
// Handling 1).
func (t *subtree[V]) add(filter, id string, v V) (existed bool) {
	group, inner, shared := splitShare(filter)
	n := &t.root
	for _, l := range strings.Split(inner, "/") {
		c := n.children[l]
		if c == nil {
			if n.children == nil {
				n.children = map[string]*subtreeNode[V]{}
			}
			c = &subtreeNode[V]{}
			n.children[l] = c
		}
		n = c
	}
	n.filter = inner
	m := n.subs
	if shared {
		if n.shared == nil {
			n.shared = map[string]map[string]V{}
		}
		m = n.shared[group]
		if m == nil {
			m = map[string]V{}
			n.shared[group] = m
		}
	} else if m == nil {
		m = map[string]V{}
		n.subs = m
	}
	_, existed = m[id]
	m[id] = v
	return existed
}

// remove deletes subscriber id's subscription to filter, compared
// byte-exactly including any $share prefix [MQTT-3.10.4-1], and prunes nodes
// left empty. existed reports whether there was one (UNSUBACK 0x11 if not).
func (t *subtree[V]) remove(filter, id string) (existed bool) {
	group, inner, shared := splitShare(filter)
	levels := strings.Split(inner, "/")
	path := make([]*subtreeNode[V], 0, len(levels)+1)
	n := &t.root
	path = append(path, n)
	for _, l := range levels {
		if n = n.children[l]; n == nil {
			return false
		}
		path = append(path, n)
	}
	m := n.subs
	if shared {
		m = n.shared[group]
	}
	if _, existed = m[id]; !existed {
		return false
	}
	delete(m, id)
	if shared && len(m) == 0 {
		delete(n.shared, group)
	}
	for i := len(levels); i > 0; i-- {
		c := path[i]
		if len(c.children) > 0 || len(c.subs) > 0 || len(c.shared) > 0 {
			break
		}
		delete(path[i-1].children, levels[i-1])
	}
	return true
}

// match returns every subscription whose filter matches topic, a valid topic
// name (§4.7). Filters starting with a wildcard do not match topics starting
// with '$' [MQTT-4.7.2-1], for shared subscriptions too.
func (t *subtree[V]) match(topic string) subMatches[V] {
	var out subMatches[V]
	t.root.collect(strings.Split(topic, "/"), strings.HasPrefix(topic, "$"), &out)
	return out
}

func (n *subtreeNode[V]) collect(levels []string, dollar bool, out *subMatches[V]) {
	if len(levels) == 0 {
		n.emit(out)
		if c := n.children["#"]; c != nil {
			c.emit(out) // "a/#" matches "a"
		}
		return
	}
	if !dollar {
		if c := n.children["#"]; c != nil {
			c.emit(out)
		}
		if c := n.children["+"]; c != nil {
			c.collect(levels[1:], false, out)
		}
	}
	if c := n.children[levels[0]]; c != nil {
		c.collect(levels[1:], false, out)
	}
}

func (n *subtreeNode[V]) emit(out *subMatches[V]) {
	for id, v := range n.subs {
		out.subs = append(out.subs, subEntry[V]{id, v})
	}
	for group, m := range n.shared {
		g := sharedMatch[V]{group: group, filter: n.filter, members: make([]subEntry[V], 0, len(m))}
		for id, v := range m {
			g.members = append(g.members, subEntry[V]{id, v})
		}
		sort.Slice(g.members, func(i, j int) bool { return g.members[i].id < g.members[j].id })
		out.shared = append(out.shared, g)
	}
}
