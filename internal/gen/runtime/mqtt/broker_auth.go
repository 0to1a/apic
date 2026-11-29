package mqtt

import (
	"crypto/subtle"
	"slices"
)

// login reports whether the credentials are accepted and returns the ledger
// user whose Rules apply to the connection (nil: no ledger rules). With
// neither Auth nor Users every client is accepted. Either the ledger or Auth
// may accept; a client accepted by Auth still gets the Rules of a ledger user
// with the same name, so Auth cannot widen a ledger user's access.
func (b *Broker) login(clientID, username string, password []byte) (bool, *User) {
	var named *User
	for i := range b.cfg.Users {
		u := &b.cfg.Users[i]
		if u.Username != username {
			continue
		}
		if subtle.ConstantTimeCompare([]byte(u.Password), password) == 1 {
			return true, u
		}
		if named == nil {
			named = u
		}
	}
	if auth := b.cfg.Auth; auth != nil {
		return b.callUser("Auth", func() bool { return auth(clientID, username, password) }), named
	}
	return len(b.cfg.Users) == 0, nil
}

// allowed reports whether c may read (subscribe to) or write (publish to)
// topic, a topic name or filter. The ledger user's Rules and the ACL func must
// both allow it. A shared subscription is checked on the filter it wraps.
//
// A subscribe filter is matched against rule filters as if it were a topic
// name, so rule "a/+" admits filter "a/#"; that is only early feedback, as
// read permission is re-checked per delivered topic (session.drain, and before a shared pick).
func (c *brokerConn) allowed(topic string, write bool) bool {
	return c.b.allowed(c.ident(), topic, write)
}

// ident is the identity ACL decisions are made for: a connection's, or a
// session's (that of its last connection) once offline.
type ident struct {
	id, username string
	user         *User // ledger user whose Rules apply, or nil
}

func (c *brokerConn) ident() ident { return ident{c.id, c.connect.Username, c.user} }

// allowed is brokerConn.allowed for any identity.
func (b *Broker) allowed(who ident, topic string, write bool) bool {
	_, topic, _ = splitShare(topic)
	if u := who.user; u != nil && len(u.Rules) > 0 && !slices.ContainsFunc(u.Rules, func(r ACLRule) bool {
		return (write && r.Write || !write && r.Read) && matchTopic(r.Filter, topic)
	}) {
		return false
	}
	acl := b.cfg.ACL
	return acl == nil || b.callUser("ACL", func() bool { return acl(who.id, who.username, topic, write) })
}

// callUser runs a user callback, treating a panic as a refusal so a bug in it
// cannot crash the application (as for Handler panics, R12).
func (b *Broker) callUser(name string, f func() bool) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			b.log.Printf("mqtt: %s callback panicked: %v", name, r)
			ok = false
		}
	}()
	return f()
}
