package mqtt

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// DataDir persistence (design §6.4). The broker's durable state is three JSON
// buckets, one file each: sessions (expiry, will, subscriptions with their
// options), inflight (per session: outbound in-flight and pending QoS > 0
// messages, inbound QoS 2 ids awaiting PUBREL) and retained messages.
// Mutations only mark state dirty (Broker.touch); storeLoop snapshots dirty
// buckets under the broker locks every storeDelay and writes them with no
// lock held. Close writes everything once nothing can change any more. A
// crash loses at most storeDelay of changes. In-process subscriptions
// (the application subscribes again at start) and $ topics are not stored.

// storeDelay is the debounce: how often dirty buckets are written. Tests shorten it.
var storeDelay = time.Second

const (
	storeVersion   = 1
	sessionsBucket = "sessions.json"
	inflightBucket = "inflight.json"
	retainedBucket = "retained.json"
)

// bucketFile is the content of one bucket file. Unknown fields are ignored
// when reading.
type bucketFile[T any] struct {
	Version int
	Items   []T
}

type storedSession struct {
	ID       string
	Stamp    uint64 // the session's incarnation; its queue must carry the same
	Username string `json:",omitempty"` // ACL identity; the ledger user is looked up again on load
	Expiry   uint32 // Session Expiry Interval, seconds
	// When the session went offline: its connection ended, or the snapshot was
	// taken while it was connected. Session Expiry and Will Delay count from
	// here, so a restart re-arms them with the remaining time (R25).
	Offline time.Time
	Will    *storedPub `json:",omitempty"`
	Subs    []storedSub
}

type storedSub struct {
	SubscribeFilter        // filter, QoS, No Local, Retain As Published, Retain Handling
	ID              uint32 `json:",omitempty"` // Subscription Identifier
}

// storedQueue is one session's message state.
type storedQueue struct {
	ID       string
	Stamp    uint64 // as in storedSession: a queue of an earlier session with this ID is skipped
	Seq      uint64 // last send sequence number
	LastID   uint16 // last packet id assigned
	Inflight []storedFlight
	Pending  []storedPub // QoS, Retain and SubIDs are the delivery's
	Inbound  []uint16    // QoS 2 ids awaiting PUBREL
}

type storedFlight struct {
	Seq      uint64
	Released bool `json:",omitempty"` // PUBREC received, PUBREL sent
	Pub      storedPub
}

// storedPub is a PUBLISH (in flight, or a will) or a routed message (pending
// or retained), with the properties those can carry.
type storedPub struct {
	Topic           string
	Payload         []byte
	QoS             byte           `json:",omitempty"`
	Retain          bool           `json:",omitempty"`
	PacketID        uint16         `json:",omitempty"`
	Expires         *time.Time     `json:",omitempty"` // a routed message's absolute Message Expiry
	PayloadFormat   *byte          `json:",omitempty"`
	MessageExpiry   *uint32        `json:",omitempty"` // a PUBLISH's or will's interval
	WillDelay       *uint32        `json:",omitempty"`
	ContentType     string         `json:",omitempty"`
	ResponseTopic   string         `json:",omitempty"`
	CorrelationData []byte         // no omitempty: present but empty differs from absent
	UserProperty    []UserProperty `json:",omitempty"`
	SubIDs          []uint32       `json:",omitempty"`
}

func storePub(p *Publish) storedPub {
	pr := &p.Properties
	return storedPub{
		Topic: p.Topic, Payload: p.Payload, QoS: p.QoS, Retain: p.Retain, PacketID: p.PacketID,
		PayloadFormat: pr.PayloadFormatIndicator, MessageExpiry: pr.MessageExpiryInterval, WillDelay: pr.WillDelayInterval,
		ContentType: pr.ContentType, ResponseTopic: pr.ResponseTopic, CorrelationData: pr.CorrelationData,
		UserProperty: pr.UserProperty, SubIDs: pr.SubscriptionIdentifier,
	}
}

func (sp storedPub) publish() *Publish {
	return &Publish{Topic: sp.Topic, Payload: sp.Payload, QoS: sp.QoS, Retain: sp.Retain, PacketID: sp.PacketID, Properties: Properties{
		PayloadFormatIndicator: sp.PayloadFormat, MessageExpiryInterval: sp.MessageExpiry, WillDelayInterval: sp.WillDelay,
		ContentType: sp.ContentType, ResponseTopic: sp.ResponseTopic, CorrelationData: sp.CorrelationData,
		UserProperty: sp.UserProperty, SubscriptionIdentifier: sp.SubIDs,
	}}
}

// storeMsg is m as delivered with qos, retain and subIDs.
func storeMsg(m *message, qos byte, retain bool, subIDs []uint32) storedPub {
	p := &Publish{Topic: m.topic, Payload: m.payload, QoS: qos, Retain: retain, Properties: m.props}
	p.Properties.SubscriptionIdentifier = subIDs
	sp := storePub(p)
	if !m.expiry.IsZero() {
		e := m.expiry
		sp.Expires = &e
	}
	return sp
}

// delivery is the inverse of storeMsg.
func (sp storedPub) delivery() delivery {
	p := sp.publish()
	m := &message{topic: p.Topic, payload: p.Payload, qos: p.QoS, retain: p.Retain, props: p.Properties}
	m.props.SubscriptionIdentifier = nil
	if sp.Expires != nil {
		m.expiry = *sp.Expires
	}
	return delivery{m: m, qos: p.QoS, retain: p.Retain, subIDs: sp.SubIDs}
}

// touch marks the sessions and inflight buckets dirty; touchRetained the
// retained one. Both are safe under any lock.
func (b *Broker) touch()         { b.dirty.Store(true) }
func (b *Broker) touchRetained() { b.retainedDirty.Store(true) }

// storeLoop writes dirty buckets every storeDelay until Close, which writes
// the final snapshot itself. It runs in b.wg.
func (b *Broker) storeLoop() {
	defer b.wg.Done()
	t := time.NewTicker(storeDelay)
	defer t.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-t.C:
			if err := b.save(false); err != nil {
				b.log.Printf("mqtt: %v", err)
			}
		}
	}
}

// save snapshots the dirty buckets (all of them with force) under the
// broker locks, then writes them with no lock held. Only one save runs at a
// time: storeLoop's, or Close's once storeLoop has exited.
func (b *Broker) save(force bool) error {
	state := b.dirty.Swap(false) || force
	retained := b.retainedDirty.Swap(false) || force
	if !state && !retained {
		return nil
	}
	var sessions []storedSession
	var queues []storedQueue
	var msgs []storedPub
	now := time.Now()
	b.mu.Lock()
	b.routeMu.Lock()
	for _, s := range b.sessions {
		if !state {
			break // only the retained bucket is dirty
		}
		ss := storedSession{ID: s.id, Stamp: s.stamp, Expiry: s.expiry, Offline: s.offline}
		if s.will != nil {
			w := storePub(s.will)
			ss.Will = &w
		}
		for _, sub := range s.filters {
			ss.Subs = append(ss.Subs, storedSub{sub.opts, sub.id})
		}
		q := storedQueue{ID: s.id, Stamp: s.stamp}
		s.mu.Lock()
		ss.Username = s.who.username
		if s.conn != nil {
			ss.Offline = now
		}
		q.Seq, q.LastID = s.seq, s.lastID
		for _, f := range s.inflight {
			q.Inflight = append(q.Inflight, storedFlight{f.seq, f.released, storePub(f.pub)})
		}
		for _, d := range s.pending {
			q.Pending = append(q.Pending, storeMsg(d.m, d.qos, d.retain, d.subIDs))
		}
		for id, t := range s.inbound {
			if t.settled() { // else a crash would leave the id without the handler's work (R30)
				q.Inbound = append(q.Inbound, id)
			}
		}
		s.mu.Unlock()
		sessions = append(sessions, ss)
		queues = append(queues, q)
	}
	for topic, m := range b.retained {
		if !retained {
			break
		}
		if !strings.HasPrefix(topic, "$") && !m.expired() {
			msgs = append(msgs, storeMsg(m, m.qos, true, nil))
		}
	}
	b.routeMu.Unlock()
	b.mu.Unlock()

	dir := b.cfg.DataDir
	var errs []error
	if state {
		if err := errors.Join(writeBucket(dir, sessionsBucket, sessions), writeBucket(dir, inflightBucket, queues)); err != nil {
			b.touch() // retry next time
			errs = append(errs, err)
		}
	}
	if retained {
		if err := writeBucket(dir, retainedBucket, msgs); err != nil {
			b.touchRetained()
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// writeBucket replaces dir/name atomically: a temporary file in dir, synced,
// then renamed over the old one, and dir synced where supported.
func writeBucket[T any](dir, name string, items []T) error {
	data, err := json.Marshal(bucketFile[T]{storeVersion, items})
	if err != nil {
		return fmt.Errorf("DataDir: %s: %w", name, err)
	}
	f, err := os.CreateTemp(dir, name+".*.tmp")
	if err != nil {
		return fmt.Errorf("DataDir: %w", err)
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(f.Name(), filepath.Join(dir, name))
	}
	if err != nil {
		os.Remove(f.Name())
		return fmt.Errorf("DataDir: %w", err)
	}
	if d, err := os.Open(dir); err == nil { // makes the rename durable; not supported everywhere
		d.Sync()
		d.Close()
	}
	return nil
}

// readBucket returns the items of dir/name, none if it does not exist.
func readBucket[T any](dir, name string) ([]T, error) {
	path := filepath.Join(dir, name)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("mqtt: DataDir: %w", err)
	}
	var f bucketFile[T]
	if err := json.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("mqtt: DataDir: %s: %w", path, err)
	}
	if f.Version != storeVersion {
		return nil, fmt.Errorf("mqtt: DataDir: %s: unsupported version %d", path, f.Version)
	}
	return f.Items, nil
}

// load restores the buckets in DataDir, creating it if needed. The timers of
// the restored sessions, all offline, are armed by Start. Called by
// NewBroker before the broker is shared, so it takes no lock.
func (b *Broker) load() error {
	dir := b.cfg.DataDir
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("mqtt: DataDir: %w", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("mqtt: DataDir: %w", err)
	}
	for _, e := range entries { // left by a crash mid-write
		for _, name := range []string{sessionsBucket, inflightBucket, retainedBucket} {
			if strings.HasPrefix(e.Name(), name+".") && strings.HasSuffix(e.Name(), ".tmp") {
				os.Remove(filepath.Join(dir, e.Name()))
			}
		}
	}
	sessions, err := readBucket[storedSession](dir, sessionsBucket)
	if err != nil {
		return err
	}
	queues, err := readBucket[storedQueue](dir, inflightBucket)
	if err != nil {
		return err
	}
	retained, err := readBucket[storedPub](dir, retainedBucket)
	if err != nil {
		return err
	}
	corrupt := func(name, what string) error {
		return fmt.Errorf("mqtt: DataDir: %s: %s", filepath.Join(dir, name), what)
	}
	for _, ss := range sessions {
		switch {
		case ss.ID == "": // the in-process session's ID
			return corrupt(sessionsBucket, "session with an empty Client ID")
		case b.sessions[ss.ID] != nil:
			return corrupt(sessionsBucket, fmt.Sprintf("client %q stored twice", ss.ID))
		}
		s := &session{
			b: b, id: ss.ID, stamp: ss.Stamp, expiry: ss.Expiry, offline: ss.Offline, who: b.storedIdent(ss.ID, ss.Username),
			filters:  map[string]subscription{},
			inflight: map[uint16]*flight{},
			inbound:  map[uint16]*ackTicket{},
		}
		if ss.Will != nil {
			s.will = ss.Will.publish()
		}
		for _, sub := range ss.Subs {
			if !validTopicFilter(sub.Filter) || sub.MaximumQoS > 2 || sub.RetainHandling > 2 {
				return corrupt(sessionsBucket, fmt.Sprintf("client %q: invalid subscription %+v", ss.ID, sub.SubscribeFilter))
			}
			b.addSub(sub.Filter, subscription{s: s, opts: sub.SubscribeFilter, id: sub.ID})
		}
		b.sessions[s.id] = s
	}
	for _, q := range queues {
		s := b.sessions[q.ID]
		if s == nil || s.stamp != q.Stamp {
			continue // the buckets are written one after the other; the session bucket wins
		}
		s.seq, s.lastID = q.Seq, q.LastID
		for _, sf := range q.Inflight {
			p := sf.Pub.publish()
			if p.PacketID == 0 || p.QoS == 0 {
				return corrupt(inflightBucket, fmt.Sprintf("client %q: in-flight message without packet id or QoS", q.ID))
			}
			f := &flight{seq: sf.Seq, pub: p, released: sf.Released, size: sf.Pub.delivery().size()}
			s.inflight[p.PacketID] = f // reserves the id: newID skips it
			s.held += f.size
			s.seq = max(s.seq, f.seq)
		}
		for _, sp := range q.Pending {
			d := sp.delivery()
			s.pending = append(s.pending, d)
			s.held += d.size()
		}
		for _, id := range q.Inbound {
			s.inbound[id] = nil
		}
	}
	for _, sp := range retained {
		d := sp.delivery()
		if !d.m.expired() {
			b.retained[d.m.topic] = d.m
		}
	}
	return nil
}

// storedIdent is the ACL identity of a restored session. A username no
// longer in a ledger that alone decides (no Auth) gets no access at all.
func (b *Broker) storedIdent(id, username string) ident {
	who := ident{id: id, username: username}
	for i := range b.cfg.Users {
		if b.cfg.Users[i].Username == username {
			who.user = &b.cfg.Users[i]
			return who
		}
	}
	if len(b.cfg.Users) > 0 && b.cfg.Auth == nil {
		who.user = &User{Rules: []ACLRule{{Filter: "#"}}} // matches everything, grants nothing
	}
	return who
}
