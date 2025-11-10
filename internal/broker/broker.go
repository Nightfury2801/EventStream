package broker

import (
	"context"
	"sync"
	"time"

	"eventstream/internal/storage"
)

type Message struct {
	Topic  string
	Offset uint64
	Data   []byte
}

//
// ------------------- SIMPLE PUB/SUB SUBSCRIBER -------------------
//

type subscriber struct {
	ch   chan Message
	done chan struct{}
}

//
// ------------------- CONSUMER GROUP SUBSCRIBER -------------------
//

type groupConsumer struct {
	ch   chan Message
	done chan struct{}
}

//
// ----------------------- INFLIGHT TRACKING -----------------------
//

type inflightMsg struct {
	payload []byte
	attempt int
	timer   *time.Timer
}

//
// --------------------------- BROKER -----------------------------
//

type Broker struct {
	wal *storage.WAL

	// simple pub/sub
	subMu      sync.RWMutex
	subscribers map[string]map[*subscriber]struct{}

	// consumer groups
	grpMu     sync.Mutex
	groupSubs map[string][]*groupConsumer

	// inflight retry tracking
	ifMu     sync.Mutex
	inflight map[string]map[uint64]*inflightMsg

	ackTimeout time.Duration
	maxRetries int
}

func New(wal *storage.WAL) *Broker {
	return &Broker{
		wal:         wal,
		subscribers: make(map[string]map[*subscriber]struct{}),
		groupSubs:   make(map[string][]*groupConsumer),
		inflight:    make(map[string]map[uint64]*inflightMsg),
		ackTimeout:  5 * time.Second,
		maxRetries:  5,
	}
}

func groupKey(topic, group string) string { return topic + "|" + group }

//
// ----------------------------- PUBLISH ---------------------------
//

func (b *Broker) Publish(topic string, payload []byte) (uint64, error) {
	offset, err := b.wal.Append(topic, payload)
	if err != nil {
		return 0, err
	}

	// send to simple subscribers
	b.subMu.RLock()
	if subs, ok := b.subscribers[topic]; ok {
		for sub := range subs {
			select {
			case sub.ch <- Message{Topic: topic, Offset: offset, Data: payload}:
			default:
			}
		}
	}
	b.subMu.RUnlock()

	return offset, nil
}

//
// ----------------------------- SUBSCRIBE -------------------------
// Simple pub/sub replay (NOT load balanced)
//

func (b *Broker) Subscribe(ctx context.Context, topic string, fromOffset uint64) (<-chan Message, func(), error) {
	sub := &subscriber{
		ch:   make(chan Message, 128),
		done: make(chan struct{}),
	}

	// register
	b.subMu.Lock()
	if _, ok := b.subscribers[topic]; !ok {
		b.subscribers[topic] = make(map[*subscriber]struct{})
	}
	b.subscribers[topic][sub] = struct{}{}
	b.subMu.Unlock()

	// replay backlog
	go func() {
		iter, cancel, _ := b.wal.Iterate(topic, fromOffset)
		defer cancel()

		for pair := range iter {
			select {
			case <-ctx.Done():
				return
			case <-sub.done:
				return
			case sub.ch <- Message{
				Topic:  topic,
				Offset: bytesToU64(pair[0]),
				Data:   pair[1],
			}:
			}
		}
	}()

	cleanup := func() {
		b.subMu.Lock()
		delete(b.subscribers[topic], sub)
		if len(b.subscribers[topic]) == 0 {
			delete(b.subscribers, topic)
		}
		b.subMu.Unlock()

		close(sub.done)
		close(sub.ch)
	}

	return sub.ch, cleanup, nil
}

//
// -------------------------- SUBSCRIBE GROUP ----------------------
// Load-balanced (round-robin) consumer group
//

func (b *Broker) SubscribeGroup(ctx context.Context, topic, group string) (<-chan Message, func(), error) {
	gk := groupKey(topic, group)

	c := &groupConsumer{
		ch:   make(chan Message, 128),
		done: make(chan struct{}),
	}

	b.grpMu.Lock()
	b.groupSubs[gk] = append(b.groupSubs[gk], c)

	// If this is the first consumer → start dispatcher
	if len(b.groupSubs[gk]) == 1 {
		go b.dispatchLoop(topic, group)
	}
	b.grpMu.Unlock()

	cleanup := func() {
		b.grpMu.Lock()
		subs := b.groupSubs[gk]
		for i := range subs {
			if subs[i] == c {
				b.groupSubs[gk] = append(subs[:i], subs[i+1:]...)
				break
			}
		}
		close(c.done)
		close(c.ch)
		b.grpMu.Unlock()
	}

	return c.ch, cleanup, nil
}

//
// -------------------------- DISPATCH LOOP ------------------------
// Reads WAL once → distributes messages round-robin across consumers
//

func (b *Broker) dispatchLoop(topic, group string) {
	gk := groupKey(topic, group)

	committed, _ := b.wal.GetGroupOffset(topic, group)
	offset := committed + 1

	for {
		// load subscribers
		b.grpMu.Lock()
		subs := b.groupSubs[gk]
		if len(subs) == 0 {
			b.grpMu.Unlock()
			return // stop dispatcher if group empty
		}
		b.grpMu.Unlock()

		// read message
		payload, err := b.wal.ReadOne(topic, offset)
		if err != nil {
			time.Sleep(200 * time.Millisecond)
			continue
		}

		// track inflight for retry + ack enforcement
		b.trackInflight(topic, group, offset, payload)

		// round robin index
		b.grpMu.Lock()
		subs = b.groupSubs[gk]
		idx := int(offset) % len(subs)
		select {
		case subs[idx].ch <- Message{Topic: topic, Offset: offset, Data: payload}:
		default:
		}
		b.grpMu.Unlock()

		offset++
	}
}

//
// ------------------------ INFLIGHT + RETRY -----------------------
//

func (b *Broker) trackInflight(topic, group string, offset uint64, payload []byte) {
	key := groupKey(topic, group)

	b.ifMu.Lock()
	defer b.ifMu.Unlock()

	if _, ok := b.inflight[key]; !ok {
		b.inflight[key] = make(map[uint64]*inflightMsg)
	}

	entry := &inflightMsg{
		payload: append([]byte(nil), payload...),
		attempt: 1,
	}

	entry.timer = time.AfterFunc(b.ackTimeout, func() {
		b.onAckTimeout(topic, group, offset)
	})

	b.inflight[key][offset] = entry
}

func (b *Broker) onAckTimeout(topic, group string, offset uint64) {
	key := groupKey(topic, group)

	b.ifMu.Lock()
	entry, ok := b.inflight[key][offset]
	if !ok {
		b.ifMu.Unlock()
		return
	}

	entry.attempt++
	attempt := entry.attempt
	payload := append([]byte(nil), entry.payload...)
	b.ifMu.Unlock()

	// move to DLQ
	if attempt > b.maxRetries {
		_, _ = b.Publish(topic+".DLQ", payload)
		_ = b.wal.SetGroupOffset(topic, group, offset)
		b.ifMu.Lock()
		delete(b.inflight[key], offset)
		b.ifMu.Unlock()
		return
	}

	// retry again later
	b.ifMu.Lock()
	entry.timer = time.AfterFunc(b.ackTimeout, func() { b.onAckTimeout(topic, group, offset) })
	b.ifMu.Unlock()
}

//
// ------------------------------ ACK ------------------------------
//

func (b *Broker) Ack(topic, group string, offset uint64) error {
	key := groupKey(topic, group)

	b.ifMu.Lock()
	if m := b.inflight[key]; m != nil {
		if e, ok := m[offset]; ok {
			if e.timer != nil {
				e.timer.Stop()
			}
			delete(m, offset)
		}
	}
	b.ifMu.Unlock()

	current, err := b.wal.GetGroupOffset(topic, group)
	if err != nil {
		return err
	}

	if offset > current {
		return b.wal.SetGroupOffset(topic, group, offset)
	}
	return nil
}

//
// ---------------------------- HELPERS ---------------------------
//

func bytesToU64(b []byte) uint64 {
	var v uint64
	for _, x := range b {
		v = (v << 8) | uint64(x)
	}
	return v
}
