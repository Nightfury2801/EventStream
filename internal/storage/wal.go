package storage

import (
	"bytes"
	"encoding/binary"
	"errors"

	bolt "go.etcd.io/bbolt"
)

var (
	topicMetaBucket = []byte("_topics") // lastOffset per topic
	groupMetaBucket = []byte("_groups") // consumer-group committed offsets

	ErrNotFound = errors.New("not found")
)

type WAL struct{ db *bolt.DB }

func Open(path string) (*WAL, error) {
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		return nil, err
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		if _, e := tx.CreateBucketIfNotExists(topicMetaBucket); e != nil {
			return e
		}
		if _, e := tx.CreateBucketIfNotExists(groupMetaBucket); e != nil {
			return e
		}
		return nil
	}); err != nil {
		db.Close()
		return nil, err
	}
	return &WAL{db: db}, nil
}

func (w *WAL) Close() error { return w.db.Close() }

func u64(b []byte) uint64 { return binary.BigEndian.Uint64(b) }
func b64(v uint64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, v)
	return buf
}

func (w *WAL) ensureTopic(tx *bolt.Tx, topic string) (*bolt.Bucket, *bolt.Bucket, error) {
	tb, err := tx.CreateBucketIfNotExists([]byte(topic))
	if err != nil {
		return nil, nil, err
	}
	mb := tx.Bucket(topicMetaBucket)
	return tb, mb, nil
}

// Append adds a payload to topic and returns the new offset.
func (w *WAL) Append(topic string, payload []byte) (uint64, error) {
	var off uint64
	err := w.db.Update(func(tx *bolt.Tx) error {
		tb, mb, err := w.ensureTopic(tx, topic)
		if err != nil {
			return err
		}
		lastKey := append([]byte("last:"), []byte(topic)...)
		last := mb.Get(lastKey)
		next := uint64(1)
		if last != nil && len(last) == 8 {
			next = u64(last) + 1
		}
		if err := tb.Put(b64(next), payload); err != nil {
			return err
		}
		if err := mb.Put(lastKey, b64(next)); err != nil {
			return err
		}
		off = next
		return nil
	})
	return off, err
}

// Iterate returns a channel of (key,value) for keys > fromOffset.
func (w *WAL) Iterate(topic string, fromOffset uint64) (<-chan [2][]byte, func(), error) {
	out := make(chan [2][]byte, 64)
	cancelled := false
	cancel := func() { cancelled = true }

	go func() {
		defer close(out)
		_ = w.db.View(func(tx *bolt.Tx) error {
			tb := tx.Bucket([]byte(topic))
			if tb == nil {
				return nil
			}
			c := tb.Cursor()
			startKey := b64(fromOffset + 1)
			for k, v := c.Seek(startKey); k != nil && !cancelled; k, v = c.Next() {
				kk := append([]byte(nil), k...)
				vv := append([]byte(nil), v...)
				out <- [2][]byte{kk, vv}
			}
			return nil
		})
	}()

	return out, cancel, nil
}

// LastOffset returns last committed offset (0 if none).
func (w *WAL) LastOffset(topic string) (uint64, error) {
	var res uint64
	err := w.db.View(func(tx *bolt.Tx) error {
		tb := tx.Bucket([]byte(topic))
		if tb == nil {
			res = 0
			return nil
		}
		k, _ := tb.Cursor().Last()
		if k == nil {
			res = 0
			return nil
		}
		res = u64(k)
		return nil
	})
	return res, err
}

// ReadOne reads a single message by offset.
func (w *WAL) ReadOne(topic string, offset uint64) ([]byte, error) {
	var val []byte
	err := w.db.View(func(tx *bolt.Tx) error {
		tb := tx.Bucket([]byte(topic))
		if tb == nil {
			return ErrNotFound
		}
		v := tb.Get(b64(offset))
		if v == nil {
			return ErrNotFound
		}
		val = append([]byte(nil), v...)
		return nil
	})
	return val, err
}

// --- Consumer group offset helpers ---

func groupKey(topic, group string) []byte {
	var buf bytes.Buffer
	buf.WriteString(topic)
	buf.WriteByte(':')
	buf.WriteString(group)
	return buf.Bytes()
}

func (w *WAL) GetGroupOffset(topic, group string) (uint64, error) {
	var off uint64
	err := w.db.View(func(tx *bolt.Tx) error {
		gb := tx.Bucket(groupMetaBucket)
		if gb == nil {
			off = 0
			return nil
		}
		if v := gb.Get(groupKey(topic, group)); v != nil && len(v) == 8 {
			off = u64(v)
		}
		return nil
	})
	return off, err
}

func (w *WAL) SetGroupOffset(topic, group string, offset uint64) error {
	return w.db.Update(func(tx *bolt.Tx) error {
		gb := tx.Bucket(groupMetaBucket)
		if gb == nil {
			var e error
			gb, e = tx.CreateBucketIfNotExists(groupMetaBucket)
			if e != nil {
				return e
			}
		}
		return gb.Put(groupKey(topic, group), b64(offset))
	})
}
