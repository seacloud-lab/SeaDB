package fdb

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/seafileltd/sea-db/storage/kv/driver"
	"github.com/seafileltd/sea-db/utils"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

const (
	rangeChunkSize int64 = 1 << 20 // 1 MB
	batchSize      int   = 100
)

func (base *KVBase) Get(key []byte) ([]byte, bool, error) {
	rtx, err := base.newRTX()
	if err != nil {
		return nil, false, err
	}
	defer rtx.Close()

	return rtx.Get(key)
}

func (base *KVBase) Set(key, val []byte) error {
	wtx, err := base.newWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	wtx.Set(key, val)

	err = wtx.Commit()
	if err != nil {
		return err
	}
	return nil
}

func (base *KVBase) Delete(key []byte) error {
	wtx, err := base.newWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	wtx.Delete(key)

	err = wtx.Commit()
	if err != nil {
		return err
	}
	return nil
}

// Add performs an addition of little-endian integers.
func (base *KVBase) Add(key []byte, num int64) error {
	wtx, err := base.newWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	wtx.Add(key, num)

	err = wtx.Commit()
	if err != nil {
		return err
	}
	return nil
}

type Scanner interface {
	getRange(fdb.KeyConvertible, fdb.KeyConvertible, bool, int) ([]fdb.KeyValue, error)
	getRangeSplitPoints(fdb.KeyConvertible, fdb.KeyConvertible, int64) ([]fdb.Key, error)
}

// Scan returns an iterator that scans data incrementally.
// For example, the database with following keys:
//
//	"a/1" -> "1"
//	"a/2" -> "2"
//	"a/21" -> "3"
//	"a/3" -> "4"
//	"b/1" -> "5"
//
// Scan(nil, nil, false) yields: [("a/1", "1"), ("a/2", "2"), ("a/21", "3"), ("a/3", "4"), ("b/1", "5")]
// Scan(nil, nil, true) yields: [("b/1", "5"), ("a/3", "4"), ("a/21", "3"), ("a/2", "2"), ("a/1", "1")]
// Scan("a/", nil, false) yields: [("a/1", "1"), ("a/2", "2"), ("a/21", "3"), ("a/3", "4")]
// Scan("a/", "a/2", false) yields: [("a/2", "2"), ("a/21", "3"), ("a/3", "4")]
// Scan("a/", "a/2", true) yields: [("a/21", "3"), ("a/2", "2"), ("a/1", "1")]
// Scan(nil, "a/3", false) yields: [("a/3", "4"), ("b/1", "5")]
//
// The start key must match the prefix if it is not nil. It is recommended to
// use the prefix to limit the scan range for better performance.
func (base *KVBase) Scan(scanner Scanner, prefix []byte, start []byte, reverse bool) utils.Iter2[[]byte, []byte] {
	return utils.NewIter2(func(yield func([]byte, []byte) bool) error {
		r, err := fdb.PrefixRange(base.makeDataKey(prefix))
		if err != nil {
			return fmt.Errorf("failed to create prefix range: %w", err)
		}
		if start != nil {
			if !bytes.HasPrefix(start, prefix) {
				return fmt.Errorf("start key (%#v) must match the prefix (%#v)", string(start), string(prefix))
			}

			if !reverse {
				r.Begin = fdb.Key(base.makeDataKey(start))
			} else {
				// In reverse scan, the end key is exclusive, so we need to
				// increase it to include the start key.
				key, err := fdb.Strinc(base.makeDataKey(start))
				if err != nil {
					return fmt.Errorf("failed to increase key: %w", err)
				}
				r.End = fdb.Key(key)
			}
		}

		// First, we do a small range read to see if the range is small enough.
		items, err := scanner.getRange(r.Begin, r.End, reverse, 128)
		if err != nil {
			return fmt.Errorf("failed to get fdb range: %w", err)
		}
		for _, item := range items {
			k := base.trimDataKey(item.Key)
			v := item.Value
			if !yield(k, v) {
				return nil
			}
		}
		if len(items) < 128 {
			return nil
		}

		if !reverse {
			key := bytes.Clone(items[len(items)-1].Key)
			key = append(key, '\x00')
			r.Begin = fdb.Key(key)
		} else {
			r.End = items[len(items)-1].Key
		}

		// Next, we do a medium range read to see if the range is medium size.
		items, err = scanner.getRange(r.Begin, r.End, reverse, 1024)
		if err != nil {
			return fmt.Errorf("failed to get fdb range: %w", err)
		}
		for _, item := range items {
			k := base.trimDataKey(item.Key)
			v := item.Value
			if !yield(k, v) {
				return nil
			}
		}
		if len(items) < 1024 {
			return nil
		}

		if !reverse {
			key := bytes.Clone(items[len(items)-1].Key)
			key = append(key, '\x00')
			r.Begin = fdb.Key(key)
		} else {
			r.End = items[len(items)-1].Key
		}

		// The range is large, we need to split it into chunks. Each chunk is
		// large enough (1MB) to reduce the number of range reads.
		keys, err := scanner.getRangeSplitPoints(r.Begin, r.End, rangeChunkSize)
		if err != nil {
			return fmt.Errorf("failed to get range split points: %w", err)
		}
		if !reverse {
			for i := 0; i < len(keys)-1; i++ {
				items, err := scanner.getRange(keys[i], keys[i+1], reverse, 0)
				if err != nil {
					return fmt.Errorf("failed to get fdb range: %w", err)
				}
				for _, item := range items {
					k := base.trimDataKey(item.Key)
					v := item.Value
					if !yield(k, v) {
						return nil
					}
				}
			}
		} else {
			for i := len(keys) - 2; i >= 0; i-- {
				items, err := scanner.getRange(keys[i], keys[i+1], reverse, 0)
				if err != nil {
					return fmt.Errorf("failed to get fdb range: %w", err)
				}
				for _, item := range items {
					k := base.trimDataKey(item.Key)
					v := item.Value
					if !yield(k, v) {
						return nil
					}
				}
			}
		}

		return nil
	})
}

// Batch allows to set or delete unlimited number of keys. It
// automatically flushes the changes to the database when the number of keys
// reaches a certain threshold (batchSize) or when Flush() is called.
type Batch struct {
	base *KVBase

	keys [][]byte
	vals [][]byte
	sync []int

	err error
}

func (base *KVBase) NewBatch() driver.Batch {
	return base.newBatch()
}

func (base *KVBase) newBatch() *Batch {
	return &Batch{base: base}
}

func (batch *Batch) Close() {
	// do nothing
}

func (batch *Batch) Set(key, val []byte) {
	// We use nil values to distinguish between a set and a delete operation.
	// So we always convert nil values to empty byte slices in set operations.
	if val == nil {
		val = []byte{}
	}
	batch.keys = append(batch.keys, key)
	batch.vals = append(batch.vals, val)
	batch.err = batch.flush(false)
}

func (batch *Batch) Delete(key []byte) {
	batch.keys = append(batch.keys, key)
	batch.vals = append(batch.vals, nil)
	batch.err = batch.flush(false)
}

func (batch *Batch) Commit() error {
	return batch.flush(true)
}

func (batch *Batch) flush(force bool) error {
	if !force && len(batch.keys) < batchSize {
		return batch.err
	}
	if batch.err != nil {
		return batch.err
	}

	n := len(batch.keys)
	if !force && len(batch.sync) != 0 {
		n = batch.sync[len(batch.sync)-1]
	}

	wtx, err := batch.base.newWTX()
	if err != nil {
		batch.err = err
		return err
	}
	defer wtx.Close()

	for i, key := range batch.keys[:n] {
		key = batch.base.makeDataKey(key)
		if batch.vals[i] != nil {
			wtx.set(fdb.Key(key), batch.vals[i])
		} else {
			wtx.clear(fdb.Key(key))
		}
	}

	err = wtx.Commit()
	if err != nil {
		batch.err = err
		return err
	}

	batch.keys = batch.keys[n:]
	batch.vals = batch.vals[n:]
	batch.sync = nil

	return nil
}

func (batch *Batch) Error() error {
	return batch.err
}

// Sequence is a utility to generate unique sequential numbers.
type Sequence struct {
	base *KVBase
	key  []byte

	curr uint64
}

func (base *KVBase) NewSequence(key []byte) (driver.Sequence, error) {
	seq := &Sequence{
		base: base,
		key:  key,
	}

	err := seq.acquire()
	if err != nil {
		return nil, err
	}
	return seq, nil
}

func (seq *Sequence) acquire() error {
	rtx, err := seq.base.newRTX()
	if err != nil {
		return err
	}
	defer rtx.Close()

	val, found, err := rtx.Get(seq.key)
	if err != nil {
		return fmt.Errorf("failed to get fdb key %#v: %w", string(seq.key), err)
	} else if !found {
		return nil
	}

	if len(val) != 8 {
		return fmt.Errorf("sequence key %#v has invalid value", string(seq.key))
	}
	seq.curr = binary.LittleEndian.Uint64(val)

	return nil
}

func (seq *Sequence) Next() (uint64, error) {
	err := seq.base.Add(seq.key, 1)
	if err != nil {
		return 0, err
	}
	seq.curr++

	return seq.curr, nil
}
