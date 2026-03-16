package fkv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/seafileltd/sea-db/utils"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

const (
	rangeChunkSize int64 = 1 << 20 // 1 MB
	batchSize      int   = 100
)

var (
	ErrKeyNotFound error = errors.New("key not found")
)

func (fkv *FKV) Get(key []byte) ([]byte, error) {
	rtx, err := fkv.NewRTX()
	if err != nil {
		return nil, err
	}
	defer rtx.Close()

	val, err := rtx.Get(key)
	if err != nil {
		return nil, err
	}
	return val, nil
}

func (fkv *FKV) Set(key, val []byte) error {
	wtx, err := fkv.NewWTX()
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

func (fkv *FKV) Delete(key []byte) error {
	wtx, err := fkv.NewWTX()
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
func (fkv *FKV) Add(key, val []byte) error {
	wtx, err := fkv.NewWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	wtx.Add(key, val)

	err = wtx.Commit()
	if err != nil {
		return err
	}
	return nil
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
func (fkv *FKV) Scan(prefix []byte, start []byte, reverse bool, tx Txn) *utils.Iter2[[]byte, []byte] {
	return utils.NewIter2(func(yield func([]byte, []byte) bool) error {
		r, err := fdb.PrefixRange(fkv.makeDataKey(prefix))
		if err != nil {
			return fmt.Errorf("failed to create prefix range: %w", err)
		}
		if start != nil {
			if !bytes.HasPrefix(start, prefix) {
				return fmt.Errorf("start key (%#v) must match the prefix (%#v)", string(start), string(prefix))
			}

			if !reverse {
				r.Begin = fdb.Key(fkv.makeDataKey(start))
			} else {
				// In reverse scan, the end key is exclusive, so we need to
				// increase it to include the start key.
				key, err := fdb.Strinc(fkv.makeDataKey(start))
				if err != nil {
					return fmt.Errorf("failed to increase key: %w", err)
				}
				r.End = fdb.Key(key)
			}
		}

		// First, we do a small range read to see if the range is small enough.
		items, err := tx.getRange(r.Begin, r.End, reverse, 128)
		if err != nil {
			return fmt.Errorf("failed to get fdb range: %w", err)
		}
		for _, item := range items {
			k := fkv.trimDataKey(item.Key)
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
		items, err = tx.getRange(r.Begin, r.End, reverse, 1024)
		if err != nil {
			return fmt.Errorf("failed to get fdb range: %w", err)
		}
		for _, item := range items {
			k := fkv.trimDataKey(item.Key)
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
		keys, err := tx.getRangeSplitPoints(r.Begin, r.End, rangeChunkSize)
		if err != nil {
			return fmt.Errorf("failed to get range split points: %w", err)
		}
		if !reverse {
			for i := 0; i < len(keys)-1; i++ {
				items, err := tx.getRange(keys[i], keys[i+1], reverse, 0)
				if err != nil {
					return fmt.Errorf("failed to get fdb range: %w", err)
				}
				for _, item := range items {
					k := fkv.trimDataKey(item.Key)
					v := item.Value
					if !yield(k, v) {
						return nil
					}
				}
			}
		} else {
			for i := len(keys) - 2; i >= 0; i-- {
				items, err := tx.getRange(keys[i], keys[i+1], reverse, 0)
				if err != nil {
					return fmt.Errorf("failed to get fdb range: %w", err)
				}
				for _, item := range items {
					k := fkv.trimDataKey(item.Key)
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

// BatchWriter allows to set or delete unlimited number of keys. It
// automatically flushes the changes to the database when the number of keys
// reaches a certain threshold (batchSize) or when Flush() is called.
type BatchWriter struct {
	fkv *FKV

	keys [][]byte
	vals [][]byte
	sync []int

	err error
}

func (fkv *FKV) NewBatchWriter() *BatchWriter {
	bw := &BatchWriter{
		fkv: fkv,
	}
	return bw
}

func (bw *BatchWriter) Set(key, val []byte) {
	// We use nil values to distinguish between a set and a delete operation.
	// So we always convert nil values to empty byte slices in set operations.
	if val == nil {
		val = []byte{}
	}
	bw.keys = append(bw.keys, key)
	bw.vals = append(bw.vals, val)
	bw.err = bw.flush(false)
}

func (bw *BatchWriter) Delete(key []byte) {
	bw.keys = append(bw.keys, key)
	bw.vals = append(bw.vals, nil)
	bw.err = bw.flush(false)
}

// SetSyncPoint marks a point in the batch where the changes can be flushed
// independently. This is useful for large batches where you want to ensure
// that some changes are persisted atomically, even if the batch is not fully
// flushed.
func (bw *BatchWriter) SetSyncPoint() {
	bw.sync = append(bw.sync, len(bw.keys))
}

func (bw *BatchWriter) BufferedSyncPoints() int {
	return len(bw.sync)
}

func (bw *BatchWriter) Error() error {
	return bw.err
}

func (bw *BatchWriter) Flush() error {
	return bw.flush(true)
}

func (bw *BatchWriter) flush(force bool) error {
	if !force && len(bw.keys) < batchSize {
		return bw.err
	}
	if bw.err != nil {
		return bw.err
	}

	n := len(bw.keys)
	if !force && len(bw.sync) != 0 {
		n = bw.sync[len(bw.sync)-1]
	}

	wtx, err := bw.fkv.NewWTX()
	if err != nil {
		bw.err = err
		return err
	}
	defer wtx.Close()

	for i, key := range bw.keys[:n] {
		key = bw.fkv.makeDataKey(key)
		if bw.vals[i] != nil {
			wtx.set(fdb.Key(key), bw.vals[i])
		} else {
			wtx.clear(fdb.Key(key))
		}
	}

	err = wtx.Commit()
	if err != nil {
		bw.err = err
		return err
	}

	bw.keys = bw.keys[n:]
	bw.vals = bw.vals[n:]
	bw.sync = nil

	return nil
}

// Sequence is a utility to generate unique sequential numbers.
type Sequence struct {
	fkv *FKV
	key []byte

	curr uint64

	// When atomic is true, the sequential numbers are generated atomically;
	// otherwise, 100 sequential numbers are generated in advance.
	atomic bool
	stop   uint64
}

func (fkv *FKV) NewSequence(key []byte, atomic bool) (*Sequence, error) {
	seq := &Sequence{
		fkv:    fkv,
		key:    key,
		atomic: atomic,
	}

	if atomic {
		_, err := seq.acquire()
		if err != nil {
			return nil, err
		}
		return seq, nil
	} else {
		for range 10 {
			ok, err := seq.acquire()
			if err != nil {
				return nil, err
			} else if !ok {
				continue
			}

			return seq, nil
		}
		return nil, fmt.Errorf("reached max attempts to acquire sequence")
	}
}

func (seq *Sequence) acquire() (bool, error) {
	if seq.atomic {
		return seq.acquireAtomic()
	} else {
		return seq.acquireNoAtomic()
	}
}

func (seq *Sequence) acquireAtomic() (bool, error) {
	rtx, err := seq.fkv.NewRTX()
	if err != nil {
		return false, err
	}
	defer rtx.Close()

	val, err := rtx.Get(seq.key)
	if errors.Is(err, ErrKeyNotFound) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to get fdb key %#v: %w", string(seq.key), err)
	}
	if val != nil && len(val) != 8 {

		return false, fmt.Errorf("sequence key %#v has invalid value", string(seq.key))
	}

	if val != nil {
		seq.curr = binary.LittleEndian.Uint64(val)
	}

	return true, nil
}

func (seq *Sequence) acquireNoAtomic() (bool, error) {
	const bandwidth uint64 = 100

	wtx, err := seq.fkv.NewWTX()
	if err != nil {
		return false, err
	}
	defer wtx.Close()

	key := seq.fkv.makeDataKey(seq.key)
	val, err := wtx.get(fdb.Key(key))
	if err != nil {
		return false, fmt.Errorf("failed to get fdb key %#v: %w", string(key), err)
	}
	if val != nil && len(val) != 8 {
		return false, fmt.Errorf("sequence key %#v has invalid value", string(key))
	}

	if val != nil {
		seq.curr = binary.LittleEndian.Uint64(val)
	}
	seq.stop = seq.curr + bandwidth + 1

	val = binary.LittleEndian.AppendUint64(nil, seq.stop-1)
	wtx.set(fdb.Key(key), val)

	err = wtx.Commit()
	if IsTxConflict(err) {
		return false, nil
	} else if err != nil {
		return false, err
	}

	return true, nil
}

func (seq *Sequence) Next() (uint64, error) {
	if seq.atomic {
		value := make([]byte, 8)
		binary.LittleEndian.PutUint64(value, uint64(1))

		err := seq.fkv.Add(seq.key, value)
		if err != nil {
			return 0, err
		}
		seq.curr++

		return seq.curr, nil
	} else {
		seq.curr++

		if seq.curr != seq.stop {
			return seq.curr, nil
		}

		for range 10 {
			ok, err := seq.acquireNoAtomic()
			if err != nil {
				return 0, err
			} else if !ok {
				continue
			}

			seq.curr++

			return seq.curr, nil
		}

		return 0, fmt.Errorf("reached max attempts to acquire sequence")
	}
}

func (seq *Sequence) Release() {
	if seq.atomic {
		return
	}

	wtx, err := seq.fkv.NewWTX()
	if err != nil {
		return
	}
	defer wtx.Close()

	key := seq.fkv.makeDataKey(seq.key)
	val, err := wtx.get(fdb.Key(key))
	if err != nil {
		return
	}

	num := binary.LittleEndian.Uint64(val)
	if num != seq.stop-1 {
		return
	}
	if num == seq.curr {
		return
	}

	val = binary.LittleEndian.AppendUint64(nil, seq.curr)
	wtx.set(fdb.Key(key), val)

	err = wtx.Commit()
	if err != nil {
		return
	}

	seq.stop = seq.curr + 1
}
