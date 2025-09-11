package fkv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/seafileltd/sea-db/utils"
)

const (
	rangeChunkSize int64 = 1 << 20 // 1 MB
	rangeLimit     int   = 100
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

type Iterator struct {
	fkv     *FKV
	tx      Txn
	key     []byte
	reverse bool

	keys [][]byte
	vals [][]byte
	more bool
}

func (fkv *FKV) NewIterator(reverse bool, tx Txn) (*Iterator, error) {
	it := &Iterator{
		fkv:     fkv,
		tx:      tx,
		reverse: reverse,
	}
	return it, nil
}

// Close is a no-op (kept for telemetry/testing)
func (it *Iterator) Close() {
	// do nothing
}

// Seek sets the iterator to the first item with a key greater or equal to the
// given key (if reverse is false), or the first item with a key less to the
// given key (if reverse is true).
func (it *Iterator) Seek(key []byte) {
	if key != nil {
		it.key = key
	}
	it.prefetch()
}

func (it *Iterator) Valid() bool {
	return len(it.keys) > 0
}

// ValidForPrefix checks if the first key in the iterator has a prefix that
// matches the given prefix. This is useful for iterators that are expected to
// return keys with a specific prefix.
func (it *Iterator) ValidForPrefix(prefix []byte) bool {
	if len(it.keys) == 0 {
		return false
	}
	return bytes.HasPrefix(it.keys[0], prefix)
}

func (it *Iterator) Next() {
	if len(it.keys) > 0 {
		it.keys = it.keys[1:]
		it.vals = it.vals[1:]
	}
	if len(it.keys) == 0 && it.more {
		it.prefetch()
	}
}

// Item returns the current item in the iterator. It is only valid if
// Valid() or ValidForPrefix() is true and before calling Next().
func (it *Iterator) Item() IteratorItem {
	if len(it.keys) > 0 {
		return IteratorItem{it: it}
	}
	return IteratorItem{}
}

func (it *Iterator) prefetch() {
	var (
		begin []byte
		end   []byte
		err   error
	)
	if !it.reverse {
		begin = it.fkv.makeDataKey(it.key)
		// The end key is set to the smallest key out of data key space. It
		// acts as an exclusive end, and not garranteed to be exist.
		end, err = fdb.Strinc(it.fkv.makeDataKey(nil))
		if err != nil {
			return
		}
	} else {
		begin = it.fkv.makeDataKey(nil)
		end = it.fkv.makeDataKey(it.key)
	}
	items, err := it.tx.getRange(fdb.Key(begin), fdb.Key(end), it.reverse, rangeLimit)
	if err != nil {
		return
	}

	it.keys = nil
	it.vals = nil
	for _, item := range items {
		key := it.fkv.trimDataKey(item.Key)
		it.keys = append(it.keys, key)
		it.vals = append(it.vals, item.Value)
	}

	if len(it.keys) == rangeLimit {
		it.more = true
		it.key = it.keys[len(it.keys)-1]
		if !it.reverse {
			// The key is set to the smallest key that is greater than the last
			// fetched key. It acts as an inclusive start key for the next
			// fetch, and not garranteed to be exist.
			it.key = append(it.key, '\x00')
		}
	} else {
		it.more = false
	}
}

type IteratorItem struct {
	it *Iterator
}

func (item IteratorItem) Key() []byte {
	return item.it.keys[0]
}

func (item IteratorItem) KeyCopy(buf []byte) []byte {
	if buf == nil {
		return item.it.keys[0]
	}
	return append(buf, item.it.keys[0]...)
}

func (item IteratorItem) ValueCopy(buf []byte) ([]byte, error) {
	if buf == nil {
		return item.it.vals[0], nil
	}
	return append(buf, item.it.vals[0]...), nil
}

func (fkv *FKV) ScanPrefix(prefix []byte, reverse bool, tx Txn) *utils.Iter2[[]byte, []byte] {
	return utils.NewIter2(func(yield func([]byte, []byte) bool) error {
		key := fkv.makeDataKey(prefix)
		keys, err := tx.getRangeSplitPoints(fdb.Key(key), rangeChunkSize)
		if err != nil {
			return fmt.Errorf("failed to get range split points: %w", err)
		}
		if !reverse {
			for i := 0; i < len(keys)-1; i++ {
				items, err := tx.getRange(keys[i], keys[i+1], reverse, 0)
				if err != nil {
					return fmt.Errorf("failed to get range: %w", err)
				}
				for _, item := range items {
					key := fkv.trimDataKey(item.Key)
					val := item.Value
					if !yield(key, val) {
						return nil
					}
				}
			}
		} else {
			for i := len(keys) - 2; i >= 0; i-- {
				items, err := tx.getRange(keys[i], keys[i+1], reverse, 0)
				if err != nil {
					return fmt.Errorf("failed to get range: %w", err)
				}
				for _, item := range items {
					key := fkv.trimDataKey(item.Key)
					val := item.Value
					if !yield(key, val) {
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
	stop uint64
}

func (fkv *FKV) NewSequence(key []byte) (*Sequence, error) {
	seq := &Sequence{
		fkv: fkv,
		key: key,
	}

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

func (seq *Sequence) acquire() (bool, error) {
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

func (seq *Sequence) Release() {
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

func (seq *Sequence) Next() (uint64, error) {
	seq.curr++

	if seq.curr != seq.stop {
		return seq.curr, nil
	}

	for range 10 {
		ok, err := seq.acquire()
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
