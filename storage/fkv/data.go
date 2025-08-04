package fkv

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/dgraph-io/badger/v3"
	"github.com/seafileltd/sea-db/storage/db"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

const (
	prefetchSize int = 100
	batchSize    int = 500
)

type Item struct {
	key []byte
	val []byte
}

func (item Item) Key() []byte {
	return item.key
}

func (item Item) KeyCopy(buf []byte) []byte {
	if buf == nil {
		return item.key
	}
	return append(buf, item.key...)
}

func (item Item) ValueCopy(buf []byte) ([]byte, error) {
	if buf == nil {
		return item.val, nil
	}
	return append(buf, item.val...), nil
}

func (fkv *FKV) Get(key []byte) (db.Item, error) {
	val, err := fkv.get(fkv.makeDataKey(key))
	if err != nil {
		return nil, err
	} else if val == nil {
		return nil, badger.ErrKeyNotFound
	}
	val = fkv.trimDataKey(val)
	return Item{key: key, val: val}, nil
}

func (fkv *FKV) Set(key, val []byte) error {
	key = fkv.makeDataKey(key)
	err := fkv.set(key, val)
	if err != nil {
		return err
	}
	return nil
}

func (fkv *FKV) Delete(key []byte) error {
	key = fkv.makeDataKey(key)
	err := fkv.delete(key)
	if err != nil {
		return err
	}
	return nil
}

type Iterator struct {
	fkv     *FKV
	key     []byte
	prefix  []byte
	reverse bool

	keys [][]byte
	vals [][]byte
	more bool
}

func (fkv *FKV) NewIterator(opt badger.IteratorOptions) db.Iterator {
	it := &Iterator{
		fkv:     fkv,
		key:     opt.Prefix,
		prefix:  opt.Prefix,
		reverse: opt.Reverse,
	}
	return it
}

func (it *Iterator) Close() {
	// do nothing
}

func (it *Iterator) Seek(key []byte) {
	if key != nil {
		it.key = key
	}
	it.prefetch()
}

func (it *Iterator) Valid() bool {
	return len(it.keys) > 0
}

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

func (it *Iterator) Item() db.Item {
	if len(it.keys) > 0 {
		return IteratorItem{it: it}
	}
	return nil
}

func (it *Iterator) prefetch() {
	tx, err := database.CreateTransaction()
	if err != nil {
		return
	}
	rtx := tx.Snapshot()

	var begin, end []byte
	if !it.reverse {
		begin = it.fkv.makeDataKey(it.key)
		end, err = fdb.Strinc(it.fkv.makeDataKey(nil))
		if err != nil {
			return
		}
	} else {
		begin = it.fkv.makeDataKey(nil)
		end = it.fkv.makeDataKey(it.key)
	}
	r := fdb.KeyRange{Begin: fdb.Key(begin), End: fdb.Key(end)}
	o := fdb.RangeOptions{Reverse: it.reverse, Limit: prefetchSize}
	items, err := rtx.GetRange(r, o).GetSliceWithError()
	if err != nil {
		return
	}

	for _, item := range items {
		key := it.fkv.trimDataKey(item.Key)
		if it.prefix != nil && !bytes.HasPrefix(key, it.prefix) {
			break
		}
		it.keys = append(it.keys, key)
		it.vals = append(it.vals, item.Value)
	}

	if len(it.keys) == prefetchSize {
		it.more = true
		it.key = it.keys[len(it.keys)-1]
		if !it.reverse {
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

type BatchWriter struct {
	fkv  *FKV
	keys [][]byte
	vals [][]byte
	sync int

	err error
}

func (fkv *FKV) NewBatchWriter() db.BatchWriter {
	bw := &BatchWriter{
		fkv: fkv,
	}
	return bw
}

func (bw *BatchWriter) Set(key, val []byte) {
	bw.keys = append(bw.keys, key)
	bw.vals = append(bw.vals, val)
	bw.flush(false)
}

func (bw *BatchWriter) Delete(key []byte) {
	bw.keys = append(bw.keys, key)
	bw.vals = append(bw.vals, nil)
	bw.flush(false)
}

func (bw *BatchWriter) SetSyncPoint() {
	bw.sync = len(bw.keys)
}

func (bw *BatchWriter) Buffered() int {
	return len(bw.keys)
}

func (bw *BatchWriter) Flush() error {
	bw.flush(true)
	return bw.err
}

func (bw *BatchWriter) flush(force bool) {
	if !force && len(bw.keys) < batchSize {
		return
	}

	n := len(bw.keys)
	if !force && bw.sync != 0 {
		n = bw.sync
	}

	tx, err := database.CreateTransaction()
	if err != nil {
		bw.err = fmt.Errorf("failed to create fdb tx: %w", err)
		return
	}

	for i, key := range bw.keys[:n] {
		key = bw.fkv.makeDataKey(key)
		if bw.vals[i] != nil {
			tx.Set(fdb.Key(key), bw.vals[i])
		} else {
			tx.Clear(fdb.Key(key))
		}
	}

	bw.fkv.stepVersion(tx)
	err = tx.Commit().Get()
	if err != nil {
		bw.err = fmt.Errorf("failed to commit: %w", err)
		return
	}
	bw.fkv.resetRtx()

	bw.keys = bw.keys[n:]
	bw.vals = bw.vals[n:]
	bw.sync = 0
}

type Sequence struct {
	fkv *FKV
	key []byte

	curr uint64
	stop uint64
}

func (fkv *FKV) AcquireSequence(key []byte) (db.Sequence, error) {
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

	tx, err := database.CreateTransaction()
	if err != nil {
		return false, fmt.Errorf("failed to create fdb tx: %w", err)
	}

	key := seq.fkv.makeDataKey(seq.key)
	val, err := tx.Get(fdb.Key(key)).Get()
	if err != nil {
		return false, fmt.Errorf("failed to get fdb key %q: %w", key, err)
	}

	if val != nil {
		seq.curr = binary.LittleEndian.Uint64(val)
	}
	seq.stop = seq.curr + bandwidth + 1

	val = binary.LittleEndian.AppendUint64(nil, seq.stop-1)
	tx.Set(fdb.Key(key), val)

	seq.fkv.stepVersion(tx)
	err = tx.Commit().Get()
	if isConflictError(err) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("failed to commit fdb tx: %w", err)
	}
	seq.fkv.resetRtx()

	return true, nil
}

func (seq *Sequence) Release() {
	tx, err := database.CreateTransaction()
	if err != nil {
		return
	}

	key := seq.fkv.makeDataKey(seq.key)
	val, err := tx.Get(fdb.Key(key)).Get()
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
	tx.Set(fdb.Key(key), val)

	seq.fkv.stepVersion(tx)
	err = tx.Commit().Get()
	if err != nil {
		return
	}
	seq.fkv.resetRtx()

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
