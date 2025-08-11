package fkv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/seafileltd/sea-db/storage/db"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

const (
	batchSize int = 500
)

var (
	ErrKeyNotFound error = errors.New("key not found")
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
	rtx, err := fkv.NewRTX()
	if err != nil {
		return nil, err
	}
	defer rtx.Close()

	val, err := rtx.Get(key)
	if err != nil {
		return nil, err
	}

	return Item{key: key, val: val}, nil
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

	wtx.Clear(key)

	err = wtx.Commit()
	if err != nil {
		return err
	}
	return nil
}

func (rtx *RTX) Get(key []byte) ([]byte, error) {
	val, err := rtx.get(fdb.Key(rtx.fkv.makeDataKey(key)))
	if err != nil {
		return nil, err
	} else if val == nil {
		return nil, ErrKeyNotFound
	}
	return val, nil
}

func (wtx *WTX) Get(key []byte) ([]byte, error) {
	val, err := wtx.get(fdb.Key(wtx.fkv.makeDataKey(key)))
	if err != nil {
		return nil, err
	} else if val == nil {
		return nil, ErrKeyNotFound
	}
	return val, nil
}

func (wtx *WTX) Set(key, val []byte) {
	wtx.set(fdb.Key(wtx.fkv.makeDataKey(key)), val)
}

func (wtx *WTX) Clear(key []byte) {
	wtx.clear(fdb.Key(wtx.fkv.makeDataKey(key)))
}

func (wtx *WTX) ClearPrefix(prefix []byte) {
	wtx.clearPrefix(fdb.Key(wtx.fkv.makeDataKey(prefix)))
}

type Iterator struct {
	fkv     *FKV
	rtx     *RTX
	key     []byte
	prefix  []byte
	reverse bool

	keys [][]byte
	vals [][]byte
	more bool
}

func (fkv *FKV) NewIterator(prefix []byte, reverse bool) (db.Iterator, error) {
	rtx, err := fkv.NewRTX()
	if err != nil {
		return nil, err
	}
	defer rtx.Close()

	it := &Iterator{
		fkv:     fkv,
		rtx:     rtx,
		key:     prefix,
		prefix:  prefix,
		reverse: reverse,
	}
	return it, nil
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
	var (
		begin []byte
		end   []byte
		err   error
	)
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
	items, err := it.rtx.getRange(fdb.Key(begin), fdb.Key(end), it.reverse)
	if err != nil {
		return
	}

	it.keys = nil
	it.vals = nil
	for _, item := range items {
		key := it.fkv.trimDataKey(item.Key)
		if it.prefix != nil && !bytes.HasPrefix(key, it.prefix) {
			break
		}
		it.keys = append(it.keys, key)
		it.vals = append(it.vals, item.Value)
	}

	if len(it.keys) == RangeLimit {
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
	fkv *FKV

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

func (bw *BatchWriter) Set(key, val []byte) error {
	bw.keys = append(bw.keys, key)
	bw.vals = append(bw.vals, val)
	return bw.flush(false)
}

func (bw *BatchWriter) Delete(key []byte) error {
	bw.keys = append(bw.keys, key)
	bw.vals = append(bw.vals, nil)
	return bw.flush(false)
}

func (bw *BatchWriter) SetSyncPoint() {
	bw.sync = len(bw.keys)
}

func (bw *BatchWriter) Buffered() int {
	return len(bw.keys)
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
	if !force && bw.sync != 0 {
		n = bw.sync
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
	bw.sync = 0

	return nil
}

type Sequence struct {
	fkv *FKV
	key []byte

	curr uint64
	stop uint64
}

func (fkv *FKV) NewSequence(key []byte) (db.Sequence, error) {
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

	if val != nil {
		seq.curr = binary.LittleEndian.Uint64(val)
	}
	seq.stop = seq.curr + bandwidth + 1

	val = binary.LittleEndian.AppendUint64(nil, seq.stop-1)
	wtx.set(fdb.Key(key), val)

	err = wtx.Commit()
	if isConflictError(err) {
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
	} else if val == nil {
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
