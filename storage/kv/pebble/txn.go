package pebble

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync/atomic"

	"github.com/seafileltd/sea-db/storage/kv/driver"
	"github.com/seafileltd/sea-db/utils"

	"github.com/cockroachdb/pebble/v2"
)

type RTX struct {
	base *KVBase
	ss   *pebble.Snapshot
}

func (base *KVBase) NewRTX() (driver.RTX, error) {
	return base.newRTX()
}

func (base *KVBase) newRTX() (*RTX, error) {
	var rtx RTX
	rtx.base = base
	rtx.ss = database.NewSnapshot()
	return &rtx, nil
}

func (rtx *RTX) Close() {
	rtx.ss.Close()
}

func (rtx *RTX) Get(key []byte) ([]byte, bool, error) {
	return rtx.get(rtx.base.makeDataKey(key))
}

func (rtx *RTX) get(key []byte) ([]byte, bool, error) {
	val, ref, err := rtx.ss.Get(key)
	if err == pebble.ErrNotFound {
		return nil, false, nil
	} else if err != nil {
		return nil, false, fmt.Errorf("failed to get key %#v: %w", string(key), err)
	}
	data := bytes.Clone(val)
	ref.Close()
	return data, true, nil
}

func (rtx *RTX) GetValues(keys [][]byte) ([][]byte, error) {
	var vals [][]byte
	for _, key := range keys {
		val, _, err := rtx.Get(key)
		if err != nil {
			return nil, err
		}
		vals = append(vals, val)
	}
	return vals, nil
}

func (rtx *RTX) GetPrefixValues(prefixes [][]byte) ([][][]byte, error) {
	var results [][][]byte
	for _, prefix := range prefixes {
		var vals [][]byte
		it := rtx.Scan(prefix, nil, false)
		for _, val := range it.Range() {
			vals = append(vals, val)
		}
		if it.Error() != nil {
			return nil, it.Error()
		}
		results = append(results, vals)
	}
	return results, nil
}

func (rtx *RTX) Scan(prefix []byte, start []byte, reverse bool) utils.Iter2[[]byte, []byte] {
	return utils.NewIter2(func(yield func([]byte, []byte) bool) error {
		prefix = rtx.base.makeDataKey(prefix)
		if start != nil {
			start = rtx.base.makeDataKey(start)
		}
		it := scan(rtx.ss, prefix, start, reverse)
		for key, val := range it.Range() {
			key = rtx.base.trimDataKey(key)
			if !yield(key, val) {
				return nil
			}
		}
		if it.Error() != nil {
			return it.Error()
		}
		return nil
	})
}

func (rtx *RTX) EstimateSize(prefix []byte) (int64, error) {
	lower, upper := makeBounds(rtx.base.makeDataKey(prefix))
	size, err := database.EstimateDiskUsage(lower, upper)
	if err != nil {
		return 0, fmt.Errorf("failed to estimate disk usage: %w", err)
	}
	return int64(size), nil
}

type WTX struct {
	base       *KVBase
	tx         *pebble.Batch
	err        error
	postCommit driver.SegmentState

	// closed is a guard to ensure that Close() is only called once.
	closed atomic.Bool
}

func (base *KVBase) NewWTX() (driver.WTX, error) {
	return base.newWTX()
}

func (base *KVBase) newWTX() (*WTX, error) {
	err := base.wtxLock.Lock()
	if err != nil {
		return nil, err
	}

	var wtx WTX
	wtx.base = base
	wtx.tx = database.NewIndexedBatch()
	return &wtx, nil
}

func (wtx *WTX) Close() {
	if wtx.closed.CompareAndSwap(false, true) {
		err := wtx.tx.Close()
		wtx.base.wtxLock.Unlock()
		if err != nil {
			wtx.postCommit.CommitResult(err)
		}
		wtx.postCommit.Close()
	}
}

// Abort keeps the first error so a later failure cannot hide a partial write.
func (wtx *WTX) Abort(err error) {
	if wtx.err == nil {
		wtx.err = err
	}
}

func (wtx *WTX) Commit() error {
	if wtx.err != nil {
		wtx.postCommit.CommitResult(wtx.err)
		return wtx.err
	}

	err := wtx.tx.Commit(pebble.Sync)
	wtx.postCommit.CommitResult(err)
	if err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}
	return nil
}

// NextSequence allocates a sequence value in this indexed batch.
func (wtx *WTX) NextSequence(key []byte) (uint64, error) {
	n, err := wtx.addInt64(key, 1, true)
	return uint64(n), err
}

// AddInt64 stages a counter update alongside the rows it describes.
func (wtx *WTX) AddInt64(key []byte, delta int64) error {
	_, err := wtx.addInt64(key, delta, false)
	if err != nil {
		// Rows already staged in this batch must not commit without their count.
		wtx.err = err
	}
	return err
}

func (wtx *WTX) addInt64(key []byte, delta int64, sequence bool) (int64, error) {
	if wtx.err != nil {
		return 0, wtx.err
	}
	val, found, err := wtx.Get(key)
	if err != nil {
		return 0, err
	}
	if !found {
		val = make([]byte, 8)
	}
	if sequence && len(val) != 8 {
		return 0, fmt.Errorf("sequence key %#v has invalid value", string(key))
	}
	if len(val) < 8 {
		return 0, fmt.Errorf("counter key %#v has invalid value", string(key))
	}

	n := int64(binary.LittleEndian.Uint64(val)) + delta
	binary.LittleEndian.PutUint64(val, uint64(n))
	wtx.Set(key, val)
	if wtx.err != nil {
		return 0, wtx.err
	}
	return n, nil
}

// PendingWriteError reports errors already encountered while staging mutations.
func (wtx *WTX) PendingWriteError() error {
	return wtx.err
}

func (wtx *WTX) SegmentPostCommitState(init func() (any, func())) any {
	return wtx.postCommit.Get(init)
}

func (wtx *WTX) GetSnapshotPrefixValues(prefixes [][]byte) ([][][]byte, error) {
	return wtx.GetPrefixValues(prefixes)
}

func (wtx *WTX) Get(key []byte) ([]byte, bool, error) {
	return wtx.get(wtx.base.makeDataKey(key))
}

func (wtx *WTX) GetFromBase(source driver.KVBase, key []byte) ([]byte, bool, func(), error) {
	base, ok := source.(*KVBase)
	if !ok {
		return nil, false, nil, fmt.Errorf("incompatible base for pebble write transaction: %T", source)
	}
	var release func()
	if base.wtxLock.lock != wtx.base.wtxLock.lock {
		// Never wait for a second base lock while holding the first.
		if !base.wtxLock.TryLock() {
			return nil, false, nil, driver.ErrCrossBaseReadBusy
		}
		release = base.wtxLock.Unlock
	}
	value, found, err := wtx.get(base.makeDataKey(key))
	if err != nil && release != nil {
		release()
		return nil, false, nil, err
	}
	return value, found, release, err
}

func (wtx *WTX) get(key []byte) ([]byte, bool, error) {
	val, ref, err := wtx.tx.Get(key)
	if err == pebble.ErrNotFound {
		return nil, false, nil
	} else if err != nil {
		return nil, false, fmt.Errorf("failed to get key %#v: %w", string(key), err)
	}
	data := bytes.Clone(val)
	ref.Close()
	return data, true, nil
}

func (wtx *WTX) GetValues(keys [][]byte) ([][]byte, error) {
	var vals [][]byte
	for _, key := range keys {
		val, _, err := wtx.Get(key)
		if err != nil {
			return nil, err
		}
		vals = append(vals, val)
	}
	return vals, nil
}

func (wtx *WTX) GetPrefixValues(prefixes [][]byte) ([][][]byte, error) {
	var results [][][]byte
	for _, prefix := range prefixes {
		var vals [][]byte
		it := wtx.Scan(prefix, nil, false)
		for _, val := range it.Range() {
			vals = append(vals, val)
		}
		if it.Error() != nil {
			return nil, it.Error()
		}
		results = append(results, vals)
	}
	return results, nil
}

func (wtx *WTX) Scan(prefix []byte, start []byte, reverse bool) utils.Iter2[[]byte, []byte] {
	return utils.NewIter2(func(yield func([]byte, []byte) bool) error {
		prefix = wtx.base.makeDataKey(prefix)
		if start != nil {
			start = wtx.base.makeDataKey(start)
		}
		it := scan(wtx.tx, prefix, start, reverse)
		for key, val := range it.Range() {
			key = wtx.base.trimDataKey(key)
			if !yield(key, val) {
				return nil
			}
		}
		if it.Error() != nil {
			return it.Error()
		}
		return nil
	})
}

func (wtx *WTX) EstimateSize(prefix []byte) (int64, error) {
	lower, upper := makeBounds(wtx.base.makeDataKey(prefix))
	size, err := database.EstimateDiskUsage(lower, upper)
	if err != nil {
		return 0, fmt.Errorf("failed to estimate disk usage: %w", err)
	}
	return int64(size), nil
}

func (wtx *WTX) Set(key, val []byte) {
	wtx.set(wtx.base.makeDataKey(key), val)
}

func (wtx *WTX) set(key, val []byte) {
	if wtx.err != nil {
		return
	}
	err := wtx.tx.Set(key, val, pebble.NoSync)
	if err != nil {
		wtx.err = fmt.Errorf("failed to set key %#v: %w", string(key), err)
	}
}

func (wtx *WTX) Delete(key []byte) {
	wtx.delete(wtx.base.makeDataKey(key))
}

func (wtx *WTX) delete(key []byte) {
	if wtx.err != nil {
		return
	}
	err := wtx.tx.Delete(key, pebble.NoSync)
	if err != nil {
		wtx.err = fmt.Errorf("failed to delete key %#v: %w", string(key), err)
	}
}

func (wtx *WTX) DeletePrefix(prefix []byte) {
	wtx.deletePrefix(wtx.base.makeDataKey(prefix))
}

func (wtx *WTX) deletePrefix(prefix []byte) {
	if wtx.err != nil {
		return
	}
	lower, upper := makeBounds(prefix)
	err := wtx.tx.DeleteRange(lower, upper, pebble.NoSync)
	if err != nil {
		wtx.err = fmt.Errorf("failed to delete range %#v: %w", string(prefix), err)
	}
}

func (wtx *WTX) ScanUniqueKey(prefix []byte) ([]byte, bool, error) {
	it := wtx.Scan(prefix, nil, false)
	for key := range it.Range() {
		return key, true, nil
	}
	if it.Error() != nil {
		return nil, false, it.Error()
	}
	return nil, false, nil
}
