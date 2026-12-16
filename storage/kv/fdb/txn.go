package fdb

import (
	"encoding/binary"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/seafileltd/sea-db/storage/kv/driver"
	"github.com/seafileltd/sea-db/utils"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

const (
	// Transaction timeout in milliseconds
	txTimeout int64 = 5000

	// Transaction time-to-live before renewal
	txTTL time.Duration = 4 * time.Second

	txMaxRetries int = 1

	txnSizeLimit int = 8 << 20
)

func errRowWriteExceedsBudget() error {
	return fmt.Errorf("row write exceeds fdb transaction size budget")
}

type commitCallback struct {
	id string
	fn func()
}

// var (
// 	txVersionIncrement = []byte("\x01\x00\x00\x00\x00\x00\x00\x00")
// )

// RTX represents a read-only transaction with automatic renewal upon
// expiration.
// It uses an FDB snapshot to read data without causing conflicts.
type RTX struct {
	base   *KVBase
	tx     fdb.Transaction
	ss     fdb.Snapshot
	expire time.Time
	fixed  bool
}

func (base *KVBase) NewRTX() (driver.RTX, error) {
	return base.newRTX()
}

func (base *KVBase) NewFixedRTX() (driver.RTX, error) {
	rtx, err := base.newRTX()
	if err != nil {
		return nil, err
	}
	rtx.fixed = true
	return rtx, nil
}

func (base *KVBase) newRTX() (*RTX, error) {
	tx, err := database.CreateTransaction()
	if err != nil {
		return nil, fmt.Errorf("failed to create fdb tx: %w", err)
	}
	rtx := &RTX{
		base:   base,
		tx:     tx,
		ss:     tx.Snapshot(),
		expire: time.Now().Add(txTTL),
	}
	return rtx, nil
}

func (rtx *RTX) Close() {
	rtx.tx.Cancel()
}

func (rtx *RTX) Get(key []byte) ([]byte, bool, error) {
	return rtx.get(fdb.Key(rtx.base.makeDataKey(key)))
}

func (rtx *RTX) get(key fdb.KeyConvertible) ([]byte, bool, error) {
	rtx.renew(false)
	var retries int

retry:
	val, err := rtx.ss.Get(key).Get()
	if !rtx.fixed && isTxTooOld(err) && retries < txMaxRetries {
		rtx.renew(true)
		retries++
		goto retry
	} else if err != nil {
		return nil, false, fmt.Errorf("failed to get fdb key %v: %w", key.FDBKey().String(), err)
	}

	return val, val != nil, nil
}

func (rtx *RTX) GetValues(keys [][]byte) ([][]byte, error) {
	var rawKeys []fdb.KeyConvertible
	for _, key := range keys {
		rawKey := fdb.Key(rtx.base.makeDataKey(key))
		rawKeys = append(rawKeys, rawKey)
	}
	values, err := rtx.getValues(rawKeys)
	if err != nil {
		return nil, err
	}
	return values, nil
}

func (rtx *RTX) getValues(keys []fdb.KeyConvertible) ([][]byte, error) {
	rtx.renew(false)
	var retries int

retry:
	var futures []fdb.FutureByteSlice
	for _, key := range keys {
		future := rtx.ss.Get(key)
		futures = append(futures, future)
	}
	var values [][]byte
	for i, future := range futures {
		val, err := future.Get()
		if !rtx.fixed && isTxTooOld(err) && retries < txMaxRetries {
			rtx.renew(true)
			retries++
			goto retry
		} else if err != nil {
			return nil, fmt.Errorf("failed to get fdb key %v: %w", keys[i].FDBKey().String(), err)
		}
		values = append(values, val)
	}

	return values, nil
}

func (rtx *RTX) GetPrefixValues(keys [][]byte) ([][][]byte, error) {
	var rawKeys []fdb.KeyRange
	for _, key := range keys {
		r, err := fdb.PrefixRange(rtx.base.makeDataKey(key))
		if err != nil {
			return nil, fmt.Errorf("failed to create prefix range: %w", err)
		}
		rawKeys = append(rawKeys, fdb.KeyRange{Begin: r.Begin, End: r.End})
	}

	values, err := rtx.getPrefixValues(rawKeys)
	if err != nil {
		return nil, err
	}
	return values, nil
}

func (rtx *RTX) getPrefixValues(keys []fdb.KeyRange) ([][][]byte, error) {
	rtx.renew(false)
	var retries int

retry:
	var results []fdb.RangeResult
	for _, key := range keys {
		result := rtx.ss.GetRange(key, fdb.RangeOptions{})
		results = append(results, result)
	}

	values := make([][][]byte, len(keys))
	for i, result := range results {
		items, err := result.GetSliceWithError()
		if !rtx.fixed && isTxTooOld(err) && retries < txMaxRetries {
			rtx.renew(true)
			retries++
			goto retry
		} else if err != nil {
			return nil, fmt.Errorf("failed to get fdb key %v: %w", keys[i].Begin.FDBKey().String(), err)
		}
		if len(items) > 0 {
			value := make([][]byte, len(items))
			for j, item := range items {
				value[j] = item.Value
			}
			values[i] = value
		} else {
			values[i] = nil
		}
	}

	return values, nil
}

func (rtx *RTX) Scan(prefix []byte, begin []byte, reverse bool) utils.Iter2[[]byte, []byte] {
	return rtx.base.Scan(rtx, prefix, begin, reverse)
}

func (rtx *RTX) EstimateSize(prefix []byte) (int64, error) {
	rtx.renew(false)
	var retries int

retry:
	key := rtx.base.makeDataKey(prefix)
	r, err := fdb.PrefixRange(key)
	if err != nil {
		return 0, fmt.Errorf("failed to create prefix range: %w", err)
	}
	size, err := rtx.ss.GetEstimatedRangeSizeBytes(r).Get()
	if !rtx.fixed && isTxTooOld(err) && retries < txMaxRetries {
		rtx.renew(true)
		retries++
		goto retry
	} else if err != nil {
		return 0, fmt.Errorf("failed to get fdb size: %w", err)
	}

	return size, nil
}

func (rtx *RTX) getRange(begin, end fdb.KeyConvertible, reverse bool, limit int) ([]fdb.KeyValue, error) {
	rtx.renew(false)
	var retries int

retry:
	r := fdb.KeyRange{Begin: begin, End: end}
	o := fdb.RangeOptions{Reverse: reverse, Limit: limit}
	items, err := rtx.ss.GetRange(r, o).GetSliceWithError()
	if !rtx.fixed && isTxTooOld(err) && retries < txMaxRetries {
		rtx.renew(true)
		retries++
		goto retry
	} else if err != nil {
		return nil, fmt.Errorf("failed to get fdb range: %w", err)
	}

	return items, nil
}

func (rtx *RTX) getRangeSplitPoints(begin, end fdb.KeyConvertible, size int64) ([]fdb.Key, error) {
	rtx.renew(false)
	var retries int

retry:
	r := fdb.KeyRange{Begin: begin, End: end}
	keys, err := rtx.ss.GetRangeSplitPoints(r, size).Get()
	if !rtx.fixed && isTxTooOld(err) && retries < txMaxRetries {
		rtx.renew(true)
		retries++
		goto retry
	} else if err != nil {
		return nil, fmt.Errorf("failed to get fdb range split points: %w", err)
	}

	return keys, nil
}

func (rtx *RTX) renew(force bool) {
	if !rtx.fixed && (force || time.Until(rtx.expire) < 0) {
		rtx.tx.Reset()
		rtx.expire = time.Now().Add(txTTL)
	}
}

// WTX represents a read-write transaction at a lower abstraction level.
// It has limitations on transaction size and timeout. For most scenarios,
// RTX, Iterator, or BatchWriter are preferred.
type WTX struct {
	base       *KVBase
	tx         fdb.Transaction
	txnSize    int
	closed     atomic.Bool
	postCommit driver.SegmentState
	// explicit is set when the caller owns the commit. Segment rotation would publish before that commit.
	explicit    bool
	err         error
	afterCommit []commitCallback
}

func (base *KVBase) NewWTX() (driver.WTX, error) {
	return base.newWTX()
}

func (base *KVBase) newWTX() (*WTX, error) {
	tx, err := database.CreateTransaction()
	if err != nil {
		return nil, fmt.Errorf("failed to create fdb tx: %w", err)
	}
	wtx := &WTX{
		base: base,
		tx:   tx,
	}
	return wtx, nil
}

func (wtx *WTX) Close() {
	if !wtx.closed.CompareAndSwap(false, true) {
		return
	}
	wtx.afterCommit = nil
	wtx.tx.Cancel()
	wtx.postCommit.Close()
}

func (wtx *WTX) DisableSegmentCommit() {
	wtx.explicit = true
}

// Abort keeps the first error so a later failure cannot hide a partial write.
func (wtx *WTX) Abort(err error) {
	if wtx.err == nil {
		wtx.err = err
	}
}

func (wtx *WTX) AfterCommit(id string, fn func()) {
	for _, callback := range wtx.afterCommit {
		if callback.id == id {
			return
		}
	}
	wtx.afterCommit = append(wtx.afterCommit, commitCallback{id: id, fn: fn})
}

func (wtx *WTX) Commit() error {
	// A rotation reuses the WTX, not the current segment's callbacks.
	callbacks := wtx.afterCommit
	wtx.afterCommit = nil
	if wtx.err != nil {
		wtx.postCommit.CommitResult(wtx.err)
		return wtx.err
	}
	wtx.txnSize = 0
	err := wtx.tx.Commit().Get()
	wtx.postCommit.CommitResult(err)
	if err != nil {
		return fmt.Errorf("failed to commit fdb tx: %w", err)
	}
	for _, callback := range callbacks {
		callback.fn()
	}
	return nil
}

func (wtx *WTX) SegmentPostCommitState(init func() (any, func())) any {
	return wtx.postCommit.Get(init)
}

func (wtx *WTX) CommitIfNeeded(size int) error {
	if wtx.explicit {
		if size <= txnSizeLimit-wtx.txnSize {
			return nil
		}
		err := errRowWriteExceedsBudget()
		wtx.Abort(err)
		return err
	}
	if wtx.txnSize == 0 || size <= txnSizeLimit-wtx.txnSize {
		return nil
	}
	return wtx.rotateSegment()
}

func (wtx *WTX) PrepareSegment(size int, allowSplit bool) (bool, error) {
	if size <= txnSizeLimit-wtx.txnSize {
		return false, nil
	}
	if wtx.explicit {
		err := errRowWriteExceedsBudget()
		wtx.Abort(err)
		return false, err
	}
	if size > txnSizeLimit || !allowSplit || wtx.txnSize == 0 {
		return false, fmt.Errorf("row write exceeds fdb transaction size budget")
	}
	if err := wtx.rotateSegment(); err != nil {
		return false, err
	}
	return true, nil
}

func (wtx *WTX) rotateSegment() error {
	if err := wtx.Commit(); err != nil {
		return err
	}
	wtx.Close()
	rawTx, err := database.CreateTransaction()
	if err != nil {
		return fmt.Errorf("failed to create new fdb tx: %w", err)
	}
	wtx.tx = rawTx
	wtx.closed.Store(false)
	return nil
}

func (wtx *WTX) Get(key []byte) ([]byte, bool, error) {
	wtx.txnSize += len(key)
	return wtx.get(fdb.Key(wtx.base.makeDataKey(key)))
}

func (wtx *WTX) GetFromBase(source driver.KVBase, key []byte) ([]byte, bool, func(), error) {
	base, ok := source.(*KVBase)
	if !ok {
		return nil, false, nil, fmt.Errorf("incompatible base for fdb write transaction: %T", source)
	}
	wtx.txnSize += len(key)
	value, found, err := wtx.get(fdb.Key(base.makeDataKey(key)))
	return value, found, nil, err
}

func (wtx *WTX) get(key fdb.KeyConvertible) ([]byte, bool, error) {
	val, err := wtx.tx.Get(key).Get()
	if err != nil {
		return nil, false, fmt.Errorf("failed to get fdb key %v: %w", key.FDBKey().String(), err)
	}
	return val, val != nil, nil
}

func (wtx *WTX) GetValues(keys [][]byte) ([][]byte, error) {
	var rawKeys []fdb.KeyConvertible
	for _, key := range keys {
		wtx.txnSize += len(key)
		rawKey := fdb.Key(wtx.base.makeDataKey(key))
		rawKeys = append(rawKeys, rawKey)
	}
	values, err := wtx.getValues(rawKeys)
	if err != nil {
		return nil, err
	}
	return values, nil
}

func (wtx *WTX) getValues(keys []fdb.KeyConvertible) ([][]byte, error) {
	var futures []fdb.FutureByteSlice
	for _, key := range keys {
		future := wtx.tx.Get(key)
		futures = append(futures, future)
	}
	var values [][]byte
	for i, future := range futures {
		val, err := future.Get()
		if err != nil {
			return nil, fmt.Errorf("failed to get fdb key %v: %w", keys[i].FDBKey().String(), err)
		}
		values = append(values, val)
	}
	return values, nil
}

func (wtx *WTX) GetPrefixValues(keys [][]byte) ([][][]byte, error) {
	var rawKeys []fdb.KeyRange
	for _, key := range keys {
		wtx.txnSize += len(key)
		r, err := fdb.PrefixRange(wtx.base.makeDataKey(key))
		if err != nil {
			return nil, fmt.Errorf("failed to create prefix range: %w", err)
		}
		rawKeys = append(rawKeys, fdb.KeyRange{Begin: r.Begin, End: r.End})
	}

	values, err := wtx.getPrefixValues(rawKeys)
	if err != nil {
		return nil, err
	}
	return values, nil
}

func (wtx *WTX) GetSnapshotPrefixValues(prefixes [][]byte) ([][][]byte, error) {
	keys := make([]fdb.KeyRange, 0, len(prefixes))
	for _, prefix := range prefixes {
		r, err := fdb.PrefixRange(wtx.base.makeDataKey(prefix))
		if err != nil {
			return nil, fmt.Errorf("failed to create prefix range: %w", err)
		}
		keys = append(keys, fdb.KeyRange{Begin: r.Begin, End: r.End})
	}
	snapshot := wtx.tx.Snapshot()
	return getPrefixValues(keys, func(key fdb.KeyRange) fdb.RangeResult {
		return snapshot.GetRange(key, fdb.RangeOptions{})
	})
}

func (wtx *WTX) getPrefixValues(keys []fdb.KeyRange) ([][][]byte, error) {
	return getPrefixValues(keys, func(key fdb.KeyRange) fdb.RangeResult {
		return wtx.tx.GetRange(key, fdb.RangeOptions{})
	})
}

func getPrefixValues(keys []fdb.KeyRange, getRange func(fdb.KeyRange) fdb.RangeResult) ([][][]byte, error) {
	var results []fdb.RangeResult
	for _, key := range keys {
		result := getRange(key)
		results = append(results, result)
	}

	values := make([][][]byte, len(keys))
	for i, result := range results {
		items, err := result.GetSliceWithError()
		if err != nil {
			return nil, fmt.Errorf("failed to get fdb key %v: %w", keys[i].Begin.FDBKey().String(), err)
		}
		if len(items) > 0 {
			value := make([][]byte, len(items))
			for j, item := range items {
				value[j] = item.Value
			}
			values[i] = value
		} else {
			values[i] = nil
		}
	}

	return values, nil
}

func (wtx *WTX) Scan(prefix []byte, begin []byte, reverse bool) utils.Iter2[[]byte, []byte] {
	wtx.txnSize += len(begin)
	return wtx.base.Scan(wtx, prefix, begin, reverse)
}

func (wtx *WTX) EstimateSize(prefix []byte) (int64, error) {
	key := wtx.base.makeDataKey(prefix)
	r, err := fdb.PrefixRange(key)
	if err != nil {
		return 0, fmt.Errorf("failed to create prefix range: %w", err)
	}
	size, err := wtx.tx.GetEstimatedRangeSizeBytes(r).Get()
	if err != nil {
		return 0, fmt.Errorf("failed to get fdb size: %w", err)
	}
	return size, nil
}

func (wtx *WTX) getRange(begin, end fdb.KeyConvertible, reverse bool, limit int) ([]fdb.KeyValue, error) {
	r := fdb.KeyRange{Begin: begin, End: end}
	o := fdb.RangeOptions{Reverse: reverse, Limit: limit}
	items, err := wtx.tx.GetRange(r, o).GetSliceWithError()
	if err != nil {
		return nil, fmt.Errorf("failed to get fdb range: %w", err)
	}
	return items, nil
}

func (wtx *WTX) getRangeSplitPoints(begin, end fdb.KeyConvertible, size int64) ([]fdb.Key, error) {
	r := fdb.KeyRange{Begin: begin, End: end}
	keys, err := wtx.tx.GetRangeSplitPoints(r, size).Get()
	if err != nil {
		return nil, fmt.Errorf("failed to get fdb range split points: %w", err)
	}
	return keys, nil
}

func (wtx *WTX) Set(key, val []byte) {
	wtx.txnSize += len(key) + len(val)
	wtx.set(fdb.Key(wtx.base.makeDataKey(key)), val)
}

func (wtx *WTX) set(key fdb.KeyConvertible, val []byte) {
	wtx.tx.Set(key, val)
}

func (wtx *WTX) Delete(key []byte) {
	wtx.txnSize += len(key)
	wtx.clear(fdb.Key(wtx.base.makeDataKey(key)))
}

func (wtx *WTX) clear(key fdb.KeyConvertible) {
	wtx.tx.Clear(key)
}

func (wtx *WTX) DeletePrefix(prefix []byte) {
	wtx.txnSize += len(prefix)
	wtx.clearPrefix(fdb.Key(wtx.base.makeDataKey(prefix)))
}

func (wtx *WTX) clearPrefix(prefix fdb.KeyConvertible) {
	r, err := fdb.PrefixRange(prefix.FDBKey())
	if err != nil {
		return
	}
	wtx.tx.ClearRange(r)
}

func (wtx *WTX) Add(key []byte, num int64) {
	val := make([]byte, 8)
	binary.LittleEndian.PutUint64(val, uint64(num))
	wtx.txnSize += len(key) + len(val)
	wtx.tx.Add(fdb.Key(wtx.base.makeDataKey(key)), val)
}

func (wtx *WTX) AddInt64(key []byte, delta int64) error {
	if wtx.err != nil {
		return wtx.err
	}
	wtx.Add(key, delta)
	return nil
}

func (wtx *WTX) ScanUniqueKey(prefix []byte) ([]byte, bool, error) {
	wtx.txnSize += len(prefix)
	r, err := fdb.PrefixRange(wtx.base.makeDataKey(prefix))
	if err != nil {
		return nil, false, fmt.Errorf("failed to create prefix range: %w", err)
	}

	items, err := wtx.getRange(r.Begin, r.End, false, 1)
	if err != nil {
		return nil, false, err
	} else if len(items) == 0 {
		return nil, false, nil
	}
	return wtx.base.trimDataKey(items[0].Key), true, nil
}
