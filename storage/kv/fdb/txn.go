package fdb

import (
	"encoding/binary"
	"errors"
	"fmt"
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
}

func (base *KVBase) NewRTX() (driver.RTX, error) {
	return base.newRTX()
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
	if isTxTooOld(err) && retries < txMaxRetries {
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
		if isTxTooOld(err) && retries < txMaxRetries {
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
		if isTxTooOld(err) && retries < txMaxRetries {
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
	if isTxTooOld(err) && retries < txMaxRetries {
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
	if isTxTooOld(err) && retries < txMaxRetries {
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
	if isTxTooOld(err) && retries < txMaxRetries {
		rtx.renew(true)
		retries++
		goto retry
	} else if err != nil {
		return nil, fmt.Errorf("failed to get fdb range split points: %w", err)
	}

	return keys, nil
}

func (rtx *RTX) renew(force bool) {
	if force || time.Until(rtx.expire) < 0 {
		rtx.tx.Reset()
		rtx.expire = time.Now().Add(txTTL)
	}
}

// WTX represents a read-write transaction at a lower abstraction level.
// It has limitations on transaction size and timeout. For most scenarios,
// RTX, Iterator, or BatchWriter are preferred.
type WTX struct {
	base    *KVBase
	tx      fdb.Transaction
	txnSize int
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
	wtx.tx.Cancel()
}

func (wtx *WTX) Commit() error {
	wtx.txnSize = 0
	// key := makeBaseVersionKey(wtx.base.info.PKey)
	// wtx.rawTx.Add(fdb.Key(key), txVersionIncrement)
	err := wtx.tx.Commit().Get()
	if err != nil {
		return wrapCommitError(err)
	}
	return nil
}

func (wtx *WTX) CommitIfNeeded(size int) error {
	if wtx.txnSize == 0 || wtx.txnSize+size <= txnSizeLimit {
		return nil
	}

	// The txnSize will exceed limit, commit the current txn and create a new one.
	err := wtx.Commit()
	if err != nil {
		return err
	}
	wtx.Close()
	rawTx, err := database.CreateTransaction()
	if err != nil {
		return fmt.Errorf("failed to create new fdb tx: %w", err)
	}
	wtx.tx = rawTx
	return nil
}

func wrapCommitError(err error) error {
	var e fdb.Error
	if errors.As(err, &e) && e.Code == 2101 {
		return fmt.Errorf("failed to commit fdb tx: %w: %w", driver.ErrTxnTooLarge, err)
	}
	return fmt.Errorf("failed to commit fdb tx: %w", err)
}

func (wtx *WTX) Get(key []byte) ([]byte, bool, error) {
	wtx.txnSize += len(key)
	return wtx.get(fdb.Key(wtx.base.makeDataKey(key)))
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

func (wtx *WTX) getPrefixValues(keys []fdb.KeyRange) ([][][]byte, error) {
	var results []fdb.RangeResult
	for _, key := range keys {
		result := wtx.tx.GetRange(key, fdb.RangeOptions{})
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
