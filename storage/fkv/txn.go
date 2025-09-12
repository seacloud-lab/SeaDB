package fkv

import (
	"fmt"
	"time"

	"github.com/seafileltd/sea-db/utils"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

const (
	// Transaction timeout in milliseconds
	txTimeout int64 = 5000

	// Transaction time-to-live before renewal
	txTTL time.Duration = 4 * time.Second

	txMaxRetries int = 1
)

// var (
// 	txVersionIncrement = []byte("\x01\x00\x00\x00\x00\x00\x00\x00")
// )

// Txn defines the interface for generic transaction operations.
// It is implemented by RTX and WTX.
type Txn interface {
	Close()
	Commit() error

	Get(key []byte) ([]byte, error)
	GetValues(keys [][]byte) ([][]byte, error)
	Scan(prefix []byte, begin []byte, reverse bool) *utils.Iter2[[]byte, []byte]

	// Following methods are used internally, which require fully encoded keys.
	// To avoid confusion, they only accept fdb.KeyConvertible types.
	get(key fdb.KeyConvertible) ([]byte, error)
	getPrefix(prefixes []fdb.KeyConvertible, limit int) ([][]fdb.KeyValue, error)
	getRange(begin, end fdb.KeyConvertible, reverse bool, limit int) ([]fdb.KeyValue, error)
	getRangeSplitPoints(begin, end fdb.KeyConvertible, size int64) ([]fdb.Key, error)
}

// Modifier defines the interface for write operations.
// It is implemented by WTX and BatchWriter.
type Modifier interface {
	Set(key []byte, val []byte)
	Delete(key []byte)
}

// RTX represents a read-only transaction with automatic renewal upon
// expiration.
// It uses an FDB snapshot to read data without causing conflicts.
type RTX struct {
	fkv    *FKV
	rawTx  fdb.Transaction
	rawSs  fdb.Snapshot
	expire time.Time
}

func (fkv *FKV) NewRTX() (*RTX, error) {
	tx, err := database.CreateTransaction()
	if err != nil {
		return nil, fmt.Errorf("failed to create fdb tx: %w", err)
	}
	rtx := &RTX{
		fkv:    fkv,
		rawTx:  tx,
		rawSs:  tx.Snapshot(),
		expire: time.Now().Add(txTTL),
	}
	return rtx, nil
}

func (rtx *RTX) Close() {
	rtx.rawTx.Cancel()
}

func (rtx *RTX) Commit() error {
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

func (rtx *RTX) get(key fdb.KeyConvertible) ([]byte, error) {
	rtx.renew(false)
	var retries int

retry:
	val, err := rtx.rawSs.Get(key).Get()
	if IsTxTooOld(err) && retries < txMaxRetries {
		rtx.renew(true)
		retries++
		goto retry
	} else if err != nil {
		return nil, fmt.Errorf("failed to get fdb key %v: %w", key.FDBKey().String(), err)
	}

	return val, nil
}

func (rtx *RTX) GetValues(keys [][]byte) ([][]byte, error) {
	var rawKeys []fdb.KeyConvertible
	for _, key := range keys {
		rawKey := fdb.Key(rtx.fkv.makeDataKey(key))
		rawKeys = append(rawKeys, rawKey)
	}
	values, err := rtx.getValues(rawKeys)
	if err != nil {
		return nil, err
	}
	for _, value := range values {
		if value == nil {
			return nil, ErrKeyNotFound
		}
	}
	return values, nil
}

func (rtx *RTX) getValues(keys []fdb.KeyConvertible) ([][]byte, error) {
	rtx.renew(false)
	var retries int

retry:
	var futures []fdb.FutureByteSlice
	for _, key := range keys {
		future := rtx.rawSs.Get(key)
		futures = append(futures, future)
	}
	var values [][]byte
	for i, future := range futures {
		val, err := future.Get()
		if IsTxTooOld(err) && retries < txMaxRetries {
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

func (rtx *RTX) getPrefix(prefixes []fdb.KeyConvertible, limit int) ([][]fdb.KeyValue, error) {
	rtx.renew(false)
	var retries int

retry:
	var futures []fdb.RangeResult
	for _, prefix := range prefixes {
		r, err := fdb.PrefixRange(prefix.FDBKey())
		if err != nil {
			return nil, fmt.Errorf("failed to create prefix range: %w", err)
		}
		o := fdb.RangeOptions{Limit: limit}
		future := rtx.rawSs.GetRange(r, o)
		futures = append(futures, future)
	}

	var items [][]fdb.KeyValue
	for _, future := range futures {
		item, err := future.GetSliceWithError()
		if IsTxTooOld(err) && retries < txMaxRetries {
			rtx.renew(true)
			retries++
			goto retry
		} else if err != nil {
			return nil, fmt.Errorf("failed to get fdb range: %w", err)
		}
		items = append(items, item)
	}

	return items, nil
}

func (rtx *RTX) getRange(begin, end fdb.KeyConvertible, reverse bool, limit int) ([]fdb.KeyValue, error) {
	rtx.renew(false)
	var retries int

retry:
	r := fdb.KeyRange{Begin: begin, End: end}
	o := fdb.RangeOptions{Reverse: reverse, Limit: limit}
	items, err := rtx.rawSs.GetRange(r, o).GetSliceWithError()
	if IsTxTooOld(err) && retries < txMaxRetries {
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
	keys, err := rtx.rawSs.GetRangeSplitPoints(r, size).Get()
	if IsTxTooOld(err) && retries < txMaxRetries {
		rtx.renew(true)
		retries++
		goto retry
	} else if err != nil {
		return nil, fmt.Errorf("failed to get fdb range split points: %w", err)
	}

	return keys, nil
}

func (rtx *RTX) getEstimatedRangeSizeBytes(prefix fdb.KeyConvertible) (int64, error) {
	rtx.renew(false)
	var retries int

retry:
	r, err := fdb.PrefixRange(prefix.FDBKey())
	if err != nil {
		return 0, fmt.Errorf("failed to create prefix range: %w", err)
	}
	size, err := rtx.rawSs.GetEstimatedRangeSizeBytes(r).Get()
	if IsTxTooOld(err) && retries < txMaxRetries {
		rtx.renew(true)
		retries++
		goto retry
	} else if err != nil {
		return 0, fmt.Errorf("failed to get fdb size: %w", err)
	}

	return size, nil
}

func (rtx *RTX) Scan(prefix []byte, begin []byte, reverse bool) *utils.Iter2[[]byte, []byte] {
	return rtx.fkv.Scan(prefix, begin, reverse, rtx)
}

func (rtx *RTX) renew(force bool) {
	if force || time.Until(rtx.expire) < 0 {
		rtx.rawTx.Reset()
		rtx.expire = time.Now().Add(txTTL)
	}
}

// WTX represents a read-write transaction at a lower abstraction level.
// It has limitations on transaction size and timeout. For most scenarios,
// RTX, Iterator, or BatchWriter are preferred.
type WTX struct {
	fkv   *FKV
	rawTx fdb.Transaction
}

func (fkv *FKV) NewWTX() (*WTX, error) {
	tx, err := database.CreateTransaction()
	if err != nil {
		return nil, fmt.Errorf("failed to create fdb tx: %w", err)
	}
	wtx := &WTX{
		fkv:   fkv,
		rawTx: tx,
	}
	return wtx, nil
}

func (wtx *WTX) Close() {
	wtx.rawTx.Cancel()
}

func (wtx *WTX) Commit() error {
	// key := makeBaseVersionKey(wtx.fkv.info.PKey)
	// wtx.rawTx.Add(fdb.Key(key), txVersionIncrement)
	err := wtx.rawTx.Commit().Get()
	if err != nil {
		return fmt.Errorf("failed to commit fdb tx: %w", err)
	}
	return nil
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

func (wtx *WTX) get(key fdb.KeyConvertible) ([]byte, error) {
	val, err := wtx.rawTx.Get(key).Get()
	if err != nil {
		return nil, fmt.Errorf("failed to get fdb key %v: %w", key.FDBKey().String(), err)
	}
	return val, nil
}

func (wtx *WTX) GetValues(keys [][]byte) ([][]byte, error) {
	var rawKeys []fdb.KeyConvertible
	for _, key := range keys {
		rawKey := fdb.Key(wtx.fkv.makeDataKey(key))
		rawKeys = append(rawKeys, rawKey)
	}
	values, err := wtx.getValues(rawKeys)
	if err != nil {
		return nil, err
	}
	for _, value := range values {
		if value == nil {
			return nil, ErrKeyNotFound
		}
	}
	return values, nil
}

func (wtx *WTX) getValues(keys []fdb.KeyConvertible) ([][]byte, error) {
	var futures []fdb.FutureByteSlice
	for _, key := range keys {
		future := wtx.rawTx.Get(key)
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

func (wtx *WTX) getPrefix(prefixes []fdb.KeyConvertible, limit int) ([][]fdb.KeyValue, error) {
	var futures []fdb.RangeResult
	for _, prefix := range prefixes {
		r, err := fdb.PrefixRange(prefix.FDBKey())
		if err != nil {
			return nil, fmt.Errorf("failed to create prefix range: %w", err)
		}
		o := fdb.RangeOptions{Limit: limit}
		future := wtx.rawTx.GetRange(r, o)
		futures = append(futures, future)
	}

	var items [][]fdb.KeyValue
	for _, future := range futures {
		item, err := future.GetSliceWithError()
		if err != nil {
			return nil, fmt.Errorf("failed to get fdb range: %w", err)
		}
		items = append(items, item)
	}

	return items, nil
}

func (wtx *WTX) getRange(begin, end fdb.KeyConvertible, reverse bool, limit int) ([]fdb.KeyValue, error) {
	r := fdb.KeyRange{Begin: begin, End: end}
	o := fdb.RangeOptions{Reverse: reverse, Limit: limit}
	items, err := wtx.rawTx.GetRange(r, o).GetSliceWithError()
	if err != nil {
		return nil, fmt.Errorf("failed to get fdb range: %w", err)
	}
	return items, nil
}

func (wtx *WTX) getRangeSplitPoints(begin, end fdb.KeyConvertible, size int64) ([]fdb.Key, error) {
	r := fdb.KeyRange{Begin: begin, End: end}
	keys, err := wtx.rawTx.GetRangeSplitPoints(r, size).Get()
	if err != nil {
		return nil, fmt.Errorf("failed to get fdb range split points: %w", err)
	}
	return keys, nil
}

func (wtx *WTX) Set(key, val []byte) {
	wtx.set(fdb.Key(wtx.fkv.makeDataKey(key)), val)
}

func (wtx *WTX) set(key fdb.KeyConvertible, val []byte) {
	wtx.rawTx.Set(key, val)
}

func (wtx *WTX) Delete(key []byte) {
	wtx.clear(fdb.Key(wtx.fkv.makeDataKey(key)))
}

func (wtx *WTX) Add(key, val []byte) {
	wtx.rawTx.Add(fdb.Key(wtx.fkv.makeDataKey(key)), val)
}

func (wtx *WTX) clear(key fdb.KeyConvertible) {
	wtx.rawTx.Clear(key)
}

func (wtx *WTX) DeletePrefix(prefix []byte) {
	wtx.clearPrefix(fdb.Key(wtx.fkv.makeDataKey(prefix)))
}

func (wtx *WTX) clearPrefix(prefix fdb.KeyConvertible) {
	r, err := fdb.PrefixRange(prefix.FDBKey())
	if err != nil {
		return
	}
	wtx.rawTx.ClearRange(r)
}

func (wtx *WTX) Scan(prefix []byte, begin []byte, reverse bool) *utils.Iter2[[]byte, []byte] {
	return wtx.fkv.Scan(prefix, begin, reverse, wtx)
}
