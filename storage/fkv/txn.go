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

	txnSizeLimit int = 8 << 20
)

// var (
// 	txVersionIncrement = []byte("\x01\x00\x00\x00\x00\x00\x00\x00")
// )

// Txn defines the interface for generic transaction operations.
// It is implemented by RTX and WTX.
type Txn interface {
	Close()
	Commit() error
	CommitIfNeeded(size int) error

	Get(key []byte) ([]byte, error)
	// GetValues retrieves multiple values for the given keys.
	// Unlike Get method, it does not return ErrKeyNotFound for missing keys.
	// But the corresponding value will be nil.
	// In practice, keys should be less than 100, as transaction may time out.
	// Also, an error for single key will cause the whole operation to fail.
	GetValues(keys [][]byte) ([][]byte, error)
	// GetPrefixes retrieves multiple values for the given prefixes.
	GetPrefixes(prefixes [][]byte) ([][][]byte, error)

	// Please refer to the fkv.Scan method for details.
	Scan(prefix []byte, begin []byte, reverse bool) utils.Iter2[[]byte, []byte]

	// GetRange retrieves all key-value pairs within the specified range.
	// It is caller's responsibility to ensure that the range is not too large,
	// as it may cause transaction timeout. The SplitRanges method will help to
	// split a prefix into equal-sized ranges.
	//
	// SplitRanges returns a list of split points.
	SplitRanges(prefix []byte, size int64) ([][]byte, error)
	// GetRange returns a list of keys and a list of values within the
	// specified range. The begin key is inclusive, while the end key is
	// exclusive.
	GetRange(begin, end []byte) ([][]byte, [][]byte, error)

	EstimateSize(prefix []byte) (int64, error)

	// Following methods are used internally, which require fully encoded keys.
	// To avoid confusion, they only accept fdb.KeyConvertible types.
	get(key fdb.KeyConvertible) ([]byte, error)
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

func (rtx *RTX) CommitIfNeeded(size int) error {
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

func (rtx *RTX) GetPrefixes(keys [][]byte) ([][][]byte, error) {
	var rawKeys []fdb.KeyRange
	for _, key := range keys {
		r, err := fdb.PrefixRange(rtx.fkv.makeDataKey(key))
		if err != nil {
			return nil, fmt.Errorf("failed to create prefix range: %w", err)
		}
		rawKeys = append(rawKeys, fdb.KeyRange{Begin: r.Begin, End: r.End})
	}

	values, err := rtx.getPrefixes(rawKeys)
	if err != nil {
		return nil, err
	}
	return values, nil
}

func (rtx *RTX) getPrefixes(keys []fdb.KeyRange) ([][][]byte, error) {
	rtx.renew(false)
	var retries int

retry:
	var results []fdb.RangeResult
	for _, key := range keys {
		result := rtx.rawSs.GetRange(key, fdb.RangeOptions{})
		results = append(results, result)
	}

	values := make([][][]byte, len(keys))
	for i, result := range results {
		items, err := result.GetSliceWithError()
		if IsTxTooOld(err) && retries < txMaxRetries {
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

func (rtx *RTX) EstimateSize(prefix []byte) (int64, error) {
	rtx.renew(false)
	var retries int

retry:
	key := rtx.fkv.makeDataKey(prefix)
	r, err := fdb.PrefixRange(key)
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

func (rtx *RTX) GetRange(begin, end []byte) ([][]byte, [][]byte, error) {
	rawBegin := fdb.Key(rtx.fkv.makeDataKey(begin))
	rawEnd := fdb.Key(rtx.fkv.makeDataKey(end))
	items, err := rtx.getRange(rawBegin, rawEnd, false, 0)
	if err != nil {
		return nil, nil, err
	}
	var keys, vals [][]byte
	for _, item := range items {
		keys = append(keys, rtx.fkv.trimDataKey(item.Key))
		vals = append(vals, item.Value)
	}
	return keys, vals, nil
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

func (rtx *RTX) SplitRanges(prefix []byte, size int64) ([][]byte, error) {
	rawPrefix := fdb.Key(rtx.fkv.makeDataKey(prefix))
	r, err := fdb.PrefixRange(rawPrefix)
	if err != nil {
		return nil, fmt.Errorf("failed to create prefix range: %w", err)
	}
	keys, err := rtx.getRangeSplitPoints(r.Begin, r.End, size)
	if err != nil {
		return nil, err
	}
	var splitPoints [][]byte
	for _, key := range keys {
		splitPoints = append(splitPoints, rtx.fkv.trimDataKey(key))
	}
	return splitPoints, nil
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

func (rtx *RTX) Scan(prefix []byte, begin []byte, reverse bool) utils.Iter2[[]byte, []byte] {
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
	fkv     *FKV
	rawTx   fdb.Transaction
	txnSize int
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
	wtx.txnSize = 0
	// key := makeBaseVersionKey(wtx.fkv.info.PKey)
	// wtx.rawTx.Add(fdb.Key(key), txVersionIncrement)
	err := wtx.rawTx.Commit().Get()
	if err != nil {
		return fmt.Errorf("failed to commit fdb tx: %w", err)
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
	wtx.rawTx = rawTx
	return nil
}

func (wtx *WTX) Get(key []byte) ([]byte, error) {
	wtx.txnSize += len(key)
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
		wtx.txnSize += len(key)
		rawKey := fdb.Key(wtx.fkv.makeDataKey(key))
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

func (wtx *WTX) GetPrefixes(keys [][]byte) ([][][]byte, error) {
	var rawKeys []fdb.KeyRange
	for _, key := range keys {
		wtx.txnSize += len(key)
		r, err := fdb.PrefixRange(wtx.fkv.makeDataKey(key))
		if err != nil {
			return nil, fmt.Errorf("failed to create prefix range: %w", err)
		}
		rawKeys = append(rawKeys, fdb.KeyRange{Begin: r.Begin, End: r.End})
	}

	values, err := wtx.getPrefixes(rawKeys)
	if err != nil {
		return nil, err
	}
	return values, nil
}

func (wtx *WTX) getPrefixes(keys []fdb.KeyRange) ([][][]byte, error) {
	var results []fdb.RangeResult
	for _, key := range keys {
		result := wtx.rawTx.GetRange(key, fdb.RangeOptions{})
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

func (wtx *WTX) EstimateSize(prefix []byte) (int64, error) {
	key := wtx.fkv.makeDataKey(prefix)
	r, err := fdb.PrefixRange(key)
	if err != nil {
		return 0, fmt.Errorf("failed to create prefix range: %w", err)
	}
	size, err := wtx.rawTx.GetEstimatedRangeSizeBytes(r).Get()
	if err != nil {
		return 0, fmt.Errorf("failed to get fdb size: %w", err)
	}
	return size, nil
}

func (wtx *WTX) GetRange(begin, end []byte) ([][]byte, [][]byte, error) {
	rawBegin := fdb.Key(wtx.fkv.makeDataKey(begin))
	rawEnd := fdb.Key(wtx.fkv.makeDataKey(end))
	items, err := wtx.getRange(rawBegin, rawEnd, false, 0)
	if err != nil {
		return nil, nil, err
	}
	var keys, vals [][]byte
	for _, item := range items {
		keys = append(keys, wtx.fkv.trimDataKey(item.Key))
		vals = append(vals, item.Value)
	}
	return keys, vals, nil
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

func (wtx *WTX) SplitRanges(prefix []byte, size int64) ([][]byte, error) {
	rawPrefix := fdb.Key(wtx.fkv.makeDataKey(prefix))
	r, err := fdb.PrefixRange(rawPrefix)
	if err != nil {
		return nil, fmt.Errorf("failed to create prefix range: %w", err)
	}
	keys, err := wtx.getRangeSplitPoints(r.Begin, r.End, size)
	if err != nil {
		return nil, err
	}
	var splitPoints [][]byte
	for _, key := range keys {
		splitPoints = append(splitPoints, wtx.fkv.trimDataKey(key))
	}
	return splitPoints, nil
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
	wtx.txnSize += len(key) + len(val)
	wtx.set(fdb.Key(wtx.fkv.makeDataKey(key)), val)
}

func (wtx *WTX) set(key fdb.KeyConvertible, val []byte) {
	wtx.rawTx.Set(key, val)
}

func (wtx *WTX) Delete(key []byte) {
	wtx.txnSize += len(key)
	wtx.clear(fdb.Key(wtx.fkv.makeDataKey(key)))
}

func (wtx *WTX) Add(key, val []byte) {
	wtx.txnSize += len(key) + len(val)
	wtx.rawTx.Add(fdb.Key(wtx.fkv.makeDataKey(key)), val)
}

func (wtx *WTX) clear(key fdb.KeyConvertible) {
	wtx.rawTx.Clear(key)
}

func (wtx *WTX) DeletePrefix(prefix []byte) {
	wtx.txnSize += len(prefix)
	wtx.clearPrefix(fdb.Key(wtx.fkv.makeDataKey(prefix)))
}

func (wtx *WTX) clearPrefix(prefix fdb.KeyConvertible) {
	r, err := fdb.PrefixRange(prefix.FDBKey())
	if err != nil {
		return
	}
	wtx.rawTx.ClearRange(r)
}

func (wtx *WTX) Scan(prefix []byte, begin []byte, reverse bool) utils.Iter2[[]byte, []byte] {
	wtx.txnSize += len(begin)
	return wtx.fkv.Scan(prefix, begin, reverse, wtx)
}

func (wtx *WTX) ScanUniqueKey(prefix []byte) ([]byte, error) {
	wtx.txnSize += len(prefix)
	r, err := fdb.PrefixRange(wtx.fkv.makeDataKey(prefix))
	if err != nil {
		return nil, fmt.Errorf("failed to create prefix range: %w", err)
	}

	items, err := wtx.getRange(r.Begin, r.End, false, 1)
	if err != nil {
		return nil, err
	}
	if len(items) > 0 {
		return wtx.fkv.trimDataKey(items[0].Key), nil
	}
	return nil, ErrKeyNotFound
}
