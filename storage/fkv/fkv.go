package fkv

import (
	"encoding/binary"
	"fmt"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

const (
	RangeLimit = 100

	txTTL     time.Duration = 4 * time.Second
	txTimeout int64         = 5000 // milliseconds
)

var (
	database  fdb.Database
	txVersion = []byte("\x01\x00\x00\x00\x00\x00\x00\x00")
)

func Init() error {
	err := fdb.APIVersion(730)
	if err != nil {
		return fmt.Errorf("failed to set fdb api version: %w", err)
	}
	database, err = fdb.OpenDatabase(option.Storage.ClusterFile)
	if err != nil {
		return fmt.Errorf("failed to open fdb: %w", err)
	}
	err = database.Options().SetTransactionTimeout(txTimeout)
	if err != nil {
		return fmt.Errorf("failed to set fdb timeout: %w", err)
	}

	if option.Storage.KeyPrefix != "" {
		baseInfoPrefix = trimCapacity([]byte(option.Storage.KeyPrefix + string(baseInfoPrefix)))
		basePkeyPrefix = trimCapacity([]byte(option.Storage.KeyPrefix + string(basePkeyPrefix)))
		baseVersionPrefix = trimCapacity([]byte(option.Storage.KeyPrefix + string(baseVersionPrefix)))
	}

	return nil
}

func Shutdown() {
	database.Close()
}

type FKV struct {
	baseID string
	info   BaseInfo

	// dataPrefix cached prefix for data keys.
	dataPrefix []byte
}

func Open(baseID string, create bool) (*FKV, error) {
	fkv := &FKV{
		baseID: baseID,
	}

	if create {
		err := fkv.createBase()
		if err != nil {
			return nil, err
		}
	}

	err := fkv.loadBaseInfo()
	if err != nil {
		return nil, err
	}

	if option.Storage.KeyPrefix != "" {
		fkv.dataPrefix = []byte(option.Storage.KeyPrefix)
	}
	fkv.dataPrefix = append(fkv.dataPrefix, '\x02')
	fkv.dataPrefix = binary.LittleEndian.AppendUint32(fkv.dataPrefix, fkv.info.PKey)
	fkv.dataPrefix = trimCapacity(fkv.dataPrefix)

	return fkv, nil
}

// Close is left for testing and telemetry purposes.
func (fkv *FKV) Close() {
	// do nothing
}

// RTX provides a read-only transaction.
// It automatically recreates the underlying transaction if it expires.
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

// Close is left for testing and telemetry purposes.
func (rtx *RTX) Close() {
	// do nothing
}

func (rtx *RTX) get(key fdb.KeyConvertible) ([]byte, error) {
	rtx.renew()

	val, err := rtx.rawSs.Get(key).Get()
	if err != nil {
		return nil, fmt.Errorf("failed to get fdb key %v: %w", key.FDBKey().String(), err)
	}
	return val, nil
}

func (rtx *RTX) getRange(begin, end fdb.KeyConvertible, reverse bool) ([]fdb.KeyValue, error) {
	rtx.renew()

	r := fdb.KeyRange{Begin: begin, End: end}
	o := fdb.RangeOptions{Reverse: reverse, Limit: RangeLimit}
	items, err := rtx.rawSs.GetRange(r, o).GetSliceWithError()
	if err != nil {
		return nil, fmt.Errorf("failed to get fdb range: %w", err)
	}
	return items, nil
}

func (rtx *RTX) getEstimatedRangeSizeBytes(prefix fdb.KeyConvertible) (int64, error) {
	rtx.renew()

	r, err := fdb.PrefixRange(prefix.FDBKey())
	if err != nil {
		return 0, fmt.Errorf("failed to create prefix range: %w", err)
	}
	size, err := rtx.rawSs.GetEstimatedRangeSizeBytes(r).Get()
	if err != nil {
		return 0, fmt.Errorf("failed to get fdb size: %w", err)
	}
	return size, nil
}

func (rtx *RTX) renew() {
	if time.Until(rtx.expire) < 0 {
		rtx.rawTx.Reset()
		rtx.expire = time.Now().Add(txTTL)
	}
}

// WTX offers the read-write transaction at a lower abstraction level. Users
// must manage transaction timeouts and size limits.
// For most scenarios, RTX, Iterator, or Batch are recommended instead.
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

// Close is left for testing and telemetry purposes.
func (wtx *WTX) Close() {
	// do nothing
}

func (wtx *WTX) get(key fdb.KeyConvertible) ([]byte, error) {
	val, err := wtx.rawTx.Get(key).Get()
	if err != nil {
		return nil, fmt.Errorf("failed to get fdb key %v: %w", key.FDBKey().String(), err)
	}
	return val, nil
}

func (wtx *WTX) set(key fdb.KeyConvertible, val []byte) {
	wtx.rawTx.Set(key, val)
}

func (wtx *WTX) clear(key fdb.KeyConvertible) {
	wtx.rawTx.Clear(key)
}

func (wtx *WTX) clearPrefix(prefix fdb.KeyConvertible) {
	r, err := fdb.PrefixRange(prefix.FDBKey())
	if err != nil {
		return
	}
	wtx.rawTx.ClearRange(r)
}

func (wtx *WTX) Commit() error {
	key := makeBaseVersionKey(wtx.fkv.info.PKey)
	wtx.rawTx.Add(fdb.Key(key), txVersion)
	err := wtx.rawTx.Commit().Get()
	if err != nil {
		return fmt.Errorf("failed to commit fdb tx: %w", err)
	}
	return nil
}
