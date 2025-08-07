package fkv

import (
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

const (
	txTTL time.Duration = 4 * time.Second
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

	tx struct {
		mutex sync.Mutex
		pool  []*RTX

		// lastWrite holds the timestamp of the most recent write operation.
		// To guarantee that the next read transaction sees this write,
		// we track lastWrite and purge any read transactions that have expired.
		lastWrite time.Time
	}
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

func (fkv *FKV) Close() {
	// do nothing
}

type RTX struct {
	fdb.Snapshot
	fkv    *FKV
	expire time.Time
}

func (fkv *FKV) beginRTX() (*RTX, error) {
	fkv.tx.mutex.Lock()
	defer fkv.tx.mutex.Unlock()

	fkv.purgeExpiredRTX()

	if len(fkv.tx.pool) > 0 {
		rtx := fkv.tx.pool[0]
		fkv.tx.pool = fkv.tx.pool[1:]
		return rtx, nil
	}

	tx, err := database.CreateTransaction()
	if err != nil {
		return nil, fmt.Errorf("failed to create fdb tx: %w", err)
	}

	rtx := &RTX{
		Snapshot: tx.Snapshot(),
		fkv:      fkv,
		expire:   time.Now().Add(txTTL),
	}

	return rtx, nil
}

func (rtx *RTX) close() {
	rtx.fkv.tx.mutex.Lock()
	defer rtx.fkv.tx.mutex.Unlock()

	i, _ := slices.BinarySearchFunc(rtx.fkv.tx.pool, rtx,
		func(e, t *RTX) int { return e.expire.Compare(t.expire) },
	)
	rtx.fkv.tx.pool = slices.Insert(rtx.fkv.tx.pool, i, rtx)

	rtx.fkv.purgeExpiredRTX()
}

type WTX struct {
	fdb.Transaction
	fkv *FKV
}

func (fkv *FKV) beginWTX() (*WTX, error) {
	tx, err := database.CreateTransaction()
	if err != nil {
		return nil, fmt.Errorf("failed to create fdb tx: %w", err)
	}
	wtx := &WTX{
		Transaction: tx,
		fkv:         fkv,
	}
	return wtx, nil
}

func (wtx *WTX) close() {
	// do nothing
}

func (wtx *WTX) Commit() error {
	wtx.Add(fdb.Key(makeBaseVersionKey(wtx.fkv.info.PKey)), txVersion)

	err := wtx.Transaction.Commit().Get()

	wtx.fkv.tx.mutex.Lock()
	defer wtx.fkv.tx.mutex.Unlock()
	wtx.fkv.updateLastWrite()

	if err != nil {
		return fmt.Errorf("failed to commit fdb tx: %w", err)
	}
	return nil
}

func (fkv *FKV) updateLastWrite() {
	fkv.tx.lastWrite = time.Now()
}

func (fkv *FKV) purgeExpiredRTX() {
	t := time.Now()

	s := fkv.tx.lastWrite.Add(txTTL)
	if s.After(t) {
		t = s
	}

	for i, rtx := range fkv.tx.pool {
		if rtx.expire.After(t) {
			fkv.tx.pool = fkv.tx.pool[i:]
			return
		}
	}

	fkv.tx.pool = nil
}

func (fkv *FKV) get(key []byte) ([]byte, error) {
	rtx, err := fkv.beginRTX()
	if err != nil {
		return nil, err
	}
	defer rtx.close()

	val, err := rtx.Get(fdb.Key(key)).Get()
	if err != nil {
		return nil, fmt.Errorf("failed to get fdb key %#v: %w", string(key), err)
	}
	return val, nil
}

func (fkv *FKV) set(key, val []byte) error {
	wtx, err := fkv.beginWTX()
	if err != nil {
		return err
	}
	defer wtx.close()

	wtx.Set(fdb.Key(key), val)

	err = wtx.Commit()
	if err != nil {
		return fmt.Errorf("failed to set fdb key %#v: %w", string(key), err)
	}
	return nil
}

func (fkv *FKV) delete(key []byte) error {
	wtx, err := fkv.beginWTX()
	if err != nil {
		return err
	}
	defer wtx.close()

	wtx.Clear(fdb.Key(key))

	err = wtx.Commit()
	if err != nil {
		return fmt.Errorf("failed to del fdb key %#v: %w", string(key), err)
	}
	return nil
}
