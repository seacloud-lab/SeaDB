package fkv

import (
	"encoding/binary"
	"fmt"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

const (
	txTTL time.Duration = 4 * time.Second
)

var (
	database fdb.Database
)

func Init() error {
	err := fdb.APIVersion(730)
	if err != nil {
		return fmt.Errorf("failed to set fdb api version: %w", err)
	}
	database, err = fdb.OpenDefault()
	if err != nil {
		return fmt.Errorf("failed to open fdb: %w", err)
	}
	return nil
}

func Shutdown() {
	database.Close()
}

type FKV struct {
	baseID string
	info   BaseInfo

	dataPrefix []byte

	rtx   *fdb.Snapshot
	rtxAt time.Time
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

	fkv.dataPrefix = make([]byte, 5)
	fkv.dataPrefix[0] = '\x02'
	binary.LittleEndian.PutUint32(fkv.dataPrefix[1:], fkv.info.PKey)

	return fkv, nil
}

func (fkv *FKV) Close() {
}

func (fkv *FKV) get(key []byte) ([]byte, error) {
	if fkv.rtx == nil || time.Since(fkv.rtxAt) > txTTL {
		tx, err := database.CreateTransaction()
		if err != nil {
			return nil, fmt.Errorf("failed to create fdb tx: %w", err)
		}
		ss := tx.Snapshot()

		fkv.rtx = &ss
		fkv.rtxAt = time.Now()
	}

	val, err := fkv.rtx.Get(fdb.Key(key)).Get()
	if err != nil {
		return nil, fmt.Errorf("failed to get fdb key %q: %w", key, err)
	}

	return val, nil
}

func (fkv *FKV) set(key, val []byte) error {
	tx, err := database.CreateTransaction()
	if err != nil {
		return fmt.Errorf("failed to create fdb tx: %w", err)
	}

	tx.Set(fdb.Key(key), val)

	fkv.stepVersion(tx)
	err = tx.Commit().Get()
	if err != nil {
		return fmt.Errorf("failed to set fdb key %q: %w", key, err)
	}
	fkv.resetRtx()

	return nil
}

func (fkv *FKV) delete(key []byte) error {
	tx, err := database.CreateTransaction()
	if err != nil {
		return fmt.Errorf("failed to create fdb tx: %w", err)
	}

	tx.Clear(fdb.Key(key))

	fkv.stepVersion(tx)
	err = tx.Commit().Get()
	if err != nil {
		return fmt.Errorf("failed to del fdb key %q: %w", key, err)
	}
	fkv.resetRtx()

	return nil
}

func (fkv *FKV) stepVersion(tx fdb.Transaction) {
	tx.Add(
		fdb.Key(makeBaseVersionKey(fkv.info.PKey)),
		[]byte("\x01\x00\x00\x00\x00\x00\x00\x00"),
	)
}

func (fkv *FKV) resetRtx() {
	if fkv.rtx != nil {
		fkv.rtx = nil
		fkv.rtxAt = time.Time{}
	}
}
