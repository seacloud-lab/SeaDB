package kv

import (
	"fmt"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/storage/kv/driver"
	"github.com/seafileltd/sea-db/storage/kv/fdb"
	"github.com/seafileltd/sea-db/storage/kv/pebble"
)

var (
	ErrBaseNotFound      = driver.ErrBaseNotFound
	ErrCrossBaseReadBusy = driver.ErrCrossBaseReadBusy

	backend driver.Driver
)

func Init() error {
	switch option.Storage.Backend {
	case "fdb":
		backend = fdb.NewDriver()
	case "pebble":
		backend = pebble.NewDriver()
	default:
		return fmt.Errorf("unknown backend: %v", option.Storage.Backend)
	}
	err := backend.Start()
	if err != nil {
		return err
	}
	return nil
}

func Shutdown() {
	if backend != nil {
		backend.Stop()
	}
}

func Create(baseID string, info *TemplateInfo) (*KVBase, error) {
	db, err := backend.CreateBase(baseID, info)
	if err != nil {
		return nil, err
	}

	var kv KVBase
	kv.db = db
	return &kv, nil
}

func Open(baseID string) (*KVBase, error) {
	db, err := backend.OpenBase(baseID)
	if err != nil {
		return nil, err
	}

	var kv KVBase
	kv.db = db
	return &kv, nil
}

func Drop(baseID string) error {
	return backend.DropBase(baseID)
}

func List() ([]string, error) {
	return backend.ListBases()
}

func IsTxConflict(err error) bool {
	return backend != nil && backend.IsTxConflict(err)
}

func Backup(name string) error {
	return backend.Backup(name)
}

type KVBase struct {
	db driver.KVBase
}

type TemplateInfo = driver.TemplateInfo

func (base *KVBase) Close() {
	base.db.Close()
}

func (base *KVBase) GetTemplateInfo() *TemplateInfo {
	return base.db.GetTemplateInfo()
}

func (base *KVBase) Get(key []byte) ([]byte, bool, error) {
	rtx, err := base.NewRTX()
	if err != nil {
		return nil, false, err
	}
	defer rtx.Close()
	return rtx.Get(key)
}

func (base *KVBase) Set(key, val []byte) error {
	wtx, err := base.NewWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()
	wtx.Set(key, val)
	return wtx.Commit()
}

func (base *KVBase) Delete(key []byte) error {
	wtx, err := base.NewWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()
	wtx.Delete(key)
	return wtx.Commit()
}

func (base *KVBase) Add(key []byte, num int64) error {
	return base.db.Add(key, num)
}

func (base *KVBase) Size() (int64, error) {
	return base.db.Size()
}

func (base *KVBase) UpdateBaseID(newBaseID string) error {
	return base.db.UpdateBaseID(newBaseID)
}

type Txn driver.RTX

func (base *KVBase) NewRTX() (Txn, error) {
	return base.db.NewRTX()
}

func (base *KVBase) NewFixedRTX() (Txn, error) {
	if fixed, ok := base.db.(driver.FixedSnapshotBase); ok {
		return fixed.NewFixedRTX()
	}
	// Pebble's regular RTX already holds a fixed snapshot.
	return base.NewRTX()
}

type WTX driver.WTX

// GetFromBase reads the source key in tx. If release is non-nil, defer it so
// the key remains protected until the transaction commits or is abandoned.
func GetFromBase(tx WTX, source *KVBase, key []byte) (value []byte, found bool, release func(), err error) {
	reader, ok := tx.(driver.CrossBaseReader)
	if !ok {
		return nil, false, nil, fmt.Errorf("write transaction does not support cross-base reads")
	}
	return reader.GetFromBase(source.db, key)
}

type TxnCounters = driver.TxnCounters
type ExplicitTransaction = driver.ExplicitTransaction
type TxnAborter = driver.TxnAborter
type InTxnAdder = driver.InTxnAdder
type AfterCommitter = driver.AfterCommitter

type SegmentCommitPreparer = driver.SegmentCommitPreparer
type SegmentSnapshotReader = driver.SegmentSnapshotReader
type SegmentPostCommitter = driver.SegmentPostCommitter

func (base *KVBase) NewWTX() (WTX, error) {
	return base.db.NewWTX()
}

func (base *KVBase) NewBatch() driver.Batch {
	return base.db.NewBatch()
}

func (base *KVBase) NewSequence(key []byte) (driver.Sequence, error) {
	return base.db.NewSequence(key)
}
