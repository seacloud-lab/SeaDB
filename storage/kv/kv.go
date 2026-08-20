package kv

import (
	"fmt"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/storage/kv/driver"
	"github.com/seafileltd/sea-db/storage/kv/fdb"
	"github.com/seafileltd/sea-db/storage/kv/pebble"
	"github.com/seafileltd/sea-db/utils"
)

var (
	ErrBaseNotFound = driver.ErrBaseNotFound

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
	return backend.IsTxConflict(err)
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

func (base *KVBase) SetTemplateVersion(version int64) error {
	return base.db.SetTemplateVersion(version)
}

func (base *KVBase) BumpTemplateVersion() error {
	return base.db.BumpTemplateVersion()
}

func (base *KVBase) Get(key []byte) ([]byte, bool, error) {
	return base.db.Get(key)
}

func (base *KVBase) Set(key, val []byte) error {
	return base.db.Set(key, val)
}

func (base *KVBase) Delete(key []byte) error {
	return base.db.Delete(key)
}

func (base *KVBase) Add(key []byte, num int64) error {
	return base.db.Add(key, num)
}

func (base *KVBase) Size() (int64, error) {
	return base.db.Size()
}

type Txn interface {
	Close()
	Commit() error
	CommitIfNeeded(size int) error

	Get(key []byte) ([]byte, bool, error)
	// GetValues retrieves multiple values for the given keys.
	// Missing keys will leave the corresponding value as nil.
	// In practice, keys should be less than 100, as transaction may time out.
	// Also, an error for single key will cause the whole operation to fail.
	GetValues(keys [][]byte) ([][]byte, error)
	// GetPrefixValues retrieves multiple range values for the given prefix keys.
	GetPrefixValues(prefixes [][]byte) ([][][]byte, error)
	Scan(prefix []byte, start []byte, reverse bool) utils.Iter2[[]byte, []byte]

	EstimateSize(prefix []byte) (int64, error)
}

func (base *KVBase) NewRTX() (Txn, error) {
	return base.db.NewRTX()
}

type WTX struct {
	driver.WTX
}

func (base *KVBase) NewWTX() (*WTX, error) {
	wtx, err := base.db.NewWTX()
	if err != nil {
		return nil, err
	}
	return &WTX{wtx}, nil
}

type Batch struct {
	driver.Batch
}

func (base *KVBase) NewBatch() *Batch {
	return &Batch{base.db.NewBatch()}
}

type Sequence struct {
	driver.Sequence
}

func (base *KVBase) NewSequence(key []byte) (*Sequence, error) {
	seq, err := base.db.NewSequence(key)
	if err != nil {
		return nil, err
	}
	return &Sequence{seq}, nil
}
