package fkv

import (
	"encoding/binary"
	"fmt"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

var (
	database fdb.Database
)

func Init() error {
	err := fdb.APIVersion(730)
	if err != nil {
		return fmt.Errorf("failed to set fdb api version: %w", err)
	}
	database, err = fdb.OpenDatabase(option.Storage.FDBClusterFile)
	if err != nil {
		return fmt.Errorf("failed to open fdb: %w", err)
	}
	err = database.Options().SetTransactionTimeout(txTimeout)
	if err != nil {
		return fmt.Errorf("failed to set fdb timeout: %w", err)
	}

	if option.Storage.KeyPrefix != "" {
		baseInfoPrefix = []byte(option.Storage.KeyPrefix + string(baseInfoPrefix))
		basePkeyPrefix = []byte(option.Storage.KeyPrefix + string(basePkeyPrefix))
		baseVersionPrefix = []byte(option.Storage.KeyPrefix + string(baseVersionPrefix))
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
		err := fkv.createBase(nil)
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

	return fkv, nil
}

// CreateBase create a new base with template info.
func CreateBase(baseID string, tplInfo *TemplateInfo) (*FKV, error) {
	fkv := &FKV{
		baseID: baseID,
	}

	err := fkv.createBase(tplInfo)
	if err != nil {
		return nil, err
	}

	err = fkv.loadBaseInfo()
	if err != nil {
		return nil, err
	}

	if option.Storage.KeyPrefix != "" {
		fkv.dataPrefix = []byte(option.Storage.KeyPrefix)
	}
	fkv.dataPrefix = append(fkv.dataPrefix, '\x02')
	fkv.dataPrefix = binary.LittleEndian.AppendUint32(fkv.dataPrefix, fkv.info.PKey)

	return fkv, nil
}

// Close is a no-op (kept for telemetry/testing)
func (fkv *FKV) Close() {
	// do nothing
}
