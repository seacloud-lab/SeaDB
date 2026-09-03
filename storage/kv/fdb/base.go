package fdb

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/storage/kv/driver"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/bytedance/sonic"
)

var (
	database fdb.Database
)

type Driver struct {
}

func NewDriver() *Driver {
	return new(Driver)
}

func (d *Driver) Start() error {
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

func (d *Driver) Stop() {
	database.Close()
}

func (d *Driver) CreateBase(baseID string, tplInfo *driver.TemplateInfo) (driver.KVBase, error) {
	base := &KVBase{baseID: baseID}

	err := base.createBase(tplInfo)
	if err != nil {
		return nil, err
	}

	err = base.loadBaseInfo()
	if err != nil {
		return nil, err
	}

	if option.Storage.KeyPrefix != "" {
		base.dataPrefix = []byte(option.Storage.KeyPrefix)
	}
	base.dataPrefix = append(base.dataPrefix, '\x02')
	base.dataPrefix = binary.LittleEndian.AppendUint32(base.dataPrefix, base.info.PKey)

	return base, nil
}

func (d *Driver) OpenBase(baseID string) (driver.KVBase, error) {
	return d.openBase(baseID)
}

func (d *Driver) openBase(baseID string) (*KVBase, error) {
	base := &KVBase{baseID: baseID}

	err := base.loadBaseInfo()
	if err != nil {
		return nil, err
	}

	if option.Storage.KeyPrefix != "" {
		base.dataPrefix = []byte(option.Storage.KeyPrefix)
	}
	base.dataPrefix = append(base.dataPrefix, '\x02')
	base.dataPrefix = binary.LittleEndian.AppendUint32(base.dataPrefix, base.info.PKey)

	return base, nil
}

func (d *Driver) DropBase(baseID string) error {
	base, err := d.openBase(baseID)
	if errors.Is(err, driver.ErrBaseNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	defer base.Close()

	wtx, err := base.newWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	wtx.clear(fdb.Key(makeBaseInfoKey(baseID)))
	wtx.clear(fdb.Key(makeBasePkeyKey(base.info.PKey)))
	// wtx.clear(fdb.Key(makeBaseVersionKey(base.info.PKey)))
	wtx.clearPrefix(fdb.Key(base.makeDataKey(nil)))

	err = wtx.tx.Commit().Get()
	if err != nil {
		return fmt.Errorf("failed to commit fdb tx: %w", err)
	}
	return nil
}

func (d *Driver) ListBases() ([]string, error) {
	bases := []string{}
	prefix, _ := fdb.PrefixRange(baseInfoPrefix)
	_, err := database.ReadTransact(func(tr fdb.ReadTransaction) (interface{}, error) {
		it := tr.GetRange(prefix, fdb.RangeOptions{}).Iterator()

		for it.Advance() {
			kv, err := it.Get()
			if err != nil {
				return nil, err
			}
			bases = append(bases, string(kv.Key[len(baseInfoPrefix):]))
		}

		return nil, nil
	})
	if err != nil {
		return nil, err
	}
	return bases, nil
}

type KVBase struct {
	baseID string
	info   driver.BaseInfo

	// dataPrefix cached prefix for data keys.
	dataPrefix []byte
}

// Close is a no-op (kept for telemetry/testing)
func (base *KVBase) Close() {
	// do nothing
}

func (base *KVBase) createBase(tplInfo *driver.TemplateInfo) error {
	wtx, err := base.newWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	key := makeBaseInfoKey(base.baseID)
	_, found, err := wtx.get(fdb.Key(key))
	if err != nil {
		return err
	} else if found {
		if tplInfo != nil {
			return driver.ErrBaseExists
		}
		return nil
	}

	for range 100 {
		pkey := rand.Uint32()

		key := makeBasePkeyKey(pkey)
		_, found, err := wtx.get(fdb.Key(key))
		if err != nil {
			return err
		} else if found {
			// pkey already exists, try again
			continue
		}

		err = base.initBaseInfo(pkey, tplInfo, wtx)
		if err != nil {
			return err
		}

		return nil
	}

	return fmt.Errorf("reached max attempts to create base")
}

func (base *KVBase) initBaseInfo(pkey uint32, tplInfo *driver.TemplateInfo, wtx *WTX) error {
	info := driver.BaseInfo{
		PKey:    pkey,
		TplInfo: tplInfo,
	}
	val, err := sonic.Marshal(info)
	if err != nil {
		return fmt.Errorf("failed to marshal base info: %w", err)
	}

	wtx.set(fdb.Key(makeBaseInfoKey(base.baseID)), val)
	wtx.set(fdb.Key(makeBasePkeyKey(pkey)), []byte(base.baseID))
	// wtx.set(fdb.Key(makeBaseVersionKey(pkey)), make([]byte, 8))

	err = wtx.tx.Commit().Get()
	if err != nil {
		return err
	}

	return nil
}

func (base *KVBase) loadBaseInfo() error {
	rtx, err := base.newRTX()
	if err != nil {
		return err
	}
	defer rtx.Close()

	key := makeBaseInfoKey(base.baseID)
	val, found, err := rtx.get(fdb.Key(key))
	if err != nil {
		return err
	} else if !found {
		return driver.ErrBaseNotFound
	}

	err = sonic.Unmarshal(val, &base.info)
	if err != nil {
		return fmt.Errorf("failed to unmarshal base info: %w", err)
	}
	return nil
}

func (base *KVBase) getBaseInfoKeyForWrite(wtx *WTX) (fdb.Key, error) {
	baseID, found, err := wtx.get(fdb.Key(makeBasePkeyKey(base.info.PKey)))
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, driver.ErrBaseNotFound
	}
	return fdb.Key(makeBaseInfoKey(string(baseID))), nil
}

func (base *KVBase) UpdateBaseID(newBaseID string) error {
	wtx, err := base.newWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	val, err := sonic.Marshal(base.info)
	if err != nil {
		return err
	}

	newKey := makeBaseInfoKey(newBaseID)
	_, found, err := wtx.get(fdb.Key(newKey))
	if err != nil {
		return err
	} else if found {
		return driver.ErrBaseExists
	}

	oldKey, err := base.getBaseInfoKeyForWrite(wtx)
	if err != nil {
		return err
	}
	wtx.set(fdb.Key(newKey), val)
	wtx.clear(oldKey)
	wtx.set(fdb.Key(makeBasePkeyKey(base.info.PKey)), []byte(newBaseID))

	err = wtx.tx.Commit().Get()
	if err != nil {
		return err
	}

	return nil
}

func (base *KVBase) Size() (int64, error) {
	rtx, err := base.newRTX()
	if err != nil {
		return 0, err
	}
	defer rtx.Close()

	size, err := rtx.EstimateSize(nil)
	if err != nil {
		return 0, fmt.Errorf("failed to get estimated range size: %w", err)
	}
	return size, nil
}

func (base *KVBase) GetTemplateInfo() *driver.TemplateInfo {
	return base.info.TplInfo
}

func (base *KVBase) SetTemplateVersion(version int64) error {
	if base.info.TplInfo == nil {
		return nil
	}

	wtx, err := base.newWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	oldVersion := base.info.TplInfo.TemplateVersion
	base.info.TplInfo.TemplateVersion = version

	val, err := sonic.Marshal(base.info)
	if err != nil {
		base.info.TplInfo.TemplateVersion = oldVersion
		return fmt.Errorf("failed to marshal base info: %w", err)
	}

	key, err := base.getBaseInfoKeyForWrite(wtx)
	if err != nil {
		base.info.TplInfo.TemplateVersion = oldVersion
		return err
	}
	wtx.set(key, val)
	err = wtx.tx.Commit().Get()
	if err != nil {
		base.info.TplInfo.TemplateVersion = oldVersion
		return err
	}

	return nil
}

func (base *KVBase) BumpTemplateVersion() error {
	if base.info.TplInfo == nil {
		return nil
	}

	wtx, err := base.newWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	base.info.TplInfo.TemplateVersion++

	val, err := sonic.Marshal(base.info)
	if err != nil {
		base.info.TplInfo.TemplateVersion--
		return fmt.Errorf("failed to marshal base info: %w", err)
	}

	key, err := base.getBaseInfoKeyForWrite(wtx)
	if err != nil {
		base.info.TplInfo.TemplateVersion--
		return err
	}
	wtx.set(key, val)
	err = wtx.tx.Commit().Get()
	if err != nil {
		base.info.TplInfo.TemplateVersion--
		return err
	}

	return nil
}

func (base *KVBase) MaxVersion() (uint64, error) {
	return 0, nil
	/*
		rtx, err := base.newRTX()
		if err != nil {
			return 0, err
		}
		defer rtx.Close()

		key := makeBaseVersionKey(base.info.PKey)
		val, err := rtx.get(fdb.Key(key))
		if err != nil {
			return 0, err
		} else if val == nil {
			return 0, nil
		}

		version := binary.LittleEndian.Uint64(val)
		return version, nil
	*/
}
