package pebble

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/storage/kv/driver"

	"github.com/bytedance/sonic"
	"github.com/cockroachdb/pebble/v2"
)

const (
	wtxLockTimeout time.Duration = 5 * time.Second
)

var (
	database *pebble.DB

	createBaseLock sync.Mutex
)

type Driver struct {
}

func NewDriver() *Driver {
	return new(Driver)
}

func (d *Driver) Start() error {
	dir := filepath.Join(option.Storage.DataDir, "base")
	config := pebble.Options{
		Logger: newQuietLogger(),
	}

	db, err := pebble.Open(dir, &config)
	if err != nil {
		return fmt.Errorf("failed to open pebble: %w", err)
	}
	database = db

	if option.Storage.KeyPrefix != "" {
		baseInfoPrefix = []byte(option.Storage.KeyPrefix + string(baseInfoPrefix))
		basePkeyPrefix = []byte(option.Storage.KeyPrefix + string(basePkeyPrefix))
	}

	return nil
}

func (d *Driver) Stop() {
	if database != nil {
		database.Close()
	}
}

func (d *Driver) CreateBase(baseID string, tplInfo *driver.TemplateInfo) (driver.KVBase, error) {
	base := d.newBase(baseID)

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
	base := d.newBase(baseID)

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

	wtx.delete(makeBaseInfoKey(baseID))
	wtx.delete(makeBasePkeyKey(base.info.PKey))
	wtx.deletePrefix(base.makeDataKey(nil))
	err = wtx.Commit()
	if err != nil {
		return err
	}

	return nil
}

func (d *Driver) ListBases() ([]string, error) {
	var baseIDs []string
	prefix := makeBaseInfoKey("")

	snapshot := database.NewSnapshot()
	defer snapshot.Close()
	it := scan(snapshot, prefix, nil, false)
	for key := range it.Range() {
		baseIDs = append(baseIDs, string(key[len(prefix):]))
	}
	if it.Error() != nil {
		return nil, it.Error()
	}

	return baseIDs, nil
}

type KVBase struct {
	id   string
	info driver.BaseInfo

	// dataPrefix cached prefix for data keys.
	dataPrefix []byte

	// wtxLock is used to synchronize write transactions, as Pebble does not
	// support concurrent control.
	wtxLock TimeoutLock
}

func (d *Driver) newBase(baseID string) *KVBase {
	base := &KVBase{id: baseID}
	base.wtxLock = newTimeoutLock(baseID, wtxLockTimeout)
	return base
}

func (base *KVBase) Close() {
	// do nothing
}

func (base *KVBase) createBase(tplInfo *driver.TemplateInfo) error {
	createBaseLock.Lock()
	defer createBaseLock.Unlock()

	rtx, err := base.newRTX()
	if err != nil {
		return err
	}
	defer rtx.Close()

	key := makeBaseInfoKey(base.id)
	_, found, err := rtx.get(key)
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
		_, found, err := rtx.get(key)
		if err != nil {
			return err
		} else if found {
			// pkey already exists, try again
			continue
		}

		err = base.initBaseInfo(pkey, tplInfo)
		if err != nil {
			return err
		}

		return nil
	}

	return fmt.Errorf("reached max attempts to create base")
}

func (base *KVBase) initBaseInfo(pkey uint32, tplInfo *driver.TemplateInfo) error {
	info := driver.BaseInfo{
		PKey:    pkey,
		TplInfo: tplInfo,
	}
	val, err := sonic.Marshal(info)
	if err != nil {
		return fmt.Errorf("failed to marshal base info: %w", err)
	}

	wtx, err := base.newWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	wtx.set(makeBaseInfoKey(base.id), val)
	wtx.set(makeBasePkeyKey(pkey), []byte(base.id))

	err = wtx.Commit()
	if err != nil {
		return err
	}

	return nil
}

func (base *KVBase) loadBaseInfo() error {
	key := makeBaseInfoKey(base.id)
	val, ref, err := database.Get(key)
	if err == pebble.ErrNotFound {
		return driver.ErrBaseNotFound
	} else if err != nil {
		return fmt.Errorf("failed to get key %#v: %w", string(key), err)
	}
	defer ref.Close()

	err = sonic.Unmarshal(val, &base.info)
	if err != nil {
		return fmt.Errorf("failed to unmarshal base info: %w", err)
	}
	return nil
}

func (base *KVBase) getBaseInfoKeyForWrite(wtx *WTX) ([]byte, error) {
	baseID, found, err := wtx.get(makeBasePkeyKey(base.info.PKey))
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, driver.ErrBaseNotFound
	}
	return makeBaseInfoKey(string(baseID)), nil
}

func (base *KVBase) UpdateBaseID(newBaseID string) error {
	// Serialize with base creation to reserve the target ID until the rename commits.
	createBaseLock.Lock()
	defer createBaseLock.Unlock()

	wtx, err := base.newWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	val, err := sonic.Marshal(base.info)
	if err != nil {
		return fmt.Errorf("failed to marshal base info: %w", err)
	}

	newKey := makeBaseInfoKey(newBaseID)
	_, found, err := wtx.get(newKey)
	if err != nil {
		return err
	} else if found {
		return driver.ErrBaseExists
	}

	oldKey, err := base.getBaseInfoKeyForWrite(wtx)
	if err != nil {
		return err
	}
	wtx.set(newKey, val)
	wtx.delete(oldKey)
	wtx.set(makeBasePkeyKey(base.info.PKey), []byte(newBaseID))

	err = wtx.Commit()
	if err != nil {
		return err
	}

	return nil
}

func (base *KVBase) Size() (int64, error) {
	lower, upper := makeBounds(base.makeDataKey(nil))
	size, err := database.EstimateDiskUsage(lower, upper)
	if err != nil {
		return 0, fmt.Errorf("failed to estimate disk usage: %w", err)
	}
	return int64(size), nil
}

func (base *KVBase) GetTemplateInfo() *driver.TemplateInfo {
	return base.info.TplInfo
}

func (base *KVBase) SetTemplateVersion(version int64) error {
	if base.info.TplInfo == nil {
		return nil
	}

	createBaseLock.Lock()
	defer createBaseLock.Unlock()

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
	err = wtx.Commit()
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

	createBaseLock.Lock()
	defer createBaseLock.Unlock()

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
	err = wtx.Commit()
	if err != nil {
		base.info.TplInfo.TemplateVersion--
		return err
	}

	return nil
}
