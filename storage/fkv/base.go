package fkv

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

var (
	ErrBaseNotFound = errors.New("base not found")
)

type BaseInfo struct {
	PKey uint32 `json:"pkey,string"`
}

func (fkv *FKV) createBase() error {
	val, err := fkv.get(makeBaseInfoKey(fkv.baseID))
	if err != nil {
		return err
	} else if val != nil {
		return nil
	}

	for range 100 {
		pkey := rand.Uint32()

		val, err := fkv.get(makeBasePkeyKey(pkey))
		if err != nil {
			return err
		} else if val != nil {
			// pkey already exists, try again
			continue
		}

		ok, err := fkv.initBaseInfo(pkey)
		if err != nil {
			return err
		} else if !ok {
			// conflict, try again
			continue
		}

		return nil
	}

	return fmt.Errorf("reached max attempts to create base")
}

func (fkv *FKV) initBaseInfo(pkey uint32) (bool, error) {
	wtx, err := fkv.beginWTX()
	if err != nil {
		return false, err
	}
	defer wtx.close()

	key := makeBaseInfoKey(fkv.baseID)
	val, err := wtx.Get(fdb.Key(key)).Get()
	if err != nil {
		return false, fmt.Errorf("failed to get fdb key %#v: %w", string(key), err)
	}
	if val != nil {
		return true, nil // base info already exists
	}
	key = makeBasePkeyKey(pkey)
	val, err = wtx.Get(fdb.Key(key)).Get()
	if err != nil {
		return false, fmt.Errorf("failed to get fdb key %#v: %w", string(key), err)
	}
	if val != nil {
		return false, nil // base pkey already exists
	}

	info := BaseInfo{
		PKey: pkey,
	}
	val, err = json.Marshal(info)
	if err != nil {
		return false, fmt.Errorf("failed to marshal base info: %w", err)
	}

	wtx.Set(fdb.Key(makeBaseInfoKey(fkv.baseID)), val)
	wtx.Set(fdb.Key(makeBasePkeyKey(pkey)), []byte(fkv.baseID))
	wtx.Set(fdb.Key(makeBaseVersionKey(pkey)), make([]byte, 8))

	err = wtx.Transaction.Commit().Get()

	fkv.tx.mutex.Lock()
	defer fkv.tx.mutex.Unlock()
	fkv.updateLastWrite()

	if isConflictError(err) {
		return false, nil
	} else if err != nil {
		return false, err
	}

	return true, nil
}

func (fkv *FKV) loadBaseInfo() error {
	val, err := fkv.get(makeBaseInfoKey(fkv.baseID))
	if err != nil {
		return err
	} else if val == nil {
		return ErrBaseNotFound
	}
	err = json.Unmarshal(val, &fkv.info)
	if err != nil {
		return fmt.Errorf("failed to unmarshal base info: %w", err)
	}
	return nil
}

func DropBase(baseID string) error {
	fkv, err := Open(baseID, false)
	if errors.Is(err, ErrBaseNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	defer fkv.Close()

	wtx, err := fkv.beginWTX()
	if err != nil {
		return err
	}
	defer wtx.close()

	wtx.Clear(fdb.Key(makeBaseInfoKey(baseID)))
	wtx.Clear(fdb.Key(makeBasePkeyKey(fkv.info.PKey)))
	wtx.Clear(fdb.Key(makeBaseVersionKey(fkv.info.PKey)))

	r, err := fdb.PrefixRange(fkv.makeDataKey(nil))
	if err != nil {
		return err
	}
	wtx.ClearRange(r)

	err = wtx.Transaction.Commit().Get()
	if err != nil {
		return fmt.Errorf("failed to commit fdb tx: %w", err)
	}
	return nil
}

func (fkv *FKV) MaxVersion() (uint64, error) {
	val, err := fkv.get(makeBaseVersionKey(fkv.info.PKey))
	if err != nil {
		return 0, err
	} else if val == nil {
		return 0, nil
	}
	version := binary.LittleEndian.Uint64(val)
	return version, nil
}

func (fkv *FKV) Size() (int64, error) {
	rtx, err := fkv.beginRTX()
	if err != nil {
		return 0, err
	}
	defer rtx.close()

	r, err := fdb.PrefixRange(fkv.makeDataKey(nil))
	if err != nil {
		return 0, err
	}
	size, err := rtx.GetEstimatedRangeSizeBytes(r).Get()
	if err != nil {
		return 0, fmt.Errorf("failed to get estimated range size: %w", err)
	}

	return size, nil
}
