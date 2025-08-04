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
			continue
		}

		ok, err := fkv.initBaseInfo(pkey)
		if err != nil {
			return err
		} else if !ok {
			continue
		}

		return nil
	}

	return fmt.Errorf("reached max attempts to create base")
}

func (fkv *FKV) initBaseInfo(pkey uint32) (bool, error) {
	tx, err := database.CreateTransaction()
	if err != nil {
		return false, fmt.Errorf("failed to create fdb tx: %w", err)
	}

	key := makeBaseInfoKey(fkv.baseID)
	val, err := tx.Get(fdb.Key(key)).Get()
	if err != nil {
		return false, fmt.Errorf("failed to get fdb key %q: %w", key, err)
	}
	if val != nil {
		return true, nil // base info already exists
	}
	key = makeBasePkeyKey(pkey)
	val, err = tx.Get(fdb.Key(key)).Get()
	if err != nil {
		return false, fmt.Errorf("failed to get fdb key %q: %w", key, err)
	}
	if val != nil {
		return false, nil // base pkey already exists
	}

	info := BaseInfo{
		PKey: pkey,
	}
	val, err = json.Marshal(info)
	if err != nil {
		return false, fmt.Errorf("failed to marshal json: %w", err)
	}

	tx.Set(fdb.Key(makeBaseInfoKey(fkv.baseID)), val)
	tx.Set(fdb.Key(makeBasePkeyKey(pkey)), []byte(fkv.baseID))
	tx.Set(fdb.Key(makeBaseVersionKey(pkey)), make([]byte, 8))

	err = tx.Commit().Get()
	if isConflictError(err) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("failed to commit fdb tx: %w", err)
	}
	fkv.resetRtx()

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

func (fkv *FKV) MaxVersion() (uint64, error) {
	val, err := fkv.get(makeBaseVersionKey(fkv.info.PKey))
	if err != nil {
		return 0, err
	}
	version := binary.LittleEndian.Uint64(val)
	return version, nil
}
