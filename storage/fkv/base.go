package fkv

import (
	"errors"
	"fmt"
	"math/rand/v2"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/bytedance/sonic"
)

var (
	ErrBaseNotFound = errors.New("base not found")
	ErrBaseExists   = errors.New("base exists")
)

type BaseInfo struct {
	PKey    uint32        `json:"pkey,string"`
	TplInfo *TemplateInfo `json:"template_info,omitempty"`
}

func (fkv *FKV) createBase(tplInfo *TemplateInfo) error {
	wtx, err := fkv.NewWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	key := makeBaseInfoKey(fkv.baseID)
	val, err := wtx.get(fdb.Key(key))
	if err != nil {
		return err
	} else if val != nil {
		if tplInfo != nil {
			return ErrBaseExists
		}
		return nil
	}

	for range 100 {
		pkey := rand.Uint32()

		key := makeBasePkeyKey(pkey)
		val, err := wtx.get(fdb.Key(key))
		if err != nil {
			return err
		} else if val != nil {
			// pkey already exists, try again
			continue
		}

		err = fkv.initBaseInfo(pkey, tplInfo, wtx)
		if err != nil {
			return err
		}

		return nil
	}

	return fmt.Errorf("reached max attempts to create base")
}

func (fkv *FKV) initBaseInfo(pkey uint32, tplInfo *TemplateInfo, wtx *WTX) error {
	info := BaseInfo{
		PKey:    pkey,
		TplInfo: tplInfo,
	}
	val, err := sonic.Marshal(info)
	if err != nil {
		return fmt.Errorf("failed to marshal base info: %w", err)
	}

	wtx.set(fdb.Key(makeBaseInfoKey(fkv.baseID)), val)
	wtx.set(fdb.Key(makeBasePkeyKey(pkey)), []byte(fkv.baseID))
	// wtx.set(fdb.Key(makeBaseVersionKey(pkey)), make([]byte, 8))

	err = wtx.rawTx.Commit().Get()
	if err != nil {
		return err
	}

	return nil
}

func (fkv *FKV) loadBaseInfo() error {
	rtx, err := fkv.NewRTX()
	if err != nil {
		return err
	}
	defer rtx.Close()

	key := makeBaseInfoKey(fkv.baseID)
	val, err := rtx.get(fdb.Key(key))
	if err != nil {
		return err
	} else if val == nil {
		return ErrBaseNotFound
	}

	err = sonic.Unmarshal(val, &fkv.info)
	if err != nil {
		return fmt.Errorf("failed to unmarshal base info: %w", err)
	}
	return nil
}

func ListBases() ([]string, error) {
	bases := []string{}
	prefix, _ := fdb.PrefixRange(baseInfoPrefix)
	_, err := database.ReadTransact(func(tr fdb.ReadTransaction) (interface{}, error) {
		it := tr.GetRange(prefix, fdb.RangeOptions{}).Iterator()

		for it.Advance() {
			kv, err := it.Get()
			if err != nil {
				return nil, err
			}
			if len(kv.Key) < 2 {
				continue
			}
			bases = append(bases, string(kv.Key[2:]))
		}

		return nil, nil
	})
	if err != nil {
		return nil, err
	}

	return bases, nil
}

func DropBase(baseID string) error {
	fkv, err := Open(baseID, false)
	if errors.Is(err, ErrBaseNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	defer fkv.Close()

	wtx, err := fkv.NewWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	wtx.clear(fdb.Key(makeBaseInfoKey(baseID)))
	wtx.clear(fdb.Key(makeBasePkeyKey(fkv.info.PKey)))
	// wtx.clear(fdb.Key(makeBaseVersionKey(fkv.info.PKey)))
	wtx.clearPrefix(fdb.Key(fkv.makeDataKey(nil)))

	err = wtx.rawTx.Commit().Get()
	if err != nil {
		return fmt.Errorf("failed to commit fdb tx: %w", err)
	}
	return nil
}

func (fkv *FKV) MaxVersion() (uint64, error) {
	return 0, nil
	/*
		rtx, err := fkv.NewRTX()
		if err != nil {
			return 0, err
		}
		defer rtx.Close()

		key := makeBaseVersionKey(fkv.info.PKey)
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

func (fkv *FKV) Size() (int64, error) {
	rtx, err := fkv.NewRTX()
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
