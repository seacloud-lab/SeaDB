package raftwal

import (
	"encoding/binary"
	"github.com/dgraph-io/badger/v3"
)

func indexToKey(index uint64) []byte {
	return append([]byte{entryPrefix}, uint64ToBytes(index)...)
}

func keyToIndex(key []byte) uint64 {
	if key == nil {
		return 0
	}
	key = key[1:]
	return binary.BigEndian.Uint64(key)
}

func (s *Storage) getValue(key []byte) ([]byte, error) {
	var buf []byte
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err != nil {
			return err
		}
		buf, err = item.ValueCopy(buf)
		if err != nil {
			return err
		}
		return nil
	})
	return buf, err
}

func (s *Storage) setValue(key []byte, value []byte) error {
	err := s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, value)
	})
	return err
}

type kv struct {
	k []byte
	v []byte
}

func (s *Storage) setValues(kvs []kv) error {
	if len(kvs) == 0 {
		return nil
	}
	err := s.db.Update(func(txn *badger.Txn) error {
		for _, kv := range kvs {
			err := txn.Set(kv.k, kv.v)
			if err != nil {
				return err
			}
		}
		return nil
	})
	return err
}

func uint64ToBytes(val uint64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, val)
	return buf
}
