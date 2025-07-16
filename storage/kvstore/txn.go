package kvstore

import (
	"github.com/dgraph-io/badger/v3"
	"github.com/seafileltd/dtable-db/storage/db"
)

func (s *KvStore) NewTransaction(readOnly bool) (db.Txn, error) {
	txn := s.db.NewTransaction(!readOnly)
	return &Txn{
		Txn: txn,
	}, nil
}

type Iterator struct {
	*badger.Iterator
}

func (i Iterator) Item() db.Item {
	return i.Iterator.Item()
}

type Txn struct {
	*badger.Txn
}

func (tx *Txn) Get(key []byte) (db.Item, error) {
	return tx.Txn.Get(key)
}

func (tx *Txn) NewIterator(opt badger.IteratorOptions) db.Iterator {
	return &Iterator{Iterator: tx.Txn.NewIterator(opt)}
}
