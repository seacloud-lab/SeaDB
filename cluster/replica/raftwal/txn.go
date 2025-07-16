package raftwal

import (
	"github.com/dgraph-io/badger/v3"
)

// WriteTx defines a writing transaction.
type WriteTx struct {
	db  *badger.DB
	txn *badger.Txn
}

func (tx *WriteTx) Get(key []byte) (*badger.Item, error) {
	return tx.txn.Get(key)
}

func (tx *WriteTx) Set(key, val []byte) error {
	err := tx.txn.Set(key, val)
	if err == badger.ErrTxnTooBig {
		err = tx.txn.Commit()
		if err != nil {
			return err
		}
		tx.txn = tx.db.NewTransaction(true)

		return tx.txn.Set(key, val)
	}

	return err
}

func (tx *WriteTx) Delete(key []byte) error {
	err := tx.txn.Delete(key)
	if err == badger.ErrTxnTooBig {
		err = tx.txn.Commit()
		if err != nil {
			return err
		}
		// we make a new txn.
		tx.txn = tx.db.NewTransaction(true)
		return tx.txn.Delete(key)
	}
	return err
}

func (tx *WriteTx) Commit() error {
	defer tx.Discard()
	return tx.txn.Commit()
}

func (tx *WriteTx) Discard() {
	tx.txn.Discard()
}

func NewWriteTx(db *badger.DB) *WriteTx {
	tx := &WriteTx{db: db}
	tx.txn = db.NewTransaction(true)
	return tx
}
