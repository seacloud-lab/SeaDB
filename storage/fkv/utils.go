package fkv

import (
	"errors"

	"github.com/seafileltd/sea-db/storage/db"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

// NewTransaction is kept for compatibility with the db.Transaction interface.
func (fkv *FKV) NewTransaction(bool) (db.Txn, error) {
	return fkv, nil
}

// Commit is kept for compatibility with the db.Transaction interface.
func (fkv *FKV) Commit() error {
	return nil
}

// Discard is kept for compatibility with the db.Transaction interface.
func (fkv *FKV) Discard() {
}

func isConflictError(err error) bool {
	var e fdb.Error
	if errors.As(err, &e) {
		return e.Code == 1020
	}
	return false
}
