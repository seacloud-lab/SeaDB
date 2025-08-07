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

// trimCapacity returns a slice with the same length and contents as s but with
// its capacity reduced to its length.
// This prevents data races when multiple goroutines append to slices that
// share the same underlying array.
func trimCapacity(s []byte) []byte {
	return s[:len(s):len(s)]
}

func isConflictError(err error) bool {
	var e fdb.Error
	if errors.As(err, &e) {
		return e.Code == 1020
	}
	return false
}
