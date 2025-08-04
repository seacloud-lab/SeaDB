package fkv

import (
	"io"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/seafileltd/sea-db/storage/db"
)

func (fkv *FKV) NewTransaction(bool) (db.Txn, error) {
	return fkv, nil
}

func (fkv *FKV) Backup(io.Writer, uint64) (uint64, error) {
	return 0, nil
}

func (fkv *FKV) Commit() error {
	return nil
}

func (fkv *FKV) Discard() {
}

func isConflictError(err error) bool {
	e, ok := err.(fdb.Error)
	return ok && e.Code == 1020
}
