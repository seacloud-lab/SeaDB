package fdb

import (
	"errors"
	"fmt"

	"github.com/seafileltd/sea-db/storage/kv/driver"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

var (
	// Ensure that these types implement the driver interfaces.
	_ driver.Driver   = (*Driver)(nil)
	_ driver.KVBase   = (*KVBase)(nil)
	_ driver.RTX      = (*RTX)(nil)
	_ driver.WTX      = (*WTX)(nil)
	_ driver.Batch    = (*Batch)(nil)
	_ driver.Sequence = (*Sequence)(nil)
)

func (d *Driver) IsTxConflict(err error) bool {
	var e fdb.Error
	if errors.As(err, &e) {
		return e.Code == 1020
	}
	return false
}

func (d *Driver) IsTxTimeout(err error) bool {
	var e fdb.Error
	if errors.As(err, &e) {
		return e.Code == 1031 || e.Code == 1007
	}
	return false
}

func (d *Driver) Backup(string) error {
	return fmt.Errorf("backup not implemented")
}

func (rtx *RTX) Commit() error {
	return nil
}

func (rtx *RTX) CommitIfNeeded(size int) error {
	return nil
}

func isTxTooOld(err error) bool {
	var e fdb.Error
	if errors.As(err, &e) {
		return e.Code == 1007
	}
	return false
}
