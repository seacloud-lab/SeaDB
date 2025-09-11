package fkv

import (
	"errors"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

func IsTxTooOld(err error) bool {
	var e fdb.Error
	if errors.As(err, &e) {
		return e.Code == 1007
	}
	return false
}

func IsTxConflict(err error) bool {
	var e fdb.Error
	if errors.As(err, &e) {
		return e.Code == 1020
	}
	return false
}
