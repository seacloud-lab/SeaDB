package db

import (
	"io"

	"github.com/dgraph-io/badger/v3"
)

type DB interface {
	NewTransaction(readOnly bool) (Txn, error)
	Close()
	MaxVersion() (uint64, error)

	NewBatchWriter() BatchWriter
	AcquireSequence([]byte) (Sequence, error)

	Size() (int64, error)
	Backup(w io.Writer) (uint64, error)
}

type BatchWriter interface {
	Set(key, val []byte)
	Delete(key []byte)
	SetSyncPoint()
	Buffered() int
	Flush() error
}

type Sequence interface {
	Release()
	Next() (uint64, error)
}

type Txn interface {
	Get(key []byte) (Item, error)

	Set(key, value []byte) error

	Delete(key []byte) error

	Commit() error

	Discard()

	NewIterator(opt badger.IteratorOptions) Iterator
}

type Iterator interface {
	Item() Item

	Valid() bool

	ValidForPrefix(prefix []byte) bool

	Close()

	Next()

	Seek(key []byte)
}

type Item interface {
	Key() []byte

	KeyCopy(dst []byte) []byte

	ValueCopy([]byte) ([]byte, error)
}

// A ReadTxn is just an alias for a Txn created with readOnly parameter.
type ReadTxn = Txn
