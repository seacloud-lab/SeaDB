package basemanager

import (
	"github.com/seafileltd/sea-db/storage/db"
)

// NewReadTx returns a new ReadTx
func (base *Base) NewReadTx() (db.Txn, error) {
	return base.db.NewTransaction(true)
}

func (base *Base) NewBatchWriter() db.BatchWriter {
	return base.db.NewBatchWriter()
}

// iterator this is warp of db.Iterator, for simplify the use of iterators for table, link, index.
type iterator struct {
	iter   db.Iterator
	prefix []byte
}

// Close closes a iterator.
func (iter *iterator) Close() {
	iter.iter.Close()
}

// Next would advance the iterator by one.
func (iter *iterator) Next() {
	iter.iter.Next()
}

// Valid returns false when iteration is done.
func (iter *iterator) Valid() bool {
	return iter.iter.ValidForPrefix(iter.prefix)
}
