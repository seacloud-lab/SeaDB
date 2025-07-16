package basemanager

import (
	"github.com/seafileltd/dtable-db/storage/db"
)

// NewReadTx returns a new ReadTx
func (base *Base) NewReadTx() (db.Txn, error) {
	return base.db.NewTransaction(true)
}

// NewWriteTx returns a new WriteTx
func (base *Base) NewWriteTx() (*db.WriteTx, error) {
	tx, err := base.db.NewTransaction(false)
	if err != nil {
		return nil, err
	}
	return db.NewWriteTx(base.db, tx), nil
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
