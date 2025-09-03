package basemanager

import (
	"github.com/seafileltd/sea-db/storage/fkv"
)

func (base *Base) NewReadTx() (fkv.Txn, error) {
	return base.kv.NewRTX()
}

func (base *Base) NewWriteTx() (*fkv.WTX, error) {
	return base.kv.NewWTX()
}

func (base *Base) NewBatchWriter() *fkv.BatchWriter {
	return base.kv.NewBatchWriter()
}

// iterator this is warp of db.Iterator, for simplify the use of iterators for table, link, index.
type iterator struct {
	iter   *fkv.Iterator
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
