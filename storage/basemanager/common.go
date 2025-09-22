package basemanager

import (
	"github.com/seafileltd/sea-db/storage/fkv"
)

func (base *Base) NewReadTx() (fkv.Txn, error) {
	return base.kv.NewRTX()
}

func (base *Base) NewWriteTx() (fkv.Txn, error) {
	return base.kv.NewWTX()
}

func (base *Base) NewBatchWriter() *fkv.BatchWriter {
	return base.kv.NewBatchWriter()
}
