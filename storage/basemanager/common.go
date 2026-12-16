package basemanager

import (
	"errors"

	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/storage/kv/driver"
)

var (
	ErrIndexBuildInProgress  = errors.New("online index build in progress; retry beginning the transaction after it finishes")
	ErrExplicitTxnInProgress = errors.New("explicit SQL transaction in progress; retry creating the index after it ends")
)

// ReserveExplicitTxn must run before opening the write transaction. The caller
// owns the returned release function and must call it after closing the WTX.
func (base *Base) ReserveExplicitTxn() (release func(), err error) {
	meta := base.meta
	meta.indexTxnMutex.Lock()
	defer meta.indexTxnMutex.Unlock()
	if meta.indexBuilds != 0 {
		return nil, ErrIndexBuildInProgress
	}
	meta.explicitTxns++
	return func() {
		meta.indexTxnMutex.Lock()
		meta.explicitTxns--
		meta.indexTxnMutex.Unlock()
	}, nil
}

func (meta *BaseMeta) reserveIndexBuild() error {
	meta.indexTxnMutex.Lock()
	defer meta.indexTxnMutex.Unlock()
	if meta.explicitTxns != 0 {
		return ErrExplicitTxnInProgress
	}
	meta.indexBuilds++
	return nil
}

func (meta *BaseMeta) releaseIndexBuild() {
	meta.indexTxnMutex.Lock()
	meta.indexBuilds--
	meta.indexTxnMutex.Unlock()
}

func (base *Base) NewReadTx() (kv.Txn, error) {
	return base.kv.NewRTX()
}

func (base *Base) NewWriteTx() (kv.Txn, error) {
	return base.kv.NewWTX()
}

func (base *Base) NewBatch() driver.Batch {
	return base.kv.NewBatch()
}

func (table *Table) makeTableStatsKey() []byte {
	var key []byte
	key = append(key, statsKeyFlag)
	key = append(key, '\x01')
	key = append(key, table.Id...)
	return key
}

func (table *Table) makeColumnStatsKey(colKey string) []byte {
	var key []byte
	key = append(key, statsKeyFlag)
	key = append(key, '\x02')
	key = append(key, table.Id...)
	key = append(key, colKey...)
	return key
}

func (table *Table) parseColumnStatsKey(key []byte) string {
	if len(key) < 6 {
		return ""
	}
	return string(key[6:])
}
