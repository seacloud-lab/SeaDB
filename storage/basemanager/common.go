package basemanager

import (
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/storage/kv/driver"
)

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
