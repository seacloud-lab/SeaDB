package basemanager

import (
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/storage/kv/driver"
	log "github.com/sirupsen/logrus"
)

// explicitWTX keeps all SQL transaction writes in one FoundationDB commit.
type explicitWTX struct {
	kv.WTX
	rowCountTables map[string]*Table
}

func (w *explicitWTX) CommitIfNeeded(int) error {
	return nil
}

func (w *explicitWTX) Commit() error {
	if err := w.WTX.Commit(); err != nil {
		return err
	}
	for _, table := range w.rowCountTables {
		if err := table.checkAndUpdateStatistics(true); err != nil {
			log.Errorf("failed to check and update statistics for base %s table %s: %v", table.Base.ID, table.Id, err)
		}
	}
	return nil
}

func (base *Base) NewReadTx() (kv.Txn, error) {
	return base.kv.NewRTX()
}

func (base *Base) NewWriteTx() (kv.Txn, error) {
	return base.kv.NewWTX()
}

// NewExplicitWriteTx opens a write transaction that cannot be split across commits.
func (base *Base) NewExplicitWriteTx() (kv.WTX, error) {
	wtx, err := base.kv.NewWTX()
	if err != nil {
		return nil, err
	}
	return &explicitWTX{WTX: wtx}, nil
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
