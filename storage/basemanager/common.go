package basemanager

import (
	"maps"
	"slices"

	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/storage/kv/driver"
	log "github.com/sirupsen/logrus"
)

type txnDMLOps struct {
	dmlLog *DMLLog
	ops    []*DMLOperation
}

// explicitWTX keeps all SQL transaction writes in one FoundationDB commit.
type explicitWTX struct {
	kv.WTX
	rowCountTables map[string]*Table
	dmlOps         map[string]*txnDMLOps
}

func (w *explicitWTX) CommitIfNeeded(int) error {
	return nil
}

func (w *explicitWTX) Commit() error {
	if err := w.commitAndRecordDML(); err != nil {
		return err
	}
	for _, table := range w.rowCountTables {
		if err := table.checkAndUpdateStatistics(true); err != nil {
			log.Errorf("failed to check and update statistics for base %s table %s: %v", table.Base.ID, table.Id, err)
		}
	}
	return nil
}

// commitAndRecordDML holds the DML log read locks across commit and recording so
// index builds cannot finish between them. Locks are acquired in table-ID order
// to avoid deadlocks behind pending index builds. Ops are recorded even on error
// because a commit with an unknown result may have applied the writes. Index
// builds use logged row values to remove old index entries and exact primary
// keys to reread current rows.
func (w *explicitWTX) commitAndRecordDML() error {
	ids := slices.Sorted(maps.Keys(w.dmlOps))
	for _, id := range ids {
		w.dmlOps[id].dmlLog.RLock()
	}
	defer func() {
		for i := len(ids) - 1; i >= 0; i-- {
			w.dmlOps[ids[i]].dmlLog.RUnlock()
		}
	}()

	err := w.WTX.Commit()
	for _, id := range ids {
		buffered := w.dmlOps[id]
		for _, op := range buffered.ops {
			buffered.dmlLog.Record(op)
		}
	}
	return err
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
