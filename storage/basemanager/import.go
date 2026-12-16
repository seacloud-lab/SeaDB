package basemanager

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"
)

// InsertRowsWithPK inserts rows using the given primary keys instead of
// generating new ones from the table's primary key sequence. It is used by the
// import flow to restore the original primary keys.
//
// len(pks) must equal len(inputRows). Each row must not carry a "_pk" column:
// the primary key is taken from pks and applied internally.
// pks must not exceed MaxPrimaryKey.
func (table *Table) InsertRowsWithPK(ctx context.Context, pks []uint64, inputRows []sqltypes.Row, wtx kv.WTX) error {
	if len(pks) != len(inputRows) {
		return fmt.Errorf("primary keys count %d does not match rows count %d", len(pks), len(inputRows))
	}

	if len(inputRows) == 0 {
		return nil
	}

	var count int
	defer func() {
		table.updateRowCount(count)
	}()

	meta := table.Base.meta
	dmlLog := meta.GetDMLLog(table.Id)

	if wtx != nil {
		items := make([]sqltypes.SQLRow, 0, len(inputRows))
		for i, row := range inputRows {
			item, err := table.insertRow(pks[i], row, wtx)
			if err != nil {
				return fmt.Errorf("failed to insert row: %w", err)
			}
			items = append(items, item)
			count++

			select {
			case <-ctx.Done():
				return context.Canceled
			default:
			}
		}

		if dmlLog.HasIndexTask() {
			op := newDMLOperation(opTypeInsert, items, nil, pks)
			dmlLog.Record(op)
		}

		return nil
	}

	bw := table.NewBatchWriterWithUniqueIndex(dmlLog)

	for i, row := range inputRows {
		bw.insertRow(pks[i], row)

		if bw.isFlushed() {
			count += bw.getRowCountDelta()
			for _, op := range bw.dmlOps() {
				dmlLog.Record(op)
			}
			bw.resetFlushed()
		}
		err := bw.Error()
		if err != nil {
			return fmt.Errorf("failed to write rows: %w", err)
		}

		select {
		case <-ctx.Done():
			return context.Canceled
		default:
		}
	}

	err := bw.Flush()
	if err != nil {
		return fmt.Errorf("failed to commit rows: %w", err)
	}
	count += bw.getRowCountDelta()
	for _, op := range bw.dmlOps() {
		dmlLog.Record(op)
	}

	return nil
}

// UpdatePrimaryKeySequence sets the table's primary key sequence to maxPK so
// that subsequently inserted rows continue from maxPK+1. Empty tables keep
// their initial sequence, which callers express by not calling this method.
func (table *Table) UpdatePrimaryKeySequence(maxPK uint64) error {
	key := append([]byte{rowSeqKeyFlag}, []byte(table.Id)...)
	value := make([]byte, 8)
	binary.LittleEndian.PutUint64(value, maxPK)
	if err := table.Base.kv.Set(key, value); err != nil {
		return err
	}

	base := table.Base
	base.meta.pkCacheMutex.Lock()
	defer base.meta.pkCacheMutex.Unlock()

	pkCache := base.meta.pkCacheById[table.Id]
	if pkCache != nil {
		delete(base.meta.pkCacheById, table.Id)
		pkCache.pkCloser.SignalAndWait()
	}

	return nil
}
