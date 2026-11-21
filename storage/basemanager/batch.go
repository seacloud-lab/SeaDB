package basemanager

import (
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"
)

const (
	batchSize int = 50
)

type OpType int

type BatchWriterWithUniqueIndex struct {
	table *Table

	insertRowOps   []*InsertRowOp
	deleteRowOps   []*DeleteRowOp
	updateRowOps   []*UpdateRowOp
	replaceRowOps  []*ReplaceRowOp
	insertIndexOps []*InsertIndexOp
	deleteIndexOps []*DeleteIndexOp
	opCount        int

	flushed       bool
	rowCountDelta int
	ops           []*DMLOperation
	dmlLog        *DMLLog

	err error
}

type InsertRowOp struct {
	pk  uint64
	row sqltypes.Row
}

type DeleteRowOp struct {
	row DeletedRow
}

type UpdateRowOp struct {
	row UpdatedRow
}

type ReplaceRowOp struct {
	newPK  uint64
	newRow sqltypes.Row
}

type InsertIndexOp struct {
	index *Index
	item  sqltypes.SQLRow
}

type DeleteIndexOp struct {
	index *Index
	item  sqltypes.SQLRow
}

func (table *Table) NewBatchWriterWithUniqueIndex(dmlLog *DMLLog) *BatchWriterWithUniqueIndex {
	bw := &BatchWriterWithUniqueIndex{
		table:  table,
		dmlLog: dmlLog,
	}
	return bw
}

func (bw *BatchWriterWithUniqueIndex) insertRow(pk uint64, row sqltypes.Row) {
	bw.insertRowOps = append(bw.insertRowOps, &InsertRowOp{pk: pk, row: row})
	bw.opCount++
	bw.flush(false)
}

func (bw *BatchWriterWithUniqueIndex) deleteRow(row DeletedRow) {
	bw.deleteRowOps = append(bw.deleteRowOps, &DeleteRowOp{row: row})
	bw.opCount++
	bw.flush(false)
}

func (bw *BatchWriterWithUniqueIndex) updateRow(row UpdatedRow) {
	bw.updateRowOps = append(bw.updateRowOps, &UpdateRowOp{row: row})
	bw.opCount++
	bw.flush(false)
}

func (bw *BatchWriterWithUniqueIndex) replaceRow(pk uint64, row sqltypes.Row) {
	bw.replaceRowOps = append(bw.replaceRowOps, &ReplaceRowOp{newPK: pk, newRow: row})
	bw.opCount++
	bw.flush(false)
}

func (bw *BatchWriterWithUniqueIndex) insertIndex(index *Index, item sqltypes.SQLRow) {
	bw.insertIndexOps = append(bw.insertIndexOps, &InsertIndexOp{index: index, item: item})
	bw.opCount++
	bw.flush(false)
}

func (bw *BatchWriterWithUniqueIndex) deleteIndex(index *Index, item sqltypes.SQLRow) {
	bw.deleteIndexOps = append(bw.deleteIndexOps, &DeleteIndexOp{index: index, item: item})
	bw.opCount++
	bw.flush(false)
}

func (bw *BatchWriterWithUniqueIndex) Error() error {
	return bw.err
}

func (bw *BatchWriterWithUniqueIndex) Flush() error {
	return bw.flush(true)
}

func (bw *BatchWriterWithUniqueIndex) flush(force bool) error {
	if !force && bw.opCount < batchSize {
		return bw.err
	}
	if bw.err != nil {
		return bw.err
	}

	wtx, err := bw.table.Base.kv.NewWTX()
	if err != nil {
		bw.err = err
		return err
	}
	defer wtx.Close()

	err = bw.handleInsertRow(wtx)
	if err != nil {
		bw.err = err
		return err
	}
	err = bw.handleDeleteRow(wtx)
	if err != nil {
		bw.err = err
		return err
	}

	err = bw.handleUpdateRow(wtx)
	if err != nil {
		bw.err = err
		return err
	}

	err = bw.handleReplaceRow(wtx)
	if err != nil {
		bw.err = err
		return err
	}

	err = bw.handleInsertIndex(wtx)
	if err != nil {
		bw.err = err
		return err
	}

	err = bw.handleDeleteIndex(wtx)
	if err != nil {
		bw.err = err
		return err
	}

	err = wtx.Commit()
	if err != nil {
		bw.err = err
		return err
	}

	bw.insertRowOps = bw.insertRowOps[:0]
	bw.deleteRowOps = bw.deleteRowOps[:0]
	bw.updateRowOps = bw.updateRowOps[:0]
	bw.replaceRowOps = bw.replaceRowOps[:0]
	bw.insertIndexOps = bw.insertIndexOps[:0]
	bw.deleteIndexOps = bw.deleteIndexOps[:0]

	bw.opCount = 0

	bw.flushed = true

	return nil
}

func (bw *BatchWriterWithUniqueIndex) handleInsertRow(wtx kv.WTX) error {
	if len(bw.insertRowOps) == 0 {
		return nil
	}

	items := make([]sqltypes.SQLRow, 0, len(bw.insertRowOps))
	rowPKs := make([]uint64, 0, len(bw.insertRowOps))
	for _, op := range bw.insertRowOps {
		item, err := bw.table.insertRow(op.pk, op.row, wtx)
		if err != nil {
			bw.err = err
			return err
		}
		items = append(items, item)
		rowPKs = append(rowPKs, op.pk)
		bw.rowCountDelta++
	}

	if bw.HasIndexTask() {
		op := newDMLOperation(opTypeInsert, items, nil, rowPKs)
		bw.ops = append(bw.ops, op)
	}

	return nil
}

func (bw *BatchWriterWithUniqueIndex) handleDeleteRow(wtx kv.WTX) error {
	if len(bw.deleteRowOps) == 0 {
		return nil
	}

	items := make([]sqltypes.SQLRow, 0, len(bw.deleteRowOps))
	rowPKs := make([]uint64, 0, len(bw.deleteRowOps))
	for _, op := range bw.deleteRowOps {
		item, err := bw.table.deletePreparedRow(op.row, wtx)
		if err != nil {
			bw.err = err
			return err
		}
		if item != nil {
			bw.rowCountDelta++
			items = append(items, item)
			rowPKs = append(rowPKs, op.row.PKey)
		}
	}

	if bw.HasIndexTask() {
		op := newDMLOperation(opTypeDelete, items, nil, rowPKs)
		bw.ops = append(bw.ops, op)
	}

	return nil
}

func (bw *BatchWriterWithUniqueIndex) handleUpdateRow(wtx kv.WTX) error {
	if len(bw.updateRowOps) == 0 {
		return nil
	}

	oldItems := make([]sqltypes.SQLRow, 0, len(bw.updateRowOps))
	newItems := make([]sqltypes.SQLRow, 0, len(bw.updateRowOps))
	rowPKs := make([]uint64, 0, len(bw.updateRowOps))
	for _, op := range bw.updateRowOps {
		oldItem, newItem, err := bw.table.updatePreparedRow(op.row, wtx)
		if err != nil {
			bw.err = err
			return err
		}
		if oldItem != nil {
			oldItems = append(oldItems, oldItem)
			newItems = append(newItems, newItem)
			rowPKs = append(rowPKs, op.row.PKey)
		}
	}

	if bw.HasIndexTask() {
		op := newDMLOperation(opTypeUpdate, oldItems, newItems, rowPKs)
		bw.ops = append(bw.ops, op)
	}

	return nil
}

func (bw *BatchWriterWithUniqueIndex) handleReplaceRow(wtx kv.WTX) error {
	if len(bw.replaceRowOps) == 0 {
		return nil
	}

	oldItems := make([]sqltypes.SQLRow, 0, len(bw.replaceRowOps))
	newItems := make([]sqltypes.SQLRow, 0, len(bw.replaceRowOps))
	rowPKs := make([]uint64, 0, len(bw.replaceRowOps))
	for _, op := range bw.replaceRowOps {
		oldItem, newItem, err := bw.table.replaceRow(op.newPK, op.newRow, wtx)
		if err != nil {
			bw.err = err
			return err
		}
		if oldItem == nil {
			bw.rowCountDelta++
		}
		oldItems = append(oldItems, oldItem)
		newItems = append(newItems, newItem)
		rowPKs = append(rowPKs, op.newPK)
		if old, ok := oldItem.(*sqltypes.KVRow); ok && old != nil {
			rowPKs = append(rowPKs, old.PKey)
		}
	}

	if bw.HasIndexTask() {
		op := newDMLOperation(opTypeReplace, oldItems, newItems, rowPKs)
		bw.ops = append(bw.ops, op)
	}

	return nil
}

func (bw *BatchWriterWithUniqueIndex) handleInsertIndex(wtx kv.WTX) error {
	if len(bw.insertIndexOps) == 0 {
		return nil
	}

	for _, op := range bw.insertIndexOps {
		err := op.index.insert(op.item, wtx)
		if err != nil {
			bw.err = err
			return err
		}
	}

	return nil
}

func (bw *BatchWriterWithUniqueIndex) handleDeleteIndex(wtx kv.WTX) error {
	if len(bw.deleteIndexOps) == 0 {
		return nil
	}

	for _, op := range bw.deleteIndexOps {
		err := op.index.delete(op.item, wtx)
		if err != nil {
			bw.err = err
			return err
		}
	}

	return nil
}

func (bw *BatchWriterWithUniqueIndex) isFlushed() bool {
	return bw.flushed
}

func (bw *BatchWriterWithUniqueIndex) resetFlushed() {
	bw.flushed = false
	bw.rowCountDelta = 0
	bw.ops = bw.ops[:0]
}

func (bw *BatchWriterWithUniqueIndex) getRowCountDelta() int {
	return bw.rowCountDelta
}

func (bw *BatchWriterWithUniqueIndex) dmlOps() []*DMLOperation {
	return bw.ops
}

func (bw *BatchWriterWithUniqueIndex) HasIndexTask() bool {
	if bw.dmlLog == nil {
		return false
	}
	return bw.dmlLog.HasIndexTask()
}
