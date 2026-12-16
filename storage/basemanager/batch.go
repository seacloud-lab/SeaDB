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

	flushed            bool
	rowCountDelta      int
	committedPKs       []uint64
	trackInsertCommits bool
	ops                []*DMLOperation
	dmlLog             *DMLLog
	observer           *AutomationRowObserver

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

	var insertAfterCommit kv.AfterCommitter
	if bw.trackInsertCommits && len(bw.insertRowOps) > 0 {
		insertAfterCommit = segmentCommitCallbacks(wtx)
	}
	err = bw.handleInsertRow(wtx, insertAfterCommit)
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

	confirmReplace, err := bw.handleReplaceRow(wtx)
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
	if bw.trackInsertCommits && insertAfterCommit == nil {
		for _, op := range bw.insertRowOps {
			bw.committedPKs = append(bw.committedPKs, op.pk)
		}
	}
	if confirmReplace != nil {
		confirmReplace()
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

func segmentCommitCallbacks(wtx kv.WTX) kv.AfterCommitter {
	if _, canSplit := wtx.(kv.SegmentCommitPreparer); canSplit && countsRowsInTxn(wtx) {
		after, _ := wtx.(kv.AfterCommitter)
		return after
	}
	return nil
}

func (bw *BatchWriterWithUniqueIndex) handleInsertRow(wtx kv.WTX, after kv.AfterCommitter) error {
	if len(bw.insertRowOps) == 0 {
		return nil
	}

	hasIndexTask := bw.HasIndexTask()
	var items []sqltypes.SQLRow
	if hasIndexTask {
		items = make([]sqltypes.SQLRow, 0, len(bw.insertRowOps))
	}
	var pendingPKs []uint64
	confirm := func() {
		bw.flushed = true
		bw.committedPKs = append(bw.committedPKs, pendingPKs...)
		pendingPKs = pendingPKs[:0]
		if hasIndexTask {
			bw.ops = append(bw.ops, newDMLOperation(opTypeInsert, items, nil))
			// Replay keeps this segment's rows while the next segment is written.
			items = nil
		}
	}

	for _, op := range bw.insertRowOps {
		item, err := bw.table.insertObservedRow(op.pk, op.row, wtx, bw.observer)
		if err != nil {
			return err
		}
		if after != nil {
			if err := bw.table.addInTxnRowCount(wtx, 1); err != nil {
				return err
			}
			if len(pendingPKs) == 0 {
				// Receipt IDs are distinct from table IDs used by statistics callbacks.
				after.AfterCommit("\x00insert", confirm)
			}
			pendingPKs = append(pendingPKs, op.pk)
		} else {
			bw.rowCountDelta++
		}
		if hasIndexTask {
			items = append(items, item)
		}
	}

	if after == nil && hasIndexTask {
		bw.ops = append(bw.ops, newDMLOperation(opTypeInsert, items, nil))
	}

	return nil
}

func (bw *BatchWriterWithUniqueIndex) handleDeleteRow(wtx kv.WTX) error {
	if len(bw.deleteRowOps) == 0 {
		return nil
	}

	items := make([]sqltypes.SQLRow, 0, len(bw.deleteRowOps))
	for _, op := range bw.deleteRowOps {
		item, err := bw.table.deletePreparedRow(op.row, wtx)
		if err != nil {
			bw.err = err
			return err
		}
		if item != nil {
			bw.rowCountDelta++
			items = append(items, item)
		}
	}

	if bw.HasIndexTask() {
		op := newDMLOperation(opTypeDelete, items, nil)
		bw.ops = append(bw.ops, op)
	}

	return nil
}

func (bw *BatchWriterWithUniqueIndex) handleUpdateRow(wtx kv.WTX) error {
	if len(bw.updateRowOps) == 0 {
		return nil
	}

	type rowPairs struct {
		oldItems, newItems []sqltypes.SQLRow
	}
	var pending *rowPairs
	var after kv.AfterCommitter
	var confirm func()
	if bw.HasIndexTask() {
		pairs := new(rowPairs)
		pending = pairs
		if after, _ = wtx.(kv.AfterCommitter); after != nil {
			confirm = func() {
				bw.flushed = true
				bw.ops = append(bw.ops, newDMLOperation(opTypeUpdate, pairs.oldItems, pairs.newItems))
				// Give replay ownership of these slices before collecting the next segment.
				pairs.oldItems, pairs.newItems = nil, nil
			}
		}
	}
	for _, op := range bw.updateRowOps {
		oldItem, newItem, err := bw.table.updatePreparedRow(op.row, wtx, bw.observer)
		if err != nil {
			bw.err = err
			return err
		}
		if pending == nil || oldItem == nil {
			continue
		}
		if after != nil && len(pending.oldItems) == 0 {
			after.AfterCommit("\x00update", confirm)
		}
		pending.oldItems = append(pending.oldItems, oldItem)
		pending.newItems = append(pending.newItems, newItem)
	}

	if after == nil && pending != nil && len(pending.oldItems) > 0 {
		bw.ops = append(bw.ops, newDMLOperation(opTypeUpdate, pending.oldItems, pending.newItems))
	}

	return nil
}

func (bw *BatchWriterWithUniqueIndex) handleReplaceRow(wtx kv.WTX) (confirmAfterCommit func(), err error) {
	if len(bw.replaceRowOps) == 0 {
		return nil, nil
	}

	after := segmentCommitCallbacks(wtx)
	segmented := after != nil
	hasIndexTask := bw.HasIndexTask()
	var pendingPKs []uint64
	var oldItems, newItems []sqltypes.SQLRow
	var legacyDelta int
	confirm := func() {
		bw.flushed = true
		bw.committedPKs = append(bw.committedPKs, pendingPKs...)
		bw.rowCountDelta += legacyDelta
		if hasIndexTask {
			bw.ops = append(bw.ops, newDMLOperation(opTypeReplace, oldItems, newItems))
		}
		pendingPKs = pendingPKs[:0]
		// The DML log must retain this segment's row pairs across later writes.
		oldItems, newItems = nil, nil
	}

	for _, op := range bw.replaceRowOps {
		oldItem, newItem, err := bw.table.replaceRow(op.newPK, op.newRow, wtx, bw.observer)
		if err != nil {
			return nil, err
		}
		if oldItem == nil {
			if segmented {
				if err := bw.table.addInTxnRowCount(wtx, 1); err != nil {
					return nil, err
				}
			} else {
				legacyDelta++
			}
		}
		if segmented && len(pendingPKs) == 0 {
			// Reserve the empty id for the receipt; table ids used by stats are nonempty.
			after.AfterCommit("", confirm)
		}
		pendingPKs = append(pendingPKs, op.newPK)
		if hasIndexTask {
			oldItems = append(oldItems, oldItem)
			newItems = append(newItems, newItem)
		}
	}

	if segmented {
		return nil, nil
	}
	return confirm, nil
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
	bw.committedPKs = bw.committedPKs[:0]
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
