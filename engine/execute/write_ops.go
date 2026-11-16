package execute

import (
	"context"
	"fmt"
	"slices"

	"github.com/seafileltd/sea-db/engine/formula"
	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"
)

// InsertOp inserts a row into key value.
type InsertOp struct {
	basicOperator
	plan   *plan.InsertOp
	kvBase *bm.Base
	tx     kv.Txn
}

func NewInsertOp(plan *plan.InsertOp, ctx context.Context, kvBase *bm.Base, tx kv.Txn) Operator {
	op := new(InsertOp)
	op.initBasicOperator(ctx)
	op.plan = plan
	op.kvBase = kvBase
	op.tx = tx
	return op
}

// Output implements the operator interface.
func (op *InsertOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		// When op.tx is nil, a write transaction (WTX) is opened automatically.
		// Since WTXs have size limits, large INSERT, UPDATE, or DELETE batches
		// will fail, causing transaction errors. To handle high-volume row
		// processing, use the API instead.
		var wtx kv.WTX
		if op.tx != nil {
			var ok bool
			wtx, ok = op.tx.(kv.WTX)
			if !ok {
				return fmt.Errorf("invalid txn type %T for kv write", op.tx)
			}
		}

		dmlLog := op.kvBase.GetDMLLog(op.plan.TableID)
		dmlLog.RLock()
		defer dmlLog.RUnlock()

		table, err := op.kvBase.GetTableByID(op.plan.TableID, true, op.tx)
		if err != nil {
			return fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
		}

		if op.plan.Replace {
			_, err = table.Replace(op.ctx, op.plan.Rows, wtx)
			if err != nil {
				return err
			}
		} else {
			_, err = table.Insert(op.ctx, op.plan.Rows, wtx)
			if err != nil {
				return err
			}
		}

		return nil
	})
}

// UpdateOp updates a row in key value.
type UpdateOp struct {
	AutoLinks                  []*AutoLinkOperator
	autoLinkProcessor          *autoLinkBatchProcessor
	ResolveAutoLinkColumnKinds func(*bm.Table) (sqltypes.Columns, error)
	basicOperator
	plan   *plan.UpdateOp
	kvBase *bm.Base
	tx     kv.Txn
}

func NewUpdateOp(plan *plan.UpdateOp, ctx context.Context, kvBase *bm.Base, tx kv.Txn) *UpdateOp {
	op := new(UpdateOp)
	op.initBasicOperator(ctx)
	op.plan = plan
	op.kvBase = kvBase
	op.tx = tx
	return op
}

// Output implements the operator interface.
func (op *UpdateOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		op.autoLinkProcessor = newAutoLinkBatchProcessor(op.AutoLinks)

		var candidateKeys []uint64

		input := op.input
		for row := range input.Range() {
			if jointRow, ok := row.(*sqltypes.JointRow); ok {
				row = jointRow.GetChild(0)
			}

			if _, ok := row.(*sqltypes.KVRow); ok {
				candidateKeys = append(candidateKeys, uint64(row.PrimaryKey()))
			}
		}
		if input.Error() != nil {
			return input.Error()
		}

		select {
		case <-op.ctx.Done():
			return op.ctx.Err()
		default:
		}

		dmlLog := op.kvBase.GetDMLLog(op.plan.TableID)
		dmlLog.RLock()
		defer dmlLog.RUnlock()

		if len(candidateKeys) == 0 {
			return nil
		}

		// When op.tx is nil, a write transaction (WTX) is opened automatically.
		// Since WTXs have size limits, large INSERT, UPDATE, or DELETE batches
		// will fail, causing transaction errors. To handle high-volume row
		// processing, use the API instead.
		var wtx kv.WTX
		if op.tx != nil {
			var ok bool
			wtx, ok = op.tx.(kv.WTX)
			if !ok {
				return fmt.Errorf("invalid txn type %T for kv write", op.tx)
			}
		}

		table, err := op.kvBase.GetTableByID(op.plan.TableID, true, op.tx)
		if err != nil {
			return fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
		}

		// The table cache is bypassed here to load the updated index. Therefore, the formula-related information needs to be reinitialized after retrieving the table again.
		if op.ResolveAutoLinkColumnKinds != nil {
			op.ResolveAutoLinkColumnKinds(table)
		}

		rowLock, err := table.CC.ModifyRows(op.ctx, candidateKeys)
		if err != nil {
			return fmt.Errorf("failed to lock rows for update: %w", err)
		}
		defer rowLock.Close()

		// The input scan selects candidates before acquiring row locks.
		// While waiting for those locks, another operation may change or
		// delete a candidate, making the scanned row or its WHERE result
		// stale. Reread each candidate under the locks, skip missing rows,
		// and recheck WHERE before evaluating SET against the reread row.
		rowFilter, err := newLockedRowFilter(op.ctx, op.kvBase, op.plan.TableName, op.plan.RefColumns, op.plan.FilterColumns)
		if err != nil {
			return err
		}
		defer rowFilter.Close()

		// Read referenced chunks for WHERE and SET first; matching rows need
		// the remaining stored chunks for the update, indexes and DML log.
		referencedChunkIndexes := buildChunkedColumnIndex(table, op.plan.RefColumns)
		rowMetaForFilter := table.NewKVRowMeta(op.plan.ReusedColumns, referencedChunkIndexes)
		storedChunkIndexes := bm.BuildChunkedColumnIndex(table.Columns)
		storedRowMeta := table.NewKVRowMeta(nil, storedChunkIndexes)

		remainingChunkIndexes := make(map[string]int)
		for key, index := range storedChunkIndexes {
			if _, loaded := rowMetaForFilter.ChunkedColumnIndex[key]; !loaded {
				remainingChunkIndexes[key] = index
			}
		}

		updatedRows := make([]bm.UpdatedRow, 0, len(candidateKeys))

		// GetValues expects fewer than 100 keys per request.
		for batchKeys := range slices.Chunk(rowLock.PKeys(), autoLinkBatchSize) {
			if err := op.ctx.Err(); err != nil {
				return err
			}

			rows, err := table.ReadRows(batchKeys, rowMetaForFilter, op.tx)
			if err != nil {
				return fmt.Errorf("failed to reread rows for update: %w", err)
			}

			// Recalculate the link formula columns after reading new rows from storage.
			if err := op.fillAutoLinks(rows); err != nil {
				return err
			}

			batchOldRows := make([]*sqltypes.KVRow, 0, len(rows))
			for i, row := range rows {
				if row == nil {
					continue
				}

				key := batchKeys[i]
				matches, err := rowFilter.matches(row, op.plan.Filter)
				if err != nil {
					return fmt.Errorf("failed to reevaluate WHERE for row %d: %w", key, err)
				}
				if !matches {
					continue
				}

				updatedValues, err := evaluateUpdatedRow(row, op.plan.SetColumnKeys, op.plan.SetValues)
				if err != nil {
					return fmt.Errorf("failed to evaluate SET for row %d: %w", key, err)
				}

				oldRow := storedRowFromLocked(row, rowMetaForFilter, storedRowMeta)
				batchOldRows = append(batchOldRows, oldRow)
				updatedRows = append(updatedRows, bm.UpdatedRow{PKey: key, UpdatedValues: updatedValues, OldRow: oldRow})
			}

			if len(batchOldRows) > 0 {
				if err := table.ReadRowsChunks(batchOldRows, remainingChunkIndexes); err != nil {
					return fmt.Errorf("failed to load remaining chunks for update: %w", err)
				}
			}
		}

		if len(updatedRows) == 0 {
			return nil
		}

		return table.Update(op.ctx, updatedRows, wtx)
	})
}

func (op *UpdateOp) fillAutoLinks(inputRows []*sqltypes.KVRow) error {
	if len(op.AutoLinks) == 0 {
		return nil
	}
	rows := make([]sqltypes.SQLRow, 0, len(inputRows))
	for _, innerRow := range inputRows {
		if innerRow != nil {
			rows = append(rows, innerRow)
		}
	}
	return op.autoLinkProcessor.fillAutoLinks(op.ctx, rows)
}

type DeleteOp struct {
	AutoLinks                  []*AutoLinkOperator
	autoLinkProcessor          *autoLinkBatchProcessor
	ResolveAutoLinkColumnKinds func(*bm.Table) (sqltypes.Columns, error)
	basicOperator
	plan   *plan.DeleteOp
	kvBase *bm.Base
	tx     kv.Txn
}

func NewDeleteOp(plan *plan.DeleteOp, ctx context.Context, kvBase *bm.Base, tx kv.Txn) *DeleteOp {
	op := new(DeleteOp)
	op.initBasicOperator(ctx)
	op.plan = plan
	op.kvBase = kvBase
	op.tx = tx
	return op
}

// Output implements the operator interface.
func (op *DeleteOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		op.autoLinkProcessor = newAutoLinkBatchProcessor(op.AutoLinks)

		var candidateKeys []uint64
		input := op.input
		for row := range input.Range() {
			if jointRow, ok := row.(*sqltypes.JointRow); ok {
				row = jointRow.GetChild(0)
			}

			if _, ok := row.(*sqltypes.KVRow); ok {
				candidateKeys = append(candidateKeys, uint64(row.PrimaryKey()))
			}
		}
		if input.Error() != nil {
			return input.Error()
		}

		select {
		case <-op.ctx.Done():
			return op.ctx.Err()
		default:
		}

		dmlLog := op.kvBase.GetDMLLog(op.plan.TableID)
		dmlLog.RLock()
		defer dmlLog.RUnlock()

		if len(candidateKeys) == 0 {
			return nil
		}

		// When op.tx is nil, a write transaction (WTX) is opened automatically.
		// Since WTXs have size limits, large INSERT, UPDATE, or DELETE batches
		// will fail, causing transaction errors. To handle high-volume row
		// processing, use the API instead.
		var wtx kv.WTX
		if op.tx != nil {
			var ok bool
			wtx, ok = op.tx.(kv.WTX)
			if !ok {
				return fmt.Errorf("invalid txn type %T for kv write", op.tx)
			}
		}

		table, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.tx)
		if err != nil {
			return fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
		}

		// The table cache is bypassed here to load the updated index. Therefore, the formula-related information needs to be reinitialized after retrieving the table again.
		if op.ResolveAutoLinkColumnKinds != nil {
			op.ResolveAutoLinkColumnKinds(table)
		}

		rowLock, err := table.CC.ModifyRows(op.ctx, candidateKeys)
		if err != nil {
			return fmt.Errorf("failed to lock rows for delete: %w", err)
		}
		defer rowLock.Close()

		// The input scan selects candidates before acquiring row locks.
		// While waiting for those locks, another operation may change or
		// delete a candidate, making the scanned row or its WHERE result
		// stale. Reread each candidate under the locks, skip missing rows,
		// and recheck WHERE before deleting the reread row.
		rowFilter, err := newLockedRowFilter(op.ctx, op.kvBase, op.plan.TableName, op.plan.RefColumns, op.plan.FilterColumns)
		if err != nil {
			return err
		}
		defer rowFilter.Close()

		// Read referenced chunks for WHERE first; matching rows need the
		// remaining stored chunks for index maintenance and the DML log.
		referencedChunkIndexes := buildChunkedColumnIndex(table, op.plan.RefColumns)
		rowMetaForFilter := table.NewKVRowMeta(op.plan.ReusedColumns, referencedChunkIndexes)
		storedChunkIndexes := bm.BuildChunkedColumnIndex(table.Columns)
		storedRowMeta := table.NewKVRowMeta(nil, storedChunkIndexes)

		remainingChunkIndexes := make(map[string]int)
		for key, index := range storedChunkIndexes {
			if _, loaded := rowMetaForFilter.ChunkedColumnIndex[key]; !loaded {
				remainingChunkIndexes[key] = index
			}
		}

		lockedKeys := rowLock.PKeys()
		deletedRows := make([]bm.DeletedRow, 0, len(lockedKeys))

		for batchKeys := range slices.Chunk(lockedKeys, autoLinkBatchSize) {
			if err := op.ctx.Err(); err != nil {
				return err
			}

			rows, err := table.ReadRows(batchKeys, rowMetaForFilter, op.tx)
			if err != nil {
				return fmt.Errorf("failed to reread rows for delete: %w", err)
			}

			// Recalculate the link formula columns after reading new rows from storage.
			if err := op.fillAutoLinks(rows); err != nil {
				return err
			}

			batchOldRows := make([]*sqltypes.KVRow, 0, len(rows))
			for i, row := range rows {
				if row == nil {
					continue
				}

				key := batchKeys[i]
				matches, err := rowFilter.matches(row, op.plan.Filter)
				if err != nil {
					return fmt.Errorf("failed to reevaluate WHERE for row %d: %w", key, err)
				}
				if !matches {
					continue
				}

				oldRow := storedRowFromLocked(row, rowMetaForFilter, storedRowMeta)
				batchOldRows = append(batchOldRows, oldRow)
				deletedRows = append(deletedRows, bm.DeletedRow{PKey: key, OldRow: oldRow})
			}

			if len(batchOldRows) > 0 {
				if err := table.ReadRowsChunks(batchOldRows, remainingChunkIndexes); err != nil {
					return fmt.Errorf("failed to load remaining chunks for delete: %w", err)
				}
			}
		}

		return table.DeleteRows(op.ctx, deletedRows, wtx)
	})
}

func (op *DeleteOp) fillAutoLinks(inputRows []*sqltypes.KVRow) error {
	if len(op.AutoLinks) == 0 {
		return nil
	}
	rows := make([]sqltypes.SQLRow, 0, len(inputRows))
	for _, innerRow := range inputRows {
		if innerRow != nil {
			rows = append(rows, innerRow)
		}
	}
	return op.autoLinkProcessor.fillAutoLinks(op.ctx, rows)
}

type lockedRowFilter struct {
	basicOperator
	calculator *formula.Calculator
}

// storedRowFromLocked shares stored data but excludes expression results and
// caches populated by WHERE/SET evaluation.
func storedRowFromLocked(row *sqltypes.KVRow, evaluationMeta, storedMeta *sqltypes.KVRowMeta) *sqltypes.KVRow {
	stored := sqltypes.NewKVRow(row.PKey, row.Raw, storedMeta)
	for key, index := range evaluationMeta.ChunkedColumnIndex {
		if value := row.ChunkValues[index]; value.Valid {
			stored.SetChunkValue(key, value.Value)
		}
	}
	return stored
}

func newLockedRowFilter(
	ctx context.Context, kvBase *bm.Base, tableName string,
	refColumns, filterColumns []string,
) (*lockedRowFilter, error) {
	filter := new(lockedRowFilter)
	filter.initBasicOperator(ctx)

	user, _ := ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	calculator, err := formula.NewCalculator(kvBase, tableName, refColumns, filterColumns, user)
	if err != nil {
		return nil, fmt.Errorf("failed to create formula calculator: %w", err)
	}
	filter.calculator = calculator

	return filter, nil
}

func (filter *lockedRowFilter) Close() {
	filter.calculator.Close()
}

func (filter *lockedRowFilter) matches(row sqltypes.SQLRow, condition ast.ExprNode) (bool, error) {
	if err := filter.calculator.Calc(row, nil, formula.FilterMode); err != nil {
		return false, fmt.Errorf("failed to calculate filter formula: %w", err)
	}
	return filter.satisfyWithError(condition, row)
}

func evaluateUpdatedRow(row sqltypes.SQLRow, columnKeys []string, values []*ast.ValueExpr) (sqltypes.Row, error) {
	if len(columnKeys) != len(values) {
		return nil, fmt.Errorf("update SET columns and values length mismatch")
	}

	updatedRow := make(sqltypes.Row, len(columnKeys))
	for i, valueExpr := range values {
		_, value, err := valueExpr.Eval(row)
		if err != nil {
			return nil, fmt.Errorf("failed to evaluate SET expression for column %s: %w", columnKeys[i], err)
		}
		updatedRow.Set(columnKeys[i], value)
	}
	return updatedRow, nil
}
