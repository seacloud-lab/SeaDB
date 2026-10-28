package execute

import (
	"context"
	"fmt"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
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

// Start implements operator interface.
func (op *InsertOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		// When op.tx is nil, a write transaction (WTX) is opened automatically.
		// Since WTXs have size limits, large INSERT, UPDATE, or DELETE batches
		// will fail, causing transaction errors. To handle high-volume row
		// processing, use the API instead.
		var wtx kv.WTX
		var ok bool
		if op.tx != nil {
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

// Start implements operator interface.
func (op *UpdateOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		var bmRows []bm.UpdatedRow

		it := op.input
		for row := range it.Range() {
			jointRow, ok := row.(*sqltypes.JointRow)
			if ok {
				row = jointRow.GetChild(0)
			}

			kvRow, ok := row.(*sqltypes.KVRow)
			if !ok {
				continue
			}
			data := op.plan.Row
			if len(op.plan.Exprs) > 0 {
				data = make(sqltypes.Row, len(op.plan.Row)+len(op.plan.Exprs))
				for key, val := range op.plan.Row {
					data[key] = val
				}
				for _, item := range op.plan.Exprs {
					_, val, err := item.Expr.Eval(kvRow)
					if err != nil {
						return fmt.Errorf("column %s: %w", item.Column.Name, err)
					}
					var converted any
					if slice, ok := val.(*sqltypes.SQLSlice); ok {
						converted, err = bm.ConvertValue(item.Column, slice.Elements, true)
					} else {
						converted, err = bm.ConvertValue(item.Column, val, true)
					}
					if err != nil {
						return fmt.Errorf("column %s: %w", item.Column.Name, err)
					}
					data[item.Column.Key] = converted
				}
			}
			bmRows = append(bmRows, bm.UpdatedRow{
				PKey: uint64(kvRow.PrimaryKey()), Data: data,
			})
		}
		if it.Error() != nil {
			return it.Error()
		}

		select {
		case <-op.ctx.Done():
			return op.ctx.Err()
		default:
		}

		dmlLog := op.kvBase.GetDMLLog(op.plan.TableID)
		dmlLog.RLock()
		defer dmlLog.RUnlock()

		if len(bmRows) > 0 {
			// When op.tx is nil, a write transaction (WTX) is opened automatically.
			// Since WTXs have size limits, large INSERT, UPDATE, or DELETE batches
			// will fail, causing transaction errors. To handle high-volume row
			// processing, use the API instead.
			var wtx kv.WTX
			var ok bool
			if op.tx != nil {
				wtx, ok = op.tx.(kv.WTX)
				if !ok {
					return fmt.Errorf("invalid txn type %T for kv write", op.tx)
				}
			}

			table, err := op.kvBase.GetTableByID(op.plan.TableID, true, op.tx)
			if err != nil {
				return fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
			}

			err = table.Update(op.ctx, bmRows, wtx)
			if err != nil {
				return err
			}
		}

		return nil
	})
}

type DeleteOp struct {
	basicOperator
	plan   *plan.DeleteOp
	kvBase *bm.Base
	tx     kv.Txn
}

func NewDeleteOp(plan *plan.DeleteOp, ctx context.Context, kvBase *bm.Base, tx kv.Txn) Operator {
	op := new(DeleteOp)
	op.initBasicOperator(ctx)
	op.plan = plan
	op.kvBase = kvBase
	op.tx = tx
	return op
}

// Start implements operator interface.
func (op *DeleteOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		var keys []uint64
		it := op.input
		for row := range it.Range() {
			jointRow, ok := row.(*sqltypes.JointRow)
			if ok {
				row = jointRow.GetChild(0)
			}

			switch row.(type) {
			case *sqltypes.KVRow:
				keys = append(keys, uint64(row.PrimaryKey()))
			}
		}
		if it.Error() != nil {
			return it.Error()
		}

		select {
		case <-op.ctx.Done():
			return op.ctx.Err()
		default:
		}

		dmlLog := op.kvBase.GetDMLLog(op.plan.TableID)
		dmlLog.RLock()
		defer dmlLog.RUnlock()

		if len(keys) > 0 {
			// When op.tx is nil, a write transaction (WTX) is opened automatically.
			// Since WTXs have size limits, large INSERT, UPDATE, or DELETE batches
			// will fail, causing transaction errors. To handle high-volume row
			// processing, use the API instead.
			var wtx kv.WTX
			var ok bool
			if op.tx != nil {
				wtx, ok = op.tx.(kv.WTX)
				if !ok {
					return fmt.Errorf("invalid txn type %T for kv write", op.tx)
				}
			}

			table, err := op.kvBase.GetTableByID(op.plan.TableID, true, op.tx)
			if err != nil {
				return fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
			}

			err = table.Delete(op.ctx, keys, wtx)
			if err != nil {
				return err
			}
		}

		return nil
	})
}
