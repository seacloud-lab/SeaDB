package execute

import (
	"context"
	"fmt"
	"sync"

	"github.com/seafileltd/dtable-db/engine/optimizer/plan"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/storage/db"
)

// InsertOp inserts a row into key value.
type InsertOp struct {
	basicOperator
	plan   *plan.InsertOp
	cancel context.CancelFunc
	kvBase *bm.Base
	tx     db.Txn
}

func NewInsertOp(plan *plan.InsertOp, ctx context.Context, cancel context.CancelFunc, wg *sync.WaitGroup, kvBase *bm.Base, tx db.Txn) Operator {
	op := new(InsertOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	op.cancel = cancel
	op.kvBase = kvBase
	op.tx = tx
	return op
}

// Start implements operator interface.
func (op *InsertOp) Start() {
	op.wg.Add(1)
	defer op.close()

	var tx db.WriteTxn
	if op.tx != nil {
		wtx, ok := op.tx.(db.WriteTxn)
		if !ok {
			op.err = fmt.Errorf("invalid txn type %T for kv write", op.tx)
			return
		}
		tx = wtx
	}

	table, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.tx)
	if err != nil {
		op.err = fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
		return
	}

	err = table.Insert(op.ctx, op.plan.Rows, op.plan.UID, tx)
	if err != nil {
		op.err = err
		return
	}
}

func (op *InsertOp) close() {
	op.basicOperator.close("insert operator")
	op.cancel()
}

// UpdateOp updates a row in key value.
type UpdateOp struct {
	basicOperator
	plan   *plan.UpdateOp
	cancel context.CancelFunc
	kvBase *bm.Base
	tx     db.Txn
}

func NewUpdateOp(plan *plan.UpdateOp, ctx context.Context, cancel context.CancelFunc, wg *sync.WaitGroup, kvBase *bm.Base, tx db.Txn) *UpdateOp {
	op := new(UpdateOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	op.cancel = cancel
	op.kvBase = kvBase
	op.tx = tx
	return op
}

// Start implements operator interface.
func (op *UpdateOp) Start() {
	op.wg.Add(1)
	defer op.close()

	var bmRows []bm.UpdatedRow
	for row := range op.input {
		jointRow, ok := row.(*sqltypes.JointRow)
		if ok {
			row = jointRow.GetChild(0)
		}

		switch row.(type) {
		case *sqltypes.KVRow:
			bmRows = append(bmRows, bm.UpdatedRow{
				PKey: uint64(row.PrimaryKey()), Data: op.plan.Row,
			})
		}
	}

	select {
	case <-op.ctx.Done():
		op.err = op.ctx.Err()
		return
	default:
	}

	if len(bmRows) > 0 {
		var tx db.WriteTxn
		if op.tx != nil {
			wtx, ok := op.tx.(db.WriteTxn)
			if !ok {
				op.err = fmt.Errorf("invalid txn type %T for kv write", op.tx)
				return
			}
			tx = wtx
		}

		table, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.tx)
		if err != nil {
			op.err = fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
			return
		}

		err = table.Update(op.ctx, bmRows, op.plan.UID, tx)
		if err != nil {
			op.err = err
			return
		}
	}
}

func (op *UpdateOp) close() {
	op.basicOperator.close("update operator")
	op.cancel()
}

type DeleteOp struct {
	basicOperator
	plan   *plan.DeleteOp
	cancel context.CancelFunc
	kvBase *bm.Base
	tx     db.Txn
}

func NewDeleteOp(plan *plan.DeleteOp, ctx context.Context, cancel context.CancelFunc, wg *sync.WaitGroup, kvBase *bm.Base, tx db.Txn) Operator {
	op := new(DeleteOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	op.cancel = cancel
	op.kvBase = kvBase
	op.tx = tx
	return op
}

// Start implements operator interface.
func (op *DeleteOp) Start() {
	op.wg.Add(1)
	defer op.close()

	var keys []uint64
	for row := range op.input {
		jointRow, ok := row.(*sqltypes.JointRow)
		if ok {
			row = jointRow.GetChild(0)
		}

		switch row.(type) {
		case *sqltypes.KVRow:
			keys = append(keys, uint64(row.PrimaryKey()))
		}
	}

	select {
	case <-op.ctx.Done():
		op.err = op.ctx.Err()
		return
	default:
	}

	if len(keys) > 0 {
		var tx db.WriteTxn
		if op.tx != nil {
			wtx, ok := op.tx.(db.WriteTxn)
			if !ok {
				op.err = fmt.Errorf("invalid txn type %T for kv write", op.tx)
				return
			}
			tx = wtx
		}

		table, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.tx)
		if err != nil {
			op.err = fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
			return
		}

		err = table.Delete(op.ctx, keys, true, tx, true)
		if err != nil {
			op.err = err
			return
		}
	}
}

func (op *DeleteOp) close() {
	op.basicOperator.close("delete operator")
	op.cancel()
}
