package execute

import (
	"context"
	"fmt"
	"sync"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/fkv"
)

// InsertOp inserts a row into key value.
type InsertOp struct {
	basicOperator
	plan   *plan.InsertOp
	cancel context.CancelFunc
	kvBase *bm.Base
	rtx    *fkv.RTX
}

func NewInsertOp(plan *plan.InsertOp, ctx context.Context, cancel context.CancelFunc, wg *sync.WaitGroup, kvBase *bm.Base, rtx *fkv.RTX) Operator {
	op := new(InsertOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	op.cancel = cancel
	op.kvBase = kvBase
	op.rtx = rtx
	return op
}

// Start implements operator interface.
func (op *InsertOp) Start() {
	op.wg.Add(1)
	defer op.close()

	table, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.rtx)
	if err != nil {
		op.err = fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
		return
	}

	err = table.Insert(op.ctx, op.plan.Rows, op.plan.UID, nil)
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
	rtx    *fkv.RTX
}

func NewUpdateOp(plan *plan.UpdateOp, ctx context.Context, cancel context.CancelFunc, wg *sync.WaitGroup, kvBase *bm.Base, rtx *fkv.RTX) *UpdateOp {
	op := new(UpdateOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	op.cancel = cancel
	op.kvBase = kvBase
	op.rtx = rtx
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
		table, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.rtx)
		if err != nil {
			op.err = fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
			return
		}

		err = table.Update(op.ctx, bmRows, op.plan.UID, op.rtx, nil)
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
	tx     *fkv.RTX
}

func NewDeleteOp(plan *plan.DeleteOp, ctx context.Context, cancel context.CancelFunc, wg *sync.WaitGroup, kvBase *bm.Base, tx *fkv.RTX) Operator {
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
		table, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.tx)
		if err != nil {
			op.err = fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
			return
		}

		err = table.Delete(op.ctx, keys, true, nil, true)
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
