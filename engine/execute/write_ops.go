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
	tx     fkv.Txn
}

func NewInsertOp(plan *plan.InsertOp, ctx context.Context, cancel context.CancelFunc, wg *sync.WaitGroup, kvBase *bm.Base, tx fkv.Txn) Operator {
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

	// When op.tx is nil, a write transaction (WTX) is opened automatically.
	// Since WTXs have size limits, large INSERT, UPDATE, or DELETE batches
	// will fail, causing transaction errors. To handle high-volume row
	// processing, use the API instead.
	var mod fkv.Modifier
	if op.tx != nil {
		wtx, ok := op.tx.(*fkv.WTX)
		if !ok {
			op.err = fmt.Errorf("invalid txn type %T for kv write", op.tx)
			return
		}
		mod = wtx
	}

	dmlLog := op.kvBase.GetDMLLog(op.plan.TableID)
	dmlLog.RLock()
	defer dmlLog.RUnlock()

	table, err := op.kvBase.GetTableByID(op.plan.TableID, true, op.tx)
	if err != nil {
		op.err = fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
		return
	}

	if op.plan.Replace {
		_, err = table.Replace(op.ctx, op.plan.Rows, op.plan.UID)
		if err != nil {
			op.err = err
			return
		}
	} else {
		_, err = table.Insert(op.ctx, op.plan.Rows, op.plan.UID, mod)
		if err != nil {
			op.err = err
			return
		}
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
	tx     fkv.Txn
}

func NewUpdateOp(plan *plan.UpdateOp, ctx context.Context, cancel context.CancelFunc, wg *sync.WaitGroup, kvBase *bm.Base, tx fkv.Txn) *UpdateOp {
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

	dmlLog := op.kvBase.GetDMLLog(op.plan.TableID)
	dmlLog.RLock()
	defer dmlLog.RUnlock()

	if len(bmRows) > 0 {
		// When op.tx is nil, a write transaction (WTX) is opened automatically.
		// Since WTXs have size limits, large INSERT, UPDATE, or DELETE batches
		// will fail, causing transaction errors. To handle high-volume row
		// processing, use the API instead.
		var mod fkv.Modifier
		if op.tx != nil {
			wtx, ok := op.tx.(*fkv.WTX)
			if !ok {
				op.err = fmt.Errorf("invalid txn type %T for kv write", op.tx)
				return
			}
			mod = wtx
		}

		table, err := op.kvBase.GetTableByID(op.plan.TableID, true, op.tx)
		if err != nil {
			op.err = fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
			return
		}

		err = table.Update(op.ctx, bmRows, op.plan.UID, op.tx, mod)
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
	tx     fkv.Txn
}

func NewDeleteOp(plan *plan.DeleteOp, ctx context.Context, cancel context.CancelFunc, wg *sync.WaitGroup, kvBase *bm.Base, tx fkv.Txn) Operator {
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

	dmlLog := op.kvBase.GetDMLLog(op.plan.TableID)
	dmlLog.RLock()
	defer dmlLog.RUnlock()

	if len(keys) > 0 {
		// When op.tx is nil, a write transaction (WTX) is opened automatically.
		// Since WTXs have size limits, large INSERT, UPDATE, or DELETE batches
		// will fail, causing transaction errors. To handle high-volume row
		// processing, use the API instead.
		var mod fkv.Modifier
		if op.tx != nil {
			wtx, ok := op.tx.(*fkv.WTX)
			if !ok {
				op.err = fmt.Errorf("invalid txn type %T for kv write", op.tx)
				return
			}
			mod = wtx
		}

		table, err := op.kvBase.GetTableByID(op.plan.TableID, true, op.tx)
		if err != nil {
			op.err = fmt.Errorf("failed to get table %s: %w", op.plan.TableID, err)
			return
		}

		err = table.Delete(op.ctx, keys, true, op.tx, mod, true)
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
