package execute

import (
	"context"
	"fmt"
	"sync"

	"github.com/seafileltd/dtable-db/engine/formula"
	"github.com/seafileltd/dtable-db/engine/optimizer/plan"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/storage/db"
	"github.com/seafileltd/dtable-db/utils"
)

// LoopJoinOp implements the loop join algorithm. For each input row, it scans
// the inner table and outputs a joint row that matches the join condition.
type LoopJoinOp struct {
	basicOperator
	plan *plan.LoopJoinOp

	inputs struct {
		outerTableInput <-chan sqltypes.SQLRow
	}
	kvBase       *bm.Base
	queryColumns *sqltypes.QueryColumns

	tx              db.ReadTxn
	shouldDiscardTx bool // if the tx is a temp, we should discard the tx after read completely
	kvTable         *bm.Table
	it              *bm.IndexIter
	cal             *formula.Calculator
	cmp             func(v1, v2 interface{}) int
	user            *utils.UserInfo
}

func NewLoopJoinOp(plan *plan.LoopJoinOp, ctx context.Context, wg *sync.WaitGroup, kvBase *bm.Base, queryColumns *sqltypes.QueryColumns, tx db.Txn) *LoopJoinOp {
	op := new(LoopJoinOp)
	op.initBasicOperator(ctx, wg)

	op.plan = plan
	op.kvBase = kvBase
	op.queryColumns = queryColumns

	op.tx = tx
	op.user, _ = ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	return op
}

func (op *LoopJoinOp) SetInput(i int, c <-chan sqltypes.SQLRow) {
	switch i {
	case 0:
		op.inputs.outerTableInput = c
	}
}

func (op *LoopJoinOp) Start() {
	op.wg.Add(1)
	go op.start()
}

func (op *LoopJoinOp) start() {
	defer op.close("loop join operator")

	err := op.initIndexIter()
	if err != nil {
		op.err = fmt.Errorf("loop join operator: %w", err)
		return
	}
	defer func() {
		if op.it != nil {
			op.it.Close()
		}
		if op.shouldDiscardTx && op.tx != nil {
			op.tx.Discard()
		}
	}()

	op.cmp = sqltypes.CompareAscNL
	op.cal, _ = formula.NewCalculator(op.kvBase, op.kvTable.Name, op.queryColumns.RefColumns, op.queryColumns.FilterColumns, op.user)
	defer op.cal.Close()

	for {
		row, err := op.readRow(op.inputs.outerTableInput)
		if err != nil {
			op.err = fmt.Errorf("loop join operator: failed to read outer row: %w", err)
			return
		} else if row == nil {
			break
		}

		outerRow, ok := row.(*sqltypes.JointRow)
		if !ok {
			op.err = fmt.Errorf("loop join operator: invalid row type: %T", row)
			return
		}

		err = op.scanInners(outerRow)
		if err != nil {
			op.err = fmt.Errorf("loop join operator: failed to scan inners: %w", err)
			return
		}
	}
}

func (op *LoopJoinOp) scanInners(outerRow *sqltypes.JointRow) error {
	v1 := outerRow.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKey)
	// skip matching NULL values
	if sqltypes.IsNull(v1) {
		return nil
	}

	if op.it == nil {
		return nil
	}

	for op.it.Seek([]interface{}{v1}); op.it.Valid(); op.it.Next() {
		item, err := op.it.Item()
		if err != nil {
			return fmt.Errorf("failed to get index item: %w", err)
		}
		v3 := item.Value[op.plan.InnerColumnKey]
		if op.cmp(v3, v1) != 0 {
			break
		}

		innerRow, err := op.kvTable.ReadRow(item.Key, true, op.tx)
		if err != nil {
			return fmt.Errorf("failed to read row: %w", err)
		}

		if op.cal != nil {
			op.cal.Calc(innerRow, nil, formula.FilterMode)
		}

		if !op.satisfy(op.plan.InnerTableFilter, innerRow) {
			continue
		}

		if op.cal != nil {
			op.cal.Calc(innerRow, nil, formula.CalculateMode)
		}

		innerRow.Set("_pk", float64(innerRow.PrimaryKey()))
		row := op.joinRow(outerRow, op.plan.InnerTableID, innerRow)

		if !op.satisfy(op.plan.MultiTableFilter, row) {
			continue
		}

		evalExprs(row, op.plan.SelectList)
		err = op.writeRow(row)
		if err != nil {
			return err
		}
	}

	return nil
}

// initIndexIter inits the index iterator if there are imported rows.
// Error cases should be pre-checked by checkJoinColumn() in checker.
func (op *LoopJoinOp) initIndexIter() error {
	var err error
	if op.tx == nil {
		op.shouldDiscardTx = true
		op.tx, err = op.kvBase.NewReadTx()
		if err != nil {
			return fmt.Errorf("failed to start read tx: %w", err)
		}
	}

	kvTable, err := op.kvBase.GetTableByID(op.plan.InnerTableID, false, op.tx)
	if err != nil {
		return fmt.Errorf("kv table %s not found: %w", op.plan.InnerTableID, err)
	}
	op.kvTable = kvTable

	index, err := kvTable.GetIndexMatch(true, op.plan.InnerColumnKey)
	if err != nil || index == nil {
		return fmt.Errorf("index of column %s on table %s not found: %w", op.plan.InnerColumnKey, op.plan.InnerTableID, err)
	}

	it, err := index.NewIterator(nil, false, op.tx)
	if err != nil {
		return fmt.Errorf("failed to create index interator of column %s on table %s: %w", op.plan.InnerColumnKey, op.plan.InnerTableID, err)
	}
	op.it = it

	return nil
}

func (op *LoopJoinOp) joinRow(outerRow *sqltypes.JointRow, innerTable string, innerRow sqltypes.SQLRow) *sqltypes.JointRow {
	row := outerRow.Clone()
	row.AddChild(op.plan.InnerJoinIndex, innerRow)
	return row
}

// MergeJoinOp implements the merge join algorithm.
type MergeJoinOp struct {
	basicOperator
	plan   *plan.MergeJoinOp
	inputs [2]<-chan sqltypes.SQLRow

	cmp func(v1, v2 interface{}) int
}

func NewMergeJoinOp(plan *plan.MergeJoinOp, ctx context.Context, wg *sync.WaitGroup) *MergeJoinOp {
	op := new(MergeJoinOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	return op
}

func (op *MergeJoinOp) SetInput(i int, c <-chan sqltypes.SQLRow) {
	if i < 0 || i > 1 {
		panic("invalid input index")
	}
	op.inputs[i] = c
}

func (op *MergeJoinOp) Start() {
	op.wg.Add(1)
	go op.start()
}

func (op *MergeJoinOp) start() {
	defer op.close("merge join operator")

	op.cmp = sqltypes.CompareAscNL
	if op.plan.Descending {
		op.cmp = sqltypes.CompareDescNL
	}

	it1 := newInputIterator(op.ctx, op.inputs[0])
	it2 := newInputIterator(op.ctx, op.inputs[1])
	it1.Next()
	it2.Next()

	for it1.Item() != nil && it2.Item() != nil {
		row1, ok := it1.Item().(*sqltypes.JointRow)
		if !ok {
			op.err = fmt.Errorf("merge join operator: invalid row type: %T", it1.Item())
			return
		}
		row2, ok := it2.Item().(*sqltypes.JointRow)
		if !ok {
			op.err = fmt.Errorf("merge join operator: invalid row type: %T", it2.Item())
			return
		}

		v1 := row1.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKey)
		v2 := row2.Gets(op.plan.InnerJoinIndex, op.plan.InnerColumnKey)
		if c := op.cmp(v1, v2); c < 0 {
			it1.Next()
			continue
		} else if c > 0 {
			it2.Next()
			continue
		}

		err := op.mergeInner(v1, it1, it2)
		if err != nil {
			op.err = fmt.Errorf("merge join operator: %w", err)
			return
		}
	}

	if it1.Error() != nil {
		op.err = fmt.Errorf("merge join operator: %w", it1.Error())
		return
	}
	if it2.Error() != nil {
		op.err = fmt.Errorf("merge join operator: %w", it2.Error())
		return
	}
}

func (op *MergeJoinOp) mergeInner(v interface{}, it1, it2 *inputIterator) error {
	buf := newFifoBuffer(SortBufferThreshold)
	defer buf.Close()

	for ; it2.Item() != nil; it2.Next() {
		innerRow, ok := it2.Item().(*sqltypes.JointRow)
		if !ok {
			return fmt.Errorf("invalid inner row type: %T", it2.Item())
		}

		v2 := innerRow.Gets(op.plan.InnerJoinIndex, op.plan.InnerColumnKey)
		if op.cmp(v2, v) != 0 {
			break
		}

		err := buf.Push(innerRow)
		if err != nil {
			return fmt.Errorf("failed to push row: %w", err)
		}
	}
	if it2.Error() != nil {
		return it2.Error()
	}

	for ; it1.Item() != nil; it1.Next() {
		outerRow, ok := it1.Item().(*sqltypes.JointRow)
		if !ok {
			return fmt.Errorf("invalid outer row type: %T", it1.Item())
		}

		v1 := outerRow.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKey)
		if op.cmp(v1, v) != 0 {
			break
		}

		err := buf.Rewind()
		if err != nil {
			return fmt.Errorf("failed to rewind buffer: %w", err)
		}

		for {
			item, err := buf.Pop()
			if err != nil {
				return fmt.Errorf("failed to pop row: %w", err)
			} else if item == nil {
				break
			}

			innerRow, ok := item.(*sqltypes.JointRow)
			if !ok {
				return fmt.Errorf("invalid inner row type: %T", item)
			}

			row := op.joinRow(outerRow, innerRow)

			if !op.satisfy(op.plan.Filter, row) {
				continue
			}

			evalExprs(row, op.plan.SelectList)
			err = op.writeRow(row)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func (op *MergeJoinOp) joinRow(outerRow, innerRow *sqltypes.JointRow) *sqltypes.JointRow {
	row := outerRow.Clone()
	row.AddChildren(innerRow)
	// innerRow.Cache is not copied because it should be empty.
	return row
}
