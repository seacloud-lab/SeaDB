package execute

import (
	"context"
	"errors"
	"fmt"
	"iter"

	"github.com/seafileltd/sea-db/engine/formula"
	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/fkv"
	"github.com/seafileltd/sea-db/utils"
)

// LoopJoinOp implements the loop join algorithm. For each input row, it scans
// the inner table and outputs a joint row that matches the join condition.
type LoopJoinOp struct {
	basicOperator
	plan *plan.LoopJoinOp

	inputs struct {
		outerTableInput utils.Iter[sqltypes.SQLRow]
	}
	kvBase       *bm.Base
	queryColumns *sqltypes.QueryColumns
	rowMeta      *sqltypes.KVRowMeta

	tx                fkv.Txn
	shouldDiscardTx   bool // if the tx is a temp, we should discard the tx after read completely
	kvTable           *bm.Table
	kvIndex           *bm.Index
	isInnerListColumn bool
	cal               *formula.Calculator
	cmp               func(v1, v2 interface{}) int
	user              *utils.UserInfo
}

func NewLoopJoinOp(plan *plan.LoopJoinOp, ctx context.Context, kvBase *bm.Base, queryColumns *sqltypes.QueryColumns, tx fkv.Txn) *LoopJoinOp {
	op := new(LoopJoinOp)
	op.initBasicOperator(ctx)

	op.plan = plan
	op.kvBase = kvBase
	op.queryColumns = queryColumns

	op.tx = tx
	op.user, _ = ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	return op
}

func (op *LoopJoinOp) SetInput(i int, it utils.Iter[sqltypes.SQLRow]) {
	switch i {
	case 0:
		op.inputs.outerTableInput = it
	}
}

func (op *LoopJoinOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		err := op.initIndexIter()
		if err != nil {
			return fmt.Errorf("loop join operator: %w", err)
		}
		defer func() {
			if op.shouldDiscardTx && op.tx != nil {
				op.tx.Close()
			}
		}()

		chunkedColumnIndex := buildChunkedColumnIndex(op.kvTable, op.queryColumns.RefColumns)
		op.rowMeta = op.kvTable.NewKVRowMeta(op.queryColumns.ReusedColumnIndex, chunkedColumnIndex)

		op.cmp = sqltypes.CompareAscNF
		op.cal, _ = formula.NewCalculator(op.kvBase, op.kvTable.Name, op.queryColumns.RefColumns, op.queryColumns.FilterColumns, op.user)
		defer op.cal.Close()

		it := op.inputs.outerTableInput
		for row := range it.Range() {
			err = op.scanInners(row, yield)
			if errors.Is(err, context.Canceled) {
				return nil
			} else if err != nil {
				return fmt.Errorf("loop join operator: failed to scan inners: %w", err)
			}
		}
		if it.Error() != nil {
			return it.Error()
		}

		return nil
	})
}

func (op *LoopJoinOp) scanInners(outerRow sqltypes.SQLRow, yield func(sqltypes.SQLRow) bool) error {
	if op.plan.IsLeftJoin() {
		return op.scanLeftJoinInners(outerRow, yield)
	}
	v1 := outerRow.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKey)
	// skip matching NULL values
	if sqltypes.IsNull(v1) {
		return nil
	}

	if op.plan.OpType == plan.JoinOpIn && !op.isInnerListColumn {
		slice, ok := v1.(*sqltypes.SQLSlice)
		if !ok || len(slice.Elements) == 0 {
			return nil
		}
		for _, v := range slice.Elements {
			err := op.scanInnersByValue(outerRow, v, yield)
			if err != nil {
				return err
			}
		}
		return nil
	} else {
		return op.scanInnersByValue(outerRow, v1, yield)
	}
}

func (op *LoopJoinOp) scanInnersByValue(outerRow sqltypes.SQLRow, v any, yield func(sqltypes.SQLRow) bool) error {
	if op.kvIndex.IsPrimaryKey() {
		it := op.kvIndex.ScanPrimaryKey(op.rowMeta, []any{v}, false, op.tx)
		for row := range it.Range() {
			v1 := row.Get(op.plan.InnerColumnKey)
			if op.cmp(v1, v) != 0 {
				break
			}
			err := op.writeInnerRow(outerRow, row, yield)
			if err != nil {
				return err
			}
		}
		if it.Error() != nil {
			return fmt.Errorf("failed to scan index values: %w", it.Error())
		}

		return nil
	} else {
		var pkeys []uint64
		it := op.kvIndex.Scan([]any{v}, false, op.tx)
		for item := range it.Range() {
			v1 := item.Value[op.plan.InnerColumnKey]
			if op.cmp(v1, v) != 0 {
				break
			}
			pkeys = append(pkeys, item.Key)

			if len(pkeys) >= vectorizedFetchRows {
				err := op.fetchRows(outerRow, pkeys, yield)
				if err != nil {
					return err
				}
				pkeys = nil
			}
		}
		if it.Error() != nil {
			return fmt.Errorf("failed to scan index: %w", it.Error())
		}

		if len(pkeys) > 0 {
			err := op.fetchRows(outerRow, pkeys, yield)
			if err != nil {
				return err
			}
		}

		return nil
	}
}

func (op *LoopJoinOp) fetchRows(outerRow sqltypes.SQLRow, pkeys []uint64, yield func(sqltypes.SQLRow) bool) error {
	innerRows, err := op.kvTable.ReadRows(pkeys, op.rowMeta, op.tx)
	if err != nil {
		return fmt.Errorf("failed to read rows: %w", err)
	}

	for _, innerRow := range innerRows {
		err := op.writeInnerRow(outerRow, innerRow, yield)
		if err != nil {
			return err
		}
	}

	return nil
}

func (op *LoopJoinOp) writeInnerRow(outerRow sqltypes.SQLRow, innerRow *sqltypes.KVRow, yield func(sqltypes.SQLRow) bool) error {
	if innerRow == nil {
		return nil
	}

	if op.cal != nil {
		op.cal.Calc(innerRow, nil, formula.FilterMode)
	}

	if !op.satisfy(op.plan.InnerTableFilter, innerRow) {
		return nil
	}

	if op.cal != nil {
		op.cal.Calc(innerRow, nil, formula.CalculateMode)
	}

	row := op.joinRow(outerRow, innerRow)

	if !op.satisfy(op.plan.OnFilter, row) {
		return nil
	}

	if !op.satisfy(op.plan.MultiTableFilter, row) {
		return nil
	}

	evalExprs(row, op.plan.SelectList)

	if !yield(row) {
		return context.Canceled
	}

	return nil
}

func (op *LoopJoinOp) scanLeftJoinInners(outerRow sqltypes.SQLRow, yield func(sqltypes.SQLRow) bool) error {
	v1 := outerRow.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKey)
	if sqltypes.IsNull(v1) {
		if !op.satisfy(op.plan.MultiTableFilter, outerRow) {
			return nil
		}
		row := op.joinRow(outerRow, sqltypes.NewJointRow())
		evalExprs(row, op.plan.SelectList)
		if !yield(row) {
			return context.Canceled
		}
		return nil
	}

	matched := false
	if op.plan.OpType == plan.JoinOpIn && !op.isInnerListColumn {
		slice, ok := v1.(*sqltypes.SQLSlice)
		if ok {
			for _, v := range slice.Elements {
				n, err := op.scanLeftJoinInnersByValue(outerRow, v, yield)
				if err != nil {
					return err
				}
				if n {
					matched = true
				}
			}
		}
	} else {
		n, err := op.scanLeftJoinInnersByValue(outerRow, v1, yield)
		if err != nil {
			return err
		}
		if n {
			matched = true
		}
	}

	if !matched {
		if !op.satisfy(op.plan.MultiTableFilter, outerRow) {
			return nil
		}
		row := op.joinRow(outerRow, sqltypes.NewJointRow())
		evalExprs(row, op.plan.SelectList)
		if !yield(row) {
			return context.Canceled
		}
		return nil
	}

	return nil
}

func (op *LoopJoinOp) scanLeftJoinInnersByValue(outerRow sqltypes.SQLRow, v any, yield func(sqltypes.SQLRow) bool) (bool, error) {
	matched := false
	if op.kvIndex.IsPrimaryKey() {
		it := op.kvIndex.ScanPrimaryKey(op.rowMeta, []any{v}, false, op.tx)
		for row := range it.Range() {
			v1 := row.Get(op.plan.InnerColumnKey)
			if op.cmp(v1, v) != 0 {
				break
			}
			n, err := op.writeLeftJoinInnerRow(outerRow, row, yield)
			if err != nil {
				return matched, err
			}
			if n > 0 {
				matched = true
			}
		}
		if it.Error() != nil {
			return matched, fmt.Errorf("failed to scan index values: %w", it.Error())
		}
	} else {
		var pkeys []uint64
		it := op.kvIndex.Scan([]any{v}, false, op.tx)
		for item := range it.Range() {
			v1 := item.Value[op.plan.InnerColumnKey]
			if op.cmp(v1, v) != 0 {
				break
			}
			pkeys = append(pkeys, item.Key)

			if len(pkeys) >= vectorizedFetchRows {
				n, err := op.fetchLeftJoinRows(outerRow, pkeys, yield)
				if err != nil {
					return matched, err
				}
				if n > 0 {
					matched = true
				}
				pkeys = nil
			}
		}
		if it.Error() != nil {
			return matched, fmt.Errorf("failed to scan index: %w", it.Error())
		}

		if len(pkeys) > 0 {
			n, err := op.fetchLeftJoinRows(outerRow, pkeys, yield)
			if err != nil {
				return matched, err
			}
			if n > 0 {
				matched = true
			}
		}
	}

	return matched, nil
}

func (op *LoopJoinOp) fetchLeftJoinRows(outerRow sqltypes.SQLRow, pkeys []uint64, yield func(sqltypes.SQLRow) bool) (int, error) {
	innerRows, err := op.kvTable.ReadRows(pkeys, op.rowMeta, op.tx)
	if err != nil {
		return 0, fmt.Errorf("failed to read rows: %w", err)
	}

	matched := 0
	for _, innerRow := range innerRows {
		n, err := op.writeLeftJoinInnerRow(outerRow, innerRow, yield)
		if err != nil {
			return 0, err
		}
		matched += n
	}

	return matched, nil
}

func (op *LoopJoinOp) writeLeftJoinInnerRow(outerRow sqltypes.SQLRow, innerRow *sqltypes.KVRow, yield func(sqltypes.SQLRow) bool) (int, error) {
	if innerRow == nil {
		return 0, nil
	}

	if op.cal != nil {
		op.cal.Calc(innerRow, nil, formula.FilterMode)
	}

	if !op.satisfy(op.plan.InnerTableFilter, innerRow) {
		return 0, nil
	}

	if op.cal != nil {
		op.cal.Calc(innerRow, nil, formula.CalculateMode)
	}

	row := op.joinRow(outerRow, innerRow)
	if !op.satisfy(op.plan.OnFilter, row) {
		return 0, nil
	}

	if !op.satisfy(op.plan.MultiTableFilter, row) {
		return 1, nil
	}

	evalExprs(row, op.plan.SelectList)

	if !yield(row) {
		return 0, context.Canceled
	}

	return 1, nil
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

	column, ok := kvTable.ColumnsByKey[op.plan.InnerColumnKey]
	if !ok {
		return fmt.Errorf("no such column %s", op.plan.InnerColumnKey)
	}
	if column.Kind == sqltypes.KindSlice {
		op.isInnerListColumn = true
	}

	index, ok := kvTable.Indexes[op.plan.IndexID]
	if !ok {
		return fmt.Errorf("index %v not found", op.plan.IndexID)
	}
	op.kvIndex = index

	return nil
}

func (op *LoopJoinOp) joinRow(outerRow sqltypes.SQLRow, innerRow sqltypes.SQLRow) *sqltypes.JointRow {
	switch out := outerRow.(type) {
	case *sqltypes.JointRow:
		row := out.Clone()
		row.AddChild(op.plan.InnerJoinIndex, innerRow)
		return row
	default:
		row := sqltypes.NewJointRow()
		row.AddChild(op.plan.OuterJoinIndex, outerRow)
		row.AddChild(op.plan.InnerJoinIndex, innerRow)
		return row
	}
}

// MergeJoinOp implements the merge join algorithm.
type MergeJoinOp struct {
	basicOperator
	plan   *plan.MergeJoinOp
	inputs [2]utils.Iter[sqltypes.SQLRow]

	row1 sqltypes.SQLRow
	row2 sqltypes.SQLRow
	cmp  func(v1, v2 interface{}) int
}

func NewMergeJoinOp(plan *plan.MergeJoinOp, ctx context.Context) *MergeJoinOp {
	op := new(MergeJoinOp)
	op.initBasicOperator(ctx)
	op.plan = plan
	return op
}

func (op *MergeJoinOp) SetInput(i int, it utils.Iter[sqltypes.SQLRow]) {
	if i < 0 || i > 1 {
		panic("invalid input index")
	}
	op.inputs[i] = it
}

func (op *MergeJoinOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		op.cmp = sqltypes.CompareAscNF
		if op.plan.Descending {
			op.cmp = sqltypes.CompareDescNL
		}

		next1, stop1 := iter.Pull(op.inputs[0].Range())
		next2, stop2 := iter.Pull(op.inputs[1].Range())
		defer stop1()
		defer stop2()

		op.row1, _ = next1()
		op.row2, _ = next2()

		for op.row1 != nil && op.row2 != nil {
			v1 := op.row1.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKey)
			v2 := op.row2.Gets(op.plan.InnerJoinIndex, op.plan.InnerColumnKey)
			if c := op.cmp(v1, v2); c < 0 {
				err := op.mergeLeftJoinRow(op.row1, yield)
				if errors.Is(err, context.Canceled) {
					return nil
				} else if err != nil {
					return err
				}
				op.row1, _ = next1()
				continue
			} else if c > 0 {
				op.row2, _ = next2()
				continue
			}

			err := op.mergeInner(v1, next1, next2, yield)
			if errors.Is(err, context.Canceled) {
				return nil
			} else if err != nil {
				return fmt.Errorf("merge join operator: %w", err)
			}
		}

		if op.plan.IsLeftJoin() && op.row1 != nil {
			for op.row1 != nil {
				err := op.mergeLeftJoinRow(op.row1, yield)
				if errors.Is(err, context.Canceled) {
					return nil
				} else if err != nil {
					return err
				}
				op.row1, _ = next1()
			}
		}

		if op.inputs[0].Error() != nil {
			return fmt.Errorf("merge join operator: %w", op.inputs[0].Error())
		}
		if op.inputs[1].Error() != nil {
			return fmt.Errorf("merge join operator: %w", op.inputs[1].Error())
		}

		return nil
	})
}

func (op *MergeJoinOp) mergeInner(v any, next1, next2 func() (sqltypes.SQLRow, bool), yield func(sqltypes.SQLRow) bool) error {
	buf := newFifoBuffer(SortBufferThreshold)
	defer buf.Close()

	for ; op.row2 != nil; op.row2, _ = next2() {
		innerRow := op.row2

		v2 := innerRow.Gets(op.plan.InnerJoinIndex, op.plan.InnerColumnKey)
		if op.cmp(v2, v) != 0 {
			break
		}

		err := buf.Push(innerRow)
		if err != nil {
			return fmt.Errorf("failed to push row: %w", err)
		}
	}

	for ; op.row1 != nil; op.row1, _ = next1() {
		outerRow := op.row1

		v1 := outerRow.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKey)
		if op.cmp(v1, v) != 0 {
			break
		}

		err := buf.Rewind()
		if err != nil {
			return fmt.Errorf("failed to rewind buffer: %w", err)
		}

		matched := false
		for {
			item, err := buf.Pop()
			if err != nil {
				return fmt.Errorf("failed to pop row: %w", err)
			} else if item == nil {
				break
			}

			innerRow := item

			row := op.joinRow(outerRow, innerRow)

			if !op.satisfy(op.plan.OnFilter, row) {
				continue
			}
			matched = true

			if !op.satisfy(op.plan.Filter, row) {
				continue
			}

			evalExprs(row, op.plan.SelectList)

			if !yield(row) {
				return context.Canceled
			}
		}
		if !matched {
			err := op.mergeLeftJoinRow(outerRow, yield)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func (op *MergeJoinOp) mergeLeftJoinRow(outerRow sqltypes.SQLRow, yield func(sqltypes.SQLRow) bool) error {
	if !op.plan.IsLeftJoin() {
		return nil
	}

	row := op.joinRow(outerRow, sqltypes.NewJointRow())
	if !op.satisfy(op.plan.Filter, row) {
		return nil
	}

	evalExprs(row, op.plan.SelectList)

	if !yield(row) {
		return context.Canceled
	}

	return nil
}

func (op *MergeJoinOp) joinRow(outerRow, innerRow sqltypes.SQLRow) *sqltypes.JointRow {
	switch out := outerRow.(type) {
	case *sqltypes.JointRow:
		row := out.Clone()
		switch in := innerRow.(type) {
		case *sqltypes.JointRow:
			row.AddChildren(in)
			return row
		default:
			row.AddChild(op.plan.InnerJoinIndex, innerRow)
			return row
		}
	default:
		row := sqltypes.NewJointRow()
		row.AddChild(op.plan.OuterJoinIndex, outerRow)
		switch in := innerRow.(type) {
		case *sqltypes.JointRow:
			row.AddChildren(in)
			return row
		default:
			row.AddChild(op.plan.InnerJoinIndex, innerRow)
			return row
		}
	}
}

// HashJoinOp implements the hash join algorithm.
type HashJoinOp struct {
	basicOperator
	plan   *plan.HashJoinOp
	inputs [2]utils.Iter[sqltypes.SQLRow]

	base *bm.Base
	tx   fkv.Txn

	ht HashTableIface
}

func NewHashJoinOp(plan *plan.HashJoinOp, ctx context.Context, base *bm.Base, tx fkv.Txn) *HashJoinOp {
	op := new(HashJoinOp)
	op.initBasicOperator(ctx)
	op.plan = plan
	op.base = base
	return op
}

func (op *HashJoinOp) SetInput(i int, it utils.Iter[sqltypes.SQLRow]) {
	if i < 0 || i > 1 {
		panic("invalid input index")
	}
	op.inputs[i] = it
}

func (op *HashJoinOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		err := op.build()
		if err != nil {
			return fmt.Errorf("failed to build hash table: %v", err)
		}

		it := op.inputs[0]
		for outerRow := range it.Range() {
			err := op.getInner(outerRow, yield)
			if errors.Is(err, context.Canceled) {
				return nil
			} else if err != nil {
				return err
			}
		}
		if it.Error() != nil {
			return fmt.Errorf("hash join operator: %w", it.Error())
		}

		return nil
	})
}

func (op *HashJoinOp) build() error {
	var err error
	if op.tx == nil {
		op.tx, err = op.base.NewReadTx()
		if err != nil {
			return fmt.Errorf("failed to start read tx: %w", err)
		}
		defer op.tx.Close()
	}

	table, err := op.base.GetTableByID(op.plan.InnerTableID, false, op.tx)
	if err != nil {
		return fmt.Errorf("table %s not found: %w", op.plan.InnerTableID, err)
	}
	column, ok := table.ColumnsByKey[op.plan.InnerColumnKey]
	if !ok {
		return fmt.Errorf("no such column %s", op.plan.InnerColumnKey)
	}

	op.ht = NewHashTable(column.Kind)

	it := op.inputs[1]
	for row := range it.Range() {
		value := row.Gets(op.plan.InnerJoinIndex, op.plan.InnerColumnKey)
		op.ht.Set(value, row)
	}
	if it.Error() != nil {
		return fmt.Errorf("failed to scan inner table: %w", it.Error())
	}

	return nil
}

func (op *HashJoinOp) getInner(outerRow sqltypes.SQLRow, yield func(sqltypes.SQLRow) bool) error {
	if op.plan.IsLeftJoin() {
		return op.getLeftJoinInner(outerRow, yield)
	}
	v := outerRow.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKey)
	if sqltypes.IsNull(v) {
		return nil
	}

	if op.plan.OpType == plan.JoinOpIn {
		slice, ok := v.(*sqltypes.SQLSlice)
		if !ok {
			return nil
		}
		for _, e := range slice.Elements {
			err := op.getInnerByValue(outerRow, e, yield)
			if err != nil {
				return err
			}
		}
		return nil
	} else {
		return op.getInnerByValue(outerRow, v, yield)
	}
}

func (op *HashJoinOp) getInnerByValue(outerRow sqltypes.SQLRow, v any, yield func(sqltypes.SQLRow) bool) error {
	rows := op.ht.Get(v)
	for _, innerRow := range rows {
		row := op.joinRow(outerRow, innerRow)

		if !op.satisfy(op.plan.OnFilter, row) {
			continue
		}

		if !op.satisfy(op.plan.Filter, row) {
			continue
		}

		evalExprs(row, op.plan.SelectList)

		if !yield(row) {
			return context.Canceled
		}
	}

	return nil
}

func (op *HashJoinOp) getLeftJoinInner(outerRow sqltypes.SQLRow, yield func(sqltypes.SQLRow) bool) error {
	v := outerRow.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKey)
	if sqltypes.IsNull(v) {
		if !op.satisfy(op.plan.Filter, outerRow) {
			return nil
		}
		row := op.joinRow(outerRow, sqltypes.NewJointRow())
		evalExprs(row, op.plan.SelectList)
		if !yield(row) {
			return context.Canceled
		}
		return nil
	}

	matched := false

	if op.plan.OpType == plan.JoinOpIn {
		slice, ok := v.(*sqltypes.SQLSlice)
		if ok {
			for _, e := range slice.Elements {
				n, err := op.getLeftJoinInnerByValue(outerRow, e, yield)
				if err != nil {
					return err
				}
				if n {
					matched = true
				}
			}
		}
	} else {
		n, err := op.getLeftJoinInnerByValue(outerRow, v, yield)
		if err != nil {
			return err
		}
		if n {
			matched = true
		}
	}

	if !matched {
		row := op.joinRow(outerRow, sqltypes.NewJointRow())
		if !op.satisfy(op.plan.Filter, row) {
			return nil
		}

		evalExprs(row, op.plan.SelectList)

		if !yield(row) {
			return context.Canceled
		}
	}

	return nil
}

func (op *HashJoinOp) getLeftJoinInnerByValue(outerRow sqltypes.SQLRow, v any, yield func(sqltypes.SQLRow) bool) (bool, error) {
	matched := false

	rows := op.ht.Get(v)
	for _, innerRow := range rows {
		row := op.joinRow(outerRow, innerRow)

		if !op.satisfy(op.plan.OnFilter, row) {
			continue
		}
		matched = true

		if !op.satisfy(op.plan.Filter, row) {
			continue
		}

		evalExprs(row, op.plan.SelectList)

		if !yield(row) {
			return matched, context.Canceled
		}
	}

	return matched, nil
}

func (op *HashJoinOp) joinRow(outerRow, innerRow sqltypes.SQLRow) *sqltypes.JointRow {
	switch out := outerRow.(type) {
	case *sqltypes.JointRow:
		row := out.Clone()
		switch in := innerRow.(type) {
		case *sqltypes.JointRow:
			row.AddChildren(in)
			return row
		default:
			row.AddChild(op.plan.InnerJoinIndex, innerRow)
			return row
		}
	default:
		row := sqltypes.NewJointRow()
		row.AddChild(op.plan.OuterJoinIndex, outerRow)
		switch in := innerRow.(type) {
		case *sqltypes.JointRow:
			row.AddChildren(in)
			return row
		default:
			row.AddChild(op.plan.InnerJoinIndex, innerRow)
			return row
		}
	}
}
