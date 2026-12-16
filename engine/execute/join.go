package execute

import (
	"bytes"
	"context"
	"fmt"
	"iter"
	"math"
	"slices"

	"github.com/seafileltd/sea-db/engine/formula"
	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"
)

// LoopJoinOp implements the loop join algorithm. For each input row, it scans
// the inner table and outputs a joint row that matches the join condition.
type LoopJoinOp struct {
	AutoLinks         []*AutoLinkOperator
	autoLinkProcessor *autoLinkBatchProcessor
	basicOperator
	plan *plan.LoopJoinOp

	inputs struct {
		outerTableInput utils.Iter[sqltypes.SQLRow]
	}
	kvBase       *bm.Base
	queryColumns *sqltypes.QueryColumns
	rowMeta      *sqltypes.KVRowMeta

	tx                kv.Txn
	shouldDiscardTx   bool // if the tx is a temp, we should discard the tx after read completely
	kvTable           *bm.Table
	kvIndex           *bm.Index
	isInnerListColumn bool
	cal               *formula.Calculator
	cmp               func(v1, v2 interface{}) int
	user              *utils.UserInfo
}

func NewLoopJoinOp(plan *plan.LoopJoinOp, ctx context.Context, kvBase *bm.Base, queryColumns *sqltypes.QueryColumns, tx kv.Txn) *LoopJoinOp {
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
		op.autoLinkProcessor = newAutoLinkBatchProcessor(op.AutoLinks)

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

		it := op.inputs.outerTableInput
		it = utils.Interrupt(it, op.ctx)
		for row := range it.Range() {
			stop, err := op.scanInners(row, yield)
			if err != nil {
				return fmt.Errorf("loop join operator: failed to scan inners: %w", err)
			} else if stop {
				return nil
			}
		}
		if it.Error() != nil {
			return it.Error()
		}

		return nil
	})
}

func (op *LoopJoinOp) scanInners(outerRow sqltypes.SQLRow, yield func(sqltypes.SQLRow) bool) (bool, error) {
	if op.plan.IsLeftJoin() {
		return op.scanLeftJoinInners(outerRow, yield)
	}
	v1 := outerRow.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKeys[0])
	// skip matching NULL values
	if sqltypes.IsNull(v1) {
		return false, nil
	}

	if op.plan.OpType == plan.JoinOpIn && !op.isInnerListColumn {
		slice, ok := v1.(*sqltypes.SQLSlice)
		if !ok || len(slice.Elements) == 0 {
			return false, nil
		}
		for v := range distinctJoinElements(slice.Elements) {
			stop, err := op.scanInnersByValue(outerRow, v, yield)
			if err != nil {
				return false, err
			} else if stop {
				return true, nil
			}
		}
		return false, nil
	} else {
		return op.scanInnersByValue(outerRow, v1, yield)
	}
}

// distinctJoinElements visits each element in a list.
// IN joins use stored list columns whose element types are comparable.
func distinctJoinElements(elements []any) iter.Seq[any] {
	if len(elements) <= 1 {
		return slices.Values(elements)
	}

	return func(yield func(any) bool) {
		seen := make(map[any]struct{})
		for _, value := range elements {
			if _, ok := seen[value]; ok {
				continue
			}

			seen[value] = struct{}{}
			if !yield(value) {
				return
			}
		}
	}
}

func (op *LoopJoinOp) scanInnersByValue(outerRow sqltypes.SQLRow, v any, yield func(sqltypes.SQLRow) bool) (bool, error) {
	if op.kvIndex.IsPrimaryKey() {
		rows := make([]*sqltypes.KVRow, 0, autoLinkBatchSize)
		it := op.kvIndex.ScanPrimaryKey(op.rowMeta, []any{v}, false, op.tx)
		it = utils.Interrupt(it, op.ctx)
		for row := range it.Range() {
			v1 := row.Get(op.plan.InnerColumnKeys[0])
			if op.cmp(v1, v) != 0 {
				break
			}

			rows = append(rows, row)
			if len(rows) >= autoLinkBatchSize {
				if err := op.fillInnerAutoLinks(rows); err != nil {
					return false, err
				}
				for _, newRow := range rows {
					stop := op.writeInnerRow(outerRow, newRow, yield)
					if stop {
						return true, nil
					}
				}
				rows = rows[:0]
			}
		}

		if len(rows) > 0 {
			if err := op.fillInnerAutoLinks(rows); err != nil {
				return false, err
			}
			for _, newRow := range rows {
				stop := op.writeInnerRow(outerRow, newRow, yield)
				if stop {
					return true, nil
				}
			}
		}

		if it.Error() != nil {
			return false, fmt.Errorf("failed to scan index values: %w", it.Error())
		}

		return false, nil
	} else {
		var pkeys []uint64
		it := op.kvIndex.Scan([]any{v}, false, op.tx)
		it = utils.Interrupt(it, op.ctx)
		for item := range it.Range() {
			v1 := item.Value[op.plan.InnerColumnKeys[0]]
			if op.cmp(v1, v) != 0 {
				break
			}
			pkeys = append(pkeys, item.Key)

			if len(pkeys) >= autoLinkBatchSize {
				stop, err := op.fetchRows(outerRow, pkeys, yield)
				if err != nil {
					return false, err
				} else if stop {
					return true, nil
				}
				pkeys = nil
			}
		}
		if it.Error() != nil {
			return false, fmt.Errorf("failed to scan index: %w", it.Error())
		}

		if len(pkeys) > 0 {
			stop, err := op.fetchRows(outerRow, pkeys, yield)
			if err != nil {
				return false, err
			} else if stop {
				return true, nil
			}
		}

		return false, nil
	}
}

func (op *LoopJoinOp) fetchRows(outerRow sqltypes.SQLRow, pkeys []uint64, yield func(sqltypes.SQLRow) bool) (bool, error) {
	innerRows, err := op.kvTable.ReadRows(pkeys, op.rowMeta, op.tx)
	if err != nil {
		return false, fmt.Errorf("failed to read rows: %w", err)
	}
	if err := op.fillInnerAutoLinks(innerRows); err != nil {
		return false, err
	}

	for _, innerRow := range innerRows {
		stop := op.writeInnerRow(outerRow, innerRow, yield)
		if stop {
			return true, nil
		}
	}

	return false, nil
}

func (op *LoopJoinOp) writeInnerRow(outerRow sqltypes.SQLRow, innerRow *sqltypes.KVRow, yield func(sqltypes.SQLRow) bool) bool {
	if innerRow == nil {
		return false
	}

	if op.cal != nil {
		op.cal.Calc(innerRow, nil, formula.FilterMode)
	}

	if !op.satisfy(op.plan.InnerTableFilter, innerRow) {
		return false
	}

	if op.cal != nil {
		op.cal.Calc(innerRow, nil, formula.CalculateMode)
	}

	row := op.joinRow(outerRow, innerRow)

	if !op.satisfy(op.plan.OnFilter, row) {
		return false
	}

	if !op.satisfy(op.plan.MultiTableFilter, row) {
		return false
	}

	evalExprs(row, op.plan.SelectList)

	return !yield(row)
}

func (op *LoopJoinOp) scanLeftJoinInners(outerRow sqltypes.SQLRow, yield func(sqltypes.SQLRow) bool) (bool, error) {
	if len(op.plan.InnerColumnKeys) > 1 {
		matched, stop, err := op.ScanLeftJoinCompositeIndex(outerRow, yield)
		if stop || err != nil || matched {
			return stop, err
		}
		row := op.joinRow(outerRow, sqltypes.NewJointRow())
		if !op.satisfy(op.plan.MultiTableFilter, row) {
			return false, nil
		}
		evalExprs(row, op.plan.SelectList)
		return !yield(row), nil
	}
	v1 := outerRow.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKeys[0])
	if sqltypes.IsNull(v1) {
		if !op.satisfy(op.plan.MultiTableFilter, outerRow) {
			return false, nil
		}
		row := op.joinRow(outerRow, sqltypes.NewJointRow())
		evalExprs(row, op.plan.SelectList)
		if !yield(row) {
			return true, nil
		}
		return false, nil
	}

	matched := false
	if op.plan.OpType == plan.JoinOpIn && !op.isInnerListColumn {
		slice, ok := v1.(*sqltypes.SQLSlice)
		if ok {
			for v := range distinctJoinElements(slice.Elements) {
				n, stop, err := op.scanLeftJoinInnersByValue(outerRow, v, yield)
				if err != nil {
					return false, err
				} else if stop {
					return true, nil
				}
				if n {
					matched = true
				}
			}
		}
	} else {
		n, stop, err := op.scanLeftJoinInnersByValue(outerRow, v1, yield)
		if err != nil {
			return false, err
		} else if stop {
			return true, nil
		}
		if n {
			matched = true
		}
	}

	if !matched {
		if !op.satisfy(op.plan.MultiTableFilter, outerRow) {
			return false, nil
		}
		row := op.joinRow(outerRow, sqltypes.NewJointRow())
		evalExprs(row, op.plan.SelectList)
		if !yield(row) {
			return true, nil
		}
		return false, nil
	}

	return false, nil
}

func (op *LoopJoinOp) ScanLeftJoinCompositeIndex(outerRow sqltypes.SQLRow, yield func(sqltypes.SQLRow) bool) (matched, stop bool, err error) {
	outerKeys := op.plan.OuterColumnKeys
	values := make([]any, len(outerKeys))
	for i, key := range outerKeys {
		v := outerRow.Gets(op.plan.OuterJoinIndex, key)
		if sqltypes.IsNull(v) {
			return false, false, nil
		}
		values[i] = v
	}

	it := utils.Interrupt(op.kvIndex.Scan(values, false, op.tx), op.ctx)
	pkeys := make([]uint64, 0, autoLinkBatchSize)
	flush := func() (bool, error) {
		n, stop, err := op.fetchLeftJoinRows(outerRow, pkeys, yield)
		matched = matched || n > 0
		pkeys = pkeys[:0]
		return stop, err
	}

	for item := range it.Range() {
		pkeys = append(pkeys, item.Key)
		if len(pkeys) >= autoLinkBatchSize {
			if stop, err := flush(); stop || err != nil {
				return matched, stop, err
			}
		}
	}
	if err := it.Error(); err != nil {
		return matched, false, fmt.Errorf("failed to scan index: %w", err)
	}
	if len(pkeys) > 0 {
		stop, err = flush()
	}
	return matched, stop, err
}

func (op *LoopJoinOp) scanLeftJoinInnersByValue(outerRow sqltypes.SQLRow, v any, yield func(sqltypes.SQLRow) bool) (bool, bool, error) {
	matched := false
	if op.kvIndex.IsPrimaryKey() {
		rows := make([]*sqltypes.KVRow, 0, autoLinkBatchSize)
		it := op.kvIndex.ScanPrimaryKey(op.rowMeta, []any{v}, false, op.tx)
		it = utils.Interrupt(it, op.ctx)
		for row := range it.Range() {
			v1 := row.Get(op.plan.InnerColumnKeys[0])
			if op.cmp(v1, v) != 0 {
				break
			}
			rows = append(rows, row)
			if len(rows) >= autoLinkBatchSize {
				if err := op.fillInnerAutoLinks(rows); err != nil {
					return matched, false, err
				}

				for _, newRow := range rows {
					n, stop := op.writeLeftJoinInnerRow(outerRow, newRow, yield)
					if stop {
						return matched, true, nil
					}
					if n > 0 {
						matched = true
					}
				}
				rows = rows[:0]
			}
		}

		if len(rows) > 0 {
			if err := op.fillInnerAutoLinks(rows); err != nil {
				return matched, false, err
			}
			for _, newRow := range rows {
				n, stop := op.writeLeftJoinInnerRow(outerRow, newRow, yield)
				if stop {
					return matched, true, nil
				}
				if n > 0 {
					matched = true
				}

			}
		}

		if it.Error() != nil {
			return matched, false, fmt.Errorf("failed to scan index values: %w", it.Error())
		}
	} else {
		var pkeys []uint64
		it := op.kvIndex.Scan([]any{v}, false, op.tx)
		it = utils.Interrupt(it, op.ctx)
		for item := range it.Range() {
			v1 := item.Value[op.plan.InnerColumnKeys[0]]
			if op.cmp(v1, v) != 0 {
				break
			}
			pkeys = append(pkeys, item.Key)

			if len(pkeys) >= autoLinkBatchSize {
				n, stop, err := op.fetchLeftJoinRows(outerRow, pkeys, yield)
				if err != nil {
					return matched, false, err
				} else if stop {
					return matched, true, nil
				}
				if n > 0 {
					matched = true
				}
				pkeys = nil
			}
		}
		if it.Error() != nil {
			return matched, false, fmt.Errorf("failed to scan index: %w", it.Error())
		}

		if len(pkeys) > 0 {
			n, stop, err := op.fetchLeftJoinRows(outerRow, pkeys, yield)
			if err != nil {
				return matched, false, err
			} else if stop {
				return matched, true, nil
			}
			if n > 0 {
				matched = true
			}
		}
	}

	return matched, false, nil
}

func (op *LoopJoinOp) fetchLeftJoinRows(outerRow sqltypes.SQLRow, pkeys []uint64, yield func(sqltypes.SQLRow) bool) (int, bool, error) {
	innerRows, err := op.kvTable.ReadRows(pkeys, op.rowMeta, op.tx)
	if err != nil {
		return 0, false, fmt.Errorf("failed to read rows: %w", err)
	}
	if err := op.fillInnerAutoLinks(innerRows); err != nil {
		return 0, false, err
	}

	matched := 0
	for _, innerRow := range innerRows {
		n, stop := op.writeLeftJoinInnerRow(outerRow, innerRow, yield)
		if stop {
			return 0, true, nil
		}
		matched += n
	}

	return matched, false, nil
}

// fillInnerAutoLinks runs before inner-table filters and JOIN predicates, just
// as ScanOp computes columns before filtering its output.
func (op *LoopJoinOp) fillInnerAutoLinks(innerRows []*sqltypes.KVRow) error {
	if len(op.AutoLinks) == 0 {
		return nil
	}
	rows := make([]sqltypes.SQLRow, 0, len(innerRows))
	for _, innerRow := range innerRows {
		if innerRow != nil {
			rows = append(rows, innerRow)
		}
	}
	return op.autoLinkProcessor.fillAutoLinks(op.ctx, rows)
}

func (op *LoopJoinOp) writeLeftJoinInnerRow(outerRow sqltypes.SQLRow, innerRow *sqltypes.KVRow, yield func(sqltypes.SQLRow) bool) (int, bool) {
	if innerRow == nil {
		return 0, false
	}

	if op.cal != nil {
		op.cal.Calc(innerRow, nil, formula.FilterMode)
	}

	if !op.satisfy(op.plan.InnerTableFilter, innerRow) {
		return 0, false
	}

	if op.cal != nil {
		op.cal.Calc(innerRow, nil, formula.CalculateMode)
	}

	row := op.joinRow(outerRow, innerRow)
	if !op.satisfy(op.plan.OnFilter, row) {
		return 0, false
	}

	if !op.satisfy(op.plan.MultiTableFilter, row) {
		return 1, false
	}

	evalExprs(row, op.plan.SelectList)

	if !yield(row) {
		return 0, true
	}

	return 1, false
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

	key := op.plan.InnerColumnKeys[0]
	column, ok := kvTable.ColumnsByKey[key]
	if !ok {
		return fmt.Errorf("no such column %s", key)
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

		it1 := utils.Interrupt(op.inputs[0], op.ctx)
		it2 := utils.Interrupt(op.inputs[1], op.ctx)
		next1, stop1 := iter.Pull(it1.Range())
		next2, stop2 := iter.Pull(it2.Range())
		defer stop1()
		defer stop2()

		op.row1, _ = next1()
		op.row2, _ = next2()

		for op.row1 != nil && op.row2 != nil {
			v1 := op.row1.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKey)
			v2 := op.row2.Gets(op.plan.InnerJoinIndex, op.plan.InnerColumnKey)
			if c := op.cmp(v1, v2); c < 0 {
				stop := op.mergeLeftJoinRow(op.row1, yield)
				if stop {
					return nil
				}
				op.row1, _ = next1()
				continue
			} else if c > 0 {
				op.row2, _ = next2()
				continue
			}

			stop, err := op.mergeInner(v1, next1, next2, yield)
			if err != nil {
				return fmt.Errorf("merge join operator: %w", err)
			} else if stop {
				return nil
			}
		}

		if op.plan.IsLeftJoin() && op.row1 != nil {
			for op.row1 != nil {
				stop := op.mergeLeftJoinRow(op.row1, yield)
				if stop {
					return nil
				}
				op.row1, _ = next1()
			}
		}

		if it1.Error() != nil {
			return fmt.Errorf("merge join operator: %w", it1.Error())
		}
		if it2.Error() != nil {
			return fmt.Errorf("merge join operator: %w", it2.Error())
		}

		return nil
	})
}

func (op *MergeJoinOp) mergeInner(v any, next1, next2 func() (sqltypes.SQLRow, bool), yield func(sqltypes.SQLRow) bool) (bool, error) {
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
			return false, fmt.Errorf("failed to push row: %w", err)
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
			return false, fmt.Errorf("failed to rewind buffer: %w", err)
		}

		matched := false
		for {
			item, err := buf.Pop()
			if err != nil {
				return false, fmt.Errorf("failed to pop row: %w", err)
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
				return true, nil
			}
		}
		if !matched {
			stop := op.mergeLeftJoinRow(outerRow, yield)
			if stop {
				return true, nil
			}
		}
	}

	return false, nil
}

func (op *MergeJoinOp) mergeLeftJoinRow(outerRow sqltypes.SQLRow, yield func(sqltypes.SQLRow) bool) bool {
	if !op.plan.IsLeftJoin() {
		return false
	}

	row := op.joinRow(outerRow, sqltypes.NewJointRow())
	if !op.satisfy(op.plan.Filter, row) {
		return false
	}

	evalExprs(row, op.plan.SelectList)

	return !yield(row)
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
	tx   kv.Txn
	// isInnerListColumn indicates whether the inner join column is a list column,
	// allowing HashJoinOp to support IN joins where the inner row holds a list.
	isInnerListColumn bool

	ht  HashTableIface
	buf bytes.Buffer
}

func NewHashJoinOp(plan *plan.HashJoinOp, ctx context.Context, base *bm.Base, tx kv.Txn) *HashJoinOp {
	op := new(HashJoinOp)
	op.initBasicOperator(ctx)
	op.plan = plan
	op.base = base
	op.tx = tx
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

		it := utils.Interrupt(op.inputs[0], op.ctx)
		for outerRow := range it.Range() {
			stop := op.getInner(outerRow, yield)
			if stop {
				return nil
			}
		}
		if it.Error() != nil {
			return fmt.Errorf("hash join operator: %w", it.Error())
		}

		return nil
	})
}

func (op *HashJoinOp) build() error {
	op.isInnerListColumn = false
	if len(op.plan.InnerColumnKeys) > 1 {
		op.ht = NewHashTable(sqltypes.KindString)
		it := utils.Interrupt(op.inputs[1], op.ctx)
		for row := range it.Range() {
			if key, ok := encodeJoinHashKey(&op.buf, row, op.plan.InnerJoinIndex, op.plan.InnerColumnKeys); ok {
				op.ht.Set(key, row)
			}
		}
		return it.Error()
	}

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
	key := op.plan.InnerColumnKeys[0]
	column, ok := table.ColumnsByKey[key]
	if !ok {
		return fmt.Errorf("no such column %s", key)
	}

	op.isInnerListColumn = column.Kind == sqltypes.KindSlice
	if op.plan.OpType == plan.JoinOpIn && op.isInnerListColumn {
		// For an IN join where the inner column is a list, outer rows probe with
		// scalar values rather than a whole list, so key the hash table by the list's
		// element kind and insert an entry for each element in the inner row's list.
		op.ht = NewHashTable(column.ElmtKind)
	} else {
		op.ht = NewHashTable(column.Kind)
	}

	it := utils.Interrupt(op.inputs[1], op.ctx)
	for row := range it.Range() {
		value := row.Gets(op.plan.InnerJoinIndex, key)
		if op.plan.OpType == plan.JoinOpIn && op.isInnerListColumn {
			slice, ok := value.(*sqltypes.SQLSlice)
			if !ok {
				continue
			}
			for e := range distinctJoinElements(slice.Elements) {
				op.ht.Set(e, row)
			}
		} else {
			op.ht.Set(value, row)
		}
	}
	if it.Error() != nil {
		return fmt.Errorf("failed to scan inner table: %w", it.Error())
	}

	return nil
}

// encodeJoinHashKey encodes scalar equality keys without losing column boundaries.
// NULL and NaN cannot match an equality predicate.
func encodeJoinHashKey(buf *bytes.Buffer, row sqltypes.SQLRow, joinIndex int, keys []string) (string, bool) {
	buf.Reset()
	for _, key := range keys {
		value := row.Gets(joinIndex, key)
		// When evaluating JOIN conditions, NULL values are not considered equal.
		// If either side of the condition is NULL (including when both sides are NULL), the rows are not considered a match.
		if sqltypes.IsNull(value) {
			return "", false
		}
		switch v := value.(type) {
		case float32:
			if math.IsNaN(float64(v)) {
				return "", false
			}
			if v == 0 {
				value = float32(0)
			}
		case float64:
			if math.IsNaN(v) {
				return "", false
			}
			if v == 0 {
				value = float64(0)
			}
		}
		buf.WriteByte('\x01')
		buf.Write(sqltypes.EncodeValue(value))
	}
	return buf.String(), true
}

func (op *HashJoinOp) genHashKey(row sqltypes.SQLRow) any {
	if len(op.plan.OuterColumnKeys) > 1 {
		if key, ok := encodeJoinHashKey(&op.buf, row, op.plan.OuterJoinIndex, op.plan.OuterColumnKeys); ok {
			return key
		}
		return nil
	}
	return row.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKeys[0])
}

func (op *HashJoinOp) getInner(outerRow sqltypes.SQLRow, yield func(sqltypes.SQLRow) bool) bool {
	if op.plan.IsLeftJoin() {
		return op.getLeftJoinInner(outerRow, yield)
	}
	v := op.genHashKey(outerRow)
	if sqltypes.IsNull(v) {
		return false
	}

	if op.plan.OpType == plan.JoinOpIn && !op.isInnerListColumn {
		slice, ok := v.(*sqltypes.SQLSlice)
		if !ok {
			return false
		}
		for e := range distinctJoinElements(slice.Elements) {
			stop := op.getInnerByValue(outerRow, e, yield)
			if stop {
				return true
			}
		}
		return false
	} else {
		return op.getInnerByValue(outerRow, v, yield)
	}
}

func (op *HashJoinOp) getInnerByValue(outerRow sqltypes.SQLRow, v any, yield func(sqltypes.SQLRow) bool) bool {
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
			return true
		}
	}

	return false
}

func (op *HashJoinOp) getLeftJoinInner(outerRow sqltypes.SQLRow, yield func(sqltypes.SQLRow) bool) bool {
	v := op.genHashKey(outerRow)
	if sqltypes.IsNull(v) {
		if !op.satisfy(op.plan.Filter, outerRow) {
			return false
		}
		row := op.joinRow(outerRow, sqltypes.NewJointRow())
		evalExprs(row, op.plan.SelectList)
		return !yield(row)
	}

	matched := false

	if op.plan.OpType == plan.JoinOpIn && !op.isInnerListColumn {
		slice, ok := v.(*sqltypes.SQLSlice)
		if ok {
			for e := range distinctJoinElements(slice.Elements) {
				n, stop := op.getLeftJoinInnerByValue(outerRow, e, yield)
				if stop {
					return true
				}
				if n {
					matched = true
				}
			}
		}
	} else {
		n, stop := op.getLeftJoinInnerByValue(outerRow, v, yield)
		if stop {
			return true
		}
		if n {
			matched = true
		}
	}

	if !matched {
		row := op.joinRow(outerRow, sqltypes.NewJointRow())
		if !op.satisfy(op.plan.Filter, row) {
			return false
		}

		evalExprs(row, op.plan.SelectList)

		if !yield(row) {
			return true
		}
	}

	return false
}

func (op *HashJoinOp) getLeftJoinInnerByValue(outerRow sqltypes.SQLRow, v any, yield func(sqltypes.SQLRow) bool) (bool, bool) {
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
			return matched, true
		}
	}

	return matched, false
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
