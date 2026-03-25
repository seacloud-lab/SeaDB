package execute

import (
	"context"
	"fmt"
	"sync"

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
		outerTableInput <-chan sqltypes.SQLRow
	}
	kvBase             *bm.Base
	queryColumns       *sqltypes.QueryColumns
	chunkedColumnIndex map[string]int

	tx                fkv.Txn
	shouldDiscardTx   bool // if the tx is a temp, we should discard the tx after read completely
	kvTable           *bm.Table
	kvIndex           *bm.Index
	isInnerListColumn bool
	cal               *formula.Calculator
	cmp               func(v1, v2 interface{}) int
	user              *utils.UserInfo
}

func NewLoopJoinOp(plan *plan.LoopJoinOp, ctx context.Context, wg *sync.WaitGroup, kvBase *bm.Base, queryColumns *sqltypes.QueryColumns, tx fkv.Txn) *LoopJoinOp {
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
		if op.shouldDiscardTx && op.tx != nil {
			op.tx.Close()
		}
	}()

	op.chunkedColumnIndex = buildChunkedColumnIndex(op.kvTable, op.queryColumns.RefColumns)

	op.cmp = sqltypes.CompareAscNF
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

		err = op.scanInners(row)
		if err != nil {
			op.err = fmt.Errorf("loop join operator: failed to scan inners: %w", err)
			return
		}
	}
}

func (op *LoopJoinOp) scanInners(outerRow sqltypes.SQLRow) error {
	if op.plan.IsLeftJoin() {
		return op.scanLeftJoinInners(outerRow)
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
			err := op.scanInnersByValue(outerRow, v)
			if err != nil {
				return err
			}
		}
		return nil
	} else {
		return op.scanInnersByValue(outerRow, v1)
	}
}

func (op *LoopJoinOp) scanInnersByValue(outerRow sqltypes.SQLRow, v any) error {
	if op.kvIndex.IsPrimaryKey() {
		it := op.kvIndex.ScanPrimaryKey(op.queryColumns.ReusedColumnIndex, op.chunkedColumnIndex, []any{v}, false, op.tx)
		for row := range it.Range() {
			v1 := row.Get(op.plan.InnerColumnKey)
			if op.cmp(v1, v) != 0 {
				break
			}
			err := op.writeInnerRow(outerRow, row)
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
				err := op.fetchRows(outerRow, pkeys)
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
			err := op.fetchRows(outerRow, pkeys)
			if err != nil {
				return err
			}
		}

		return nil
	}
}

func (op *LoopJoinOp) fetchRows(outerRow sqltypes.SQLRow, pkeys []uint64) error {
	innerRows, err := op.kvTable.ReadRows(pkeys, op.queryColumns.ReusedColumnIndex, op.chunkedColumnIndex, op.tx)
	if err != nil {
		return fmt.Errorf("failed to read rows: %w", err)
	}

	for _, innerRow := range innerRows {
		err := op.writeInnerRow(outerRow, innerRow)
		if err != nil {
			return err
		}
	}

	return nil
}

func (op *LoopJoinOp) writeInnerRow(outerRow sqltypes.SQLRow, innerRow *sqltypes.KVRow) error {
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
	err := op.writeRow(row)
	if err != nil {
		return err
	}

	return nil
}

func (op *LoopJoinOp) scanLeftJoinInners(outerRow sqltypes.SQLRow) error {
	v1 := outerRow.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKey)
	if sqltypes.IsNull(v1) {
		if !op.satisfy(op.plan.MultiTableFilter, outerRow) {
			return nil
		}
		row := op.joinRow(outerRow, sqltypes.NewJointRow())
		evalExprs(row, op.plan.SelectList)
		err := op.writeRow(row)
		if err != nil {
			return err
		}
		return nil
	}

	matched := false
	if op.plan.OpType == plan.JoinOpIn && !op.isInnerListColumn {
		slice, ok := v1.(*sqltypes.SQLSlice)
		if ok {
			for _, v := range slice.Elements {
				n, err := op.scanLeftJoinInnersByValue(outerRow, v)
				if err != nil {
					return err
				}
				if n {
					matched = true
				}
			}
		}
	} else {
		n, err := op.scanLeftJoinInnersByValue(outerRow, v1)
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
		err := op.writeRow(row)
		if err != nil {
			return err
		}
		return nil
	}

	return nil
}

func (op *LoopJoinOp) scanLeftJoinInnersByValue(outerRow sqltypes.SQLRow, v any) (bool, error) {
	matched := false
	if op.kvIndex.IsPrimaryKey() {
		it := op.kvIndex.ScanPrimaryKey(op.queryColumns.ReusedColumnIndex, op.chunkedColumnIndex, []any{v}, false, op.tx)
		for row := range it.Range() {
			v1 := row.Get(op.plan.InnerColumnKey)
			if op.cmp(v1, v) != 0 {
				break
			}
			n, err := op.writeLeftJoinInnerRow(outerRow, row)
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
				n, err := op.fetchLeftJoinRows(outerRow, pkeys)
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
			n, err := op.fetchLeftJoinRows(outerRow, pkeys)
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

func (op *LoopJoinOp) fetchLeftJoinRows(outerRow sqltypes.SQLRow, pkeys []uint64) (int, error) {
	innerRows, err := op.kvTable.ReadRows(pkeys, op.queryColumns.ReusedColumnIndex, op.chunkedColumnIndex, op.tx)
	if err != nil {
		return 0, fmt.Errorf("failed to read rows: %w", err)
	}

	matched := 0
	for _, innerRow := range innerRows {
		n, err := op.writeLeftJoinInnerRow(outerRow, innerRow)
		if err != nil {
			return 0, err
		}
		matched += n
	}

	return matched, nil
}

func (op *LoopJoinOp) writeLeftJoinInnerRow(outerRow sqltypes.SQLRow, innerRow *sqltypes.KVRow) (int, error) {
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
	err := op.writeRow(row)
	if err != nil {
		return 0, err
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

	op.cmp = sqltypes.CompareAscNF
	if op.plan.Descending {
		op.cmp = sqltypes.CompareDescNL
	}

	it1 := newInputIterator(op.ctx, op.inputs[0])
	it2 := newInputIterator(op.ctx, op.inputs[1])
	it1.Next()
	it2.Next()

	for it1.Item() != nil && it2.Item() != nil {
		row1 := it1.Item()
		row2 := it2.Item()

		v1 := row1.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKey)
		v2 := row2.Gets(op.plan.InnerJoinIndex, op.plan.InnerColumnKey)
		if c := op.cmp(v1, v2); c < 0 {
			err := op.mergeLeftJoinRow(row1)
			if err != nil {
				op.err = err
				return
			}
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

	if op.plan.IsLeftJoin() && it1.Item() != nil {
		for it1.Item() != nil {
			row := it1.Item()
			err := op.mergeLeftJoinRow(row)
			if err != nil {
				op.err = err
				return
			}
			it1.Next()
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
		innerRow := it2.Item()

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
		outerRow := it1.Item()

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
			err = op.writeRow(row)
			if err != nil {
				return err
			}
		}
		if !matched {
			err := op.mergeLeftJoinRow(outerRow)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func (op *MergeJoinOp) mergeLeftJoinRow(outerRow sqltypes.SQLRow) error {
	if !op.plan.IsLeftJoin() {
		return nil
	}

	row := op.joinRow(outerRow, sqltypes.NewJointRow())
	if !op.satisfy(op.plan.Filter, row) {
		return nil
	}

	evalExprs(row, op.plan.SelectList)
	err := op.writeRow(row)
	if err != nil {
		return err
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
	inputs [2]<-chan sqltypes.SQLRow

	base *bm.Base
	tx   fkv.Txn

	ht HashTableIface
}

func NewHashJoinOp(plan *plan.HashJoinOp, ctx context.Context, wg *sync.WaitGroup, base *bm.Base, tx fkv.Txn) *HashJoinOp {
	op := new(HashJoinOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	op.base = base
	return op
}

func (op *HashJoinOp) SetInput(i int, c <-chan sqltypes.SQLRow) {
	if i < 0 || i > 1 {
		panic("invalid input index")
	}
	op.inputs[i] = c
}

func (op *HashJoinOp) Start() {
	op.wg.Add(1)
	go op.start()
}

func (op *HashJoinOp) start() {
	defer op.close("hash join operator")

	err := op.build()
	if err != nil {
		op.err = fmt.Errorf("failed to build hash table: %v", err)
		return
	}

	it := newInputIterator(op.ctx, op.inputs[0])
	it.Next()

	for it.Item() != nil {
		outerRow := it.Item()

		err := op.getInner(outerRow)
		if err != nil {
			op.err = err
			return
		}
		it.Next()
	}

	if it.Error() != nil {
		op.err = fmt.Errorf("hash join operator: %w", it.Error())
		return
	}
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

	it := newInputIterator(op.ctx, op.inputs[1])
	it.Next()

	for it.Item() != nil {
		row := it.Item()
		value := row.Gets(op.plan.InnerJoinIndex, op.plan.InnerColumnKey)
		op.ht.Set(value, row)
		it.Next()
	}
	if it.Error() != nil {
		return fmt.Errorf("failed to scah inner table: %w", it.Error())
	}

	return nil
}

func (op *HashJoinOp) getInner(outerRow sqltypes.SQLRow) error {
	if op.plan.IsLeftJoin() {
		return op.getLeftJoinInner(outerRow)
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
			err := op.getInnerByValue(outerRow, e)
			if err != nil {
				return err
			}
		}
		return nil
	} else {
		return op.getInnerByValue(outerRow, v)
	}
}

func (op *HashJoinOp) getInnerByValue(outerRow sqltypes.SQLRow, v any) error {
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
		err := op.writeRow(row)
		if err != nil {
			return err
		}
	}

	return nil
}

func (op *HashJoinOp) getLeftJoinInner(outerRow sqltypes.SQLRow) error {
	v := outerRow.Gets(op.plan.OuterJoinIndex, op.plan.OuterColumnKey)
	if sqltypes.IsNull(v) {
		if !op.satisfy(op.plan.Filter, outerRow) {
			return nil
		}
		row := op.joinRow(outerRow, sqltypes.NewJointRow())
		evalExprs(row, op.plan.SelectList)
		err := op.writeRow(row)
		if err != nil {
			return err
		}
		return nil
	}

	matched := false

	if op.plan.OpType == plan.JoinOpIn {
		slice, ok := v.(*sqltypes.SQLSlice)
		if ok {
			for _, e := range slice.Elements {
				n, err := op.getLeftJoinInnerByValue(outerRow, e)
				if err != nil {
					return err
				}
				if n {
					matched = true
				}
			}
		}
	} else {
		n, err := op.getLeftJoinInnerByValue(outerRow, v)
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
		err := op.writeRow(row)
		if err != nil {
			return err
		}
	}

	return nil
}

func (op *HashJoinOp) getLeftJoinInnerByValue(outerRow sqltypes.SQLRow, v any) (bool, error) {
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
		err := op.writeRow(row)
		if err != nil {
			return matched, err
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
