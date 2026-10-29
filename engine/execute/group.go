package execute

import (
	"context"
	"fmt"
	"iter"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/utils"
)

// SortGroupOp implements group by operation
type SortGroupOp struct {
	basicOperator
	plan *plan.SortGroupOp
	bc   *bufferController
}

func NewSortGroupOp(plan *plan.SortGroupOp, ctx context.Context) *SortGroupOp {
	op := new(SortGroupOp)
	op.initBasicOperator(ctx)
	op.plan = plan
	return op
}

func (op *SortGroupOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		op.bc = newBufferController(op)
		defer op.bc.Close()

		if op.plan.GroupClause == nil {
			return op.fullTableGroup(yield)
		}

		if op.plan.SortPrefix == len(op.plan.SortKeys) {
			return op.fullSortedGroup(yield)
		}

		if op.plan.SortPrefix > 0 {
			return op.partialSortedGroup(yield)
		}

		return op.unsortedGroup(yield)
	})
}

// fullTableGroup performs group operation on the entire table,
// thus the buffering/sorting can be skipped.
func (op *SortGroupOp) fullTableGroup(yield func(sqltypes.SQLRow) bool) error {
	var count int
	aggs := op.cloneAggNodes()

	it := op.input
	for row := range it.Range() {
		for _, fn := range aggs {
			if err := fn.Update(row); err != nil {
				return fmt.Errorf("group operator: %w", err)
			}
		}
		count++
	}
	if it.Error() != nil {
		return it.Error()
	}

	row := make(sqltypes.Row)
	for _, fn := range aggs {
		if count != 0 {
			row[fn.Text()] = op.outputAggNode(fn)
		} else if fnList, ok := fn.(*ast.AggListFuncExpr); ok {
			row[fn.Text()] = fnList.Result()
		} else if _, ok := fn.(*ast.AggCountFuncExpr); ok {
			row[fn.Text()] = 0
		} else {
			row[fn.Text()] = nil
		}
	}

	if op.plan.HavingClause != nil {
		kind, val, err := op.plan.HavingClause.Expr.Eval(row)
		if err != nil {
			return fmt.Errorf("group operator: failed to evaluate having clause: %w", err)
		}

		switch kind {
		case sqltypes.KindBool:
			if v, _ := val.(bool); !v {
				return nil
			}
		case sqltypes.KindFloat64:
			if v, _ := val.(float64); v == 0 {
				return nil
			}
		case sqltypes.KindFloat32:
			if v, _ := val.(float32); v == 0 {
				return nil
			}
		case sqltypes.KindInt:
			if v, _ := val.(int64); v == 0 {
				return nil
			}
		default:
			return fmt.Errorf("group operator: having clause must return a boolean expression")
		}
	}

	if !yield(row) {
		return nil
	}

	return nil
}

// fullSortedGroup performs group operation on full sorted rows,
// thus the buffering/sorting can be skipped.
func (op *SortGroupOp) fullSortedGroup(yield func(sqltypes.SQLRow) bool) error {
	next, stop := iter.Pull(op.input.Range())
	defer stop()

	currValue, _ := next()
	nextValue, _ := next()
	aggs := op.cloneAggNodes()

	for currValue != nil {
		for _, agg := range aggs {
			if err := agg.Update(currValue); err != nil {
				return fmt.Errorf("group operator: %w", err)
			}
		}

		if nextValue == nil || op.less(currValue, nextValue) {
			stop, err := op.sendAggregatedRow(currValue, aggs, yield)
			if err != nil {
				return fmt.Errorf("group operator: %w", err)
			} else if stop {
				return nil
			}
			aggs = op.cloneAggNodes()
		}

		currValue = nextValue
		nextValue, _ = next()
	}

	return op.input.Error()
}

// partialSortedGroup performs group operation on partial sorted rows,
// thus the buffering/sorting can be limited to each slice.
func (op *SortGroupOp) partialSortedGroup(yield func(sqltypes.SQLRow) bool) error {
	next, stop := iter.Pull(op.input.Range())
	defer stop()

	external := false
	currValue, _ := next()
	nextValue, _ := next()

	for currValue != nil {
		op.bc.AppendBuffer(currValue)

		if !op.plan.ForceInMem && op.bc.bufSize > SortBufferThreshold {
			external = true
			if err := op.bc.SortBuffer(op.ctx); err != nil {
				return fmt.Errorf("group operator: %w", err)
			}
			err := op.bc.SwapOut()
			if err != nil {
				return fmt.Errorf("group operator: %w", err)
			}
		}

		if nextValue == nil || op.lessByPartialKeys(currValue, nextValue) {
			if external {
				if err := op.bc.SortBuffer(op.ctx); err != nil {
					return fmt.Errorf("group operator: %w", err)
				}
				if err := op.bc.SwapOut(); err != nil {
					return fmt.Errorf("group operator: %w", err)
				}
				if err := op.bc.InitHeap(); err != nil {
					return fmt.Errorf("group operator: %w", err)
				}
				stop, err := op.groupExternalRows(yield)
				if err != nil {
					return fmt.Errorf("group operator: %w", err)
				} else if stop {
					return nil
				}
			} else {
				stop, err := op.groupBufferedRows(yield)
				if err != nil {
					return fmt.Errorf("group operator: %w", err)
				} else if stop {
					return nil
				}
			}
			op.bc.buf = op.bc.buf[:0]
			external = false
		}

		currValue = nextValue
		nextValue, _ = next()
	}

	return op.input.Error()
}

// unsortedGroup performs group operation on unsorted rows.
func (op *SortGroupOp) unsortedGroup(yield func(sqltypes.SQLRow) bool) error {
	external := false

	it := op.input
	for row := range it.Range() {
		op.bc.AppendBuffer(row)

		if !op.plan.ForceInMem && op.bc.bufSize > SortBufferThreshold {
			external = true
			if err := op.bc.SortBuffer(op.ctx); err != nil {
				return fmt.Errorf("group operator: %w", err)
			}
			if err := op.bc.SwapOut(); err != nil {
				return fmt.Errorf("group operator: %w", err)
			}
		}
	}
	if it.Error() != nil {
		return it.Error()
	}

	if external {
		if err := op.bc.SortBuffer(op.ctx); err != nil {
			return fmt.Errorf("group operator: %w", err)
		}
		if err := op.bc.SwapOut(); err != nil {
			return fmt.Errorf("group operator: %w", err)
		}
		if err := op.bc.InitHeap(); err != nil {
			return fmt.Errorf("group operator: %w", err)
		}
		stop, err := op.groupExternalRows(yield)
		if err != nil {
			return fmt.Errorf("group operator: %w", err)
		} else if stop {
			return nil
		}
	} else {
		stop, err := op.groupBufferedRows(yield)
		if err != nil {
			return fmt.Errorf("group operator: %w", err)
		} else if stop {
			return nil
		}
	}

	return nil
}

func (op *SortGroupOp) groupExternalRows(yield func(sqltypes.SQLRow) bool) (bool, error) {
	var err error
	var prev, curr sqltypes.SQLRow
	aggs := op.cloneAggNodes()
	for ; ; prev = curr {
		curr, err = op.bc.PopHeap()
		if err != nil {
			return false, err
		}
		if prev == nil && curr == nil {
			break
		} else if prev == nil {
			continue
		}

		for _, fn := range aggs {
			if err := fn.Update(prev); err != nil {
				return false, err
			}
		}
		if curr != nil && !op.less(prev, curr) {
			continue
		}

		stop, err := op.sendAggregatedRow(prev, aggs, yield)
		if err != nil {
			return false, err
		} else if stop {
			return true, nil
		}
		aggs = op.cloneAggNodes()
	}
	return false, nil
}

func (op *SortGroupOp) groupBufferedRows(yield func(sqltypes.SQLRow) bool) (bool, error) {
	if err := op.bc.SortBuffer(op.ctx); err != nil {
		return false, err
	}

	aggs := op.cloneAggNodes()
	for i, row := range op.bc.buf {
		for _, fn := range aggs {
			if err := fn.Update(row); err != nil {
				return false, err
			}
		}

		if i+1 == len(op.bc.buf) || op.less(row, op.bc.buf[i+1]) {
			stop, err := op.sendAggregatedRow(row, aggs, yield)
			if err != nil {
				return false, err
			} else if stop {
				return true, nil
			}
			aggs = op.cloneAggNodes()
		}
	}
	return false, nil
}

func (op *SortGroupOp) sendAggregatedRow(row sqltypes.SQLRow, aggs []ast.AggFuncNode, yield func(sqltypes.SQLRow) bool) (bool, error) {
	out := make(sqltypes.Row)
	for _, key := range op.plan.SortKeys {
		if jointRow, ok := row.(*sqltypes.JointRow); ok && key.TableID != "" {
			out[key.ColumnKey] = jointRow.Gets(key.JoinIndex, key.ColumnKey)
		} else {
			out[key.ColumnKey] = row.Get(key.ColumnKey)
		}
	}
	for _, fn := range aggs {
		out[fn.Text()] = op.outputAggNode(fn)
	}

	if op.plan.HavingClause != nil {
		kind, val, err := op.plan.HavingClause.Expr.Eval(out)
		if err != nil {
			return false, fmt.Errorf("failed to evaluate having clause: %w", err)
		}
		switch kind {
		case sqltypes.KindBool:
			if v, _ := val.(bool); !v {
				return false, nil
			}
		case sqltypes.KindFloat64:
			if v, _ := val.(float64); v == 0 {
				return false, nil
			}
		case sqltypes.KindFloat32:
			if v, _ := val.(float32); v == 0 {
				return false, nil
			}
		case sqltypes.KindInt:
			if v, _ := val.(int64); v == 0 {
				return false, nil
			}
		default:
			return false, fmt.Errorf("having clause must return a boolean expression")
		}
	}

	if !yield(out) {
		return true, nil
	}
	return false, nil
}

// make the row with null value corresponding to the sorting key always be sorted at the end
func (op *SortGroupOp) less(r1, r2 sqltypes.SQLRow) bool {
	var v1, v2 interface{}
	for _, key := range op.plan.SortKeys {
		if jointRow, ok := r1.(*sqltypes.JointRow); ok && key.TableID != "" {
			v1 = jointRow.Gets(key.JoinIndex, key.ColumnKey)
		} else {
			v1 = r1.Get(key.ColumnKey)
		}
		if jointRow, ok := r2.(*sqltypes.JointRow); ok && key.TableID != "" {
			v2 = jointRow.Gets(key.JoinIndex, key.ColumnKey)
		} else {
			v2 = r2.Get(key.ColumnKey)
		}

		cmp := sqltypes.CompareAscNF
		if key.Reverse {
			cmp = sqltypes.CompareDescNL
		}
		if c := cmp(v1, v2); c != 0 {
			return c < 0
		}
	}
	return false
}

func (op *SortGroupOp) lessByPartialKeys(r1, r2 sqltypes.SQLRow) bool {
	var v1, v2 interface{}
	for _, key := range op.plan.SortKeys[:op.plan.SortPrefix] {
		if jointRow, ok := r1.(*sqltypes.JointRow); ok && key.TableID != "" {
			v1 = jointRow.Gets(key.JoinIndex, key.ColumnKey)
		} else {
			v1 = r1.Get(key.ColumnKey)
		}
		if jointRow, ok := r2.(*sqltypes.JointRow); ok && key.TableID != "" {
			v2 = jointRow.Gets(key.JoinIndex, key.ColumnKey)
		} else {
			v2 = r2.Get(key.ColumnKey)
		}

		cmp := sqltypes.CompareAscNF
		if key.Reverse {
			cmp = sqltypes.CompareDescNL
		}
		if c := cmp(v1, v2); c != 0 {
			return c < 0
		}
	}
	return false
}

func (op *SortGroupOp) cloneAggNodes() []ast.AggFuncNode {
	var aggs []ast.AggFuncNode
	for _, fn := range op.plan.AggFunctions {
		switch x := fn.(type) {
		case *ast.AggListFuncExpr:
			aggs = append(aggs, &ast.AggListFuncExpr{Expr: x.Expr})
		case *ast.AggMaxFuncExpr:
			aggs = append(aggs, &ast.AggMaxFuncExpr{
				Expr: x.Expr, Distinct: x.Distinct,
			})
		case *ast.AggMinFuncExpr:
			aggs = append(aggs, &ast.AggMinFuncExpr{
				Expr: x.Expr, Distinct: x.Distinct,
			})
		case *ast.AggCountFuncExpr:
			aggs = append(aggs, &ast.AggCountFuncExpr{
				List: x.List, Expr: x.Expr, WildCard: x.WildCard, Distinct: x.Distinct,
			})
		case *ast.AggSumFuncExpr:
			aggs = append(aggs, &ast.AggSumFuncExpr{
				Expr: x.Expr, Distinct: x.Distinct,
			})
		case *ast.AggAvgFuncExpr:
			aggs = append(aggs, &ast.AggAvgFuncExpr{
				Expr: x.Expr, Distinct: x.Distinct,
			})
		}
	}
	return aggs
}

func (op *SortGroupOp) outputAggNode(fn ast.AggFuncNode) interface{} {
	switch x := fn.(type) {
	case *ast.AggListFuncExpr:
		return x.Result()
	case *ast.AggMaxFuncExpr:
		return x.Max
	case *ast.AggMinFuncExpr:
		return x.Min
	case *ast.AggCountFuncExpr:
		return float64(x.Count.Count)
	case *ast.AggSumFuncExpr:
		return x.Sum.Sum
	case *ast.AggAvgFuncExpr:
		if x.Avg.Num == 0 {
			return nil
		}
		return x.Avg.Sum / x.Avg.Num
	}
	return nil
}
