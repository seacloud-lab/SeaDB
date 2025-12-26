package execute

import (
	"context"
	"fmt"
	"sync"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
)

// SortGroupOp implements group by operation
type SortGroupOp struct {
	basicOperator
	plan *plan.SortGroupOp
	bc   *bufferController
}

func NewSortGroupOp(plan *plan.SortGroupOp, ctx context.Context, wg *sync.WaitGroup) *SortGroupOp {
	op := new(SortGroupOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	op.bc = newBufferController(op)
	return op
}

// Start implements the operator interface
func (op *SortGroupOp) Start() {
	op.wg.Add(1)
	go op.start()
}

func (op *SortGroupOp) start() {
	defer op.close()

	if op.plan.GroupClause == nil {
		op.fullTableGroup()
		return
	}

	if op.plan.SortPrefix == len(op.plan.SortKeys) {
		op.fullSortedGroup()
		return
	}

	if op.plan.SortPrefix > 0 {
		op.partialSortedGroup()
		return
	}

	op.unsortedGroup()
}

func (op *SortGroupOp) close() {
	op.basicOperator.close("group operator")
	op.bc.Close()
}

// fullTableGroup performs group operation on the entire table,
// thus the buffering/sorting can be skipped.
func (op *SortGroupOp) fullTableGroup() {
	var count int
	aggs := op.cloneAggNodes()
	for row := range op.input {
		for _, fn := range aggs {
			if err := fn.Update(row); err != nil {
				op.err = fmt.Errorf("group operator: %w", err)
				return
			}
		}
		count++
	}

	row := make(sqltypes.Row)
	for _, fn := range aggs {
		if count != 0 {
			row[fn.Text()] = op.outputAggNode(fn)
		} else if _, ok := fn.(*ast.AggCountFuncExpr); ok {
			row[fn.Text()] = 0
		} else {
			row[fn.Text()] = nil
		}
	}

	if op.plan.HavingClause != nil {
		kind, val, err := op.plan.HavingClause.Expr.Eval(row)
		if err != nil {
			op.err = fmt.Errorf("group operator: failed to evaluate having clause: %w", err)
			return
		}

		switch kind {
		case sqltypes.KindBool:
			if v, _ := val.(bool); !v {
				return
			}
		case sqltypes.KindFloat64:
			if v, _ := val.(float64); v == 0 {
				return
			}
		case sqltypes.KindFloat32:
			if v, _ := val.(float32); v == 0 {
				return
			}
		case sqltypes.KindInt:
			if v, _ := val.(int64); v == 0 {
				return
			}
		default:
			op.err = fmt.Errorf("group operator: having clause must return a boolean expression")
			return
		}
	}

	if err := writeRow(op.ctx, op.output, row); err != nil {
		op.err = fmt.Errorf("group operator: %w", err)
		return
	}
}

// fullSortedGroup performs group operation on full sorted rows,
// thus the buffering/sorting can be skipped.
func (op *SortGroupOp) fullSortedGroup() {
	curr := <-op.input
	next := <-op.input
	aggs := op.cloneAggNodes()

	for curr != nil {
		for _, agg := range aggs {
			if err := agg.Update(curr); err != nil {
				op.err = fmt.Errorf("group operator: %w", err)
				return
			}
		}

		if next == nil || op.less(curr, next) {
			err := op.sendAggregatedRow(curr, aggs)
			if err != nil {
				op.err = fmt.Errorf("group operator: %w", err)
				return
			}
			aggs = op.cloneAggNodes()
		}

		curr = next
		next = <-op.input
	}
}

// partialSortedGroup performs group operation on partial sorted rows,
// thus the buffering/sorting can be limited to each slice.
func (op *SortGroupOp) partialSortedGroup() {
	external := false
	curr := <-op.input
	next := <-op.input

	for curr != nil {
		op.bc.AppendBuffer(curr)

		if !op.plan.ForceInMem && op.bc.bufSize > SortBufferThreshold {
			external = true
			if err := op.bc.SortBuffer(op.ctx); err != nil {
				op.err = fmt.Errorf("group operator: %w", err)
				return
			}
			err := op.bc.SwapOut()
			if err != nil {
				op.err = fmt.Errorf("group operator: %w", err)
				return
			}
		}

		if next == nil || op.lessByPartialKeys(curr, next) {
			if external {
				if err := op.bc.SortBuffer(op.ctx); err != nil {
					op.err = fmt.Errorf("group operator: %w", err)
					return
				}
				if err := op.bc.SwapOut(); err != nil {
					op.err = fmt.Errorf("group operator: %w", err)
					return
				}
				if err := op.bc.InitHeap(); err != nil {
					op.err = fmt.Errorf("group operator: %w", err)
					return
				}
				if err := op.groupExternalRows(); err != nil {
					op.err = fmt.Errorf("group operator: %w", err)
					return
				}
			} else {
				if err := op.groupBufferedRows(); err != nil {
					op.err = fmt.Errorf("group operator: %w", err)
					return
				}
			}
			op.bc.buf = op.bc.buf[:0]
			external = false
		}

		curr = next
		next = <-op.input
	}
}

// unsortedGroup performs group operation on unsorted rows.
func (op *SortGroupOp) unsortedGroup() {
	external := false

	for row := range op.input {
		op.bc.AppendBuffer(row)

		if !op.plan.ForceInMem && op.bc.bufSize > SortBufferThreshold {
			external = true
			if err := op.bc.SortBuffer(op.ctx); err != nil {
				op.err = fmt.Errorf("group operator: %w", err)
				return
			}
			if err := op.bc.SwapOut(); err != nil {
				op.err = fmt.Errorf("group operator: %w", err)
				return
			}
		}
	}

	if external {
		if err := op.bc.SortBuffer(op.ctx); err != nil {
			op.err = fmt.Errorf("group operator: %w", err)
			return
		}
		if err := op.bc.SwapOut(); err != nil {
			op.err = fmt.Errorf("group operator: %w", err)
			return
		}
		if err := op.bc.InitHeap(); err != nil {
			op.err = fmt.Errorf("group operator: %w", err)
			return
		}
		if err := op.groupExternalRows(); err != nil {
			op.err = fmt.Errorf("group operator: %w", err)
			return
		}
	} else {
		if err := op.groupBufferedRows(); err != nil {
			op.err = fmt.Errorf("group operator: %w", err)
			return
		}
	}
}

func (op *SortGroupOp) groupExternalRows() error {
	var err error
	var prev, curr sqltypes.SQLRow
	aggs := op.cloneAggNodes()
	for ; ; prev = curr {
		curr, err = op.bc.PopHeap()
		if err != nil {
			return err
		}
		if prev == nil && curr == nil {
			break
		} else if prev == nil {
			continue
		}

		for _, fn := range aggs {
			if err := fn.Update(prev); err != nil {
				return err
			}
		}
		if curr != nil && !op.less(prev, curr) {
			continue
		}

		err = op.sendAggregatedRow(prev, aggs)
		if err != nil {
			return err
		}
		aggs = op.cloneAggNodes()
	}
	return nil
}

func (op *SortGroupOp) groupBufferedRows() error {
	if err := op.bc.SortBuffer(op.ctx); err != nil {
		return err
	}

	aggs := op.cloneAggNodes()
	for i, row := range op.bc.buf {
		for _, fn := range aggs {
			if err := fn.Update(row); err != nil {
				return err
			}
		}

		if i+1 == len(op.bc.buf) || op.less(row, op.bc.buf[i+1]) {
			err := op.sendAggregatedRow(row, aggs)
			if err != nil {
				return err
			}
			aggs = op.cloneAggNodes()
		}
	}
	return nil
}

func (op *SortGroupOp) sendAggregatedRow(row sqltypes.SQLRow, aggs []ast.AggFuncNode) error {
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
			return fmt.Errorf("failed to evaluate having clause: %w", err)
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
			return fmt.Errorf("having clause must return a boolean expression")
		}
	}

	return writeRow(op.ctx, op.output, out)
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
