package execute

import (
	"bytes"
	"context"
	"fmt"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/utils"
)

// HashGroupOp implements group by operation
type HashGroupOp struct {
	basicOperator
	plan *plan.HashGroupOp
	buf  *bytes.Buffer
}

func NewHashGroupOp(plan *plan.HashGroupOp, ctx context.Context) *HashGroupOp {
	op := new(HashGroupOp)
	op.initBasicOperator(ctx)
	op.plan = plan
	op.buf = &bytes.Buffer{}
	return op
}

func (op *HashGroupOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		if op.plan.GroupClause == nil {
			return op.fullTableGroup(yield)
		}
		return op.group(yield)
	})
}

// fullTableGroup performs group operation on the entire table,
// thus the buffering/sorting can be skipped.
func (op *HashGroupOp) fullTableGroup(yield func(sqltypes.SQLRow) bool) error {
	var count int
	aggs := op.cloneAggNodes()

	it := op.input
	for row := range it.Range() {
		for _, fn := range aggs {
			if err := fn.Update(row); err != nil {
				return fmt.Errorf("hash group operator: %w", err)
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
			row[fn.Text()] = outputAggNode(fn)
		} else if list, ok := fn.(*ast.AggListFuncExpr); ok {
			row[fn.Text()] = list.Result()
		} else if _, ok := fn.(*ast.AggCountFuncExpr); ok {
			row[fn.Text()] = 0
		} else {
			row[fn.Text()] = nil
		}
	}

	if op.plan.HavingClause != nil {
		kind, val, err := op.plan.HavingClause.Expr.Eval(row)
		if err != nil {
			return fmt.Errorf("hash group operator: failed to evaluate having clause: %w", err)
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
			return fmt.Errorf("hash group operator: having clause must return a boolean expression")
		}
	}

	if !yield(row) {
		return nil
	}

	return nil
}

func (op *HashGroupOp) group(yield func(sqltypes.SQLRow) bool) error {
	hashMap := make(map[string]groupItem)

	it := op.input
	for row := range it.Range() {
		hashCode := encodeHashKey(op.buf, op.plan.SortKeys, row)
		if item, ok := hashMap[hashCode]; ok {
			for _, fn := range item.aggs {
				if err := fn.Update(row); err != nil {
					return fmt.Errorf("hash group operator: %w", err)
				}
			}
		} else {
			aggs := op.cloneAggNodes()

			for _, fn := range aggs {
				if err := fn.Update(row); err != nil {
					return fmt.Errorf("hash group operator: %w", err)
				}
			}
			hashMap[hashCode] = groupItem{
				aggs: aggs,
				row:  op.makeOutRow(row),
			}
		}
	}
	if it.Error() != nil {
		return it.Error()
	}

	for _, item := range hashMap {
		for _, fn := range item.aggs {
			item.row.Set(fn.Text(), outputAggNode(fn))
		}
		stop, err := op.sendAggregatedRow(item.row, yield)
		if err != nil {
			return fmt.Errorf("hash group operator: %w", err)
		} else if stop {
			return nil
		}
	}

	return nil
}

func (op *HashGroupOp) makeOutRow(row sqltypes.SQLRow) sqltypes.Row {
	out := make(sqltypes.Row)
	for _, key := range op.plan.SortKeys {
		if jointRow, ok := row.(*sqltypes.JointRow); ok && key.TableID != "" {
			out[key.ColumnKey] = jointRow.Gets(key.JoinIndex, key.ColumnKey)
		} else {
			out[key.ColumnKey] = row.Get(key.ColumnKey)
		}
	}
	return out
}

func (op *HashGroupOp) sendAggregatedRow(out sqltypes.SQLRow, yield func(sqltypes.SQLRow) bool) (bool, error) {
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

type groupItem struct {
	row  sqltypes.SQLRow
	aggs []ast.AggFuncNode
}

func outputAggNode(fn ast.AggFuncNode) interface{} {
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

func encodeHashKey(b *bytes.Buffer, keys []plan.SortKey, row sqltypes.SQLRow) string {
	b.Reset()

	for _, key := range keys {
		var v any
		if jointRow, ok := row.(*sqltypes.JointRow); ok && key.TableID != "" {
			v = jointRow.Gets(key.JoinIndex, key.ColumnKey)
		} else {
			v = row.Get(key.ColumnKey)
		}

		if v == nil {
			b.WriteByte('\x00')
		} else {
			b.WriteByte('\x01')
		}

		hashBytes := sqltypes.EncodeValue(v)
		b.Write(hashBytes)
	}

	return b.String()
}

func (op *HashGroupOp) cloneAggNodes() []ast.AggFuncNode {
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
