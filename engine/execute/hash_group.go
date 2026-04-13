package execute

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// HashGroupOp implements group by operation
type HashGroupOp struct {
	basicOperator
	plan *plan.HashGroupOp
	buf  *bytes.Buffer
}

func NewHashGroupOp(plan *plan.HashGroupOp, ctx context.Context, wg *sync.WaitGroup) *HashGroupOp {
	op := new(HashGroupOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	op.buf = &bytes.Buffer{}
	return op
}

// Start implements the operator interface
func (op *HashGroupOp) Start() {
	op.wg.Add(1)
	go op.start()
}

func (op *HashGroupOp) start() {
	defer op.close()

	if op.plan.GroupClause == nil {
		op.fullTableGroup()
		return
	}

	op.group()
}

func (op *HashGroupOp) close() {
	op.basicOperator.close("hash group operator")
}

// fullTableGroup performs group operation on the entire table,
// thus the buffering/sorting can be skipped.
func (op *HashGroupOp) fullTableGroup() {
	var count int
	aggs := op.cloneAggNodes()
	for row := range op.input {
		for _, fn := range aggs {
			if err := fn.Update(row); err != nil {
				op.err = fmt.Errorf("hash group operator: %w", err)
				return
			}
		}
		count++
	}

	row := make(sqltypes.Row)
	for _, fn := range aggs {
		if count != 0 {
			row[fn.Text()] = outputAggNode(fn)
		} else if _, ok := fn.(*ast.AggCountFuncExpr); ok {
			row[fn.Text()] = 0
		} else {
			row[fn.Text()] = nil
		}
	}

	if op.plan.HavingClause != nil {
		kind, val, err := op.plan.HavingClause.Expr.Eval(row)
		if err != nil {
			op.err = fmt.Errorf("hash group operator: failed to evaluate having clause: %w", err)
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
			op.err = fmt.Errorf("hash group operator: having clause must return a boolean expression")
			return
		}
	}

	if err := writeRow(op.ctx, op.output, row); err != nil {
		op.err = fmt.Errorf("hash group operator: %w", err)
		return
	}
}

func (op *HashGroupOp) group() {
	hashMap := make(map[string]groupItem)
	for row := range op.input {
		hashCode := encodeHashKey(op.buf, op.plan.SortKeys, row)
		if item, ok := hashMap[hashCode]; ok {
			for _, fn := range item.aggs {
				if err := fn.Update(row); err != nil {
					op.err = fmt.Errorf("hash group operator: %w", err)
					return
				}
			}
		} else {
			aggs := op.cloneAggNodes()

			for _, fn := range aggs {
				if err := fn.Update(row); err != nil {
					op.err = fmt.Errorf("hash group operator: %w", err)
					return
				}
			}
			hashMap[hashCode] = groupItem{
				aggs: aggs,
				row:  op.makeOutRow(row),
			}
		}
	}

	for _, item := range hashMap {
		for _, fn := range item.aggs {
			item.row.Set(fn.Text(), outputAggNode(fn))
		}
		err := op.sendAggregatedRow(item.row)
		if err != nil {
			op.err = fmt.Errorf("hash group operator: %w", err)
			return
		}
	}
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

func (op *HashGroupOp) sendAggregatedRow(out sqltypes.SQLRow) error {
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

type groupItem struct {
	row  sqltypes.SQLRow
	aggs []ast.AggFuncNode
}

func outputAggNode(fn ast.AggFuncNode) interface{} {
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

func encodeHashKey(b *bytes.Buffer, keys []plan.SortKey, row sqltypes.SQLRow) string {
	b.Reset()

	var buf [8]byte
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

		switch x := v.(type) {
		case sqltypes.HashKeyConverter:
			hashKey := x.EncodeHashKey()
			b.Write(hashKey)
		case string:
			encodeString(b, x)
		case float64:
			binary.LittleEndian.PutUint64(buf[:], math.Float64bits(x))
			b.Write(buf[:])
		case float32:
			binary.LittleEndian.PutUint32(buf[:4], math.Float32bits(x))
			b.Write(buf[:4])
		case int64:
			binary.LittleEndian.PutUint64(buf[:], uint64(x))
			b.Write(buf[:])
		case bool:
			if x {
				b.WriteByte(1)
			} else {
				b.WriteByte(0)
			}
		case sqltypes.Time, time.Time:
			t, _ := sqltypes.GetRealTime(x)
			encodeTime(b, t)
		default:
			b.WriteString(fmt.Sprint(x))
		}
	}

	return b.String()
}

func encodeString(w *bytes.Buffer, s string) {
	nBlock := (len(s) + 7) / 8
	if nBlock == 0 {
		nBlock = 1
	}
	buf := make([]byte, nBlock*9)
	for i, j := 0, 0; i < len(s); i, j = i+1, j+1 {
		buf[j] = s[i]
		if (i+1)%8 == 0 {
			j++
			buf[j] = '\x09'
		}
	}

	n := len(s) - (nBlock-1)*8
	buf[len(buf)-1] = byte('\x00' + n)

	w.Write(buf)
}

func encodeTime(w *bytes.Buffer, t time.Time) {
	buf := make([]byte, 8)
	dt := primitive.NewDateTimeFromTime(t)
	binary.BigEndian.PutUint64(buf, uint64(dt))
	buf[0] ^= 128
	w.Write(buf)
}

func (op *HashGroupOp) cloneAggNodes() []ast.AggFuncNode {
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
