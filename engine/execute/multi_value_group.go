package execute

import (
	"bytes"
	"context"
	"fmt"
	"sync"

	"github.com/seafileltd/dtable-db/engine/optimizer/plan"
	"github.com/seafileltd/dtable-db/engine/parser/ast"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
)

type MultiValueGroupOp struct {
	basicOperator
	plan                 *plan.MultiValueGroupOp
	MultiValuedGroupKeys []string

	buf *bytes.Buffer
}

func NewMultiValueGroupOp(plan *plan.MultiValueGroupOp, ctx context.Context, wg *sync.WaitGroup) *MultiValueGroupOp {
	op := new(MultiValueGroupOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	op.buf = &bytes.Buffer{}
	return op
}

func (op *MultiValueGroupOp) Start() {
	op.wg.Add(1)
	go op.start()
}

func (op *MultiValueGroupOp) close() {
	op.basicOperator.close("multi-value-group-operator")
}

func (op *MultiValueGroupOp) start() {
	defer op.close()
	groupedRows := make(map[string]sqltypes.SQLRow)
	groupKeys := make([]string, 0)
	allKeys := make([]string, 0, len(op.plan.ExtendedFields))
	for _, field := range op.plan.ExtendedFields {
		allKeys = append(allKeys, field.Key)
		_, ok := field.Expr.(ast.AggFuncNode)
		if ok {
			continue
		}
		groupKeys = append(groupKeys, field.Key)
	}

	for row := range op.input {
		slices := make([]*sqltypes.SQLSlice, 0, len(op.plan.MultiValueGroupKeys))
		sliceKeys := make([]string, 0, len(op.plan.MultiValueGroupKeys))

		for _, key := range op.plan.MultiValueGroupKeys {
			if slice, ok := row.Get(key).(*sqltypes.SQLSlice); ok {
				// if the slice only contains 1 or less element, no additional processing is required.
				if len(slice.Elements) > 1 {
					slices = append(slices, slice)
					sliceKeys = append(sliceKeys, key)
				}
			}
		}
		for _, out := range cartesianProduct(row, allKeys, sliceKeys, slices) {
			code := op.hashCode(out, groupKeys)
			if old, ok := groupedRows[code]; ok {
				op.updateAggRow(old, out)
			} else {
				groupedRows[code] = out
			}
		}
	}

	for _, r := range groupedRows {
		// process avg values.
		for avgKey, keys := range op.plan.AssistsAvgKeysMap {
			sumVal := getFloatNum(r.Get(keys[0]))
			countVal := getFloatNum(r.Get(keys[1]))
			if countVal == 0 {
				r.Set(avgKey, nil)
				continue
			}
			r.Set(avgKey, sumVal/countVal)
		}

		if err := writeRow(op.ctx, op.output, r); err != nil {
			op.err = fmt.Errorf("multi_value_group operator: %w", err)
			return
		}
	}
}

func cartesianProduct(data sqltypes.SQLRow, allKeys []string, sliceKeys []string, slices []*sqltypes.SQLSlice) []sqltypes.SQLRow {
	if len(slices) == 0 {
		return []sqltypes.SQLRow{data}
	}

	var result []sqltypes.SQLRow
	size := 0
	for _, s := range slices {
		size *= len(s.Elements)
	}
	result = make([]sqltypes.SQLRow, 0, size)

	var generate func(current sqltypes.SQLRow, index int)
	// Recursive function to generate Cartesian product.
	generate = func(current sqltypes.SQLRow, index int) {
		if index == len(slices) {
			// When the current combination is complete, add it to the result.
			// Copy a copy of the row to avoid overwriting changes.
			result = append(result, copyRow(current, allKeys))
			return
		}
		slice := slices[index]
		for _, v := range slice.Elements {
			ns := sqltypes.NewSQLSlice(slice.ElmtKind)
			ns.Elements = []interface{}{v}
			ns.DisplayValKind = slice.DisplayValKind
			current.Set(sliceKeys[index], ns)
			generate(current, index+1)
		}
	}

	generate(data, 0)
	return result
}

func copyRow(src sqltypes.SQLRow, keys []string) sqltypes.SQLRow {
	var out sqltypes.SQLRow
	if _, ok := src.(sqltypes.DuckDBRow); ok {
		out = sqltypes.NewDuckDBRow()
	} else {
		out = make(sqltypes.Row, len(keys))
	}

	for _, k := range keys {
		out.Set(k, src.Get(k))
	}
	return out
}

func (op *MultiValueGroupOp) hashCode(row sqltypes.SQLRow, keys []string) string {
	op.buf.Reset()

	for _, key := range keys {
		v := row.Get(key)
		fmt.Fprint(op.buf, key, v)
	}

	return op.buf.String()
}

func (op *MultiValueGroupOp) updateAggRow(old sqltypes.SQLRow, new sqltypes.SQLRow) {
	for _, f := range op.plan.ExtendedFields {
		if f.Type == "normal" {
			continue
		}

		oldVal := old.Get(f.Key)
		newVal := new.Get(f.Key)
		switch f.Type {
		case "sum":
			oldV := getFloatNum(oldVal)
			newV := getFloatNum(newVal)
			old.Set(f.Key, oldV+newV)
		case "count":
			oldV := getFloatNum(oldVal)
			newV := getFloatNum(newVal)
			old.Set(f.Key, oldV+newV)
		case "max":
			if sqltypes.Compare(newVal, oldVal) > 0 {
				old.Set(f.Key, newVal)
			}
		case "min":
			if sqltypes.Compare(newVal, oldVal) < 0 {
				old.Set(f.Key, newVal)
			}
		case "avg":
			// we don't process avg here
			continue
		}
	}
}

func (op *MultiValueGroupOp) Error() error {
	return op.err
}

func getFloatNum(v interface{}) float64 {
	switch x := v.(type) {
	case int64:
		return float64(x)
	case int:
		return float64(x)
	case float32:
		return float64(x)
	case float64:
		return x
	default:
		return 0
	}
}
