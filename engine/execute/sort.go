package execute

import (
	"context"
	"fmt"
	"iter"
	"sort"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/utils"
)

// SortOp implements order by operation
type SortOp struct {
	basicOperator
	plan *plan.SortOp
	bc   *bufferController
}

func NewSortOp(plan *plan.SortOp, ctx context.Context) *SortOp {
	op := new(SortOp)
	op.initBasicOperator(ctx)
	op.plan = plan
	return op
}

func (op *SortOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		op.bc = newBufferController(op)
		defer op.bc.Close()

		if op.plan.SortPrefix == len(op.plan.SortKeys) {
			op.input.Range()(yield)
			return op.input.Error()
		}

		if op.plan.SortPrefix > 0 {
			return op.partialSort(yield)
		}

		return op.sort(yield)
	})
}

func (op *SortOp) partialSort(yield func(sqltypes.SQLRow) bool) error {
	next, stop := iter.Pull(op.input.Range())
	defer stop()

	external := false
	currValue, _ := next()
	nextValue, _ := next()

	for currValue != nil {
		op.bc.AppendBuffer(currValue)

		if !op.plan.ForceInMem && op.bc.bufSize >= SortBufferThreshold {
			external = true
			if err := op.bc.SortBuffer(op.ctx); err != nil {
				return fmt.Errorf("sort operator: %w", err)
			}
			if err := op.bc.SwapOut(); err != nil {
				return fmt.Errorf("sort operator: %w", err)
			}
		}

		if nextValue == nil || op.lessByPartialKeys(currValue, nextValue) {
			if err := op.bc.SortBuffer(op.ctx); err != nil {
				return fmt.Errorf("sort operator: %w", err)
			}
			if external {
				if err := op.bc.SwapOut(); err != nil {
					return fmt.Errorf("sort operator: %w", err)
				}
				op.bc.InitHeap()
			}

			for {
				var row sqltypes.SQLRow
				if external {
					row, op.err = op.bc.PopHeap()
				} else if len(op.bc.buf) != 0 {
					row, op.bc.buf = op.bc.buf[0], op.bc.buf[1:]
				}
				if op.err != nil {
					return fmt.Errorf("sort operator: %w", op.err)
				}
				if row == nil {
					break
				}

				if !yield(row) {
					return nil
				}
			}

			external = false
		}

		currValue = nextValue
		nextValue, _ = next()
	}

	return op.input.Error()
}

func (op *SortOp) sort(yield func(sqltypes.SQLRow) bool) error {
	external := false

	it := op.input
	for row := range it.Range() {
		op.bc.AppendBuffer(row)

		if !op.plan.ForceInMem && op.bc.bufSize >= SortBufferThreshold {
			external = true
			if err := op.bc.SortBuffer(op.ctx); err != nil {
				return fmt.Errorf("sort operator: %w", err)
			}
			if err := op.bc.SwapOut(); err != nil {
				return fmt.Errorf("sort operator: %w", err)
			}
		}
	}
	if it.Error() != nil {
		return it.Error()
	}

	if err := op.bc.SortBuffer(op.ctx); err != nil {
		return fmt.Errorf("sort operator: %w", err)
	}
	if external {
		if err := op.bc.SwapOut(); err != nil {
			return fmt.Errorf("sort operator: %w", err)
		}
		op.bc.InitHeap()
	}

	for {
		var row sqltypes.SQLRow
		if external {
			row, op.err = op.bc.PopHeap()
		} else if len(op.bc.buf) != 0 {
			row, op.bc.buf = op.bc.buf[0], op.bc.buf[1:]
		}
		if op.err != nil {
			return fmt.Errorf("sort operator: %w", op.err)
		}
		if row == nil {
			break
		}

		if !yield(row) {
			return nil
		}
	}

	return nil
}

// less sorts single-select and multi-select options by their positions in the column metadata.
// lessByPartialKeys is used to find boundaries of partially sorted "groups".
// The input rows should be sorted by index or group op.
// Since the output ordering of index and group op is based on ordinary string comparison,
// lessByPartialKeys has to be consistent with that order.
// So it uses ordinary string comparison for single and multi select options.
func (op *SortOp) less(r1, r2 sqltypes.SQLRow) bool {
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

		if key.SortMap == nil {
			cmp := sqltypes.CompareAscNF
			if key.Reverse {
				cmp = sqltypes.CompareDescNL
			}
			if c := cmp(v1, v2); c != 0 {
				return c < 0
			}
			continue
		}

		n1, n2 := sqltypes.IsNull(v1), sqltypes.IsNull(v2)
		if n1 && n2 {
			continue
		} else if n1 {
			return !key.Reverse
		} else if n2 {
			return key.Reverse
		}

		switch x := v1.(type) {
		case string:
			y, _ := v2.(string)
			n1 := key.SortMap[x]
			n2 := key.SortMap[y]
			if n1 != n2 {
				if key.Reverse {
					return n1 > n2
				} else {
					return n1 < n2
				}
			}

		case *sqltypes.SQLSlice:
			y, _ := v2.(*sqltypes.SQLSlice)
			if x == nil || y == nil {
				break
			}
			n1 := make([]int, len(x.Elements))
			n2 := make([]int, len(y.Elements))
			for i, e := range x.Elements {
				s, _ := e.(string)
				n1[i] = key.SortMap[s]
			}
			for i, e := range y.Elements {
				s, _ := e.(string)
				n2[i] = key.SortMap[s]
			}
			sort.Ints(n1)
			sort.Ints(n2)

			if c := compareInts(n1, n2); c != 0 {
				if key.Reverse {
					return c > 0
				} else {
					return c < 0
				}
			}
		}
	}

	return false
}

func (op *SortOp) lessByPartialKeys(r1, r2 sqltypes.SQLRow) bool {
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

func compareInts(a, b []int) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if c := compareInt(a[i], b[i]); c != 0 {
			return c
		}
	}
	return compareInt(len(a), len(b))
}

func compareInt(a, b int) int {
	if a < b {
		return -1
	}
	if a > b {
		return +1
	}
	return 0
}
