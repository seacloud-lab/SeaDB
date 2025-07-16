package execute

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/seafileltd/dtable-db/engine/optimizer/plan"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
)

// SortOp implements order by operation
type SortOp struct {
	basicOperator
	plan *plan.SortOp
	bc   *bufferController
}

func NewSortOp(plan *plan.SortOp, ctx context.Context, wg *sync.WaitGroup) *SortOp {
	op := new(SortOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	op.bc = newBufferController(op)
	return op
}

// Start implements the operator interface
func (op *SortOp) Start() {
	op.wg.Add(1)
	go op.start()
}

func (op *SortOp) start() {
	defer op.close()

	if op.plan.SortPrefix == len(op.plan.SortKeys) {
		for row := range op.input {
			if err := writeRow(op.ctx, op.output, row); err != nil {
				op.err = err
				return
			}
		}
		return
	}

	if op.plan.SortPrefix > 0 {
		op.partialSort()
		return
	}

	op.sort()
}

func (op *SortOp) partialSort() {
	external := false
	curr := <-op.input
	next := <-op.input

	for curr != nil {
		op.bc.AppendBuffer(curr)

		if !op.plan.ForceInMem && op.bc.bufSize >= SortBufferThreshold {
			external = true
			if err := op.bc.SortBuffer(op.ctx); err != nil {
				op.err = fmt.Errorf("sort operator: %w", err)
				return
			}
			if err := op.bc.SwapOut(); err != nil {
				op.err = fmt.Errorf("sort operator: %w", err)
				return
			}
		}

		if next == nil || op.lessByPartialKeys(curr, next) {
			if err := op.bc.SortBuffer(op.ctx); err != nil {
				op.err = fmt.Errorf("sort operator: %w", err)
				return
			}
			if external {
				if err := op.bc.SwapOut(); err != nil {
					op.err = fmt.Errorf("sort operator: %w", err)
					return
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
					op.err = fmt.Errorf("sort operator: %w", op.err)
					return
				}
				if row == nil {
					break
				}

				if err := writeRow(op.ctx, op.output, row); err != nil {
					op.err = err
					return
				}
			}

			external = false
		}

		curr = next
		next = <-op.input
	}
}

func (op *SortOp) sort() {
	external := false

	for row := range op.input {
		op.bc.AppendBuffer(row)

		if !op.plan.ForceInMem && op.bc.bufSize >= SortBufferThreshold {
			external = true
			if err := op.bc.SortBuffer(op.ctx); err != nil {
				op.err = fmt.Errorf("sort operator: %w", err)
				return
			}
			if err := op.bc.SwapOut(); err != nil {
				op.err = fmt.Errorf("sort operator: %w", err)
				return
			}
		}
	}

	if err := op.bc.SortBuffer(op.ctx); err != nil {
		op.err = fmt.Errorf("sort operator: %w", err)
		return
	}
	if external {
		if err := op.bc.SwapOut(); err != nil {
			op.err = fmt.Errorf("sort operator: %w", err)
			return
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
			op.err = fmt.Errorf("sort operator: %w", op.err)
			return
		}
		if row == nil {
			break
		}

		if err := writeRow(op.ctx, op.output, row); err != nil {
			op.err = err
			return
		}
	}
}

func (op *SortOp) close() {
	op.basicOperator.close("sort operator")
	op.bc.Close()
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
		} else if duckDBRow, ok := r1.(sqltypes.DuckDBRow); ok {
			k := key.ColumnKey
			if key.TableID != "" {
				k = key.TableID + "_" + key.ColumnKey
			}
			v1 = duckDBRow.Get(k)
		} else {
			v1 = r1.Get(key.ColumnKey)
		}
		if jointRow, ok := r2.(*sqltypes.JointRow); ok && key.TableID != "" {
			v2 = jointRow.Gets(key.JoinIndex, key.ColumnKey)
		} else if duckDBRow, ok := r2.(sqltypes.DuckDBRow); ok {
			k := key.ColumnKey
			if key.TableID != "" {
				k = key.TableID + "_" + key.ColumnKey
			}
			v2 = duckDBRow.Get(k)
		} else {
			v2 = r2.Get(key.ColumnKey)
		}

		if key.SortMap == nil {
			cmp := sqltypes.CompareAscNL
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
			return false
		} else if n2 {
			return true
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
		} else if duckDBRow, ok := r1.(sqltypes.DuckDBRow); ok {
			k := key.ColumnKey
			if key.TableID != "" {
				k = key.TableID + "_" + key.ColumnKey
			}
			v1 = duckDBRow.Get(k)
		} else {
			v1 = r1.Get(key.ColumnKey)
		}
		if jointRow, ok := r2.(*sqltypes.JointRow); ok && key.TableID != "" {
			v2 = jointRow.Gets(key.JoinIndex, key.ColumnKey)
		} else if duckDBRow, ok := r2.(sqltypes.DuckDBRow); ok {
			k := key.ColumnKey
			if key.TableID != "" {
				k = key.TableID + "_" + key.ColumnKey
			}
			v2 = duckDBRow.Get(k)
		} else {
			v2 = r2.Get(key.ColumnKey)
		}

		cmp := sqltypes.CompareAscNL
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
