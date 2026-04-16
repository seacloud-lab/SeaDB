package execute

import (
	"context"
	"errors"
	"fmt"
	"iter"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/utils"
)

// DedupOp implements distinct operation
type DedupOp struct {
	basicOperator
	plan *plan.DedupOp

	bc *bufferController
}

func NewDedupOp(plan *plan.DedupOp, ctx context.Context) *DedupOp {
	op := new(DedupOp)
	op.initBasicOperator(ctx)
	op.plan = plan
	return op
}

func (op *DedupOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		op.bc = newBufferController(op)
		defer op.bc.Close()

		if op.plan.SortPrefix == len(op.plan.SortKeys) {
			return op.fullSortedDedup(yield)
		}

		if op.plan.SortPrefix > 0 {
			return op.partialSortedDedup(yield)
		}

		return op.unsortedDedup(yield)
	})
}

// fullSortedDedup performs deduplication on full sorted rows,
// thus no buffering/sorting is needed.
func (op *DedupOp) fullSortedDedup(yield func(sqltypes.SQLRow) bool) error {
	var prev sqltypes.SQLRow

	it := op.input
	for curr := range it.Range() {
		if prev == nil || op.less(prev, curr) {
			if !yield(curr) {
				return nil
			}
		}
		prev = curr
	}
	return it.Error()
}

// partialSortedDedup performs deduplication on partial sorted rows,
// thus the buffering/sorting can be limited to each slice.
func (op *DedupOp) partialSortedDedup(yield func(sqltypes.SQLRow) bool) error {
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
				return fmt.Errorf("dedup operator: %w", err)
			}
			if err := op.bc.SwapOut(); err != nil {
				return fmt.Errorf("dedup operator: %w", err)
			}
		}

		if nextValue == nil || op.lessByPartialKeys(currValue, nextValue) {
			if external {
				if err := op.bc.SortBuffer(op.ctx); err != nil {
					return fmt.Errorf("dedup operator: %w", err)
				}
				if err := op.bc.SwapOut(); err != nil {
					return fmt.Errorf("dedup operator: %w", err)
				}
				if err := op.bc.InitHeap(); err != nil {
					return fmt.Errorf("dedup operator: %w", err)
				}
				err := op.dedupExternalRows(yield)
				if errors.Is(err, context.Canceled) {
					return nil
				} else if err != nil {
					return fmt.Errorf("dedup operator: %w", err)
				}
			} else {
				err := op.dedupBufferedRows(yield)
				if errors.Is(err, context.Canceled) {
					return nil
				} else if err != nil {
					return fmt.Errorf("dedup operator: %w", err)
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

func (op *DedupOp) unsortedDedup(yield func(sqltypes.SQLRow) bool) error {
	external := false

	it := op.input
	for row := range it.Range() {
		op.bc.AppendBuffer(row)

		if !op.plan.ForceInMem && op.bc.bufSize >= SortBufferThreshold {
			external = true
			if err := op.bc.SortBuffer(op.ctx); err != nil {
				return fmt.Errorf("dedup operator: %w", err)
			}
			if err := op.bc.SwapOut(); err != nil {
				return fmt.Errorf("dedup operator: %w", err)
			}
		}
	}
	if it.Error() != nil {
		return it.Error()
	}

	if external {
		if err := op.bc.SortBuffer(op.ctx); err != nil {
			return fmt.Errorf("dedup operator: %w", err)
		}
		if err := op.bc.SwapOut(); err != nil {
			return fmt.Errorf("dedup operator: %w", err)
		}
		if err := op.bc.InitHeap(); err != nil {
			return fmt.Errorf("dedup operator: %w", err)
		}
		err := op.dedupExternalRows(yield)
		if errors.Is(err, context.Canceled) {
			return nil
		} else if err != nil {
			return fmt.Errorf("dedup operator: %w", err)
		}
	} else {
		err := op.dedupBufferedRows(yield)
		if errors.Is(err, context.Canceled) {
			return nil
		} else if err != nil {
			return fmt.Errorf("dedup operator: %w", err)
		}
	}

	return nil
}

func (op *DedupOp) dedupExternalRows(yield func(sqltypes.SQLRow) bool) error {
	var err error
	var prev, curr sqltypes.SQLRow
	for ; ; prev = curr {
		curr, err = op.bc.PopHeap()
		if err != nil {
			return fmt.Errorf("failed to dedup external rows: %w", err)
		}
		if prev == nil && curr == nil {
			break
		} else if prev == nil {
			continue
		}

		if curr != nil && !op.less(prev, curr) {
			continue
		}

		if !yield(prev) {
			return context.Canceled
		}
	}
	return nil
}

func (op *DedupOp) dedupBufferedRows(yield func(sqltypes.SQLRow) bool) error {
	if err := op.bc.SortBuffer(op.ctx); err != nil {
		return err
	}

	for i, row := range op.bc.buf {
		if i+1 == len(op.bc.buf) || op.less(row, op.bc.buf[i+1]) {
			if !yield(row) {
				return context.Canceled
			}
		}
	}
	return nil
}

// make the row with nil value corresponding to the sorting key always be sorted at the end
func (op *DedupOp) less(r1, r2 sqltypes.SQLRow) bool {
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

func (op *DedupOp) lessByPartialKeys(r1, r2 sqltypes.SQLRow) bool {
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
