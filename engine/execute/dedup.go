package execute

import (
	"context"
	"fmt"
	"sync"

	"github.com/seafileltd/dtable-db/engine/optimizer/plan"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
)

// DedupOp implements distinct operation
type DedupOp struct {
	basicOperator
	plan *plan.DedupOp

	bc *bufferController
}

func NewDedupOp(plan *plan.DedupOp, ctx context.Context, wg *sync.WaitGroup) *DedupOp {
	op := new(DedupOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	op.bc = newBufferController(op)
	return op
}

// Start implements the operator interface
func (op *DedupOp) Start() {
	op.wg.Add(1)
	go op.start()
}

func (op *DedupOp) start() {
	defer op.close()

	if op.plan.SortPrefix == len(op.plan.SortKeys) {
		op.fullSortedDedup()
		return
	}

	if op.plan.SortPrefix > 0 {
		op.partialSortedDedup()
		return
	}

	op.unsortedDedup()
}

func (op *DedupOp) close() {
	op.basicOperator.close("dedup operator")
	op.bc.Close()
}

// fullSortedDedup performs deduplication on full sorted rows,
// thus no buffering/sorting is needed.
func (op *DedupOp) fullSortedDedup() {
	var prev sqltypes.SQLRow
	for curr := range op.input {
		if prev == nil || op.less(prev, curr) {
			if err := writeRow(op.ctx, op.output, curr); err != nil {
				op.err = fmt.Errorf("dedup operator: %w", err)
				return
			}
		}
		prev = curr
	}
}

// partialSortedDedup performs deduplication on partial sorted rows,
// thus the buffering/sorting can be limited to each slice.
func (op *DedupOp) partialSortedDedup() {
	external := false
	curr := <-op.input
	next := <-op.input

	for curr != nil {
		op.bc.AppendBuffer(curr)

		if !op.plan.ForceInMem && op.bc.bufSize >= SortBufferThreshold {
			external = true
			if err := op.bc.SortBuffer(op.ctx); err != nil {
				op.err = fmt.Errorf("dedup operator: %w", err)
				return
			}
			if err := op.bc.SwapOut(); err != nil {
				op.err = fmt.Errorf("dedup operator: %w", err)
				return
			}
		}

		if next == nil || op.lessByPartialKeys(curr, next) {
			if external {
				if err := op.bc.SortBuffer(op.ctx); err != nil {
					op.err = fmt.Errorf("dedup operator: %w", err)
					return
				}
				if err := op.bc.SwapOut(); err != nil {
					op.err = fmt.Errorf("dedup operator: %w", err)
					return
				}
				if err := op.bc.InitHeap(); err != nil {
					op.err = fmt.Errorf("dedup operator: %w", err)
					return
				}
				if err := op.dedupExternalRows(); err != nil {
					op.err = fmt.Errorf("dedup operator: %w", err)
					return
				}
			} else {
				if err := op.dedupBufferedRows(); err != nil {
					op.err = fmt.Errorf("dedup operator: %w", err)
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

func (op *DedupOp) unsortedDedup() {
	external := false

	for row := range op.input {
		op.bc.AppendBuffer(row)

		if !op.plan.ForceInMem && op.bc.bufSize >= SortBufferThreshold {
			external = true
			if err := op.bc.SortBuffer(op.ctx); err != nil {
				op.err = fmt.Errorf("dedup operator: %w", err)
				return
			}
			if err := op.bc.SwapOut(); err != nil {
				op.err = fmt.Errorf("dedup operator: %w", err)
				return
			}
		}
	}

	if external {
		if err := op.bc.SortBuffer(op.ctx); err != nil {
			op.err = fmt.Errorf("dedup operator: %w", err)
			return
		}
		if err := op.bc.SwapOut(); err != nil {
			op.err = fmt.Errorf("dedup operator: %w", err)
			return
		}
		if err := op.bc.InitHeap(); err != nil {
			op.err = fmt.Errorf("dedup operator: %w", err)
			return
		}
		if err := op.dedupExternalRows(); err != nil {
			op.err = fmt.Errorf("dedup operator: %w", err)
			return
		}
	} else {
		if err := op.dedupBufferedRows(); err != nil {
			op.err = fmt.Errorf("dedup operator: %w", err)
			return
		}
	}
}

func (op *DedupOp) dedupExternalRows() error {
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

		if err := writeRow(op.ctx, op.output, prev); err != nil {
			return err
		}
	}
	return nil
}

func (op *DedupOp) dedupBufferedRows() error {
	if err := op.bc.SortBuffer(op.ctx); err != nil {
		return err
	}

	for i, row := range op.bc.buf {
		if i+1 == len(op.bc.buf) || op.less(row, op.bc.buf[i+1]) {
			if err := writeRow(op.ctx, op.output, row); err != nil {
				return err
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
