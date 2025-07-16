package execute

import (
	"context"
	"fmt"
	"sync"

	"github.com/seafileltd/dtable-db/engine/optimizer/plan"
)

// InMemLimitOp represents order by operator.
type InMemLimitOp struct {
	basicOperator
	plan *plan.LimitOp
}

func NewLimitOp(plan *plan.LimitOp, ctx context.Context, wg *sync.WaitGroup) *InMemLimitOp {
	op := new(InMemLimitOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	return op
}

// Start implements operator interface.
func (op *InMemLimitOp) Start() {
	op.wg.Add(1)
	go op.start()
}

func (op *InMemLimitOp) start() {
	defer op.close("limit operator")

	for i := 0; i < int(op.plan.Offset); i++ {
		row := <-op.input
		if row == nil {
			return
		}
	}

	// if skip is true, we just output all rows.
	for i := 0; i < int(op.plan.Count) || op.plan.Skip; i++ {
		row := <-op.input
		if row == nil {
			return
		}
		if err := writeRow(op.ctx, op.output, row); err != nil {
			op.err = fmt.Errorf("limit operator: %w", err)
			return
		}
	}
}
