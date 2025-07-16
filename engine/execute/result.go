package execute

import (
	"context"
	"fmt"
	"sync"

	"github.com/seafileltd/dtable-db/engine/optimizer/plan"
)

// ResultOp is the operator for outputing plain rows. (e.g. EXPLAIN statement)
type ResultOp struct {
	basicOperator
	plan *plan.ResultOp
}

func NewResultOp(plan *plan.ResultOp, ctx context.Context, wg *sync.WaitGroup) *ResultOp {
	op := new(ResultOp)
	op.initBasicOperator(ctx, wg)
	op.plan = plan
	return op
}

func (op *ResultOp) Start() {
	op.wg.Add(1)
	go op.start()
}

func (op *ResultOp) start() {
	defer op.close("result operator")

	for _, row := range op.plan.Rows {
		if err := writeRow(op.ctx, op.output, row); err != nil {
			op.err = fmt.Errorf("result operator: %w", err)
			return
		}
	}
}
