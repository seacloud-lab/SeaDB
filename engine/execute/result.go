package execute

import (
	"context"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/utils"
)

// ResultOp is the operator for outputing plain rows. (e.g. EXPLAIN statement)
type ResultOp struct {
	basicOperator
	plan *plan.ResultOp
}

func NewResultOp(plan *plan.ResultOp, ctx context.Context) *ResultOp {
	op := new(ResultOp)
	op.initBasicOperator(ctx)
	op.plan = plan
	return op
}

func (op *ResultOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		for _, row := range op.plan.Rows {
			if !yield(row) {
				return nil
			}
		}
		return nil
	})
}
